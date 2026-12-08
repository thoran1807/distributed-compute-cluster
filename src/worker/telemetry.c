#include "telemetry.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>

#if defined(__APPLE__)
#include <libproc.h>
#endif

/* compute normalized CPU utilization percentage (0..100) from 1-min load average */
int worker_get_cpu_load(int core_count) {
    if (core_count <= 0) {
        core_count = 1;
    }

    /* fetch 1-minute load average from OS */
    double load[3];
    int n = getloadavg(load, 1);
    if (n < 1) {
        return 0;
    }

    /* normalize against host core count and clamp to [0, 100] */
    double pct = (load[0] / (double)core_count) * 100.0;
    if (pct < 0.0) pct = 0.0;
    if (pct > 100.0) pct = 100.0;
    return (int)pct;
}

/* read per-process RSS RAM, page faults, and user+sys CPU seconds */
int read_process_telemetry(pid_t pid, JobTelemetry *out_telem) {
    if (!out_telem || pid <= 0) {
        return -1;
    }
    memset(out_telem, 0, sizeof(*out_telem));

#if defined(__APPLE__)
    struct proc_taskinfo pti;
    if (proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &pti, sizeof(pti)) == sizeof(pti)) {
        out_telem->current_ram_mb = (uint32_t)(pti.pti_resident_size / (1024ULL * 1024ULL));
        out_telem->page_faults = (uint64_t)pti.pti_faults;
        out_telem->cpu_time_sec = (double)(pti.pti_total_user + pti.pti_total_system) / 1000000000.0;
        return 0;
    }
    return -1;
#else
    /* first read /proc/<pid>/statm for resident page count -> convert to MB */
    char statm_path[64];
    snprintf(statm_path, sizeof(statm_path), "/proc/%d/statm", pid);
    FILE *fm = fopen(statm_path, "r");
    if (fm) {
        unsigned long size_pages = 0, resident_pages = 0;
        if (fscanf(fm, "%lu %lu", &size_pages, &resident_pages) >= 2) {
            long page_size = sysconf(_SC_PAGESIZE);
            if (page_size <= 0) page_size = 4096;
            uint64_t ram_bytes = (uint64_t)resident_pages * (uint64_t)page_size;
            out_telem->current_ram_mb = (uint32_t)(ram_bytes / (1024ULL * 1024ULL));
        }
        fclose(fm);
    } else {
        /* child process already exited and reaped */
        return -1;
    }

    /* next read /proc/<pid>/stat for page faults and CPU clock ticks */
    char stat_path[64];
    snprintf(stat_path, sizeof(stat_path), "/proc/%d/stat", pid);
    int fd = open(stat_path, O_RDONLY);
    if (fd < 0) {
        return -1;
    }

    char buf[1024];
    ssize_t n = read(fd, buf, sizeof(buf) - 1);
    close(fd);
    if (n <= 0) {
        return -1;
    }
    buf[n] = '\0';

    /* anchor on last ')' so binary names containing spaces or parens don't break field parsing */
    char *rparen = strrchr(buf, ')');
    if (!rparen) {
        return -1;
    }

    /* parse proc stat fields after ') ': faults (minflt/majflt) and CPU ticks (utime/stime) */
    char state;
    int ppid, pgrp, session, tty_nr, tpgid;
    unsigned long flags, minflt, cminflt, majflt, cmajflt, utime, stime;

    if (sscanf(rparen + 2,
               "%c %d %d %d %d %d %lu %lu %lu %lu %lu %lu %lu",
               &state, &ppid, &pgrp, &session, &tty_nr, &tpgid, &flags,
               &minflt, &cminflt, &majflt, &cmajflt, &utime, &stime) >= 13) {
        if (state == 'Z' || state == 'X') {
            /* unreaped zombie/dead process has zeroed /proc/pid/statm RSS; preserve last valid sample */
            return -1;
        }
        out_telem->page_faults = (uint64_t)(minflt + majflt);

        /* divide ticks by clock frequency (_SC_CLK_TCK, usually 100 Hz) to get seconds */
        long clk_tck = sysconf(_SC_CLK_TCK);
        if (clk_tck <= 0) clk_tck = 100;
        out_telem->cpu_time_sec = (double)(utime + stime) / (double)clk_tck;
    }

    return 0;
#endif
}
