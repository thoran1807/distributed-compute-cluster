/* Resource usage of jobs, and the capacity of the machine they run on. */
#include "worker.h"
#include "log.h"
#include <dirent.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#if defined(__APPLE__)
#include <libproc.h>
#include <sys/sysctl.h>
#endif

#if defined(__APPLE__)

void telemetry_sample(const pid_t *groups, Usage *usage, size_t count) {
    memset(usage, 0, count * sizeof(*usage));
    for (size_t i = 0; i < count; i++) {
        pid_t members[1024];
        int found = proc_listpgrppids(groups[i], members, sizeof(members));
        for (int m = 0; m < found; m++) {
            struct proc_taskinfo info;
            if (proc_pidinfo(members[m], PROC_PIDTASKINFO, 0, &info, sizeof(info)) != sizeof(info)) {
                continue;
            }
            usage[i].processes++;
            usage[i].ram_bytes += info.pti_resident_size;
            usage[i].page_faults += (uint64_t)info.pti_faults;
            usage[i].cpu_ms += (info.pti_total_user + info.pti_total_system) / 1000000;
        }
    }
}

uint64_t telemetry_proportional_bytes(pid_t group, uint64_t resident) {
    (void)group;
    return resident;
}

#else

/* one pass over /proc adds every process to the job whose process group it belongs to */
void telemetry_sample(const pid_t *groups, Usage *usage, size_t count) {
    memset(usage, 0, count * sizeof(*usage));
    long page = sysconf(_SC_PAGESIZE);
    long ticks = sysconf(_SC_CLK_TCK);

    DIR *proc = opendir("/proc");
    for (struct dirent *entry; proc && (entry = readdir(proc));) {
        if (entry->d_name[0] < '1' || entry->d_name[0] > '9') continue;

        char path[300], line[1024];
        snprintf(path, sizeof(path), "/proc/%s/stat", entry->d_name);
        FILE *file = fopen(path, "r");
        if (!file) continue;
        size_t n = fread(line, 1, sizeof(line) - 1, file);
        fclose(file);
        line[n] = '\0';

        /* the name field may contain spaces and parentheses, so parse after the last one */
        const char *fields = strrchr(line, ')');
        char state;
        int group;
        unsigned long long minor, major, user, system, child_user, child_system;
        long long resident;
        if (!fields || sscanf(fields + 1,
                              " %c %*d %d %*d %*d %*d %*u %llu %*u %llu %*u %llu %llu %llu %llu"
                              " %*d %*d %*d %*d %*u %*u %lld",
                              &state, &group, &minor, &major, &user, &system,
                              &child_user, &child_system, &resident) != 9) {
            continue;
        }

        for (size_t i = 0; i < count; i++) {
            if (groups[i] != group || state == 'Z' || state == 'X') continue;
            usage[i].processes++;
            usage[i].ram_bytes += (uint64_t)resident * (uint64_t)page;
            usage[i].page_faults += minor + major;
            usage[i].cpu_ms += (user + system + child_user + child_system) * 1000 / (uint64_t)ticks;
        }
    }
    if (proc) closedir(proc);
}

uint64_t telemetry_proportional_bytes(pid_t group, uint64_t resident) {
    uint64_t total_kb = 0;
    DIR *proc = opendir("/proc");
    if (!proc) return resident;

    for (struct dirent *entry; (entry = readdir(proc));) {
        pid_t pid = (pid_t)atoi(entry->d_name);
        if (pid <= 0 || getpgid(pid) != group) continue;

        char path[64], line[128];
        snprintf(path, sizeof(path), "/proc/%d/smaps_rollup", (int)pid);
        FILE *file = fopen(path, "r");
        if (!file) {
            if (errno != EACCES && errno != EPERM) continue;    /* it just exited */
            closedir(proc);
            return resident;
        }
        unsigned long long kb;
        while (fgets(line, sizeof(line), file)) {
            if (sscanf(line, "Pss: %llu", &kb) == 1) total_kb += kb;
        }
        fclose(file);
    }

    closedir(proc);
    return total_kb * 1024;
}

#endif

static int online_cores(void) {
    long cores = sysconf(_SC_NPROCESSORS_ONLN);
    return cores > 0 ? (int)cores : 1;
}

/* one-minute load average as a percentage of the machine's cores */
int telemetry_cpu_load(void) {
    double load;
    if (getloadavg(&load, 1) != 1) return 0;
    double percent = load * 100.0 / online_cores();
    return percent > 100.0 ? 100 : (int)percent;
}

static int physical_ram_mb(void) {
    uint64_t bytes = 0;
#if defined(__APPLE__)
    size_t size = sizeof(bytes);
    int name[2] = { CTL_HW, HW_MEMSIZE };
    if (sysctl(name, 2, &bytes, &size, NULL, 0) != 0) bytes = 0;
#else
    long pages = sysconf(_SC_PHYS_PAGES), page = sysconf(_SC_PAGESIZE);
    if (pages > 0 && page > 0) bytes = (uint64_t)pages * (uint64_t)page;
#endif
    return bytes ? (int)(bytes >> 20) : 1024;
}

void telemetry_clamp_to_hardware(int *cores, int *ram_mb) {
    if (*cores > online_cores()) {
        log_line("WORKER", "Warning: Clamping cores from %d to %d (physical limit).",
                 *cores, online_cores());
        *cores = online_cores();
    }
    if (*ram_mb > physical_ram_mb()) {
        log_line("WORKER", "Warning: Clamping RAM from %dMB to %dMB (physical limit).",
                 *ram_mb, physical_ram_mb());
        *ram_mb = physical_ram_mb();
    }
}
