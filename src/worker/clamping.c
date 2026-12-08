#include "worker.h"
#include "log.h"
#include <stdio.h>
#include <unistd.h>
#include <stdint.h>

#if defined(__APPLE__)
#include <sys/types.h>
#include <sys/sysctl.h>
#endif

/* query host CPU count and physical RAM so worker flags can't lie about capacity */
void get_system_limits(int *max_cores, int *max_ram_mb) {
    /* ask POSIX for online logical CPU cores, falling back to 1 if unavailable */
    long cores = -1;
#if defined(_SC_NPROCESSORS_ONLN)
    cores = sysconf(_SC_NPROCESSORS_ONLN);
#endif
    if (cores <= 0) {
        cores = 1;
    }
    *max_cores = (int)cores;

    /* query total physical memory in bytes (sysctl on macOS, sysconf pages on Linux) */
    uint64_t ram_bytes = 0;
#if defined(__APPLE__) && defined(HW_MEMSIZE)
    int mib[2] = {CTL_HW, HW_MEMSIZE};
    size_t len = sizeof(ram_bytes);
    if (sysctl(mib, 2, &ram_bytes, &len, NULL, 0) != 0) {
        ram_bytes = 0;
    }
#endif

#if defined(_SC_PHYS_PAGES) && defined(_SC_PAGESIZE)
    if (ram_bytes == 0) {
        long pages = sysconf(_SC_PHYS_PAGES);
        long page_size = sysconf(_SC_PAGESIZE);
        if (pages > 0 && page_size > 0) {
            ram_bytes = (uint64_t)pages * (uint64_t)page_size;
        }
    }
#endif

    /* convert bytes to MB, or default to 1024MB if OS query failed */
    if (ram_bytes > 0) {
        *max_ram_mb = (int)(ram_bytes / (1024ULL * 1024ULL));
    } else {
        *max_ram_mb = 1024;
    }
}

/* cap worker-advertised cores and RAM down to actual host hardware limits */
void clamp_resources(int *cores, int *ram_mb) {
    int max_cores = 1;
    int max_ram_mb = 1024;
    get_system_limits(&max_cores, &max_ram_mb);

    /* clamp core count if --cores exceeds real machine cores */
    if (*cores > max_cores) {
        log_line("WORKER", "Warning: Clamping cores from %d to %d (physical limit).", *cores, max_cores);
        *cores = max_cores;
    }

    /* clamp RAM if --ram exceeds real physical memory */
    if (*ram_mb > max_ram_mb) {
        log_line("WORKER", "Warning: Clamping RAM from %dMB to %dMB (physical limit).", *ram_mb, max_ram_mb);
        *ram_mb = max_ram_mb;
    }
}
