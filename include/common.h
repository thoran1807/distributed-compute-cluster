#ifndef DCC_COMMON_H
#define DCC_COMMON_H

#include <stdint.h>
#include <stdbool.h>
#include <time.h>
#include <sys/types.h>

#if defined(__APPLE__)
#include <libkern/OSByteOrder.h>
#define htobe64(x) OSSwapHostToBigInt64(x)
#define be64toh(x) OSSwapBigToHostInt64(x)
#else
#include <endian.h>
#endif

/* queue and table capacities */
#define MAX_JOB_QUEUE               1024
#define MAX_WORKERS                 256
#define MAX_CLIENTS                 256
#define MAX_CRON_TEMPLATES          256
#define MAX_RETRY_ATTEMPTS          3

/* discovery defaults */
#define DEFAULT_DISCOVERY_PORT      9999
#define DISCOVERY_RETRY_COUNT       3
#define DISCOVERY_TIMEOUT_SEC       2

/* timing */
#define HEARTBEAT_INTERVAL_SEC      2
#define HEARTBEAT_GRACE_MS          500     /* jitter allowance before a beat counts as missed */
#define HEARTBEAT_DEAD_MISSES       3
#define MIGRATE_GRACE_MS            2000    /* SIGTERM -> SIGKILL window */
#define AGING_INTERVAL_SEC          10
#define TELEMETRY_INTERVAL_MS       500

/* sizes and limits */
#define SCHEDULER_LOG_BUF_SIZE      (64 * 1024)     /* newest output kept per job */
#define DEFAULT_CACHE_SIZE_MB       512
#define MAX_USERNAME_LEN            32
#define MAX_PATH_LEN                512
#define MAX_DEPENDENCIES            64
#define MAX_DIAGNOSIS_LEN           256
#define HASH_LEN                    41              /* SHA-1 in hex plus NUL */
#define MAX_CHECKPOINT_BYTES        (1024 * 1024)   /* checkpoints are meant to be small */

/* resource request limits, enforced by the scheduler */
#define MAX_CORES                   4096
#define MAX_RAM_MB                  (4 * 1024 * 1024)
#define MAX_GPUS                    1024

/* monotonic milliseconds, immune to wall clock jumps (suspend, NTP) */
static inline uint64_t monotonic_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}

/* 1..31 characters from [A-Za-z0-9_.-] */
static inline bool valid_username(const char *name) {
    size_t len = 0;
    for (; name[len]; len++) {
        char c = name[len];
        if (len >= MAX_USERNAME_LEN - 1) return false;
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
              c == '_' || c == '-' || c == '.')) {
            return false;
        }
    }
    return len > 0;
}

typedef enum {
    WORKER_STATE_ALIVE = 0,
    WORKER_STATE_SUSPECTED,
    WORKER_STATE_DEAD,
    WORKER_STATE_DRAINING
} WorkerState;

typedef enum {
    JOB_STATE_WAITING = 0,
    JOB_STATE_QUEUED,
    JOB_STATE_RUNNING,
    JOB_STATE_COMPLETED,
    JOB_STATE_FAILED,
    JOB_STATE_CANCELLED,
    JOB_STATE_FAILED_PERMANENT
} JobState;

static inline const char *worker_state_str(WorkerState s) {
    switch (s) {
        case WORKER_STATE_ALIVE: return "ALIVE";
        case WORKER_STATE_SUSPECTED: return "SUSPECTED";
        case WORKER_STATE_DEAD: return "DEAD";
        case WORKER_STATE_DRAINING: return "DRAINING";
        default: return "UNKNOWN";
    }
}

static inline const char *job_state_str(JobState s) {
    switch (s) {
        case JOB_STATE_WAITING: return "WAITING";
        case JOB_STATE_QUEUED: return "QUEUED";
        case JOB_STATE_RUNNING: return "RUNNING";
        case JOB_STATE_COMPLETED: return "COMPLETED";
        case JOB_STATE_FAILED: return "FAILED";
        case JOB_STATE_CANCELLED: return "CANCELLED";
        case JOB_STATE_FAILED_PERMANENT: return "FAILED_PERMANENT";
        default: return "UNKNOWN";
    }
}

#endif
