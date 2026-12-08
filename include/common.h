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

/* heartbeat & aging intervals */
#define HEARTBEAT_INTERVAL_SEC      2
#define HEARTBEAT_GRACE_MS          500     /* slack for network jitter before a beat counts as missed */
#define HEARTBEAT_DEAD_MISSES       3
#define MIGRATE_GRACE_MS            2000    /* SIGTERM -> SIGKILL window */
#define AGING_INTERVAL_SEC          10
#define TELEMETRY_INTERVAL_MS       500

/* buffer sizes and limits */
#define SCHEDULER_LOG_BUF_SIZE      (64 * 1024)   /* 64 KB */
#define DEFAULT_CACHE_SIZE_MB       512
#define MAX_USERNAME_LEN            32
#define MAX_PATH_LEN                512
#define MAX_DEPENDENCIES            64
#define MAX_DIAGNOSIS_LEN           256
#define SHA1_HEX_LEN                40
#define MAX_HASH_LEN                65
/* RLIMIT_AS slack above -ram, so a leaking job's resident memory can pass -ram and be killed
 * and reported, instead of looping forever on failed mallocs */
#define AS_HEADROOM_MB              64
#define MAX_CHECKPOINT_BYTES        (1024 * 1024) /* checkpoints are meant to be a few KB */

/* monotonic milliseconds, immune to wall clock jumps (laptop sleep, ntp) */
static inline uint64_t monotonic_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}

/* username is 1..31 chars of letters, digits, _, - and . (shared by client and scheduler) */
static inline bool valid_username(const char *name) {
    if (!name) return false;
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

/* worker lifecycle states */
typedef enum {
    WORKER_STATE_ALIVE = 0,
    WORKER_STATE_SUSPECTED,
    WORKER_STATE_DEAD,
    WORKER_STATE_DRAINING
} WorkerState;

/* job lifecycle states */
typedef enum {
    JOB_STATE_WAITING = 0,
    JOB_STATE_QUEUED,
    JOB_STATE_RUNNING,
    JOB_STATE_COMPLETED,
    JOB_STATE_FAILED,
    JOB_STATE_CANCELLED,
    JOB_STATE_LOST,
    JOB_STATE_FAILED_PERMANENT
} JobState;

/* scheduling modes */
typedef enum {
    SCHED_ALGO_FIFO = 0,
    SCHED_ALGO_PRIORITY
} SchedAlgo;

/* live per-job resource telemetry */
typedef struct {
    uint32_t current_ram_mb;
    uint64_t page_faults;
    double cpu_time_sec;
} JobTelemetry;

/* worker entry tracked by scheduler */
typedef struct {
    int id;
    WorkerState state;
    int cores_total;
    int cores_free;
    int ram_total_mb;
    int ram_free_mb;
    int gpu_total;
    int gpu_free;
    int cpu_load;               /* 0 - 100 % */
    int running_jobs;
    int missed_heartbeats;
    uint64_t last_heartbeat_ms; /* monotonic */
    bool skip_next_report;      /* registration already carried the cache inventory */
    char ip[64];
    int port;
    int sock_fd;
} WorkerInfo;

/* job record in scheduler queue */
typedef struct {
    int id;
    char user[MAX_USERNAME_LEN];
    char binary_path[MAX_PATH_LEN];
    char binary_hash[MAX_HASH_LEN];
    int cores_req;
    int ram_req_mb;
    int time_limit_sec;
    int prio;                   /* 1 highest, 3 lowest */
    int effective_prio;         /* aged priority, min 1 */
    int gpu_req;
    bool is_preemptible;
    int group_id;               /* 0 if unset */
    int *depends_on;            /* heap list, a whole group can exceed the wire limit */
    int num_dependencies;
    JobState state;
    int assigned_worker_id;
    int attempts;               /* max 3 retries before FAILED_PERMANENT */
    time_t submit_time;
    time_t queued_time;
    time_t start_time;
    time_t end_time;
    pid_t worker_pid;
    int exit_code;
    int term_signal;
    char diagnosis[MAX_DIAGNOSIS_LEN];
    uint32_t current_ram_mb;
    uint32_t peak_ram_mb;
    uint64_t page_faults;
    double cpu_time_sec;
    int latest_checkpoint_num;
    uint32_t latest_checkpoint_size;
    time_t latest_checkpoint_time;
    bool is_cron_spawned;
    int cron_template_id;
    bool held_by_preemption;    /* hold until triggering P1 job starts */
    int preempted_by_p1_job_id; /* P1 job holding this preempted victim */
    int migrated_from_worker_id; /* exclude old worker on re-dispatch if another qualifies */
    bool migrating;             /* still RUNNING, waiting for old worker to confirm the stop */
    int stop_pending_worker_id; /* worker that has not yet confirmed killing this job */
} JobInfo;

/* recurring cron template */
typedef struct {
    int template_id;
    int interval_sec;
    int run_count;
    char user[MAX_USERNAME_LEN];
    char binary_path[MAX_PATH_LEN];
    char source_dir[MAX_PATH_LEN]; /* folder binary_path is read from, "" = scheduler's own */
    int cores_req;
    int ram_req_mb;
    int time_limit_sec;
    int prio;
    int gpu_req;
    bool is_preemptible;
    int group_id;
    bool active;
    time_t next_run;
} CronTemplate;

/* state enum to display string helpers */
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
        case JOB_STATE_LOST: return "LOST";
        case JOB_STATE_FAILED_PERMANENT: return "FAILED_PERMANENT";
        default: return "UNKNOWN";
    }
}

#endif
