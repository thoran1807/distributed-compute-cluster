#ifndef DCC_WORKER_JOB_RUNNER_H
#define DCC_WORKER_JOB_RUNNER_H

#include "common.h"
#include "protocol.h"
#include "worker.h"
#include "telemetry.h"
#include <sys/types.h>
#include <stdbool.h>
#include <time.h>

static inline uint64_t worker_get_time_ms(void) {
    return monotonic_ms();
}

/* nanosecond part of a file's mtime, the field is named differently on macOS */
#if defined(__APPLE__)
#define MTIME_NSEC(st) ((st).st_mtimespec.tv_nsec)
#else
#define MTIME_NSEC(st) ((st).st_mtim.tv_nsec)
#endif

/* /tmp/dcc_job_<id> */
#define JOB_DIR_FMT "/tmp/dcc_job_%d"

#define MAX_ACTIVE_WORKER_JOBS 64

typedef struct {
    int job_id;
    pid_t pid;
    char binary_name[MAX_PATH_LEN];
    char binary_hash[MAX_HASH_LEN];
    bool is_path_command;
    int cores;
    int ram_mb;
    int time_limit_sec;
    uint64_t start_ms;         /* monotonic start, for the wall-clock deadline */
    bool is_running;
    bool killed_by_watchdog;
    bool killed_by_memory;
    bool cancelled;            /* marked when killed via cancel */
    bool migrating;            /* SIGTERM sent, waiting for exit */
    uint64_t kill_deadline_ms; /* SIGKILL follows if still alive */
    off_t log_offset;          /* bytes already sent from output.log */
    uint64_t last_tail_ms;
    JobTelemetry last_telemetry;
    uint32_t peak_ram_mb;
    time_t last_cp_mtime;
    long last_cp_mtime_nsec;
    off_t last_cp_size;
    int latest_checkpoint_num;
    uint64_t last_cp_check_ms;
} ActiveJob;

typedef struct {
    ActiveJob jobs[MAX_ACTIVE_WORKER_JOBS];
    int count;
    int prepared_job_id;       /* sandbox already holds this job's restored checkpoint */
    int prepared_cp_num;
} JobManager;

void job_manager_init(JobManager *jm);
int job_manager_start_job(JobManager *jm, WorkerContext *ctx, const JobDispatchPayload *dispatch, uint32_t total_payload_len);
int job_manager_handle_checkpoint_data(JobManager *jm, WorkerContext *ctx, const WorkerCheckpointDataPayload *payload, uint32_t total_len);
int job_manager_cancel_job(JobManager *jm, WorkerContext *ctx, int job_id);
int job_manager_migrate_job(JobManager *jm, WorkerContext *ctx, int job_id);
int job_manager_kill_job(JobManager *jm, WorkerContext *ctx, int job_id);
void job_manager_check_timeouts_and_reap(JobManager *jm, WorkerContext *ctx);
void job_manager_check_checkpoints(JobManager *jm, WorkerContext *ctx);
void job_manager_check_checkpoint_for_job(ActiveJob *aj, WorkerContext *ctx, bool force_check);
void job_manager_stream_output(JobManager *jm, WorkerContext *ctx);
void job_manager_stream_output_for_job(ActiveJob *aj, WorkerContext *ctx);
int job_manager_send_heartbeat(JobManager *jm, WorkerContext *ctx);
int job_manager_active_count(JobManager *jm);
void claim_job_directory(int job_id);
void job_manager_send_stopped(WorkerContext *ctx, int job_id, uint32_t peak_ram_mb);
/* open a file inside a job sandbox without following any symlink the job planted */
int open_job_file(int job_id, const char *subdir, const char *name);
int cleanup_job_directory(int job_id);

#endif
