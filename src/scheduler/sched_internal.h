#ifndef DCC_SCHED_INTERNAL_H
#define DCC_SCHED_INTERNAL_H

#include "scheduler.h"

/* scheduling pass and engine thread (schedule.c) */
void scheduler_run_scheduling_pass(SchedulerContext *ctx);
void *scheduler_engine_thread_fn(void *arg);

/* TCP listener loop (server.c) */
void *scheduler_listener_thread_fn(void *arg);

/* worker & client session loops */
void scheduler_handle_worker_session(SchedulerContext *ctx, int worker_id, int sock_fd);
void scheduler_handle_client_session(SchedulerContext *ctx, const char *username, int sock_fd);

/* per-connection send queues (conn.c), none of these ever block on the network */
typedef struct BinBlob {
    char hash[MAX_HASH_LEN];
    char *data;
    uint32_t size;
    int refs;
    struct BinBlob *next;
} BinBlob;

int scheduler_conn_open(int fd);
void scheduler_conn_send(int fd, uint16_t type, uint16_t status, const void *payload, uint32_t len);
void scheduler_conn_send_log(int fd, const void *payload, uint32_t len);
void scheduler_conn_send_dispatch(int fd, const JobDispatchPayload *dp, BinBlob *blob,
                                  const void *cp, uint32_t cp_len);
void scheduler_conn_shutdown(int fd);
void scheduler_conn_close(int fd);
void scheduler_conn_shutdown_all(void);

/* in-memory program snapshots (binaries.c) */
BinBlob *scheduler_blob_load(const char *command, char *base_dir);
BinBlob *scheduler_blob_get(const char *hash);
void scheduler_blob_release(BinBlob *b);
void scheduler_blob_collect(SchedulerContext *ctx);

/* job table helpers (queue.c), caller holds queue_lock */
JobInfo *scheduler_new_job(SchedulerContext *ctx);
int scheduler_pending_count(const SchedulerContext *ctx);
void scheduler_requeue_job(JobInfo *job);
bool scheduler_job_is_finished(JobState st);

/* dependency resolution & cascade transitions (dependencies.c) */
int scheduler_resolve_job_deps(SchedulerContext *ctx, const JobSubmitReqPayload *req,
                               int raw_deps_count, int **deps_out,
                               char *err_msg, size_t err_len);
void scheduler_check_dependencies_on_job_transition(SchedulerContext *ctx, int finished_job_id, JobState new_state);

/* preemption helpers (preemption.c) */
int scheduler_find_preemption_candidate(const SchedulerContext *ctx,
                                        const JobInfo *p1_job,
                                        WorkerInfo **out_worker,
                                        int *out_victims,
                                        int *out_num_victims);
void scheduler_release_preemption_holds(SchedulerContext *ctx, int p1_job_id);

/* cron template submission helper (cron.c) */
int scheduler_submit_cron_job(SchedulerContext *ctx, const JobSubmitReqPayload *req,
                              const char *user, const char *binary_hash, int group_id,
                              int cron_interval, JobSubmitRespPayload *resp_out);

/* worker helpers (workers.c) */
void scheduler_credit_worker_resources(WorkerInfo *w, const JobInfo *job);
void scheduler_notify_worker_owners(SchedulerContext *ctx, int worker_id, const char *text);
void scheduler_apply_cache_report(SchedulerContext *ctx, int worker_id, const void *data, size_t len);

/* worker confirmed that a killed or migrated job is gone (job_control.c) */
void scheduler_handle_job_stopped(SchedulerContext *ctx, int worker_id, int job_id, uint32_t peak_ram_mb);

/* live output (logs.c) */
void scheduler_publish_job_output(SchedulerContext *ctx, int job_id, const char *chunk, uint32_t len);
void scheduler_serve_logs(SchedulerContext *ctx, int sock_fd, int job_id, bool follow);

#endif
