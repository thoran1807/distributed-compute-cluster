#ifndef DCC_SCHEDULER_H
#define DCC_SCHEDULER_H

#include <stdbool.h>
#include <pthread.h>
#include "common.h"
#include "protocol.h"

typedef struct {
    int sock_fd;
    char username[MAX_USERNAME_LEN];
    bool active;
    time_t connected_at;
} ConnectedClient;

typedef struct {
    int sock_fd;
    int job_id;
    bool active;
} LogSubscriber;

#define MAX_CACHED_HASHES_PER_WORKER 256
#define MAX_SKIP_LOG_PAIRS 1024

typedef struct {
    char hashes[MAX_CACHED_HASHES_PER_WORKER][MAX_HASH_LEN];
    int count;
} WorkerCacheList;

typedef struct {
    int tcp_port;
    int discovery_port;
    SchedAlgo algo;
    volatile bool running;
    int listen_fd;
    pthread_t listener_thread;
    pthread_t scheduler_thread;

    /* worker table */
    pthread_mutex_t workers_lock;
    WorkerInfo workers[MAX_WORKERS];
    int num_workers;
    int next_worker_id;

    /* client sessions */
    pthread_mutex_t clients_lock;
    ConnectedClient clients[MAX_CLIENTS];
    int num_clients;

    /* job table. at most MAX_JOB_QUEUE jobs may be waiting, finished records are kept */
    pthread_mutex_t queue_lock;
    pthread_cond_t schedule_cond;
    JobInfo *queue;
    int queue_count;
    int queue_cap;
    int next_job_id;

    /* skip pairs already logged, so each is reported once */
    struct { int skipped; int favored; } skip_log[MAX_SKIP_LOG_PAIRS];
    int skip_log_next;

    /* 64 KB per-job ring buffers and follow subscribers */
    pthread_mutex_t logs_lock;
    char **job_logs;
    uint32_t *job_log_lens;
    int logs_cap;
    LogSubscriber log_subscribers[MAX_CLIENTS];
    int num_log_subscribers;

    /* scheduling epoch + teardown thread counter */
    uint64_t schedule_epoch;
    pthread_mutex_t conn_threads_lock;
    pthread_cond_t conn_threads_cond;
    int active_conn_threads;

    /* cached binary hashes tracked per worker */
    WorkerCacheList *worker_caches[MAX_WORKERS];

    /* latest saved checkpoint per job */
    char **job_checkpoints;
    uint32_t *job_checkpoint_sizes;
    int checkpoints_cap;

    /* recurring cron templates */
    CronTemplate cron_templates[MAX_CRON_TEMPLATES];
    int num_cron_templates;
    int next_cron_template_id;
} SchedulerContext;

/* core scheduler lifecycle */
int scheduler_init(SchedulerContext *ctx, int tcp_port, SchedAlgo algo, int discovery_port);
int scheduler_start(SchedulerContext *ctx);
void scheduler_stop(SchedulerContext *ctx);
void scheduler_destroy(SchedulerContext *ctx);

/* job queue & scheduling */
int scheduler_submit_job(SchedulerContext *ctx, const JobSubmitReqPayload *req, const char *user, JobSubmitRespPayload *resp_out);
int scheduler_get_job_status(SchedulerContext *ctx, int job_id, JobStatusRespPayload *resp_out);
int scheduler_cancel_job(SchedulerContext *ctx, int job_id, const char *username, char *msg_out, size_t msg_len);
int scheduler_migrate_job(SchedulerContext *ctx, int job_id, const char *username, int *from_worker_id_out, int *checkpoint_seq_out, char *msg_out, size_t msg_len);
void scheduler_trigger_scheduling(SchedulerContext *ctx);
JobInfo *scheduler_find_job(SchedulerContext *ctx, int job_id);
void scheduler_handle_job_completion(SchedulerContext *ctx, int worker_id, const JobStatusUpdatePayload *update);
void scheduler_append_job_output(SchedulerContext *ctx, int job_id, const char *chunk, uint32_t len);
int scheduler_get_job_output(SchedulerContext *ctx, int job_id, char **out_buf, uint32_t *out_len);
int scheduler_subscribe_logs(SchedulerContext *ctx, int sock_fd, int job_id);
void scheduler_unsubscribe_logs(SchedulerContext *ctx, int sock_fd);
void scheduler_notify_log_subscribers_eof(SchedulerContext *ctx, int job_id);

/* client management */
bool scheduler_validate_username(const char *name);
int scheduler_add_client(SchedulerContext *ctx, int sock_fd, const char *username);
void scheduler_remove_client(SchedulerContext *ctx, int sock_fd);
void scheduler_broadcast_event(SchedulerContext *ctx, int job_id, const char *event_text);
void scheduler_broadcast_event_to_user(SchedulerContext *ctx, const char *username, int job_id, const char *event_text);

/* worker management */
int scheduler_register_worker(SchedulerContext *ctx, int sock_fd, const WorkerRegisterReqPayload *req,
                              size_t req_len, const char *ip, int port);
void scheduler_remove_worker(SchedulerContext *ctx, int worker_id);
WorkerInfo *scheduler_find_worker_by_id(SchedulerContext *ctx, int worker_id);
void scheduler_check_worker_heartbeats(SchedulerContext *ctx);

/* per-worker cache hash index */
bool scheduler_worker_has_cached_hash(const SchedulerContext *ctx, int worker_id, const char *hash);
void scheduler_worker_add_cached_hash(SchedulerContext *ctx, int worker_id, const char *hash);
void scheduler_worker_remove_cached_hash(SchedulerContext *ctx, int worker_id, const char *hash);
void scheduler_worker_clear_cached_hashes(SchedulerContext *ctx, int worker_id);

/* in-memory checkpoint store */
int scheduler_store_checkpoint(SchedulerContext *ctx, int job_id, int cp_num, const void *data, uint32_t len);
int scheduler_get_checkpoint(SchedulerContext *ctx, int job_id, int *cp_num, char **data_out, uint32_t *len_out);

/* cron templates */
void scheduler_check_cron_templates(SchedulerContext *ctx);
int scheduler_cancel_cron(SchedulerContext *ctx, int template_id, const char *username, char *msg_out, size_t msg_len);

#endif
