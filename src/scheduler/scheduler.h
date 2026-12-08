#ifndef DCC_SCHEDULER_H
#define DCC_SCHEDULER_H

/*
 * Threading model
 *   - one accept thread, one engine thread, one reader thread per connection
 *   - one writer thread per connection (conn.c), so no lock is ever held across network I/O
 *
 * Lock order: workers_lock -> queue_lock -> clients_lock. conn.c and programs.c have private
 * leaf locks. queue_lock guards the job table, job output, followers and cron templates.
 */

#include <pthread.h>
#include <stdatomic.h>
#include "common.h"
#include "protocol.h"

#define MAX_SKIP_LOG_PAIRS      1024
#define MAX_RETAINED_LOGS       256     /* finished jobs whose output is still held */

typedef enum {
    SCHED_ALGO_FIFO = 0,
    SCHED_ALGO_PRIORITY
} SchedAlgo;

/* what a submission asks for; a cron template keeps one to create its runs */
typedef struct {
    char command[MAX_PATH_LEN];
    char binary_hash[HASH_LEN];     /* "" = workers run the command by name */
    int cores;
    int ram_mb;
    int time_limit_sec;
    int prio;
    int gpu;
    int group_id;
    bool preemptible;
} JobSpec;

typedef struct {
    int id;
    WorkerState state;
    int cores_total, cores_free;
    int ram_total_mb, ram_free_mb;
    int gpu_total, gpu_free;
    int cpu_load;                   /* percent */
    int running_jobs;
    uint64_t last_heartbeat_ms;
    int sock_fd;                    /* -1 once disconnected */
} WorkerInfo;

typedef struct {
    int id;
    char user[MAX_USERNAME_LEN];
    char command[MAX_PATH_LEN];
    char binary_hash[HASH_LEN];
    int cores_req;
    int ram_req_mb;
    int time_limit_sec;
    int gpu_req;
    int prio;                       /* 1 highest, 3 lowest */
    int effective_prio;             /* after aging */
    bool is_preemptible;
    int group_id;                   /* 0 if unset */
    int *depends_on;
    int num_dependencies;

    JobState state;
    int assigned_worker_id;
    int attempts;
    time_t queued_time;
    char diagnosis[MAX_DIAGNOSIS_LEN];

    /* telemetry */
    uint32_t current_ram_mb;
    uint32_t peak_ram_mb;
    uint64_t page_faults;
    uint64_t cpu_time_ms;

    /* newest output and checkpoint, both heap allocated and possibly NULL */
    char *log;
    uint32_t log_len;
    char *checkpoint;
    uint32_t checkpoint_size;
    int checkpoint_num;
    time_t checkpoint_time;

    /* preemption and migration */
    bool held_by_preemption;        /* wait until the job that preempted this one has started */
    int preempted_by_job_id;
    int migrated_from_worker_id;    /* avoid that worker if another one qualifies */
    bool migrating;                 /* still RUNNING, waiting for the worker to confirm */
    int stop_pending_worker_id;     /* worker that has not yet confirmed killing this job */
} JobInfo;

typedef struct {
    int template_id;
    int interval_sec;
    int run_count;
    char user[MAX_USERNAME_LEN];
    JobSpec spec;
    bool active;
    time_t next_run;
} CronTemplate;

typedef struct {
    int sock_fd;
    char username[MAX_USERNAME_LEN];
    bool active;
} ConnectedClient;

/* a client running `logs -f` */
typedef struct {
    int sock_fd;
    int job_id;                     /* 0 = free slot */
} LogFollower;

typedef struct {
    char hashes[MAX_CACHE_ENTRIES][HASH_LEN];
    int count;
} WorkerCacheList;

/* an uploaded program, shared by every job and frame that needs it */
typedef struct Program {
    char hash[HASH_LEN];
    char *data;
    uint32_t size;
    int refs;
    struct Program *next;
} Program;

typedef struct {
    int tcp_port;
    SchedAlgo algo;
    atomic_bool running;
    int listen_fd;
    int wake_pipe[2];               /* wakes the engine thread early */
    pthread_t listener_thread;
    pthread_t engine_thread;

    pthread_mutex_t workers_lock;
    WorkerInfo workers[MAX_WORKERS];
    int num_workers;
    int next_worker_id;
    WorkerCacheList *worker_caches[MAX_WORKERS];    /* parallel to workers[] */

    pthread_mutex_t queue_lock;
    JobInfo *queue;                 /* queue[i].id == i + 1; finished jobs are kept */
    int queue_count;
    int queue_cap;
    LogFollower followers[MAX_CLIENTS];
    int retained_logs[MAX_RETAINED_LOGS];
    int retained_next;
    CronTemplate cron_templates[MAX_CRON_TEMPLATES];
    int num_cron_templates;
    struct { int skipped; int favored; } skip_log[MAX_SKIP_LOG_PAIRS];  /* report each once */
    int skip_log_next;

    pthread_mutex_t clients_lock;
    ConnectedClient clients[MAX_CLIENTS];

    pthread_mutex_t conn_threads_lock;
    pthread_cond_t conn_threads_cond;
    int active_conn_threads;
} SchedulerContext;

/* lifecycle.c */
int scheduler_init(SchedulerContext *ctx, int tcp_port, SchedAlgo algo);
int scheduler_start(SchedulerContext *ctx);
void scheduler_stop(SchedulerContext *ctx);
void scheduler_destroy(SchedulerContext *ctx);

/* server.c, client_session.c, worker_session.c */
void *scheduler_listener_thread_fn(void *arg);
void scheduler_handle_client_session(SchedulerContext *ctx, const char *username, int sock_fd);
void scheduler_handle_worker_session(SchedulerContext *ctx, int worker_id, int sock_fd);

/* conn.c: outbound queues, none of these block on the network */
int scheduler_conn_open(int fd);
void scheduler_conn_send(int fd, uint16_t type, uint16_t status, const void *payload, uint32_t len);
void scheduler_conn_send_log(int fd, const void *payload, uint32_t len);
/* header + payload + program bytes; takes over the caller's program reference */
void scheduler_conn_send_program(int fd, uint16_t type, const void *payload, uint32_t len,
                                 Program *program);
void scheduler_conn_shutdown(int fd);
void scheduler_conn_close(int fd);
void scheduler_conn_shutdown_all(void);

/* programs.c */
Program *scheduler_program_add(const void *data, uint32_t size);
Program *scheduler_program_get(const char *hash);
void scheduler_program_release(Program *program);
void scheduler_program_collect(SchedulerContext *ctx);

/* schedule.c */
void scheduler_trigger_scheduling(SchedulerContext *ctx);
void *scheduler_engine_thread_fn(void *arg);

/* queue.c; caller holds queue_lock unless noted */
JobInfo *scheduler_find_job(SchedulerContext *ctx, int job_id);
JobInfo *scheduler_new_job(SchedulerContext *ctx, const char *user, const JobSpec *spec);
int scheduler_pending_count(const SchedulerContext *ctx);
void scheduler_requeue_job(JobInfo *job);
bool scheduler_job_is_finished(JobState state);
/* takes queue_lock itself */
StatusCode scheduler_submit_job(SchedulerContext *ctx, const char *user, const JobSpec *spec,
                                const int *deps, int num_deps, int cron_interval,
                                SubmitRespPayload *resp);

/* job_control.c; these take their own locks */
bool scheduler_get_job_status(SchedulerContext *ctx, int job_id, JobStatusPayload *resp);
StatusCode scheduler_cancel_job(SchedulerContext *ctx, int job_id, const char *username,
                                char *msg, size_t msg_len);
StatusCode scheduler_migrate_job(SchedulerContext *ctx, int job_id, const char *username,
                                 char *msg, size_t msg_len);
void scheduler_handle_job_stopped(SchedulerContext *ctx, int worker_id, int job_id,
                                  uint32_t peak_ram_mb);
void scheduler_handle_job_result(SchedulerContext *ctx, int worker_id,
                                 const JobResultPayload *result);

/* job_data.c: output, followers and checkpoints */
void scheduler_publish_output(SchedulerContext *ctx, int worker_id, int job_id,
                              const char *chunk, uint32_t len);
void scheduler_store_checkpoint(SchedulerContext *ctx, int worker_id, int job_id, int number,
                                const void *data, uint32_t len);
void scheduler_serve_logs(SchedulerContext *ctx, int sock_fd, int job_id, bool follow);
void scheduler_unfollow(SchedulerContext *ctx, int sock_fd);
/* the job will produce nothing more; caller holds queue_lock */
void scheduler_close_job_data(SchedulerContext *ctx, int job_id);

/* dependencies.c; caller holds queue_lock */
int scheduler_resolve_dependencies(SchedulerContext *ctx, const int *wanted, int num_wanted,
                                   int **deps_out, char *err, size_t err_len);
void scheduler_check_dependencies(SchedulerContext *ctx, int finished_job_id, JobState state);

/* preemption.c; caller holds both locks */
int scheduler_find_preemption_candidate(const SchedulerContext *ctx, const JobInfo *job,
                                        WorkerInfo **worker_out, int *victims_out,
                                        int *num_victims_out);
void scheduler_release_preemption_holds(SchedulerContext *ctx, int job_id);

/* cron.c */
StatusCode scheduler_add_cron(SchedulerContext *ctx, const char *user, const JobSpec *spec,
                              int interval, SubmitRespPayload *resp);   /* caller holds queue_lock */
StatusCode scheduler_cancel_cron(SchedulerContext *ctx, int template_id, const char *username,
                                 char *msg, size_t msg_len);
void scheduler_check_cron_templates(SchedulerContext *ctx);

/* workers.c */
int scheduler_register_worker(SchedulerContext *ctx, int sock_fd, const RegisterPayload *req,
                              size_t req_len);
void scheduler_remove_worker(SchedulerContext *ctx, int worker_id);
void scheduler_check_worker_heartbeats(SchedulerContext *ctx);
/* caller holds workers_lock */
WorkerInfo *scheduler_find_worker(SchedulerContext *ctx, int worker_id);
void scheduler_credit_worker_resources(WorkerInfo *worker, const JobInfo *job);
void scheduler_notify_worker_owners(SchedulerContext *ctx, int worker_id, const char *text);

/* cache_index.c; caller holds workers_lock */
bool scheduler_worker_has_cached_hash(const SchedulerContext *ctx, int worker_id, const char *hash);
void scheduler_worker_add_cached_hash(SchedulerContext *ctx, int worker_id, const char *hash);
void scheduler_worker_remove_cached_hash(SchedulerContext *ctx, int worker_id, const char *hash);
void scheduler_apply_cache_report(SchedulerContext *ctx, int worker_id,
                                  const char (*hashes)[HASH_LEN], size_t count);

/* clients.c */
int scheduler_add_client(SchedulerContext *ctx, int sock_fd, const char *username);
void scheduler_remove_client(SchedulerContext *ctx, int sock_fd);
void scheduler_notify_user(SchedulerContext *ctx, const char *username, const char *text);

#endif
