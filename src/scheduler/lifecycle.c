#include "sched_internal.h"
#include "socket_helper.h"
#include "log.h"
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include <errno.h>
#include <sys/socket.h>

/* initialize scheduler queues, counters, mutexes, and condition variables */
int scheduler_init(SchedulerContext *ctx, int tcp_port, SchedAlgo algo, int discovery_port) {
    if (!ctx) return -1;
    memset(ctx, 0, sizeof(*ctx));

    ctx->tcp_port = tcp_port;
    ctx->algo = algo;
    ctx->discovery_port = discovery_port;
    ctx->running = false;
    ctx->listen_fd = -1;
    ctx->next_worker_id = 1001; /* worker IDs start at 1001 */
    ctx->next_job_id = 1;
    ctx->schedule_epoch = 1;
    ctx->next_cron_template_id = 1;
    ctx->num_cron_templates = 0;

    /* set up locks for worker table, client list, job queue, log buffers, and active handler count */
    pthread_mutex_init(&ctx->workers_lock, NULL);
    pthread_mutex_init(&ctx->clients_lock, NULL);
    pthread_mutex_init(&ctx->queue_lock, NULL);
    pthread_mutex_init(&ctx->logs_lock, NULL);
    pthread_cond_init(&ctx->schedule_cond, NULL);
    pthread_mutex_init(&ctx->conn_threads_lock, NULL);
    pthread_cond_init(&ctx->conn_threads_cond, NULL);
    ctx->active_conn_threads = 0;

    /* job table starts at one full queue and grows; logs and checkpoints grow on demand */
    ctx->queue_cap = MAX_JOB_QUEUE;
    ctx->queue = calloc((size_t)ctx->queue_cap, sizeof(JobInfo));
    if (!ctx->queue) return -1;

    return 0;
}

/* bind scheduler TCP listener socket and launch accept + scheduling engine threads */
int scheduler_start(SchedulerContext *ctx) {
    if (!ctx) return -1;

    ctx->listen_fd = create_tcp_listener(ctx->tcp_port, 128);
    if (ctx->listen_fd < 0) {
        log_line("SCHEDULER", "Error: Failed to bind TCP listener on port %d: %s",
                 ctx->tcp_port, strerror(errno));
        return -1;
    }

    ctx->running = true;

    /* start TCP listener thread for incoming workers and clients */
    if (pthread_create(&ctx->listener_thread, NULL, scheduler_listener_thread_fn, ctx) != 0) {
        log_line("SCHEDULER", "Error: Failed to spawn listener thread.");
        close(ctx->listen_fd);
        ctx->listen_fd = -1;
        ctx->running = false;
        return -1;
    }

    /* start periodic scheduling, heartbeat watchdog, and cron timer thread */
    if (pthread_create(&ctx->scheduler_thread, NULL, scheduler_engine_thread_fn, ctx) != 0) {
        log_line("SCHEDULER", "Error: Failed to spawn scheduler engine thread.");
        ctx->running = false;
        close(ctx->listen_fd);
        pthread_join(ctx->listener_thread, NULL);
        return -1;
    }

    return 0;
}

/* stop listener & engine threads, kick all active sockets so recv loops unblock, and drain handler threads */
void scheduler_stop(SchedulerContext *ctx) {
    if (!ctx || !ctx->running) return;
    ctx->running = false;

    /* shut down listening socket so accept() returns immediately */
    if (ctx->listen_fd >= 0) {
        shutdown(ctx->listen_fd, SHUT_RDWR);
        close(ctx->listen_fd);
        ctx->listen_fd = -1;
    }

    /* shut every connection so session threads wake up, they close their own sockets */
    scheduler_conn_shutdown_all();

    /* wake engine thread and wait for both core threads to return */
    pthread_mutex_lock(&ctx->queue_lock);
    pthread_cond_broadcast(&ctx->schedule_cond);
    pthread_mutex_unlock(&ctx->queue_lock);

    pthread_join(ctx->listener_thread, NULL);
    pthread_join(ctx->scheduler_thread, NULL);

    /* wait until every detached client/worker session thread has exited cleanly */
    pthread_mutex_lock(&ctx->conn_threads_lock);
    while (ctx->active_conn_threads > 0) {
        pthread_cond_wait(&ctx->conn_threads_cond, &ctx->conn_threads_lock);
    }
    pthread_mutex_unlock(&ctx->conn_threads_lock);
}

/* free all heap-allocated logs, cache indices, checkpoints, and destroy synchronization primitives */
void scheduler_destroy(SchedulerContext *ctx) {
    if (!ctx) return;
    scheduler_blob_collect(ctx);
    pthread_mutex_destroy(&ctx->workers_lock);
    pthread_mutex_destroy(&ctx->clients_lock);
    pthread_mutex_destroy(&ctx->queue_lock);
    pthread_cond_destroy(&ctx->schedule_cond);
    pthread_mutex_destroy(&ctx->conn_threads_lock);
    pthread_cond_destroy(&ctx->conn_threads_cond);

    /* release per-job output ring buffers */
    pthread_mutex_lock(&ctx->logs_lock);
    for (int i = 0; i < ctx->logs_cap; i++) {
        free(ctx->job_logs[i]);
    }
    free(ctx->job_logs);
    free(ctx->job_log_lens);
    ctx->job_logs = NULL;
    ctx->job_log_lens = NULL;
    ctx->logs_cap = 0;
    pthread_mutex_unlock(&ctx->logs_lock);
    pthread_mutex_destroy(&ctx->logs_lock);

    /* release per-worker binary cache inventories */
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (ctx->worker_caches[i]) {
            free(ctx->worker_caches[i]);
            ctx->worker_caches[i] = NULL;
        }
    }

    /* release checkpoint snapshots and the job table */
    for (int i = 0; i < ctx->checkpoints_cap; i++) {
        free(ctx->job_checkpoints[i]);
    }
    free(ctx->job_checkpoints);
    free(ctx->job_checkpoint_sizes);
    ctx->job_checkpoints = NULL;
    ctx->job_checkpoint_sizes = NULL;
    ctx->checkpoints_cap = 0;

    for (int i = 0; i < ctx->queue_count; i++) {
        free(ctx->queue[i].depends_on);
    }
    free(ctx->queue);
    ctx->queue = NULL;
    ctx->queue_count = 0;
}
