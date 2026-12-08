#include "scheduler.h"
#include "socket_helper.h"
#include "log.h"
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int scheduler_init(SchedulerContext *ctx, int tcp_port, SchedAlgo algo) {
    memset(ctx, 0, sizeof(*ctx));
    ctx->tcp_port = tcp_port;
    ctx->algo = algo;
    ctx->listen_fd = -1;
    ctx->next_worker_id = 1001;

    pthread_mutex_init(&ctx->workers_lock, NULL);
    pthread_mutex_init(&ctx->queue_lock, NULL);
    pthread_mutex_init(&ctx->clients_lock, NULL);
    pthread_mutex_init(&ctx->conn_threads_lock, NULL);
    pthread_cond_init(&ctx->conn_threads_cond, NULL);

    if (pipe(ctx->wake_pipe) != 0) return -1;
    for (int i = 0; i < 2; i++) {
        set_cloexec(ctx->wake_pipe[i]);
        fcntl(ctx->wake_pipe[i], F_SETFL, O_NONBLOCK);
    }

    ctx->queue_cap = MAX_JOB_QUEUE;
    ctx->queue = calloc((size_t)ctx->queue_cap, sizeof(JobInfo));
    return ctx->queue ? 0 : -1;
}

int scheduler_start(SchedulerContext *ctx) {
    ctx->listen_fd = create_tcp_listener(ctx->tcp_port, 128);
    if (ctx->listen_fd < 0) {
        log_line("SCHEDULER", "Error: Failed to bind TCP listener on port %d: %s",
                 ctx->tcp_port, strerror(errno));
        return -1;
    }

    ctx->running = true;
    if (pthread_create(&ctx->listener_thread, NULL, scheduler_listener_thread_fn, ctx) != 0) {
        log_line("SCHEDULER", "Error: Failed to start the listener thread.");
        ctx->running = false;
        close(ctx->listen_fd);
        return -1;
    }
    if (pthread_create(&ctx->engine_thread, NULL, scheduler_engine_thread_fn, ctx) != 0) {
        log_line("SCHEDULER", "Error: Failed to start the scheduling thread.");
        ctx->running = false;
        shutdown(ctx->listen_fd, SHUT_RDWR);
        pthread_join(ctx->listener_thread, NULL);
        close(ctx->listen_fd);
        return -1;
    }
    return 0;
}

void scheduler_stop(SchedulerContext *ctx) {
    if (!ctx->running) return;
    ctx->running = false;

    /* unblock accept() and every session's recv() */
    shutdown(ctx->listen_fd, SHUT_RDWR);
    scheduler_trigger_scheduling(ctx);
    pthread_join(ctx->listener_thread, NULL);
    pthread_join(ctx->engine_thread, NULL);
    close(ctx->listen_fd);
    ctx->listen_fd = -1;

    scheduler_conn_shutdown_all();
    pthread_mutex_lock(&ctx->conn_threads_lock);
    while (ctx->active_conn_threads > 0) {
        pthread_cond_wait(&ctx->conn_threads_cond, &ctx->conn_threads_lock);
    }
    pthread_mutex_unlock(&ctx->conn_threads_lock);
}

void scheduler_destroy(SchedulerContext *ctx) {
    for (int i = 0; i < ctx->queue_count; i++) {
        ctx->queue[i].state = JOB_STATE_CANCELLED;
        free(ctx->queue[i].depends_on);
        free(ctx->queue[i].log);
        free(ctx->queue[i].checkpoint);
    }
    for (int i = 0; i < ctx->num_cron_templates; i++) ctx->cron_templates[i].active = false;
    scheduler_program_collect(ctx);

    free(ctx->queue);
    for (int i = 0; i < MAX_WORKERS; i++) free(ctx->worker_caches[i]);

    close(ctx->wake_pipe[0]);
    close(ctx->wake_pipe[1]);
    pthread_mutex_destroy(&ctx->workers_lock);
    pthread_mutex_destroy(&ctx->queue_lock);
    pthread_mutex_destroy(&ctx->clients_lock);
    pthread_mutex_destroy(&ctx->conn_threads_lock);
    pthread_cond_destroy(&ctx->conn_threads_cond);
}
