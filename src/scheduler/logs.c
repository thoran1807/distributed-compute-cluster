#include "sched_internal.h"
#include "socket_helper.h"
#include <stdlib.h>
#include <string.h>

/* grow the per-job log tables so job_id has a slot, caller holds logs_lock */
static bool reserve_log_slot(SchedulerContext *ctx, int job_id) {
    if (job_id <= ctx->logs_cap) return true;
    int cap = ctx->logs_cap ? ctx->logs_cap : 256;
    while (cap < job_id) cap *= 2;

    char **logs = realloc(ctx->job_logs, (size_t)cap * sizeof(*logs));
    if (!logs) return false;
    ctx->job_logs = logs;
    uint32_t *lens = realloc(ctx->job_log_lens, (size_t)cap * sizeof(*lens));
    if (!lens) return false;
    ctx->job_log_lens = lens;

    for (int i = ctx->logs_cap; i < cap; i++) {
        logs[i] = NULL;
        lens[i] = 0;
    }
    ctx->logs_cap = cap;
    return true;
}

/* keep the last 64 KB of job output in a sliding buffer, caller holds logs_lock */
static void append_locked(SchedulerContext *ctx, int job_id, const char *chunk, uint32_t len) {
    if (!reserve_log_slot(ctx, job_id)) return;

    /* lazy-allocate the 64 KB buffer on first output chunk */
    int idx = job_id - 1;
    if (!ctx->job_logs[idx]) {
        ctx->job_logs[idx] = malloc(SCHEDULER_LOG_BUF_SIZE);
        ctx->job_log_lens[idx] = 0;
    }
    if (!ctx->job_logs[idx]) return;

    uint32_t cur = ctx->job_log_lens[idx];
    if (len >= SCHEDULER_LOG_BUF_SIZE) {
        /* single chunk larger than buffer: keep only trailing 64 KB */
        memcpy(ctx->job_logs[idx], chunk + (len - SCHEDULER_LOG_BUF_SIZE), SCHEDULER_LOG_BUF_SIZE);
        ctx->job_log_lens[idx] = SCHEDULER_LOG_BUF_SIZE;
    } else if (cur + len <= SCHEDULER_LOG_BUF_SIZE) {
        /* fits cleanly: append straight to the end */
        memcpy(ctx->job_logs[idx] + cur, chunk, len);
        ctx->job_log_lens[idx] += len;
    } else {
        /* slide existing bytes left to drop oldest tail and append new chunk */
        uint32_t keep = SCHEDULER_LOG_BUF_SIZE - len;
        if (cur > keep) {
            memmove(ctx->job_logs[idx], ctx->job_logs[idx] + (cur - keep), keep);
        }
        memcpy(ctx->job_logs[idx] + keep, chunk, len);
        ctx->job_log_lens[idx] = SCHEDULER_LOG_BUF_SIZE;
    }
}

/* ignore output for ids that were never issued, it would grow the tables without bound */
static bool job_id_issued(SchedulerContext *ctx, int job_id) {
    pthread_mutex_lock(&ctx->queue_lock);
    bool issued = job_id > 0 && job_id < ctx->next_job_id;
    pthread_mutex_unlock(&ctx->queue_lock);
    return issued;
}

void scheduler_append_job_output(SchedulerContext *ctx, int job_id, const char *chunk, uint32_t len) {
    if (!ctx || !chunk || len == 0 || !job_id_issued(ctx, job_id)) return;
    pthread_mutex_lock(&ctx->logs_lock);
    append_locked(ctx, job_id, chunk, len);
    pthread_mutex_unlock(&ctx->logs_lock);
}

/* buffer a chunk and forward it to followers in one step, so none is missed or repeated */
void scheduler_publish_job_output(SchedulerContext *ctx, int job_id, const char *chunk, uint32_t len) {
    if (!ctx || !chunk || len == 0 || !job_id_issued(ctx, job_id)) return;
    pthread_mutex_lock(&ctx->logs_lock);
    append_locked(ctx, job_id, chunk, len);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->log_subscribers[i].active && ctx->log_subscribers[i].job_id == job_id) {
            scheduler_conn_send_log(ctx->log_subscribers[i].sock_fd, chunk, len);
        }
    }
    pthread_mutex_unlock(&ctx->logs_lock);
}

/* claim a subscriber slot for sock_fd, caller holds logs_lock */
static int subscribe_locked(SchedulerContext *ctx, int sock_fd, int job_id) {
    /* update existing subscription if this client already tails something */
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->log_subscribers[i].active && ctx->log_subscribers[i].sock_fd == sock_fd) {
            ctx->log_subscribers[i].job_id = job_id;
            return 0;
        }
    }

    /* otherwise grab first empty subscriber slot */
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!ctx->log_subscribers[i].active) {
            ctx->log_subscribers[i].sock_fd = sock_fd;
            ctx->log_subscribers[i].job_id = job_id;
            ctx->log_subscribers[i].active = true;
            ctx->num_log_subscribers++;
            return 0;
        }
    }
    return -1;
}

/*
 * answer 'logs <id> [-f]'. queue_lock is held while the history is queued and the
 * follower subscribes, so the job cannot finish in between and lose the EOF.
 */
void scheduler_serve_logs(SchedulerContext *ctx, int sock_fd, int job_id, bool follow) {
    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *j = scheduler_find_job(ctx, job_id);
    if (!j) {
        pthread_mutex_unlock(&ctx->queue_lock);
        scheduler_conn_send(sock_fd, MSG_LOGS_DATA, STATUS_ERR_NOT_FOUND, NULL, 0);
        scheduler_conn_send(sock_fd, MSG_LOGS_EOF, STATUS_ERR_NOT_FOUND, NULL, 0);
        return;
    }
    /* a cancelled job still owes its final output until the worker confirms the kill */
    bool finished = scheduler_job_is_finished(j->state) && j->stop_pending_worker_id == 0;

    pthread_mutex_lock(&ctx->logs_lock);
    int idx = job_id - 1;
    if (idx < ctx->logs_cap && ctx->job_logs[idx] && ctx->job_log_lens[idx] > 0) {
        scheduler_conn_send(sock_fd, MSG_LOGS_DATA, STATUS_OK, ctx->job_logs[idx], ctx->job_log_lens[idx]);
    }
    if (!follow || finished || subscribe_locked(ctx, sock_fd, job_id) < 0) {
        scheduler_conn_send(sock_fd, MSG_LOGS_EOF, STATUS_OK, NULL, 0);
    }
    pthread_mutex_unlock(&ctx->logs_lock);
    pthread_mutex_unlock(&ctx->queue_lock);
}

/* copy buffered log bytes for a job (caller frees *out_buf) */
int scheduler_get_job_output(SchedulerContext *ctx, int job_id, char **out_buf, uint32_t *out_len) {
    if (!ctx || !out_buf || !out_len || job_id <= 0) return -1;
    pthread_mutex_lock(&ctx->logs_lock);

    int idx = job_id - 1;
    if (idx >= ctx->logs_cap || !ctx->job_logs[idx] || ctx->job_log_lens[idx] == 0) {
        *out_buf = NULL;
        *out_len = 0;
        pthread_mutex_unlock(&ctx->logs_lock);
        return 0;
    }

    uint32_t len = ctx->job_log_lens[idx];
    char *buf = malloc(len + 1);
    if (buf) {
        memcpy(buf, ctx->job_logs[idx], len);
        buf[len] = '\0';
        *out_buf = buf;
        *out_len = len;
    }

    pthread_mutex_unlock(&ctx->logs_lock);
    return buf ? 0 : -1;
}

/* subscribe a client socket to live 'logs <id> -f' output for job_id */
int scheduler_subscribe_logs(SchedulerContext *ctx, int sock_fd, int job_id) {
    if (!ctx || sock_fd < 0 || job_id <= 0) return -1;
    pthread_mutex_lock(&ctx->logs_lock);
    int ret = subscribe_locked(ctx, sock_fd, job_id);
    pthread_mutex_unlock(&ctx->logs_lock);
    return ret;
}

/* remove any active log-tail subscription belonging to sock_fd */
void scheduler_unsubscribe_logs(SchedulerContext *ctx, int sock_fd) {
    if (!ctx || sock_fd < 0) return;
    pthread_mutex_lock(&ctx->logs_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->log_subscribers[i].active && ctx->log_subscribers[i].sock_fd == sock_fd) {
            ctx->log_subscribers[i].active = false;
            ctx->log_subscribers[i].sock_fd = -1;
            ctx->log_subscribers[i].job_id = 0;
            ctx->num_log_subscribers--;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->logs_lock);
}

/* push MSG_LOGS_EOF and auto-unsubscribe clients tailing a job when it reaches a terminal state */
void scheduler_notify_log_subscribers_eof(SchedulerContext *ctx, int job_id) {
    if (!ctx || job_id <= 0) return;
    pthread_mutex_lock(&ctx->logs_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->log_subscribers[i].active && ctx->log_subscribers[i].job_id == job_id) {
            scheduler_conn_send(ctx->log_subscribers[i].sock_fd, MSG_LOGS_EOF, STATUS_OK, NULL, 0);
            ctx->log_subscribers[i].active = false;
            ctx->log_subscribers[i].sock_fd = -1;
            ctx->log_subscribers[i].job_id = 0;
            ctx->num_log_subscribers--;
        }
    }
    pthread_mutex_unlock(&ctx->logs_lock);
}
