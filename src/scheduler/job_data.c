/* Per-job output and checkpoints, and the clients following a job's output. */
#include "scheduler.h"
#include "log.h"
#include <stdlib.h>
#include <string.h>

/* a stale or foreign copy of a job must never touch the live one's data */
static bool worker_owns(const JobInfo *job, int worker_id) {
    return job && ((job->state == JOB_STATE_RUNNING && job->assigned_worker_id == worker_id) ||
                   job->stop_pending_worker_id == worker_id);
}

/* keep the newest SCHEDULER_LOG_BUF_SIZE bytes of output */
static void append_output(JobInfo *job, const char *chunk, uint32_t len) {
    if (!job->log && !(job->log = malloc(SCHEDULER_LOG_BUF_SIZE))) return;

    if (len >= SCHEDULER_LOG_BUF_SIZE) {
        chunk += len - SCHEDULER_LOG_BUF_SIZE;
        len = SCHEDULER_LOG_BUF_SIZE;
    }
    if (job->log_len + len > SCHEDULER_LOG_BUF_SIZE) {
        uint32_t keep = SCHEDULER_LOG_BUF_SIZE - len;
        memmove(job->log, job->log + (job->log_len - keep), keep);
        job->log_len = keep;
    }
    memcpy(job->log + job->log_len, chunk, len);
    job->log_len += len;
}

/* buffering and forwarding happen under one lock, so followers miss and repeat nothing */
void scheduler_publish_output(SchedulerContext *ctx, int worker_id, int job_id,
                              const char *chunk, uint32_t len) {
    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (len > 0 && worker_owns(job, worker_id)) {
        append_output(job, chunk, len);
        for (int i = 0; i < MAX_CLIENTS; i++) {
            if (ctx->followers[i].job_id == job_id) {
                scheduler_conn_send_log(ctx->followers[i].sock_fd, chunk, len);
            }
        }
    }
    pthread_mutex_unlock(&ctx->queue_lock);
}

void scheduler_store_checkpoint(SchedulerContext *ctx, int worker_id, int job_id, int number,
                                const void *data, uint32_t len) {
    if (len == 0 || len > MAX_CHECKPOINT_BYTES) return;
    char *copy = malloc(len);
    if (!copy) return;
    memcpy(copy, data, len);

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (worker_owns(job, worker_id)) {
        free(job->checkpoint);
        job->checkpoint = copy;
        job->checkpoint_size = len;
        /* the number only moves forward, across migrations and retries */
        job->checkpoint_num = number > job->checkpoint_num ? number : job->checkpoint_num + 1;
        job->checkpoint_time = time(NULL);
        log_line("SCHEDULER", "Job %d: checkpoint #%d received (%u bytes) from Worker %d",
                 job_id, job->checkpoint_num, len, worker_id);
        copy = NULL;
    }
    pthread_mutex_unlock(&ctx->queue_lock);
    free(copy);
}

static bool follow_locked(SchedulerContext *ctx, int sock_fd, int job_id) {
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->followers[i].job_id == 0) {
            ctx->followers[i] = (LogFollower){ sock_fd, job_id };
            return true;
        }
    }
    return false;
}

static void unfollow_locked(SchedulerContext *ctx, int sock_fd) {
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->followers[i].job_id && ctx->followers[i].sock_fd == sock_fd) {
            ctx->followers[i].job_id = 0;
        }
    }
}

void scheduler_unfollow(SchedulerContext *ctx, int sock_fd) {
    pthread_mutex_lock(&ctx->queue_lock);
    unfollow_locked(ctx, sock_fd);
    pthread_mutex_unlock(&ctx->queue_lock);
}

/* send the buffered output and, with follow, subscribe. the lock is held throughout so the job
 * cannot finish in between and lose the end-of-stream marker */
void scheduler_serve_logs(SchedulerContext *ctx, int sock_fd, int job_id, bool follow) {
    pthread_mutex_lock(&ctx->queue_lock);
    unfollow_locked(ctx, sock_fd);

    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        scheduler_conn_send(sock_fd, MSG_LOGS_EOF, STATUS_ERR_NOT_FOUND, NULL, 0);
    } else {
        if (job->log_len > 0) {
            scheduler_conn_send(sock_fd, MSG_LOGS_DATA, STATUS_OK, job->log, job->log_len);
        }
        /* a cancelled job still owes its last output until the worker confirms the kill */
        bool finished = scheduler_job_is_finished(job->state) && job->stop_pending_worker_id == 0;
        if (!follow || finished || !follow_locked(ctx, sock_fd, job_id)) {
            scheduler_conn_send(sock_fd, MSG_LOGS_EOF, STATUS_OK, NULL, 0);
        }
    }
    pthread_mutex_unlock(&ctx->queue_lock);
}

void scheduler_close_job_data(SchedulerContext *ctx, int job_id) {
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->followers[i].job_id == job_id) {
            scheduler_conn_send(ctx->followers[i].sock_fd, MSG_LOGS_EOF, STATUS_OK, NULL, 0);
            ctx->followers[i].job_id = 0;
        }
    }

    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) return;

    /* nothing will resume this job, so its checkpoint is dead weight */
    free(job->checkpoint);
    job->checkpoint = NULL;

    /* hold output for the most recently finished jobs only, to bound memory */
    if (!job->log) return;
    JobInfo *oldest = scheduler_find_job(ctx, ctx->retained_logs[ctx->retained_next]);
    if (oldest && oldest != job) {
        free(oldest->log);
        oldest->log = NULL;
        oldest->log_len = 0;
    }
    ctx->retained_logs[ctx->retained_next] = job_id;
    ctx->retained_next = (ctx->retained_next + 1) % MAX_RETAINED_LOGS;
}
