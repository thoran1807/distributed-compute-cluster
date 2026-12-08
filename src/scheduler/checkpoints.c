#include "sched_internal.h"
#include <stdlib.h>
#include <string.h>

/* grow the checkpoint tables so job_id has a slot, caller holds queue_lock */
static bool reserve_checkpoint_slot(SchedulerContext *ctx, int job_id) {
    if (job_id <= ctx->checkpoints_cap) return true;
    int cap = ctx->checkpoints_cap ? ctx->checkpoints_cap : 256;
    while (cap < job_id) cap *= 2;

    char **data = realloc(ctx->job_checkpoints, (size_t)cap * sizeof(*data));
    if (!data) return false;
    ctx->job_checkpoints = data;
    uint32_t *sizes = realloc(ctx->job_checkpoint_sizes, (size_t)cap * sizeof(*sizes));
    if (!sizes) return false;
    ctx->job_checkpoint_sizes = sizes;

    for (int i = ctx->checkpoints_cap; i < cap; i++) {
        data[i] = NULL;
        sizes[i] = 0;
    }
    ctx->checkpoints_cap = cap;
    return true;
}

/* save latest checkpoint payload bytes in scheduler RAM for recovery/migration */
int scheduler_store_checkpoint(SchedulerContext *ctx, int job_id, int cp_num, const void *data, uint32_t len) {
    if (!ctx || job_id <= 0 || len > MAX_CHECKPOINT_BYTES) return -1;

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job || !reserve_checkpoint_slot(ctx, job_id)) {
        pthread_mutex_unlock(&ctx->queue_lock);
        return -1;
    }

    /* the number only ever moves forward, even across migrations and retries */
    if (cp_num > job->latest_checkpoint_num) {
        job->latest_checkpoint_num = cp_num;
    } else {
        job->latest_checkpoint_num++;
    }
    job->latest_checkpoint_size = len;
    job->latest_checkpoint_time = time(NULL);

    /* replace previous snapshot buffer with newly uploaded state bytes */
    int idx = job_id - 1;
    free(ctx->job_checkpoints[idx]);
    ctx->job_checkpoints[idx] = NULL;
    ctx->job_checkpoint_sizes[idx] = 0;
    if (len > 0 && data) {
        ctx->job_checkpoints[idx] = malloc(len);
        if (ctx->job_checkpoints[idx]) {
            memcpy(ctx->job_checkpoints[idx], data, len);
            ctx->job_checkpoint_sizes[idx] = len;
        }
    }

    pthread_mutex_unlock(&ctx->queue_lock);
    return 0;
}

/* fetch a heap-allocated copy of job's latest checkpoint so dispatch can push it to a new worker */
int scheduler_get_checkpoint(SchedulerContext *ctx, int job_id, int *cp_num, char **data_out, uint32_t *len_out) {
    if (!ctx || job_id <= 0) return -1;

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        pthread_mutex_unlock(&ctx->queue_lock);
        return -1;
    }

    if (cp_num) *cp_num = job->latest_checkpoint_num;

    /* copy bytes out while holding queue_lock so concurrent checkpoint updates never race callers */
    int idx = job_id - 1;
    if (idx >= 0 && idx < ctx->checkpoints_cap && ctx->job_checkpoints[idx] && ctx->job_checkpoint_sizes[idx] > 0) {
        uint32_t sz = ctx->job_checkpoint_sizes[idx];
        if (len_out) *len_out = sz;
        if (data_out) {
            char *buf = malloc(sz);
            if (buf) {
                memcpy(buf, ctx->job_checkpoints[idx], sz);
                *data_out = buf;
            } else {
                *data_out = NULL;
            }
        }
    } else {
        if (len_out) *len_out = 0;
        if (data_out) *data_out = NULL;
    }

    pthread_mutex_unlock(&ctx->queue_lock);
    return 0;
}
