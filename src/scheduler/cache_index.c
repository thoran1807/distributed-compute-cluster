/* Which programs each worker already has on disk, so they are not sent twice. */
#include "scheduler.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* the list for a worker, optionally creating it */
static WorkerCacheList *list_for(const SchedulerContext *ctx, int worker_id) {
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) return ctx->worker_caches[i];
    }
    return NULL;
}

static WorkerCacheList *list_create(SchedulerContext *ctx, int worker_id) {
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id != worker_id) continue;
        if (!ctx->worker_caches[i]) ctx->worker_caches[i] = calloc(1, sizeof(WorkerCacheList));
        return ctx->worker_caches[i];
    }
    return NULL;
}

static int index_of(const WorkerCacheList *list, const char *hash) {
    for (int i = 0; list && i < list->count; i++) {
        if (strcmp(list->hashes[i], hash) == 0) return i;
    }
    return -1;
}

bool scheduler_worker_has_cached_hash(const SchedulerContext *ctx, int worker_id, const char *hash) {
    return hash[0] && index_of(list_for(ctx, worker_id), hash) >= 0;
}

void scheduler_worker_add_cached_hash(SchedulerContext *ctx, int worker_id, const char *hash) {
    WorkerCacheList *list = hash[0] ? list_create(ctx, worker_id) : NULL;
    if (list && index_of(list, hash) < 0 && list->count < MAX_CACHE_ENTRIES) {
        snprintf(list->hashes[list->count++], HASH_LEN, "%s", hash);
    }
}

void scheduler_worker_remove_cached_hash(SchedulerContext *ctx, int worker_id, const char *hash) {
    WorkerCacheList *list = list_for(ctx, worker_id);
    int i = index_of(list, hash);
    if (i >= 0) {
        memmove(list->hashes[i], list->hashes[i + 1], (size_t)(--list->count - i) * HASH_LEN);
    }
}

/* replace a worker's list with the inventory it sent */
void scheduler_apply_cache_report(SchedulerContext *ctx, int worker_id,
                                  const char (*hashes)[HASH_LEN], size_t count) {
    WorkerCacheList *list = list_create(ctx, worker_id);
    if (!list) return;

    list->count = 0;
    for (size_t i = 0; i < count && list->count < MAX_CACHE_ENTRIES; i++) {
        memcpy(list->hashes[list->count], hashes[i], HASH_LEN);
        list->hashes[list->count++][HASH_LEN - 1] = '\0';
    }
    log_line("SCHEDULER", "Worker %d reported %d cached binaries.", worker_id, list->count);
}
