#include "sched_internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* check whether scheduler's per-worker cache table says worker_id holds SHA-1 hash */
bool scheduler_worker_has_cached_hash(const SchedulerContext *ctx, int worker_id, const char *hash) {
    if (!ctx || !hash || hash[0] == '\0') return false;
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            WorkerCacheList *list = ctx->worker_caches[i];
            if (!list) return false;
            /* linear scan of cached hashes reported by this worker */
            for (int h = 0; h < list->count; h++) {
                if (strcmp(list->hashes[h], hash) == 0) {
                    return true;
                }
            }
            return false;
        }
    }
    return false;
}

/* record a binary SHA-1 hash as present on worker_id (lazy-allocating list on first use) */
void scheduler_worker_add_cached_hash(SchedulerContext *ctx, int worker_id, const char *hash) {
    if (!ctx || !hash || hash[0] == '\0') return;
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            if (!ctx->worker_caches[i]) {
                ctx->worker_caches[i] = calloc(1, sizeof(WorkerCacheList));
                if (!ctx->worker_caches[i]) return;
            }
            WorkerCacheList *list = ctx->worker_caches[i];
            /* skip if hash is already tracked */
            for (int h = 0; h < list->count; h++) {
                if (strcmp(list->hashes[h], hash) == 0) return;
            }
            if (list->count < MAX_CACHED_HASHES_PER_WORKER) {
                snprintf(list->hashes[list->count++], MAX_HASH_LEN, "%s", hash);
            }
            return;
        }
    }
}

/* drop a hash from worker_id's cache index (for example after MSG_WORKER_CACHE_MISS) */
void scheduler_worker_remove_cached_hash(SchedulerContext *ctx, int worker_id, const char *hash) {
    if (!ctx || !hash || hash[0] == '\0') return;
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            WorkerCacheList *list = ctx->worker_caches[i];
            if (!list) return;
            for (int h = 0; h < list->count; h++) {
                if (strcmp(list->hashes[h], hash) == 0) {
                    /* compact array left to fill removed slot */
                    for (int k = h; k < list->count - 1; k++) {
                        memcpy(list->hashes[k], list->hashes[k + 1], MAX_HASH_LEN);
                    }
                    list->count--;
                    return;
                }
            }
            return;
        }
    }
}

/* reset a worker's cached hash list (before replacing it with a fresh MSG_WORKER_CACHE_REPORT) */
void scheduler_worker_clear_cached_hashes(SchedulerContext *ctx, int worker_id) {
    if (!ctx) return;
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            if (ctx->worker_caches[i]) {
                ctx->worker_caches[i]->count = 0;
            }
            return;
        }
    }
}
