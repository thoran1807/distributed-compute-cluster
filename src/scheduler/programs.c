/*
 * Uploaded programs, held in memory and keyed by SHA-1. Identical uploads share one copy, and
 * the bytes a worker receives always match the hash even if the user rebuilds the file.
 */
#include "scheduler.h"
#include "sha1.h"
#include <stdlib.h>
#include <string.h>

#define MAX_STORE_BYTES (4ULL * MAX_PROGRAM_BYTES)

static Program *programs;
static uint64_t stored_bytes;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

static Program *find_locked(const char *hash) {
    Program *p = programs;
    while (p && strcmp(p->hash, hash) != 0) p = p->next;
    return p;
}

/* returns a referenced copy, or NULL when the store is full */
Program *scheduler_program_add(const void *data, uint32_t size) {
    char hash[HASH_LEN];
    sha1_buffer(data, size, hash);

    pthread_mutex_lock(&lock);
    Program *p = find_locked(hash);
    if (!p && stored_bytes + size <= MAX_STORE_BYTES) {
        p = calloc(1, sizeof(*p));
        if (p && (p->data = malloc(size))) {
            memcpy(p->hash, hash, sizeof(hash));
            memcpy(p->data, data, size);
            p->size = size;
            p->next = programs;
            programs = p;
            stored_bytes += size;
        } else {
            free(p);
            p = NULL;
        }
    }
    if (p) p->refs++;
    pthread_mutex_unlock(&lock);
    return p;
}

Program *scheduler_program_get(const char *hash) {
    pthread_mutex_lock(&lock);
    Program *p = find_locked(hash);
    if (p) p->refs++;
    pthread_mutex_unlock(&lock);
    return p;
}

void scheduler_program_release(Program *p) {
    if (!p) return;
    pthread_mutex_lock(&lock);
    p->refs--;
    pthread_mutex_unlock(&lock);
}

static bool still_needed(const SchedulerContext *ctx, const char *hash) {
    for (int i = 0; i < ctx->queue_count; i++) {
        const JobInfo *job = &ctx->queue[i];
        if (!scheduler_job_is_finished(job->state) && strcmp(job->binary_hash, hash) == 0) {
            return true;
        }
    }
    for (int i = 0; i < ctx->num_cron_templates; i++) {
        const CronTemplate *t = &ctx->cron_templates[i];
        if (t->active && strcmp(t->spec.binary_hash, hash) == 0) return true;
    }
    return false;
}

/* free programs that no unfinished job, cron template or queued frame refers to */
void scheduler_program_collect(SchedulerContext *ctx) {
    pthread_mutex_lock(&ctx->queue_lock);
    pthread_mutex_lock(&lock);

    for (Program **link = &programs; *link;) {
        Program *p = *link;
        if (p->refs > 0 || still_needed(ctx, p->hash)) {
            link = &p->next;
            continue;
        }
        *link = p->next;
        stored_bytes -= p->size;
        free(p->data);
        free(p);
    }

    pthread_mutex_unlock(&lock);
    pthread_mutex_unlock(&ctx->queue_lock);
}
