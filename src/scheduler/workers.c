#include "scheduler.h"
#include "log.h"
#include <stdlib.h>
#include <stdio.h>
#include <string.h>

/* return freed cores/RAM/GPU back to worker pool and clamp to physical totals */
void scheduler_credit_worker_resources(WorkerInfo *w, const JobInfo *job) {
    if (!w || !job) return;
    w->cores_free += job->cores_req;
    if (w->cores_free > w->cores_total) w->cores_free = w->cores_total;
    w->ram_free_mb += job->ram_req_mb;
    if (w->ram_free_mb > w->ram_total_mb) w->ram_free_mb = w->ram_total_mb;
    w->gpu_free += job->gpu_req;
    if (w->gpu_free > w->gpu_total) w->gpu_free = w->gpu_total;
    if (w->running_jobs > 0) w->running_jobs--;
}

/* look up a worker struct by its numeric worker ID (caller holds workers_lock) */
WorkerInfo *scheduler_find_worker(SchedulerContext *ctx, int worker_id) {
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            return &ctx->workers[i];
        }
    }
    return NULL;
}

/* tell only the users whose jobs are running on this worker, caller holds workers_lock */
void scheduler_notify_worker_owners(SchedulerContext *ctx, int worker_id, const char *text) {
    pthread_mutex_lock(&ctx->queue_lock);
    for (int i = 0; i < ctx->queue_count; i++) {
        JobInfo *j = &ctx->queue[i];
        if (j->state != JOB_STATE_RUNNING || j->assigned_worker_id != worker_id) continue;

        /* one message per user even when they own several jobs there */
        bool already = false;
        for (int k = 0; k < i && !already; k++) {
            already = ctx->queue[k].state == JOB_STATE_RUNNING &&
                      ctx->queue[k].assigned_worker_id == worker_id &&
                      strcmp(ctx->queue[k].user, j->user) == 0;
        }
        if (!already) scheduler_notify_user(ctx, j->user, text);
    }
    pthread_mutex_unlock(&ctx->queue_lock);
}

/* add a worker, reply with its id, and return that id, or -1 if it cannot be accepted */
int scheduler_register_worker(SchedulerContext *ctx, int sock_fd, const RegisterPayload *req,
                              size_t req_len) {
    int cores = (int)from_be32(req->cores);
    int ram_mb = (int)from_be32(req->ram_mb);
    int gpu = (int)from_be32(req->gpu);
    uint32_t cached = from_be32(req->cached_count);
    if (cores < 1 || cores > MAX_CORES || ram_mb < 1 || ram_mb > MAX_RAM_MB ||
        gpu < 0 || gpu > MAX_GPUS || cached > MAX_CACHE_ENTRIES ||
        req_len < sizeof(*req) + (size_t)cached * HASH_LEN) {
        log_line("SCHEDULER", "Rejected a worker registration with invalid values");
        return -1;
    }

    pthread_mutex_lock(&ctx->workers_lock);

    /* when the table is full, reuse a DEAD entry */
    int slot = -1;
    if (ctx->num_workers < MAX_WORKERS) {
        slot = ctx->num_workers++;
    } else {
        for (int i = 0; i < ctx->num_workers && slot < 0; i++) {
            if (ctx->workers[i].state == WORKER_STATE_DEAD && ctx->workers[i].sock_fd < 0) slot = i;
        }
    }
    if (slot < 0) {
        pthread_mutex_unlock(&ctx->workers_lock);
        return -1;
    }
    if (ctx->worker_caches[slot]) ctx->worker_caches[slot]->count = 0;

    int id = ctx->next_worker_id++;
    ctx->workers[slot] = (WorkerInfo){
        .id = id,
        .state = WORKER_STATE_ALIVE,
        .cores_total = cores, .cores_free = cores,
        .ram_total_mb = ram_mb, .ram_free_mb = ram_mb,
        .gpu_total = gpu, .gpu_free = gpu,
        .last_heartbeat_ms = monotonic_ms(),
        .sock_fd = sock_fd,
    };
    log_line("SCHEDULER", "Worker %d connected. Cores: %d, RAM: %dMB, GPU: %d", id, cores, ram_mb, gpu);

    /* the id reply is queued before any dispatch can be */
    IdPayload resp = { to_be32((uint32_t)id) };
    scheduler_conn_send(sock_fd, MSG_WORKER_REGISTER_RESP, STATUS_OK, &resp, sizeof(resp));

    /* a reconnecting worker lists its cache here, before it can be chosen for a job */
    if (cached > 0) {
        scheduler_apply_cache_report(ctx, id, (const char (*)[HASH_LEN])(req + 1), cached);
    }

    pthread_mutex_unlock(&ctx->workers_lock);
    scheduler_trigger_scheduling(ctx);
    return id;
}

/* rescue running jobs off a DEAD worker (requeue always works, even if the queue is full) */
static void scheduler_handle_worker_death(SchedulerContext *ctx, int worker_id) {
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);

    /* a dead worker holds nothing any more */
    WorkerInfo *w = scheduler_find_worker(ctx, worker_id);
    if (w) {
        w->cores_free = w->cores_total;
        w->ram_free_mb = w->ram_total_mb;
        w->gpu_free = w->gpu_total;
        w->running_jobs = 0;
    }

    for (int i = 0; i < ctx->queue_count; i++) {
        JobInfo *job = &ctx->queue[i];

        /* kill confirmations from this worker will never arrive now */
        if (job->stop_pending_worker_id == worker_id) {
            job->stop_pending_worker_id = 0;
            if (scheduler_job_is_finished(job->state)) scheduler_close_job_data(ctx, job->id);
        }

        if (job->state != JOB_STATE_RUNNING || job->assigned_worker_id != worker_id) continue;

        if (job->migrating) {
            /* the user asked to move it, so no attempt is charged */
            scheduler_requeue_job(job);
            job->migrated_from_worker_id = worker_id;
            log_line("SCHEDULER", "Job %d RUNNING -> QUEUED (migrating Worker %d died)", job->id, worker_id);
            char evt[192];
            snprintf(evt, sizeof(evt), "[Event] Job %d stopped on Worker %d and moved back to QUEUED; it resumes from checkpoint #%d.",
                     job->id, worker_id, job->checkpoint_num);
            scheduler_notify_user(ctx, job->user, evt);
            continue;
        }

        job->attempts++;
        if (job->attempts >= MAX_RETRY_ATTEMPTS) {
            /* exhausted all retry attempts -> mark permanently failed and cascade DAG */
            job->state = JOB_STATE_FAILED_PERMANENT;
            snprintf(job->diagnosis, sizeof(job->diagnosis), "Worker %d died (exceeded %d retries)",
                     worker_id, MAX_RETRY_ATTEMPTS);
            log_line("SCHEDULER", "Job %d RUNNING -> LOST -> FAILED_PERMANENT", job->id);
            char evt[128];
            snprintf(evt, sizeof(evt), "[Event] Job %d FAILED_PERMANENT (exceeded %d retries).",
                     job->id, MAX_RETRY_ATTEMPTS);
            scheduler_notify_user(ctx, job->user, evt);
            scheduler_close_job_data(ctx, job->id);
            scheduler_check_dependencies(ctx, job->id, JOB_STATE_FAILED_PERMANENT);
        } else {
            /* requeue on remaining healthy workers (retains latest checkpoint for seamless resume) */
            scheduler_requeue_job(job);
            log_line("SCHEDULER", "Job %d RUNNING -> LOST -> QUEUED", job->id);
            char evt[128];
            snprintf(evt, sizeof(evt), "[Event] Job %d (attempt %d) moved back to QUEUED.",
                     job->id, job->attempts);
            scheduler_notify_user(ctx, job->user, evt);
        }
    }
    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);
    scheduler_trigger_scheduling(ctx);
}

/* handle worker TCP socket close: distinguish clean post-drain disconnect vs sudden crash */
void scheduler_remove_worker(SchedulerContext *ctx, int worker_id) {
    bool became_dead = false;
    pthread_mutex_lock(&ctx->workers_lock);
    WorkerInfo *w = scheduler_find_worker(ctx, worker_id);
    if (w) {
        w->sock_fd = -1; /* the connection thread closes the descriptor itself */
        if (w->state == WORKER_STATE_DRAINING && w->running_jobs == 0) {
            /* drained down to 0 jobs cleanly -> no crash warning or job rescue needed */
            w->state = WORKER_STATE_DEAD;
            log_line("SCHEDULER", "Worker %d DRAINING -> DEAD (drain complete, disconnected cleanly)", worker_id);
        } else if (w->state != WORKER_STATE_DEAD) {
            /* a dropped connection walks the same states as missed heartbeats */
            char evt[128];
            if (w->state == WORKER_STATE_ALIVE) {
                log_line("SCHEDULER", "Worker %d -> SUSPECTED (connection dropped)", worker_id);
                snprintf(evt, sizeof(evt), "[Event] WARNING: Worker %d SUSPECTED (missed heartbeat).", worker_id);
                scheduler_notify_worker_owners(ctx, worker_id, evt);
            }
            w->state = WORKER_STATE_DEAD;
            became_dead = true;
            log_line("SCHEDULER", "Worker %d -> DEAD (connection dropped)", worker_id);
            snprintf(evt, sizeof(evt), "[Event] WARNING: Worker %d DEAD.", worker_id);
            scheduler_notify_worker_owners(ctx, worker_id, evt);
        }
    }
    pthread_mutex_unlock(&ctx->workers_lock);

    /* rescue after releasing workers_lock, the helper takes both locks in order */
    if (became_dead) {
        scheduler_handle_worker_death(ctx, worker_id);
    }
    scheduler_trigger_scheduling(ctx);
}

/* sweep heartbeats periodically (1 miss -> SUSPECTED, 3 misses ~6s -> DEAD) */
void scheduler_check_worker_heartbeats(SchedulerContext *ctx) {
    uint64_t now = monotonic_ms();

    /* collect dead IDs under workers_lock, then run job rescue afterwards */
    int dead_worker_ids[MAX_WORKERS];
    int num_dead = 0;

    pthread_mutex_lock(&ctx->workers_lock);
    for (int i = 0; i < ctx->num_workers; i++) {
        WorkerInfo *w = &ctx->workers[i];
        if (w->state == WORKER_STATE_DEAD) continue;

        uint64_t elapsed = now > w->last_heartbeat_ms ? now - w->last_heartbeat_ms : 0;
        int missed = elapsed > HEARTBEAT_GRACE_MS
                         ? (int)((elapsed - HEARTBEAT_GRACE_MS) / (HEARTBEAT_INTERVAL_SEC * 1000))
                         : 0;

        if (missed >= HEARTBEAT_DEAD_MISSES) {
            /* 3 consecutive missed heartbeats (~6s) -> mark DEAD and cut the socket */
            w->state = WORKER_STATE_DEAD;
            log_line("SCHEDULER", "Worker %d -> DEAD (3 missed heartbeats)", w->id);

            char evt[128];
            snprintf(evt, sizeof(evt), "[Event] WARNING: Worker %d DEAD.", w->id);
            scheduler_notify_worker_owners(ctx, w->id, evt);

            /* shutdown wakes the session thread blocked in recv, which then closes it */
            if (w->sock_fd >= 0) scheduler_conn_shutdown(w->sock_fd);
            dead_worker_ids[num_dead++] = w->id;
        } else if (missed >= 1 && w->state == WORKER_STATE_ALIVE) {
            /* 1-2 missed heartbeats -> mark SUSPECTED so new jobs skip this worker */
            w->state = WORKER_STATE_SUSPECTED;
            log_line("SCHEDULER", "Worker %d -> SUSPECTED (missed heartbeat)", w->id);

            char evt[128];
            snprintf(evt, sizeof(evt), "[Event] WARNING: Worker %d SUSPECTED (missed heartbeat).", w->id);
            scheduler_notify_worker_owners(ctx, w->id, evt);
        }
    }
    pthread_mutex_unlock(&ctx->workers_lock);

    for (int d = 0; d < num_dead; d++) {
        scheduler_handle_worker_death(ctx, dead_worker_ids[d]);
    }
}
