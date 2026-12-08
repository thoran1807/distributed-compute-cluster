/* One registered worker: decode its reports and update the cluster state. */
#include "scheduler.h"
#include "socket_helper.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>

static void handle_heartbeat(SchedulerContext *ctx, int worker_id, const void *payload, uint32_t len) {
    const HeartbeatPayload *beat = payload;
    uint32_t load = from_be32(beat->cpu_load);
    uint32_t count = from_be32(beat->job_count);

    pthread_mutex_lock(&ctx->workers_lock);
    WorkerInfo *w = scheduler_find_worker(ctx, worker_id);
    if (w) {
        w->last_heartbeat_ms = monotonic_ms();
        w->cpu_load = load <= 100 ? (int)load : 100;
        if (w->state == WORKER_STATE_SUSPECTED) {
            w->state = WORKER_STATE_ALIVE;
            log_line("SCHEDULER", "Worker %d -> ALIVE (heartbeat received)", worker_id);
            char evt[128];
            snprintf(evt, sizeof(evt), "[Event] Worker %d ALIVE again.", worker_id);
            scheduler_notify_worker_owners(ctx, worker_id, evt);
        }
    }
    pthread_mutex_unlock(&ctx->workers_lock);

    if (count <= (len - sizeof(*beat)) / sizeof(TelemetryItem)) {
        const TelemetryItem *items = (const TelemetryItem *)(beat + 1);
        pthread_mutex_lock(&ctx->queue_lock);
        for (uint32_t i = 0; i < count; i++) {
            JobInfo *job = scheduler_find_job(ctx, (int)from_be32(items[i].job_id));
            if (!job || job->state != JOB_STATE_RUNNING || job->assigned_worker_id != worker_id) {
                continue;
            }
            job->current_ram_mb = from_be32(items[i].current_ram_mb);
            job->page_faults = from_be64(items[i].page_faults);
            job->cpu_time_ms = from_be64(items[i].cpu_time_ms);
            if (job->current_ram_mb > job->peak_ram_mb) job->peak_ram_mb = job->current_ram_mb;
        }
        pthread_mutex_unlock(&ctx->queue_lock);
    }

    scheduler_trigger_scheduling(ctx);
}

/* stop assigning work to a worker that wants to leave */
static void handle_drain(SchedulerContext *ctx, int worker_id, int fd) {
    pthread_mutex_lock(&ctx->workers_lock);
    WorkerInfo *w = scheduler_find_worker(ctx, worker_id);
    if (w && w->state != WORKER_STATE_DEAD && w->state != WORKER_STATE_DRAINING) {
        log_line("SCHEDULER", "Worker %d %s -> DRAINING", worker_id, worker_state_str(w->state));
        w->state = WORKER_STATE_DRAINING;
        char evt[128];
        snprintf(evt, sizeof(evt),
                 "[Event] Worker %d DRAINING (no new jobs, running jobs will finish).", worker_id);
        scheduler_notify_worker_owners(ctx, worker_id, evt);
    }
    /* queued behind any dispatch already decided, so the worker misses none */
    scheduler_conn_send(fd, MSG_WORKER_DRAIN_ACK, STATUS_OK, NULL, 0);
    pthread_mutex_unlock(&ctx->workers_lock);
    scheduler_trigger_scheduling(ctx);
}

/* the worker lost a program we thought it had: queue the job again, free of charge */
static void handle_cache_miss(SchedulerContext *ctx, int worker_id, CacheMissPayload *miss) {
    int job_id = (int)from_be32(miss->job_id);
    miss->hash[sizeof(miss->hash) - 1] = '\0';
    log_line("SCHEDULER", "Worker %d reported cache miss for Job %d (hash: %s).",
             worker_id, job_id, miss->hash);

    pthread_mutex_lock(&ctx->workers_lock);
    scheduler_worker_remove_cached_hash(ctx, worker_id, miss->hash);

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (job && job->state == JOB_STATE_RUNNING && job->assigned_worker_id == worker_id) {
        WorkerInfo *w = scheduler_find_worker(ctx, worker_id);
        if (w) scheduler_credit_worker_resources(w, job);
        scheduler_requeue_job(job);
        log_line("SCHEDULER", "Job %d RUNNING -> QUEUED (cache miss, no attempt used)", job_id);
    }
    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);
    scheduler_trigger_scheduling(ctx);
}

void scheduler_handle_worker_session(SchedulerContext *ctx, int worker_id, int fd) {
    MsgHeader hdr;
    void *payload = NULL;

    while (ctx->running && recv_msg(fd, &hdr, &payload, MAX_WORKER_BYTES) > 0) {
        uint32_t len = hdr.payload_len;

        switch (hdr.msg_type) {
            case MSG_WORKER_HEARTBEAT:
                if (len >= sizeof(HeartbeatPayload)) handle_heartbeat(ctx, worker_id, payload, len);
                break;
            case MSG_WORKER_JOB_OUTPUT:
                if (len >= sizeof(IdPayload)) {
                    const IdPayload *out = payload;
                    scheduler_publish_output(ctx, worker_id, (int)from_be32(out->id),
                                             (const char *)(out + 1), len - (uint32_t)sizeof(*out));
                }
                break;
            case MSG_WORKER_CHECKPOINT:
                if (len >= sizeof(CheckpointPayload)) {
                    const CheckpointPayload *cp = payload;
                    scheduler_store_checkpoint(ctx, worker_id, (int)from_be32(cp->job_id),
                                               (int)from_be32(cp->checkpoint_num), cp + 1,
                                               len - (uint32_t)sizeof(*cp));
                }
                break;
            case MSG_WORKER_JOB_FINISHED:
                if (len >= sizeof(JobResultPayload)) {
                    scheduler_handle_job_result(ctx, worker_id, payload);
                }
                break;
            case MSG_WORKER_JOB_STOPPED:
                if (len >= sizeof(StoppedPayload)) {
                    const StoppedPayload *stop = payload;
                    scheduler_handle_job_stopped(ctx, worker_id, (int)from_be32(stop->job_id),
                                                 from_be32(stop->peak_ram_mb));
                }
                break;
            case MSG_WORKER_CACHE_REPORT:
                pthread_mutex_lock(&ctx->workers_lock);
                scheduler_apply_cache_report(ctx, worker_id, payload, len / HASH_LEN);
                pthread_mutex_unlock(&ctx->workers_lock);
                break;
            case MSG_WORKER_CACHE_MISS:
                if (len >= sizeof(CacheMissPayload)) handle_cache_miss(ctx, worker_id, payload);
                break;
            case MSG_WORKER_DRAIN_NOTIFY:
                handle_drain(ctx, worker_id, fd);
                break;
            default:
                break;
        }

        free(payload);
        payload = NULL;
    }

    free(payload);
    scheduler_remove_worker(ctx, worker_id);
}
