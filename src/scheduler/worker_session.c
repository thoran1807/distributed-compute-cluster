#include "sched_internal.h"
#include "socket_helper.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <arpa/inet.h>

/* per-worker session loop: read heartbeats, status updates, log chunks, checkpoints, and cache events */
void scheduler_handle_worker_session(SchedulerContext *ctx, int worker_id, int sock_fd) {
    MsgHeader hdr;
    void *payload = NULL;

    while (ctx->running) {
        int res = recv_msg(sock_fd, &hdr, &payload);
        if (res <= 0) {
            /* socket closed or errored out -> exit loop and clean up worker below */
            break;
        }

        switch (hdr.msg_type) {
            case MSG_WORKER_HEARTBEAT: {
                /* reset missed heartbeat counter, store CPU load, and promote SUSPECTED back to ALIVE */
                if (payload && hdr.payload_len >= sizeof(WorkerHeartbeatPayload)) {
                    WorkerHeartbeatPayload *hb = (WorkerHeartbeatPayload *)payload;
                    pthread_mutex_lock(&ctx->workers_lock);
                    WorkerInfo *w = scheduler_find_worker_by_id(ctx, worker_id);
                    if (w) {
                        w->last_heartbeat_ms = monotonic_ms();
                        w->missed_heartbeats = 0;
                        int cpu = ntohl(hb->cpu_load);
                        w->cpu_load = (cpu >= 0 && cpu <= 100) ? cpu : hb->cpu_load;
                        if (w->state == WORKER_STATE_SUSPECTED) {
                            w->state = WORKER_STATE_ALIVE;
                            log_line("SCHEDULER", "Worker %d -> ALIVE (heartbeat received)", worker_id);
                            char evt[128];
                            snprintf(evt, sizeof(evt), "[Event] Worker %d ALIVE again.", worker_id);
                            scheduler_notify_worker_owners(ctx, worker_id, evt);
                        }
                    }
                    pthread_mutex_unlock(&ctx->workers_lock);

                    /* update per-job live RSS, page faults, CPU time, and peak RAM watermark */
                    int rcount = ntohl(hb->running_jobs_count);
                    if (rcount > 0 && rcount <= 1024 &&
                        hdr.payload_len >= sizeof(WorkerHeartbeatPayload) + (size_t)rcount * sizeof(JobTelemetryItem)) {
                        JobTelemetryItem *items = (JobTelemetryItem *)((char *)payload + sizeof(WorkerHeartbeatPayload));
                        pthread_mutex_lock(&ctx->queue_lock);
                        for (int k = 0; k < rcount; k++) {
                            int jid = ntohl(items[k].job_id);
                            if (jid <= 0) jid = items[k].job_id;
                            JobInfo *j = scheduler_find_job(ctx, jid);
                            if (j && j->state == JOB_STATE_RUNNING && j->assigned_worker_id == worker_id) {
                                j->current_ram_mb = ntohl(items[k].telemetry.current_ram_mb);
                                j->page_faults = be64toh(items[k].telemetry.page_faults);
                                j->cpu_time_sec = items[k].telemetry.cpu_time_sec;
                                if (j->current_ram_mb > j->peak_ram_mb) {
                                    j->peak_ram_mb = j->current_ram_mb;
                                }
                            }
                        }
                        pthread_mutex_unlock(&ctx->queue_lock);
                    }

                    scheduler_trigger_scheduling(ctx);
                }
                break;
            }
            case MSG_WORKER_JOB_STATUS_UPDATE: {
                /* worker finished/failed/cancelled a job -> update queue state and unlock DAG dependents */
                if (payload && hdr.payload_len >= sizeof(JobStatusUpdatePayload)) {
                    JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
                    scheduler_handle_job_completion(ctx, worker_id, upd);
                }
                break;
            }
            case MSG_WORKER_JOB_OUTPUT: {
                /* append streamed output into 64 KB job ring buffer and push live to '-f' tail clients */
                if (payload && hdr.payload_len >= sizeof(JobOutputPayload)) {
                    JobOutputPayload *out_p = (JobOutputPayload *)payload;
                    int jid = (int)ntohl(out_p->job_id);
                    if (jid <= 0) jid = out_p->job_id;
                    uint32_t clen = ntohl(out_p->chunk_len);
                    if (clen <= hdr.payload_len - sizeof(JobOutputPayload)) {
                        const char *chunk = (const char *)payload + sizeof(JobOutputPayload);
                        scheduler_publish_job_output(ctx, jid, chunk, clen);
                    }
                }
                break;
            }
            case MSG_WORKER_DRAIN_NOTIFY: {
                /* worker initiated graceful drain -> stop assigning it any new jobs */
                pthread_mutex_lock(&ctx->workers_lock);
                WorkerInfo *w = scheduler_find_worker_by_id(ctx, worker_id);
                if (w && w->state != WORKER_STATE_DEAD && w->state != WORKER_STATE_DRAINING) {
                    log_line("SCHEDULER", "Worker %d %s -> DRAINING", worker_id, worker_state_str(w->state));
                    w->state = WORKER_STATE_DRAINING;
                    char evt[128];
                    snprintf(evt, sizeof(evt), "[Event] Worker %d DRAINING (no new jobs, running jobs will finish).", worker_id);
                    scheduler_notify_worker_owners(ctx, worker_id, evt);
                }
                /* queued behind any dispatch already decided, so the worker misses none */
                scheduler_conn_send(sock_fd, MSG_WORKER_DRAIN_ACK, STATUS_OK, NULL, 0);
                pthread_mutex_unlock(&ctx->workers_lock);
                scheduler_trigger_scheduling(ctx);
                break;
            }
            case MSG_WORKER_CACHE_REPORT: {
                /* refresh scheduler's view of which SHA-1 binaries live on this worker */
                pthread_mutex_lock(&ctx->workers_lock);
                WorkerInfo *w = scheduler_find_worker_by_id(ctx, worker_id);
                if (w && w->skip_next_report) {
                    w->skip_next_report = false; /* same list already arrived with registration */
                } else if (w && payload) {
                    scheduler_apply_cache_report(ctx, worker_id, payload, hdr.payload_len);
                }
                pthread_mutex_unlock(&ctx->workers_lock);
                break;
            }
            case MSG_WORKER_CACHE_MISS: {
                /* cached binary vanished on worker disk -> drop hash from index and requeue without penalty */
                if (payload && hdr.payload_len >= sizeof(WorkerCacheMissPayload)) {
                    WorkerCacheMissPayload *mp = (WorkerCacheMissPayload *)payload;
                    int jid = ntohl(mp->job_id);
                    if (jid <= 0) jid = mp->job_id;
                    log_line("SCHEDULER", "Worker %d reported cache miss for Job %d (hash: %s).",
                             worker_id, jid, mp->binary_hash);
                    mp->binary_hash[sizeof(mp->binary_hash) - 1] = '\0';
                    pthread_mutex_lock(&ctx->workers_lock);
                    scheduler_worker_remove_cached_hash(ctx, worker_id, mp->binary_hash);
                    WorkerInfo *w = scheduler_find_worker_by_id(ctx, worker_id);

                    /* credit resources back and requeue so next dispatch attaches raw binary bytes */
                    pthread_mutex_lock(&ctx->queue_lock);
                    JobInfo *j = scheduler_find_job(ctx, jid);
                    if (j && j->state == JOB_STATE_RUNNING && j->assigned_worker_id == worker_id) {
                        j->state = JOB_STATE_QUEUED;
                        j->assigned_worker_id = -1;
                        j->migrating = false;
                        if (w) {
                            scheduler_credit_worker_resources(w, j);
                        }
                        log_line("SCHEDULER", "Job %d RUNNING -> QUEUED (cache miss, no attempt used)", jid);
                    }
                    pthread_mutex_unlock(&ctx->queue_lock);
                    pthread_mutex_unlock(&ctx->workers_lock);
                    scheduler_trigger_scheduling(ctx);
                }
                break;
            }
            case MSG_WORKER_CHECKPOINT_DATA: {
                /* save job checkpoint payload sent by the worker that currently owns the job */
                if (payload && hdr.payload_len >= sizeof(WorkerCheckpointDataPayload)) {
                    WorkerCheckpointDataPayload *cp = (WorkerCheckpointDataPayload *)payload;
                    int jid = ntohl(cp->job_id);
                    int cp_num = ntohl(cp->checkpoint_num);
                    uint32_t cp_sz = ntohl(cp->checkpoint_size);

                    pthread_mutex_lock(&ctx->queue_lock);
                    JobInfo *j = scheduler_find_job(ctx, jid);
                    bool owner = j && ((j->state == JOB_STATE_RUNNING && j->assigned_worker_id == worker_id) ||
                                       j->stop_pending_worker_id == worker_id);
                    pthread_mutex_unlock(&ctx->queue_lock);

                    /* a stale copy elsewhere must never overwrite the live job's progress */
                    if (owner && cp_sz <= hdr.payload_len - sizeof(WorkerCheckpointDataPayload)) {
                        const char *data = (const char *)payload + sizeof(WorkerCheckpointDataPayload);
                        if (scheduler_store_checkpoint(ctx, jid, cp_num, data, cp_sz) == 0) {
                            JobStatusRespPayload st;
                            scheduler_get_job_status(ctx, jid, &st);
                            log_line("SCHEDULER", "Job %d: checkpoint #%d received (%u bytes) from Worker %d",
                                     jid, (int)ntohl(st.latest_checkpoint_num), cp_sz, worker_id);
                        }
                    }
                }
                break;
            }
            case MSG_WORKER_JOB_STOPPED: {
                /* the old copy is gone and its last checkpoint already arrived */
                if (payload && hdr.payload_len >= sizeof(JobStoppedPayload)) {
                    JobStoppedPayload *sp = (JobStoppedPayload *)payload;
                    scheduler_handle_job_stopped(ctx, worker_id, ntohl(sp->job_id), ntohl(sp->peak_ram_mb));
                }
                break;
            }

            default:
                break;
        }

        if (payload) {
            free(payload);
            payload = NULL;
        }
    }

    if (payload) free(payload);
    /* mark worker dead (or clean drain exit) and rescue any still-running jobs */
    scheduler_remove_worker(ctx, worker_id);
}
