#include "sched_internal.h"
#include "log.h"
#include <stdio.h>
#include <string.h>
#include <arpa/inet.h>

/* drop one fresh copy of the template into the job queue; caller holds queue_lock */
static void spawn_cron_job(SchedulerContext *ctx, CronTemplate *tmpl, const char *binary_hash) {
    if (scheduler_pending_count(ctx) >= MAX_JOB_QUEUE) {
        log_line("SCHEDULER", "Cron %d: Job queue is full, skipping injection", tmpl->template_id);
        return;
    }
    JobInfo *j = scheduler_new_job(ctx);
    if (!j) return;

    tmpl->run_count++;
    snprintf(j->user, sizeof(j->user), "%s", tmpl->user);
    snprintf(j->binary_path, sizeof(j->binary_path), "%s", tmpl->binary_path);
    snprintf(j->binary_hash, sizeof(j->binary_hash), "%s", binary_hash);
    j->cores_req = tmpl->cores_req;
    j->ram_req_mb = tmpl->ram_req_mb;
    j->time_limit_sec = tmpl->time_limit_sec;
    j->prio = tmpl->prio;
    j->effective_prio = tmpl->prio;
    j->gpu_req = tmpl->gpu_req;
    j->is_preemptible = tmpl->is_preemptible;
    j->group_id = tmpl->group_id;
    j->state = JOB_STATE_QUEUED;
    j->queued_time = j->submit_time;
    j->is_cron_spawned = true;
    j->cron_template_id = tmpl->template_id;

    log_line("SCHEDULER", "Cron %d injected Job %d (run #%d)", tmpl->template_id, j->id, tmpl->run_count);

    char evt[128];
    snprintf(evt, sizeof(evt), "[Event] Cron %d injected Job %d (run #%d).",
             tmpl->template_id, j->id, tmpl->run_count);
    scheduler_broadcast_event_to_user(ctx, tmpl->user, j->id, evt);

    pthread_cond_signal(&ctx->schedule_cond);
}

/* save repeating cron template and immediately spawn its first job; caller holds queue_lock */
int scheduler_submit_cron_job(SchedulerContext *ctx, const JobSubmitReqPayload *req,
                              const char *user, const char *binary_hash, int group_id,
                              int cron_interval, JobSubmitRespPayload *resp_out) {
    if (ctx->num_cron_templates >= MAX_CRON_TEMPLATES) {
        if (resp_out) {
            resp_out->job_id = htonl(-1);
            resp_out->is_cron = true;
            resp_out->is_waiting = false;
            snprintf(resp_out->message, sizeof(resp_out->message), "Cron template table full");
        }
        return STATUS_ERR_QUEUE_FULL;
    }

    /* allocate and populate repeating cron template record */
    int tid = ctx->next_cron_template_id++;
    int tslot = ctx->num_cron_templates++;
    CronTemplate *tmpl = &ctx->cron_templates[tslot];
    memset(tmpl, 0, sizeof(*tmpl));
    tmpl->template_id = tid;
    tmpl->interval_sec = cron_interval;
    tmpl->run_count = 0;
    snprintf(tmpl->user, sizeof(tmpl->user), "%s", user);
    snprintf(tmpl->binary_path, sizeof(tmpl->binary_path), "%s", req->binary_path);
    snprintf(tmpl->source_dir, sizeof(tmpl->source_dir), "%.*s", MAX_PATH_LEN - 1, req->client_cwd);

    /* decode job resource requirements from submission payload (with host-order fallback) */
    tmpl->cores_req = (int)ntohl(req->cores);
    if (tmpl->cores_req <= 0) tmpl->cores_req = req->cores;
    tmpl->ram_req_mb = (int)ntohl(req->ram_mb);
    if (tmpl->ram_req_mb <= 0) tmpl->ram_req_mb = req->ram_mb;
    tmpl->time_limit_sec = (int)ntohl(req->time_sec);
    if (tmpl->time_limit_sec <= 0) tmpl->time_limit_sec = req->time_sec;
    tmpl->prio = (int)ntohl(req->prio);
    if (tmpl->prio <= 0) tmpl->prio = req->prio;
    tmpl->gpu_req = (int)ntohl(req->gpu);
    if (tmpl->gpu_req < 0) tmpl->gpu_req = req->gpu;
    tmpl->is_preemptible = req->is_preemptible;
    tmpl->group_id = group_id;
    tmpl->active = true;
    tmpl->next_run = time(NULL) + cron_interval;

    log_line("SCHEDULER", "Cron template %d registered by %s (interval: %ds, command: %s)",
             tid, tmpl->user, tmpl->interval_sec, tmpl->binary_path);

    /* inject run #1 right away so user doesn't wait one full interval for first execution */
    spawn_cron_job(ctx, tmpl, binary_hash);

    if (resp_out) {
        resp_out->job_id = htonl(tid);
        resp_out->is_cron = true;
        resp_out->is_waiting = false;
        snprintf(resp_out->message, sizeof(resp_out->message), "Cron template registered. Template ID: %d", tid);
    }
    return STATUS_OK;
}

/* deactivate cron template so no future jobs spawn (already-queued/running jobs continue) */
int scheduler_cancel_cron(SchedulerContext *ctx, int template_id, const char *username, char *msg_out, size_t msg_len) {
    if (!ctx) return -1;
    pthread_mutex_lock(&ctx->queue_lock);

    CronTemplate *found = NULL;
    for (int i = 0; i < ctx->num_cron_templates; i++) {
        if (ctx->cron_templates[i].template_id == template_id) {
            found = &ctx->cron_templates[i];
            break;
        }
    }

    if (!found) {
        pthread_mutex_unlock(&ctx->queue_lock);
        if (msg_out) snprintf(msg_out, msg_len, "Cron template %d not found.", template_id);
        return STATUS_ERR_NOT_FOUND;
    }

    if (!found->active) {
        pthread_mutex_unlock(&ctx->queue_lock);
        if (msg_out) snprintf(msg_out, msg_len, "Cron template %d is already cancelled.", template_id);
        return STATUS_ERR_INVALID_REQ;
    }

    found->active = false;
    log_line("SCHEDULER", "Cron %d CANCELLED (requested by %s)", template_id, username ? username : found->user);

    if (msg_out) snprintf(msg_out, msg_len, "Cron template %d cancelled successfully.", template_id);
    pthread_mutex_unlock(&ctx->queue_lock);
    return STATUS_OK;
}

/* called each scheduler tick to enqueue fresh runs for any expired cron interval */
void scheduler_check_cron_templates(SchedulerContext *ctx) {
    if (!ctx) return;
    time_t now = time(NULL);

    pthread_mutex_lock(&ctx->queue_lock);
    int count = ctx->num_cron_templates;
    pthread_mutex_unlock(&ctx->queue_lock);

    for (int t = 0; t < count; t++) {
        CronTemplate *tmpl = &ctx->cron_templates[t];
        char path[MAX_PATH_LEN];
        char dir[MAX_PATH_LEN];

        pthread_mutex_lock(&ctx->queue_lock);
        bool due = tmpl->active && now >= tmpl->next_run;
        if (due) {
            snprintf(path, sizeof(path), "%s", tmpl->binary_path);
            snprintf(dir, sizeof(dir), "%s", tmpl->source_dir);
        }
        pthread_mutex_unlock(&ctx->queue_lock);
        if (!due) continue;

        /* re-read the program outside the lock so each copy uses its current content */
        BinBlob *blob = scheduler_blob_load(path, dir);

        pthread_mutex_lock(&ctx->queue_lock);
        if (tmpl->active) {
            spawn_cron_job(ctx, tmpl, blob ? blob->hash : "");
            /* keep the original rhythm, but never try to catch up on missed runs */
            tmpl->next_run += tmpl->interval_sec;
            if (tmpl->next_run <= now) tmpl->next_run = now + tmpl->interval_sec;
        }
        pthread_mutex_unlock(&ctx->queue_lock);
        scheduler_blob_release(blob);
    }
}
