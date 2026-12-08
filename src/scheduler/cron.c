/* Recurring jobs: a template that adds a fresh copy of a job every interval. */
#include "scheduler.h"
#include "log.h"
#include <stdio.h>
#include <string.h>

/* caller holds queue_lock */
static void spawn_run(SchedulerContext *ctx, CronTemplate *tmpl) {
    if (scheduler_pending_count(ctx) >= MAX_JOB_QUEUE) {
        log_line("SCHEDULER", "Cron %d: Job queue is full, skipping injection", tmpl->template_id);
        return;
    }
    JobInfo *job = scheduler_new_job(ctx, tmpl->user, &tmpl->spec);
    if (!job) return;

    tmpl->run_count++;
    log_line("SCHEDULER", "Cron %d injected Job %d (run #%d)",
             tmpl->template_id, job->id, tmpl->run_count);
    char evt[128];
    snprintf(evt, sizeof(evt), "[Event] Cron %d injected Job %d (run #%d).",
             tmpl->template_id, job->id, tmpl->run_count);
    scheduler_notify_user(ctx, tmpl->user, evt);
}

StatusCode scheduler_add_cron(SchedulerContext *ctx, const char *user, const JobSpec *spec,
                              int interval, SubmitRespPayload *resp) {
    resp->is_cron = 1;
    if (ctx->num_cron_templates >= MAX_CRON_TEMPLATES) {
        snprintf(resp->message, sizeof(resp->message), "Cron template table full");
        return STATUS_ERR_QUEUE_FULL;
    }

    CronTemplate *tmpl = &ctx->cron_templates[ctx->num_cron_templates++];
    memset(tmpl, 0, sizeof(*tmpl));
    tmpl->template_id = ctx->num_cron_templates;
    tmpl->interval_sec = interval;
    snprintf(tmpl->user, sizeof(tmpl->user), "%s", user);
    tmpl->spec = *spec;
    tmpl->active = true;
    tmpl->next_run = time(NULL) + interval;

    log_line("SCHEDULER", "Cron template %d registered by %s (interval: %ds, command: %s)",
             tmpl->template_id, tmpl->user, interval, tmpl->spec.command);
    spawn_run(ctx, tmpl);       /* the first run starts now, not one interval from now */

    resp->id = to_be32((uint32_t)tmpl->template_id);
    snprintf(resp->message, sizeof(resp->message), "Cron template registered.");
    return STATUS_OK;
}

/* stop future runs; jobs already created keep going */
StatusCode scheduler_cancel_cron(SchedulerContext *ctx, int template_id, const char *username,
                                 char *msg, size_t msg_len) {
    StatusCode status = STATUS_OK;
    pthread_mutex_lock(&ctx->queue_lock);

    if (template_id < 1 || template_id > ctx->num_cron_templates) {
        status = STATUS_ERR_NOT_FOUND;
        snprintf(msg, msg_len, "Cron template %d not found.", template_id);
    } else if (!ctx->cron_templates[template_id - 1].active) {
        status = STATUS_ERR_INVALID_REQ;
        snprintf(msg, msg_len, "Cron template %d is already cancelled.", template_id);
    } else {
        ctx->cron_templates[template_id - 1].active = false;
        log_line("SCHEDULER", "Cron %d CANCELLED (requested by %s)", template_id, username);
        snprintf(msg, msg_len, "Cron template %d cancelled successfully.", template_id);
    }

    pthread_mutex_unlock(&ctx->queue_lock);
    return status;
}

void scheduler_check_cron_templates(SchedulerContext *ctx) {
    time_t now = time(NULL);
    pthread_mutex_lock(&ctx->queue_lock);

    for (int i = 0; i < ctx->num_cron_templates; i++) {
        CronTemplate *tmpl = &ctx->cron_templates[i];
        if (!tmpl->active || now < tmpl->next_run) continue;

        spawn_run(ctx, tmpl);
        /* keep the original rhythm, but never try to catch up on missed runs */
        tmpl->next_run += tmpl->interval_sec;
        if (tmpl->next_run <= now) tmpl->next_run = now + tmpl->interval_sec;
    }

    pthread_mutex_unlock(&ctx->queue_lock);
}
