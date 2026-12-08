/* Status queries, cancel, migrate, and what workers report about running jobs. */
#include "scheduler.h"
#include "log.h"
#include <stdio.h>
#include <string.h>

bool scheduler_get_job_status(SchedulerContext *ctx, int job_id, JobStatusPayload *resp) {
    pthread_mutex_lock(&ctx->queue_lock);
    const JobInfo *job = scheduler_find_job(ctx, job_id);
    if (job) {
        time_t age = job->checkpoint_time ? time(NULL) - job->checkpoint_time : 0;
        resp->state = to_be32(job->state);
        resp->worker_id = to_be32((uint32_t)job->assigned_worker_id);
        resp->ram_limit_mb = to_be32((uint32_t)job->ram_req_mb);
        resp->current_ram_mb = to_be32(job->current_ram_mb);
        resp->peak_ram_mb = to_be32(job->peak_ram_mb);
        resp->checkpoint_num = to_be32((uint32_t)job->checkpoint_num);
        resp->checkpoint_size = to_be32(job->checkpoint_size);
        resp->checkpoint_age_sec = to_be32(age > 0 ? (uint32_t)age : 0);
        resp->page_faults = to_be64(job->page_faults);
        resp->cpu_time_ms = to_be64(job->cpu_time_ms);
        snprintf(resp->user, sizeof(resp->user), "%s", job->user);
        snprintf(resp->diagnosis, sizeof(resp->diagnosis), "%s", job->diagnosis);
    }
    pthread_mutex_unlock(&ctx->queue_lock);
    return job != NULL;
}

static void lock_cluster(SchedulerContext *ctx) {
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);
}

static void unlock_cluster(SchedulerContext *ctx) {
    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);
}

StatusCode scheduler_cancel_job(SchedulerContext *ctx, int job_id, const char *username,
                                char *msg, size_t msg_len) {
    lock_cluster(ctx);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        unlock_cluster(ctx);
        log_line("SCHEDULER", "Cancel of unknown Job %d requested by %s", job_id, username);
        snprintf(msg, msg_len, "Job %d not found.", job_id);
        return STATUS_ERR_NOT_FOUND;
    }
    if (scheduler_job_is_finished(job->state)) {
        snprintf(msg, msg_len, "Job %d is already %s.", job_id, job_state_str(job->state));
        unlock_cluster(ctx);
        return STATUS_ERR_INVALID_REQ;
    }

    JobState previous = job->state;
    if (previous == JOB_STATE_RUNNING) {
        WorkerInfo *w = scheduler_find_worker(ctx, job->assigned_worker_id);
        if (w) {
            scheduler_credit_worker_resources(w, job);
            if (w->sock_fd >= 0) {
                IdPayload kill_order = { to_be32((uint32_t)job_id) };
                scheduler_conn_send(w->sock_fd, MSG_WORKER_JOB_KILL, STATUS_OK,
                                    &kill_order, sizeof(kill_order));
                job->stop_pending_worker_id = w->id;
            }
        }
    }

    job->state = JOB_STATE_CANCELLED;
    job->migrating = false;
    job->held_by_preemption = false;
    snprintf(job->diagnosis, sizeof(job->diagnosis), "Cancelled by user");

    log_line("SCHEDULER", "Job %d %s -> CANCELLED (%srequested by %s)", job_id,
             job_state_str(previous), previous == JOB_STATE_RUNNING ? "kill sent, " : "", username);

    char evt[160];
    snprintf(evt, sizeof(evt), "[Event] Job %d %s -> CANCELLED (requested by %s).",
             job_id, job_state_str(previous), username);
    scheduler_notify_user(ctx, job->user, evt);
    if (strcmp(username, job->user) != 0) scheduler_notify_user(ctx, username, evt);

    /* a job still being killed is closed once the worker has sent its last output */
    if (job->stop_pending_worker_id == 0) scheduler_close_job_data(ctx, job_id);

    scheduler_check_dependencies(ctx, job_id, JOB_STATE_CANCELLED);
    scheduler_release_preemption_holds(ctx, job_id);
    unlock_cluster(ctx);
    scheduler_trigger_scheduling(ctx);

    snprintf(msg, msg_len, "Job %d cancelled successfully.", job_id);
    return STATUS_OK;
}

/* ask the worker to stop a running job; it is queued again once the worker confirms */
StatusCode scheduler_migrate_job(SchedulerContext *ctx, int job_id, const char *username,
                                 char *msg, size_t msg_len) {
    StatusCode status = STATUS_ERR_INVALID_REQ;
    lock_cluster(ctx);

    JobInfo *job = scheduler_find_job(ctx, job_id);
    WorkerInfo *w = job ? scheduler_find_worker(ctx, job->assigned_worker_id) : NULL;

    if (!job) {
        status = STATUS_ERR_NOT_FOUND;
        snprintf(msg, msg_len, "Job %d not found.", job_id);
    } else if (job->state != JOB_STATE_RUNNING) {
        snprintf(msg, msg_len, "Job %d is not RUNNING (current state: %s).",
                 job_id, job_state_str(job->state));
    } else if (job->migrating) {
        snprintf(msg, msg_len, "Job %d is already being migrated.", job_id);
    } else if (!w || w->sock_fd < 0) {
        snprintf(msg, msg_len, "Worker %d of Job %d is unreachable.", job->assigned_worker_id, job_id);
    } else {
        job->migrating = true;
        IdPayload order = { to_be32((uint32_t)job_id) };
        scheduler_conn_send(w->sock_fd, MSG_WORKER_JOB_MIGRATE, STATUS_OK, &order, sizeof(order));
        log_line("SCHEDULER", "Job %d RUNNING: migration off Worker %d requested by %s",
                 job_id, w->id, username);
        snprintf(msg, msg_len, "Migrating Job %d off Worker %d. It will resume from checkpoint #%d.",
                 job_id, w->id, job->checkpoint_num);
        status = STATUS_OK;
    }

    unlock_cluster(ctx);
    if (status != STATUS_OK) {
        log_line("SCHEDULER", "Migration of Job %d requested by %s rejected", job_id, username);
    }
    return status;
}

/* the worker confirmed that a killed or migrated job is gone */
void scheduler_handle_job_stopped(SchedulerContext *ctx, int worker_id, int job_id,
                                  uint32_t peak_ram_mb) {
    lock_cluster(ctx);
    JobInfo *job = scheduler_find_job(ctx, job_id);

    if (job && job->state == JOB_STATE_RUNNING && job->migrating &&
        job->assigned_worker_id == worker_id) {
        /* migrating costs no retry attempt; prefer a different worker next time */
        WorkerInfo *w = scheduler_find_worker(ctx, worker_id);
        if (w) scheduler_credit_worker_resources(w, job);
        scheduler_requeue_job(job);
        job->migrated_from_worker_id = worker_id;

        log_line("SCHEDULER",
                 "Job %d RUNNING -> QUEUED (migrated off Worker %d, resumes from checkpoint #%d)",
                 job_id, worker_id, job->checkpoint_num);
        char evt[192];
        snprintf(evt, sizeof(evt),
                 "[Event] Job %d stopped on Worker %d and moved back to QUEUED; "
                 "it resumes from checkpoint #%d.", job_id, worker_id, job->checkpoint_num);
        scheduler_notify_user(ctx, job->user, evt);
    } else if (job && job->stop_pending_worker_id == worker_id) {
        /* a preempted job may run again; a cancelled one is now complete */
        job->stop_pending_worker_id = 0;
        if (scheduler_job_is_finished(job->state)) {
            if (peak_ram_mb > job->peak_ram_mb) job->peak_ram_mb = peak_ram_mb;
            scheduler_close_job_data(ctx, job_id);
        }
    }

    unlock_cluster(ctx);
    scheduler_trigger_scheduling(ctx);
}

void scheduler_handle_job_result(SchedulerContext *ctx, int worker_id,
                                 const JobResultPayload *result) {
    int job_id = (int)from_be32(result->job_id);
    JobState state = (JobState)from_be32(result->state);

    lock_cluster(ctx);
    JobInfo *job = scheduler_find_job(ctx, job_id);

    /* only the worker currently running a job may finish it, anything else is stale */
    if (job && job->state == JOB_STATE_RUNNING && job->assigned_worker_id == worker_id &&
        scheduler_job_is_finished(state)) {
        WorkerInfo *w = scheduler_find_worker(ctx, worker_id);
        if (w) scheduler_credit_worker_resources(w, job);

        job->state = state;
        job->migrating = false;
        uint32_t peak = from_be32(result->peak_ram_mb);
        if (peak > job->peak_ram_mb) job->peak_ram_mb = peak;
        snprintf(job->diagnosis, sizeof(job->diagnosis), "%.*s",
                 MAX_DIAGNOSIS_LEN - 1, result->diagnosis);

        char evt[MAX_DIAGNOSIS_LEN + 64];
        if (state == JOB_STATE_COMPLETED) {
            log_line("SCHEDULER", "Job %d RUNNING -> COMPLETED (exit code 0)", job_id);
            snprintf(evt, sizeof(evt), "[Event] Job %d COMPLETED successfully.", job_id);
        } else if (state == JOB_STATE_CANCELLED) {
            log_line("SCHEDULER", "Job %d RUNNING -> CANCELLED (by Worker %d)", job_id, worker_id);
            snprintf(evt, sizeof(evt), "[Event] Job %d RUNNING -> CANCELLED.", job_id);
        } else {
            const char *why = job->diagnosis[0] ? job->diagnosis : "failed";
            log_line("SCHEDULER", "Job %d RUNNING -> FAILED (Diagnosis: %s)", job_id, why);
            snprintf(evt, sizeof(evt), "[Event] Job %d FAILED. Reason: %s.", job_id, why);
        }
        scheduler_notify_user(ctx, job->user, evt);
        scheduler_close_job_data(ctx, job_id);
        scheduler_check_dependencies(ctx, job_id, state);
    }

    unlock_cluster(ctx);
    scheduler_trigger_scheduling(ctx);
}
