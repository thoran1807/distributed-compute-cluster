#include "sched_internal.h"
#include "log.h"
#include <stdio.h>
#include <string.h>
#include <arpa/inet.h>

/* populate a JobStatusRespPayload snapshot for client 'status <job_id>' queries */
int scheduler_get_job_status(SchedulerContext *ctx, int job_id, JobStatusRespPayload *resp_out) {
    if (!resp_out) return -1;
    memset(resp_out, 0, sizeof(*resp_out));

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *found = scheduler_find_job(ctx, job_id);
    if (!found) {
        pthread_mutex_unlock(&ctx->queue_lock);
        return STATUS_ERR_NOT_FOUND;
    }

    /* pack job state, resource requests, live telemetry, and checkpoint age */
    resp_out->job_id = htonl(found->id);
    resp_out->state = htonl(found->state);
    resp_out->assigned_worker_id = htonl(found->assigned_worker_id);
    snprintf(resp_out->user, sizeof(resp_out->user), "%s", found->user);
    resp_out->cores_req = htonl(found->cores_req);
    resp_out->ram_req_mb = htonl(found->ram_req_mb);
    resp_out->time_limit_sec = htonl(found->time_limit_sec);
    resp_out->prio = htonl(found->prio);
    resp_out->effective_prio = htonl(found->effective_prio);
    resp_out->gpu_req = htonl(found->gpu_req);
    resp_out->attempts = htonl(found->attempts);
    resp_out->current_ram_mb = htonl(found->current_ram_mb ? found->current_ram_mb : found->peak_ram_mb);
    resp_out->peak_ram_mb = htonl(found->peak_ram_mb);
    resp_out->page_faults = htobe64(found->page_faults);
    resp_out->cpu_time_sec = found->cpu_time_sec;
    resp_out->exit_code = htonl(found->exit_code);
    snprintf(resp_out->diagnosis, sizeof(resp_out->diagnosis), "%s", found->diagnosis);
    resp_out->latest_checkpoint_num = htonl(found->latest_checkpoint_num);
    resp_out->latest_checkpoint_size = htonl(found->latest_checkpoint_size);

    /* compute seconds since last checkpoint was received */
    time_t now = time(NULL);
    uint32_t cp_age = 0;
    if (found->latest_checkpoint_time > 0 && now >= found->latest_checkpoint_time) {
        cp_age = (uint32_t)(now - found->latest_checkpoint_time);
    }
    resp_out->latest_checkpoint_age_sec = htonl(cp_age);

    pthread_mutex_unlock(&ctx->queue_lock);
    return STATUS_OK;
}

/* cancel a non-terminal job, refund worker resources, kill running process, and cascade DAG */
int scheduler_cancel_job(SchedulerContext *ctx, int job_id, const char *username, char *msg_out, size_t msg_len) {
    if (!ctx) return -1;

    /* obey global lock hierarchy workers_lock -> queue_lock to prevent ABBA deadlock */
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        pthread_mutex_unlock(&ctx->queue_lock);
        pthread_mutex_unlock(&ctx->workers_lock);
        log_line("SCHEDULER", "Cancel of unknown Job %d requested by %s", job_id, username ? username : "?");
        if (msg_out) snprintf(msg_out, msg_len, "Job %d not found.", job_id);
        return STATUS_ERR_NOT_FOUND;
    }

    /* reject canceling jobs that already finished or were already cancelled */
    if (scheduler_job_is_finished(job->state)) {
        if (msg_out) snprintf(msg_out, msg_len, "Job %d is already %s.", job_id, job_state_str(job->state));
        pthread_mutex_unlock(&ctx->queue_lock);
        pthread_mutex_unlock(&ctx->workers_lock);
        return STATUS_ERR_INVALID_REQ;
    }

    const char *requester = username ? username : job->user;
    JobState previous = job->state;

    if (previous == JOB_STATE_RUNNING) {
        /* running job: credit reserved cores/RAM/GPU back and tell its worker to kill it */
        WorkerInfo *w = scheduler_find_worker_by_id(ctx, job->assigned_worker_id);
        if (w) {
            scheduler_credit_worker_resources(w, job);
            if (w->sock_fd >= 0) {
                JobKillPayload kp;
                kp.job_id = htonl(job_id);
                scheduler_conn_send(w->sock_fd, MSG_WORKER_JOB_KILL, STATUS_OK, &kp, sizeof(kp));
                job->stop_pending_worker_id = w->id;
            }
        }
    }

    job->state = JOB_STATE_CANCELLED;
    job->migrating = false;
    job->held_by_preemption = false;
    job->end_time = time(NULL);
    snprintf(job->diagnosis, sizeof(job->diagnosis), "Cancelled by user");

    log_line("SCHEDULER", "Job %d %s -> CANCELLED (%srequested by %s)", job_id, job_state_str(previous),
             previous == JOB_STATE_RUNNING ? "kill sent, " : "", requester);

    /* push cancellation event to owner (and requester if another client cancelled it) */
    char evt[256];
    snprintf(evt, sizeof(evt), "[Event] Job %d %s -> CANCELLED (requested by %s).",
             job_id, job_state_str(previous), requester);
    scheduler_broadcast_event_to_user(ctx, job->user, job_id, evt);
    if (strcmp(requester, job->user) != 0) {
        scheduler_broadcast_event_to_user(ctx, requester, job_id, evt);
    }

    /* followers of a running job get EOF once its last output has arrived */
    if (job->stop_pending_worker_id == 0) scheduler_notify_log_subscribers_eof(ctx, job_id);

    /* cascade cancel any downstream dependents and drop preemption holds if this was a P1 job */
    scheduler_check_dependencies_on_job_transition(ctx, job_id, JOB_STATE_CANCELLED);
    scheduler_release_preemption_holds(ctx, job_id);

    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);

    scheduler_trigger_scheduling(ctx);

    if (msg_out) snprintf(msg_out, msg_len, "Job %d cancelled successfully.", job_id);
    return STATUS_OK;
}

/* ask the worker to stop a RUNNING job; it is requeued when the worker confirms */
int scheduler_migrate_job(SchedulerContext *ctx, int job_id, const char *username, int *from_worker_id_out, int *checkpoint_seq_out, char *msg_out, size_t msg_len) {
    if (!ctx) return -1;
    const char *requester = username ? username : "?";

    /* obey global lock hierarchy workers_lock -> queue_lock */
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);

    int status = STATUS_OK;
    JobInfo *job = scheduler_find_job(ctx, job_id);
    WorkerInfo *w = NULL;
    if (!job) {
        status = STATUS_ERR_NOT_FOUND;
        if (msg_out) snprintf(msg_out, msg_len, "Job %d not found.", job_id);
    } else if (job->state != JOB_STATE_RUNNING) {
        status = STATUS_ERR_INVALID_REQ;
        if (msg_out) snprintf(msg_out, msg_len, "Job %d is not RUNNING (current state: %s).",
                             job_id, job_state_str(job->state));
    } else if (job->migrating) {
        status = STATUS_ERR_INVALID_REQ;
        if (msg_out) snprintf(msg_out, msg_len, "Job %d is already being migrated.", job_id);
    } else {
        w = scheduler_find_worker_by_id(ctx, job->assigned_worker_id);
        if (!w || w->sock_fd < 0) {
            status = STATUS_ERR_INVALID_REQ;
            if (msg_out) snprintf(msg_out, msg_len, "Worker %d of Job %d is unreachable.",
                                 job->assigned_worker_id, job_id);
        }
    }

    if (status != STATUS_OK) {
        pthread_mutex_unlock(&ctx->queue_lock);
        pthread_mutex_unlock(&ctx->workers_lock);
        log_line("SCHEDULER", "Migration of Job %d requested by %s rejected", job_id, requester);
        return status;
    }

    if (from_worker_id_out) *from_worker_id_out = w->id;
    if (checkpoint_seq_out) *checkpoint_seq_out = job->latest_checkpoint_num;

    /* SIGTERM -> up to 2s for a final checkpoint -> SIGKILL, all on the worker */
    job->migrating = true;
    JobMigrateCmdPayload mp;
    mp.job_id = htonl(job_id);
    scheduler_conn_send(w->sock_fd, MSG_WORKER_JOB_MIGRATE_CMD, STATUS_OK, &mp, sizeof(mp));

    log_line("SCHEDULER", "Job %d RUNNING: migration off Worker %d requested by %s",
             job_id, w->id, requester);
    if (msg_out) {
        snprintf(msg_out, msg_len, "Migrating Job %d off Worker %d. It will resume from checkpoint #%d.",
                 job_id, w->id, job->latest_checkpoint_num);
    }

    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);
    return STATUS_OK;
}

/* the worker confirmed a killed or migrated job is gone, its last checkpoint came first */
void scheduler_handle_job_stopped(SchedulerContext *ctx, int worker_id, int job_id, uint32_t peak_ram_mb) {
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);

    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (job && job->state == JOB_STATE_RUNNING && job->migrating && job->assigned_worker_id == worker_id) {
        /* migration complete: back to QUEUED without costing an attempt, avoid this worker next time */
        WorkerInfo *w = scheduler_find_worker_by_id(ctx, worker_id);
        if (w) scheduler_credit_worker_resources(w, job);
        scheduler_requeue_job(job);
        job->migrated_from_worker_id = worker_id;

        log_line("SCHEDULER", "Job %d RUNNING -> QUEUED (migrated off Worker %d, resumes from checkpoint #%d)",
                 job_id, worker_id, job->latest_checkpoint_num);
        char evt[256];
        snprintf(evt, sizeof(evt), "[Event] Job %d stopped on Worker %d and moved back to QUEUED; it resumes from checkpoint #%d.",
                 job_id, worker_id, job->latest_checkpoint_num);
        scheduler_broadcast_event_to_user(ctx, job->user, job_id, evt);
    } else if (job && job->stop_pending_worker_id == worker_id) {
        /* preempted job may run again now; cancelled job's followers can be released */
        job->stop_pending_worker_id = 0;
        if (scheduler_job_is_finished(job->state)) {
            if (peak_ram_mb > job->peak_ram_mb) job->peak_ram_mb = peak_ram_mb;
            scheduler_notify_log_subscribers_eof(ctx, job_id);
        }
    }

    ctx->schedule_epoch++;
    pthread_cond_signal(&ctx->schedule_cond);
    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);
}

/* process worker's terminal job report (COMPLETED / FAILED / CANCELLED) and trigger downstream DAG & resched */
void scheduler_handle_job_completion(SchedulerContext *ctx, int worker_id, const JobStatusUpdatePayload *update) {
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);

    int job_id = ntohl(update->job_id);
    if (job_id <= 0) job_id = update->job_id;

    JobState st = update->state;
    if (st < JOB_STATE_WAITING || st > JOB_STATE_FAILED_PERMANENT) {
        st = (JobState)ntohl(update->state);
    }

    /* only the worker currently running the job may finish it, anything else is stale */
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (job && job->state == JOB_STATE_RUNNING && scheduler_job_is_finished(st) &&
        !(job->assigned_worker_id > 0 && worker_id > 0 && job->assigned_worker_id != worker_id)) {
        /* return job's cores/RAM/GPU reservation back to worker's free pool */
        WorkerInfo *w = scheduler_find_worker_by_id(ctx, job->assigned_worker_id);
        if (w) scheduler_credit_worker_resources(w, job);

        /* record exit code, signal, peak RAM, diagnosis string, and push completion event */
        job->state = st;
        job->migrating = false;
        job->exit_code = ntohl(update->exit_code);
        job->term_signal = ntohl(update->term_signal);
        uint32_t peak = ntohl(update->peak_ram_mb);
        if (peak > job->peak_ram_mb) job->peak_ram_mb = peak;
        snprintf(job->diagnosis, sizeof(job->diagnosis), "%.*s", MAX_DIAGNOSIS_LEN - 1, update->diagnosis);
        job->end_time = time(NULL);

        char evt[512];
        if (job->state == JOB_STATE_COMPLETED) {
            log_line("SCHEDULER", "Job %d RUNNING -> COMPLETED (exit code 0)", job->id);
            snprintf(evt, sizeof(evt), "[Event] Job %d COMPLETED successfully.", job->id);
        } else if (job->state == JOB_STATE_CANCELLED) {
            log_line("SCHEDULER", "Job %d RUNNING -> CANCELLED (by Worker %d)", job->id, worker_id);
            snprintf(evt, sizeof(evt), "[Event] Job %d RUNNING -> CANCELLED.", job->id);
        } else {
            log_line("SCHEDULER", "Job %d RUNNING -> FAILED (Diagnosis: %s)",
                     job->id, job->diagnosis[0] ? job->diagnosis : "exit non-zero");
            snprintf(evt, sizeof(evt), "[Event] Job %d FAILED. Reason: %s.",
                     job->id, job->diagnosis[0] ? job->diagnosis : "failed");
        }
        scheduler_broadcast_event_to_user(ctx, job->user, job->id, evt);
        scheduler_notify_log_subscribers_eof(ctx, job->id);
        scheduler_check_dependencies_on_job_transition(ctx, job->id, job->state);
    }

    /* bump scheduling epoch and wake engine thread so freed resources schedule the next queued job */
    ctx->schedule_epoch++;
    pthread_cond_signal(&ctx->schedule_cond);
    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);
}
