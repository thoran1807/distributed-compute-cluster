/* The job table and submissions into it. */
#include "scheduler.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

JobInfo *scheduler_find_job(SchedulerContext *ctx, int job_id) {
    return job_id > 0 && job_id <= ctx->queue_count ? &ctx->queue[job_id - 1] : NULL;
}

bool scheduler_job_is_finished(JobState state) {
    return state == JOB_STATE_COMPLETED || state == JOB_STATE_FAILED ||
           state == JOB_STATE_CANCELLED || state == JOB_STATE_FAILED_PERMANENT;
}

/* the queue limit applies to jobs that have not started yet */
int scheduler_pending_count(const SchedulerContext *ctx) {
    int pending = 0;
    for (int i = 0; i < ctx->queue_count; i++) {
        JobState state = ctx->queue[i].state;
        if (state == JOB_STATE_QUEUED || state == JOB_STATE_WAITING) pending++;
    }
    return pending;
}

/* append a job with the next id. growing moves the table, so JobInfo pointers taken before
 * this call are invalid after it */
JobInfo *scheduler_new_job(SchedulerContext *ctx, const char *user, const JobSpec *spec) {
    if (ctx->queue_count >= ctx->queue_cap) {
        int cap = ctx->queue_cap * 2;
        JobInfo *grown = realloc(ctx->queue, (size_t)cap * sizeof(JobInfo));
        if (!grown) return NULL;
        ctx->queue = grown;
        ctx->queue_cap = cap;
    }

    JobInfo *job = &ctx->queue[ctx->queue_count++];
    memset(job, 0, sizeof(*job));
    job->id = ctx->queue_count;
    snprintf(job->user, sizeof(job->user), "%s", user);
    memcpy(job->command, spec->command, sizeof(job->command));
    memcpy(job->binary_hash, spec->binary_hash, sizeof(job->binary_hash));
    job->cores_req = spec->cores;
    job->ram_req_mb = spec->ram_mb;
    job->time_limit_sec = spec->time_limit_sec;
    job->gpu_req = spec->gpu;
    job->prio = job->effective_prio = spec->prio;
    job->is_preemptible = spec->preemptible;
    job->group_id = spec->group_id;
    job->state = JOB_STATE_QUEUED;
    job->queued_time = time(NULL);
    return job;
}

/* back to QUEUED after a rescue, migration or preemption; never subject to the queue limit */
void scheduler_requeue_job(JobInfo *job) {
    job->state = JOB_STATE_QUEUED;
    job->assigned_worker_id = 0;
    job->migrating = false;
    job->queued_time = time(NULL);      /* aging counts time spent waiting */
    job->effective_prio = job->prio;
    job->current_ram_mb = 0;
    job->page_faults = 0;
    job->cpu_time_ms = 0;
}

/* "WAITING on Jobs 1, 2, 3, ..." */
static void describe_waiting(const JobInfo *job, char *out, size_t len) {
    char list[96] = "";
    size_t used = 0;
    for (int i = 0; i < job->num_dependencies && i < 6; i++) {
        used += (size_t)snprintf(list + used, sizeof(list) - used, "%s%d",
                                 i ? ", " : "", job->depends_on[i]);
    }
    snprintf(out, len, "WAITING on Job%s %s%s", job->num_dependencies > 1 ? "s" : "", list,
             job->num_dependencies > 6 ? ", ..." : "");
}

/* decide where a new job starts: CANCELLED, QUEUED or WAITING on its parents */
static void place_new_job(SchedulerContext *ctx, JobInfo *job, SubmitRespPayload *resp) {
    int failed_parent = 0;
    bool all_completed = true;
    for (int i = 0; i < job->num_dependencies; i++) {
        const JobInfo *parent = scheduler_find_job(ctx, job->depends_on[i]);
        if (parent->state == JOB_STATE_COMPLETED) continue;
        all_completed = false;
        if (scheduler_job_is_finished(parent->state)) {
            failed_parent = parent->id;
            break;
        }
    }

    snprintf(resp->message, sizeof(resp->message), "Job %d submitted.", job->id);
    if (failed_parent) {
        job->state = JOB_STATE_CANCELLED;
        snprintf(job->diagnosis, sizeof(job->diagnosis), "Dependency Job %d failed", failed_parent);
        log_line("SCHEDULER", "Job %d SUBMITTED by %s as CANCELLED (dependency Job %d failed)",
                 job->id, job->user, failed_parent);
        char evt[128];
        snprintf(evt, sizeof(evt), "[Event] Job %d CANCELLED (dependency Job %d failed).",
                 job->id, failed_parent);
        scheduler_notify_user(ctx, job->user, evt);
        snprintf(resp->message, sizeof(resp->message),
                 "Job %d submitted as CANCELLED (dependency Job %d failed)", job->id, failed_parent);
    } else if (all_completed) {
        log_line("SCHEDULER", "Job %d SUBMITTED by %s%s", job->id, job->user,
                 job->num_dependencies ? " (dependencies satisfied -> QUEUED)" : "");
    } else {
        job->state = JOB_STATE_WAITING;
        resp->is_waiting = 1;
        log_line("SCHEDULER", "Job %d SUBMITTED by %s (WAITING on dependencies)", job->id, job->user);
        describe_waiting(job, resp->message, sizeof(resp->message));
    }
}

static StatusCode reject(SubmitRespPayload *resp, const char *user, StatusCode status,
                         const char *reason) {
    log_line("SCHEDULER", "Submission by %s rejected (%s)", user, reason);
    snprintf(resp->message, sizeof(resp->message), "%s", reason);
    return status;
}

StatusCode scheduler_submit_job(SchedulerContext *ctx, const char *user, const JobSpec *spec,
                                const int *wanted, int num_wanted, int cron_interval,
                                SubmitRespPayload *resp) {
    StatusCode status = STATUS_OK;
    int *deps = NULL;
    char error[128];

    pthread_mutex_lock(&ctx->queue_lock);
    if (scheduler_pending_count(ctx) >= MAX_JOB_QUEUE) {
        status = reject(resp, user, STATUS_ERR_QUEUE_FULL, "QUEUE_FULL");
        goto done;
    }
    if (cron_interval > 0) {
        status = scheduler_add_cron(ctx, user, spec, cron_interval, resp);
        goto done;
    }

    int num_deps = scheduler_resolve_dependencies(ctx, wanted, num_wanted, &deps,
                                                  error, sizeof(error));
    if (num_deps < 0) {
        status = reject(resp, user, STATUS_ERR_INVALID_REQ, error);
        goto done;
    }

    JobInfo *job = scheduler_new_job(ctx, user, spec);
    if (!job) {
        status = reject(resp, user, STATUS_ERR_GENERIC, "Scheduler out of memory");
        goto done;
    }
    job->depends_on = deps;
    job->num_dependencies = num_deps;
    deps = NULL;        /* owned by the job now */

    resp->id = to_be32((uint32_t)job->id);
    place_new_job(ctx, job, resp);

done:
    pthread_mutex_unlock(&ctx->queue_lock);
    free(deps);
    scheduler_trigger_scheduling(ctx);
    return status;
}
