#include "sched_internal.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <arpa/inet.h>

/* lookup for job_id in scheduler job table (caller holds queue_lock) */
JobInfo *scheduler_find_job(SchedulerContext *ctx, int job_id) {
    /* ids are handed out in table order, so the slot is almost always id - 1 */
    if (job_id > 0 && job_id <= ctx->queue_count && ctx->queue[job_id - 1].id == job_id) {
        return &ctx->queue[job_id - 1];
    }
    for (int i = 0; i < ctx->queue_count; i++) {
        if (ctx->queue[i].id == job_id) {
            return &ctx->queue[i];
        }
    }
    return NULL;
}

bool scheduler_job_is_finished(JobState st) {
    return st == JOB_STATE_COMPLETED || st == JOB_STATE_FAILED ||
           st == JOB_STATE_CANCELLED || st == JOB_STATE_FAILED_PERMANENT;
}

/* the bounded queue is the jobs still waiting to start (QUEUED or WAITING) */
int scheduler_pending_count(const SchedulerContext *ctx) {
    int pending = 0;
    for (int i = 0; i < ctx->queue_count; i++) {
        JobState st = ctx->queue[i].state;
        if (st == JOB_STATE_QUEUED || st == JOB_STATE_WAITING) pending++;
    }
    return pending;
}

/* append a zeroed record with the next job id, growing the table when needed.
 * growing moves the table, so never hold a JobInfo pointer across this call */
JobInfo *scheduler_new_job(SchedulerContext *ctx) {
    if (ctx->queue_count >= ctx->queue_cap) {
        int cap = ctx->queue_cap * 2;
        JobInfo *grown = realloc(ctx->queue, (size_t)cap * sizeof(JobInfo));
        if (!grown) return NULL;
        ctx->queue = grown;
        ctx->queue_cap = cap;
    }

    JobInfo *j = &ctx->queue[ctx->queue_count++];
    memset(j, 0, sizeof(*j));
    j->id = ctx->next_job_id++;
    j->submit_time = time(NULL);
    return j;
}

/* put a job back to QUEUED after a rescue, migration or preemption (never rejected) */
void scheduler_requeue_job(JobInfo *job) {
    job->state = JOB_STATE_QUEUED;
    job->assigned_worker_id = 0;
    job->worker_pid = 0;
    job->migrating = false;
    /* aging counts time spent waiting, so the clock restarts here */
    job->queued_time = time(NULL);
    job->effective_prio = job->prio;
    job->current_ram_mb = 0;
    job->page_faults = 0;
    job->cpu_time_sec = 0;
}

/* fill a rejection reply and name the user in the log */
static int reject_submit(JobSubmitRespPayload *resp_out, const char *user, int status, const char *reason) {
    log_line("SCHEDULER", "Submission by %s rejected (%s)", user, reason);
    if (resp_out) {
        resp_out->job_id = htonl(-1);
        resp_out->is_cron = false;
        resp_out->is_waiting = false;
        snprintf(resp_out->message, sizeof(resp_out->message), "%s", reason);
    }
    return status;
}

/* accept a new job submission, validate queue/deps/cron rules, enqueue or reject immediately */
int scheduler_submit_job(SchedulerContext *ctx, const JobSubmitReqPayload *req, const char *user, JobSubmitRespPayload *resp_out) {
    /* content hash of the program, empty when it runs by path */
    char binary_hash[MAX_HASH_LEN];
    snprintf(binary_hash, sizeof(binary_hash), "%.*s", MAX_HASH_LEN - 1, req->binary_hash);

    pthread_mutex_lock(&ctx->queue_lock);
    int status = STATUS_OK;
    int *resolved_deps = NULL;

    /* fail fast with QUEUE_FULL once MAX_JOB_QUEUE (1024) jobs are waiting */
    if (scheduler_pending_count(ctx) >= MAX_JOB_QUEUE) {
        status = reject_submit(resp_out, user, STATUS_ERR_QUEUE_FULL, "QUEUE_FULL");
        goto done;
    }

    /* unpack optional group, dependency count, and cron repeat interval */
    int group_id = (int)ntohl(req->group_id);
    if (group_id <= 0 && (int)req->group_id > 0) group_id = req->group_id;
    if (group_id < 0) group_id = 0;

    int raw_deps_count = (int)ntohl(req->num_dependencies);
    if (raw_deps_count < 0 || raw_deps_count > MAX_DEPENDENCIES) {
        if (req->num_dependencies > 0 && req->num_dependencies <= MAX_DEPENDENCIES)
            raw_deps_count = req->num_dependencies;
        else
            raw_deps_count = 0;
    }

    int cron_interval = (int)ntohl(req->cron_interval_sec);
    if (cron_interval <= 0 && (int)req->cron_interval_sec > 0) cron_interval = req->cron_interval_sec;
    if (cron_interval < 0) cron_interval = 0;

    /* repeating -every jobs cannot be combined with -depends-on */
    if (cron_interval > 0 && raw_deps_count > 0) {
        status = reject_submit(resp_out, user, STATUS_ERR_INVALID_REQ, "Cannot combine -every with -depends-on");
        goto done;
    }

    /* delegate periodic submissions to cron handler while keeping lock held */
    if (cron_interval > 0) {
        status = scheduler_submit_cron_job(ctx, req, user, binary_hash, group_id, cron_interval, resp_out);
        goto done;
    }

    /* expand any gN group deps into concrete parent job IDs */
    char dep_err[128] = {0};
    int num_resolved = scheduler_resolve_job_deps(ctx, req, raw_deps_count, &resolved_deps, dep_err, sizeof(dep_err));
    if (num_resolved < 0) {
        status = reject_submit(resp_out, user, STATUS_ERR_INVALID_REQ, dep_err);
        goto done;
    }

    int cores = (int)ntohl(req->cores);
    if (cores > 100000 && (int)req->cores > 0 && (int)req->cores <= 100000) cores = req->cores;
    if (cores <= 0) cores = req->cores;

    int ram = (int)ntohl(req->ram_mb);
    if (ram <= 0 || (ram > 10000000 && (int)req->ram_mb > 0 && (int)req->ram_mb <= 10000000)) ram = req->ram_mb;

    int time_sec = (int)ntohl(req->time_sec);
    if (time_sec <= 0 || (time_sec > 10000000 && (int)req->time_sec > 0 && (int)req->time_sec <= 10000000)) time_sec = req->time_sec;

    int prio = (int)ntohl(req->prio);
    if (prio < 1 || prio > 3) {
        if (req->prio >= 1 && req->prio <= 3) prio = req->prio;
        else prio = 2;
    }

    int gpu = (int)ntohl(req->gpu);
    if (gpu < 0 || (gpu > 10000 && (int)req->gpu >= 0 && (int)req->gpu <= 10000)) gpu = req->gpu;
    if (gpu < 0) gpu = 0;

    /* negative requests would corrupt the resource accounting */
    if (cores < 0 || ram < 0) {
        status = reject_submit(resp_out, user, STATUS_ERR_INVALID_REQ, "Resource values must not be negative");
        goto done;
    }

    /* allocate next job slot and populate resource requirements */
    JobInfo *j = scheduler_new_job(ctx);
    if (!j) {
        status = reject_submit(resp_out, user, STATUS_ERR_GENERIC, "Scheduler out of memory");
        goto done;
    }

    snprintf(j->user, sizeof(j->user), "%s", user);
    snprintf(j->binary_path, sizeof(j->binary_path), "%.*s", MAX_PATH_LEN - 1, req->binary_path);
    snprintf(j->binary_hash, sizeof(j->binary_hash), "%s", binary_hash);
    j->cores_req = cores;
    j->ram_req_mb = ram;
    j->time_limit_sec = time_sec;
    j->prio = prio;
    j->effective_prio = prio;
    j->gpu_req = gpu;
    j->is_preemptible = req->is_preemptible;
    j->group_id = group_id;
    j->num_dependencies = num_resolved;
    j->depends_on = resolved_deps;
    resolved_deps = NULL; /* owned by the job now */

    /* pick initial state based on parent dependency outcomes: CANCELLED, QUEUED, or WAITING */
    bool any_dep_failed = false;
    int failed_dep_id = 0;
    bool all_deps_completed = true;

    for (int i = 0; i < num_resolved; i++) {
        JobInfo *dep = scheduler_find_job(ctx, j->depends_on[i]);
        if (!dep || dep->state == JOB_STATE_FAILED || dep->state == JOB_STATE_FAILED_PERMANENT || dep->state == JOB_STATE_CANCELLED) {
            any_dep_failed = true;
            failed_dep_id = j->depends_on[i];
            all_deps_completed = false;
            break;
        }
        if (dep->state != JOB_STATE_COMPLETED) {
            all_deps_completed = false;
        }
    }

    if (resp_out) {
        resp_out->job_id = htonl(j->id);
        resp_out->is_cron = false;
        resp_out->is_waiting = false;
    }

    if (any_dep_failed) {
        /* at least one parent already failed/cancelled -> submit directly as CANCELLED */
        j->state = JOB_STATE_CANCELLED;
        j->end_time = time(NULL);
        snprintf(j->diagnosis, sizeof(j->diagnosis), "Dependency Job %d failed", failed_dep_id);
        log_line("SCHEDULER", "Job %d SUBMITTED by %s as CANCELLED (dependency Job %d failed)", j->id, j->user, failed_dep_id);
        char evt[256];
        snprintf(evt, sizeof(evt), "[Event] Job %d CANCELLED (dependency Job %d failed).", j->id, failed_dep_id);
        scheduler_broadcast_event_to_user(ctx, j->user, j->id, evt);
        if (resp_out) {
            snprintf(resp_out->message, sizeof(resp_out->message), "Job %d submitted as CANCELLED (dependency Job %d failed)", j->id, failed_dep_id);
        }
    } else if (all_deps_completed) {
        /* no unresolved parents -> ready to schedule immediately */
        j->state = JOB_STATE_QUEUED;
        j->queued_time = time(NULL);
        if (num_resolved > 0) {
            log_line("SCHEDULER", "Job %d SUBMITTED by %s (dependencies satisfied -> QUEUED)", j->id, j->user);
        } else {
            log_line("SCHEDULER", "Job %d SUBMITTED by %s", j->id, j->user);
        }
        if (resp_out) {
            snprintf(resp_out->message, sizeof(resp_out->message), "Job %d submitted.", j->id);
        }
    } else {
        /* parents still queued or running -> park in WAITING until they finish */
        j->state = JOB_STATE_WAITING;
        log_line("SCHEDULER", "Job %d SUBMITTED by %s (WAITING on dependencies)", j->id, j->user);
        if (resp_out) {
            resp_out->is_waiting = true;
            if (num_resolved == 1) {
                snprintf(resp_out->message, sizeof(resp_out->message), "WAITING on Job %d", j->depends_on[0]);
            } else {
                char list_buf[96] = "";
                for (int d = 0; d < num_resolved && d < 6; d++) {
                    char tmp[16];
                    snprintf(tmp, sizeof(tmp), "%s%d", (d > 0 ? ", " : ""), j->depends_on[d]);
                    strncat(list_buf, tmp, sizeof(list_buf) - strlen(list_buf) - 1);
                }
                snprintf(resp_out->message, sizeof(resp_out->message), "WAITING on Jobs %s%s",
                         list_buf, num_resolved > 6 ? ", ..." : "");
            }
        }
    }

    /* wake scheduler engine thread to dispatch if workers have free slots */
    pthread_cond_signal(&ctx->schedule_cond);

done:
    free(resolved_deps);
    pthread_mutex_unlock(&ctx->queue_lock);
    return status;
}
