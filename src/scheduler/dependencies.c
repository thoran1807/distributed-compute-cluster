#include "sched_internal.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <arpa/inet.h>

/* append id unless already listed (multiple flags may point to overlapping jobs) */
static void add_unique(int *deps, int *count, int id) {
    for (int r = 0; r < *count; r++) {
        if (deps[r] == id) return;
    }
    deps[(*count)++] = id;
}

/* resolve job ids and group ids (gN -> negative ints) at submit time; caller holds queue_lock.
 * returns the number of parents and a heap list in *deps_out, or -1 with err_msg filled */
int scheduler_resolve_job_deps(SchedulerContext *ctx, const JobSubmitReqPayload *req,
                               int raw_deps_count, int **deps_out,
                               char *err_msg, size_t err_len) {
    int num_resolved = 0;
    *deps_out = NULL;
    if (raw_deps_count <= 0) return 0;

    /* a group can hold any number of jobs, size the list for every job we know */
    int *resolved = malloc((size_t)(ctx->queue_count + raw_deps_count) * sizeof(int));
    if (!resolved) {
        if (err_msg) snprintf(err_msg, err_len, "Scheduler out of memory");
        return -1;
    }

    for (int i = 0; i < raw_deps_count; i++) {
        int dep_val = (int)ntohl(req->depends_on[i]);
        if (dep_val == 0 && (int)req->depends_on[i] != 0) dep_val = req->depends_on[i];

        if (dep_val < 0) {
            /* negative encoded value means group dependency g<N>: expand into all jobs in group N */
            int gid = -dep_val;
            int found_in_group = 0;
            for (int k = 0; k < ctx->queue_count; k++) {
                if (ctx->queue[k].group_id == gid) {
                    found_in_group++;
                    add_unique(resolved, &num_resolved, ctx->queue[k].id);
                }
            }
            if (found_in_group == 0) {
                if (err_msg) {
                    snprintf(err_msg, err_len, "Dependency group g%d does not exist", gid);
                }
                free(resolved);
                return -1;
            }
        } else if (dep_val > 0) {
            /* positive value means explicit job id: confirm it exists and deduplicate */
            if (!scheduler_find_job(ctx, dep_val)) {
                if (err_msg) {
                    snprintf(err_msg, err_len, "Dependency Job %d does not exist", dep_val);
                }
                free(resolved);
                return -1;
            }
            add_unique(resolved, &num_resolved, dep_val);
        }
    }

    *deps_out = resolved;
    return num_resolved;
}

static bool depends_on(const JobInfo *j, int job_id) {
    for (int d = 0; d < j->num_dependencies; d++) {
        if (j->depends_on[d] == job_id) return true;
    }
    return false;
}

/* unlock WAITING jobs when all dependencies finish COMPLETED, or cascade-cancel downstream DAG on failure; caller holds queue_lock */
void scheduler_check_dependencies_on_job_transition(SchedulerContext *ctx, int finished_job_id, JobState new_state) {
    if (!ctx || finished_job_id <= 0) return;

    if (new_state == JOB_STATE_COMPLETED) {
        /* check every WAITING job that listed finished_job_id as a dependency */
        for (int i = 0; i < ctx->queue_count; i++) {
            JobInfo *j = &ctx->queue[i];
            if (j->state != JOB_STATE_WAITING || !depends_on(j, finished_job_id)) continue;

            /* only promote to QUEUED once every parent dependency has reached COMPLETED */
            bool all_completed = true;
            for (int d = 0; d < j->num_dependencies; d++) {
                JobInfo *dep = scheduler_find_job(ctx, j->depends_on[d]);
                if (!dep || dep->state != JOB_STATE_COMPLETED) {
                    all_completed = false;
                    break;
                }
            }

            if (all_completed) {
                j->state = JOB_STATE_QUEUED;
                j->queued_time = time(NULL);
                log_line("SCHEDULER", "Job %d WAITING -> QUEUED (dependency satisfied)", j->id);
                char evt[256];
                snprintf(evt, sizeof(evt), "[Event] Job %d moved from WAITING to QUEUED (dependency satisfied).", j->id);
                scheduler_broadcast_event_to_user(ctx, j->user, j->id, evt);
            }
        }
        return;
    }

    if (new_state != JOB_STATE_FAILED && new_state != JOB_STATE_FAILED_PERMANENT &&
        new_state != JOB_STATE_CANCELLED) {
        return;
    }

    /* a child always has a higher id than its parents, so one forward pass cancels the whole chain */
    for (int i = 0; i < ctx->queue_count; i++) {
        JobInfo *j = &ctx->queue[i];
        if (j->state != JOB_STATE_WAITING) continue;

        for (int d = 0; d < j->num_dependencies; d++) {
            JobInfo *dep = scheduler_find_job(ctx, j->depends_on[d]);
            if (!dep || (dep->state != JOB_STATE_FAILED && dep->state != JOB_STATE_FAILED_PERMANENT &&
                         dep->state != JOB_STATE_CANCELLED)) {
                continue;
            }

            j->state = JOB_STATE_CANCELLED;
            j->end_time = time(NULL);
            const char *reason = (dep->state == JOB_STATE_CANCELLED) ? "cancelled" : "failed";
            snprintf(j->diagnosis, sizeof(j->diagnosis), "Dependency Job %d %s", dep->id, reason);
            log_line("SCHEDULER", "Job %d WAITING -> CANCELLED (dependency Job %d %s)", j->id, dep->id, reason);
            char evt[256];
            snprintf(evt, sizeof(evt), "[Event] Job %d CANCELLED (dependency Job %d %s).", j->id, dep->id, reason);
            scheduler_broadcast_event_to_user(ctx, j->user, j->id, evt);
            scheduler_notify_log_subscribers_eof(ctx, j->id);
            break;
        }
    }
}
