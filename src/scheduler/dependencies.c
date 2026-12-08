#include "scheduler.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>

/* append id unless already listed (multiple flags may point to overlapping jobs) */
static void add_unique(int *deps, int *count, int id) {
    for (int r = 0; r < *count; r++) {
        if (deps[r] == id) return;
    }
    deps[(*count)++] = id;
}

/* expand group ids (given as negative numbers) and check that every parent exists. returns the
 * number of parents with a heap list in *deps_out, or -1 with err filled */
int scheduler_resolve_dependencies(SchedulerContext *ctx, const int *wanted, int num_wanted,
                                   int **deps_out, char *err_msg, size_t err_len) {
    int num_resolved = 0;
    *deps_out = NULL;
    if (num_wanted <= 0) return 0;

    /* a group can hold any number of jobs, size the list for every job we know */
    int *resolved = malloc((size_t)(ctx->queue_count + num_wanted) * sizeof(int));
    if (!resolved) {
        snprintf(err_msg, err_len, "Scheduler out of memory");
        return -1;
    }

    for (int i = 0; i < num_wanted; i++) {
        int dep_val = wanted[i];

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
                snprintf(err_msg, err_len, "Dependency group g%d does not exist", gid);
                free(resolved);
                return -1;
            }
        } else if (dep_val > 0) {
            /* positive value means explicit job id: confirm it exists and deduplicate */
            if (!scheduler_find_job(ctx, dep_val)) {
                snprintf(err_msg, err_len, "Dependency Job %d does not exist", dep_val);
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
void scheduler_check_dependencies(SchedulerContext *ctx, int finished_job_id, JobState new_state) {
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
                scheduler_notify_user(ctx, j->user, evt);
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
            const char *reason = (dep->state == JOB_STATE_CANCELLED) ? "cancelled" : "failed";
            snprintf(j->diagnosis, sizeof(j->diagnosis), "Dependency Job %d %s", dep->id, reason);
            log_line("SCHEDULER", "Job %d WAITING -> CANCELLED (dependency Job %d %s)", j->id, dep->id, reason);
            char evt[256];
            snprintf(evt, sizeof(evt), "[Event] Job %d CANCELLED (dependency Job %d %s).", j->id, dep->id, reason);
            scheduler_notify_user(ctx, j->user, evt);
            scheduler_close_job_data(ctx, j->id);
            break;
        }
    }
}
