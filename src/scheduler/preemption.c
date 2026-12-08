#include "sched_internal.h"
#include <stdlib.h>
#include <string.h>

/* rank candidate victims: lowest priority first (3 before 2), then most recently submitted */
static int victim_compare(const void *a, const void *b) {
    const JobInfo *j1 = *(const JobInfo * const *)a;
    const JobInfo *j2 = *(const JobInfo * const *)b;

    if (j1->prio != j2->prio) {
        return j2->prio - j1->prio;
    }

    if (j1->submit_time != j2->submit_time) {
        return (j2->submit_time > j1->submit_time) ? 1 : -1;
    }

    return j2->id - j1->id;
}

/* rank target workers: fewest kills -> cached binary -> lower CPU load -> fewer jobs left -> lower ID */
static bool preemption_worker_is_better(const SchedulerContext *ctx,
                                        const WorkerInfo *a, const WorkerInfo *b,
                                        const char *binary_hash,
                                        int a_victims, int b_victims) {
    /* (a) kill as little work as possible */
    if (a_victims != b_victims) return a_victims < b_victims;

    /* (b) prefer worker that already has the P1 binary cached */
    bool a_cached = (binary_hash && binary_hash[0] != '\0') &&
                    scheduler_worker_has_cached_hash(ctx, a->id, binary_hash);
    bool b_cached = (binary_hash && binary_hash[0] != '\0') &&
                    scheduler_worker_has_cached_hash(ctx, b->id, binary_hash);
    if (a_cached && !b_cached) return true;
    if (!a_cached && b_cached) return false;

    /* (c) prefer lower CPU load */
    if (a->cpu_load < b->cpu_load) return true;
    if (a->cpu_load > b->cpu_load) return false;

    /* (d) prefer leaving fewer jobs still running on that worker */
    int a_left = a->running_jobs - a_victims;
    int b_left = b->running_jobs - b_victims;
    if (a_left != b_left) return a_left < b_left;

    /* (e) deterministic lower worker ID tiebreaker */
    return a->id < b->id;
}

static bool fits(const JobInfo *p1, int cores, int ram, int gpu) {
    return cores >= p1->cores_req && ram >= p1->ram_req_mb && gpu >= p1->gpu_req;
}

/* choose the smallest set of preemptible jobs on wi that makes room, returns its size or 0 */
static int select_victims(const SchedulerContext *ctx, const JobInfo *p1_job,
                          const WorkerInfo *wi, const JobInfo **chosen) {
    /* collect running preemptible jobs on this worker */
    const JobInfo *candidates[MAX_JOB_QUEUE];
    int num_candidates = 0;
    for (int q = 0; q < ctx->queue_count && num_candidates < MAX_JOB_QUEUE; q++) {
        const JobInfo *cand = &ctx->queue[q];
        /* only strictly lower priority, otherwise two jobs could evict each other forever */
        if (cand->state == JOB_STATE_RUNNING && cand->assigned_worker_id == wi->id &&
            cand->is_preemptible && !cand->migrating && cand->prio > p1_job->prio) {
            candidates[num_candidates++] = cand;
        }
    }
    if (num_candidates == 0) return 0;

    /* sort victims lowest-priority-first / newest-first */
    qsort(candidates, num_candidates, sizeof(const JobInfo *), victim_compare);

    /* take victims in that order until the P1 job fits */
    int cores = wi->cores_free, ram = wi->ram_free_mb, gpu = wi->gpu_free;
    int n = 0;
    while (n < num_candidates && !fits(p1_job, cores, ram, gpu)) {
        cores += candidates[n]->cores_req;
        ram += candidates[n]->ram_req_mb;
        gpu += candidates[n]->gpu_req;
        chosen[n] = candidates[n];
        n++;
    }
    if (!fits(p1_job, cores, ram, gpu)) return 0;

    /* "no more than needed": spare any earlier pick whose resources turn out to be surplus */
    for (int k = n - 2; k >= 0; k--) {
        const JobInfo *v = chosen[k];
        if (fits(p1_job, cores - v->cores_req, ram - v->ram_req_mb, gpu - v->gpu_req)) {
            cores -= v->cores_req;
            ram -= v->ram_req_mb;
            gpu -= v->gpu_req;
            memmove(&chosen[k], &chosen[k + 1], (size_t)(n - k - 1) * sizeof(chosen[0]));
            n--;
        }
    }
    return n;
}

/* pick a worker and minimal preemptible victim subset to make room for an unplaceable P1 job */
int scheduler_find_preemption_candidate(const SchedulerContext *ctx,
                                        const JobInfo *p1_job,
                                        WorkerInfo **out_worker,
                                        int *out_victims,
                                        int *out_num_victims) {
    if (!ctx || !p1_job || !out_worker || !out_victims || !out_num_victims) return 0;

    /* pass 0 avoids migrating back onto origin worker; pass 1 falls back if nowhere else can host it */
    for (int allow_migrated_origin = 0; allow_migrated_origin <= (p1_job->migrated_from_worker_id > 0 ? 1 : 0); allow_migrated_origin++) {
        WorkerInfo *best_worker = NULL;
        int best_num_victims = 0;

        for (int w = 0; w < ctx->num_workers; w++) {
            WorkerInfo *wi = (WorkerInfo *)&ctx->workers[w];
            /* skip SUSPECTED, DEAD, DRAINING and disconnected workers */
            if (wi->state != WORKER_STATE_ALIVE || wi->sock_fd < 0) continue;
            if (!allow_migrated_origin && p1_job->migrated_from_worker_id > 0 &&
                wi->id == p1_job->migrated_from_worker_id) {
                continue;
            }

            /* worker's total hardware must fit P1 job even after preempting victims */
            if (!fits(p1_job, wi->cores_total, wi->ram_total_mb, wi->gpu_total)) continue;

            const JobInfo *chosen[MAX_JOB_QUEUE];
            int n = select_victims(ctx, p1_job, wi, chosen);
            if (n == 0) continue;

            if (!best_worker || preemption_worker_is_better(ctx, wi, best_worker, p1_job->binary_hash,
                                                            n, best_num_victims)) {
                best_worker = wi;
                best_num_victims = n;
                for (int v = 0; v < n; v++) {
                    out_victims[v] = (int)(chosen[v] - ctx->queue);
                }
            }
        }

        if (best_worker) {
            *out_worker = best_worker;
            *out_num_victims = best_num_victims;
            return 1;
        }
    }

    return 0;
}

/* clear held_by_preemption markers so preempted victims become dispatchable again once P1 starts or cancels; caller holds queue_lock */
void scheduler_release_preemption_holds(SchedulerContext *ctx, int p1_job_id) {
    if (!ctx || p1_job_id <= 0) return;
    for (int q = 0; q < ctx->queue_count; q++) {
        if (ctx->queue[q].held_by_preemption && ctx->queue[q].preempted_by_p1_job_id == p1_job_id) {
            ctx->queue[q].held_by_preemption = false;
            ctx->queue[q].preempted_by_p1_job_id = 0;
        }
    }
}
