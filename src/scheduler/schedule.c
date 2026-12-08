#include "sched_internal.h"
#include "socket_helper.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <arpa/inet.h>

/* bump scheduling epoch and wake scheduler thread immediately */
void scheduler_trigger_scheduling(SchedulerContext *ctx) {
    if (!ctx) return;
    pthread_mutex_lock(&ctx->queue_lock);
    ctx->schedule_epoch++;
    pthread_cond_signal(&ctx->schedule_cond);
    pthread_mutex_unlock(&ctx->queue_lock);
}

/* worker ranking tiebreaker: idle > binary already cached > lower CPU load > fewer jobs > lower worker ID */
static bool worker_is_better(const SchedulerContext *ctx, const WorkerInfo *a, const WorkerInfo *b, const char *binary_hash) {
    if (!b) return true;
    if (!a) return false;

    /* (a) completely idle (0 running jobs) always beats busy */
    bool a_idle = (a->running_jobs == 0);
    bool b_idle = (b->running_jobs == 0);
    if (a_idle && !b_idle) return true;
    if (!a_idle && b_idle) return false;

    /* (b) worker that already cached binary's SHA-1 beats cold worker */
    if (binary_hash && binary_hash[0] != '\0') {
        bool a_cached = scheduler_worker_has_cached_hash(ctx, a->id, binary_hash);
        bool b_cached = scheduler_worker_has_cached_hash(ctx, b->id, binary_hash);
        if (a_cached && !b_cached) return true;
        if (!a_cached && b_cached) return false;
    }

    /* (c) lower host CPU utilization */
    if (a->cpu_load < b->cpu_load) return true;
    if (a->cpu_load > b->cpu_load) return false;

    /* (d) fewer active jobs on worker */
    if (a->running_jobs < b->running_jobs) return true;
    if (a->running_jobs > b->running_jobs) return false;

    /* (e) deterministic lower ID tiebreaker */
    return a->id < b->id;
}

/* count total cores currently occupied by RUNNING jobs owned by username */
static int get_user_running_cores(const SchedulerContext *ctx, const char *username) {
    if (!ctx || !username) return 0;
    int cores = 0;
    for (int j = 0; j < ctx->queue_count; j++) {
        if (ctx->queue[j].state == JOB_STATE_RUNNING && strcmp(ctx->queue[j].user, username) == 0) {
            cores += ctx->queue[j].cores_req;
        }
    }
    return cores;
}

/* one QUEUED job in the order it will be tried */
typedef struct {
    int idx;    /* slot in the job table */
    int prio;   /* effective priority, 0 under FIFO */
    int id;     /* submission order */
} QueuedRef;

/* effective priority first, then older submission (ids follow submission order) */
static int queued_compare(const void *a, const void *b) {
    const QueuedRef *x = a;
    const QueuedRef *y = b;
    if (x->prio != y->prio) return x->prio - y->prio;
    return x->id - y->id;
}

/* a worker qualifies when ALIVE, connected and with enough free cores, RAM and GPUs */
static bool worker_qualifies(const WorkerInfo *wi, const JobInfo *job) {
    return wi->state == WORKER_STATE_ALIVE && wi->sock_fd >= 0 &&
           wi->cores_free >= job->cores_req &&
           wi->ram_free_mb >= job->ram_req_mb &&
           wi->gpu_free >= job->gpu_req;
}

/* report each (skipped, favored) pair once, not on every tick */
static void log_quota_skip(SchedulerContext *ctx, const JobInfo *job, const JobInfo *favored) {
    for (int i = 0; i < MAX_SKIP_LOG_PAIRS; i++) {
        if (ctx->skip_log[i].skipped == job->id && ctx->skip_log[i].favored == favored->id) return;
    }
    ctx->skip_log[ctx->skip_log_next].skipped = job->id;
    ctx->skip_log[ctx->skip_log_next].favored = favored->id;
    ctx->skip_log_next = (ctx->skip_log_next + 1) % MAX_SKIP_LOG_PAIRS;
    log_line("SCHEDULER", "Skipping Job %d (user %s, quota exceeded) in favor of Job %d (user %s)",
             job->id, job->user, favored->id, favored->user);
}

/* kill one victim on worker, free its resources and put it back in the queue */
static void preempt_job(SchedulerContext *ctx, WorkerInfo *w, JobInfo *victim, const JobInfo *p1) {
    JobKillPayload kp;
    kp.job_id = htonl(victim->id);
    scheduler_conn_send(w->sock_fd, MSG_WORKER_JOB_KILL, STATUS_OK, &kp, sizeof(kp));
    scheduler_credit_worker_resources(w, victim);

    scheduler_requeue_job(victim);
    victim->assigned_worker_id = -1;
    /* pinned until the P1 job starts, and not restarted before the old copy is confirmed dead */
    victim->held_by_preemption = true;
    victim->preempted_by_p1_job_id = p1->id;
    victim->stop_pending_worker_id = w->id;

    log_line("SCHEDULER", "Job %d preempted Job %d on Worker %d", p1->id, victim->id, w->id);
    log_line("SCHEDULER", "Job %d RUNNING -> QUEUED (preempted)", victim->id);

    char v_evt[256];
    snprintf(v_evt, sizeof(v_evt), "[Event] Job %d preempted by Job %d, moved back to QUEUED.",
             victim->id, p1->id);
    scheduler_broadcast_event_to_user(ctx, victim->user, victim->id, v_evt);
}

/* explain why best beat runner_up */
static void describe_choice(const SchedulerContext *ctx, const JobInfo *job, const WorkerInfo *best,
                            const WorkerInfo *runner_up, char *reason, size_t len) {
    if (!runner_up) {
        snprintf(reason, len, "only qualifying worker");
        return;
    }
    bool best_idle = (best->running_jobs == 0);
    bool runner_idle = (runner_up->running_jobs == 0);
    bool best_cached = scheduler_worker_has_cached_hash(ctx, best->id, job->binary_hash);
    bool runner_cached = scheduler_worker_has_cached_hash(ctx, runner_up->id, job->binary_hash);

    if (best_idle && !runner_idle) {
        snprintf(reason, len, "chosen over %d: idle vs busy", runner_up->id);
    } else if (best_cached && !runner_cached) {
        snprintf(reason, len, "chosen over %d: binary cached vs not cached, both %s",
                 runner_up->id, best_idle ? "idle" : "busy");
    } else if (best->cpu_load != runner_up->cpu_load) {
        snprintf(reason, len, "chosen over %d: CPU %d%% vs %d%%",
                 runner_up->id, best->cpu_load, runner_up->cpu_load);
    } else if (best->running_jobs != runner_up->running_jobs) {
        snprintf(reason, len, "chosen over %d: %d jobs vs %d",
                 runner_up->id, best->running_jobs, runner_up->running_jobs);
    } else {
        snprintf(reason, len, "chosen over %d: lowest ID", runner_up->id);
    }
}

/* start job on worker: reserve resources, then queue checkpoint and dispatch frames */
static void dispatch_job(SchedulerContext *ctx, JobInfo *job, WorkerInfo *best, const char *reason) {
    best->cores_free -= job->cores_req;
    best->ram_free_mb -= job->ram_req_mb;
    best->gpu_free -= job->gpu_req;
    best->running_jobs++;

    job->state = JOB_STATE_RUNNING;
    job->assigned_worker_id = best->id;
    job->start_time = time(NULL);
    job->migrated_from_worker_id = 0;

    log_line("SCHEDULER", "Job %d -> Worker %d (%s)", job->id, best->id, reason);
    log_line("SCHEDULER", "Job %d QUEUED -> RUNNING", job->id);

    /* no hash means a PATH command or a file the scheduler cannot read: run it by path */
    bool is_path = (job->binary_hash[0] == '\0');
    bool is_cached = !is_path && scheduler_worker_has_cached_hash(ctx, best->id, job->binary_hash);

    /* look up any saved checkpoint state before sending dispatch */
    int cp_idx = job->id - 1;
    bool has_cp = cp_idx < ctx->checkpoints_cap && ctx->job_checkpoints[cp_idx] != NULL &&
                  ctx->job_checkpoint_sizes[cp_idx] > 0;
    uint32_t cp_sz = has_cp ? ctx->job_checkpoint_sizes[cp_idx] : 0;
    const char *cp_bytes = has_cp ? ctx->job_checkpoints[cp_idx] : NULL;

    /* push saved checkpoint packet first so worker writes state file before forking */
    if (has_cp) {
        size_t cp_msg_len = sizeof(WorkerCheckpointDataPayload) + cp_sz;
        char *cp_msg_buf = malloc(cp_msg_len);
        if (cp_msg_buf) {
            WorkerCheckpointDataPayload cp_hdr;
            memset(&cp_hdr, 0, sizeof(cp_hdr));
            cp_hdr.worker_id = htonl(best->id);
            cp_hdr.job_id = htonl(job->id);
            cp_hdr.checkpoint_num = htonl(job->latest_checkpoint_num);
            cp_hdr.checkpoint_size = htonl(cp_sz);
            memcpy(cp_msg_buf, &cp_hdr, sizeof(cp_hdr));
            memcpy(cp_msg_buf + sizeof(cp_hdr), cp_bytes, cp_sz);
            scheduler_conn_send(best->sock_fd, MSG_WORKER_CHECKPOINT_DATA, STATUS_OK, cp_msg_buf, (uint32_t)cp_msg_len);
            free(cp_msg_buf);
        }
        log_line("SCHEDULER", "Job %d: sent checkpoint #%d (%u bytes) -> Worker %d",
                 job->id, job->latest_checkpoint_num, cp_sz, best->id);
    }

    /* build fixed job dispatch header */
    BinBlob *blob = (!is_path && !is_cached) ? scheduler_blob_get(job->binary_hash) : NULL;
    JobDispatchPayload dp;
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(job->id);
    snprintf(dp.binary_name, sizeof(dp.binary_name), "%s", job->binary_path);
    snprintf(dp.binary_hash, sizeof(dp.binary_hash), "%s", job->binary_hash);
    dp.cores = htonl(job->cores_req);
    dp.ram_mb = htonl(job->ram_req_mb);
    dp.time_sec = htonl(job->time_limit_sec);
    dp.is_cached = is_cached;
    dp.is_path_command = is_path;
    dp.has_checkpoint = has_cp;
    dp.checkpoint_size = htonl(cp_sz);
    dp.binary_file_size = htonl(blob ? blob->size : 0);

    if (is_cached) {
        log_line("SCHEDULER", "Job %d: %s already cached (sha1 %s) on Worker %d, not sending",
                 job->id, job->binary_path, job->binary_hash, best->id);
    } else if (blob) {
        log_line("SCHEDULER", "Job %d: sent %s (%u bytes, sha1 %s) -> Worker %d",
                 job->id, job->binary_path, blob->size, job->binary_hash, best->id);
    }
    /* the worker will hold it once this frame arrives */
    if (!is_path) scheduler_worker_add_cached_hash(ctx, best->id, job->binary_hash);

    scheduler_conn_send_dispatch(best->sock_fd, &dp, blob, cp_bytes, cp_sz);
}

/* master scheduling pass: always lock workers_lock -> queue_lock.
 * it only decides and queues frames, nothing here waits on the network or the disk */
void scheduler_run_scheduling_pass(SchedulerContext *ctx) {
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);

    time_t now = time(NULL);

    /* step 1: apply PRIORITY aging (-1 priority per 10s spent waiting in queue, floored at 1) */
    if (ctx->algo == SCHED_ALGO_PRIORITY) {
        for (int i = 0; i < ctx->queue_count; i++) {
            if (ctx->queue[i].state == JOB_STATE_QUEUED) {
                time_t waited = now - ctx->queue[i].queued_time;
                int bonus = (int)(waited / AGING_INTERVAL_SEC);
                int eff = ctx->queue[i].prio - bonus;
                if (eff < 1) eff = 1;
                if (eff < ctx->queue[i].effective_prio) {
                    log_line("SCHEDULER", "Job %d aged: priority P%d -> P%d (waited %lds)",
                             ctx->queue[i].id, ctx->queue[i].effective_prio, eff, (long)waited);
                }
                ctx->queue[i].effective_prio = eff;
            }
        }
    }

    /* step 2: collect only QUEUED jobs (skip WAITING dependency jobs, RUNNING, and terminal jobs) */
    QueuedRef *order = ctx->queue_count > 0 ? malloc((size_t)ctx->queue_count * sizeof(*order)) : NULL;
    int num_queued = 0;
    for (int i = 0; order && i < ctx->queue_count; i++) {
        if (ctx->queue[i].state == JOB_STATE_QUEUED) {
            order[num_queued].idx = i;
            order[num_queued].prio = (ctx->algo == SCHED_ALGO_PRIORITY) ? ctx->queue[i].effective_prio : 0;
            order[num_queued].id = ctx->queue[i].id;
            num_queued++;
        }
    }

    /* step 3: order queued candidates (FIFO by submission; PRIORITY by effective_prio then submission) */
    if (num_queued > 1) qsort(order, (size_t)num_queued, sizeof(*order), queued_compare);

    /* sum total cluster cores across non-DEAD workers for fair-share >50% check */
    int cluster_total_cores = 0;
    for (int w = 0; w < ctx->num_workers; w++) {
        if (ctx->workers[w].state != WORKER_STATE_DEAD) {
            cluster_total_cores += ctx->workers[w].cores_total;
        }
    }

    /* step 4: iterate sorted queued jobs and place each onto best fitting ALIVE worker */
    for (int i = 0; i < num_queued; i++) {
        JobInfo *job = &ctx->queue[order[i].idx];

        /* a preempted job waits for its preemptor to start and for the old copy to be gone */
        if (job->held_by_preemption || job->stop_pending_worker_id > 0) {
            continue;
        }

        /* fair-share: if user holds >50% cluster cores, skip when any under-quota user has a QUEUED job */
        if (cluster_total_cores > 0 && get_user_running_cores(ctx, job->user) * 2 > cluster_total_cores) {
            const JobInfo *favored = NULL;
            for (int k = 0; k < num_queued && !favored; k++) {
                const JobInfo *cand = &ctx->queue[order[k].idx];
                if (cand->state != JOB_STATE_QUEUED || strcmp(cand->user, job->user) == 0) continue;
                if (get_user_running_cores(ctx, cand->user) * 2 <= cluster_total_cores) {
                    favored = cand;
                }
            }
            if (favored) {
                log_quota_skip(ctx, job, favored);
                continue;
            }
        }

        /* prefer workers other than migrated_from_worker_id whenever another fitting ALIVE worker exists */
        int other_qualifying = 0;
        if (job->migrated_from_worker_id > 0) {
            for (int w = 0; w < ctx->num_workers; w++) {
                if (ctx->workers[w].id != job->migrated_from_worker_id &&
                    worker_qualifies(&ctx->workers[w], job)) {
                    other_qualifying++;
                }
            }
        }

        /* score every fitting ALIVE worker to find winner + runner-up for placement reason log */
        WorkerInfo *best = NULL;
        WorkerInfo *runner_up = NULL;
        for (int w = 0; w < ctx->num_workers; w++) {
            WorkerInfo *wi = &ctx->workers[w];
            if (!worker_qualifies(wi, job)) continue;
            if (other_qualifying > 0 && wi->id == job->migrated_from_worker_id) continue;

            if (!best || worker_is_better(ctx, wi, best, job->binary_hash)) {
                runner_up = best;
                best = wi;
            } else if (!runner_up || worker_is_better(ctx, wi, runner_up, job->binary_hash)) {
                runner_up = wi;
            }
        }

        char reason[128];
        if (best) {
            describe_choice(ctx, job, best, runner_up, reason, sizeof(reason));
        } else if (job->prio == 1 || job->effective_prio == 1) {
            /* if no worker fits freely, priority-1 jobs try evicting preemptible running victims */
            WorkerInfo *p_worker = NULL;
            int victims[MAX_JOB_QUEUE];
            int num_victims = 0;

            if (scheduler_find_preemption_candidate(ctx, job, &p_worker, victims, &num_victims)) {
                for (int v = 0; v < num_victims; v++) {
                    JobInfo *victim = &ctx->queue[victims[v]];
                    preempt_job(ctx, p_worker, victim, job);
                }
                best = p_worker;
                snprintf(reason, sizeof(reason), "preemption on Worker %d", p_worker->id);
            }
        }

        if (!best) {
            /* strict FIFO stops at head of queue when blocked; PRIORITY moves on to the next job */
            if (ctx->algo == SCHED_ALGO_FIFO) break;
            continue;
        }

        /* step 5: reserve resources on winner and send the job */
        dispatch_job(ctx, job, best, reason);
        scheduler_release_preemption_holds(ctx, job->id);

        /* notify job owner that job is now RUNNING */
        char evt[128];
        if (job->attempts > 0) {
            snprintf(evt, sizeof(evt), "[Event] Job %d (attempt %d) RUNNING on Worker %d.",
                     job->id, job->attempts + 1, best->id);
        } else {
            snprintf(evt, sizeof(evt), "[Event] Job %d RUNNING on Worker %d.", job->id, best->id);
        }
        scheduler_broadcast_event_to_user(ctx, job->user, job->id, evt);
    }

    free(order);
    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);
}

/* background scheduling thread: wakes on queue/worker signals or every 500ms for heartbeats/cron/aging */
void *scheduler_engine_thread_fn(void *arg) {
    SchedulerContext *ctx = (SchedulerContext *)arg;

    while (ctx->running) {
        pthread_mutex_lock(&ctx->queue_lock);
        struct timeval now;
        gettimeofday(&now, NULL);
        struct timespec timeout;
        long nsec = now.tv_usec * 1000L + 500000000L;
        timeout.tv_sec = now.tv_sec + nsec / 1000000000L;
        timeout.tv_nsec = nsec % 1000000000L;

        pthread_cond_timedwait(&ctx->schedule_cond, &ctx->queue_lock, &timeout);
        pthread_mutex_unlock(&ctx->queue_lock);

        if (!ctx->running) break;
        scheduler_check_worker_heartbeats(ctx);
        scheduler_check_cron_templates(ctx);
        scheduler_run_scheduling_pass(ctx);
        scheduler_blob_collect(ctx);
    }

    return NULL;
}
