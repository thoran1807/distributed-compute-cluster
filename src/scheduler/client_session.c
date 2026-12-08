/* One logged-in client: decode each request, check it, and queue the reply. */
#include "scheduler.h"
#include "socket_helper.h"
#include "log.h"
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void send_nodes(SchedulerContext *ctx, int fd) {
    NodeStatusItem items[MAX_WORKERS];

    pthread_mutex_lock(&ctx->workers_lock);
    int count = ctx->num_workers;
    for (int i = 0; i < count; i++) {
        const WorkerInfo *w = &ctx->workers[i];
        items[i] = (NodeStatusItem){
            .id = to_be32((uint32_t)w->id),
            .state = to_be32(w->state),
            .cores_free = to_be32((uint32_t)w->cores_free),
            .cores_total = to_be32((uint32_t)w->cores_total),
            .ram_free_mb = to_be32((uint32_t)w->ram_free_mb),
            .ram_total_mb = to_be32((uint32_t)w->ram_total_mb),
            .gpu_free = to_be32((uint32_t)w->gpu_free),
            .gpu_total = to_be32((uint32_t)w->gpu_total),
            .running_jobs = to_be32((uint32_t)w->running_jobs),
        };
    }
    pthread_mutex_unlock(&ctx->workers_lock);

    scheduler_conn_send(fd, MSG_NODES_RESP, STATUS_OK, items, (uint32_t)count * sizeof(items[0]));
}

static void send_crons(SchedulerContext *ctx, int fd) {
    pthread_mutex_lock(&ctx->queue_lock);
    int count = ctx->num_cron_templates;
    CronListItem *items = calloc((size_t)count + 1, sizeof(*items));
    for (int i = 0; items && i < count; i++) {
        const CronTemplate *t = &ctx->cron_templates[i];
        items[i].template_id = to_be32((uint32_t)t->template_id);
        items[i].interval_sec = to_be32((uint32_t)t->interval_sec);
        items[i].run_count = to_be32((uint32_t)t->run_count);
        items[i].active = t->active;
        snprintf(items[i].user, sizeof(items[i].user), "%s", t->user);
        snprintf(items[i].command, sizeof(items[i].command), "%s", t->spec.command);
    }
    pthread_mutex_unlock(&ctx->queue_lock);

    scheduler_conn_send(fd, MSG_CRON_LIST_RESP, items ? STATUS_OK : STATUS_ERR_GENERIC,
                        items, items ? (uint32_t)count * sizeof(*items) : 0);
    free(items);
}

static bool in_range(int value, int min, int max) {
    return value >= min && value <= max;
}

/* returns NULL if the request is acceptable, otherwise why not */
static const char *decode_submission(const SubmitPayload *req, uint32_t len, JobSpec *spec,
                                     int *deps, int *num_deps, int *interval) {
    if (len < sizeof(*req) || from_be32(req->program_size) != len - sizeof(*req)) {
        return "Malformed request";
    }

    snprintf(spec->command, sizeof(spec->command), "%.*s", MAX_PATH_LEN - 1, req->command);
    spec->cores = (int)from_be32(req->cores);
    spec->ram_mb = (int)from_be32(req->ram_mb);
    spec->time_limit_sec = (int)from_be32(req->time_sec);
    spec->prio = (int)from_be32(req->prio);
    spec->gpu = (int)from_be32(req->gpu);
    spec->group_id = (int)from_be32(req->group_id);
    spec->preemptible = req->preemptible != 0;
    *interval = (int)from_be32(req->cron_interval_sec);
    *num_deps = (int)from_be32(req->num_dependencies);

    if (!spec->command[0]) return "Empty command";
    if (!in_range(spec->cores, 1, MAX_CORES)) return "Core count out of range";
    if (!in_range(spec->ram_mb, 1, MAX_RAM_MB)) return "RAM limit out of range";
    if (spec->time_limit_sec < 1) return "Time limit must be positive";
    if (!in_range(spec->prio, 1, 3)) return "Priority must be 1, 2 or 3";
    if (!in_range(spec->gpu, 0, MAX_GPUS)) return "GPU count out of range";
    if (spec->group_id < 0 || *interval < 0) return "Group and interval must not be negative";
    if (!in_range(*num_deps, 0, MAX_DEPENDENCIES)) return "Too many dependencies";
    if (*interval > 0 && *num_deps > 0) return "Cannot combine -every with -depends-on";

    for (int i = 0; i < *num_deps; i++) deps[i] = (int)from_be32(req->depends_on[i]);
    return NULL;
}

static void handle_submit(SchedulerContext *ctx, int fd, const char *user,
                          const void *payload, uint32_t len) {
    const SubmitPayload *req = payload;
    JobSpec spec = {0};
    int deps[MAX_DEPENDENCIES];
    int num_deps = 0, interval = 0;
    SubmitRespPayload resp = {0};
    Program *program = NULL;
    StatusCode status = STATUS_ERR_INVALID_REQ;

    const char *problem = payload ? decode_submission(req, len, &spec, deps, &num_deps, &interval)
                                  : "Malformed request";
    uint32_t size = problem ? 0 : len - (uint32_t)sizeof(*req);
    if (size > MAX_PROGRAM_BYTES) {
        problem = "Program is too large";
    } else if (size > 0) {
        program = scheduler_program_add(req + 1, size);
        if (program) {
            memcpy(spec.binary_hash, program->hash, sizeof(spec.binary_hash));
        } else {
            problem = "Scheduler program store is full";
        }
    }

    if (problem) {
        log_line("SCHEDULER", "Submission by %s rejected (%s)", user, problem);
        snprintf(resp.message, sizeof(resp.message), "%s", problem);
    } else {
        status = scheduler_submit_job(ctx, user, &spec, deps, num_deps, interval, &resp);
    }

    /* from here the queued job or cron template keeps the program alive */
    scheduler_program_release(program);
    scheduler_conn_send(fd, MSG_JOB_SUBMIT_RESP, status, &resp, sizeof(resp));
}

/* the id carried by a request, or 0 */
static int request_id(const void *payload, uint32_t len) {
    if (!payload || len < sizeof(IdPayload)) return 0;
    uint32_t id = from_be32(((const IdPayload *)payload)->id);
    return id <= INT_MAX ? (int)id : 0;
}

void scheduler_handle_client_session(SchedulerContext *ctx, const char *username, int fd) {
    MsgHeader hdr;
    void *payload = NULL;

    while (ctx->running && recv_msg(fd, &hdr, &payload, MAX_FRAME_PAYLOAD) > 0) {
        int id = request_id(payload, hdr.payload_len);
        TextPayload text = {0};

        switch (hdr.msg_type) {
            case MSG_NODES_REQ:
                send_nodes(ctx, fd);
                break;
            case MSG_JOB_SUBMIT_REQ:
                handle_submit(ctx, fd, username, payload, hdr.payload_len);
                break;
            case MSG_JOB_STATUS_REQ: {
                JobStatusPayload status = {0};
                bool found = scheduler_get_job_status(ctx, id, &status);
                scheduler_conn_send(fd, MSG_JOB_STATUS_RESP,
                                    found ? STATUS_OK : STATUS_ERR_NOT_FOUND, &status, sizeof(status));
                break;
            }
            case MSG_LOGS_REQ:
                if (payload && hdr.payload_len >= sizeof(LogsReqPayload)) {
                    const LogsReqPayload *req = payload;
                    int job_id = (int)from_be32(req->job_id);
                    log_line("SCHEDULER", "Client '%s' %s Job %d logs",
                             username, req->follow ? "following" : "requested", job_id);
                    scheduler_serve_logs(ctx, fd, job_id, req->follow != 0);
                }
                break;
            case MSG_LOGS_UNSUB_REQ:
                /* the ack queues behind any output already on its way */
                scheduler_unfollow(ctx, fd);
                scheduler_conn_send(fd, MSG_LOGS_UNSUB_ACK, STATUS_OK, NULL, 0);
                break;
            case MSG_CANCEL_REQ: {
                StatusCode status = scheduler_cancel_job(ctx, id, username,
                                                         text.message, sizeof(text.message));
                scheduler_conn_send(fd, MSG_CANCEL_RESP, status, &text, sizeof(text));
                break;
            }
            case MSG_MIGRATE_REQ: {
                StatusCode status = scheduler_migrate_job(ctx, id, username,
                                                          text.message, sizeof(text.message));
                scheduler_conn_send(fd, MSG_MIGRATE_RESP, status, &text, sizeof(text));
                break;
            }
            case MSG_CRON_LIST_REQ:
                send_crons(ctx, fd);
                break;
            case MSG_CRON_CANCEL_REQ: {
                StatusCode status = scheduler_cancel_cron(ctx, id, username,
                                                          text.message, sizeof(text.message));
                scheduler_conn_send(fd, MSG_CRON_CANCEL_RESP, status, &text, sizeof(text));
                break;
            }
            default:
                break;
        }

        free(payload);
        payload = NULL;
    }

    free(payload);
    scheduler_remove_client(ctx, fd);
}
