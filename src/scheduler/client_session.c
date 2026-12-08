#include "sched_internal.h"
#include "socket_helper.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <arpa/inet.h>

/* per-client TCP request handler loop: serve cluster queries, job commands, logs, and cron requests */
void scheduler_handle_client_session(SchedulerContext *ctx, const char *username, int sock_fd) {
    MsgHeader hdr;
    void *payload = NULL;

    while (ctx->running) {
        int res = recv_msg(sock_fd, &hdr, &payload);
        if (res <= 0) {
            /* client disconnected or socket closed */
            break;
        }

        switch (hdr.msg_type) {
            case MSG_NODES_REQ: {
                /* snapshot every worker's state and free/total cores, RAM, GPU */
                /* snapshot under the lock, queue the reply after releasing it */
                pthread_mutex_lock(&ctx->workers_lock);
                int count = ctx->num_workers;
                size_t resp_size = sizeof(uint32_t) + (size_t)count * sizeof(NodeStatusItem);
                uint8_t *resp_buf = malloc(resp_size);
                if (resp_buf) {
                    uint32_t count_n = htonl(count);
                    memcpy(resp_buf, &count_n, sizeof(count_n));
                    NodeStatusItem *items = (NodeStatusItem *)(resp_buf + sizeof(count_n));
                    for (int i = 0; i < count; i++) {
                        items[i].id = htonl(ctx->workers[i].id);
                        items[i].state = htonl(ctx->workers[i].state);
                        items[i].cores_free = htonl(ctx->workers[i].cores_free);
                        items[i].cores_total = htonl(ctx->workers[i].cores_total);
                        items[i].ram_free_mb = htonl(ctx->workers[i].ram_free_mb);
                        items[i].ram_total_mb = htonl(ctx->workers[i].ram_total_mb);
                        items[i].gpu_free = htonl(ctx->workers[i].gpu_free);
                        items[i].gpu_total = htonl(ctx->workers[i].gpu_total);
                        items[i].running_jobs = htonl(ctx->workers[i].running_jobs);
                    }
                    pthread_mutex_unlock(&ctx->workers_lock);
                    scheduler_conn_send(sock_fd, MSG_NODES_RESP, STATUS_OK, resp_buf, (uint32_t)resp_size);
                    free(resp_buf);
                } else {
                    pthread_mutex_unlock(&ctx->workers_lock);
                    scheduler_conn_send(sock_fd, MSG_NODES_RESP, STATUS_ERR_GENERIC, NULL, 0);
                }
                break;
            }
            case MSG_JOB_SUBMIT_REQ: {
                /* submit single/group/dependency/cron job under connected client username */
                if (payload && hdr.payload_len >= sizeof(JobSubmitReqPayload)) {
                    JobSubmitReqPayload *sreq = (JobSubmitReqPayload *)payload;
                    /* the scheduler reads and hashes the program itself, before any lock */
                    sreq->binary_path[sizeof(sreq->binary_path) - 1] = '\0';
                    sreq->client_cwd[sizeof(sreq->client_cwd) - 1] = '\0';
                    BinBlob *blob = scheduler_blob_load(sreq->binary_path, sreq->client_cwd);
                    memset(sreq->binary_hash, 0, sizeof(sreq->binary_hash));
                    if (blob) snprintf(sreq->binary_hash, sizeof(sreq->binary_hash), "%s", blob->hash);
                    JobSubmitRespPayload sresp;
                    memset(&sresp, 0, sizeof(sresp));
                    int ret = scheduler_submit_job(ctx, sreq, username, &sresp);
                    /* the queued job's hash keeps the program stored from here on */
                    scheduler_blob_release(blob);
                    uint16_t status = (uint16_t)ret;
                    scheduler_conn_send(sock_fd, MSG_JOB_SUBMIT_RESP, status, &sresp, sizeof(sresp));
                }
                break;
            }
            case MSG_JOB_STATUS_REQ: {
                /* fetch current job state, telemetry, exit/signal info, and checkpoint metadata */
                if (payload && hdr.payload_len >= sizeof(JobStatusReqPayload)) {
                    JobStatusReqPayload *jreq = (JobStatusReqPayload *)payload;
                    int jid = ntohl(jreq->job_id);
                    if (jid <= 0) jid = jreq->job_id;
                    JobStatusRespPayload jresp;
                    int ret = scheduler_get_job_status(ctx, jid, &jresp);
                    uint16_t status = (ret == STATUS_OK) ? STATUS_OK : STATUS_ERR_NOT_FOUND;
                    scheduler_conn_send(sock_fd, MSG_JOB_STATUS_RESP, status, &jresp, sizeof(jresp));
                }
                break;
            }
            case MSG_LOGS_REQ: {
                /* dump buffered output and optionally subscribe for live '-f' chunks until terminal state */
                if (payload && hdr.payload_len >= sizeof(JobLogsReqPayload)) {
                    JobLogsReqPayload *lreq = (JobLogsReqPayload *)payload;
                    int jid = ntohl(lreq->job_id);
                    if (jid <= 0) jid = lreq->job_id;
                    log_line("SCHEDULER", "Client '%s' %s Job %d logs",
                             username, lreq->follow ? "following" : "requested", jid);
                    scheduler_serve_logs(ctx, sock_fd, jid, lreq->follow);
                }
                break;
            }
            case MSG_LOGS_UNSUB_REQ: {
                /* ctrl+c in follow mode: stop streaming, ack after anything already queued */
                scheduler_unsubscribe_logs(ctx, sock_fd);
                scheduler_conn_send(sock_fd, MSG_LOGS_UNSUB_ACK, STATUS_OK, NULL, 0);
                break;
            }
            case MSG_CANCEL_REQ: {
                /* cancel a queued, waiting, or running job */
                if (payload && hdr.payload_len >= sizeof(JobCancelReqPayload)) {
                    JobCancelReqPayload *creq = (JobCancelReqPayload *)payload;
                    int jid = ntohl(creq->job_id);
                    if (jid <= 0) jid = creq->job_id;
                    const char *user = username; /* the logged-in identity, not what the frame claims */
                    JobCancelRespPayload cresp;
                    memset(&cresp, 0, sizeof(cresp));
                    cresp.job_id = htonl(jid);
                    int ret = scheduler_cancel_job(ctx, jid, user, cresp.message, sizeof(cresp.message));
                    uint16_t status = STATUS_OK;
                    if (ret == STATUS_ERR_NOT_FOUND) {
                        status = STATUS_ERR_NOT_FOUND;
                    } else if (ret != STATUS_OK) {
                        status = STATUS_ERR_INVALID_REQ;
                    }
                    scheduler_conn_send(sock_fd, MSG_CANCEL_RESP, status, &cresp, sizeof(cresp));
                }
                break;
            }
            case MSG_MIGRATE_REQ: {
                /* migrate a RUNNING job off its current worker so it resumes from checkpoint elsewhere */
                int jid = 0;
                const char *user = username;
                if (payload && hdr.payload_len >= sizeof(JobMigrateReqPayload)) {
                    JobMigrateReqPayload *mreq = (JobMigrateReqPayload *)payload;
                    jid = ntohl(mreq->job_id);
                    if (jid <= 0) jid = mreq->job_id;
                } else if (payload && hdr.payload_len >= sizeof(int)) {
                    jid = ntohl(*(int *)payload);
                    if (jid <= 0) jid = *(int *)payload;
                }
                if (jid > 0) {
                    JobMigrateRespPayload mresp;
                    memset(&mresp, 0, sizeof(mresp));
                    mresp.job_id = htonl(jid);
                    int from_w = 0;
                    int cp_seq = 0;
                    int ret = scheduler_migrate_job(ctx, jid, user, &from_w, &cp_seq, mresp.message, sizeof(mresp.message));
                    mresp.from_worker_id = htonl(from_w);
                    mresp.checkpoint_seq = htonl(cp_seq);
                    uint16_t status = STATUS_OK;
                    if (ret == STATUS_ERR_NOT_FOUND) {
                        status = STATUS_ERR_NOT_FOUND;
                    } else if (ret != STATUS_OK) {
                        status = STATUS_ERR_INVALID_REQ;
                    }
                    scheduler_conn_send(sock_fd, MSG_MIGRATE_RESP, status, &mresp, sizeof(mresp));
                }
                break;
            }
            case MSG_CRON_LIST_REQ: {
                /* return all registered cron templates and their run counts/active flags */
                pthread_mutex_lock(&ctx->queue_lock);
                int count = ctx->num_cron_templates;
                size_t resp_size = sizeof(CronListRespPayload) + (size_t)count * sizeof(CronListItem);
                uint8_t *resp_buf = malloc(resp_size);
                if (resp_buf) {
                    CronListRespPayload *lresp = (CronListRespPayload *)resp_buf;
                    lresp->count = htonl(count);
                    CronListItem *items = (CronListItem *)(resp_buf + sizeof(CronListRespPayload));
                    for (int i = 0; i < count; i++) {
                        CronTemplate *t = &ctx->cron_templates[i];
                        items[i].template_id = htonl(t->template_id);
                        items[i].interval_sec = htonl(t->interval_sec);
                        items[i].run_count = htonl(t->run_count);
                        snprintf(items[i].user, sizeof(items[i].user), "%s", t->user);
                        snprintf(items[i].binary_path, sizeof(items[i].binary_path), "%s", t->binary_path);
                        items[i].active = t->active;
                    }
                    pthread_mutex_unlock(&ctx->queue_lock);
                    scheduler_conn_send(sock_fd, MSG_CRON_LIST_RESP, STATUS_OK, resp_buf, (uint32_t)resp_size);
                    free(resp_buf);
                } else {
                    pthread_mutex_unlock(&ctx->queue_lock);
                    scheduler_conn_send(sock_fd, MSG_CRON_LIST_RESP, STATUS_ERR_GENERIC, NULL, 0);
                }
                break;
            }
            case MSG_CRON_CANCEL_REQ: {
                /* deactivate a repeating cron template */
                if (payload && hdr.payload_len >= sizeof(CronCancelReqPayload)) {
                    CronCancelReqPayload *creq = (CronCancelReqPayload *)payload;
                    int tid = ntohl(creq->template_id);
                    if (tid <= 0) tid = creq->template_id;
                    const char *user = username;
                    CronCancelRespPayload cresp;
                    memset(&cresp, 0, sizeof(cresp));
                    cresp.template_id = htonl(tid);
                    int ret = scheduler_cancel_cron(ctx, tid, user, cresp.message, sizeof(cresp.message));
                    uint16_t status = STATUS_OK;
                    if (ret == STATUS_ERR_NOT_FOUND) {
                        status = STATUS_ERR_NOT_FOUND;
                    } else if (ret != STATUS_OK) {
                        status = STATUS_ERR_INVALID_REQ;
                    }
                    scheduler_conn_send(sock_fd, MSG_CRON_CANCEL_RESP, status, &cresp, sizeof(cresp));
                }
                break;
            }
            default:
                break;
        }

        if (payload) {
            free(payload);
            payload = NULL;
        }
    }

    if (payload) free(payload);
    /* remove session entry and log subscriptions when client exits */
    scheduler_remove_client(ctx, sock_fd);
    (void)username;
}
