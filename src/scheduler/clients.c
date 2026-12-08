#include "sched_internal.h"
#include "socket_helper.h"
#include <stdio.h>
#include <string.h>
#include <arpa/inet.h>

/* check that username is non-empty (1..31 chars) and uses only safe identifier chars */
bool scheduler_validate_username(const char *name) {
    return valid_username(name);
}

/* register connected client session (same username twice is fine, keyed by sock_fd) */
int scheduler_add_client(SchedulerContext *ctx, int sock_fd, const char *username) {
    pthread_mutex_lock(&ctx->clients_lock);

    /* find first unused client table slot */
    int slot = -1;
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!ctx->clients[i].active) {
            slot = i;
            break;
        }
    }

    if (slot == -1) {
        pthread_mutex_unlock(&ctx->clients_lock);
        return -1; /* max clients reached */
    }

    ctx->clients[slot].sock_fd = sock_fd;
    strncpy(ctx->clients[slot].username, username, sizeof(ctx->clients[slot].username) - 1);
    ctx->clients[slot].username[sizeof(ctx->clients[slot].username) - 1] = '\0';
    ctx->clients[slot].active = true;
    ctx->clients[slot].connected_at = time(NULL);
    ctx->num_clients++;

    /* queue the login reply while still locked so no event can overtake it */
    LoginRespPayload lresp;
    memset(&lresp, 0, sizeof(lresp));
    snprintf(lresp.message, sizeof(lresp.message), "Welcome %s", username);
    scheduler_conn_send(sock_fd, MSG_CLIENT_LOGIN_RESP, STATUS_OK, &lresp, sizeof(lresp));

    pthread_mutex_unlock(&ctx->clients_lock);
    return slot;
}

/* unregister client session and drop any live log tail subscriptions bound to its socket */
void scheduler_remove_client(SchedulerContext *ctx, int sock_fd) {
    scheduler_unsubscribe_logs(ctx, sock_fd);
    pthread_mutex_lock(&ctx->clients_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->clients[i].active && ctx->clients[i].sock_fd == sock_fd) {
            ctx->clients[i].active = false;
            ctx->clients[i].sock_fd = -1;
            ctx->num_clients--;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->clients_lock);
}

/* push an asynchronous MSG_EVENT_PUSH notice to every connected client */
void scheduler_broadcast_event(SchedulerContext *ctx, int job_id, const char *event_text) {
    if (!ctx || !event_text) return;

    EventPushPayload payload;
    memset(&payload, 0, sizeof(payload));
    payload.job_id = htonl(job_id);
    strncpy(payload.event_text, event_text, sizeof(payload.event_text) - 1);

    pthread_mutex_lock(&ctx->clients_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->clients[i].active) {
            scheduler_conn_send(ctx->clients[i].sock_fd, MSG_EVENT_PUSH, STATUS_OK, &payload, sizeof(payload));
        }
    }
    pthread_mutex_unlock(&ctx->clients_lock);
}

/* push a job event only to clients signed in under username (matches multi-session users too) */
void scheduler_broadcast_event_to_user(SchedulerContext *ctx, const char *username, int job_id, const char *event_text) {
    if (!ctx || !event_text) return;
    if (!username || username[0] == '\0') {
        scheduler_broadcast_event(ctx, job_id, event_text);
        return;
    }

    EventPushPayload payload;
    memset(&payload, 0, sizeof(payload));
    payload.job_id = htonl(job_id);
    strncpy(payload.event_text, event_text, sizeof(payload.event_text) - 1);

    pthread_mutex_lock(&ctx->clients_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->clients[i].active && strcmp(ctx->clients[i].username, username) == 0) {
            scheduler_conn_send(ctx->clients[i].sock_fd, MSG_EVENT_PUSH, STATUS_OK, &payload, sizeof(payload));
        }
    }
    pthread_mutex_unlock(&ctx->clients_lock);
}
