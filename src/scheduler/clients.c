/* Logged-in client sessions and the events pushed to them. */
#include "scheduler.h"
#include <stdio.h>
#include <string.h>

/* one user may be logged in several times; sessions are told apart by socket */
int scheduler_add_client(SchedulerContext *ctx, int sock_fd, const char *username) {
    pthread_mutex_lock(&ctx->clients_lock);

    int slot = -1;
    for (int i = 0; i < MAX_CLIENTS && slot < 0; i++) {
        if (!ctx->clients[i].active) slot = i;
    }
    if (slot >= 0) {
        ctx->clients[slot].sock_fd = sock_fd;
        ctx->clients[slot].active = true;
        snprintf(ctx->clients[slot].username, sizeof(ctx->clients[slot].username), "%s", username);
        /* queued under the lock so that no event can overtake the login reply */
        scheduler_conn_send(sock_fd, MSG_CLIENT_LOGIN_RESP, STATUS_OK, NULL, 0);
    }

    pthread_mutex_unlock(&ctx->clients_lock);
    return slot;
}

void scheduler_remove_client(SchedulerContext *ctx, int sock_fd) {
    scheduler_unfollow(ctx, sock_fd);

    pthread_mutex_lock(&ctx->clients_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->clients[i].active && ctx->clients[i].sock_fd == sock_fd) {
            ctx->clients[i].active = false;
        }
    }
    pthread_mutex_unlock(&ctx->clients_lock);
}

/* send an event line to every session of one user */
void scheduler_notify_user(SchedulerContext *ctx, const char *username, const char *text) {
    pthread_mutex_lock(&ctx->clients_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->clients[i].active && strcmp(ctx->clients[i].username, username) == 0) {
            scheduler_conn_send(ctx->clients[i].sock_fd, MSG_EVENT_PUSH, STATUS_OK,
                                text, (uint32_t)strlen(text));
        }
    }
    pthread_mutex_unlock(&ctx->clients_lock);
}
