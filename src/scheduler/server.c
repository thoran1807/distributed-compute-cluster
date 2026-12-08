/* Accept connections and work out whether each one is a worker or a client. */
#include "scheduler.h"
#include "socket_helper.h"
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

/* a peer that has not identified itself in this long is dropped */
#define HANDSHAKE_TIMEOUT_SEC 5

typedef struct {
    SchedulerContext *ctx;
    int sock_fd;
} ConnArgs;

static void run_worker(SchedulerContext *ctx, int fd, const void *payload, uint32_t len) {
    if (scheduler_conn_open(fd) != 0) {
        close(fd);
        return;
    }
    int worker_id = scheduler_register_worker(ctx, fd, payload, len);
    if (worker_id < 0) {
        send_msg(fd, MSG_WORKER_REGISTER_RESP, STATUS_ERR_GENERIC, NULL, 0);
    } else {
        scheduler_handle_worker_session(ctx, worker_id, fd);
    }
    scheduler_conn_close(fd);
}

static void run_client(SchedulerContext *ctx, int fd, const LoginPayload *login) {
    char username[MAX_USERNAME_LEN];
    memcpy(username, login->username, sizeof(username));
    username[sizeof(username) - 1] = '\0';

    if (!valid_username(username) || scheduler_conn_open(fd) != 0) {
        send_msg(fd, MSG_CLIENT_LOGIN_RESP, STATUS_ERR_INVALID_REQ, NULL, 0);
        close(fd);
        return;
    }
    if (scheduler_add_client(ctx, fd, username) < 0) {
        send_msg(fd, MSG_CLIENT_LOGIN_RESP, STATUS_ERR_QUEUE_FULL, NULL, 0);
    } else {
        scheduler_handle_client_session(ctx, username, fd);
    }
    scheduler_conn_close(fd);
}

static void run_connection(SchedulerContext *ctx, int fd) {
    MsgHeader hdr;
    void *payload = NULL;

    set_socket_timeout(fd, HANDSHAKE_TIMEOUT_SEC);
    bool received = recv_msg(fd, &hdr, &payload, MAX_HANDSHAKE_BYTES) > 0 && payload;
    set_socket_timeout(fd, 0);

    if (received && hdr.msg_type == MSG_WORKER_REGISTER_REQ &&
        hdr.payload_len >= sizeof(RegisterPayload)) {
        run_worker(ctx, fd, payload, hdr.payload_len);
    } else if (received && hdr.msg_type == MSG_CLIENT_LOGIN_REQ &&
               hdr.payload_len >= sizeof(LoginPayload)) {
        run_client(ctx, fd, payload);
    } else {
        close(fd);
    }
    free(payload);
}

/* detached thread, counted so that shutdown can wait for every session to end */
static void *connection_thread(void *arg) {
    ConnArgs args = *(ConnArgs *)arg;
    free(arg);

    run_connection(args.ctx, args.sock_fd);

    pthread_mutex_lock(&args.ctx->conn_threads_lock);
    if (--args.ctx->active_conn_threads == 0) pthread_cond_broadcast(&args.ctx->conn_threads_cond);
    pthread_mutex_unlock(&args.ctx->conn_threads_lock);
    return NULL;
}

static void start_connection(SchedulerContext *ctx, int fd) {
    ConnArgs *args = malloc(sizeof(*args));
    if (!args) {
        close(fd);
        return;
    }
    *args = (ConnArgs){ ctx, fd };

    pthread_mutex_lock(&ctx->conn_threads_lock);
    ctx->active_conn_threads++;
    pthread_mutex_unlock(&ctx->conn_threads_lock);

    pthread_t thread;
    if (pthread_create(&thread, NULL, connection_thread, args) == 0) {
        pthread_detach(thread);
        return;
    }

    pthread_mutex_lock(&ctx->conn_threads_lock);
    ctx->active_conn_threads--;
    pthread_mutex_unlock(&ctx->conn_threads_lock);
    free(args);
    close(fd);
}

void *scheduler_listener_thread_fn(void *arg) {
    SchedulerContext *ctx = arg;

    while (ctx->running) {
        int fd = accept(ctx->listen_fd, NULL, NULL);
        if (fd < 0) {
            /* out of descriptors or similar: back off instead of spinning */
            if (ctx->running && errno != EINTR) usleep(100000);
            continue;
        }
        set_cloexec(fd);
        start_connection(ctx, fd);
    }
    return NULL;
}
