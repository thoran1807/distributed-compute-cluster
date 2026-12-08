#include "sched_internal.h"
#include "socket_helper.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

typedef struct {
    SchedulerContext *ctx;
    int sock_fd;
    char client_ip[64];
    int client_port;
} ConnArgs;

/* inspect first packet on a new TCP socket to dispatch it to worker or client session loop */
static void run_connection_handler(ConnArgs *args) {
    SchedulerContext *ctx = args->ctx;
    int sock_fd = args->sock_fd;
    char client_ip[64];
    strncpy(client_ip, args->client_ip, sizeof(client_ip) - 1);
    client_ip[sizeof(client_ip) - 1] = '\0';
    int client_port = args->client_port;
    free(args);

    /* read handshake frame to see who connected */
    MsgHeader hdr;
    void *payload = NULL;
    int res = recv_msg(sock_fd, &hdr, &payload);
    if (res <= 0 || !payload) {
        if (payload) free(payload);
        close(sock_fd);
        return;
    }

    if (hdr.msg_type == MSG_WORKER_REGISTER_REQ && hdr.payload_len >= sizeof(WorkerRegisterReqPayload)) {
        /* worker registration: assign id and reply (both inside register), then enter the message loop */
        WorkerRegisterReqPayload *reg_req = (WorkerRegisterReqPayload *)payload;
        int worker_id = -1;
        if (scheduler_conn_open(sock_fd) == 0) {
            worker_id = scheduler_register_worker(ctx, sock_fd, reg_req, hdr.payload_len, client_ip, client_port);
        }
        free(payload);

        if (worker_id < 0) {
            send_msg(sock_fd, MSG_WORKER_REGISTER_RESP, STATUS_ERR_GENERIC, NULL, 0);
            scheduler_conn_close(sock_fd);
            return;
        }

        scheduler_handle_worker_session(ctx, worker_id, sock_fd);
        scheduler_conn_close(sock_fd);

    } else if (hdr.msg_type == MSG_CLIENT_LOGIN_REQ && hdr.payload_len >= sizeof(LoginReqPayload)) {
        /* client login: validate username, register session slot, then enter client request loop */
        LoginReqPayload *lreq = (LoginReqPayload *)payload;
        char username[MAX_USERNAME_LEN];
        strncpy(username, lreq->username, sizeof(username) - 1);
        username[sizeof(username) - 1] = '\0';
        free(payload);

        if (!scheduler_validate_username(username)) {
            send_msg(sock_fd, MSG_CLIENT_LOGIN_RESP, STATUS_ERR_AUTH, NULL, 0);
            close(sock_fd);
            return;
        }

        if (scheduler_conn_open(sock_fd) < 0 || scheduler_add_client(ctx, sock_fd, username) < 0) {
            send_msg(sock_fd, MSG_CLIENT_LOGIN_RESP, STATUS_ERR_QUEUE_FULL, NULL, 0);
            scheduler_conn_close(sock_fd);
            return;
        }

        scheduler_handle_client_session(ctx, username, sock_fd);
        scheduler_conn_close(sock_fd);

    } else {
        /* unknown handshake packet: close connection */
        if (payload) free(payload);
        close(sock_fd);
    }
}

/* detached thread wrapper tracking active sessions so scheduler_stop waits for clean teardown */
static void *connection_handler_thread(void *arg) {
    ConnArgs *args = (ConnArgs *)arg;
    SchedulerContext *ctx = args->ctx;

    pthread_mutex_lock(&ctx->conn_threads_lock);
    ctx->active_conn_threads++;
    pthread_mutex_unlock(&ctx->conn_threads_lock);

    run_connection_handler(args);

    /* decrement active count and wake shutdown waiter if last thread exited */
    pthread_mutex_lock(&ctx->conn_threads_lock);
    ctx->active_conn_threads--;
    if (ctx->active_conn_threads == 0) {
        pthread_cond_broadcast(&ctx->conn_threads_cond);
    }
    pthread_mutex_unlock(&ctx->conn_threads_lock);

    return NULL;
}

/* main TCP accept loop: spawn a detached handler thread for every accepted peer socket */
void *scheduler_listener_thread_fn(void *arg) {
    SchedulerContext *ctx = (SchedulerContext *)arg;

    while (ctx->running) {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int client_sock = accept(ctx->listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_sock < 0) {
            if (!ctx->running) break;
            if (errno == EINTR) continue;
            usleep(100000); /* out of descriptors or similar: back off instead of spinning */
            continue;
        }
        set_cloexec(client_sock);

        /* bundle peer IP/port + fd for the new thread */
        ConnArgs *args = malloc(sizeof(ConnArgs));
        if (!args) {
            close(client_sock);
            continue;
        }

        args->ctx = ctx;
        args->sock_fd = client_sock;
        inet_ntop(AF_INET, &client_addr.sin_addr, args->client_ip, sizeof(args->client_ip));
        args->client_port = ntohs(client_addr.sin_port);

        pthread_t th;
        if (pthread_create(&th, NULL, connection_handler_thread, args) != 0) {
            free(args);
            close(client_sock);
            continue;
        }
        pthread_detach(th);
    }

    return NULL;
}
