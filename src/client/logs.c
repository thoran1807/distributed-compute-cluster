#include "client.h"
#include "socket_helper.h"
#include <errno.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static volatile sig_atomic_t interrupted;
static volatile sig_atomic_t following;

static void on_sigint(int sig) {
    (void)sig;
    interrupted = 1;
    /* at the prompt, show a fresh one */
    const char *text = following ? "\n" : "\nclient> ";
    ssize_t ignored = write(STDOUT_FILENO, text, strlen(text));
    (void)ignored;
}

void client_install_sigint_handler(void) {
    struct sigaction sa = { .sa_handler = on_sigint };
    sigaction(SIGINT, &sa, NULL);
}

/* leave `logs -f`: unsubscribe and discard output that was already on its way */
static void stop_following(int fd) {
    if (send_msg(fd, MSG_LOGS_UNSUB_REQ, STATUS_OK, NULL, 0) < 0) return;

    struct pollfd pfd = { .fd = fd, .events = POLLIN };
    while (poll(&pfd, 1, 2000) > 0) {
        MsgHeader hdr;
        void *payload;
        if (recv_msg(fd, &hdr, &payload, MAX_FRAME_PAYLOAD) <= 0) return;
        if (hdr.msg_type == MSG_EVENT_PUSH && payload) puts(payload);
        free(payload);
        if (hdr.msg_type == MSG_LOGS_UNSUB_ACK) return;
    }
}

static bool parse_logs_arguments(char *args, int *job_id, bool *follow) {
    char *save = NULL;
    *job_id = 0;
    *follow = false;
    for (char *t = strtok_r(args, " \t", &save); t; t = strtok_r(NULL, " \t", &save)) {
        if (strcmp(t, "-f") == 0) {
            *follow = true;
        } else if (*job_id || !parse_int(t, 1, INT_MAX, job_id)) {
            return false;
        }
    }
    return *job_id > 0;
}

void client_cmd_logs(int fd, char *args) {
    int job_id;
    bool follow;
    if (!parse_logs_arguments(args, &job_id, &follow)) {
        printf("[Client] Usage: logs <job_id> [-f]\n");
        return;
    }

    LogsReqPayload req = { to_be32((uint32_t)job_id), follow };
    if (send_msg(fd, MSG_LOGS_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send logs request.\n");
        return;
    }

    interrupted = 0;
    following = follow;

    while (!interrupted) {
        struct pollfd pfd = { .fd = fd, .events = POLLIN };
        int ready = poll(&pfd, 1, 100);
        if (ready == 0 || (ready < 0 && errno == EINTR)) continue;

        MsgHeader hdr;
        void *payload;
        if (ready < 0 || recv_msg(fd, &hdr, &payload, MAX_FRAME_PAYLOAD) <= 0) {
            fprintf(stderr, "[Client] Connection closed while receiving logs.\n");
            break;
        }

        bool done = hdr.msg_type == MSG_LOGS_EOF;
        if (hdr.msg_type == MSG_EVENT_PUSH && payload) {
            puts(payload);
        } else if (hdr.msg_type == MSG_LOGS_DATA && payload) {
            fwrite(payload, 1, hdr.payload_len, stdout);
        } else if (done && hdr.status != STATUS_OK) {
            printf("[Job %d] Logs not found.\n", job_id);
        } else if (done && follow) {
            printf("-- Job %d finished --\n", job_id);
        }
        fflush(stdout);
        free(payload);
        if (done) break;
    }

    if (interrupted && follow) stop_following(fd);
    following = 0;
}
