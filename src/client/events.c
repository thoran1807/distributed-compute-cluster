#include "client.h"
#include "socket_helper.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <poll.h>
#include <arpa/inet.h>

volatile sig_atomic_t g_got_sigint = 0;
volatile sig_atomic_t g_in_follow_mode = 0;

/* signal handler: record SIGINT and redraw prompt (or bare newline while inside logs -f) */
void client_sigint_handler(int sig) {
    (void)sig;
    g_got_sigint = 1;
    if (!g_in_follow_mode) {
        const char msg[] = "\nclient> ";
        ssize_t w = write(STDOUT_FILENO, msg, sizeof(msg) - 1);
        (void)w;
    } else {
        const char msg[] = "\n";
        ssize_t w = write(STDOUT_FILENO, msg, sizeof(msg) - 1);
        (void)w;
    }
}

/* wait synchronously for an expected RPC response while printing any interleaved async [Event] pushes */
int client_wait_for_response(int sock_fd, uint16_t expected_type, MsgHeader *hdr_out, void **payload_out) {
    while (1) {
        MsgHeader hdr;
        void *payload = NULL;
        int res = recv_msg(sock_fd, &hdr, &payload);
        if (res <= 0) {
            return -1;
        }

        /* print pushed events immediately so they don't get discarded before our response arrives */
        if (hdr.msg_type == MSG_EVENT_PUSH && payload != NULL) {
            EventPushPayload *evt = (EventPushPayload *)payload;
            if (strncmp(evt->event_text, "[Event]", 7) == 0) {
                printf("%s\n", evt->event_text);
            } else {
                printf("[Event] %s\n", evt->event_text);
            }
            fflush(stdout);
            free(payload);
            continue;
        }

        if (hdr.msg_type == expected_type) {
            if (hdr_out) *hdr_out = hdr;
            if (payload_out) *payload_out = payload;
            else if (payload) free(payload);
            return 0;
        }

        if (payload) free(payload);
    }
}

/* ctrl+c out of follow mode: unsubscribe and swallow what was already on the way */
static void stop_following(int sock_fd) {
    if (send_msg(sock_fd, MSG_LOGS_UNSUB_REQ, STATUS_OK, NULL, 0) < 0) return;

    struct pollfd pfd = { .fd = sock_fd, .events = POLLIN, .revents = 0 };
    while (poll(&pfd, 1, 2000) > 0) {
        MsgHeader hdr;
        void *payload = NULL;
        if (recv_msg(sock_fd, &hdr, &payload) <= 0) break;
        if (hdr.msg_type == MSG_EVENT_PUSH && payload != NULL) {
            printf("%s\n", ((EventPushPayload *)payload)->event_text);
        }
        free(payload);
        if (hdr.msg_type == MSG_LOGS_UNSUB_ACK) break;
    }
    fflush(stdout);
}

/* request job logs, optionally staying in live follow (-f) mode until EOF or Ctrl+C */
void client_handle_logs_cmd(int sock_fd, const char *cmd_line) {
    char copy[256];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    char *saveptr = NULL;
    strtok_r(copy, " \t", &saveptr); /* "logs" */
    char *arg1 = strtok_r(NULL, " \t", &saveptr);
    if (!arg1) {
        printf("[Client] Usage: logs <job_id> [-f]\n");
        return;
    }

    /* accept either 'logs <id> -f' or 'logs -f <id>' */
    int job_id = 0;
    bool follow = false;
    if (strcmp(arg1, "-f") == 0) {
        follow = true;
        char *arg2 = strtok_r(NULL, " \t", &saveptr);
        if (!arg2) {
            printf("[Client] Usage: logs <job_id> [-f]\n");
            return;
        }
        job_id = atoi(arg2);
    } else {
        job_id = atoi(arg1);
        char *arg2 = strtok_r(NULL, " \t", &saveptr);
        if (arg2 && strcmp(arg2, "-f") == 0) {
            follow = true;
        }
    }

    if (job_id <= 0) {
        printf("[Client] Error: Invalid job ID. Must be positive integer.\n");
        return;
    }

    JobLogsReqPayload req;
    memset(&req, 0, sizeof(req));
    req.job_id = htonl(job_id);
    req.follow = follow;

    if (send_msg(sock_fd, MSG_LOGS_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send logs request.\n");
        return;
    }

    g_got_sigint = 0;
    if (follow) {
        g_in_follow_mode = 1;
    }
    bool interrupted = false;

    /* stream MSG_LOGS_DATA packets (and interleaved events) until EOF or Ctrl+C */
    while (1) {
        if (g_got_sigint) {
            g_got_sigint = 0;
            interrupted = true;
            break;
        }

        struct pollfd pfd;
        pfd.fd = sock_fd;
        pfd.events = POLLIN;

        /* 100ms poll timeout ensures Ctrl+C exits follow loop quickly even if EINTR behaves differently */
        int pret = poll(&pfd, 1, 100);
        if (pret < 0) {
            if (errno == EINTR || g_got_sigint) {
                g_got_sigint = 0;
                interrupted = true;
            }
            break;
        }
        if (pret == 0) {
            continue;
        }

        MsgHeader hdr;
        void *payload = NULL;
        int res = recv_msg(sock_fd, &hdr, &payload);
        if (res <= 0) {
            if (g_got_sigint) {
                g_got_sigint = 0;
                break;
            }
            fprintf(stderr, "[Client] Connection closed while receiving logs.\n");
            break;
        }

        if (hdr.msg_type == MSG_EVENT_PUSH && payload != NULL) {
            EventPushPayload *evt = (EventPushPayload *)payload;
            if (strncmp(evt->event_text, "[Event]", 7) == 0) {
                printf("%s\n", evt->event_text);
            } else {
                printf("[Event] %s\n", evt->event_text);
            }
            fflush(stdout);
            free(payload);
            continue;
        }

        if (hdr.status == STATUS_ERR_NOT_FOUND) {
            printf("[Job %d] Logs not found.\n", job_id);
            if (payload) free(payload);
            /* take the matching EOF too, or the next logs command would read it */
            if (hdr.msg_type == MSG_LOGS_DATA && poll(&pfd, 1, 1000) > 0) {
                void *eof = NULL;
                MsgHeader eof_hdr;
                recv_msg(sock_fd, &eof_hdr, &eof);
                free(eof);
            }
            break;
        }

        /* handle framed JobOutputPayload chunks (or raw buffered log text) and print straight to stdout */
        if (hdr.msg_type == MSG_LOGS_DATA && payload != NULL) {
            if (hdr.payload_len >= sizeof(JobOutputPayload)) {
                JobOutputPayload *out = (JobOutputPayload *)payload;
                uint32_t chunk_len = ntohl(out->chunk_len);
                int j = ntohl(out->job_id);
                if (j == job_id && chunk_len > 0 && chunk_len <= hdr.payload_len - sizeof(JobOutputPayload)) {
                    char *text = (char *)payload + sizeof(JobOutputPayload);
                    fwrite(text, 1, chunk_len, stdout);
                    fflush(stdout);
                    free(payload);
                    continue;
                }
            }
            if (hdr.payload_len > 0) {
                fwrite((char *)payload, 1, hdr.payload_len, stdout);
                fflush(stdout);
            }
            free(payload);
        } else if (hdr.msg_type == MSG_LOGS_EOF) {
            /* scheduler closes follow stream once job reaches COMPLETED / FAILED / CANCELLED */
            if (payload) free(payload);
            if (follow) {
                printf("-- Job %d finished --\n", job_id);
                fflush(stdout);
            }
            break;
        } else {
            if (payload) free(payload);
        }
    }

    if (interrupted && follow) stop_following(sock_fd);
    g_in_follow_mode = 0;
}
