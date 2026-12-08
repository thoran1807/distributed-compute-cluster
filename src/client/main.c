#include "client.h"
#include "socket_helper.h"
#include "discovery.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <poll.h>
#include <sys/socket.h>

/* discover scheduler via UDP broadcast first, using optional IP:port only as fallback */
static int perform_discovery(int discovery_port, const char *fallback_ip, int fallback_port, char *out_ip, int *out_port) {
    printf("[Client] Looking for Scheduler via UDP discovery (port %d)...\n", discovery_port);
    int dres = client_discover_scheduler(discovery_port, fallback_ip, fallback_port, out_ip, out_port, "client");
    if (dres == DISCOVERY_SUCCESS) {
        printf("[Client] Scheduler found at %s:%d.\n", out_ip, *out_port);
        return 0;
    } else if (dres == DISCOVERY_FALLBACK) {
        printf("[Client] No discovery reply, using fallback %s:%d.\n", out_ip, *out_port);
        return 0;
    } else {
        fprintf(stderr, "[Client] Error: Discovery failed and no fallback address provided.\n");
        return -1;
    }
}

/* send username login handshake and wait for scheduler acknowledgment */
static int send_login_request(int fd, const char *username) {
    LoginReqPayload login_req;
    memset(&login_req, 0, sizeof(login_req));
    snprintf(login_req.username, sizeof(login_req.username), "%s", username);

    if (send_msg(fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &login_req, sizeof(login_req)) < 0) {
        fprintf(stderr, "[Client] Failed to send login request to scheduler.\n");
        return -1;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    int res = recv_msg(fd, &resp_hdr, &payload);
    if (res <= 0 || resp_hdr.status != STATUS_OK) {
        fprintf(stderr, "[Client] Login rejected by scheduler.\n");
        if (payload) free(payload);
        return -1;
    }
    if (payload) free(payload);
    return 0;
}

/* auto-reconnect loop when scheduler connection drops: re-discover, reconnect TCP, and re-login seamlessly */
static int reconnect_scheduler(int discovery_port, const char *fallback_ip, int fallback_port, const char *username, char *out_ip, int *out_port) {
    printf("\n[Client] Connection lost. Reconnecting...\n");
    while (1) {
        sleep(1);
        int dres = client_discover_scheduler(discovery_port, fallback_ip, fallback_port, out_ip, out_port, "client");
        if (dres != DISCOVERY_ERROR) {
            int fd = connect_tcp(out_ip, *out_port);
            if (fd >= 0) {
                if (send_login_request(fd, username) == 0) {
                    printf("[Client] Reconnected and logged in as %s.\n", username);
                    return fd;
                }
                close(fd);
            }
        }
    }
}

/* non-blocking stdin line accumulator so piped or multi-command inputs work cleanly across poll() */
static char g_stdin_buf[2048];
static size_t g_stdin_len = 0;

/* extract one complete newline-terminated command out of g_stdin_buf */
static int get_next_stdin_line(char *line_out, size_t max_len) {
    char *nl = memchr(g_stdin_buf, '\n', g_stdin_len);
    if (!nl) {
        return 0; /* wait until full newline arrives */
    }

    size_t line_len = nl - g_stdin_buf;
    size_t copy_len = (line_len < max_len - 1) ? line_len : max_len - 1;
    memcpy(line_out, g_stdin_buf, copy_len);
    line_out[copy_len] = '\0';

    /* strip trailing CR from Windows CRLF inputs */
    if (copy_len > 0 && line_out[copy_len - 1] == '\r') {
        line_out[copy_len - 1] = '\0';
    }

    size_t consumed = line_len + 1;
    memmove(g_stdin_buf, g_stdin_buf + consumed, g_stdin_len - consumed);
    g_stdin_len -= consumed;
    g_stdin_buf[g_stdin_len] = '\0';
    return 1;
}

/* read newly arrived stdin bytes into buffer and return 1 if a complete line is ready, -1 on EOF */
static int read_from_stdin_fd(char *line_out, size_t max_len) {
    if (get_next_stdin_line(line_out, max_len)) {
        return 1;
    }

    ssize_t n = read(STDIN_FILENO, g_stdin_buf + g_stdin_len, sizeof(g_stdin_buf) - 1 - g_stdin_len);
    if (n <= 0) {
        /* flush last partial line if EOF hit without trailing newline */
        if (n == 0 && g_stdin_len > 0) {
            size_t copy_len = (g_stdin_len < max_len - 1) ? g_stdin_len : max_len - 1;
            memcpy(line_out, g_stdin_buf, copy_len);
            line_out[copy_len] = '\0';
            g_stdin_len = 0;
            return 1;
        }
        return (n == 0) ? -1 : 0;
    }

    g_stdin_len += n;
    g_stdin_buf[g_stdin_len] = '\0';
    return get_next_stdin_line(line_out, max_len);
}

int main(int argc, char *argv[]) {
    int discovery_port = DEFAULT_DISCOVERY_PORT;
    char username[MAX_USERNAME_LEN] = {0};
    char fallback_ip[64] = {0};
    int fallback_port = 0;

    /* parse optional <fallback_ip> <fallback_port> and dashed flags in any order */
    for (int idx = 1; idx < argc; idx++) {
        if (strcmp(argv[idx], "-user") == 0 && idx + 1 < argc) {
            /* never truncate a name that does not fit, ask for another one instead */
            const char *name = argv[++idx];
            if (valid_username(name)) {
                snprintf(username, sizeof(username), "%s", name);
            } else {
                fprintf(stderr, "Invalid username '%s'. Must be 1-31 characters (alphanumeric, _, -, .).\n", name);
            }
        } else if (strcmp(argv[idx], "-discovery-port") == 0 && idx + 1 < argc) {
            discovery_port = atoi(argv[++idx]);
        } else if (argv[idx][0] != '-' && fallback_ip[0] == '\0') {
            snprintf(fallback_ip, sizeof(fallback_ip), "%s", argv[idx]);
            if (idx + 1 < argc && argv[idx + 1][0] != '-') {
                fallback_port = atoi(argv[++idx]);
            }
        }
    }

    /* catch Ctrl+C so logs -f exits gracefully without killing the whole client REPL */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = client_sigint_handler;
    sigaction(SIGINT, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    /* find scheduler via UDP broadcast first */
    char active_ip[64] = {0};
    int active_port = 0;
    if (perform_discovery(discovery_port, fallback_ip, fallback_port, active_ip, &active_port) < 0) {
        return 1;
    }

    /* connect to scheduler TCP port */
    printf("[Client] Connecting to scheduler at %s:%d...\n", active_ip, active_port);
    int sock_fd = connect_tcp(active_ip, active_port);
    if (sock_fd < 0) {
        fprintf(stderr, "[Client] Failed to connect to scheduler at %s:%d.\n", active_ip, active_port);
        return 1;
    }
    printf("[Client] Connected to Scheduler.\n");

    /* prompt interactively until username passes, unless -user already did */
    while (username[0] == '\0') {
        char buf[MAX_USERNAME_LEN * 2];
        printf("Username: ");
        fflush(stdout);
        int r = 0;
        while ((r = read_from_stdin_fd(buf, sizeof(buf))) == 0) {
            struct pollfd pfd;
            pfd.fd = STDIN_FILENO;
            pfd.events = POLLIN;
            poll(&pfd, 1, 100);
        }
        if (r < 0) {
            close(sock_fd);
            return 1;
        }
        if (valid_username(buf)) {
            snprintf(username, sizeof(username), "%.*s", MAX_USERNAME_LEN - 1, buf);
        } else {
            printf("Invalid username. Allowed characters: letters, digits, _, -, . (1 to 31 chars). Please try again.\n");
        }
    }

    /* authenticate username with scheduler */
    if (send_login_request(sock_fd, username) < 0) {
        close(sock_fd);
        return 1;
    }

    printf("Logged in as %s.\n", username);
    printf("client> ");
    fflush(stdout);

    /* interactive poll loop: watch both user stdin and async scheduler [Event] pushes */
    while (1) {
        char line[1024];
        /* drain any buffered commands read in a previous batch before calling poll */
        if (get_next_stdin_line(line, sizeof(line))) {
            if (client_dispatch_command(sock_fd, username, line)) {
                break;
            }
            printf("client> ");
            fflush(stdout);
            continue;
        }

        struct pollfd pfd[2];
        pfd[0].fd = STDIN_FILENO;
        pfd[0].events = POLLIN;
        pfd[1].fd = sock_fd;
        pfd[1].events = POLLIN;

        int pret = poll(pfd, 2, -1);
        if (pret < 0) {
            if (errno == EINTR) {
                if (g_got_sigint) {
                    g_got_sigint = 0;
                }
                continue;
            }
            break;
        }

        /* check scheduler socket for pushed events or disconnects */
        if (pfd[1].revents & (POLLIN | POLLHUP | POLLERR)) {
            MsgHeader hdr;
            void *payload = NULL;
            int n = recv_msg(sock_fd, &hdr, &payload);
            if (n <= 0) {
                /* re-run discovery and auto re-login transparently under the same username */
                close(sock_fd);
                sock_fd = reconnect_scheduler(discovery_port, fallback_ip, fallback_port, username, active_ip, &active_port);
                printf("client> ");
                fflush(stdout);
                continue;
            }

            if (hdr.msg_type == MSG_EVENT_PUSH && payload != NULL) {
                EventPushPayload *evt = (EventPushPayload *)payload;
                if (strncmp(evt->event_text, "[Event]", 7) == 0) {
                    printf("\n%s\nclient> ", evt->event_text);
                } else {
                    printf("\n[Event] %s\nclient> ", evt->event_text);
                }
                fflush(stdout);
            }
            if (payload) free(payload);
        }

        /* read and execute user CLI input when ready */
        if (pfd[0].revents & POLLIN) {
            int ret = read_from_stdin_fd(line, sizeof(line));
            if (ret < 0) {
                /* Ctrl+D EOF exits cleanly */
                printf("\n[Client] Exiting...\n");
                break;
            }
            if (ret == 1) {
                if (client_dispatch_command(sock_fd, username, line)) {
                    break;
                }
                printf("client> ");
                fflush(stdout);
            }
        }
    }

    close(sock_fd);
    return 0;
}
