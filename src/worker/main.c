/* Find the scheduler, register, then serve it until drained. */
#include "worker.h"
#include "socket_helper.h"
#include "discovery.h"
#include "log.h"
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define TICK_MS             100
#define DRAIN_ACK_WAIT_MS   3000

char worker_tag[32] = "WORKER";

typedef struct {
    int cores, ram_mb, gpu;
    int discovery_port;
    const char *fallback_ip;
    int fallback_port;
} Options;

static volatile sig_atomic_t draining;
static uint64_t last_heartbeat_ms;

static void request_drain(int sig) {
    (void)sig;
    draining = 1;
}

static int heartbeat_if_due(void) {
    uint64_t now = monotonic_ms();
    if (now - last_heartbeat_ms < HEARTBEAT_INTERVAL_SEC * 1000) return 0;
    last_heartbeat_ms = now;
    return jobs_send_heartbeat();
}

/* keeps heartbeats flowing while a large program is still arriving */
static void heartbeat_tick(void *arg) {
    (void)arg;
    heartbeat_if_due();
}

/* announce capacity and cache contents; returns the assigned id or -1 */
static int register_worker(int fd, const Options *options) {
    static struct {
        RegisterPayload header;
        char hashes[MAX_CACHE_ENTRIES][HASH_LEN];
    } __attribute__((packed)) request;

    size_t cached = cache_list(request.hashes, MAX_CACHE_ENTRIES);
    request.header = (RegisterPayload){
        to_be32((uint32_t)options->cores), to_be32((uint32_t)options->ram_mb),
        to_be32((uint32_t)options->gpu), to_be32((uint32_t)cached),
    };

    MsgHeader hdr;
    void *payload = NULL;
    int id = -1;
    if (send_msg(fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &request,
                 (uint32_t)(sizeof(request.header) + cached * HASH_LEN)) == 0 &&
        recv_msg(fd, &hdr, &payload, MAX_HANDSHAKE_BYTES) > 0 &&
        hdr.msg_type == MSG_WORKER_REGISTER_RESP && hdr.status == STATUS_OK &&
        payload && hdr.payload_len >= sizeof(IdPayload)) {
        id = (int)from_be32(((IdPayload *)payload)->id);
    }
    free(payload);
    return id;
}

/* returns a registered connection, or -1 */
static int connect_to_scheduler(const Options *options) {
    char ip[64];
    int port;

    snprintf(worker_tag, sizeof(worker_tag), "WORKER");
    log_line(worker_tag, "Looking for scheduler via UDP discovery (port %d)...", options->discovery_port);
    int found = discover_scheduler(options->discovery_port, options->fallback_ip,
                                   options->fallback_port, ip, &port);
    if (found == DISCOVERY_ERROR) {
        log_line(worker_tag, "Error: No discovery reply and no fallback address provided.");
        return -1;
    }
    log_line(worker_tag, found == DISCOVERY_SUCCESS ? "Scheduler found at %s:%d."
                                                    : "No discovery reply, using fallback %s:%d.", ip, port);

    int fd = connect_tcp(ip, port);
    if (fd < 0) {
        log_line(worker_tag, "Error: Failed to connect to scheduler at %s:%d: %s", ip, port, strerror(errno));
        return -1;
    }

    int id = register_worker(fd, options);
    if (id < 0) {
        log_line(worker_tag, "Error: Registration failed.");
        close(fd);
        return -1;
    }

    snprintf(worker_tag, sizeof(worker_tag), "WORKER %d", id);
    log_line(worker_tag, "Registered successfully. ID: %d. Capacity: %d Cores, %dMB RAM, %d GPU.",
             id, options->cores, options->ram_mb, options->gpu);
    return fd;
}

static void show_prompt(void) {
    if (isatty(STDIN_FILENO) && !draining) {
        printf("worker> ");
        fflush(stdout);
    }
}

/* the console accepts one command, `drain`. returns false at end of input */
static bool read_console(void) {
    static char line[64];
    static size_t len;

    char chunk[64];
    ssize_t n = read(STDIN_FILENO, chunk, sizeof(chunk));
    if (n <= 0) return n < 0 && errno == EINTR;

    for (ssize_t i = 0; i < n; i++) {
        if (chunk[i] != '\n') {
            if (len < sizeof(line) - 1 && chunk[i] != ' ' && chunk[i] != '\r') line[len++] = chunk[i];
            continue;
        }
        line[len] = '\0';
        len = 0;
        if (strcmp(line, "drain") == 0) draining = 1;
        show_prompt();
    }
    return true;
}

static void handle_message(const MsgHeader *hdr, void *payload, bool *drain_acked) {
    int job_id = payload && hdr->payload_len >= sizeof(IdPayload)
                     ? (int)from_be32(((IdPayload *)payload)->id) : 0;

    switch (hdr->msg_type) {
        case MSG_WORKER_JOB_DISPATCH:
            if (hdr->payload_len >= sizeof(DispatchPayload)) jobs_start(payload, hdr->payload_len);
            break;
        case MSG_WORKER_JOB_KILL:
            jobs_cancel(job_id);
            break;
        case MSG_WORKER_JOB_MIGRATE:
            jobs_migrate(job_id);
            break;
        case MSG_WORKER_DRAIN_ACK:
            *drain_acked = true;
            break;
        default:
            break;
    }
}

/* returns true once drained, false if the connection was lost */
static bool serve(int fd) {
    static bool console_open = true;
    uint64_t drain_sent_ms = 0;
    bool drain_acked = false;

    jobs_connect(fd);
    last_heartbeat_ms = monotonic_ms();
    show_prompt();

    for (;;) {
        if (draining) {
            if (!drain_sent_ms) {
                log_line(worker_tag, "Draining initiated locally.");
                send_msg(fd, MSG_WORKER_DRAIN_NOTIFY, STATUS_OK, NULL, 0);
                drain_sent_ms = monotonic_ms();
            }
            /* wait for the ack: a job dispatched just before the notice must still run */
            if (jobs_active() == 0 &&
                (drain_acked || monotonic_ms() - drain_sent_ms > DRAIN_ACK_WAIT_MS)) {
                log_line(worker_tag, "Drain complete (0 active jobs). Exiting gracefully.");
                return true;
            }
        }

        struct pollfd pfd[2] = {
            { .fd = fd, .events = POLLIN },
            { .fd = console_open ? STDIN_FILENO : -1, .events = POLLIN },
        };
        if (poll(pfd, 2, TICK_MS) < 0 && errno != EINTR) return false;

        if (pfd[1].revents & (POLLIN | POLLHUP | POLLERR)) console_open = read_console();

        if (pfd[0].revents & (POLLIN | POLLHUP | POLLERR)) {
            MsgHeader hdr;
            void *payload = NULL;
            if (recv_msg_tick(fd, &hdr, &payload, MAX_FRAME_PAYLOAD, heartbeat_tick, NULL) <= 0) {
                return false;
            }
            handle_message(&hdr, payload, &drain_acked);
            free(payload);
        }

        jobs_tick();
        if (heartbeat_if_due() < 0) return false;
    }
}

static bool parse_options(int argc, char **argv, Options *options) {
    *options = (Options){ .discovery_port = DEFAULT_DISCOVERY_PORT, .fallback_ip = "" };

    for (int i = 1; i < argc; i++) {
        bool has_value = i + 1 < argc;
        if (strcmp(argv[i], "-cores") == 0 && has_value) {
            options->cores = atoi(argv[++i]);
        } else if (strcmp(argv[i], "-ram") == 0 && has_value) {
            options->ram_mb = atoi(argv[++i]);
        } else if (strcmp(argv[i], "-gpu") == 0 && has_value) {
            options->gpu = atoi(argv[++i]);
        } else if (strcmp(argv[i], "-discovery-port") == 0 && has_value) {
            options->discovery_port = atoi(argv[++i]);
        } else if (argv[i][0] != '-' && !options->fallback_ip[0] && has_value) {
            options->fallback_ip = argv[i];
            options->fallback_port = atoi(argv[++i]);
        } else {
            return false;
        }
    }
    return options->cores > 0 && options->ram_mb > 0 && options->gpu >= 0 && options->gpu <= MAX_GPUS;
}

int main(int argc, char **argv) {
    Options options;
    if (!parse_options(argc, argv, &options)) {
        fprintf(stderr, "Usage: %s [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> "
                        "[-gpu <num>] [-discovery-port <port>]\n", argv[0]);
        return 1;
    }

    setvbuf(stdout, NULL, _IOLBF, 0);
    telemetry_clamp_to_hardware(&options.cores, &options.ram_mb);
    if (cache_init() != 0 || sandbox_init() != 0) {
        fprintf(stderr, "Error: cannot set up the cache or sandbox directory: %s\n", strerror(errno));
        return 1;
    }
    log_line(worker_tag, "Job directory: %s", sandbox_root());
    if (geteuid() != 0) {
        log_line(worker_tag, "Warning: Running without sudo/root. Jobs will run without privilege-dropping.");
    }

    /* Ctrl+C drains: running jobs finish, no new ones arrive */
    struct sigaction sa = { .sa_handler = request_drain };
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    int status = 0;
    bool ever_connected = false;
    for (;;) {
        int fd = connect_to_scheduler(&options);
        if (fd >= 0) {
            ever_connected = true;
            bool drained = serve(fd);
            close(fd);
            if (drained) break;

            /* a new scheduler session may reuse job ids, so nothing is carried over */
            log_line(worker_tag, "Connection to scheduler lost.");
            jobs_kill_all();
        }
        if (draining) break;
        if (!ever_connected && !options.fallback_ip[0]) {
            status = 1;
            break;
        }
        sleep(2);
        if (draining) break;    /* Ctrl+C interrupts the wait */
    }

    sandbox_cleanup();
    return status;
}
