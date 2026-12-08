#include "worker.h"
#include "socket_helper.h"
#include "log.h"
#include "job_runner.h"
#include "cache.h"
#include "discovery.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <poll.h>
#include <errno.h>
#include <arpa/inet.h>
#include <sys/wait.h>

static WorkerContext g_ctx;
static JobManager g_job_mgr;
static uint64_t g_last_heartbeat_ms;

/* signal handler for Ctrl+C / SIGTERM: enter DRAINING so in-flight jobs finish cleanly */
static void sigint_handler(int sig) {
    (void)sig;
    g_ctx.draining = true;
    /* if not registered yet, skip draining and exit main loop right away */
    if (!g_ctx.registered) {
        g_ctx.running = false;
    }
}

/* print worker CLI flags */
static void print_usage(const char *prog_name) {
    fprintf(stderr, "Usage: %s [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]\n", prog_name);
}

/* discover scheduler (or use CLI fallback), open TCP socket, register capacity, and send cache list */
int worker_connect_and_register(WorkerContext *ctx) {
    /* try UDP broadcast discovery first; only fall back to static IP:port after retries fail */
    log_line("WORKER", "Looking for scheduler via UDP discovery (port %d)...", ctx->discovery_port);
    int found = client_discover_scheduler(ctx->discovery_port, ctx->fallback_ip, ctx->fallback_port,
                                       ctx->sched_ip, &ctx->sched_port, "worker");
    if (found == DISCOVERY_SUCCESS) {
        log_line("WORKER", "Scheduler found at %s:%d.", ctx->sched_ip, ctx->sched_port);
    } else if (found == DISCOVERY_FALLBACK) {
        log_line("WORKER", "No discovery reply, using fallback %s:%d.", ctx->sched_ip, ctx->sched_port);
    } else {
        log_line("WORKER", "Error: No discovery reply and no fallback address provided.");
        return -1;
    }

    /* establish TCP control connection to scheduler */
    log_line("WORKER", "Connecting to scheduler at %s:%d...", ctx->sched_ip, ctx->sched_port);
    ctx->sock_fd = connect_tcp(ctx->sched_ip, ctx->sched_port);
    if (ctx->sock_fd < 0) {
        log_line("WORKER", "Error: Failed to connect to scheduler at %s:%d: %s",
                 ctx->sched_ip, ctx->sched_port, strerror(errno));
        return -1;
    }

    /* send clamped worker resources in registration handshake */
    WorkerRegisterReqPayload reg_req;
    memset(&reg_req, 0, sizeof(reg_req));
    reg_req.cores = htonl(ctx->cores);
    reg_req.ram_mb = htonl(ctx->ram_mb);
    reg_req.gpu = htonl(ctx->gpu);

    /* the cache inventory travels with the request, so it is known before any dispatch */
    size_t inv_len = 0;
    char *inventory = worker_cache_build_report(0, &inv_len);
    char *reg_buf = malloc(sizeof(reg_req) + inv_len);
    size_t reg_len = sizeof(reg_req) + (inventory ? inv_len : 0);
    if (reg_buf) {
        memcpy(reg_buf, &reg_req, sizeof(reg_req));
        if (inventory) memcpy(reg_buf + sizeof(reg_req), inventory, inv_len);
    }
    int sent = reg_buf ? send_msg(ctx->sock_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, reg_buf, (uint32_t)reg_len) : -1;
    free(inventory);
    free(reg_buf);

    if (sent < 0) {
        log_line("WORKER", "Error: Failed to send registration request.");
        close(ctx->sock_fd);
        ctx->sock_fd = -1;
        return -1;
    }

    /* block for scheduler registration ack containing assigned worker ID */
    MsgHeader resp_hdr;
    void *payload = NULL;
    int res = recv_msg(ctx->sock_fd, &resp_hdr, &payload);
    if (res <= 0 || resp_hdr.msg_type != MSG_WORKER_REGISTER_RESP || resp_hdr.status != STATUS_OK || !payload) {
        log_line("WORKER", "Error: Registration failed or invalid response from scheduler.");
        if (payload) free(payload);
        close(ctx->sock_fd);
        ctx->sock_fd = -1;
        return -1;
    }

    /* decode assigned worker ID (network byte order with host-order guard) */
    WorkerRegisterRespPayload *reg_resp = (WorkerRegisterRespPayload *)payload;
    int worker_id = (int)ntohl(reg_resp->worker_id);
    if (worker_id <= 0 || worker_id > 1000000) {
        worker_id = reg_resp->worker_id;
    }
    free(payload);

    ctx->id = worker_id;
    ctx->registered = true;
    ctx->drain_acked = false;

    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);
    log_line(tag, "Registered successfully. ID: %d. Capacity: %d Cores, %dMB RAM, %d GPU.",
             ctx->id, ctx->cores, ctx->ram_mb, ctx->gpu);
    log_line(tag, "Heartbeat active. Waiting for jobs...");

    /* scan local cache folder on connect/reconnect so scheduler skips re-uploading cached binaries */
    worker_cache_send_report(ctx->sock_fd, ctx->id);

    return 0;
}

/* wipe any local sandboxed jobs immediately if scheduler TCP connection dies */
static void kill_running_jobs_on_disconnect(JobManager *jm) {
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        if (jm->jobs[i].is_running) {
            kill(-jm->jobs[i].pid, SIGKILL);
            kill(jm->jobs[i].pid, SIGKILL);
            waitpid(jm->jobs[i].pid, NULL, 0);
            cleanup_job_directory(jm->jobs[i].job_id);
            jm->jobs[i].is_running = false;
        }
    }
    jm->count = 0;
    jm->prepared_job_id = 0; /* a new scheduler session may reuse job ids */
}

/* send a heartbeat every 2s; also runs while a large binary is still arriving */
static int heartbeat_if_due(WorkerContext *ctx) {
    uint64_t now_ms = worker_get_time_ms();
    if (now_ms - g_last_heartbeat_ms < HEARTBEAT_INTERVAL_SEC * 1000ULL) return 0;
    g_last_heartbeat_ms = now_ms;
    return job_manager_send_heartbeat(&g_job_mgr, ctx);
}

static void heartbeat_tick(void *arg) {
    heartbeat_if_due((WorkerContext *)arg);
}

/* main event loop: poll scheduler socket + stdin, manage active jobs, send heartbeats */
static void run_worker_loop(WorkerContext *ctx) {
    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);

    struct pollfd pfd[2];
    g_last_heartbeat_ms = worker_get_time_ms();
    uint64_t drain_sent_ms = 0;
    bool drain_notified = false;
    bool stdin_open = true;

    if (isatty(STDIN_FILENO)) {
        printf("worker> ");
        fflush(stdout);
    }

    while (ctx->running) {
        /* on DRAINING, notify scheduler once and exit cleanly once 0 jobs remain */
        if (ctx->draining) {
            if (!drain_notified) {
                log_line(tag, "Draining initiated locally.");
                send_msg(ctx->sock_fd, MSG_WORKER_DRAIN_NOTIFY, STATUS_OK, NULL, 0);
                drain_notified = true;
                drain_sent_ms = worker_get_time_ms();
            }
            /* wait for the ack: a job dispatched just before the notice must still be run */
            if (job_manager_active_count(&g_job_mgr) == 0 &&
                (ctx->drain_acked || worker_get_time_ms() - drain_sent_ms > 3000)) {
                log_line(tag, "Drain complete (0 active jobs). Exiting gracefully.");
                close(ctx->sock_fd);
                ctx->sock_fd = -1;
                exit(0);
            }
        }

        /* enforce wall-clock deadlines, reap finished children, and stream output logs */
        job_manager_check_timeouts_and_reap(&g_job_mgr, ctx);
        job_manager_stream_output(&g_job_mgr, ctx);

        /* watch both scheduler TCP socket and optional admin stdin */
        pfd[0].fd = ctx->sock_fd;
        pfd[0].events = POLLIN;
        pfd[0].revents = 0;

        pfd[1].fd = stdin_open ? STDIN_FILENO : -1;
        pfd[1].events = POLLIN;
        pfd[1].revents = 0;

        /* 100ms poll tick keeps timeout checks, output streaming, and checkpoint scans responsive */
        int poll_res = poll(pfd, 2, 100);
        if (poll_res < 0) {
            if (errno == EINTR) continue;
            break;
        }

        /* check local worker console for 'drain' command */
        if (stdin_open && (pfd[1].revents & (POLLIN | POLLHUP | POLLERR))) {
            char line[128];
            if (fgets(line, sizeof(line), stdin)) {
                /* trim whitespace around command */
                size_t len = strlen(line);
                while (len > 0 && (line[len - 1] == '\r' || line[len - 1] == '\n' || line[len - 1] == ' ' || line[len - 1] == '\t')) {
                    line[--len] = '\0';
                }
                char *cmd = line;
                while (*cmd == ' ' || *cmd == '\t') cmd++;

                if (strcmp(cmd, "drain") == 0) {
                    ctx->draining = true;
                }
                if (isatty(STDIN_FILENO) && !ctx->draining) {
                    printf("worker> ");
                    fflush(stdout);
                }
            } else {
                stdin_open = false;
            }
        }

        /* handle incoming control messages from scheduler */
        if (pfd[0].revents & (POLLIN | POLLHUP | POLLERR)) {
            MsgHeader hdr;
            void *payload = NULL;
            int r = recv_msg_tick(ctx->sock_fd, &hdr, &payload, heartbeat_tick, ctx);
            if (r <= 0) {
                log_line(tag, "Connection to scheduler dropped.");
                if (payload) free(payload);
                close(ctx->sock_fd);
                ctx->sock_fd = -1;
                ctx->registered = false;

                /* kill local jobs before reconnecting as a fresh worker */
                kill_running_jobs_on_disconnect(&g_job_mgr);
                break;
            }

            /* dispatch new job, preload checkpoint state, kill canceled job, or migrate job */
            if (hdr.msg_type == MSG_WORKER_JOB_DISPATCH && payload &&
                hdr.payload_len >= sizeof(JobDispatchPayload)) {
                job_manager_start_job(&g_job_mgr, ctx, (JobDispatchPayload *)payload, hdr.payload_len);
            } else if (hdr.msg_type == MSG_WORKER_CHECKPOINT_DATA && payload &&
                       hdr.payload_len >= sizeof(WorkerCheckpointDataPayload)) {
                job_manager_handle_checkpoint_data(&g_job_mgr, ctx, (WorkerCheckpointDataPayload *)payload, hdr.payload_len);
            } else if (hdr.msg_type == MSG_WORKER_JOB_KILL && payload &&
                       hdr.payload_len >= sizeof(JobKillPayload)) {
                JobKillPayload *kp = (JobKillPayload *)payload;
                int kill_jid = ntohl(kp->job_id);
                if (kill_jid <= 0) kill_jid = kp->job_id;
                job_manager_cancel_job(&g_job_mgr, ctx, kill_jid);
            } else if (hdr.msg_type == MSG_WORKER_JOB_MIGRATE_CMD && payload &&
                       hdr.payload_len >= sizeof(JobMigrateCmdPayload)) {
                JobMigrateCmdPayload *mp = (JobMigrateCmdPayload *)payload;
                int mig_jid = ntohl(mp->job_id);
                if (mig_jid <= 0) mig_jid = mp->job_id;
                job_manager_migrate_job(&g_job_mgr, ctx, mig_jid);
            } else if (hdr.msg_type == MSG_WORKER_DRAIN_ACK) {
                ctx->drain_acked = true;
            }

            if (payload) free(payload);
        }

        /* tick job watchers again right after handling scheduler commands */
        job_manager_check_timeouts_and_reap(&g_job_mgr, ctx);
        job_manager_stream_output(&g_job_mgr, ctx);
        job_manager_check_checkpoints(&g_job_mgr, ctx);

        /* heartbeat with live telemetry */
        if (heartbeat_if_due(ctx) < 0) {
            log_line(tag, "Failed to send heartbeat. Connection lost.");
            close(ctx->sock_fd);
            ctx->sock_fd = -1;
            ctx->registered = false;
            kill_running_jobs_on_disconnect(&g_job_mgr);
            break;
        }
    }
}

int main(int argc, char *argv[]) {
    /* initialize worker state, active-job table, and local binary cache folder */
    memset(&g_ctx, 0, sizeof(g_ctx));
    job_manager_init(&g_job_mgr);
    worker_cache_init(NULL);
    g_ctx.discovery_port = DEFAULT_DISCOVERY_PORT;
    g_ctx.running = true;

    /* parse hardware flags (-cores, -ram, -gpu, -discovery-port) and optional <ip> <port> in any order */
    for (int idx = 1; idx < argc; idx++) {
        if (strcmp(argv[idx], "-cores") == 0 && idx + 1 < argc) {
            g_ctx.cores = atoi(argv[++idx]);
        } else if (strcmp(argv[idx], "-ram") == 0 && idx + 1 < argc) {
            g_ctx.ram_mb = atoi(argv[++idx]);
        } else if (strcmp(argv[idx], "-gpu") == 0 && idx + 1 < argc) {
            g_ctx.gpu = atoi(argv[++idx]);
        } else if (strcmp(argv[idx], "-discovery-port") == 0 && idx + 1 < argc) {
            g_ctx.discovery_port = atoi(argv[++idx]);
        } else if (argv[idx][0] != '-' && g_ctx.fallback_ip[0] == '\0') {
            strncpy(g_ctx.fallback_ip, argv[idx], sizeof(g_ctx.fallback_ip) - 1);
            if (idx + 1 < argc && argv[idx + 1][0] != '-') {
                g_ctx.fallback_port = atoi(argv[++idx]);
            }
        } else {
            fprintf(stderr, "Unknown argument: %s\n", argv[idx]);
            print_usage(argv[0]);
            return 1;
        }
    }

    if (g_ctx.gpu < 0) g_ctx.gpu = 0;
    if (g_ctx.cores <= 0 || g_ctx.ram_mb <= 0) {
        print_usage(argv[0]);
        return 1;
    }

    /* warn early when started unprivileged since setuid("nobody") requires root */
    if (geteuid() != 0) {
        log_line("WORKER", "Warning: Running without sudo/root. Jobs will run without privilege-dropping.");
    }

    /* clamp advertised cores and RAM down to actual host specs */
    clamp_resources(&g_ctx.cores, &g_ctx.ram_mb);

    /* wire SIGINT/SIGTERM to trigger graceful worker drain */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sigint_handler;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    /* a vanished scheduler must surface as a send error, never kill the worker */
    signal(SIGPIPE, SIG_IGN);

    /* exit on initial startup if no fallback exists, otherwise re-discover and reconnect after drops */
    bool ever_connected = false;
    while (g_ctx.running) {
        if (worker_connect_and_register(&g_ctx) == 0) {
            ever_connected = true;
            run_worker_loop(&g_ctx);
        } else {
            if (!g_ctx.running || g_ctx.draining) {
                break;
            }
            if (!ever_connected && (g_ctx.fallback_ip[0] == '\0' || g_ctx.fallback_port <= 0)) {
                return 1;
            }
            sleep(2);
        }
    }

    return 0;
}
