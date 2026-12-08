#include "client.h"
#include "socket_helper.h"
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

bool parse_int(const char *text, long min, long max, int *out) {
    char *end = NULL;
    errno = 0;
    long value = strtol(text, &end, 10);
    if (errno || end == text || *end || value < min || value > max) return false;
    *out = (int)value;
    return true;
}

int client_request(int fd, uint16_t type, const void *payload, uint32_t len,
                   uint16_t reply_type, MsgHeader *hdr, void **reply) {
    *reply = NULL;
    if (send_msg(fd, type, STATUS_OK, payload, len) < 0) goto lost;

    while (recv_msg(fd, hdr, reply, MAX_FRAME_PAYLOAD) > 0) {
        if (hdr->msg_type == reply_type) return 0;
        if (hdr->msg_type == MSG_EVENT_PUSH && *reply) puts(*reply);
        free(*reply);
        *reply = NULL;
    }

lost:
    fprintf(stderr, "[Client] Lost the connection to the scheduler.\n");
    return -1;
}

/* send a request that carries one id */
static int request_by_id(int fd, uint16_t type, int id, uint16_t reply_type,
                         MsgHeader *hdr, void **reply) {
    IdPayload req = { to_be32((uint32_t)id) };
    return client_request(fd, type, &req, sizeof(req), reply_type, hdr, reply);
}

static bool id_argument(const char *args, const char *usage, int *id) {
    if (parse_int(args, 1, INT_MAX, id)) return true;
    printf("[Client] Usage: %s\n", usage);
    return false;
}

static const char *reply_text(const MsgHeader *hdr, void *reply) {
    if (!reply || hdr->payload_len < sizeof(TextPayload)) return "Request failed.";
    TextPayload *text = reply;
    text->message[sizeof(text->message) - 1] = '\0';
    return text->message;
}

static void cmd_nodes(int fd, char *args) {
    (void)args;
    MsgHeader hdr;
    void *reply;
    if (client_request(fd, MSG_NODES_REQ, NULL, 0, MSG_NODES_RESP, &hdr, &reply) < 0) return;

    size_t count = reply ? hdr.payload_len / sizeof(NodeStatusItem) : 0;
    const NodeStatusItem *nodes = reply;

    printf("--- Cluster Status ---\n");
    if (count == 0) {
        printf("No workers registered in cluster.\n");
    } else {
        printf("%-6s %-10s %-18s %-18s %-16s %-5s\n",
               "ID", "Status", "Cores (Free/Total)", "RAM (Free/Total)", "GPU (Free/Total)", "Jobs");
    }
    for (size_t i = 0; i < count; i++) {
        char cores[32], ram[32], gpu[32];
        snprintf(cores, sizeof(cores), "%d / %d",
                 (int)from_be32(nodes[i].cores_free), (int)from_be32(nodes[i].cores_total));
        snprintf(ram, sizeof(ram), "%d / %d",
                 (int)from_be32(nodes[i].ram_free_mb), (int)from_be32(nodes[i].ram_total_mb));
        snprintf(gpu, sizeof(gpu), "%d / %d",
                 (int)from_be32(nodes[i].gpu_free), (int)from_be32(nodes[i].gpu_total));
        printf("%-6d %-10s %-18s %-18s %-16s %-5d\n",
               (int)from_be32(nodes[i].id), worker_state_str((WorkerState)from_be32(nodes[i].state)),
               cores, ram, gpu, (int)from_be32(nodes[i].running_jobs));
    }
    printf("----------------------\n");
    free(reply);
}

static void print_status(int job_id, JobStatusPayload *s) {
    s->user[sizeof(s->user) - 1] = '\0';
    s->diagnosis[sizeof(s->diagnosis) - 1] = '\0';

    JobState state = (JobState)from_be32(s->state);
    int worker = (int)from_be32(s->worker_id);
    unsigned ram_limit = from_be32(s->ram_limit_mb);

    printf("[Job %d] Status: %s\n", job_id, job_state_str(state));
    printf("[Job %d] User: %s\n", job_id, s->user);
    if (worker > 0) {
        printf("[Job %d] Assigned to: Worker %d\n", job_id, worker);
    } else {
        printf("[Job %d] Assigned to: None\n", job_id);
    }

    if (state == JOB_STATE_RUNNING) {
        printf("- Current RAM: %uMB / %uMB Limit\n", from_be32(s->current_ram_mb), ram_limit);
        printf("- Page Faults: %llu\n", (unsigned long long)from_be64(s->page_faults));
        printf("- CPU Time: %.1fs\n", (double)from_be64(s->cpu_time_ms) / 1000.0);
    } else if (state != JOB_STATE_WAITING && state != JOB_STATE_QUEUED) {
        unsigned peak = from_be32(s->peak_ram_mb);
        if (peak > 0 || worker > 0) {
            printf("- Peak RAM: %uMB / %uMB Limit\n", peak, ram_limit);
        }
    }

    int checkpoint = (int)from_be32(s->checkpoint_num);
    if (checkpoint > 0) {
        printf("- Checkpoint: #%d (%u bytes, %us ago)\n", checkpoint,
               from_be32(s->checkpoint_size), from_be32(s->checkpoint_age_sec));
    }

    if (!s->diagnosis[0]) return;
    if (state == JOB_STATE_FAILED || state == JOB_STATE_FAILED_PERMANENT) {
        printf("[ERROR] Job %d Failed. Diagnosis: %s.\n", job_id, s->diagnosis);
    } else if (state == JOB_STATE_CANCELLED) {
        printf("[Job %d] Diagnosis: %s\n", job_id, s->diagnosis);
    }
}

static void cmd_status(int fd, char *args) {
    int job_id;
    if (!id_argument(args, "status <job_id>", &job_id)) return;

    MsgHeader hdr;
    void *reply;
    if (request_by_id(fd, MSG_JOB_STATUS_REQ, job_id, MSG_JOB_STATUS_RESP, &hdr, &reply) < 0) return;

    if (hdr.status != STATUS_OK || !reply || hdr.payload_len < sizeof(JobStatusPayload)) {
        printf("[Job %d] Not found.\n", job_id);
    } else {
        print_status(job_id, reply);
    }
    free(reply);
}

static void cmd_cancel(int fd, char *args) {
    int job_id;
    if (!id_argument(args, "cancel <job_id>", &job_id)) return;

    MsgHeader hdr;
    void *reply;
    if (request_by_id(fd, MSG_CANCEL_REQ, job_id, MSG_CANCEL_RESP, &hdr, &reply) < 0) return;
    printf("[Job %d] %s\n", job_id, reply_text(&hdr, reply));
    free(reply);
}

static void cmd_migrate(int fd, char *args) {
    int job_id;
    if (!id_argument(args, "migrate <job_id>", &job_id)) return;

    MsgHeader hdr;
    void *reply;
    if (request_by_id(fd, MSG_MIGRATE_REQ, job_id, MSG_MIGRATE_RESP, &hdr, &reply) < 0) return;
    printf("[Client] %s%s\n", hdr.status == STATUS_OK ? "" : "Error: ", reply_text(&hdr, reply));
    free(reply);
}

static void cmd_crons(int fd, char *args) {
    (void)args;
    MsgHeader hdr;
    void *reply;
    if (client_request(fd, MSG_CRON_LIST_REQ, NULL, 0, MSG_CRON_LIST_RESP, &hdr, &reply) < 0) return;

    size_t count = reply ? hdr.payload_len / sizeof(CronListItem) : 0;
    CronListItem *items = reply;

    printf("--- Cron Templates ---\n");
    if (count == 0) {
        printf("No cron templates registered.\n");
    } else {
        printf("%-4s  %-10s  %-6s  %-10s  %-12s  %s\n",
               "ID", "Interval", "Runs", "Status", "User", "Command");
    }
    for (size_t i = 0; i < count; i++) {
        items[i].user[sizeof(items[i].user) - 1] = '\0';
        items[i].command[sizeof(items[i].command) - 1] = '\0';

        char interval[32];
        snprintf(interval, sizeof(interval), "%us", from_be32(items[i].interval_sec));
        printf("%-4u  %-10s  %-6u  %-10s  %-12s  %s\n",
               from_be32(items[i].template_id), interval, from_be32(items[i].run_count),
               items[i].active ? "ACTIVE" : "CANCELLED", items[i].user, items[i].command);
    }
    free(reply);
}

static void cmd_cancel_cron(int fd, char *args) {
    int template_id;
    if (!id_argument(args, "cancel-cron <template_id>", &template_id)) return;

    MsgHeader hdr;
    void *reply;
    if (request_by_id(fd, MSG_CRON_CANCEL_REQ, template_id, MSG_CRON_CANCEL_RESP, &hdr, &reply) < 0) {
        return;
    }
    if (hdr.status == STATUS_OK) {
        printf("[Cron %d] %s\n", template_id, reply_text(&hdr, reply));
    } else {
        printf("[Client] Error: %s\n", reply_text(&hdr, reply));
    }
    free(reply);
}

static const struct {
    const char *name;
    void (*run)(int fd, char *args);
    const char *usage;
    const char *help;
} COMMANDS[] = {
    { "nodes", cmd_nodes, "nodes", "List workers and their free resources" },
    { "submit", client_cmd_submit, "submit <program> <options>", "Run a program on the cluster" },
    { "status", cmd_status, "status <job_id>", "Show a job's state and resource usage" },
    { "logs", client_cmd_logs, "logs <job_id> [-f]", "Show a job's output, -f to follow it" },
    { "cancel", cmd_cancel, "cancel <job_id>", "Cancel a job" },
    { "migrate", cmd_migrate, "migrate <job_id>", "Move a running job to another worker" },
    { "crons", cmd_crons, "crons", "List recurring jobs" },
    { "cancel-cron", cmd_cancel_cron, "cancel-cron <template_id>", "Stop a recurring job" },
};

static void print_help(void) {
    printf("Commands:\n");
    for (size_t i = 0; i < sizeof(COMMANDS) / sizeof(COMMANDS[0]); i++) {
        printf("  %-28s %s\n", COMMANDS[i].usage, COMMANDS[i].help);
    }
    printf("  %-28s %s\n", "exit", "Leave the client");
    printf("\nsubmit options: -cores N -ram MB -time SEC -prio 1-3\n"
           "                [-gpu N] [-group ID] [-depends-on 1,2,g3] [-every SEC] [-preemptible]\n");
}

bool client_run_command(int fd, char *line) {
    line += strspn(line, " \t");
    size_t len = strlen(line);
    while (len > 0 && (line[len - 1] == ' ' || line[len - 1] == '\t')) line[--len] = '\0';
    if (len == 0) return false;

    char *args = line + strcspn(line, " \t");
    if (*args) {
        *args++ = '\0';
        args += strspn(args, " \t");
    }

    if (strcmp(line, "exit") == 0 || strcmp(line, "quit") == 0) {
        printf("[Client] Goodbye.\n");
        return true;
    }
    if (strcmp(line, "help") == 0) {
        print_help();
        return false;
    }
    for (size_t i = 0; i < sizeof(COMMANDS) / sizeof(COMMANDS[0]); i++) {
        if (strcmp(line, COMMANDS[i].name) == 0) {
            COMMANDS[i].run(fd, args);
            return false;
        }
    }
    printf("[Client] Unknown command: '%s'. Type 'help' for available commands.\n", line);
    return false;
}
