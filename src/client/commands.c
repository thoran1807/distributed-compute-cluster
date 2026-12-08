#include "client.h"
#include "socket_helper.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <arpa/inet.h>

/* request cluster worker table from scheduler and print formatted summary */
void client_handle_nodes_cmd(int sock_fd) {
    if (send_msg(sock_fd, MSG_NODES_REQ, STATUS_OK, NULL, 0) < 0) {
        fprintf(stderr, "[Client] Failed to send nodes request to scheduler.\n");
        return;
    }

    MsgHeader hdr;
    void *payload = NULL;
    if (client_wait_for_response(sock_fd, MSG_NODES_RESP, &hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving cluster nodes response.\n");
        return;
    }

    if (hdr.status != STATUS_OK || !payload || hdr.payload_len < sizeof(uint32_t)) {
        printf("--- Cluster Status ---\nNo workers registered in cluster.\n----------------------\n");
        if (payload) free(payload);
        return;
    }

    /* first uint32 holds worker count, followed by packed NodeStatusItem records */
    uint32_t count = ntohl(*(uint32_t *)payload);
    printf("--- Cluster Status ---\n");
    if (count == 0) {
        printf("No workers registered in cluster.\n");
    } else {
        printf("%-6s %-10s %-18s %-18s %-16s %-5s\n",
               "ID", "Status", "Cores (Free/Total)", "RAM (Free/Total)", "GPU (Free/Total)", "Jobs");
        NodeStatusItem *items = (NodeStatusItem *)((uint8_t *)payload + sizeof(uint32_t));
        for (uint32_t i = 0; i < count; i++) {
            int wid = (int)ntohl(items[i].id);
            WorkerState st = (WorkerState)ntohl(items[i].state);
            int c_free = (int)ntohl(items[i].cores_free);
            int c_tot = (int)ntohl(items[i].cores_total);
            int r_free = (int)ntohl(items[i].ram_free_mb);
            int r_tot = (int)ntohl(items[i].ram_total_mb);
            int g_free = (int)ntohl(items[i].gpu_free);
            int g_tot = (int)ntohl(items[i].gpu_total);
            int jobs = (int)ntohl(items[i].running_jobs);

            char cores_str[32], ram_str[32], gpu_str[32];
            snprintf(cores_str, sizeof(cores_str), "%d / %d", c_free, c_tot);
            snprintf(ram_str, sizeof(ram_str), "%d / %d", r_free, r_tot);
            snprintf(gpu_str, sizeof(gpu_str), "%d / %d", g_free, g_tot);

            printf("%-6d %-10s %-18s %-18s %-16s %-5d\n",
                   wid, worker_state_str(st), cores_str, ram_str, gpu_str, jobs);
        }
    }
    printf("----------------------\n");
    free(payload);
}

/* query job status and print state, live/peak RAM telemetry, checkpoint info, and crash diagnosis */
void client_handle_status_cmd(int sock_fd, const char *cmd_line) {
    char copy[256];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    char *saveptr = NULL;
    strtok_r(copy, " \t", &saveptr); /* "status" */
    char *arg = strtok_r(NULL, " \t", &saveptr);
    if (!arg) {
        printf("[Client] Usage: status <job_id>\n");
        return;
    }

    int job_id = atoi(arg);
    if (job_id <= 0) {
        printf("[Client] Error: Invalid job ID '%s'. Must be positive integer.\n", arg);
        return;
    }

    JobStatusReqPayload req;
    memset(&req, 0, sizeof(req));
    req.job_id = htonl(job_id);

    if (send_msg(sock_fd, MSG_JOB_STATUS_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send status request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (client_wait_for_response(sock_fd, MSG_JOB_STATUS_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving status response.\n");
        return;
    }

    if (resp_hdr.status == STATUS_ERR_NOT_FOUND || !payload) {
        printf("[Job %d] Not found.\n", job_id);
    } else if (resp_hdr.status != STATUS_OK) {
        printf("[Job %d] Status query failed (error code %d).\n", job_id, resp_hdr.status);
    } else {
        /* decode job status fields */
        JobStatusRespPayload *resp = (JobStatusRespPayload *)payload;
        int jid = (int)ntohl(resp->job_id);
        if (jid <= 0) jid = job_id;
        JobState st = (JobState)ntohl(resp->state);
        int wid = (int)ntohl(resp->assigned_worker_id);

        if (st == JOB_STATE_RUNNING) {
            printf("Job %d [RUNNING]\n", jid);
        }
        printf("[Job %d] Status: %s\n", jid, job_state_str(st));
        if (resp->user[0] != '\0') {
            printf("[Job %d] User: %s\n", jid, resp->user);
        }
        if (wid > 0) {
            printf("[Job %d] Assigned to: Worker %d\n", jid, wid);
        } else {
            printf("[Job %d] Assigned to: None\n", jid);
        }

        int ram_lim = (int)ntohl(resp->ram_req_mb);
        if (ram_lim <= 0) ram_lim = resp->ram_req_mb;

        /* display live telemetry while RUNNING, or peak RAM watermark after termination */
        if (st == JOB_STATE_RUNNING) {
            uint32_t cur_ram = ntohl(resp->current_ram_mb);
            uint64_t faults = be64toh(resp->page_faults);
            printf("- Current RAM: %uMB / %dMB Limit\n", cur_ram, ram_lim);
            printf("- Page Faults: %lu\n", (unsigned long)faults);
            printf("- CPU Time: %.1fs\n", resp->cpu_time_sec);
        } else if (st == JOB_STATE_COMPLETED || st == JOB_STATE_FAILED || st == JOB_STATE_FAILED_PERMANENT || st == JOB_STATE_CANCELLED) {
            uint32_t peak = ntohl(resp->peak_ram_mb);
            /* every job that ran shows its peak, even when it rounds down to 0 */
            if (peak > 0 || wid > 0) {
                printf("- Peak RAM: %uMB / %dMB Limit\n", peak, ram_lim);
            }
        }

        /* show latest checkpoint details if job created any snapshots */
        int cp_num = (int)ntohl(resp->latest_checkpoint_num);
        uint32_t cp_sz = ntohl(resp->latest_checkpoint_size);
        uint32_t cp_age = 0;
        if (resp_hdr.payload_len >= sizeof(JobStatusRespPayload)) {
            cp_age = ntohl(resp->latest_checkpoint_age_sec);
        }
        if (cp_num > 0) {
            printf("- Checkpoint: #%d (%u bytes, %us ago)\n", cp_num, cp_sz, cp_age);
        }

        /* show human-readable crash/signal/cancellation reason if available */
        if (st == JOB_STATE_FAILED || st == JOB_STATE_FAILED_PERMANENT) {
            if (resp->diagnosis[0] != '\0') {
                printf("[ERROR] Job %d Failed. Diagnosis: %s.\n", jid, resp->diagnosis);
                printf("[Job %d] Diagnosis: %s\n", jid, resp->diagnosis);
            }
        } else if (st == JOB_STATE_CANCELLED) {
            if (resp->diagnosis[0] != '\0') {
                printf("[Job %d] Diagnosis: %s\n", jid, resp->diagnosis);
            }
        }
    }

    if (payload) free(payload);
}

/* send cancel request for a queued, waiting, or running job */
void client_handle_cancel_cmd(int sock_fd, const char *username, const char *cmd_line) {
    char copy[256];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    char *saveptr = NULL;
    strtok_r(copy, " \t", &saveptr); /* "cancel" */
    char *arg = strtok_r(NULL, " \t", &saveptr);
    if (!arg) {
        printf("[Client] Usage: cancel <job_id>\n");
        return;
    }

    int job_id = atoi(arg);
    if (job_id <= 0) {
        printf("[Client] Error: Invalid job ID '%s'. Must be positive integer.\n", arg);
        return;
    }

    JobCancelReqPayload req;
    memset(&req, 0, sizeof(req));
    req.job_id = htonl(job_id);
    snprintf(req.username, sizeof(req.username), "%s", username);

    if (send_msg(sock_fd, MSG_CANCEL_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send cancel request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (client_wait_for_response(sock_fd, MSG_CANCEL_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving cancel response.\n");
        return;
    }

    if (resp_hdr.status == STATUS_ERR_NOT_FOUND) {
        printf("[Job %d] Not found.\n", job_id);
    } else if (resp_hdr.status != STATUS_OK) {
        if (payload && resp_hdr.payload_len >= sizeof(JobCancelRespPayload)) {
            JobCancelRespPayload *resp = (JobCancelRespPayload *)payload;
            printf("[Job %d] %s\n", job_id, resp->message);
        } else {
            printf("[Job %d] Failed to cancel (error code %d).\n", job_id, resp_hdr.status);
        }
    } else {
        if (payload && resp_hdr.payload_len >= sizeof(JobCancelRespPayload)) {
            JobCancelRespPayload *resp = (JobCancelRespPayload *)payload;
            printf("[Job %d] %s\n", job_id, resp->message);
        } else {
            printf("[Job %d] Cancelled successfully.\n", job_id);
        }
    }

    if (payload) free(payload);
}

/* ask scheduler to stop a RUNNING job gracefully and migrate it onto another worker */
void client_handle_migrate_cmd(int sock_fd, const char *username, const char *cmd_line) {
    char copy[256];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    char *saveptr = NULL;
    strtok_r(copy, " \t", &saveptr); /* "migrate" */
    char *arg = strtok_r(NULL, " \t", &saveptr);
    if (!arg) {
        printf("[Client] Usage: migrate <job_id>\n");
        return;
    }

    int job_id = atoi(arg);
    if (job_id <= 0) {
        printf("[Client] Error: Invalid job ID '%s'. Must be positive integer.\n", arg);
        return;
    }

    JobMigrateReqPayload req;
    memset(&req, 0, sizeof(req));
    req.job_id = htonl(job_id);
    snprintf(req.username, sizeof(req.username), "%s", username);

    if (send_msg(sock_fd, MSG_MIGRATE_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send migrate request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (client_wait_for_response(sock_fd, MSG_MIGRATE_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving migrate response.\n");
        return;
    }

    if (resp_hdr.status == STATUS_ERR_NOT_FOUND) {
        printf("[Client] Error: Job %d not found.\n", job_id);
    } else if (resp_hdr.status != STATUS_OK) {
        if (payload && resp_hdr.payload_len >= sizeof(JobMigrateRespPayload)) {
            JobMigrateRespPayload *resp = (JobMigrateRespPayload *)payload;
            printf("[Client] Error: %s\n", resp->message);
        } else {
            printf("[Client] Failed to migrate Job %d (error code %d).\n", job_id, resp_hdr.status);
        }
    } else {
        if (payload && resp_hdr.payload_len >= sizeof(JobMigrateRespPayload)) {
            JobMigrateRespPayload *resp = (JobMigrateRespPayload *)payload;
            int from_w = ntohl(resp->from_worker_id);
            int cp_seq = ntohl(resp->checkpoint_seq);
            printf("[Client] Migrating Job %d off Worker %d. It will resume from checkpoint #%d.\n",
                   job_id, from_w, cp_seq);
        } else {
            printf("[Client] Migrating Job %d...\n", job_id);
        }
    }

    if (payload) free(payload);
}

/* fetch and format table of registered recurring cron templates */
void client_handle_crons_cmd(int sock_fd) {
    CronListReqPayload req;
    memset(&req, 0, sizeof(req));

    if (send_msg(sock_fd, MSG_CRON_LIST_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send cron list request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (client_wait_for_response(sock_fd, MSG_CRON_LIST_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving cron list response.\n");
        return;
    }

    if (resp_hdr.status != STATUS_OK || !payload || resp_hdr.payload_len < sizeof(CronListRespPayload)) {
        printf("[Client] Error: Failed to retrieve cron templates.\n");
        if (payload) free(payload);
        return;
    }

    CronListRespPayload *resp = (CronListRespPayload *)payload;
    uint32_t count = ntohl(resp->count);

    if (count == 0) {
        printf("--- Cron Templates ---\n");
        printf("No cron templates registered.\n");
        free(payload);
        return;
    }

    CronListItem *items = (CronListItem *)((uint8_t *)payload + sizeof(CronListRespPayload));
    printf("--- Cron Templates ---\n");
    printf("%-4s  %-10s  %-6s  %-10s  %-12s  %s\n", "ID", "Interval", "Runs", "Status", "User", "Command");
    for (uint32_t i = 0; i < count; i++) {
        int tid = (int)ntohl(items[i].template_id);
        if (tid <= 0) tid = items[i].template_id;
        int iv = (int)ntohl(items[i].interval_sec);
        if (iv <= 0) iv = items[i].interval_sec;
        int runs = (int)ntohl(items[i].run_count);
        if (runs < 0) runs = items[i].run_count;
        char iv_str[32];
        snprintf(iv_str, sizeof(iv_str), "%ds", iv);
        const char *status_str = items[i].active ? "ACTIVE" : "CANCELLED";
        printf("%-4d  %-10s  %-6d  %-10s  %-12s  %s\n",
               tid, iv_str, runs, status_str, items[i].user, items[i].binary_path);
    }

    free(payload);
}

/* request cancellation of a cron template by ID so future runs stop spawning */
void client_handle_cancel_cron_cmd(int sock_fd, const char *username, const char *cmd_line) {
    char copy[256];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    char *saveptr = NULL;
    strtok_r(copy, " \t", &saveptr); /* "cancel-cron" */
    char *arg = strtok_r(NULL, " \t", &saveptr);
    if (!arg) {
        printf("[Client] Usage: cancel-cron <template_id>\n");
        return;
    }

    int tid = atoi(arg);
    if (tid <= 0) {
        printf("[Client] Error: Invalid template ID '%s'. Must be positive integer.\n", arg);
        return;
    }

    CronCancelReqPayload req;
    memset(&req, 0, sizeof(req));
    req.template_id = htonl(tid);
    snprintf(req.username, sizeof(req.username), "%s", username);

    if (send_msg(sock_fd, MSG_CRON_CANCEL_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send cancel-cron request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (client_wait_for_response(sock_fd, MSG_CRON_CANCEL_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving cancel-cron response.\n");
        return;
    }

    if (resp_hdr.status == STATUS_OK) {
        CronCancelRespPayload *resp = (CronCancelRespPayload *)payload;
        printf("[Cron %d] %s\n", tid, (resp && resp->message[0]) ? resp->message : "Cancelled successfully.");
    } else {
        CronCancelRespPayload *resp = (CronCancelRespPayload *)payload;
        if (resp && resp->message[0]) {
            printf("[Client] Error: %s\n", resp->message);
        } else {
            printf("[Client] Error: Failed to cancel cron template %d (status %d).\n", tid, resp_hdr.status);
        }
    }

    if (payload) free(payload);
}

/* parse command verb and route to handler (returns 1 to exit client REPL, 0 otherwise) */
int client_dispatch_command(int sock_fd, const char *username, const char *input) {
    /* ignore stray spaces around the command */
    char line[1024];
    while (*input == ' ' || *input == '\t') input++;
    snprintf(line, sizeof(line), "%s", input);
    for (size_t n = strlen(line); n > 0 && (line[n - 1] == ' ' || line[n - 1] == '\t'); n--) {
        line[n - 1] = '\0';
    }

    if (strcmp(line, "exit") == 0 || strcmp(line, "quit") == 0) {
        printf("[Client] Goodbye.\n");
        return 1;
    } else if (strcmp(line, "help") == 0) {
        printf("Available commands:\n");
        printf("  nodes               List cluster workers and resources\n");
        printf("  submit <bin> <opts> Submit a job (-cores, -ram, -time, -prio, ...)\n");
        printf("  status <job_id>     Get status of a job\n");
        printf("  logs <job_id> [-f]  View stdout/stderr logs of a job\n");
        printf("  cancel <job_id>     Cancel a queued, running, or waiting job\n");
        printf("  migrate <job_id>    Migrate a running job to another worker\n");
        printf("  crons               List recurring cron templates\n");
        printf("  cancel-cron <id>    Cancel a cron template\n");
        printf("  exit / quit         Exit client\n");
    } else if (strcmp(line, "nodes") == 0) {
        client_handle_nodes_cmd(sock_fd);
    } else if (strncmp(line, "submit", 6) == 0 && (line[6] == ' ' || line[6] == '\t' || line[6] == '\0')) {
        client_handle_submit_cmd(sock_fd, username, line);
    } else if (strncmp(line, "status", 6) == 0 && (line[6] == ' ' || line[6] == '\t' || line[6] == '\0')) {
        client_handle_status_cmd(sock_fd, line);
    } else if (strncmp(line, "logs", 4) == 0 && (line[4] == ' ' || line[4] == '\t' || line[4] == '\0')) {
        client_handle_logs_cmd(sock_fd, line);
    } else if (strncmp(line, "cancel-cron", 11) == 0 && (line[11] == ' ' || line[11] == '\t' || line[11] == '\0')) {
        client_handle_cancel_cron_cmd(sock_fd, username, line);
    } else if (strncmp(line, "cancel", 6) == 0 && (line[6] == ' ' || line[6] == '\t' || line[6] == '\0')) {
        client_handle_cancel_cmd(sock_fd, username, line);
    } else if (strncmp(line, "migrate", 7) == 0 && (line[7] == ' ' || line[7] == '\t' || line[7] == '\0')) {
        client_handle_migrate_cmd(sock_fd, username, line);
    } else if (strcmp(line, "crons") == 0) {
        client_handle_crons_cmd(sock_fd);
    } else if (line[0] != '\0') {
        printf("[Client] Unknown command: '%s'. Type 'help' for available commands.\n", line);
    }
    return 0;
}
