#include "client.h"
#include "socket_helper.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>

static bool is_submit_option(const char *tok) {
    return strcmp(tok, "-cores") == 0 || strcmp(tok, "-ram") == 0 ||
           strcmp(tok, "-time") == 0 || strcmp(tok, "-prio") == 0 ||
           strcmp(tok, "-gpu") == 0 || strcmp(tok, "-preemptible") == 0 ||
           strcmp(tok, "-group") == 0 || strcmp(tok, "-every") == 0 ||
           strcmp(tok, "-depends-on") == 0;
}

/* parse submit CLI args, validate flags, hash binary, and submit job to scheduler */
void client_handle_submit_cmd(int sock_fd, const char *username, const char *cmd_line) {
    char copy[1024];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    /* split command line by whitespace */
    char *tokens[64];
    int num_tokens = 0;
    char *saveptr = NULL;
    char *tok = strtok_r(copy, " \t", &saveptr);
    while (tok && num_tokens < 64) {
        tokens[num_tokens++] = tok;
        tok = strtok_r(NULL, " \t", &saveptr);
    }

    if (num_tokens < 2) {
        printf("[Client] Usage: submit <binary> -cores <num> -ram <MB> -time <sec> -prio <1-3> [-gpu <num>] [-group <id>] [-depends-on <id1,id2,g3,...>]\n");
        return;
    }

    /* find first submit option flag so program arguments like '-la' stay part of command */
    int flag_start = num_tokens;
    for (int i = 1; i < num_tokens; i++) {
        if (is_submit_option(tokens[i])) {
            flag_start = i;
            break;
        }
    }

    if (flag_start <= 1) {
        printf("[Client] Error: First argument must be binary path, not a flag.\n");
        return;
    }

    /* re-join binary name and any positional args (like 'sleep 5') with single spaces */
    char binary_path[MAX_PATH_LEN] = {0};
    size_t cur_len = 0;
    for (int i = 1; i < flag_start; i++) {
        size_t tlen = strlen(tokens[i]);
        if (cur_len + tlen + 2 >= sizeof(binary_path)) {
            printf("[Client] Error: Command is too long.\n");
            return;
        }
        if (cur_len > 0) {
            binary_path[cur_len++] = ' ';
        }
        strcpy(binary_path + cur_len, tokens[i]);
        cur_len += tlen;
    }

    int cores = 0;
    int ram_mb = 0;
    int time_sec = 0;
    int prio = 0;
    int gpu = 0;
    bool is_preemptible = false;
    int group_id = 0;
    int cron_interval = 0;
    int depends_on[MAX_DEPENDENCIES];
    int num_deps = 0;

    /* parse resource flags, preemption toggle, group tag, cron interval, and dependency list */
    for (int i = flag_start; i < num_tokens; i++) {
        if (strcmp(tokens[i], "-cores") == 0 && i + 1 < num_tokens) {
            cores = atoi(tokens[++i]);
        } else if (strcmp(tokens[i], "-ram") == 0 && i + 1 < num_tokens) {
            ram_mb = atoi(tokens[++i]);
        } else if (strcmp(tokens[i], "-time") == 0 && i + 1 < num_tokens) {
            time_sec = atoi(tokens[++i]);
        } else if (strcmp(tokens[i], "-prio") == 0 && i + 1 < num_tokens) {
            prio = atoi(tokens[++i]);
        } else if (strcmp(tokens[i], "-gpu") == 0 && i + 1 < num_tokens) {
            gpu = atoi(tokens[++i]);
        } else if (strcmp(tokens[i], "-preemptible") == 0) {
            is_preemptible = true;
        } else if (strcmp(tokens[i], "-group") == 0 && i + 1 < num_tokens) {
            group_id = atoi(tokens[++i]);
            if (group_id <= 0) {
                printf("[Client] Error: -group <id> must be a positive integer.\n");
                return;
            }
        } else if (strcmp(tokens[i], "-every") == 0 && i + 1 < num_tokens) {
            cron_interval = atoi(tokens[++i]);
            if (cron_interval <= 0) {
                printf("[Client] Error: -every <seconds> must be a positive integer.\n");
                return;
            }
        } else if (strcmp(tokens[i], "-depends-on") == 0 && i + 1 < num_tokens) {
            /* encode group dependencies 'gN' as negative ints (-N) and job ids as positive ints */
            char *dep_str = tokens[++i];
            char *d_save = NULL;
            char *d_tok = strtok_r(dep_str, ",", &d_save);
            while (d_tok && num_deps < MAX_DEPENDENCIES) {
                if (d_tok[0] == 'g') {
                    int gid = atoi(d_tok + 1);
                    if (gid <= 0) {
                        printf("[Client] Error: Invalid group dependency '%s'. Must be g<positive integer>.\n", d_tok);
                        return;
                    }
                    depends_on[num_deps++] = -gid;
                } else {
                    int jid = atoi(d_tok);
                    if (jid <= 0) {
                        printf("[Client] Error: Invalid job dependency '%s'. Must be positive integer.\n", d_tok);
                        return;
                    }
                    depends_on[num_deps++] = jid;
                }
                d_tok = strtok_r(NULL, ",", &d_save);
            }
        } else {
            printf("[Client] Error: Unknown or incomplete option '%s'.\n", tokens[i]);
            return;
        }
    }

    /* validate mutual exclusion and mandatory positive resource bounds locally before hitting network */
    if (cron_interval > 0 && num_deps > 0) {
        printf("[Client] Error: Cannot combine -every with -depends-on.\n");
        return;
    }
    if (cores <= 0) {
        printf("[Client] Error: -cores <num> is required and must be > 0.\n");
        return;
    }
    if (ram_mb <= 0) {
        printf("[Client] Error: -ram <MB> is required and must be > 0.\n");
        return;
    }
    if (time_sec <= 0) {
        printf("[Client] Error: -time <sec> is required and must be > 0.\n");
        return;
    }
    if (prio < 1 || prio > 3) {
        printf("[Client] Error: -prio <1-3> is required (1 is highest, 3 is lowest).\n");
        return;
    }
    if (gpu < 0) {
        printf("[Client] Error: -gpu <num> must be >= 0.\n");
        return;
    }

    /* build submission request struct */
    JobSubmitReqPayload req;
    memset(&req, 0, sizeof(req));
    snprintf(req.user, sizeof(req.user), "%s", username);
    snprintf(req.binary_path, sizeof(req.binary_path), "%s", binary_path);
    /* the path goes as typed; our folder lets a scheduler on this machine find a relative one */
    if (!getcwd(req.client_cwd, sizeof(req.client_cwd))) {
        req.client_cwd[0] = '\0';
    }

    req.cores = htonl(cores);
    req.ram_mb = htonl(ram_mb);
    req.time_sec = htonl(time_sec);
    req.prio = htonl(prio);
    req.gpu = htonl(gpu);
    req.is_preemptible = is_preemptible;
    req.group_id = htonl(group_id);
    req.cron_interval_sec = htonl(cron_interval);
    req.num_dependencies = htonl(num_deps);
    for (int i = 0; i < num_deps; i++) {
        req.depends_on[i] = htonl(depends_on[i]);
    }

    /* send request and wait synchronously for submission confirmation or error status */
    if (send_msg(sock_fd, MSG_JOB_SUBMIT_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send submit request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (client_wait_for_response(sock_fd, MSG_JOB_SUBMIT_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving submit response.\n");
        return;
    }

    /* print scheduler's assigned ID (job ID or cron template ID) or rejection reason */
    if (resp_hdr.status == STATUS_ERR_QUEUE_FULL) {
        printf("[Client] Error: Job queue is full (maximum 1024 entries reached). Submission rejected.\n");
    } else if (resp_hdr.status != STATUS_OK || !payload) {
        JobSubmitRespPayload *resp = (JobSubmitRespPayload *)payload;
        printf("[Client] Error: Job submission rejected (%s).\n", (resp && resp->message[0]) ? resp->message : "unknown error");
    } else {
        JobSubmitRespPayload *resp = (JobSubmitRespPayload *)payload;
        int jid = (int)ntohl(resp->job_id);
        if (jid <= 0) jid = resp->job_id;

        if (resp->is_waiting) {
            if (resp->message[0] != '\0') {
                printf("[Client] Job submitted (%s).\n", resp->message);
            } else {
                printf("[Client] Job submitted (WAITING on dependencies).\n");
            }
            printf("[Client] Job ID assigned: %d\n", jid);
        } else if (resp->is_cron) {
            printf("[Client] Cron template registered.\n");
            printf("[Client] Template ID assigned: %d\n", jid);
        } else {
            printf("[Client] Job submitted.\n");
            printf("[Client] Job ID assigned: %d\n", jid);
        }
    }

    if (payload) free(payload);
}
