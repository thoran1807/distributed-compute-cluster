#include "client.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define MAX_TOKENS 64

static const char USAGE[] =
    "[Client] Usage: submit <program> [args] -cores N -ram MB -time SEC -prio 1-3\n"
    "         [-gpu N] [-group ID] [-depends-on 1,2,g3] [-every SEC] [-preemptible]\n";

static bool is_submit_option(const char *token) {
    static const char *const options[] = {
        "-cores", "-ram", "-time", "-prio", "-gpu",
        "-group", "-every", "-depends-on", "-preemptible",
    };
    for (size_t i = 0; i < sizeof(options) / sizeof(options[0]); i++) {
        if (strcmp(token, options[i]) == 0) return true;
    }
    return false;
}

/* true when a bare name resolves through PATH, like `sleep` */
static bool found_in_path(const char *name) {
    const char *path = getenv("PATH");
    while (path && *path) {
        size_t len = strcspn(path, ":");
        char full[MAX_PATH_LEN * 2];
        snprintf(full, sizeof(full), "%.*s/%s", (int)len, path, name);

        struct stat st;
        if (len > 0 && stat(full, &st) == 0 && S_ISREG(st.st_mode) && access(full, X_OK) == 0) {
            return true;
        }
        path += len;
        if (*path == ':') path++;
    }
    return false;
}

/* read the program to upload after `reserve` bytes of a new buffer. a program that is not a
 * local file gets size 0, and the worker then runs it by name. returns NULL on a fatal error */
static char *load_program(const char *command, size_t reserve, uint32_t *size) {
    char file[MAX_PATH_LEN];
    snprintf(file, sizeof(file), "%.*s", (int)strcspn(command, " "), command);
    *size = 0;

    int fd = -1;
    struct stat st = {0};
    if (strchr(file, '/') || !found_in_path(file)) {
        fd = open(file, O_RDONLY | O_NONBLOCK);
        if (fd >= 0 && (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode))) {
            close(fd);
            fd = -1;
        }
        if (fd < 0) {
            printf("[Client] Note: no readable file '%s' here, workers will look it up by name.\n", file);
        }
    }

    if (fd >= 0 && (uint64_t)st.st_size > MAX_PROGRAM_BYTES) {
        printf("[Client] Error: '%s' is larger than %u MB.\n", file, MAX_PROGRAM_BYTES >> 20);
        close(fd);
        return NULL;
    }

    uint32_t want = fd >= 0 ? (uint32_t)st.st_size : 0;
    char *buffer = malloc(reserve + want);
    uint32_t got = 0;
    while (buffer && got < want) {
        ssize_t n = read(fd, buffer + reserve + got, want - got);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        got += (uint32_t)n;
    }
    if (fd >= 0) close(fd);

    if (!buffer || got != want) {
        printf("[Client] Error: could not read '%s'.\n", file);
        free(buffer);
        return NULL;
    }
    *size = got;
    return buffer;
}

/* "1,2,g3" -> job ids as positive numbers, group ids as negative ones */
static bool parse_dependencies(char *list, int *deps, int *count) {
    char *save = NULL;
    for (char *item = strtok_r(list, ",", &save); item; item = strtok_r(NULL, ",", &save)) {
        bool group = item[0] == 'g';
        int id;
        if (!parse_int(item + group, 1, INT_MAX, &id)) {
            printf("[Client] Error: invalid dependency '%s', use a job id or g<group id>.\n", item);
            return false;
        }
        if (*count == MAX_DEPENDENCIES) {
            printf("[Client] Error: at most %d dependencies are allowed.\n", MAX_DEPENDENCIES);
            return false;
        }
        deps[(*count)++] = group ? -id : id;
    }
    return true;
}

typedef struct {
    char command[MAX_PATH_LEN];
    int cores, ram_mb, time_sec, prio, gpu, group_id, every_sec;
    int deps[MAX_DEPENDENCIES];
    int num_deps;
    bool preemptible;
} Submission;

/* the program and its arguments come first; the first known option ends them */
static bool parse_submission(char *args, Submission *sub) {
    char *tokens[MAX_TOKENS];
    int count = 0;
    char *save = NULL;
    for (char *t = strtok_r(args, " \t", &save); t; t = strtok_r(NULL, " \t", &save)) {
        if (count == MAX_TOKENS) {
            printf("[Client] Error: command line has more than %d words.\n", MAX_TOKENS);
            return false;
        }
        tokens[count++] = t;
    }

    int i = 0;
    size_t used = 0;
    for (; i < count && !is_submit_option(tokens[i]); i++) {
        int n = snprintf(sub->command + used, sizeof(sub->command) - used, "%s%s",
                         i ? " " : "", tokens[i]);
        if (n < 0 || (size_t)n >= sizeof(sub->command) - used) {
            printf("[Client] Error: command is too long.\n");
            return false;
        }
        used += (size_t)n;
    }
    if (i == 0) {
        fputs(USAGE, stdout);
        return false;
    }

    const struct {
        const char *name;
        int *value;
        int min;
    } numbers[] = {
        { "-cores", &sub->cores, 1 },   { "-ram", &sub->ram_mb, 1 },
        { "-time", &sub->time_sec, 1 }, { "-prio", &sub->prio, 1 },
        { "-gpu", &sub->gpu, 0 },       { "-group", &sub->group_id, 1 },
        { "-every", &sub->every_sec, 1 },
    };

    for (; i < count; i++) {
        const char *option = tokens[i];
        if (strcmp(option, "-preemptible") == 0) {
            sub->preemptible = true;
            continue;
        }
        if (!is_submit_option(option) || i + 1 == count) {
            printf("[Client] Error: unknown or incomplete option '%s'.\n", option);
            return false;
        }
        char *value = tokens[++i];
        if (strcmp(option, "-depends-on") == 0) {
            if (!parse_dependencies(value, sub->deps, &sub->num_deps)) return false;
            continue;
        }
        for (size_t k = 0; k < sizeof(numbers) / sizeof(numbers[0]); k++) {
            if (strcmp(option, numbers[k].name) != 0) continue;
            if (!parse_int(value, numbers[k].min, INT_MAX, numbers[k].value)) {
                printf("[Client] Error: %s needs a number of at least %d.\n", option, numbers[k].min);
                return false;
            }
        }
    }

    if (!sub->cores || !sub->ram_mb || !sub->time_sec || !sub->prio) {
        printf("[Client] Error: -cores, -ram, -time and -prio are required.\n");
        return false;
    }
    if (sub->prio > 3) {
        printf("[Client] Error: -prio is 1 (highest) to 3 (lowest).\n");
        return false;
    }
    if (sub->every_sec && sub->num_deps) {
        printf("[Client] Error: cannot combine -every with -depends-on.\n");
        return false;
    }
    return true;
}

static void print_submit_reply(const MsgHeader *hdr, void *reply) {
    SubmitRespPayload *resp = reply;
    bool complete = resp && hdr->payload_len >= sizeof(*resp);
    if (complete) resp->message[sizeof(resp->message) - 1] = '\0';

    if (hdr->status == STATUS_ERR_QUEUE_FULL) {
        printf("[Client] Error: job queue is full, submission rejected.\n");
    } else if (hdr->status != STATUS_OK || !complete) {
        printf("[Client] Error: job submission rejected (%s).\n",
               complete ? resp->message : "unknown error");
    } else if (resp->is_cron) {
        printf("[Client] Cron template registered.\n");
        printf("[Client] Template ID assigned: %u\n", from_be32(resp->id));
    } else {
        if (resp->is_waiting) {
            printf("[Client] Job submitted (%s).\n", resp->message);
        } else {
            printf("[Client] Job submitted.\n");
        }
        printf("[Client] Job ID assigned: %u\n", from_be32(resp->id));
    }
}

void client_cmd_submit(int fd, char *args) {
    Submission sub = {0};
    if (!parse_submission(args, &sub)) return;

    uint32_t program_size = 0;
    char *frame = load_program(sub.command, sizeof(SubmitPayload), &program_size);
    if (!frame) return;

    SubmitPayload *req = (SubmitPayload *)frame;
    memset(req, 0, sizeof(*req));
    memcpy(req->command, sub.command, sizeof(req->command));
    req->cores = to_be32((uint32_t)sub.cores);
    req->ram_mb = to_be32((uint32_t)sub.ram_mb);
    req->time_sec = to_be32((uint32_t)sub.time_sec);
    req->prio = to_be32((uint32_t)sub.prio);
    req->gpu = to_be32((uint32_t)sub.gpu);
    req->group_id = to_be32((uint32_t)sub.group_id);
    req->cron_interval_sec = to_be32((uint32_t)sub.every_sec);
    req->num_dependencies = to_be32((uint32_t)sub.num_deps);
    for (int i = 0; i < sub.num_deps; i++) req->depends_on[i] = to_be32((uint32_t)sub.deps[i]);
    req->preemptible = sub.preemptible;
    req->program_size = to_be32(program_size);

    MsgHeader hdr;
    void *reply;
    if (client_request(fd, MSG_JOB_SUBMIT_REQ, frame, (uint32_t)sizeof(*req) + program_size,
                       MSG_JOB_SUBMIT_RESP, &hdr, &reply) == 0) {
        print_submit_reply(&hdr, reply);
        free(reply);
    }
    free(frame);
}
