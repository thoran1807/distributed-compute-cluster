#include "job_runner.h"
#include "sandbox.h"
#include "socket_helper.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <arpa/inet.h>
#include <pwd.h>

/* poll job's checkpoint/state file and upload new snapshots to scheduler */
void job_manager_check_checkpoint_for_job(ActiveJob *aj, WorkerContext *ctx, bool force_check) {
    if (!aj || !aj->is_running || !ctx || ctx->sock_fd < 0) return;

    /* throttle normal polling to once every 200ms unless forced (migration/exit) */
    uint64_t now_ms = worker_get_time_ms();
    if (!force_check && (now_ms - aj->last_cp_check_ms < 200)) {
        return;
    }
    aj->last_cp_check_ms = now_ms;

    int fd = open_job_file(aj->job_id, "checkpoint", "state");
    if (fd < 0) return;

    struct stat st;
    if (fstat(fd, &st) != 0 || st.st_size <= 0 || st.st_size > MAX_CHECKPOINT_BYTES) {
        close(fd);
        return;
    }

    /* check nanosecond mtime and size so rapid back-to-back writes still trigger upload */
    if (st.st_mtime == aj->last_cp_mtime &&
        MTIME_NSEC(st) == aj->last_cp_mtime_nsec &&
        st.st_size == aj->last_cp_size) {
        close(fd);
        return;
    }

    /* record new stat baseline before reading file */
    aj->last_cp_mtime = st.st_mtime;
    aj->last_cp_mtime_nsec = MTIME_NSEC(st);
    aj->last_cp_size = st.st_size;

    size_t file_sz = (size_t)st.st_size;
    char *data_buf = malloc(file_sz + 1);
    if (!data_buf) {
        close(fd);
        return;
    }

    ssize_t n = read(fd, data_buf, file_sz);
    close(fd);

    if (n <= 0) {
        free(data_buf);
        return;
    }

    /* checkpoints are numbered 1, 2, 3... across restarts, the content is the job's business */
    aj->latest_checkpoint_num++;

    /* wrap checkpoint metadata + raw bytes and stream to scheduler */
    size_t total_len = sizeof(WorkerCheckpointDataPayload) + (size_t)n;
    char *pkt = malloc(total_len);
    if (pkt) {
        WorkerCheckpointDataPayload *cp_hdr = (WorkerCheckpointDataPayload *)pkt;
        cp_hdr->worker_id = htonl(ctx->id);
        cp_hdr->job_id = htonl(aj->job_id);
        cp_hdr->checkpoint_num = htonl(aj->latest_checkpoint_num);
        cp_hdr->checkpoint_size = htonl((uint32_t)n);
        memcpy(pkt + sizeof(WorkerCheckpointDataPayload), data_buf, (size_t)n);

        send_msg(ctx->sock_fd, MSG_WORKER_CHECKPOINT_DATA, STATUS_OK, pkt, (uint32_t)total_len);
        free(pkt);

        char tag[32];
        snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);
        log_line(tag, "Job %d: Sent checkpoint #%d (%zd bytes) to scheduler",
                 aj->job_id, aj->latest_checkpoint_num, n);
    }

    free(data_buf);
}

/* scan all active jobs on this worker for fresh checkpoint writes */
void job_manager_check_checkpoints(JobManager *jm, WorkerContext *ctx) {
    if (!jm || !ctx || ctx->sock_fd < 0) return;
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        if (jm->jobs[i].is_running) {
            job_manager_check_checkpoint_for_job(&jm->jobs[i], ctx, false);
        }
    }
}

/* receive pre-existing checkpoint state from scheduler before spawning a resumed/migrated job */
int job_manager_handle_checkpoint_data(JobManager *jm, WorkerContext *ctx, const WorkerCheckpointDataPayload *payload, uint32_t total_len) {
    if (!payload || total_len < sizeof(WorkerCheckpointDataPayload)) {
        return -1;
    }

    /* parse fields defensively (network byte order with host-order sanity guard) */
    int job_id = ntohl(payload->job_id);
    if (job_id <= 0 || job_id > 1000000) job_id = payload->job_id;

    int cp_num = ntohl(payload->checkpoint_num);
    if (cp_num < 0 || cp_num > 1000000) cp_num = payload->checkpoint_num;

    uint32_t cp_sz = ntohl(payload->checkpoint_size);
    if (cp_sz > 10000000) cp_sz = payload->checkpoint_size;

    if (total_len < sizeof(WorkerCheckpointDataPayload) + cp_sz) {
        return -1;
    }

    const char *data = (const char *)payload + sizeof(WorkerCheckpointDataPayload);

    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx ? ctx->id : 0);
    log_line(tag, "Job %d: Received checkpoint #%d (%u bytes) from scheduler",
             job_id, cp_num, cp_sz);

    /* fresh sandbox first, then the restored state; the following dispatch keeps it */
    claim_job_directory(job_id);
    setup_job_checkpoint_dir(job_id);
    if (jm) {
        jm->prepared_job_id = job_id;
        jm->prepared_cp_num = cp_num;
    }

    char cp_dir[512];
    snprintf(cp_dir, sizeof(cp_dir), "/tmp/dcc_job_%d/checkpoint", job_id);

    /* write via temp file + atomic rename so job never observes half-written state */
    char tmp_state[1024];
    char final_state[1024];
    snprintf(tmp_state, sizeof(tmp_state), "%s/state.tmp", cp_dir);
    snprintf(final_state, sizeof(final_state), "%s/state", cp_dir);

    int fd = open(tmp_state, O_WRONLY | O_CREAT | O_TRUNC, 0666);
    if (fd >= 0) {
        if (cp_sz > 0 && data) {
            ssize_t written = 0;
            while ((size_t)written < cp_sz) {
                ssize_t w = write(fd, data + written, cp_sz - written);
                if (w <= 0) break;
                written += w;
            }
        }
        close(fd);
        rename(tmp_state, final_state);
        chmod(final_state, 0666);

        /* make restored state file writable by sandboxed nobody user */
        if (geteuid() == 0) {
            struct passwd *pw = getpwnam("nobody");
            if (pw) {
                if (chown(final_state, pw->pw_uid, pw->pw_gid) < 0) {
                    /* continue */
                }
            }
        }
    }

    return 0;
}

/* SIGTERM the job's process group; the reap loop follows up with SIGKILL after 2s,
 * so heartbeats and other jobs keep running while this one writes its last checkpoint */
int job_manager_migrate_job(JobManager *jm, WorkerContext *ctx, int job_id) {
    if (!jm || !ctx) return -1;
    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);

    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        ActiveJob *aj = &jm->jobs[i];
        if (aj->is_running && aj->job_id == job_id) {
            log_line(tag, "Migrating Job %d (PID %d): Sending SIGTERM...", aj->job_id, aj->pid);
            aj->migrating = true;
            aj->kill_deadline_ms = worker_get_time_ms() + MIGRATE_GRACE_MS;
            kill(-aj->pid, SIGTERM);
            kill(aj->pid, SIGTERM);
            return 0;
        }
    }

    /* already finished here: still confirm, so the scheduler is never left waiting */
    log_line(tag, "Cannot migrate Job %d: job not found or not running.", job_id);
    job_manager_send_stopped(ctx, job_id, 0);
    return -1;
}
