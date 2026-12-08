#include "job_runner.h"
#include "socket_helper.h"
#include "telemetry.h"
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <dirent.h>
#include <arpa/inet.h>

/* most output sent in one flush */
#define MAX_STREAM_BACKLOG (4 * 1024 * 1024)

/* recursively delete sandbox directory without following symlinks outside it */
static int remove_dir_recursive(const char *path) {
    /* O_NOFOLLOW: a symlink in place of the folder is removed itself, never entered */
    int dfd = open(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
    if (dfd < 0) {
        return (errno == ENOENT) ? 0 : unlink(path);
    }
    DIR *d = fdopendir(dfd);
    if (!d) {
        close(dfd);
        return -1;
    }

    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) {
            continue;
        }
        char subpath[1024];
        snprintf(subpath, sizeof(subpath), "%s/%s", path, ent->d_name);

        /* use lstat so symlinks are unlinked directly instead of recursing into target */
        struct stat st;
        if (lstat(subpath, &st) == 0) {
            if (S_ISDIR(st.st_mode)) {
                remove_dir_recursive(subpath);
            } else {
                unlink(subpath);
            }
        }
    }
    closedir(d);
    return rmdir(path);
}

/* give the job a brand new /tmp/dcc_job_<id>: leftovers of an earlier run (stale checkpoint,
 * old output, or a symlink planted by another job) must never leak into this one */
void claim_job_directory(int job_id) {
    char dir_path[512];
    snprintf(dir_path, sizeof(dir_path), JOB_DIR_FMT, job_id);

    remove_dir_recursive(dir_path);
    mkdir(dir_path, 0755);

    /* remember which worker process owns it, several workers may share one /tmp */
    char owner_path[576];
    snprintf(owner_path, sizeof(owner_path), "%s/.owner", dir_path);
    FILE *wf = fopen(owner_path, "w");
    if (wf) {
        fprintf(wf, "%ld\n", (long)getpid());
        fclose(wf);
    }
}

/* walk /tmp/dcc_job_<id>[/subdir]/name with O_NOFOLLOW at every step.
 * the job runs as nobody and could otherwise point these at root-only files */
int open_job_file(int job_id, const char *subdir, const char *name) {
    char dir_path[512];
    snprintf(dir_path, sizeof(dir_path), JOB_DIR_FMT, job_id);

    int dfd = open(dir_path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
    if (dfd < 0) return -1;
    if (subdir) {
        int sub = openat(dfd, subdir, O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
        close(dfd);
        if (sub < 0) return -1;
        dfd = sub;
    }

    /* O_NONBLOCK so a fifo planted by the job cannot hang the worker */
    int fd = openat(dfd, name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK);
    close(dfd);
    if (fd < 0) return -1;

    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_nlink > 1) {
        close(fd);
        return -1;
    }
    return fd;
}

/* wipe temporary per-job sandbox folder /tmp/dcc_job_<id> if still owned by this worker */
int cleanup_job_directory(int job_id) {
    char dir_path[512];
    snprintf(dir_path, sizeof(dir_path), "/tmp/dcc_job_%d", job_id);

    char owner_path[576];
    snprintf(owner_path, sizeof(owner_path), "%s/.owner", dir_path);
    FILE *rf = fopen(owner_path, "r");
    if (rf) {
        long owner_pid = 0;
        if (fscanf(rf, "%ld", &owner_pid) == 1 && owner_pid > 0 && owner_pid != (long)getpid()) {
            fclose(rf);
            return 0;
        }
        fclose(rf);
    }
    return remove_dir_recursive(dir_path);
}

/* tail new bytes from job's output.log since last offset and send them to scheduler */
void job_manager_stream_output_for_job(ActiveJob *aj, WorkerContext *ctx) {
    if (!ctx || ctx->sock_fd < 0) return;

    int fd = open_job_file(aj->job_id, NULL, "output.log");
    if (fd < 0) return;

    /* only read what exists now, a job printing non-stop must not trap the worker here */
    struct stat st;
    if (fstat(fd, &st) != 0) {
        close(fd);
        return;
    }
    off_t end = st.st_size;
    if (end - aj->log_offset > MAX_STREAM_BACKLOG) {
        aj->log_offset = end - MAX_STREAM_BACKLOG; /* far behind: jump to the recent output */
    }

    /* resume reading from where the previous flush stopped */
    if (lseek(fd, aj->log_offset, SEEK_SET) < 0) {
        close(fd);
        return;
    }

    /* stream available output in 4KB chunks */
    char chunk[4096];
    ssize_t n = 0;
    while (aj->log_offset < end && (n = read(fd, chunk, sizeof(chunk))) > 0) {
        char packet[sizeof(JobOutputPayload) + sizeof(chunk)];
        JobOutputPayload *out_p = (JobOutputPayload *)packet;
        out_p->job_id = htonl(aj->job_id);
        out_p->chunk_len = htonl((uint32_t)n);
        memcpy(packet + sizeof(JobOutputPayload), chunk, (size_t)n);

        send_msg(ctx->sock_fd, MSG_WORKER_JOB_OUTPUT, STATUS_OK, packet,
                 (uint32_t)(sizeof(JobOutputPayload) + (size_t)n));
        aj->log_offset += n;
    }

    close(fd);
    aj->last_tail_ms = worker_get_time_ms();
}

/* poll running jobs roughly every 500ms to stream logs and update telemetry */
void job_manager_stream_output(JobManager *jm, WorkerContext *ctx) {
    uint64_t now_ms = worker_get_time_ms();
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        ActiveJob *aj = &jm->jobs[i];
        if (aj->is_running) {
            /* flush output.log and sample live RSS every ~500ms */
            if (now_ms - aj->last_tail_ms >= 500) {
                job_manager_stream_output_for_job(aj, ctx);

                /* snapshot /proc telemetry and track peak RAM watermark while child is alive */
                JobTelemetry telem;
                if (read_process_telemetry(aj->pid, &telem) == 0) {
                    aj->last_telemetry = telem;
                    if (telem.current_ram_mb > aj->peak_ram_mb) {
                        aj->peak_ram_mb = telem.current_ram_mb;
                    }
                }
            }
        }
    }
}
