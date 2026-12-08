#include "job_runner.h"
#include "sandbox.h"
#include "cache.h"
#include "socket_helper.h"
#include "log.h"
#include "telemetry.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <errno.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <sys/resource.h>
#include <arpa/inet.h>
#include <libgen.h>
#if defined(__linux__)
#include <sys/prctl.h>
#endif

/* zero-initialize active job table */
void job_manager_init(JobManager *jm) {
    memset(jm, 0, sizeof(*jm));
}

/* count how many job slots are currently marked running */
int job_manager_active_count(JobManager *jm) {
    int count = 0;
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        if (jm->jobs[i].is_running) {
            count++;
        }
    }
    return count;
}

/* package worker CPU load and per-job RAM/fault/CPU telemetry into heartbeat packet */
int job_manager_send_heartbeat(JobManager *jm, WorkerContext *ctx) {
    if (!ctx || ctx->sock_fd < 0) return -1;

    int cpu_load = worker_get_cpu_load(ctx->cores);
    int active_count = job_manager_active_count(jm);

    /* allocate flat buffer holding fixed heartbeat header plus active_count telemetry entries */
    size_t total_payload_len = sizeof(WorkerHeartbeatPayload) +
                               (size_t)active_count * sizeof(JobTelemetryItem);
    char *buf = malloc(total_payload_len);
    if (!buf) return -1;

    WorkerHeartbeatPayload *hb = (WorkerHeartbeatPayload *)buf;
    hb->worker_id = htonl(ctx->id);
    hb->cpu_load = htonl(cpu_load);
    hb->running_jobs_count = htonl(active_count);

    /* sample /proc telemetry for every live job and refresh its peak RAM watermark */
    JobTelemetryItem *items = (JobTelemetryItem *)(buf + sizeof(WorkerHeartbeatPayload));
    int idx = 0;
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        ActiveJob *aj = &jm->jobs[i];
        if (aj->is_running) {
            JobTelemetry telem;
            if (read_process_telemetry(aj->pid, &telem) == 0) {
                aj->last_telemetry = telem;
                if (telem.current_ram_mb > aj->peak_ram_mb) {
                    aj->peak_ram_mb = telem.current_ram_mb;
                }
            }
            items[idx].job_id = htonl(aj->job_id);
            items[idx].telemetry.current_ram_mb = htonl(aj->last_telemetry.current_ram_mb);
            items[idx].telemetry.page_faults = htobe64(aj->last_telemetry.page_faults);
            items[idx].telemetry.cpu_time_sec = aj->last_telemetry.cpu_time_sec;
            idx++;
        }
    }

    int ret = send_msg(ctx->sock_fd, MSG_WORKER_HEARTBEAT, STATUS_OK, buf, (uint32_t)total_payload_len);
    free(buf);
    return ret;
}

/* tell the scheduler a job could not even be started, so it never stays RUNNING forever */
static void report_start_failure(WorkerContext *ctx, int job_id, const char *reason) {
    if (!ctx || ctx->sock_fd < 0) return;
    JobStatusUpdatePayload upd;
    memset(&upd, 0, sizeof(upd));
    upd.job_id = htonl(job_id);
    upd.state = (JobState)JOB_STATE_FAILED;
    upd.exit_code = htonl(127);
    snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Worker could not start the job: %s", reason);
    send_msg(ctx->sock_fd, MSG_WORKER_JOB_STATUS_UPDATE, STATUS_OK, &upd, sizeof(upd));
    cleanup_job_directory(job_id);
}

/* confirm a killed or migrated job is gone; its last output and checkpoint were sent first */
void job_manager_send_stopped(WorkerContext *ctx, int job_id, uint32_t peak_ram_mb) {
    if (!ctx || ctx->sock_fd < 0) return;
    JobStoppedPayload sp;
    sp.job_id = htonl(job_id);
    sp.peak_ram_mb = htonl(peak_ram_mb);
    send_msg(ctx->sock_fd, MSG_WORKER_JOB_STOPPED, STATUS_OK, &sp, sizeof(sp));
}

/* resolve executable (cache / payload / PATH), fork sandboxed child, and start tracking job */
int job_manager_start_job(JobManager *jm, WorkerContext *ctx, const JobDispatchPayload *dispatch, uint32_t total_payload_len) {
    if (!jm || !ctx || !dispatch) return -1;

    /* find a free active-job slot */
    int slot = -1;
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        if (!jm->jobs[i].is_running) {
            slot = i;
            break;
        }
    }
    /* unpack dispatch metadata (network byte order with host-order guard) */
    int job_id = ntohl(dispatch->job_id);
    if (job_id <= 0) job_id = dispatch->job_id;

    int cores = ntohl(dispatch->cores);
    if (cores <= 0) cores = dispatch->cores;

    int ram_mb = ntohl(dispatch->ram_mb);
    if (ram_mb <= 0) ram_mb = dispatch->ram_mb;

    int time_sec = ntohl(dispatch->time_sec);
    if (time_sec <= 0) time_sec = dispatch->time_sec;

    uint32_t bin_size = ntohl(dispatch->binary_file_size);
    if (bin_size == 0 && dispatch->binary_file_size > 0) {
        bin_size = dispatch->binary_file_size;
    }

    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);

    /* treat bare command names without slashes or hashes (e.g. 'sleep 5', 'echo hi') as PATH commands */
    bool is_path = dispatch->is_path_command;
    if (!is_path && strchr(dispatch->binary_name, '/') == NULL &&
        dispatch->binary_hash[0] == '\0' && bin_size == 0 && !dispatch->is_cached) {
        char first_tok[MAX_PATH_LEN];
        strncpy(first_tok, dispatch->binary_name, sizeof(first_tok) - 1);
        first_tok[sizeof(first_tok) - 1] = '\0';
        char *sp = strchr(first_tok, ' ');
        if (sp) *sp = '\0';
        if (access(first_tok, F_OK) != 0) {
            is_path = true;
        }
    }

    if (slot < 0) {
        log_line(tag, "Error: Worker job capacity full (%d jobs)", MAX_ACTIVE_WORKER_JOBS);
        report_start_failure(ctx, job_id, "no free job slot");
        return -1;
    }

    char exec_source_path[MAX_PATH_LEN] = {0};

    if (is_path) {
        log_line(tag, "Job %d: Path command '%s'", job_id, dispatch->binary_name);
    } else {
        /* obtain binary from attached bytes, local cache, or direct filesystem path */
        if (bin_size > 0 && total_payload_len >= sizeof(JobDispatchPayload) + bin_size) {
            const void *bin_data = (const char *)dispatch + sizeof(JobDispatchPayload);
            char cached[MAX_PATH_LEN] = {0};

            /* protect hashes currently running on this worker before running LRU cache eviction */
            const char *in_use_hashes[MAX_ACTIVE_WORKER_JOBS];
            int in_use_count = 0;
            for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
                if (jm->jobs[i].is_running && jm->jobs[i].binary_hash[0] != '\0') {
                    in_use_hashes[in_use_count++] = jm->jobs[i].binary_hash;
                }
            }
            int evicted = worker_cache_evict_lru(bin_size, dispatch->binary_hash, in_use_hashes, in_use_count);

            /* save uploaded binary into local worker cache so future runs reuse it */
            if (worker_cache_store(dispatch->binary_name, dispatch->binary_hash, bin_data, bin_size,
                                   cached, sizeof(cached)) == 0) {
                log_line(tag, "Job %d: Received and cached binary %s (%u bytes, hash %s)",
                         job_id, dispatch->binary_name, bin_size, dispatch->binary_hash);
                snprintf(exec_source_path, sizeof(exec_source_path), "%s", cached);
            } else {
                log_line(tag, "Error: Failed to store received binary in cache for Job %d", job_id);
                report_start_failure(ctx, job_id, "cannot write the binary cache");
                return -1;
            }

            /* report only now, so the list includes the program that was just stored */
            if (evicted > 0 && ctx->sock_fd >= 0) {
                worker_cache_send_report(ctx->sock_fd, ctx->id);
            }
        } else if (dispatch->is_cached) {
            /* scheduler expected binary in our cache: verify on disk */
            char cached[MAX_PATH_LEN] = {0};
            if (worker_cache_lookup(dispatch->binary_name, dispatch->binary_hash, cached, sizeof(cached)) == 0) {
                log_line(tag, "Job %d: Using cached binary %s (hash %s) -> %s",
                         job_id, dispatch->binary_name, dispatch->binary_hash, cached);
                snprintf(exec_source_path, sizeof(exec_source_path), "%s", cached);
            } else {
                /* cache file was deleted/evicted externally: ask scheduler to re-send with payload */
                log_line(tag, "Job %d: Cache miss! Binary %s (hash %s) not found in cache",
                         job_id, dispatch->binary_name, dispatch->binary_hash);
                if (ctx->sock_fd >= 0) {
                    WorkerCacheMissPayload miss;
                    memset(&miss, 0, sizeof(miss));
                    miss.worker_id = htonl(ctx->id);
                    miss.job_id = htonl(job_id);
                    snprintf(miss.binary_name, sizeof(miss.binary_name), "%s", dispatch->binary_name);
                    snprintf(miss.binary_hash, sizeof(miss.binary_hash), "%s", dispatch->binary_hash);
                    send_msg(ctx->sock_fd, MSG_WORKER_CACHE_MISS, STATUS_OK, &miss, sizeof(miss));
                }
                return -1;
            }
        } else {
            /* legacy/local-file path fallback when dispatch has no embedded binary bytes */
            char first_tok[MAX_PATH_LEN];
            snprintf(first_tok, sizeof(first_tok), "%s", dispatch->binary_name);
            char *sp = strchr(first_tok, ' ');
            if (sp) *sp = '\0';

            if (access(first_tok, F_OK) == 0) {
                char hash[MAX_HASH_LEN] = {0};
                if (dispatch->binary_hash[0] != '\0') {
                    snprintf(hash, sizeof(hash), "%s", dispatch->binary_hash);
                } else {
                    worker_cache_sha1_file(first_tok, hash);
                }
                struct stat st;
                uint64_t file_sz = (stat(first_tok, &st) == 0) ? (uint64_t)st.st_size : 0;
                const char *in_use_hashes[MAX_ACTIVE_WORKER_JOBS];
                int in_use_count = 0;
                for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
                    if (jm->jobs[i].is_running && jm->jobs[i].binary_hash[0] != '\0') {
                        in_use_hashes[in_use_count++] = jm->jobs[i].binary_hash;
                    }
                }
                int evicted = worker_cache_evict_lru(file_sz, hash, in_use_hashes, in_use_count);
                if (evicted > 0 && ctx->sock_fd >= 0) {
                    worker_cache_send_report(ctx->sock_fd, ctx->id);
                }

                char cached[MAX_PATH_LEN] = {0};
                if (worker_cache_store_from_file(first_tok, hash, first_tok, cached, sizeof(cached)) == 0) {
                    snprintf(exec_source_path, sizeof(exec_source_path), "%s", cached);
                } else {
                    snprintf(exec_source_path, sizeof(exec_source_path), "%s", first_tok);
                }
            } else {
                snprintf(exec_source_path, sizeof(exec_source_path), "%s", dispatch->binary_name);
            }
        }
    }

    log_line(tag, "Job %d ASSIGNED, forking...", job_id);

    /* keep the sandbox when it already holds the restored checkpoint, else start clean */
    int restored_cp_num = 0;
    if (jm->prepared_job_id == job_id) {
        restored_cp_num = jm->prepared_cp_num;
        jm->prepared_job_id = 0;
    } else {
        claim_job_directory(job_id);
    }

    /* snapshot pre-loaded checkpoint mtime before forking, so only the job's own writes count */
    char init_state[1024];
    snprintf(init_state, sizeof(init_state), JOB_DIR_FMT "/checkpoint/state", job_id);
    struct stat init_st;
    bool had_state = (stat(init_state, &init_st) == 0);

    char bin_path[MAX_PATH_LEN];
    strncpy(bin_path, dispatch->binary_name, sizeof(bin_path) - 1);
    bin_path[sizeof(bin_path) - 1] = '\0';

    /* fork isolated worker child process */
    pid_t pid = fork();
    if (pid < 0) {
        log_line(tag, "Error: fork() failed for Job %d: %s", job_id, strerror(errno));
        report_start_failure(ctx, job_id, "fork failed");
        return -1;
    }

    if (pid == 0) {
        /* child: tokenize command + CLI arguments */
        char path_buf[512];
        strncpy(path_buf, bin_path, sizeof(path_buf) - 1);
        path_buf[sizeof(path_buf) - 1] = '\0';

        char *args[32];
        int arg_idx = 0;
        char *token = strtok(path_buf, " \t");
        while (token && arg_idx < 30) {
            args[arg_idx++] = token;
            token = strtok(NULL, " \t");
        }
        args[arg_idx] = NULL;

        if (arg_idx == 0) {
            _exit(127);
        }

        char *exec_cmd = args[0];

        /* build /tmp/dcc_job_<id>, drop to nobody, set rlimits, redirect stdout/stderr */
        const char *sb_bin = (exec_source_path[0] != '\0') ? exec_source_path : exec_cmd;
        if (setup_child_sandbox(job_id, sb_bin, is_path, time_sec, ram_mb) < 0) {
            _exit(1);
        }

        /* ignored signals survive exec, so give the job the default SIGPIPE back */
        signal(SIGPIPE, SIG_DFL);
#if defined(__linux__)
        /* die with the worker; set after setuid, which would clear it */
        prctl(PR_SET_PDEATHSIG, SIGKILL);
#endif

        /* execute the local sandbox copy ('./<name>') rather than original cache/client path */
        if (!is_path) {
            char name_copy[512];
            strncpy(name_copy, exec_cmd, sizeof(name_copy) - 1);
            char *bname = basename(name_copy);
            char local_exec[512];
            snprintf(local_exec, sizeof(local_exec), "./%s", bname);

            if (access(local_exec, X_OK) == 0) {
                exec_cmd = local_exec;
                args[0] = local_exec;
            }
        }

        execvp(exec_cmd, args);
        /* only reached if execvp failed (exit 127 signals command not found) */
        _exit(127);
    }

    /* parent: also set the group here so an immediate kill(-pid) cannot race the child */
    setpgid(pid, pid);

    /* initialize tracking slot for running child */
    ActiveJob *aj = &jm->jobs[slot];
    memset(aj, 0, sizeof(*aj));
    aj->job_id = job_id;
    aj->pid = pid;
    snprintf(aj->binary_name, sizeof(aj->binary_name), "%s", dispatch->binary_name);
    snprintf(aj->binary_hash, sizeof(aj->binary_hash), "%s", dispatch->binary_hash);
    aj->is_path_command = dispatch->is_path_command;
    aj->cores = cores;
    aj->ram_mb = ram_mb;
    aj->time_limit_sec = time_sec;
    aj->start_ms = worker_get_time_ms();
    aj->is_running = true;
    aj->killed_by_watchdog = false;
    aj->killed_by_memory = false;
    aj->cancelled = false;
    aj->log_offset = 0;
    aj->last_tail_ms = worker_get_time_ms();
    aj->last_cp_check_ms = worker_get_time_ms();

    aj->latest_checkpoint_num = restored_cp_num;
    if (had_state) {
        aj->last_cp_mtime = init_st.st_mtime;
        aj->last_cp_mtime_nsec = MTIME_NSEC(init_st);
        aj->last_cp_size = init_st.st_size;
    }
    jm->count++;

    /* refresh cache mtime for LRU ordering */
    if (!is_path) {
        worker_cache_mark_used(dispatch->binary_name, dispatch->binary_hash);
    }

    return 0;
}

/* forcibly kill a running job on user cancel, flush logs, and report CANCELLED */
int job_manager_cancel_job(JobManager *jm, WorkerContext *ctx, int job_id) {
    if (!jm || !ctx) return -1;
    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);

    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        ActiveJob *aj = &jm->jobs[i];
        if (aj->is_running && aj->job_id == job_id) {
            aj->cancelled = true;
            log_line(tag, "Cancelling Job %d (PID %d)...", aj->job_id, aj->pid);

            /* SIGKILL process group + blocking waitpid so zero zombies remain */
            kill(-aj->pid, SIGKILL);
            kill(aj->pid, SIGKILL);
            int status = 0;
            waitpid(aj->pid, &status, 0);

            /* a preempted job resumes from whatever it last wrote */
            job_manager_check_checkpoint_for_job(aj, ctx, true);

            /* stream any final bytes written before SIGKILL */
            job_manager_stream_output_for_job(aj, ctx);

            /* send CANCELLED status + peak RAM back to scheduler */
            JobStatusUpdatePayload upd;
            memset(&upd, 0, sizeof(upd));
            upd.job_id = htonl(aj->job_id);
            upd.state = (JobState)JOB_STATE_CANCELLED;
            upd.exit_code = 0;
            upd.term_signal = htonl(SIGKILL);
            upd.peak_ram_mb = htonl(aj->peak_ram_mb);
            snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Cancelled by user");

            send_msg(ctx->sock_fd, MSG_WORKER_JOB_STATUS_UPDATE, STATUS_OK, &upd, sizeof(upd));

            log_line(tag, "Job %d cancelled on worker. Diagnosis: %s",
                     aj->job_id, upd.diagnosis);

            cleanup_job_directory(aj->job_id);

            aj->is_running = false;
            jm->count--;
            job_manager_send_stopped(ctx, job_id, aj->peak_ram_mb);
            return 0;
        }
    }

    log_line(tag, "Cannot cancel Job %d: job not found or not running.", job_id);
    job_manager_send_stopped(ctx, job_id, 0);
    return -1;
}

/* alias for cancel_job */
int job_manager_kill_job(JobManager *jm, WorkerContext *ctx, int job_id) {
    return job_manager_cancel_job(jm, ctx, job_id);
}

/* enforce wall-clock limits, non-blocking reap finished jobs, decode signals, and notify scheduler */
void job_manager_check_timeouts_and_reap(JobManager *jm, WorkerContext *ctx) {
    uint64_t now_ms = worker_get_time_ms();
    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);

    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        ActiveJob *aj = &jm->jobs[i];
        if (!aj->is_running) continue;

        /* still alive 2s after SIGTERM -> SIGKILL */
        if (aj->migrating && now_ms >= aj->kill_deadline_ms) {
            log_line(tag, "Job %d did not exit within 2 seconds of SIGTERM; sending SIGKILL...", aj->job_id);
            kill(-aj->pid, SIGKILL);
            kill(aj->pid, SIGKILL);
            aj->kill_deadline_ms = UINT64_MAX;
        }

        /* wall-clock watchdog (catches sleep/IO-bound jobs that RLIMIT_CPU misses) */
        if (aj->time_limit_sec > 0 && !aj->migrating && !aj->killed_by_watchdog &&
            now_ms - aj->start_ms >= (uint64_t)aj->time_limit_sec * 1000ULL) {
            log_line(tag, "Job %d wall-clock timeout exceeded (%ds limit). Sending SIGKILL...",
                     aj->job_id, aj->time_limit_sec);
            aj->killed_by_watchdog = true;
            kill(-aj->pid, SIGKILL);
            kill(aj->pid, SIGKILL);
        }

        /* RSS memory watchdog so jobs exceeding -ram fail with Memory limit exceeded */
        if (aj->ram_mb > 0 && !aj->killed_by_memory && !aj->killed_by_watchdog && !aj->cancelled && !aj->migrating) {
            JobTelemetry telem;
            if (read_process_telemetry(aj->pid, &telem) == 0) {
                aj->last_telemetry = telem;
                if (telem.current_ram_mb > aj->peak_ram_mb) {
                    aj->peak_ram_mb = telem.current_ram_mb;
                }
                if (telem.current_ram_mb > (uint32_t)aj->ram_mb) {
                    log_line(tag, "Job %d memory limit exceeded (%uMB > %dMB limit). Sending SIGKILL...",
                             aj->job_id, telem.current_ram_mb, aj->ram_mb);
                    aj->killed_by_memory = true;
                    kill(-aj->pid, SIGKILL);
                    kill(aj->pid, SIGKILL);
                }
            }
        }

        /* poll waitpid(WNOHANG) to reap child immediately when it exits */
        int status = 0;
        struct rusage usage;
        pid_t res = wait4(aj->pid, &status, WNOHANG, &usage);
        if (res == aj->pid) {
            /* leftover children in the job's process group must not outlive the job */
            kill(-aj->pid, SIGKILL);

            /* a job too short to be sampled still gets a peak figure from the kernel */
            if (aj->peak_ram_mb == 0) {
#if defined(__APPLE__)
                aj->peak_ram_mb = (uint32_t)(usage.ru_maxrss / (1024 * 1024));
#else
                aj->peak_ram_mb = (uint32_t)(usage.ru_maxrss / 1024);
#endif
            }

            /* migrated job: send the final checkpoint and output, then confirm */
            if (aj->migrating) {
                job_manager_check_checkpoint_for_job(aj, ctx, true);
                job_manager_stream_output_for_job(aj, ctx);
                cleanup_job_directory(aj->job_id);
                aj->is_running = false;
                jm->count--;
                job_manager_send_stopped(ctx, aj->job_id, aj->peak_ram_mb);
                log_line(tag, "Job %d stopped for migration and cleaned up.", aj->job_id);
                continue;
            }

            /* flush any remaining stdout/stderr before emitting terminal status */
            job_manager_stream_output_for_job(aj, ctx);

            JobStatusUpdatePayload upd;
            memset(&upd, 0, sizeof(upd));
            upd.job_id = htonl(aj->job_id);
            upd.peak_ram_mb = htonl(aj->peak_ram_mb);

            int exit_code = 0;
            int term_signal = 0;
            JobState state = JOB_STATE_COMPLETED;

            /* translate waitpid exit/signal status into human diagnosis string */
            if (aj->cancelled) {
                state = JOB_STATE_CANCELLED;
                term_signal = SIGKILL;
                upd.term_signal = htonl(term_signal);
                snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Cancelled by user");
            } else if (aj->killed_by_watchdog) {
                state = JOB_STATE_FAILED;
                term_signal = SIGKILL;
                upd.term_signal = htonl(term_signal);
                snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Wall-clock timeout exceeded (%ds limit)",
                         aj->time_limit_sec);
            } else if (aj->killed_by_memory) {
                state = JOB_STATE_FAILED;
                term_signal = SIGKILL;
                upd.term_signal = htonl(term_signal);
                snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Memory limit exceeded (%dMB limit)",
                         aj->ram_mb);
            } else if (WIFEXITED(status)) {
                exit_code = WEXITSTATUS(status);
                upd.exit_code = htonl(exit_code);
                if (exit_code == 0) {
                    state = JOB_STATE_COMPLETED;
                    snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Exited successfully");
                } else if (exit_code == 127) {
                    state = JOB_STATE_FAILED;
                    snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Exited with code 127 (command not found)");
                } else {
                    state = JOB_STATE_FAILED;
                    snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Exited with code %d", exit_code);
                }
            } else if (WIFSIGNALED(status)) {
                term_signal = WTERMSIG(status);
                upd.term_signal = htonl(term_signal);
                state = JOB_STATE_FAILED;
                exit_code = 128 + term_signal;
                upd.exit_code = htonl(exit_code);

                /* spell out common fatal signals cleanly for client status/events */
                switch (term_signal) {
                    case SIGSEGV:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 11 (SIGSEGV - Segmentation Fault)");
                        break;
                    case SIGFPE:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 8 (SIGFPE - Floating Point Exception)");
                        break;
                    case SIGXCPU:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Wall-clock timeout exceeded (%ds limit)",
                                 aj->time_limit_sec);
                        break;
                    case SIGILL:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 4 (SIGILL - Illegal Instruction)");
                        break;
                    case SIGBUS:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 7 (SIGBUS - Bus Error)");
                        break;
                    case SIGABRT:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 6 (SIGABRT - Aborted)");
                        break;
                    case SIGKILL:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 9 (SIGKILL - Killed)");
                        break;
                    case SIGTERM:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 15 (SIGTERM - Terminated)");
                        break;
                    case SIGINT:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 2 (SIGINT - Interrupt)");
                        break;
                    case SIGPIPE:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 13 (SIGPIPE - Broken Pipe)");
                        break;
#ifdef SIGSYS
                    case SIGSYS:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 31 (SIGSYS - Bad System Call)");
                        break;
#endif
#ifdef SIGTRAP
                    case SIGTRAP:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 5 (SIGTRAP - Trace/Breakpoint Trap)");
                        break;
#endif
                    default: {
                        const char *sname = strsignal(term_signal);
                        if (sname) {
                            snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal %d (%s)", term_signal, sname);
                        } else {
                            snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal %d", term_signal);
                        }
                        break;
                    }
                }
            }

            upd.state = (JobState)state;
            send_msg(ctx->sock_fd, MSG_WORKER_JOB_STATUS_UPDATE, STATUS_OK, &upd, sizeof(upd));

            log_line(tag, "Job %d finished (%s). Diagnosis: %s",
                     aj->job_id, job_state_str(state), upd.diagnosis);

            /* remove temporary /tmp/dcc_job_<id> directory only after reporting status */
            cleanup_job_directory(aj->job_id);

            aj->is_running = false;
            jm->count--;
        }
    }
}
