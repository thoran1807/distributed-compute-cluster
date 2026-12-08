/* The jobs running on this worker: starting, watching, stopping and reporting them. */
#include "worker.h"
#include "socket_helper.h"
#include "log.h"
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#if defined(__APPLE__)
#define st_mtim st_mtimespec
#define RSS_UNITS_PER_MB (1024 * 1024)  /* ru_maxrss is in bytes */
#else
#define RSS_UNITS_PER_MB 1024           /* ru_maxrss is in kilobytes */
#endif

#define OUTPUT_INTERVAL_MS      500
#define CHECKPOINT_INTERVAL_MS  200
#define MAX_OUTPUT_BACKLOG      (4 * 1024 * 1024)

typedef enum { KILL_NONE, KILL_TIMEOUT, KILL_MEMORY } KillReason;

typedef struct {
    int id;                     /* 0 = free slot */
    Sandbox sandbox;
    int ram_limit_mb;
    int time_limit_sec;
    uint64_t start_ms;
    KillReason killed;
    uint64_t migrate_deadline_ms;   /* 0 unless migrating */

    Usage usage;
    uint32_t peak_ram_mb;

    off_t output_sent;
    uint64_t output_checked_ms;

    int checkpoint_num;
    struct stat checkpoint_seen;
    uint64_t checkpoint_checked_ms;
} Job;

static Job jobs[MAX_JOBS];
static int scheduler_fd = -1;

void jobs_connect(int sock_fd) {
    scheduler_fd = sock_fd;
}

int jobs_active(void) {
    int count = 0;
    for (int i = 0; i < MAX_JOBS; i++) count += jobs[i].id != 0;
    return count;
}

static Job *find_job(int job_id) {
    for (int i = 0; i < MAX_JOBS; i++) {
        if (jobs[i].id == job_id) return &jobs[i];
    }
    return NULL;
}

/* a failed send needs no handling here: the main loop notices the dead connection */
static void report(uint16_t type, const void *payload, uint32_t len) {
    send_msg(scheduler_fd, type, STATUS_OK, payload, len);
}

static void report_result(int job_id, JobState state, int exit_code, int term_signal,
                          uint32_t peak_ram_mb, const char *diagnosis) {
    JobResultPayload result = {
        .job_id = to_be32((uint32_t)job_id),
        .state = to_be32(state),
        .exit_code = to_be32((uint32_t)exit_code),
        .term_signal = to_be32((uint32_t)term_signal),
        .peak_ram_mb = to_be32(peak_ram_mb),
    };
    snprintf(result.diagnosis, sizeof(result.diagnosis), "%s", diagnosis);
    report(MSG_WORKER_JOB_FINISHED, &result, sizeof(result));
    log_line(worker_tag, "Job %d finished (%s). Diagnosis: %s", job_id, job_state_str(state), diagnosis);
}

/* confirm that a killed or migrated job is gone; its last output and checkpoint go first */
static void report_stopped(int job_id, uint32_t peak_ram_mb) {
    StoppedPayload stopped = { to_be32((uint32_t)job_id), to_be32(peak_ram_mb) };
    report(MSG_WORKER_JOB_STOPPED, &stopped, sizeof(stopped));
}

static void report_cache(void) {
    static char hashes[MAX_CACHE_ENTRIES][HASH_LEN];
    size_t count = cache_list(hashes, MAX_CACHE_ENTRIES);
    report(MSG_WORKER_CACHE_REPORT, hashes, (uint32_t)(count * HASH_LEN));
}

/* ------------------------------------------------------------------ output and checkpoints */

static void send_output(Job *job) {
    struct stat st;
    if (fstat(job->sandbox.log_fd, &st) != 0) return;

    /* read only what exists now, so a job printing non-stop cannot trap the worker here */
    off_t end = st.st_size;
    if (end - job->output_sent > MAX_OUTPUT_BACKLOG) job->output_sent = end - MAX_OUTPUT_BACKLOG;

    struct {
        IdPayload job;
        char data[4096];
    } __attribute__((packed)) chunk = { .job = { to_be32((uint32_t)job->id) } };

    while (job->output_sent < end) {
        ssize_t n = pread(job->sandbox.log_fd, chunk.data, sizeof(chunk.data), job->output_sent);
        if (n <= 0) break;
        report(MSG_WORKER_JOB_OUTPUT, &chunk, (uint32_t)(sizeof(chunk.job) + (size_t)n));
        job->output_sent += n;
    }
}

/* open work/checkpoint/state without following anything the job may have planted */
static int open_checkpoint(const Job *job) {
    int dir_fd = openat(job->sandbox.work_fd, "checkpoint",
                        O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (dir_fd < 0) return -1;
    /* O_NONBLOCK: a fifo here must not hang the worker */
    int fd = openat(dir_fd, "state", O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
    close(dir_fd);
    return fd;
}

static bool same_version(const struct stat *a, const struct stat *b) {
    return a->st_ino == b->st_ino && a->st_size == b->st_size &&
           a->st_mtim.tv_sec == b->st_mtim.tv_sec && a->st_mtim.tv_nsec == b->st_mtim.tv_nsec;
}

/* upload the job's checkpoint if it has been rewritten since last time */
static void send_checkpoint(Job *job) {
    int fd = open_checkpoint(job);
    if (fd < 0) return;

    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_nlink != 1 || st.st_size <= 0 ||
        st.st_size > MAX_CHECKPOINT_BYTES || same_version(&st, &job->checkpoint_seen)) {
        close(fd);
        return;
    }

    char *frame = malloc(sizeof(CheckpointPayload) + (size_t)st.st_size);
    ssize_t n = frame ? read(fd, frame + sizeof(CheckpointPayload), (size_t)st.st_size) : -1;
    close(fd);

    if (n > 0) {
        job->checkpoint_seen = st;
        CheckpointPayload header = { to_be32((uint32_t)job->id), to_be32((uint32_t)++job->checkpoint_num) };
        memcpy(frame, &header, sizeof(header));
        report(MSG_WORKER_CHECKPOINT, frame, (uint32_t)(sizeof(header) + (size_t)n));
        log_line(worker_tag, "Job %d: Sent checkpoint #%d (%zd bytes) to scheduler",
                 job->id, job->checkpoint_num, n);
    }
    free(frame);
}

/* ------------------------------------------------------------------------------- starting */

static void start_failed(int job_id, const char *reason) {
    char diagnosis[MAX_DIAGNOSIS_LEN];
    snprintf(diagnosis, sizeof(diagnosis), "Worker could not start the job: %s", reason);
    report_result(job_id, JOB_STATE_FAILED, 127, 0, 0, diagnosis);
}

void jobs_start(DispatchPayload *dispatch, uint32_t len) {
    uint32_t checkpoint_size = from_be32(dispatch->checkpoint_size);
    uint32_t program_size = from_be32(dispatch->program_size);
    if (checkpoint_size > MAX_CHECKPOINT_BYTES || program_size > MAX_PROGRAM_BYTES ||
        len != sizeof(*dispatch) + checkpoint_size + program_size) {
        log_line(worker_tag, "Ignoring a malformed job dispatch.");
        return;
    }
    dispatch->hash[sizeof(dispatch->hash) - 1] = '\0';
    dispatch->command[sizeof(dispatch->command) - 1] = '\0';

    int job_id = (int)from_be32(dispatch->job_id);
    const char *checkpoint = (const char *)(dispatch + 1);
    const char *program_bytes = checkpoint + checkpoint_size;

    Job *job = find_job(0);
    if (job_id <= 0 || !job) {
        start_failed(job_id, "no free job slot");
        return;
    }

    char program[MAX_PATH_LEN * 2];
    int evicted = 0;
    if (dispatch->hash[0]) {
        if (!cache_valid_hash(dispatch->hash)) {
            start_failed(job_id, "invalid program hash");
            return;
        }
        if (program_size > 0) {
            evicted = cache_store(dispatch->hash, program_bytes, program_size, program, sizeof(program));
            if (evicted < 0) {
                start_failed(job_id, "program was corrupted in transfer or the cache is unwritable");
                return;
            }
            log_line(worker_tag, "Job %d: Received and cached binary (%u bytes, hash %s)",
                     job_id, program_size, dispatch->hash);
        } else if (cache_lookup(dispatch->hash, program, sizeof(program))) {
            log_line(worker_tag, "Job %d: Using cached binary (hash %s)", job_id, dispatch->hash);
        } else {
            log_line(worker_tag, "Job %d: Cache miss! (hash %s)", job_id, dispatch->hash);
            CacheMissPayload miss = { .job_id = to_be32((uint32_t)job_id) };
            memcpy(miss.hash, dispatch->hash, sizeof(miss.hash));
            report(MSG_WORKER_CACHE_MISS, &miss, sizeof(miss));
            return;
        }
    }
    if (evicted > 0) report_cache();

    log_line(worker_tag, "Job %d ASSIGNED, forking...", job_id);
    char command[MAX_PATH_LEN];
    memcpy(command, dispatch->command, sizeof(command));
    SandboxSpec spec = {
        .job_id = job_id,
        .command = command,
        .program = dispatch->hash[0] ? program : NULL,
        .checkpoint = checkpoint,
        .checkpoint_size = checkpoint_size,
        .ram_mb = (int)from_be32(dispatch->ram_mb),
        .time_sec = (int)from_be32(dispatch->time_sec),
    };

    Sandbox sandbox;
    char error[128];
    if (sandbox_start(&spec, &sandbox, error, sizeof(error)) != 0) {
        start_failed(job_id, error);
        return;
    }

    *job = (Job){
        .id = job_id,
        .sandbox = sandbox,
        .ram_limit_mb = spec.ram_mb,
        .time_limit_sec = spec.time_sec,
        .start_ms = monotonic_ms(),
        .checkpoint_num = (int)from_be32(dispatch->checkpoint_num),
    };

    /* the restored state is not a new checkpoint */
    int fd = checkpoint_size ? open_checkpoint(job) : -1;
    if (fd >= 0) {
        fstat(fd, &job->checkpoint_seen);
        close(fd);
        log_line(worker_tag, "Job %d: Resuming from checkpoint #%d (%u bytes)",
                 job_id, job->checkpoint_num, checkpoint_size);
    }
}

/* ------------------------------------------------------------------------------- stopping */

static void signal_job(const Job *job, int sig) {
    kill(-job->sandbox.pid, sig);
}

/* kill whatever is left of the job, reap it and flush its output; the slot stays claimed */
static int collect(Job *job, struct rusage *usage) {
    signal_job(job, SIGKILL);   /* before reaping, while the group id cannot be reused */
    int status = 0;
    while (wait4(job->sandbox.pid, &status, 0, usage) < 0 && errno == EINTR) {}

    /* a job too short to be sampled still gets a peak figure from the kernel */
    if (job->peak_ram_mb == 0) job->peak_ram_mb = (uint32_t)(usage->ru_maxrss / RSS_UNITS_PER_MB);
    send_output(job);
    return status;
}

static void release(Job *job) {
    sandbox_remove(job->id, &job->sandbox);
    job->id = 0;
}

/* stop a job that will resume elsewhere or later */
static void stop_and_report(Job *job) {
    struct rusage usage;
    collect(job, &usage);
    send_checkpoint(job);
    report_stopped(job->id, job->peak_ram_mb);
    release(job);
}

void jobs_cancel(int job_id) {
    Job *job = job_id > 0 ? find_job(job_id) : NULL;
    if (!job) {
        report_stopped(job_id, 0);      /* already gone, but the scheduler is waiting */
        return;
    }
    log_line(worker_tag, "Cancelling Job %d (PID %d)...", job_id, (int)job->sandbox.pid);
    stop_and_report(job);
}

void jobs_migrate(int job_id) {
    Job *job = job_id > 0 ? find_job(job_id) : NULL;
    if (!job) {
        report_stopped(job_id, 0);
        return;
    }
    /* SIGTERM lets the job write a last checkpoint; jobs_tick() follows up with SIGKILL */
    log_line(worker_tag, "Migrating Job %d (PID %d): Sending SIGTERM...", job_id, (int)job->sandbox.pid);
    job->migrate_deadline_ms = monotonic_ms() + MIGRATE_GRACE_MS;
    signal_job(job, SIGTERM);
}

void jobs_kill_all(void) {
    for (int i = 0; i < MAX_JOBS; i++) {
        if (!jobs[i].id) continue;
        signal_job(&jobs[i], SIGKILL);
        while (waitpid(jobs[i].sandbox.pid, NULL, 0) < 0 && errno == EINTR) {}
        release(&jobs[i]);
    }
}

/* ------------------------------------------------------------------------------- watching */

static const char *signal_description(int sig) {
    switch (sig) {
        case SIGSEGV: return "SIGSEGV - Segmentation Fault";
        case SIGFPE:  return "SIGFPE - Floating Point Exception";
        case SIGILL:  return "SIGILL - Illegal Instruction";
        case SIGBUS:  return "SIGBUS - Bus Error";
        case SIGABRT: return "SIGABRT - Aborted";
        case SIGKILL: return "SIGKILL - Killed";
        case SIGTERM: return "SIGTERM - Terminated";
        case SIGPIPE: return "SIGPIPE - Broken Pipe";
        default:      return strsignal(sig);
    }
}

/* the job's main process has exited on its own or was killed for breaking a limit */
static void finish(Job *job) {
    struct rusage usage;
    int status = collect(job, &usage);

    JobState state = JOB_STATE_FAILED;
    int exit_code = WIFEXITED(status) ? WEXITSTATUS(status) : 0;
    int sig = WIFSIGNALED(status) ? WTERMSIG(status) : 0;
    char why[MAX_DIAGNOSIS_LEN];

    if (job->killed == KILL_TIMEOUT) {
        snprintf(why, sizeof(why), "Wall-clock timeout exceeded (%ds limit)", job->time_limit_sec);
    } else if (job->killed == KILL_MEMORY) {
        snprintf(why, sizeof(why), "Memory limit exceeded (%dMB limit)", job->ram_limit_mb);
    } else if (sig == SIGXCPU) {
        snprintf(why, sizeof(why), "CPU time limit exceeded (%ds limit)", job->time_limit_sec);
    } else if (sig) {
        exit_code = 128 + sig;
        snprintf(why, sizeof(why), "Terminated by signal %d (%s)", sig, signal_description(sig));
    } else if (exit_code == 127) {
        snprintf(why, sizeof(why), "Exited with code 127 (command not found)");
    } else if (exit_code) {
        snprintf(why, sizeof(why), "Exited with code %d", exit_code);
    } else {
        state = JOB_STATE_COMPLETED;
        snprintf(why, sizeof(why), "Exited successfully");
    }

    report_result(job->id, state, exit_code, sig, job->peak_ram_mb, why);
    release(job);
}

static bool has_exited(const Job *job) {
    siginfo_t info = {0};
    /* WNOWAIT leaves the zombie, which keeps the process group id reserved */
    return waitid(P_PID, (id_t)job->sandbox.pid, &info, WEXITED | WNOHANG | WNOWAIT) == 0 &&
           info.si_pid == job->sandbox.pid;
}

static void kill_for(Job *job, KillReason reason) {
    job->killed = reason;
    signal_job(job, SIGKILL);
}

static void enforce_limits(Job *job, uint64_t now) {
    if (job->killed != KILL_NONE) return;

    if (job->migrate_deadline_ms) {
        if (now >= job->migrate_deadline_ms) signal_job(job, SIGKILL);
        return;
    }
    if (job->usage.ram_bytes > (uint64_t)job->ram_limit_mb << 20) {
        log_line(worker_tag, "Job %d memory limit exceeded (%dMB). Sending SIGKILL...",
                 job->id, job->ram_limit_mb);
        kill_for(job, KILL_MEMORY);
    } else if (now - job->start_ms >= (uint64_t)job->time_limit_sec * 1000) {
        log_line(worker_tag, "Job %d wall-clock timeout (%ds). Sending SIGKILL...",
                 job->id, job->time_limit_sec);
        kill_for(job, KILL_TIMEOUT);
    }
}

static void sample_usage(void) {
    pid_t groups[MAX_JOBS];
    Job *sampled[MAX_JOBS];
    Usage usage[MAX_JOBS];
    size_t count = 0;

    for (int i = 0; i < MAX_JOBS; i++) {
        if (!jobs[i].id) continue;
        groups[count] = jobs[i].sandbox.pid;
        sampled[count++] = &jobs[i];
    }
    if (count == 0) return;

    telemetry_sample(groups, usage, count);
    for (size_t i = 0; i < count; i++) {
        if (!usage[i].processes) continue;      /* keep the last figures of an exited job */
        /* forked processes share pages, so look closer before calling a job over its limit */
        if (usage[i].processes > 1 && usage[i].ram_bytes > (uint64_t)sampled[i]->ram_limit_mb << 20) {
            usage[i].ram_bytes = telemetry_proportional_bytes(groups[i], usage[i].ram_bytes);
        }
        sampled[i]->usage = usage[i];
        uint32_t ram_mb = (uint32_t)(usage[i].ram_bytes >> 20);
        if (ram_mb > sampled[i]->peak_ram_mb) sampled[i]->peak_ram_mb = ram_mb;
    }
}

void jobs_tick(void) {
    sample_usage();
    uint64_t now = monotonic_ms();

    for (int i = 0; i < MAX_JOBS; i++) {
        Job *job = &jobs[i];
        if (!job->id) continue;

        enforce_limits(job, now);

        if (has_exited(job)) {
            if (job->migrate_deadline_ms) {
                log_line(worker_tag, "Job %d stopped for migration.", job->id);
                stop_and_report(job);
            } else {
                finish(job);
            }
            continue;
        }
        if (now - job->output_checked_ms >= OUTPUT_INTERVAL_MS) {
            job->output_checked_ms = now;
            send_output(job);
        }
        if (now - job->checkpoint_checked_ms >= CHECKPOINT_INTERVAL_MS) {
            job->checkpoint_checked_ms = now;
            send_checkpoint(job);
        }
    }
}

int jobs_send_heartbeat(void) {
    struct {
        HeartbeatPayload header;
        TelemetryItem items[MAX_JOBS];
    } __attribute__((packed)) beat;
    uint32_t count = 0;

    for (int i = 0; i < MAX_JOBS; i++) {
        const Job *job = &jobs[i];
        if (!job->id) continue;
        beat.items[count++] = (TelemetryItem){
            .job_id = to_be32((uint32_t)job->id),
            .current_ram_mb = to_be32((uint32_t)(job->usage.ram_bytes >> 20)),
            .page_faults = to_be64(job->usage.page_faults),
            .cpu_time_ms = to_be64(job->usage.cpu_ms),
        };
    }
    beat.header.cpu_load = to_be32((uint32_t)telemetry_cpu_load());
    beat.header.job_count = to_be32(count);

    return send_msg(scheduler_fd, MSG_WORKER_HEARTBEAT, STATUS_OK, &beat,
                    (uint32_t)(sizeof(beat.header) + count * sizeof(beat.items[0])));
}
