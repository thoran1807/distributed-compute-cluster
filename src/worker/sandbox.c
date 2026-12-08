/*
 * Per-job isolation.
 *
 *   /tmp/dcc-worker-XXXXXX/        private to this worker process (0711)
 *     job-<id>/                    owned by the worker
 *       output.log                 written by the job through an inherited descriptor
 *       work/                      the job's working directory, owned by the job user
 *         <program>
 *         checkpoint/state
 *
 * When the worker runs as root, jobs run as `nobody`. Everything inside job-<id> is created and
 * filled in before ownership is handed over, so a job can never redirect a root write through a
 * symlink. Later reads from the job's directories refuse to follow links.
 */
#include "worker.h"
#include "socket_helper.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <grp.h>
#include <pwd.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/prctl.h>
#endif

#define MAX_ARGS        64
#define MAX_PROCESSES   64
/* address space allowed above the RAM limit, so that a leaking job's resident memory can pass
 * the limit and be reported, instead of looping on failed allocations */
#define AS_HEADROOM_MB  64

#define DIR_FLAGS (O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)

extern char **environ;

static char base_path[64] = "/tmp/dcc-worker-XXXXXX";
static int base_fd = -1;
static bool drop_privileges;
static uid_t job_uid;
static gid_t job_gid;

int sandbox_init(void) {
    drop_privileges = geteuid() == 0;
    if (drop_privileges) {
        const struct passwd *nobody = getpwnam("nobody");
        if (!nobody) return -1;
        job_uid = nobody->pw_uid;
        job_gid = nobody->pw_gid;
    }

    if (!mkdtemp(base_path)) return -1;
    base_fd = open(base_path, DIR_FLAGS);
    return base_fd >= 0 && fchmod(base_fd, 0711) == 0 ? 0 : -1;
}

const char *sandbox_root(void) {
    return base_path;
}

/* delete name inside parent_fd without ever following a symlink */
static void remove_tree(int parent_fd, const char *name) {
    int fd = openat(parent_fd, name, DIR_FLAGS);
    DIR *dir = fd >= 0 ? fdopendir(fd) : NULL;
    if (!dir) {
        if (fd >= 0) close(fd);
        unlinkat(parent_fd, name, 0);
        return;
    }

    for (struct dirent *entry; (entry = readdir(dir));) {
        if (strcmp(entry->d_name, ".") != 0 && strcmp(entry->d_name, "..") != 0) {
            remove_tree(fd, entry->d_name);
        }
    }
    closedir(dir);
    unlinkat(parent_fd, name, AT_REMOVEDIR);
}

void sandbox_cleanup(void) {
    if (base_fd < 0) return;
    close(base_fd);
    base_fd = -1;
    rmdir(base_path);
}

static int make_directory(int parent_fd, const char *name, mode_t mode) {
    if (mkdirat(parent_fd, name, mode) != 0) return -1;
    int fd = openat(parent_fd, name, DIR_FLAGS);
    if (fd >= 0 && fchmod(fd, mode) != 0) {     /* mkdir is subject to the umask */
        close(fd);
        return -1;
    }
    return fd;
}

static int write_all(int fd, const void *data, size_t size) {
    const char *p = data;
    while (size > 0) {
        ssize_t n = write(fd, p, size);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        p += n;
        size -= (size_t)n;
    }
    return 0;
}

/* create a new file; refuses to reuse or follow anything already there */
static int create_file(int dir_fd, const char *name, mode_t mode) {
    int fd = openat(dir_fd, name, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, mode);
    if (fd >= 0 && fchmod(fd, mode) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

static int install_program(int work_fd, const char *name, const char *source) {
    int in = open(source, O_RDONLY | O_CLOEXEC);
    int out = in >= 0 ? create_file(work_fd, name, 0755) : -1;
    int result = out >= 0 ? 0 : -1;

    char buffer[65536];
    for (ssize_t n; result == 0 && (n = read(in, buffer, sizeof(buffer))) != 0;) {
        if (n < 0 && errno != EINTR) result = -1;
        if (n > 0) result = write_all(out, buffer, (size_t)n);
    }

    if (in >= 0) close(in);
    if (out >= 0) close(out);
    return result;
}

static int install_checkpoint(int work_fd, const void *data, uint32_t size) {
    int dir_fd = make_directory(work_fd, "checkpoint", 0700);
    if (dir_fd < 0) return -1;

    int result = 0;
    if (size > 0) {
        int fd = create_file(dir_fd, "state", 0600);
        if (fd < 0 || write_all(fd, data, size) != 0 ||
            (drop_privileges && fchown(fd, job_uid, job_gid) != 0)) {
            result = -1;
        }
        if (fd >= 0) close(fd);
    }
    if (result == 0 && drop_privileges) result = fchown(dir_fd, job_uid, job_gid);
    close(dir_fd);
    return result;
}

/* sent from the child to the worker when setup fails before exec */
typedef struct {
    int error;
    char step[32];
} SetupError;

static void fail_setup(int error_fd, const char *step) {
    SetupError failure = { .error = errno };
    snprintf(failure.step, sizeof(failure.step), "%s", step);
    write_all(error_fd, &failure, sizeof(failure));
    _exit(127);
}

static void limit(int resource, rlim_t soft, rlim_t hard, int error_fd, const char *what) {
    struct rlimit rl = { soft, hard };
    if (setrlimit(resource, &rl) != 0) fail_setup(error_fd, what);
}

/* runs in the forked child; returns only by exiting or exec'ing */
static void run_child(const SandboxSpec *spec, char **argv, char **envp, int work_fd,
                      int log_fd, int error_fd) {
    if (setpgid(0, 0) != 0) fail_setup(error_fd, "setpgid");

    /* the job must not read the worker's console */
    int null_fd = open("/dev/null", O_RDONLY);
    if (null_fd < 0 || dup2(null_fd, STDIN_FILENO) < 0 || dup2(log_fd, STDOUT_FILENO) < 0 ||
        dup2(log_fd, STDERR_FILENO) < 0) {
        fail_setup(error_fd, "redirect");
    }
    if (null_fd != STDIN_FILENO) close(null_fd);

    if (fchdir(work_fd) != 0) fail_setup(error_fd, "chdir");

    if (drop_privileges) {
        if (setgroups(0, NULL) != 0) fail_setup(error_fd, "setgroups");
        if (setgid(job_gid) != 0) fail_setup(error_fd, "setgid");
        if (setuid(job_uid) != 0) fail_setup(error_fd, "setuid");
        if (setuid(0) == 0) fail_setup(error_fd, "privilege check");
    }

    rlim_t cpu = (rlim_t)spec->time_sec;
    rlim_t memory = ((rlim_t)spec->ram_mb + AS_HEADROOM_MB) << 20;
    limit(RLIMIT_CPU, cpu, cpu + 1, error_fd, "CPU limit");
#if !defined(__APPLE__)     /* macOS does not enforce or accept this limit */
    limit(RLIMIT_AS, memory, memory, error_fd, "memory limit");
#else
    (void)memory;
#endif
    /* the process limit counts per user, so it only means something for the job user */
    if (drop_privileges) limit(RLIMIT_NPROC, MAX_PROCESSES, MAX_PROCESSES, error_fd, "process limit");

    signal(SIGPIPE, SIG_DFL);   /* ignored signals would survive exec */
#if defined(__linux__)
    prctl(PR_SET_PDEATHSIG, SIGKILL);   /* set after setuid, which clears it */
#endif

    environ = envp;
    execvp(argv[0], argv);
    _exit(127);                 /* command not found or not executable */
}

/* the file name part of the command, used for the program's copy in the job directory */
static const char *program_name(const char *path) {
    const char *slash = strrchr(path, '/');
    const char *name = slash ? slash + 1 : path;
    bool reserved = !*name || strcmp(name, ".") == 0 || strcmp(name, "..") == 0 ||
                    strcmp(name, "checkpoint") == 0;
    return reserved ? "program" : name;
}

static int spawn(const SandboxSpec *spec, char **argv, int work_fd, int log_fd,
                 char *error, size_t error_len) {
    /* jobs get a small, predictable environment rather than the worker's own */
    char path_var[4096], home_var[128], tmp_var[128], checkpoint_var[160];
    const char *path = getenv("PATH");
    snprintf(path_var, sizeof(path_var), "PATH=%s", path ? path : "/usr/bin:/bin");
    snprintf(home_var, sizeof(home_var), "HOME=%s/job-%d/work", base_path, spec->job_id);
    snprintf(tmp_var, sizeof(tmp_var), "TMPDIR=%s/job-%d/work", base_path, spec->job_id);
    snprintf(checkpoint_var, sizeof(checkpoint_var), "DCC_CHECKPOINT_DIR=%s/job-%d/work/checkpoint",
             base_path, spec->job_id);
    char *envp[] = { path_var, home_var, tmp_var, checkpoint_var, NULL };

    int pipe_fd[2];
    if (pipe(pipe_fd) != 0) {
        snprintf(error, error_len, "pipe: %s", strerror(errno));
        return -1;
    }
    set_cloexec(pipe_fd[0]);
    set_cloexec(pipe_fd[1]);    /* a successful exec closes it without a word */

    pid_t pid = fork();
    if (pid == 0) run_child(spec, argv, envp, work_fd, log_fd, pipe_fd[1]);
    close(pipe_fd[1]);
    if (pid < 0) {
        close(pipe_fd[0]);
        snprintf(error, error_len, "fork: %s", strerror(errno));
        return -1;
    }
    setpgid(pid, pid);          /* also here, so an immediate kill(-pid) cannot miss */

    SetupError failure;
    ssize_t n;
    do {
        n = read(pipe_fd[0], &failure, sizeof(failure));
    } while (n < 0 && errno == EINTR);
    close(pipe_fd[0]);

    if (n == (ssize_t)sizeof(failure)) {
        waitpid(pid, NULL, 0);
        failure.step[sizeof(failure.step) - 1] = '\0';
        snprintf(error, error_len, "%s: %s", failure.step, strerror(failure.error));
        return -1;
    }
    return pid;
}

int sandbox_start(const SandboxSpec *spec, Sandbox *sandbox, char *error, size_t error_len) {
    char *argv[MAX_ARGS + 1];
    int argc = 0;
    char *save = NULL;
    for (char *t = strtok_r(spec->command, " \t", &save); t && argc < MAX_ARGS;
         t = strtok_r(NULL, " \t", &save)) {
        argv[argc++] = t;
    }
    argv[argc] = NULL;
    if (argc == 0) {
        snprintf(error, error_len, "empty command");
        return -1;
    }

    char dir_name[32], local[MAX_PATH_LEN];
    snprintf(dir_name, sizeof(dir_name), "job-%d", spec->job_id);
    remove_tree(base_fd, dir_name);

    int job_fd = make_directory(base_fd, dir_name, 0755);
    int out_fd = job_fd < 0 ? -1 : create_file(job_fd, "output.log", 0600);
    int log_fd = out_fd < 0 ? -1 : openat(job_fd, "output.log", O_RDONLY | O_CLOEXEC);
    int work_fd = log_fd < 0 ? -1 : make_directory(job_fd, "work", 0700);

    int pid = -1;
    bool ready = work_fd >= 0;
    if (ready && spec->program) {
        const char *name = program_name(argv[0]);
        ready = install_program(work_fd, name, spec->program) == 0;
        snprintf(local, sizeof(local), "./%s", name);
        argv[0] = local;
    }
    ready = ready && install_checkpoint(work_fd, spec->checkpoint, spec->checkpoint_size) == 0;
    ready = ready && (!drop_privileges || fchown(work_fd, job_uid, job_gid) == 0);

    if (!ready) {
        snprintf(error, error_len, "cannot prepare the job directory: %s", strerror(errno));
    } else {
        pid = spawn(spec, argv, work_fd, out_fd, error, error_len);
    }

    if (job_fd >= 0) close(job_fd);
    if (out_fd >= 0) close(out_fd);
    if (pid < 0) {
        if (log_fd >= 0) close(log_fd);
        if (work_fd >= 0) close(work_fd);
        remove_tree(base_fd, dir_name);
        return -1;
    }

    *sandbox = (Sandbox){ .pid = pid, .work_fd = work_fd, .log_fd = log_fd };
    return 0;
}

void sandbox_remove(int job_id, Sandbox *sandbox) {
    char dir_name[32];
    snprintf(dir_name, sizeof(dir_name), "job-%d", job_id);
    close(sandbox->work_fd);
    close(sandbox->log_fd);
    remove_tree(base_fd, dir_name);
}
