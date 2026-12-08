#include "sandbox.h"
#include "common.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <pwd.h>
#include <grp.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/resource.h>
#include <libgen.h>

/* copy executable into job's private sandbox folder with 0755 permissions */
static int copy_binary_file(const char *src, const char *dst) {
    int in_fd = open(src, O_RDONLY);
    if (in_fd < 0) return -1;

    int out_fd = open(dst, O_WRONLY | O_CREAT | O_TRUNC, 0755);
    if (out_fd < 0) {
        close(in_fd);
        return -1;
    }

    /* stream binary bytes in 8KB chunks, retrying short writes */
    char buf[8192];
    ssize_t n;
    while ((n = read(in_fd, buf, sizeof(buf))) > 0) {
        ssize_t written = 0;
        while (written < n) {
            ssize_t w = write(out_fd, buf + written, n - written);
            if (w <= 0) {
                close(in_fd);
                close(out_fd);
                return -1;
            }
            written += w;
        }
    }

    close(in_fd);
    close(out_fd);
    /* force executable bits in case umask stripped them on open */
    chmod(dst, 0755);
    return 0;
}

/* ensure /tmp/dcc_job_<id>/checkpoint exists and is writable by sandboxed nobody user */
int setup_job_checkpoint_dir(int job_id) {
    char job_dir[256];
    snprintf(job_dir, sizeof(job_dir), "/tmp/dcc_job_%d", job_id);
    if (mkdir(job_dir, 0755) < 0 && errno != EEXIST) {
        return -1;
    }

    /* create checkpoint subdir, owned by the job user so only the job can write state */
    char cp_dir[512];
    snprintf(cp_dir, sizeof(cp_dir), "%s/checkpoint", job_dir);
    if (mkdir(cp_dir, 0755) < 0 && errno != EEXIST) {
        return -1;
    }

    /* if running as root, hand ownership of folder and any pre-loaded state file to nobody */
    if (geteuid() == 0) {
        struct passwd *pw = getpwnam("nobody");
        if (pw) {
            if (chown(job_dir, pw->pw_uid, pw->pw_gid) < 0) {
                /* continue */
            }
            if (chown(cp_dir, pw->pw_uid, pw->pw_gid) < 0) {
                /* continue */
            }
            char state_file[1024];
            snprintf(state_file, sizeof(state_file), "%s/state", cp_dir);
            if (access(state_file, F_OK) == 0) {
                if (chown(state_file, pw->pw_uid, pw->pw_gid) < 0) {
                    /* continue */
                }
                chmod(state_file, 0666);
            }
        }
    }
    return 0;
}

/* five-step child sandbox setup run inside forked child right before exec */
int setup_child_sandbox(int job_id, const char *binary_path, bool is_path_command,
                        int time_limit_sec, int ram_mb) {
    /* put child in its own process group so cancel/migrate/watchdog can signal the whole tree */
    setpgid(0, 0);

    char job_dir[256];
    snprintf(job_dir, sizeof(job_dir), "/tmp/dcc_job_%d", job_id);

    /* create dedicated /tmp/dcc_job_<id> working directory */
    if (mkdir(job_dir, 0755) < 0 && errno != EEXIST) {
        return -1;
    }

    /* ensure checkpoint folder is ready and export DCC_CHECKPOINT_DIR */
    setup_job_checkpoint_dir(job_id);
    char cp_dir[512];
    snprintf(cp_dir, sizeof(cp_dir), "%s/checkpoint", job_dir);
    setenv("DCC_CHECKPOINT_DIR", cp_dir, 1);

    /* copy uploaded binary into sandbox folder so child executes locally */
    char target_bin_path[512] = {0};
    char clean_target[512] = {0};
    if (!is_path_command && binary_path && binary_path[0] != '\0') {
        char path_copy[512];
        strncpy(path_copy, binary_path, sizeof(path_copy) - 1);
        path_copy[sizeof(path_copy) - 1] = '\0';
        char *bname = basename(path_copy);

        snprintf(target_bin_path, sizeof(target_bin_path), "%s/%s", job_dir, bname);
        copy_binary_file(binary_path, target_bin_path);

        /* cache stores files as name_<sha1>; also copy plain name so argv[0] / relative refs work */
        char clean_name[256];
        strncpy(clean_name, bname, sizeof(clean_name) - 1);
        clean_name[sizeof(clean_name) - 1] = '\0';
        char *underscore = strrchr(clean_name, '_');
        if (underscore && strlen(underscore + 1) >= 32) {
            *underscore = '\0';
            snprintf(clean_target, sizeof(clean_target), "%s/%s", job_dir, clean_name);
            copy_binary_file(binary_path, clean_target);
        }
    }

    /* lock child working directory inside the sandbox folder */
    if (chdir(job_dir) < 0) {
        return -1;
    }

    /* redirect stdout and stderr (append keeps prior logs intact after migration) */
    int out_fd = open("output.log", O_WRONLY | O_CREAT | O_APPEND | O_NOFOLLOW, 0644);
    if (out_fd < 0) {
        return -1; /* never let job output reach the worker's terminal */
    }
    dup2(out_fd, STDOUT_FILENO);
    dup2(out_fd, STDERR_FILENO);
    close(out_fd);

    /* transfer ownership of job folder, log, and binary copies to nobody while still root */
    bool is_root = (geteuid() == 0);
    struct passwd *pw = NULL;
    if (is_root) {
        pw = getpwnam("nobody");
        if (pw) {
            if (chown(job_dir, pw->pw_uid, pw->pw_gid) < 0) {
                /* continue */
            }
            if (chown("output.log", pw->pw_uid, pw->pw_gid) < 0) {
                /* continue */
            }
            if (target_bin_path[0] != '\0') {
                if (chown(target_bin_path, pw->pw_uid, pw->pw_gid) < 0) {
                    /* continue */
                }
            }
            if (clean_target[0] != '\0') {
                if (chown(clean_target, pw->pw_uid, pw->pw_gid) < 0) {
                    /* continue */
                }
            }
        }
    }

    /* drop privileges to nobody (gid first, then uid, then verify cannot regain root) */
    if (is_root) {
        if (!pw) {
            pw = getpwnam("nobody");
        }
        if (!pw) {
            return -1;
        }

        /* drop root's supplementary groups too, otherwise the job keeps group root */
        if (setgroups(0, NULL) != 0) {
            return -1;
        }
        if (setgid(pw->pw_gid) != 0) {
            return -1;
        }
        if (setuid(pw->pw_uid) != 0) {
            return -1;
        }
        if (setuid(0) == 0) {
            return -1;
        }
    }

    /* cap CPU seconds via RLIMIT_CPU (real wall-clock timer also runs in parent) */
    if (time_limit_sec > 0) {
        struct rlimit rl_cpu;
        rl_cpu.rlim_cur = (rlim_t)time_limit_sec;
        rl_cpu.rlim_max = (rlim_t)time_limit_sec + 1;
        setrlimit(RLIMIT_CPU, &rl_cpu);
    }

    /* cap virtual address space (-ram plus slack, the RSS watchdog enforces -ram) */
    if (ram_mb > 0) {
        struct rlimit rl_as;
        rlim_t ram_bytes = ((rlim_t)ram_mb + AS_HEADROOM_MB) * 1024ULL * 1024ULL;
        rl_as.rlim_cur = ram_bytes;
        rl_as.rlim_max = ram_bytes;
        setrlimit(RLIMIT_AS, &rl_as);
    }

    /* bound child processes with RLIMIT_NPROC to stop fork bombs */
    struct rlimit rl_nproc;
    rl_nproc.rlim_cur = 64;
    rl_nproc.rlim_max = 64;
    setrlimit(RLIMIT_NPROC, &rl_nproc);

    return 0;
}
