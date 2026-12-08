#include "cache.h"
#include "log.h"
#include "socket_helper.h"
#include "sha1.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <dirent.h>
#include <libgen.h>
#include <time.h>
#include <pwd.h>
#include <arpa/inet.h>

static char s_cache_dir[MAX_PATH_LEN] = "cache";
static bool s_initialized = false;
static unsigned int s_tmp_counter = 0;
static char s_log_tag[32] = "WORKER"; /* gains the worker id after registration */
static uint64_t s_cache_limit_bytes = (uint64_t)DEFAULT_CACHE_SIZE_MB * 1024ULL * 1024ULL;

/* compute SHA-1 hex digest of an in-memory binary buffer */
int worker_cache_sha1_buffer(const void *data, size_t size, char *out_hex) {
    return sha1_buffer(data, size, out_hex);
}

/* compute SHA-1 hex digest by streaming a file on disk */
int worker_cache_sha1_file(const char *filepath, char *out_hex) {
    return sha1_file(filepath, out_hex);
}

/* initialize worker binary cache dir and byte budget */
int worker_cache_init(const char *override_dir) {
    /* pick explicit override dir, else DCC_CACHE_DIR env var, else ./cache */
    if (override_dir && override_dir[0] != '\0') {
        strncpy(s_cache_dir, override_dir, sizeof(s_cache_dir) - 1);
    } else {
        const char *env = getenv("DCC_CACHE_DIR");
        if (env && env[0] != '\0') {
            strncpy(s_cache_dir, env, sizeof(s_cache_dir) - 1);
        } else {
            strncpy(s_cache_dir, "cache", sizeof(s_cache_dir) - 1);
        }
    }
    s_cache_dir[sizeof(s_cache_dir) - 1] = '\0';

    /* create cache directory if it does not exist yet */
    struct stat st;
    if (stat(s_cache_dir, &st) < 0) {
        if (mkdir(s_cache_dir, 0755) < 0 && errno != EEXIST) {
            log_line("WORKER", "Error creating cache directory %s: %s", s_cache_dir, strerror(errno));
            return -1;
        }
    }

    /* allow tests or operators to override default cache size limit via DCC_CACHE_SIZE_MB */
    const char *env_size = getenv("DCC_CACHE_SIZE_MB");
    if (env_size && env_size[0] != '\0') {
        int mb = atoi(env_size);
        if (mb > 0) {
            s_cache_limit_bytes = (uint64_t)mb * 1024ULL * 1024ULL;
        }
    }

    /* only the worker writes here: jobs must never be able to replace cached programs */
    chmod(s_cache_dir, 0755);

    s_initialized = true;
    return 0;
}

/* return active cache directory path, lazy-initializing if needed */
const char *worker_cache_get_dir(void) {
    if (!s_initialized) {
        worker_cache_init(NULL);
    }
    return s_cache_dir;
}

/* build canonical '<cache_dir>/<basename>_<sha1>' path for a binary */
int worker_cache_get_path(const char *binary_name, const char *binary_hash, char *out_path, size_t out_len) {
    if (!binary_name || !out_path || out_len == 0) return -1;

    const char *cdir = worker_cache_get_dir();
    /* strip command arguments and directory prefix to isolate the binary filename */
    char name_copy[MAX_PATH_LEN];
    strncpy(name_copy, binary_name, sizeof(name_copy) - 1);
    name_copy[sizeof(name_copy) - 1] = '\0';
    char *sp = strchr(name_copy, ' ');
    if (sp) *sp = '\0';
    char *bname = basename(name_copy);

    int written = 0;
    if (binary_hash && binary_hash[0] != '\0') {
        written = snprintf(out_path, out_len, "%s/%s_%s", cdir, bname, binary_hash);
    } else {
        written = snprintf(out_path, out_len, "%s/%s", cdir, bname);
    }

    if (written < 0 || (size_t)written >= out_len) {
        return -1;
    }
    return 0;
}

/* write an in-memory binary buffer atomically into the cache (temp file -> fsync -> rename) */
int worker_cache_store(const char *binary_name, const char *binary_hash,
                       const void *data, size_t size,
                       char *out_cached_path, size_t out_len) {
    if (!binary_name || binary_name[0] == '\0') return -1;
    if (!data && size > 0) return -1;

    char target_path[MAX_PATH_LEN];
    if (worker_cache_get_path(binary_name, binary_hash, target_path, sizeof(target_path)) < 0) {
        return -1;
    }

    /* write into hidden temp file first so partial writes never look like valid cache hits */
    const char *cdir = worker_cache_get_dir();
    mkdir(cdir, 0755); /* the folder may have been deleted while we were running */
    char tmp_path[MAX_PATH_LEN * 2];
    snprintf(tmp_path, sizeof(tmp_path), "%s/.tmp_bin_%d_%u_%ld",
             cdir, (int)getpid(), ++s_tmp_counter, (long)time(NULL));

    int fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC, 0755);
    if (fd < 0) {
        log_line("WORKER", "Error opening temp cache file %s: %s", tmp_path, strerror(errno));
        return -1;
    }

    /* flush entire payload buffer, handling EINTR / partial writes */
    const char *ptr = (const char *)data;
    size_t written = 0;
    while (written < size) {
        ssize_t w = write(fd, ptr + written, size - written);
        if (w <= 0) {
            if (w < 0 && errno == EINTR) continue;
            close(fd);
            unlink(tmp_path);
            return -1;
        }
        written += (size_t)w;
    }

    /* sync to disk and atomically swap into final cache key name */
    fsync(fd);
    close(fd);
    chmod(tmp_path, 0755);

    if (rename(tmp_path, target_path) < 0) {
        log_line("WORKER", "Error renaming %s to %s: %s", tmp_path, target_path, strerror(errno));
        unlink(tmp_path);
        return -1;
    }

    chmod(target_path, 0755);

    if (out_cached_path && out_len > 0) {
        strncpy(out_cached_path, target_path, out_len - 1);
        out_cached_path[out_len - 1] = '\0';
    }
    return 0;
}

/* store a binary already saved on local disk atomically into the cache */
int worker_cache_store_from_file(const char *binary_name, const char *binary_hash,
                                 const char *src_file,
                                 char *out_cached_path, size_t out_len) {
    if (!binary_name || !src_file) return -1;

    int in_fd = open(src_file, O_RDONLY);
    if (in_fd < 0) {
        return -1;
    }

    char target_path[MAX_PATH_LEN];
    if (worker_cache_get_path(binary_name, binary_hash, target_path, sizeof(target_path)) < 0) {
        close(in_fd);
        return -1;
    }

    /* copy via hidden temp file so concurrent lookups never see a half-written binary */
    const char *cdir = worker_cache_get_dir();
    char tmp_path[MAX_PATH_LEN * 2];
    snprintf(tmp_path, sizeof(tmp_path), "%s/.tmp_bin_%d_%u_%ld",
             cdir, (int)getpid(), ++s_tmp_counter, (long)time(NULL));

    int out_fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC, 0755);
    if (out_fd < 0) {
        close(in_fd);
        return -1;
    }

    char buf[8192];
    ssize_t n;
    while ((n = read(in_fd, buf, sizeof(buf))) > 0) {
        ssize_t written = 0;
        while (written < n) {
            ssize_t w = write(out_fd, buf + written, n - written);
            if (w <= 0) {
                if (w < 0 && errno == EINTR) continue;
                close(in_fd);
                close(out_fd);
                unlink(tmp_path);
                return -1;
            }
            written += w;
        }
    }

    close(in_fd);
    fsync(out_fd);
    close(out_fd);
    chmod(tmp_path, 0755);

    if (rename(tmp_path, target_path) < 0) {
        unlink(tmp_path);
        return -1;
    }

    chmod(target_path, 0755);

    if (out_cached_path && out_len > 0) {
        strncpy(out_cached_path, target_path, out_len - 1);
        out_cached_path[out_len - 1] = '\0';
    }
    return 0;
}

/* look up a cached executable matching name+hash (or hash-only / bare-name fallback) */
int worker_cache_lookup(const char *binary_name, const char *binary_hash,
                        char *out_path, size_t out_len) {
    if (!binary_name || binary_name[0] == '\0') return -1;

    char path[MAX_PATH_LEN * 2];

    /* 1. exact <basename>_<hash> match */
    if (worker_cache_get_path(binary_name, binary_hash, path, sizeof(path)) == 0) {
        if (access(path, X_OK) == 0) {
            if (out_path && out_len > 0) {
                strncpy(out_path, path, out_len - 1);
                out_path[out_len - 1] = '\0';
            }
            return 0;
        }
    }

    /* 2. fallback: <hash> alone */
    if (binary_hash && binary_hash[0] != '\0') {
        const char *cdir = worker_cache_get_dir();
        snprintf(path, sizeof(path), "%s/%s", cdir, binary_hash);
        if (access(path, X_OK) == 0) {
            if (out_path && out_len > 0) {
                strncpy(out_path, path, out_len - 1);
                out_path[out_len - 1] = '\0';
            }
            return 0;
        }
    }

    /* 3. fallback: bare <basename> when hash omitted */
    if (!binary_hash || binary_hash[0] == '\0') {
        const char *cdir = worker_cache_get_dir();
        char name_copy[MAX_PATH_LEN];
        strncpy(name_copy, binary_name, sizeof(name_copy) - 1);
        name_copy[sizeof(name_copy) - 1] = '\0';
        char *sp = strchr(name_copy, ' ');
        if (sp) *sp = '\0';
        char *bname = basename(name_copy);

        snprintf(path, sizeof(path), "%s/%s", cdir, bname);
        if (access(path, X_OK) == 0) {
            if (out_path && out_len > 0) {
                strncpy(out_path, path, out_len - 1);
                out_path[out_len - 1] = '\0';
            }
            return 0;
        }
    }

    return -1;
}

/* copy cached executable into job's sandbox directory and set permissions */
int worker_cache_copy_to_sandbox(const char *cached_path, const char *target_bin_path) {
    if (!cached_path || !target_bin_path) return -1;

    int in_fd = open(cached_path, O_RDONLY);
    if (in_fd < 0) return -1;

    int out_fd = open(target_bin_path, O_WRONLY | O_CREAT | O_TRUNC, 0755);
    if (out_fd < 0) {
        close(in_fd);
        return -1;
    }

    char buf[8192];
    ssize_t n;
    while ((n = read(in_fd, buf, sizeof(buf))) > 0) {
        ssize_t written = 0;
        while (written < n) {
            ssize_t w = write(out_fd, buf + written, n - written);
            if (w <= 0) {
                if (w < 0 && errno == EINTR) continue;
                close(in_fd);
                close(out_fd);
                return -1;
            }
            written += w;
        }
    }

    close(in_fd);
    fsync(out_fd);
    close(out_fd);
    chmod(target_bin_path, 0755);

    /* chown sandbox copy to nobody so dropped-privilege child can execute it cleanly */
    if (geteuid() == 0) {
        struct passwd *pw = getpwnam("nobody");
        if (pw) {
            if (chown(target_bin_path, pw->pw_uid, pw->pw_gid) < 0) {
                /* continue */
            }
        }
    }

    return 0;
}

/* return active cache byte budget */
uint64_t worker_cache_get_limit_bytes(void) {
    return s_cache_limit_bytes;
}

/* override active cache byte limit in MB */
void worker_cache_set_limit_mb(int mb) {
    if (mb > 0) {
        s_cache_limit_bytes = (uint64_t)mb * 1024ULL * 1024ULL;
    }
}

/* sum sizes of all visible regular files in cache directory */
uint64_t worker_cache_get_total_size(void) {
    const char *cdir = worker_cache_get_dir();
    DIR *d = opendir(cdir);
    if (!d) return 0;

    uint64_t total = 0;
    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (ent->d_name[0] == '.') continue; /* skip ., .., and .tmp_* files */
        char fullpath[MAX_PATH_LEN * 2];
        snprintf(fullpath, sizeof(fullpath), "%s/%s", cdir, ent->d_name);
        struct stat st;
        if (stat(fullpath, &st) == 0 && S_ISREG(st.st_mode)) {
            total += (uint64_t)st.st_size;
        }
    }
    closedir(d);
    return total;
}

/* bump cached entry's mtime/atime with nanosecond UTIME_NOW so LRU eviction knows it was just used */
int worker_cache_mark_used(const char *binary_name, const char *binary_hash) {
    char path[MAX_PATH_LEN * 2];
    if (worker_cache_lookup(binary_name, binary_hash, path, sizeof(path)) != 0) {
        return -1;
    }
    struct timespec times[2];
    times[0].tv_sec = 0;
    times[0].tv_nsec = UTIME_NOW;
    times[1].tv_sec = 0;
    times[1].tv_nsec = UTIME_NOW;
    return utimensat(AT_FDCWD, path, times, 0);
}

typedef struct {
    char filename[MAX_PATH_LEN];
    char fullpath[MAX_PATH_LEN * 2];
    char hash[MAX_HASH_LEN];
    uint64_t size;
    time_t last_used;
    long last_used_nsec;
    bool is_protected;
} CacheFileInfo;

/* evict oldest unused cache files when adding incoming_bytes would exceed cache budget */
int worker_cache_evict_lru(uint64_t incoming_bytes, const char *protected_hash,
                           const char **in_use_hashes, int in_use_count) {
    uint64_t total_size = worker_cache_get_total_size();

    /* a program being replaced by itself adds no new bytes */
    if (protected_hash && protected_hash[0] != '\0') {
        DIR *scan = opendir(worker_cache_get_dir());
        struct dirent *e;
        while (scan && (e = readdir(scan)) != NULL) {
            char *u = strrchr(e->d_name, '_');
            if (e->d_name[0] == '.' || !u || strcmp(u + 1, protected_hash) != 0) continue;
            char existing[MAX_PATH_LEN * 2];
            snprintf(existing, sizeof(existing), "%s/%s", worker_cache_get_dir(), e->d_name);
            struct stat est;
            if (stat(existing, &est) == 0) {
                uint64_t have = (uint64_t)est.st_size;
                incoming_bytes = incoming_bytes > have ? incoming_bytes - have : 0;
            }
        }
        if (scan) closedir(scan);
    }

    if (total_size + incoming_bytes <= s_cache_limit_bytes) {
        return 0; /* already fits inside cache budget */
    }

    const char *cdir = worker_cache_get_dir();
    DIR *d = opendir(cdir);
    if (!d) return -1;

    CacheFileInfo files[MAX_CACHE_ENTRIES];
    int count = 0;

    /* scan cache folder and collect timestamps + sizes for all candidates */
    struct dirent *ent;
    while ((ent = readdir(d)) != NULL && count < MAX_CACHE_ENTRIES) {
        if (ent->d_name[0] == '.') continue; /* skip ., .., and .tmp_* */

        char fullpath[MAX_PATH_LEN * 2];
        snprintf(fullpath, sizeof(fullpath), "%s/%s", cdir, ent->d_name);
        struct stat st;
        if (stat(fullpath, &st) != 0 || !S_ISREG(st.st_mode)) {
            continue;
        }

        CacheFileInfo *info = &files[count];
        snprintf(info->filename, sizeof(info->filename), "%s", ent->d_name);
        snprintf(info->fullpath, sizeof(info->fullpath), "%s", fullpath);
        info->size = (uint64_t)st.st_size;
        info->last_used = st.st_mtime;
#if defined(__APPLE__)
        info->last_used_nsec = st.st_mtimespec.tv_nsec;
#else
        info->last_used_nsec = st.st_mtim.tv_nsec;
#endif
        info->is_protected = false;

        /* extract trailing SHA-1 hash from '<name>_<hash>' filename */
        info->hash[0] = '\0';
        char *underscore = strrchr(ent->d_name, '_');
        if (underscore && strlen(underscore + 1) >= 32) {
            snprintf(info->hash, sizeof(info->hash), "%.*s", MAX_HASH_LEN - 1, underscore + 1);
        } else if (strlen(ent->d_name) >= 32) {
            snprintf(info->hash, sizeof(info->hash), "%.*s", MAX_HASH_LEN - 1, ent->d_name);
        }

        /* protect incoming binary and any binaries used by currently running jobs */
        if (protected_hash && protected_hash[0] != '\0') {
            if (info->hash[0] != '\0' && strcmp(info->hash, protected_hash) == 0) {
                info->is_protected = true;
            }
        }

        if (!info->is_protected && in_use_hashes && in_use_count > 0) {
            for (int i = 0; i < in_use_count; i++) {
                if (in_use_hashes[i] && in_use_hashes[i][0] != '\0' &&
                    info->hash[0] != '\0' && strcmp(info->hash, in_use_hashes[i]) == 0) {
                    info->is_protected = true;
                    break;
                }
            }
        }

        count++;
    }
    closedir(d);

    /* repeatedly delete oldest unprotected file until incoming binary fits */
    int evicted_count = 0;
    while (total_size + incoming_bytes > s_cache_limit_bytes) {
        /* tiebreak equal seconds using nanosecond mtime so fast back-to-back runs evict in exact order */
        int oldest_idx = -1;
        time_t oldest_time = 0;
        long oldest_nsec = 0;

        for (int i = 0; i < count; i++) {
            if (files[i].is_protected || files[i].size == 0) continue;
            if (oldest_idx < 0 || files[i].last_used < oldest_time ||
                (files[i].last_used == oldest_time && files[i].last_used_nsec < oldest_nsec)) {
                oldest_idx = i;
                oldest_time = files[i].last_used;
                oldest_nsec = files[i].last_used_nsec;
            }
        }

        if (oldest_idx < 0) {
            break;
        }

        log_line(s_log_tag, "Cache eviction: evicted %s (hash: %s, size: %lu bytes)",
                 files[oldest_idx].filename, files[oldest_idx].hash, (unsigned long)files[oldest_idx].size);

        unlink(files[oldest_idx].fullpath);
        total_size -= files[oldest_idx].size;
        files[oldest_idx].size = 0; /* mark already evicted */
        evicted_count++;
    }

    return evicted_count;
}

/* build the cache inventory payload (heap), an unreadable folder counts as empty */
char *worker_cache_build_report(int worker_id, size_t *len_out) {
    WorkerCacheEntry entries[MAX_CACHE_ENTRIES];
    int count = 0;

    /* build inventory of every cached binary (name + SHA-1 + size) */
    DIR *d = opendir(worker_cache_get_dir());
    struct dirent *ent;
    while (d && (ent = readdir(d)) != NULL && count < MAX_CACHE_ENTRIES) {
        if (ent->d_name[0] == '.') continue; /* skip ., .., and .tmp_* */

        char fullpath[MAX_PATH_LEN * 2];
        snprintf(fullpath, sizeof(fullpath), "%s/%s", worker_cache_get_dir(), ent->d_name);
        struct stat st;
        if (stat(fullpath, &st) != 0 || !S_ISREG(st.st_mode)) {
            continue;
        }

        WorkerCacheEntry *entry = &entries[count];
        memset(entry, 0, sizeof(*entry));
        entry->file_size = htonl((uint32_t)st.st_size);

        /* parse '<name>_<hash>' filename, or hash file contents if unsuffixed */
        char name_buf[MAX_PATH_LEN];
        snprintf(name_buf, sizeof(name_buf), "%s", ent->d_name);
        char *underscore = strrchr(name_buf, '_');
        if (underscore && strlen(underscore + 1) >= 32) {
            *underscore = '\0';
            snprintf(entry->binary_name, sizeof(entry->binary_name), "%s", name_buf);
            snprintf(entry->binary_hash, sizeof(entry->binary_hash), "%s", underscore + 1);
        } else {
            snprintf(entry->binary_name, sizeof(entry->binary_name), "%s", name_buf);
            worker_cache_sha1_file(fullpath, entry->binary_hash);
        }

        count++;
    }
    if (d) closedir(d);

    /* pack header + entry array */
    size_t total_len = sizeof(WorkerCacheReportPayload) + (size_t)count * sizeof(WorkerCacheEntry);
    char *buf = malloc(total_len);
    if (!buf) return NULL;

    WorkerCacheReportPayload *rp = (WorkerCacheReportPayload *)buf;
    rp->worker_id = htonl(worker_id);
    rp->cached_count = htonl(count);

    if (count > 0) {
        memcpy(buf + sizeof(WorkerCacheReportPayload), entries, (size_t)count * sizeof(WorkerCacheEntry));
    }
    *len_out = total_len;
    return buf;
}

/* send MSG_WORKER_CACHE_REPORT after connecting and after evictions */
int worker_cache_send_report(int sock_fd, int worker_id) {
    if (sock_fd < 0) return -1;
    snprintf(s_log_tag, sizeof(s_log_tag), "WORKER %d", worker_id);

    size_t total_len = 0;
    char *buf = worker_cache_build_report(worker_id, &total_len);
    if (!buf) return -1;

    int res = send_msg(sock_fd, MSG_WORKER_CACHE_REPORT, STATUS_OK, buf, (uint32_t)total_len);
    free(buf);

    if (res == 0) {
        int count = (int)((total_len - sizeof(WorkerCacheReportPayload)) / sizeof(WorkerCacheEntry));
        log_line(s_log_tag, "Reported %d cached binaries to scheduler.", count);
    }
    return res;
}
