/*
 * Program cache. Files are named by the SHA-1 of their content, which the worker checks on
 * arrival. Jobs run a private copy, so any entry can be evicted at any time.
 */
#include "worker.h"
#include "log.h"
#include "sha1.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#if defined(__APPLE__)
#define st_mtim st_mtimespec
#endif

static const char *cache_dir = "cache";
static uint64_t limit_bytes = (uint64_t)DEFAULT_CACHE_SIZE_MB << 20;

int cache_init(void) {
    const char *dir = getenv("DCC_CACHE_DIR");
    if (dir && *dir) cache_dir = dir;

    const char *size = getenv("DCC_CACHE_SIZE_MB");
    if (size && atoi(size) > 0) limit_bytes = (uint64_t)atoi(size) << 20;

    return mkdir(cache_dir, 0755) == 0 || errno == EEXIST ? 0 : -1;
}

/* also guards the file system: a hash becomes part of a path */
bool cache_valid_hash(const char *hash) {
    return strlen(hash) == HASH_LEN - 1 && strspn(hash, "0123456789abcdef") == HASH_LEN - 1;
}

static void entry_path(const char *name, char *path, size_t len) {
    snprintf(path, len, "%s/%s", cache_dir, name);
}

bool cache_lookup(const char *hash, char *path, size_t len) {
    entry_path(hash, path, len);
    /* the modification time records the last use, for eviction */
    return utimensat(AT_FDCWD, path, NULL, 0) == 0;
}

typedef struct {
    char hash[HASH_LEN];
    uint64_t size;
    struct timespec used;
} Entry;

/* every cached program, as a heap array */
static size_t scan(Entry **out) {
    Entry *entries = NULL;
    size_t count = 0, capacity = 0;
    DIR *dir = opendir(cache_dir);

    for (struct dirent *item; dir && (item = readdir(dir));) {
        char path[MAX_PATH_LEN * 2];
        struct stat st;
        entry_path(item->d_name, path, sizeof(path));
        if (!cache_valid_hash(item->d_name) || stat(path, &st) != 0) continue;

        if (count == capacity) {
            capacity = capacity ? capacity * 2 : 64;
            Entry *grown = realloc(entries, capacity * sizeof(*entries));
            if (!grown) break;
            entries = grown;
        }
        snprintf(entries[count].hash, HASH_LEN, "%s", item->d_name);
        entries[count].size = (uint64_t)st.st_size;
        entries[count].used = st.st_mtim;
        count++;
    }

    if (dir) closedir(dir);
    *out = entries;
    return count;
}

static int least_recent_first(const void *a, const void *b) {
    const struct timespec *x = &((const Entry *)a)->used, *y = &((const Entry *)b)->used;
    if (x->tv_sec != y->tv_sec) return x->tv_sec < y->tv_sec ? -1 : 1;
    return x->tv_nsec < y->tv_nsec ? -1 : x->tv_nsec > y->tv_nsec;
}

static int make_room(uint64_t incoming) {
    Entry *entries;
    size_t count = scan(&entries);
    uint64_t total = 0;
    for (size_t i = 0; i < count; i++) total += entries[i].size;

    int evicted = 0;
    if (count > 1) qsort(entries, count, sizeof(*entries), least_recent_first);
    for (size_t i = 0; i < count && total + incoming > limit_bytes; i++) {
        char path[MAX_PATH_LEN * 2];
        entry_path(entries[i].hash, path, sizeof(path));
        if (unlink(path) != 0) continue;
        total -= entries[i].size;
        evicted++;
        log_line(worker_tag, "Cache eviction: evicted %s (%llu bytes)",
                 entries[i].hash, (unsigned long long)entries[i].size);
    }

    free(entries);
    return evicted;
}

int cache_store(const char *hash, const void *data, uint32_t size, char *path, size_t len) {
    char actual[HASH_LEN];
    sha1_buffer(data, size, actual);
    if (strcmp(actual, hash) != 0) return -1;

    mkdir(cache_dir, 0755);     /* it may have been deleted while we were running */
    int evicted = make_room(size);

    /* write aside and rename, so a partial file is never mistaken for a program */
    char temporary[MAX_PATH_LEN * 2];
    snprintf(temporary, sizeof(temporary), "%s/.incoming-%ld", cache_dir, (long)getpid());
    FILE *file = fopen(temporary, "wb");
    bool ok = file && fwrite(data, 1, size, file) == size;
    if (file) ok = fclose(file) == 0 && ok;

    entry_path(hash, path, len);
    if (!ok || chmod(temporary, 0755) != 0 || rename(temporary, path) != 0) {
        unlink(temporary);
        return -1;
    }
    return evicted;
}

size_t cache_list(char (*hashes)[HASH_LEN], size_t max) {
    Entry *entries;
    size_t count = scan(&entries);
    if (count > max) count = max;
    for (size_t i = 0; i < count; i++) memcpy(hashes[i], entries[i].hash, HASH_LEN);
    free(entries);
    return count;
}
