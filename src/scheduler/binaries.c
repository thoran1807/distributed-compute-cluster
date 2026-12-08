#include "sched_internal.h"
#include "sha1.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/stat.h>

/*
 * the scheduler reads each program once, at submit time, and keeps the
 * bytes in memory keyed by their SHA-1. the bytes sent later always match the
 * hash, even if the file on disk is rebuilt or deleted while the job waits.
 */

static BinBlob *g_blobs = NULL;
static pthread_mutex_t g_blob_lock = PTHREAD_MUTEX_INITIALIZER;

/* leave room for the dispatch struct and a checkpoint inside one frame */
#define MAX_BINARY_BYTES (MAX_FRAME_PAYLOAD - 2u * MAX_CHECKPOINT_BYTES)

/* true when a bare command name resolves through PATH (like ls or sleep) */
static bool is_in_path(const char *name) {
    const char *path = getenv("PATH");
    while (path && *path) {
        const char *end = strchr(path, ':');
        size_t len = end ? (size_t)(end - path) : strlen(path);

        /* try <dir>/<name> for this PATH entry */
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

/* read a whole regular file into a fresh buffer, NULL if it cannot be read */
static char *read_whole_file(const char *file, uint32_t *size_out) {
    int fd = open(file, O_RDONLY | O_NONBLOCK);
    if (fd < 0) return NULL;

    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size <= 0 ||
        (uint64_t)st.st_size > MAX_BINARY_BYTES) {
        close(fd);
        return NULL;
    }

    uint32_t size = (uint32_t)st.st_size;
    char *data = malloc(size);
    uint32_t got = 0;
    while (data && got < size) {
        ssize_t n = read(fd, data + got, size - got);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        got += (uint32_t)n;
    }
    close(fd);

    if (!data || got != size) {
        free(data);
        return NULL;
    }
    *size_out = size;
    return data;
}

/* load the program named by command's first word; NULL means "run it by path".
 * a relative name is tried in base_dir (the client's folder, same machine), then in the
 * scheduler's own folder (client on another laptop). base_dir is cleared in the second case */
BinBlob *scheduler_blob_load(const char *command, char *base_dir) {
    char file[MAX_PATH_LEN];
    snprintf(file, sizeof(file), "%s", command);
    char *sp = strchr(file, ' ');
    if (sp) *sp = '\0';

    if (file[0] == '\0' || (!strchr(file, '/') && is_in_path(file))) return NULL;

    uint32_t size = 0;
    char *data = NULL;
    if (file[0] != '/' && base_dir && base_dir[0] != '\0') {
        char joined[MAX_PATH_LEN * 2 + 2];
        snprintf(joined, sizeof(joined), "%s/%s", base_dir, file);
        data = read_whole_file(joined, &size);
    }
    if (!data) {
        data = read_whole_file(file, &size);
        if (base_dir) base_dir[0] = '\0';
    }
    if (!data) return NULL;

    char hash[MAX_HASH_LEN] = {0};
    sha1_buffer(data, size, hash);

    /* reuse the stored copy when the same content was seen before */
    pthread_mutex_lock(&g_blob_lock);
    for (BinBlob *b = g_blobs; b; b = b->next) {
        if (strcmp(b->hash, hash) == 0) {
            b->refs++;
            pthread_mutex_unlock(&g_blob_lock);
            free(data);
            return b;
        }
    }

    BinBlob *b = calloc(1, sizeof(*b));
    if (b) {
        snprintf(b->hash, sizeof(b->hash), "%s", hash);
        b->data = data;
        b->size = size;
        b->refs = 1;
        b->next = g_blobs;
        g_blobs = b;
    } else {
        free(data);
    }
    pthread_mutex_unlock(&g_blob_lock);
    return b;
}

/* take another reference on the stored program with this hash */
BinBlob *scheduler_blob_get(const char *hash) {
    if (!hash || hash[0] == '\0') return NULL;
    pthread_mutex_lock(&g_blob_lock);
    BinBlob *b = g_blobs;
    while (b && strcmp(b->hash, hash) != 0) b = b->next;
    if (b) b->refs++;
    pthread_mutex_unlock(&g_blob_lock);
    return b;
}

void scheduler_blob_release(BinBlob *b) {
    if (!b) return;
    pthread_mutex_lock(&g_blob_lock);
    if (b->refs > 0) b->refs--;
    pthread_mutex_unlock(&g_blob_lock);
}

/* free programs that no unfinished job and no queued frame still needs */
void scheduler_blob_collect(SchedulerContext *ctx) {
    pthread_mutex_lock(&ctx->queue_lock);
    pthread_mutex_lock(&g_blob_lock);

    BinBlob **link = &g_blobs;
    while (*link) {
        BinBlob *b = *link;
        bool needed = b->refs > 0;
        for (int i = 0; !needed && i < ctx->queue_count; i++) {
            JobState st = ctx->queue[i].state;
            if ((st == JOB_STATE_WAITING || st == JOB_STATE_QUEUED || st == JOB_STATE_RUNNING) &&
                strcmp(ctx->queue[i].binary_hash, b->hash) == 0) {
                needed = true;
            }
        }
        if (needed) {
            link = &b->next;
        } else {
            *link = b->next;
            free(b->data);
            free(b);
        }
    }

    pthread_mutex_unlock(&g_blob_lock);
    pthread_mutex_unlock(&ctx->queue_lock);
}
