/*
 * Every accepted socket gets an outbound queue and one writer thread. Callers only enqueue,
 * so a slow or frozen peer can never stall a thread that holds a scheduler lock, and frames
 * from different threads never interleave.
 */
#include "scheduler.h"
#include "socket_helper.h"
#include "log.h"
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define CONN_MAX_FDS          4096
#define CONN_LOG_BACKLOG_MAX  (8u * 1024u * 1024u)   /* drop live log chunks past this */
#define CONN_BACKLOG_MAX      (64u * 1024u * 1024u)  /* disconnect the peer past this */

typedef struct OutFrame {
    struct OutFrame *next;
    char *head;              /* header + payload */
    size_t head_len;
    Program *program;        /* optional program bytes, shared not copied */
} OutFrame;

typedef struct {
    int fd;
    pthread_mutex_t lock;
    pthread_cond_t cond;
    pthread_t writer;
    OutFrame *first;
    OutFrame *last;
    size_t queued_bytes;     /* bytes waiting, shared programs excluded */
    bool closing;
} Conn;

static Conn *g_conns[CONN_MAX_FDS];
static pthread_mutex_t g_conns_lock = PTHREAD_MUTEX_INITIALIZER;

static void frame_free(OutFrame *f) {
    if (!f) return;
    free(f->head);
    scheduler_program_release(f->program);
    free(f);
}

/* writer thread: pop frames in order and push them onto the wire */
static void *conn_writer_fn(void *arg) {
    Conn *c = (Conn *)arg;

    pthread_mutex_lock(&c->lock);
    while (!c->closing) {
        OutFrame *f = c->first;
        if (!f) {
            pthread_cond_wait(&c->cond, &c->lock);
            continue;
        }
        c->first = f->next;
        if (!c->first) c->last = NULL;
        c->queued_bytes -= f->head_len;
        pthread_mutex_unlock(&c->lock);

        /* blocking sends happen here, outside every lock */
        bool ok = send_all(c->fd, f->head, f->head_len) == 0;
        if (ok && f->program) ok = send_all(c->fd, f->program->data, f->program->size) == 0;
        frame_free(f);

        /* a failed write means the peer is gone, wake the reader so it cleans up */
        if (!ok) shutdown(c->fd, SHUT_RDWR);

        pthread_mutex_lock(&c->lock);
        if (!ok) break;
    }
    pthread_mutex_unlock(&c->lock);
    return NULL;
}

int scheduler_conn_open(int fd) {
    if (fd < 0 || fd >= CONN_MAX_FDS) return -1;
    Conn *c = calloc(1, sizeof(*c));
    if (!c) return -1;
    c->fd = fd;
    pthread_mutex_init(&c->lock, NULL);
    pthread_cond_init(&c->cond, NULL);
    if (pthread_create(&c->writer, NULL, conn_writer_fn, c) != 0) {
        pthread_mutex_destroy(&c->lock);
        pthread_cond_destroy(&c->cond);
        free(c);
        return -1;
    }

    pthread_mutex_lock(&g_conns_lock);
    g_conns[fd] = c;
    pthread_mutex_unlock(&g_conns_lock);
    return 0;
}

/* append a built frame to fd's queue, takes ownership of the frame */
static void conn_enqueue(int fd, OutFrame *f, bool droppable) {
    pthread_mutex_lock(&g_conns_lock);
    Conn *c = (fd >= 0 && fd < CONN_MAX_FDS) ? g_conns[fd] : NULL;
    if (!c) {
        pthread_mutex_unlock(&g_conns_lock);
        frame_free(f);
        return;
    }

    pthread_mutex_lock(&c->lock);
    size_t bytes = f->head_len;
    if (droppable && c->queued_bytes + bytes > CONN_LOG_BACKLOG_MAX) {
        /* follower cannot keep up, skip this chunk instead of growing forever */
        frame_free(f);
    } else if (c->queued_bytes + bytes > CONN_BACKLOG_MAX) {
        log_line("SCHEDULER", "Peer on socket %d is not reading, disconnecting it", fd);
        shutdown(fd, SHUT_RDWR);
        frame_free(f);
    } else {
        if (c->last) c->last->next = f;
        else c->first = f;
        c->last = f;
        c->queued_bytes += bytes;
        pthread_cond_signal(&c->cond);
    }
    pthread_mutex_unlock(&c->lock);
    pthread_mutex_unlock(&g_conns_lock);
}

/* build header + payload into one contiguous buffer */
static OutFrame *frame_new(uint16_t type, uint16_t status, const void *payload,
                           uint32_t len, uint32_t extra_len) {
    OutFrame *f = calloc(1, sizeof(*f));
    if (!f) return NULL;
    f->head_len = sizeof(WireHeader) + len;
    f->head = malloc(f->head_len);
    if (!f->head) {
        free(f);
        return NULL;
    }

    WireHeader hdr = wire_header(type, status, len + extra_len);
    memcpy(f->head, &hdr, sizeof(hdr));
    if (len > 0 && payload) memcpy(f->head + sizeof(hdr), payload, len);
    return f;
}

void scheduler_conn_send(int fd, uint16_t type, uint16_t status, const void *payload, uint32_t len) {
    OutFrame *f = frame_new(type, status, payload, len, 0);
    if (f) conn_enqueue(fd, f, false);
}

void scheduler_conn_send_log(int fd, const void *payload, uint32_t len) {
    OutFrame *f = frame_new(MSG_LOGS_DATA, STATUS_OK, payload, len, 0);
    if (f) conn_enqueue(fd, f, true);
}

void scheduler_conn_send_program(int fd, uint16_t type, const void *payload, uint32_t len,
                                 Program *program) {
    OutFrame *f = frame_new(type, STATUS_OK, payload, len, program ? program->size : 0);
    if (!f) {
        scheduler_program_release(program);
        return;
    }
    f->program = program;
    conn_enqueue(fd, f, false);
}

/* unblock both the reader and writer of fd; the owning thread still closes it */
void scheduler_conn_shutdown(int fd) {
    if (fd >= 0) shutdown(fd, SHUT_RDWR);
}

/* owner thread only: stop the writer, free pending frames, close the socket */
void scheduler_conn_close(int fd) {
    pthread_mutex_lock(&g_conns_lock);
    Conn *c = (fd >= 0 && fd < CONN_MAX_FDS) ? g_conns[fd] : NULL;
    if (c) g_conns[fd] = NULL;
    pthread_mutex_unlock(&g_conns_lock);

    if (c) {
        shutdown(fd, SHUT_RDWR);
        pthread_mutex_lock(&c->lock);
        c->closing = true;
        pthread_cond_signal(&c->cond);
        pthread_mutex_unlock(&c->lock);
        pthread_join(c->writer, NULL);

        while (c->first) {
            OutFrame *f = c->first;
            c->first = f->next;
            frame_free(f);
        }
        pthread_mutex_destroy(&c->lock);
        pthread_cond_destroy(&c->cond);
        free(c);
    }
    if (fd >= 0) close(fd);
}

/* scheduler shutdown: kick every live connection so session threads return */
void scheduler_conn_shutdown_all(void) {
    pthread_mutex_lock(&g_conns_lock);
    for (int fd = 0; fd < CONN_MAX_FDS; fd++) {
        if (g_conns[fd]) shutdown(fd, SHUT_RDWR);
    }
    pthread_mutex_unlock(&g_conns_lock);
}
