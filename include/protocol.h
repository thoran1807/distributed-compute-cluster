#ifndef DCC_PROTOCOL_H
#define DCC_PROTOCOL_H

/*
 * Wire protocol. Every message is a 12-byte header followed by payload_len bytes.
 *
 * Integers travel big-endian and are declared as be16 / be32 / be64. These are distinct struct
 * types, so using a field without converting it is a compile error rather than a latent bug.
 * Strings are fixed-size and NUL-terminated by whoever receives them.
 */

#include <arpa/inet.h>
#include <stdint.h>
#include "common.h"

typedef struct { uint16_t raw; } be16;
typedef struct { uint32_t raw; } be32;
typedef struct { uint64_t raw; } be64;

static inline be16 to_be16(uint16_t v) { return (be16){ htons(v) }; }
static inline be32 to_be32(uint32_t v) { return (be32){ htonl(v) }; }
static inline be64 to_be64(uint64_t v) { return (be64){ htobe64(v) }; }
static inline uint16_t from_be16(be16 v) { return ntohs(v.raw); }
static inline uint32_t from_be32(be32 v) { return ntohl(v.raw); }
static inline uint64_t from_be64(be64 v) { return be64toh(v.raw); }

#define PROTO_MAGIC         0x44434331u                 /* "DCC1" */
#define MAX_PROGRAM_BYTES   (128u * 1024u * 1024u)      /* largest program a client may upload */
#define MAX_FRAME_PAYLOAD   (MAX_PROGRAM_BYTES + 2u * MAX_CHECKPOINT_BYTES)
#define MAX_HANDSHAKE_BYTES (64u * 1024u)               /* before a peer has identified itself */
#define MAX_WORKER_BYTES    (2u * MAX_CHECKPOINT_BYTES) /* worker -> scheduler */
#define MAX_CACHE_ENTRIES   1024                        /* hashes in one inventory */

typedef enum {
    STATUS_OK = 0,
    STATUS_ERR_QUEUE_FULL,
    STATUS_ERR_NOT_FOUND,
    STATUS_ERR_INVALID_REQ,
    STATUS_ERR_GENERIC
} StatusCode;

/* the comment after each type names its payload */
typedef enum {
    /* UDP discovery */
    MSG_DISCOVERY_REQ = 100,        /* none */
    MSG_DISCOVERY_RESP,             /* IdPayload: scheduler TCP port */

    /* client <-> scheduler */
    MSG_CLIENT_LOGIN_REQ = 200,     /* LoginPayload */
    MSG_CLIENT_LOGIN_RESP,          /* none */
    MSG_JOB_SUBMIT_REQ,             /* SubmitPayload + program bytes */
    MSG_JOB_SUBMIT_RESP,            /* SubmitRespPayload */
    MSG_JOB_STATUS_REQ,             /* IdPayload */
    MSG_JOB_STATUS_RESP,            /* JobStatusPayload */
    MSG_NODES_REQ,                  /* none */
    MSG_NODES_RESP,                 /* NodeStatusItem[] */
    MSG_LOGS_REQ,                   /* LogsReqPayload */
    MSG_LOGS_DATA,                  /* output bytes */
    MSG_LOGS_EOF,                   /* none */
    MSG_LOGS_UNSUB_REQ,             /* none; sent when the user leaves `logs -f` */
    MSG_LOGS_UNSUB_ACK,             /* none */
    MSG_CANCEL_REQ,                 /* IdPayload */
    MSG_CANCEL_RESP,                /* TextPayload */
    MSG_MIGRATE_REQ,                /* IdPayload */
    MSG_MIGRATE_RESP,               /* TextPayload */
    MSG_CRON_LIST_REQ,              /* none */
    MSG_CRON_LIST_RESP,             /* CronListItem[] */
    MSG_CRON_CANCEL_REQ,            /* IdPayload */
    MSG_CRON_CANCEL_RESP,           /* TextPayload */
    MSG_EVENT_PUSH,                 /* event text */

    /* worker <-> scheduler */
    MSG_WORKER_REGISTER_REQ = 300,  /* RegisterPayload + hash[count][HASH_LEN] */
    MSG_WORKER_REGISTER_RESP,       /* IdPayload: worker id */
    MSG_WORKER_HEARTBEAT,           /* HeartbeatPayload + TelemetryItem[] */
    MSG_WORKER_JOB_DISPATCH,        /* DispatchPayload + checkpoint bytes + program bytes */
    MSG_WORKER_JOB_OUTPUT,          /* IdPayload + output bytes */
    MSG_WORKER_JOB_FINISHED,        /* JobResultPayload */
    MSG_WORKER_JOB_KILL,            /* IdPayload */
    MSG_WORKER_JOB_MIGRATE,         /* IdPayload */
    MSG_WORKER_JOB_STOPPED,         /* StoppedPayload; sent after the final checkpoint */
    MSG_WORKER_CHECKPOINT,          /* CheckpointPayload + checkpoint bytes */
    MSG_WORKER_CACHE_REPORT,        /* hash[][HASH_LEN] */
    MSG_WORKER_CACHE_MISS,          /* CacheMissPayload */
    MSG_WORKER_DRAIN_NOTIFY,        /* none */
    MSG_WORKER_DRAIN_ACK            /* none; no further dispatches will follow */
} MsgType;

typedef struct {
    be32 magic;
    be16 msg_type;
    be16 status;
    be32 payload_len;
} __attribute__((packed)) WireHeader;

/* host-order view of a received header */
typedef struct {
    uint16_t msg_type;
    uint16_t status;
    uint32_t payload_len;
} MsgHeader;

static inline WireHeader wire_header(uint16_t type, uint16_t status, uint32_t payload_len) {
    return (WireHeader){ to_be32(PROTO_MAGIC), to_be16(type), to_be16(status), to_be32(payload_len) };
}

/* a job, worker or template id, or a port */
typedef struct {
    be32 id;
} __attribute__((packed)) IdPayload;

typedef struct {
    char message[128];
} __attribute__((packed)) TextPayload;

typedef struct {
    char username[MAX_USERNAME_LEN];
} __attribute__((packed)) LoginPayload;

typedef struct {
    char command[MAX_PATH_LEN];     /* program followed by its arguments */
    be32 cores;
    be32 ram_mb;
    be32 time_sec;
    be32 prio;                      /* 1 (highest) to 3 */
    be32 gpu;
    be32 group_id;                  /* 0 = none */
    be32 cron_interval_sec;         /* 0 = run once */
    be32 num_dependencies;
    be32 depends_on[MAX_DEPENDENCIES]; /* job id, or -group_id */
    uint8_t preemptible;
    be32 program_size;              /* 0 = the worker runs the command by name */
} __attribute__((packed)) SubmitPayload;

typedef struct {
    be32 id;                        /* job id, or template id for cron submissions */
    uint8_t is_cron;
    uint8_t is_waiting;
    char message[128];
} __attribute__((packed)) SubmitRespPayload;

typedef struct {
    be32 state;                     /* JobState */
    be32 worker_id;                 /* 0 or negative = unassigned */
    be32 ram_limit_mb;
    be32 current_ram_mb;
    be32 peak_ram_mb;
    be32 checkpoint_num;
    be32 checkpoint_size;
    be32 checkpoint_age_sec;
    be64 page_faults;
    be64 cpu_time_ms;
    char user[MAX_USERNAME_LEN];
    char diagnosis[MAX_DIAGNOSIS_LEN];
} __attribute__((packed)) JobStatusPayload;

typedef struct {
    be32 job_id;
    uint8_t follow;
} __attribute__((packed)) LogsReqPayload;

typedef struct {
    be32 id;
    be32 state;                     /* WorkerState */
    be32 cores_free;
    be32 cores_total;
    be32 ram_free_mb;
    be32 ram_total_mb;
    be32 gpu_free;
    be32 gpu_total;
    be32 running_jobs;
} __attribute__((packed)) NodeStatusItem;

typedef struct {
    be32 template_id;
    be32 interval_sec;
    be32 run_count;
    uint8_t active;
    char user[MAX_USERNAME_LEN];
    char command[MAX_PATH_LEN];
} __attribute__((packed)) CronListItem;

typedef struct {
    be32 cores;
    be32 ram_mb;
    be32 gpu;
    be32 cached_count;
} __attribute__((packed)) RegisterPayload;

typedef struct {
    be32 cpu_load;                  /* percent */
    be32 job_count;
} __attribute__((packed)) HeartbeatPayload;

typedef struct {
    be32 job_id;
    be32 current_ram_mb;
    be64 page_faults;
    be64 cpu_time_ms;
} __attribute__((packed)) TelemetryItem;

typedef struct {
    be32 job_id;
    be32 ram_mb;
    be32 time_sec;
    be32 checkpoint_num;
    be32 checkpoint_size;
    be32 program_size;              /* 0 when cached or run by name */
    char hash[HASH_LEN];            /* "" = run the command by name */
    char command[MAX_PATH_LEN];
} __attribute__((packed)) DispatchPayload;

typedef struct {
    be32 job_id;
    be32 state;                     /* JobState */
    be32 exit_code;
    be32 term_signal;
    be32 peak_ram_mb;
    char diagnosis[MAX_DIAGNOSIS_LEN];
} __attribute__((packed)) JobResultPayload;

typedef struct {
    be32 job_id;
    be32 peak_ram_mb;
} __attribute__((packed)) StoppedPayload;

typedef struct {
    be32 job_id;
    be32 checkpoint_num;
} __attribute__((packed)) CheckpointPayload;

typedef struct {
    be32 job_id;
    char hash[HASH_LEN];
} __attribute__((packed)) CacheMissPayload;

#endif
