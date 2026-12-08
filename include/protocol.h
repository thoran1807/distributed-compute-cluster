#ifndef DCC_PROTOCOL_H
#define DCC_PROTOCOL_H

#include <stdint.h>
#include "common.h"

#define PROTO_MAGIC 0x44434331  /* ASCII "DCC1" */

/* largest frame either side accepts, so a bogus header cannot exhaust or overflow memory */
#define MAX_FRAME_PAYLOAD (256u * 1024u * 1024u)

/* wire protocol status codes */
typedef enum {
    STATUS_OK = 0,
    STATUS_ERR_QUEUE_FULL = 1,
    STATUS_ERR_NOT_FOUND = 2,
    STATUS_ERR_INVALID_REQ = 3,
    STATUS_ERR_NO_WORKERS = 4,
    STATUS_ERR_AUTH = 5,
    STATUS_ERR_GENERIC = 6
} StatusCode;

/* wire message types */
typedef enum {
    /* UDP discovery */
    MSG_DISCOVERY_REQ = 100,
    MSG_DISCOVERY_RESP,

    /* client <-> scheduler */
    MSG_CLIENT_LOGIN_REQ = 200,
    MSG_CLIENT_LOGIN_RESP,
    MSG_JOB_SUBMIT_REQ,
    MSG_JOB_SUBMIT_RESP,
    MSG_JOB_STATUS_REQ,
    MSG_JOB_STATUS_RESP,
    MSG_NODES_REQ,
    MSG_NODES_RESP,
    MSG_LOGS_REQ,
    MSG_LOGS_DATA,
    MSG_LOGS_EOF,
    MSG_CANCEL_REQ,
    MSG_CANCEL_RESP,
    MSG_MIGRATE_REQ,
    MSG_MIGRATE_RESP,
    MSG_CRON_LIST_REQ,
    MSG_CRON_LIST_RESP,
    MSG_CRON_CANCEL_REQ,
    MSG_CRON_CANCEL_RESP,
    MSG_EVENT_PUSH,
    MSG_LOGS_UNSUB_REQ,         /* ctrl+c out of logs -f */
    MSG_LOGS_UNSUB_ACK,

    /* worker <-> scheduler */
    MSG_WORKER_REGISTER_REQ = 300,
    MSG_WORKER_REGISTER_RESP,
    MSG_WORKER_HEARTBEAT,
    MSG_WORKER_JOB_DISPATCH,
    MSG_WORKER_JOB_OUTPUT,
    MSG_WORKER_JOB_STATUS_UPDATE,
    MSG_WORKER_DRAIN_NOTIFY,
    MSG_WORKER_CACHE_REPORT,
    MSG_WORKER_CACHE_MISS,
    MSG_WORKER_JOB_KILL,
    MSG_WORKER_JOB_MIGRATE_CMD,
    MSG_WORKER_CHECKPOINT_DATA,
    MSG_WORKER_JOB_STOPPED,     /* kill/migrate finished and last checkpoint already sent */
    MSG_WORKER_DRAIN_ACK        /* no more dispatches will follow */
} MsgType;

/* 12-byte wire frame header */
typedef struct {
    uint32_t magic;         /* PROTO_MAGIC */
    uint16_t msg_type;      /* MsgType */
    uint16_t status;        /* StatusCode */
    uint32_t payload_len;   /* payload bytes following header */
} __attribute__((packed)) MsgHeader;

/* discovery */
typedef struct {
    char sender_type[16];   /* "worker" or "client" */
} __attribute__((packed)) DiscoveryReqPayload;

typedef struct {
    char scheduler_ip[64];
    int tcp_port;
} __attribute__((packed)) DiscoveryRespPayload;

/* client login */
typedef struct {
    char username[MAX_USERNAME_LEN];
} __attribute__((packed)) LoginReqPayload;

typedef struct {
    char message[128];
} __attribute__((packed)) LoginRespPayload;

/* worker registration */
typedef struct {
    int cores;
    int ram_mb;
    int gpu;
} __attribute__((packed)) WorkerRegisterReqPayload;

typedef struct {
    int worker_id;
} __attribute__((packed)) WorkerRegisterRespPayload;

/* worker heartbeat + per-job telemetry */
typedef struct {
    int worker_id;
    int cpu_load;               /* 0 - 100% */
    int running_jobs_count;
    /* followed by running_jobs_count * JobTelemetryItem */
} __attribute__((packed)) WorkerHeartbeatPayload;

typedef struct {
    int job_id;
    JobTelemetry telemetry;
} __attribute__((packed)) JobTelemetryItem;

/* job submission */
typedef struct {
    char user[MAX_USERNAME_LEN];
    char binary_path[MAX_PATH_LEN];
    char binary_hash[MAX_HASH_LEN];
    int cores;
    int ram_mb;
    int time_sec;
    int prio;
    int gpu;
    bool is_preemptible;
    int group_id;
    int num_dependencies;
    int depends_on[MAX_DEPENDENCIES];
    int cron_interval_sec;      /* 0 for regular one-shot job */
    char client_cwd[MAX_PATH_LEN]; /* relative binary paths are looked up here first */
} __attribute__((packed)) JobSubmitReqPayload;

typedef struct {
    int job_id;                 /* or template_id when cron */
    bool is_cron;
    bool is_waiting;
    char message[128];
} __attribute__((packed)) JobSubmitRespPayload;

/* job status query */
typedef struct {
    int job_id;
} __attribute__((packed)) JobStatusReqPayload;

typedef struct {
    int job_id;
    int state;                  /* JobState */
    int assigned_worker_id;
    char user[MAX_USERNAME_LEN];
    int cores_req;
    int ram_req_mb;
    int time_limit_sec;
    int prio;
    int effective_prio;
    int gpu_req;
    int attempts;
    uint32_t current_ram_mb;
    uint32_t peak_ram_mb;
    uint64_t page_faults;
    double cpu_time_sec;
    int exit_code;
    char diagnosis[MAX_DIAGNOSIS_LEN];
    int latest_checkpoint_num;
    uint32_t latest_checkpoint_size;
    uint32_t latest_checkpoint_age_sec;
} __attribute__((packed)) JobStatusRespPayload;

/* job dispatch (scheduler -> worker) */
typedef struct {
    int job_id;
    char binary_name[MAX_PATH_LEN];
    char binary_hash[MAX_HASH_LEN];
    bool is_cached;             /* worker already has this SHA-1 */
    bool is_path_command;       /* bare PATH binary, skip file transfer */
    int cores;
    int ram_mb;
    int time_sec;
    bool has_checkpoint;
    uint32_t binary_file_size;  /* binary bytes following struct */
    uint32_t checkpoint_size;   /* checkpoint bytes following binary */
} __attribute__((packed)) JobDispatchPayload;

/* output chunk (worker -> scheduler -> client) */
typedef struct {
    int job_id;
    uint32_t chunk_len;
    /* followed by chunk_len bytes */
} __attribute__((packed)) JobOutputPayload;

/* logs request */
typedef struct {
    int job_id;
    bool follow;
} __attribute__((packed)) JobLogsReqPayload;

/* final job completion / failure report */
typedef struct {
    int job_id;
    JobState state;
    int exit_code;
    int term_signal;
    uint32_t peak_ram_mb;
    char diagnosis[MAX_DIAGNOSIS_LEN];
} __attribute__((packed)) JobStatusUpdatePayload;

/* async event push */
typedef struct {
    int job_id;
    char event_text[256];
} __attribute__((packed)) EventPushPayload;

/* cancel command */
typedef struct {
    int job_id;
    char username[MAX_USERNAME_LEN];
} __attribute__((packed)) JobCancelReqPayload;

typedef struct {
    int job_id;
    char message[128];
} __attribute__((packed)) JobCancelRespPayload;

/* kill victim/cancelled job on worker */
typedef struct {
    int job_id;
} __attribute__((packed)) JobKillPayload;

/* worker confirms a killed or migrated job is gone */
typedef struct {
    int job_id;
    uint32_t peak_ram_mb;
} __attribute__((packed)) JobStoppedPayload;

/* trigger SIGTERM->SIGKILL migration on worker */
typedef struct {
    int job_id;
} __attribute__((packed)) JobMigrateCmdPayload;

/* client migrate command */
typedef struct {
    int job_id;
    char username[MAX_USERNAME_LEN];
} __attribute__((packed)) JobMigrateReqPayload;

typedef struct {
    int job_id;
    int from_worker_id;
    int checkpoint_seq;
    char message[128];
} __attribute__((packed)) JobMigrateRespPayload;

/* worker cache miss notification */
typedef struct {
    int worker_id;
    int job_id;
    char binary_name[MAX_PATH_LEN];
    char binary_hash[MAX_HASH_LEN];
} __attribute__((packed)) WorkerCacheMissPayload;

/* worker cache inventory report */
typedef struct {
    int worker_id;
    int cached_count;
    /* followed by cached_count * WorkerCacheEntry */
} __attribute__((packed)) WorkerCacheReportPayload;

typedef struct {
    char binary_name[MAX_PATH_LEN];
    char binary_hash[MAX_HASH_LEN];
    uint32_t file_size;
} __attribute__((packed)) WorkerCacheEntry;

/* checkpoint transfer */
typedef struct {
    int worker_id;
    int job_id;
    int checkpoint_num;
    uint32_t checkpoint_size;
    /* followed by checkpoint_size bytes */
} __attribute__((packed)) WorkerCheckpointDataPayload;

/* node status row */
typedef struct {
    int id;
    WorkerState state;
    int cores_free;
    int cores_total;
    int ram_free_mb;
    int ram_total_mb;
    int gpu_free;
    int gpu_total;
    int running_jobs;
} __attribute__((packed)) NodeStatusItem;

/* cron list & cancel */
typedef struct {
    char username[MAX_USERNAME_LEN];
} __attribute__((packed)) CronListReqPayload;

typedef struct {
    int template_id;
    int interval_sec;
    int run_count;
    char user[MAX_USERNAME_LEN];
    char binary_path[MAX_PATH_LEN];
    bool active;
} __attribute__((packed)) CronListItem;

typedef struct {
    uint32_t count;
    /* followed by count * CronListItem */
} __attribute__((packed)) CronListRespPayload;

typedef struct {
    int template_id;
    char username[MAX_USERNAME_LEN];
} __attribute__((packed)) CronCancelReqPayload;

typedef struct {
    int template_id;
    char message[128];
} __attribute__((packed)) CronCancelRespPayload;

#endif
