#ifndef DCC_WORKER_H
#define DCC_WORKER_H

/* The worker is single-threaded: one poll loop owns the connection and every job. */

#include <stddef.h>
#include "common.h"
#include "protocol.h"

#define MAX_JOBS 256

extern char worker_tag[32];     /* log prefix, gains the id after registration */

/* sandbox.c */
typedef struct {
    int job_id;
    char *command;              /* split into arguments in place */
    const char *program;        /* cached file to run, or NULL to run the command by name */
    const void *checkpoint;     /* state to resume from, or NULL */
    uint32_t checkpoint_size;
    int ram_mb;
    int time_sec;
} SandboxSpec;

typedef struct {
    pid_t pid;                  /* also the id of the job's process group */
    int work_fd;                /* the job's working directory */
    int log_fd;                 /* read side of its output */
} Sandbox;

int sandbox_init(void);
void sandbox_cleanup(void);
const char *sandbox_root(void);
/* returns 0, or -1 with a reason in error */
int sandbox_start(const SandboxSpec *spec, Sandbox *sandbox, char *error, size_t error_len);
/* the process must already be reaped */
void sandbox_remove(int job_id, Sandbox *sandbox);

/* cache.c: programs stored on disk by SHA-1, least recently used evicted first */
int cache_init(void);
bool cache_valid_hash(const char *hash);
bool cache_lookup(const char *hash, char *path, size_t len);
/* returns how many programs were evicted to make room, or -1 */
int cache_store(const char *hash, const void *data, uint32_t size, char *path, size_t len);
size_t cache_list(char (*hashes)[HASH_LEN], size_t max);

/* telemetry.c */
typedef struct {
    int processes;              /* live processes found in the group */
    uint64_t ram_bytes;
    uint64_t page_faults;
    uint64_t cpu_ms;
} Usage;

/* total the usage of every process in each of the given process groups */
void telemetry_sample(const pid_t *groups, Usage *usage, size_t count);
/* memory of a group with each shared page counted once, or resident if that is unavailable.
 * Slower than telemetry_sample(), which counts a shared page once per process */
uint64_t telemetry_proportional_bytes(pid_t group, uint64_t resident);
int telemetry_cpu_load(void);
/* lower the advertised capacity to what the machine really has */
void telemetry_clamp_to_hardware(int *cores, int *ram_mb);

/* jobs.c */
void jobs_connect(int sock_fd);                     /* where reports go */
void jobs_start(DispatchPayload *dispatch, uint32_t len);
void jobs_cancel(int job_id);
void jobs_migrate(int job_id);
void jobs_tick(void);                               /* limits, output, checkpoints, exits */
void jobs_kill_all(void);                           /* the scheduler is gone */
int jobs_active(void);
int jobs_send_heartbeat(void);

#endif
