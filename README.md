# Distributed Compute Cluster

A C-based compute cluster with a central scheduler, sandboxed workers, and an interactive client.

## Build

Requires `gcc` and `make` on Linux/WSL.

```bash
make
```

This builds `scheduler`, `worker`, and `client`.

To clean build artifacts:

```bash
make clean
```

## Running

Start them in order (each in its own terminal). Workers and clients use UDP broadcast on port `9999` by default to find the scheduler automatically, or you can pass `<scheduler_ip> <scheduler_port>` as fallback.

### 1. Scheduler

```bash
./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
```

Example:

```bash
./scheduler 8080 PRIORITY
```

### 2. Worker

Run with `sudo` so jobs drop privileges to `nobody`:

```bash
sudo ./worker [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]
```

Example:

```bash
sudo ./worker -cores 4 -ram 2048 -gpu 1
```

Notes:
- You can also run `./worker` without `sudo` for local testing (privilege dropping is skipped with a warning).
- If running multiple workers in the same directory on one machine, give each its own cache folder:
  ```bash
  DCC_CACHE_DIR=./cache_w1 sudo -E ./worker -cores 4 -ram 2048
  DCC_CACHE_DIR=./cache_w2 sudo -E ./worker -cores 4 -ram 2048
  ```
- Optional cache size limit (default `512` MB): `DCC_CACHE_SIZE_MB=2`.
- Type `drain` (or press `Ctrl+C`) in the worker terminal to finish active jobs and exit cleanly.

### 3. Client

```bash
./client [<scheduler_ip> <scheduler_port>] [-user <username>] [-discovery-port <port>]
```

Example:

```bash
./client -user lordz
```

## Client Commands

- `nodes` — list workers and their free/total resources
- `submit <binary> -cores <n> -ram <MB> -time <sec> -prio <1-3> [-gpu <n>] [-depends-on <ids|gN>] [-group <id>] [-preemptible] [-every <sec>]`
- `status <job_id>` — show job state, worker, telemetry, checkpoint info, or crash diagnosis
- `logs <job_id> [-f]` — view logs (use `-f` to stream live; `Ctrl+C` returns to prompt)
- `cancel <job_id>` — cancel a queued, waiting, or running job
- `migrate <job_id>` — stop a running job with `SIGTERM` (`SIGKILL` after 2s) and move it to another worker from its latest checkpoint
- `crons` — list active/cancelled recurring cron templates
- `cancel-cron <template_id>` — stop future cron injections
- `exit` / `quit` — exit the client

## Design Choices

Where the specification left implementation details open, we chose the following:

- **Wire protocol:** Custom 12-byte big-endian `MsgHeader` (`0x44434331` magic `"DCC1"`, `msg_type`, `status`, `payload_len`) followed by packed structs over plain TCP sockets (and UDP for discovery), with host-order fallback guards. Frames above 256 MB are rejected. Group dependencies (`g<id>`) are encoded as negative integers inside `depends_on[]` and expanded at submit time.
- **Duplicate client usernames:** Client sessions are keyed by socket descriptor (`sock_fd`) instead of username. Multiple clients logged in with the same name stay connected independently, jobs store the submitter's username, and job `[Event]` notices are pushed to all active sessions sharing that username. Worker state warnings go only to users with a job running on that worker.
- **Client event loop & reconnect:** The client multiplexes `stdin` and the scheduler socket using `poll()` (no separate reader thread), prints incoming `[Event]` frames even while waiting on RPC replies, accepts both `logs <id> -f` and `logs -f <id>`, and automatically runs discovery + silent re-login if the scheduler connection drops. TCP keepalive notices a peer that vanished without closing.
- **Binary paths:** The client sends the path as typed, plus its own folder. The scheduler reads a relative path from the client's folder if it exists there (same machine), otherwise from its own folder (client on another laptop: keep the programs next to the scheduler). Bare names found in `PATH` run by name.
- **Scheduler concurrency:** Thread-per-connection (`pthread` per accepted peer) plus a scheduling engine thread, synchronized by `workers_lock`, `clients_lock`, `queue_lock` and `logs_lock` (taken in that order: workers, queue, then logs or clients). Every connection has its own send queue and writer thread, so no thread ever blocks on the network while holding a lock and `status` / `nodes` never wait behind a dispatch.
- **Queue capacity:** The 1024 limit counts jobs still waiting to start (`QUEUED` + `WAITING`). Finished jobs stay queryable, and jobs the scheduler requeues itself are never rejected.
- **Ordering:** PRIORITY sorts by effective priority, then job ID (submission order). Aging restarts when a job goes back to the queue.
- **Preemption:** Only `-prio 1` jobs (including aged ones) preempt, and only preemptible jobs of strictly lower priority, so two jobs can never evict each other in a loop. The fewest jobs that make room are killed. A victim is not restarted until its old copy is confirmed dead and its last checkpoint has arrived.
- **Migration:** The job stays `RUNNING` until the old worker has stopped it (`SIGTERM`, then `SIGKILL` after 2 s) and delivered the final checkpoint. Only then is it requeued, avoiding that worker if another qualifies.
- **Heartbeats & disconnects:** Workers send `MSG_WORKER_HEARTBEAT` every 2 s (also while a large binary is still arriving). The scheduler marks `SUSPECTED` after one missed beat and `DEAD` after three. A dropped TCP connection passes through both states at once. Draining workers that disconnect with no jobs left are not treated as failures.
- **CPU load & tiebreaking:** Host CPU load uses the 1-minute `getloadavg()` divided by online cores (`0-100%`). Ties after idle status, cache match, CPU load and running jobs break by lowest worker ID.
- **Worker sandbox:** All jobs share the unprivileged `nobody` user (supplementary groups dropped) with `RLIMIT_NPROC = 64`. `RLIMIT_AS` is `-ram` plus 64 MB of slack, and a watchdog kills a job whose resident memory passes `-ram`, so a leaking job is reported as `Memory limit exceeded` instead of looping on failed allocations. Each job gets a freshly created `/tmp/dcc_job_<id>`, and the worker never follows symlinks when reading output or checkpoints back. Static limits: `256` workers, `256` clients, `256` cron templates, `64` explicit dependencies per submit, `64` jobs per worker.
- **Executable hashing & LRU:** The scheduler reads each program once at submit time and keeps it in memory under its `SHA-1`, so a rebuild while a job waits does not change what that job runs. Workers store `<basename>_<sha1>` files and send their inventory with registration. Binaries travel inside `MSG_WORKER_JOB_DISPATCH` on misses. LRU eviction uses nanosecond file modification times.
- **Checkpoints:** The worker checks the state file about every 200 ms and numbers snapshots 1, 2, 3, ... per job, continuing across restarts. The content is opaque to the platform (up to 1 MB).
