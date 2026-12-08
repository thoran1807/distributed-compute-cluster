# Distributed Compute Cluster

[![CI](https://github.com/thoran1807/distributed-compute-cluster/actions/workflows/ci.yml/badge.svg)](https://github.com/thoran1807/distributed-compute-cluster/actions/workflows/ci.yml)

A batch job scheduler written from scratch in C. Submit a program from your machine, and the
cluster picks a worker, ships the binary, runs it under resource limits, streams its output back,
and moves it elsewhere if that worker dies.

No frameworks and no third-party libraries: POSIX sockets, threads, processes and signals.

```mermaid
flowchart LR
    C1[client] -- TCP --> S
    C2[client] -- TCP --> S
    S[scheduler] -- TCP --> W1[worker]
    S -- TCP --> W2[worker]
    W1 --> J1([sandboxed jobs])
    W2 --> J2([sandboxed jobs])
    C1 -. UDP discovery .-> S
    W1 -. UDP discovery .-> S
```

## Features

| Area | What it does |
|---|---|
| **Scheduling** | FIFO or priority queue with aging, per-user fair share, preemption for urgent jobs |
| **Placement** | Matches cores, RAM and GPU count; prefers idle workers and ones that already hold the binary |
| **Fault tolerance** | Heartbeats, automatic retries, resume from checkpoint, live migration, graceful draining |
| **Workflows** | Job dependencies and groups, recurring jobs |
| **Isolation** | Unprivileged user, private directory, CPU, memory, time and process limits |
| **Observability** | Live log following, per-job RAM, CPU time and page faults, crash diagnoses, push notifications |
| **Networking** | Framed binary protocol, zero-configuration discovery, automatic reconnection |

## Quick start

Needs Linux (or WSL2), `gcc` and `make`.

```bash
make
```

Then, in separate terminals:

```bash
./scheduler 8080 PRIORITY
```

```bash
sudo ./worker -cores 4 -ram 2048
```

```bash
./client -user alice
```

Workers and clients find the scheduler by UDP broadcast. Where broadcast is not available, pass the
address: `./client 10.0.0.5 8080`.

## A session

Two workers, one long job that gets migrated while running, and one that crashes:

```text
client> nodes
--- Cluster Status ---
ID     Status     Cores (Free/Total) RAM (Free/Total)   GPU (Free/Total) Jobs
1001   ALIVE      4 / 4              2048 / 2048        1 / 1            0
1002   ALIVE      2 / 2              1024 / 1024        0 / 0            0
----------------------
client> submit ./train count 40 -cores 2 -ram 256 -time 120 -prio 2
[Client] Job submitted.
[Client] Job ID assigned: 1
client> status 1
[Job 1] Status: RUNNING
[Job 1] User: alice
[Job 1] Assigned to: Worker 1001
- Current RAM: 1MB / 256MB Limit
- Page Faults: 80
- CPU Time: 0.0s
- Checkpoint: #10 (3 bytes, 0s ago)
client> migrate 1
[Client] Migrating Job 1 off Worker 1001. It will resume from checkpoint #10.
[Event] Job 1 stopped on Worker 1001 and moved back to QUEUED; it resumes from checkpoint #10.
[Event] Job 1 RUNNING on Worker 1002.
client> submit ./testjob segv -cores 1 -ram 64 -time 10 -prio 1
[Client] Job submitted.
[Client] Job ID assigned: 2
[Event] Job 2 RUNNING on Worker 1001.
[Event] Job 2 FAILED. Reason: Terminated by signal 11 (SIGSEGV - Segmentation Fault).
```

## Reference

### Client commands

| Command | Effect |
|---|---|
| `nodes` | List workers and their free resources |
| `submit <program> [args] <options>` | Run a program on the cluster |
| `status <job_id>` | State, worker, resource usage, checkpoint, diagnosis |
| `logs <job_id> [-f]` | Show output; `-f` follows it live |
| `cancel <job_id>` | Cancel a job |
| `migrate <job_id>` | Move a running job to another worker |
| `crons` / `cancel-cron <id>` | List or stop recurring jobs |

`submit` requires `-cores N -ram MB -time SEC -prio 1-3` (1 is most urgent) and accepts:

| Option | Meaning |
|---|---|
| `-gpu N` | GPUs required |
| `-preemptible` | May be stopped to make room for a priority 1 job |
| `-group ID` | Tag the job as part of a group |
| `-depends-on 1,2,g3` | Start only after these jobs (or whole groups) succeed |
| `-every SEC` | Submit a fresh copy at this interval |

A program that exists as a local file is uploaded with the job. Otherwise the worker looks it up in
its own `PATH`, so `submit sleep 5 ...` works too.

### Program arguments

```text
./scheduler <port> <FIFO|PRIORITY> [-discovery-port <port>]
./worker    [<ip> <port>] -cores <n> -ram <MB> [-gpu <n>] [-discovery-port <port>]
./client    [<ip> <port>] [-user <name>] [-discovery-port <port>]
```

Type `drain` in a worker (or press Ctrl+C) to let its jobs finish and then exit.

| Worker variable | Default | Meaning |
|---|---|---|
| `DCC_CACHE_DIR` | `./cache` | Where received binaries are kept |
| `DCC_CACHE_SIZE_MB` | `512` | Cache size before least recently used binaries are dropped |

Workers that share a working directory need separate cache directories.

## Checkpointing

A job that wants to survive a crash or migration saves its progress to
`$DCC_CHECKPOINT_DIR/state` (up to 1 MiB) and reads it back on startup. Write to a temporary file and
rename it, so a half-written checkpoint is never picked up.

```c
char state[512], tmp[512];
snprintf(state, sizeof(state), "%s/state", getenv("DCC_CHECKPOINT_DIR"));
snprintf(tmp, sizeof(tmp), "%s.tmp", state);

int step = 0;
FILE *f = fopen(state, "r");
if (f) { if (fscanf(f, "%d", &step) != 1) step = 0; fclose(f); }

for (; step < total; step++) {
    do_work(step);
    if ((f = fopen(tmp, "w"))) { fprintf(f, "%d", step + 1); fclose(f); rename(tmp, state); }
}
```

On migration the job receives `SIGTERM` and has two seconds to save.

## Testing

```bash
make test
```

The suite (Python standard library only) starts real schedulers, workers and clients and drives them
as a user would. It also speaks the wire protocol directly to send malformed and hostile messages.

```bash
make clean && make test SANITIZE=address,undefined
```

```bash
make clean && make test SANITIZE=thread
```

Two privilege-dropping tests run only as root (`sudo make test`). CI runs all four variants.

## Design

[docs/DESIGN.md](docs/DESIGN.md) covers the threading model, wire protocol, scheduling policy,
failure handling and sandbox.

## Limitations

This is built for a **trusted network**. Know these before running it anywhere else:

- **No authentication or encryption.** Anyone who can reach the scheduler can run code on the
  workers. User names are labels: any user can cancel or migrate any job.
- **The sandbox is not a container.** It uses an unprivileged user and resource limits, without
  namespaces or cgroups. Jobs are separated from the host account, not from each other, and a process
  that starts its own session escapes cleanup and memory accounting.
- **Without root, jobs run as the worker's own user.**
- **State is in memory.** Restarting the scheduler forgets queued jobs.

## Project layout

```text
include/        wire protocol and shared definitions
src/scheduler/  queue, placement, preemption, failure handling
src/worker/     execution, sandbox, binary cache, telemetry
src/client/     interactive shell
src/common/     sockets, discovery, SHA-1, logging
tests/          end-to-end, resilience, isolation and protocol tests
```

A team project; contributors are credited in the commit history.
