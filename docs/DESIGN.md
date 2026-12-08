# Design

## Processes and threads

**Scheduler** (multi-threaded). One listener thread accepts connections. Each connection has a reader
thread and a writer thread with its own outbound queue. One engine thread checks heartbeats, fires
recurring jobs and places queued work; it sleeps in `poll()` and is woken through a self-pipe, with a
500 ms fallback tick.

The writer threads exist so that no thread ever blocks on the network while holding a lock. A peer
that stops reading only fills its own queue: live log chunks are dropped past 8 MiB, and the peer is
disconnected past 64 MiB. Shared state is guarded by three mutexes, always taken in the order
`workers` → `queue` → `clients`.

**Worker** (single-threaded). One `poll()` loop owns the scheduler connection and every job. There is
nothing to lock, and `fork()` is safe.

**Client.** An interactive shell that also prints events pushed by the scheduler.

## Wire protocol

TCP, with every message framed by a 12-byte header:

| Field | Size | Contents |
|---|---|---|
| magic | 4 | `DCC1` |
| type | 2 | message type |
| status | 2 | result code |
| length | 4 | payload bytes that follow |

Payloads are packed structs defined in [`include/protocol.h`](../include/protocol.h). Integers are
big-endian and declared as `be16`, `be32` and `be64`, which are distinct struct types: forgetting to
convert one is a compile error rather than a bug that only shows between unlike machines.

Receivers trust nothing. Lengths are bounded before allocation (64 KiB until a peer has identified
itself, with a 5 s deadline), counts are checked against the bytes actually received, strings are
terminated by the reader, and a worker's report about a job it is not running is ignored.

Discovery is a UDP broadcast answered with the scheduler's TCP port.

## Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> WAITING: has dependencies
    [*] --> QUEUED
    WAITING --> QUEUED: parents succeeded
    WAITING --> CANCELLED: a parent failed
    QUEUED --> RUNNING: placed
    RUNNING --> QUEUED: worker lost, migrated, preempted
    RUNNING --> COMPLETED
    RUNNING --> FAILED
    RUNNING --> CANCELLED
    QUEUED --> CANCELLED
    RUNNING --> FAILED_PERMANENT: third lost attempt
```

## Scheduling

**Order.** `FIFO` runs strictly in submission order, so a job that does not fit blocks those behind
it. `PRIORITY` orders by priority and then age, skips jobs that do not fit, and raises a waiting job
by one level every 10 s so low priority work cannot starve.

**Fair share.** A user holding more than half of the cluster's cores waits while another user who
holds less has work queued.

**Placement.** Among workers with enough free cores, RAM and GPUs: idle first, then one that already
has the binary, then lower CPU load, then fewer jobs.

**Preemption.** When a priority 1 job fits nowhere, the scheduler may stop preemptible jobs of
strictly lower priority. It picks the worker needing the fewest victims, and on it the smallest set
that makes room. Strictness prevents two jobs from evicting each other forever. A victim is not
restarted until the worker confirms the old copy is dead.

## Failure handling

Workers send a heartbeat every 2 s, including while receiving a large binary. One missed beat marks a
worker `SUSPECTED` and stops new placements; three mark it `DEAD`. A dropped connection is treated as
death at once. Its jobs are queued again with their latest checkpoint, and fail permanently after
three lost attempts. Migration and preemption cost no attempt.

A worker that loses the scheduler kills its jobs before reconnecting, because the new session may
reuse job ids. Clients reconnect and log in again by themselves.

## Programs and caching

The client uploads the program with the submission, so the scheduler never opens a path chosen by a
user, and what runs is exactly what was on disk at submit time. The scheduler keeps programs in
memory keyed by SHA-1 for as long as a job or recurring template needs them.

Workers cache programs on disk under the same hash, verify it on arrival, and evict the least
recently used. The scheduler tracks each cache to avoid resending; if it is wrong, the worker reports
a miss and the job is queued again at no cost. SHA-1 identifies content here and is not a security
boundary.

## Sandbox

```text
/tmp/dcc-worker-XXXXXX/    private to one worker process
  job-<id>/                owned by the worker
    output.log             written by the job through an inherited descriptor
    work/                  working directory, owned by the job user
      <program>
      checkpoint/state
```

A root worker runs jobs as `nobody`. The threat in that arrangement is a job tricking the privileged
worker, so:

- the program and checkpoint are written **before** the directory is handed to the job user;
- output goes to a file the job cannot rename or replace;
- checkpoints are opened without following symlinks, must be regular files with a single link, and
  are opened non-blocking so a FIFO cannot hang the worker;
- cleanup walks the tree with `openat`/`unlinkat` and never follows links;
- jobs receive a fresh environment, not the worker's;
- if any setup step fails, the child reports it over a close-on-exec pipe and the job never runs.

Each job is its own process group with limits on CPU time and address space, plus a process count
limit under a root worker (the kernel counts it per user). The worker
also enforces wall-clock time and totals resident memory across the whole group, so forking does not
escape the memory limit; pages shared between those processes are counted once. When the main process exits, the rest of the group is killed.

See [Limitations](../README.md#limitations) for what this does not protect against.
