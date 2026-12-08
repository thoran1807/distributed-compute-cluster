CC ?= gcc
CFLAGS ?= -Wall -Wextra -pthread -Iinclude -Isrc/scheduler -Isrc/worker -Isrc/client -O2 -g
LDFLAGS ?= -pthread

COMMON_SRCS = src/common/socket_helper.c src/common/log.c src/common/discovery.c src/common/sha1.c
COMMON_OBJS = $(COMMON_SRCS:.c=.o)

CLIENT_SRCS = src/client/main.c src/client/submit.c src/client/commands.c src/client/events.c
CLIENT_OBJS = $(CLIENT_SRCS:.c=.o)

SCHED_CORE_SRCS = src/scheduler/lifecycle.c src/scheduler/workers.c src/scheduler/clients.c \
                  src/scheduler/logs.c src/scheduler/cache_index.c src/scheduler/checkpoints.c \
                  src/scheduler/dependencies.c src/scheduler/preemption.c src/scheduler/cron.c \
                  src/scheduler/queue.c src/scheduler/job_control.c src/scheduler/schedule.c \
                  src/scheduler/worker_session.c src/scheduler/client_session.c src/scheduler/server.c \
                  src/scheduler/conn.c src/scheduler/binaries.c
SCHED_CORE_OBJS = $(SCHED_CORE_SRCS:.c=.o)
SCHEDULER_SRCS = src/scheduler/main.c $(SCHED_CORE_SRCS)
SCHEDULER_OBJS = $(SCHEDULER_SRCS:.c=.o)

WORKER_SRCS = src/worker/main.c src/worker/clamping.c src/worker/sandbox.c src/worker/job_runner.c src/worker/job_output.c src/worker/checkpoint.c src/worker/telemetry.c src/worker/cache.c
WORKER_OBJS = $(WORKER_SRCS:.c=.o)

ALL_TARGETS = scheduler worker client

.PHONY: all clean

all: $(ALL_TARGETS)

# rebuild everything when a header changes, struct layouts are shared between files
$(COMMON_OBJS) $(WORKER_OBJS) $(SCHEDULER_OBJS) $(CLIENT_OBJS): $(wildcard include/*.h src/*/*.h)

src/common/%.o: src/common/%.c
	$(CC) $(CFLAGS) -c $< -o $@

src/worker/%.o: src/worker/%.c
	$(CC) $(CFLAGS) -c $< -o $@

src/scheduler/%.o: src/scheduler/%.c
	$(CC) $(CFLAGS) -c $< -o $@

src/client/%.o: src/client/%.c
	$(CC) $(CFLAGS) -c $< -o $@

scheduler: $(SCHEDULER_OBJS) $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

worker: $(WORKER_OBJS) $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

client: $(CLIENT_OBJS) $(COMMON_OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LDFLAGS)

clean:
	rm -f $(COMMON_OBJS) $(WORKER_OBJS) $(SCHEDULER_OBJS) $(ALL_TARGETS) $(CLIENT_OBJS) *.exe
