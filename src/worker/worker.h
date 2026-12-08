#ifndef DCC_WORKER_H
#define DCC_WORKER_H

#include <stdint.h>
#include <stdbool.h>
#include "common.h"
#include "protocol.h"

typedef struct {
    int id;                     /* assigned by scheduler */
    int cores;                  /* advertised cores after clamping */
    int ram_mb;                 /* advertised RAM in MB after clamping */
    int gpu;                    /* advertised GPUs */
    int discovery_port;
    char fallback_ip[64];
    int fallback_port;
    char sched_ip[64];
    int sched_port;
    int sock_fd;
    bool registered;
    bool draining;              /* set on 'drain' or SIGINT */
    bool drain_acked;           /* scheduler confirmed no further dispatches */
    bool running;
} WorkerContext;

/* clamp advertised cores/RAM to real physical hardware */
void clamp_resources(int *cores, int *ram_mb);
void get_system_limits(int *max_cores, int *max_ram_mb);

int worker_connect_and_register(WorkerContext *ctx);

#endif
