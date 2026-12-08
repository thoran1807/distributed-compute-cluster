#ifndef DCC_DISCOVERY_H
#define DCC_DISCOVERY_H

#define DISCOVERY_SUCCESS         0
#define DISCOVERY_FALLBACK        1
#define DISCOVERY_ERROR          -1

/* broadcast for the scheduler (3 attempts, 2s each), then use the fallback address if given.
 * out_ip must hold at least 64 bytes */
int discover_scheduler(int discovery_port, const char *fallback_ip, int fallback_port,
                       char *out_ip, int *out_port);

/* scheduler side: answer discovery probes with the TCP port */
int start_discovery_responder(int discovery_port, int tcp_port);
void stop_discovery_responder(void);

#endif
