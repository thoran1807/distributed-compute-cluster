#ifndef DCC_SOCKET_HELPER_H
#define DCC_SOCKET_HELPER_H

#include <stddef.h>
#include <stdint.h>
#include "protocol.h"

/* reliable byte-stream send/recv */
int send_all(int fd, const void *buf, size_t len);
int recv_all(int fd, void *buf, size_t len);

/* framed messages. recv returns 1 on success, 0 on clean EOF, -1 on error or oversize frame.
 * *payload_out is heap memory (NUL-terminated for convenience) or NULL when empty */
int send_msg(int fd, uint16_t msg_type, uint16_t status, const void *payload, uint32_t payload_len);
int recv_msg(int fd, MsgHeader *hdr_out, void **payload_out, uint32_t max_len);
/* same, but calls tick(arg) while a large payload trickles in */
int recv_msg_tick(int fd, MsgHeader *hdr_out, void **payload_out, uint32_t max_len,
                  void (*tick)(void *), void *arg);

/* TCP socket setup */
int create_tcp_listener(int port, int backlog);
int connect_tcp(const char *ip, int port);
int set_socket_timeout(int fd, int timeout_sec);
void set_cloexec(int fd);               /* keep sockets out of job processes */
void enable_tcp_keepalive(int fd);      /* notice a silently vanished peer */

/* UDP discovery helpers */
int create_udp_broadcast_socket(void);
int create_udp_listener(int port);
void broadcast_udp_packet(int fd, int port, const void *pkt, size_t len);

#endif
