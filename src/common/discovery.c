#include "discovery.h"
#include "protocol.h"
#include "socket_helper.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

static pthread_t responder_thread;
static int responder_udp_fd = -1;
static atomic_bool responder_running = false;
static int responder_tcp_port = 0;

int discover_scheduler(int discovery_port, const char *fallback_ip, int fallback_port,
                       char *out_ip, int *out_port) {
    /* open UDP socket configured for broadcast transmits */
    int fd = create_udp_broadcast_socket();
    if (fd < 0) {
        if (fallback_ip && fallback_ip[0] != '\0' && fallback_port > 0) {
            snprintf(out_ip, 64, "%s", fallback_ip);
            *out_port = fallback_port;
            return DISCOVERY_FALLBACK;
        }
        return DISCOVERY_ERROR;
    }

    WireHeader req = wire_header(MSG_DISCOVERY_REQ, STATUS_OK, 0);

    /* probe up to DISCOVERY_RETRY_COUNT times, each attempt listening the full 2 seconds */
    for (int attempt = 1; attempt <= DISCOVERY_RETRY_COUNT; attempt++) {
        broadcast_udp_packet(fd, discovery_port, &req, sizeof(req));
        uint64_t deadline = monotonic_ms() + DISCOVERY_TIMEOUT_SEC * 1000ULL;

        for (uint64_t now = monotonic_ms(); now < deadline; now = monotonic_ms()) {
            struct pollfd pfd;
            pfd.fd = fd;
            pfd.events = POLLIN;

            int pret = poll(&pfd, 1, (int)(deadline - now));
            if (pret < 0 && errno == EINTR) {
                /* ctrl+c during discovery: give up so the caller can react */
                close(fd);
                return DISCOVERY_ERROR;
            }
            if (pret <= 0) break;

            struct sockaddr_in from_addr;
            socklen_t from_len = sizeof(from_addr);
            struct {
                WireHeader hdr;
                IdPayload port;
            } __attribute__((packed)) resp;
            ssize_t n = recvfrom(fd, &resp, sizeof(resp), 0, (struct sockaddr *)&from_addr, &from_len);
            if (n != (ssize_t)sizeof(resp) || from_be32(resp.hdr.magic) != PROTO_MAGIC ||
                from_be16(resp.hdr.msg_type) != MSG_DISCOVERY_RESP) {
                continue;
            }

            int port = (int)from_be32(resp.port.id);
            if (port > 0 && port <= 65535 &&
                inet_ntop(AF_INET, &from_addr.sin_addr, out_ip, 64)) {
                *out_port = port;
                close(fd);
                return DISCOVERY_SUCCESS;
            }
        }
    }

    close(fd);

    /* fall back to static CLI IP:port only after all broadcast retries time out */
    if (fallback_ip && fallback_ip[0] != '\0' && fallback_port > 0) {
        snprintf(out_ip, 64, "%s", fallback_ip);
        *out_port = fallback_port;
        return DISCOVERY_FALLBACK;
    }

    return DISCOVERY_ERROR;
}

static void *discovery_responder_loop(void *arg) {
    (void)arg;

    while (responder_running) {
        /* the timeout lets stop_discovery_responder() end the thread */
        struct pollfd pfd = { .fd = responder_udp_fd, .events = POLLIN };
        if (poll(&pfd, 1, 500) <= 0 || !(pfd.revents & POLLIN)) continue;

        WireHeader req;
        struct sockaddr_in from;
        socklen_t from_len = sizeof(from);
        ssize_t n = recvfrom(responder_udp_fd, &req, sizeof(req), 0, (struct sockaddr *)&from, &from_len);
        if (n != (ssize_t)sizeof(req) || from_be32(req.magic) != PROTO_MAGIC ||
            from_be16(req.msg_type) != MSG_DISCOVERY_REQ) {
            continue;
        }

        struct {
            WireHeader hdr;
            IdPayload port;
        } __attribute__((packed)) resp = {
            wire_header(MSG_DISCOVERY_RESP, STATUS_OK, sizeof(IdPayload)),
            { to_be32((uint32_t)responder_tcp_port) }
        };
        sendto(responder_udp_fd, &resp, sizeof(resp), 0, (struct sockaddr *)&from, from_len);
    }

    return NULL;
}

/* bind UDP discovery port and spawn scheduler responder thread */
int start_discovery_responder(int discovery_port, int tcp_port) {
    if (responder_running) {
        return 0;
    }

    responder_udp_fd = create_udp_listener(discovery_port);
    if (responder_udp_fd < 0) {
        return -1;
    }

    responder_tcp_port = tcp_port;
    responder_running = true;
    if (pthread_create(&responder_thread, NULL, discovery_responder_loop, NULL) != 0) {
        responder_running = false;
        close(responder_udp_fd);
        responder_udp_fd = -1;
        return -1;
    }

    return 0;
}

/* signal responder thread to exit, join it, and close UDP socket */
void stop_discovery_responder(void) {
    if (!responder_running) {
        return;
    }
    responder_running = false;
    pthread_join(responder_thread, NULL);
    if (responder_udp_fd >= 0) {
        close(responder_udp_fd);
        responder_udp_fd = -1;
    }
}
