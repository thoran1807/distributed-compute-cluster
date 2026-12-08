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
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

static pthread_t responder_thread;
static int responder_udp_fd = -1;
static volatile bool responder_running = false;
static int responder_tcp_port = 0;
static char responder_advertised_ip[64] = {0};

/* UDP broadcast discovery shared by workers and clients, falling back to static IP:port if given */
int client_discover_scheduler(int discovery_port,
                              const char *fallback_ip,
                              int fallback_port,
                              char *out_ip,
                              int *out_port,
                              const char *sender_type) {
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

    /* build packed MSG_DISCOVERY_REQ datagram */
    struct {
        MsgHeader hdr;
        DiscoveryReqPayload pay;
    } __attribute__((packed)) req_pkt;

    req_pkt.hdr.magic = htonl(PROTO_MAGIC);
    req_pkt.hdr.msg_type = htons(MSG_DISCOVERY_REQ);
    req_pkt.hdr.status = htons(STATUS_OK);
    req_pkt.hdr.payload_len = htonl(sizeof(DiscoveryReqPayload));

    memset(&req_pkt.pay, 0, sizeof(req_pkt.pay));
    strncpy(req_pkt.pay.sender_type, sender_type ? sender_type : "client", sizeof(req_pkt.pay.sender_type) - 1);

    /* probe up to DISCOVERY_RETRY_COUNT times, each attempt listening the full 2 seconds */
    for (int attempt = 1; attempt <= DISCOVERY_RETRY_COUNT; attempt++) {
        broadcast_udp_packet(fd, discovery_port, &req_pkt, sizeof(req_pkt));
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
            char resp_buf[sizeof(MsgHeader) + sizeof(DiscoveryRespPayload) + 64];
            ssize_t n = recvfrom(fd, resp_buf, sizeof(resp_buf), 0, (struct sockaddr *)&from_addr, &from_len);
            if (n < (ssize_t)(sizeof(MsgHeader) + sizeof(DiscoveryRespPayload))) continue;

            MsgHeader *rhdr = (MsgHeader *)resp_buf;
            if (ntohl(rhdr->magic) != PROTO_MAGIC || ntohs(rhdr->msg_type) != MSG_DISCOVERY_RESP) continue;

            DiscoveryRespPayload *rpay = (DiscoveryRespPayload *)(resp_buf + sizeof(MsgHeader));
            int port = ntohl((uint32_t)rpay->tcp_port);

            /* use explicit advertised IP if provided, otherwise extract packet sender IP */
            char ip_str[64] = {0};
            if (rpay->scheduler_ip[0] != '\0' && strcmp(rpay->scheduler_ip, "0.0.0.0") != 0) {
                snprintf(ip_str, sizeof(ip_str), "%.63s", rpay->scheduler_ip);
            } else {
                inet_ntop(AF_INET, &from_addr.sin_addr, ip_str, sizeof(ip_str));
            }

            if (port > 0 && port <= 65535) {
                snprintf(out_ip, 64, "%s", ip_str);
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

/* scheduler background responder thread replying to incoming UDP discovery probes */
static void *discovery_responder_loop(void *arg) {
    (void)arg;
    char buf[sizeof(MsgHeader) + sizeof(DiscoveryReqPayload) + 64];

    while (responder_running) {
        /* poll with 500ms timeout so responder_running=false exits promptly on shutdown */
        struct pollfd pfd;
        pfd.fd = responder_udp_fd;
        pfd.events = POLLIN;

        int ret = poll(&pfd, 1, 500);
        if (ret <= 0 || !(pfd.revents & POLLIN)) {
            continue;
        }

        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        ssize_t n = recvfrom(responder_udp_fd, buf, sizeof(buf), 0, (struct sockaddr *)&client_addr, &client_len);
        if (n < (ssize_t)sizeof(MsgHeader)) {
            continue;
        }

        /* ignore non-protocol noise datagrams */
        MsgHeader *hdr = (MsgHeader *)buf;
        if (ntohl(hdr->magic) != PROTO_MAGIC || ntohs(hdr->msg_type) != MSG_DISCOVERY_REQ) {
            continue;
        }

        /* reply directly to requester with scheduler's TCP port (and advertised IP if configured) */
        struct {
            MsgHeader hdr;
            DiscoveryRespPayload pay;
        } __attribute__((packed)) resp;

        resp.hdr.magic = htonl(PROTO_MAGIC);
        resp.hdr.msg_type = htons(MSG_DISCOVERY_RESP);
        resp.hdr.status = htons(STATUS_OK);
        resp.hdr.payload_len = htonl(sizeof(DiscoveryRespPayload));

        memset(&resp.pay, 0, sizeof(resp.pay));
        if (responder_advertised_ip[0] != '\0') {
            snprintf(resp.pay.scheduler_ip, sizeof(resp.pay.scheduler_ip), "%s", responder_advertised_ip);
        } else {
            resp.pay.scheduler_ip[0] = '\0';
        }
        resp.pay.tcp_port = htonl(responder_tcp_port);

        sendto(responder_udp_fd, &resp, sizeof(resp), 0, (struct sockaddr *)&client_addr, client_len);
    }

    return NULL;
}

/* bind UDP discovery port and spawn scheduler responder thread */
int start_discovery_responder(int discovery_port, int tcp_port, const char *advertised_ip) {
    if (responder_running) {
        return 0;
    }

    responder_udp_fd = create_udp_listener(discovery_port);
    if (responder_udp_fd < 0) {
        return -1;
    }

    responder_tcp_port = tcp_port;
    if (advertised_ip && advertised_ip[0] != '\0') {
        strncpy(responder_advertised_ip, advertised_ip, sizeof(responder_advertised_ip) - 1);
    } else {
        responder_advertised_ip[0] = '\0';
    }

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
