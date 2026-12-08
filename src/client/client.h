#ifndef DCC_CLIENT_H
#define DCC_CLIENT_H

#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include "common.h"
#include "protocol.h"

extern volatile sig_atomic_t g_got_sigint;
extern volatile sig_atomic_t g_in_follow_mode;

void client_sigint_handler(int sig);
int client_wait_for_response(int sock_fd, uint16_t expected_type, MsgHeader *hdr_out, void **payload_out);

void client_handle_nodes_cmd(int sock_fd);
void client_handle_submit_cmd(int sock_fd, const char *username, const char *cmd_line);
void client_handle_status_cmd(int sock_fd, const char *cmd_line);
void client_handle_logs_cmd(int sock_fd, const char *cmd_line);
void client_handle_cancel_cmd(int sock_fd, const char *username, const char *cmd_line);
void client_handle_migrate_cmd(int sock_fd, const char *username, const char *cmd_line);
void client_handle_crons_cmd(int sock_fd);
void client_handle_cancel_cron_cmd(int sock_fd, const char *username, const char *cmd_line);

/* returns 1 to quit client loop, 0 to stay at prompt */
int client_dispatch_command(int sock_fd, const char *username, const char *line);

#endif
