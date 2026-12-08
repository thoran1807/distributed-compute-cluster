#ifndef DCC_CLIENT_H
#define DCC_CLIENT_H

#include <stdbool.h>
#include "protocol.h"

/* send a request and wait for its reply, printing any events that arrive first.
 * returns 0 on success; the caller frees *reply, which may be NULL */
int client_request(int fd, uint16_t type, const void *payload, uint32_t len,
                   uint16_t reply_type, MsgHeader *hdr, void **reply);

/* parse a whole string as an integer in [min, max] */
bool parse_int(const char *text, long min, long max, int *out);

/* returns true when the user asked to quit. the line is modified */
bool client_run_command(int fd, char *line);

void client_cmd_submit(int fd, char *args);
void client_cmd_logs(int fd, char *args);

/* Ctrl+C stops `logs -f` instead of ending the client */
void client_install_sigint_handler(void);

#endif
