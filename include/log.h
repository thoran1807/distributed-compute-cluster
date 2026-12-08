#ifndef DCC_LOG_H
#define DCC_LOG_H

#include <stdarg.h>

/* thread-safe timestamped logger [HH:MM:SS] [TAG] ... */
void log_line(const char *tag, const char *fmt, ...);

#endif
