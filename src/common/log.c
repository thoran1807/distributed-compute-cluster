#include "log.h"
#include <stdio.h>
#include <stdarg.h>
#include <time.h>
#include <pthread.h>

/* shared mutex keeps concurrent threads from mixing characters onto the same line */
static pthread_mutex_t log_lock = PTHREAD_MUTEX_INITIALIZER;

/* print a thread-safe timestamped '[HH:MM:SS] [TAG] message' line to stdout */
void log_line(const char *tag, const char *fmt, ...) {
    time_t now = time(NULL);
    struct tm tm_info;
#if defined(_WIN32)
    localtime_s(&tm_info, &now);
#else
    localtime_r(&now, &tm_info);
#endif

    char time_str[16];
    strftime(time_str, sizeof(time_str), "%H:%M:%S", &tm_info);

    /* hold log_lock across header, formatted body, newline, and flush */
    pthread_mutex_lock(&log_lock);
    printf("[%s] [%s] ", time_str, tag ? tag : "INFO");
    va_list args;
    va_start(args, fmt);
    vprintf(fmt, args);
    va_end(args);
    printf("\n");
    fflush(stdout);
    pthread_mutex_unlock(&log_lock);
}
