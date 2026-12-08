#ifndef DCC_WORKER_CACHE_H
#define DCC_WORKER_CACHE_H

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>
#include "common.h"
#include "protocol.h"

#define MAX_CACHE_ENTRIES 256

/* init cache folder (override > DCC_CACHE_DIR > "cache") and size limit */
int worker_cache_init(const char *override_dir);

const char *worker_cache_get_dir(void);

/* canonical cache path: "<cache_dir>/<basename>_<hash>" */
int worker_cache_get_path(const char *binary_name, const char *binary_hash, char *out_path, size_t out_len);

/* atomic write (.tmp -> rename) and store from buffer or local file */
int worker_cache_store(const char *binary_name, const char *binary_hash,
                       const void *data, size_t size,
                       char *out_cached_path, size_t out_len);

int worker_cache_store_from_file(const char *binary_name, const char *binary_hash,
                                 const char *src_file,
                                 char *out_cached_path, size_t out_len);

/* returns 0 and fills out_path if cached executable exists */
int worker_cache_lookup(const char *binary_name, const char *binary_hash,
                        char *out_path, size_t out_len);

/* copy cached binary into job sandbox directory */
int worker_cache_copy_to_sandbox(const char *cached_path, const char *target_bin_path);

uint64_t worker_cache_get_limit_bytes(void);
void worker_cache_set_limit_mb(int mb);
uint64_t worker_cache_get_total_size(void);

/* update modification time when a job starts from this entry */
int worker_cache_mark_used(const char *binary_name, const char *binary_hash);

/* evict oldest unprotected entries (excludes newly incoming and active-job hashes) */
int worker_cache_evict_lru(uint64_t incoming_bytes, const char *protected_hash,
                           const char **in_use_hashes, int in_use_count);

/* scan cache folder into a report payload (caller frees) */
char *worker_cache_build_report(int worker_id, size_t *len_out);

/* scan cache folder and send inventory to scheduler */
int worker_cache_send_report(int sock_fd, int worker_id);

int worker_cache_sha1_buffer(const void *data, size_t size, char *out_hex);
int worker_cache_sha1_file(const char *filepath, char *out_hex);

#endif
