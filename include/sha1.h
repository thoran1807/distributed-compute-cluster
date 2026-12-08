#ifndef DCC_SHA1_H
#define DCC_SHA1_H

#include <stddef.h>
#include <stdint.h>

#define SHA1_DIGEST_LEN     20
#define SHA1_HEX_STRING_LEN 40

typedef struct {
    uint32_t state[5];
    uint32_t count[2];
    uint8_t buffer[64];
} SHA1Context;

void sha1_init(SHA1Context *ctx);
void sha1_update(SHA1Context *ctx, const uint8_t *data, size_t len);
void sha1_final(SHA1Context *ctx, uint8_t digest[SHA1_DIGEST_LEN]);

/* sha-1 file/buffer helpers */
int sha1_buffer(const void *buf, size_t len, char *out_hex);
int sha1_file(const char *filepath, char *out_hex);

#endif
