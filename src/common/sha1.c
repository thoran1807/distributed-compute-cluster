#include "sha1.h"
#include <stdio.h>
#include <string.h>
#include <fcntl.h>
#include <unistd.h>

/* RFC 3174 SHA-1 implementation for binary cache hashing */
#define DCC_SHA1_ROTL(bits, word) (((word) << (bits)) | ((word) >> (32 - (bits))))

/* compress a single 64-byte block into the 160-bit SHA-1 state */
static void sha1_transform(uint32_t state[5], const uint8_t *buffer) {
    uint32_t a = state[0], b = state[1], c = state[2], d = state[3], e = state[4];
    uint32_t w[80];

    /* load 16 big-endian 32-bit words, then expand to 80 message schedule words */
    for (int t = 0; t < 16; t++) {
        w[t] = ((uint32_t)buffer[t * 4] << 24) |
               ((uint32_t)buffer[t * 4 + 1] << 16) |
               ((uint32_t)buffer[t * 4 + 2] << 8) |
               ((uint32_t)buffer[t * 4 + 3]);
    }
    for (int t = 16; t < 80; t++) {
        w[t] = DCC_SHA1_ROTL(1, w[t - 3] ^ w[t - 8] ^ w[t - 14] ^ w[t - 16]);
    }

    /* run the four 20-step SHA-1 compression rounds with standard round constants */
    for (int t = 0; t < 20; t++) {
        uint32_t temp = DCC_SHA1_ROTL(5, a) + ((b & c) | ((~b) & d)) + e + w[t] + 0x5A827999;
        e = d; d = c; c = DCC_SHA1_ROTL(30, b); b = a; a = temp;
    }
    for (int t = 20; t < 40; t++) {
        uint32_t temp = DCC_SHA1_ROTL(5, a) + (b ^ c ^ d) + e + w[t] + 0x6ED9EBA1;
        e = d; d = c; c = DCC_SHA1_ROTL(30, b); b = a; a = temp;
    }
    for (int t = 40; t < 60; t++) {
        uint32_t temp = DCC_SHA1_ROTL(5, a) + ((b & c) | (b & d) | (c & d)) + e + w[t] + 0x8F1BBCDC;
        e = d; d = c; c = DCC_SHA1_ROTL(30, b); b = a; a = temp;
    }
    for (int t = 60; t < 80; t++) {
        uint32_t temp = DCC_SHA1_ROTL(5, a) + (b ^ c ^ d) + e + w[t] + 0xCA62C1D6;
        e = d; d = c; c = DCC_SHA1_ROTL(30, b); b = a; a = temp;
    }

    state[0] += a;
    state[1] += b;
    state[2] += c;
    state[3] += d;
    state[4] += e;
}

/* initialize SHA-1 chaining state with standard RFC 3174 seed constants */
void sha1_init(SHA1Context *ctx) {
    ctx->state[0] = 0x67452301;
    ctx->state[1] = 0xEFCDAB89;
    ctx->state[2] = 0x98BADCFE;
    ctx->state[3] = 0x10325476;
    ctx->state[4] = 0xC3D2E1F0;
    ctx->count[0] = ctx->count[1] = 0;
}

/* feed len input bytes into SHA-1, transforming full 64-byte blocks as they complete */
void sha1_update(SHA1Context *ctx, const uint8_t *data, size_t len) {
    size_t i, j;
    j = (ctx->count[0] >> 3) & 63;
    if ((ctx->count[0] += (uint32_t)(len << 3)) < (uint32_t)(len << 3)) {
        ctx->count[1]++;
    }
    ctx->count[1] += (uint32_t)(len >> 29);

    if ((j + len) > 63) {
        memcpy(&ctx->buffer[j], data, (i = 64 - j));
        sha1_transform(ctx->state, ctx->buffer);
        for (; i + 63 < len; i += 64) {
            sha1_transform(ctx->state, &data[i]);
        }
        j = 0;
    } else {
        i = 0;
    }
    memcpy(&ctx->buffer[j], &data[i], len - i);
}

/* append SHA-1 padding (0x80, zero pad, 64-bit bit-length) and output 20-byte digest */
void sha1_final(SHA1Context *ctx, uint8_t digest[20]) {
    uint8_t finalcount[8];
    for (int i = 0; i < 8; i++) {
        finalcount[i] = (uint8_t)((ctx->count[(i >= 4 ? 0 : 1)] >> ((3 - (i & 3)) * 8)) & 255);
    }
    uint8_t c = 0x80;
    sha1_update(ctx, &c, 1);
    while ((ctx->count[0] & 504) != 448) {
        c = 0x00;
        sha1_update(ctx, &c, 1);
    }
    sha1_update(ctx, finalcount, 8);
    for (int i = 0; i < 20; i++) {
        digest[i] = (uint8_t)((ctx->state[i >> 2] >> ((3 - (i & 3)) * 8)) & 255);
    }
}

/* render 20 raw digest bytes into a 40-char lowercase hex string */
static void digest_to_hex(const uint8_t digest[SHA1_DIGEST_LEN], char *out_hex) {
    for (int i = 0; i < SHA1_DIGEST_LEN; i++) {
        snprintf(out_hex + i * 2, 3, "%02x", digest[i]);
    }
    out_hex[SHA1_DIGEST_LEN * 2] = '\0';
}

/* hash an in-memory buffer into a 40-char SHA-1 hex string */
int sha1_buffer(const void *buf, size_t len, char *out_hex) {
    if (!out_hex) return -1;
    SHA1Context ctx;
    sha1_init(&ctx);
    if (buf && len > 0) {
        sha1_update(&ctx, (const uint8_t *)buf, len);
    }
    uint8_t digest[SHA1_DIGEST_LEN];
    sha1_final(&ctx, digest);
    digest_to_hex(digest, out_hex);
    return 0;
}

/* stream a binary file in 4 KB chunks to compute its 40-char SHA-1 hex string */
int sha1_file(const char *filepath, char *out_hex) {
    if (!filepath || !out_hex) return -1;
    int fd = open(filepath, O_RDONLY);
    if (fd < 0) return -1;

    SHA1Context ctx;
    sha1_init(&ctx);

    char buf[4096];
    ssize_t n;
    while ((n = read(fd, buf, sizeof(buf))) > 0) {
        sha1_update(&ctx, (const uint8_t *)buf, (size_t)n);
    }
    close(fd);
    if (n < 0) return -1;

    uint8_t digest[SHA1_DIGEST_LEN];
    sha1_final(&ctx, digest);
    digest_to_hex(digest, out_hex);
    return 0;
}
