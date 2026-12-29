#include "stitchwire_zstd.h"

// Of zstddeclib.c, which has no header of its own.
size_t ZSTD_decompress(void *dst, size_t dstCapacity, const void *src, size_t compressedSize);
unsigned ZSTD_isError(size_t result);

size_t stitchwire_zstd_decode(void *target, size_t capacity, const void *source, size_t length) {
    size_t decoded = ZSTD_decompress(target, capacity, source, length);
    return ZSTD_isError(decoded) ? 0 : decoded;
}
