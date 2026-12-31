#include "stitchwire_zstd.h"

// Of zstd.c, which has no header of its own.
size_t ZSTD_compress(void *dst, size_t dstCapacity, const void *src, size_t srcSize, int compressionLevel);
size_t ZSTD_compressBound(size_t srcSize);
size_t ZSTD_decompress(void *dst, size_t dstCapacity, const void *src, size_t compressedSize);
unsigned ZSTD_isError(size_t result);

size_t stitchwire_zstd_decode(void *target, size_t capacity, const void *source, size_t length) {
    size_t decoded = ZSTD_decompress(target, capacity, source, length);
    return ZSTD_isError(decoded) ? 0 : decoded;
}

size_t stitchwire_zstd_encode_bound(size_t length) {
    return ZSTD_compressBound(length);
}

size_t stitchwire_zstd_encode(void *target, size_t capacity, const void *source, size_t length) {
    size_t encoded = ZSTD_compress(target, capacity, source, length, 1);
    return ZSTD_isError(encoded) ? 0 : encoded;
}
