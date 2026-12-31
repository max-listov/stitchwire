#ifndef STITCHWIRE_ZSTD_H
#define STITCHWIRE_ZSTD_H

#include <stddef.h>

/// Unpacks `source` into `target` and returns the length, or 0 when the source is damaged or does not
/// fit. It never writes past `capacity`, so a small frame cannot unpack into an unbounded one.
size_t stitchwire_zstd_decode(void *target, size_t capacity, const void *source, size_t length);

/// Worst-case output size for packing `length` bytes, so the caller can size `target` once.
size_t stitchwire_zstd_encode_bound(size_t length);

/// Packs `source` into `target` at zstd level 1 and returns the packed length, or 0 on failure.
/// Never writes past `capacity`.
size_t stitchwire_zstd_encode(void *target, size_t capacity, const void *source, size_t length);

#endif
