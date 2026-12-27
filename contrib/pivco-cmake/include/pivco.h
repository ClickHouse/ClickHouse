#pragma once

#include <cstdint>

/// C FFI over the `pivco` Rust crate (https://github.com/spiraldb/pivco), used by the `PIVCO` compression codec.
///
/// The functions keep nothing between the calls and can be called from any thread.
extern "C"
{

/// The levels are presets of the encoder. The decoder does not depend on them.
constexpr int32_t PIVCO_MIN_LEVEL = 1;
constexpr int32_t PIVCO_MAX_LEVEL = 3;

/// The largest size of a container for `src_size` bytes at any level.
uint64_t pivco_compress_bound(uint64_t src_size);

/// Writes [src, src + src_size) to `dst` as one container. Returns its size, or 0 on an error:
/// a wrong level, or a container that does not fit in `dst_capacity`.
uint64_t pivco_compress(int32_t level, const uint8_t * src, uint64_t src_size, uint8_t * dst, uint64_t dst_capacity);

/// Decodes the container [src, src + src_size) into exactly `dst_size` bytes at `dst`.
/// Returns false if it is not a valid container of that many bytes; then the content of `dst` is unspecified.
/// Reads and writes only inside the two buffers, whatever the container holds.
bool pivco_decompress(const uint8_t * src, uint64_t src_size, uint8_t * dst, uint64_t dst_size);

}
