#pragma once

#include <cstddef>

namespace LZ4
{

/** A compressor for the LZ4 block format.
  *
  * The blocks are read by any decoder of LZ4: every sequence follows the specification, including the rules for
  * the end of a block (the last match starts at least 12 bytes before the end, the last 5 bytes are literals).
  * The bytes are not the ones that the lz4 library makes for the same data.
  */

/// How many bytes `compress` may write after the end of the block that it makes.
inline constexpr size_t COMPRESS_OUTPUT_MARGIN = 32;

/// The size of the destination buffer that `compress` needs for `size` bytes of data.
/// The block itself takes at most `size + size / 255 + 16` bytes, as with the lz4 library.
inline constexpr size_t compressBound(size_t size)
{
    return size + size / 255 + 16 + COMPRESS_OUTPUT_MARGIN;
}

/// Compresses `size` bytes at `source` into `dest`, which must have `compressBound(size)` bytes.
/// Does not read anything outside of `[source, source + size)`.
/// Returns the size of the block (at least 1).
size_t compress(const char * source, size_t size, char * dest);

}
