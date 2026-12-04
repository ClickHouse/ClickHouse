#pragma once

#include <base/types.h>

/** MinLZ blocks (https://github.com/minio/minlz, SPEC.md, "Block format"): a byte-oriented LZ77 format
  * in the family of Snappy and LZ4, made for fast compression.
  *
  * This is an implementation of the block format of version 1.0 of the specification. The blocks with
  * entropy coding that version 1.1 added ("SIMD blocks"), the stream format and the fallback to Snappy
  * are not implemented: the decoder rejects such data.
  *
  * A block is at most 8 MiB of data. It has no checksum: the caller is expected to have one.
  */
namespace DB::MinLZ
{

/// The largest amount of data in one block.
constexpr size_t MAX_BLOCK_SIZE = 8 << 20;

/// The levels of compression, numbered as in the reference implementation.
/// -1 is the fastest (a match is at least 8 bytes), 1 finds matches of 4 bytes with one hash table,
/// 2 uses two hash tables (of long and of short sequences).
constexpr int MIN_LEVEL = -1;
constexpr int MAX_LEVEL = 2;
constexpr bool isValidLevel(int level) { return level == -1 || level == 1 || level == 2; }

/// The size of the buffer that `compress` needs for `size` bytes of data.
/// It is larger than the largest block (`size + 2` bytes): the encoder writes in steps of up to 32 bytes.
constexpr size_t maxCompressedSize(size_t size) { return size + 2 + 64; }

/// Compresses `size` bytes (at most `MAX_BLOCK_SIZE`) at `src` into a block at `dst`, which must have
/// `maxCompressedSize(size)` bytes. Returns the size of the block, which is at most `size + 2`.
/// The buffers must not overlap. `level` must be valid.
size_t compress(const UInt8 * src, size_t size, UInt8 * dst, int level);

/// Decompresses the block of `src_size` bytes at `src` into `dst`. The block must contain exactly `dst_size` bytes
/// of data. Returns false if the block is malformed or contains a different amount of data. In that case the
/// content of `dst` is unspecified.
/// It reads only the `src_size` bytes of the block and writes only the `dst_size` bytes of the data.
/// The buffers must not overlap.
bool decompress(const UInt8 * src, size_t src_size, UInt8 * dst, size_t dst_size);

}
