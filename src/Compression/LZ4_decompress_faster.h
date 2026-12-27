#pragma once

#include <cstddef>

namespace LZ4
{

/** Both buffers passed to `decompress` must have at least this number of bytes after the end of the data
  * that are allowed to be read (for the source) and to be written (for the destination).
  * The decoder copies in pieces of 16 bytes and does not care about what is after the end of a copy:
  * it is cheaper than to check the bounds of every piece.
  * The bytes after the end of the source are never taken for data: a block that needs them is rejected.
  */
static constexpr size_t ADDITIONAL_BYTES_AT_END_OF_BUFFER = 64;

/** Decompresses a block in the LZ4 block format: `source_size` bytes into exactly `dest_size` bytes.
  *
  * Returns false if the block is damaged: it does not have exactly `dest_size` bytes of data,
  * a match refers to a place before the start of the output (or its offset is zero),
  * or the block ends before the end of its last sequence.
  * In this case the contents of the destination are unspecified, but nothing is read or written
  * outside of the two buffers and their `ADDITIONAL_BYTES_AT_END_OF_BUFFER`.
  *
  * The bytes of the block that are left after the literals that complete the output are not looked at:
  * the decoder that was here before accepted such a block, and what was read once has to remain readable.
  */
bool decompress(const char * source, char * dest, size_t source_size, size_t dest_size);

}
