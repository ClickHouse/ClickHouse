#pragma once

#include <base/types.h>

/** MinLZ blocks (https://github.com/minio/minlz, SPEC.md, "Block format"): a byte-oriented LZ77 format
  * in the family of Snappy and LZ4, made for fast compression.
  *
  * This is an implementation of the block format of version 1.0 of the specification, and of the blocks with
  * entropy coding that version 1.1 added ("SIMD blocks", see MinLZSIMDBlock.h). The stream format and the fallback
  * to Snappy are not implemented: the decoder rejects such data.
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
/// The levels from 4 to 7 write SIMD blocks, where the operations and the literals are entropy coded:
/// 4, 5 and 6 search for matches like -1, 1 and 2, and 7 compares the candidates of every position
/// by the estimate of their size in the block. There are no levels 0 and 3.
constexpr int MIN_LEVEL = -1;
constexpr int MAX_LEVEL = 7;
constexpr bool isValidLevel(int level) { return level == -1 || level == 1 || level == 2 || (level >= 4 && level <= 7); }

/// The size of the buffer that `compress` needs for `size` bytes of data.
/// It is larger than the largest block (`size + 2` bytes): the encoder writes in steps of up to 32 bytes.
constexpr size_t maxCompressedSize(size_t size) { return size + 2 + 64; }

/// The working memory of an encoder or of the decoder for the time of one block: the hash tables of the search
/// for matches, the streams of a block with entropy coding. It is not a state: nothing that a call leaves in it
/// is read by a later call, so the result of a call does not depend on what the object was used for before.
///
/// A call takes the memory that it needs and makes a part larger when it is too small. A caller that keeps the object
/// between the calls saves the allocation and, what matters more, getting new pages from the OS for every block.
class Scratch
{
public:
    /// The parts are in use at the same time, so each of them is a piece of memory of its own.
    enum Part : UInt8
    {
        /// The hash tables of the search for matches.
        TABLES,
        /// The memory of the encoder or of the decoder of a block with entropy coding.
        STREAMS,
        /// Not used by `compress` and `decompress`: for a caller that needs a buffer for the time of several calls,
        /// such as the place for a second block of the same data.
        CALLER,

        NUM_PARTS,
    };

    Scratch() = default;

    /// An object that was never used costs nothing to create and to destroy.
    ~Scratch()
    {
        if (allocated_bytes)
            shrinkTo(0);
    }

    Scratch(const Scratch &) = delete;
    Scratch & operator=(const Scratch &) = delete;

    /// `size` bytes of the part, aligned to 64 bytes. Their content is unspecified. They are valid until the next
    /// call for the same part. The memory limit applies to the memory as to the other buffers: if the part has to
    /// become larger and the memory cannot be allocated, an exception is thrown and the part is left empty.
    UInt8 * get(Part part, size_t size);

    /// The memory of all the parts, in bytes, as the memory tracker counts it.
    [[nodiscard]] size_t allocatedBytes() const { return allocated_bytes; }

    /// Frees the largest parts until the memory of the object is at most `max_bytes`: for a caller that keeps
    /// the object and does not want to keep what an unusually large block needed.
    void shrinkTo(size_t max_bytes);

private:
    struct Buffer
    {
        UInt8 * data = nullptr;
        size_t capacity = 0;
    };

    void release(Buffer & buffer);

    Buffer parts[NUM_PARTS];
    size_t allocated_bytes = 0;
};

/// Compresses `size` bytes (at most `MAX_BLOCK_SIZE`) at `src` into a block at `dst`, which must have
/// `maxCompressedSize(size)` bytes. Returns the size of the block, which is at most `size + 2`.
/// The buffers must not overlap. `level` must be valid.
size_t compress(const UInt8 * src, size_t size, UInt8 * dst, int level, Scratch & scratch);

/// Whether `compress` may take working memory for `size` bytes of data at the level: small data of the levels
/// -1 and 1 is compressed with tables on the stack. If it is false, `compress` does not touch `scratch`,
/// so a caller that keeps the working memory elsewhere does not have to bring it.
bool needsScratchToCompress(size_t size, int level);

/// Decompresses the block of `src_size` bytes at `src` into `dst`. The block must contain exactly `dst_size` bytes
/// of data. Returns false if the block is malformed or contains a different amount of data. In that case the
/// content of `dst` is unspecified.
/// It reads only the `src_size` bytes of the block and writes only the `dst_size` bytes of the data.
/// The buffers must not overlap.
bool decompress(const UInt8 * src, size_t src_size, UInt8 * dst, size_t dst_size, Scratch & scratch);

/// Whether `decompress` may take working memory for the block: only a block with entropy coding needs it.
/// If it is false, `decompress` does not touch `scratch`, whatever the block contains, so a caller that keeps
/// the working memory elsewhere does not have to bring it for such a block.
bool needsScratchToDecompress(const UInt8 * src, size_t src_size);

}
