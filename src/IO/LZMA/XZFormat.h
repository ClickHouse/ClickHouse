#pragma once

#include <IO/LZMA/Check.h>
#include <IO/LZMA/LZMA.h>


/// The elements of the `.xz` container format: https://tukaani.org/xz/xz-file-format.txt
namespace DB::LZMA
{

inline constexpr size_t STREAM_HEADER_SIZE = 12;
inline constexpr size_t BLOCK_HEADER_SIZE_MIN = 8;
inline constexpr size_t BLOCK_HEADER_SIZE_MAX = 1024;
inline constexpr UInt8 INDEX_INDICATOR = 0;

/// A variable-length integer: seven bits per byte, at most nine bytes.
inline constexpr UInt64 VLI_MAX = ~0ULL / 2;
inline constexpr size_t VLI_BYTES_MAX = 9;

inline constexpr UInt64 BACKWARD_SIZE_MIN = 4;
inline constexpr UInt64 BACKWARD_SIZE_MAX = 1ULL << 34;

/// The limits of the size of a block without the padding.
inline constexpr UInt64 UNPADDED_SIZE_MIN = 5;
inline constexpr UInt64 UNPADDED_SIZE_MAX = VLI_MAX & ~3ULL;

/// Filter identifiers starting from this one are not allowed in the container.
inline constexpr UInt64 FILTER_RESERVED_START = 1ULL << 62;

/** Decodes an integer that can be split between several pieces of input. `vli_pos` has to be zero at the start.
  * Returns `StreamEnd` when the integer is complete, `Ok` if more input is needed, `DataError` if it is invalid.
  */
Status decodeVLI(UInt64 & value, size_t & vli_pos, const UInt8 *& in, const UInt8 * in_end);

/// Decodes an integer that has to be complete in the input.
bool decodeVLI(UInt64 & value, const UInt8 *& in, const UInt8 * in_end);

size_t sizeOfVLI(UInt64 value);

/// Returns the number of the written bytes. The buffer has to have room for `VLI_BYTES_MAX` bytes.
size_t encodeVLI(UInt64 value, UInt8 * out);

inline UInt64 roundUpTo4(UInt64 value) { return (value + 3) & ~3ULL; }

struct StreamFlags
{
    UInt8 check = 0;
    /// The size of the index, only in the footer.
    UInt64 backward_size = 0;
};

/// The header and the footer of a stream have `STREAM_HEADER_SIZE` bytes.
Status decodeStreamHeader(StreamFlags & flags, const UInt8 * in);
Status decodeStreamFooter(StreamFlags & flags, const UInt8 * in);
void encodeStreamHeader(const StreamFlags & flags, UInt8 * out);
void encodeStreamFooter(const StreamFlags & flags, UInt8 * out);

struct BlockHeader
{
    /// The size of the header itself, from the first byte.
    UInt32 header_size = 0;
    UInt64 compressed_size = UNKNOWN_SIZE;
    UInt64 uncompressed_size = UNKNOWN_SIZE;
    FilterChain filters;
};

inline size_t decodeBlockHeaderSize(UInt8 first_byte) { return (static_cast<size_t>(first_byte) + 1) * 4; }

/// `in` has `header.header_size` bytes. `check` is needed to validate the compressed size.
Status decodeBlockHeader(BlockHeader & header, UInt8 check, const UInt8 * in);

/// Calculates `header.header_size` and writes the header. Returns false if the header cannot be represented.
bool encodeBlockHeader(BlockHeader & header, UInt8 * out);

/// The size of the block without the padding, or zero if the sizes are invalid, or `UNKNOWN_SIZE`.
UInt64 blockUnpaddedSize(const BlockHeader & header, UInt8 check);

/// The size of the index with the given number of records and the total size of the records.
inline UInt64 indexSizeUnpadded(UInt64 count, UInt64 index_list_size) { return 1 + sizeOfVLI(count) + index_list_size + 4; }
inline UInt64 indexSize(UInt64 count, UInt64 index_list_size) { return roundUpTo4(indexSizeUnpadded(count, index_list_size)); }

/** The index at the end of a stream lists the sizes of all the blocks.
  * The decoder does not keep them: it calculates a hash of the sizes of the blocks as they are decoded,
  * and then compares it with the hash of the records of the index.
  */
class IndexHash
{
public:
    void reset();

    /// Adds a decoded block. Returns `DataError` if the stream becomes too large.
    Status append(UInt64 unpadded_size, UInt64 uncompressed_size);

    /// Decodes and verifies the index. Returns `StreamEnd` when it is complete.
    Status decode(const UInt8 *& in, const UInt8 * in_end);

    /// The size of the index according to the decoded blocks.
    [[nodiscard]] UInt64 size() const { return indexSize(blocks.count, blocks.index_list_size); }

private:
    struct Info
    {
        UInt64 blocks_size = 0;
        UInt64 uncompressed_size = 0;
        UInt64 count = 0;
        UInt64 index_list_size = 0;
        SHA256 hash;

        void append(UInt64 unpadded_size_, UInt64 uncompressed_size_);
    };

    enum class Sequence : UInt8
    {
        Block,
        Count,
        Unpadded,
        Uncompressed,
        PaddingInit,
        Padding,
        CRC32,
    };

    Sequence sequence = Sequence::Block;
    Info blocks;
    Info records;
    UInt64 remaining = 0;
    UInt64 unpadded_size = 0;
    UInt64 uncompressed_size = 0;
    size_t pos = 0;
    UInt32 crc32_value = 0;
};

}
