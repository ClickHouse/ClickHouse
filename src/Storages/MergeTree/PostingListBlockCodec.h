#pragma once

#include <Storages/MergeTree/IPostingListCodec.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>

namespace DB
{

/// Per-block payload codec for the segmented posting-list framework (see SegmentedPostingListCodec).
///
/// Encodes / decodes ONE block (1..BLOCK_SIZE delta values) including any codec-specific framing.
/// The surrounding segment / Index Section layout is identical across codecs; only the per-block payload differs:
///   - Bitpacking: [1 byte bits][bitpacked payload]
class IPostingListBlockCodec
{
public:
    virtual ~IPostingListBlockCodec() = default;

    /// Append one encoded block of `deltas` (1..BLOCK_SIZE values) to `out`. Returns the number of bytes appended.
    virtual size_t encodeBlock(std::span<uint32_t> deltas, std::string & out) = 0;

    /// Decode one block of `count` (1..BLOCK_SIZE) delta values from `in` into `out` (which must hold at least
    /// `count` slots), advancing `in` past the consumed bytes. Returns the number of bytes consumed.
    virtual size_t decodeBlock(std::span<const std::byte> & in, size_t count, std::span<uint32_t> out) = 0;

    /// Upper bound on the encoded size of one block (1..BLOCK_SIZE delta values), in bytes.
    virtual size_t maxBlockBytes() const = 0;

    /// The codec type recorded in each segment header.
    virtual IPostingListCodec::Type type() const = 0;
};

/// Creates the per-block payload codec for `type`. Throws for `None` (it has no blocks).
std::unique_ptr<IPostingListBlockCodec> createPostingListBlockCodec(IPostingListCodec::Type type);

/// Throws CORRUPTED_DATA unless the row ids of a block, restored from the deltas of `decodeBlock`, strictly increase
/// from `base`, the row id before the block. For the first block of a segment `base` is the first row id of the segment
/// and the first delta is zero, so the first row id may equal `base`. Readers search the blocks by bisection and address
/// their outputs by row id. Comparing the row ids one by one also catches deltas that wrap around UInt32.
void checkPostingListRowIdsOrder(std::span<const uint32_t> row_ids, uint32_t base, bool is_first_block);

}
