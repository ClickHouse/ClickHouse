#pragma once

#include <Storages/MergeTree/IPostingListCodec.h>
#include <Common/PODArray_fwd.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>

namespace DB
{

/// Per-block payload codec for the segmented posting-list framework (see SegmentedPostingListCodec).
///
/// Encodes / decodes ONE block (1..BLOCK_SIZE values) including any codec-specific framing.
/// The surrounding segment / Index Section layout is identical across codecs; only the per-block payload differs:
///   - Bitpacking: [1 byte bits][bitpacked payload]
///   - PFor:  [PFor block]
///
/// When scoring is on, a segment also carries the per-row weights, encoded by an `IPostingListWeightsCodec`
/// block by block after all blocks of the row-id deltas and the Index Section.
class IPostingListBlockCodec
{
public:
    /// Number of values in a full block.
    static constexpr size_t BLOCK_SIZE = 128;

    virtual ~IPostingListBlockCodec() = default;

    /// Append one encoded block of row id deltas `values` (1..BLOCK_SIZE) to `out`. Returns the number of bytes appended.
    virtual size_t encodeBlock(std::span<const uint32_t> values, PODArray<char> & out) = 0;

    /// Decode one block of `count` (1..BLOCK_SIZE) row ids from `in` into `out` (which must hold at least
    /// `count` slots), advancing `in` past the consumed bytes. Returns the number of bytes consumed.
    /// The block stores deltas; `base` is the row id before the block, from which they are restored, or the first
    /// row id of the segment for its first block, whose first delta is zero. Throws CORRUPTED_DATA unless the row ids
    /// strictly increase from `base` (from `base` inclusive in the first block): readers search the blocks by bisection
    /// and address their outputs by row id.
    virtual size_t decodeBlock(std::span<const std::byte> & in, size_t count, std::span<uint32_t> out, uint32_t base, bool is_first_block) = 0;

    /// Upper bound on the encoded size of one block (1..BLOCK_SIZE values), in bytes.
    [[nodiscard]] virtual size_t maxBlockBytes() const = 0;

    /// The codec type recorded in each segment header.
    [[nodiscard]] virtual IPostingListCodec::Type type() const = 0;
};

/// Creates the per-block payload codec for `type`. Throws for `None` (it has no blocks).
std::unique_ptr<IPostingListBlockCodec> createPostingListBlockCodec(IPostingListCodec::Type type);

}
