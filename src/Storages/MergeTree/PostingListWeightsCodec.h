#pragma once

#include <Storages/MergeTree/IPostingListCodec.h>
#include <Common/PODArray_fwd.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>

namespace DB
{

/// Per-block codec of the per-row weights of a token, stored after the row ids of the posting list segment
/// in the posting lists of a text index with scoring. The weights are positive integers, e.g. term frequencies.
/// The scoring kind of the index determines the codec (see `createWeightsCodec`).
class IPostingListWeightsCodec
{
public:
    virtual ~IPostingListWeightsCodec() = default;

    /// Append one encoded block of `weights` (1..BLOCK_SIZE) to `out`. Returns the number of bytes appended.
    virtual size_t encodeBlock(std::span<const uint32_t> weights, PODArray<char> & out) = 0;

    /// Append one encoded block of `count` (1..BLOCK_SIZE) weights equal to 1 to `out`. Returns the number of bytes appended.
    virtual size_t encodeOnes(size_t count, PODArray<char> & out) = 0;

    /// Decode one block of `count` (1..BLOCK_SIZE) weights from `in` into `out` (which must hold at least
    /// `count` slots), advancing `in` past the consumed bytes. Returns the number of bytes consumed.
    virtual size_t decodeBlock(std::span<const std::byte> & in, size_t count, std::span<uint32_t> out) = 0;

    /// Fill `offsets` with the offset in `in` of each block of `count` weights, without decoding them. All blocks
    /// but the last one have BLOCK_SIZE weights. Returns the number of bytes that the blocks take.
    [[nodiscard]] virtual size_t calculateBlockOffsets(std::span<const std::byte> in, size_t count, std::span<UInt64> offsets) const = 0;

    /// Upper bound on the encoded size of one block (1..BLOCK_SIZE weights), in bytes.
    [[nodiscard]] virtual size_t maxBlockBytes() const = 0;
};

/// Creates the weights codec that stores `(weight - 1)` in the block format of the row ids codec `type`. Throws for `None`.
std::unique_ptr<IPostingListWeightsCodec> createPostingListWeightsCodec(IPostingListCodec::Type type);

}
