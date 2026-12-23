#pragma once
#include <base/types.h>
#include <Common/PODArray.h>
#include <Storages/MergeTree/IPostingListCodec.h>
#include <cstdint>
#include <memory>

namespace DB
{

/// Immutable, decoded metadata of one segment of a compressed (bitpacked) posting list.
/// Per-task cursors hold non-owning views, so it is parsed once and safe to share without synchronization.
struct PostingListSegment
{
    /// Bulk-loaded compressed payload of the segment: bytes [header_end, index_section_start).
    PaddedPODArray<uint8_t> payload_buffer;
    /// Per-packed-block index (parallel arrays), enabling O(log N) advance within the segment.
    /// Last row_id of packed block j
    PaddedPODArray<UInt32> block_last_row_ids;
    /// Byte offset of packed block j within payload_buffer
    PaddedPODArray<UInt64> block_offsets;

    /// Total doc count in this segment.
    UInt32 doc_count = 0;
    /// First row_id of the segment (delta base for the first block).
    UInt32 first_row_id = 0;
    /// Total packed blocks, including the (possibly shorter) tail block.
    size_t block_count = 0;
    /// Element count of the tail block (< `IPostingListBlockCodec::BLOCK_SIZE`), 0 if the segment is block-aligned.
    size_t tail_size = 0;
    /// Per-segment block-max UB input for BM25 scoring.
    UInt8 min_dl_byte = 0xFF;
    /// Max saturating `(weight - 1)` across the segment (`255` is the "max weight >= 256" sentinel).
    UInt8 max_weight_minus_one = 0;
    /// Number of bytes of the weights after the Index Section, 0 without weights. It is taken from the segment header
    /// as is, so a reader of the weights must bound it before allocating memory.
    UInt64 weights_bytes = 0;
    /// Block codec used to compress this segment's packed blocks.
    IPostingListCodec::Type codec_type = IPostingListCodec::Type::Bitpacking;

    [[nodiscard]] size_t bytesAllocated() const
    {
        return sizeof(*this)
            + payload_buffer.allocated_bytes()
            + block_last_row_ids.allocated_bytes()
            + block_offsets.allocated_bytes();
    }
};

using PostingListSegmentPtr = std::shared_ptr<const PostingListSegment>;

class ReadBuffer;
struct TokenPostingsInfo;

/// Reads the `segment_idx`-th segment of the posting list of `info` from `in`, which must be at the start of the segment.
/// `scoring` is the scoring kind of the weights stored in the posting list (`None` if it stores no weights). The weights are not read.
/// Checks only the segment itself: callers compare it with the row range of the token, see `TokenPostingsInfo::checkSegmentRowRange`.
PostingListSegment readPostingListSegment(ReadBuffer & in, const TokenPostingsInfo & info, size_t segment_idx, TextIndexScoringKind scoring);

/// Steps over the Index Section of a segment with `cardinality` row ids: the number of blocks, then the last row id and the offset of each block.
void skipPostingsBlockIndex(ReadBuffer & in, UInt64 cardinality);

}
