#include <Storages/MergeTree/PostingListSegment.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeIndexTextPostingListCodec.h>
#include <Storages/MergeTree/PostingListBlockCodec.h>
#include <Common/Exception.h>
#include <IO/ReadHelpers.h>
#include <limits>
#include <string_view>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace
{

/// Narrow an on-disk UInt64 field to UInt32, throwing CORRUPTED_DATA if the value exceeds the representable range.
UInt32 requireUInt32(UInt64 value, std::string_view field_name)
{
    if (value > std::numeric_limits<UInt32>::max())
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: {} value {} exceeds UInt32 max",
            field_name, value);
    }

    return static_cast<UInt32>(value);
}

}

PostingListSegment readPostingListSegment(ReadBuffer & in, const TokenPostingsInfo & info, size_t segment_idx, TextIndexScoringKind scoring)
{
    chassert(segment_idx < info.offsets.size());
    PostingListSegment segment;

    /// Read the segment header.
    UInt64 codec_type = 0;
    readVarUInt(codec_type, in);

    if (!isValidPostingListBlockCodecType(codec_type))
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: unknown block codec type {}", codec_type);

    segment.codec_type = static_cast<IPostingListCodec::Type>(codec_type);

    UInt64 payload_bytes = 0;
    readVarUInt(payload_bytes, in);
    UInt64 seg_cardinality = 0;
    readVarUInt(seg_cardinality, in);
    UInt64 first_row_id = 0;
    readVarUInt(first_row_id, in);

    segment.doc_count = requireUInt32(seg_cardinality, "seg_cardinality");
    segment.first_row_id = requireUInt32(first_row_id, "first_row_id");

    /// The cardinality sizes the payload below, so it is bounded by the range of the token before anything is allocated.
    /// The segment may be cached and read by other tokens, so the callers check it against the range of each of them.
    const UInt64 max_cardinality = info.getMaxSegmentCardinality(segment_idx);
    if (segment.doc_count > max_cardinality)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: segment {} holds {} row ids, while its row range [{}, {}] and its token allow at most {}",
            segment_idx, segment.doc_count, info.ranges[segment_idx].begin, info.ranges[segment_idx].end, max_cardinality);
    }

    const bool has_weights = scoring != TextIndexScoringKind::None;

    /// The weights follow the Index Section and are not read.
    if (has_weights)
    {
        readBinaryLittleEndian(segment.min_dl_byte, in);
        readBinaryLittleEndian(segment.max_weight_minus_one, in);
        ignoreVarUInt(in);
    }

    /// The block codec owns the codec-specific per-block worst-case size, so `payload_bytes`
    /// can be bounded against corrupted metadata without naming a concrete codec.
    const auto block_codec = createPostingListBlockCodec(segment.codec_type);

    /// Cap `payload_bytes` before resizing so corrupted metadata can't force a huge allocation.
    const UInt64 max_blocks_count = (static_cast<UInt64>(segment.doc_count) + IPostingListBlockCodec::BLOCK_SIZE - 1) / IPostingListBlockCodec::BLOCK_SIZE;
    const UInt64 max_payload_bytes = max_blocks_count * block_codec->maxBlockBytes();

    if (payload_bytes > max_payload_bytes)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: payload_bytes {} exceeds upper bound {} "
            "for segment with {} documents",
            payload_bytes, max_payload_bytes, segment.doc_count);
    }

    /// Bulk-read the entire payload into memory.
    segment.payload_buffer.resize(payload_bytes);
    in.readStrict(reinterpret_cast<char *>(segment.payload_buffer.data()), payload_bytes);

    if (!(info.header & PostingsSerialization::Flags::HasBlockIndex))
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: per-segment block index is missing "
            "(HasBlockIndex flag not set in posting list header)");
    }

    /// Index Section follows immediately after the payload in the .pst stream.
    /// No additional seek needed — just continue reading.
    SegmentedPostingListCodec::readBlockIndex(
        in, segment.doc_count, segment.first_row_id, payload_bytes, segment.block_last_row_ids, segment.block_offsets);

    /// `advance` and the skip heuristics look up blocks by `block_last_row_ids`, and `decodeBlock` uses them as
    /// delta bases of the next blocks. Together with the checks of `readBlockIndex` and `checkSegmentRowRange`,
    /// this keeps every block boundary inside the segment range.
    segment.block_count = segment.block_last_row_ids.size();
    segment.tail_size = segment.doc_count % IPostingListBlockCodec::BLOCK_SIZE;
    return segment;
}

}
