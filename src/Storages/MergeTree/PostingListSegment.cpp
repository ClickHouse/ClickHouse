#include <Storages/MergeTree/PostingListSegment.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/PostingListBlockCodec.h>
#include <Storages/MergeTree/PostingListWeightsCodec.h>
#include <Common/Exception.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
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

/// Reads the number of blocks at the start of the Index Section and checks it against `cardinality`.
UInt64 readPostingsBlockIndexSize(ReadBuffer & in, UInt64 cardinality)
{
    const UInt64 expected_num_blocks = (cardinality + IPostingListBlockCodec::BLOCK_SIZE - 1) / IPostingListBlockCodec::BLOCK_SIZE;
    UInt64 num_blocks = 0;
    readVarUInt(num_blocks, in);

    if (num_blocks == 0 || num_blocks != expected_num_blocks)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: the Index Section has {} blocks while {} row ids take {} blocks",
            num_blocks, cardinality, expected_num_blocks);
    }

    return num_blocks;
}

/// Reads the Index Section after the payload of `segment`: the last row id and the payload offset of every packed block.
/// Checks that there is one entry per block, that both arrays are strictly increasing, that the first block
/// does not end before the segment starts and that the offsets are inside the payload.
void readPostingsBlockIndex(ReadBuffer & in, PostingListSegment & segment)
{
    auto & block_last_row_ids = segment.block_last_row_ids;
    auto & block_offsets = segment.block_offsets;
    const size_t payload_bytes = segment.payload_buffer.size();
    const UInt64 num_blocks = readPostingsBlockIndexSize(in, segment.doc_count);

    segment.block_count = num_blocks;
    block_last_row_ids.resize(num_blocks);
    for (size_t i = 0; i < num_blocks; ++i)
    {
        UInt64 last_row_id = 0;
        readVarUInt(last_row_id, in);
        block_last_row_ids[i] = requireUInt32(last_row_id, "block_last_row_id");

        if (i > 0 && block_last_row_ids[i] <= block_last_row_ids[i - 1])
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted posting list segment: last row ids of blocks are not strictly increasing at block {}: previous = {}, current = {}",
                i, block_last_row_ids[i - 1], block_last_row_ids[i]);
        }
    }

    if (block_last_row_ids.front() < segment.first_row_id)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: the first block ends at row id {} before the segment starts at row id {}",
            block_last_row_ids.front(), segment.first_row_id);
    }

    block_offsets.resize(num_blocks);
    for (size_t i = 0; i < num_blocks; ++i)
    {
        readVarUInt(block_offsets[i], in);

        if (block_offsets[i] >= payload_bytes)
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted posting list segment: offset {} of block {} is outside the payload of {} bytes",
                block_offsets[i], i, payload_bytes);
        }

        if (i > 0 && block_offsets[i] <= block_offsets[i - 1])
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted posting list segment: offsets of blocks are not strictly increasing at block {}: previous = {}, current = {}",
                i, block_offsets[i - 1], block_offsets[i]);
        }
    }
}

}

void skipPostingsBlockIndex(ReadBuffer & in, UInt64 cardinality)
{
    const UInt64 num_blocks = readPostingsBlockIndexSize(in, cardinality);

    for (UInt64 i = 0; i < 2 * num_blocks; ++i)
        ignoreVarUInt(in);
}

PostingListSegment readPostingListSegment(MergeTreeReaderStream & stream, const TokenPostingsInfo & info, size_t segment_idx, TextIndexScoringKind scoring)
{
    chassert(segment_idx < info.offsets.size());
    PostingListSegment segment;

    stream.seekToMark({info.offsets[segment_idx], 0});
    ReadBuffer & in = *stream.getDataBuffer();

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

    /// The weights follow the Index Section and are not read here.
    if (has_weights)
    {
        readBinaryLittleEndian(segment.min_dl_byte, in);
        readBinaryLittleEndian(segment.max_weight_minus_one, in);
        readVarUInt(segment.weights_bytes, in);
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
    ///
    /// `advance` and the skip heuristics look up blocks by `block_last_row_ids`, and `decodeBlock` uses them as
    /// delta bases of the next blocks. The checks of `readPostingsBlockIndex` and `checkSegmentRowRange` keep every
    /// block boundary inside the segment range.
    readPostingsBlockIndex(in, segment);
    segment.tail_size = segment.doc_count % IPostingListBlockCodec::BLOCK_SIZE;

    /// The weights start right after the Index Section.
    if (has_weights)
        segment.weights_offset_in_file = stream.getPositionInFile();

    return segment;
}

PostingListSegmentWeights readPostingListSegmentWeights(MergeTreeReaderStream & stream, const PostingListSegment & segment)
{
    const auto weights_codec = createPostingListWeightsCodec(segment.codec_type);

    /// The weights end with the arrays of the per-block `min_dl_byte` and `max_weight_minus_one`.
    const UInt64 arrays_bytes = 2 * segment.block_count;
    const UInt64 max_weights_bytes = arrays_bytes + segment.block_count * weights_codec->maxBlockBytes();

    if (segment.weights_bytes < arrays_bytes || segment.weights_bytes > max_weights_bytes)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: weights of {} bytes are not in the range [{}, {}] for {} row ids",
            segment.weights_bytes, arrays_bytes, max_weights_bytes, segment.doc_count);
    }

    PostingListSegmentWeights weights;
    weights.buffer.resize(segment.weights_bytes);
    weights.block_offsets.resize(segment.block_count);

    stream.seekToMark({segment.weights_offset_in_file, 0});
    stream.getDataBuffer()->readStrict(reinterpret_cast<char *>(weights.buffer.data()), segment.weights_bytes);

    /// The weights blocks have no index: their offsets follow from the sizes of the blocks.
    std::span<const std::byte> blocks(reinterpret_cast<const std::byte *>(weights.buffer.data()), segment.weights_bytes - arrays_bytes);
    size_t offset = 0;

    for (size_t block_idx = 0; block_idx < segment.block_count; ++block_idx)
    {
        size_t count = IPostingListBlockCodec::BLOCK_SIZE;
        if (block_idx == segment.block_count - 1 && segment.tail_size > 0)
            count = segment.tail_size;

        weights.block_offsets[block_idx] = offset;
        offset += weights_codec->skipBlock(blocks, count);
    }

    if (!blocks.empty())
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted posting list segment: {} bytes are left after the weights blocks of {} row ids",
            blocks.size(), segment.doc_count);
    }

    return weights;
}

}
