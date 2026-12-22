#include <Storages/MergeTree/PostingListCursor.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/MergeTreeIndexTextPostingListCodec.h>
#include <Storages/MergeTree/PostingListBlockCodec.h>
#include <Formats/MarkInCompressedFile.h>
#include <Common/ProfileEvents.h>
#include <Columns/ColumnsNumber.h>
#include <IO/ReadHelpers.h>
#include <algorithm>
#include <array>
#include <cstring>
#include <numeric>

namespace ProfileEvents
{
    extern const Event TextIndexLazyPackedBlocksDecoded;
    extern const Event TextIndexLazyAdvanceCount;
    extern const Event TextIndexLazySegmentsPrepared;
    extern const Event TextIndexLazySegmentsBuilt;
    extern const Event TextIndexLazyBruteForceIntersections;
    extern const Event TextIndexLazyLeapfrogIntersections;
    extern const Event TextIndexLazyBruteForceEarlyExits;
    extern const Event TextIndexLazySegmentsSkippedDense;
    extern const Event TextIndexLazySegmentsSkippedResolved;
    extern const Event TextIndexLazyBlocksSkippedResolved;
    extern const Event TextIndexLazyBlocksSkippedDense;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Posting-list doc IDs are 32-bit, so `row_offset > UInt32::max` cannot legitimately
/// occur and would underflow `out[v - row_offset]` indexing in `padColumn` / leapfrog
/// writers. Throw rather than silently emit a zero filter and drop matches.
void requireRowOffsetRepresentable(size_t row_offset)
{
    if (row_offset > std::numeric_limits<uint32_t>::max())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Posting-list cursor doesn't support row_offset larger than UINT32_MAX, got {}", row_offset);
}

double computeDensity(const TokenPostingsInfo & info)
{
    if (info.ranges.empty())
        return 0.0;

    double span = static_cast<double>(info.ranges.back().end) - static_cast<double>(info.ranges.front().begin) + 1.0;
    return span > 0.0 ? static_cast<double>(info.getRowsCardinality()) / span : 0.0;
}

/// Narrow an on-disk UInt64 field to UInt32, throwing CORRUPTED_DATA if the value exceeds
/// the representable range. Used only on cold per-segment paths (`prepareSegment`); the
/// hot per-block decode path doesn't validate again.
inline UInt32 requireUInt32(UInt64 value, std::string_view field_name)
{
    if (value > std::numeric_limits<UInt32>::max())
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy posting list cursor: {} value {} exceeds UInt32 max",
            field_name, value);
    }

    return static_cast<UInt32>(value);
}

}

PostingListCursor::PostingListCursor(
    MergeTreeReaderStream & stream_,
    const TokenPostingsInfo & info_,
    TextIndexScoringKind scoring_,
    TextIndexPostingsCache * postings_cache_,
    const String & index_id_for_cache_)
    : stream(&stream_)
    , info(&info_)
    , scoring(PostingsSerialization::getScoring(info_.header, scoring_))
    , postings_cache(postings_cache_)
    , index_id_for_cache(index_id_for_cache_)
    , total_segments(info_.offsets.size())
    , coarse_shift(info_.coarse_shift)
    , coarse_mask((UInt32(1) << info_.coarse_shift) - 1)
    , density_val(computeDensity(info_))
{
}

PostingListCursor::PostingListCursor(PaddedPODArrayPtr shared_values_, UInt8 coarse_shift_)
    : is_embedded(true)
    , coarse_shift(coarse_shift_)
    , coarse_mask((UInt32(1) << coarse_shift_) - 1)
    , shared_values(std::move(shared_values_))
{
    if (!shared_values || shared_values->empty())
    {
        is_valid = false;
        return;
    }

    chassert(std::ranges::is_sorted(*shared_values));
    /// Iterate directly over the shared, immutable, pre-flattened array.
    decoded_count = shared_values->size();
    decoded_values_ptr = shared_values->data();

    /// The same ratio for the blocks of a coarse posting list as for their rows.
    double span = static_cast<double>(shared_values->back()) - static_cast<double>(shared_values->front()) + 1.0;
    density_val = span > 0.0 ? static_cast<double>(decoded_count) / span : 0.0;
}

LazyPostingsStats::~LazyPostingsStats()
{
    auto add = [](ProfileEvents::Event event, size_t value)
    {
        if (value)
            ProfileEvents::increment(event, value);
    };

    add(ProfileEvents::TextIndexLazyPackedBlocksDecoded, blocks_decoded);
    add(ProfileEvents::TextIndexLazyAdvanceCount, advance_count);
    add(ProfileEvents::TextIndexLazySegmentsPrepared, segments_prepared);
    add(ProfileEvents::TextIndexLazySegmentsSkippedDense, segments_skipped_dense);
    add(ProfileEvents::TextIndexLazySegmentsSkippedResolved, segments_skipped_resolved);
    add(ProfileEvents::TextIndexLazyBlocksSkippedResolved, blocks_skipped_resolved);
    add(ProfileEvents::TextIndexLazyBlocksSkippedDense, blocks_skipped_dense);
    add(ProfileEvents::TextIndexLazyBruteForceIntersections, brute_force_intersections);
    add(ProfileEvents::TextIndexLazyBruteForceEarlyExits, brute_force_early_exits);
    add(ProfileEvents::TextIndexLazyLeapfrogIntersections, leapfrog_intersections);
}

UInt32 PostingListCursor::cardinality() const
{
    if (is_embedded)
        return static_cast<UInt32>(std::min<size_t>(decoded_count << coarse_shift, std::numeric_limits<UInt32>::max()));
    return static_cast<UInt32>(std::min<size_t>(info->getRowsCardinality(), std::numeric_limits<UInt32>::max()));
}

void PostingListCursor::prepareSegment(size_t segment_idx)
{
    ++stats.segments_prepared;
    current_segment_idx = segment_idx;
    chassert(!is_embedded);
    chassert(segment_idx < total_segments);

    /// Obtain the decoded segment, sharing it via the cache (keyed by index id + segment offset) when one
    /// is configured so it is parsed once; either way it is shared_ptr-held for the cursor's lifetime.
    if (!postings_cache)
    {
        current_segment = std::make_shared<PostingListSegment>(buildPostingSegment(segment_idx));
    }
    else
    {
        UInt64 segment_file_offset = info->offsets[segment_idx];
        auto key = TextIndexPostingsCache::hash(index_id_for_cache, segment_file_offset, static_cast<UInt8>(TextIndexPostingsCacheKind::Segment));

        auto cell = postings_cache->getOrSet(key, [&]
        {
            return std::make_shared<TextIndexPostingsCacheCell>(std::make_shared<PostingListSegment>(buildPostingSegment(segment_idx)));
        });

        current_segment = std::get<PostingListSegmentPtr>(cell->value);
    }

    /// A posting list is written with a single codec, so this creates the block codec once per cursor.
    if (!block_codec || block_codec->type() != current_segment->codec_type)
        block_codec = createPostingListBlockCodec(current_segment->codec_type);

    last_decoded_doc_id = current_segment->first_row_id;
    current_block = 0;
    decoded_count = 0;
    index = 0;
}

PostingListSegment PostingListCursor::buildPostingSegment(size_t segment_idx)
{
    ProfileEvents::increment(ProfileEvents::TextIndexLazySegmentsBuilt);

    chassert(segment_idx < total_segments);
    PostingListSegment segment;

    UInt64 segment_file_offset = info->offsets[segment_idx];

    /// Seek to segment start and read the header.
    stream->seekToMark({segment_file_offset, 0});
    auto * data_buffer = stream->getDataBuffer();

    /// Read the segment header.
    UInt64 codec_type = 0;
    readVarUInt(codec_type, *data_buffer);

    if (!isValidPostingListBlockCodecType(codec_type))
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy cursor: unknown posting list block codec type {}", codec_type);

    segment.codec_type = static_cast<IPostingListCodec::Type>(codec_type);

    UInt64 payload_bytes = 0;
    readVarUInt(payload_bytes, *data_buffer);
    UInt64 seg_cardinality = 0;
    readVarUInt(seg_cardinality, *data_buffer);
    UInt64 first_row_id = 0;
    readVarUInt(first_row_id, *data_buffer);

    segment.doc_count = requireUInt32(seg_cardinality, "seg_cardinality");
    segment.first_row_id = requireUInt32(first_row_id, "first_row_id");
    const bool has_weights = scoring != TextIndexScoringKind::None;

    /// The weights follow the Index Section, and the cursor does not read them.
    if (has_weights)
    {
        readBinaryLittleEndian(segment.min_dl_byte, *data_buffer);
        readBinaryLittleEndian(segment.max_weight_minus_one, *data_buffer);
        ignoreVarUInt(*data_buffer);
    }

    /// The checks below compare stored values: block ids for a coarse posting list.
    const auto segment_range = info->getStoredRange(segment_idx);

    if (segment_range.begin > segment_range.end)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy posting list cursor: segment row range has begin {} > end {} for segment {}",
            segment_range.begin, segment_range.end, segment_idx);
    }

    const UInt64 range_span = static_cast<UInt64>(segment_range.end) - static_cast<UInt64>(segment_range.begin) + 1;

    if (segment.doc_count > range_span)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy posting list cursor: segment cardinality {} exceeds segment row range span {} for segment [{}, {}]",
            segment.doc_count, range_span, segment_range.begin, segment_range.end);
    }

    /// The row range of a segment in the dictionary is its first and its last row id (see `checkSegmentRowRange`
    /// on the eager path). `advance` and the skip heuristics choose segments by the range, while `decodeBlock`
    /// uses `first_row_id` as the delta base of the first block, so the two must agree.
    if (segment.first_row_id != segment_range.begin)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy posting list cursor: segment {} starts at row id {} while its row range is [{}, {}]",
            segment_idx, segment.first_row_id, segment_range.begin, segment_range.end);
    }

    /// Create the per-block codec for this segment's codec type now and reuse it for decoding (see
    /// `decodeBlock`). It owns the codec-specific per-block worst-case size, so the cursor can bound
    /// `payload_bytes` against corrupted metadata without naming a concrete codec.
    if (!block_codec || block_codec->type() != segment.codec_type)
        block_codec = createPostingListBlockCodec(segment.codec_type);

    /// Cap `payload_bytes` before resizing so corrupted metadata can't force a huge allocation.
    const UInt64 max_blocks_count = (static_cast<UInt64>(segment.doc_count) + IPostingListBlockCodec::BLOCK_SIZE - 1) / IPostingListBlockCodec::BLOCK_SIZE;
    const UInt64 max_payload_bytes = max_blocks_count * block_codec->maxBlockBytes();

    if (payload_bytes > max_payload_bytes)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy posting list cursor: payload_bytes {} exceeds upper bound {} "
            "for segment with {} documents",
            payload_bytes, max_payload_bytes, segment.doc_count);
    }

    /// Bulk-read the entire payload into memory.
    segment.payload_buffer.resize(payload_bytes);
    data_buffer->readStrict(reinterpret_cast<char *>(segment.payload_buffer.data()), payload_bytes);

    if (!(info->header & PostingsSerialization::Flags::HasBlockIndex))
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy posting list cursor: per-segment block index is missing "
            "(HasBlockIndex flag not set in posting list header)");
    }

    /// Index Section follows immediately after the payload in the .pst stream.
    /// No additional seek needed — just continue reading.
    UInt64 num_blocks = 0;
    readVarUInt(num_blocks, *data_buffer);

    if (num_blocks == 0)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Posting list number of blocks is 0 for segment with {} documents",
            segment.doc_count);
    }

    if (num_blocks != max_blocks_count)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy posting list cursor: number of blocks {} does not match "
            "the expected {} for segment with {} documents",
            num_blocks, max_blocks_count, segment.doc_count);
    }

    segment.block_last_row_ids.resize(num_blocks);
    segment.block_offsets.resize(num_blocks);

    for (size_t i = 0; i < num_blocks; ++i)
    {
        UInt64 v = 0;
        readVarUInt(v, *data_buffer);
        segment.block_last_row_ids[i] = requireUInt32(v, "block_last_row_id");

        if (i > 0 && segment.block_last_row_ids[i] <= segment.block_last_row_ids[i - 1])
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted data in lazy posting list cursor: block_last_row_ids not strictly "
                "monotonic at block {}: previous = {}, current = {}",
                i, segment.block_last_row_ids[i - 1], segment.block_last_row_ids[i]);
        }
    }

    /// The block index must end at the last row id of the segment range: `advance` and the skip heuristics
    /// look up blocks by `block_last_row_ids`, and `decodeBlock` uses them as delta bases of the next blocks.
    /// Together with the strict monotonicity above this keeps every block boundary inside the segment range.
    if (segment.block_last_row_ids.front() < segment.first_row_id)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy posting list cursor: the first block of segment {} ends at row id {} before the segment starts at row id {}",
            segment_idx, segment.block_last_row_ids.front(), segment.first_row_id);
    }

    if (segment.block_last_row_ids.back() != segment_range.end)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy posting list cursor: segment {} ends at row id {} while its row range is [{}, {}]",
            segment_idx, segment.block_last_row_ids.back(), segment_range.begin, segment_range.end);
    }

    for (size_t i = 0; i < num_blocks; ++i)
    {
        UInt64 v = 0;
        readVarUInt(v, *data_buffer);
        segment.block_offsets[i] = v;

        if (segment.block_offsets[i] >= payload_bytes)
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted data in lazy posting list cursor: block_offsets[{}] = {} is outside payload of {} bytes",
                i, segment.block_offsets[i], payload_bytes);
        }

        if (i > 0 && segment.block_offsets[i] <= segment.block_offsets[static_cast<ssize_t>(i) - 1])
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted data in lazy posting list cursor: block_offsets not strictly monotonic at block {}: previous = {}, current = {}",
                i, segment.block_offsets[static_cast<ssize_t>(i) - 1], segment.block_offsets[i]);
        }
    }

    segment.block_count = num_blocks;
    segment.tail_size = segment.doc_count % IPostingListBlockCodec::BLOCK_SIZE;
    return segment;
}

void PostingListCursor::decodeBlock(size_t block_idx)
{
    ++stats.blocks_decoded;

    const auto & segment = *current_segment;
    chassert(block_idx < segment.block_count);
    current_block = block_idx;

    /// Determine the base doc_id for delta decoding.
    /// For the first block, use the segment's first_row_id (already in last_decoded_doc_id
    /// if this is the first block decoded in sequence). For arbitrary seeks, we need to
    /// figure out the correct base from the previous block's last_row_id.
    if (block_idx == 0)
    {
        /// First block decodes from the segment's first row id.
        last_decoded_doc_id = segment.first_row_id;
    }
    else
    {
        last_decoded_doc_id = segment.block_last_row_ids[block_idx - 1];
    }

    /// Determine block element count: a full block, or `tail_size` for the last block.
    size_t count = IPostingListBlockCodec::BLOCK_SIZE;
    if (block_idx == segment.block_count - 1 && segment.tail_size > 0)
        count = segment.tail_size;

    /// `buildPostingSegment` checked that the block offsets are inside the payload and strictly increasing,
    /// so every block has a non-empty span.
    const size_t payload_offset = static_cast<size_t>(segment.block_offsets[block_idx]);
    const size_t next_offset = (block_idx + 1 < segment.block_count)
        ? static_cast<size_t>(segment.block_offsets[block_idx + 1])
        : segment.payload_buffer.size();
    chassert(payload_offset < next_offset && next_offset <= segment.payload_buffer.size());

    std::span<const std::byte> block_data(
        reinterpret_cast<const std::byte *>(segment.payload_buffer.data() + payload_offset),
        next_offset - payload_offset);

    std::span<uint32_t> out_span(decoded_values, count);
    chassert(block_codec && block_codec->type() == segment.codec_type);

    /// The block span comes from the Index Section offsets and must be consumed in full.
    const size_t expected_bytes = block_data.size();
    /// The block codec also checks that the row ids strictly increase.
    const size_t consumed_bytes = block_codec->decodeBlock(block_data, count, out_span, last_decoded_doc_id, /*is_first_block=*/ block_idx == 0);

    if (consumed_bytes != expected_bytes)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy posting list cursor: block {} consumed {} bytes but its "
            "Index Section span is {} bytes",
            block_idx, consumed_bytes, expected_bytes);

    last_decoded_doc_id = count > 0 ? decoded_values[count - 1] : last_decoded_doc_id;

    /// The decoded block must end at the row id the Index Section claims for it: `advance` and the skip
    /// heuristics position by `block_last_row_ids`, and the next block decodes its deltas from it.
    if (last_decoded_doc_id != segment.block_last_row_ids[block_idx])
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in lazy posting list cursor: block {} ends at row id {} while its Index Section entry is {}",
            block_idx, last_decoded_doc_id, segment.block_last_row_ids[block_idx]);
    }

    decoded_count = count;
    index = 0;
    row_in_block = 0;
}

/// Lower bound by galloping search: cheap when the answer is close to `first`, which is the common
/// case for a cursor advancing over dense posting lists, and O(log n) otherwise.
static const uint32_t * gallopingLowerBound(const uint32_t * first, const uint32_t * last, uint32_t target)
{
    const size_t size = static_cast<size_t>(last - first);
    if (size == 0 || *first >= target)
        return first;

    size_t bound = 1;
    while (bound < size && first[bound] < target)
        bound *= 2;

    /// first[bound / 2] < target, so the answer is in (bound / 2, bound], clamped to the range.
    return std::lower_bound(first + bound / 2 + 1, first + std::min(bound + 1, size), target);
}

void PostingListCursor::advance(uint32_t target)
{
    ++stats.advance_count;

    if (!is_valid)
        return;

    if (coarse_shift == 0)
    {
        advanceStored(target);
        return;
    }

    /// The current row of the current block is already at the target.
    if (index < decoded_count && value() >= target)
        return;

    const uint32_t block_target = target >> coarse_shift;
    advanceStored(block_target);

    if (is_valid)
        row_in_block = decoded_values_ptr[index] == block_target ? (target & coarse_mask) : 0;
}

void PostingListCursor::advanceStored(uint32_t target)
{
    /// The target lies within the decoded block: the common case of a leapfrog over dense posting lists.
    if (index < decoded_count && target <= decoded_values_ptr[decoded_count - 1])
    {
        const auto * it = gallopingLowerBound(decoded_values_ptr + index, decoded_values_ptr + decoded_count, target);
        index = static_cast<size_t>(it - decoded_values_ptr);
        return;
    }

    /// An embedded list is a single decoded block, and the target is past its last doc_id.
    if (is_embedded)
    {
        index = decoded_count;
        is_valid = false;
        return;
    }

    /// Try current segment first.
    if (current_segment && target <= static_cast<uint32_t>(info->getStoredRange(current_segment_idx).end))
    {
        if (advanceImpl(target))
            return;
    }

    /// Binary search across segments.
    size_t start = current_segment ? current_segment_idx + 1 : 0;
    const auto * it = std::lower_bound(
        info->ranges.begin() + start, info->ranges.end(), static_cast<size_t>(target),
        [shift = coarse_shift](const RowsRange & range, size_t t) { return (range.end >> shift) < t; });

    for (size_t i = static_cast<size_t>(it - info->ranges.begin()); i < total_segments; ++i)
    {
        prepareSegment(i);
        if (advanceImpl(target))
            return;
    }

    is_valid = false;
}

bool PostingListCursor::advanceImpl(uint32_t target)
{
    /// The target is past the read position, so the search resumes from the current block.
    const auto & block_last_row_ids = current_segment->block_last_row_ids;
    const auto * blocks_end = block_last_row_ids.data() + current_segment->block_count;
    const auto * it = gallopingLowerBound(block_last_row_ids.data() + current_block, blocks_end, target);

    if (it == blocks_end)
        return false;

    size_t j = static_cast<size_t>(it - block_last_row_ids.data());

    if (j != current_block || decoded_count == 0)
        decodeBlock(j);

    /// Search within the decoded packed block.
    const auto * found_it = gallopingLowerBound(decoded_values_ptr, decoded_values_ptr + decoded_count, target);
    if (found_it != decoded_values_ptr + decoded_count)
    {
        index = static_cast<size_t>(found_it - decoded_values_ptr);
        return true;
    }

    return false;
}

void PostingListCursor::next()
{
    if (!is_valid)
        return;

    /// The next row of the current block of a coarse posting list.
    if (row_in_block != coarse_mask)
    {
        ++row_in_block;
        return;
    }
    row_in_block = 0;

    if (++index < decoded_count)
        return;

    if (is_embedded)
    {
        is_valid = false;
        return;
    }

    ++current_block;
    chassert(current_segment);

    if (current_block < current_segment->block_count)
    {
        decodeBlock(current_block);
        return;
    }

    /// Current segment exhausted — advance to next one.
    size_t next_segment = current_segment_idx + 1;
    if (next_segment >= total_segments)
    {
        is_valid = false;
        return;
    }

    prepareSegment(next_segment);
    decodeBlock(0);
}

/// Scatter-write into `out` for doc_ids in values[begin..length).
/// PadOp::Or assigns 1, PadOp::And increments the counter.
namespace
{

/// Iterator to the first row_id >= row_offset + num_rows. Returns `end` directly when the
/// exclusive bound exceeds UInt32::max — saturating would drop a match at the boundary.
inline const uint32_t * findRowRangeEnd(const uint32_t * begin, const uint32_t * end, size_t row_offset, size_t num_rows)
{
    size_t exclusive_end = row_offset + num_rows;
    if (exclusive_end > std::numeric_limits<uint32_t>::max() || begin == end || *(end - 1) < exclusive_end)
        return end;

    return gallopingLowerBound(begin, end, static_cast<uint32_t>(exclusive_end));
}

template <PadOp op>
inline void padColumn(UInt8 * __restrict out, const uint32_t * values, size_t row_begin, size_t begin, size_t end)
{
    for (size_t i = begin; i < end; ++i)
    {
        size_t relative = values[i] - row_begin;
        if constexpr (op == PadOp::Or)
            out[relative] = 1;
        else
            ++out[relative];
    }
}

/// Apply the padding op to a contiguous, fully-dense output region (every row in it is a match):
///   PadOp::Or  — set every byte to 1;
///   PadOp::And — increment every counter.
template <PadOp op>
inline void padDenseRange(UInt8 * __restrict out, size_t count)
{
    if constexpr (op == PadOp::Or)
    {
        memset(out, 1, count);
    }
    else
    {
        for (size_t i = 0; i < count; ++i)
            ++out[i];
    }
}

/// Whether the output region [data, data + count) needs no contribution
/// from this posting list and the whole segment/block can be skipped:
///   PadOp::Or  — no byte is zero: every row is already set;
///   PadOp::And — no counter equals `num_applied`: so no row can reach count == n and incrementing is pointless.
template <PadOp op>
inline bool canSkipRegion(const UInt8 * data, size_t count, UInt8 num_applied)
{
    const int value = op == PadOp::Or ? 0 : num_applied;
    return memchr(data, value, count) == nullptr;
}

} // anonymous namespace

PostingsApplyWindow PostingListCursor::linearOr(UInt8 * data, size_t row_offset, size_t num_rows)
{
    requireRowOffsetRepresentable(row_offset);

    if (is_embedded)
        return linearEmbedded<PadOp::Or>(data, row_offset, num_rows);

    if (coarse_shift != 0)
        return linearSegments<PadOp::Or, true>(data, row_offset, num_rows, 0);

    return linearSegments<PadOp::Or, false>(data, row_offset, num_rows, 0);
}

PostingsApplyWindow PostingListCursor::linearAnd(UInt8 * data, size_t row_offset, size_t num_rows, UInt8 num_applied)
{
    requireRowOffsetRepresentable(row_offset);

    if (is_embedded)
        return linearEmbedded<PadOp::And>(data, row_offset, num_rows);

    if (coarse_shift != 0)
        return linearSegments<PadOp::And, true>(data, row_offset, num_rows, num_applied);

    return linearSegments<PadOp::And, false>(data, row_offset, num_rows, num_applied);
}

/// With `coarse`, the segment and block metadata hold block ids, which are converted to rows for the window:
/// a block of stored values [first, last] covers the rows [first << coarse_shift, ((last + 1) << coarse_shift) - 1].
template <PadOp op, bool coarse>
PostingsApplyWindow PostingListCursor::linearSegments(UInt8 * data, size_t row_offset, size_t num_rows, UInt8 num_applied)
{
    PostingsApplyWindow window;

    if (info->ranges.empty() || total_segments == 0)
        return window;

    const UInt8 shift = coarse ? coarse_shift : 0;
    const size_t window_end = row_offset + num_rows;
    /// The stored value of the first row of the window.
    const uint32_t stored_offset = static_cast<uint32_t>(row_offset >> shift);

    for (size_t i = current_segment_idx; i < total_segments; ++i)
    {
        size_t seg_begin = info->ranges[i].begin;
        size_t seg_end = info->ranges[i].end;

        if (row_offset > seg_end)
            continue;

        if (window_end <= seg_begin)
            break;

        const size_t seg_stored_begin = seg_begin >> shift;
        const size_t seg_stored_span = (seg_end >> shift) - seg_stored_begin + 1;
        size_t seg_clip_begin = std::max(seg_begin, row_offset);
        size_t seg_clip_end = std::min(seg_end + 1, window_end);
        chassert(seg_clip_begin < seg_clip_end);
        size_t seg_clip_offset = seg_clip_begin - row_offset;
        size_t seg_clip_count = seg_clip_end - seg_clip_begin;

        /// Segment-level skip. If the output region for this segment is already resolved
        /// (all-ones for OR, no surviving row for AND), skip entirely — saving the I/O cost of prepareSegment.
        if (canSkipRegion<op>(data + seg_clip_offset, seg_clip_count, num_applied))
        {
            ++stats.segments_skipped_resolved;
            continue;
        }

        /// Skip re-preparing the segment if it is already loaded.
        if (i != current_segment_idx || !current_segment)
            prepareSegment(i);

        /// Dense segment shortcut.
        /// If every row in the segment range has a posting,
        /// pad the whole clipped range at once instead of decoding blocks.
        if (current_segment->doc_count == seg_stored_span)
        {
            ++stats.segments_skipped_dense;
            padDenseRange<op>(data + seg_clip_offset, seg_clip_count);
            window.extend(seg_clip_begin, seg_clip_end);
            continue;
        }

        /// Decode all blocks in this segment that overlap with [row_offset, row_offset + num_rows).
        /// The windows come in ascending order, so the search for the first block resumes from the last
        /// decoded block when that block still lies before the window, instead of bisecting the whole segment.
        const auto & block_last_row_ids = current_segment->block_last_row_ids;
        const size_t block_count = current_segment->block_count;
        const size_t block_begin = (current_block > 0 && block_last_row_ids[current_block - 1] < stored_offset) ? current_block : 0;

        const auto * first_block_it = gallopingLowerBound(
            block_last_row_ids.data() + block_begin,
            block_last_row_ids.data() + block_count,
            stored_offset);

        const size_t first_block_idx = static_cast<size_t>(first_block_it - block_last_row_ids.data());

        for (size_t block_idx = first_block_idx; block_idx < block_count; ++block_idx)
        {
            if (block_idx > 0 && block_last_row_ids[block_idx - 1] == std::numeric_limits<uint32_t>::max())
            {
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "Corrupted data in lazy posting list cursor: previous block_last_row_id is UInt32::max "
                    "at block {}, computing block_first would overflow", block_idx);
            }

            const size_t block_stored_first = (block_idx == 0) ? seg_stored_begin : (block_last_row_ids[block_idx - 1] + 1);
            const size_t block_stored_last = block_last_row_ids[block_idx];
            const size_t block_first = block_stored_first << shift;
            /// The row after the last row of the block.
            const size_t block_rows_end = (block_stored_last + 1) << shift;
            chassert(block_rows_end > row_offset);

            if (block_first >= window_end)
                break;

            const size_t block_clip_begin = std::max(block_first, row_offset);
            const size_t block_clip_end = std::min(block_rows_end, window_end);
            chassert(block_clip_begin < block_clip_end);
            size_t block_clip_offset = block_clip_begin - row_offset;
            size_t block_clip_count = block_clip_end - block_clip_begin;

            /// Block-level skip (same resolved-region test as the segment-level one, per block).
            if (canSkipRegion<op>(data + block_clip_offset, block_clip_count, num_applied))
            {
                ++stats.blocks_skipped_resolved;
                continue;
            }

            /// Dense block shortcut. A block whose stored values are consecutive covers its whole row range,
            /// so the clipped range is padded at once instead of decoding the block.
            const bool is_tail_block = block_idx + 1 == block_count && current_segment->tail_size > 0;
            const size_t block_size = is_tail_block ? current_segment->tail_size : IPostingListBlockCodec::BLOCK_SIZE;

            if (block_stored_last - block_stored_first + 1 == block_size)
            {
                ++stats.blocks_skipped_dense;
                padDenseRange<op>(data + block_clip_offset, block_clip_count);
                window.extend(block_clip_begin, block_clip_end);
                continue;
            }

            /// A block that straddles two consecutive windows is still decoded from the previous call.
            if (block_idx != current_block || decoded_count == 0)
                decodeBlock(block_idx);

            PostingsApplyWindow written;
            if constexpr (coarse)
            {
                written = linearDecodedCoarse<op>(data, row_offset, num_rows);
            }
            else
            {
                /// A whole block in the window needs no search for its range.
                if (index == 0 && block_first >= row_offset && block_clip_end == block_rows_end)
                {
                    padColumn<op>(data, decoded_values_ptr, row_offset, 0, decoded_count);
                    index = decoded_count;
                    window.extend(decoded_values_ptr[0], block_rows_end);
                    continue;
                }

                written = linearDecoded<op>(data, row_offset, num_rows);
            }

            /// No doc_ids of this block fall into the window. The block has a doc_id >= row_offset (`block_last`),
            /// so that doc_id is past the window, and so is everything in the following blocks and segments.
            if (written.empty())
                return window;

            window.extend(written.begin, written.end);
        }
    }

    return window;
}

template <PadOp op>
PostingsApplyWindow PostingListCursor::linearEmbedded(UInt8 * data, size_t row_offset, size_t num_rows)
{
    if (decoded_count == 0)
        return {};

    /// Dense shortcut: if every stored value in the range is in the posting list,
    /// pad the entire clipped region of their rows at once without binary search.
    chassert(shared_values != nullptr);
    size_t embedded_begin = static_cast<UInt64>(shared_values->front());
    size_t embedded_end = static_cast<UInt64>(shared_values->back());
    size_t range_span = embedded_end - embedded_begin + 1;

    if (decoded_count == range_span)
    {
        size_t clip_begin = std::max(embedded_begin << coarse_shift, row_offset);
        size_t clip_end = std::min((embedded_end + 1) << coarse_shift, row_offset + num_rows);

        if (clip_begin < clip_end)
        {
            ++stats.segments_skipped_dense;
            padDenseRange<op>(data + (clip_begin - row_offset), clip_end - clip_begin);
            return {clip_begin, clip_end};
        }
    }

    if (coarse_shift != 0)
        return linearDecodedCoarse<op>(data, row_offset, num_rows);

    return linearDecoded<op>(data, row_offset, num_rows);
}

template <PadOp op>
PostingsApplyWindow PostingListCursor::linearDecoded(UInt8 * data, size_t row_offset, size_t num_rows)
{
    /// The windows come in ascending order: resume the search from the read position when it still lies
    /// before the window, and leave it at the first doc_id past the window for the next scan.
    chassert(index <= decoded_count);
    const size_t search_from = (index > 0 && decoded_values_ptr[index - 1] < row_offset) ? index : 0;
    const auto * begin_it = gallopingLowerBound(decoded_values_ptr + search_from, decoded_values_ptr + decoded_count, static_cast<uint32_t>(row_offset));
    const auto * end_it = findRowRangeEnd(begin_it, decoded_values_ptr + decoded_count, row_offset, num_rows);

    size_t begin_idx = static_cast<size_t>(begin_it - decoded_values_ptr);
    size_t end_idx = static_cast<size_t>(end_it - decoded_values_ptr);
    index = end_idx;

    if (begin_idx == end_idx)
        return {};

    padColumn<op>(data, decoded_values_ptr, row_offset, begin_idx, end_idx);
    return {decoded_values_ptr[begin_idx], static_cast<size_t>(decoded_values_ptr[end_idx - 1]) + 1};
}

template <PadOp op>
PostingsApplyWindow PostingListCursor::linearDecodedCoarse(UInt8 * data, size_t row_offset, size_t num_rows)
{
    chassert(index <= decoded_count);
    row_in_block = 0;
    const size_t window_end = row_offset + num_rows;
    const uint32_t first_block = static_cast<uint32_t>(row_offset >> coarse_shift);

    /// Blocks that start before the end of the window, and the first of them that ends after it.
    const size_t last_block = (window_end - 1) >> coarse_shift;
    const size_t next_window_block = window_end >> coarse_shift;

    const size_t search_from = (index > 0 && decoded_values_ptr[index - 1] < first_block) ? index : 0;
    size_t i = static_cast<size_t>(
        gallopingLowerBound(decoded_values_ptr + search_from, decoded_values_ptr + decoded_count, first_block) - decoded_values_ptr);

    PostingsApplyWindow written;
    while (i < decoded_count && decoded_values_ptr[i] <= last_block)
    {
        /// Adjacent blocks are padded as one range of rows.
        size_t run_end = i + 1;
        while (run_end < decoded_count && decoded_values_ptr[run_end] == decoded_values_ptr[run_end - 1] + 1
            && decoded_values_ptr[run_end] <= last_block)
            ++run_end;

        const size_t rows_begin = std::max(static_cast<size_t>(decoded_values_ptr[i]) << coarse_shift, row_offset);
        const size_t rows_end = std::min((static_cast<size_t>(decoded_values_ptr[run_end - 1]) + 1) << coarse_shift, window_end);

        /// The clamps keep the range inside the window unless it is empty. `decodeBlock` checks only the last value of
        /// a block, so a block id of a corrupted block that is below the window makes it inverted.
        if (rows_begin >= rows_end)
        {
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Corrupted data in lazy posting list cursor: block ids of block {} are not strictly increasing", current_block);
        }

        padDenseRange<op>(data + (rows_begin - row_offset), rows_end - rows_begin);
        written.extend(rows_begin, rows_end);
        i = run_end;
    }

    /// A block that ends after the window is applied again by the next window.
    index = (i > 0 && decoded_values_ptr[i - 1] >= next_window_block) ? i - 1 : i;
    return written;
}

namespace
{

bool intersectLeapfrog(UInt8 * out, const std::vector<PostingListCursor *> & cursors, size_t row_offset, size_t effective_end)
{
    bool found = false;
    leapfrogIntersect(cursors, effective_end, [&](uint32_t doc)
    {
        out[doc - row_offset] = 1;
        found = true;
    });
    return found;
}

/// Brute-force intersection via bitmap counting. The cursors are sorted by ascending cardinality.
/// First cursor sets bits (linearOr), remaining cursors increment counters (linearAnd),
/// then a final pass converts count == n into 1, everything else into 0.
/// `out` must be passed with all-zero bytes. Returns false only if no byte of `out` is set.
/// May return true when no row survives the final pass.
bool intersectBruteForce(UInt8 * out, const std::vector<PostingListCursor *> & cursors, size_t row_offset, size_t num_rows, LazyPostingsStats & stats)
{
    const PostingsApplyWindow first = cursors[0]->linearOr(out, row_offset, num_rows);

    if (first.empty())
    {
        ++stats.brute_force_early_exits;
        return false;
    }

    PostingsApplyWindow window = first;

    for (size_t i = 1; i < cursors.size(); ++i)
    {
        PostingsApplyWindow written = cursors[i]->linearAnd(out + (window.begin - row_offset), window.begin, window.end - window.begin, static_cast<UInt8>(i));

        if (written.empty())
        {
            ++stats.brute_force_early_exits;
            memset(out + (first.begin - row_offset), 0, first.end - first.begin);
            return false;
        }

        chassert(written.begin >= window.begin && written.end <= window.end);
        window = written;
    }

    if (cursors.size() > 1)
    {
        chassert(cursors.size() < 256);

        UInt8 * __restrict row_counts = out + (first.begin - row_offset);
        const size_t count = first.end - first.begin;
        const UInt8 target = static_cast<UInt8>(cursors.size());

        /// The compiler vectorizes and unrolls this loop.
        for (size_t i = 0; i < count; ++i)
            row_counts[i] = (row_counts[i] == target);
    }

    return true;
}

} // anonymous namespace

void sortCursorsForUnion(std::vector<PostingListCursor *> & cursors)
{
    std::ranges::stable_sort(cursors,
        [](const PostingListCursor * a, const PostingListCursor * b)
        { return a->density() > b->density(); });
}

void sortCursorsForIntersection(std::vector<PostingListCursor *> & cursors)
{
    std::ranges::sort(cursors,
        [](const PostingListCursor * a, const PostingListCursor * b)
        { return a->cardinality() < b->cardinality(); });
}

TextIndexPostingsIntersectionAlgorithm chooseIntersectionAlgorithm(const std::vector<PostingListCursor *> & cursors, TextIndexPostingsIntersectionAlgorithm algorithm)
{
    const size_t n = cursors.size();
    bool use_brute_force = algorithm == TextIndexPostingsIntersectionAlgorithm::BruteForce;

    /// `Auto` picks leapfrog only where it can skip whole packed blocks of the densest list.
    /// A block of that list spans about `BLOCK_SIZE / max_density` rows.
    /// Over that span, the sparsest list has about `min_density * BLOCK_SIZE / max_density` postings.
    /// Once that reaches one, leapfrog decodes every block anyway and only adds a search per posting
    /// on top of the brute-force counting pass.
    if (algorithm == TextIndexPostingsIntersectionAlgorithm::Auto)
    {
        double min_density = std::numeric_limits<double>::max();
        double max_density = 0.0;

        for (size_t i = 0; i < n; ++i)
        {
            min_density = std::min(min_density, cursors[i]->density());
            max_density = std::max(max_density, cursors[i]->density());
        }

        use_brute_force = min_density * static_cast<double>(IPostingListBlockCodec::BLOCK_SIZE) >= max_density;
    }

    /// n < 256: brute-force uses UInt8 counters per row — would overflow with 256+ cursors.
    if (n < 256 && use_brute_force)
        return TextIndexPostingsIntersectionAlgorithm::BruteForce;

    return TextIndexPostingsIntersectionAlgorithm::Leapfrog;
}

bool lazyUnionPostingLists(
    IColumn & column,
    const std::vector<PostingListCursor *> & cursors,
    size_t column_offset,
    size_t row_offset,
    size_t num_rows)
{
    requireRowOffsetRepresentable(row_offset);

    auto & data = assert_cast<DB::ColumnUInt8 &>(column).getData();
    UInt8 * out = data.data() + column_offset;

    bool may_be_true = false;
    for (auto * cursor : cursors)
        may_be_true |= !cursor->linearOr(out, row_offset, num_rows).empty();

    return may_be_true;
}

bool lazyIntersectPostingLists(
    IColumn & column,
    const std::vector<PostingListCursor *> & cursors,
    size_t column_offset,
    size_t row_offset,
    size_t num_rows,
    TextIndexPostingsIntersectionAlgorithm algorithm,
    LazyPostingsStats & stats)
{
    const size_t n = cursors.size();
    if (n == 0)
        return false;

    requireRowOffsetRepresentable(row_offset);

    auto & data = assert_cast<DB::ColumnUInt8 &>(column).getData();
    UInt8 * __restrict out = data.data() + column_offset;
    const size_t end = row_offset + num_rows;

    if (n == 1)
    {
        return !cursors.front()->linearOr(out, row_offset, num_rows).empty();
    }
    else if (algorithm == TextIndexPostingsIntersectionAlgorithm::BruteForce)
    {
        /// The counters are `UInt8`, `chooseIntersectionAlgorithm` never picks brute force for 256+ cursors.
        if (n >= 256)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Brute-force intersection of {} posting lists would overflow its counters", n);

        ++stats.brute_force_intersections;
        return intersectBruteForce(out, cursors, row_offset, num_rows, stats);
    }
    else if (algorithm == TextIndexPostingsIntersectionAlgorithm::Leapfrog)
    {
        /// The first candidate of the window is the first doc_id of the lead in it. The other cursors are positioned
        /// at it (they may have never been positioned yet), and a cursor without doc_ids in the window ends the search.
        PostingListCursor & lead = *cursors.front();
        lead.advance(static_cast<uint32_t>(row_offset));

        if (!lead.valid() || lead.value() >= end)
            return false;

        for (size_t i = 1; i < n; ++i)
        {
            cursors[i]->advance(lead.value());
            if (!cursors[i]->valid() || cursors[i]->value() >= end)
                return false;
        }

        ++stats.leapfrog_intersections;
        return intersectLeapfrog(out, cursors, row_offset, end);
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unresolved intersection algorithm: {}", algorithm);
    }
}

}
