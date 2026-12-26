#include <Storages/MergeTree/PostingListScoringCursor.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <IO/ReadBuffer.h>

namespace ProfileEvents
{
    extern const Event TextScoreRowsScored;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

PostingListScoringCursor::PostingListScoringCursor(
    MergeTreeReaderStream & stream_,
    const TokenPostingsInfo & info_,
    const TextIndexDocLengthsReader * doc_lengths_,
    TextIndexPostingsCache * postings_cache_,
    const String & index_id_for_cache_)
    : PostingListCursor(stream_, info_, TextIndexScoringKind::BM25, postings_cache_, index_id_for_cache_)
    , doc_lengths(doc_lengths_)
{
    chassert(doc_lengths);

    /// A compressed posting list of an index with scoring always stores the weights.
    if (scoring != TextIndexScoringKind::BM25)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted data in text index: compressed posting list of a scoring index has no weights");
}

PostingListScoringCursor::PostingListScoringCursor(std::shared_ptr<const ScoringPostings> scoring_postings_, const TextIndexDocLengthsReader * doc_lengths_)
    : PostingListCursor(PaddedPODArrayPtr(scoring_postings_, &scoring_postings_->row_ids))
    , doc_lengths(doc_lengths_)
    , embedded_scoring_postings(std::move(scoring_postings_))
{
    chassert(doc_lengths);
    chassert(embedded_scoring_postings->term_frequencies.size() == decoded_count);
}

UInt32 PostingListScoringCursor::termFrequency() const
{
    chassert(index < decoded_count);
    return is_embedded ? embedded_scoring_postings->term_frequencies[index] : decoded_tfs[index];
}

UInt8 PostingListScoringCursor::documentLengthByte() const
{
    chassert(doc_lengths && value() < doc_lengths->numDocs());
    return doc_lengths->getByte(value());
}

void PostingListScoringCursor::seekBlock(uint32_t doc_id)
{
    if (is_embedded)
        return;

    chassert(current_segment);

    /// Binary-search `block_last_row_ids` for the first block whose last row id is >= `doc_id`.
    const auto & block_last_row_ids = current_segment->block_last_row_ids;
    const auto * it = std::lower_bound(block_last_row_ids.begin(), block_last_row_ids.end(), doc_id);
    chassert(it != block_last_row_ids.end());
    current_block = static_cast<size_t>(it - block_last_row_ids.begin());
}

void PostingListScoringCursor::prepareSegment(size_t segment_idx)
{
    PostingListCursor::prepareSegment(segment_idx);

    /// A posting list is written with a single codec, so this creates the weights codec once per cursor.
    if (!weights_codec || weights_codec_type != current_segment->codec_type)
    {
        weights_codec = createPostingListWeightsCodec(current_segment->codec_type);
        weights_codec_type = current_segment->codec_type;
    }

    if (!postings_cache)
    {
        current_weights = std::make_shared<PostingListSegmentWeights>(buildSegmentWeights());
        return;
    }

    auto key = TextIndexPostingsCache::hash(
        index_id_for_cache, info->offsets[segment_idx], static_cast<UInt8>(TextIndexPostingsCacheKind::SegmentWeights));

    auto cell = postings_cache->getOrSet(key, [&]
    {
        return std::make_shared<TextIndexPostingsCacheCell>(std::make_shared<PostingListSegmentWeights>(buildSegmentWeights()));
    });

    current_weights = std::get<PostingListSegmentWeightsPtr>(cell->value);
}

PostingListSegmentWeights PostingListScoringCursor::buildSegmentWeights() const
{
    const auto & segment = *current_segment;

    /// The weights end with the arrays of the per-block `min_dl_byte` and `max_weight_minus_one`.
    const UInt64 arrays_bytes = 2 * segment.block_count;
    const UInt64 max_weights_bytes = arrays_bytes + segment.block_count * weights_codec->maxBlockBytes();

    if (segment.weights_bytes < arrays_bytes || segment.weights_bytes > max_weights_bytes)
    {
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "Corrupted data in scoring posting list cursor: weights of {} bytes are not in the range [{}, {}] for {} row ids",
            segment.weights_bytes, arrays_bytes, max_weights_bytes, segment.doc_count);
    }

    PostingListSegmentWeights weights;
    weights.buffer.resize(segment.weights_bytes);
    weights.block_offsets.resize(segment.block_count);

    stream->seekToMark({segment.weights_offset_in_file, 0});
    stream->getDataBuffer()->readStrict(reinterpret_cast<char *>(weights.buffer.data()), segment.weights_bytes);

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
            "Corrupted data in scoring posting list cursor: {} bytes are left after the weights blocks of {} row ids",
            blocks.size(), segment.doc_count);
    }

    return weights;
}

void PostingListScoringCursor::decodeBlock(size_t block_idx)
{
    PostingListCursor::decodeBlock(block_idx);

    const auto & weights = *current_weights;
    const size_t offset = weights.block_offsets[block_idx];
    const size_t next_offset = block_idx + 1 < weights.block_offsets.size() ? weights.block_offsets[block_idx + 1] : weights.blocksEnd();

    std::span<const std::byte> block_data(reinterpret_cast<const std::byte *>(weights.buffer.data() + offset), next_offset - offset);

    /// With BM25 scoring the weights are the term frequencies.
    weights_codec->decodeBlock(block_data, decoded_count, std::span<uint32_t>(decoded_tfs, decoded_count));
}

UInt8 PostingListScoringCursor::minDocumentLengthByte(size_t block_idx) const
{
    return is_embedded ? 0 : current_weights->blockMinDocumentLengthByte(block_idx);
}

UInt8 PostingListScoringCursor::maxTermFrequencyMinusOne(size_t block_idx) const
{
    return is_embedded
        ? embedded_scoring_postings->max_tf_minus_one
        : current_weights->blockMaxWeightMinusOne(block_idx);
}

UInt8 PostingListScoringCursor::segmentMinDocumentLengthByte() const
{
    return is_embedded ? 0 : current_segment->min_dl_byte;
}

UInt8 PostingListScoringCursor::segmentMaxTermFrequencyMinusOne() const
{
    return is_embedded
        ? embedded_scoring_postings->max_tf_minus_one
        : current_segment->max_weight_minus_one;
}

Float32 PostingListScoringCursor::blockMaxScore(const BM25Weight & w) const
{
    /// The embedded cursor has no `current_segment`; its single block carries the precomputed UB pair.
    chassert(is_embedded || (current_block < current_segment->block_count && current_weights));
    const size_t block_index = currentBlockIndex();

    return maxTermFrequencyMinusOne(block_index) == 255
        ? w.weight
        : w.contribution(maxTermFrequencyMinusOne(block_index) + 1, minDocumentLengthByte(block_index));
}

Float32 PostingListScoringCursor::segmentMaxScore(const BM25Weight & w) const
{
    return segmentMaxTermFrequencyMinusOne() == 255
        ? w.weight
        : w.contribution(segmentMaxTermFrequencyMinusOne() + 1, segmentMinDocumentLengthByte());
}

void scoreCursorsUnion(
    Float32 * data,
    UInt8 * matches,
    std::vector<ScoreCursor> & cursors,
    size_t row_offset,
    size_t num_rows)
{
    const size_t window_end = row_offset + num_rows;
    size_t rows_scored = 0;

    for (auto & entry : cursors)
    {
        auto & cursor = *entry.cursor;
        cursor.advance(static_cast<UInt32>(row_offset));

        while (cursor.valid() && cursor.value() < window_end)
        {
            const size_t row = cursor.value() - row_offset;
            data[row] += entry.weight->contribution(cursor.termFrequency(), cursor.documentLengthByte());
            matches[row] = 1;
            ++rows_scored;
            cursor.next();
        }
    }

    ProfileEvents::increment(ProfileEvents::TextScoreRowsScored, rows_scored);
}

void scoreCursorsIntersection(
    Float32 * data,
    UInt8 * matches,
    std::vector<ScoreCursor> & cursors,
    size_t row_offset,
    size_t num_rows)
{
    const size_t window_end = row_offset + num_rows;
    size_t rows_scored = 0;

    size_t target = row_offset;
    while (target < window_end)
    {
        /// Leapfrog: raise `agreed` until every cursor sits exactly on it (an intersection row) or some cursor is exhausted.
        bool aligned = false;
        size_t agreed = target;

        while (!aligned)
        {
            aligned = true;

            for (auto & entry : cursors)
            {
                auto & cursor = *entry.cursor;
                cursor.advance(static_cast<UInt32>(agreed));

                if (!cursor.valid())
                {
                    ProfileEvents::increment(ProfileEvents::TextScoreRowsScored, rows_scored);
                    return;
                }

                if (cursor.value() > agreed)
                {
                    agreed = cursor.value();
                    aligned = false;
                }
            }
        }

        if (agreed >= window_end)
            break;

        Float32 score = 0;
        for (const auto & entry : cursors)
            score += entry.weight->contribution(entry.cursor->termFrequency(), entry.cursor->documentLengthByte());

        data[agreed - row_offset] = score;
        matches[agreed - row_offset] = 1;
        ++rows_scored;
        target = agreed + 1;
    }

    ProfileEvents::increment(ProfileEvents::TextScoreRowsScored, rows_scored);
}

}
