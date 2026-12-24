#include <Processors/QueryPlan/ReadFromTextIndexCount.h>
#include <Common/VectorWithMemoryTracking.h>

#include <AggregateFunctions/AggregateFunctionCount.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/IPostingListCodec.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/PostingListCursor.h>
#include <Storages/MergeTree/TextIndexAnalyzer.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Storages/MergeTree/TextIndexPhraseSearch.h>
#include <Storages/MergeTree/TextIndexUtils.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>

namespace DB
{

namespace Setting
{
    extern const SettingsTextIndexPostingListApplyMode text_index_posting_list_apply_mode;
    extern const SettingsTextIndexPostingsIntersectionAlgorithm text_index_postings_intersection_algorithm;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int QUERY_WAS_CANCELLED;
}

namespace
{

/// The number of postings in the rows of `range`.
UInt64 countInRange(const PostingList & postings, const RowsRange & range)
{
    UInt64 up_to_end = postings.rank(static_cast<UInt32>(range.end));
    UInt64 before_begin = range.begin == 0 ? 0 : postings.rank(static_cast<UInt32>(range.begin - 1));
    return up_to_end - before_begin;
}

/// The postings in the rows of `range`, without copying the other postings.
PostingList clipToRange(const PostingList & postings, const RowsRange & range)
{
    if (postings.isEmpty() || (range.begin <= postings.minimum() && postings.maximum() <= range.end))
        return postings;

    PostingList range_postings;
    range_postings.addRange(range.begin, static_cast<UInt64>(range.end) + 1);
    return range_postings & postings;
}

/// The rows of the selected ranges of a part in the rows of `range`.
size_t countSelectedRows(const RangesInDataPart & part, const RowsRange & range)
{
    const auto & index_granularity = *part.data_part->index_granularity;
    size_t rows = 0;

    for (const auto & mark_range : part.ranges)
    {
        size_t begin = std::max(index_granularity.getMarkStartingRow(mark_range.begin), range.begin);
        size_t end = std::min(index_granularity.getMarkStartingRow(mark_range.end), range.end + 1);
        if (begin < end)
            rows += end - begin;
    }

    return rows;
}

/// Reads a token's posting blocks from the postings stream.
template <typename CheckCancelledCallback>
class PostingBlockReader
{
public:
    PostingBlockReader(
        MergeTreeReaderStream & postings_stream_,
        MergeTreeIndexDeserializationState & state_,
        PostingsSerialization & serialization_,
        const String & index_id_,
        const CheckCancelledCallback & check_cancelled_)
        : postings_stream(postings_stream_)
        , state(state_)
        , serialization(serialization_)
        , index_id(index_id_)
        , check_cancelled(check_cancelled_)
    {
    }

    /// The postings of the token in the rows of `range`.
    [[nodiscard]] PostingList read(const TokenPostingsInfo & token_info, const RowsRange & range) const
    {
        const auto & embedded = token_info.embedded_postings;
        if (!embedded.empty())
            return clipToRange(PostingList(embedded.size(), embedded.data()), range);

        PostingList postings;
        for (size_t block_idx : token_info.getBlocksToRead(range))
        {
            check_cancelled();

            auto block = MergeTreeIndexGranuleText::readPostingsBlock(
                postings_stream, state, token_info, block_idx, serialization, index_id);

            if (!block)
                continue;

            /// A block of a sparse token can span many slices, so only the postings in `range` are copied from it.
            const auto & block_range = token_info.ranges[block_idx];
            if (block_range.begin >= range.begin && block_range.end <= range.end)
                postings |= *block;
            else
                postings |= clipToRange(*block, range);
        }
        return postings;
    }

    /// The candidates that are among the postings of the token.
    [[nodiscard]] PostingList intersect(const TokenPostingsInfo & token_info, const PostingList & candidates) const
    {
        PostingList result;
        forEachBlockWithCandidates(token_info, candidates, [&](const PostingList & block) { result |= candidates & block; });
        return result;
    }

    /// The number of the candidates that are among the postings of the token. Nothing is copied from the postings.
    [[nodiscard]] UInt64 countIntersection(const TokenPostingsInfo & token_info, const PostingList & candidates) const
    {
        UInt64 count = 0;
        forEachBlockWithCandidates(token_info, candidates, [&](const PostingList & block) { count += candidates.and_cardinality(block); });
        return count;
    }

private:
    /// The blocks are not copied, because a block of a sparse token can span many slices.
    template <typename Callback>
    void forEachBlockWithCandidates(const TokenPostingsInfo & token_info, const PostingList & candidates, Callback && callback) const
    {
        const auto & embedded = token_info.embedded_postings;
        if (!embedded.empty())
        {
            callback(PostingList(embedded.size(), embedded.data()));
            return;
        }

        for (size_t block_idx : token_info.getBlocksToRead(RowsRange(candidates.minimum(), candidates.maximum())))
        {
            check_cancelled();

            if (countInRange(candidates, token_info.ranges[block_idx]) == 0)
                continue;

            auto block = MergeTreeIndexGranuleText::readPostingsBlock(
                postings_stream, state, token_info, block_idx, serialization, index_id);

            if (block)
                callback(*block);
        }
    }

    MergeTreeReaderStream & postings_stream;
    MergeTreeIndexDeserializationState & state;
    PostingsSerialization & serialization;
    const String & index_id;
    const CheckCancelledCallback & check_cancelled;
};

/// The rows of a window of the byte filter to which the posting-list cursors are applied.
constexpr size_t cursor_window_rows = 65536;

/// Counts the rows matched by the posting-list cursors in `range`, without materializing the postings.
/// The cursors are applied window by window to a reusable byte filter, the same way the lazy reader fills its columns.
template <typename CheckCancelledCallback>
UInt64 countWithCursors(
    const VectorWithMemoryTracking<PostingListCursorPtr> & cursors,
    TextSearchMode search_mode,
    TextIndexPostingsIntersectionAlgorithm intersection_algorithm,
    const RowsRange & range,
    const CheckCancelledCallback & check_cancelled)
{
    std::vector<PostingListCursor *> sorted_cursors; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- the `PostingListCursor` functions take std::vector
    sorted_cursors.reserve(cursors.size());

    for (const auto & cursor : cursors)
        sorted_cursors.push_back(cursor.get());

    if (search_mode == TextSearchMode::Any)
    {
        sortCursorsForUnion(sorted_cursors);
    }
    else
    {
        sortCursorsForIntersection(sorted_cursors);
        intersection_algorithm = chooseIntersectionAlgorithm(sorted_cursors, intersection_algorithm);
    }

    LazyPostingsStats stats;
    auto filter = ColumnUInt8::create();
    auto & filter_data = filter->getData();
    UInt64 count = 0;

    for (size_t row_offset = range.begin; row_offset <= range.end; row_offset += cursor_window_rows)
    {
        check_cancelled();

        const size_t num_rows = std::min(cursor_window_rows, range.end - row_offset + 1);
        filter_data.clear();
        filter_data.resize_fill(num_rows, 0);

        const bool may_be_true = search_mode == TextSearchMode::Any
            ? lazyUnionPostingLists(*filter, sorted_cursors, 0, row_offset, num_rows)
            : lazyIntersectPostingLists(*filter, sorted_cursors, 0, row_offset, num_rows, intersection_algorithm, stats);

        if (may_be_true)
            count += countBytesInFilter(filter_data);
    }

    return count;
}

/// Counts the rows of the chunks in `slice` of a part holding the phrase by adding up the per-chunk results,
/// which the reader caches too. Like the reader, it matches nothing in a part without positions.
template <typename CheckCancelledCallback>
UInt64 countPhraseInPart(
    const MergeTreeIndexGranuleText & granule,
    const MergeTreeIndexFormat & index_format,
    const IMergeTreeDataPartInfoForReader & part_info,
    const ReadFromTextIndexCount::ResolvedQuery & resolved,
    const MergeTreeReaderSettings & reader_settings,
    const RowsRange & slice,
    const CheckCancelledCallback & check_cancelled)
{
    const auto & index = *resolved.index.index;
    const auto & search_query = *resolved.query;
    const auto & analyzer = granule.getAnalyzer();
    const auto & query_builder = analyzer.getQueryBuilder(search_query);

    const auto positions_file = TextIndexPositionsFile::find(index, index_format, part_info, reader_settings);
    if (!positions_file || query_builder.is_failed)
        return 0;

    auto phrase = TextIndexPhraseTokens::resolve(analyzer.getAllTokenInfos(), search_query.getPhraseTokens());
    if (!phrase)
        return 0;

    /// Every row holding the only token matches. The count of the whole part is reported by the slice at its beginning.
    if (phrase->term_to_unique.size() == 1)
        return slice.begin == 0 ? phrase->unique_infos.front()->cardinality : 0;

    const auto substreams = index.getSubstreams();
    TextIndexPostingsStreams postings_streams;
    auto postings_serialization = PostingsSerialization(
        PostingListCodecFactory::createPostingListCodec(granule.getPostingsCodecType()),
        granule.getSerializationVersion(),
        granule.getScoringKind());

    const TextIndexPhraseSources sources
    {
        .granule = granule,
        .postings_streams = postings_streams,
        .make_postings_stream = [&](const TokenPostingsInfo & token_info)
        {
            return makeTextIndexPostingsStream(part_info, index.getFileName(), substreams[2], reader_settings, token_info);
        },
        .postings_serialization = postings_serialization,
        .postings_cache = resolved.condition->postingsCache().get(),
        .positions_file = *positions_file,
    };

    std::shared_ptr<TextIndexPhraseStream> stream;
    auto get_stream = [&]() -> TextIndexPhraseStream &
    {
        if (!stream)
            stream = TextIndexPhraseStream::create(search_query, sources);
        return *stream;
    };

    /// A row outside the overlap of the tokens' rows cannot hold the phrase.
    chassert(query_builder.rows_range);
    auto rows_range = query_builder.rows_range->intersectWith(slice);
    if (!rows_range)
        return 0;

    constexpr size_t chunk_rows = TextIndexPhraseChunkMatcher::PHRASE_CACHE_CHUNK_ROWS;

    UInt64 count = 0;
    for (size_t chunk_begin = rows_range->begin - rows_range->begin % chunk_rows; chunk_begin <= rows_range->end; chunk_begin += chunk_rows)
    {
        check_cancelled();
        count += getTextIndexPhraseChunk(
            *resolved.condition->postingsCache(), granule.getIndexIdForCaches(), search_query, chunk_begin, get_stream)->size();
    }

    return count;
}

/// The text index granule of a part, shared by the slices of the part. It can hold the postings folded by the analysis
/// for the whole part, so the last slice of the part to finish releases it.
struct SharedGranule
{
    std::once_flag once;
    std::shared_ptr<const MergeTreeIndexGranuleText> granule;
    std::atomic<size_t> remaining_slices{0};
};

/// The part info and the deserialization state with which the text index of a part is read.
struct PartIndexReadState
{
    PartIndexReadState(
        const MergeTreeDataPartPtr & data_part,
        const ReadFromTextIndexCount::ResolvedQuery & resolved,
        const MergeTreeReaderSettings & reader_settings)
        : index_format(resolved.index.index->getDeserializedFormat(*data_part, resolved.index.index->getFileName()))
        , part_info(data_part, std::make_shared<AlterConversions>())
        , state{
            .version = index_format.version,
            .condition = resolved.condition.get(),
            .part_info = part_info,
            .index = *resolved.index.index,
            .readable_ranges = nullptr,
            /// The postings of one token are not needed, and the phrase search reads the postings of its tokens itself.
            .text_index_read_postings = resolved.query->getSearchMode() != TextSearchMode::Phrase && resolved.query->getTokens().size() != 1,
            .index_read_task = nullptr,
            .reader_settings = reader_settings,
        }
    {
        if (!index_format)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Text index {} is not materialized in part {}. It must have been checked at plan time",
                resolved.index.index->index.name, data_part->name);
    }

    /// `state` refers to `part_info`.
    PartIndexReadState(const PartIndexReadState &) = delete;
    PartIndexReadState & operator=(const PartIndexReadState &) = delete;

    MergeTreeIndexFormat index_format;
    LoadedMergeTreeDataPartInfoForReader part_info;
    MergeTreeIndexDeserializationState state;
};

/// Deserializes the granule of a part once for all its slices. The deserialization analyzes the tokens in the dictionary
/// and folds their small postings for the whole part.
void loadGranule(
    SharedGranule & shared_granule,
    PartIndexReadState & read_state,
    const ReadFromTextIndexCount::ResolvedQuery & resolved,
    const MergeTreeReaderSettings & reader_settings)
{
    const auto & index = *resolved.index.index;

    std::call_once(shared_granule.once, [&]
    {
        const auto substreams = index.getSubstreams();
        auto sparse_index_stream = makeTextIndexInputStream(
            read_state.part_info,
            index.getFileName(),
            substreams[0],
            reader_settings,
            /*expected_buffer_size=*/ std::nullopt);

        /// The analysis opens the index stream only on a header cache miss, and the dictionary and postings streams itself
        MergeTreeIndexInputStreams streams;
        streams[MergeTreeIndexSubstream::Type::Regular] = sparse_index_stream.get();

        auto granule_ptr = index.createIndexGranule();
        granule_ptr->deserializeBinaryWithMultipleStreams(streams, read_state.state);
        shared_granule.granule = std::dynamic_pointer_cast<const MergeTreeIndexGranuleText>(granule_ptr);
    });

    if (!shared_granule.granule)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index {} produced a granule of unexpected type", index.index.name);
}

/// Whether the slices of a single part share enough work to pay for the wider pipeline.
bool isWorthSplitting(const MergeTreeIndexGranuleText & granule, const TextSearchQuery & query)
{
    const auto & analyzer = granule.getAnalyzer();
    if (analyzer.getQueryBuilder(query).is_failed)
        return false;

    const bool is_phrase = query.getSearchMode() == TextSearchMode::Phrase;
    const auto & token_infos = analyzer.getAllTokenInfos();
    UInt64 min_cardinality = std::numeric_limits<UInt64>::max();

    for (const auto & token : is_phrase ? query.getPhraseTokens() : query.getTokens())
    {
        auto it = token_infos.find(token);
        if (it == token_infos.end())
            continue;

        /// The slices share the decoding of the compressed postings of several blocks. The analysis folds the postings
        /// of one block for the whole part for a search of tokens, and uncompressed postings are only copied.
        const auto & token_info = *it->second;
        if (token_info.offsets.size() > 1 && (token_info.header & PostingsSerialization::Flags::IsCompressed))
            return true;

        min_cardinality = std::min<UInt64>(min_cardinality, token_info.cardinality);
    }

    /// A phrase also decodes and matches the positions of its candidates, which are at most the rows of its rarest token.
    /// A single batch of candidates is matched faster than the slices are set up.
    return is_phrase && min_cardinality > TextIndexPhraseChunkMatcher::CHUNK;
}

/// Counts matching rows of one part in the row range `slice` from the text-index posting metadata, without reading rows.
/// `check_cancelled` is polled between posting blocks and tokens so a large part stays interruptible.
template <typename CheckCancelledCallback>
UInt64 computeCountForPart(
    const RangesInDataPart & part_with_ranges,
    const RowsRange & slice,
    SharedGranule & shared_granule,
    const ReadFromTextIndexCount::ResolvedQuery & resolved,
    const MergeTreeReaderSettings & reader_settings,
    const CheckCancelledCallback & check_cancelled)
{
    const auto & data_part = part_with_ranges.data_part;
    const auto & index = resolved.index;

    if (data_part->rows_count == 0)
        return 0;

    chassert(slice.begin <= slice.end && slice.end < data_part->rows_count);

    /// A phrase repeating one token, e.g. 'go go', is not a single-token count.
    const bool is_phrase = resolved.query->getSearchMode() == TextSearchMode::Phrase;

    /// A single-token count is answered directly from the dictionary cardinality, so posting list is never read.
    const bool single_token = !is_phrase && resolved.query->getTokens().size() == 1;

    PartIndexReadState read_state(data_part, resolved, reader_settings);
    auto & [index_format, part_info, state] = read_state;
    const auto substreams = index.index->getSubstreams();

    loadGranule(shared_granule, read_state, resolved, reader_settings);
    const auto & granule = shared_granule.granule;

    if (is_phrase)
        return countPhraseInPart(*granule, index_format, part_info, resolved, reader_settings, slice, check_cancelled);

    const auto & analyzer = granule->getAnalyzer();
    const auto & tokens = resolved.query->getTokens();

    /// One granule per part (GRANULARITY ignored), so the dictionary cardinality is the exact part-wide count; no posting I/O.
    /// The count of the whole part is reported by the slice at its beginning.
    if (single_token)
    {
        const auto & token_infos = analyzer.getAllTokenInfos();
        auto it = token_infos.find(tokens.front());
        return it == token_infos.end() || slice.begin != 0 ? 0 : static_cast<UInt64>(it->second->cardinality);
    }

    const auto & query_builder = analyzer.getQueryBuilder(*resolved.query);
    if (query_builder.is_failed)
        return 0;

    /// `analyzePostings` already folded the small (single-block) postings into `query_builder.postings` by search mode.
    VectorWithMemoryTracking<const TokenPostingsInfo *> tokens_to_read;
    tokens_to_read.reserve(query_builder.tokens.size());

    for (const auto & [token, token_info] : query_builder.tokens)
    {
        if (!analyzer.hasReadPostings(token))
            tokens_to_read.push_back(token_info.get());
    }

    /// The count of the whole part is reported by the slice at its beginning.
    if (tokens_to_read.empty())
        return query_builder.postings && slice.begin == 0 ? query_builder.postings->cardinality() : 0;

    const auto & settings = resolved.condition->getContext()->getSettingsRef();
    const auto search_mode = resolved.query->getSearchMode();

    /// Same conditions as the lazy mode of `MergeTreeReaderTextIndex`: cursors need the per-segment block index of compressed postings.
    const bool use_lazy_mode = settings[Setting::text_index_posting_list_apply_mode] == TextIndexPostingListApplyMode::Lazy
        && granule->getPostingsCodecType() != IPostingListCodec::Type::None
        && granule->getSerializationVersion() >= MergeTreeTextIndexSerializationVersion::V1_WithCodec;

    if (use_lazy_mode)
    {
        /// `rows_range` is the hull of the tokens' rows for `Any` and their overlap for `All`; an empty overlap fails the query.
        chassert(query_builder.rows_range);
        auto range = query_builder.rows_range->intersectWith(slice);
        if (!range)
            return 0;

        /// Each cursor seeks its own stream, so the cursors do not invalidate each other's buffered reads.
        VectorWithMemoryTracking<std::unique_ptr<MergeTreeReaderStream>> cursor_streams;
        VectorWithMemoryTracking<PostingListCursorPtr> cursors;
        cursor_streams.reserve(tokens_to_read.size());
        cursors.reserve(tokens_to_read.size() + 1);

        for (const auto * token_info : tokens_to_read)
        {
            if (!(token_info->header & PostingsSerialization::Flags::IsCompressed))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected uncompressed multi-block posting list in text index {}", index.index->index.name);

            cursor_streams.push_back(
                makeTextIndexPostingsStream(part_info, index.index->getFileName(), substreams[2], reader_settings, *token_info));

            cursors.push_back(std::make_shared<PostingListCursor>(
                *cursor_streams.back(),
                *token_info,
                granule->getScoringKind(),
                resolved.condition->postingsCache().get(),
                granule->getIndexIdForCaches()));
        }

        /// The folded small postings join the intersection or union as one more cursor over a flat array.
        if (query_builder.postings && !query_builder.postings->isEmpty())
            cursors.push_back(std::make_shared<PostingListCursor>(query_builder.getFlatPostings()));

        auto intersection_algorithm = settings[Setting::text_index_postings_intersection_algorithm];
        return countWithCursors(cursors, search_mode, intersection_algorithm, *range, check_cancelled);
    }

    auto postings_serialization = PostingsSerialization(
        PostingListCodecFactory::createPostingListCodec(granule->getPostingsCodecType()),
        granule->getSerializationVersion(),
        granule->getScoringKind());

    /// The blocks of a list are read one by one after a seek each, so the buffer fits the largest segment among the lists.
    size_t largest_segment_bytes = 0;
    for (const auto * token_info : tokens_to_read)
        largest_segment_bytes = std::max(largest_segment_bytes, estimatePostingListBufferSize(*token_info));

    /// use_page_cache_lookahead: `tokens_to_read` is not in file order.
    auto postings_stream = makeTextIndexInputStream(
        part_info,
        index.index->getFileName(),
        substreams[2],
        reader_settings,
        largest_segment_bytes,
        /*use_page_cache_lookahead=*/ false);

    const PostingBlockReader<CheckCancelledCallback> posting_reader(
        *postings_stream,
        state,
        postings_serialization,
        granule->getIndexIdForCaches(),
        check_cancelled);

    /// The postings folded by the analysis cover the whole part, so they are clipped to `slice`, like the blocks read
    /// for it, and each slice does only the work of its rows.
    if (search_mode != TextSearchMode::All)
    {
        std::optional<PostingList> merged_postings;
        if (query_builder.postings)
            merged_postings = clipToRange(*query_builder.postings, slice);

        for (const auto * token_info : tokens_to_read)
        {
            check_cancelled();
            auto token_postings = posting_reader.read(*token_info, slice);
            if (!merged_postings)
                merged_postings = std::move(token_postings);
            else
                *merged_postings |= token_postings;
        }
        return merged_postings ? merged_postings->cardinality() : 0;
    }

    /// Candidate-driven intersection: start from the folded baseline (or the rarest unread token when
    /// nothing was folded) and read the remaining tokens' blocks only where candidates survive,
    /// rarest first, mirroring the reader's lazy intersection.
    std::sort(tokens_to_read.begin(), tokens_to_read.end(),
        [](const auto * lhs, const auto * rhs) { return lhs->cardinality < rhs->cardinality; });

    std::optional<PostingList> candidates;
    size_t next = 0;

    if (query_builder.postings)
    {
        candidates = clipToRange(*query_builder.postings, slice);
    }
    else
    {
        candidates = posting_reader.read(*tokens_to_read.front(), slice);
        next = 1;
    }

    for (; next < tokens_to_read.size() && !candidates->isEmpty(); ++next)
    {
        check_cancelled();

        if (next + 1 == tokens_to_read.size())
            return posting_reader.countIntersection(*tokens_to_read[next], *candidates);

        candidates = posting_reader.intersect(*tokens_to_read[next], *candidates);
    }

    return candidates->cardinality();
}

/// Emits one chunk with a single `count()` aggregate state per slice of rows of a part, claiming slices from a shared queue.
class TextIndexCountSource : public ISource
{
public:
    struct State
    {
        RangesInDataParts parts;
        VectorWithMemoryTracking<SharedGranule> granules;
        /// The index of the part and the range of its rows.
        VectorWithMemoryTracking<std::pair<size_t, RowsRange>> slices;
        std::atomic<size_t> next_slice{0};
    };
    using StatePtr = std::shared_ptr<State>;

    TextIndexCountSource(
        SharedHeader header,
        StatePtr state_,
        std::shared_ptr<const ReadFromTextIndexCount::ResolvedQuery> resolved_,
        MergeTreeReaderSettings reader_settings_,
        QueryStatusPtr query_status_)
        : ISource(std::move(header), /*enable_auto_progress=*/ false)
        , state(std::move(state_))
        , resolved(std::move(resolved_))
        , reader_settings(std::move(reader_settings_))
        , query_status(std::move(query_status_))
    {
    }

    String getName() const override { return "TextIndexCount"; }

protected:
    Chunk generate() override
    {
        auto component_guard = Coordination::setCurrentComponent("TextIndexCountSource::generate");

        size_t slice_idx = state->next_slice.fetch_add(1);
        if (slice_idx >= state->slices.size())
            return {};

        auto check_cancelled = [this]
        {
            if (isCancelled())
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled");
            if (query_status)
                query_status->checkTimeLimit();
        };

        const auto & [part_idx, slice] = state->slices[slice_idx];
        const auto & part = state->parts[part_idx];
        auto & shared_granule = state->granules[part_idx];
        UInt64 count = computeCountForPart(part, slice, shared_granule, *resolved, reader_settings, check_cancelled);

        /// The other slices of the part are done with the granule once they have decremented the counter.
        if (shared_granule.remaining_slices.fetch_sub(1, std::memory_order_acq_rel) == 1)
            shared_granule.granule.reset();

        /// Report the rows of the selected ranges as processed instead of the one-row output chunk,
        /// the same as `ReadFromMergeTree` does, so `read_rows` and the `READ_ROWS` quota match the unoptimized read.
        /// Each slice reports the selected rows it covers.
        progress(countSelectedRows(part, slice), 0);
        auto agg_count = std::make_shared<AggregateFunctionCount>(DataTypes{});
        return Chunk(Columns{createSingleCountStateColumn(agg_count, count)}, 1);
    }

private:
    StatePtr state;
    std::shared_ptr<const ReadFromTextIndexCount::ResolvedQuery> resolved;
    MergeTreeReaderSettings reader_settings;
    QueryStatusPtr query_status;
};

/// The rows of a slice of a large part counted by one source. Larger slices cost less per row for a phrase (fewer
/// streams and cursors to open), smaller ones balance the cursor counts better across the streams.
constexpr size_t count_slice_rows = 4'000'000;

/// The slices are aligned to whole cursor windows, which are whole chunks of phrase results too,
/// because `countPhraseInPart` adds up the results of whole chunks.
static_assert(cursor_window_rows % TextIndexPhraseChunkMatcher::PHRASE_CACHE_CHUNK_ROWS == 0);

SharedHeader makeCountHeader(const String & count_column_name)
{
    auto agg_count = std::make_shared<AggregateFunctionCount>(DataTypes{});
    auto type = make_intrusive<DataTypeAggregateFunction>(agg_count, DataTypes{}, Array{});
    return std::make_shared<const Block>(Block{{type->createColumn(), type, count_column_name}});
}

}

ReadFromTextIndexCount::ReadFromTextIndexCount(
    RangesInDataParts parts_,
    ResolvedQuery resolved_,
    MergeTreeReaderSettings reader_settings_,
    const String & count_column_name,
    size_t num_streams_)
    : ISourceStep(makeCountHeader(count_column_name))
    , parts(std::move(parts_))
    , resolved(std::make_shared<const ResolvedQuery>(std::move(resolved_)))
    , reader_settings(std::move(reader_settings_))
    , num_streams(num_streams_)
{
}

void ReadFromTextIndexCount::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    auto state = std::make_shared<TextIndexCountSource::State>();
    state->parts = std::move(parts);
    state->granules = VectorWithMemoryTracking<SharedGranule>(state->parts.size());

    /// Every count handles a slice of the rows of a part: the cursors and the posting blocks are read for the slice only,
    /// a phrase is matched in whole chunks of the slice, and a count known for the whole part is reported by the slice
    /// at its beginning. So the parts are split into slices claimed by all streams, and a large part is counted in parallel.
    /// The dictionary gives the count of one token and of a phrase of one term for the whole part, so for them each part
    /// is one slice: a pipeline wider than the parts would only add its fixed cost, which is most of such a count.
    /// A phrase that repeats one token, e.g. 'go go', is matched by positions like any other phrase.
    /// A single stream gains nothing from the slices and would only repeat the setup for each of them.
    const auto & query = *resolved->query;
    const auto & tokens = query.getTokens();
    const size_t max_streams = std::max<size_t>(1, num_streams);
    const bool split_parts = max_streams > 1 && (query.getSearchMode() == TextSearchMode::Phrase
        ? query.getPhraseTokens().size() > 1
        : !std::ranges::all_of(tokens, [&](const auto & token) { return token == tokens.front(); }));

    auto divide_round_up = [](size_t value, size_t divisor) { return (value + divisor - 1) / divisor; };

    size_t rows_of_all_parts = 0;
    size_t parts_with_rows = 0;
    for (const auto & part : state->parts)
    {
        rows_of_all_parts += part.data_part->rows_count;
        parts_with_rows += part.data_part->rows_count != 0;
    }

    for (size_t part_idx = 0; part_idx < state->parts.size(); ++part_idx)
    {
        const auto & part = state->parts[part_idx];
        const size_t part_rows = part.data_part->rows_count;
        if (part_rows == 0)
        {
            state->slices.emplace_back(part_idx, RowsRange(0, 0));
            state->granules[part_idx].remaining_slices.store(1, std::memory_order_relaxed);
            continue;
        }

        bool split_part = split_parts;

        /// The slices of a single part widen the pipeline from one stream, which runs in the calling thread. The dictionary
        /// of the part tells whether that pays, so the granule is read here, and the slices reuse it.
        /// The streams read the dictionaries of several parts.
        if (split_part && parts_with_rows == 1)
        {
            PartIndexReadState read_state(part.data_part, *resolved, reader_settings);
            auto & shared_granule = state->granules[part_idx];
            loadGranule(shared_granule, read_state, *resolved, reader_settings);
            split_part = isWorthSplitting(*shared_granule.granule, query);
        }

        /// A part gets a multiple of its share of the streams in slices of about equal size, so the streams finish together.
        size_t slice_rows = part_rows;
        if (split_part)
        {
            const size_t part_streams = std::max<size_t>(1, max_streams * part_rows / rows_of_all_parts);
            const size_t num_slices = std::max<size_t>(1, divide_round_up(part_rows, count_slice_rows) / part_streams) * part_streams;
            slice_rows = divide_round_up(divide_round_up(part_rows, num_slices), cursor_window_rows) * cursor_window_rows;
        }

        for (size_t begin = 0; begin < part_rows; begin += slice_rows)
            state->slices.emplace_back(part_idx, RowsRange(begin, std::min(begin + slice_rows, part_rows) - 1));
        state->granules[part_idx].remaining_slices.store(divide_round_up(part_rows, slice_rows), std::memory_order_relaxed);
    }

    /// In each group of `max_streams` parts, the first slices of the parts go first, so the parts are analyzed in parallel.
    /// A granule is alive from the first slice of its part to the last one, so at most twice `max_streams` granules are
    /// alive at a time: of the parts of the group being claimed, and of the slices of earlier groups still being counted.
    std::stable_sort(state->slices.begin(), state->slices.end(),
        [max_streams](const auto & lhs, const auto & rhs)
        {
            return std::pair(lhs.first / max_streams, lhs.second.begin) < std::pair(rhs.first / max_streams, rhs.second.begin);
        });

    size_t streams = std::max<size_t>(1, std::min(num_streams, state->slices.size()));

    size_t total_rows = state->parts.getRowsCountAllParts();

    Pipes pipes;
    for (size_t i = 0; i < streams; ++i)
    {
        auto source = std::make_shared<TextIndexCountSource>(getOutputHeader(), state, resolved, reader_settings, settings.process_list_element);

        if (i == 0)
            source->addTotalRowsApprox(total_rows);

        pipes.emplace_back(std::move(source));
    }

    auto pipe = Pipe::unitePipes(std::move(pipes));

    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}

}
