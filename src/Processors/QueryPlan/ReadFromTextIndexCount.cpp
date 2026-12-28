#include <Processors/QueryPlan/ReadFromTextIndexCount.h>
#include <Common/DequeWithMemoryTracking.h>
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
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/PostingListCursor.h>
#include <Storages/MergeTree/TextIndexAnalyzer.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Storages/MergeTree/TextIndexPhraseSearch.h>
#include <Storages/MergeTree/TextIndexUtils.h>

#include <algorithm>
#include <mutex>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 max_threads_for_indexes;
    extern const SettingsTextIndexPostingListApplyMode text_index_posting_list_apply_mode;
    extern const SettingsTextIndexPostingsIntersectionAlgorithm text_index_postings_intersection_algorithm;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsBool use_concurrency_control_for_indexes;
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

    /// Every row holding the only token matches.
    if (phrase->term_to_unique.size() == 1)
        return phrase->unique_infos.front()->cardinality;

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

    constexpr size_t chunk_rows = TextIndexPhraseChunkMatcher::PHRASE_CACHE_CHUNK_ROWS;

    UInt64 count = 0;
    for (size_t chunk_begin = slice.begin - slice.begin % chunk_rows; chunk_begin <= slice.end; chunk_begin += chunk_rows)
    {
        check_cancelled();
        count += getTextIndexPhraseChunk(
            *resolved.condition->postingsCache(), granule.getIndexIdForCaches(), search_query, chunk_begin, get_stream)->size();
    }

    return count;
}

MergeTreeIndexDeserializationState makeDeserializationState(
    const MergeTreeIndexFormat & index_format,
    const IMergeTreeDataPartInfoForReader & part_info,
    const ReadFromTextIndexCount::ResolvedQuery & resolved,
    const MergeTreeReaderSettings & reader_settings)
{
    return
    {
        .version = index_format.version,
        .condition = resolved.condition.get(),
        .part_info = part_info,
        .index = *resolved.index.index,
        .readable_ranges = nullptr,
        /// The postings of one token are not needed, and the phrase search reads the postings of its tokens itself.
        .text_index_read_postings = resolved.query->getSearchMode() != TextSearchMode::Phrase && resolved.query->getTokens().size() > 1,
        .index_read_task = nullptr,
        .reader_settings = reader_settings,
    };
}

/// A part whose tokens are looked up in the dictionary and whose small postings are folded for the whole part.
struct AnalyzedPart
{
    AnalyzedPart(const DataPartPtr & data_part, const ReadFromTextIndexCount::ResolvedQuery & resolved, const MergeTreeReaderSettings & reader_settings)
        : index_format(resolved.index.index->getDeserializedFormat(*data_part, resolved.index.index->getFileName()))
        , part_info(data_part, std::make_shared<AlterConversions>())
    {
        const auto & index = *resolved.index.index;
        if (!index_format)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Text index {} is not materialized in part {}. It must have been checked at plan time",
                index.index.name, data_part->name);

        auto sparse_index_stream = makeTextIndexInputStream(
            part_info,
            index.getFileName(),
            index.getSubstreams()[0],
            reader_settings,
            /*expected_buffer_size=*/ std::nullopt);

        /// The analysis opens the index stream only on a header cache miss, and the dictionary and postings streams itself
        MergeTreeIndexInputStreams streams;
        streams[MergeTreeIndexSubstream::Type::Regular] = sparse_index_stream.get();

        auto state = makeDeserializationState(index_format, part_info, resolved, reader_settings);
        auto granule_ptr = index.createIndexGranule();
        granule_ptr->deserializeBinaryWithMultipleStreams(streams, state);

        granule = std::dynamic_pointer_cast<const MergeTreeIndexGranuleText>(granule_ptr);
        if (!granule)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index {} produced a granule of unexpected type", index.index.name);
    }

    const MergeTreeIndexFormat index_format;
    const LoadedMergeTreeDataPartInfoForReader part_info;
    std::shared_ptr<const MergeTreeIndexGranuleText> granule;
};

/// The rows in which the postings of the tokens have to be read to count the part,
/// or nothing if the analysis has already given the count.
std::optional<RowsRange> getRowsToCount(const MergeTreeIndexGranuleText & granule, const TextSearchQuery & query)
{
    const auto & analyzer = granule.getAnalyzer();
    const auto & query_builder = analyzer.getQueryBuilder(query);
    if (query_builder.is_failed)
        return {};

    /// A phrase is matched by the positions of its tokens, also if it repeats one token, e.g. 'go go'.
    const bool need_postings = query.getSearchMode() == TextSearchMode::Phrase
        ? query.getPhraseTokens().size() > 1
        : query.getTokens().size() > 1
            && std::ranges::any_of(query_builder.tokens, [&](const auto & token) { return !analyzer.hasReadPostings(token.first); });

    return need_postings ? query_builder.rows_range : std::nullopt;
}

/// Counts matching rows of an analyzed part in the row range `slice` from the text-index posting metadata, without reading rows.
/// A part that `getRowsToCount` returns nothing for is one slice, and its count is given by the analysis.
/// `check_cancelled` is polled between posting blocks and tokens so a large part stays interruptible.
template <typename CheckCancelledCallback>
UInt64 countInSlice(
    const AnalyzedPart & part,
    const RowsRange & slice,
    const ReadFromTextIndexCount::ResolvedQuery & resolved,
    const MergeTreeReaderSettings & reader_settings,
    const CheckCancelledCallback & check_cancelled)
{
    const auto & granule = *part.granule;
    const auto & part_info = part.part_info;

    if (resolved.query->getSearchMode() == TextSearchMode::Phrase)
        return countPhraseInPart(granule, part.index_format, part_info, resolved, reader_settings, slice, check_cancelled);

    const auto & analyzer = granule.getAnalyzer();
    const auto & tokens = resolved.query->getTokens();

    /// One granule per part (GRANULARITY ignored), so the dictionary cardinality is the exact part-wide count; no posting I/O.
    if (tokens.size() == 1)
    {
        const auto & token_infos = analyzer.getAllTokenInfos();
        auto it = token_infos.find(tokens.front());
        return it == token_infos.end() ? 0 : static_cast<UInt64>(it->second->cardinality);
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

    if (tokens_to_read.empty())
        return query_builder.postings ? query_builder.postings->cardinality() : 0;

    const auto & index = resolved.index;
    const auto substreams = index.index->getSubstreams();
    const auto & settings = resolved.condition->getContext()->getSettingsRef();
    const auto search_mode = resolved.query->getSearchMode();

    /// Same conditions as the lazy mode of `MergeTreeReaderTextIndex`: cursors need the per-segment block index of compressed postings.
    const bool use_lazy_mode = settings[Setting::text_index_posting_list_apply_mode] == TextIndexPostingListApplyMode::Lazy
        && granule.getPostingsCodecType() != IPostingListCodec::Type::None
        && granule.getSerializationVersion() >= MergeTreeTextIndexSerializationVersion::V1_WithCodec;

    if (use_lazy_mode)
    {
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
                granule.getScoringKind(),
                resolved.condition->postingsCache().get(),
                granule.getIndexIdForCaches()));
        }

        /// The folded small postings join the intersection or union as one more cursor over a flat array.
        if (query_builder.postings && !query_builder.postings->isEmpty())
            cursors.push_back(std::make_shared<PostingListCursor>(query_builder.getFlatPostings()));

        auto intersection_algorithm = settings[Setting::text_index_postings_intersection_algorithm];
        return countWithCursors(cursors, search_mode, intersection_algorithm, slice, check_cancelled);
    }

    auto postings_serialization = PostingsSerialization(
        PostingListCodecFactory::createPostingListCodec(granule.getPostingsCodecType()),
        granule.getSerializationVersion(),
        granule.getScoringKind());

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

    auto state = makeDeserializationState(part.index_format, part_info, resolved, reader_settings);
    const PostingBlockReader<CheckCancelledCallback> posting_reader(
        *postings_stream,
        state,
        postings_serialization,
        granule.getIndexIdForCaches(),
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

/// The rows of a part counted by one source.
struct TextIndexCountSlice
{
    std::shared_ptr<const AnalyzedPart> part;
    RowsRange rows;
    /// The rows of the selected ranges of the part for its first slice, which reports them as read.
    size_t selected_rows = 0;
};

/// The slices are aligned to whole cursor windows, which are whole chunks of phrase results too,
/// because `countPhraseInPart` adds up the results of whole chunks.
static_assert(cursor_window_rows % TextIndexPhraseChunkMatcher::PHRASE_CACHE_CHUNK_ROWS == 0);

/// Larger slices cost less per row for a phrase (fewer streams and cursors to open), smaller ones balance
/// the cursor counts better across the streams.
constexpr size_t max_slice_rows = 4'000'000;

/// The bitmaps of the codec `none` are cheap to combine, so smaller slices of them are not worth a thread.
constexpr size_t min_slice_rows_codec_none = 8'000'000;

/// Divides the rows of a part in which the postings have to be read into slices of about equal size.
VectorWithMemoryTracking<TextIndexCountSlice> splitPart(
    const RangesInDataPart & part,
    const std::shared_ptr<const AnalyzedPart> & analyzed_part,
    const RowsRange & rows,
    bool is_phrase,
    size_t max_streams,
    size_t rows_of_all_parts)
{
    auto divide_round_up = [](size_t value, size_t divisor) { return (value + divisor - 1) / divisor; };
    const size_t num_rows = rows.end - rows.begin + 1;

    /// A single stream gains nothing from the slices and would only repeat the setup for each of them.
    size_t num_slices = 1;
    if (max_streams > 1)
    {
        /// The part gets a multiple of its share of the streams, so the streams finish together.
        const size_t part_streams = std::max<size_t>(1, max_streams * part.data_part->rows_count / rows_of_all_parts);
        num_slices = std::max<size_t>(1, divide_round_up(num_rows, max_slice_rows) / part_streams) * part_streams;

        if (!is_phrase && analyzed_part->granule->getPostingsCodecType() == IPostingListCodec::Type::None)
            num_slices = std::min(num_slices, std::max<size_t>(1, num_rows / min_slice_rows_codec_none));
    }

    const size_t first_window = rows.begin / cursor_window_rows;
    const size_t end_window = rows.end / cursor_window_rows + 1;
    const size_t slice_rows = divide_round_up(end_window - first_window, num_slices) * cursor_window_rows;

    VectorWithMemoryTracking<TextIndexCountSlice> slices;
    for (size_t begin = first_window * cursor_window_rows; begin <= rows.end; begin += slice_rows)
    {
        const RowsRange slice_range(std::max(begin, rows.begin), std::min(begin + slice_rows - 1, rows.end));
        slices.push_back({analyzed_part, slice_range, /*selected_rows=*/ slices.empty() ? part.getRowsCount() : 0});
    }
    return slices;
}

/// The parts to count, shared by all sources: the parts that are not analyzed yet and the slices of the analyzed ones.
/// A part is analyzed only while fewer slices than streams are queued, because an analyzed part holds the postings
/// folded for the whole part until its last slice is counted. So there are less than two such parts per stream.
class TextIndexCountQueue
{
public:
    TextIndexCountQueue(
        const RangesInDataParts & parts_,
        std::shared_ptr<const ReadFromTextIndexCount::ResolvedQuery> resolved_,
        const MergeTreeReaderSettings & reader_settings_,
        size_t max_streams_)
        : parts(parts_)
        , resolved(std::move(resolved_))
        , reader_settings(reader_settings_)
        , max_streams(max_streams_)
    {
        for (const auto & part : parts)
            rows_of_all_parts += part.data_part->rows_count;
    }

    struct Item
    {
        /// Nothing if all parts are analyzed and all slices are taken.
        std::optional<TextIndexCountSlice> slice;
        /// The count and the selected rows of the parts counted by the analysis since the previous item.
        UInt64 analyzed_count = 0;
        size_t analyzed_rows = 0;
    };

    /// Returns false if there is a slice for each stream or no part is left.
    template <typename CheckCancelledCallback>
    bool analyzeNextPart(const CheckCancelledCallback & check_cancelled)
    {
        const RangesInDataPart * part = nullptr;
        {
            std::lock_guard lock(mutex);
            part = takePartToAnalyze();
        }
        if (part)
            analyzePart(*part, check_cancelled);
        return part != nullptr;
    }

    template <typename CheckCancelledCallback>
    Item getNextItem(const CheckCancelledCallback & check_cancelled)
    {
        while (true)
        {
            const RangesInDataPart * part = nullptr;
            {
                std::lock_guard lock(mutex);
                part = takePartToAnalyze();
                if (!part)
                    return takeItem();
            }
            analyzePart(*part, check_cancelled);
        }
    }

    size_t getNumSlices() const
    {
        std::lock_guard lock(mutex);
        return slices.size();
    }

private:
    const RangesInDataPart * takePartToAnalyze() TSA_REQUIRES(mutex)
    {
        if (slices.size() >= max_streams || next_part == parts.size())
            return nullptr;

        const auto * part = &parts[next_part];
        ++next_part;
        return part;
    }

    Item takeItem() TSA_REQUIRES(mutex)
    {
        Item item;
        item.analyzed_count = std::exchange(analyzed_count, 0);
        item.analyzed_rows = std::exchange(analyzed_rows, 0);
        if (!slices.empty())
        {
            item.slice = std::move(slices.front());
            slices.pop_front();
        }
        return item;
    }

    template <typename CheckCancelledCallback>
    void analyzePart(const RangesInDataPart & part, const CheckCancelledCallback & check_cancelled)
    {
        check_cancelled();

        UInt64 count = 0;
        VectorWithMemoryTracking<TextIndexCountSlice> part_slices;
        if (const size_t part_rows = part.data_part->rows_count)
        {
            const bool is_phrase = resolved->query->getSearchMode() == TextSearchMode::Phrase;
            auto analyzed_part = std::make_shared<const AnalyzedPart>(part.data_part, *resolved, reader_settings);
            if (auto rows = getRowsToCount(*analyzed_part->granule, *resolved->query))
                part_slices = splitPart(part, analyzed_part, *rows, is_phrase, max_streams, rows_of_all_parts);
            else
                count = countInSlice(*analyzed_part, RowsRange(0, part_rows - 1), *resolved, reader_settings, check_cancelled);
        }

        std::lock_guard lock(mutex);
        analyzed_count += count;
        if (part_slices.empty())
            analyzed_rows += part.getRowsCount();
        std::ranges::move(part_slices, std::back_inserter(slices));
    }

    const RangesInDataParts parts;
    const std::shared_ptr<const ReadFromTextIndexCount::ResolvedQuery> resolved;
    const MergeTreeReaderSettings reader_settings;
    const size_t max_streams;
    size_t rows_of_all_parts = 0;

    mutable std::mutex mutex;
    size_t next_part TSA_GUARDED_BY(mutex) = 0;
    DequeWithMemoryTracking<TextIndexCountSlice> slices TSA_GUARDED_BY(mutex);
    UInt64 analyzed_count TSA_GUARDED_BY(mutex) = 0;
    size_t analyzed_rows TSA_GUARDED_BY(mutex) = 0;
};

/// Emits a chunk with a single `count()` aggregate state for each item of the queue.
class TextIndexCountSource : public ISource
{
public:
    TextIndexCountSource(
        SharedHeader header,
        std::shared_ptr<TextIndexCountQueue> queue_,
        std::shared_ptr<const ReadFromTextIndexCount::ResolvedQuery> resolved_,
        MergeTreeReaderSettings reader_settings_,
        QueryStatusPtr query_status_)
        : ISource(std::move(header), /*enable_auto_progress=*/ false)
        , queue(std::move(queue_))
        , resolved(std::move(resolved_))
        , reader_settings(std::move(reader_settings_))
        , query_status(std::move(query_status_))
    {
    }

    String getName() const override { return "TextIndexCount"; }

protected:
    Chunk generate() override
    {
        if (is_finished)
            return {};

        auto component_guard = Coordination::setCurrentComponent("TextIndexCountSource::generate");
        auto check_cancelled = [this]
        {
            if (isCancelled())
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled");
            if (query_status)
                query_status->checkTimeLimit();
        };

        const auto item = queue->getNextItem(check_cancelled);
        UInt64 count = item.analyzed_count;
        size_t selected_rows = item.analyzed_rows;

        if (item.slice)
        {
            count += countInSlice(*item.slice->part, item.slice->rows, *resolved, reader_settings, check_cancelled);
            selected_rows += item.slice->selected_rows;
        }
        else
        {
            is_finished = true;
        }

        /// Report the rows of the selected ranges as processed instead of the one-row output chunk,
        /// the same as `ReadFromMergeTree` does, so `read_rows` and the `READ_ROWS` quota match the unoptimized read.
        progress(selected_rows, 0);
        auto agg_count = std::make_shared<AggregateFunctionCount>(DataTypes{});
        return Chunk(Columns{createSingleCountStateColumn(agg_count, count)}, 1);
    }

private:
    std::shared_ptr<TextIndexCountQueue> queue;
    std::shared_ptr<const ReadFromTextIndexCount::ResolvedQuery> resolved;
    MergeTreeReaderSettings reader_settings;
    QueryStatusPtr query_status;
    bool is_finished = false;
};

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
    auto component_guard = Coordination::setCurrentComponent("ReadFromTextIndexCount::initializePipeline");
    const size_t max_streams = std::max<size_t>(1, num_streams);
    const size_t total_rows = parts.getRowsCountAllParts();
    auto queue = std::make_shared<TextIndexCountQueue>(parts, resolved, reader_settings, max_streams);

    /// The dictionaries give most of the counts, and more streams than one only pay off if postings have to be read.
    /// So the parts are analyzed before the pipeline is built until there is a slice for each stream, in parallel
    /// like in the analysis of the other indexes. The sources analyze the rest.
    const auto & query_settings = resolved->condition->getContext()->getSettingsRef();
    size_t num_threads = std::min(max_streams, parts.size());
    if (query_settings[Setting::max_threads_for_indexes])
        num_threads = std::min<size_t>(num_threads, query_settings[Setting::max_threads_for_indexes]);

    auto check_cancelled = [&]
    {
        if (settings.process_list_element)
            settings.process_list_element->checkTimeLimit();
    };

    const bool use_concurrency_control = query_settings[Setting::use_concurrency_control] && query_settings[Setting::use_concurrency_control_for_indexes];
    MergeTreeDataSelectExecutor::processPartsInParallel(
        parts.size(), num_threads, use_concurrency_control, [&](size_t) { return queue->analyzeNextPart(check_cancelled); });

    const size_t streams = std::clamp<size_t>(queue->getNumSlices(), 1, max_streams);

    Pipes pipes;
    for (size_t i = 0; i < streams; ++i)
    {
        auto source = std::make_shared<TextIndexCountSource>(getOutputHeader(), queue, resolved, reader_settings, settings.process_list_element);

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
