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

using Predicate = ReadFromTextIndexCount::Predicate;

/// Rows per window of the byte filter that the cursors are applied to.
constexpr size_t count_window_size = 65536;

/// Reads a token's posting blocks from the postings stream, unioning the blocks that overlap a row range.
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

    PostingList read(const TokenPostingsInfo & token_info, const RowsRange & range, const PostingList * candidates) const
    {
        if (!token_info.embedded_postings.empty())
        {
            const auto & embedded = token_info.embedded_postings;
            return PostingList(embedded.size(), embedded.data());
        }

        PostingList postings;
        for (size_t block_idx : token_info.getBlocksToRead(range))
        {
            check_cancelled();

            if (candidates)
            {
                const auto & block_range = token_info.ranges[block_idx];
                UInt64 up_to_end = candidates->rank(static_cast<UInt32>(block_range.end));
                UInt64 before_begin = block_range.begin == 0 ? 0 : candidates->rank(static_cast<UInt32>(block_range.begin - 1));
                if (up_to_end == before_begin)
                    continue;
            }

            auto block = MergeTreeIndexGranuleText::readPostingsBlock(
                postings_stream, state, token_info, block_idx, serialization, index_id);

            if (block)
                postings |= *block;
        }
        return postings;
    }

private:
    MergeTreeReaderStream & postings_stream;
    MergeTreeIndexDeserializationState & state;
    PostingsSerialization & serialization;
    const String & index_id;
    const CheckCancelledCallback & check_cancelled;
};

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

    for (size_t row_offset = range.begin; row_offset <= range.end; row_offset += count_window_size)
    {
        check_cancelled();

        const size_t num_rows = std::min(count_window_size, range.end - row_offset + 1);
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

/// A predicate whose queries are bound to the posting-list cursors of one part.
struct PredicateCursors
{
    Predicate::Type type = Predicate::Type::Query;
    /// The cursors whose union (`Any`) or intersection (`All`) are the rows of a query; none if the query matches no row.
    std::vector<PostingListCursor *> cursors; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- the `PostingListCursor` functions take std::vector
    /// The lists of the cursors: the unread ones, whose row ranges hold their postings, and the folded postings.
    VectorWithMemoryTracking<const TokenPostingsInfo *> token_infos;
    PaddedPODArrayPtr folded_postings;
    TextSearchMode search_mode = TextSearchMode::Any;
    TextIndexPostingsIntersectionAlgorithm intersection_algorithm = TextIndexPostingsIntersectionAlgorithm::Auto;
    VectorWithMemoryTracking<PredicateCursors> children;
    /// The filter of the next operand of `and` and `or`.
    ColumnUInt8::MutablePtr operand_filter = ColumnUInt8::create();
};

template <typename BindQuery>
void bindPredicate(const Predicate & predicate, PredicateCursors & bound, const BindQuery & bind_query)
{
    bound.type = predicate.type;

    if (predicate.type == Predicate::Type::Query)
    {
        bind_query(*predicate.query, bound);
        return;
    }

    bound.children.resize(predicate.children.size());
    for (size_t i = 0; i < predicate.children.size(); ++i)
        bindPredicate(predicate.children[i], bound.children[i], bind_query);
}

/// Sets to 1 the rows of the window where `predicate` is true. `filter` must hold `num_rows` zeros.
void fillPredicateFilter(PredicateCursors & predicate, ColumnUInt8 & filter, size_t row_offset, size_t num_rows, LazyPostingsStats & stats)
{
    auto & data = filter.getData();

    switch (predicate.type)
    {
        case Predicate::Type::Query:
        {
            if (predicate.cursors.empty())
                return;

            if (predicate.search_mode == TextSearchMode::Any)
                lazyUnionPostingLists(filter, predicate.cursors, 0, row_offset, num_rows);
            else
                lazyIntersectPostingLists(filter, predicate.cursors, 0, row_offset, num_rows, predicate.intersection_algorithm, stats);
            return;
        }
        case Predicate::Type::Not:
        {
            fillPredicateFilter(predicate.children.front(), filter, row_offset, num_rows, stats);
            for (size_t i = 0; i < num_rows; ++i)
                data[i] = !data[i];
            return;
        }
        case Predicate::Type::And:
        case Predicate::Type::Or:
        {
            const bool is_and = predicate.type == Predicate::Type::And;
            auto & operand_data = predicate.operand_filter->getData();

            fillPredicateFilter(predicate.children.front(), filter, row_offset, num_rows, stats);

            for (size_t child = 1; child < predicate.children.size(); ++child)
            {
                /// The other operands cannot change a window of all zeros for `and` or all ones for `or`.
                if (!memchr(data.data(), is_and ? 1 : 0, num_rows))
                    return;

                operand_data.clear();
                operand_data.resize_fill(num_rows, 0);
                fillPredicateFilter(predicate.children[child], *predicate.operand_filter, row_offset, num_rows, stats);

                if (is_and)
                {
                    for (size_t i = 0; i < num_rows; ++i)
                        data[i] &= operand_data[i];
                }
                else
                {
                    for (size_t i = 0; i < num_rows; ++i)
                        data[i] |= operand_data[i];
                }
            }
            return;
        }
    }
}

/// The value of `predicate` on the rows without a posting of any of its queries, where every query is false.
bool valueWithoutPostings(const PredicateCursors & predicate)
{
    switch (predicate.type)
    {
        case Predicate::Type::Query:
            return false;
        case Predicate::Type::Not:
            return !valueWithoutPostings(predicate.children.front());
        case Predicate::Type::And:
            return std::ranges::all_of(predicate.children, valueWithoutPostings);
        case Predicate::Type::Or:
            return std::ranges::any_of(predicate.children, valueWithoutPostings);
    }
}

/// The first row at or after `row` where `predicate` can differ from `valueWithoutPostings`, without moving the cursors.
size_t nextChangingRow(const PredicateCursors & predicate, size_t row)
{
    constexpr size_t no_row = std::numeric_limits<size_t>::max();

    switch (predicate.type)
    {
        case Predicate::Type::Query:
        {
            /// `Any` can be true from the first posting of any list, `All` only once every list has had a posting.
            const bool is_all = predicate.search_mode == TextSearchMode::All;
            size_t next_row = is_all ? 0 : no_row;
            size_t num_lists = 0;

            auto add_list_row = [&](size_t list_row)
            {
                next_row = is_all ? std::max(next_row, list_row) : std::min(next_row, list_row);
                ++num_lists;
            };

            for (const auto * token_info : predicate.token_infos)
            {
                const auto & ranges = token_info->ranges;
                const auto * it = std::lower_bound(ranges.begin(), ranges.end(), row, [](const RowsRange & range, size_t r) { return range.end < r; });
                add_list_row(it == ranges.end() ? no_row : std::max(row, it->begin));
            }

            if (predicate.folded_postings)
            {
                const auto & postings = *predicate.folded_postings;
                const auto * it = std::lower_bound(postings.begin(), postings.end(), row);
                add_list_row(it == postings.end() ? no_row : static_cast<size_t>(*it));
            }

            return num_lists ? next_row : no_row;
        }
        case Predicate::Type::Not:
            return nextChangingRow(predicate.children.front(), row);
        case Predicate::Type::And:
        case Predicate::Type::Or:
        {
            /// A false `and` (a true `or`) keeps its value until all its children of that value can change.
            const bool value = valueWithoutPostings(predicate);
            const bool use_max = (predicate.type == Predicate::Type::And) != value;
            size_t next_row = use_max ? 0 : no_row;

            for (const auto & child : predicate.children)
            {
                if (use_max && valueWithoutPostings(child) != value)
                    continue;

                const size_t child_row = nextChangingRow(child, row);
                next_row = use_max ? std::max(next_row, child_row) : std::min(next_row, child_row);
            }

            return next_row;
        }
    }
}

/// Counts the rows of the part where `predicate` is true. The windows start at the next row where it can differ
/// from its value without postings, and the rows before that row all have that value.
template <typename CheckCancelledCallback, typename LoadWindowCallback>
UInt64 countPredicateWithCursors(
    PredicateCursors & predicate, size_t part_rows, const CheckCancelledCallback & check_cancelled, const LoadWindowCallback & load_window)
{
    LazyPostingsStats stats;
    auto filter = ColumnUInt8::create();
    auto & filter_data = filter->getData();
    UInt64 count = 0;

    const bool value_without_postings = valueWithoutPostings(predicate);

    for (size_t row_offset = 0; row_offset < part_rows;)
    {
        check_cancelled();

        const size_t next_changing_row = std::min(nextChangingRow(predicate, row_offset), part_rows);
        if (next_changing_row > row_offset)
        {
            if (value_without_postings)
                count += next_changing_row - row_offset;

            row_offset = next_changing_row;
            continue;
        }

        const size_t num_rows = std::min(count_window_size, part_rows - row_offset);
        filter_data.clear();
        filter_data.resize_fill(num_rows, 0);

        load_window(row_offset, num_rows);
        fillPredicateFilter(predicate, *filter, row_offset, num_rows, stats);
        count += countBytesInFilter(filter_data);
        row_offset += num_rows;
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
    const auto & search_query = *resolved.predicate.query;
    const auto & analyzer = granule.getAnalyzer();
    const auto & query_builder = analyzer.getQueryBuilder(search_query);

    auto positions_stream = makeTextIndexPositionsStream(index, index_format, part_info, reader_settings);
    if (!positions_stream || query_builder.is_failed)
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
        granule.getSerializationVersion());

    const TextIndexPhraseSources sources
    {
        .granule = granule,
        .postings_streams = postings_streams,
        .make_postings_stream = [&](const TokenPostingsInfo & token_info)
        {
            /// use_page_cache_lookahead: the cursor can skip segments forward.
            return makeTextIndexInputStream(
                part_info,
                index.getFileName(),
                substreams[2],
                reader_settings,
                estimatePostingListBufferSize(token_info),
                /*use_page_cache_lookahead=*/ false);
        },
        .postings_serialization = postings_serialization,
        .postings_cache = resolved.condition->postingsCache().get(),
        .positions_stream = *positions_stream,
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

/// `analyzePostings` already folded the small (single-block) postings into `query_builder.postings` by search mode.
VectorWithMemoryTracking<const TokenPostingsInfo *> getTokensToRead(const TextIndexAnalyzer & analyzer, const TextIndexAnalyzer::QueryBuilder & query_builder)
{
    VectorWithMemoryTracking<const TokenPostingsInfo *> tokens_to_read;
    tokens_to_read.reserve(query_builder.tokens.size());

    for (const auto & [token, token_info] : query_builder.tokens)
    {
        if (!analyzer.hasReadPostings(token))
            tokens_to_read.push_back(token_info.get());
    }

    return tokens_to_read;
}

/// Counts matching rows in one part from the text-index posting metadata, without reading rows.
/// `check_cancelled` is polled between posting blocks and tokens so a large part stays interruptible.
/// Only a phrase of several tokens is counted in slices of the rows of a part, otherwise `slice` is the whole part.
template <typename CheckCancelledCallback>
UInt64 computeCountForPart(
    const RangesInDataPart & part_with_ranges,
    const RowsRange & slice,
    const ReadFromTextIndexCount::ResolvedQuery & resolved,
    const MergeTreeReaderSettings & reader_settings,
    const CheckCancelledCallback & check_cancelled)
{
    const auto & data_part = part_with_ranges.data_part;
    const auto & index = resolved.index;
    const auto & predicate = resolved.predicate;

    if (data_part->rows_count == 0)
        return 0;

    chassert((predicate.type == Predicate::Type::Query && predicate.query->getSearchMode() == TextSearchMode::Phrase
             && predicate.query->getPhraseTokens().size() > 1)
        || (slice.begin == 0 && slice.end + 1 == data_part->rows_count));

    auto index_format = index.index->getDeserializedFormat(*data_part, index.index->getFileName());
    if (!index_format)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Text index {} is not materialized in part {}. It must have been checked at plan time",
            index.index->index.name, data_part->name);

    /// A phrase repeating one token, e.g. 'go go', is not a single-token count.
    const bool is_phrase = predicate.type == Predicate::Type::Query && predicate.query->getSearchMode() == TextSearchMode::Phrase;

    /// A single-token count is answered directly from the dictionary cardinality, so posting list is never read.
    const bool single_token = predicate.type == Predicate::Type::Query && !is_phrase && predicate.query->getTokens().size() == 1;

    LoadedMergeTreeDataPartInfoForReader part_info(data_part, std::make_shared<AlterConversions>());

    MergeTreeIndexDeserializationState state
    {
        .version = index_format.version,
        .condition = resolved.condition.get(),
        .part_info = part_info,
        .index = *index.index,
        .readable_ranges = nullptr,
        /// The phrase search reads the postings of its tokens itself.
        .text_index_read_postings = !single_token && !is_phrase,
        .index_read_task = nullptr,
        .reader_settings = reader_settings,
    };

    const auto substreams = index.index->getSubstreams();
    auto sparse_index_stream = makeTextIndexInputStream(
        part_info,
        index.index->getFileName(),
        substreams[0],
        reader_settings,
        /*expected_buffer_size=*/ std::nullopt);

    /// The analysis opens the index stream only on a header cache miss, and the dictionary and postings streams itself
    MergeTreeIndexInputStreams streams;
    streams[MergeTreeIndexSubstream::Type::Regular] = sparse_index_stream.get();

    auto granule_ptr = index.index->createIndexGranule();
    granule_ptr->deserializeBinaryWithMultipleStreams(streams, state);
    auto granule = std::dynamic_pointer_cast<const MergeTreeIndexGranuleText>(granule_ptr);

    if (!granule)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index {} produced a granule of unexpected type", index.index->index.name);

    if (is_phrase)
        return countPhraseInPart(*granule, index_format, part_info, resolved, reader_settings, slice, check_cancelled);

    const auto & analyzer = granule->getAnalyzer();

    /// One granule per part (GRANULARITY ignored), so the dictionary cardinality is the exact part-wide count; no posting I/O.
    if (single_token)
    {
        const auto & token_infos = analyzer.getAllTokenInfos();
        auto it = token_infos.find(predicate.query->getTokens().front());
        return it == token_infos.end() ? 0 : static_cast<UInt64>(it->second->cardinality);
    }

    const auto & settings = resolved.condition->getContext()->getSettingsRef();
    const TextIndexPostingsIntersectionAlgorithm intersection_algorithm = settings[Setting::text_index_postings_intersection_algorithm];

    /// Same conditions as the lazy mode of `MergeTreeReaderTextIndex`: cursors need the per-segment block index of compressed postings.
    const bool use_lazy_mode = settings[Setting::text_index_posting_list_apply_mode] == TextIndexPostingListApplyMode::Lazy
        && granule->getPostingsCodecType() != IPostingListCodec::Type::None
        && granule->getSerializationVersion() >= MergeTreeTextIndexSerializationVersion::V1_WithCodec;

    auto postings_serialization = PostingsSerialization(
        PostingListCodecFactory::createPostingListCodec(granule->getPostingsCodecType()),
        granule->getSerializationVersion());

    const RowsRange full_range(0, data_part->rows_count - 1);

    /// Each cursor seeks its own stream, so the cursors do not invalidate each other's buffered reads.
    VectorWithMemoryTracking<std::unique_ptr<MergeTreeReaderStream>> cursor_streams;
    VectorWithMemoryTracking<PostingListCursorPtr> cursors;

    /// An unread list without lazy mode, whose cursor holds only the postings of the evaluated window.
    struct WindowedList
    {
        const TokenPostingsInfo * token_info = nullptr;
        std::unique_ptr<MergeTreeReaderStream> stream;
        PostingListCursorPtr cursor;
        /// The entry of the query's cursors that points at `cursor`.
        PostingListCursor ** query_cursor = nullptr;
        /// `cursor` has every posting from the start of its window up to this row.
        size_t loaded_end = 0;
    };
    VectorWithMemoryTracking<WindowedList> windowed_lists;

    /// Adds the cursors whose union (`Any`) or intersection (`All`) are the rows of a query that has not failed.
    /// Without lazy mode, an unread list starts with an empty cursor that is loaded for each evaluated window.
    auto add_query_cursors = [&](const TextIndexAnalyzer::QueryBuilder & query_builder, const VectorWithMemoryTracking<const TokenPostingsInfo *> & tokens_to_read)
    {
        for (const auto * token_info : tokens_to_read)
        {
            /// use_page_cache_lookahead: the cursor can skip segments forward, and the block reader seeks to each block.
            auto stream = makeTextIndexInputStream(
                part_info,
                index.index->getFileName(),
                substreams[2],
                reader_settings,
                estimatePostingListBufferSize(*token_info),
                /*use_page_cache_lookahead=*/ false);

            if (use_lazy_mode)
            {
                if (!(token_info->header & PostingsSerialization::Flags::IsCompressed))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected uncompressed multi-block posting list in text index {}", index.index->index.name);

                cursors.push_back(std::make_shared<PostingListCursor>(
                    *stream,
                    *token_info,
                    resolved.condition->postingsCache().get(),
                    granule->getIndexIdForCaches()));
                cursor_streams.push_back(std::move(stream));
            }
            else
            {
                cursors.push_back(std::make_shared<PostingListCursor>(std::make_shared<PaddedPODArray<UInt32>>()));
                windowed_lists.push_back(WindowedList{
                    .token_info = token_info,
                    .stream = std::move(stream),
                    .cursor = cursors.back(),
                    .query_cursor = nullptr,
                    .loaded_end = 0,
                });
            }
        }

        /// The folded small postings join the intersection or union as one more cursor over a flat array.
        if (query_builder.postings && !query_builder.postings->isEmpty())
            cursors.push_back(std::make_shared<PostingListCursor>(query_builder.getFlatPostings()));
    };

    if (predicate.type != Predicate::Type::Query)
    {
        PredicateCursors predicate_cursors;
        bindPredicate(predicate, predicate_cursors, [&](const TextSearchQuery & query, PredicateCursors & query_cursors)
        {
            const auto & query_builder = analyzer.getQueryBuilder(query);
            if (query_builder.is_failed)
                return;

            query_cursors.token_infos = getTokensToRead(analyzer, query_builder);
            if (query_builder.postings && !query_builder.postings->isEmpty())
                query_cursors.folded_postings = query_builder.getFlatPostings();

            const size_t first_cursor = cursors.size();
            const size_t first_windowed_list = windowed_lists.size();
            add_query_cursors(query_builder, query_cursors.token_infos);
            for (size_t i = first_cursor; i < cursors.size(); ++i)
                query_cursors.cursors.push_back(cursors[i].get());

            query_cursors.search_mode = query.getSearchMode();
            if (query_cursors.search_mode == TextSearchMode::Any)
            {
                sortCursorsForUnion(query_cursors.cursors);
            }
            else
            {
                sortCursorsForIntersection(query_cursors.cursors);
                query_cursors.intersection_algorithm = chooseIntersectionAlgorithm(query_cursors.cursors, intersection_algorithm);
            }

            for (size_t i = first_windowed_list; i < windowed_lists.size(); ++i)
                windowed_lists[i].query_cursor = &*std::ranges::find(query_cursors.cursors, windowed_lists[i].cursor.get());
        });

        /// Loads the blocks of each windowed list that overlap the window, unless the list has them already.
        auto load_window = [&](size_t row_offset, size_t num_rows)
        {
            const size_t window_end = row_offset + num_rows;

            for (auto & list : windowed_lists)
            {
                if (window_end <= list.loaded_end)
                    continue;

                const auto & ranges = list.token_info->ranges;
                const auto * first = std::lower_bound(ranges.begin(), ranges.end(), row_offset, [](const RowsRange & range, size_t r) { return range.end < r; });
                const auto * last = std::lower_bound(first, ranges.end(), window_end, [](const RowsRange & range, size_t r) { return range.begin < r; });

                PostingList postings;
                for (const auto * it = first; it != last; ++it)
                {
                    check_cancelled();
                    auto block = MergeTreeIndexGranuleText::readPostingsBlock(
                        *list.stream, state, *list.token_info, static_cast<size_t>(it - ranges.begin()), postings_serialization, granule->getIndexIdForCaches());

                    if (block)
                        postings |= *block;
                }

                auto row_ids = std::make_shared<PaddedPODArray<UInt32>>(postings.cardinality());
                postings.toUint32Array(row_ids->data());
                auto cursor = std::make_shared<PostingListCursor>(std::move(row_ids));
                *list.query_cursor = cursor.get();
                list.cursor = std::move(cursor);
                list.loaded_end = last == ranges.end() ? std::numeric_limits<size_t>::max() : last->begin;
            }
        };

        return countPredicateWithCursors(predicate_cursors, data_part->rows_count, check_cancelled, load_window);
    }

    const auto & query_builder = analyzer.getQueryBuilder(*predicate.query);
    if (query_builder.is_failed)
        return 0;

    auto tokens_to_read = getTokensToRead(analyzer, query_builder);
    if (tokens_to_read.empty())
        return query_builder.postings ? query_builder.postings->cardinality() : 0;

    const auto search_mode = predicate.query->getSearchMode();

    if (use_lazy_mode)
    {
        add_query_cursors(query_builder, tokens_to_read);

        /// `rows_range` is the hull of the tokens' rows for `Any` and their overlap for `All`; an empty overlap fails the query.
        chassert(query_builder.rows_range);
        return countWithCursors(cursors, search_mode, intersection_algorithm, *query_builder.rows_range, check_cancelled);
    }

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

    if (search_mode != TextSearchMode::All)
    {
        std::optional<PostingList> merged_postings = query_builder.postings;
        for (const auto * token_info : tokens_to_read)
        {
            check_cancelled();
            auto token_postings = posting_reader.read(*token_info, full_range, nullptr);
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

    std::optional<PostingList> candidates = query_builder.postings;
    size_t next = 0;

    if (!candidates)
    {
        candidates = posting_reader.read(*tokens_to_read.front(), full_range, nullptr);
        next = 1;
    }

    while (next < tokens_to_read.size() && !candidates->isEmpty())
    {
        check_cancelled();
        const RowsRange candidate_range(candidates->minimum(), candidates->maximum());
        *candidates &= posting_reader.read(*tokens_to_read[next], candidate_range, &*candidates);
        ++next;
    }

    return candidates ? candidates->cardinality() : 0;
}

/// Emits one chunk with a single `count()` aggregate state per slice of rows of a part, claiming slices from a shared queue.
class TextIndexCountSource : public ISource
{
public:
    struct State
    {
        RangesInDataParts parts;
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
        UInt64 count = computeCountForPart(part, slice, *resolved, reader_settings, check_cancelled);

        /// Report the rows of the selected ranges as processed instead of the one-row output chunk,
        /// the same as `ReadFromMergeTree` does, so `read_rows` and the `READ_ROWS` quota match the unoptimized read.
        /// The first slice of a part reports all its rows.
        if (slice.begin == 0)
            progress(part.getRowsCount(), 0);
        auto agg_count = std::make_shared<AggregateFunctionCount>(DataTypes{});
        return Chunk(Columns{createSingleCountStateColumn(agg_count, count)}, 1);
    }

private:
    StatePtr state;
    std::shared_ptr<const ReadFromTextIndexCount::ResolvedQuery> resolved;
    MergeTreeReaderSettings reader_settings;
    QueryStatusPtr query_status;
};

/// The rows of a slice of a part counted by one source for a phrase of several tokens: about 64 chunks of phrase results.
constexpr size_t phrase_slice_rows = 64 * TextIndexPhraseChunkMatcher::PHRASE_CACHE_CHUNK_ROWS;

SharedHeader makeCountHeader(const String & count_column_name)
{
    auto agg_count = std::make_shared<AggregateFunctionCount>(DataTypes{});
    auto type = std::make_shared<DataTypeAggregateFunction>(agg_count, DataTypes{}, Array{});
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

    /// A phrase of several tokens is matched chunk by chunk, so the parts are split into slices of whole chunks
    /// claimed by all streams, and a large part is counted in parallel. Otherwise each part is one slice.
    const bool split_parts = resolved->predicate.type == Predicate::Type::Query
        && resolved->predicate.query->getSearchMode() == TextSearchMode::Phrase && resolved->predicate.query->getPhraseTokens().size() > 1;
    const size_t max_streams = std::max<size_t>(1, num_streams);
    constexpr size_t chunk_rows = TextIndexPhraseChunkMatcher::PHRASE_CACHE_CHUNK_ROWS;
    auto divide_round_up = [](size_t value, size_t divisor) { return (value + divisor - 1) / divisor; };

    size_t rows_of_all_parts = 0;
    for (const auto & part : state->parts)
        rows_of_all_parts += part.data_part->rows_count;

    for (size_t part_idx = 0; part_idx < state->parts.size(); ++part_idx)
    {
        const size_t part_rows = state->parts[part_idx].data_part->rows_count;
        if (part_rows == 0)
        {
            state->slices.emplace_back(part_idx, RowsRange(0, 0));
            continue;
        }

        /// A part gets a multiple of its share of the streams in slices of about equal size, so the streams finish together.
        size_t slice_rows = part_rows;
        if (split_parts)
        {
            const size_t part_streams = std::max<size_t>(1, max_streams * part_rows / rows_of_all_parts);
            const size_t num_slices = std::max<size_t>(1, divide_round_up(part_rows, phrase_slice_rows) / part_streams) * part_streams;
            slice_rows = divide_round_up(divide_round_up(part_rows, num_slices), chunk_rows) * chunk_rows;
        }
        for (size_t begin = 0; begin < part_rows; begin += slice_rows)
            state->slices.emplace_back(part_idx, RowsRange(begin, std::min(begin + slice_rows, part_rows) - 1));
    }

    /// The first slices of all parts go first, so the parts are analyzed in parallel.
    std::stable_sort(state->slices.begin(), state->slices.end(),
        [](const auto & lhs, const auto & rhs) { return lhs.second.begin < rhs.second.begin; });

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
