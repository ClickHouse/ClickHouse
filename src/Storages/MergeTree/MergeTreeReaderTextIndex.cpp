#include <Columns/ColumnsCommon.h>
#include <IO/ReadHelpers.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/TextIndexAnalyzer.h>
#include <Storages/MergeTree/IPostingListCodec.h>
#include <Storages/MergeTree/PostingListBlockCodec.h>
#include <Storages/MergeTree/MergeTreeReaderTextIndex.h>
#include <Storages/MergeTree/TextIndexPhraseSearch.h>
#include <Storages/MergeTree/PostingListCursor.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/TextIndexUtils.h>
#include <Interpreters/Context.h>
#include <Common/logger_useful.h>
#include <Columns/ColumnsNumber.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Core/Settings.h>

#include <algorithm>
#include <optional>

namespace ProfileEvents
{
    extern const Event TextIndexReaderTotalMicroseconds;
    extern const Event TextIndexFilledFromFoldedPostings;
}

namespace DB
{

namespace Setting
{
    extern const SettingsTextIndexPostingListApplyMode text_index_posting_list_apply_mode;
    extern const SettingsTextIndexPostingsIntersectionAlgorithm text_index_postings_intersection_algorithm;
    extern const SettingsFloat text_index_hint_max_selectivity;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

MergeTreeReaderTextIndex::MergeTreeReaderTextIndex(
    const IMergeTreeReader * main_reader_,
    IndexReadTask index_read_task_,
    const NamesAndTypesList & columns_,
    MergeTreeIndexGranulePtr index_granule_)
    : IMergeTreeReader(
        main_reader_->data_part_info_for_read,
        columns_,
        /*virtual_fields=*/ {},
        main_reader_->storage_snapshot,
        main_reader_->storage_settings,
        Context::getGlobalContextInstance()->getIndexUncompressedCache().get(),
        /*columns_cache=*/ nullptr,
        Context::getGlobalContextInstance()->getIndexMarkCache().get(),
        main_reader_->all_mark_ranges,
        main_reader_->settings)
    , index_read_task(std::move(index_read_task_))
    , can_read_incomplete_granules(main_reader_->canReadIncompleteGranules())
    , condition_text(std::dynamic_pointer_cast<MergeTreeIndexConditionText>(index_read_task.index.condition_template->generateUnsubstituted()))
    , resolved_searches(columns_.size())
    , phrase_streams(columns_.size())
    , phrase_chunks(columns_.size())
{
    search_queries.reserve(columns_.size());

    for (const auto & column : columns_)
    {
        if (!column.name.starts_with(TEXT_INDEX_VIRTUAL_COLUMN_PREFIX) || !WhichDataType(column.type).isUInt8())
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Column {} with type {} should not be filled by text index reader",
                column.name, column.type->getName());
        }

        auto task_column_it = std::ranges::find(index_read_task.columns, column.name, &IndexReadTask::Column::name);
        if (task_column_it == index_read_task.columns.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} is not in the read task of the text index '{}'", column.name, index_read_task.index.index->index.name);

        search_queries.push_back(task_column_it->search_query);
    }

    auto data_part = getDataPart();
    auto index_format = index_read_task.index.index->getDeserializedFormat(*data_part, index_read_task.index.index->getFileName());
    chassert(index_format);

    MergeTreeIndexDeserializationState state
    {
        .version = index_format.version,
        .condition = condition_text.get(),
        .part_info = *data_part_info_for_read,
        .index = *index_read_task.index.index,
        .readable_ranges = nullptr,
        .text_index_read_postings = true,
        .index_read_task = &index_read_task,
        .reader_settings = settings,
    };

    deserialization_state = std::make_unique<MergeTreeIndexDeserializationState>(std::move(state));

    /// Lazy mode is requested per query; actual support is determined from the on-disk sparse-index header.
    const auto & ctx_settings = condition_text->getContext()->getSettingsRef();
    const auto apply_mode = ctx_settings[Setting::text_index_posting_list_apply_mode].value;

    lazy_mode_requested = (apply_mode == TextIndexPostingListApplyMode::Lazy);
    intersection_algorithm = ctx_settings[Setting::text_index_postings_intersection_algorithm].value;

    if (index_granule_)
        setIndexGranule(std::move(index_granule_));
}

void MergeTreeReaderTextIndex::setIndexGranule(MergeTreeIndexGranulePtr index_granule)
{
    chassert(index_granule);
    granule = std::dynamic_pointer_cast<const MergeTreeIndexGranuleText>(index_granule);
    auto postings_codec = PostingListCodecFactory::createPostingListCodec(granule->getPostingsCodecType());

    /// Lazy mode requires the per-segment block-index section (from `V1_WithCodec` onward) and
    /// pure-token queries — pattern predicates take the eager materialize path.
    use_lazy_mode = lazy_mode_requested
        && postings_codec->getType() != IPostingListCodec::Type::None
        && granule->getSerializationVersion() >= MergeTreeTextIndexSerializationVersion::V1_WithCodec
        && !condition_text->hasSearchPatterns();

    postings_serialization = PostingsSerialization(std::move(postings_codec), granule->getSerializationVersion(), granule->getScoringKind());

    const auto hint_max_selectivity = static_cast<double>(condition_text->getContext()->getSettingsRef()[Setting::text_index_hint_max_selectivity]);
    column_sources.clear();
    for (const auto & search_query : search_queries)
        column_sources.push_back(granule->getAnalyzer().getColumnSource(*search_query, data_part_info_for_read->getRowCount(), hint_max_selectivity));
}

NameSet MergeTreeReaderTextIndex::getColumnsToCompute()
{
    auto may_need_predicate = [](const auto & search_query)
    {
        return search_query->getDirectReadMode() == TextIndexDirectReadMode::Exact
            && (!search_query->getPatterns().empty() || search_query->getSearchMode() == TextSearchMode::Phrase);
    };

    if (std::ranges::none_of(search_queries, may_need_predicate))
        return {};

    /// The granule is not set in the distributed index analysis.
    if (!granule)
        readGranule();

    NameSet result;
    size_t i = 0;
    for (const auto & column : columns_to_read)
        if (column_sources[i++] == TextIndexColumnSource::Predicate)
            result.insert(column.name);
    return result;
}

void MergeTreeReaderTextIndex::updateAllMarkRanges(const MarkRanges & ranges)
{
    IMergeTreeReader::updateAllMarkRanges(ranges);

    if (!ranges.empty())
    {
        const auto & index_granularity = data_part_info_for_read->getIndexGranularity();
        size_t row_begin = index_granularity.getMarkStartingRow(ranges.front().begin);
        size_t row_end = index_granularity.getMarkStartingRow(ranges.back().end);

        if (row_begin != row_end)
            cleanupPostingsBlocks(RowsRange(row_begin, row_end - 1));
    }
}

MergeTreeDataPartPtr MergeTreeReaderTextIndex::getDataPart() const
{
    const auto * loaded_data_part = typeid_cast<const LoadedMergeTreeDataPartInfoForReader *>(data_part_info_for_read.get());
    if (!loaded_data_part)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Reading text index is supported only for loaded data parts");

    return loaded_data_part->getDataPart();
}

void MergeTreeReaderTextIndex::readGranule()
{
    auto substreams = index_read_task.index.index->getSubstreams();
    auto data_part = getDataPart();

    LOG_TRACE(getLogger("MergeTreeReaderTextIndex"), "Reading text index granule for data part '{}'", data_part->getDataPartStorage().getFullPath());

    auto sparse_index_stream = makeTextIndexInputStream(*data_part_info_for_read, index_read_task.index.index->getFileName(), substreams[0], settings, /*expected_buffer_size=*/ std::nullopt);
    resetCursors();

    /// The analysis opens the index stream only on a header cache miss, and the dictionary and postings streams itself.
    MergeTreeIndexInputStreams streams;
    streams[MergeTreeIndexSubstream::Type::Regular] = sparse_index_stream.get();

    auto granule_ptr = index_read_task.index.index->createIndexGranule();
    granule_ptr->deserializeBinaryWithMultipleStreams(streams, *deserialization_state);
    setIndexGranule(std::move(granule_ptr));
}

PostingListCursorPtr MergeTreeReaderTextIndex::makeLazyCursor(std::string_view token, const TokenPostingsInfo & token_info)
{
    if (!(token_info.header & PostingsSerialization::Flags::IsCompressed))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected token for lazy mode: {}. Multi-block postings must be compressed", token);

    return std::make_shared<PostingListCursor>(
        getPostingsStream(token, token_info),
        token_info,
        granule->getScoringKind(),
        condition_text->postingsCache().get(),
        granule->getIndexIdForCaches());
}

void MergeTreeReaderTextIndex::initializePositionsFile()
{
    const auto & index = *index_read_task.index.index;
    auto index_format = index.getDeserializedFormat(*getDataPart(), index.getFileName());
    positions_file = TextIndexPositionsFile::find(index, index_format, *data_part_info_for_read, settings);
}

size_t MergeTreeReaderTextIndex::readRows(
    size_t from_mark,
    size_t /*current_range_last_mark*/,
    bool continue_reading,
    size_t max_rows_to_read,
    MutableColumns & res_columns, Columns & /* shared_columns */)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::TextIndexReaderTotalMicroseconds);
    const auto & index_granularity = data_part_info_for_read->getIndexGranularity();

    size_t from_row = 0;
    if (continue_reading)
    {
        from_mark = current_mark;
        from_row = current_row;
    }
    else
    {
        from_row = index_granularity.getMarkStartingRow(from_mark);

        /// Backward jump invalidates the per-token cursor cache: cached cursors are
        /// forward-only (their `linearOr` / `linearAnd` / `advance` walk segments from
        /// `current_segment_idx` onward), so they cannot serve an earlier row.
        if (from_row < current_row)
            resetCursors();
    }

    size_t total_rows = data_part_info_for_read->getRowCount();
    if (from_row < total_rows)
        max_rows_to_read = std::min(max_rows_to_read, total_rows - from_row);
    else
        max_rows_to_read = 0;

    size_t total_marks = index_granularity.getMarksCountWithoutFinal();

    if (res_columns.empty())
    {
        /// Keep `current_mark` the mark containing `current_row`, as the main loop does.
        current_row = from_row + max_rows_to_read;
        current_mark = from_mark;
        while (current_mark < total_marks && index_granularity.getMarkStartingRow(current_mark + 1) <= current_row)
            ++current_mark;

        return max_rows_to_read;
    }

    size_t read_rows = 0;
    createEmptyColumns(res_columns, max_rows_to_read);

    if (!is_initialized && max_rows_to_read > 0)
    {
        /// Granule may be not set in the distributed index analysis.
        /// TODO: implement distributed index analysis for text index.
        if (!granule)
            readGranule();

        is_initialized = true;
        initializePositionsFile();
    }

    if (max_rows_to_read > 0)
        if (auto it = std::ranges::find(column_sources, TextIndexColumnSource::Predicate); it != column_sources.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Text index '{}' cannot fill column '{}' in part '{}', it must be computed by its predicate",
                index_read_task.index.index->index.name, columns_to_read[it - column_sources.begin()].name, data_part_info_for_read->getPartName());

    std::optional<size_t> last_processed_mark;

    while (read_rows < max_rows_to_read && from_mark < total_marks)
    {
        /// Postings are addressed per mark: rows past a mark's last row belong to the next mark
        /// and would resolve against the wrong posting lists.
        size_t mark_begin_row = index_granularity.getMarkStartingRow(from_mark);
        size_t mark_end_row = mark_begin_row + index_granularity.getMarkRows(from_mark);

        if (from_row < mark_begin_row || from_row >= mark_end_row)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Text index reader position is out of sync: row {} is outside of mark {} with rows [{}, {})",
                from_row, from_mark, mark_begin_row, mark_end_row);
        }

        size_t rows_left_in_mark = mark_end_row - from_row;
        size_t rows_to_read = std::min(rows_left_in_mark, max_rows_to_read - read_rows);

        /// In lazy mode skip per-mark Roaring Bitmap materialization — cursors decode on demand.
        std::vector<PostingList> mark_postings;

        if (!use_lazy_mode)
            mark_postings = buildPostingsForMark(from_mark, RowsRange(from_row, from_row + rows_to_read - 1));

        for (size_t i = 0; i < res_columns.size(); ++i)
        {
            /// Filled once for all rows read, after the loop.
            if (getFoldedPostings(i))
                continue;

            auto & column_mutable = *res_columns[i];

            if (column_sources[i] == TextIndexColumnSource::AlwaysTrue)
            {
                auto & column_data = assert_cast<ColumnUInt8 &>(column_mutable).getData();
                column_data.resize_fill(column_mutable.size() + rows_to_read, 1);
            }
            else if (const auto & search_query = search_queries[i];
                     search_query && search_query->getSearchMode() == TextSearchMode::Phrase)
            {
                /// Phrase queries are resolved from positional data (.pos), not per-mark posting lists.
                applyPostingsPhrase(column_mutable, i, from_row, rows_to_read);
            }
            else if (use_lazy_mode)
            {
                fillColumnLazy(column_mutable, i, from_row, rows_to_read);
            }
            else
            {
                fillColumn(column_mutable, mark_postings[i], from_row, rows_to_read);
            }
        }

        from_row += rows_to_read;
        read_rows += rows_to_read;
        last_processed_mark = from_mark;

        if (from_row == mark_end_row)
            ++from_mark;
    }

    /// Remove blocks that are no longer needed; those covering the mark the next read continues in are kept.
    if (last_processed_mark)
    {
        if (auto rows_range = getRowsRangeForMark(*last_processed_mark))
            cleanupPostingsBlocks(*rows_range);
    }

    if (read_rows > 0)
    {
        for (size_t i = 0; i < res_columns.size(); ++i)
        {
            if (const auto * folded_postings = getFoldedPostings(i))
            {
                fillColumnFromPostings(*res_columns[i], *folded_postings, from_row - read_rows, read_rows);
            }
        }
    }

    current_mark = from_mark;
    current_row = from_row;
    return read_rows;
}

void MergeTreeReaderTextIndex::createEmptyColumns(MutableColumns & columns, size_t max_rows_to_read) const
{
    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (columns[i] == nullptr)
        {
            auto column = columns_to_read[i].type->createColumn(*serializations[i]);
            column->reserve(max_rows_to_read);
            columns[i] = std::move(column);
        }
    }
}

std::unique_ptr<MergeTreeReaderStream> MergeTreeReaderTextIndex::makePostingsStream(const TokenPostingsInfo & token_info) const
{
    return makeTextIndexPostingsStream(
        *data_part_info_for_read,
        index_read_task.index.index->getFileName(),
        index_read_task.index.index->getSubstreams()[2],
        settings,
        token_info);
}

MergeTreeReaderStream & MergeTreeReaderTextIndex::getPostingsStream(std::string_view token, const TokenPostingsInfo & token_info)
{
    auto [it, inserted] = postings_streams.try_emplace(token);
    if (inserted)
        it->second = makePostingsStream(token_info);

    return *it->second;
}

std::optional<RowsRange> MergeTreeReaderTextIndex::getRowsRangeForMark(size_t mark) const
{
    const auto & index_granularity = data_part_info_for_read->getIndexGranularity();
    size_t row_begin = index_granularity.getMarkStartingRow(mark);
    size_t row_end = index_granularity.getMarkStartingRow(mark + 1);

    if (row_begin == row_end)
        return {};

    return RowsRange(row_begin, row_end - 1);
}

std::vector<PostingList> MergeTreeReaderTextIndex::buildPostingsForMark(size_t mark, const RowsRange & slice_range)
{
    std::vector<PostingList> result(columns_to_read.size());
    auto mark_range = getRowsRangeForMark(mark);

    if (!mark_range.has_value())
        return result;

    /// Clip to `slice_range`, not the full mark, so postings stay in bounds on partial-mark
    /// reads (`max_rows_to_read` stops inside the mark).
    auto effective_range = mark_range->intersectWith(slice_range);
    if (!effective_range.has_value())
        return result;

    const auto & analyzer = granule->getAnalyzer();
    PostingList range_posting;

    for (size_t i = 0; i < columns_to_read.size(); ++i)
    {
        if (column_sources[i] != TextIndexColumnSource::Postings)
            continue;

        const auto & search_query = search_queries[i];
        if (search_query->getTokens().empty() && search_query->getPatterns().empty())
            continue;

        if (getFoldedPostings(i))
            continue;

        if (range_posting.isEmpty())
            range_posting.addRangeClosed(static_cast<UInt32>(effective_range->begin), static_cast<UInt32>(effective_range->end));

        /// Phrase queries are resolved from positional data (.pos) in applyPostingsPhrase,
        /// not from per-mark posting lists.
        if (search_query->getSearchMode() == TextSearchMode::Phrase)
            continue;

        result[i] = buildPostingsForQuery(*search_query, analyzer, *effective_range, range_posting);
    }

    return result;
}

PostingList MergeTreeReaderTextIndex::buildPostingsForQuery(
    const TextSearchQuery & query,
    const TextIndexAnalyzer & analyzer,
    const RowsRange & range,
    PostingList & range_posting)
{
    const auto & query_builder = analyzer.getQueryBuilder(query);
    if (query_builder.is_failed)
        return {};

    std::optional<PostingList> result;
    if (query_builder.postings)
        result = *query_builder.postings & range_posting;

    if (!query_builder.needReadPostings())
        return result.value_or(PostingList{});

    for (const auto & [token, token_info] : query_builder.tokens)
    {
        if (!analyzer.isTokenNeeded(token) || analyzer.hasReadPostings(token))
            continue;

        auto read_blocks = readPostingsBlocksForToken(token, *token_info, range);
        if (read_blocks.empty())
        {
            if (query.getSearchMode() == TextSearchMode::All)
                return {};
            else
                continue;
        }

        PostingList large_postings = (*read_blocks.front() & range_posting);
        for (size_t i = 1; i < read_blocks.size(); ++i)
            large_postings |= (*read_blocks[i] & range_posting);

        if (!result)
            result = std::move(large_postings);
        else if (query.getSearchMode() == TextSearchMode::All)
            *result &= large_postings;
        else if (query.getSearchMode() == TextSearchMode::Any)
            *result |= large_postings;

        if (query.getSearchMode() == TextSearchMode::All && result && result->isEmpty())
            return {};
    }

    return result.value_or(PostingList{});
}

std::vector<PostingListPtr> MergeTreeReaderTextIndex::readPostingsBlocksForToken(std::string_view token, const TokenPostingsInfo & token_info, const RowsRange & range)
{
    if (!postings_serialization.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Postings serialization is not set");

    auto blocks_to_read = token_info.getBlocksToRead(range);

    if (blocks_to_read.empty())
        return {};

    std::vector<PostingListPtr> result;
    auto & postings_stream = getPostingsStream(token, token_info);

    for (const auto & block_idx : blocks_to_read)
    {
        auto [it, inserted] = postings_blocks[token].try_emplace(block_idx);

        if (inserted)
        {
            it->second = MergeTreeIndexGranuleText::readPostingsBlock(
                postings_stream,
                *deserialization_state,
                token_info,
                block_idx,
                postings_serialization.value(),
                granule->getIndexIdForCaches());
        }

        result.push_back(it->second);
    }

    return result;
}

void MergeTreeReaderTextIndex::resetCursors()
{
    lazy_cursors.clear();
    resolved_searches.assign(resolved_searches.size(), {});
    for (auto & stream : phrase_streams)
        stream.reset();
    phrase_chunks.assign(phrase_chunks.size(), {});
}

void MergeTreeReaderTextIndex::cleanupPostingsBlocks(const RowsRange & range)
{
    if (!granule)
        return;

    const auto & analyzer = granule->getAnalyzer();
    const auto & token_infos = analyzer.getAllTokenInfos();

    for (const auto & [token, token_info] : token_infos)
    {
        auto it = postings_blocks.find(token);
        if (it == postings_blocks.end())
            continue;

        for (size_t i = 0; i < token_info->ranges.size(); ++i)
        {
            if (!token_info->ranges[i].intersects(range))
                it->second.erase(i);
        }
    }
}

void MergeTreeReaderTextIndex::fillColumn(IColumn & column, const PostingList & postings, size_t row_offset, size_t num_rows)
{
    auto & column_data = assert_cast<ColumnUInt8 &>(column).getData();
    size_t old_size = column_data.size();
    column_data.resize_fill(old_size + num_rows, 0);

    size_t cardinality = postings.cardinality();
    if (cardinality == 0)
        return;

    indices_buffer.resize(cardinality);
    postings.toUint32Array(indices_buffer.data());

    for (size_t i = 0; i < cardinality; ++i)
    {
        size_t relative_row_number = indices_buffer[i] - row_offset;
        chassert(relative_row_number < num_rows);
        column_data[old_size + relative_row_number] = 1;
    }
}

const PostingList * MergeTreeReaderTextIndex::getFoldedPostings(size_t column_idx) const
{
    if (column_sources[column_idx] == TextIndexColumnSource::AlwaysFalse)
        return &empty_postings;

    if (use_lazy_mode || column_sources[column_idx] == TextIndexColumnSource::AlwaysTrue)
        return nullptr;

    const auto & search_query = search_queries[column_idx];
    if (search_query->getSearchMode() == TextSearchMode::Phrase)
        return nullptr;

    if (search_query->getTokens().empty() && search_query->getPatterns().empty())
        return &empty_postings;

    const auto & query_builder = granule->getAnalyzer().getQueryBuilder(*search_query);
    if (query_builder.is_failed)
        return &empty_postings;

    if (query_builder.needReadPostings())
        return nullptr;

    return query_builder.postings ? &*query_builder.postings : &empty_postings;
}

void MergeTreeReaderTextIndex::fillColumnFromPostings(IColumn & column, const PostingList & postings, size_t row_offset, size_t num_rows)
{
    ProfileEvents::increment(ProfileEvents::TextIndexFilledFromFoldedPostings);

    /// Posting-list row ids are 32-bit, so a larger offset cannot legitimately occur.
    if (row_offset > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Text index posting lists do not support row offset larger than UINT32_MAX, got {}", row_offset);

    PostingList range;
    range.addRangeClosed(static_cast<UInt32>(row_offset), static_cast<UInt32>(std::min<size_t>(row_offset + num_rows - 1, std::numeric_limits<UInt32>::max())));
    fillColumn(column, postings & range, row_offset, num_rows);
}

MergeTreeReaderTextIndex::ResolvedSearch MergeTreeReaderTextIndex::resolveSearch(size_t column_idx)
{
    ResolvedSearch resolved;

    const auto & search_query = search_queries[column_idx];
    chassert(search_query);
    chassert(search_query->getPatterns().empty());

    /// Fill zeros without tokens.
    if (search_query->getTokens().empty())
        return resolved;

    const auto & analyzer = granule->getAnalyzer();
    const auto & query_builder = analyzer.getQueryBuilder(*search_query);

    if (query_builder.is_failed)
        return resolved;

    if (query_builder.needReadPostings())
    {
        for (const auto & [token, token_info] : query_builder.tokens)
        {
            if (!analyzer.isTokenNeeded(token) || analyzer.hasReadPostings(token))
                continue;

            auto cursor = makeLazyCursor(token, *token_info);
            resolved.cursors.emplace_back(cursor.get());
            lazy_cursors.emplace_back(std::move(cursor));
        }
    }

    if (query_builder.postings && !query_builder.postings->isEmpty())
    {
        /// Build a cursor over the sorted array of postings, shared by all readers of the granule.
        auto cursor = std::make_shared<PostingListCursor>(query_builder.getFlatPostings());
        resolved.cursors.emplace_back(cursor.get());
        lazy_cursors.emplace_back(std::move(cursor));
    }

    if (resolved.cursors.empty())
        return resolved;

    resolved.mode = search_query->getSearchMode();

    if (resolved.mode == TextSearchMode::Any)
    {
        sortCursorsForUnion(resolved.cursors);
    }
    else if (resolved.mode == TextSearchMode::All)
    {
        sortCursorsForIntersection(resolved.cursors);
        resolved.intersection_algorithm = chooseIntersectionAlgorithm(resolved.cursors, intersection_algorithm);
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid search mode: {}", resolved.mode);
    }

    return resolved;
}

void MergeTreeReaderTextIndex::fillColumnLazy(IColumn & column, size_t column_idx, size_t row_offset, size_t num_rows)
{
    auto & column_data = assert_cast<ColumnUInt8 &>(column).getData();
    size_t old_size = column_data.size();
    auto & resolved = resolved_searches[column_idx];

    if (!resolved.has_value())
        resolved = resolveSearch(column_idx);

    column_data.resize_fill(old_size + num_rows, 0);

    if (resolved->cursors.empty())
        return;

    if (resolved->mode == TextSearchMode::Any)
        lazyUnionPostingLists(column, resolved->cursors, old_size, row_offset, num_rows);
    else
        lazyIntersectPostingLists(column, resolved->cursors, old_size, row_offset, num_rows, resolved->intersection_algorithm, lazy_postings_stats);
}

TextIndexPhraseStream & MergeTreeReaderTextIndex::getPhraseStream(size_t column_idx, size_t begin)
{
    /// The cursors only move forward, so a stream already past `begin` is rebuilt, e.g. after an evicted chunk.
    auto & stream = phrase_streams[column_idx];
    if (!stream || stream->next_row > begin)
    {
        const TextIndexPhraseSources sources
        {
            .granule = *granule,
            .postings_streams = postings_streams,
            .make_postings_stream = [this](const TokenPostingsInfo & token_info) { return makePostingsStream(token_info); },
            .postings_serialization = *postings_serialization,
            .postings_cache = condition_text->postingsCache().get(),
            .positions_file = *positions_file,
        };
        stream = TextIndexPhraseStream::create(*search_queries[column_idx], sources);
    }
    return *stream;
}

void MergeTreeReaderTextIndex::applyPostingsPhrase(IColumn & column, size_t column_idx, size_t row_offset, size_t num_rows)
{
    auto & column_data = assert_cast<ColumnUInt8 &>(column).getData();
    size_t column_offset = column_data.size();
    column_data.resize_fill(column_offset + num_rows, 0);

    const auto & search_query = *search_queries[column_idx];
    if (!positions_file || search_query.getPhraseTokens().empty())
        return;

    if (granule->getAnalyzer().getQueryBuilder(search_query).is_failed)
        return;

    UInt8 * out = column_data.data() + column_offset;
    if (search_query.getPhraseTokens().size() == 1)
    {
        getPhraseStream(column_idx, row_offset).matchToken(out, row_offset, num_rows);
        return;
    }

    /// Results are cached per aligned chunk of rows, so windows of any shape share them.
    constexpr size_t chunk_rows = TextIndexPhraseChunkMatcher::PHRASE_CACHE_CHUNK_ROWS;
    const size_t end = row_offset + num_rows;
    for (size_t chunk_begin = row_offset - row_offset % chunk_rows; chunk_begin < end; chunk_begin += chunk_rows)
    {
        auto & chunk = phrase_chunks[column_idx];
        if (!chunk.matching || chunk.begin != chunk_begin)
        {
            auto matching = getTextIndexPhraseChunk(
                *condition_text->postingsCache(), granule->getIndexIdForCaches(), search_query, chunk_begin,
                [&]() -> TextIndexPhraseStream & { return getPhraseStream(column_idx, chunk_begin); });

            chunk = {chunk_begin, std::move(matching)};
        }

        const auto & matching = *chunk.matching;
        for (const auto * it = std::lower_bound(matching.begin(), matching.end(), row_offset); it != matching.end() && *it < end; ++it)
            out[*it - row_offset] = 1;
    }
}

void MergeTreeReaderTextIndex::setPrecomputedGranule(const IndexGranulesMap & granules)
{
    auto it = granules.find(index_read_task.index.index->index.name);

    /// The read tasks of a part usually pass the same granule, and the state of the reader stays valid from one task
    /// to the next: `readRows` resets the cursors when a task starts before the previous one, and
    /// `updateAllMarkRanges` drops the posting blocks outside the ranges of the new task.
    /// A different granule invalidates all the state keyed into the previous one.
    if (it != granules.end() && it->second && it->second != granule)
    {
        resetCursors();
        postings_blocks.clear();
        postings_streams.clear();
        setIndexGranule(it->second);
    }
}

MergeTreeReaderPtr createMergeTreeReaderTextIndex(
    const IMergeTreeReader * main_reader,
    const IndexReadTask & index_read_task,
    const NamesAndTypesList & columns_to_read,
    MergeTreeIndexGranulePtr index_granule)
{
    return std::make_unique<MergeTreeReaderTextIndex>(main_reader, index_read_task, columns_to_read, std::move(index_granule));
}

}
