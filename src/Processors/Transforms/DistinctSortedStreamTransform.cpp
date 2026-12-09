#include <Processors/QueryResultPreview.h>
#include <Processors/Transforms/DistinctSortedStreamTransform.h>
#include <Processors/Transforms/DistinctTransform.h>

#include <Columns/ColumnConst.h>
#include <Common/typeid_cast.h>
#include <Core/SortCursor.h>
#include <Processors/Transforms/DistinctSetFilter.h>
#include <Columns/replaceNegativeZeros.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace FailPoints
{
    extern const char distinct_sorted_stream_transform_pause[];
}


namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SET_SIZE_LIMIT_EXCEEDED;
}

/// Poll cancellation every this many rows while skipping plain (no-hash-table) ranges,
/// so KILL QUERY interrupts long equal-key runs instead of waiting for the whole chunk.
constexpr size_t poll_interval = 4096;

namespace
{
/// The column and row holding the value at `row`: a constant holds it once, in its nested column.
std::pair<const IColumn *, size_t> getValueSource(const IColumn & column, size_t row)
{
    if (const auto * const_column = typeid_cast<const ColumnConst *>(&column))
        return {&const_column->getDataColumn(), 0};
    return {&column, row};
}
}

DistinctSortedStreamTransform::DistinctSortedStreamTransform(
    SharedHeader header_,
    const SizeLimits & output_size_limits_,
    UInt64 limit_hint_,
    const SortDescription & sorted_columns_descr_,
    const Names & source_columns)
    : ISimpleTransform(header_, header_, true)
    , limit_hint(limit_hint_)
    , output_size_limits(output_size_limits_)
    , sorted_columns_descr(sorted_columns_descr_)
{
    /// calculate sorted columns positions
    sorted_columns_pos.reserve(sorted_columns_descr.size());
    for (auto const & descr : sorted_columns_descr)
    {
        size_t pos = header_->getPositionByName(descr.column_name);
        sorted_columns_pos.emplace_back(pos);
    }

    /// calculate non-sorted columns positions
    other_columns_pos.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        size_t pos = header_->getPositionByName(source_column);
        if (std::find(sorted_columns_pos.begin(), sorted_columns_pos.end(), pos) != sorted_columns_pos.end())
            continue;

        const auto & col = header_->getByPosition(pos).column;
        if (col && !isColumnConst(*col))
            other_columns_pos.emplace_back(pos);
    }

    materialized_columns_pos = calculateDistinctKeyColumnsPositions(*header_, {});

    /// reserve space in auxiliary column vectors for processing
    sorted_columns.reserve(sorted_columns_pos.size());
    other_columns.reserve(other_columns_pos.size());
    prev_chunk_latest_key.reserve(sorted_columns.size());

    all_distinct_columns_pos.reserve(sorted_columns_pos.size() + other_columns_pos.size());
    all_distinct_columns_pos.insert(all_distinct_columns_pos.end(), sorted_columns_pos.begin(), sorted_columns_pos.end());
    all_distinct_columns_pos.insert(all_distinct_columns_pos.end(), other_columns_pos.begin(), other_columns_pos.end());
}

void DistinctSortedStreamTransform::initChunkProcessing(const Columns & input_columns)
{
    sorted_columns.clear();
    for (size_t pos : sorted_columns_pos)
        sorted_columns.emplace_back(input_columns[pos].get());

    other_columns.clear();
    for (size_t pos : other_columns_pos)
        other_columns.emplace_back(input_columns[pos].get());

    /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
    other_columns_holder.clear();
    replaceNegativeZeros(other_columns, other_columns_holder);

    if (!other_columns.empty() && data.type == ClearableSetVariants::Type::EMPTY)
        data.init(ClearableSetVariants::chooseMethod(other_columns, other_columns_sizes));
}

template <bool clear_data>
size_t DistinctSortedStreamTransform::ordinaryDistinctOnRange(IColumnFilter & filter, const size_t range_begin, const size_t range_end)
{
    return data.callOnMethod([&](auto & method)
    {
        if constexpr (clear_data)
            method.data.clear();
        return buildFilterForRange(method, filter, range_begin, range_end);
    });
}

template <typename Method>
size_t DistinctSortedStreamTransform::buildFilterForRange(
    Method & method, IColumnFilter & filter, const size_t range_begin, const size_t range_end)
{
    /// The state is built per equal-range of the sorted prefix but the columns span the whole chunk,
    /// so the range it will be asked about has to be passed explicitly.
    ColumnsHashing::SubRangeState<typename Method::State> state(other_columns, other_columns_sizes, nullptr, {range_begin, range_end});

    size_t count = 0;
    for (size_t i = range_begin; i < range_end; ++i)
    {
        if ((i & 0xFFF) == 0)
        {
            if (i > 0) [[unlikely]]
                FailPointInjection::pauseFailPoint(FailPoints::distinct_sorted_stream_transform_pause);
            if (isCancelled())
            {
                /// The caller discards the chunk, so the rest of the filter is never consumed:
                /// filling it would do the whole suffix of the cancellation that just arrived.
                LOG_TEST(getLogger("DistinctSortedStreamTransform"), "Cancelled while hashing a range at a poll site");
                return count;
            }
        }

        const auto emplace_result = state.emplaceKey(method.data, i, data.string_pool);

        /// emit the record if there is no such key in the current set, skip otherwise
        filter[i] = emplace_result.isInserted();
        if (emplace_result.isInserted())
            ++count;
    }
    return count;
}

bool DistinctSortedStreamTransform::fillFilterRangeWithPolling(IColumnFilter & filter, const size_t begin, const size_t end)
{
    size_t pos = begin;
    while (end - pos > poll_interval)
    {
        std::fill(filter.begin() + pos, filter.begin() + pos + poll_interval, 0);
        pos += poll_interval;
        FailPointInjection::pauseFailPoint(FailPoints::distinct_sorted_stream_transform_pause);
        if (isCancelled())
        {
            /// The caller discards the chunk, so the rest of the filter is never consumed.
            LOG_TEST(getLogger("DistinctSortedStreamTransform"), "Cancelled while skipping a plain range at a poll site");
            return false;
        }
    }

    std::fill(filter.begin() + pos, filter.begin() + end, 0);
    return true;
}

void DistinctSortedStreamTransform::saveLatestKey(const size_t row_pos)
{
    prev_chunk_latest_key.clear();
    for (const auto & col : sorted_columns)
    {
        const auto [source, source_row] = getValueSource(*col, row_pos);
        prev_chunk_latest_key.emplace_back(source->cloneEmpty());
        prev_chunk_latest_key.back()->insertFrom(*source, source_row);
    }
}

bool DistinctSortedStreamTransform::isLatestKeyFromPrevChunk(const size_t row_pos) const
{
    for (size_t i = 0, s = sorted_columns.size(); i < s; ++i)
    {
        const auto & sorted_column = *sorted_columns[i];
        /// temporary hardening due to suspious crashes in sqlancer tests
        if (unlikely(sorted_column.size() <= row_pos))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Unexpected size of a sorted column: size {}, row_pos {}, column position {}, type {}",
                sorted_column.size(),
                row_pos,
                i,
                sorted_column.getFamilyName());

        const auto [rhs, rhs_row] = getValueSource(sorted_column, row_pos);
        const int res = prev_chunk_latest_key[i]->compareAt(0, rhs_row, *rhs, sorted_columns_descr[i].nulls_direction);
        if (res != 0)
            return false;
    }
    return true;
}

std::pair<size_t, size_t> DistinctSortedStreamTransform::continueWithPrevRange(const size_t chunk_rows, IColumnFilter & filter)
{
    /// prev_chunk_latest_key is empty on very first transform() call
    /// or first row doesn't match a key from previous transform()
    if (prev_chunk_latest_key.empty() || !isLatestKeyFromPrevChunk(0))
        return {0, 0};

    size_t output_rows = 0;
    const size_t range_end = getEqualRangeEndAssumeSorted(key_runs, sorted_columns, sorted_columns_descr, 0, chunk_rows);
    if (other_columns.empty())
    {
        /// Skip the carried-over prefix from the previous transform, polling cancellation
        /// inside it so a long all-same-key chunk stays interruptible.
        if (!fillFilterRangeWithPolling(filter, 0, range_end))
        {
            LOG_TEST(getLogger("DistinctSortedStreamTransform"), "Cancelled while skipping the carried-over prefix");
            return {range_end, output_rows};
        }
        FailPointInjection::pauseFailPoint(FailPoints::distinct_sorted_stream_transform_pause);
        if (isCancelled())
        {
            LOG_TEST(getLogger("DistinctSortedStreamTransform"), "Cancelled at the carried-over prefix poll");
            return {range_end, output_rows};
        }
    }
    else
    {
        constexpr bool clear_data = false;
        output_rows = ordinaryDistinctOnRange<clear_data>(filter, 0, range_end);
        FailPointInjection::pauseFailPoint(FailPoints::distinct_sorted_stream_transform_pause);
        if (isCancelled())
        {
            LOG_TEST(getLogger("DistinctSortedStreamTransform"), "Cancelled while hashing the carried-over prefix");
            return {range_end, output_rows};
        }
    }

    return {range_end, output_rows};
}

void DistinctSortedStreamTransform::transform(Chunk & chunk)
{
    const size_t chunk_rows = chunk.getNumRows();
    if (unlikely(0 == chunk_rows))
        return;

    /// A query result preview is a self-contained chunk (see `QueryResultPreview.h`): deduplicate
    /// it standalone, with the generic hash-based method - it must not read or advance the
    /// range-tracking state of the sorted stream.
    if (isQueryResultPreview(chunk))
    {
        if (!tryEvaluateQueryResultPreview(chunk, *this, [&] { deduplicateChunkForQueryResultPreview(chunk, all_distinct_columns_pos); }))
            dropOutput();
        return;
    }

    removeSpecialColumnRepresentations(chunk);
    materializeChunk(chunk, materialized_columns_pos);

    Columns input_columns = chunk.detachColumns();
    /// split input columns into sorted and other("non-sorted") columns
    initChunkProcessing(input_columns);
    key_runs.reset(sorted_columns.size());

    /// build filter:
    /// (1) find range with the same values in sorted columns -> [range_begin, range_end)
    /// (2) for found range
    ///     if there is no "non-sorted" columns: filter out all rows in range except first one
    ///     otherwise: apply ordinary distinct
    /// (3) repeat until chunk is processed
    IColumn::Filter filter(chunk_rows);
    auto [range_begin, output_rows] = continueWithPrevRange(chunk_rows, filter); /// try to process chuck as continuation of previous one

    if (isCancelled())
    {
        /// Late bail-out: `continueWithPrevRange` already reported no cancellation, so nothing was
        /// interrupted at a poll site. A distinct message lets tests tell this apart from the polls.
        LOG_TEST(getLogger("DistinctSortedStreamTransform"), "Cancelled after the continuation range");
        stopReading();
        chunk.clear();
        return;
    }

    size_t last_checked_row = range_begin;
    size_t range_end = range_begin;
    while (range_end != chunk_rows)
    {
        // find new range [range_begin, range_end)
        range_end = getEqualRangeEndAssumeSorted(key_runs, sorted_columns, sorted_columns_descr, range_begin, chunk_rows);

        // update filter for range
        if (other_columns.empty())
        {
            filter[range_begin] = 1;
            if (!fillFilterRangeWithPolling(filter, range_begin + 1, range_end))
            {
                LOG_TEST(getLogger("DistinctSortedStreamTransform"), "Cancelled after skipping a plain range");
                break;
            }
            ++output_rows;
        }
        else if (range_end - range_begin == 1 && range_end != chunk_rows)
        {
            /// A range of one row is distinct; only the last range of the chunk must be in the set for the next chunk.
            filter[range_begin] = 1;
            ++output_rows;
        }
        else
        {
            // ordinary distinct in range if there are "non-sorted" columns
            constexpr bool clear_data = true;
            output_rows += ordinaryDistinctOnRange<clear_data>(filter, range_begin, range_end);
            if (isCancelled())
            {
                LOG_TEST(getLogger("DistinctSortedStreamTransform"), "Cancelled after hashing a range");
                break;
            }
        }

        // set where next range start
        range_begin = range_end;

        if (range_begin - last_checked_row >= 4096)
        {
            last_checked_row = range_begin;
            FailPointInjection::pauseFailPoint(FailPoints::distinct_sorted_stream_transform_pause);
            if (isCancelled())
            {
                LOG_TEST(getLogger("DistinctSortedStreamTransform"), "Cancelled at the outer-loop poll");
                break;
            }
        }
    }
    if (isCancelled())
    {
        /// Late bail-out after the loop already finished (e.g. the cancel arrived after the last
        /// poll). Every poll site logs its own distinct "Cancelled while/at ..." message, so this
        /// one being the only one proves no poll observed the cancellation.
        LOG_TEST(getLogger("DistinctSortedStreamTransform"), "Cancelled after the row processing loop");
        stopReading();
        chunk.clear();
        return;
    }

    /// if there is no any new rows in this chunk, just skip it
    if (!output_rows)
    {
        if (isCancelled())
            stopReading();
        chunk.clear();
        return;
    }

    saveLatestKey(chunk_rows - 1);

    if (output_rows == chunk_rows)
    {
        /// Every row is a new distinct value: keep the chunk unchanged, without copying it.
        chunk.setColumns(std::move(input_columns), chunk_rows);
    }
    else
    {
        /// apply the built filter
        for (auto & input_column : input_columns)
            input_column = input_column->filter(filter, output_rows);

        chunk.setColumns(std::move(input_columns), output_rows);
    }

    /// Update total output rows and check limits. The size limits are checked before the limit
    /// hint, matching DistinctTransform: in the `throw` overflow mode `check` throws, and a limit
    /// hint reached by the same chunk must not turn that exception into a silent stop.
    total_output_rows += output_rows;
    if (!output_size_limits.check(total_output_rows, data.getTotalByteCount(), "DISTINCT", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED)
        || (limit_hint && total_output_rows >= limit_hint))
    {
        stopReading();
    }
}

}
