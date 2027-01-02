#include <Processors/LimitTransform.h>

#include <Processors/QueryResultPreview.h>

#include <Columns/ColumnSparse.h>
#include <Columns/IColumn.h>
#include <Processors/Port.h>

#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <base/sanitizer_defs.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

LimitTransform::LimitTransform(
    SharedHeader header_,
    UInt64 limit_,
    UInt64 offset_,
    size_t num_streams,
    bool always_read_till_end_,
    bool with_ties_,
    PositionalSortDescription description_,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater_)
    : IProcessor(InputPorts(num_streams, header_), OutputPorts(num_streams, header_))
    , limit(limit_)
    , offset(offset_)
    , always_read_till_end(always_read_till_end_)
    , with_ties(with_ties_)
    , updater(std::move(updater_))
{
    if (num_streams != 1 && with_ties)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot use LimitTransform with multiple ports and ties");

    ports_data.resize(num_streams);

    size_t cur_stream = 0;
    for (auto & input : inputs)
    {
        ports_data[cur_stream].input_port = &input;
        input_port_to_data[&input] = &ports_data[cur_stream];
        ++cur_stream;
    }

    cur_stream = 0;
    for (auto & output : outputs)
    {
        ports_data[cur_stream].output_port = &output;
        output_port_to_data[&output] = &ports_data[cur_stream];
        ++cur_stream;
    }

    for (auto & desc : description_)
    {
        /// A constant column has the same value in every row, so it never ends a run of ties.
        const auto & column = header_->getByPosition(desc.column_number).column;
        if (column && isColumnConst(*column))
            continue;
        sort_column_positions.push_back(desc.column_number);
        description.push_back(std::move(desc));
    }
}

Chunk LimitTransform::makeChunkWithPreviousRow(const Chunk & chunk, UInt64 row) const
{
    chassert(row < chunk.getNumRows());
    ColumnRawPtrs current_columns = extractSortColumns(chunk.getColumns());
    Columns last_row_sort_columns;
    last_row_sort_columns.reserve(current_columns.size());
    for (const auto * column : current_columns)
    {
        auto row_column = column->cloneEmpty();
        row_column->insertFrom(*column, row);
        /// The next chunk can hold the key in another representation, and a full column compares only with a full one.
        last_row_sort_columns.push_back(removeSpecialRepresentations(std::move(row_column)));
    }
    return Chunk(std::move(last_row_sort_columns), 1);
}


IProcessor::Status LimitTransform::prepare(
        const UpdatedInputPorts & updated_input_ports,
        const UpdatedOutputPorts & updated_output_ports)
{
    bool has_full_port = false;

    auto process_pair = [&](PortsData & data)
    {
        auto status = preparePair(data);

        switch (status)
        {
            case IProcessor::Status::Finished:
            {
                if (!data.is_finished)
                {
                    data.is_finished = true;
                    ++num_finished_port_pairs;
                }

                return;
            }
            case IProcessor::Status::PortFull:
            {
                has_full_port = true;
                return;
            }
            case IProcessor::Status::NeedData:
                return;
            default:
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR, "Unexpected status for LimitTransform::preparePair : {}", IProcessor::statusToName(status));
        }
    };

    for (const auto * port : updated_input_ports)
        process_pair(*input_port_to_data.at(port));

    for (const auto * port : updated_output_ports)
        process_pair(*output_port_to_data.at(port));

    /// All ports are finished. It may happen even before we reached the limit (has less data then limit).
    if (num_finished_port_pairs == ports_data.size())
        return Status::Finished;

    bool limit_is_unreachable = (limit > std::numeric_limits<UInt64>::max() - offset);

    /// If we reached limit for some port, then close others. Otherwise some sources may infinitely read data.
    /// Example: SELECT * FROM system.numbers_mt WHERE number = 1000000 LIMIT 1
    if ((!limit_is_unreachable && rows_read >= offset + limit)
        && !previous_row_chunk && !always_read_till_end)
    {
        for (auto & input : inputs)
            input.close();

        for (auto & output : outputs)
            output.finish();

        return Status::Finished;
    }

    if (has_full_port)
        return Status::PortFull;

    return Status::NeedData;
}

LimitTransform::Status LimitTransform::prepare()
{
    if (ports_data.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "prepare without arguments is not supported for multi-port LimitTransform");

    return prepare({ports_data.front().input_port}, {ports_data.front().output_port});
}

NO_SANITIZE_UNSIGNED_OVERFLOW
LimitTransform::Status LimitTransform::preparePair(PortsData & data)
{
    auto & output = *data.output_port;
    auto & input = *data.input_port;

    /// Check can output.
    bool output_finished = false;
    if (output.isFinished())
    {
        output_finished = true;
        if (!always_read_till_end || rows_read == 0)
        {
            /// The rows_read == 0 is a corner case. If no rows were read before the output is closed,
            /// do not read data even with always_read_till_end to avoid Not-ready Set (sets might not be built).
            input.close();
            return Status::Finished;
        }
    }

    if (!output_finished && !output.canPush())
    {
        input.setNotNeeded();
        return Status::PortFull;
    }

    bool limit_is_unreachable = (limit > std::numeric_limits<UInt64>::max() - offset);

    /// Check if we are done with pushing.
    bool is_limit_reached = !limit_is_unreachable && rows_read >= offset + limit && !previous_row_chunk;
    if (is_limit_reached)
    {
        if (!always_read_till_end)
        {
            output.finish();
            input.close();
            return Status::Finished;
        }
    }

    /// Check can input.

    if (input.isFinished())
    {
        output.finish();
        return Status::Finished;
    }

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;

    data.current_chunk = input.pull(true);

    auto rows = data.current_chunk.getNumRows();

    /// A query result preview is a self-contained chunk (see `QueryResultPreview.h`): apply the
    /// offset and the limit to it alone, without advancing `rows_read` or the counters. `WITH TIES`
    /// never gets here: it does not support previews at all (see `supportsQueryResultPreviews`).
    if (isQueryResultPreview(data.current_chunk))
    {
        if (is_limit_reached || output_finished)
        {
            data.current_chunk.clear();
            input.setNeeded();
            return Status::NeedData;
        }

        UInt64 preview_length = 0;
        if (offset < rows)
            preview_length = limit_is_unreachable ? (rows - offset) : std::min<UInt64>(limit, rows - offset);

        /// An empty preview is a preview state of its own: it replaces the previous one and tells
        /// the client to clear it. Dropping it here would leave stale rows on the screen.
        if (preview_length == 0)
        {
            data.current_chunk.setColumns(output.getHeader().cloneEmptyColumns(), 0);
            output.push(std::move(data.current_chunk));
            return Status::PortFull;
        }

        /// `cut` copies the preview columns, which may need more memory than the result of the
        /// query: such an error must drop the preview, not fail the query.
        if (preview_length < rows
            && !tryEvaluateQueryResultPreview(data.current_chunk, *this, [&]
                {
                    auto columns = data.current_chunk.detachColumns();
                    for (auto & column : columns)
                        column = column->cut(offset, preview_length);
                    data.current_chunk.setColumns(std::move(columns), preview_length);
                }))
        {
            if (input.isFinished())
            {
                output.finish();
                return Status::Finished;
            }

            input.setNeeded();
            return Status::NeedData;
        }

        output.push(std::move(data.current_chunk));
        return Status::PortFull;
    }

    if (rows_before_limit_at_least && !data.input_port_has_counter)
        rows_before_limit_at_least->add(rows);

    /// Skip block (for 'always_read_till_end' case).
    if (is_limit_reached || output_finished)
    {
        data.current_chunk.clear();
        if (input.isFinished())
        {
            output.finish();
            return Status::Finished;
        }

        /// Now, we pulled from input, and it must be empty.
        input.setNeeded();
        return Status::NeedData;
    }

    /// Process block.

    rows_read += rows;

    if (rows_read <= offset)
    {
        data.current_chunk.clear();

        if (input.isFinished())
        {
            output.finish();
            return Status::Finished;
        }

        /// Now, we pulled from input, and it must be empty.
        input.setNeeded();
        return Status::NeedData;
    }

    if (rows <= std::numeric_limits<UInt64>::max() - offset && rows_read >= offset + rows
        && !limit_is_unreachable && rows_read <= offset + limit)
    {
        /// Return the whole chunk.

        /// Save the last row of current chunk to check if next block begins with the same row (for WITH TIES).
        /// Skip when the chunk is empty (e.g. a virtual row produced by read-in-order pipeline that
        /// reached us after rows_read already hit the limit): there is no row to remember, and the
        /// previously stored `previous_row_chunk` is still the correct tie key for the boundary.
        if (with_ties && rows_read == offset + limit && rows > 0)
            previous_row_chunk = makeChunkWithPreviousRow(data.current_chunk, data.current_chunk.getNumRows() - 1);
    }
    else
        /// This function may be heavy to execute in prepare. But it happens no more than twice, and make code simpler.
        splitChunk(data);

    bool may_need_more_data_for_ties = previous_row_chunk || rows_read - rows <= offset + limit;
    /// No more data is needed.
    if (!always_read_till_end && !limit_is_unreachable && rows_read >= offset + limit && !may_need_more_data_for_ties)
        input.close();

    if (updater)
        updater->recordOutputChunk(data.current_chunk, output.getHeader());
    output.push(std::move(data.current_chunk));

    return Status::PortFull;
}


void LimitTransform::splitChunk(PortsData & data)
{
    auto current_chunk_sort_columns = extractSortColumns(data.current_chunk.getColumns());
    UInt64 num_rows = data.current_chunk.getNumRows();
    UInt64 num_columns = data.current_chunk.getNumColumns();

    bool limit_is_unreachable = (limit > std::numeric_limits<UInt64>::max() - offset);

    if (previous_row_chunk && !limit_is_unreachable && rows_read >= offset + limit)
    {
        /// Scan until the first row, which is not equal to previous_row_chunk (for WITH TIES)
        UInt64 current_row_num = 0;
        for (; current_row_num < num_rows; ++current_row_num)
        {
            if (!sortColumnsEqualAt(current_chunk_sort_columns, current_row_num))
                break;
        }

        auto columns = data.current_chunk.detachColumns();

        if (current_row_num < num_rows)
        {
            previous_row_chunk = {};
            for (UInt64 i = 0; i < num_columns; ++i)
                columns[i] = columns[i]->cut(0, current_row_num);
        }

        data.current_chunk.setColumns(std::move(columns), current_row_num);
        return;
    }

    /// return a piece of the block
    UInt64 start = 0;

    /// ------------[....(...).]
    /// <----------------------> rows_read
    ///             <----------> num_rows
    /// <---------------> offset
    ///             <---> start

    chassert(offset < rows_read);

    if (offset + num_rows > rows_read)
        start = offset + num_rows - rows_read;

    /// ------------[....(...).]
    /// <----------------------> rows_read
    ///             <----------> num_rows
    /// <---------------> offset
    ///                  <---> limit
    ///                  <---> length
    ///             <---> start

    /// Or:

    /// -----------------(------[....)....]
    /// <---------------------------------> rows_read
    ///                         <---------> num_rows
    /// <---------------> offset
    ///                  <-----------> limit
    ///                         <----> length
    ///                         0 = start

    UInt64 length = num_rows - start;

    if (!limit_is_unreachable && offset + limit < rows_read)
    {
        if (offset + limit < rows_read - num_rows)
            length = 0;
        else
            length = offset + limit - (rows_read - num_rows) - start;
    }

    /// Check if other rows in current block equals to last one in limit
    /// when rows read >= offset + limit.
    if (with_ties && !limit_is_unreachable && offset + limit <= rows_read && length)
    {
        UInt64 current_row_num = start + length;
        previous_row_chunk = makeChunkWithPreviousRow(data.current_chunk, current_row_num - 1);

        for (; current_row_num < num_rows; ++current_row_num)
        {
            if (!sortColumnsEqualAt(current_chunk_sort_columns, current_row_num))
            {
                previous_row_chunk = {};
                break;
            }
        }

        length = current_row_num - start;
    }

    if (length == num_rows)
        return;

    auto columns = data.current_chunk.detachColumns();

    for (UInt64 i = 0; i < num_columns; ++i)
        columns[i] = columns[i]->cut(start, length);

    data.current_chunk.setColumns(std::move(columns), length);
}

ColumnRawPtrs LimitTransform::extractSortColumns(const Columns & columns) const
{
    ColumnRawPtrs res;
    res.reserve(description.size());
    for (size_t pos : sort_column_positions)
        res.push_back(columns[pos].get());

    return res;
}

bool LimitTransform::sortColumnsEqualAt(const ColumnRawPtrs & current_chunk_sort_columns, UInt64 current_chunk_row_num) const
{
    chassert(current_chunk_sort_columns.size() == previous_row_chunk.getNumColumns());
    size_t size = current_chunk_sort_columns.size();
    const auto & previous_row_sort_columns = previous_row_chunk.getColumns();
    for (size_t i = 0; i < size; ++i)
    {
        const auto & column = *current_chunk_sort_columns[i];
        const auto & previous_column = *previous_row_sort_columns[i];

        /// Compare ties using the same collation as ORDER BY, otherwise rows that are equal
        /// according to the collation (for example '1' and '01' under numeric collation) would
        /// be treated as distinct and wrongly dropped from the result.
        int res = 0;
        if (description[i].collator && column.isCollationSupported())
            res = column.compareAtWithCollation(current_chunk_row_num, 0, previous_column, 1, *description[i].collator);
        else
            res = column.compareAt(current_chunk_row_num, 0, previous_column, 1);

        if (res != 0)
            return false;
    }
    return true;
}

}
