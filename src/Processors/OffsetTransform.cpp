#include <Columns/IColumn.h>
#include <Processors/OffsetTransform.h>

#include <Processors/QueryResultPreview.h>
#include <Processors/Port.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

OffsetTransform::OffsetTransform(
    const Block & header_, UInt64 offset_, size_t num_streams)
    : IProcessor(InputPorts(num_streams, header_), OutputPorts(num_streams, header_))
    , offset(offset_)
{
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
}


IProcessor::Status OffsetTransform::prepare(const UpdatedInputPorts & updated_input_ports, const UpdatedOutputPorts & updated_output_ports)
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
                                ErrorCodes::LOGICAL_ERROR, "Unexpected status for OffsetTransform::preparePair : {}",
                                IProcessor::statusToName(status));
        }
    };

    for (const auto * port : updated_input_ports)
        process_pair(*input_port_to_data.at(port));

    for (const auto * port : updated_output_ports)
        process_pair(*output_port_to_data.at(port));

    /// All ports are finished. It may happen even before we reached the limit (has less data then limit).
    if (num_finished_port_pairs == ports_data.size())
        return Status::Finished;

    if (has_full_port)
        return Status::PortFull;

    return Status::NeedData;
}

OffsetTransform::Status OffsetTransform::prepare()
{
    if (ports_data.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "prepare without arguments is not supported for multi-port OffsetTransform");

    return prepare({ports_data.front().input_port}, {ports_data.front().output_port});
}

OffsetTransform::Status OffsetTransform::preparePair(PortsData & data)
{
    auto & output = *data.output_port;
    auto & input = *data.input_port;

    /// Check can output.

    if (output.isFinished())
    {
        input.close();
        return Status::Finished;
    }

    if (!output.canPush())
    {
        input.setNotNeeded();
        return Status::PortFull;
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
    /// offset to it alone, without advancing `rows_read` or the counters.
    if (isQueryResultPreview(data.current_chunk))
    {
        /// An empty preview is a preview state of its own: it replaces the previous one and tells
        /// the client to clear it. Dropping it here would leave stale rows on the screen.
        if (offset >= rows)
        {
            data.current_chunk.setColumns(output.getHeader().cloneEmptyColumns(), 0);
            output.push(std::move(data.current_chunk));
            return Status::PortFull;
        }

        /// `cut` copies the preview columns, which may need more memory than the result of the
        /// query: such an error must drop the preview, not fail the query.
        if (offset > 0
            && !tryEvaluateQueryResultPreview(data.current_chunk, *this, [&]
                {
                    auto columns = data.current_chunk.detachColumns();
                    for (auto & column : columns)
                        column = column->cut(offset, rows - offset);
                    data.current_chunk.setColumns(std::move(columns), rows - offset);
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

    if (rows_before_limit_at_least)
        rows_before_limit_at_least->add(rows);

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

    if (!(rows <= std::numeric_limits<UInt64>::max() - offset && rows_read >= offset + rows))
        splitChunk(data);

    output.push(std::move(data.current_chunk));

    return Status::PortFull;
}


void OffsetTransform::splitChunk(PortsData & data) const
{
    UInt64 num_rows = data.current_chunk.getNumRows();
    UInt64 num_columns = data.current_chunk.getNumColumns();

    /// return a piece of the block
    UInt64 start = 0;

    /// ------------[....(.....]
    /// <----------------------> rows_read
    ///             <----------> num_rows
    /// <---------------> offset
    ///             <---> start

    chassert(offset < rows_read);

    if (offset + num_rows > rows_read)
        start = offset + num_rows - rows_read;
    else
        return;

    UInt64 length = num_rows - start;

    auto columns = data.current_chunk.detachColumns();

    for (UInt64 i = 0; i < num_columns; ++i)
        columns[i] = columns[i]->cut(start, length);

    data.current_chunk.setColumns(std::move(columns), length);
}

}
