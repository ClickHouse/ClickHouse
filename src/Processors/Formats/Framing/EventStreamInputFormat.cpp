#include <Processors/Formats/Framing/EventStreamInputFormat.h>

#include <Columns/ColumnString.h>
#include <Columns/IColumn.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WithFileSize.h>
#include <Processors/Formats/IRowInputFormat.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>

#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

String ServerSentEvent::* getField(std::string_view column_name)
{
    if (column_name.starts_with('_'))
        column_name.remove_prefix(1);

    if (column_name == "event")
        return &ServerSentEvent::event;
    if (column_name == "id")
        return &ServerSentEvent::id;
    if (column_name == "retry")
        return &ServerSentEvent::retry;
    if (column_name == "data")
        return &ServerSentEvent::data;

    throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no field of a server-sent event for the column {}", column_name);
}

}

EventStreamInputFormat::EventStreamInputFormat(
    SharedHeader header,
    ReadBuffer & in_,
    std::unique_ptr<EventStreamReader> reader_,
    const StreamingFormatExecutor::FormatCreator & create_format,
    const StreamingFormatExecutor::TransformCreator & create_adding_defaults_transform,
    const Params & params_,
    const Names & field_columns_)
    : IInputFormat(header, &in_)
    , reader(std::move(reader_))
    , params(params_)
    , executor(
          *header,
          create_format,
          [this](const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e)
          { return onError(result_columns, checkpoints, e); },
          /* total_bytes_= */ 0,
          /* total_chunks_= */ 0,
          create_adding_defaults_transform,
          []
          {
              CurrentThread::checkIfNotCancelled();
              return false;
          })
{
    for (const auto & name : field_columns_)
        field_columns.push_back({name, getField(name), ColumnString::create()});
}

Chunk EventStreamInputFormat::read()
{
    if (stream_ended)
        return {};

    const auto start = EventStreamReader::Clock::now();
    /// A wait that does not fit into the clock is no deadline.
    const auto longest_wait = std::chrono::duration_cast<std::chrono::milliseconds>(EventStreamReader::Clock::time_point::max() - start);
    const size_t start_offset = getDataOffsetMaybeCompressed(getReadBuffer());
    size_t num_rows = 0;
    size_t num_bytes = 0;

    while (true)
    {
        CurrentThread::checkIfNotCancelled();

        EventStreamReader::Deadline deadline;
        if (params.max_block_wait_ms && num_rows && std::cmp_less(params.max_block_wait_ms, longest_wait.count()))
            deadline = start + std::chrono::milliseconds(params.max_block_wait_ms);

        const auto result = readEvent(deadline);
        if (result == EventStreamReader::Result::EndOfStream)
            stream_ended = true;
        if (result != EventStreamReader::Result::Event)
            break;

        ReadBufferFromString data_buf(event.data);
        const size_t new_rows = executor.execute(data_buf);

        for (auto & field_column : field_columns)
        {
            const String & value = event.*field_column.field;
            auto & column = assert_cast<ColumnString &>(*field_column.column);
            for (size_t i = 0; i < new_rows; ++i)
                column.insertData(value.data(), value.size());
        }

        if (params.max_block_size_bytes)
        {
            auto add_bytes = [&](const IColumn & column)
            {
                for (size_t i = num_rows; i < num_rows + new_rows; ++i)
                    num_bytes += column.byteSizeAt(i);
            };
            for (const auto & column : executor.getAccumulatedColumns())
                add_bytes(*column);
            for (const auto & field_column : field_columns)
                add_bytes(*field_column.column);
        }

        num_rows += new_rows;

        if (num_rows
            && ((params.max_block_size_rows && num_rows >= params.max_block_size_rows)
                || (params.max_block_size_bytes && num_bytes >= params.max_block_size_bytes)))
            break;
    }

    if (!num_rows)
        return {};

    Chunk chunk(executor.getResultColumns(), num_rows);

    if (!field_columns.empty())
    {
        auto fields = std::make_shared<ChunkInfoEventStreamFields>();
        for (auto & field_column : field_columns)
            fields->columns.emplace(field_column.name, std::exchange(field_column.column, ColumnString::create()));
        chunk.getChunkInfos().add(std::move(fields));
    }

    approx_bytes_read_for_chunk = getDataOffsetMaybeCompressed(getReadBuffer()) - start_offset;
    return chunk;
}

EventStreamReader::Result EventStreamInputFormat::readEvent(EventStreamReader::Deadline deadline)
{
    try
    {
        return reader->readEvent(event, deadline);
    }
    catch (const Exception & e)
    {
        if (params.connection_handling && isConnectionError(e.code()))
            return EventStreamReader::Result::EndOfStream;
        throw;
    }
}

size_t EventStreamInputFormat::onError(const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e)
{
    if (!isMemoryAllocationError(e))
    {
        if (event.data == EVENT_STREAM_DONE_MARK)
        {
            for (size_t i = 0; i < result_columns.size(); ++i)
                result_columns[i]->rollback(*checkpoints[i]);
            return 0;
        }

        reader->throwIfExceptionFollows();
    }

    e.addMessage(fmt::format("(while reading event {} of the event stream)", reader->getEventNumber()));
    if (reader->isClickHouseStream())
        e.addMessage(
            "(every packet of ClickHouse is read on its own, so a format that writes one document for the whole result cannot be "
            "read: use for example JSONEachRow or Native)");
    throw std::move(e);
}

}
