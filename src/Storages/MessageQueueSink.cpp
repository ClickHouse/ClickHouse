#include <Storages/MessageQueueSink.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/IRowOutputFormat.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 output_format_avro_rows_in_file;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

MessageQueueSink::MessageQueueSink(
    SharedHeader header,
    SharedHeader format_header_,
    const String & format_name_,
    size_t max_rows_per_message_,
    std::unique_ptr<IMessageProducer> producer_,
    const String & storage_name_,
    const ContextPtr & context_)
    : MessageQueueSink(
          header,
          format_header_,
          [&]()
          {
              std::vector<size_t> indices;
              indices.reserve(format_header_->columns());
              for (const auto & column : *format_header_)
                  indices.push_back(header->getPositionByName(column.name));
              return indices;
          }(),
          format_name_,
          max_rows_per_message_,
          std::move(producer_),
          storage_name_,
          context_)
{
}

MessageQueueSink::MessageQueueSink(
    SharedHeader header,
    SharedHeader format_header_,
    std::vector<size_t> format_column_indices_,
    const String & format_name_,
    size_t max_rows_per_message_,
    std::unique_ptr<IMessageProducer> producer_,
    const String & storage_name_,
    const ContextPtr & context_)
    : SinkToStorage(std::move(header))
    , format_name(format_name_)
    , max_rows_per_message(max_rows_per_message_)
    , format_header(std::move(format_header_))
    , format_column_indices(std::move(format_column_indices_))
    , producer(std::move(producer_))
    , storage_name(storage_name_)
    , context(context_)
{
    /// For backward compatibility, `output_format_avro_rows_in_file` overrides the limit for `Avro`.
    /// `context` has the format settings of the table applied, so it is taken from the table or from the query.
    const auto & settings = context->getSettingsRef();
    if (format_name == "Avro" && settings[Setting::output_format_avro_rows_in_file].changed)
        max_rows_per_message = settings[Setting::output_format_avro_rows_in_file].value;
}

MessageQueueSink::~MessageQueueSink()
{
    if (isCancelled())
        cancelProducing();
}

void MessageQueueSink::onStart()
{
    LOG_TEST(
        getLogger("MessageQueueSink"),
        "Executing startup for MessageQueueSink");

    producer->start(context);

    buffer = std::make_unique<WriteBufferFromOwnString>();

    auto format_settings = getFormatSettings(context);
    format_settings.protobuf.allow_multiple_rows_without_delimiter = true;
    format_settings.write_utf8_bom = false;

    format = FormatFactory::instance().getOutputFormat(format_name, *buffer, *format_header, context, format_settings);
    row_format = dynamic_cast<IRowOutputFormat *>(format.get());

    /// `consume` moves to the next row only inside a message, so a row-based format needs at least one row per message.
    if (row_format && max_rows_per_message == 0)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The maximum number of rows per message for the {} table engine must be at least 1. "
            "Check the `*_max_rows_per_message` setting of the table, or `output_format_avro_rows_in_file` for the `Avro` format",
            storage_name);
}

void MessageQueueSink::onFinish()
{
    if (format)
        format->finalize();
    if (buffer)
        buffer->finalize();
    if (producer)
        producer->finish();
}

void MessageQueueSink::onCancel() noexcept
{
    /// From the thread that cancels the query. The thread of the sink can be waiting for the broker
    /// inside the producer at this moment.
    if (producer)
        producer->interrupt();
}

void MessageQueueSink::onException(std::exception_ptr /* exception */)
{
    cancelProducing();
}

void MessageQueueSink::cancelProducing() noexcept
{
    if (format)
        format->cancel();
    if (buffer)
        buffer->cancel();
    if (producer)
        producer->cancel();
}

Columns MessageQueueSink::extractFormatColumns(const Columns & columns) const
{
    Columns format_columns;
    format_columns.reserve(format_column_indices.size());
    for (size_t index : format_column_indices)
        format_columns.push_back(columns[index]);
    return format_columns;
}

void MessageQueueSink::consume(Chunk & chunk)
{
    const auto & columns = chunk.getColumns();

    if (columns.empty())
        return;

    const auto format_columns = extractFormatColumns(columns);

    /// The formatter might hold pointers to buffer (e.g. if PeekableWriteBuffer is used), which means the formatter
    /// needs to be reset after buffer might reallocate its memory. In this exact case after restarting the buffer.
    if (row_format)
    {
        size_t row = 0;
        while (row < chunk.getNumRows())
        {
            row_format->writePrefixIfNeeded();
            size_t i = 0;
            for (; i < max_rows_per_message && row < chunk.getNumRows(); ++i, ++row)
            {
                if (i != 0)
                    row_format->writeRowBetweenDelimiter();
                row_format->writeRow(format_columns, row);
            }
            row_format->finalize();
            buffer->finalize();
            producer->produce(buffer->str(), i, columns, row - 1);
            /// Reallocate buffer if it's capacity is large then DBMS_DEFAULT_BUFFER_SIZE,
            /// because most likely in this case we serialized abnormally large row
            /// and won't need this large allocated buffer anymore.
            buffer->restart(DBMS_DEFAULT_BUFFER_SIZE);
            row_format->resetFormatter();
        }
    }
    else
    {
        format->write(format_header->cloneWithColumns(format_columns));
        format->finalize();
        buffer->finalize();
        producer->produce(buffer->str(), chunk.getNumRows(), columns, chunk.getNumRows() - 1);
        buffer->restart();
        format->resetFormatter();
    }
}

}
