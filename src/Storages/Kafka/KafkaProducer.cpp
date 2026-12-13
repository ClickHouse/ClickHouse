#include <Storages/Kafka/KafkaProducer.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/IDataType.h>
#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/ProfileEvents.h>

#include <algorithm>

namespace ProfileEvents
{
    extern const Event KafkaRowsWritten;
    extern const Event KafkaProducerFlushes;
    extern const Event KafkaMessagesProduced;
    extern const Event KafkaProducerErrors;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LIMIT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

namespace
{

/// Returns the index of a column with the given name if it exists and its type matches the `predicate`.
template <typename TypePredicate>
std::optional<size_t> findSpecialColumn(const Block & header, const std::string & name, TypePredicate predicate)
{
    if (!header.has(name))
        return std::nullopt;
    auto column_index = header.getPositionByName(name);
    const auto & column_info = header.getByPosition(column_index);
    if (!predicate(column_info.type))
        return std::nullopt;
    return column_index;
}

bool isStringArray(const DataTypePtr & type)
{
    const auto * array_type = typeid_cast<const DataTypeArray *>(type.get());
    if (!array_type)
        return false;
    return isString(array_type->getNestedType());
}

size_t approximateSize(const Kafka::Record & record)
{
    size_t size = 0;
    if (record.key)
        size += record.key->size();
    if (record.value)
        size += record.value->size();
    for (const auto & header : record.headers)
        size += header.key.size() + (header.value ? header.value->size() : 0);
    return size;
}

}

KafkaProducer::Options KafkaProducer::makeOptions(
    const KafkaConfigLoader::ProducerConfiguration & configuration, std::chrono::milliseconds poll_timeout)
{
    Options res;
    res.producer = configuration.options;
    /// The engine does not look at the acknowledgements: a message that is not delivered is an exception.
    /// Collected, they would stay in memory until the end of the `INSERT`, one for every batch.
    res.producer.collect_acks = false;
    /// The time of one wait for the brokers, between two looks at whether the query is cancelled. With no
    /// time at all (`stream_poll_timeout_ms = 0`) the wait for an acknowledgement would be a loop without
    /// a pause, which takes a core of the CPU until the broker answers.
    res.poll_timeout = std::max(poll_timeout, std::chrono::milliseconds{1});
    res.batch_num_messages = configuration.batch_num_messages;
    res.linger = configuration.linger;
    res.message_max_bytes = configuration.message_max_bytes;
    return res;
}

KafkaProducer::KafkaProducer(
    Kafka::ClientConfig client_config,
    Options options_,
    const std::string & topic_,
    std::atomic<bool> & shutdown_called_,
    const Block & header,
    bool map_virtual_columns_on_write)
    : IMessageProducer(getLogger("KafkaProducer"))
    , options(std::move(options_))
    , topic(topic_)
    , client(std::move(client_config))
    , producer(client, topic, options.producer)
    , shutdown_called(shutdown_called_)
{
    key_column_index = findSpecialColumn(header, "_key", [](const DataTypePtr & t) { return isString(t); });
    timestamp_column_index = findSpecialColumn(header, "_timestamp", [](const DataTypePtr & t) { return isDateTime(t); });

    if (map_virtual_columns_on_write)
    {
        headers_name_column_index = findSpecialColumn(header, "_headers.name", isStringArray);
        headers_value_column_index = findSpecialColumn(header, "_headers.value", isStringArray);
    }
}

void KafkaProducer::produce(const String & message, size_t rows_in_message, const Columns & columns, size_t last_row)
{
    ProfileEvents::increment(ProfileEvents::KafkaRowsWritten, rows_in_message);

    Kafka::Record record;
    record.value.emplace(std::string_view(message));

    // Note: if it will be few rows per message - it will take the value from last row of block
    if (key_column_index)
    {
        const auto & key_column = assert_cast<const ColumnString &>(*columns[key_column_index.value()]);
        const auto key_data = key_column.getDataAt(last_row);
        record.key = Kafka::RecordBytes(key_data.data(), key_data.size());
    }

    if (timestamp_column_index)
    {
        const auto & timestamp_column = assert_cast<const ColumnUInt32 &>(*columns[timestamp_column_index.value()]);
        record.timestamp_ms = static_cast<Int64>(timestamp_column.getElement(last_row)) * 1000;
    }

    if (headers_name_column_index && headers_value_column_index)
    {
        const auto & names_array = assert_cast<const ColumnArray &>(*columns[headers_name_column_index.value()]);
        const auto & values_array = assert_cast<const ColumnArray &>(*columns[headers_value_column_index.value()]);

        const auto & names_data = assert_cast<const ColumnString &>(names_array.getData());
        const auto & values_data = assert_cast<const ColumnString &>(values_array.getData());

        const auto & names_offsets = names_array.getOffsets();
        const auto & values_offsets = values_array.getOffsets();

        const size_t names_start = last_row == 0 ? 0 : names_offsets[static_cast<ssize_t>(last_row) - 1];
        const size_t names_end = names_offsets[last_row];
        const size_t values_start = last_row == 0 ? 0 : values_offsets[static_cast<ssize_t>(last_row) - 1];

        /// `_headers.name` and `_headers.value` share the Nested prefix `_headers`, so
        /// `NestedElementsValidationTransform` guarantees both arrays have equal sizes here.
        const size_t headers_size = names_end - names_start;

        record.headers.reserve(headers_size);
        for (size_t i = 0; i < headers_size; ++i)
        {
            const auto name = names_data.getDataAt(names_start + i);
            const auto value = values_data.getDataAt(values_start + i);
            record.headers.push_back(Kafka::RecordHeader{
                Kafka::RecordBytes(name.data(), name.size()), Kafka::RecordBytes(value.data(), value.size())});
        }
    }

    /// A message above `message.max.bytes` is refused here, before anything of it is sent, as librdkafka
    /// refused it, and whatever the limit of the brokers is: the client would send it alone in a batch
    /// (the limit of a batch does not apply to its first message), and a broker that allows more would
    /// take it.
    if (const size_t size = Kafka::Protocol::messageSizeForLimit(record); size > options.message_max_bytes)
    {
        ProfileEvents::increment(ProfileEvents::KafkaProducerErrors);
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "Message size too large: a message for Kafka topic '{}' takes up to {} bytes (its key, its value and its headers,"
            " and what a record adds to them), which is more than the Kafka property `message.max.bytes` ({})",
            topic,
            size,
            options.message_max_bytes);
    }

    if (batch.empty())
        batch_started_at = Clock::now();
    batch_bytes += approximateSize(record);
    batch.push_back(std::move(record));
    /// A message is counted when it is taken, like before: its delivery is confirmed by `finish`.
    ProfileEvents::increment(ProfileEvents::KafkaMessagesProduced);

    if (batch.size() >= options.batch_num_messages || batch_bytes >= options.producer.max_batch_bytes
        || Clock::now() - batch_started_at >= options.linger)
        sendBatch();
}

template <typename Step>
void KafkaProducer::waitFor(Step && step)
{
    while (true)
    {
        if (shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "Table is detached");
        CurrentThread::checkIfNotCancelled();
        if (interrupted)
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "The query was cancelled while it wrote to Kafka topic '{}'", topic);

        try
        {
            step();
            return;
        }
        catch (const Kafka::Exception & e)
        {
            /// The wait for the brokers was interrupted, see `interrupt`: the checks above throw.
            if (e.getKind() == Kafka::ErrorKind::Wakeup)
                continue;

            /// A timeout only says that the brokers did not answer during this wait, or that they
            /// are not reachable at the moment: nothing is lost, and the client continues from the
            /// same place. Messages that cannot be delivered for longer than `message.timeout.ms`
            /// are reported by the client with another error.
            if (e.getKind() == Kafka::ErrorKind::Timeout)
                continue;

            ProfileEvents::increment(ProfileEvents::KafkaProducerErrors);
            throw Exception(
                ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
                "Failed to deliver messages to Kafka topic '{}': {}",
                topic,
                e.message());
        }
    }
}

void KafkaProducer::sendBatch()
{
    if (batch.empty())
        return;

    /// The client takes the messages over even when it cannot send all of them in time.
    bool accepted = false;
    waitFor([&]
    {
        if (!accepted)
        {
            accepted = true;
            auto records = std::exchange(batch, {});
            batch_bytes = 0;
            producer.send(std::move(records), options.poll_timeout);
        }
        else
            producer.pump(options.poll_timeout);
    });
}

void KafkaProducer::finish()
{
    sendBatch();
    /// Delivery is confirmed only by this drain succeeding.
    waitFor([&] { producer.flush(options.poll_timeout); });
    ProfileEvents::increment(ProfileEvents::KafkaProducerFlushes);
}

void KafkaProducer::interrupt() noexcept
{
    /// A wait for the brokers that is in progress ends at once. A wait that starts after this moment
    /// is not interrupted, but the call of the client that it belongs to is the last one: `waitFor`
    /// looks at the flag between the calls.
    interrupted = true;
    client.wakeup();
}

void KafkaProducer::cancel() noexcept
{
    /* no op */
}

}
