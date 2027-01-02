#include <Storages/NATS/NATSStreamSource.h>

#include <Columns/IColumn.h>
#include <Core/Streaming/CursorTree.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <Interpreters/Context.h>
#include <Interpreters/StreamingCursor.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/logger_useful.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Stringifier.h>

#include <boost/algorithm/string/split.hpp>

#include <algorithm>
#include <charconv>
#include <chrono>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int CANNOT_CONNECT_NATS;
extern const int INVALID_CURSOR_LOOKUP;
extern const int NOT_IMPLEMENTED;
}

namespace
{

/// One hour.
constexpr Int64 consumer_inactive_threshold_ns = 3600LL * 1000 * 1000 * 1000;
/// The maximum number of messages in one fetch, which bounds the memory used by the fetched messages.
constexpr size_t max_fetch_batch = 1024;
/// The timeout of a request to the JetStream API.
const Poco::Timespan api_request_timeout(10, 0);

/// The metadata of a message of a JetStream consumer, which the server puts into its reply subject:
///     $JS.ACK.<stream>.<consumer>.<delivered>.<stream seq>.<consumer seq>.<timestamp>.<pending>
/// or, by newer servers,
///     $JS.ACK.<domain>.<account hash>.<stream>.<consumer>.<delivered>.<stream seq>.<consumer seq>.<timestamp>.<pending>[.<token>]
struct MessageMetadata
{
    UInt64 stream_sequence = 0;
    UInt64 consumer_sequence = 0;
    UInt64 num_pending = 0;
};

std::optional<MessageMetadata> parseMessageMetadata(const String & reply)
{
    std::vector<std::string_view> tokens;
    boost::split(tokens, reply, [](char c) { return c == '.'; });
    if (tokens.size() < 9 || tokens[0] != "$JS" || tokens[1] != "ACK")
        return {};

    if (tokens.size() != 9 && tokens.size() < 11)
        return {};
    const size_t offset = tokens.size() == 9 ? 2 : 4;

    auto parse_number = [](std::string_view token) -> std::optional<UInt64>
    {
        UInt64 value = 0;
        const auto [ptr, ec] = std::from_chars(token.data(), token.data() + token.size(), value);
        if (ec != std::errc() || ptr != token.data() + token.size())
            return {};
        return value;
    };

    const auto stream_sequence = parse_number(tokens[offset + 3]);
    const auto consumer_sequence = parse_number(tokens[offset + 4]);
    const auto num_pending = parse_number(tokens[offset + 6]);
    if (!stream_sequence || !consumer_sequence || !num_pending)
        return {};
    return MessageMetadata{.stream_sequence = *stream_sequence, .consumer_sequence = *consumer_sequence, .num_pending = *num_pending};
}

String toJSONString(const Poco::JSON::Object & object)
{
    return Poco::JSON::Stringifier::stringify(object);
}

/// A physical column shadows the virtual column with the same name (like in `NATSSource`), so the virtual columns
/// with the names of the columns of `non_virtual_header` are not produced.
Block getNotShadowedVirtualHeader(const StorageMetadataPtr & metadata, const Block & non_virtual_header)
{
    Block result;
    for (const auto & column : metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader))
        if (!non_virtual_header.has(column.name))
            result.insert(column);
    return result;
}

}

NATSStreamSource::NATSStreamSource(
    Params params_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    const Names & columns,
    const StreamSettings & stream_settings_,
    LoggerPtr log_)
    : ISource(std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(columns)))
    , params(std::move(params_))
    , storage_snapshot(storage_snapshot_)
    , context(context_)
    , stream_settings(stream_settings_)
    , log(std::move(log_))
    , non_virtual_header(storage_snapshot->metadata->getSampleBlockNonMaterialized())
    , virtual_header(getNotShadowedVirtualHeader(storage_snapshot->metadata, non_virtual_header))
{
}

NATSStreamSource::~NATSStreamSource()
{
    std::lock_guard lock(params.connection->use_mutex);

    /// The server deletes the consumer after `consumer_inactive_threshold_ns` if deleting it here fails.
    if (consumer_name.empty() || params.connection->hasFailed())
        return;

    try
    {
        auto & connection = params.connection->get();
        if (sid)
            connection.unsubscribe(sid);
        requestAPI(fmt::format("$JS.API.CONSUMER.DELETE.{}.{}", params.stream_name, consumer_name), "", "delete the consumer");
    }
    catch (...)
    {
        LOG_WARNING(log, "Failed to delete the consumer {} of the NATS stream {}: {}",
            consumer_name, params.stream_name, getCurrentExceptionMessage(false));
    }
    params.connection->disconnect();
}

Poco::JSON::Object::Ptr NATSStreamSource::requestAPI(const String & subject, const String & data, const String & action)
{
    const auto reply = params.connection->get().request(subject, data, api_request_timeout);
    if (reply.status == 503)
        throw Exception(ErrorCodes::CANNOT_CONNECT_NATS,
            "Failed to {} of the NATS stream {}: JetStream is not available on the server (no responders)", action, params.stream_name);
    if (reply.status != 0)
        throw Exception(ErrorCodes::CANNOT_CONNECT_NATS,
            "Failed to {} of the NATS stream {}: status {} {}", action, params.stream_name, reply.status, reply.status_description);

    Poco::JSON::Parser parser;
    auto object = parser.parse(reply.data).extract<Poco::JSON::Object::Ptr>();
    if (object->has("error"))
    {
        const auto error = object->getObject("error");
        throw Exception(ErrorCodes::CANNOT_CONNECT_NATS,
            "Failed to {} of the NATS stream {}: {} (JetStream error code {})",
            action, params.stream_name,
            error->has("description") ? error->getValue<String>("description") : "unknown error",
            error->has("err_code") ? error->getValue<Int64>("err_code") : 0);
    }
    return object;
}

void NATSStreamSource::start()
{
    if (stream_settings.cursor && stream_settings.cursor->hasSubtree(params.stream_name))
        throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP,
            "The cursor of a NATS table must map the stream name to a sequence, but it has a subtree for stream {}", params.stream_name);

    if (stream_settings.cursor && stream_settings.cursor->hasValue(params.stream_name))
    {
        const Int64 sequence = stream_settings.cursor->getValue(params.stream_name);
        if (sequence < 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid sequence {} in the cursor for stream {}", sequence, params.stream_name);
        last_sequence = static_cast<UInt64>(sequence);
    }

    params.connection->connect();

    const auto stream_info = requestAPI(fmt::format("$JS.API.STREAM.INFO.{}", params.stream_name), "", "get the information");

    /// The messages of a work queue are removed once a consumer acknowledges them, and the server does not accept
    /// a consumer without acknowledgements for it: a streaming read would take the messages from the consumer of the table.
    const auto stream_config = stream_info->getObject("config");
    if (stream_config && stream_config->has("retention") && stream_config->getValue<String>("retention") == "workqueue")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "STREAM is not supported for a NATS table whose JetStream stream {} has the retention policy WorkQueue: "
            "its messages are removed once they are acknowledged, so they can be read only by the consumer of the table",
            params.stream_name);

    /// The sequences of a stream never decrease, also after its messages are removed. So a cursor after the last sequence
    /// of the stream belongs to another stream with the same name (e.g. the stream was deleted and created again):
    /// reading after it would skip the messages of the new stream.
    const UInt64 stream_last_sequence = stream_info->getObject("state")->getValue<UInt64>("last_seq");
    if (last_sequence > stream_last_sequence)
        throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP,
            "The cursor of the NATS stream {} is at sequence {}, but the last sequence of the stream is {}: "
            "probably the stream was created again, and the cursor belongs to the previous stream",
            params.stream_name, last_sequence, stream_last_sequence);

    /// `TAIL` (which excludes `CURSOR`) skips the messages published before the start of the query.
    if (stream_settings.tail)
        last_sequence = stream_last_sequence;

    if (!stream_settings.subscribe_for_updates)
    {
        /// A bounded read finishes at the last message of the stream at its start, even if publishing continues.
        end_sequence = stream_last_sequence;

        if (end_sequence <= last_sequence)
        {
            LOG_DEBUG(log, "NATS stream {} has no messages after sequence {}", params.stream_name, last_sequence);
            stream_finished = true;
            return;
        }

        /// The result of a successful bounded read is the result over all the messages up to `end_sequence`, also
        /// when the query stops reading earlier (e.g. `LIMIT BY` or `DISTINCT` with constant keys), so the cursor
        /// after the read is known now. It is reported before any row is returned, and not when the read finishes:
        /// the query can finish its output while a fetch is in progress, and a transactional target of
        /// an incremental refresh (e.g. `Iceberg`) commits the cursor along with the data, possibly before
        /// this source gets to know that it was finished.
        reportCursor(end_sequence);
    }

    /// An ephemeral pull consumer without acknowledgements, which delivers the messages in the order of the stream.
    /// The messages are fetched on demand, in batches no larger than the rest of the output block, so a query that
    /// stops reading (e.g. because of a slow client) does not accumulate the messages in memory.
    Poco::JSON::Object::Ptr consumer_config = new Poco::JSON::Object;
    consumer_config->set("ack_policy", "none");
    consumer_config->set("mem_storage", true);
    consumer_config->set("num_replicas", 1);
    /// The server deletes the consumer if the query is gone without deleting it (e.g. the server was killed).
    consumer_config->set("inactive_threshold", consumer_inactive_threshold_ns);
    if (last_sequence > 0)
    {
        consumer_config->set("deliver_policy", "by_start_sequence");
        consumer_config->set("opt_start_seq", last_sequence + 1);
    }
    else
        consumer_config->set("deliver_policy", "all");

    /// A pattern covered by another one adds nothing to the filter.
    std::vector<String> filter_subjects;
    for (size_t i = 0; i < params.subjects.size(); ++i)
    {
        bool covered = false;
        for (size_t j = 0; j < params.subjects.size() && !covered; ++j)
            covered = j != i && NATSClient::subjectCovers(params.subjects[j], params.subjects[i])
                /// Of two equal patterns, keep the first one.
                && (j < i || !NATSClient::subjectCovers(params.subjects[i], params.subjects[j]));
        if (!covered)
            filter_subjects.push_back(params.subjects[i]);
    }

    /// The server does not accept a consumer with overlapping filters (JetStream error 10138), while the subjects
    /// of the table may overlap (e.g. `events.*.c` and `events.b.*`). Then the consumer reads the whole stream,
    /// and the messages of the other subjects are skipped while reading.
    for (size_t i = 0; i < filter_subjects.size() && !filter_subjects_locally; ++i)
        for (size_t j = i + 1; j < filter_subjects.size() && !filter_subjects_locally; ++j)
            filter_subjects_locally = NATSClient::subjectsOverlap(filter_subjects[i], filter_subjects[j]);

    if (filter_subjects_locally)
    {
        /// No filter: all the subjects of the stream.
    }
    else if (filter_subjects.size() == 1)
        consumer_config->set("filter_subject", filter_subjects.front());
    else
    {
        Poco::JSON::Array::Ptr filter_subjects_array = new Poco::JSON::Array;
        for (const auto & subject : filter_subjects)
            filter_subjects_array->add(subject);
        consumer_config->set("filter_subjects", filter_subjects_array);
    }

    Poco::JSON::Object create_request;
    create_request.set("stream_name", params.stream_name);
    create_request.set("config", consumer_config);

    const auto consumer_info = requestAPI(
        fmt::format("$JS.API.CONSUMER.CREATE.{}", params.stream_name), toJSONString(create_request), "create a consumer");
    consumer_name = consumer_info->getValue<String>("name");

    auto & connection = params.connection->get();
    inbox = connection.newInbox();
    sid = connection.subscribe(inbox + ".*", "");
    connection.flush();

    LOG_DEBUG(log, "Streaming NATS stream {} after sequence {}{}", params.stream_name, last_sequence,
        stream_settings.subscribe_for_updates ? "" : fmt::format(" up to sequence {}", end_sequence));
}

std::vector<NATSClient::Message> NATSStreamSource::fetch(size_t batch, std::chrono::steady_clock::time_point deadline)
{
    auto & connection = params.connection->get();

    /// The pull request expires a bit before the deadline, so that the server reports its end before the client stops waiting.
    const auto remaining = std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - std::chrono::steady_clock::now());
    const auto expires = std::max<Int64>(remaining.count() - remaining.count() / 10, 1'000'000);

    ++num_pull_requests;
    const String reply_subject = fmt::format("{}.{}", inbox, num_pull_requests);
    connection.publish(
        fmt::format("$JS.API.CONSUMER.MSG.NEXT.{}.{}", params.stream_name, consumer_name),
        reply_subject,
        fmt::format(R"({{"batch":{},"expires":{}}})", batch, expires));
    connection.sendBuffered();

    std::vector<NATSClient::Message> messages;
    while (messages.size() < batch)
    {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline)
            break;

        auto message = connection.receive(Poco::Timespan(std::chrono::duration_cast<std::chrono::microseconds>(deadline - now).count()));
        if (!message)
        {
            if (!connection.getError().empty())
                throw Exception(ErrorCodes::CANNOT_CONNECT_NATS,
                    "Failed to read the messages of the NATS stream {}: {}", params.stream_name, connection.getError());
            break;
        }
        if (message->sid != sid)
            continue;

        /// A message of the stream, also if it was requested by an earlier pull request. Only messages without a payload
        /// are the control messages of the pull requests.
        if (message->status == 0 || !message->data.empty())
        {
            messages.push_back(std::move(*message));
            continue;
        }

        /// The end of an earlier pull request.
        if (message->subject != reply_subject)
            continue;

        /// 100: an idle heartbeat. 404: no messages, 408: the request expired.
        if (message->status == 100)
            continue;
        if (message->status == 404 || message->status == 408)
            break;

        throw Exception(ErrorCodes::CANNOT_CONNECT_NATS,
            "Failed to read the messages of the NATS stream {}: status {} {}",
            params.stream_name, message->status, message->status_description);
    }
    return messages;
}

bool NATSStreamSource::hasNothingPending()
{
    const auto info = requestAPI(
        fmt::format("$JS.API.CONSUMER.INFO.{}.{}", params.stream_name, consumer_name), "", "get the information of the consumer");

    if (info->getValue<UInt64>("num_pending") != 0)
        return false;

    /// The consumer sequence counts the messages delivered to the consumer. A message delivered after its fetch
    /// expired is received by the next fetch, so wait for it.
    return info->getObject("delivered")->getValue<UInt64>("consumer_seq") <= received_messages;
}

void NATSStreamSource::reportCursor(UInt64 sequence) const
{
    /// Only an incremental refresh of a materialized view has the holder of the cursor.
    auto streaming_cursor = context->getStreamingCursor();
    if (!streaming_cursor)
        return;

    auto cursor = std::make_shared<CursorTreeNode>();
    cursor->setValue(params.stream_name, static_cast<Int64>(sequence));
    streaming_cursor->merge(cursor);
}

IProcessor::Status NATSStreamSource::prepare()
{
    /// A read that is cancelled before it reached the end of the bounded read (e.g. a limit on the amount of data
    /// to read with the overflow mode `break`) returns only the messages up to `last_sequence`, and the query can
    /// still be successful. So replace the cursor reported at the start with the position that was actually read,
    /// otherwise the next incremental refresh would skip the rest of the messages. The limits are checked by
    /// the thread that has just run `generate`, and it gets here before the last block is pushed to the output.
    if (isCancelled() && started && !stream_finished && !stream_settings.subscribe_for_updates)
    {
        reportCursor(last_sequence);
        stream_finished = true;
    }

    return ISource::prepare();
}

std::optional<Chunk> NATSStreamSource::tryGenerate()
{
    /// An idle stream returns an empty chunk after a poll, so that the thread runs other processors in the meantime
    /// (e.g. the other tables of a `Merge` table) instead of waiting here.
    auto chunk = generate();
    if (!chunk && (stream_finished || isCancelled()))
        return std::nullopt;
    return chunk;
}

Chunk NATSStreamSource::generate()
{
    if (stream_finished)
        return {};

    /// The table services the connection while it is not used here, see `NATSStreamConnection::keepAlive`.
    std::lock_guard connection_lock(params.connection->use_mutex);

    if (!started)
    {
        start();
        started = true;
    }

    const bool bounded = !stream_settings.subscribe_for_updates;

    MutableColumns virtual_columns = virtual_header.cloneEmptyColumns();

    EmptyReadBuffer empty_buf;
    auto parser_shared_resources = FormatParserSharedResources::singleThreaded(context->getSettingsRef());
    auto create_format = [&]
    {
        return FormatFactory::instance().getInput(
            params.format_name, empty_buf, non_virtual_header, context, params.max_block_size, std::nullopt, parser_shared_resources);
    };

    std::optional<String> exception_message;
    auto on_error = [&](const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e) -> size_t
    {
        if (params.handle_error_mode != StreamingHandleErrorMode::STREAM)
            throw std::move(e);

        exception_message = e.message();
        for (size_t i = 0; i < result_columns.size(); ++i)
        {
            result_columns[i]->rollback(*checkpoints[i]);
            /// The default of the type, not of the column: e.g. the default of an `Enum` is its first element, not zero.
            non_virtual_header.getByPosition(i).type->insertDefaultInto(*result_columns[i]);
        }
        return 1;
    };

    StreamingFormatExecutor executor(non_virtual_header, std::move(create_format), std::move(on_error));

    const Field table_name = params.table_name;
    size_t total_rows = 0;

    /// Collecting a block takes at most the poll timeout, so that a steady stream of messages, slower than
    /// the block size, is returned as it arrives.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(params.poll_timeout_ms);

    auto process_message = [&](const NATSClient::Message & message)
    {
        const auto meta = parseMessageMetadata(message.reply);
        if (!meta)
            throw Exception(ErrorCodes::CANNOT_CONNECT_NATS,
                "Failed to get the metadata of a message of the NATS stream {} from its reply subject '{}'", params.stream_name, message.reply);

        /// The consumer does not redeliver the messages, so a gap means that some messages were lost.
        if (meta->consumer_sequence != received_messages + 1)
            throw Exception(ErrorCodes::CANNOT_CONNECT_NATS,
                "Lost messages of the NATS stream {}: expected the consumer sequence {}, but got {}",
                params.stream_name, received_messages + 1, meta->consumer_sequence);
        ++received_messages;

        const UInt64 sequence = meta->stream_sequence;
        if (bounded && sequence > end_sequence)
        {
            /// Published after the start of a bounded read.
            stream_finished = true;
            return;
        }

        if (filter_subjects_locally
            && std::none_of(params.subjects.begin(), params.subjects.end(),
                [&](const auto & pattern) { return NATSClient::subjectCovers(pattern, message.subject); }))
        {
            /// A message of another subject of the stream.
            last_sequence = sequence;
            if (bounded && (sequence >= end_sequence || meta->num_pending == 0))
                stream_finished = true;
            return;
        }

        exception_message.reset();
        const String & data = message.data;
        ReadBufferFromMemory buf(data.data(), data.size());
        const size_t new_rows = data.empty() ? 0 : executor.execute(buf);
        last_sequence = sequence;

        const String & subject = message.subject;
        for (size_t i = 0; i < new_rows; ++i)
        {
            for (size_t column_index = 0; column_index < virtual_columns.size(); ++column_index)
            {
                const auto & name = virtual_header.getByPosition(column_index).name;
                auto & column = virtual_columns[column_index];
                if (name == "_subject")
                    column->insert(subject);
                else if (name == "_table")
                    column->insert(table_name);
                else if (name == "_raw_message" && exception_message)
                    column->insertData(data.data(), data.size());
                else if (name == "_error" && exception_message)
                    column->insertData(exception_message->data(), exception_message->size());
                else
                    column->insertDefault();
            }
        }
        total_rows += new_rows;

        if (bounded && (sequence >= end_sequence || meta->num_pending == 0))
            stream_finished = true;
    };

    while (!stream_finished && !isCancelled() && total_rows < params.max_block_size)
    {
        const auto remaining_ms = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
        if (remaining_ms <= 0)
        {
            if (!total_rows && bounded && hasNothingPending())
                stream_finished = true;
            break;
        }

        const auto batch = std::min(max_fetch_batch, params.max_block_size - total_rows);
        const auto messages = fetch(batch, deadline);
        if (messages.empty())
        {
            if (!total_rows && bounded && hasNothingPending())
                stream_finished = true;
            break;
        }

        /// The consumer has already sent the fetched messages, so process all of them, even if the block becomes
        /// larger than `max_block_size` (a message can have several rows).
        for (size_t i = 0; i < messages.size() && !stream_finished; ++i)
            process_message(messages[i]);
    }

    if (!total_rows)
        return {};

    auto result_block = non_virtual_header.cloneWithColumns(executor.getResultColumns());
    auto virtual_block = virtual_header.cloneWithColumns(std::move(virtual_columns));
    for (const auto & column : virtual_block.getColumnsWithTypeAndName())
        result_block.insert(column);

    auto converting_dag = ActionsDAG::makeConvertingActions(
        result_block.cloneEmpty().getColumnsWithTypeAndName(),
        getPort().getHeader().getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Name,
        context);
    ExpressionActions(std::move(converting_dag)).execute(result_block);

    return Chunk(result_block.getColumns(), result_block.rows());
}

}
