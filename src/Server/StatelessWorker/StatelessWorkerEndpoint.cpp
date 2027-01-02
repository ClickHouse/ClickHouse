#include <Server/StatelessWorker/StatelessWorkerEndpoint.h>
#include <Server/StatelessWorker/StatelessTaskExecutor.h>
#include <Server/StatelessWorker/StatelessWorkerTaskSerialization.h>
#include <Server/StatelessWorker/StatelessWorkerProtocol.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/HTTP/HTTPServerResponse.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <Poco/Net/HTTPResponse.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Core/DistributedExecutionFormats.h>
#include <Core/ProtocolDefines.h>
#include <Core/ServerUUID.h>
#include <unordered_set>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char stateless_worker_pause_before_start_task[];
    extern const char stateless_worker_open_query_reply_lost[];
    extern const char stateless_worker_status_reply_lost[];
    extern const char stateless_worker_failing_status_reply_lost[];
    extern const char stateless_worker_status_poll_fails[];
}

StatelessWorkerEndpoint::StatelessWorkerEndpoint(size_t max_threads, size_t max_free_threads, size_t queue_size)
    : endpoint_name("stateless_worker/")
    , log(Poco::Logger::getShared("StatelessWorkerEndpoint"))
    , task_runner(std::make_shared<StatelessTaskExecutor>(max_threads, max_free_threads, queue_size))
{
}

StatelessWorkerEndpoint::~StatelessWorkerEndpoint()
{
    shutdown();
}

std::string StatelessWorkerEndpoint::getId(const std::string & path) const
{
    return endpoint_name + path;
}

namespace
{

/// Every writer and reader of a part of a task batch takes the batch's `version`, so a field added later is read only from a batch
/// that has it.
void writeParameters(const QueryPlanParameters & parameters, WriteBuffer & out, [[maybe_unused]] UInt64 version)
{
    writeVarUInt(parameters.parameters.size(), out);
    for (const auto & [name, field] : parameters.parameters)
    {
        writeStringBinary(name, out);
        writeFieldBinary(field, out);
    }
}

void readParameters(QueryPlanParameters & parameters, ReadBuffer & in, [[maybe_unused]] UInt64 version)
{
    size_t parameters_size = 0;
    readVarUInt(parameters_size, in);
    for (size_t i = 0; i < parameters_size; ++i)
    {
        String name;
        readStringBinary(name, in);
        Field field = readFieldBinary(in);
        parameters.parameters[name] = field;
    }
}

void writeExchangeStreams(const VectorWithMemoryTracking<ExchangeStreamId> & streams, WriteBuffer & out, [[maybe_unused]] UInt64 version)
{
    writeVarUInt(streams.size(), out);
    for (const auto & stream_id : streams)
    {
        writeStringBinary(stream_id.exchange_id, out);
        writeStringBinary(stream_id.source_bucket, out);
        writeStringBinary(stream_id.destination_bucket, out);
    }
}

void readExchangeStreams(VectorWithMemoryTracking<ExchangeStreamId> & streams, ReadBuffer & in, [[maybe_unused]] UInt64 version)
{
    size_t streams_size = 0;
    readVarUInt(streams_size, in);
    streams.resize(streams_size);
    for (auto & stream_id : streams)
    {
        readStringBinary(stream_id.exchange_id, in);
        readStringBinary(stream_id.source_bucket, in);
        readStringBinary(stream_id.destination_bucket, in);
    }
}

void writeExchanges(const ExchangeDescriptions & exchanges, WriteBuffer & out, [[maybe_unused]] UInt64 version)
{
    writeVarUInt(exchanges.size(), out);
    for (const auto & [name, exchange] : exchanges)
    {
        chassert(name == exchange.name);
        writeStringBinary(exchange.name, out);
        writeVarUInt(static_cast<size_t>(exchange.kind), out);
        writeVarUInt(exchange.source_bucket_count, out);
        writeVarUInt(exchange.destination_bucket_count, out);
    }
}

void readExchanges(ExchangeDescriptions & exchanges, ReadBuffer & in, [[maybe_unused]] UInt64 version)
{
    size_t exchanges_size = 0;
    readVarUInt(exchanges_size, in);
    for (size_t i = 0; i < exchanges_size; ++i)
    {
        ExchangeDescription exchange;
        readStringBinary(exchange.name, in);
        UInt64 kind = 0;
        readVarUInt(kind, in);
        if (kind != static_cast<UInt64>(ExchangeDescription::Kind::Persisted)
            && kind != static_cast<UInt64>(ExchangeDescription::Kind::Streaming))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown exchange kind {}", kind);
        exchange.kind = static_cast<ExchangeDescription::Kind>(kind);
        readVarUInt(exchange.source_bucket_count, in);
        readVarUInt(exchange.destination_bucket_count, in);
        exchanges[exchange.name] = exchange;
    }
}

void writeStreamSources(const ExchangeStreamSources & stream_sources, WriteBuffer & out, [[maybe_unused]] UInt64 version)
{
    writeVarUInt(stream_sources.stream_hosts.size(), out);
    for (const auto & [stream, address] : stream_sources.stream_hosts)
    {
        writeStringBinary(stream, out);
        writeStringBinary(address.host, out);
        writeVarUInt(address.port, out);
    }
}

void readStreamSources(ExchangeStreamSources & stream_sources, ReadBuffer & in, [[maybe_unused]] UInt64 version)
{
    size_t exchange_stream_sources_size = 0;
    readVarUInt(exchange_stream_sources_size, in);
    for (size_t i = 0; i < exchange_stream_sources_size; ++i)
    {
        String stream;
        readStringBinary(stream, in);
        StreamSourceAddress address;
        readStringBinary(address.host, in);
        readVarUInt(address.port, in);
        stream_sources.stream_hosts[stream] = address;
    }
}

void writeSettingsChanges(const SettingsChanges & settings_changes, WriteBuffer & out, [[maybe_unused]] UInt64 version)
{
    writeVarUInt(settings_changes.size(), out);
    for (const auto & change : settings_changes)
    {
        writeStringBinary(change.name, out);
        writeFieldBinary(change.value, out);
    }
}

void readSettingsChanges(SettingsChanges & settings_changes, ReadBuffer & in, [[maybe_unused]] UInt64 version)
{
    size_t settings_changes_size = 0;
    readVarUInt(settings_changes_size, in);
    settings_changes.reserve(settings_changes_size);
    for (size_t i = 0; i < settings_changes_size; ++i)
    {
        String name;
        readStringBinary(name, in);
        Field value = readFieldBinary(in);
        settings_changes.emplace_back(name, value);
    }
}

void writeRuntimeFilterDescriptors(
    const VectorWithMemoryTracking<RuntimeFilterReceiveDescriptor> & descriptors, WriteBuffer & out, UInt64 version)
{
    writeVarUInt(descriptors.size(), out);
    for (const auto & descriptor : descriptors)
    {
        writeStringBinary(descriptor.filter_key, out);
        writeStringBinary(descriptor.filter_name, out);
        encodeDataType(descriptor.key_column_type, out);
        descriptor.geometry.write(out, version);
        writeStringBinary(descriptor.stream.exchange_id, out);
        writeStringBinary(descriptor.stream.source_bucket, out);
        writeStringBinary(descriptor.stream.destination_bucket, out);
    }
}

void readRuntimeFilterDescriptors(VectorWithMemoryTracking<RuntimeFilterReceiveDescriptor> & descriptors, ReadBuffer & in, UInt64 version)
{
    size_t descriptors_size = 0;
    readVarUInt(descriptors_size, in);
    /// Limits against a corrupt task; real tasks are far below them.
    constexpr size_t max_runtime_filter_receive_descriptors = 1000;
    if (descriptors_size > max_runtime_filter_receive_descriptors)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too many runtime filter receive descriptors: {}", descriptors_size);
    descriptors.resize(descriptors_size);
    std::unordered_set<String> seen_filter_keys;
    for (size_t i = 0; i < descriptors_size; ++i)
    {
        auto & descriptor = descriptors[i];
        readStringBinary(descriptor.filter_key, in);
        readStringBinary(descriptor.filter_name, in);
        /// Trusted server-to-server task: decode types without the input complexity limit.
        descriptor.key_column_type = decodeDataType(in, /*max_complexity=*/0);
        descriptor.geometry = RuntimeFilterGeometry::read(in, version);
        readStringBinary(descriptor.stream.exchange_id, in);
        readStringBinary(descriptor.stream.source_bucket, in);
        readStringBinary(descriptor.stream.destination_bucket, in);

        if (descriptor.filter_key.empty())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Runtime filter receive descriptor has an empty filter key");
        if (descriptor.stream.exchange_id.empty())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Runtime filter receive descriptor has no exchange");
        if (!seen_filter_keys.insert(descriptor.filter_key).second)
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "Duplicate runtime filter receive descriptor for key {}", descriptor.filter_key);
        descriptor.geometry.validateTransported();
    }
}

}

namespace
{

/// Limits against a corrupt batch; real ones are far below them.
constexpr size_t max_worker_payloads = 1000;
constexpr size_t max_worker_payload_blobs = 10000000;

void writeWorkerPayloads(const WorkerPayloadsPtr & payloads, WriteBuffer & out)
{
    if (!payloads)
    {
        writeVarUInt(0, out);
        return;
    }
    writeVarUInt(payloads->size(), out);
    for (const auto & payload : *payloads)
    {
        writeStringBinary(payload.name, out);
        writeVarUInt(payload.blobs.size(), out);
        for (const auto & blob : payload.blobs)
        {
            chassert(blob);
            writeStringBinary(*blob, out);
        }
    }
}

WorkerPayloadsPtr readWorkerPayloads(ReadBuffer & in, size_t & batch_blobs)
{
    size_t payloads_size = 0;
    readVarUInt(payloads_size, in);
    if (payloads_size == 0)
        return nullptr;
    if (payloads_size > max_worker_payloads)
        throw Exception(ErrorCodes::INCORRECT_DATA, "A stage of a task batch has {} worker payloads, more than {}",
            payloads_size, max_worker_payloads);

    auto payloads = std::make_shared<WorkerPayloads>(payloads_size);
    for (size_t i = 0; i < payloads_size; ++i)
    {
        auto & payload = (*payloads)[i];
        readStringBinary(payload.name, in);
        /// A consumer finds its payload by name, so a second one of the same name would be ignored.
        for (size_t j = 0; j < i; ++j)
            if ((*payloads)[j].name == payload.name)
                throw Exception(ErrorCodes::INCORRECT_DATA, "A stage of a task batch has two worker payloads named {}", payload.name);
        size_t blobs_size = 0;
        readVarUInt(blobs_size, in);
        if (blobs_size > max_worker_payload_blobs - batch_blobs)
            throw Exception(ErrorCodes::INCORRECT_DATA, "A task batch has more than {} blobs in its worker payloads",
                max_worker_payload_blobs);
        batch_blobs += blobs_size;
        /// Not reserved: the count is not trusted, and each blob is read from the batch before it is added.
        for (size_t blob_index = 0; blob_index < blobs_size; ++blob_index)
        {
            String blob;
            readStringBinary(blob, in);
            payload.blobs.push_back(std::make_shared<const String>(std::move(blob)));
        }
    }
    return payloads;
}

}

void serializeTaskBatch(const DistributedQueryTaskBatch & batch, WriteBuffer & out)
{
    const UInt64 version = batch.serialization_version;
    if (version < DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_TASK_BATCHES)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Distributed task serialization version {} cannot carry a task batch", version);

    writeVarUInt(version, out);
    writeStringBinary(batch.initial_query_id, out);
    writeExchanges(batch.exchanges, out, version);
    writeSettingsChanges(batch.settings_changes, out, version);
    if (version >= DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_QUERY_SECRETS)
        writeVectorBinary(batch.query_secrets, out);
    else if (!batch.query_secrets.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Distributed task serialization version {} cannot carry the values that the query hides", version);
    writeVarUInt(batch.stages.size(), out);
    for (const auto & stage : batch.stages)
    {
        writeStringBinary(stage.name, out);
        chassert(stage.serialized_query_plan);
        writeStringBinary(*stage.serialized_query_plan, out);
        writeVarUInt(stage.tasks.size(), out);
        for (const auto & [task, stream_sources] : stage.tasks)
        {
            writeStringBinary(task.task_id, out);
            writeParameters(task.parameters, out, version);
            writeExchangeStreams(task.input_exchange_streams, out, version);
            writeExchangeStreams(task.output_exchange_streams, out, version);
            writeStreamSources(stream_sources, out, version);
            writeRuntimeFilterDescriptors(task.runtime_filter_descriptors, out, version);
        }
        if (version >= DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_WORKER_PAYLOADS)
            writeWorkerPayloads(stage.worker_payloads, out);
        else if (stage.worker_payloads && !stage.worker_payloads->empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Distributed task serialization version {} cannot carry the worker payloads of stage {}", version, stage.name);
    }
}

void deserializeTaskBatch(DistributedQueryTaskBatch & batch, ReadBuffer & in)
{
    UInt64 version = 0;
    readVarUInt(version, in);
    if (version > DBMS_DISTRIBUTED_TASK_SERIALIZATION_VERSION)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Distributed task serialization version {} is not supported. The last supported version is {}",
            version, DBMS_DISTRIBUTED_TASK_SERIALIZATION_VERSION);
    if (version < DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_TASK_BATCHES)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Distributed task serialization version {} cannot carry a task batch", version);
    batch.serialization_version = version;

    readStringBinary(batch.initial_query_id, in);
    readExchanges(batch.exchanges, in, version);
    readSettingsChanges(batch.settings_changes, in, version);

    /// Limits against a corrupt batch; real ones are far below them.
    constexpr size_t max_stages = 10000;
    constexpr size_t max_tasks = 100000;
    constexpr size_t max_query_secrets = 100000;
    if (version >= DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_QUERY_SECRETS)
        readVectorBinary(batch.query_secrets, in, max_query_secrets);
    size_t stages_size = 0;
    readVarUInt(stages_size, in);
    if (stages_size > max_stages)
        throw Exception(ErrorCodes::INCORRECT_DATA, "A task batch has {} stages, more than {}", stages_size, max_stages);
    batch.stages.resize(stages_size);

    size_t batch_tasks = 0;
    size_t batch_blobs = 0;
    for (auto & stage : batch.stages)
    {
        readStringBinary(stage.name, in);
        String serialized_query_plan;
        readStringBinary(serialized_query_plan, in);
        stage.serialized_query_plan = std::make_shared<const String>(std::move(serialized_query_plan));

        size_t tasks_size = 0;
        readVarUInt(tasks_size, in);
        if (tasks_size > max_tasks - batch_tasks)
            throw Exception(ErrorCodes::INCORRECT_DATA, "A task batch has more than {} tasks", max_tasks);
        batch_tasks += tasks_size;
        stage.tasks.resize(tasks_size);
        for (auto & [task, stream_sources] : stage.tasks)
        {
            readStringBinary(task.task_id, in);
            readParameters(task.parameters, in, version);
            readExchangeStreams(task.input_exchange_streams, in, version);
            readExchangeStreams(task.output_exchange_streams, in, version);
            readStreamSources(stream_sources, in, version);
            readRuntimeFilterDescriptors(task.runtime_filter_descriptors, in, version);
        }
        if (version >= DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_WORKER_PAYLOADS)
            stage.worker_payloads = readWorkerPayloads(in, batch_blobs);
    }
}

namespace
{

DistributedQueryTaskStatus makeTaskStatusReply(StatelessTaskExecutor::TaskStatus status)
{
    DistributedQueryTaskStatus reply;
    reply.progress = std::move(status.progress);
    reply.logs = std::move(status.logs);
    reply.query_condition_cache_entries = std::move(status.query_condition_cache_entries);
    reply.query_log = std::move(status.query_log);
    if (reply.query_log)
        reply.query_log_server_uuid = ServerUUID::get();
    reply.error_message = std::move(status.message);
    reply.error_code = status.error_code;
    switch (status.result)
    {
        case StatelessTaskExecutor::TaskRunnig:
            reply.status = "Running";
            break;
        case StatelessTaskExecutor::TaskFailing:
            reply.status = "Failing";
            break;
        case StatelessTaskExecutor::TaskFinished:
            reply.status = "Finished";
            break;
        case StatelessTaskExecutor::TaskFailed:
            reply.status = "Failed";
            break;
    }
    return reply;
}

}

void StatelessWorkerEndpoint::processQuery(const String &, const HTMLForm & params, ReadBufferPtr body, WriteBuffer & out, HTTPServerResponse & response)
{
    auto operation = params.get("operation");
    /// What the initiator reads: the replies below are written for it.
    const UInt64 initiator_formats_version = params.has("formats_version")
        ? parse<UInt64>(params.get("formats_version"))
        : STATELESS_WORKER_FORMATS_VERSION_OF_INITIATOR_WITHOUT_ONE;
    getDistributedExecutionFormats(initiator_formats_version);

    if (operation == "open_query")
    {
        auto unique_query_id = params.get("query_id");
        const UInt64 lease_ms = parse<UInt64>(params.get("lease_ms"));
        body->ignoreAll();
        body.reset();
        const auto token = task_runner->openQuery(unique_query_id, lease_ms);
        fiu_do_on(FailPoints::stateless_worker_open_query_reply_lost,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected loss of the reply to opening query {}", unique_query_id);
        });
        writeStringBinary(token, out);
        return;
    }
    if (operation == "cancel_query" || operation == "cleanup_query")
    {
        auto unique_query_id = params.get("query_id");
        auto token = params.get("token");
        body->ignoreAll();
        body.reset();
        if (operation == "cancel_query")
            task_runner->cancelQuery(unique_query_id, token);
        else
            task_runner->cleanupQuery(unique_query_id, token);
        return;
    }
    if (operation == "start_tasks")
    {
        auto unique_query_id = params.get("query_id");
        auto token = params.get("token");
        TaskCollectors collectors;
        if (params.has("collect"))
            collectors = TaskCollectors::parse(params.get("collect"));

        DistributedQueryTaskBatch batch;
        deserializeTaskBatch(batch, *body);
        /// Read the rest of the body, otherwise the keep-alive connection is closed.
        body->ignoreAll();
        body.reset();

        /// Holds a start that is on the wire, so a cancel can overtake it.
        FailPointInjection::pauseFailPoint(FailPoints::stateless_worker_pause_before_start_task);

        if (task_runner->startTasks(unique_query_id, token, std::move(batch), collectors)
            == StatelessTaskExecutor::StartResult::QueryNotOpen)
        {
            response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_CONFLICT);
            writeString(fmt::format("The query {} is not open on this stateless worker", unique_query_id), out);
        }
        return;
    }

    if (operation == "get_statuses")
    {
        fiu_do_on(FailPoints::stateless_worker_status_poll_fails,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure of a status poll");
        });
        auto unique_query_id = params.get("query_id");
        auto token = params.get("token");
        const UInt64 wait_milliseconds = parse<UInt64>(params.get("wait_for_ms"));
        const Strings acknowledged = readTaskIds(*body);
        /// Read the rest of the body, otherwise the keep-alive connection is closed.
        body->ignoreAll();
        body.reset();

        auto statuses = task_runner->getStatuses(unique_query_id, token, wait_milliseconds, acknowledged);
        DistributedQueryTaskStatuses reply;
        reply.query_known = statuses.query_known;
        bool has_ended_task = false;
        bool has_failing_task = false;
        for (auto & [task_id, status] : statuses.tasks)
        {
            has_ended_task |= status.result == StatelessTaskExecutor::TaskFinished || status.result == StatelessTaskExecutor::TaskFailed;
            has_failing_task |= status.result == StatelessTaskExecutor::TaskFailing;
            reply.entries.push_back({.task_id = task_id, .status = makeTaskStatusReply(std::move(status))});
        }
        if (has_ended_task)
            fiu_do_on(FailPoints::stateless_worker_status_reply_lost,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected loss of a status reply with an ended task of query {}", unique_query_id);
            });
        if (has_failing_task)
            fiu_do_on(FailPoints::stateless_worker_failing_status_reply_lost,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected loss of a status reply with a failing task of query {}", unique_query_id);
            });
        reply.write(out, initiator_formats_version);
        return;
    }

    body->eof();
    body.reset();
    LOG_WARNING(log, "Unsupported operation '{}'", operation);
    response.setStatus(Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
    writeString("Unknown operation type\n", out);
}

void StatelessWorkerEndpoint::shutdown()
{
    task_runner->shutdown();
}

}
