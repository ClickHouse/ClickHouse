#include "config.h"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <thread>
#include <Common/scope_guard_safe.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/getMultipleKeysFromConfig.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <QueryPipeline/receiveExchangeStreams.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <QueryPipeline/DistributedQueryTemporaryFilesRemover.h>
#include <Processors/QueryPlan/Optimizations/Cascades/CascadesParams.h>
#include <Server/StatelessWorker/IStatelessWorkersProvider.h>
#include <Server/StatelessWorker/StatelessWorkerAllocation.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <QueryPipeline/printPipeline.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/IParameterLookup.h>
#include <Processors/QueryPlan/TemporaryFiles.h>
#include <Processors/QueryPlan/ExchangeLookup.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/Sinks/EmptySink.h>
#include <Processors/Sinks/NativeCompressedSink.h>
#include <Common/ThreadStatus.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/QueryScope.h>
#include <Processors/Sources/NativeCompressedSource.h>
#include <Planner/Utils.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageFactory.h>
#include <Core/ProtocolDefines.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/ReadBufferFromString.h>
#include <Poco/URI.h>
#include <Server/StatelessWorker/StatelessWorkerClient.h>
#include <Server/DistributedQuery/StreamingExchangeLookup.h>
#include <Server/DistributedQuery/StreamingExchangeProtocol.h>
#include <Processors/Transforms/MergeRuntimeFiltersTransform.h>
#include <Interpreters/Cluster.h>
#include <Access/ContextAccess.h>
#include <Interpreters/Context.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/QuerySchedulingGroup.h>
#include <Interpreters/ProcessorsProfileLog.h>
#include <Interpreters/executeQuery.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Stopwatch.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadPool.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/ProfileEvents.h>
#include <Core/Settings.h>
#include <base/defines.h>
#include <base/getFQDNOrHostName.h>
#include <Poco/Message.h>


namespace CurrentMetrics
{
    extern const Metric TaskTrackerThreads;
    extern const Metric TaskTrackerThreadsActive;
    extern const Metric TaskTrackerThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event DistributedPlanRemoteTasks;
    extern const Event DistributedPlanLocalExecution;
    extern const Event DistributedPlanHostsUsed;
    extern const Event RuntimeFilterReceiveBranchFailures;
}


namespace DB
{

/// The comment at `MAX_TRANSPORTED_RUNTIME_FILTER_STATE_BYTES` explains why the two limits are equal.
static_assert(MAX_TRANSPORTED_RUNTIME_FILTER_STATE_BYTES == StreamingExchangeProtocol::MAX_DATA_PACKET_BODY_BYTES);

namespace Setting
{
    extern const SettingsBool distributed_plan_execute_locally;
    extern const SettingsBool enable_join_runtime_filters_index_analysis;
    extern const SettingsUInt64 distributed_plan_workers_num;
    extern const SettingsUInt64 distributed_plan_exchange_max_held_state_packet_bytes;
    extern const SettingsString distributed_plan_worker_cluster;
    extern const SettingsUInt64 max_bytes_to_transfer;
    extern const SettingsUInt64 max_rows_to_transfer;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsMaxThreads max_threads;
}

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
    extern const int LOGICAL_ERROR;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
    extern const int QUERY_WAS_CANCELLED;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int SW_SERVER_NO_WORKERS_AVAILABLE;
    extern const int EXCHANGE_PEER_DISCONNECTED;
}

namespace FailPoints
{
    extern const char distributed_plan_status_check_reenqueue_fault[];
    extern const char distributed_plan_record_failure_while_starting_tasks[];
    extern const char distributed_plan_runtime_filter_receive_branch_fails_before_connect[];
}

class TaskParameters : public IParameterLookup
{
public:
    explicit TaskParameters(const QueryPlanParameters & parameters_)
        : parameters(parameters_)
    {
    }

    [[nodiscard]] Field getParameter(const String & name) const override
    {
        auto it = parameters.parameters.find(name);
        if (it == parameters.parameters.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Parameter {} not found", name);
        return it->second;
    }

private:
    const QueryPlanParameters parameters;
};


/// Creates read and write buffers for temporary files in object storage using just logical name of the file.
class TemporaryFilesInObjectStorage : public ITemporaryFileLookup
{
public:
    TemporaryFilesInObjectStorage(ObjectStoragePtr object_storage_, const String & object_storage_path_,
        const Strings & input_temporary_files_, const Strings & output_temporary_files_)
        : object_storage(std::move(object_storage_))
        , object_storage_path(object_storage_path_)
        , input_temporary_files(input_temporary_files_.begin(), input_temporary_files_.end())
        , output_temporary_files(output_temporary_files_.begin(), output_temporary_files_.end())
    {
    }

    WriteBuffer & getTemporaryFileForWriting(const String & file_name) override
    {
        LOG_DEBUG(logger, "Writing to temporary file '{}'", file_name);

        if (!output_temporary_files.contains(file_name))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected output temporary file requested: '{}'", file_name);
        StoredObject object(object_storage_path + "/" + file_name, file_name);
        write_buffers.emplace_back(object_storage->writeObject(object, WriteMode::Rewrite));
        return *write_buffers.back();
    }

    std::unique_ptr<ReadBuffer> getTemporaryFileForReading(const String & file_name) override
    {
        LOG_TRACE(logger, "Reading from temporary file '{}'", file_name);

        if (!input_temporary_files.contains(file_name))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected input temporary file requested: '{}'", file_name);
        StoredObject object(object_storage_path + "/" + file_name, file_name);
        return object_storage->readObject(object, {});
    }

private:
    ObjectStoragePtr object_storage;
    const String object_storage_path;
    const UnorderedSetWithMemoryTracking<String> input_temporary_files;
    const UnorderedSetWithMemoryTracking<String> output_temporary_files;
    VectorWithMemoryTracking<std::unique_ptr<WriteBuffer>> write_buffers;
    LoggerPtr logger = getLogger("TemporaryFilesInObjectStorage");
};


class ExchangeViaTemporaryFiles : public IExchangeLookup
{
public:
    explicit ExchangeViaTemporaryFiles(TemporaryFileLookupPtr temporary_files_)
        : temporary_files(std::move(temporary_files_))
    {
    }

    /// `advisory` is ignored: a persisted stream has no peer, and its reader starts only after this
    /// stage finishes. A write failure is a failure of the object storage, so it stays an error.
    std::shared_ptr<ISink> createSink(SharedHeader input_header, const ExchangeStreamId & exchange_stream_id, bool /*advisory*/) override
    {
        if (!temporary_files)
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Object storage for Persisted exchanges is not configured, exchange stream id: {}",
                exchange_stream_id.toString());
        auto file_name = exchange_stream_id.toString();
        return std::make_shared<NativeCompressedSink>(input_header, temporary_files->getTemporaryFileForWriting(file_name), file_name);
    }

    /// `advisory` is ignored: a persisted stream is read only after its producer finished, and a
    /// missing file means a failed producer, which already fails the query.
    std::shared_ptr<ISource> createSource(
        SharedHeader output_header, const ExchangeStreamId & exchange_stream_id, bool output_is_serialized, bool /*advisory*/) override
    {
        if (!temporary_files)
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Object storage for Persisted exchanges is not configured, exchange stream id: {}",
                exchange_stream_id.toString());
        if (output_is_serialized)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Persisted exchange {} has no deserializer, its source gives data chunks", exchange_stream_id.toString());

        auto file_name = exchange_stream_id.toString();
        std::unique_ptr<QueryPipelineBuilder> pipeline_ptr = std::make_unique<QueryPipelineBuilder>();
        return std::make_shared<NativeCompressedSource>(output_header, temporary_files->getTemporaryFileForReading(file_name), file_name);
    }

private:
    TemporaryFileLookupPtr temporary_files;
};

/// Simple implementation of streaming exchange for local execution.
/// It just holds a queue of chunks in memory.
class InMemoryExchange : boost::noncopyable
{
public:
    explicit InMemoryExchange(const String & name_)
        : name(name_)
    {
    }

    /// Appends a data chunk. Throws if the exchange is cancelled, so the producer stops early.
    /// Drops the chunk if the reader is detached.
    void appendChunk(Chunk chunk)
    {
        LOG_TEST(log, "Appending chunk to exchange '{}', rows {}", name, chunk.getNumRows());

        std::lock_guard lock(mutex);
        if (cancelled)
            throwCancelled();
        if (reader_detached)
            return;
        chunks.emplace_back(std::move(chunk));
        has_data.notify_one();
    }

    /// Appends the end-of-data marker. Allowed after a cancel: the queued stream is complete,
    /// so a draining consumer may still use it.
    void finish()
    {
        LOG_TEST(log, "Finishing exchange '{}'", name);

        std::lock_guard lock(mutex);
        chunks.emplace_back(Chunk{});
        has_data.notify_one();
    }

    /// Wake any waiter. Consumers get `reason_` (or a generic cancellation error) instead of
    /// end-of-data, so an aborted stream cannot pass for a complete one.
    void cancel(std::exception_ptr reason_)
    {
        std::lock_guard lock(mutex);
        cancelled = true;
        if (!reason)
            reason = reason_;
        has_data.notify_all();
    }

    /// The reader stopped and does not need more data, e.g. its pipeline finished early.
    /// Wakes a blocked `getChunk`; chunks appended after this are dropped. Unlike `cancel`,
    /// this is not a failure: the producer stops this stream but finishes successfully.
    void detachReader()
    {
        std::lock_guard lock(mutex);
        reader_detached = true;
        has_data.notify_all();
    }

    /// True after `detachReader`: the reader is gone and appended chunks are dropped.
    bool isReaderDetached()
    {
        std::lock_guard lock(mutex);
        return reader_detached;
    }

    /// Waits up to `timeout` for a chunk. Returns std::nullopt if nothing arrived in time.
    /// An empty chunk is the producer's end-of-data marker. Chunks queued before a cancel are
    /// still handed out; once a cancelled queue is empty, throws the cancellation reason.
    std::optional<Chunk> getChunk(std::chrono::milliseconds timeout)
    {
        LOG_TEST(log, "Waiting for chunk from exchange '{}'", name);

        Chunk chunk;
        {
            std::unique_lock lock(mutex);
            if (!has_data.wait_for(lock, timeout, [this] { return !chunks.empty() || cancelled || reader_detached; }))
                return std::nullopt;
            /// The reader is stopping and does not need more data.
            if (reader_detached)
                return std::nullopt;
            /// The wait ended with an empty queue only when cancelled.
            if (chunks.empty())
                throwCancelled();
            chunk = std::move(chunks.front());
            chunks.pop_front();
        }

        LOG_TEST(log, "Got chunk from exchange '{}', rows {}", name, chunk.getNumRows());

        return chunk;
    }

private:
    [[noreturn]] void throwCancelled() const
    {
        if (reason)
            std::rethrow_exception(reason);
        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
            "Distributed query was cancelled before exchange '{}' transferred all data", name);
    }

    LoggerPtr log = getLogger("InMemoryExchange");
    String name;
    std::mutex mutex;
    std::condition_variable has_data;
    DequeWithMemoryTracking<Chunk> chunks;
    bool cancelled = false;
    bool reader_detached = false;
    /// The first failure passed to `cancel`.
    std::exception_ptr reason;
};

using InMemoryExchangePtr = std::shared_ptr<InMemoryExchange>;


/// A map of in-memory exchanges addressed by their logical names
class InMemoryExchanges : boost::noncopyable
{
public:
    InMemoryExchangePtr getExchange(const String & query_id, const String & exchange_id)
    {
        std::lock_guard lock(mutex);
        auto & element = exchanges_by_query_id[query_id][exchange_id];
        if (!element)
        {
            element = std::make_shared<InMemoryExchange>(exchange_id);
            /// A task built concurrently with the cancellation may look up its exchange after
            /// cancelQuery already ran; hand it out pre-cancelled so its reads fail right away.
            if (auto cancelled_it = cancelled_queries.find(query_id); cancelled_it != cancelled_queries.end())
                element->cancel(cancelled_it->second);
        }
        return element;
    }

    /// Cancel every exchange of the query so waiting tasks stop, reporting `failure` as the
    /// reason (null for a plain cancellation). The exchanges stay in the registry so a result
    /// reader that looks one up afterwards still finds the produced chunks and their end-of-data
    /// marker; removeQuery drops them once the whole query pipeline is destroyed.
    void cancelQuery(const String & query_id, std::exception_ptr failure)
    {
        std::lock_guard lock(mutex);
        auto [cancelled_it, inserted] = cancelled_queries.emplace(query_id, failure);
        /// Keep the first failure, but let a later one replace a plain cancellation.
        if (!inserted && !cancelled_it->second && failure)
            cancelled_it->second = failure;
        auto it = exchanges_by_query_id.find(query_id);
        if (it == exchanges_by_query_id.end())
            return;
        for (auto & [_, exchange] : it->second)
            exchange->cancel(failure);
    }

    /// Drop the query's exchanges from the registry. Called when the query pipeline is destroyed.
    void removeQuery(const String & query_id)
    {
        std::lock_guard lock(mutex);
        exchanges_by_query_id.erase(query_id);
        cancelled_queries.erase(query_id);
    }

    static std::shared_ptr<InMemoryExchanges> instance()
    {
        static std::shared_ptr<InMemoryExchanges> self = std::make_shared<InMemoryExchanges>();
        return self;
    }

private:
    using InMemoryExchangeMap = UnorderedMapWithMemoryTracking<String, InMemoryExchangePtr>;

    UnorderedMapWithMemoryTracking<String, InMemoryExchangeMap> exchanges_by_query_id TSA_GUARDED_BY(mutex);
    /// Cancelled query -> its root failure (null for a plain cancellation).
    UnorderedMapWithMemoryTracking<String, std::exception_ptr> cancelled_queries TSA_GUARDED_BY(mutex);
    std::mutex mutex;
};

class ExchangeViaChunks : public IExchangeLookup
{
public:
    explicit ExchangeViaChunks(const String & query_id_)
        : query_id(query_id_)
    {
    }

    /// `advisory` is ignored: this sink already drops chunks when its reader detaches.
    std::shared_ptr<ISink> createSink(SharedHeader input_header, const ExchangeStreamId & exchange_stream_id, bool /*advisory*/) override
    {
        auto file_name = exchange_stream_id.toString();
        auto exchange = InMemoryExchanges::instance()->getExchange(query_id, file_name);
        return std::make_shared<SinkFromInMemoryExchange>(input_header, exchange);
    }

    /// `advisory` is ignored: an in-memory source has no peer to lose and fails only when the
    /// query is cancelled.
    std::shared_ptr<ISource> createSource(
        SharedHeader output_header, const ExchangeStreamId & exchange_stream_id, bool output_is_serialized, bool /*advisory*/) override
    {
        if (output_is_serialized)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "In-memory exchange {} has no deserializer, its source gives data chunks", exchange_stream_id.toString());

        auto file_name = exchange_stream_id.toString();
        auto exchange = InMemoryExchanges::instance()->getExchange(query_id, file_name);
        return std::make_shared<SourceFromInMemoryExchange>(output_header, exchange);
    }

private:
    class SinkFromInMemoryExchange final : public ISink
    {
    public:
        SinkFromInMemoryExchange(SharedHeader header_, InMemoryExchangePtr exchange_)
            : ISink(header_)
            , exchange(std::move(exchange_))
        {
        }

        String getName() const override { return "SinkFromInMemoryExchange"; }

        Status prepare() override
        {
            /// The reader detached, so appended chunks would be dropped. Close the input so the
            /// stop propagates to the upstream stages; without this they would keep computing
            /// data that nobody reads.
            if (exchange->isReaderDetached())
            {
                input.close();
                return Status::Finished;
            }
            return ISink::prepare();
        }

        void consume(Chunk chunk) override
        {
            /// Zero-row chunks are scheduling ticks from an upstream `SourceFromInMemoryExchange`;
            /// forwarding them would only grow the queue and wake the consumer for nothing.
            if (!chunk.hasRows() && chunk.getChunkInfos().empty())
                return;
            /// The consumer's header is deserialized without constants, so a constant column must not cross this exchange.
            convertToFullIfConst(chunk);
            exchange->appendChunk(std::move(chunk));
        }

        void onFinish() override
        {
            exchange->finish();
        }

    private:
        InMemoryExchangePtr exchange;
    };

    class SourceFromInMemoryExchange final : public ISource
    {
    public:
        SourceFromInMemoryExchange(SharedHeader header_, InMemoryExchangePtr exchange_)
            : ISource(header_)
            , exchange(std::move(exchange_))
        {
        }

        String getName() const override { return "SourceFromInMemoryExchange"; }

        Status prepare() override
        {
            /// The output port is closed, for example by a satisfied LIMIT downstream. Tell the
            /// exchange, so the producer's sink stops instead of queueing chunks that nobody
            /// reads. `onCancel` covers the cancellation path in the same way.
            /// Decide on the same read that finishes the source, the port can be closed concurrently.
            /// A source that ended by itself (`finished`, e.g. at the end of the data) needs no detach.
            const auto status = ISource::prepare();
            if (status == Status::Finished && !finished && !detach_notified)
            {
                detach_notified = true;
                exchange->detachReader();
            }
            return status;
        }

        std::optional<Chunk> tryGenerate() override
        {
            /// This source's own pipeline is being torn down: stop quietly, its output is
            /// discarded anyway.
            if (isCancelled())
                return std::nullopt;

            /// A processor must not block the pipeline thread, so wait with a timeout. On the
            /// timeout, push a chunk with no rows: a source that yields without producing output
            /// stays ready and gets rescheduled at once, monopolizing the thread, while pushed
            /// output makes the port full and lets other processors run.
            auto chunk = exchange->getChunk(waitTimeout());
            if (!chunk)
                return Chunk(getPort().getHeader().cloneEmptyColumns(), 0);
            if (chunk->empty())
                return std::nullopt;   /// End-of-data marker.
            return chunk;
        }

        /// Wake the timed wait so the source stops right away instead of on its next poll.
        void onCancel() noexcept override
        {
            exchange->detachReader();
        }

    private:
        /// A stream with no columns (case of `SELECT count()`) cannot fill the output port, so this
        /// source polls instead of yielding - keep its wait short so other processors run sooner.
        std::chrono::milliseconds waitTimeout() const
        {
            return getPort().getHeader().empty() ? std::chrono::milliseconds(1) : std::chrono::milliseconds(10);
        }

        InMemoryExchangePtr exchange;
        bool detach_notified = false;
    };

    const String query_id;
};


/// Drops zero-row chunks emitted as scheduling ticks by `SourceFromInMemoryExchange`; without
/// this filter they would escape the exchange path, e.g. to the client as empty `Data` packets.
class SkipZeroRowChunksTransform final : public ISimpleTransform
{
public:
    explicit SkipZeroRowChunksTransform(SharedHeader header_)
        : ISimpleTransform(header_, header_, /*skip_empty_chunks_=*/ true)
    {
    }

    String getName() const override { return "SkipZeroRowChunksTransform"; }

    void transform(Chunk & chunk) override
    {
        /// Keep zero-row chunks that carry chunk infos: they are not ticks.
        if (!chunk.hasRows() && chunk.getChunkInfos().empty())
            chunk = Chunk();
    }
};

std::shared_ptr<IProcessor> makeSkipZeroRowChunksTransform(SharedHeader header)
{
    return std::make_shared<SkipZeroRowChunksTransform>(std::move(header));
}


/// A wrapper that looks up exchanges by their kind and delegates to the corresponding exchange lookup: Persistent or Streaming
class AllKindsExchangeLookup : public IExchangeLookup
{
public:
    AllKindsExchangeLookup(
        const ExchangeDescriptions & exchanges_,
        ExchangeLookupPtr persistent_exchange_lookup_,
        ExchangeLookupPtr streaming_exchange_lookup_)
        : exchanges(exchanges_)
        , persistent_exchange_lookup(std::move(persistent_exchange_lookup_))
        , streaming_exchange_lookup(std::move(streaming_exchange_lookup_))
    {
    }

    std::shared_ptr<ISink> createSink(SharedHeader input_header, const ExchangeStreamId & exchange_stream_id, bool advisory) override
    {
        return lookupFor(exchange_stream_id.exchange_id).createSink(std::move(input_header), exchange_stream_id, advisory);
    }

    std::shared_ptr<ISource>
    createSource(SharedHeader output_header, const ExchangeStreamId & exchange_stream_id, bool output_is_serialized, bool advisory) override
    {
        return lookupFor(exchange_stream_id.exchange_id)
            .createSource(std::move(output_header), exchange_stream_id, output_is_serialized, advisory);
    }

    std::shared_ptr<IProcessor> createSerializer(SharedHeader input_header, const String & exchange_id) override
    {
        return lookupFor(exchange_id).createSerializer(std::move(input_header), exchange_id);
    }

    std::shared_ptr<IProcessor> createDeserializer(SharedHeader output_header, const String & exchange_id) override
    {
        return lookupFor(exchange_id).createDeserializer(std::move(output_header), exchange_id);
    }

private:
    [[nodiscard]] IExchangeLookup & lookupFor(const String & exchange_id) const
    {
        auto it = exchanges.find(exchange_id);
        if (it == exchanges.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown exchange '{}'", exchange_id);

        if (it->second.kind == ExchangeDescription::Kind::Persisted)
            return *persistent_exchange_lookup;
        if (it->second.kind == ExchangeDescription::Kind::Streaming)
            return *streaming_exchange_lookup;
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown exchange kind '{}'", static_cast<int>(it->second.kind));
    }

    const ExchangeDescriptions exchanges;
    ExchangeLookupPtr persistent_exchange_lookup;
    ExchangeLookupPtr streaming_exchange_lookup;
};

/// Removes the temporary files of a distributed query when the query pipeline is destroyed.
class TemporaryFilesInObjectStorageCleaner : public ICustomResourceHolder
{
public:
    TemporaryFilesInObjectStorageCleaner(ObjectStoragePtr object_storage_, const String & object_storage_path_,
        const Strings & temporary_files_)
        : object_storage(std::move(object_storage_))
        , object_storage_path(object_storage_path_)
        , temporary_files(temporary_files_.begin(), temporary_files_.end())
    {
    }

    ~TemporaryFilesInObjectStorageCleaner() override
    {
        try
        {
            StoredObjects objects;
            for (const auto & file_name : temporary_files)
                objects.emplace_back(object_storage_path + "/" + file_name, file_name);
            DistributedQueryTemporaryFilesRemover::instance().remove(object_storage, object_storage_path, std::move(objects));
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

private:
    ObjectStoragePtr object_storage;
    const String object_storage_path;
    const UnorderedSetWithMemoryTracking<String> temporary_files;
};

std::shared_ptr<ICustomResourceHolder> makeTemporaryFilesCleaner(ObjectStoragePtr object_storage_, const String & object_storage_path_, const Strings & temporary_files_)
{
    return std::make_shared<TemporaryFilesInObjectStorageCleaner>(object_storage_, object_storage_path_, temporary_files_);
}

/// Removes the query's in-memory exchanges from the registry when the query pipeline is destroyed.
/// Their lifetime spans the whole pipeline because the result reader drains final_result after the
/// executor (the driver) has finished, so removal cannot be tied to the executor's completion.
class InMemoryExchangesCleaner : public ICustomResourceHolder
{
public:
    explicit InMemoryExchangesCleaner(String query_id_) : query_id(std::move(query_id_)) {}

    ~InMemoryExchangesCleaner() override
    {
        try
        {
            InMemoryExchanges::instance()->removeQuery(query_id);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

private:
    const String query_id;
};

std::shared_ptr<ICustomResourceHolder> makeInMemoryExchangesCleaner(const String & query_id)
{
    return std::make_shared<InMemoryExchangesCleaner>(query_id);
}

TemporaryFileLookupPtr createTemporaryFilesLookup(ObjectStoragePtr object_storage_, const String & object_storage_path_,
    const Strings & input_temporary_files_, const Strings & output_temporary_files_)
{
    if (!object_storage_)
        return nullptr;

    return std::make_shared<TemporaryFilesInObjectStorage>(object_storage_, object_storage_path_, input_temporary_files_, output_temporary_files_);
}

/// `query_id` must be the node-independent distributed query id: it keys the in-memory and streaming
/// exchanges, so producers and consumers on different nodes (and the cleanup paths) must agree on it.
/// It must not embed any node-local object-storage subpath, which would differ between nodes.
ExchangeLookupPtr createExchangeLookup(
    const String & query_id,
    const ExchangeDescriptions & exchanges_,
    const ExchangeStreamSources & exchange_stream_sources,
    TemporaryFileLookupPtr temporary_files_,
    ContextPtr context,
    bool execute_locally,
    DistributedQueryCancellationPtr cancellation)
{
    if (execute_locally)
    {
        LOG_DEBUG(getLogger("createExchangeLookup"), "`distributed_plan_execute_locally` setting is enabled, using in-memory queues for all exchanges");
        return std::make_shared<ExchangeViaChunks>(query_id);
    }

    auto persisted_exchanges = std::make_shared<ExchangeViaTemporaryFiles>(temporary_files_);

    bool has_streaming_exchange = false;
    for (const auto & [exchange_id, exchange] : exchanges_)
        if (exchange.kind == ExchangeDescription::Kind::Streaming)
        {
            has_streaming_exchange = true;
            break;
        }

    /// Persisted exchanges only need the temporary-file lookup, so a plan where every exchange
    /// is Persisted runs without a streaming transport (and on any platform). The streaming
    /// port and lookup are required only when the plan actually contains a Streaming exchange.
    if (!has_streaming_exchange)
    {
        UNUSED(exchange_stream_sources);
        return std::make_shared<AllKindsExchangeLookup>(exchanges_, persisted_exchanges, /*streaming_exchange_lookup=*/nullptr);
    }

#if defined(OS_LINUX) || defined(OS_DARWIN)
    auto streaming_exchange_port = context->getConfigRef().getUInt("distributed_query.streaming_exchange_port", 0);
    if (streaming_exchange_port == 0)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Streaming exchange requires `distributed_query.streaming_exchange_port` to be configured; "
            "set the port, force `distributed_plan_force_exchange_kind = 'Persisted'`, or enable "
            "`distributed_plan_execute_locally` for in-process testing");
    if (streaming_exchange_port > 65535)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "`distributed_query.streaming_exchange_port` must be in range 1..65535, got {}", streaming_exchange_port);

    /// The listener starts only when a listen host is also configured, so streaming peers are
    /// unreachable without one. Reject here instead of connecting to a listener that never started.
    if (getMultipleValuesFromConfig(context->getConfigRef(), "distributed_query", "streaming_exchange_listen_host").empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Streaming exchange requires `distributed_query.streaming_exchange_listen_host` to be configured; "
            "set it, force `distributed_plan_force_exchange_kind = 'Persisted'`, or enable "
            "`distributed_plan_execute_locally` for in-process testing");

    /// A task from an older initiator (version 1) ships no per-stream ports; fall back to this
    /// node's configured exchange port to preserve the previous single-port behavior.
    ExchangeStreamSources sources_with_ports = exchange_stream_sources;
    for (auto & [stream, address] : sources_with_ports.stream_hosts)
        if (address.port == 0)
            address.port = static_cast<UInt16>(streaming_exchange_port);

    /// The auth token this node presents when opening an outbound exchange connection, taken from
    /// the query context (empty when connection authentication is not configured).
    auto streaming_exchanges = createStreamingExchangeLookup(
        query_id, ExchangeConnections::instance(), sources_with_ports, std::move(cancellation), /*auth_token=*/ String{},
        streamingExchangeCompressionCodec(context->getSettingsRef()),
        context->getSettingsRef()[Setting::distributed_plan_exchange_max_held_state_packet_bytes]);
    return std::make_shared<AllKindsExchangeLookup>(exchanges_, persisted_exchanges, streaming_exchanges);
#else
    UNUSED(exchange_stream_sources, context, cancellation);
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "Streaming exchanges are only supported on Linux and macOS; "
        "use `distributed_plan_force_exchange_kind = 'Persisted'`");
#endif
}


static String serializeQueryPlan(const QueryPlan & query_plan, const ContextPtr & context)
{
    /// A shipped set must be complete, so the overflow mode is always throw;
    /// `transfer_overflow_mode = 'break'` does not apply to it.
    const auto & settings = context->getSettingsRef();
    SizeLimits sets_transfer_limits(
        settings[Setting::max_rows_to_transfer], settings[Setting::max_bytes_to_transfer], OverflowMode::THROW);

    WriteBufferFromOwnString out;
    query_plan.serializeForDistributedTask(out, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, sets_transfer_limits);
    return out.str();
}

static QueryPlan deserializeQueryPlan(const String & serialized_query_plan, ContextPtr context)
{
    ReadBufferFromString in(serialized_query_plan);
    /// Trusted server-to-server plan fragment: decode types without the input complexity limit.
    auto plan_and_sets = QueryPlan::deserialize(in, context, 0);
    return QueryPlan::makeSets(std::move(plan_and_sets), context);
}

/// Runs each runtime filter receive branch of a task in its own thread, beside the data pipeline.
/// A branch starts reading at once, without waiting for the data pipeline. `finish` cancels the
/// branches that still wait. A branch error is logged and the filter is skipped, so rows pass
/// unfiltered.
class RuntimeFilterReceiveBranches
{
public:
    explicit RuntimeFilterReceiveBranches(LoggerPtr logger_) : logger(std::move(logger_)) {}

    void start(QueryPipeline pipeline, const String & filter_name)
    {
        auto branch = std::make_shared<Branch>(std::move(pipeline));
        branches.push_back(branch);
        try
        {
            branch->thread = ThreadFromGlobalPool(
                attachedJob(ThreadName::DISTRIBUTED_QUERY_TASK, [branch, filter_name, log = logger]
                {
                    try
                    {
                        fiu_do_on(FailPoints::distributed_plan_runtime_filter_receive_branch_fails_before_connect,
                        {
                            throw Exception(ErrorCodes::EXCHANGE_PEER_DISCONNECTED, "Injected receive branch failure before it connects");
                        });
                        CompletedPipelineExecutor executor(branch->pipeline);
                        executor.setCancelCallback([branch] { return branch->cancelled.load(); }, /*interactive_timeout_ms_*/ 50);
                        executor.execute();
                    }
                    catch (...)
                    {
                        ProfileEvents::increment(ProfileEvents::RuntimeFilterReceiveBranchFailures);
                        tryLogCurrentException(
                            log,
                            fmt::format(
                                "Receive branch for runtime filter '{}' failed; the filter is skipped and rows pass unfiltered",
                                filter_name));
                    }
                }));
        }
        catch (...)
        {
            /// The thread did not start: skip the filter.
            branches.pop_back();
            ProfileEvents::increment(ProfileEvents::RuntimeFilterReceiveBranchFailures);
            tryLogCurrentException(
                logger,
                fmt::format(
                    "Cannot start the receive branch for runtime filter '{}'; the filter is skipped and rows pass unfiltered",
                    filter_name));
        }
    }

    /// Cancel the branches that are still waiting and join their threads. Idempotent.
    void finish() noexcept
    {
        for (const auto & branch : branches)
            branch->cancelled = true;
        for (const auto & branch : branches)
            if (branch->thread.joinable())
                branch->thread.join();
        branches.clear();
    }

    ~RuntimeFilterReceiveBranches() { finish(); }

private:
    struct Branch
    {
        explicit Branch(QueryPipeline pipeline_) : pipeline(std::move(pipeline_)) {}

        QueryPipeline pipeline;
        std::atomic<bool> cancelled{false};
        ThreadFromGlobalPool thread;
    };

    LoggerPtr logger;
    VectorWithMemoryTracking<std::shared_ptr<Branch>> branches;
};

/// The identity of the task on its `DistributedPlanTask::execute` span. No-op when tracing is off.
static void addTaskSpanAttributes(
    OpenTelemetry::Span & span,
    const DistributedQueryTaskDescription & task_description,
    const ContextPtr & context,
    UInt64 query_plan_hash,
    bool execute_locally,
    const Strings & input_exchange_streams,
    const Strings & output_exchange_streams)
{
    if (!span.isTraceEnabled())
        return;

    span.addAttribute("clickhouse.distributed.task_id", task_description.task.task_id);
    /// From the task's context rather than the description: a worker copies the description's
    /// initial query id into its `ClientInfo`, while an in-process task inherits the initiator's.
    span.addAttribute("clickhouse.initial_query_id", context->getClientInfo().initial_query_id);
    span.addAttribute("clickhouse.distributed.plan_hash", query_plan_hash);
    span.addAttribute("clickhouse.distributed.serialization_version", task_description.serialization_version);
    span.addAttribute("clickhouse.distributed.execute_locally", static_cast<UInt64>(execute_locally));
    span.addAttribute("clickhouse.exchange.inputs", fmt::format("[{}]", fmt::join(input_exchange_streams, ", ")));
    span.addAttribute("clickhouse.exchange.outputs", fmt::format("[{}]", fmt::join(output_exchange_streams, ", ")));
}

void doExecuteTask(const DistributedQueryTaskDescription & task_description, ObjectStoragePtr object_storage,
    const String & object_storage_path, const String & distributed_query_id, ContextMutablePtr context,
    bool execute_locally, std::function<bool()> is_cancelled, ProgressCallback progress_callback,
    std::function<void()> on_failure)
{
    Stopwatch execute_task_watch;
    const auto & task = task_description.task;

    /// The task's span is analogous to the `query` span of a regular query. Its parent is the initiator's trace.
    std::shared_ptr<OpenTelemetry::SpanHolder> query_span
        = std::make_shared<OpenTelemetry::SpanHolder>("DistributedPlanTask::execute", OpenTelemetry::SpanKind::SERVER);

    auto logger = Poco::Logger::getShared("executeDistributedQuery");

    /// Disable the query condition cache: its per-worker state could make workers read inconsistent
    /// data for the same fragment.
    context->setSetting("use_query_condition_cache", false);

    Strings input_exchange_streams;
    for (const auto & stream_id : task.input_exchange_streams)
        input_exchange_streams.push_back(stream_id.toString());

    Strings output_exchange_streams;
    for (const auto & stream_id : task.output_exchange_streams)
        output_exchange_streams.push_back(stream_id.toString());

    /// Identifies the plan fragment in the span and in the query log alike.
    const UInt64 query_plan_hash = sipHash64(task_description.serialized_query_plan);

    addTaskSpanAttributes(*query_span, task_description, context, query_plan_hash, execute_locally, input_exchange_streams, output_exchange_streams);

    LOG_TRACE(logger, "Task '{}' input exchange streams: [{}], output exchange streams: [{}]",
        task.task_id, fmt::join(input_exchange_streams, ", "), fmt::join(output_exchange_streams, ", "));

#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// Release this task's pending streaming exchange connections on the worker when it ends. A
    /// consumer that never connects (e.g. its query was cancelled) would otherwise leave them behind.
    /// Only this task's output streams are dropped, so sibling tasks of the same query are unaffected.
    SCOPE_EXIT_SAFE(ExchangeConnections::instance()->removePendingStreams(distributed_query_id, output_exchange_streams));
#endif

    auto temporary_files = createTemporaryFilesLookup(
        object_storage, object_storage_path, input_exchange_streams, output_exchange_streams);

    auto pipeline_settings = BuildQueryPipelineSettings(context);
    pipeline_settings.temporary_file_lookup = temporary_files;
    pipeline_settings.parameter_lookup = std::make_shared<TaskParameters>(task.parameters);
    pipeline_settings.exchange_lookup = createExchangeLookup(
        distributed_query_id,
        task_description.exchanges,
        task_description.exchange_stream_sources,
        temporary_files,
        context,
        execute_locally,
        /*cancellation=*/ nullptr);

    auto optimization_settings = QueryPlanOptimizationSettings(context);

    /// Disable stats-driven plan-shape rewrites on the worker side: per-worker
    /// stats can diverge and produce incompatible plans across workers (e.g. one
    /// swaps the join sides while the others don't), breaking exchange partitioning.
    optimization_settings.join_swap_table = std::make_optional(false);
    optimization_settings.query_plan_optimize_join_order_limit = 0;
    optimization_settings.query_plan_optimize_join_order_randomize = 0;
    optimization_settings.convert_join_to_in = false;
    optimization_settings.convert_outer_join_to_inner_join = false;
    optimization_settings.convert_any_join_to_semi_or_anti_join = false;
    optimization_settings.merge_filter_into_join_condition = false;
    optimization_settings.top_k_through_join = false;

    /// The fragment's read is bucketed; re-introducing the implicit count projection would count the
    /// whole part per bucket. Keep it off so counts read the bucket's mark ranges.
    optimization_settings.optimize_use_implicit_projections = false;

    QueryPipeline pipeline;

    {
        QueryPlan query_plan = deserializeQueryPlan(task_description.serialized_query_plan, context);

        if (context->getSettingsRef()[Setting::enable_join_runtime_filters_index_analysis] && !task.runtime_filter_descriptors.empty())
        {
            NameSet delivered_filter_ids;
            for (const auto & descriptor : task.runtime_filter_descriptors)
                delivered_filter_ids.insert(descriptor.filter_key);
            QueryPlanOptimizations::collectDeliveredJoinRuntimeFilters(*query_plan.getRootNode(), delivered_filter_ids);
        }

        /// A deserialized plan carries neither the thread limit nor the concurrency-control flag,
        /// so both come from the query's settings.
        query_plan.setMaxThreads(pipeline_settings.max_threads);
        query_plan.setConcurrencyControl(context->getSettingsRef()[Setting::use_concurrency_control]);

        auto builder = query_plan.buildQueryPipeline(
                optimization_settings,
                pipeline_settings);

        pipeline = QueryPipelineBuilder::getPipeline(std::move(*builder));
    }

    RuntimeFilterReceiveBranches receive_branches(logger);
    for (const auto & descriptor : task.runtime_filter_descriptors)
    {
        const auto partials_header = runtimeFilterPartialsHeader();
        auto partials = receiveExchangeStreams(
            partials_header,
            descriptor.stream.exchange_id,
            {descriptor.stream},
            pipeline_settings,
            /*spread_over_max_threads*/ false,
            /*advisory*/ true);
        auto merge = std::make_shared<MergeRuntimeFiltersTransform>(
            partials_header,
            /*num_inputs=*/1,
            MergeRuntimeFiltersTransform::Mode::RegisterUnion,
            descriptor.filter_name,
            descriptor.filter_key,
            descriptor.key_column_type,
            descriptor.geometry,
            context->getRuntimeFilterLookup());
        if (context->getSettingsRef()[Setting::enable_join_runtime_filters_index_analysis])
            merge->enableIndexAnalysis();
        partials.addTransform(std::move(merge));
        auto branch = QueryPipelineBuilder::getPipeline(std::move(partials));
        branch.complete(std::make_shared<EmptySink>(partials_header));
        receive_branches.start(std::move(branch), descriptor.filter_name);
    }

    /// No AST: this fragment is built from a serialized query plan, not parsed. The query-log
    /// helpers below treat a null AST as QueryKind::Select, which is correct here.
    const ASTPtr no_ast;

    auto query_log_elem = logQueryStart(
        std::chrono::system_clock::now(),
        context,
        /*query_for_logging*/ task.task_id,
        query_plan_hash,
        no_ast, pipeline,
        /*interpreter*/ nullptr,
        /*internal*/ false,
        /*log_as_internal*/ false,
        /*database*/ "",
        /*table*/ "",
        /*async_insert*/ false);

    try
    {
        LOG_TEST(logger, "Executing task '{}', pipeline:\n{}",
            task.task_id,
            [&pipeline]() -> String
            {
                WriteBufferFromOwnString out;
                printPipeline(pipeline.getProcessors(), out);
                return out.str();
            }());

        if (!pipeline.completed())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Task pipeline must be completed");

        pipeline.setProcessListElement(context->getProcessListElement());

        pipeline.setProgressCallback(progress_callback ? progress_callback : context->getProgressCallback());

        {
            CompletedPipelineExecutor executor(pipeline);
            if (is_cancelled)
                executor.setCancelCallback(is_cancelled, 100);
            executor.execute();
        }

        /// The data work is done; a filter that has not arrived by now has nothing left to serve.
        receive_branches.finish();

        logQueryFinish(query_log_elem, context, no_ast, std::move(pipeline), false,
            query_span, QueryResultCacheUsage::None, false, /*log_as_internal*/ false);
    }
    catch (...)
    {
        logQueryException(query_log_elem, context, execute_task_watch, no_ast, query_span, false, /*log_as_internal*/ false, true);
        if (on_failure)
        {
            /// The task's own exception is rethrown below, so an error of the callback is only logged.
            try
            {
                on_failure();
            }
            catch (...)
            {
                tryLogCurrentException(logger, "Cannot report the task failure early");
            }
        }
        throw;
    }
}

/// Storage path (and thus the exchange query key) for a query's temporary files. Kept separate
/// from object-storage creation so it can be recomputed cheaply (e.g. for cleanup).
static String getTemporaryFilesPath(const String & unique_temp_file_path, ContextPtr context)
{
    const auto & config = context->getConfigRef();
    String config_prefix = "distributed_query.temporary_files_storage";
    if (config.has(config_prefix))
        return config.getString(config_prefix + ".endpoint_subpath") + unique_temp_file_path;
    return unique_temp_file_path;
}

/// All queries share one object storage, so one removal request can hold the files of several queries. It is made
/// with the global context: the settings of one query must not change the storage of the other queries.
/// The global context also owns it. A global variable must not: it would be destroyed at exit, after the AWS SDK
/// is shut down, and the storage can be S3.
std::pair<ObjectStoragePtr, String> getObjectStorageForTemporaryFiles(const String & unique_temp_file_path, ContextPtr context)
{
    const auto & config = context->getConfigRef();
    String config_prefix = "distributed_query.temporary_files_storage";
    String object_storage_path = getTemporaryFilesPath(unique_temp_file_path, context);
    if (!config.has(config_prefix))
        return {nullptr, object_storage_path};

    auto global_context = context->getGlobalContext();
    auto object_storage = global_context->getOrCreateDistributedQueryTemporaryFilesStorage([&]
    {
        return ObjectStorageFactory::instance().create(
            "distributed_query_temp_files", config, config_prefix, global_context,
            /*run_access_check=*/true, /*run_local_paths_check=*/false, RemoteHostFilterCheck::None);
    });
    return {object_storage, object_storage_path};
}

/// `initial_query_id` is shared by every fragment of a plan, and is empty when the client itself sent a secondary query.
/// The settings a task runs with on a worker. `max_threads` describes the initiator's machine when it is `auto` or
/// comes from the user's settings profile, so then the worker uses its own; only a value the user set over the
/// profile caps the worker.
static SettingsChanges getTaskSettingsChanges(const ContextPtr & context)
{
    SettingsChanges changes = context->getSettingsRef().changes();
    const auto & max_threads = context->getSettingsRef()[Setting::max_threads];

    bool user_capped_max_threads = !max_threads.is_auto;
    if (user_capped_max_threads)
    {
        for (const auto & change : context->getAccess()->getDefaultSettings())
            if (change.name == "max_threads")
                user_capped_max_threads = SettingFieldMaxThreads(change.value).value != max_threads.value;
    }

    if (!user_capped_max_threads)
        std::erase_if(changes, [](const SettingChange & change) { return change.name == "max_threads"; });
    return changes;
}

static String logicalQueryId(const ClientInfo & client_info)
{
    return client_info.initial_query_id.empty() ? client_info.current_query_id : client_info.initial_query_id;
}

ContextMutablePtr makeLocalTaskContext(const ContextPtr & context)
{
    /// Run each task as an independent query fragment with its own query context and thread group,
    /// matching the worker path. Attaching the task context to this thread (instead of sharing the
    /// initiator's) gives the task its own per-query state, such as the runtime filter lookup.
    auto task_context = Context::createCopy(context);
    task_context->makeQueryContext();
    /// The task is a part of the initiator's query, so it is scheduled together with it.
    task_context->setParentSchedulingGroup(context->getSchedulingGroup());
    return task_context;
}

static void executeTask(const UUID & unique_query_id, const DistributedQueryTaskDescription & task, ContextPtr context, DistributedQueryCancellationPtr cancellation)
{
    auto [object_storage, object_storage_path] = getObjectStorageForTemporaryFiles(toString(unique_query_id), context);

    auto task_context = makeLocalTaskContext(context);

    {
        ClientInfo client_info = task_context->getClientInfo();
        client_info.initial_query_id = logicalQueryId(client_info);
        client_info.current_query_id = toString(unique_query_id) + "::" + task.task.task_id;
        client_info.query_kind = ClientInfo::QueryKind::SECONDARY_QUERY;
        client_info.distributed_depth += 1;
        task_context->setClientInfo(client_info);
    }

    auto query_scope = QueryScope::create(task_context);
    setThreadName(ThreadName::DISTRIBUTED_QUERY_TASK);

    /// A query's log row reports the profile counters of its process-list entry's thread group.
    auto process_list_entry = task_context->getProcessList().insert(
        task.task.task_id, sipHash64(task.serialized_query_plan), /*ast=*/ nullptr, task_context,
        clock_gettime_ns(CLOCK_MONOTONIC), /*is_internal=*/ true);
    task_context->setProcessListElement(process_list_entry->getQueryStatus());

    /// Only DistributedQueryPlanExecutorLocal reaches here, so the task always runs in-process.
    doExecuteTask(task, object_storage, object_storage_path, toString(unique_query_id), std::move(task_context),
        /*execute_locally=*/true, [cancellation]() -> bool { return cancellation->isCancelled(); });
}

/// Runs tasks in local threads. Useful for testing and debugging.
class DistributedQueryPlanExecutorLocal final : public DistributedQueryPlanExecutor
{
public:
    DistributedQueryPlanExecutorLocal(const UUID & unique_query_id_, const DistributedQueryPlan & distributed_query_plan_, ContextPtr context_, DistributedQueryCancellationPtr cancellation_, StageWakeupPtr stage_wakeup_)
        : DistributedQueryPlanExecutor(unique_query_id_, distributed_query_plan_, makeContextForLocalExecution(context_), std::move(cancellation_), std::move(stage_wakeup_))
    {
        if (execution_span.isTraceEnabled())
            execution_span.addAttribute("clickhouse.distributed.execute_locally", 1);
    }

    ~DistributedQueryPlanExecutorLocal() override
    {
        /// Guarantee no task thread outlives the executor even on a teardown path that did not reach
        /// the driver's cleanup() (e.g. an exception during the run). The threads are always joined,
        /// never detached, so the std::thread members below are never destroyed while joinable.
        cleanup();
    }

    void cleanup() override
    {
        /// Cancel the query's in-memory exchanges before joining the task threads, or a task stuck in
        /// InMemoryExchange::getChunk never returns. The exchanges are not removed here: the result
        /// reader still drains final_result after the driver finishes; removal happens when the query
        /// pipeline is destroyed (see makeInMemoryExchangesCleaner).
        cancelDistributedQueryInMemoryExchanges(unique_query_id, cancellation->getFailure());

        joinAllThreads();
        stage_tasks.clear();
    }

protected:
    static ContextPtr makeContextForLocalExecution(ContextPtr ctx)
    {
        auto new_context = Context::createCopy(ctx);
        /// We will execute tasks with local plan fragments. They should not be converted into distributed plan themselves.
        new_context->setSetting("make_distributed_plan", false);
        new_context->setSetting("enable_cascades_optimizer", false);
        return new_context;
    }

    /// The latest end of a task of one stage, in microseconds since the epoch; 0 while none ended.
    using StageFinishTime = std::shared_ptr<std::atomic<Int64>>;

    std::future<void> startTask(const DistributedQueryTaskDescription & task_description, VectorWithMemoryTracking<std::thread> & threads, const StageFinishTime & stage_finish_time)
    {
        std::promise<void> task_promise;
        std::future<void> future = task_promise.get_future();

        /// A raw thread inherits no tracing context (unlike a `ThreadPool` job), so hand the initiator's context over explicitly.
        threads.emplace_back([promise = std::move(task_promise), query_id = unique_query_id, task_description, ctx = context, cancellation = this->cancellation, stage_wakeup = this->stage_wakeup,
            parent_trace_context = OpenTelemetry::CurrentContext(), stage_finish_time]() mutable
        {
            ThreadStatus thread_status;
            /// A guard, not a `TracingContextHolder`: the holder would log a span of its own for this
            /// thread, while the task's `DistributedPlanTask::execute` span is meant to attach to the
            /// initiator's context directly, the same as a task dispatched to a worker does.
            OpenTelemetry::TracingContextGuard thread_trace_context(parent_trace_context);
            /// The task attaches its own query context and thread group inside executeTask (matching
            /// the worker path), so this thread is intentionally not attached to the initiator group.

            /// Recorded before the promise is fulfilled, so it is set once `waitForStage` sees the stage done.
            auto record_finish_time = [&stage_finish_time]
            {
                const Int64 now_us = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
                Int64 latest_us = stage_finish_time->load();
                while (latest_us < now_us && !stage_finish_time->compare_exchange_weak(latest_us, now_us))
                {
                }
            };

            try
            {
                executeTask(query_id, task_description, ctx, cancellation);
                record_finish_time();
                promise.set_value();
            }
            catch (...)
            {
                record_finish_time();
                promise.set_exception(std::current_exception());
            }

            /// The task future this promise belongs to is what `waitForStage` looks at, so tell the
            /// waiter that its answer may have changed.
            notifyStageWakeup(stage_wakeup);
        });

        return future;
    }

    void startStage(const String & stage_name, const DistributedQueryStage & stage) override
    {
        DistributedQueryTaskDescription task_description;
        task_description.serialized_query_plan = serializeQueryPlan(stage.query_plan_fragment, context);
        task_description.exchanges = distributed_query_plan.exchange_descriptions; /// TODO: add only exchanges for this stage

        /// Owned by the members before the first thread starts, so `cleanup` joins it if anything below throws.
        auto & started_tasks = stage_tasks[stage_name];
        auto & started_threads = stage_threads[stage_name];
        started_tasks.reserve(stage.tasks.size());
        started_threads.reserve(stage.tasks.size());
        auto stage_finish_time = std::make_shared<std::atomic<Int64>>(0);
        stage_finish_times[stage_name] = stage_finish_time;

        for (const auto & task : stage.tasks)
        {
            task_description.task = task;
            started_tasks.emplace_back(startTask(task_description, started_threads, stage_finish_time).share());
        }
    }

    std::optional<std::chrono::system_clock::time_point> getStageFinishTime(const String & stage_name) override
    {
        const auto it = stage_finish_times.find(stage_name);
        if (it == stage_finish_times.end())
            return {};
        const Int64 finish_time_us = it->second->load();
        if (finish_time_us == 0)
            return {};
        return std::chrono::system_clock::time_point(std::chrono::microseconds(finish_time_us));
    }

    bool waitForStage(const String & stage_name, std::optional<UInt64> timeout_ms) override
    {
        auto & started_tasks = stage_tasks[stage_name];

        for (auto & task : started_tasks)
        {
            if (timeout_ms.has_value())
            {
                if (task.wait_for(std::chrono::milliseconds(timeout_ms.value())) != std::future_status::ready)
                {
                    /// While this stage is still running, surface a failure from any other stage so a
                    /// consumer blocked on an exchange does not wait forever on a dead producer.
                    rethrowFailedTasks();
                    return false;
                }
            }
            else
            {
                task.wait();
            }
        }

        /// All task futures of this stage are ready, so its threads are finishing right after fulfilling
        /// their promises. Join them now to release their resources promptly instead of holding the
        /// thread handles until cleanup().
        joinStageThreads(stage_name);

        auto tasks = std::move(started_tasks);
        started_tasks.clear();

        /// Throw exception if any task failed
        for (auto & task : tasks)
            task.get();

        return true;
    }

    /// Merge tasks end soon after their inputs here, so waiting for them is cheap and reports
    /// their errors.
    [[nodiscard]] bool waitsForFilterOnlyStages() const override { return true; }

private:
    /// Rethrow the exception of any already-finished failed task across all stages, without blocking.
    void rethrowFailedTasks()
    {
        for (auto & [stage_name, tasks] : stage_tasks)
            for (auto & task : tasks)
                if (task.valid() && task.wait_for(std::chrono::seconds(0)) == std::future_status::ready)
                    task.get();
    }

    /// Join and drop the threads of a single stage. Call only when the stage's task futures are ready.
    void joinStageThreads(const String & stage_name)
    {
        auto it = stage_threads.find(stage_name);
        if (it == stage_threads.end())
            return;
        for (auto & thread : it->second)
            if (thread.joinable())
                thread.join();
        stage_threads.erase(it);
    }

    /// Join every task thread not already joined by waitForStage (e.g. for a cancelled or failed stage).
    void joinAllThreads()
    {
        for (auto & [_, threads] : stage_threads)
            for (auto & thread : threads)
                if (thread.joinable())
                    thread.join();
        stage_threads.clear();
    }

    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<std::shared_future<void>>> stage_tasks;
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<std::thread>> stage_threads;
    UnorderedMapWithMemoryTracking<String, StageFinishTime> stage_finish_times;
};


/// Resolve a worker's endpoint on the initiator from the cluster config (with server-level
/// fallbacks). The single place a future port source would plug in.
static WorkerAddress resolveWorkerAddress(
    const String & host, UInt16 cluster_stateless_worker_port, UInt16 cluster_streaming_exchange_port, ContextPtr context)
{
    WorkerAddress address;
    address.host = host;

    auto server_level_exchange_port = context->getConfigRef().getUInt("distributed_query.streaming_exchange_port", 0);
    /// Reject out-of-range values instead of silently narrowing them to a different or unset port.
    if (server_level_exchange_port > 65535)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "`distributed_query.streaming_exchange_port` must be in range 0..65535, got {}", server_level_exchange_port);
    address.streaming_exchange_port = cluster_streaming_exchange_port != 0
        ? cluster_streaming_exchange_port
        : static_cast<UInt16>(server_level_exchange_port);

    /// Fall back to the global client port, then the interserver port (read lazily, since
    /// getInterserverIOAddress throws when unconfigured, so an explicit per-node port avoids it).
    UInt64 dispatch_port = cluster_stateless_worker_port;
    if (dispatch_port == 0)
        dispatch_port = context->getConfigRef().getUInt("stateless_worker_client.port", 0);
    if (dispatch_port == 0)
        dispatch_port = context->getInterserverIOAddress().second;
    if (dispatch_port == 0 || dispatch_port > 65535)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "Resolved stateless worker port for host '{}' must be in range 1..65535, got {}", host, dispatch_port);
    address.stateless_worker_port = static_cast<UInt16>(dispatch_port);

    return address;
}

TaskToHostMap::TaskToHostMap(const DistributedQueryPlan & distributed_query_plan_, ContextPtr context_)
{
    /// Only constructed for a plan that runs on workers; a local plan gets a null map instead.
    fillWorkerAddresses(context_);

    /// Cap the host list to match the node count the optimizer planned for.
    size_t max_nodes = getCascadesClusterNodeCountParam(context_);
    if (max_nodes > 0 && max_nodes < worker_addresses.size())
        worker_addresses.resize(max_nodes);

    assignHostsForTasks(distributed_query_plan_);
}

size_t getCascadesPlanningNodeCount(ContextPtr context)
{
    /// Read the settings from the query context, which the allocation also uses, so a subquery's own
    /// `SETTINGS` cannot plan a different cluster or worker count than execution gets.
    const ContextPtr query_context = context->hasQueryContext() ? context->getQueryContext() : context;
    const auto & settings = query_context->getSettingsRef();
    const size_t requested_workers = settings[Setting::distributed_plan_workers_num];

    /// Local execution runs in-process, not bound to a cluster; use the requested count when set.
    if (settings[Setting::distributed_plan_execute_locally] && requested_workers > 0)
        return requested_workers;

    /// With the client disabled the default cluster plans no distributed nodes, but an explicitly named
    /// cluster cannot be served, so reject it instead of silently running locally.
    const String worker_cluster = settings[Setting::distributed_plan_worker_cluster];
    if (!context->getConfigRef().getBool("stateless_worker_client.enabled", false))
    {
        if (!worker_cluster.empty())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Stateless worker client is not enabled; cannot use worker cluster '{}'", worker_cluster);
        return 0;
    }
    /// Size the plan from the provider the query executes on; an unusable selection throws here.
    return query_context->getStatelessWorkersProvider()->getPlanningNodeCount(requested_workers);
}

TaskToHostMap::~TaskToHostMap() = default;

void TaskToHostMap::fillWorkerAddresses(ContextPtr context)
{
    /// No `enabled` check here: a query that already resolved its provider drains on it even if the
    /// client is disabled meanwhile, while resolving a new provider is refused by the registry.
    /// One allocation per query, shared by its distributed plans.
    worker_allocation = context->getOrCreateStatelessWorkerAllocation();
    for (const auto & addr : worker_allocation->getAddresses())
        worker_addresses.push_back(
            resolveWorkerAddress(addr.host, addr.stateless_worker_port, addr.streaming_exchange_port, context));
    if (worker_addresses.empty())
        throw Exception(ErrorCodes::SW_SERVER_NO_WORKERS_AVAILABLE, "No stateless workers available");
}

void TaskToHostMap::assignHostsForTasks(const DistributedQueryPlan & distributed_query_plan)
{
    size_t current_host = 0;
    for (const auto & [stage_id, stage] : distributed_query_plan.stages)
    {
        for (const auto & task : stage.tasks)
        {
            const auto & assigned_worker = worker_addresses[current_host];
            current_host = (current_host + 1) % worker_addresses.size();
            task_hosts[task.task_id] = assigned_worker;
            for (const auto & output_stream : task.output_exchange_streams)
                exchange_stream_source_hosts[output_stream.toString()] = {assigned_worker.host, assigned_worker.streaming_exchange_port};
        }
    }
}


/// Sends tasks to remote nodes.
class DistributedQueryPlanExecutorRemote final : public DistributedQueryPlanExecutor
{
public:
    DistributedQueryPlanExecutorRemote(
        const UUID & unique_query_id_,
        const DistributedQueryPlan & distributed_query_plan_,
        TaskToHostMapPtr task_to_host_map_,
        ContextPtr context_,
        DistributedQueryCancellationPtr cancellation_,
        StageWakeupPtr stage_wakeup_)
        : DistributedQueryPlanExecutor(unique_query_id_, distributed_query_plan_, std::move(context_), std::move(cancellation_), std::move(stage_wakeup_))
        , task_to_host_map(std::move(task_to_host_map_))
        , running_tasks(8, context, cancellation, stage_wakeup, logger)
    {
        /// A null map belongs to an in-process plan, which createDistributedQueryExecutor routes to
        /// the local executor instead.
        chassert(task_to_host_map);
        QueryStatusPtr query_status = context->getProcessListElement();
        Strings worker_hosts;
        for (const auto & worker : task_to_host_map->getWorkerAddresses())
            worker_hosts.push_back(worker.host);
        LOG_DEBUG(logger, "Hosts for running distributed query: [{}]", fmt::join(worker_hosts, ", "));
        UnorderedSetWithMemoryTracking<String> distinct_hosts;
        for (const auto & [task_id, host] : task_to_host_map->getTaskHosts())
            distinct_hosts.insert(host.host);
        ProfileEvents::increment(ProfileEvents::DistributedPlanHostsUsed, distinct_hosts.size());

        if (execution_span.isTraceEnabled())
        {
            execution_span.addAttribute("clickhouse.distributed.execute_locally", 0);
            execution_span.addAttribute("clickhouse.distributed.hosts", distinct_hosts.size());
        }
    }

    void cleanup() override
    {
        running_tasks.cancel();
#if defined(OS_LINUX) || defined(OS_DARWIN)
        /// Drop any still-pending exchange connection slots that belong to this query
        /// (the peer was cancelled or never arrived). Without this they would leak
        /// FutureConnection/eventfd entries in the ExchangeConnections singleton for
        /// the lifetime of the server.
        ExchangeConnections::instance()->cleanupQuery(toString(unique_query_id));
#endif
    }

protected:
    struct RunningTaskInfo
    {
        String endpoint_uri;
        String task_id;
    };

    /// Tracks the statuses of running tasks in parallel, collects progress counters.
    class TaskTracker
    {
    public:
        TaskTracker(Int64 max_in_flight_requests_, ContextPtr context_, DistributedQueryCancellationPtr cancellation_, StageWakeupPtr stage_wakeup_, LoggerPtr logger_)
            : context(std::move(context_))
            , query_status(context->getProcessListElement())
            , max_in_flight_requests(max_in_flight_requests_)
            , cancellation(std::move(cancellation_))
            , stage_wakeup(std::move(stage_wakeup_))
            , thread_pool(CurrentMetrics::TaskTrackerThreads, CurrentMetrics::TaskTrackerThreadsActive, CurrentMetrics::TaskTrackerThreadsScheduled,
                max_in_flight_requests, max_in_flight_requests, 2 * max_in_flight_requests)
            , logger(std::move(logger_))
        {}

        ~TaskTracker()
        {
            /// wait() joins the status-check threads (needed: it runs while logger/lock/context are
            /// still alive), but it can rethrow a stored worker exception, which must not escape a
            /// destructor.
            try
            {
                thread_pool.wait();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }

        /// Whether forwarded worker logs have somewhere to go: the initiator's `send_logs_level` queue.
        bool receivesWorkerLogs() const { return initiator_logs_queue != nullptr; }

        /// Add started task to be tracked
        void addTask(const String & stage_name, RunningTaskInfo task_info)
        {
            auto task_name = task_info.task_id;

            {
                std::lock_guard g(lock);
                stage_tasks[stage_name][task_name] = std::move(task_info);

                /// Create stage info if this stage was not known before
                if (!all_stages.contains(stage_name))
                    all_stages[stage_name] = std::make_shared<StageInfo>(stage_name);
                all_stages[stage_name]->started_tasks++;
            }

            addTaskToCheckQueue(stage_name, task_name);
            enqueueGetStatus();
        }

        /// Wait for all tasks of the stage to finish
        bool waitForStage(const String & stage_name, std::optional<UInt64> timeout_ms)
        {
            LOG_TRACE(logger, "Waiting for stage {} to finish", stage_name);

            std::shared_future<void> finished;
            {
                std::lock_guard g(lock);

                auto & stage = all_stages.at(stage_name);

                /// Is already finished?
                if (stage->started_tasks == stage->finished_tasks)
                    return true;

                /// Create a future that will be signaled by the last finishing task of this stage
                if (!stage_results.contains(stage_name))
                    stage_results[stage_name] = stage->promise.get_future();

                finished = stage_results.at(stage_name);
            }

            bool stage_finished = false;
            if (timeout_ms.has_value())
            {
                stage_finished = (finished.wait_for(std::chrono::milliseconds(timeout_ms.value())) == std::future_status::ready);
            }
            else
            {
                /// Poll with timeout instead of blocking indefinitely, so that
                /// checkCancelled can detect worker failures stored in first_exception.
                while (finished.wait_for(std::chrono::milliseconds(100)) != std::future_status::ready)
                    checkCancelled();
                stage_finished = true;
            }
            checkCancelled();
            return stage_finished;
        }

        std::optional<std::chrono::system_clock::time_point> getStageFinishTime(const String & stage_name)
        {
            std::lock_guard g(lock);
            const auto it = all_stages.find(stage_name);
            /// Also asked about a stage nobody waited for (see `execute`), which may still be running.
            if (it == all_stages.end() || it->second->finished_tasks != it->second->started_tasks)
                return {};
            return it->second->finish_time;
        }

        /// Cancel all unfinished tasks. Collects task info under lock, then
        /// sends HTTP cancel requests without holding lock so that
        /// `checkStatusFunc` threads can observe the cancellation and exit.
        void cancel()
        {
            VectorWithMemoryTracking<RunningTaskInfo> tasks_to_cancel;
            {
                std::lock_guard g(lock);
                cancel_started = true;
                for (auto & [stage_name, started_tasks] : stage_tasks)
                {
                    for (auto & [task_name, task_info] : started_tasks)
                        tasks_to_cancel.push_back(task_info);
                    started_tasks.clear();
                }
                /// Clear queues so that `enqueueGetStatus` doesn't pick up
                /// stale task names after `stage_tasks` has been emptied.
                stages_to_check.clear();
                for (auto & [_, stage] : all_stages)
                    stage->tasks_to_check.clear();
            }

            for (auto & task : tasks_to_cancel)
            {
                LOG_TRACE(logger, "Cancelling task {} on host {}", task.task_id, task.endpoint_uri);
                try
                {
                    cancelTask(task.endpoint_uri, task.task_id, context);
                }
                catch (...)
                {
                    tryLogCurrentException(__PRETTY_FUNCTION__);
                }
            }

            /// `forget` drops the worker's only handle to a task, so forgetting one that is still
            /// running would orphan a fragment that keeps writing exchange and temporary outputs.
            /// `cancel` only requests termination, so wait for the terminal state before forgetting,
            /// and leave a task that does not settle for the worker to reclaim on shutdown.
            for (auto & task : tasks_to_cancel)
            {
                if (auto terminal_status = waitForTaskTerminal(task))
                {
                    /// Its failure can be the root cause of the teardown: the initiator often sees an
                    /// effect first, e.g. the result reader's socket closing.
                    if (terminal_status->status != "Finished" && terminal_status->status != "Unknown task")
                        recordTaskFailureOnce(task, *terminal_status);
                    tryForgetTask(task);
                }
                else
                    LOG_WARNING(logger, "Task {} on {} did not reach a terminal state after cancellation; "
                        "leaving it for the worker to reclaim", task.task_id, task.endpoint_uri);
            }
        }

        /// Cancel a task that is not tracked yet (its start request failed) and forget it only once
        /// the worker reports it terminal, so a start that partially reached the worker is not orphaned.
        void cancelAndForgetUntracked(const RunningTaskInfo & task)
        {
            try
            {
                cancelTask(task.endpoint_uri, task.task_id, context);
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }

            if (waitForTaskTerminal(task))
                tryForgetTask(task);
            else
                LOG_WARNING(logger, "Task {} on {} did not reach a terminal state after a failed start; "
                    "leaving it for the worker to reclaim", task.task_id, task.endpoint_uri);
        }

    private:
        /// Record a task's failed status under the worker's error code, so the client sees it and the
        /// record can rank it. A status other than `Failed` or `Failing` carries no code and gets the
        /// generic remote error code, which ranks below a known root cause. A failing task reports its
        /// failure on every poll until it ends, but it is recorded once.
        void recordTaskFailureOnce(const RunningTaskInfo & task, const DistributedQueryTaskStatus & task_status)
        {
            {
                std::lock_guard g(lock);
                if (tasks_with_recorded_failure.contains(task.task_id))
                    return;
            }
            const int code = task_status.error_code != 0 ? task_status.error_code : ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
            recordFailure(std::make_exception_ptr(Exception(code, "Task {} did not finish successfully (status: {}): {}",
                task.task_id, task_status.status, task_status.error_message)));
            /// Mark only after the record, otherwise a concurrent poll could skip the task before its failure is recorded.
            std::lock_guard g(lock);
            tasks_with_recorded_failure.insert(task.task_id);
        }

        /// Log the exception, record it as the query's failure, and request cancellation. The status
        /// check threads call it from their catch blocks, so a failure there surfaces through
        /// `checkCancelled` instead of escaping the thread and terminating the server.
        void recordFailure(std::exception_ptr exception)
        {
            /// A consequence is expected while the query stops; only a root cause is worth an error entry.
            const bool is_consequence = DistributedQueryCancellation::isConsequence(getExceptionErrorCode(exception));
            if (is_consequence)
                LOG_TRACE(logger, "Task ended with a failure that another one caused: {}", getExceptionMessage(exception, /*with_stacktrace=*/ false));
            else
                tryLogException(exception, __PRETTY_FUNCTION__);
            /// The teardown waits a bounded time for each task's outcome; a root cause reported later
            /// is recorded, but the query has been reported already.
            if (!cancellation->recordException(exception) && !is_consequence)
                LOG_WARNING(logger, "The failure arrived after the query reported another one, the client did not see it");
        }

        void checkCancelled()
        {
            if (query_status)
                query_status->checkTimeLimit();

            cancellation->throwIfCancelled();
        }

        /// Status-check threads are not attached to the query, so a plain `LOG_WARNING` would not reach the client.
        void pushInitiatorLogLine(const String & query_id, const String & text)
        {
            static const String source = "DistributedQueryPlanExecutor";
            if (initiator_logs_queue && initiator_logs_queue->isNeeded(Poco::Message::PRIO_WARNING, source))
                initiator_logs_queue->pushMessage(Poco::Message::PRIO_WARNING, source, query_id, text);
        }

        /// Forwards the batch and warns about lines lost to a retried poll (a gap before `begin_offset`) and
        /// about lines dropped on the worker. After `cancel`, polls of one task can overlap, so only rows are forwarded.
        void handleWorkerLogs(const RunningTaskInfo & task, DistributedQueryTaskStatus & task_status)
        {
            if (!initiator_logs_queue || !task_status.logs)
                return;

            auto & logs = *task_status.logs;
            const UInt64 num_rows = logs.rows.rows();

            if (num_rows != 0)
                initiator_logs_queue->pushBlock(std::move(logs.rows));

            UInt64 lost_in_transit = 0;
            UInt64 newly_dropped = 0;
            {
                std::lock_guard g(lock);

                if (cancel_started)
                    return;

                auto & cursor = worker_log_cursors[task.task_id];

                if (logs.begin_offset >= cursor.expected_offset)
                {
                    lost_in_transit = logs.begin_offset - cursor.expected_offset;
                    cursor.expected_offset = logs.begin_offset + num_rows;
                }

                if (logs.dropped_total > cursor.dropped_reported)
                {
                    newly_dropped = logs.dropped_total - cursor.dropped_reported;
                    cursor.dropped_reported = logs.dropped_total;
                }
            }

            if (lost_in_transit != 0)
                pushInitiatorLogLine(task.task_id, fmt::format(
                    "{} worker log line(s) from {} were lost in transit (status poll retry)",
                    lost_in_transit, task.endpoint_uri));

            if (newly_dropped != 0)
                pushInitiatorLogLine(task.task_id, fmt::format(
                    "{} worker log line(s) were dropped on {} because the forwarding buffer was full",
                    newly_dropped, task.endpoint_uri));
        }

        /// Thead function to check one task. If the task is not finished, adds the task back to the queue for checking.
        void checkStatusFunc(const String & stage_name, const RunningTaskInfo & task)
        {
            checkCancelled();

            UInt32 wait_milliseconds = 300;

            auto task_status = getTaskStatus(task.endpoint_uri, task.task_id, wait_milliseconds, context);

            handleWorkerLogs(task, task_status);

            auto progress_callback = context->getProgressCallback();
            if (progress_callback)
                progress_callback(task_status.progress);

            const bool finished = task_status.status == "Finished";
            if (!finished && task_status.status != "Running")
                recordTaskFailureOnce(task, task_status);

            if (!isTerminalTaskStatus(task_status.status))
            {
                /// Add the task back to the end of the queue
                addTaskToCheckQueue(stage_name, task.task_id);
                return;
            }

            /// Release worker-side bookkeeping for it (TaskState/progress/future). Best-effort. Only
            /// after recording the failure: a forgotten task answers the teardown's poll with
            /// "Unknown task", which carries none.
            tryForgetTask(task);

            if (finished)
                setTaskFinished(stage_name, task.task_id);
        }

        void tryForgetTask(const RunningTaskInfo & task) noexcept
        {
            try
            {
                forgetTask(task.endpoint_uri, task.task_id, context);
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("forgetTask {} on {}", task.task_id, task.endpoint_uri));
            }
        }

        /// The task has ended on the worker. A `Failing` task has not: it still frees its resources.
        static bool isTerminalTaskStatus(const String & status)
        {
            return status != "Running" && status != "Failing";
        }

        /// Polls the worker until the task reaches a terminal state or a bounded time budget elapses.
        /// Returns the terminal status when the task is known to be terminal (or already gone from the
        /// worker), nothing on timeout or a status-request error.
        std::optional<DistributedQueryTaskStatus> waitForTaskTerminal(const RunningTaskInfo & task) noexcept
        {
            constexpr UInt32 poll_wait_ms = 300;
            constexpr size_t max_polls = 10;
            for (size_t poll = 0; poll < max_polls; ++poll)
            {
                try
                {
                    auto task_status = getTaskStatus(task.endpoint_uri, task.task_id, poll_wait_ms, context, /*for_cleanup*/ true);

                    /// A task cancelled early (e.g. LIMIT satisfied) still delivers its logs
                    /// through the cleanup polls.
                    handleWorkerLogs(task, task_status);

                    if (isTerminalTaskStatus(task_status.status))
                        return task_status;
                    /// Freeing the resources of a failing task can take longer than this wait.
                    if (task_status.status == "Failing")
                        recordTaskFailureOnce(task, task_status);
                }
                catch (const Poco::TimeoutException &)
                {
                    /// A cleanup poll has a short receive timeout, so a slow worker is expected to exceed it.
                    tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("waitForTaskTerminal {} on {}", task.task_id, task.endpoint_uri), LogsLevel::warning);
                    return std::nullopt;
                }
                catch (...)
                {
                    tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("waitForTaskTerminal {} on {}", task.task_id, task.endpoint_uri));
                    return std::nullopt;
                }
            }
            return std::nullopt;
        }

        void addTaskToCheckQueue(const String & stage_name, const String & task_name)
        {
            std::lock_guard g(lock);
            StageInfoPtr stage;
            stage = all_stages[stage_name];
            stage->tasks_to_check.push_back(task_name);

            /// If this stage didn't have any tasks to check before we added this task then the stage is not it the queue for checking,
            /// so we add it to the queue.
            if (stage->tasks_to_check.size() == 1)
                stages_to_check.push_back(stage);
        }

        void setTaskFinished(const String & stage_name, const String & task_name)
        {
            std::lock_guard g(lock);
            auto & stage = all_stages[stage_name];
            stage->finished_tasks++;
            /// Overwritten while tasks are still being started (the counts can match in between), but
            /// not by a status-poll race once the stage was signaled done.
            if (stage->finished_tasks == stage->started_tasks && !stage->promise_signaled)
                stage->finish_time = std::chrono::system_clock::now();

            /// Signal completion at most once: a status-poll race can make the counts match again
            /// after the stage finished, and setting the promise twice throws.
            if (stage->finished_tasks == stage->started_tasks && stage_results.contains(stage_name) && !stage->promise_signaled)
            {
                stage->promise_signaled = true;
                stage->promise.set_value();
                /// `waitForStage` waits on this promise, so tell the waiter its answer changed.
                notifyStageWakeup(stage_wakeup);
            }

            stage_tasks[stage_name].erase(task_name); // TODO: really need to erase?
        }

        /// Picks the next task from the queue.
        /// The queue contains stages and within each stage there is a queue of unfinished tasks.
        /// This allows to pick tasks from all stages and thus track progress of all stages in parallel.
        std::optional<std::pair<String, String>> getNextTaskToCheck() TSA_REQUIRES(lock)
        {
            if (stages_to_check.empty())
                return {};

            auto stage = stages_to_check.front();
            stages_to_check.pop_front();

            if (stage->tasks_to_check.empty())    /// TODO: should not happen, but let's be safe
                return {};

            auto task = stage->tasks_to_check.front();
            stage->tasks_to_check.pop_front();

            /// If there are more tasks to check in the stage then put the stage back to the end of the queue
            if (!stage->tasks_to_check.empty())
                stages_to_check.push_back(stage);

            return std::make_pair(stage->name, task);
        }

        void enqueueGetStatus()
        {
            std::lock_guard g(lock);

            if (in_flight_request_count >= max_in_flight_requests)
                return;

            /// Choose next task to check
            auto task = getNextTaskToCheck();
            if (!task)
                return;

            /// Look up task metadata; skip if absent (task was cancelled/removed).
            auto stage_it = stage_tasks.find(task->first);
            if (stage_it == stage_tasks.end())
                return;
            auto task_it = stage_it->second.find(task->second);
            if (task_it == stage_it->second.end())
                return;
            auto task_info = task_it->second;

            thread_pool.scheduleOrThrow([this, task, task_info]()
                {
                    try
                    {
                        checkStatusFunc(task->first, task_info);
                    }
                    catch (...)
                    {
                        /// recordFailure logs and stores the exception. Ok.
                        recordFailure(std::current_exception());
                    }
                    /// Decrement the in-flight counter before scheduling the next check so
                    /// the next `enqueueGetStatus` is not gated by an already-finished slot.
                    /// Otherwise, when the counter sits at the limit, every re-enqueue
                    /// inside `checkStatusFunc` sees a full pipeline, all in-flight checks
                    /// then decrement to zero, and no further check is ever scheduled.
                    --in_flight_request_count;
                    /// The re-enqueue must not escape the worker lambda: scheduleOrThrow can throw
                    /// (CANNOT_SCHEDULE_TASK on shutdown, MEMORY_LIMIT_EXCEEDED), and an escaping
                    /// exception is rethrown by thread_pool.wait() in ~TaskTracker.
                    try
                    {
                        fiu_do_on(FailPoints::distributed_plan_status_check_reenqueue_fault,
                        {
                            throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Injected re-enqueue fault");
                        });
                        enqueueGetStatus();
                    }
                    catch (...)
                    {
                        /// recordFailure logs and stores the exception. Ok.
                        recordFailure(std::current_exception());
                    }
                });
            ++in_flight_request_count;
        }

        struct StageInfo
        {
            const String name;
            /// Queue of the tasks from this stage that are not finished and are not being checked at the moment
            DequeWithMemoryTracking<String> tasks_to_check;
            Int64 started_tasks = 0;
            Int64 finished_tasks = 0;
            std::promise<void> promise;
            bool promise_signaled = false;
            /// When the counts last matched in `setTaskFinished`: the end of the last task once the stage is done,
            /// to the precision of the status polling.
            std::optional<std::chrono::system_clock::time_point> finish_time;
        };

        using StageInfoPtr = std::shared_ptr<StageInfo>;

        ContextPtr context;
        QueryStatusPtr query_status;

        const Int64 max_in_flight_requests;

        std::mutex lock;
        UnorderedMapWithMemoryTracking<String, StageInfoPtr> all_stages TSA_GUARDED_BY(lock);
        UnorderedMapWithMemoryTracking<String, MapWithMemoryTracking<String, RunningTaskInfo>> stage_tasks TSA_GUARDED_BY(lock);
        /// Per task: where the next batch should start and how many worker drops were already reported.
        /// Kept after the task ends, so a late poll reads as "nothing new".
        struct WorkerLogCursor
        {
            UInt64 expected_offset = 0;
            UInt64 dropped_reported = 0;
        };
        UnorderedMapWithMemoryTracking<String, WorkerLogCursor> worker_log_cursors TSA_GUARDED_BY(lock);
        /// Set by `cancel`: status polls of one task may overlap from then on, see `handleWorkerLogs`.
        bool cancel_started TSA_GUARDED_BY(lock) = false;
        /// Tasks whose failure is recorded, see `recordTaskFailureOnce`.
        UnorderedSetWithMemoryTracking<String> tasks_with_recorded_failure TSA_GUARDED_BY(lock);
        std::atomic<Int64> in_flight_request_count = 0;
        /// Queue of stages that have unfinished tasks to be checked
        DequeWithMemoryTracking<StageInfoPtr> stages_to_check TSA_GUARDED_BY(lock);
        UnorderedMapWithMemoryTracking<String, std::shared_future<void>> stage_results TSA_GUARDED_BY(lock);
        DistributedQueryCancellationPtr cancellation;
        StageWakeupPtr stage_wakeup;
        ThreadPool thread_pool;
        LoggerPtr logger;

        /// Initiator logs queue captured at construction so it is tied to the main query's thread
        InternalTextLogsQueuePtr initiator_logs_queue = CurrentThread::getInternalTextLogsQueue();
    };

    RunningTaskInfo buildTaskInfo(const DistributedQueryTaskDescription & task_description) const
    {
        const auto & worker = task_to_host_map->getTaskHosts().at(task_description.task.task_id);
        String stateless_worker_endpoint_uri;
        {
            String default_endpoint = context->getConfigRef().getString("stateless_worker_server.endpoint", "localhost");
            auto endpoint = context->getConfigRef().getString("stateless_worker_client.endpoint", "stateless_worker/" + default_endpoint);
            Poco::URI stateless_worker_uri;
            /// Match the interserver scheme so a server with interserver_https_port is not sent plaintext.
            stateless_worker_uri.setScheme(context->getInterserverScheme());
            stateless_worker_uri.setHost(worker.host);
            stateless_worker_uri.setPort(worker.stateless_worker_port);
            stateless_worker_uri.addQueryParameter("endpoint", endpoint);
            stateless_worker_endpoint_uri = stateless_worker_uri.toString();
        }

        String unique_task_id = toString(unique_query_id) + "::" + task_description.task.task_id;
        return {stateless_worker_endpoint_uri, unique_task_id};
    }

    void startStage(const String & stage_name, const DistributedQueryStage & stage) override
    {
        DistributedQueryTaskDescription task_description;
        task_description.initial_query_id = logicalQueryId(context->getClientInfo());
        task_description.serialized_query_plan = serializeQueryPlan(stage.query_plan_fragment, context);
        task_description.exchanges = distributed_query_plan.exchange_descriptions; /// TODO: add only exchanges for this stage
        task_description.settings_changes = getTaskSettingsChanges(context);

        /// Ask for worker logs only when the initiator has a queue to receive them (e.g. not over
        /// HTTP without a framing format); the worker attaches its log collector accordingly.
        TaskCollectors collectors;
        collectors.logs = running_tasks.receivesWorkerLogs();

        const String unique_temp_file_path = toString(unique_query_id);

        for (const auto & task : stage.tasks)
        {
            /// Reproduce the ordering a failing worker task creates: a task fails and records its
            /// exception while this loop is still dispatching the rest of the stage, so the next
            /// `checkCancelled` observes the cancellation. It must report the recorded failure.
            fiu_do_on(FailPoints::distributed_plan_record_failure_while_starting_tasks,
            {
                try
                {
                    throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Injected task failure while starting tasks");
                }
                catch (...)
                {
                    /// `recordCurrentException` stores it as the query's first failure. Ok.
                    cancellation->recordCurrentException();
                }
            });

            checkCancelled();

            task_description.task = task;

            /// Add exchange destinations for output streams
            task_description.exchange_stream_sources = {};
            for (const auto & input_stream : task.input_exchange_streams)
            {
                String input_stream_name = input_stream.toString();
                task_description.exchange_stream_sources.stream_hosts[input_stream_name] = task_to_host_map->getExchangeStreamSourceHosts().at(input_stream_name);
            }
            /// Send the task before registering it: status polling does not tolerate
            /// UnknownTaskId, so a tracker poll racing the start would abort the query.
            /// On send failure clean up directly in case the worker did accept the start;
            /// cancel/forget tolerate UnknownTaskId.
            auto task_info = buildTaskInfo(task_description);
            LOG_DEBUG(logger, "Sending task {} to {}", task_info.task_id, task_info.endpoint_uri);
            try
            {
                sendTask(task_info.endpoint_uri, task_info.task_id, task_description, unique_temp_file_path, collectors, context);
            }
            catch (...)
            {
                running_tasks.cancelAndForgetUntracked(task_info);
                throw;
            }
            running_tasks.addTask(stage_name, task_info);
            ProfileEvents::increment(ProfileEvents::DistributedPlanRemoteTasks);
        }
    }

    bool waitForStage(const String & stage_name, std::optional<UInt64> timeout_ms) override
    {
        return running_tasks.waitForStage(stage_name, timeout_ms);
    }

    std::optional<std::chrono::system_clock::time_point> getStageFinishTime(const String & stage_name) override
    {
        return running_tasks.getStageFinishTime(stage_name);
    }

    TaskToHostMapPtr task_to_host_map;
    TaskTracker running_tasks;
};


DistributedQueryCancellation::DistributedQueryCancellation()
    : wakeup(std::make_shared<WakeupFd>())
    , cancelled_wakeup(std::make_shared<WakeupFd>())
{
}

DistributedQueryCancellation::FailureRank DistributedQueryCancellation::rankOf(int error_code)
{
    if (error_code == ErrorCodes::QUERY_WAS_CANCELLED || error_code == ErrorCodes::EXCHANGE_PEER_DISCONNECTED)
        return FailureRank::Consequence;
    if (error_code == ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER)
        return FailureRank::Unclassified;
    return FailureRank::RootCause;
}

void DistributedQueryCancellation::cancel()
{
    cancelled_by_pipeline = true;
    cancelled = true;
    notifyStageWakeup(wakeup);
    notifyStageWakeup(cancelled_wakeup);
}

bool DistributedQueryCancellation::recordException(std::exception_ptr exception)
{
    const FailureRank rank = rankOf(getExceptionErrorCode(exception));
    bool driving_source_reports = false;
    {
        /// Publish the failure and the flag in one critical section. Setting the flag outside it
        /// would let a waiter that already read no failure still see the flag and report
        /// `Query was cancelled`.
        std::lock_guard lock(mutex);
        const bool worth_recording = rank == FailureRank::RootCause || !cancelled_by_pipeline;
        if (worth_recording && (!failure || rank > failure_rank))
        {
            failure = exception;
            failure_rank = rank;
        }
        cancelled = true;
        driving_source_reports = !execution_finished;
    }
    notifyStageWakeup(wakeup);
    notifyStageWakeup(cancelled_wakeup);
    return driving_source_reports;
}

void DistributedQueryCancellation::markExecutionFinished()
{
    std::lock_guard lock(mutex);
    execution_finished = true;
}

bool DistributedQueryCancellation::isExecutionFinished() const
{
    std::lock_guard lock(mutex);
    return execution_finished;
}

std::exception_ptr DistributedQueryCancellation::getFailure() const
{
    std::lock_guard lock(mutex);
    return failure;
}

void DistributedQueryCancellation::rethrowIfFailedLocked() const
{
    if (failure)
        std::rethrow_exception(failure);
}

void DistributedQueryCancellation::rethrowIfFailed() const
{
    std::lock_guard lock(mutex);
    rethrowIfFailedLocked();
}

void DistributedQueryCancellation::throwIfCancelled() const
{
    /// One critical section for both, so a failure recorded by `recordCurrentException` is always
    /// seen together with the flag it set.
    std::lock_guard lock(mutex);
    rethrowIfFailedLocked();

    if (cancelled)
        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled");
}


void notifyStageWakeup(const StageWakeupPtr & stage_wakeup) noexcept
{
    if (!stage_wakeup)
        return;
    try
    {
        stage_wakeup->notify();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

static std::string_view exchangeKindName(ExchangeDescription::Kind kind)
{
    switch (kind)
    {
        case ExchangeDescription::Kind::Persisted: return "Persisted";
        case ExchangeDescription::Kind::Streaming: return "Streaming";
    }
}

DistributedQueryPlanExecutor::DistributedQueryPlanExecutor(const UUID & unique_query_id_, const DistributedQueryPlan & distributed_query_plan_, ContextPtr context_, DistributedQueryCancellationPtr cancellation_, StageWakeupPtr stage_wakeup_)
    : unique_query_id(unique_query_id_)
    , distributed_query_plan(distributed_query_plan_)
    , context(std::move(context_))
    , query_status(context->getProcessListElement())
    , cancellation(std::move(cancellation_))
    , stage_wakeup(std::move(stage_wakeup_))
    , logger(getLogger("DistributedQueryPlanExecutor"))
    , execution_span("DistributedPlanExecutor::execute")
{
    if (!execution_span.isTraceEnabled())
        return;

    /// The shape of the fragment DAG. The plan's maps are unordered, so the edges are sorted to
    /// make the attribute deterministic; each reads `consumer <- producer via exchange (kind)`.
    size_t tasks_count = 0;
    for (const auto & [_, stage] : distributed_query_plan.stages)
        tasks_count += stage.tasks.size();

    std::vector<String> edges; // STYLE_CHECK_ALLOW_STD_CONTAINERS: a few short strings, sorted and joined right away
    for (const auto & [consumer, dependencies] : distributed_query_plan.stage_depends_on)
    {
        for (const auto & [producer, exchange_id] : dependencies)
        {
            const auto exchange = distributed_query_plan.exchange_descriptions.find(exchange_id);
            const std::string_view kind = exchange == distributed_query_plan.exchange_descriptions.end() ? "unknown" : exchangeKindName(exchange->second.kind);
            edges.push_back(fmt::format("{} <- {} via {} ({})", consumer, producer, exchange_id, kind));
        }
    }
    std::sort(edges.begin(), edges.end());

    execution_span.addAttribute("clickhouse.distributed.query_id", toString(unique_query_id));
    execution_span.addAttribute("clickhouse.initial_query_id", context->getClientInfo().initial_query_id);
    execution_span.addAttribute("clickhouse.distributed.stages", distributed_query_plan.stages.size());
    execution_span.addAttribute("clickhouse.distributed.tasks", tasks_count);
    execution_span.addAttribute("clickhouse.distributed.stage_dependencies", fmt::format("[{}]", fmt::join(edges, "; ")));
    execution_span.addAttribute("clickhouse.distributed.final_result_stream", distributed_query_plan.final_result_stream_name);
}

DistributedQueryPlanExecutor::~DistributedQueryPlanExecutor()
{
    /// A stage span still open here belongs to a stage that did not finish: the query failed or was
    /// cancelled. Not `ERROR`: the failure is recorded on `execution_span`, and the stage being
    /// waited on when it surfaced is not necessarily the one that failed.
    for (auto & [_, stage_span] : stage_spans)
        stage_span->finish();

    /// `execute` finished the span with `OK` when the last stage ended; here the span is still open
    /// only when the execution did not get that far. The first `finish` wins, so an outcome recorded
    /// there is not overwritten. A cancellation by the pipeline (the client stopped reading) is not
    /// a failure of the distributed query: the span is left `UNSET` and says why.
    if (const std::exception_ptr failure = cancellation->getFailure())
    {
        execution_span.finish(OpenTelemetry::SpanStatus::ERROR, getExceptionMessage(failure, /*with_stacktrace=*/ false));
    }
    else if (cancellation->isCancelled())
    {
        execution_span.addAttribute("clickhouse.distributed.cancelled", 1);
        execution_span.finish();
    }
    else
    {
        execution_span.finish();
    }
}

String DistributedQueryPlanExecutor::dependsOnAttribute(const String & stage_name) const
{
    const auto it = distributed_query_plan.stage_depends_on.find(stage_name);
    if (it == distributed_query_plan.stage_depends_on.end())
        return {};

    std::vector<String> producers; // STYLE_CHECK_ALLOW_STD_CONTAINERS: a few short strings, sorted and joined right away
    for (const auto & [producer, _] : it->second)
        producers.push_back(producer);
    std::sort(producers.begin(), producers.end());
    return fmt::format("[{}]", fmt::join(producers, ", "));
}

UInt64 DistributedQueryPlanExecutor::startStageSpan(const String & stage_name, const DistributedQueryStage & stage)
{
    if (!execution_span.isTraceEnabled())
        return 0;

    /// Opened while `execution_span` is the parent on this thread (see `start`).
    auto span = std::make_unique<OpenTelemetry::ManualSpan>("DistributedPlanStage::execute");
    if (!span->isTraceEnabled())
        return 0;

    /// The kinds of the exchanges the stage writes to, distinct and sorted; normally one.
    std::set<std::string_view> kinds; // STYLE_CHECK_ALLOW_STD_CONTAINERS: at most two entries
    for (const auto & task : stage.tasks)
    {
        for (const auto & output_stream : task.output_exchange_streams)
        {
            const auto exchange = distributed_query_plan.exchange_descriptions.find(output_stream.exchange_id);
            if (exchange != distributed_query_plan.exchange_descriptions.end())
                kinds.insert(exchangeKindName(exchange->second.kind));
        }
    }

    span->addAttribute("clickhouse.distributed.stage", stage_name);
    span->addAttribute("clickhouse.distributed.depends_on", dependsOnAttribute(stage_name));
    span->addAttribute("clickhouse.distributed.tasks", stage.tasks.size());
    span->addAttribute("clickhouse.distributed.filter_only", stage.filter_only ? 1 : 0);
    span->addAttribute("clickhouse.exchange.kind", fmt::format("{}", fmt::join(kinds, ", ")));
    span->addAttribute("clickhouse.initial_query_id", context->getClientInfo().initial_query_id);

    const UInt64 span_id = span->getSpanId();
    stage_spans[stage_name] = std::move(span);
    return span_id;
}

void DistributedQueryPlanExecutor::finishStageSpan(const String & stage_name)
{
    const auto it = stage_spans.find(stage_name);
    if (it == stage_spans.end())
        return;

    /// A stage with no tasks has no end of its own: it ended when it was seen done.
    const auto finish_time = getStageFinishTime(stage_name).value_or(std::chrono::system_clock::now());
    it->second->finish(OpenTelemetry::SpanStatus::OK, finish_time);
}

void DistributedQueryPlanExecutor::checkCancelled() const
{
    if (query_status)
        query_status->checkTimeLimit();

    /// A task failure cancels the query, so report that failure rather than the cancellation it
    /// caused; otherwise the real error would stay in the log and the client would see only
    /// `Query was cancelled`.
    cancellation->throwIfCancelled();
}

void DistributedQueryPlanExecutor::startStageWithDependencies(const String & stage_name, UnorderedSetWithMemoryTracking<String> & executed_stages)
{
    if (executed_stages.contains(stage_name))
        return;

    /// A streaming producer runs concurrently with its consumer and blocks until the consumer
    /// connects, so start streaming producers only after this stage (their consumer); starting them
    /// first can fill the worker pool with producers waiting for consumers that have not run yet.
    /// A persisted producer runs to completion before the consumer reads its output, so start and
    /// wait for persisted producers up front.
    Strings streaming_dependencies;
    if (distributed_query_plan.stage_depends_on.contains(stage_name))
    {
        Strings dependencies_to_wait;

        for (const auto & [dependency, exchange_id] : distributed_query_plan.stage_depends_on.at(stage_name))
        {
            if (distributed_query_plan.exchange_descriptions.at(exchange_id).kind == ExchangeDescription::Kind::Persisted)
            {
                startStageWithDependencies(dependency, executed_stages);
                dependencies_to_wait.push_back(dependency);
            }
            else
            {
                streaming_dependencies.push_back(dependency);
            }
        }

        /// Wait in bounded steps so cancellation interrupts the wait. The caller holds the
        /// source's executor mutex, so blocking here unboundedly would also block onCancel.
        for (const auto & dependency : dependencies_to_wait)
        {
            while (!waitForStage(dependency, /*timeout_ms=*/ 100))
                checkCancelled();
            finishStageSpan(dependency);
        }
    }

    const auto & stage = distributed_query_plan.stages.at(stage_name);
    LOG_DEBUG(logger,
        "\n====================== Executing stage '{}' =========================\n"
        "PLAN:\n{}\nTASKS: {}\n"
        "==========================================================================",
        stage_name, dumpQueryPlan(stage.query_plan_fragment), stage.tasks.size());
    {
        /// Only the tasks of this stage go under its span: the recursion below for its streaming
        /// producers is outside the guard, so their stage spans stay siblings under `execution_span`.
        OpenTelemetry::ParentSpanGuard stage_span_guard(startStageSpan(stage_name, stage));
        startStage(stage_name, stage);
    }
    executed_stages.insert(stage_name);

    /// The consumer is running now and can accept connections, so start its streaming producers.
    for (const auto & dependency : streaming_dependencies)
        startStageWithDependencies(dependency, executed_stages);
}

void DistributedQueryPlanExecutor::start()
{
    LOG_DEBUG(logger, "Starting distributed query, unique id: {}", toString(unique_query_id));

    /// Everything started from here, the stage spans and, under them, the task requests and the
    /// contexts the local task threads inherit, hangs under the execution span rather than under
    /// the pipeline thread's span.
    OpenTelemetry::ParentSpanGuard parent_span_guard(execution_span.getSpanId());

    /// Start from the root stages (those no other stage depends on) so the recursion can start each
    /// consumer before its streaming producers. Entering at an arbitrary stage could start a producer
    /// before its consumer is running.
    {
        UnorderedSetWithMemoryTracking<String> depended_on_stages;
        for (const auto & [_, dependencies] : distributed_query_plan.stage_depends_on)
            for (const auto & [dependency, exchange_id] : dependencies)
                depended_on_stages.insert(dependency);

        UnorderedSetWithMemoryTracking<String> executed_stages;
        for (const auto & [stage_name, _] : distributed_query_plan.stages)
            if (!depended_on_stages.contains(stage_name))
                startStageWithDependencies(stage_name, executed_stages);

        /// Start anything not reachable from a root (a disconnected stage should not occur, but if it
        /// does it must still run).
        for (const auto & [stage_name, _] : distributed_query_plan.stages)
            startStageWithDependencies(stage_name, executed_stages);
    }

    /// Wait for all data stages to finish. Whether the filter-only stages are waited for depends on
    /// the executor, see `DistributedQueryStage::filter_only`.
    for (const auto & [stage_name, stage] : distributed_query_plan.stages)
        if (!stage.filter_only || waitsForFilterOnlyStages())
            running_stages.push_back(stage_name);
}

bool DistributedQueryPlanExecutor::execute(UInt64 poll_timeout_ms)
{
    /// Multiple stages could have finished already: drain them until the first unfinished one.
    /// Only the first wait may block; the rest are non-blocking checks.
    while (!running_stages.empty())
    {
        auto & stage_name = running_stages.front();
        if (!waitForStage(stage_name, poll_timeout_ms))
            return false;

        LOG_DEBUG(logger, "Stage '{}' finished", stage_name);
        finishStageSpan(stage_name);
        running_stages.pop_front();
        poll_timeout_ms = 0;
    }

    /// The stages nobody waits for (filter-only stages, see `waitsForFilterOnlyStages`): close the
    /// spans of those that already ended. The others are closed `UNSET` by the destructor.
    for (const auto & [stage_name, stage_span] : stage_spans)
        if (stage_span->isTraceEnabled())
            if (const auto finish_time = getStageFinishTime(stage_name))
                stage_span->finish(OpenTelemetry::SpanStatus::OK, *finish_time);

    /// Every stage ended without a failure (`waitForStage` throws on one): the distributed
    /// execution is complete, whatever happens to the result afterwards.
    execution_span.finish(OpenTelemetry::SpanStatus::OK);
    return true;
}

std::unique_ptr<DistributedQueryPlanExecutor> createDistributedQueryExecutor(
    const UUID & unique_query_id,
    const DistributedQueryPlan & distributed_query_plan,
    TaskToHostMapPtr task_to_host_map,
    ContextPtr context,
    DistributedQueryCancellationPtr cancellation,
    StageWakeupPtr stage_wakeup)
{
    /// A null map means the plan was built for in-process execution, so it carries no worker hosts.
    /// Deriving the branch from the map instead of re-reading `distributed_plan_execute_locally` keeps
    /// the executor kind and the map consistent by construction.
    std::unique_ptr<DistributedQueryPlanExecutor> executor;
    if (!task_to_host_map)
    {
        ProfileEvents::increment(ProfileEvents::DistributedPlanLocalExecution);
        executor = std::make_unique<DistributedQueryPlanExecutorLocal>(unique_query_id, distributed_query_plan, context, cancellation, stage_wakeup);
    }
    else
        executor = std::make_unique<DistributedQueryPlanExecutorRemote>(unique_query_id, distributed_query_plan, task_to_host_map, context, cancellation, stage_wakeup);

    return executor;
}

void cancelDistributedQueryInMemoryExchanges(const UUID & unique_query_id, std::exception_ptr failure)
{
    /// Must not fail on the memory limit: it unblocks the task threads that are joined next.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
    InMemoryExchanges::instance()->cancelQuery(toString(unique_query_id), failure);
}

}
