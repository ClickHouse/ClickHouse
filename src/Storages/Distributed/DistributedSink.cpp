#include <base/pathToString.h>
#include <Client/Connection.h>
#include <Client/ConnectionPoolWithFailover.h>
#include <Storages/Distributed/DistributedSink.h>
#include <Storages/Distributed/DistributedAsyncInsertDirectoryQueue.h>
#include <Storages/Distributed/DistributedSettings.h>
#include <Storages/Distributed/Defines.h>
#include <Storages/StorageDistributed.h>
#include <Disks/StoragePolicy.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>

#include <IO/WriteBufferFromFile.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionFactory.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ConnectionTimeouts.h>
#include <Formats/NativeWriter.h>
#include <Processors/Sinks/RemoteSink.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/InsertDependenciesBuilder.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Context.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/OpenTelemetrySpanLog.h>
#include <Interpreters/ProcessList.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <Common/setThreadName.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/createHardLink.h>
#include <Common/logger_useful.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/maskSensitiveQueryParameters.h>
#include <Common/scope_guard_safe.h>
#include <Core/Settings.h>
#include <Core/ProtocolDefines.h>

#include <base/range.h>

#include <filesystem>
#include <functional>


namespace CurrentMetrics
{
    extern const Metric DistributedSend;
    extern const Metric DistributedInsertThreads;
    extern const Metric DistributedInsertThreadsActive;
    extern const Metric DistributedInsertThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event DistributedSyncInsertionTimeoutExceeded;
    extern const Event DistributedShardsSkipped;
}

namespace fs = std::filesystem;

namespace DB
{
namespace Setting
{
    extern const SettingsMilliseconds distributed_background_insert_sleep_time_ms;
    extern const SettingsBool distributed_insert_skip_read_only_replicas;
    extern const SettingsBool insert_allow_materialized_columns;
    extern const SettingsBool insert_distributed_one_random_shard;
    extern const SettingsUInt64Auto insert_quorum;
    extern const SettingsBool insert_quorum_parallel;
    extern const SettingsUInt64 insert_shard_id;
    extern const SettingsNonZeroUInt64 max_distributed_connections;
    extern const SettingsUInt64 max_distributed_depth;
    extern const SettingsUInt64 max_network_bandwidth;
    extern const SettingsUInt64 max_network_bytes;
    extern const SettingsString network_compression_method;
    extern const SettingsInt64 network_zstd_compression_level;
    extern const SettingsBool prefer_localhost_replica;
    extern const SettingsBool skip_unavailable_shards;
    extern const SettingsSkipUnavailableShardsMode skip_unavailable_shards_mode;
}

namespace DistributedSetting
{
    extern const DistributedSettingsBool fsync_after_insert;
    extern const DistributedSettingsBool fsync_directories;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int TIMEOUT_EXCEEDED;
    extern const int TOO_LARGE_DISTRIBUTED_DEPTH;
    extern const int ABORTED;
    extern const int UNKNOWN_TABLE;
    extern const int UNKNOWN_DATABASE;
}

namespace FailPoints
{
    extern const char distributed_sink_pause_before_push[];
}

namespace
{

/// Decides whether an exception from a shard should be silently ignored on INSERT
/// according to `skip_unavailable_shards` and `skip_unavailable_shards_mode`.
/// This is checked while establishing the connection and sending the query to the shard,
/// i.e. before any data has been pushed, so `unavailable_or_exception_before_processing` applies here.
bool shouldSkipShardOnInsert(const Settings & settings, int exception_code)
{
    if (!settings[Setting::skip_unavailable_shards])
        return false;

    /// `LOGICAL_ERROR` denotes a local invariant violation (an impossible job layout, a missing
    /// connection pool, an empty connection) rather than an error reported by the shard. Never
    /// silence it as a shard skip, even in the catch-all `unavailable_or_exception_before_processing`
    /// mode, otherwise genuine programming/configuration errors would be hidden and rows silently dropped.
    if (exception_code == ErrorCodes::LOGICAL_ERROR)
        return false;

    const SkipUnavailableShardsMode mode = settings[Setting::skip_unavailable_shards_mode];
    switch (mode)
    {
        case SkipUnavailableShardsMode::UNAVAILABLE:
            return false;
        case SkipUnavailableShardsMode::UNAVAILABLE_OR_TABLE_MISSING:
            return exception_code == ErrorCodes::UNKNOWN_TABLE || exception_code == ErrorCodes::UNKNOWN_DATABASE;
        case SkipUnavailableShardsMode::UNAVAILABLE_OR_EXCEPTION_BEFORE_PROCESSING:
            return true;
    }
}

bool isSequentialQuorumInsert(const Settings & settings)
{
    return !settings[Setting::insert_quorum_parallel]
        && (settings[Setting::insert_quorum].is_auto || settings[Setting::insert_quorum].valueOr(0) >= 2);
}

}

static Block adoptBlock(const Block & header, const Block & block, LoggerPtr log, const ContextPtr & context)
{
    if (blocksHaveEqualStructure(header, block))
        return block;

    LOG_WARNING(log,
        "Structure does not match (remote: {}, local: {}), implicit conversion will be done.",
        header.dumpStructure(), block.dumpStructure());

    auto converting_dag = ActionsDAG::makeConvertingActions(
        block.cloneEmpty().getColumnsWithTypeAndName(),
        header.getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Name,
        context);

    auto converting_actions = std::make_shared<ExpressionActions>(std::move(converting_dag));
    Block converted = block;
    converting_actions->execute(converted);

    return converted;
}


static void writeBlockConvert(
    PushingPipelineExecutor & executor,
    const Block & block,
    size_t repeats,
    LoggerPtr log,
    const ContextPtr & context,
    const std::function<void()> & check_before_push = {})
{
    Block adopted_block = adoptBlock(executor.getHeader(), block, log, context);
    for (size_t i = 0; i < repeats; ++i)
    {
        if (check_before_push)
            check_before_push();
        executor.push(adopted_block);
    }
}


static ASTPtr createInsertToRemoteTableQuery(const std::string & database, const std::string & table, const Names & column_names)
{
    auto query = make_intrusive<ASTInsertQuery>();
    query->table_id = StorageID(database, table);
    auto columns = make_intrusive<ASTExpressionList>();
    query->columns = columns;
    query->children.push_back(columns);
    for (const auto & column_name : column_names)
        columns->children.push_back(make_intrusive<ASTIdentifier>(column_name));
    return query;
}


DistributedSink::DistributedSink(
    ContextPtr context_,
    StorageDistributed & storage_,
    const StorageMetadataPtr & metadata_snapshot_,
    const ClusterPtr & cluster_,
    bool insert_sync_,
    UInt64 insert_timeout_,
    const Names & columns_to_send_)
    : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
    , context(Context::createCopy(context_))
    , storage(storage_)
    , metadata_snapshot(metadata_snapshot_)
    , query_ast(createInsertToRemoteTableQuery(storage.remote_storage.database_name, storage.remote_storage.table_name, columns_to_send_))
    , query_string(query_ast->formatWithSecretsOneLine())
    , cluster(cluster_)
    , insert_sync(insert_sync_)
    , allow_materialized(context->getSettingsRef()[Setting::insert_allow_materialized_columns])
    , insert_timeout(insert_timeout_)
    , columns_to_send(columns_to_send_.begin(), columns_to_send_.end())
    , log(getLogger("DistributedSink"))
{
    /// A `Distributed` write starts a separate forwarded `INSERT`. Remote shards do not receive
    /// `insert_source`, so clear it for local shards as well to keep attribution independent of locality.
    context->setInsertSource(std::nullopt);

    const auto & settings = context->getSettingsRef();
    if (settings[Setting::max_distributed_depth] && context->getClientInfo().distributed_depth >= settings[Setting::max_distributed_depth])
        throw Exception(ErrorCodes::TOO_LARGE_DISTRIBUTED_DEPTH, "Maximum distributed depth exceeded");
    context->increaseDistributedDepth();
    random_shard_insert = settings[Setting::insert_distributed_one_random_shard] && !storage.has_sharding_key;
}


void DistributedSink::consume(Chunk & chunk)
{
    if (is_first_chunk)
    {
        /// A write to a local shard runs this sink in a nested pipeline that a `KILL` of the query does not cancel.
        auto query_status = context->getProcessListElementSafe();

        /// A Buffer flush builds this context from the shared Buffer context, which has no process list element.
        /// The flush runs on the thread of the INSERT that triggered it, so that thread's query context still sees the `KILL`.
        /// Background flushes have no query context and keep waiting.
        if (!query_status)
            if (auto query_context = CurrentThread::tryGetQueryContext())
                query_status = query_context->getProcessListElementSafe();

        storage.delayInsertOrThrowIfNeeded([&] { return isCancelled() || (query_status && query_status->isKilled()); });
        is_first_chunk = false;
    }

    auto ordinary_block = getHeader().cloneWithColumns(chunk.getColumns());

    if (insert_sync)
        writeSync(ordinary_block);
    else
        writeAsync(ordinary_block);
}


Block DistributedSink::removeSuperfluousColumns(Block block) const
{
    for (size_t i = block.columns(); i;)
    {
        --i;
        if (!columns_to_send.contains(block.getByPosition(i).name))
            block.erase(i);
    }
    return block;
}


void DistributedSink::writeAsync(const Block & block)
{
    if (random_shard_insert)
    {
        writeAsyncImpl(block, storage.getRandomShardIndex(cluster->getShardsInfo()));
        ++inserted_blocks;
    }
    else
    {
        if (storage.getShardingKeyExpr() && (cluster->getShardsInfo().size() > 1))
        {
            writeSplitAsync(block);
            return;
        }

        writeAsyncImpl(block);
        ++inserted_blocks;
    }
}


std::string DistributedSink::getCurrentStateDescription()
{
    WriteBufferFromOwnString buffer;
    const auto & addresses = cluster->getShardsAddresses();

    buffer << "Insertion status:\n";
    for (auto & shard_jobs : per_shard_jobs)
        for (JobReplica & job : shard_jobs.replicas_jobs)
        {
            buffer << "Wrote " << job.blocks_written << " blocks and " << job.rows_written << " rows"
                   << " on shard " << job.shard_index << " replica " << job.replica_index
                   << ", " << addresses[job.shard_index][job.replica_index].readableString();

            /// Performance statistics
            if (job.blocks_started > 0)
            {
                buffer << " (average " << job.elapsed_time_ms / job.blocks_started << " ms per block";
                if (job.blocks_started > 1)
                    buffer << ", the slowest block " << job.max_elapsed_time_for_block_ms << " ms";
                buffer << ")";
            }

            buffer << "\n";
        }

    return buffer.str();
}


DistributedSink::JobReplica::JobReplica(size_t shard_index_, size_t replica_index_, bool is_local_job_, const Block & sample_block)
    : shard_index(shard_index_), replica_index(replica_index_), is_local_job(is_local_job_), current_shard_block(sample_block.cloneEmpty()) {}


void DistributedSink::initWritingJobs(const Block & first_block, size_t start, size_t end)
{
    const Settings & settings = context->getSettingsRef();
    const auto & addresses_with_failovers = cluster->getShardsAddresses();
    const auto & shards_info = cluster->getShardsInfo();
    size_t num_shards = end - start;

    remote_jobs_count = 0;
    local_jobs_count = 0;
    per_shard_jobs.resize(shards_info.size());

    for (size_t shard_index : collections::range(start, end))
    {
        const auto & shard_info = shards_info[shard_index];
        auto & shard_jobs = per_shard_jobs[shard_index];

        /// If hasInternalReplication, than prefer local replica (if !prefer_localhost_replica)
        if (!shard_info.hasInternalReplication() || !shard_info.isLocal() || !settings[Setting::prefer_localhost_replica])
        {
            const auto & replicas = addresses_with_failovers[shard_index];

            for (size_t replica_index : collections::range(0, replicas.size()))
            {
                if (!replicas[replica_index].is_local || !settings[Setting::prefer_localhost_replica])
                {
                    shard_jobs.replicas_jobs.emplace_back(shard_index, replica_index, false, first_block);
                    ++remote_jobs_count;

                    if (shard_info.hasInternalReplication())
                        break;
                }
            }
        }

        if (shard_info.isLocal() && settings[Setting::prefer_localhost_replica])
        {
            shard_jobs.replicas_jobs.emplace_back(shard_index, 0, true, first_block);
            ++local_jobs_count;
        }

        if (num_shards > 1)
            shard_jobs.shard_current_block_permutation.reserve(first_block.rows());
    }
}


void DistributedSink::waitForPool()
{
    CPULeaseParkGuard cpu_park;
    pool->wait();
}


void DistributedSink::waitForJobs()
{
    waitForPool();

    /// Neither the elapsed-time verdict below nor the job count says anything useful about an insert
    /// that is being cancelled.
    if (isCancelled())
        return;

    if (insert_timeout)
    {
        if (static_cast<UInt64>(watch.elapsedSeconds()) > insert_timeout)
        {
            ProfileEvents::increment(ProfileEvents::DistributedSyncInsertionTimeoutExceeded);
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Synchronous distributed insert timeout exceeded.");
        }
    }

    size_t num_finished_jobs = finished_jobs_count;
    if (random_shard_insert)
    {
        if (finished_jobs_count != 1)
            LOG_WARNING(log, "Expected 1 writing jobs when doing random shard insert, but finished {}", num_finished_jobs);
    }
    else
    {
        size_t jobs_count = remote_jobs_count + local_jobs_count;

        if (num_finished_jobs < jobs_count)
            LOG_WARNING(log, "Expected {} writing jobs, but finished only {}", jobs_count, num_finished_jobs);
    }
}


NamedJob
DistributedSink::runWritingJob(JobReplica & job, const Block & current_block, size_t num_shards)
{
    return attachedJob(ThreadName::DISTRIBUTED_SINK, [this, &job, &current_block, num_shards]()
    {
        /// Avoid Logical error: 'Pipeline for PushingPipelineExecutor was finished before all data was inserted' (whatever it means)
        if (isCancelled())
            throw Exception(ErrorCodes::ABORTED, "Writing job was cancelled");

        /// The executor keeps its CPU slot between the blocks, so park it when the job ends.
        if (job.executor)
            job.executor->unparkCPUSlot();
        SCOPE_EXIT({
            if (job.executor)
                job.executor->parkCPUSlot();
        });

        OpenTelemetry::SpanHolder span(__PRETTY_FUNCTION__);

        ++job.blocks_started;

        SCOPE_EXIT({
            ++finished_jobs_count;

            UInt64 elapsed_time_for_block_ms = watch_current_block.elapsedMilliseconds();
            job.elapsed_time_ms += elapsed_time_for_block_ms;
            job.max_elapsed_time_for_block_ms = std::max(job.max_elapsed_time_for_block_ms, elapsed_time_for_block_ms);
        });

        const auto & shard_info = cluster->getShardsInfo()[job.shard_index];
        auto & shard_job = per_shard_jobs[job.shard_index];
        const auto & addresses = cluster->getShardsAddresses();

        /// Generate current shard block
        if (num_shards > 1)
        {
            auto & shard_permutation = shard_job.shard_current_block_permutation;
            size_t num_shard_rows = shard_permutation.size();

            for (size_t j = 0; j < current_block.columns(); ++j)
            {
                const auto & src_column = current_block.getByPosition(j).column;
                auto & dst_column = job.current_shard_block.getByPosition(j).column;

                /// Zero permutation size has special meaning in IColumn::permute
                if (num_shard_rows)
                    dst_column = src_column->permute(shard_permutation, num_shard_rows);
                else
                    dst_column = src_column->cloneEmpty();
            }
        }

        const Block & shard_block = (num_shards > 1) ? job.current_shard_block : current_block;
        Settings settings = context->getSettingsCopy();
        /// Strip the initiator-only settings (the query-shaping `select` / `filter` / `order` / `sort`
        /// / `limit` / `offset` / `page`, the result-serialisation `format` / `input_format` /
        /// `output_format` / `default_format` / `compression`, and `database`) before sending them to
        /// the shard. They are irrelevant to a remote `INSERT` (the rows are already shaped and sent as
        /// `Native` blocks), and forwarding the new ones breaks rolling upgrades: an older shard
        /// rejects the settings packet with `UNKNOWN_SETTING`. `database` in particular must be left
        /// off so a `Distributed` table created with an empty database argument resolves the remote
        /// table against the shard's own default database.
        ClusterProxy::stripInitiatorOnlySettings(settings);

        size_t rows = shard_block.rows();

        span.addAttribute("clickhouse.shard_num", shard_info.shard_num);
        span.addAttribute("clickhouse.cluster", storage.cluster_name);
        span.addAttribute("clickhouse.distributed", storage.getStorageID().getFullNameNotQuoted());
        span.addAttribute("clickhouse.remote", [this]() { return storage.getRemoteDatabaseName() + "." + storage.getRemoteTableName(); });
        span.addAttribute("clickhouse.rows", rows);
        span.addAttribute("clickhouse.bytes", [&shard_block]() { return toString(shard_block.bytes()); });

        /// Do not initiate INSERT for empty block.
        if (rows == 0)
            return;

        /// The shard reported an ignorable error on a previous block; keep discarding its data.
        if (job.skip)
            return;

        if (!job.is_local_job || !settings[Setting::prefer_localhost_replica])
        {
            if (!job.executor)
            {
                auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(settings);
                try
                {
                    if (shard_info.hasInternalReplication())
                    {
                        /// Skip replica_index in case of internal replication
                        if (shard_job.replicas_jobs.size() != 1)
                            throw Exception(ErrorCodes::LOGICAL_ERROR, "There are several writing job for an automatically replicated shard");

                        /// TODO: it make sense to rewrite skip_unavailable_shards and max_parallel_replicas here
                        /// NOTE: INSERT will also take into account max_replica_delay_for_distributed_queries
                        /// (anyway fallback_to_stale_replicas_for_distributed_queries=true by default)
                        auto results = shard_info.pool->getManyCheckedForInsert(timeouts, settings, PoolMode::GET_ONE, storage.remote_storage.getQualifiedName());
                        auto result = shard_info.pool->getValidTryResult(results, settings[Setting::distributed_insert_skip_read_only_replicas]);
                        job.connection_entry = std::move(result.entry);
                    }
                    else
                    {
                        const auto & replica = addresses.at(job.shard_index).at(job.replica_index);

                        const ConnectionPoolPtr & connection_pool = shard_info.per_replica_pools.at(job.replica_index);
                        if (!connection_pool)
                            throw Exception(ErrorCodes::LOGICAL_ERROR, "Connection pool for replica {} does not exist", replica.readableString());

                        job.connection_entry = connection_pool->get(timeouts, settings);
                        if (job.connection_entry.isNull())
                            throw Exception(ErrorCodes::LOGICAL_ERROR, "Got empty connection for replica{}", replica.readableString());
                    }

                    if (throttler)
                        job.connection_entry->setThrottler(throttler);

                    /// The RemoteSink constructor sends the query to the shard and reads its header,
                    /// so a missing table or any other "before processing" exception surfaces here.
                    job.pipeline = QueryPipeline(std::make_shared<RemoteSink>(
                        *job.connection_entry, timeouts, query_string, settings, context->getClientInfo(),
                        context->getProcessListElementSafe()));
                    job.executor = std::make_unique<PushingPipelineExecutor>(job.pipeline);
                    job.executor->start();
                }
                catch (const Exception & e)
                {
                    if (!shouldSkipShardOnInsert(settings, e.code()))
                        throw;

                    LOG_WARNING(log,
                        "Skipping shard {} on INSERT due to `skip_unavailable_shards_mode` setting: {}",
                        shard_info.shard_num, e.displayText());

                    ProfileEvents::increment(ProfileEvents::DistributedShardsSkipped);
                    job.skip = true;
                    job.executor.reset();
                    job.pipeline = QueryPipeline();
                    job.connection_entry = {};
                    return;
                }
            }

            CurrentMetrics::Increment metric_increment{CurrentMetrics::DistributedSend};

            Block adopted_shard_block = adoptBlock(job.executor->getHeader(), shard_block, log, context);
            FailPointInjection::pauseFailPoint(FailPoints::distributed_sink_pause_before_push);
            throwIfCancelled();
            job.executor->push(adopted_shard_block);
        }
        else // local
        {
            if (!job.executor)
            {
                /// The sinks of the nested INSERT are created only now, possibly after a sibling sink of the
                /// query writing into the same local table has made the pre-write decision of its gate.
                runHiddenPreWriteChecks();

                /// Forward user settings
                job.local_context = Context::createCopy(context);

                /// Copying of the query AST is required to avoid race,
                /// in case of INSERT into multiple local shards.
                ///
                /// Since INSERT into local node uses AST,
                /// and InterpreterInsertQuery::execute() is modifying it,
                /// to resolve tables (in InterpreterInsertQuery::getTable())
                auto copy_query_ast = query_ast->clone();

                InterpreterInsertQuery interp(
                    copy_query_ast,
                    job.local_context,
                    allow_materialized,
                    /* no_squash= */ false,
                    /* no_destination= */ false,
                    /* async_insert_= */ false);
                /// Every local replica job runs its own nested INSERT, and the outer query may also
                /// fan out into several `DistributedSink`s. Share the outer query's gates with the
                /// nested INSERT, so its `Too many parts` check does not count the parts a sibling
                /// job or sink of the same query has already committed on the local target.
                interp.setInsertStartGates(insert_start_gates);
                auto block_io = interp.execute();

                job.pipeline = std::move(block_io.pipeline);
                job.executor = std::make_unique<PushingPipelineExecutor>(job.pipeline);
                job.executor->start();
            }

            writeBlockConvert(*job.executor, shard_block, shard_info.getLocalNodeCount(), log, context, [this] { throwIfCancelled(); });
        }

        job.blocks_written += 1;
        job.rows_written += rows;
    });
}


void DistributedSink::writeSync(const Block & block)
{
    std::lock_guard lock(execution_mutex);
    if (isCancelled())
        return;

    OpenTelemetry::SpanHolder span(__PRETTY_FUNCTION__);

    const Settings & settings = context->getSettingsRef();
    const auto & shards_info = cluster->getShardsInfo();
    Block block_to_send = removeSuperfluousColumns(block);

    size_t start = 0;
    size_t end = shards_info.size();

    if (settings[Setting::insert_shard_id])
    {
        start = settings[Setting::insert_shard_id] - 1;
        end = settings[Setting::insert_shard_id];
    }

    if (!pool)
    {
        /// Deferred initialization. Only for sync insertion.
        initWritingJobs(block_to_send, start, end);

        size_t jobs_count = random_shard_insert ? 1 : (remote_jobs_count + local_jobs_count);
        size_t max_threads = std::min<size_t>(settings[Setting::max_distributed_connections], jobs_count);
        pool.emplace(
            CurrentMetrics::DistributedInsertThreads,
            CurrentMetrics::DistributedInsertThreadsActive,
            CurrentMetrics::DistributedInsertThreadsScheduled,
            max_threads, max_threads, jobs_count);

        if (!throttler && (settings[Setting::max_network_bandwidth] || settings[Setting::max_network_bytes]))
        {
            throttler = std::make_shared<Throttler>(
                settings[Setting::max_network_bandwidth], settings[Setting::max_network_bytes], "Network bandwidth limit for a query exceeded.");
        }

        watch.restart();
    }

    watch_current_block.restart();

    if (random_shard_insert)
    {
        start = storage.getRandomShardIndex(shards_info);
        end = start + 1;
    }

    size_t num_shards = end - start;

    span.addAttribute("clickhouse.start_shard", start);
    span.addAttribute("clickhouse.end_shard", end);
    span.addAttribute("db.statement", query_string);

    if (num_shards > 1)
    {
        auto current_selector = createSelector(block);

        /// Prepare row numbers for needed shards
        for (size_t shard_index : collections::range(start, end))
            per_shard_jobs[shard_index].shard_current_block_permutation.resize(0);

        for (size_t i = 0; i < block.rows(); ++i)
            per_shard_jobs[current_selector[i]].shard_current_block_permutation.push_back(i);
    }

    try
    {
        /// Run remote jobs in parallel for each block. For a non-parallel quorum
        /// insert, local jobs can target the same ReplicatedMergeTree table through
        /// different shards. Complete each of those jobs before starting the next:
        /// a later block can commit from `consume`, before `onFinish` serializes
        /// the final pipeline flushes.
        const bool sequential_local_jobs = localJobsRequireSequentialQuorum();
        finished_jobs_count = 0;
        for (size_t shard_index : collections::range(start, end))
            for (JobReplica & job : per_shard_jobs[shard_index].replicas_jobs)
            {
                if (!job.is_local_job || !sequential_local_jobs)
                    pool->scheduleOrThrowOnError(runWritingJob(job, block_to_send, num_shards));
            }

        if (sequential_local_jobs)
        {
            for (size_t shard_index : collections::range(start, end))
                for (JobReplica & job : per_shard_jobs[shard_index].replicas_jobs)
                {
                    if (job.is_local_job)
                    {
                        pool->scheduleOrThrowOnError(runWritingJob(job, block_to_send, num_shards));
                        /// Park the CPU lease like every other wait for the pool: the local job runs
                        /// a nested pipeline that may need the only CPU slot of the workload.
                        waitForPool();
                    }
                }
        }
    }
    catch (...)
    {
        waitForPool();
        throw;
    }

    try
    {
        waitForJobs();
    }
    catch (Exception & exception)
    {
        exception.addMessage(getCurrentStateDescription());
        span.addAttribute(exception);
        throw;
    }

    inserted_blocks += 1;
    inserted_rows += block.rows();
}


bool DistributedSink::localJobsRequireSequentialQuorum()
{
    if (!local_jobs_require_sequential_quorum)
    {
        /// All local jobs write the same underlying table, so two of them conflict only when a
        /// write into that table may create a quorum part - in the table itself or in a
        /// `ReplicatedMergeTree` reachable through its dependent-view graph, which the nested
        /// `INSERT` of each job expands. A dependent view writes with the context of its
        /// `SQL SECURITY` definer, which may enable the quorum even if this insert does not.
        /// Fail closed when the local target of a quorum insert cannot be resolved.
        /// `remote_storage` is never empty here: a table-function target is rejected by
        /// `StorageDistributed::write` before a sink is created.
        /// Without local jobs nothing is written through the local catalog, so a same-named
        /// local object must not be probed (its probes may even throw).
        if (local_jobs_count == 0)
        {
            local_jobs_require_sequential_quorum = false;
        }
        else
        {
            /// Resolve an empty database the same way the nested `INSERT` of a local job does.
            StorageID target_id = storage.remote_storage;
            if (target_id.database_name.empty())
                target_id.database_name = context->getCurrentDatabase();
            auto target = DatabaseCatalog::instance().tryGetTable(target_id, context);
            local_jobs_require_sequential_quorum = target
                ? InsertDependenciesBuilder::mayCreateSequentialQuorumPart(target, context)
                    || (!target->noPushingToViewsOnInserts()
                        && InsertDependenciesBuilder::dependentViewMayCreateSequentialQuorumPart(target, context))
                : isSequentialQuorumInsert(context->getSettingsRef());
        }
    }

    return *local_jobs_require_sequential_quorum;
}


void DistributedSink::onFinish()
{
    auto log_performance = [this]()
    {
        double elapsed = watch.elapsedSeconds();
        LOG_DEBUG(log, "It took {:.3f} sec. to insert {} blocks, {:.3f} rows per second. {}", elapsed, inserted_blocks, static_cast<double>(inserted_rows) / elapsed, getCurrentStateDescription());
    };

    std::lock_guard lock(execution_mutex);
    if (isCancelled())
        return;

    /// Pool finished means that some exception had been thrown before,
    /// and scheduling new jobs will return "Cannot schedule a task" error.
    if (insert_sync && pool && !pool->isFinished())
    {
        finished_jobs_count = 0;
        try
        {
            for (auto & shard_jobs : per_shard_jobs)
            {
                for (JobReplica & job : shard_jobs.replicas_jobs)
                {
                    if (job.executor)
                    {
                        pool->scheduleOrThrowOnError(attachedJob(ThreadName::DISTRIBUTED_SINK, [&job]()
                        {

                            job.executor->finish();
                        }));

                        /// `writeSync` only pushes blocks into the local nested pipelines; the
                        /// quorum part is committed by `finish`. Therefore the local jobs must be
                        /// completed sequentially here for a non-parallel quorum insert. Remote
                        /// jobs remain parallel, while a local job that follows another local job
                        /// sees its predecessor's quorum status node already removed.
                        if (job.is_local_job && localJobsRequireSequentialQuorum())
                            waitForPool();
                    }
                }
            }
        }
        catch (...)
        {
            waitForPool();
            throw;
        }

        try
        {
            waitForPool();
            log_performance();
        }
        catch (Exception & exception)
        {
            log_performance();
            exception.addMessage(getCurrentStateDescription());
            throw;
        }
    }
}

void DistributedSink::onCancel() noexcept
{
    /// Never waits: `writeSync` holds `execution_mutex` across its own wait for the writing jobs, so
    /// waiting here would make cancellation as slow as the insert it is meant to interrupt. This runs
    /// at most once, so when the lock is contended it cancels nothing and the destructor does it.
    std::unique_lock lock(execution_mutex, std::try_to_lock);
    if (lock.owns_lock())
        cancelExecutors();
}


void DistributedSink::cancelExecutors() noexcept
{
    for (auto & shard_jobs : per_shard_jobs)
    {
        for (JobReplica & job : shard_jobs.replicas_jobs)
        {
            try
            {
                if (job.executor)
                    job.executor->cancel();
            }
            catch (...)
            {
                tryLogCurrentException(storage.log, "Error occurs on cancellation.");
            }
        }
    }
}


void DistributedSink::throwIfCancelled()
{
    if (isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Writing job was cancelled");
}


DistributedSink::~DistributedSink()
{
    /// A cancelled insert reaches neither `onFinish` nor, when the lock is contended, `onCancel`. Doing
    /// it here keeps every executor cancelled under `execution_mutex`, rather than leaving
    /// `~PushingPipelineExecutor` to depend on an exception being in flight on the destroying thread
    std::lock_guard lock(execution_mutex);
    cancelExecutors();
}


IColumn::Selector DistributedSink::createSelector(const Block & source_block) const
{
    storage.checkShardingKeySetsAreBuilt();
    Block current_block_with_sharding_key_expr = source_block;
    storage.getShardingKeyExpr()->execute(current_block_with_sharding_key_expr);

    const auto & key_column = current_block_with_sharding_key_expr.getByName(storage.getShardingKeyColumnName());

    return StorageDistributed::createSelector(cluster, key_column);
}


Blocks DistributedSink::splitBlock(const Block & block)
{
    auto selector = createSelector(block);

    /// Split block to num_shard smaller block, using 'selector'.

    const size_t num_shards = cluster->getShardsInfo().size();
    Blocks split_blocks(num_shards);

    for (size_t shard_idx = 0; shard_idx < num_shards; ++shard_idx)
        split_blocks[shard_idx] = block.cloneEmpty();

    size_t columns_in_block = block.columns();
    for (size_t col_idx_in_block = 0; col_idx_in_block < columns_in_block; ++col_idx_in_block)
    {
        auto split_columns = block.getByPosition(col_idx_in_block).column->scatter(num_shards, selector);
        for (size_t shard_idx = 0; shard_idx < num_shards; ++shard_idx)
            split_blocks[shard_idx].getByPosition(col_idx_in_block).column = std::move(split_columns[shard_idx]);
    }

    return split_blocks;
}


void DistributedSink::writeSplitAsync(const Block & block)
{
    Blocks split_blocks = splitBlock(block);
    const size_t num_shards = split_blocks.size();

    for (size_t shard_idx = 0; shard_idx < num_shards; ++shard_idx)
        if (split_blocks[shard_idx].rows())
            writeAsyncImpl(split_blocks[shard_idx], shard_idx);

    ++inserted_blocks;
}


void DistributedSink::writeAsyncImpl(const Block & block, size_t shard_id)
{
    const auto & shard_info = cluster->getShardsInfo()[shard_id];
    const auto & settings = context->getSettingsRef();
    Block block_to_send = removeSuperfluousColumns(block);

    if (shard_info.hasInternalReplication())
    {
        if (shard_info.isLocal() && settings[Setting::prefer_localhost_replica])
            /// Prefer insert into current instance directly
            writeToLocal(shard_info, block_to_send, shard_info.getLocalNodeCount());
        else
        {
            const auto & path = shard_info.insertPathForInternalReplication();
            if (path.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Directory name for async inserts is empty");
            writeToShard(shard_info, block_to_send, {path});
        }
    }
    else
    {
        std::vector<std::string> dir_names;
        for (const auto & address : cluster->getShardsAddresses()[shard_id])
            if (!address.is_local || !settings[Setting::prefer_localhost_replica])
                dir_names.push_back(address.toFullString());

        if (shard_info.isLocal() && settings[Setting::prefer_localhost_replica])
            writeToLocal(shard_info, block_to_send, shard_info.getLocalNodeCount());

        if (!dir_names.empty())
            writeToShard(shard_info, block_to_send, dir_names);
    }
}


void DistributedSink::writeToLocal(const Cluster::ShardInfo & shard_info, const Block & block, size_t repeats)
{
    OpenTelemetry::SpanHolder span(__PRETTY_FUNCTION__);
    span.addAttribute("clickhouse.shard_num", shard_info.shard_num);
    span.addAttribute("clickhouse.cluster", storage.cluster_name);
    span.addAttribute("clickhouse.distributed", storage.getStorageID().getFullNameNotQuoted());
    span.addAttribute("clickhouse.remote", [this]() { return storage.getRemoteDatabaseName() + "." + storage.getRemoteTableName(); });
    span.addAttribute("clickhouse.rows", [&block]() { return toString(block.rows()); });
    span.addAttribute("clickhouse.bytes", [&block]() { return toString(block.bytes()); });

    try
    {
        /// The sinks of the nested INSERT are created only now, possibly after a sibling sink of the
        /// query writing into the same local table has made the pre-write decision of its gate.
        runHiddenPreWriteChecks();

        InterpreterInsertQuery interp(
            query_ast,
            context,
            allow_materialized,
            /* no_squash= */ false,
            /* no_destination= */ false,
            /* async_insert_= */ false);
        /// This nested INSERT runs once per incoming block of the outer query. Share the outer
        /// query's gates with it, so its `Too many parts` check does not count the parts the
        /// earlier blocks of the same query have already committed on the local target.
        interp.setInsertStartGates(insert_start_gates);

        auto block_io = interp.execute();
        PushingPipelineExecutor executor(block_io.pipeline);

        executor.start();
        writeBlockConvert(executor, block, repeats, log, context);
        executor.finish();
    }
    catch (...)
    {
        span.addAttribute(std::current_exception());
        throw;
    }
}


void DistributedSink::writeToShard(const Cluster::ShardInfo & shard_info, const Block & block, const std::vector<std::string> & dir_names)
{
    OpenTelemetry::SpanHolder span(__PRETTY_FUNCTION__);
    span.addAttribute("clickhouse.shard_num", shard_info.shard_num);

    /// The queue does not keep `ClientInfo::is_restricted_replay`, so a replay is refused before it is queued.
    if (!cluster->getSecret().empty())
        Connection::checkCanSendOverClusterSecret(context->getClientInfo());

    const auto & settings = context->getSettingsRef();
    const auto & distributed_settings = storage.getDistributedSettingsRef();

    bool fsync = distributed_settings[DistributedSetting::fsync_after_insert];
    bool dir_fsync = distributed_settings[DistributedSetting::fsync_directories];

    std::string compression_method = Poco::toUpper(settings[Setting::network_compression_method].toString());
    std::optional<int> compression_level;

    /// Bad custom logic
    /// We only allow any of following generic codecs. CompressionCodecFactory will happily return other
    /// codecs (e.g. T64) but these may be specialized and not support all data types, i.e. SELECT 'abc' may
    /// be broken afterwards.
    if (compression_method != "NONE" && compression_method != "ZSTD" && compression_method != "LZ4" && compression_method != "LZ4HC")
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Setting 'network_compression_method' must be NONE, ZSTD, LZ4 or LZ4HC");

    /// More bad custom logic
    if (compression_method == "ZSTD")
        compression_level = settings[Setting::network_zstd_compression_level];

    CompressionCodecFactory::instance().validateCodec(compression_method, compression_level, CodecValidationSettings(settings));
    CompressionCodecPtr compression_codec = CompressionCodecFactory::instance().get(compression_method, compression_level);

    /// tmp directory is used to ensure atomicity of transactions
    /// and keep directory queue thread out from reading incomplete data
    std::string first_file_tmp_path;

    auto reservation = storage.getStoragePolicy()->reserveAndCheck(block.bytes());
    const auto disk = reservation->getDisk();
    auto disk_path = disk->getPath();
    auto data_path = storage.getRelativeDataPath();

    auto make_directory_sync_guard = [&](const std::string & current_path)
    {
        SyncGuardPtr guard;
        if (dir_fsync)
        {
            const std::string relative_path(data_path + current_path);
            guard = disk->getDirectorySyncGuard(relative_path);
        }
        return guard;
    };

    auto sleep_ms = context->getSettingsRef()[Setting::distributed_background_insert_sleep_time_ms].totalMilliseconds();
    size_t file_size = 0;

    auto it = dir_names.begin();
    /// on first iteration write block to a temporary directory for subsequent
    /// hardlinking to ensure the inode is not freed until we're done
    {
        const std::string path(disk_path + data_path + *it);
        const std::string tmp_path(path + "/tmp/");

        fs::create_directory(pathFromString(path));
        fs::create_directory(pathFromString(tmp_path));

        const std::string file_name(toString(storage.file_names_increment.get()) + ".bin");

        first_file_tmp_path = tmp_path + file_name;

        /// Write batch to temporary location
        {
            auto tmp_dir_sync_guard = make_directory_sync_guard(*it + "/tmp/");

            WriteBufferFromFile out{first_file_tmp_path};
            CompressedWriteBuffer compress{out, compression_codec};
            NativeWriter stream{compress, DBMS_TCP_PROTOCOL_VERSION, std::make_shared<const Block>(block.cloneEmpty())};

            /// Prepare the header.
            /// See also DistributedAsyncInsertHeader::read() in DistributedInsertQueue (for reading side)
            ///
            /// We wrap the header into a string for compatibility with older versions:
            /// a shard will able to read the header partly and ignore other parts based on its version.
            WriteBufferFromOwnString header_buf;
            writeVarUInt(DBMS_TCP_PROTOCOL_VERSION, header_buf);
            writeStringBinary(query_string, header_buf);
            {
                /// Strip the initiator-only settings (query-shaping, result-serialisation, and
                /// `database`; see `stripInitiatorOnlySettings`) before persisting them in the queue
                /// file. They are replayed on the connection to the remote shard, which must resolve an
                /// unqualified remote table against its own default database and never needs the
                /// query-shaping / format settings for a `Native`-block `INSERT`; forwarding the new
                /// ones would make an older shard reject the replayed settings with `UNKNOWN_SETTING`.
                Settings insert_settings = context->getSettingsCopy();
                ClusterProxy::stripInitiatorOnlySettings(insert_settings);
                insert_settings.write(header_buf);
            }

            /// `client_agent` is intentionally excluded from the embedded `ClientInfo` here and written
            /// as a trailing header field below, so that older binaries draining these queue files read
            /// the embedded `ClientInfo` in the old, append-compatible layout.
            {
                auto client_info = context->getClientInfo();
                // if the distributed tracing is enabled, use the trace context in current thread as parent of next span
                if (OpenTelemetry::CurrentContext().isTraceEnabled())
                    client_info.client_trace_context = OpenTelemetry::CurrentContext();
                /// Background contexts (e.g. the ones of `Kafka` / `RabbitMQ` streaming into views) have
                /// `query_kind = NO_QUERY`, for which `ClientInfo::write` stores nothing but the kind. The
                /// replayed insert would then reach the shard with an empty `initial_user`, which a shard
                /// accepting the interserver `<secret>` executes with full access, losing the identity
                /// (e.g. the definer of a `SQL SECURITY DEFINER` view) that the query is bound to.
                /// `RemoteInserter` sends the insert as a secondary query anyway, so persist it as such.
                if (client_info.query_kind == ClientInfo::QueryKind::NO_QUERY)
                    client_info.query_kind = ClientInfo::QueryKind::SECONDARY_QUERY;
                client_info.write(header_buf, DBMS_TCP_PROTOCOL_VERSION, /*with_trailing_fields=*/ false);
            }

            writeVarUInt(block.rows(), header_buf);
            writeVarUInt(block.bytes(), header_buf);
            writeStringBinary(block.cloneEmpty().dumpStructure(), header_buf); /// obsolete
            /// Write block header separately in the batch header.
            /// It is required for checking does conversion is required or not.
            {
                NativeWriter header_stream{header_buf, DBMS_TCP_PROTOCOL_VERSION, std::make_shared<const Block>(block.cloneEmpty())};
                header_stream.write(block.cloneEmpty());
            }

            writeVarUInt(shard_info.shard_num, header_buf);
            writeStringBinary(storage.cluster_name, header_buf);
            writeStringBinary(storage.getStorageID().getFullNameNotQuoted(), header_buf);
            writeStringBinary(storage.getRemoteDatabaseName() + "." + storage.getRemoteTableName(), header_buf);

            /// Trailing field: the detected AI coding agent of the initiating client.
            /// Kept here (rather than inside the embedded `ClientInfo` above) so older binaries can
            /// safely ignore it when draining queue files written by a newer binary.
            writeStringBinary(context->getClientInfo().client_agent, header_buf);

            /// Trailing field: whether the initiating query is internal.
            writeBinary(context->getClientInfo().is_internal, header_buf);

            /// Trailing fields: the SQL-defined HTTP handler name and the request URL of the initiating
            /// query. Kept out of the embedded `ClientInfo` above for the same layout-compatibility reason
            /// as `client_agent`.
            writeStringBinary(context->getClientInfo().http_handler_name, header_buf);
            writeStringBinary(maskSensitiveQueryParametersInURI(context->getClientInfo().http_request_url), header_buf);

            /// Trailing fields: the `Host` header of the HTTP request and the server name of the TLS SNI
            /// extension of the initiating query. Kept out of the embedded `ClientInfo` above for the same
            /// layout-compatibility reason as `client_agent`.
            writeStringBinary(context->getClientInfo().http_host, header_buf);
            writeStringBinary(context->getClientInfo().tls_sni, header_buf);

            /// Add new fields here, for example:
            /// writeVarUInt(my_new_data, header_buf);
            /// And note that it is safe, because we have checksum and size for header.

            /// Write the header.
            const std::string_view header = header_buf.stringView();
            writeVarUInt(DBMS_DISTRIBUTED_SIGNATURE_HEADER, out);
            writeStringBinary(header, out);
            /// The checksum is two little-endian numbers, as the checksum of a compressed block:
            /// the file may be read on a platform with another byte order.
            const auto header_checksum = CityHash_v1_0_2::CityHash128(header.data(), header.size());
            writeBinaryLittleEndian(header_checksum.low64, out);
            writeBinaryLittleEndian(header_checksum.high64, out);

            stream.write(block);

            compress.finalize();
            out.finalize();
            if (fsync)
                out.sync();
        }

        file_size = fs::file_size(pathFromString(first_file_tmp_path));

        // Create hardlink here to reuse increment number
        auto bin_file = pathToGenericString(pathFromString(path) / file_name);
        auto directory_queue = storage.getDirectoryQueue(disk, *it);
        {
            createHardLink(first_file_tmp_path, bin_file);
            auto dir_sync_guard = make_directory_sync_guard(*it);
        }
        directory_queue->addFileAndSchedule(bin_file, file_size, sleep_ms);
    }
    ++it;

    /// Make hardlinks
    for (; it != dir_names.end(); ++it)
    {
        const std::string path(pathToGenericString(pathFromString(disk_path) / pathFromString(data_path + *it)));
        fs::create_directory(pathFromString(path));

        auto bin_file = pathToGenericString(pathFromString(path) / (toString(storage.file_names_increment.get()) + ".bin"));
        auto directory_queue = storage.getDirectoryQueue(disk, *it);
        {
            createHardLink(first_file_tmp_path, bin_file);
            auto dir_sync_guard = make_directory_sync_guard(*it);
        }
        directory_queue->addFileAndSchedule(bin_file, file_size, sleep_ms);
    }

    /// remove the temporary file, enabling the OS to reclaim inode after all threads
    /// have removed their corresponding files
    fs::remove(pathFromString(first_file_tmp_path));
}

}
