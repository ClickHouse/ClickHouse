#include <Core/ProtocolDefines.h>
#include <Core/ParallelReplicasProtocolDefines.h>
#include <Common/ConcurrentBoundedQueue.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <QueryPipeline/RemoteQueryExecutorReadContext.h>
#include <QueryPipeline/UnavailableShardTracker.h>

#include <Columns/ColumnConst.h>
#include <Common/AsyncTaskExecutor.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/Logger.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/logger_useful.h>
#include <Core/Protocol.h>
#include <Core/Settings.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/LimitsCheckingTransform.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/SelectQueryInfo.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/ProfileEventsExt.h>
#include <IO/ConnectionTimeouts.h>
#include <Client/ConnectionEstablisher.h>
#include <Client/MultiplexedConnections.h>
#include <Client/HedgedConnections.h>
#include <Storages/MergeTree/ParallelReplicasReadingCoordinator.h>
#include <Storages/StorageMemory.h>

#include <Columns/ColumnBLOB.h>
#include <Common/assert_cast.h>

#include <base/scope_guard.h>

#include <algorithm>
#include <limits>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Access/AccessControl.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledQuota.h>
#include <Common/quoteString.h>
#include <Common/StringUtils.h>
#include <Access/User.h>
#include <Access/Role.h>

namespace ProfileEvents
{
    extern const Event SuspendSendingQueryToShard;
    extern const Event SelectedRows;
    extern const Event SelectedBytes;
    extern const Event ReadTaskRequestsReceived;
    extern const Event DistributedConnectionMissingTable;
    extern const Event ParallelReplicasExcludedReplicaWithChangedTableSchema;
    extern const Event MergeTreeReadTaskRequestsReceived;
    extern const Event ParallelReplicasAvailableCount;
    extern const Event DistributedShardsSkipped;
}

namespace DB
{
namespace Setting
{
    extern const SettingsSeconds max_execution_time;
    extern const SettingsSeconds max_estimated_execution_time;
    extern const SettingsUInt64 min_execution_speed;
    extern const SettingsUInt64 min_execution_speed_bytes;
    extern const SettingsUInt64 max_rows_to_read;
    extern const SettingsUInt64 max_bytes_to_read;
    extern const SettingsBool skip_unavailable_shards;
    extern const SettingsSkipUnavailableShardsMode skip_unavailable_shards_mode;
    extern const SettingsOverflowMode timeout_overflow_mode;
    extern const SettingsBool use_hedged_requests;
    extern const SettingsBool push_external_roles_in_interserver_queries;
    extern const SettingsMilliseconds parallel_replicas_connect_timeout_ms;
    extern const SettingsUInt64 distributed_query_retries;
    extern const SettingsMilliseconds distributed_query_retry_interval_ms;
    extern const SettingsUInt64 max_network_bandwidth;
    extern const SettingsUInt64 max_network_bytes;
    extern const SettingsBool enable_case_insensitive_syntax;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_PACKET_FROM_SERVER;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
    extern const int SYSTEM_ERROR;
    extern const int UNKNOWN_TABLE;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int UNKNOWN_DATABASE;
    extern const int BAD_ARGUMENTS;
    extern const int NETWORK_ERROR;
    extern const int SOCKET_TIMEOUT;
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int NOT_IMPLEMENTED;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
    extern const int ACCESS_DENIED;
}

namespace FailPoints
{
    extern const char remote_query_executor_cancel_before_send[];
    extern const char remote_query_executor_prepare_retry_pause[];
    extern const char remote_query_executor_cancel_and_drain_in_receive_window[];
    extern const char remote_query_executor_cancel_in_finish_drain[];
}

ThrottlerPtr getThrottler(const ContextPtr & context)
{
    const Settings & settings = context->getSettingsRef();

    ThrottlerPtr user_level_throttler;
    if (auto process_list_element = context->getProcessListElement())
        user_level_throttler = process_list_element->getUserNetworkThrottler();

    /// Network bandwidth limit, if needed.
    ThrottlerPtr throttler;
    if (settings[Setting::max_network_bandwidth] || settings[Setting::max_network_bytes])
    {
        throttler = std::make_shared<Throttler>(
            settings[Setting::max_network_bandwidth],
            settings[Setting::max_network_bytes],
            "Limit for bytes to send or receive over network exceeded.",
            user_level_throttler);
    }
    else
        throttler = user_level_throttler;

    return throttler;
}


RemoteQueryExecutor::RemoteQueryExecutor(
    const String & query_,
    SharedHeader header_,
    ContextPtr context_,
    const Scalars & scalars_,
    const Tables & external_tables_,
    QueryProcessingStage::Enum stage_,
    std::shared_ptr<const QueryPlan> query_plan_,
    std::optional<Extension> extension_,
    GetPriorityForLoadBalancing::Func priority_func_)
    : header(std::move(header_))
    , query(query_)
    , query_plan(std::move(query_plan_))
    , context(context_)
    , scalars(scalars_)
    , external_tables(external_tables_)
    , stage(stage_)
    , extension(std::move(extension_))
    , skip_unavailable_shards(context->getSettingsRef()[Setting::skip_unavailable_shards])
    , skip_unavailable_shards_mode(context->getSettingsRef()[Setting::skip_unavailable_shards_mode])
    , priority_func(std::move(priority_func_))
    , read_packet_type_separately(context->canUseParallelReplicasOnInitiator() && !context->getSettingsRef()[Setting::use_hedged_requests])
{
    if (stage == QueryProcessingStage::QueryPlan && !query_plan)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query plan is not passed for QueryPlan processing stage");
}

RemoteQueryExecutor::RemoteQueryExecutor(
    ConnectionPoolPtr pool,
    const String & query_,
    SharedHeader header_,
    ContextPtr context_,
    ThrottlerPtr throttler,
    const Scalars & scalars_,
    const Tables & external_tables_,
    QueryProcessingStage::Enum stage_,
    const std::optional<Extension> & extension_,
    ConnectionPoolWithFailoverPtr connection_pool_with_failover_,
    std::shared_ptr<const QueryPlan> query_plan_)
    : RemoteQueryExecutor(query_, std::move(header_), context_, scalars_, external_tables_, stage_, query_plan_, extension_)
{
    create_connections = [this, pool, throttler, extension_, connection_pool_with_failover_](AsyncCallback)
    {
        const Settings & settings = context->getSettingsRef();
        auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithoutFailover(settings)
                            .withUnsecureConnectionTimeout(settings[Setting::parallel_replicas_connect_timeout_ms])
                            .withSecureConnectionTimeout(settings[Setting::parallel_replicas_connect_timeout_ms]);

        ConnectionPoolWithFailover::TryResult result;
        std::string fail_message;
        if (main_table)
        {
            auto table_name = main_table.getQualifiedName();

            ConnectionEstablisher connection_establisher(pool, &timeouts, settings, log, &table_name);
            connection_establisher.run(result, fail_message);
        }
        else
        {
            ConnectionEstablisher connection_establisher(pool, &timeouts, settings, log, nullptr);
            connection_establisher.run(result, fail_message);
        }

        ConnectionPoolEntries connection_entries;
        if (!result.entry.isNull() && result.is_usable)
        {
            chassert(result.entry->isConnected());

            const auto protocol_version = result.entry->getServerRevision(ConnectionTimeouts{});
            const auto parallel_replicas_version = result.entry->getParallelReplicasProtocolVersion();
            const auto & query_plan_serialization = result.entry->getQueryPlanSerializationCapabilities();
            /// The remote plan of parallel replicas is serialized once, and the same data is sent to every replica.
            bool can_read_query_plan = true;
            if (query_plan && query_plan->isSerialized())
            {
                can_read_query_plan = query_plan_serialization.supports(query_plan->getSerializedChoice());
            }
            else if (query_plan)
            {
                const auto common = QueryPlanSerializationCapabilities().intersect(query_plan_serialization);
                can_read_query_plan = common.choose().has_value();
            }

            if (extension_ && extension_->parallel_reading_coordinator)
            {
                // consider only replicas with support of stream id, otherwise we can get incorrect result
                // replicas with older version considered as unavailable
                if (protocol_version >= DBMS_MIN_REVISION_WITH_PARALLEL_REPLICAS
                    && parallel_replicas_version >= DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_STREAM_ID
                    && can_read_query_plan)
                {
                    ProfileEvents::increment(ProfileEvents::ParallelReplicasAvailableCount);

                    connection_entries.emplace_back(std::move(result.entry));
                }
                else
                {
                    LOG_DEBUG(
                        log,
                        "Disconnecting replica {} (protocol_version={}, parallel_replicas_version={}, "
                        "query plan serialization: {}): "
                        "remote replica doesn't support stream id (requires parallel_replicas_version >= {}) or cannot read "
                        "the query plan for parallel replicas",
                        result.entry->getDescription(),
                        protocol_version,
                        parallel_replicas_version,
                        query_plan_serialization.toString(),
                        DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_STREAM_ID);
                    result.entry->disconnect();
                }
            }
            else
            {
                connection_entries.emplace_back(std::move(result.entry));
            }
        }
        else
        {
            chassert(!fail_message.empty());
            if (result.entry.isNull())
            {
                LOG_DEBUG(log, "Failed to connect to replica {}. {}", pool->getAddress(), fail_message);
                if (connection_pool_with_failover_)
                    connection_pool_with_failover_->incrementErrorCount(pool);
            }
            else
                LOG_DEBUG(log, "Replica is not usable for remote query execution: {}. {}", pool->getAddress(), fail_message);
        }

        auto res = std::make_unique<MultiplexedConnections>(std::move(connection_entries), context, throttler);
        if (extension_ && extension_->replica_info)
            res->setReplicaInfo(*extension_->replica_info);

        return res;
    };
}

RemoteQueryExecutor::RemoteQueryExecutor(
    Connection & connection,
    const String & query_,
    SharedHeader header_,
    ContextPtr context_,
    ThrottlerPtr throttler,
    const Scalars & scalars_,
    const Tables & external_tables_,
    QueryProcessingStage::Enum stage_,
    const std::optional<Extension> & extension_)
    : RemoteQueryExecutor(query_, std::move(header_), context_, scalars_, external_tables_, stage_, nullptr, extension_)
{
    create_connections = [this, &connection, throttler, extension_](AsyncCallback)
    {
        auto res = std::make_unique<MultiplexedConnections>(connection, context, throttler);
        if (extension_ && extension_->replica_info)
            res->setReplicaInfo(*extension_->replica_info);
        return res;
    };
}

RemoteQueryExecutor::RemoteQueryExecutor(
    ConnectionPoolEntries && connections_,
    const String & query_,
    SharedHeader header_,
    ContextPtr context_,
    const ThrottlerPtr & throttler,
    const Scalars & scalars_,
    const Tables & external_tables_,
    QueryProcessingStage::Enum stage_,
    std::shared_ptr<const QueryPlan> query_plan_,
    std::optional<Extension> extension_,
    ConnectionPoolWithFailoverPtr pool)
    : RemoteQueryExecutor(query_, std::move(header_), context_, scalars_, external_tables_, stage_, std::move(query_plan_), extension_)
{
    failover_pool = pool;

    /// Capture `pool` in the lambda to prevent the connection pool from being destroyed
    /// while entries are still in use. The Entry objects hold raw references (via PoolEntryHelper)
    /// back to the pool's internal PooledObject and PoolBase structures, so the pool must
    /// outlive all Entry objects.
    create_connections = [this, connections_, throttler, extension_, pool](AsyncCallback async_callback) mutable -> std::unique_ptr<IConnections>
    {
        /// The preselected entries are used for the first attempt only. A retry after a network error
        /// (`distributed_query_retries`) reacquires the connections from the pool, so that it can go to
        /// another replica (the failed one has been penalized in the pool by then).
        if (connections_.empty())
        {
            if (!pool)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot re-create connections for a remote query without a connection pool");

            return createConnectionsFromPool(pool, throttler, std::move(async_callback));
        }

        auto res = std::make_unique<MultiplexedConnections>(std::exchange(connections_, {}), context, throttler);
        if (extension_ && extension_->replica_info)
            res->setReplicaInfo(*extension_->replica_info);
        return res;
    };
}

RemoteQueryExecutor::RemoteQueryExecutor(
    const ConnectionPoolWithFailoverPtr & pool,
    const String & query_,
    SharedHeader header_,
    ContextPtr context_,
    const ThrottlerPtr & throttler,
    const Scalars & scalars_,
    const Tables & external_tables_,
    QueryProcessingStage::Enum stage_,
    std::shared_ptr<const QueryPlan> query_plan_,
    std::optional<Extension> extension_,
    GetPriorityForLoadBalancing::Func priority_func_)
    : RemoteQueryExecutor(query_, std::move(header_), context_, scalars_, external_tables_, stage_, std::move(query_plan_), std::move(extension_), std::move(priority_func_))
{
    failover_pool = pool;
    create_connections = [this, pool, throttler](AsyncCallback async_callback)
    {
        return createConnectionsFromPool(pool, throttler, std::move(async_callback));
    };
}

std::unique_ptr<IConnections> RemoteQueryExecutor::createConnectionsFromPool(
    const ConnectionPoolWithFailoverPtr & pool, const ThrottlerPtr & throttler, AsyncCallback async_callback)
{
    const Settings & current_settings = context->getSettingsRef();
    auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(current_settings);

#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// `HedgedConnections` reads in coroutines, which are resumed by whichever thread calls it.
    if (can_resume_async_tasks_on_another_thread && current_settings[Setting::use_hedged_requests])
    {
        std::shared_ptr<QualifiedTableName> table_to_check = nullptr;
        if (main_table)
            table_to_check = std::make_shared<QualifiedTableName>(main_table.getQualifiedName());

        auto res = std::make_unique<HedgedConnections>(
            pool, context, timeouts, throttler, pool_mode, table_to_check, std::move(async_callback), priority_func);
        if (extension && extension->replica_info)
            res->setReplicaInfo(*extension->replica_info);
        return res;
    }
#endif

    ConnectionPoolEntries connection_entries;
    std::optional<bool> skip_unavailable_endpoints;
    if (extension && extension->parallel_reading_coordinator)
        skip_unavailable_endpoints = true;

    if (main_table)
    {
        auto try_results = pool->getManyChecked(
            timeouts,
            current_settings,
            pool_mode,
            main_table.getQualifiedName(),
            std::move(async_callback),
            skip_unavailable_endpoints,
            priority_func);
        connection_entries.reserve(try_results.size());
        for (auto & try_result : try_results)
            connection_entries.emplace_back(std::move(try_result.entry));
    }
    else
    {
        connection_entries = pool->getMany(
            timeouts, current_settings, pool_mode, std::move(async_callback), skip_unavailable_endpoints, priority_func);
    }

    auto res = std::make_unique<MultiplexedConnections>(std::move(connection_entries), context, throttler);
    if (extension && extension->replica_info)
        res->setReplicaInfo(*extension->replica_info);
    return res;
}

RemoteQueryExecutor::~RemoteQueryExecutor()
{
    /// We should finish establishing connections to disconnect it later,
    /// so these connections won't be in the out-of-sync state.
    if (read_context && !established)
    {
        /// Set was_cancelled, so the query won't be sent after creating connections.
        {
            LockAndBlocker lock(was_cancelled_mutex);
            was_cancelled = true;
        }

        /// Cancellation may throw (i.e. some timeout), and in case of pipeline
        /// had not been properly created properly (EXCEPTION_BEFORE_START)
        /// cancel will not be sent, so cancellation will be done from dtor and
        /// will throw.
        try
        {
            read_context->cancel();
        }
        catch (...)
        {
            /// A cancel that fails is this fragment's failure.
            {
                LockAndBlocker lock(was_cancelled_mutex);
                finishFragmentSpan(OpenTelemetry::SpanStatus::ERROR, getCurrentExceptionMessage(/*with_stacktrace=*/false));
            }
            tryLogCurrentException(log);
        }
    }

    /** If interrupted in the middle of the loop of communication with replicas, then interrupt
      * all connections, then read and skip the remaining packets to make sure
      * these connections did not remain hanging in the out-of-sync state.
      */
    if (established || ((isQueryPending() || drain_was_skipped) && connections))
    {
        /// May also throw (so as cancel() above)
        try
        {
            connections->disconnect();
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }
    }

    /// Backstop for the fragment span: an executor destroyed without reaching `EndOfStream`, a
    /// failure or a cancel is a fragment cancelled by teardown. No-op when the span is finished.
    {
        LockAndBlocker lock(was_cancelled_mutex);
        finishFragmentSpanCancelled("destroyed");
    }
}

/** If we receive a block with slightly different column types, or with excessive columns,
  *  we will adapt it to expected structure.
  */
static Block adaptBlockStructure(Block block, const Block & header, const ContextPtr & context)
{
    const bool accept_lower_cased_names = context->getSettingsRef()[Setting::enable_case_insensitive_syntax];

    /// Columns may be moved out of `block` below, so compute the number of rows up front.
    /// The block can have rows and no columns: the columns synthesized below are sized from that number.
    const size_t num_rows = block.rows();

    /// Both `block` and `header` may contain several columns with the same name. Match the same-named elements
    /// of `header` to the same-named columns of `block` in order, so that each of them reads its own column.
    /// If `block` has fewer columns with this name, the remaining elements of `header` read the last of them.
    UnorderedMapWithMemoryTracking<std::string_view, VectorWithMemoryTracking<size_t>> block_positions_by_name;
    for (size_t i = 0; i < block.columns(); ++i)
        block_positions_by_name[block.getByPosition(i).name].push_back(i);

    VectorWithMemoryTracking<std::optional<size_t>> source_positions;
    source_positions.reserve(header.columns());
    /// A column may be moved out of `block` only on its last use.
    VectorWithMemoryTracking<size_t> remaining_uses(block.columns());
    {
        UnorderedMapWithMemoryTracking<std::string_view, size_t> occurrences;
        for (const auto & elem : header)
        {
            auto it = block_positions_by_name.find(elem.name);
            /// A shard applying `enable_case_insensitive_syntax` lower-cases its result names, so a name of
            /// `header` missing from `block` is taken from the column named by its lower-cased spelling.
            String lower_cased_name;
            if (it == block_positions_by_name.end() && accept_lower_cased_names)
            {
                lower_cased_name = toLowerCopyASCII(elem.name);
                it = block_positions_by_name.find(lower_cased_name);
            }
            if (it == block_positions_by_name.end())
            {
                source_positions.emplace_back();
                continue;
            }
            size_t & num_occurrences = occurrences[it->first];
            const size_t occurrence = num_occurrences;
            ++num_occurrences;
            const size_t position = it->second[std::min(occurrence, it->second.size() - 1)];
            source_positions.emplace_back(position);
            ++remaining_uses[position];
        }
    }

    Block res;
    res.info = block.info;

    for (size_t header_position = 0; header_position < header.columns(); ++header_position)
    {
        const auto & elem = header.getByPosition(header_position);
        const auto source_position = source_positions[header_position];
        ColumnPtr column;

        if (elem.column && isColumnConst(*elem.column))
        {
            /// We expect constant column in block.
            /// If block is not empty, then get value for constant from it,
            /// because it may be different for remote server for functions like version(), uptime(), ...
            if (num_rows > 0 && source_position)
            {
                /// Const column is passed as materialized. Get first value from it.
                ///
                /// TODO: check that column contains the same value.
                /// TODO: serialize const columns.
                auto col = block.getByPosition(*source_position);
                if (const auto * blob = typeid_cast<const ColumnBLOB *>(col.column.get()))
                    col.column = blob->convertFrom();
                col.column = col.column->cut(0, 1);

                column = castColumn(col, elem.type, context);

                if (!isColumnConst(*column))
                    column = ColumnConst::create(column, num_rows);
                else
                    /// It is not possible now. Just in case we support const columns serialization.
                    column = column->cloneResized(num_rows);
            }
            else
                column = elem.column->cloneResized(num_rows);
        }
        else
        {
            if (!source_position)
                throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK, "Not found column {} in block. There are only columns: {}", elem.name, block.dumpNames());

            auto & col = block.getByPosition(*source_position);
            --remaining_uses[*source_position];
            const bool is_last_use = remaining_uses[*source_position] == 0;
            if (typeid_cast<const ColumnBLOB *>(col.column.get()))
            {
                /// The block is owned here, so move the column out on its last use to let `IColumn::mutate`
                /// reuse it without a copy when it is not shared with anyone else.
                ColumnPtr blob = is_last_use ? std::move(col.column) : col.column;
                auto mutable_blob = IColumn::mutate(std::move(blob));
                assert_cast<ColumnBLOB &>(*mutable_blob).addCast(col.type, elem.type, context);
                column = std::move(mutable_blob);
            }
            else
                column = castColumn(col, elem.type, context);
        }

        res.insert({column, elem.type, elem.name});
    }

    /// The result can have no columns at all, while the remote server still sends the columns it computed
    /// for it, e.g. a filter column of a constant view that is not needed after the filter. Only the number
    /// of rows matters then.
    if (res.columns() == 0)
        res.setRowsWithoutColumns(num_rows);

    return res;
}

Block RemoteQueryExecutor::adaptBlock(Block block) const
{
    /// Without a header, the caller takes the blocks as the remote server sends them.
    if (!header)
        return block;

    return adaptBlockStructure(std::move(block), *header, context);
}

OpenTelemetry::SpanAttributes RemoteQueryExecutor::getFragmentSpanAttributes() const
{
    /// Keys follow the conventions of the spans of `DistributedSink`.
    OpenTelemetry::SpanAttributes attributes;
    if (!shard_scope.cluster.empty())
        attributes.emplace_back("clickhouse.cluster", shard_scope.cluster);
    if (shard_scope.shard_num != 0)
        attributes.emplace_back("clickhouse.shard_num", static_cast<UInt64>(shard_scope.shard_num));
    if (shard_scope.replica_num)
        attributes.emplace_back("clickhouse.replica_num", static_cast<UInt64>(*shard_scope.replica_num));
    /// `clickhouse.processed_stage` is deliberately absent here: before the query is sent, `stage`
    /// can still be downgraded to `query_plan_fallback_stage`, so the attribute is added only once the final stage is known.
    const auto & client_info = context->getClientInfo();
    if (!client_info.current_query_id.empty())
        attributes.emplace_back("clickhouse.query_id", client_info.current_query_id);
    if (!client_info.initial_query_id.empty())
        attributes.emplace_back("clickhouse.initial_query_id", client_info.initial_query_id);
    return attributes;
}

void RemoteQueryExecutor::openFragmentSpan()
{
    const auto & trace_context = OpenTelemetry::CurrentContext();
    if (fragment_span || !trace_context.isTraceEnabled())
        return;

    /// A `ManualSpan` rather than a `SpanHolder`: the span is finished by whichever thread ends the
    /// fragment (a pipeline thread, `finish`, `cancel` or the destructor), not necessarily the one that opened it.
    fragment_span.emplace("RemoteQueryExecutor::execute");
    for (auto & attribute : getFragmentSpanAttributes())
        fragment_span->addAttribute(std::move(attribute));

    /// The read context fiber is seeded with this context, so the spans it opens nest under the fragment span.
    fragment_trace_context = trace_context;
    fragment_trace_context.span_id = fragment_span->getSpanId();
}

void RemoteQueryExecutor::addFragmentSpanAttribute(OpenTelemetry::SpanAttribute attribute) noexcept
{
    if (fragment_span)
        fragment_span->addAttribute(std::move(attribute));
}

void RemoteQueryExecutor::finishFragmentSpan(OpenTelemetry::SpanStatus status, String status_message) noexcept
{
    if (fragment_span)
        fragment_span->finish(status, std::move(status_message));
}

void RemoteQueryExecutor::finishFragmentSpanCancelled(std::string_view reason) noexcept
{
    /// Neither a success nor a failure: the status stays UNSET and the attributes say why.
    addFragmentSpanAttribute({"clickhouse.cancelled", 1});
    addFragmentSpanAttribute({"clickhouse.cancel_reason", reason});
    finishFragmentSpan(OpenTelemetry::SpanStatus::UNSET);
}

void RemoteQueryExecutor::finishFragmentSpanForSkippedShard(String status_message) noexcept
{
    /// `skip_unavailable_shards` lets the query tolerate this failure, but the fragment itself failed: record it as ERROR.
    addFragmentSpanAttribute({"clickhouse.shard_skipped", 1});
    finishFragmentSpan(OpenTelemetry::SpanStatus::ERROR, std::move(status_message));
}

void RemoteQueryExecutor::finishFragmentSpanForUnavailableReplica() noexcept
{
    /// Nothing was delivered and nothing failed: the coordinator reassigns this replica's work.
    addFragmentSpanAttribute({"clickhouse.replica_unavailable", 1});
    finishFragmentSpan(OpenTelemetry::SpanStatus::UNSET);
}

void RemoteQueryExecutor::failFragmentSpan() noexcept
{
    LockAndBlocker lock(was_cancelled_mutex);
    finishFragmentSpan(OpenTelemetry::SpanStatus::ERROR);
}

void RemoteQueryExecutor::sendQuery(ClientInfo::QueryKind query_kind, AsyncCallback async_callback)
{
    /// Query cannot be canceled in the middle of the send query,
    /// since there are multiple packets:
    /// - Query
    /// - Data (multiple times)
    ///
    /// And after the Cancel packet none Data packet can be sent, otherwise the remote side will throw:
    ///
    ///     Unexpected packet Data received from client
    ///
    /// A failure to establish the connections or to send the query is this fragment's failure.
    /// Declared outside the retry loop: a network error that is retried (`distributed_query_retries`) is not a failure.
    SCOPE_FAIL({ failFragmentSpan(); });
    while (true)
    {
        try
        {
            sendQueryOnce(query_kind, async_callback);
            return;
        }
        catch (const Exception & e)
        {
            if (!tryPrepareRetryAfterNetworkError(e))
                throw;

            waitBeforeRetry();
        }
    }
}

void RemoteQueryExecutor::sendQueryOnce(ClientInfo::QueryKind query_kind, AsyncCallback async_callback)
{
    LockAndBlocker guard(was_cancelled_mutex);
    sendQueryUnlocked(query_kind, async_callback);
}

void RemoteQueryExecutor::sendQueryUnlocked(ClientInfo::QueryKind query_kind, AsyncCallback async_callback)
{
    /// Emulate a concurrent cancel() landing right before the query is sent.
    fiu_do_on(FailPoints::remote_query_executor_cancel_before_send, { was_cancelled = true; });

    if (sent_query || was_cancelled)
        return;

    /// On the asynchronous sending path the fragment span is already open and this code runs inside
    /// it (in the read context fiber); on the synchronous path it is opened here.
    openFragmentSpan();

    /// Make the fragment span the current parent for the send, so the CLIENT span descends from it.
    /// Inside the fiber this already holds; on the synchronous path the thread's context still
    /// points at the query span.
    OpenTelemetry::ParentSpanGuard fragment_parent_guard(fragment_span ? fragment_span->getSpanId() : 0);

    connections = create_connections(async_callback);
    AsyncCallbackSetter<IConnections> async_callback_setter(connections.get(), async_callback);

    /// A replica that cannot read the oldest query-plan serialization version that this server writes gets the original
    /// SQL request. This keeps `serialize_query_plan` usable while a cluster is being upgraded.
    if (query_plan && !connections->supportsQueryPlanSerializationVersion(QueryPlanSerializationVersion::min))
    {
        LOG_DEBUG(
            log,
            "Sending query as SQL because a replica does not support query-plan serialization version {}",
            QueryPlanSerializationVersion::min);
        query_plan.reset();
        stage = query_plan_fallback_stage;
    }

    /// Only now is the stage final (the branch above may have downgraded it), so this is the
    /// earliest point where the span attribute cannot lie about what is sent to the shard.
    if (OpenTelemetry::CurrentContext().isTraceEnabled())
        addFragmentSpanAttribute({"clickhouse.processed_stage", QueryProcessingStage::toString(stage)});

    const auto & settings = context->getSettingsRef();
    const bool replica_unavailable = isReplicaUnavailable();
    if (replica_unavailable || shouldSkipUnavailableShard())
    {
        /// To avoid sending the query again in the read(), we need to update the following flags:
        was_cancelled = true;
        finished = true;
        sent_query = true;

        /// We need to tell the coordinator not to wait for this replica.
        if (extension && extension->parallel_reading_coordinator)
        {
            chassert(extension->replica_info);
            extension->parallel_reading_coordinator->markReplicaAsUnavailable(extension->replica_info->number_of_current_replica);
        }

        /// An unavailable parallel replica is not a failed fragment: the coordinator reassigns
        /// its work and no data is lost. It delivered nothing either, so it is not OK.
        if (replica_unavailable)
            finishFragmentSpanForUnavailableReplica();
        else
        {
            finishFragmentSpanForSkippedShard("Shard is unavailable: no replicas to connect to (skipped because of `skip_unavailable_shards`)");
            reportShardSkipped();
        }
        return;
    }

    established = true;

    /// The target addresses become known only once the connections are established.
    if (OpenTelemetry::CurrentContext().isTraceEnabled())
        addFragmentSpanAttribute({"clickhouse.target_host", connections->dumpAddresses()});

    auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(settings);
    ClientInfo modified_client_info = context->getClientInfo();
    modified_client_info.query_kind = query_kind;

    /// A secondary query sent by a client has no initial query id: give every query it sends this query's id.
    if (modified_client_info.initial_query_id.empty())
        modified_client_info.initial_query_id = modified_client_info.current_query_id;

    /// A distributed query must carry a known initiator version: the receiving server uses it for
    /// version-gated compatibility decisions.
    /// A zero version means the initiating query context was not populated as an initial query
    /// (a real client always reports its version, and a server that (re-)initiates a query fills it
    /// with its own version). Sending zero silently triggers wrong compatibility downgrades on the
    /// remote, so fail loudly instead.
    /// A context that this server builds for its own query fills it with `Context::setInitiatorVersionIfUnset`.
    /// Do not fill it here instead: this check exists to catch a context that lost it.
    if (modified_client_info.client_version_major == 0
        && modified_client_info.client_version_minor == 0
        && modified_client_info.client_version_patch == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Sending a distributed query with unknown (zero) client version. "
            "The query context was not initialized as an initial query");

    /// Forward this node's current roles so the remote scopes row policies the same way (gated by the setting).
    /// Reset first against stale/injected values, and skip when initial_user was rewritten (remote(user=>...)).
    /// A node that runs a secondary query passes on the current roles of the initial user it received, so that the next
    /// node takes the row policies of the initial user for these roles too. Without an interserver secret, the query
    /// runs here as the cluster user, or as the initial user but with its default roles, so the current roles of this
    /// node are not the ones of the initial query. The received roles are dropped where the initial user is changed
    /// (`remote` with another user), so they always belong to `initial_user`.
    std::optional<Strings> received_roles_of_initial_user;
    if (modified_client_info.query_kind == ClientInfo::QueryKind::SECONDARY_QUERY
        && context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY)
        received_roles_of_initial_user = modified_client_info.current_roles;

    const bool push_roles = context->getSettingsRef()[Setting::push_external_roles_in_interserver_queries];
    modified_client_info.current_roles.reset();
    if (push_roles && received_roles_of_initial_user)
    {
        /// The next node may be connected with an interserver secret, which is used only if the initial user is
        /// the current user (see `Connection::sendQuery`), and then it enables the forwarded roles without checking
        /// their grants. Roles received on a connection without a secret come from the client, so they must be granted
        /// to the user here, as `SET ROLE` requires. Otherwise they are used only to find row policies.
        if (modified_client_info.initial_user == modified_client_info.current_user
            && context->getClientInfo().interface != ClientInfo::Interface::TCP_INTERSERVER)
        {
            /// A context may have no user (`SQL SECURITY NONE`, full access): the query does not run with the roles of
            /// the initial user then, so they are not passed on.
            const auto user = context->getAccess()->tryGetUser();
            if (!user)
            {
                received_roles_of_initial_user.reset();
            }
            else
            {
                /// Fail closed: dropping a role could drop a restrictive row policy on the next node.
                const auto & access_control = context->getAccessControl();
                for (const auto & role_name : *received_roles_of_initial_user)
                {
                    auto role_id = access_control.find<Role>(role_name);
                    if (!role_id || !user->granted_roles.isGranted(*role_id))
                        throw Exception(ErrorCodes::ACCESS_DENIED,
                            "The current role {} of the initial user is not granted to the user {} on this node",
                            backQuote(role_name), backQuote(user->getName()));
                }
            }
        }
        modified_client_info.current_roles = std::move(received_roles_of_initial_user);
    }
    else if (push_roles && modified_client_info.initial_user == modified_client_info.current_user)
    {
        const auto & access_control = context->getAccessControl();
        Strings current_role_names;
        for (const auto & role_id : context->getCurrentRoles())
        {
            /// tryReadName: skip a concurrently-dropped role (its policies already target nobody).
            if (auto name = access_control.tryReadName(role_id))
                current_role_names.push_back(*name);
        }
        modified_client_info.current_roles = std::move(current_role_names);
    }

    /// Never inherited: a stale `true` would point the remote at a coordinator this connection lacks.
    modified_client_info.collaborate_with_initiator = extension.has_value();

    // Collect all roles granted on this node and pass those to the remote node
    Strings local_granted_roles;
    if (context->getSettingsRef()[Setting::push_external_roles_in_interserver_queries])
    {
        auto user = context->getAccessControl().read<User>(modified_client_info.initial_user, false);
        boost::container::flat_set<String> granted_roles;
        if (user)
        {
            const auto & access_control = context->getAccessControl();
            for (const auto & e : user->granted_roles.getElements())
            {
                // `tryReadNames` instead of `readNames` because the original user might have a dropped role.
                auto names = access_control.tryReadNames(e.ids);
                granted_roles.insert(names.begin(), names.end());
            }
        }
        local_granted_roles.insert(local_granted_roles.end(), granted_roles.begin(), granted_roles.end());
    }

    if (distributed_fanout > 0)
        connections->setDistributedFanout(distributed_fanout);

    connections->sendQuery(timeouts, query, query_id, stage, modified_client_info, true, local_granted_roles);

    established = false;
    sent_query = true;

    sendScalars();

    if (query_plan)
        connections->sendQueryPlan(*query_plan);

    if (extension && extension->parallel_reading_coordinator)
        if (const auto statistics = extension->parallel_reading_coordinator->getDataflowStatistics())
            connections->sendDataflowStatistics(*statistics);

    sendExternalTables();

    /// Retry-commit point: the Query packet and all pending request payloads (scalars / query plan /
    /// external tables, including the terminating empty Data packet) have been sent. Only now can
    /// deferred progress from a prior failed attempt be discarded. If a network error occurs during
    /// any send above, the old progress is still available for a later retry or terminal flush.
    deferred_progress.reset();
}

int RemoteQueryExecutor::sendQueryAsync()
{
#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// Failing to build the read context, or a failure inside the fiber while establishing the
    /// connections or sending the query (rethrown by `resume` on this thread), is this fragment's failure.
    /// Declared outside the retry loop: a network error that is retried (`distributed_query_retries`) is not a failure.
    SCOPE_FAIL({ failFragmentSpan(); });
    while (true)
    {
        try
        {
            LockAndBlocker lock(was_cancelled_mutex);
            if (was_cancelled)
                return -1;

            /// The retry interval after a network error has not elapsed yet.
            if (int backoff_fd = getPendingRetryBackoffDescriptor(); backoff_fd >= 0)
                return backoff_fd;

            if (!read_context)
            {
                /// The fragment span is opened before the read context: its fiber runs inside the span.
                openFragmentSpan();
                read_context = std::make_unique<ReadContext>(
                    *this, /*suspend_when_query_sent*/ true, read_packet_type_separately, fragment_trace_context);
            }

            /// If query already sent, do nothing. Note that we cannot use sent_query flag here,
            /// because we can still be in process of sending scalars or external tables.
            if (read_context->isQuerySent())
                return -1;

            read_context->resume();

            if (read_context->isQuerySent())
                return -1;

            ProfileEvents::increment(ProfileEvents::SuspendSendingQueryToShard); /// Mostly for testing purposes.
            return read_context->getFileDescriptor();
        }
        catch (const Exception & e)
        {
            if (!tryPrepareRetryAfterNetworkError(e))
                throw;

            /// Wait for the retry interval without blocking the thread, see `startRetryBackoff`.
            if (int backoff_fd = startRetryBackoff(); backoff_fd >= 0)
                return backoff_fd;
        }
    }
#else
    /// `sendQuery` retries after network errors itself.
    sendQuery();
    return -1;
#endif
}

Block RemoteQueryExecutor::readBlock()
{
    while (true)
    {
        auto res = read();

        if (res.getType() == ReadResult::Type::Data)
            return res.getBlock();
    }
}


RemoteQueryExecutor::ReadResult RemoteQueryExecutor::read()
{
    /// A local failure while reading the fragment's data (e.g. a network error in `receivePacket`, or an unknown packet)
    /// is this fragment's failure: record it on the span instead of letting a later backstop mark it cancelled.
    /// Declared outside the retry loop: a network error that is retried (`distributed_query_retries`) is not a failure.
    SCOPE_FAIL({ failFragmentSpan(); });

    while (true)
    {
        try
        {
            return readImpl();
        }
        catch (const Exception & e)
        {
            if (!tryPrepareRetryAfterNetworkError(e))
                throw;

            waitBeforeRetry();
        }
    }
}

RemoteQueryExecutor::ReadResult RemoteQueryExecutor::readImpl()
{
    if (!sent_query)
    {
        /// Not `sendQuery`: the retries after network errors are done by `read`.
        sendQueryOnce();

        /// `connections` stays null if sendQuery() was cancelled before sending,
        /// so guard the dereference below (as every other use of it does).
        {
            LockAndBlocker lock(was_cancelled_mutex);
            if (was_cancelled)
                return ReadResult(Block());
        }

        if (context->getSettingsRef()[Setting::skip_unavailable_shards] && (0 == connections->size()))
            return ReadResult(Block());
    }

    while (true)
    {
        {
            LockAndBlocker lock(was_cancelled_mutex);
            if (was_cancelled)
                return ReadResult(Block());
        }

        /// `was_cancelled` was checked and `was_cancelled_mutex` released above, so a parallel
        /// `onUpdatePorts` -> `finish` can cancel and drain these connections before `receivePacket`
        /// below runs. `finish()` takes that mutex itself, which is not held at this point.
        fiu_do_on(FailPoints::remote_query_executor_cancel_and_drain_in_receive_window, { finish(); });

        Packet packet;
        {
            /// Non-CPU wait for the remote side: park the CPU lease while blocked
            CPULeaseParkGuard cpu_park;
            packet = connections->receivePacket();
        }

        LockAndBlocker lock(was_cancelled_mutex);
        if (was_cancelled)
            return ReadResult(Block());

        auto anything = processPacket(std::move(packet));

        if (anything.getType() == ReadResult::Type::Data || anything.getType() == ReadResult::Type::ParallelReplicasToken)
            return anything;
    }
}

RemoteQueryExecutor::ReadResult RemoteQueryExecutor::readAsync()
{
#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// Failing to build the read context, or a local failure while processing this fragment's packets
    /// on the consumer thread, is this fragment's failure: record it on the span instead of letting
    /// the destructor mark it cancelled. Declared outside the retry loop: a network error that is
    /// retried (`distributed_query_retries`) is not a failure.
    SCOPE_FAIL({ failFragmentSpan(); });
#endif

    while (true)
    {
        try
        {
            return readAsyncImpl();
        }
        catch (const Exception & e)
        {
            if (!tryPrepareRetryAfterNetworkError(e))
                throw;

#if defined(OS_LINUX) || defined(OS_DARWIN)
            /// Wait for the retry interval without blocking the thread, see `startRetryBackoff`.
            if (int backoff_fd = startRetryBackoff(); backoff_fd >= 0)
                return ReadResult(backoff_fd);
#else
            waitBeforeRetry();
#endif
        }
    }
}

RemoteQueryExecutor::ReadResult RemoteQueryExecutor::readAsyncImpl()
{
#if defined(OS_LINUX) || defined(OS_DARWIN)
    {
        LockAndBlocker lock(was_cancelled_mutex);
        if (was_cancelled)
            return ReadResult(Block());

        /// The retry interval after a network error has not elapsed yet.
        if (int backoff_fd = getPendingRetryBackoffDescriptor(); backoff_fd >= 0)
            return ReadResult(backoff_fd);
    }

    if (!read_context)
    {
        LockAndBlocker lock(was_cancelled_mutex);
        if (was_cancelled)
            return ReadResult(Block());

        /// The query was sent synchronously (async_query_sending_for_remote = 0), so the fragment
        /// span is already open: the read context fiber runs inside it.
        read_context = std::make_unique<ReadContext>(
            *this, /*suspend_when_query_sent*/ false, read_packet_type_separately, fragment_trace_context);
    }

    while (true)
    {
        LockAndBlocker lock(was_cancelled_mutex);
        if (was_cancelled)
            return ReadResult(Block());

        if (packet_in_progress)
        {
            chassert(read_context->readPacketTypeSeparately());
            chassert(read_context->hasReadTillPacketType());

            /// packet type is handled already, read and parse packet itself
            if (!read_context->hasReadPacket() && !read_context->read())
                return ReadResult(read_context->getFileDescriptor());

            packet_in_progress = false;
            auto read_result = processPacket(read_context->getPacket());
            if (read_result.getType() == ReadResult::Type::Data || read_result.getType() == ReadResult::Type::ParallelReplicasToken)
                return read_result;
        }

        read_context->resume();

        const bool replica_unavailable = isReplicaUnavailable();
        if (replica_unavailable || shouldSkipUnavailableShard())
        {
            /// We need to tell the coordinator not to wait for this replica.
            /// But at this point it may lead to an incomplete result set, because
            /// this replica committed to read some part of there data and then died.
            if (extension && extension->parallel_reading_coordinator)
            {
                chassert(extension->parallel_reading_coordinator);
                extension->parallel_reading_coordinator->markReplicaAsUnavailable(extension->replica_info->number_of_current_replica);
            }

            /// Same split as in sendQueryUnlocked: only the `skip_unavailable_shards` case is
            /// a tolerated fragment failure; an unavailable parallel replica is reassigned.
            if (replica_unavailable)
                finishFragmentSpanForUnavailableReplica();
            else
            {
                finishFragmentSpanForSkippedShard("Shard is unavailable: lost all replica connections (skipped because of `skip_unavailable_shards`)");
                reportShardSkipped();
            }
            return ReadResult(Block());
        }

        /// Check if packet is not ready yet.
        if (read_context->isInProgress())
            return ReadResult(read_context->getFileDescriptor());

        /// if reading separately packet header and body enabled, try to read packet itself this time
        if (read_context->readPacketTypeSeparately() && !read_context->hasReadPacket() && !read_context->read())
            return ReadResult(read_context->getFileDescriptor());

        auto read_result = processPacket(read_context->getPacket());
        if (read_result.getType() == ReadResult::Type::Data || read_result.getType() == ReadResult::Type::ParallelReplicasToken)
            return read_result;
    }
#else
    return readImpl();
#endif
}

void RemoteQueryExecutor::enableQueryRetries()
{
    /// While a retry is possible, the progress of the remote server is deferred (see `mayRetryAfterNetworkError`),
    /// and the quotas on the rows and bytes to read are charged on the initiator only when that progress is reported.
    /// The remote servers could read far beyond the quota, which is global across the shards, before it is noticed.
    /// The quota is more important than the retries.
    if (auto quota = context->getQuota(); quota && (quota->hasLimit(QuotaType::READ_ROWS) || quota->hasLimit(QuotaType::READ_BYTES)))
        return;

    allow_query_retry = true;
}

bool RemoteQueryExecutor::mayRetryAfterNetworkError() const
{
    if (!allow_query_retry)
        return false;

    /// The connections for the retry are reacquired from the failover pool, and the failed replica
    /// is penalized there; without a pool (e.g. a single preestablished connection) a retry is impossible.
    if (!failover_pool)
        return false;

    /// An exception received from a remote server in a packet means that the query failed there,
    /// not that the connection is broken.
    if (hasThrownException())
        return false;

    /// After a part of the result has been received, re-sending the query would duplicate data in the result.
    if (got_data_from_replica)
        return false;

    /// The same for the final statistics of the query: they are accumulated by `RemoteSource`,
    /// so a retry would count the numbers of the failed attempt twice.
    if (got_final_metadata_from_replica)
        return false;

    /// Queries with parallel replicas and queries of cluster functions distribute work between replicas
    /// dynamically, and the work that was already assigned to the failed replica would be lost after a retry.
    if (extension || task_iterator)
        return false;

    /// With `PoolMode::GET_MANY` (offset parallel replicas) one executor owns several replicas, each
    /// executing its own slice of the query. One replica may finish (flushing the deferred progress
    /// of the whole executor) before another replica fails, and a retry would re-send every slice,
    /// so the finished replica's work would be replayed and counted twice.
    if (pool_mode != PoolMode::GET_ONE)
        return false;

    /// While a retry is possible, the progress of the remote server is deferred, so the initiator would
    /// see no rows read until the first block of the result. The minimum execution speed and the limits
    /// on the number of rows and bytes to read are checked on the initiator against these counters:
    /// the former would fail with `TOO_SLOW` a query whose remote server is making enough progress, and
    /// the latter would not stop the remote servers whose combined reading exceeds the limit (each of them
    /// may stay below it individually) until the first result arrives. The checks are more important
    /// than the retries.
    const auto & settings = context->getSettingsRef();
    if (settings[Setting::min_execution_speed] != 0 || settings[Setting::min_execution_speed_bytes] != 0
        || settings[Setting::max_rows_to_read] != 0 || settings[Setting::max_bytes_to_read] != 0)
        return false;

    return network_error_retries_count < settings[Setting::distributed_query_retries];
}

void RemoteQueryExecutor::flushDeferredProgress()
{
    if (deferred_progress.empty())
        return;

    if (progress_callback)
        progress_callback(deferred_progress);
    deferred_progress.reset();
}

void RemoteQueryExecutor::finishRetryWindow()
{
    got_final_metadata_from_replica = true;
    flushDeferredProgress();
}

bool RemoteQueryExecutor::tryPrepareRetryAfterNetworkError(const Exception & e)
{
    /// `ATTEMPT_TO_READ_AFTER_EOF` is what reading from the connection throws when the remote server
    /// is stopped or killed: the socket is closed on the remote side and the read hits EOF.
    if (e.code() != ErrorCodes::NETWORK_ERROR && e.code() != ErrorCodes::SOCKET_TIMEOUT
        && e.code() != ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF)
        return false;

    {
        /// The eligibility is checked under the same lock as the reset below: a concurrent `finish`
        /// (e.g. when another shard satisfies a `LIMIT`) may drain the connections and update
        /// the state checked by `mayRetryAfterNetworkError` (e.g. `got_exception_from_replica`).
        LockAndBlocker lock(was_cancelled_mutex);

        /// The executor is finished or cancelled concurrently: nothing is going to read the result of a retry.
        if (was_cancelled || finished)
            return false;

        if (!mayRetryAfterNetworkError())
            return false;

        ++network_error_retries_count;

        LOG_WARNING(
            log,
            "Query failed with a network error, will retry ({}/{}): {}",
            network_error_retries_count,
            context->getSettingsRef()[Setting::distributed_query_retries].value,
            e.displayText());

#if defined(OS_LINUX) || defined(OS_DARWIN)
        /// Unwind the I/O coroutine first, while the connections and their sockets are still alive.
        /// A `SOCKET_TIMEOUT` thrown by `RemoteQueryExecutorReadContext::checkTimeout` leaves it suspended
        /// in the middle of sending or receiving: it may hold the `cancel_mutex` of the connections
        /// (taken by `getFailedReplicaAddresses` below) or reference the socket that `disconnect` destroys.
        /// The drain is skipped: the connections are disconnected anyway, and it could wait for the whole timeout.
        if (read_context)
        {
            read_context->skipDrainOnCancel();
            read_context->cancel();
            read_context.reset();
        }
        packet_in_progress = false;
#endif

        if (connections)
        {
            /// Penalize the replica that failed mid-query in the pool, so that other queries prefer
            /// another replica, and remember it, so that the retry tries it last (see below).
            /// The connection failures during establishment are already counted by the pool itself.
            bool new_failed_replica = false;
            for (const auto & address : connections->getFailedReplicaAddresses())
            {
                if (auto index = failover_pool->incrementErrorCount(address.host, address.port))
                {
                    if (std::find(failed_replica_indices.begin(), failed_replica_indices.end(), *index) == failed_replica_indices.end())
                    {
                        failed_replica_indices.push_back(*index);
                        new_failed_replica = true;
                    }
                }
            }

            /// The error count in the pool alone is not enough for the retry to go to another replica:
            /// the pool ignores up to `distributed_replica_max_ignored_errors` errors when it orders
            /// the replicas, and a deterministic `load_balancing` policy (e.g. `in_order`) would choose
            /// the failed replica again. So the retry gives the failed replicas the lowest priority among
            /// the replicas with the same error count and `priority` in the configuration. It still goes
            /// to a failed replica if there is no other.
            if (new_failed_replica)
            {
                auto base_priority_func = priority_func ? priority_func : failover_pool->makeGetPriorityFunc(context->getSettingsRef());
                priority_func = [base_priority_func, failed = failed_replica_indices](size_t index) -> Priority
                {
                    if (std::find(failed.begin(), failed.end(), index) != failed.end())
                        return Priority{std::numeric_limits<Priority::Value>::max()};
                    /// `GetPriorityForLoadBalancing::getPriorityFunc` returns an empty function for
                    /// `load_balancing = 'random'`: all replicas have the same priority then.
                    if (!base_priority_func)
                        return Priority{};
                    return base_priority_func(index);
                };
            }

            connections->disconnect();

            /// Destroy the failed connections before the next attempt reacquires them: `HedgedConnections`
            /// keeps the pool entries of its replicas after `disconnect`, and with a small
            /// `distributed_connections_pool_size` the retry would wait for a slot held by its own failed attempt.
            connections.reset();
        }

        /// Make the next read attempt re-establish the connections and re-send the query.
        established = false;
        sent_query = false;
        finished = false;
    }

    FailPointInjection::pauseFailPoint(FailPoints::remote_query_executor_prepare_retry_pause);
    return true;
}

void RemoteQueryExecutor::waitBeforeRetry()
{
    /// Wait before the retry, but wake up as soon as the executor is cancelled (`tryCancel` notifies),
    /// e.g. when a `LIMIT` is satisfied by another shard or the user cancels the query, so a terminal
    /// executor does not have to wait out the whole retry interval.
    const auto retry_interval = std::chrono::milliseconds(
        context->getSettingsRef()[Setting::distributed_query_retry_interval_ms].totalMilliseconds());
    LockAndOverCommitTrackerBlocker<UniqueLock, std::mutex> lock(was_cancelled_mutex);
    retry_backoff_cv.wait_for(
        lock.getUnderlyingLock().getUnderlyingLock(),
        retry_interval,
        [this] { return TSA_SUPPRESS_WARNING_FOR_READ(was_cancelled); });
}

#if defined(OS_LINUX) || defined(OS_DARWIN)
int RemoteQueryExecutor::startRetryBackoff()
{
    const auto retry_interval = std::chrono::milliseconds(
        context->getSettingsRef()[Setting::distributed_query_retry_interval_ms].totalMilliseconds());

    LockAndBlocker lock(was_cancelled_mutex);
    if (was_cancelled || retry_interval.count() <= 0)
        return -1;

    if (!retry_backoff_timer)
        retry_backoff_timer = std::make_unique<TimerDescriptor>();

    retry_backoff_deadline = std::chrono::steady_clock::now() + retry_interval;
    retry_backoff_timer->setRelative(static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(retry_interval).count()));
    retry_backoff_armed = true;
    return retry_backoff_timer->getDescriptor();
}

int RemoteQueryExecutor::getPendingRetryBackoffDescriptor()
{
    if (!retry_backoff_armed)
        return -1;

    /// The timer may fire early only on cancellation, which is checked by the callers before.
    if (std::chrono::steady_clock::now() < retry_backoff_deadline)
        return retry_backoff_timer->getDescriptor();

    (*retry_backoff_timer).reset(); /// Disarm the timer itself, not the pointer.
    retry_backoff_armed = false;
    return -1;
}
#endif

void RemoteQueryExecutor::throwIfColumnLessResultFromOldServer() const
{
    /// The result of the remote query has no columns, so its rows can travel only as the row count of
    /// a column-less block. An older server drops such blocks instead, and the rows of its part of the
    /// result would be lost silently. Every replica that contributes to the result answers at least with
    /// the end of its data and of the stream, so checking the sender of each block of rows, of the last
    /// block of each replica and of each `EndOfStream` packet refuses such a query. Only the sender
    /// matters: with hedged requests, a losing replica is cancelled and sends nothing more, so an old one
    /// must not fail the query that a newer replica answers.
    /// An older server's result can also have no columns where this server expects one, such as a
    /// marker column it does not plan; such a replica then sends no block with columns.
    ///
    /// Only an intermediate result can have rows and no columns: at `Complete` a result always has columns,
    /// and a statement without a result, such as an `INSERT SELECT` sent to the shards, has no rows to lose.
    if (header && (header->columns() == 0 || !connections->hasColumnsFromSenderOfLastPacket())
        && stage != QueryProcessingStage::Complete
        && connections->getServerRevisionOfLastPacket() < DBMS_MIN_REVISION_WITH_COLUMN_LESS_BLOCK_ROW_COUNT)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The result of the query sent to {} has no columns, and its rows cannot be received from a server "
            "that speaks protocol revision {}: that requires revision {}. Upgrade the remote server",
            connections->dumpAddresses(),
            connections->getServerRevisionOfLastPacket(),
            DBMS_MIN_REVISION_WITH_COLUMN_LESS_BLOCK_ROW_COUNT);
}

RemoteQueryExecutor::ReadResult RemoteQueryExecutor::processPacket(Packet packet)
{
    switch (packet.type)
    {
        case Protocol::Server::MergeTreeReadTaskRequest:
            chassert(packet.request.has_value());
            processMergeTreeReadTaskRequest(packet.request.value());
            return ReadResult(ReadResult::Type::ParallelReplicasToken);

        case Protocol::Server::MergeTreeAllRangesAnnouncement:
            chassert(packet.announcement.has_value());
            processMergeTreeInitialReadAnnouncement(packet.announcement.value());
            return ReadResult(ReadResult::Type::ParallelReplicasToken);

        case Protocol::Server::ReadTaskRequest:
            processReadTaskRequest();
            break;
        case Protocol::Server::PartUUIDs:
            LOG_WARNING(
                log,
                "The remote server has sent no longer supported packet (Server::PartUUIDs). allow_experimental_query_deduplication feature "
                "has been deprecated. Consider upgrading the remote server ({})",
                connections->dumpAddresses());
            break;
        case Protocol::Server::Data:
            /// Note: `packet.block.rows() > 0` means it's a header block.
            /// We can actually return it, and the first call to RemoteQueryExecutor::read
            /// will return earlier. We should consider doing it.

            /// The sender is not checked for a header - a block with columns and no rows: with hedged
            /// requests a replica becomes the sender of the data only with its first block of rows, so the
            /// header of an older replica must not fail the query that a newer replica can still answer.
            /// It is checked for a block of rows, and for the block with neither columns nor rows that
            /// ends the data of a replica: unlike at `EndOfStream`, its connection is still known then.
            if (packet.block.rows() > 0 || packet.block.empty())
                throwIfColumnLessResultFromOldServer();

            if (!packet.block.empty() && (packet.block.rows() > 0))
            {
                /// A server of an older revision numbers the two-level buckets by another hash of the key (see
                /// `DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD`). Two-level aggregation is
                /// disabled for it, but it still sends numbered buckets when its aggregation spills to disk. Such
                /// a block is taken as a single-level one, and this server splits it into buckets itself.
                if (packet.block.info.bucket_num >= 0
                    && connections->getServerRevisionOfLastPacket() < DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD)
                {
                    packet.block.info.bucket_num = -1;
                    packet.block.info.out_of_order_buckets.clear();
                }

                got_data_from_replica = true;
                /// A retry is no longer possible: the deferred progress can be reported.
                flushDeferredProgress();
                return ReadResult(adaptBlock(std::move(packet.block)));
            }
            break;  /// If the block is empty - we will receive other packets before EndOfStream.

        case Protocol::Server::Exception:
            got_exception_from_replica = true;
            /// A retry is no longer possible, and the work reported by the deferred progress
            /// was really done by the remote server.
            flushDeferredProgress();

            if (skipParallelReplicaThatCannotReadTable(*packet.exception))
                return ReadResult(Block{});

            if (shouldIgnoreShardException(packet.exception->code()))
            {
                if (log)
                    LOG_ERROR(log,
                        "Ignoring exception from connection(s) {} due to `skip_unavailable_shards_mode` setting: {}",
                        connections->dumpAddresses(),
                        packet.exception->displayText());

                /// The server terminated the query with this exception and will not send `EndOfStream`,
                /// so mark the executor finished to signal end of data.
                finished = true;
                finishFragmentSpanForSkippedShard(packet.exception->message());
                reportShardSkipped();
                return ReadResult(Block{});
            }

            finishFragmentSpan(OpenTelemetry::SpanStatus::ERROR, packet.exception->message());
            packet.exception->rethrow();
            break;

        case Protocol::Server::EndOfStream:
            /// An older server sends neither the header block nor the rows of a result with no columns,
            /// so the end of the stream can be the first packet of the query.
            throwIfColumnLessResultFromOldServer();

            /// The query has completed on the remote server, so its progress must be reported
            /// even if it has not returned any data (a retry is no longer possible).
            flushDeferredProgress();
            if (!connections->hasActiveConnections())
            {
                finished = true;
                finishFragmentSpan(OpenTelemetry::SpanStatus::OK);
                /// TODO: Replace with Type::Finished
                return ReadResult(Block{});
            }
            break;

        case Protocol::Server::Progress:
            /** We use the progress from a remote server.
              * We also include in ProcessList,
              * and we use it to check
              * constraints (for example, the minimum speed of query execution)
              * and quotas (for example, the number of lines to read).
              */
            if (mayRetryAfterNetworkError())
            {
                /// While a retry after a network error is still possible, defer the progress:
                /// a retry would replay the same work, and reporting it twice would double-count
                /// rows and bytes in the read limits and quotas.
                deferred_progress.incrementPiecewiseAtomically(packet.progress);
            }
            else if (progress_callback)
                progress_callback(packet.progress);
            break;

        case Protocol::Server::ProfileInfo:
            /// This packet is a part of the suffix of a completed query, so a retry is no longer
            /// possible: `RemoteSource` accumulates the statistics, and a second execution would
            /// add them for the second time.
            finishRetryWindow();
            /// Use own (client-side) info about read bytes, it is more correct info than server-side one.
            if (profile_info_callback)
                profile_info_callback(packet.profile_info);
            break;

        case Protocol::Server::Totals:
            /// Also a part of the suffix of a completed query, see `Protocol::Server::ProfileInfo`.
            finishRetryWindow();
            totals = std::move(packet.block);
            if (!totals.empty())
                totals = adaptBlock(std::move(totals));
            break;

        case Protocol::Server::Extremes:
            /// Also a part of the suffix of a completed query, see `Protocol::Server::ProfileInfo`.
            finishRetryWindow();

            /// Extremes are two rows: the minimums and the maximums. Everything that takes them further
            /// (an output format, or a client of this server with its own output format) relies on it,
            /// so a block with another number of rows must not get past this point.
            if (!packet.block.empty() && packet.block.rows() != 2)
                throw Exception(
                    ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "Received extremes with {} rows instead of 2 from one of the following replicas: {}",
                    packet.block.rows(),
                    connections->dumpAddresses());

            extremes = std::move(packet.block);
            if (!extremes.empty())
                extremes = adaptBlock(std::move(extremes));
            break;

        case Protocol::Server::Log:
            /// Pass logs from remote server to client
            if (auto log_queue = CurrentThread::getInternalTextLogsQueue())
                log_queue->pushBlock(std::move(packet.block));
            break;

        case Protocol::Server::ProfileEvents:
            processProfileEventsPacket(std::move(packet.block));
            break;

        case Protocol::Server::TimezoneUpdate:
            break;

        default:
            got_unknown_packet_from_replica = true;
            throw Exception(
                ErrorCodes::UNKNOWN_PACKET_FROM_SERVER,
                "Unknown packet {} from one of the following replicas: {}",
                packet.type,
                connections->dumpAddresses());
    }

    return ReadResult(ReadResult::Type::Nothing);
}

void RemoteQueryExecutor::processProfileEventsPacket(Block block)
{
    /// The local counters of the query do not include what the remote servers do for it, so their
    /// reports are collected for the quotas over profile events, which are charged at the end of the
    /// query with both. They are collected regardless of whether such limits govern the query now:
    /// a limit installed by `ALTER QUOTA` while the query runs applies to the whole query at its end,
    /// and the reports received before that could not be reconstructed.
    if (auto process_list_elem = context->getProcessListElementSafe())
        process_list_elem->addRemoteProfileEvents(block);

    /// When this server executes a part of a query for another server, the read progress of the remote
    /// server is already in the local `SelectedRows` / `SelectedBytes` (see `ReadProgressCallback`), which
    /// are reported to the initiator together with the forwarded packet. The initiator of a distributed
    /// `SELECT` skips these two in the reports anyway, but the initiator of a distributed `INSERT` takes
    /// them from the reports (e.g. for a materialized view reading from `remote`), so it would count them
    /// twice if they were forwarded.
    if (context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY)
    {
        UInt64 selected_rows = std::numeric_limits<UInt64>::max();
        UInt64 selected_bytes = std::numeric_limits<UInt64>::max();
        ProfileEvents::subtractIncrements(block, ProfileEvents::SelectedRows, selected_rows);
        ProfileEvents::subtractIncrements(block, ProfileEvents::SelectedBytes, selected_bytes);
    }

    if (profile_events_callback)
        profile_events_callback(block);

    /// Pass profile events from remote server to client
    if (auto profile_queue = CurrentThread::getInternalProfileEventsQueue())
        if (!profile_queue->emplace(std::move(block)))
            throw Exception(ErrorCodes::SYSTEM_ERROR, "Could not push into profile queue");
}

void RemoteQueryExecutor::processReadTaskRequest()
{
    /// A ReadTaskRequest arrives only from a worker running a cluster table function or object storage
    /// source with distributed reads. Serving it needs a task iterator, which only the legitimate
    /// dispatch paths install; its absence means the source was reached through an outer distribution.
    if (!extension)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "A cluster table function (s3Cluster, urlCluster, fileCluster, ...) cannot be nested inside "
            "another distributed query");

    if (!extension->task_iterator)
    {
        if (extension->parallel_reading_coordinator)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "A cluster table function or object storage cluster source cannot use distributed "
                "processing inside a query that runs with parallel replicas");

        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Received a cluster function read task request, but the query executor has neither a task "
            "iterator nor a parallel replicas coordinator");
    }

    if (!extension->replica_info)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Replica info is not initialized");

    ProfileEvents::increment(ProfileEvents::ReadTaskRequestsReceived);

    auto response = (*extension->task_iterator)(extension->replica_info->number_of_current_replica, stop_waiting_for_read_task);
    connections->sendClusterFunctionReadTaskResponse(*response);
}

void RemoteQueryExecutor::processMergeTreeReadTaskRequest(ParallelReadRequest request)
{
    if (!extension || !extension->parallel_reading_coordinator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Coordinator for parallel reading from replicas is not initialized");

    ProfileEvents::increment(ProfileEvents::MergeTreeReadTaskRequestsReceived);
    auto response = extension->parallel_reading_coordinator->handleRequest(std::move(request));
    connections->sendMergeTreeReadTaskResponse(response);
}

void RemoteQueryExecutor::processMergeTreeInitialReadAnnouncement(InitialAllRangesAnnouncement announcement)
{
    if (!extension || !extension->parallel_reading_coordinator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Coordinator for parallel reading from replicas is not initialized");

    /// Followers only block on the response when they actually need it (in-order modes pin
    /// per-split parts via the response). In `Default` mode the caller needs it only when it asks
    /// for the analyzed ranges, otherwise the round-trip would be pure overhead — skip it on both sides.
    const bool send_response = announcement.mode != CoordinationMode::Default || announcement.wants_analyzed_ranges;

    announcement_received = true;

    auto response = extension->parallel_reading_coordinator->handleInitialAllRangesAnnouncement(std::move(announcement));
    if (send_response)
        connections->sendMergeTreeAllRangesAnnouncementResponse(response);
}

void RemoteQueryExecutor::finish()
{
    stop_waiting_for_read_task = true;
    {
        std::lock_guard gate(finish_gate_mutex);
        ++finish_in_progress;
    }
    /// Declared before `guard` so the decrement runs after `was_cancelled_mutex` is released: the gate
    /// must never be taken while that mutex is held.
    SCOPE_EXIT({ std::lock_guard gate(finish_gate_mutex); --finish_in_progress; });

    /// An exception thrown while cancelling or draining the connections is this fragment's failure.
    SCOPE_FAIL({ failFragmentSpan(); });
    LockAndBlocker guard(was_cancelled_mutex);

    finishUnlocked();

    /// The executor is done with the fragment. A full delivery was already recorded as OK at
    /// `EndOfStream` (and a failure as ERROR), so a span still open here belongs to a fragment the
    /// initiator stopped reading from before its end, e.g. once a `LIMIT` was satisfied.
    finishFragmentSpanCancelled("limit");
}

void RemoteQueryExecutor::finishUnlocked()
{
    flushDeferredProgress();
    /** If one of:
      * - nothing started to do;
      * - received all packets before EndOfStream;
      * - received exception from one replica;
      * - received an unknown packet from one replica;
      * then you do not need to read anything.
      */
    if (!isQueryPending() || hasThrownException() || was_cancelled)
    {
        /// If the query was never sent there is nothing to drain, but we must still mark the
        /// executor as finished. Otherwise a RemoteSource whose output is closed before it sends
        /// its query (e.g. an empty-build ANY INNER JOIN that short-circuits the probe side) keeps
        /// re-entering its drain path via prepare()/work() and spins forever, because isFinished()
        /// never becomes true.
        if (!sent_query)
        {
            /// Mark the executor cancelled, not just finished. `RemoteSource::work()` may
            /// already be queued for execution (its `prepare()` ran before the output port was
            /// closed), and both `sendQuery` and `sendQueryAsync` gate only on `was_cancelled` -
            /// never on `finished`. Without this the query is still sent after we declared the
            /// executor finished, and nothing releases it afterwards: `finish()` returns early
            /// from here on, and the destructor's `isQueryPending()` is false because `finished`
            /// is set, so the connection is returned to the pool without a `Cancel` packet and
            /// without a disconnect. A parallel-replicas follower is then left blocked in
            /// `receivePartitionMergeTreeReadTaskResponse` for the whole `receive_timeout`,
            /// holding the table's shared lock and stalling a subsequent `DROP TABLE` (#109265).
            /// Also covers a concurrent `tryPrepareRetryAfterNetworkError` that cleared `sent_query`
            /// and is waiting to re-send: `tryCancel` sets `was_cancelled` so the waking `read()`
            /// returns empty instead of calling `sendQuery` again (`sendCancel` is skipped when
            /// `!sent_query`).
            /// No query was sent, so there is no packet in flight to wait for; keep the drain behavior
            /// of the other cancellations of `finish` (it is skipped only for parallel replicas, see `tryCancel`).
            tryCancel("Cancelling query because finish() was called before the query was (re-)sent", /* wait_for_packet_in_flight= */ true);
            finished = true;
        }
        else if (was_cancelled && !finished && connections)
        {
            /// The query was already cancelled (e.g. concurrently from the pipeline) but its
            /// connections may still hold undelivered packets - the server keeps sending the data,
            /// `ProfileInfo` and `EndOfStream` that were produced before it observed the cancel.
            /// We do not drain them here after cancellation, because the read side may already be
            /// torn down and reading from it could throw or crash (see #95466). But such connections
            /// must not be returned to the connection pool in this out-of-sync state - otherwise the
            /// next user of the connection would read a stale packet during establishment, failing
            /// with "Unexpected packet from server (expected TablesStatusResponse, got ProfileInfo)"
            /// (see #93018). So disconnect them, forcing a clean reconnect on reuse. This mirrors the
            /// cleanup done in the destructor, but performs it eagerly so it cannot be skipped if
            /// `finished` later becomes true through another path.
            connections->disconnect();
            finished = true;
        }
        return;
    }

    /// To make sure finish is only called once
    SCOPE_EXIT({ finished = true; });

    /** If you have not read all the data yet, but they are no longer needed.
      * This may be due to the fact that the data is sufficient (for example, when using LIMIT).
      */

    /// Send the request to abort the execution of the request, if not already sent.
    tryCancel("Cancelling query because enough data has been read", /* wait_for_packet_in_flight= */ true);

    /// If connections weren't created yet, query wasn't sent or was already finished, nothing to do.
    if (!connections || !sent_query || finished)
        return;

    /// `tryCancel` above may have torn the read side down without draining the packet that was in
    /// flight. The loop below reads from those same connections, and reading from a canceled buffer
    /// aborts ("ReadBuffer is canceled. Can't read from it."). Disconnect instead of draining, exactly
    /// as the already-cancelled branch above does and for the same reasons: the read side may be gone
    /// (#95466), and an out-of-sync connection must not go back to the pool (#93018). `SCOPE_EXIT`
    /// marks the executor finished on the way out.
    if (drain_was_skipped)
    {
        connections->disconnect();
        return;
    }

    /// This thread holds `was_cancelled_mutex` across the blocking drain below, which is the state in
    /// which `cancel` must return instead of waiting for that mutex. Injected on this thread rather
    /// than parking it for an outside cancel: `finish` runs from `RemoteSource::work`.
    fiu_do_on(FailPoints::remote_query_executor_cancel_in_finish_drain, { cancel(); });

    /// Get the remaining packets so that there is no out of sync in the connections to the replicas.
    /// We do this manually instead of calling drain() because we want to process Log, ProfileEvents and Progress
    /// packets that had been sent before the connection is fully finished in order to have final statistics of what
    /// was executed in the remote queries
    while (connections->hasActiveConnections() && !finished)
    {
        Packet packet = connections->receivePacket();

        switch (packet.type)
        {
            case Protocol::Server::EndOfStream:
                finished = true;
                break;

            case Protocol::Server::Exception:
                got_exception_from_replica = true;

                if (skipParallelReplicaThatCannotReadTable(*packet.exception))
                    break;

                if (shouldIgnoreShardException(packet.exception->code()))
                {
                    if (log)
                        LOG_ERROR(log,
                            "Ignoring exception from connection(s) {} due to `skip_unavailable_shards_mode` setting: {}",
                            connections->dumpAddresses(),
                            packet.exception->displayText());

                    /// The server terminated the query with this exception.
                    /// Record it before `finish` closes the span as cancelled: the first outcome wins.
                    finished = true;
                    finishFragmentSpanForSkippedShard(packet.exception->message());
                    reportShardSkipped();
                    break;
                }

                packet.exception->rethrow();
                break;

            case Protocol::Server::Log:
                /// Pass logs from remote server to client
                if (auto log_queue = CurrentThread::getInternalTextLogsQueue())
                    log_queue->pushBlock(std::move(packet.block));
                break;

            case Protocol::Server::ProfileEvents:
                processProfileEventsPacket(std::move(packet.block));
                break;

            case Protocol::Server::ProfileInfo:
                /// Use own (client-side) info about read bytes, it is more correct info than server-side one.
                if (profile_info_callback)
                    profile_info_callback(packet.profile_info);
                break;

            case Protocol::Server::Progress:
                /// The query is being finished, no retry can happen anymore.
                flushDeferredProgress();
                if (progress_callback)
                    progress_callback(packet.progress);
                break;

            default:
                break;
        }
    }
}

void RemoteQueryExecutor::cancel()
{
    stop_waiting_for_read_task = true;
    /// `finish` can hold `was_cancelled_mutex` across an unbounded blocking read, and this runs from a
    /// sweep that must not stall, so it must not wait for that mutex. Taking it while still holding the
    /// gate is what makes the check meaningful: a `finish` that owns it already incremented the counter.
    UniqueLock gate(finish_gate_mutex);
    if (finish_in_progress)
        return;

    /// Failing to deliver the cancel (e.g. over a broken connection) ends the fragment
    /// abnormally: record it as ERROR instead of leaving it as a benign cancel.
    SCOPE_FAIL({ failFragmentSpan(); });
    LockAndBlocker guard(was_cancelled_mutex);
    /// Released before `cancelUnlocked`, whose `tryCancel` does socket writes: holding the gate across
    /// them would make every concurrent `finish` wait for that I/O here instead.
    gate.unlock();
    cancelUnlocked();
}

void RemoteQueryExecutor::cancelUnlocked()
{
    /// Terminal for this executor when cancellation never reaches `finish()` (e.g. `RemoteSource::onCancel`).
    flushDeferredProgress();

    {
        LockAndBlocker lock(external_tables_mutex);

        /// Stop sending external data.
        for (auto & vec : external_tables_data)
            for (auto & elem : vec)
                elem->is_cancelled = true;
    }

    if (finished || hasThrownException())
        return;

    tryCancel("Cancelling query", /* wait_for_packet_in_flight= */ false);
    finishFragmentSpanCancelled("initiator");
}

void RemoteQueryExecutor::sendScalars()
{
    connections->sendScalarsData(scalars);
}

void RemoteQueryExecutor::sendExternalTables()
{
    size_t count = connections->size();

    {
        std::lock_guard lock(external_tables_mutex);

        external_tables_data.clear();
        external_tables_data.reserve(count);

        StreamLocalLimits limits;
        const auto & settings = context->getSettingsRef();
        limits.mode = LimitsMode::LIMITS_TOTAL;
        limits.speed_limits.max_execution_time = settings[Setting::max_execution_time];
        limits.timeout_overflow_mode = settings[Setting::timeout_overflow_mode];
        limits.speed_limits.max_estimated_execution_time = settings[Setting::max_estimated_execution_time];

        for (size_t i = 0; i < count; ++i)
        {
            ExternalTablesData res;
            for (const auto & table : external_tables)
            {
                StoragePtr cur = table.second;
                /// Send only temporary tables with StorageMemory
                auto storage_memory = std::dynamic_pointer_cast<StorageMemory>(cur);
                if (!storage_memory)
                    continue;

                /// Skip sending Materialized CTEs when they are not built.
                /// It is required to be able CTE materialization plan with parallel replicas (avoiding
                /// circular dependency between CTE materialization and parallel replicas external tables.
                auto materialized_cte = storage_memory->getMaterializedCTE();
                if (materialized_cte != nullptr && !materialized_cte->isBuilt())
                {
                    LOG_DEBUG(log, "Skipping sending CTE '{}' because it has not been materialized yet", materialized_cte->cte_name);
                    continue;
                }

                auto data = std::make_unique<ExternalTableData>();
                data->table_name = table.first;
                data->creating_pipe_callback = [cur, limits, my_context = this->context]()
                {
                    SelectQueryInfo query_info;
                    auto metadata_snapshot = cur->getInMemoryMetadataPtr(my_context, false);
                    auto storage_snapshot = cur->getStorageSnapshot(metadata_snapshot, my_context);
                    QueryProcessingStage::Enum read_from_table_stage = cur->getQueryProcessingStage(
                        my_context, QueryProcessingStage::Complete, storage_snapshot, query_info);

                    QueryPlan plan;
                    cur->read(
                        plan,
                        metadata_snapshot->getColumns().getNamesOfPhysical(),
                        storage_snapshot, query_info, my_context,
                        read_from_table_stage, DEFAULT_BLOCK_SIZE, 1);

                    auto builder = plan.buildQueryPipeline(QueryPlanOptimizationSettings(my_context), BuildQueryPipelineSettings(my_context));

                    /// The receiver accepts only the default serialization, while a table that is not filled
                    /// through the insert chain (a materialized CTE) keeps `Sparse` columns.
                    builder->addSimpleTransform([](const SharedHeader & table_header) { return std::make_shared<MaterializingTransform>(table_header); });

                    builder->resize(1);
                    builder->addTransform(std::make_shared<LimitsCheckingTransform>(builder->getSharedHeader(), limits));

                    return builder;
                };

                data->pipe = data->creating_pipe_callback();
                res.emplace_back(std::move(data));
            }
            external_tables_data.push_back(std::move(res));
        }
    }

    connections->sendExternalTablesData(external_tables_data);
}

void RemoteQueryExecutor::tryCancel(const char * reason, bool wait_for_packet_in_flight)
{
    if (was_cancelled)
        return;

    was_cancelled = true;
    /// Wake up a `waitBeforeRetry` waiting before a retry.
    retry_backoff_cv.notify_all();
#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// And an asynchronous reading waiting for `retry_backoff_timer`: fire it right away.
    if (retry_backoff_armed)
        retry_backoff_timer->setRelative(static_cast<uint64_t>(1));
#endif

    /// An explicit cancel disconnects the connections rather than reusing them, so it does not wait for the packet in flight.
    ///
    /// A parallel-replicas follower that has not announced yet is still planning, and the only packet
    /// it owes us is the announcement itself - which is worthless once we are cancelling, because it
    /// exists to let the coordinator assign ranges we are no longer going to assign. Waiting for it
    /// means waiting out that replica's whole planning phase (measured at ~290 ms on TPC-H q22 at
    /// sf=100). Replicas that already announced are drained as before: they may be mid-block.
    ///
    /// Only for a query that reads with parallel replicas. `announcement_received` can only ever be set
    /// by `processMergeTreeInitialReadAnnouncement`, so without this guard every ordinary distributed
    /// query - which never announces - would skip the drain on the normal completion path through
    /// `finish()` too, and hand a connection back to the pool part-way through a packet.
    const bool skip_drain = !wait_for_packet_in_flight || (extension && extension->parallel_reading_coordinator && !announcement_received);

    if (read_context)
    {
        if (skip_drain)
            read_context->skipDrainOnCancel();

        read_context->cancel();
    }

    /// Query could be cancelled during connection creation, query sending or data receiving.
    /// We should send cancel request if connections were already created, query were sent
    /// and remote query is not finished.
    if (connections && sent_query && !finished)
    {
        if (!read_context || !read_context->isCancelSent())
            connections->sendCancel(/* no_wait= */ false);
        LOG_TRACE(log, "({}) {}", connections->dumpAddresses(), reason);
    }

    /// Skipping the drain leaves the socket part-way through a packet, so it must never go back to the
    /// pool. The destructor only disconnects while the query is still pending, and `finish()` marks it
    /// finished right after calling this - so record it and disconnect there unconditionally.
    if (skip_drain)
        drain_was_skipped = true;
}

bool RemoteQueryExecutor::isQueryPending() const
{
    return (sent_query || read_context) && !finished;
}

bool RemoteQueryExecutor::hasThrownException() const
{
    return got_exception_from_replica || got_unknown_packet_from_replica;
}

bool RemoteQueryExecutor::shouldIgnoreShardException(int exception_code) const
{
    if (!skip_unavailable_shards)
        return false;

    /// Never silence `LOGICAL_ERROR` as a shard skip, in any mode: it denotes a programming error
    /// rather than an expected shard failure, so hiding it would mask real bugs (same as for INSERTs).
    if (exception_code == ErrorCodes::LOGICAL_ERROR)
        return false;

    switch (skip_unavailable_shards_mode)
    {
        case SkipUnavailableShardsMode::UNAVAILABLE:
            /// Connection-related failures are skipped while establishing the connection, not here,
            /// so at this point (a server `Exception` packet) this mode ignores nothing.
            return false;
        case SkipUnavailableShardsMode::UNAVAILABLE_OR_TABLE_MISSING:
            return exception_code == ErrorCodes::UNKNOWN_TABLE || exception_code == ErrorCodes::UNKNOWN_DATABASE;
        case SkipUnavailableShardsMode::UNAVAILABLE_OR_EXCEPTION_BEFORE_PROCESSING:
            /// Ignore only an exception that arrived before the shard returned any data; once some data
            /// was returned, an exception means partial results and must not be silently accepted.
            return !got_data_from_replica;
    }
}

bool RemoteQueryExecutor::skipParallelReplicaThatCannotReadTable(const Exception & exception)
{
    if (!extension || !extension->parallel_reading_coordinator || !extension->skip_replica_that_cannot_read_table)
        return false;

    /// A table the replica does not have, or one whose structure differs from the one in the shipped plan, e.g. while an
    /// `ALTER` is applied on one server but not yet on another.
    const bool table_missing = exception.code() == ErrorCodes::UNKNOWN_TABLE || exception.code() == ErrorCodes::UNKNOWN_DATABASE;
    if (!table_missing && exception.code() != ErrorCodes::INCOMPATIBLE_COLUMNS)
        return false;

    /// A replica builds the plan of the query (or deserializes the shipped one) before it reads anything, so a table it
    /// cannot read fails the query there, before it is given ranges to read. It is excluded then like a replica that
    /// cannot be connected to, and the others read its share.
    chassert(extension->replica_info);
    if (!extension->parallel_reading_coordinator->markReplicaAsUnavailableIfUnused(extension->replica_info->number_of_current_replica))
        return false;

    LOG_INFO(log, "Excluded parallel replica {} from the query: {}", connections->dumpAddresses(), exception.message());
    ProfileEvents::increment(
        table_missing ? ProfileEvents::DistributedConnectionMissingTable
                      : ProfileEvents::ParallelReplicasExcludedReplicaWithChangedTableSchema);

    /// The server terminated the query with this exception and will not send `EndOfStream`.
    finished = true;
    finishFragmentSpanForUnavailableReplica();
    return true;
}

void RemoteQueryExecutor::setProgressCallback(ProgressCallback callback)
{
    LockAndBlocker guard(was_cancelled_mutex);

    if (extension && extension->parallel_reading_coordinator)
    {
        if (!extension->replica_info)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Replica info is not initialized");

        extension->parallel_reading_coordinator->setProgressCallback(extension->replica_info->number_of_current_replica, callback);
    }

    progress_callback = std::move(callback);
}

void RemoteQueryExecutor::setProfileInfoCallback(ProfileInfoCallback callback)
{
    LockAndBlocker guard(was_cancelled_mutex);
    profile_info_callback = std::move(callback);
}

void RemoteQueryExecutor::setProfileEventsCallback(ProfileEventsCallback callback)
{
    LockAndBlocker guard(was_cancelled_mutex);
    profile_events_callback = std::move(callback);
}

bool RemoteQueryExecutor::shouldSkipUnavailableShard() const
{
    return context->getSettingsRef()[Setting::skip_unavailable_shards] && (0 == connections->size());
}

bool RemoteQueryExecutor::needToSkipUnavailableShard()
{
    if (!shouldSkipUnavailableShard())
        return false;

    reportShardSkipped();
    return true;
}

void RemoteQueryExecutor::reportShardSkipped()
{
    if (shard_skip_reported)
        return;
    shard_skip_reported = true;

    ProfileEvents::increment(ProfileEvents::DistributedShardsSkipped);

    /// Throws `TOO_MANY_UNAVAILABLE_SHARDS` if the configured `max_skip_unavailable_shards_num` /
    /// `max_skip_unavailable_shards_ratio` limits are exceeded, so the safety bounds apply to every
    /// silently skipped shard regardless of why it was skipped (no connections or an ignored exception).
    if (unavailable_shard_tracker)
        unavailable_shard_tracker->onShardSkipped(got_data_from_replica);
}

bool RemoteQueryExecutor::processParallelReplicaPacketIfAny()
{
#if defined(OS_LINUX) || defined(OS_DARWIN)

    /// There is no read context while the reading waits for the retry interval after a network
    /// error (see `startRetryBackoff`): the descriptor that became ready is the retry timer.
    if (!read_context || !read_context->readPacketTypeSeparately())
        return false;

    OpenTelemetry::SpanHolder span_holder{"RemoteQueryExecutor::processParallelReplicaPacketIfAny"};

    /// Same as in `read` and `readAsync`: a local packet-processing failure on the consumer
    /// thread is this fragment's failure.
    SCOPE_FAIL({ failFragmentSpan(); });
    LockAndBlocker lock(was_cancelled_mutex);
    if (was_cancelled)
        return false;

    // try to read packet type if hasn't read it yet
    if (!read_context->hasReadTillPacketType() && !read_context->read())
        return false;

    packet_in_progress = true;

    const auto packet_type = read_context->getPacketType();
    if (packet_type == Protocol::Server::MergeTreeReadTaskRequest || packet_type == Protocol::Server::MergeTreeAllRangesAnnouncement)
    {
        // try to read packet if hasn't read it yet
        if (!read_context->hasReadPacket() && !read_context->read())
            return false;

        packet_in_progress = false;
        processPacket(read_context->getPacket());
        return true;
    }

#endif

    return false;
}
}
