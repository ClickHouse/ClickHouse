#include <Storages/StorageQueryRunner.h>

#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/DefinerDependencies.h>
#include <Client/ConnectionPool.h>
#include <Client/ConnectionPoolWithFailover.h>
#include <Columns/ColumnString.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <Formats/FormatFactory.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <Storages/QueryRunnerSettings.h>
#include <Storages/StorageFactory.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUT.h>
#include <Common/Exception.h>
#include <Common/LoggingHelpers.h>
#include <Common/QueryScope.h>
#include <Common/SettingsChanges.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/thread_local_rng.h>

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <unordered_set>


namespace CurrentMetrics
{
    extern const Metric QueryRunnerThreads;
    extern const Metric QueryRunnerThreadsActive;
    extern const Metric QueryRunnerThreadsScheduled;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 distributed_connections_pool_size;
    extern const SettingsURI format_avro_schema_registry_url;
    extern const SettingsLoadBalancing load_balancing;
    extern const SettingsString log_comment;
    extern const SettingsBool log_queries;
    extern const SettingsMilliseconds log_queries_min_query_duration_ms;
    extern const SettingsLogQueriesType log_queries_min_type;
    extern const SettingsBool log_query_settings;
}

namespace QueryRunnerSetting
{
    extern const QueryRunnerSettingsString cluster;
    extern const QueryRunnerSettingsUInt64 max_queue_size;
    extern const QueryRunnerSettingsQueryRunnerMode mode;
    extern const QueryRunnerSettingsString shard;
    extern const QueryRunnerSettingsNonZeroUInt64 threads;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_QUERY;
    extern const int NOT_IMPLEMENTED;
    extern const int USER_EXPIRED;
}

namespace
{
    const String QUERY_COLUMN = "query";
    const String DATABASE_COLUMN = "database";
    const String SETTINGS_COLUMN = "settings";

    enum class ShardSelectorKind : uint8_t
    {
        Fixed,
        Random,
        All,
    };

    struct ShardSelector
    {
        ShardSelectorKind kind;
        UInt64 fixed_shard_num;
    };

    ShardSelector parseShardSelector(const String & value)
    {
        if (value == "random")
            return {ShardSelectorKind::Random, 0};
        if (value == "all")
            return {ShardSelectorKind::All, 0};

        UInt64 shard_num = 0;
        if (!tryParse<UInt64>(shard_num, value) || shard_num < 1)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The 'shard' setting of the QueryRunner engine must be a positive integer, 'random' or 'all', got '{}'",
                value);

        return {ShardSelectorKind::Fixed, shard_num};
    }
}

class PrefixLatch
{
public:
    /// Wait for all of [0, next_seq) to retire.
    void waitForAllIssued(const QueryStatusPtr & query_status)
    {
        std::unique_lock l(mutex);
        const UInt64 threshold = next_seq;
        while (!cv.wait_for(l, poll_interval, [&] { return in_progress.empty() || *in_progress.begin() >= threshold; }))
        {
            if (query_status)
            {
                query_status->checkTimeLimit();
            }
        }
    }

    UInt64 issue()
    {
        std::lock_guard l(mutex);
        UInt64 result = next_seq++;
        in_progress.insert(result);
        return result;
    }

    void retire(UInt64 seq)
    {
        {
            std::lock_guard l(mutex);
            in_progress.erase(seq);
        }
        cv.notify_all();
    }

private:
    static constexpr std::chrono::milliseconds poll_interval{100};
    std::mutex mutex;
    std::condition_variable cv;
    UInt64 next_seq = 0;
    std::set<UInt64> in_progress;
};

class CountDownLatch
{
public:
    explicit CountDownLatch(size_t remaining_) : remaining(remaining_) {}

    void countDown()
    {
        {
            std::lock_guard lock(mutex);
            chassert(remaining > 0);
            if (--remaining > 0)
                return;
        }
        cv.notify_all();
    }

    void wait(const QueryStatusPtr & query_status)
    {
        std::unique_lock lock(mutex);
        while (!cv.wait_for(lock, poll_interval, [this] { return remaining == 0; }))
        {
            if (query_status)
            {
                query_status->checkTimeLimit();
            }
        }
    }

private:
    static constexpr std::chrono::milliseconds poll_interval{100};

    std::mutex mutex;
    std::condition_variable cv;
    size_t remaining;
};

class QueryRunnerJobCompletion
{
public:
    QueryRunnerJobCompletion(PrefixLatch & pending_, std::shared_ptr<CountDownLatch> batch_)
        : pending(pending_), batch(std::move(batch_)), seq(pending.issue())
    {
    }

    ~QueryRunnerJobCompletion()
    {
        if (batch)
            batch->countDown();
        pending.retire(seq);
    }

private:
    PrefixLatch & pending;
    const std::shared_ptr<CountDownLatch> batch;
    const UInt64 seq;
};

struct QueryRunnerJob
{
    String query;
    String database;
    SettingsChanges settings_changes;
    ContextPtr context;
    std::shared_ptr<QueryRunnerJobCompletion> completion;
};

/// Used to cancel the remote queries and unblock the dispatcher's workers on shutdown.
/// Cancelling is required because otherwise server shutdown would be blocked on
/// queries being executed on other clusters - arbitrarily long.
class RemoteQueryExecutorRegistry
{
public:
    bool tryAdd(RemoteQueryExecutor * executor)
    {
        std::lock_guard lock(mutex);
        if (finished)
            return false;
        executors.insert(executor);
        return true;
    }

    void remove(RemoteQueryExecutor * executor)
    {
        std::lock_guard lock(mutex);
        executors.erase(executor);
    }

    void cancelAll()
    {
        std::lock_guard lock(mutex);
        finished = true;
        for (auto * executor : executors)
        {
            try
            {
                executor->cancel();
            }
            catch (...)
            {
                tryLogCurrentException(getLogger("QueryRunner"), "Failed to cancel a remote query executor");
            }
        }
    }

private:
    std::mutex mutex;
    bool finished TSA_GUARDED_BY(mutex) = false;
    std::unordered_set<RemoteQueryExecutor *> executors TSA_GUARDED_BY(mutex);
};

class RegisteredRemoteQueryExecutor
{
public:
    template <typename... Args>
    static std::optional<RegisteredRemoteQueryExecutor> tryCreate(RemoteQueryExecutorRegistry & registry, Args &&... args)
    {
        auto executor = std::make_unique<RemoteQueryExecutor>(std::forward<Args>(args)...);
        if (!registry.tryAdd(executor.get()))
            return std::nullopt;
        return RegisteredRemoteQueryExecutor(registry, std::move(executor));
    }

    RegisteredRemoteQueryExecutor(RegisteredRemoteQueryExecutor &&) = default;

    ~RegisteredRemoteQueryExecutor()
    {
        if (executor)
            registry.remove(executor.get());
    }

    RemoteQueryExecutor * operator->() const { return executor.get(); }

private:
    RegisteredRemoteQueryExecutor(RemoteQueryExecutorRegistry & registry_, std::unique_ptr<RemoteQueryExecutor> executor_)
        : registry(registry_), executor(std::move(executor_))
    {
    }

    RemoteQueryExecutorRegistry & registry;
    std::unique_ptr<RemoteQueryExecutor> executor;
};

class QueryRunnerDispatcher : WithContext
{
public:
    QueryRunnerDispatcher(
        ContextPtr global_context_,
        const String & cluster_name_,
        ShardSelector shard_selector_,
        UInt64 num_threads_,
        UInt64 max_queue_size_,
        LoggerPtr log_)
        : WithContext(global_context_)
        , cluster_name(cluster_name_)
        , shard_selector(shard_selector_)
        , max_queue_size(max_queue_size_)
        , log(log_)
        , pool(
              CurrentMetrics::QueryRunnerThreads,
              CurrentMetrics::QueryRunnerThreadsActive,
              CurrentMetrics::QueryRunnerThreadsScheduled,
              num_threads_,
              0,
              num_threads_ + max_queue_size_)
    {
        client_info.client_name = String(client_name);
        client_info.setInitialQuery();
    }

    ContextPtr makeJobContext(const StorageInMemoryMetadata & metadata, const ContextPtr & local_context) const
    {
        auto job_context = Context::createCopy(getContext());
        job_context->setClientInfo(client_info);
        if (const auto & initial_address = local_context->getClientInfo().initial_address)
            job_context->setInitialAddress(*initial_address);

        const auto cluster = cluster_name.empty() ? nullptr : getContext()->getCluster(cluster_name);
        if (cluster)
            local_context->checkAccess(AccessType::READ | AccessType::WRITE, toStringSource(AccessTypeObjects::Source::REMOTE));

        if (cluster && cluster->getSecret().empty())
        {
            job_context->setInitialUserName(local_context->getClientInfo().initial_user);
        }
        else
        {
            switch (metadata.sql_security_type.value_or(SQLSecurityType::INVOKER))
            {
                case SQLSecurityType::INVOKER:
                {
                    const auto user_id = local_context->getUserID();
                    if (!user_id)
                        throw Exception(
                            ErrorCodes::ACCESS_DENIED,
                            "Cannot insert into a QueryRunner table with SQL SECURITY INVOKER without a user.");

                    job_context->setUser(
                        *user_id,
                        local_context->getExternalRoles(),
                        local_context->getAuthenticationGrants(),
                        local_context->getAuthenticationValidUntil());

                    job_context->setCurrentRoles(local_context->getCurrentRoles(), /*check_grants=*/ false);
                    break;
                }

                case SQLSecurityType::DEFINER:
                    chassert(metadata.definer);
                    job_context->setUser(metadata.getDefinerID(local_context));
                    break;

                case SQLSecurityType::NONE:
                    break;
            }
        }

        if (job_context->getUserID())
        {
            const auto user_name = job_context->getUserName();
            job_context->setCurrentUserName(user_name);
            job_context->setInitialUserName(user_name);
        }
        job_context->setAuthenticatedUserName(local_context->getClientInfo().authenticated_user);

        /// The jobs inserted by a query that a query rule produced are generated by the rule, like the
        /// statements nested in it, so the rules are not applied to them again (see
        /// `Context::isRewrittenByQueryRules`). Otherwise a rule rewriting `SELECT 1` into
        /// `INSERT INTO runner SELECT 'SELECT 1', ...` would apply itself to its job without end.
        job_context->setRewrittenByQueryRules(local_context->isRewrittenByQueryRules());

        return job_context;
    }

    void submit(QueryRunnerJob job)
    {
        if (pool.trySchedule(NamedJob{ThreadName::QUERY_RUNNER, [this, scheduled_job = std::move(job)] { runJob(scheduled_job); }}))
            return;

        if (shutdown_called)
            LOG_WARNING(log, "The table is shutting down, discarding the query");
        else
            LOG_ERROR(LogFrequencyLimiter(log, 5), "Cannot schedule the query (max_queue_size = {}), discarding it", max_queue_size);
    }

    PrefixLatch & getPending() { return pending; }

    void waitForAllPending(const QueryStatusPtr & query_status)
    {
        pending.waitForAllIssued(query_status);
    }

    void shutdown()
    {
        if (shutdown_called.exchange(true))
            return;

        pool.finish();
        cluster_executors.cancelAll();
        pool.wait();
    }

private:
    void runJob(const QueryRunnerJob & job)
    {
        setThreadName(ThreadName::QUERY_RUNNER);

        try
        {
            executeJob(job);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to execute a query");
        }
    }

    void executeJob(const QueryRunnerJob & job)
    {
        if (shutdown_called)
            return;

        auto job_context = makeJobQueryContext(job);
        QueryScope query_scope = QueryScope::create(job_context);

        if (cluster_name.empty())
            executeLocally(job, job_context);
        else
            executeOnCluster(job, job_context);
    }

    ContextMutablePtr makeJobQueryContext(const QueryRunnerJob & job) const
    {
        auto job_context = Context::createCopy(job.context);
        job_context->makeQueryContext();

        if (job_context->getUserID())
        {
            /// Fail closed if the authentication method that queued this job has expired between the
            /// insert and now. The synchronous path re-checks per query in
            /// `Session::checkIfUserIsStillValid`; the deferred job has no session, so without this a
            /// token could enqueue work just before expiry and keep executing it afterwards.
            /// `authentication_valid_until` is 0 (no check) in the DEFINER/NONE cases and for an
            /// unrestricted credential.
            if (const time_t authentication_valid_until = job_context->getAuthenticationValidUntil())
            {
                const time_t now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
                if (now > authentication_valid_until)
                    throw Exception(ErrorCodes::USER_EXPIRED, "Authentication method used to submit the deferred query has expired");
            }
        }

        job_context->setCurrentQueryId({});

        if (!job.settings_changes.empty())
        {
            /// In the cluster mode, the settings constraints are checked by the destination cluster.
            if (cluster_name.empty())
                job_context->checkSettingsConstraints(job.settings_changes, SettingSource::QUERY);
            job_context->applySettingsChanges(job.settings_changes);
        }

        /// After the job's settings, so the database explicitly recorded for the job wins over a
        /// `database` setting carried by the job's settings changes; `setCurrentDatabase` mirrors it
        /// back into the setting, keeping the two in sync for `executeQuery`.
        if (cluster_name.empty() && !job.database.empty())
            job_context->setCurrentDatabase(job.database);

        /// In the cluster mode the job is an initial query on the remote server, which does not know that a
        /// query rule generated it, so do not send it any rules (including those of the job's settings).
        if (!cluster_name.empty() && job_context->isRewrittenByQueryRules())
            job_context->setSetting("query_rules", String{});

        /// The engine always discards query results, so there is no point in transferring them over the network.
        job_context->setSetting("discard_query_data", true);

        return job_context;
    }

    void executeLocally(const QueryRunnerJob & job, ContextMutablePtr job_context) const
    {
        /// The job is nested, hence `internal` - which is also what marks these queries with
        /// `is_internal = 1` in `system.query_log`. Its text comes from the user who inserted it,
        /// hence `user_initiated`: without it the access checks of `CREATE` jobs would be skipped, so
        /// a job would not be limited to the privileges of the principal it runs as.
        auto io
            = executeQuery(job.query, job_context, QueryFlags{ .internal = true, .user_initiated = true }).second;
        try
        {
            if (io.pipeline.initialized())
            {
                if (io.pipeline.pulling())
                {
                    PullingPipelineExecutor executor(io.pipeline);
                    Block block;
                    while (executor.pull(block))
                        ;
                }
                else if (io.pipeline.completed())
                {
                    CompletedPipelineExecutor executor(io.pipeline);
                    executor.execute();
                }
                else
                {
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The `QueryRunner` engine does not support this query");
                }
            }
            io.onFinish();
        }
        catch (...)
        {
            io.onException();
            throw;
        }
    }

    ConnectionPoolWithFailoverPtr getPool(UInt64 shard_num, const String & database)
    {
        std::lock_guard lock(pools_mutex);
        if (auto it = pools.find({shard_num, database}); it != pools.end())
            return it->second;

        const auto cluster = getContext()->getCluster(cluster_name);
        const auto & addresses = cluster->getShardsAddresses().at(shard_num - 1);
        const auto & settings = getContext()->getSettingsRef();

        ConnectionPoolPtrs replica_pools;
        replica_pools.reserve(addresses.size());
        for (const auto & address : addresses)
            replica_pools.push_back(ConnectionPoolFactory::instance().get(
                static_cast<unsigned>(settings[Setting::distributed_connections_pool_size]),
                address.host_name,
                address.port,
                database.empty() ? address.default_database : database,
                address.user,
                address.password,
                address.proto_send_chunked,
                address.proto_recv_chunked,
                address.quota_key,
                address.cluster,
                address.cluster_secret,
                String(client_name),
                address.compression,
                address.secure,
                address.bind_host,
                address.priority));

        const auto connection_pool = std::make_shared<ConnectionPoolWithFailover>(std::move(replica_pools), settings[Setting::load_balancing]);
        pools.emplace(std::pair{shard_num, database}, connection_pool);
        return connection_pool;
    }

    void executeOnCluster(const QueryRunnerJob & job, ContextMutablePtr job_context)
    {
        if (shard_selector.kind == ShardSelectorKind::Fixed)
        {
            executeOnShard(shard_selector.fixed_shard_num, job, job_context);
            return;
        }

        const size_t num_shards = getContext()->getCluster(cluster_name)->getShardsInfo().size();
        if (shard_selector.kind == ShardSelectorKind::Random)
        {
            std::uniform_int_distribution<UInt64> distribution(1, num_shards);
            executeOnShard(distribution(thread_local_rng), job, job_context);
            return;
        }

        for (UInt64 shard = 1; shard <= num_shards; ++shard)
        {
            try
            {
                executeOnShard(shard, job, job_context);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to execute a query");
            }
        }
    }

    void executeOnShard(UInt64 shard_num, const QueryRunnerJob & job, ContextMutablePtr job_context)
    {
        const auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(job_context->getSettingsRef());
        auto connection = getPool(shard_num, job.database)->get(timeouts, getContext()->getSettingsRef());

        /// The remote server runs the job as an initial query and applies its binary type encoding settings to the wire,
        /// so this connection reads what the remote writes and writes what the remote reads.
        /// The remote checks the job's Avro schema registry URL against its own allowlist, not against this server's.
        Settings wire_settings = job_context->getSettingsCopy();
        wire_settings[Setting::format_avro_schema_registry_url] = "";
        auto format_settings = getFormatSettings(job_context, wire_settings);
        std::swap(format_settings.native.encode_types_in_binary_format, format_settings.native.decode_types_in_binary_format);
        connection->setFormatSettings(format_settings);

        /// No header: the result of the job is read and thrown away, whatever its structure.
        auto registered = RegisteredRemoteQueryExecutor::tryCreate(cluster_executors, *connection, job.query, SharedHeader{}, job_context);
        if (!registered)
            return;
        auto & executor = *registered;

        const auto query_start_time = std::chrono::system_clock::now();
        Stopwatch watch;

        logClusterQuery(job, job_context, query_start_time, QueryLogElementType::QUERY_START, 0);

        try
        {
            executor->sendQuery(ClientInfo::QueryKind::INITIAL_QUERY);

            while (!executor->readBlock().empty())
                ;

            executor->finish();
        }
        catch (...)
        {
            logClusterQuery(job, job_context, query_start_time, QueryLogElementType::EXCEPTION_WHILE_PROCESSING, watch.elapsedMilliseconds());
            throw;
        }

        if (!executor->isCancelled())
            logClusterQuery(job, job_context, query_start_time, QueryLogElementType::QUERY_FINISH, watch.elapsedMilliseconds());
    }

    void logClusterQuery(
        const QueryRunnerJob & job,
        ContextMutablePtr job_context,
        const std::chrono::system_clock::time_point query_start_time,
        const QueryLogElementType type,
        const UInt64 duration_ms) const
    {
        const auto & settings = job_context->getSettingsRef();
        if (!settings[Setting::log_queries] || type < settings[Setting::log_queries_min_type])
            return;

        const UInt64 min_duration_ms = settings[Setting::log_queries_min_query_duration_ms].totalMilliseconds();
        if (duration_ms < min_duration_ms)
            return;

        auto query_log = getContext()->getQueryLog();
        if (!query_log)
            return;

        const auto event_time = std::chrono::system_clock::now();

        const String query_for_logging = formatQueryForLogging(job.query, settings);

        query_log->add([&](QueryLogElement & element)
        {
            element.type = type;
            element.event_time = timeInSeconds(event_time);
            element.event_time_microseconds = timeInMicroseconds(event_time);
            element.query_start_time = timeInSeconds(query_start_time);
            element.query_start_time_microseconds = timeInMicroseconds(query_start_time);
            element.query_duration_ms = duration_ms;
            element.query = query_for_logging;
            element.current_database = job.database;
            element.log_comment = settings[Setting::log_comment];
            element.client_info = job_context->getClientInfo();
            element.is_internal = true;

            if (settings[Setting::log_query_settings])
                element.query_settings = settings.changedToFlatMap(/* show_secrets */ false);

            if (type == QueryLogElementType::EXCEPTION_WHILE_PROCESSING)
            {
                element.exception_code = getCurrentExceptionCode();
                element.exception = getCurrentExceptionMessage(false);
            }
        });
    }

    static constexpr std::string_view client_name = "QueryRunner";

    const String cluster_name;
    const ShardSelector shard_selector;
    ClientInfo client_info;
    const size_t max_queue_size;
    LoggerPtr log;
    PrefixLatch pending;
    ThreadPool pool;

    std::atomic<bool> shutdown_called = false;

    std::mutex pools_mutex;
    std::map<std::pair<UInt64, String>, ConnectionPoolWithFailoverPtr> pools TSA_GUARDED_BY(pools_mutex);

    RemoteQueryExecutorRegistry cluster_executors;
};


class QueryRunnerSink : public SinkToStorage
{
public:
    QueryRunnerSink(
        SharedHeader header,
        QueryRunnerDispatcher & dispatcher_,
        bool synchronous_,
        ContextPtr job_context_,
        QueryStatusPtr query_status_)
        : SinkToStorage(header)
        , dispatcher(dispatcher_)
        , synchronous(synchronous_)
        , job_context(std::move(job_context_))
        , query_status(std::move(query_status_))
    {
    }

    String getName() const override { return "QueryRunnerSink"; }

    void consume(Chunk & chunk) override
    {
        const size_t rows = chunk.getNumRows();
        if (!rows)
            return;

        const Block block = getHeader().cloneWithColumns(chunk.getColumns());
        const auto get_column = [&](const String & name) -> ColumnPtr
        {
            return block.has(name) ? block.getByName(name).column : nullptr;
        };

        const ColumnPtr query_column = get_column(QUERY_COLUMN);
        const ColumnPtr database_column = get_column(DATABASE_COLUMN);
        const ColumnPtr settings_column = get_column(SETTINGS_COLUMN);

        std::shared_ptr<CountDownLatch> batch;
        if (synchronous)
            batch = std::make_shared<CountDownLatch>(rows);

        for (size_t i = 0; i < rows; ++i)
        {
            QueryRunnerJob job;
            job.query = String(assert_cast<const ColumnString &>(*query_column).getDataAt(i));
            if (database_column)
                job.database = String(assert_cast<const ColumnString &>(*database_column).getDataAt(i));

            if (settings_column)
            {
                Field map_field;
                settings_column->get(i, map_field);
                for (const auto & entry : map_field.safeGet<Map>())
                {
                    const auto & pair = entry.safeGet<Tuple>();
                    job.settings_changes.emplace_back(pair.at(0).safeGet<String>(), pair.at(1));
                }
            }

            job.context = job_context;
            job.completion = std::make_shared<QueryRunnerJobCompletion>(dispatcher.getPending(), batch);

            dispatcher.submit(std::move(job));
        }

        if (batch)
            batch->wait(query_status);
    }

private:
    QueryRunnerDispatcher & dispatcher;
    const bool synchronous;
    ContextPtr job_context;
    QueryStatusPtr query_status;
};


StorageQueryRunner::StorageQueryRunner(
    const StorageID & table_id_,
    ColumnsDescription columns_,
    ConstraintsDescription constraints_,
    const String & comment,
    const ASTPtr & sql_security_,
    const QueryRunnerSettings & settings,
    ContextPtr context_)
    : IStorage(table_id_)
    , WithContext(context_->getGlobalContext())
    , mode(settings[QueryRunnerSetting::mode])
    , log(getLogger("StorageQueryRunner (" + table_id_.getFullTableName() + ")"))
{
    const String & cluster_name = settings[QueryRunnerSetting::cluster];

    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(std::move(columns_));
    storage_metadata.setConstraints(std::move(constraints_));
    storage_metadata.setComment(comment);

    if (sql_security_)
    {
        storage_metadata.setSQLSecurity(sql_security_->as<ASTSQLSecurity &>());

        if (storage_metadata.sql_security_type == SQLSecurityType::DEFINER)
        {
            if (!storage_metadata.definer)
                throw Exception(ErrorCodes::INCORRECT_QUERY,
                    "Cannot resolve DEFINER = CURRENT_USER of {} {} without a current user. "
                    "If the definer is a user named `CURRENT_USER`, quote it in the stored definition",
                    getName(), table_id_.getNameForLogs());
            DefinerDependencies::instance().addDependency(*storage_metadata.definer, table_id_);
        }
    }

    setInMemoryMetadata(storage_metadata);

    dispatcher = std::make_unique<QueryRunnerDispatcher>(
        getContext(),
        cluster_name,
        parseShardSelector(settings[QueryRunnerSetting::shard]),
        settings[QueryRunnerSetting::threads],
        settings[QueryRunnerSetting::max_queue_size],
        log);
}

StorageQueryRunner::~StorageQueryRunner() = default;

void StorageQueryRunner::shutdown(bool /*is_drop*/)
{
    dispatcher->shutdown();
}

void StorageQueryRunner::stopBackgroundWrites()
{
    dispatcher->shutdown();
}

void StorageQueryRunner::waitForQueriesToFinish(const QueryStatusPtr & query_status)
{
    dispatcher->waitForAllPending(query_status);
}

SinkToStoragePtr StorageQueryRunner::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    return std::make_shared<QueryRunnerSink>(
        std::make_shared<const Block>(metadata_snapshot->getSampleBlock()),
        *dispatcher,
        mode == QueryRunnerMode::SYNCHRONOUS,
        dispatcher->makeJobContext(*metadata_snapshot, local_context),
        local_context->getProcessListElement());
}

void StorageQueryRunner::drop()
{
    auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    if (metadata_snapshot->sql_security_type == SQLSecurityType::DEFINER)
        DefinerDependencies::instance().removeDependencies(getStorageID());
}


static void validateColumns(const ColumnsDescription & columns)
{
    bool has_query = false;

    for (const auto & column : columns)
    {
        if (column.default_desc.kind != ColumnDefaultKind::Default)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The '{}' column of a QueryRunner table cannot be {}",
                column.name,
                toString(column.default_desc.kind));

        if (column.name == QUERY_COLUMN)
        {
            if (!isString(column.type))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'query' column of a QueryRunner table must have type String, got {}", column.type->getName());
            has_query = true;
        }
        else if (column.name == DATABASE_COLUMN)
        {
            if (!isString(column.type))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'database' column of a QueryRunner table must have type String, got {}", column.type->getName());
        }
        else if (column.name == SETTINGS_COLUMN)
        {
            const auto * map_type = typeid_cast<const DataTypeMap *>(column.type.get());
            if (!map_type || !isString(removeLowCardinality(map_type->getKeyType())) || !isString(map_type->getValueType()))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'settings' column of a QueryRunner table must have type Map(String, String), got {}", column.type->getName());
        }
        else
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unexpected column '{}': a QueryRunner table allows only the columns "
                "'query String', 'database String', 'settings Map(String, String)'",
                column.name);
        }
    }

    if (!has_query)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A QueryRunner table requires the 'query String' column");
}

/// The cluster mode runs the inserted queries on the hosts of a cluster, like the `remote` table function does.
/// A repeated setting takes its last value, as when the settings are loaded.
static AccessRightsElements getQueryRunnerCreateAccess(const SettingsChanges & changes)
{
    auto last = std::ranges::find_if(changes.rbegin(), changes.rend(), [](const SettingChange & change) { return change.name == "cluster"; });
    if (last == changes.rend() || (last->value.getType() == Field::Types::String && last->value.safeGet<String>().empty()))
        return {};
    return {AccessRightsElement(AccessType::READ | AccessType::WRITE, toStringSource(AccessTypeObjects::Source::REMOTE))};
}

void registerStorageQueryRunner(StorageFactory & factory);
void registerStorageQueryRunner(StorageFactory & factory)
{
    factory.registerStorage("QueryRunner", [](const StorageFactory::Arguments & args) -> StoragePtr
    {
        if (!args.engine_args.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The QueryRunner engine does not take arguments, use the SETTINGS clause instead");

        QueryRunnerSettings settings;
        settings.loadFromQuery(*args.storage_def);

        const UInt64 num_threads = settings[QueryRunnerSetting::threads];
        if (num_threads > 1024)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'threads' setting of the QueryRunner engine must be in the range [1, 1024], got {}", num_threads);

        const UInt64 max_queue_size = settings[QueryRunnerSetting::max_queue_size];
        if (max_queue_size < 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'max_queue_size' setting of the QueryRunner engine must be at least 1");

        const String & cluster_name = settings[QueryRunnerSetting::cluster];
        const ShardSelector shard_selector = parseShardSelector(settings[QueryRunnerSetting::shard]);

        if (cluster_name.empty())
        {
            if (settings[QueryRunnerSetting::shard].changed)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'shard' setting of the QueryRunner engine requires the 'cluster' setting");
        }
        else if (isFreshDefinition(args.mode))
        {
            args.getLocalContext()->checkAccess(AccessType::READ | AccessType::WRITE, toStringSource(AccessTypeObjects::Source::REMOTE));
            auto cluster = args.getContext()->getCluster(cluster_name);
            if (cluster->getSecret().empty() && args.query.sql_security)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "SQL SECURITY cannot be used in the cluster mode of the QueryRunner engine with cluster '{}', "
                    "which has no 'secret': the queries run as the user configured for the cluster",
                    cluster_name);
            if (shard_selector.kind == ShardSelectorKind::Fixed && shard_selector.fixed_shard_num > cluster->getShardsInfo().size())
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The 'shard' setting of the QueryRunner engine must be in the range [1, {}] for cluster '{}', got {}",
                    cluster->getShardsInfo().size(), cluster_name, shard_selector.fixed_shard_num);
        }

        validateColumns(args.columns);

        return std::make_shared<StorageQueryRunner>(
            args.table_id,
            args.columns,
            args.constraints,
            args.comment,
            args.query.sql_security,
            settings,
            args.getContext());
    },
    SecretArgumentsSpec{},
    {
        .supports_settings = true,
        .supports_parallel_insert = true,
        .supports_sql_security = true,
        .has_builtin_setting_fn = QueryRunnerSettings::hasBuiltin,
        .get_create_access_fn = getQueryRunnerCreateAccess,
    },
    Documentation{.description = R"DOC(A table engine whose write path runs queries instead of storing data. Rows inserted into a `QueryRunner` table are dispatched as queries to be executed (synchronously or asynchronously); it is used to orchestrate and run queries through an `INSERT` interface.)DOC"});
}

}
