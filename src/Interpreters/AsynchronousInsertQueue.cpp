#include <algorithm>
#include <future>
#include <string>
#include <vector>
#include <Interpreters/AsynchronousInsertQueue.h>

#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/ContextAccess.h>
#include <Access/Common/SQLSecurityDefs.h>
#include <Access/EnabledQuota.h>
#include <Access/User.h>
#include <Columns/IColumn.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/maskURIPassword.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ThreadStatus.h>
#include <Common/assert_cast.h>
#include <Common/noexcept_scope.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Core/Settings.h>
#include <Core/DeduplicateInsert.h>
#include <Core/ServerSettings.h>
#include <Formats/FormatFactory.h>
#include <IO/ConcatReadBuffer.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromStringWithMemoryTracking.h>
#include <IO/copyData.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/AsynchronousInsertLog.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/executeQuery.h>
#include <Interpreters/InsertDeduplication.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/StorageID.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTFunction.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/queryNormalization.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/AddingDefaultsTransform.h>
#include <Processors/Transforms/getSourceFromASTInsertQuery.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageBuffer.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageView.h>
#include <Common/CurrentThread.h>
#include <Common/QueryScope.h>
#include <Common/DateLUT.h>
#include <Common/FailPoint.h>
#include <Common/FieldVisitorHash.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/SipHash.h>
#include <Common/logger_useful.h>
#include <Common/saturatedDuration.h>
#include <base/scope_guard.h>
#include <Common/scope_guard_safe.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>

#include <fmt/format.h>

namespace CurrentMetrics
{
    extern const Metric PendingAsyncInsert;
    extern const Metric AsynchronousInsertThreads;
    extern const Metric AsynchronousInsertThreadsActive;
    extern const Metric AsynchronousInsertThreadsScheduled;
    extern const Metric AsynchronousInsertQueueSize;
    extern const Metric AsynchronousInsertQueueBytes;
}

namespace ProfileEvents
{
    extern const Event AsyncInsertQuery;
    extern const Event AsyncInsertBytes;
    extern const Event AsyncInsertRows;
    extern const Event AsyncInsertFlush;
    extern const Event FailedAsyncInsertQuery;
}

namespace DB
{
namespace FailPoints
{
    extern const char async_insert_pause_before_schedule[];
    extern const char async_insert_throw_before_schedule[];
    extern const char async_insert_flush_pause_after_set_user[];
}

namespace Setting
{
    extern const SettingsBool wait_for_async_insert;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsDouble async_insert_busy_timeout_decrease_rate;
    extern const SettingsDouble async_insert_busy_timeout_increase_rate;
    extern const SettingsMilliseconds async_insert_busy_timeout_min_ms;
    extern const SettingsMilliseconds async_insert_busy_timeout_max_ms;
    extern const SettingsUInt64 async_insert_max_data_size;
    extern const SettingsUInt64 async_insert_max_query_number;
    extern const SettingsMilliseconds async_insert_poll_timeout_ms;
    extern const SettingsBool async_insert_use_adaptive_busy_timeout;
    extern const SettingsBool empty_result_for_aggregation_by_empty_set;
    extern const SettingsBool implicit_transaction;
    extern const SettingsBool insert_allow_materialized_columns;
    extern const SettingsString insert_deduplication_token;
    extern const SettingsUInt64Auto insert_quorum;
    extern const SettingsBool insert_quorum_parallel;
    extern const SettingsBool input_format_defaults_for_omitted_fields;
    extern const SettingsUInt64 log_queries_cut_to_length;
    extern const SettingsUInt64 max_columns_to_read;
    extern const SettingsBool optimize_trivial_count_query;
    extern const SettingsUInt64 parallel_replicas_count;
    extern const SettingsString parallel_replicas_custom_key;
    extern const SettingsUInt64 parallel_replicas_custom_key_range_lower;
    extern const SettingsUInt64 parallel_replica_offset;
    extern const SettingsBool throw_on_unsupported_query_inside_transaction;
}

namespace ErrorCodes
{
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNKNOWN_EXCEPTION;
    extern const int UNKNOWN_FORMAT;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int INVALID_SETTING_VALUE;
    extern const int NOT_IMPLEMENTED;
    extern const int QUOTA_EXCEEDED;
    extern const int USER_EXPIRED;
    extern const int UNSUPPORTED_PARAMETER;
}

[[clang::no_destroy]] static const NameSet settings_to_skip
{
    /// We don't consider this setting because it is only for deduplication,
    /// which means we can put two inserts with different tokens in the same block safely.
    "insert_deduplication_token",
    "log_comment",
};

AsynchronousInsertQueue::InsertQuery::InsertQuery(
    const ASTPtr & query_,
    const std::optional<UUID> & user_id_,
    const std::vector<UUID> & current_roles_,
    const std::vector<UUID> & external_roles_,
    const std::shared_ptr<const AccessRightsElements> & authentication_grants_,
    time_t authentication_valid_until_,
    const String & current_user_,
    const String & initial_user_,
    const String & authenticated_user_,
    const Settings & settings_,
    AsynchronousInsertQueueDataKind data_kind_,
    const String & auth_initial_address_,
    const std::optional<QuotaClientIdentity> & kept_client_identity_)
    : query(query_->clone())
    , query_str_with_secrets(query->formatWithSecretsOneLine())
    , user_id(user_id_)
    , current_roles(current_roles_)
    , external_roles(external_roles_)
    , authentication_grants(authentication_grants_)
    , authentication_valid_until(authentication_valid_until_)
    , current_user(current_user_)
    , initial_user(initial_user_)
    , authenticated_user(authenticated_user_)
    , kept_client_identity(kept_client_identity_)
    , auth_initial_address(auth_initial_address_)
    , settings(std::make_unique<Settings>(settings_))
    , data_kind(data_kind_)
{
    SipHash siphash;

    siphash.update(data_kind);
    query->updateTreeHash(siphash, /*ignore_aliases=*/ true);

    if (user_id)
    {
        siphash.update(*user_id);
        for (const auto & current_role : current_roles)
        {
            siphash.update(current_role);
        }
    }

    /// Fold the credential grant limit into the key so inserts made under different limits are never
    /// coalesced into one flush (the queue is keyed by `hash` alone). A null limit (the common,
    /// unrestricted case) contributes nothing, so it does not change the hash of existing keys.
    /// A non-null limit is hashed by its textual form even when it is semantically empty (a deny-all
    /// token), so it never collides with the null case; the leading length prefix keeps it unambiguous.
    if (authentication_grants)
    {
        /// Use the precise serialization (never `toString`): under `enable_read_write_grants = 0` the
        /// backward-compatibility widening collapses distinct source limits such as `READ ON FILE` and
        /// `WRITE ON FILE` into one, which would let a read-only token piggyback into a write token's bucket.
        const auto grants_str = authentication_grants->toStringPrecise();
        siphash.update(grants_str.size());
        siphash.update(grants_str);
    }

    /// Fold the per-method expiry into the key so inserts made under credentials with different
    /// `VALID UNTIL` are never coalesced: the flush checks a single expiry, so a longer-lived
    /// credential must not carry an expired one's work past its deadline. 0 (the common, no-expiry
    /// case) contributes nothing, so it does not change the hash of existing keys.
    if (authentication_valid_until != 0)
        siphash.update(authentication_valid_until);

    /// Length-prefix each field: update(String) streams only bytes and the queue is keyed
    /// by hash alone, so otherwise "a"/"a"/"aaa" and "aa"/"aa"/"a" would collide.
    for (const String & identity_field : {current_user, initial_user, authenticated_user})
    {
        siphash.update(identity_field.size());
        siphash.update(identity_field);
    }

    if (!auth_initial_address.empty())
    {
        siphash.update(auth_initial_address.size());
        siphash.update(auth_initial_address);
    }

    /// Hashed with a leading marker, so that it never collides with `auth_initial_address`, which is also optional.
    if (kept_client_identity)
    {
        siphash.update(UInt8(1));
        for (const String & identity_field : {kept_client_identity->quota_key, kept_client_identity->client_address, kept_client_identity->forwarded_for})
        {
            siphash.update(identity_field.size());
            siphash.update(identity_field);
        }
        siphash.update(kept_client_identity->normalized_query_hash);
    }

    setting_changes = settings->changes();
    for (auto it = setting_changes.begin(); it != setting_changes.end();)
    {
        if (settings_to_skip.contains(it->name))
        {
            it = setting_changes.erase(it);
        }
        else
        {
            siphash.update(it->name);
            applyVisitor(FieldVisitorHash(siphash), it->value);
            ++it;
        }
    }

    hash = siphash.get128();
}

AsynchronousInsertQueue::InsertQuery::InsertQuery(const InsertQuery & other)
{
    query = other.query->clone();
    query_str_with_secrets = other.query_str_with_secrets;
    user_id = other.user_id;
    current_roles = other.current_roles;
    external_roles = other.external_roles;
    authentication_grants = other.authentication_grants;
    authentication_valid_until = other.authentication_valid_until;
    current_user = other.current_user;
    initial_user = other.initial_user;
    authenticated_user = other.authenticated_user;
    auth_initial_address = other.auth_initial_address;
    kept_client_identity = other.kept_client_identity;
    settings = std::make_unique<Settings>(*other.settings);
    data_kind = other.data_kind;
    hash = other.hash;
    setting_changes = other.setting_changes;
}

AsynchronousInsertQueue::InsertQuery &
AsynchronousInsertQueue::InsertQuery::operator=(const InsertQuery & other)
{
    if (this != &other)
    {
        query = other.query->clone();
        query_str_with_secrets = other.query_str_with_secrets;
        user_id = other.user_id;
        current_roles = other.current_roles;
        external_roles = other.external_roles;
        authentication_grants = other.authentication_grants;
        authentication_valid_until = other.authentication_valid_until;
        current_user = other.current_user;
        initial_user = other.initial_user;
        authenticated_user = other.authenticated_user;
        auth_initial_address = other.auth_initial_address;
        kept_client_identity = other.kept_client_identity;
        settings = std::make_unique<Settings>(*other.settings);
        data_kind = other.data_kind;
        hash = other.hash;
        setting_changes = other.setting_changes;
    }

    return *this;
}

bool AsynchronousInsertQueue::InsertQuery::operator==(const InsertQuery & other) const
{
    if (toTupleCmp() != other.toTupleCmp())
        return false;

    /// Compare the credential grant limit by content, consistently with how it is folded into `hash`.
    /// A shared_ptr comparison would test identity and wrongly split two equal limits from different sessions.
    if (static_cast<bool>(authentication_grants) != static_cast<bool>(other.authentication_grants))
        return false;
    if (authentication_grants && authentication_grants->toStringPrecise() != other.authentication_grants->toStringPrecise())
        return false;

    return true;
}

StorageID AsynchronousInsertQueue::InsertQuery::getStorageID() const
{
    if (!query)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "InsertQuery AST is null");

    auto * insert_query = query->as<ASTInsertQuery>();
    if (!insert_query)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AST is not type of ASTInsertQuery");

    return insert_query->table_id;
}

AsynchronousInsertQueue::InsertData::Entry::Entry(
    DataChunk && chunk_,
    String && query_id_,
    const String & async_dedup_token_,
    const String & format_,
    std::unique_ptr<MemoryTracker> queued_data_tracker_)
    : chunk(std::move(chunk_))
    , query_id(std::move(query_id_))
    , async_dedup_token(async_dedup_token_)
    , format(format_)
    , queued_data_tracker(std::move(queued_data_tracker_))
    , create_time(std::chrono::system_clock::now())
{
}

void AsynchronousInsertQueue::InsertData::Entry::resetChunk()
{
    /// Released against the user that pushed the data, never the flush, whose user is whoever's insert it
    /// happens to be flushing. The parameters were charged the same way and go with it.
    if (queued_data_tracker)
    {
        MemoryTrackerSwitcher switcher(queued_data_tracker.get());
        chunk = {};
        query_parameters.clear();
        return;
    }

    ServerOwnedMemoryScope queued_data_not_charged_to_the_flush;
    chunk = {};
    query_parameters.clear();
}

void AsynchronousInsertQueue::InsertData::Entry::runOnSuccess()
{
    if (!on_success)
        return;

    try
    {
        on_success();
    }
    catch (...)
    {
        tryLogCurrentException("AsynchronousInsertQueue", "Failed to run the callback of a successful asynchronous insert");
    }
    on_success = {};
}

void AsynchronousInsertQueue::InsertData::Entry::finish(ResultProgress result)
{
    if (finished.exchange(true))
        return;

    resetChunk();
    promise.set_value(result);
}

void AsynchronousInsertQueue::InsertData::Entry::finish(std::exception_ptr exception_)
{
    if (finished.exchange(true))
        return;

    resetChunk();
    promise.set_exception(std::move(exception_));
    countFailure();
}

void AsynchronousInsertQueue::InsertData::Entry::countFailure()
{
    if (failure_counted.exchange(true))
        return;

    ProfileEvents::increment(ProfileEvents::FailedAsyncInsertQuery, 1);
}

bool AsynchronousInsertQueue::InsertData::Entry::hasQuota() const
{
    return quota && !quota->isEmpty();
}

void AsynchronousInsertQueue::InsertData::Entry::checkQuota(bool check_read) const
{
    quota->checkExceededForQuery(client_identity.normalized_query_hash, QuotaType::WRITTEN_ROWS);
    quota->checkExceededForQuery(client_identity.normalized_query_hash, QuotaType::WRITTEN_BYTES);
    if (check_read)
    {
        quota->checkExceededForQuery(client_identity.normalized_query_hash, QuotaType::READ_ROWS);
        quota->checkExceededForQuery(client_identity.normalized_query_hash, QuotaType::READ_BYTES);
    }
}

void AsynchronousInsertQueue::InsertData::Entry::chargeQuota(size_t rows, size_t bytes) const
{
    quota->usedForQuery(client_identity.normalized_query_hash, {{QuotaType::WRITTEN_ROWS, rows}, {QuotaType::WRITTEN_BYTES, bytes}});
}

AsynchronousInsertQueue::QueueShardFlushTimeHistory::TimePoints
AsynchronousInsertQueue::QueueShardFlushTimeHistory::getRecentTimePoints() const
{
    std::shared_lock lock(mutex);
    return time_points;
}

void AsynchronousInsertQueue::QueueShardFlushTimeHistory::updateWithCurrentTime()
{
    std::unique_lock lock(mutex);
    time_points.first = time_points.second;
    time_points.second = std::chrono::steady_clock::now();
}

AsynchronousInsertQueue::AsynchronousInsertQueue(ContextPtr context_, size_t pool_size_, bool flush_on_shutdown_)
    : WithContext(context_)
    , pool_size(pool_size_)
    , flush_on_shutdown(flush_on_shutdown_)
    , queue_shards(pool_size)
    , flush_time_history_per_queue_shard(pool_size)
    , pool(
          CurrentMetrics::AsynchronousInsertThreads,
          CurrentMetrics::AsynchronousInsertThreadsActive,
          CurrentMetrics::AsynchronousInsertThreadsScheduled,
          pool_size)
{
    if (!pool_size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "pool_size cannot be zero");

    const auto & settings = getContext()->getSettingsRef();

    for (size_t i = 0; i < pool_size; ++i)
        queue_shards[i].busy_timeout_ms
            = std::min(saturatedMilliseconds(settings[Setting::async_insert_busy_timeout_min_ms].totalMilliseconds()), saturatedMilliseconds(settings[Setting::async_insert_busy_timeout_max_ms].totalMilliseconds()));

    for (size_t i = 0; i < pool_size; ++i)
        dump_by_first_update_threads.emplace_back([this, i] { processBatchDeadlines(i); });
}

void AsynchronousInsertQueue::flushAndShutdown()
{
    try
    {
        shutdown = true;
        LOG_TRACE(log, "Shutting down the asynchronous insertion queue");

        if (flush_on_shutdown)
        {
            try
            {
                flushAll();
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot flush async inserts on shutdown");
            }
        }

        for (size_t i = 0; i < pool_size; ++i)
        {
            auto & shard = queue_shards[i];

            shard.are_tasks_available.notify_one();
            chassert(dump_by_first_update_threads[i].joinable());
            dump_by_first_update_threads[i].join();

            std::lock_guard lock(shard.mutex);
            for (const auto & [_, elem] : shard.queue)
            {
                for (const auto & entry : elem.data->entries)
                    entry->finish(
                        std::make_exception_ptr(Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Wait for async insert timeout exceeded)")));

                discountFromQueueMetrics(*elem.data);
            }

            shard.iterators.clear();
            shard.queue.clear();
        }

        pool.wait();
        LOG_TRACE(log, "Asynchronous insertion queue finished");
    }
    catch (...)
    {
        tryLogCurrentException(log);
        pool.wait();
        clear();
    }
}

AsynchronousInsertQueue::~AsynchronousInsertQueue()
{
    clear();
}

void AsynchronousInsertQueue::discountFromQueueMetrics(const InsertData & data)
{
    CurrentMetrics::sub(CurrentMetrics::AsynchronousInsertQueueSize);
    CurrentMetrics::sub(CurrentMetrics::AsynchronousInsertQueueBytes, data.size_in_bytes);
}

void AsynchronousInsertQueue::clear()
{
    for (auto & shard : queue_shards)
    {
        /// Note, not required, but it is not a hot path
        std::lock_guard lock(shard.mutex);
        for (const auto & [first_update, elem] : shard.queue)
        {
            const auto & insert_query = elem.key.query->as<const ASTInsertQuery &>();
            LOG_WARNING(log, "Has unprocessed async insert for {}.{}",
                        backQuoteIfNeed(insert_query.getDatabase()), backQuoteIfNeed(insert_query.getTable()));

            /// These entries are dropped, not scheduled, so discount them here.
            discountFromQueueMetrics(*elem.data);
        }

        shard.iterators.clear();
        shard.queue.clear();
    }
}

void AsynchronousInsertQueue::scheduleDataProcessingJob(
    const InsertQuery & key, InsertDataPtr data, ContextPtr global_context, size_t shard_num, ThreadGroupPtr current_query_thread_group)
{
    /// Intuitively it seems reasonable to process first inserted blocks first.
    /// We add new chunks in the end of entries list, so they are automatically ordered by creation time
    chassert(!data->entries.empty());
    const auto priority = Priority{data->entries.front()->create_time.time_since_epoch().count()};

    /// The data is taken out of the queue by every caller of this method, so discount it here.
    /// Doing it in one place keeps the metrics correct for all the flush triggers.
    discountFromQueueMetrics(*data);

    /// Owned by `data` or `data_shared`, both alive in the `catch` below.
    auto & entries = data->entries;
    std::shared_ptr<InsertDataPtr> data_shared;
    try
    {
        FailPointInjection::pauseFailPoint(FailPoints::async_insert_pause_before_schedule);

        /// Wrap 'unique_ptr' with 'shared_ptr' to make this
        /// lambda copyable and allow to save it to the thread pool.
        data_shared = std::make_shared<InsertDataPtr>(std::move(data));

        fiu_do_on(FailPoints::async_insert_throw_before_schedule,
        {
            throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Injected memory limit exceeded while scheduling an asynchronous insert flush");
        });

        /// The job's own copy of the key outlives the pushing query and is freed on a flush thread that can't
        /// uncharge it, so allocate and release it the same way, charged to neither side.
        std::shared_ptr<const InsertQuery> job_key = makeServerOwned<InsertQuery>(key);

        pool.scheduleOrThrowOnError(
            [this, job_key, global_context, current_query_thread_group, shard_num, my_data = data_shared]() mutable
            {
                processData(
                    *job_key,
                    std::move(*my_data),
                    std::move(global_context),
                    std::move(current_query_thread_group),
                    flush_time_history_per_queue_shard[shard_num]);
            },
            priority);
    }
    catch (...)
    {
        /// The batch has left the queue and never reaches `processData`, so release what it would have.
        CurrentMetrics::sub(CurrentMetrics::PendingAsyncInsert, entries.size());
        for (auto & entry : entries)
            entry->finish(std::current_exception());
    }
}

namespace
{

/// Whether `storage` charges a quota of its own by the identity of the inserting client (its quota key, its address,
/// the addresses it was forwarded for, the normalized hash of its query): a remote storage (e.g. `Distributed` or the
/// `remote` table function) sends the quota key and the forwarded addresses to the remote servers, which charge their
/// own quotas by them, `Buffer` saves them with the buffered rows to restore them when they are flushed to its
/// destination later, and a materialized view with `SQL SECURITY DEFINER` charges what it does to the quota of its
/// definer, in the bucket selected by the identity of the client.
bool storageUsesClientIdentity(const IStorage & storage, const ContextPtr & context)
{
    if (storage.isRemote() || dynamic_cast<const StorageBuffer *>(&storage))
        return true;
    if (dynamic_cast<const StorageMaterializedView *>(&storage))
    {
        const auto metadata = storage.getInMemoryMetadataPtr(context, false);
        return metadata->sql_security_type == SQLSecurityType::DEFINER;
    }
    return false;
}

/// Whether `name` is a table function that can read from remote servers, which charge their own quotas by the quota key
/// and the forwarded addresses of the client: the remote table functions, and `merge` and `loop`, which read the tables
/// they select by their arguments (e.g. a regular expression), so they are assumed to reach a remote table.
bool tableFunctionMayReadFromRemote(const String & name)
{
    return name == "remote" || name == "remoteSecure" || name == "cluster" || name == "clusterAllReplicas"
        || name.ends_with("Cluster") || name == "merge" || name == "loop";
}

/// Whether reading `storage` reads from remote servers: a remote storage, or a view, a materialized view or an `Alias`
/// whose query or target reads from one.
bool readUsesClientIdentity(const StoragePtr & storage, const ContextPtr & context, SetWithMemoryTracking<String> & visited);

/// Whether `query` (e.g. the query of a materialized view, with its subqueries, including scalar ones) reads from remote
/// servers. Tables without a database are resolved in `default_database`.
bool queryReadsUsingClientIdentity(
    const IAST & query, const String & default_database, const ContextPtr & context, SetWithMemoryTracking<String> & visited)
{
    /// Resolves the table named by `identifier` (if there is one) and checks whether reading it reads from remote servers.
    auto named_table_reads_using_client_identity = [&](const ASTIdentifier & identifier)
    {
        StorageID table_id = StorageID::createEmpty();
        if (const auto * table_identifier = identifier.as<ASTTableIdentifier>())
            table_id = table_identifier->getTableId();
        else if (identifier.name_parts.size() == 1)
            table_id = StorageID("", identifier.name_parts[0]);
        else if (identifier.name_parts.size() == 2)
            table_id = StorageID(identifier.name_parts[0], identifier.name_parts[1]);
        else
            return false;
        if (table_id.database_name.empty())
            table_id.database_name = default_database;
        auto table = DatabaseCatalog::instance().tryGetTable(table_id, context);
        return table && readUsesClientIdentity(table, context, visited);
    };

    if (const auto * table_expression = query.as<ASTTableExpression>())
    {
        if (const auto * function = table_expression->table_function ? table_expression->table_function->as<ASTFunction>() : nullptr)
        {
            if (tableFunctionMayReadFromRemote(function->name))
                return true;
        }
    }
    /// A table anywhere in the query: in a table expression (`FROM`, `JOIN`), or the right operand of `IN` when the
    /// default database was added to it.
    else if (const auto * table_identifier = query.as<ASTTableIdentifier>())
    {
        if (named_table_reads_using_client_identity(*table_identifier))
            return true;
    }
    /// The right operand of `IN` that names a table (`x IN t`, `x IN db.t`) is a plain identifier.
    else if (const auto * function = query.as<ASTFunction>())
    {
        if (functionIsInOrGlobalInOperator(function->name) && function->arguments && function->arguments->children.size() == 2)
        {
            if (const auto * identifier = function->arguments->children[1]->as<ASTIdentifier>())
            {
                if (named_table_reads_using_client_identity(*identifier))
                    return true;
            }
        }
    }

    for (const auto & child : query.children)
    {
        if (child && queryReadsUsingClientIdentity(*child, default_database, context, visited))
            return true;
    }
    return false;
}

bool readUsesClientIdentity(const StoragePtr & storage, const ContextPtr & context, SetWithMemoryTracking<String> & visited)
{
    if (!storage || !visited.insert(storage->getStorageID().getFullTableName()).second)
        return false;

    if (storage->isRemote())
        return true;

    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
        return readUsesClientIdentity(materialized_view->tryGetTargetTable(), context, visited);
    if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
        return readUsesClientIdentity(alias->tryGetTargetTable(), context, visited);

    if (dynamic_cast<const StorageView *>(storage.get()))
    {
        const auto metadata = storage->getInMemoryMetadataPtr(context, false);
        if (metadata->hasSelectQuery() && metadata->getSelectQuery().select_query
            && queryReadsUsingClientIdentity(
                *metadata->getSelectQuery().select_query, storage->getStorageID().getDatabaseName(), context, visited))
            return true;
    }
    return false;
}

/// Whether the query of the materialized view `view`, which runs when its source is inserted into, reads from remote servers.
bool viewQueryUsesClientIdentity(const IStorage & view, const ContextPtr & context)
{
    const auto metadata = view.getInMemoryMetadataPtr(context, false);
    if (!metadata->hasSelectQuery() || !metadata->getSelectQuery().select_query)
        return false;
    SetWithMemoryTracking<String> visited;
    return queryReadsUsingClientIdentity(*metadata->getSelectQuery().select_query, view.getStorageID().getDatabaseName(), context, visited);
}

/// Whether an insert into `table` reaches a storage that uses the client identity (see `storageUsesClientIdentity`):
/// the table itself, the target of a materialized view or of an `Alias` it is, or a materialized view that depends on
/// any of them, or a storage written by it, directly or through other views; or whether such a materialized view reads
/// from a remote storage (e.g. `remote` in a scalar subquery).
bool insertUsesClientIdentity(const StoragePtr & table, const ContextPtr & context)
{
    SetWithMemoryTracking<String> visited;
    VectorWithMemoryTracking<StoragePtr> to_visit{table};
    visited.insert(table->getStorageID().getFullTableName());

    auto add = [&](const StoragePtr & storage)
    {
        if (storage && visited.insert(storage->getStorageID().getFullTableName()).second)
            to_visit.push_back(storage);
    };

    while (!to_visit.empty())
    {
        const StoragePtr storage = std::move(to_visit.back());
        to_visit.pop_back();

        if (storageUsesClientIdentity(*storage, context))
            return true;

        /// An insert into a materialized view or an `Alias` writes to its target.
        if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
            add(materialized_view->tryGetTargetTable());
        else if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
            add(alias->tryGetTargetTable());

        /// An insert into a table also writes through the materialized views that depend on it, which run their queries.
        for (const auto & view_id : DatabaseCatalog::instance().getDependentViews(storage->getStorageID()))
        {
            if (visited.contains(view_id.getFullTableName()))
                continue;
            auto view = DatabaseCatalog::instance().tryGetTable(view_id, context);
            if (view && viewQueryUsesClientIdentity(*view, context))
                return true;
            add(view);
        }
    }
    return false;
}

/// Whether `query`, the query of a materialized view whose source is `source`, reads anything but the inserted block:
/// a table function (e.g. `numbers`), a table other than the source, or a table named by the right operand of `IN`,
/// in the query itself or in its subqueries (including scalar ones). Tables without a database are resolved in
/// `default_database`. The view reads the inserted block instead of the source only where the source is the table in
/// `FROM` of the view's query (or of a subquery in that `FROM`): elsewhere, e.g. in a scalar subquery, in the subquery of
/// `IN` or on the right side of `JOIN`, the source is read like any other table, with the reads charged to the quota.
bool viewQueryReadsTables(const IAST & query, const StorageID & source, const String & default_database, bool source_is_block = true)
{
    if (const auto * table_expression = query.as<ASTTableExpression>())
    {
        if (table_expression->table_function)
            return true;
        if (table_expression->subquery)
        {
            /// A subquery in `FROM` reads the inserted block where the query itself would.
            for (const auto & child : table_expression->subquery->children)
            {
                if (child && viewQueryReadsTables(*child, source, default_database, source_is_block))
                    return true;
            }
            return false;
        }
        if (const auto * identifier = table_expression->database_and_table_name
                ? table_expression->database_and_table_name->as<ASTTableIdentifier>() : nullptr)
        {
            if (!source_is_block)
                return true;
            auto table_id = identifier->getTableId();
            if (table_id.database_name.empty())
                table_id.database_name = default_database;
            return table_id.database_name != source.database_name || table_id.table_name != source.table_name;
        }
        return table_expression->database_and_table_name != nullptr;
    }
    /// A table identifier outside a table expression, e.g. the right operand of `IN` with the default database added.
    if (query.as<ASTTableIdentifier>())
        return true;
    /// The declaration of a CTE is not executed by itself: its uses are expanded in place (see `ApplyWithSubqueryVisitor`),
    /// e.g. as the subquery in `FROM` that reads the inserted block, and they are checked there. A use that is not
    /// expanded names the CTE like a table, which counts as a read.
    if (query.as<ASTWithElement>())
        return false;
    /// A subquery outside `FROM` (scalar, `IN`, `EXISTS`) reads the source table itself.
    if (query.as<ASTSubquery>())
        source_is_block = false;
    if (const auto * tables = query.as<ASTTablesInSelectQuery>())
    {
        /// Only the first table of `FROM` is replaced with the inserted block, the joined ones are read.
        for (size_t i = 0; i < tables->children.size(); ++i)
        {
            if (tables->children[i] && viewQueryReadsTables(*tables->children[i], source, default_database, source_is_block && i == 0))
                return true;
        }
        return false;
    }
    if (const auto * function = query.as<ASTFunction>())
    {
        /// The right operand of `IN` that names a table (`x IN t`, `x IN db.t`) is a plain identifier.
        if (functionIsInOrGlobalInOperator(function->name) && function->arguments && function->arguments->children.size() == 2
            && function->arguments->children[1]->as<ASTIdentifier>())
            return true;
        /// `dictGetKeys` scans the dictionary with a pipeline whose reads are charged to the quota.
        if (function->name == "dictGetKeys")
            return true;
        /// A user-defined SQL function reads whatever its body reads, and its body has no inserted block.
        if (auto definition = UserDefinedSQLFunctionFactory::instance().tryGet(function->name))
        {
            if (viewQueryReadsTables(*definition, source, default_database, /*source_is_block=*/ false))
                return true;
        }
    }

    for (const auto & child : query.children)
    {
        if (child && viewQueryReadsTables(*child, source, default_database, source_is_block))
            return true;
    }
    return false;
}

/// Collects the names of the identifiers in `ast`, e.g. the columns an expression refers to.
void collectIdentifierNames(const IAST & ast, VectorWithMemoryTracking<String> & names)
{
    if (const auto * identifier = ast.as<ASTIdentifier>())
        names.push_back(identifier->name());
    for (const auto & child : ast.children)
    {
        if (child)
            collectIdentifierNames(*child, names);
    }
}

/// Whether the expressions evaluated on write of a table with `metadata` read tables: the `CHECK` constraints, the
/// `DEFAULT` / `MATERIALIZED` / `EPHEMERAL` expressions of the columns the insert does not supply, and the expressions
/// of the columns (e.g. `ALIAS` ones) these refer to. An `ALIAS` column that nothing evaluated on write refers to is not
/// computed on insert, and neither is the default of a column the insert supplies. `supplied_columns` is null when the
/// supplied columns are not known (the target of a view): then every default but `ALIAS` counts as evaluated.
bool writeExpressionsReadTables(const StorageInMemoryMetadata & metadata, const NameSet * supplied_columns, const String & database)
{
    const auto & columns = metadata.getColumns();
    VectorWithMemoryTracking<ASTPtr> to_check;
    SetWithMemoryTracking<String> added;

    auto is_supplied = [&](const String & name) { return supplied_columns && supplied_columns->contains(name); };

    for (const auto & column : columns)
    {
        if (!column.default_desc.expression || column.default_desc.kind == ColumnDefaultKind::Alias || is_supplied(column.name))
            continue;
        added.insert(column.name);
        to_check.push_back(column.default_desc.expression);
    }
    for (const auto & constraint : metadata.getConstraints().getConstraints())
    {
        if (constraint)
            to_check.push_back(constraint);
    }

    while (!to_check.empty())
    {
        const ASTPtr expression = std::move(to_check.back());
        to_check.pop_back();
        /// These expressions have no inserted block to read instead of a table.
        if (viewQueryReadsTables(*expression, StorageID::createEmpty(), database, /*source_is_block=*/ false))
            return true;

        /// The columns it refers to are computed from their own expressions, unless the insert supplies them.
        VectorWithMemoryTracking<String> names;
        collectIdentifierNames(*expression, names);
        for (const auto & name : names)
        {
            const auto * column = columns.tryGet(name);
            if (column && column->default_desc.expression && !is_supplied(name) && added.insert(name).second)
                to_check.push_back(column->default_desc.expression);
        }
    }
    return false;
}

/// Whether an insert into `table` reads tables in the context of the user who inserts, with the quota of that user: in
/// the expressions evaluated on write of the tables it writes (see `writeExpressionsReadTables`; `supplied_columns` are
/// the columns the insert supplies to `table`), or in materialized views that depend on the table itself, on the target
/// of a materialized view or of an `Alias` it is, or on a table written by such a view, directly or through other views.
/// A view with `SQL SECURITY DEFINER` or `NONE` runs in a context of its own (and so do the views it pushes to), without
/// that quota. A view whose query reads only the inserted block (e.g. `SELECT x FROM src`) reads nothing charged to a quota.
bool insertRunsViews(const StoragePtr & table, const NameSet & supplied_columns, const ContextPtr & context)
{
    SetWithMemoryTracking<String> visited;
    VectorWithMemoryTracking<StoragePtr> to_visit{table};
    visited.insert(table->getStorageID().getFullTableName());

    auto add = [&](const StoragePtr & storage)
    {
        if (storage && visited.insert(storage->getStorageID().getFullTableName()).second)
            to_visit.push_back(storage);
    };

    while (!to_visit.empty())
    {
        const StoragePtr storage = std::move(to_visit.back());
        to_visit.pop_back();

        /// An insert into a materialized view or an `Alias` writes to its target.
        if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()))
            add(materialized_view->tryGetTargetTable());
        else if (const auto * alias = dynamic_cast<const StorageAlias *>(storage.get()))
            add(alias->tryGetTargetTable());

        /// The expressions evaluated on write (`DEFAULT` / `MATERIALIZED` columns, `CHECK` constraints) run in the context
        /// of the insert too, e.g. `dictGetKeys` in a `DEFAULT` expression. The insert supplies `supplied_columns` to
        /// `table` itself; which columns a view writes to its target is not known here.
        if (const auto storage_metadata = storage->getInMemoryMetadataPtr(context, false))
        {
            if (writeExpressionsReadTables(
                    *storage_metadata, storage == table ? &supplied_columns : nullptr, storage->getStorageID().getDatabaseName()))
                return true;
        }

        for (const auto & view_id : DatabaseCatalog::instance().getDependentViews(storage->getStorageID()))
        {
            if (visited.contains(view_id.getFullTableName()))
                continue;
            /// A view that is not found (e.g. dropped concurrently) is not run.
            auto view = DatabaseCatalog::instance().tryGetTable(view_id, context);
            if (!view)
                continue;
            const auto view_metadata = view->getInMemoryMetadataPtr(context, false);
            const auto sql_security_type = view_metadata->sql_security_type;
            if (sql_security_type == SQLSecurityType::DEFINER || sql_security_type == SQLSecurityType::NONE)
                continue;
            if (view_metadata->hasSelectQuery() && view_metadata->getSelectQuery().select_query
                && viewQueryReadsTables(
                    *view_metadata->getSelectQuery().select_query,
                    view_metadata->getSelectQuery().select_table_id,
                    view_id.getDatabaseName()))
                return true;
            /// The view writes to its target, whose views run in the same context.
            add(view);
        }
    }
    return false;
}

}

bool AsynchronousInsertQueue::preprocessInsertQuery(const ASTPtr & query, const ContextPtr & query_context)
{
    auto & insert_query = query->as<ASTInsertQuery &>();
    insert_query.async_insert_flush = true;

    auto insert_context = Context::createCopy(query_context);
    InterpreterInsertQuery interpreter(
        query,
        insert_context,
        query_context->getSettingsRef()[Setting::insert_allow_materialized_columns],
        /* no_squash */ false,
        /* no_destination */ false,
        /* async_insert */ false);

    auto table = interpreter.getTable(insert_query);
    /// Refresh any external dynamic metadata before taking the snapshot used to parse the incoming data,
    /// mirroring the synchronous insert path (`InterpreterInsertQuery::execute`). Otherwise a storage whose
    /// schema is derived from an external source (e.g. a `SQLite` table repairing a generated-column
    /// classification on the first open, or a data lake table) would parse the async batch against a stale
    /// snapshot here, and the later flush - which does refresh the metadata - would reject the parsed block.
    table->updateExternalDynamicMetadataIfExists(query_context);
    const auto metadata_snapshot = table->getInMemoryMetadataPtr(query_context, false);

    /// The sink, and with it the access check the storage itself performs, is created later in a
    /// background flush: by then the query has already returned success to the user (with
    /// `wait_for_async_insert = 0`) and the user's privileges may have changed. So the check is done here,
    /// before the columns are expanded, as on the synchronous path (`InterpreterInsertQuery::execute`).
    bool storage_insert_access_checked
        = InterpreterInsertQuery::checkStorageInsertAccessBeforeColumnExpansion(
            insert_query,
            table,
            metadata_snapshot,
            query_context,
            /* check_insert_grant */ true,
            insert_context->getSettingsRef()[Setting::insert_allow_materialized_columns]);

    auto sample_block = InterpreterInsertQuery::getSampleBlock(
        insert_query,
        table,
        metadata_snapshot,
        query_context,
        /* no_destination */false,
        insert_context->getSettingsRef()[Setting::insert_allow_materialized_columns]);

    if (!FormatFactory::instance().isInputFormat(insert_query.format))
    {
        if (insert_query.format.empty() && insert_query.infile)
        {
            const auto & in_file_node = insert_query.infile->as<ASTLiteral &>();
            const auto in_file = in_file_node.value.safeGet<std::string>();
            const auto in_file_format = FormatFactory::instance().getFormatFromFileName(in_file);
            if (!FormatFactory::instance().isInputFormat(in_file_format))
                throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown input INFILE format {}", in_file_format);
        }
        else
            throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown input format {}", insert_query.format);
    }

    /// For table functions we check access while executing
    /// InterpreterInsertQuery::getTable() -> ITableFunction::execute().
    if (insert_query.table_id)
    {
        Names column_names = sample_block.getNames();
        query_context->checkAccess(AccessType::INSERT, insert_query.table_id, column_names);
        /// The sink, and with it the access check the storage itself performs, is created later in a
        /// background flush: by then the query has already returned success to the user (with
        /// `wait_for_async_insert = 0`) and the user's privileges may have changed.
        if (!storage_insert_access_checked)
            table->checkInsertIsAllowed(query_context);
        /// The query log row of this INSERT is written before the data is flushed, so the inserted table and its
        /// columns are recorded here. The flush is logged as a query of its own.
        query_context->getQueryContext()->addQueryAccessInfo(table->getStorageID(), column_names);
    }

    insert_query.columns = make_intrusive<ASTExpressionList>();
    for (const auto & column : sample_block)
        insert_query.columns->children.push_back(make_intrusive<ASTIdentifier>(column.name));

    return insertUsesClientIdentity(table, query_context);
}

AsynchronousInsertQueue::PushResult
AsynchronousInsertQueue::pushQueryWithInlinedData(ASTPtr query, ContextPtr query_context)
{
    {
        /// we clone query to avoid modifying the original one
        /// but we move tail buffer to the new query
        auto copy_ptr = query;
        query = query->clone();
        if (auto * insert_query = copy_ptr->as<ASTInsertQuery>())
        {
            if (insert_query->tail)
                insert_query->tail.reset();
        }
    }
    const bool keeps_client_identity = preprocessInsertQuery(query, query_context);

    /// The data outlives this query once queued, so it is charged to a tracker of its own from the start.
    auto queued_data_tracker = tryCreateMemoryTrackerUnderCurrentQuery(VariableContext::Process);
    if (queued_data_tracker)
        queued_data_tracker->setDriftExpected();

    StringWithMemoryTracking bytes;
    {
        /// Read at most 'async_insert_max_data_size' bytes of data.
        /// If limit is exceeded we will fallback to synchronous insert
        /// to avoid buffering of huge amount of data in memory.

        auto read_buf = getReadBufferFromASTInsertQuery(query, query_context);

        LimitReadBuffer limit_buf(
            *read_buf,
            {.read_no_more = query_context->getSettingsRef()[Setting::async_insert_max_data_size]});

        {
            std::optional<MemoryTrackerSwitcher> switcher;
            if (queued_data_tracker)
                switcher.emplace(queued_data_tracker.get());

            if (const auto * insert_query = query->as<ASTInsertQuery>())
            {
                size_t expected_data_size = 0;
                if (insert_query->data)
                    expected_data_size += insert_query->end - insert_query->data;
                if (insert_query->tail)
                    expected_data_size += insert_query->tail->buffer().size();

                expected_data_size = std::min(expected_data_size, size_t{query_context->getSettingsRef()[Setting::async_insert_max_data_size]});
                bytes.reserve(expected_data_size);
            }

            {
                WriteBufferFromStringWithMemoryTracking write_buf(bytes);
                copyData(limit_buf, write_buf);
            }
        }

        if (!read_buf->eof())
        {
            /// Concat read buffer with already extracted from insert
            /// query data and with the rest data from insert query.
            ConcatReadBuffer::Buffers buffers;
            buffers.emplace_back(std::make_unique<ReadBufferFromOwnString>(bytes));
            buffers.emplace_back(std::move(read_buf));

            return PushResult
            {
                .status = PushResult::TOO_MUCH_DATA,
                .future = {},
                .insert_data_buffer = std::make_unique<ConcatReadBuffer>(std::move(buffers)),
            };
        }
    }

    return pushDataChunk(std::move(query), std::move(bytes), std::move(query_context), keeps_client_identity, std::move(queued_data_tracker));
}

AsynchronousInsertQueue::PushResult AsynchronousInsertQueue::pushQueryWithBlock(
    ASTPtr query,
    Block && block,
    ContextPtr query_context,
    std::unique_ptr<MemoryTracker> queued_data_tracker,
    std::function<void()> on_success)
{
    /// The flush copies queued blocks into full columns with `insertRangeFrom`, whose `assert_cast` would misread a
    /// wrapped column (`Sparse`, `Replicated`, ...) at any nesting depth. Every producer materializes before queuing.
    /// An insert without data queues a block without columns.
    for (const auto & elem : block)
        if (elem.column && elem.column->convertToFullIfWrapped().get() != elem.column.get())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Async insert block column '{}' must be materialized before queuing, but has a "
                "non-default serialization representation: {}",
                elem.name, elem.column->dumpStructure());

    query = query->clone();
    const bool keeps_client_identity = preprocessInsertQuery(query, query_context);
    return pushDataChunk(
        std::move(query), std::move(block), std::move(query_context), keeps_client_identity, std::move(queued_data_tracker), std::move(on_success));
}

std::vector<std::string> AsynchronousInsertQueue::getInsertQueryIds(InsertData & data)
{
    std::vector<std::string> query_ids;
    for (const auto & entry : data.entries)
        query_ids.push_back(entry->query_id);
    return query_ids;
}

AsynchronousInsertQueue::PushResult AsynchronousInsertQueue::pushDataChunk(
    ASTPtr query,
    DataChunk && chunk,
    ContextPtr query_context,
    bool keeps_client_identity,
    std::unique_ptr<MemoryTracker> queued_data_tracker,
    std::function<void()> on_success)
{
    const auto & settings = query_context->getSettingsRef();
    validateSettings(settings, log);

    /// A non-parallel quorum insert permits a single in-flight quorum part per table, which an
    /// asynchronous insert - a flush writing the data of several queries at once - cannot honour.
    /// The check belongs here rather than at one of the call sites: an `INSERT` with inlined data
    /// arrives through `executeQuery`, while one whose data is sent as blocks over the native
    /// protocol arrives straight from `TCPHandler`, and only the former used to be checked - the
    /// latter reached `ReplicatedMergeTreeSink` and failed there with a `LOGICAL_ERROR`.
    auto quorum_is_enabled = settings[Setting::insert_quorum].valueOr(0) > 1 || settings[Setting::insert_quorum].is_auto;
    if (quorum_is_enabled && !settings[Setting::insert_quorum_parallel])
        throw Exception(
            ErrorCodes::UNSUPPORTED_PARAMETER,
            "Async inserts with quorum only make sense with enabled insert_quorum_parallel setting, either disable quorum "
            "or set insert_quorum_parallel=1 or do not use async inserts");

    auto & insert_query = query->as<ASTInsertQuery &>();

    auto data_kind = chunk.getDataKind();
    auto entry = std::make_shared<InsertData::Entry>(
        std::move(chunk),
        query_context->getCurrentQueryId(),
        settings[Setting::insert_deduplication_token],
        insert_query.format,
        std::move(queued_data_tracker));
    entry->on_success = std::move(on_success);

    /// If data is parsed on client we don't care of format which is written
    /// in INSERT query. Replace it to put all such queries into one bucket in queue.
    if (data_kind == AsynchronousInsertQueueDataKind::Preprocessed)
        insert_query.format = "Native";

    /// Query parameters make sense only for format Values.
    if (insert_query.format == "Values")
    {
        /// Queued until the flush, like the data, and a parameter can carry the whole payload.
        std::optional<MemoryTrackerSwitcher> switcher;
        if (entry->queued_data_tracker)
            switcher.emplace(entry->queued_data_tracker.get());

        entry->query_parameters = query_context->getQueryParameters();
    }

    /// The quota the query was checked against on submission is the one its data is charged to on flush. The flush
    /// runs in a context of its own, without a quota, and with the client identity only of what its entries have in
    /// common, so the quota object and the identity of the client (which selects its bucket) are kept.
    entry->quota = query_context->getQuota();
    entry->client_waits = query_context->getSettingsRef()[Setting::wait_for_async_insert];

    const auto & client_info = query_context->getClientInfo();
    entry->client_identity.quota_key = client_info.quota_key;
    if (client_info.current_address)
        entry->client_identity.client_address = client_info.current_address->host().toString();
    entry->client_identity.forwarded_for = client_info.forwarded_for;
    entry->client_identity.normalized_query_hash = query_context->getNormalizedQueryHash();

    /// Kept for a user restricted to specific hosts, whose initial address a remote shard checks during the INSERT.
    String auth_initial_address;
    if (const auto user = query_context->getAccess()->tryGetUser();
        user && !user->allowed_client_hosts.containsAnyHost() && client_info.initial_address)
        auth_initial_address = client_info.initial_address->host().toString();

    InsertQuery key{
        query,
        query_context->getUserID(),
        query_context->getCurrentRoles(),
        query_context->getExternalRoles(),
        query_context->getAuthenticationGrants(),
        query_context->getAuthenticationValidUntil(),
        client_info.current_user,
        client_info.initial_user,
        client_info.authenticated_user,
        settings,
        data_kind,
        auth_initial_address,
        keeps_client_identity ? std::optional<QuotaClientIdentity>(entry->client_identity) : std::nullopt};
    InsertDataPtr data_to_process;
    std::future<ResultProgress> progress_future;
    size_t entry_data_size = entry->chunk.byteSize();

    size_t shard_num = static_cast<size_t>(key.hash % pool_size);
    auto & shard = queue_shards[shard_num];
    const auto flush_time_points = flush_time_history_per_queue_shard[shard_num].getRecentTimePoints();
    {
        std::lock_guard lock(shard.mutex);

        /// The queue's own bookkeeping (the `InsertQuery` key, `InsertData` holder, map/list nodes) outlives
        /// this query, freed by a flush thread; entries stay charged to it until it ends, then to the server total.
        ServerOwnedMemoryScope queue_bookkeeping_not_charged_to_the_query;

        auto [it, inserted] = shard.iterators.try_emplace(key.hash);
        auto now = std::chrono::steady_clock::now();
        auto timeout_ms = getBusyWaitTimeoutMs(settings, shard, flush_time_points, now);
        if (timeout_ms != shard.busy_timeout_ms)
        {
            LOG_TRACE(
                log,
                "Asynchronous timeout {} from {} to {} for queue shard {}.",
                timeout_ms < shard.busy_timeout_ms ? "decreased" : "increased",
                shard.busy_timeout_ms.count(),
                timeout_ms.count(),
                shard_num);
        }

        if (inserted)
        {
            try
            {
                it->second = shard.queue.emplace(now + timeout_ms, Container{key, std::make_unique<InsertData>(timeout_ms)});
            }
            catch (...)
            {
                shard.iterators.erase(it);
                throw;
            }
        }

        auto queue_it = it->second;
        auto & data = queue_it->second.data;

        chassert(data);
        /// We rely on the fact that entries are being added to the list in order of creation time in `scheduleDataProcessingJob()`
        try
        {
            data->entries.emplace_back(entry);
        }
        catch (...)
        {
            if (inserted)
            {
                NOEXCEPT_SCOPE({
                    shard.queue.erase(queue_it);
                    shard.iterators.erase(it);
                });
            }

            throw;
        }

        /// Queued now: the user keeps the charge until the flush frees it, whichever thread does that.
        if (entry->queued_data_tracker)
        {
            if (auto * user_memory_tracker = getCurrentUserMemoryTracker())
                entry->queued_data_tracker->reparent(user_memory_tracker);
        }

        data->size_in_bytes += entry_data_size;
        progress_future = entry->getFuture();

        LOG_TRACE(log, "Have {} pending inserts in shard {} with total {} bytes of data",
            data->entries.size(), size_t(shard_num), data->size_in_bytes);
        LOG_TEST(log, "Have {} pending inserts in shard {} with total {} bytes of data for the async insert queries '{}'",
            data->entries.size(), size_t(shard_num), data->size_in_bytes, fmt::join(getInsertQueryIds(*data), ", "));

        bool has_enough_bytes = data->size_in_bytes >= (*key.settings)[Setting::async_insert_max_data_size];
        bool has_enough_queries
            = data->entries.size() >= (*key.settings)[Setting::async_insert_max_query_number] && isDeduplicationEnabledForInsert(*key.settings);

        auto max_busy_timeout_exceeded = [&shard, &settings, &now, &flush_time_points]() -> bool
        {
            if (!settings[Setting::async_insert_use_adaptive_busy_timeout] || !TSA_SUPPRESS_WARNING_FOR_READ(shard.last_insert_time) || !flush_time_points.first)
                return false;

            auto max_ms = saturatedMilliseconds(settings[Setting::async_insert_busy_timeout_max_ms].totalMilliseconds());
            return *TSA_SUPPRESS_WARNING_FOR_READ(shard.last_insert_time) + max_ms < now && *flush_time_points.first + max_ms < *flush_time_points.second;
        };

        /// Here we check whether we have hit the limit on the maximum data size in the buffer or
        /// if the elapsed time since the last insert exceeds the maximum busy wait timeout.
        /// We also use the limit settings from the query context.
        /// This works because queries with the same set of settings are already grouped together.
        if (!flush_stopped && (has_enough_bytes || has_enough_queries || max_busy_timeout_exceeded()))
        {
            LOG_TRACE(log, "Scheduling async insert processing job because {}",
                      has_enough_bytes ? "enough bytes accumulated" :
                      has_enough_queries ? "enough queries accumulated" :
                      "maximum busy wait timeout exceeded");
            data->timeout_ms = Milliseconds::zero();
            data->trackFlush(shard.in_flight_flushes);
            data_to_process = std::move(data);

            NOEXCEPT_SCOPE({
                shard.iterators.erase(it);
                shard.queue.erase(queue_it);
            });
        }

        shard.last_insert_time = now;
        shard.busy_timeout_ms = timeout_ms;

        CurrentMetrics::add(CurrentMetrics::PendingAsyncInsert);
        ProfileEvents::increment(ProfileEvents::AsyncInsertQuery);
        ProfileEvents::increment(ProfileEvents::AsyncInsertBytes, entry_data_size);

        /// Account the entry as pending unconditionally, even when it is flushed right away.
        /// Everything that leaves the queue is discounted in 'scheduleDataProcessingJob' and in 'clear'.
        if (inserted)
            CurrentMetrics::add(CurrentMetrics::AsynchronousInsertQueueSize);
        CurrentMetrics::add(CurrentMetrics::AsynchronousInsertQueueBytes, entry_data_size);

        if (!data_to_process)
            shard.are_tasks_available.notify_one();
    }

    /// Pool admission can wait for a running flush to finish. Keep that backpressure on this
    /// producer, but allow other inserts to append to their buffers in the same queue shard.
    if (data_to_process)
    {
        CPULeaseParkGuard park;
        scheduleDataProcessingJob(key, std::move(data_to_process), getContext(), shard_num);
    }

    return PushResult
    {
        .status = PushResult::OK,
        .future = std::move(progress_future),
        .async_accepted_bytes = entry_data_size,
        .insert_data_buffer = nullptr,
    };
}

AsynchronousInsertQueue::Milliseconds AsynchronousInsertQueue::getBusyWaitTimeoutMs(
    const Settings & settings,
    const QueueShard & shard,
    const QueueShardFlushTimeHistory::TimePoints & flush_time_points,
    std::chrono::steady_clock::time_point now) const
{
    if (!settings[Setting::async_insert_use_adaptive_busy_timeout])
        return saturatedMilliseconds(settings[Setting::async_insert_busy_timeout_max_ms].totalMilliseconds());

    const auto max_ms = saturatedMilliseconds(settings[Setting::async_insert_busy_timeout_max_ms].totalMilliseconds());
    const auto min_ms = std::min(std::max(saturatedMilliseconds(settings[Setting::async_insert_busy_timeout_min_ms].totalMilliseconds()), Milliseconds(1)), max_ms);

    auto normalize = [&min_ms, &max_ms](const auto & t_ms) { return std::min(std::max(t_ms, min_ms), max_ms); };

    if (!shard.last_insert_time || !flush_time_points.first)
        return normalize(shard.busy_timeout_ms);

    const auto & last_insert_time = *shard.last_insert_time;
    const auto & [t1, t2] = std::tie(*flush_time_points.first, *flush_time_points.second);
    const double increase_rate = settings[Setting::async_insert_busy_timeout_increase_rate];
    const double decrease_rate = settings[Setting::async_insert_busy_timeout_decrease_rate];

    const auto decreased_timeout_ms = std::min(
        std::chrono::duration_cast<Milliseconds>(shard.busy_timeout_ms / (1.0 + decrease_rate)), shard.busy_timeout_ms - Milliseconds(1));

    /// Increase the timeout for frequent inserts.
    if (last_insert_time + min_ms > now)
    {
        auto timeout_ms = std::max(
            std::chrono::duration_cast<Milliseconds>(shard.busy_timeout_ms * (1.0 + increase_rate)),
            shard.busy_timeout_ms + Milliseconds(1));

        return normalize(timeout_ms);
    }
    /// Decrease the timeout if inserts are not frequent,
    /// that is, if the time since the last insert and the difference between the last two queue flushes were both
    /// long enough (exceeding the adjusted timeout).
    /// This ensures the timeout value converges to the minimum over time for non-frequent inserts.
    if (last_insert_time + decreased_timeout_ms < now && t1 + decreased_timeout_ms < t2)
        return normalize(decreased_timeout_ms);

    return normalize(shard.busy_timeout_ms);
}

void AsynchronousInsertQueue::validateSettings(const Settings & settings, LoggerPtr log)
{
    const auto max_ms = std::chrono::milliseconds(settings[Setting::async_insert_busy_timeout_max_ms].totalMilliseconds());

    if (max_ms == std::chrono::milliseconds::zero())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting 'async_insert_busy_timeout_max_ms' can't be zero");

    if (!settings[Setting::async_insert_use_adaptive_busy_timeout])
        return;

    /// Adaptive timeout settings.
    const auto min_ms = std::chrono::milliseconds(settings[Setting::async_insert_busy_timeout_min_ms].totalMilliseconds());

    if (min_ms > max_ms && log)
        LOG_WARNING(
            log,
            "Setting 'async_insert_busy_timeout_min_ms'={} is greater than 'async_insert_busy_timeout_max_ms'={}. Ignoring "
            "'async_insert_busy_timeout_min_ms'",
            min_ms.count(),
            max_ms.count());

    if (settings[Setting::async_insert_busy_timeout_increase_rate] <= 0)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting 'async_insert_busy_timeout_increase_rate' must be greater than zero");

    if (settings[Setting::async_insert_busy_timeout_decrease_rate] <= 0)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting 'async_insert_busy_timeout_decrease_rate' must be greater than zero");
}

bool AsynchronousInsertQueue::checkInsideTransaction(const ContextPtr & query_context)
{
    const auto & settings = query_context->getSettingsRef();
    if (!query_context->getCurrentTransaction() && !settings[Setting::implicit_transaction])
        return false;

    if (settings[Setting::throw_on_unsupported_query_inside_transaction])
    {
        if (settings[Setting::implicit_transaction])
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Async inserts with 'implicit_transaction' are not supported");
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Async inserts inside transactions are not supported");
    }
    return true;
}

void AsynchronousInsertQueue::flush(const std::vector<StorageID> & tables)
{
    if (tables.empty())
    {
        flushAll();
        return;
    }

    LOG_DEBUG(log, "Requested to flush asynchronous insert queue for tables: {}", fmt::join(tables, ", "));

    auto affected_set = std::set<std::string>{};
    std::vector<std::shared_future<void>> futures_to_wait;

    {
        std::vector<Queue> queues_to_flush(pool_size);

        std::lock_guard flush_lock(flush_mutex);

        for (size_t i = 0; i < pool_size; ++i)
        {
            auto & shard = queue_shards[i];
            std::lock_guard lock(shard.mutex);
            auto & queue = shard.queue;

            /// Moving the buckets out of the queue frees its nodes and keys, which were allocated without
            /// charging the pushing query, so this must not credit whoever asked for the flush either.
            ServerOwnedMemoryScope queue_bookkeeping_not_charged_to_the_flush;

            for (auto it = queue.begin(); it != queue.end();)
            {
                const auto storage = it->second.key.getStorageID();
                /// it is not strict match of database and table name
                /// async insert queue does not store database name always
                if (tables.end() == std::find(tables.begin(), tables.end(), storage))
                {
                    ++it;
                    continue;
                }

                affected_set.emplace(storage.getNameForLogs());
                queues_to_flush[i].emplace(it->first, std::move(it->second));
                NOEXCEPT_SCOPE({
                    shard.iterators.erase(it->second.key.hash);
                    it = queue.erase(it);
                });
            }
        }

        size_t total_queries = 0;
        size_t total_bytes = 0;
        size_t total_entries = 0;

        for (size_t i = 0; i < pool_size; ++i)
        {
            auto & queue = queues_to_flush[i];
            total_queries += queue.size();
            for (auto & [_, entry] : queue)
            {
                total_bytes += entry.data->size_in_bytes;
                total_entries += entry.data->entries.size();
                futures_to_wait.emplace_back(entry.data->ready_future);

                // that call is blocking when pool is full
                // and we are under flush_mutex lock so other flushes are blocked too
                // but other pending inserts are not blocked and can be processed concurrently
                scheduleDataProcessingJob(entry.key, std::move(entry.data), getContext(), i, CurrentThread::getGroup());
            }
        }

        /// What is left of the buckets is the queue's own bookkeeping, allocated without charging the pushing
        /// query, so it is released the same way rather than credited to the query asking for the flush.
        {
            ServerOwnedMemoryScope queue_bookkeeping_not_charged_to_the_flush;
            queues_to_flush.clear();
        }

        /// Note that jobs scheduled before the call of 'flush' are not counted here.
        LOG_DEBUG(log,
            "Will wait for finishing of {} flushing jobs (about {} inserts, {} bytes, {} distinct queries) for tables: {}",
            futures_to_wait.size(), total_entries, total_bytes, total_queries, fmt::join(affected_set, ", "));

    }
    /// Wait only for batches collected and scheduled by this `flush` call.
    /// Batches already removed by producers or deadline workers are not included,
    /// even if they are still waiting for pool admission. Unlike `flushAll`, this
    /// does not wait on `in_flight_flushes`, which also counts unrelated tables.
    /// Other pending inserts can continue concurrently.
    for (auto & future : futures_to_wait)
        future.wait();

    LOG_DEBUG(log, "Finished flushing {} of asynchronous insert queue for tables: {}", futures_to_wait.size(), fmt::join(affected_set, ", "));
}

void AsynchronousInsertQueue::flushAll()
{
    std::lock_guard flush_lock(flush_mutex);

    LOG_DEBUG(log, "Requested to flush asynchronous insert queue");

    /// Disable background flushes to avoid adding new elements to the queue.
    flush_stopped = true;
    SCOPE_EXIT({ flush_stopped = false; });

    std::vector<Queue> queues_to_flush(pool_size);

    /// As in `flush`: the queue's nodes and keys were allocated without charging the pushing query, so moving
    /// them out and releasing them must not credit this one.
    SCOPE_EXIT({
        ServerOwnedMemoryScope queue_bookkeeping_not_charged_to_the_flush;
        queues_to_flush.clear();
    });

    {
        ServerOwnedMemoryScope queue_bookkeeping_not_charged_to_the_flush;
        for (size_t i = 0; i < pool_size; ++i)
        {
            std::lock_guard lock(queue_shards[i].mutex);
            queues_to_flush[i] = std::move(queue_shards[i].queue);
            queue_shards[i].iterators.clear();
        }
    }

    size_t total_queries = 0;
    size_t total_bytes = 0;
    size_t total_entries = 0;

    for (size_t i = 0; i < pool_size; ++i)
    {
        auto & queue = queues_to_flush[i];
        total_queries += queue.size();
        for (auto & [_, entry] : queue)
        {
            total_bytes += entry.data->size_in_bytes;
            total_entries += entry.data->entries.size();
            scheduleDataProcessingJob(entry.key, std::move(entry.data), getContext(), i);
        }
    }

    /// Note that jobs scheduled before the call of 'flushAll' are not counted here.
    LOG_DEBUG(log,
        "Will wait for finishing of {} flushing jobs (about {} inserts, {} bytes, {} distinct queries)",
        pool.active(), total_entries, total_bytes, total_queries);

    /// A removed batch can contain already acknowledged inserts while still waiting for
    /// pool admission. `flush_stopped` and the shard locks above ensure no new batches
    /// can enter this state until the forced flush finishes. Wait without the shard mutex
    /// so producers can continue buffering and submitting the batches already removed.
    for (auto & shard : queue_shards)
    {
        auto in_flight = shard.in_flight_flushes.load();
        while (in_flight)
        {
            shard.in_flight_flushes.wait(in_flight);
            in_flight = shard.in_flight_flushes.load();
        }
    }

    /// Wait until all jobs are finished. That includes also jobs
    /// that were scheduled before the call of 'flushAll'.
    /// All other pending inserts are blocked by 'flush_stopped'.
    pool.wait();

    LOG_DEBUG(log, "Finished flushing of asynchronous insert queue");
}

void AsynchronousInsertQueue::processBatchDeadlines(size_t shard_num) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    auto & shard = queue_shards[shard_num];

    while (!shutdown)
    {
        std::vector<Container> entries_to_flush;
        {
            std::unique_lock lock(shard.mutex);

            const auto rel_time
                = std::min(shard.busy_timeout_ms, saturatedMilliseconds(getContext()->getSettingsRef()[Setting::async_insert_poll_timeout_ms].totalMilliseconds()));
            shard.are_tasks_available.wait_for(
                lock,
                rel_time,
                [&shard, this] TSA_NO_THREAD_SAFETY_ANALYSIS
                {
                    if (shutdown)
                        return true;

                    if (!shard.queue.empty() && shard.queue.begin()->first < std::chrono::steady_clock::now())
                        return true;

                    return false;
                });

            if (shutdown)
                return;

            if (flush_stopped)
                continue;

            const auto now = std::chrono::steady_clock::now();

            while (true)
            {
                if (shard.queue.empty() || shard.queue.begin()->first > now)
                    break;

                auto it = shard.queue.begin();

                NOEXCEPT_SCOPE({
                    /// The only exception that is possible here is MEMORY_LIMIT_EXCEEDED, by blocking them it is highly unlikely that we will fail here.
                    /// Besides it is not possible to write exception safe code here even with proper rollback, since the object can be moved out already (we can do copy, but this is more costly)
                    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);

                    shard.iterators.erase(it->second.key.hash);

                    it->second.data->trackFlush(shard.in_flight_flushes);
                    entries_to_flush.emplace_back(std::move(it->second));

                    shard.queue.erase(it);
                });
            }
        }

        for (auto & entry : entries_to_flush)
            scheduleDataProcessingJob(entry.key, std::move(entry.data), getContext(), shard_num);
    }
}

namespace
{

using TimePoint = std::chrono::time_point<std::chrono::system_clock>;

void appendElementsToLogSafe(
    AsynchronousInsertLog & log, std::vector<AsynchronousInsertLogElement> elements, TimePoint flush_time, const String & flush_exception)
try
{
    using Status = AsynchronousInsertLogElement::Status;

    for (auto & elem : elements)
    {
        elem.flush_time = timeInSeconds(flush_time);
        elem.flush_time_microseconds = timeInMicroseconds(flush_time);
        elem.exception = flush_exception;
        elem.status = flush_exception.empty() ? Status::Ok : Status::FlushError;
        log.add([&](AsynchronousInsertLogElement & element) { element = elem; });
    }
}
catch (...)
{
    tryLogCurrentException("AsynchronousInsertQueue", "Failed to add elements to AsynchronousInsertLog");
}

void convertBlockToHeader(Block & block, const Block & header, const ContextPtr & context)
{
    auto converting_dag = ActionsDAG::makeConvertingActions(
        block.getColumnsWithTypeAndName(),
        header.getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Name,
        context);

    auto converting_actions = std::make_shared<ExpressionActions>(std::move(converting_dag));
    converting_actions->execute(block);
}

String serializeQuery(const IAST & query, size_t max_length)
{
    /// As `executeQuery` logs it: credentials anywhere in the text are hidden before it is cut.
    String text = query.formatForLogging();
    maskCredentialsInText(text);
    return wipeSensitiveDataAndCutToLength(std::move(text), max_length, false);
}

}

void AsynchronousInsertQueue::processData(
    const InsertQuery & key, InsertDataPtr data, ContextPtr global_context, ThreadGroupPtr current_query_thread_group, QueueShardFlushTimeHistory & queue_shard_flush_time_history)
try
{
    if (!data)
        return;

    SCOPE_EXIT(CurrentMetrics::sub(CurrentMetrics::PendingAsyncInsert, data->entries.size()));

    /// A batch may have left the shard queue before shutdown and waited for pool admission.
    /// Check when the worker starts, after that wait, so the non-flushing shutdown path
    /// also cancels detached batches through the normal exception and accounting cleanup.
    if (shutdown && !flush_on_shutdown)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Async insert cancelled during shutdown");

    DB::setThreadName(ThreadName::ASYNC_INSERT_QUEUE);

    const auto & insert_query = assert_cast<const ASTInsertQuery &>(*key.query);

    /// Whether an insert keeps the client identity is decided when it is queued (see `InsertQuery::kept_client_identity`),
    /// but a storage that uses it (e.g. a materialized view with `SQL SECURITY DEFINER`) can be created before the batch
    /// is flushed. Then the entries of clients with different identities are flushed separately, each with its own
    /// identity, as if they were queued after the storage was created.
    if (!key.kept_client_identity && insert_query.table_id && data->entries.size() > 1)
    {
        const QuotaClientIdentity & first_identity = data->entries.front()->client_identity;
        const bool identities_differ = std::ranges::any_of(
            data->entries, [&](const auto & entry) { return !(entry->client_identity == first_identity); });

        if (identities_differ)
        {
            auto table = DatabaseCatalog::instance().tryGetTable(insert_query.table_id, global_context);
            if (table && insertUsesClientIdentity(table, global_context))
            {
                LOG_DEBUG(log, "Flushing the asynchronous inserts of clients with different identities separately, "
                    "because the insert now reaches a storage that uses the client identity");

                /// The entries that are moved to a group are accounted (`PendingAsyncInsert`) and finished by the flush
                /// of the group; the ones left in `data` on an exception, by this call.
                while (!data->entries.empty())
                {
                    InsertQuery group_key(key);
                    group_key.kept_client_identity = data->entries.front()->client_identity;
                    auto group = std::make_unique<InsertData>(data->timeout_ms);

                    for (auto it = data->entries.begin(); it != data->entries.end();)
                    {
                        auto next = std::next(it);
                        if ((*it)->client_identity == *group_key.kept_client_identity)
                        {
                            group->size_in_bytes += (*it)->chunk.byteSize();
                            group->entries.splice(group->entries.end(), data->entries, it);
                        }
                        it = next;
                    }
                    data->size_in_bytes -= std::min(data->size_in_bytes, group->size_in_bytes);

                    processData(group_key, std::move(group), global_context, current_query_thread_group, queue_shard_flush_time_history);
                }
                return;
            }
        }
    }

    bool internal = true;
    bool async_insert = true;

    /// Disabled query spans. Could be activated by initializing this to a SpanHolder
    std::shared_ptr<OpenTelemetry::SpanHolder> query_span{nullptr};

    /// 'resetParser' doesn't work for parallel parsing.
    key.settings->set("input_format_parallel_parsing", false);
    /// It maybe insert into distributed table.
    /// We want the remote part to decide if the insert will be async or not.
    key.settings->setDefaultValue("async_insert");

    /// Declared before `insert_context` so it's freed before the detach below reparents the tracker to
    /// `total_memory_tracker`; it accumulates access info charged to the inserting user while attached.
    DB::QueryScope query_scope;

    auto insert_context = Context::createCopy(global_context);
    insert_context->makeQueryContext();

    /// Created before the scope exists, so nothing charged the flush for it; release it the same way, before
    /// the scope ends, so what it accumulated while attached is settled with the flush instead.
    SCOPE_EXIT_SAFE({
        ServerOwnedMemoryScope flush_context_not_charged_to_the_flush;
        insert_context.reset();
    });

    /// Rethrown first in the guarded block below, so a failed identity restore is logged and inserts nothing.
    std::exception_ptr identity_exception;
    try
    {
        /// Fail closed if the authentication method that queued this insert has expired between enqueue
        /// and flush. The synchronous path re-checks per query in `Session::checkIfUserIsStillValid`; the
        /// deferred flush has no session, so without this a token could enqueue data just before expiry
        /// and have the server flush it afterwards. The per-method expiry is part of the batching key, so
        /// every entry in this batch shares it and they all fail closed together. 0 means no expiry.
        if (key.authentication_valid_until != 0)
        {
            const time_t now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
            if (now > key.authentication_valid_until)
                throw Exception(ErrorCodes::USER_EXPIRED, "Authentication method used to submit the deferred insert has expired");
        }

        /// Access rights must be checked for the user who executed the initial INSERT query.
        if (key.user_id)
        {
            /// Replay the whole originating identity in one call: the external (pushed) roles, the
            /// credential grant limit and its expiry are restored together with the user, so a limited
            /// credential does not regain the full user's rights and a pushed-role session does not fail
            /// role revalidation.
            insert_context->setUser(*key.user_id, key.external_roles, key.authentication_grants, key.authentication_valid_until);
            FailPointInjection::pauseFailPoint(FailPoints::async_insert_flush_pause_after_set_user);
            /// `current_roles` are the session's *effective* current roles, which already include the
            /// external roles restored above. Re-apply them without the grant check: external roles are not
            /// locally granted, so a checked re-apply would throw `SET_NON_GRANTED_ROLE`; the locally
            /// granted current roles are kept and the external ones come from `setUser`.
            insert_context->setCurrentRoles(key.current_roles, /*check_grants=*/ false);
        }
    }
    catch (...)
    {
        identity_exception = std::current_exception();
        /// A partially restored identity must not be used to log the failure.
        insert_context = Context::createCopy(global_context);
        insert_context->makeQueryContext();
    }

    /// Context::setUser only restores the access-control identity, not the ClientInfo user
    /// names. Restore them from the originating query so currentUser()/user()/
    /// authenticatedUser() and the materialized views triggered by the flush observe the
    /// inserting user instead of an empty string.
    insert_context->setCurrentUserName(key.current_user);
    insert_context->setInitialUserName(key.initial_user);
    insert_context->setAuthenticatedUserName(key.authenticated_user);
    /// The flush has no client of its own: its entries were submitted by clients with different addresses and
    /// quota keys, which select different buckets of a keyed quota. So neither is restored, the context has no
    /// quota, and every entry is charged to the quota of the query that submitted it instead: the rows and bytes
    /// while the entries are processed (see `InsertData::Entry::chargeQuota`), the rest in `chargeFlushToQuotas`.
    insert_context->setQuotaAccountedByCaller();
    /// What the entries have in common of the identity of their clients is still restored for the storages that charge
    /// a quota of their own by it (the remote servers the flush writes to, a `Buffer`, a materialized view that runs
    /// as its definer): all of it for an insert that reaches such a storage, whose entries all have the same identity
    /// (see `InsertQuery::kept_client_identity`, and above for such a storage created after the entries were queued),
    /// and what happens to be the same for any other insert. The normalized query hash is restored below.
    const QuotaClientIdentity * common_client_identity = data->entries.empty() ? nullptr : &data->entries.front()->client_identity;
    auto all_entries_have = [&](auto field)
    {
        return common_client_identity
            && std::ranges::all_of(data->entries, [&](const auto & entry) { return entry->client_identity.*field == common_client_identity->*field; });
    };
    if (all_entries_have(&QuotaClientIdentity::quota_key))
        insert_context->setQuotaClientKey(common_client_identity->quota_key);
    if (all_entries_have(&QuotaClientIdentity::client_address) && !common_client_identity->client_address.empty())
        insert_context->setCurrentAddress(Poco::Net::SocketAddress(common_client_identity->client_address, 0));
    if (all_entries_have(&QuotaClientIdentity::forwarded_for) && !common_client_identity->forwarded_for.empty())
        insert_context->setForwardedFor(common_client_identity->forwarded_for);
    if (!key.auth_initial_address.empty())
        insert_context->setInitialAddress(Poco::Net::SocketAddress(key.auth_initial_address, 0));

    insert_context->setSettings(*key.settings);

    /// Set initial_query_id, because it's used in InterpreterInsertQuery for table lock.
    insert_context->setCurrentQueryId(""); // "" means generate a new query id

    auto insert_query_id = insert_context->getCurrentQueryId();
    auto query_start_time = std::chrono::system_clock::now();

    Stopwatch start_watch{CLOCK_MONOTONIC};
    insert_context->setQueryKind(ClientInfo::QueryKind::INITIAL_QUERY);
    insert_context->setInitialQueryStartTime(query_start_time);
    insert_context->setCurrentQueryId(insert_query_id);
    insert_context->setInitialQueryId(insert_query_id);

    if (current_query_thread_group)
    {
        /// that means that flush async insert is called from some SYSTEM FLUSH ASYNC QUEUE,
        /// it is important to account profile events and other things correctly
        query_scope = QueryScope::createForFlushAsyncInsert(insert_context, current_query_thread_group);

        /// This log line is useful to understand if async insert is flushed in the context of some query and which one
        if (auto query_context = current_query_thread_group->query_context.lock())
            LOG_DEBUG(log, "Processing async insert as a part of a query with query_id: {}", query_context->getCurrentQueryId());
    }
    else
        query_scope = QueryScope::create(insert_context);

    /// `system.query_thread_log` needs the query context, which now dies before the detach would write it.
    SCOPE_EXIT_SAFE(CurrentThread::finalizePerformanceCounters());
    /// Count the flush inside its own query scope, so that it lands on the same
    /// `system.query_log` row as the rest of the flush accounting, whatever triggered it.
    ProfileEvents::increment(ProfileEvents::AsyncInsertFlush);

    LOG_TRACE(log, "Processing batch insert of {} async inserts with {} bytes of data", data->entries.size(), data->size_in_bytes);
    LOG_TEST(log, "Processing batch insert for the async inserts '{}'", fmt::join(getInsertQueryIds(*data), ", "));

    String query_for_logging = serializeQuery(*key.query, insert_context->getSettingsRef()[Setting::log_queries_cut_to_length]);
    UInt64 normalized_query_hash = normalizedQueryHash(query_for_logging, false);

    /// Make the hash available to the parts of the insert that account `NORMALIZED_QUERY_HASH` quotas but do not
    /// otherwise have it: the `CountingTransform`s of the materialized views that run as their definer, whose
    /// quota is charged with what the views write. The normal query path does this in `executeQuery`, but async
    /// insert flushes build the interpreter directly, so without this every async insert pattern would charge
    /// such a quota to hash `0` and share a single bucket. If all the entries were submitted by queries with the
    /// same hash (as those of an insert that reaches such a view are, see `InsertQuery::kept_client_identity`),
    /// it is their hash, as for a synchronous insert, otherwise the hash of the flush. The quotas of the submitted
    /// `INSERT`s are charged by the hashes of those queries (see `InsertData::Entry::client_identity`).
    insert_context->setNormalizedQueryHash(all_entries_have(&QuotaClientIdentity::normalized_query_hash)
        ? common_client_identity->normalized_query_hash
        : normalized_query_hash);

    /// We add it to the process list so
    /// a) it appears in system.processes
    /// b) can be cancelled if we want to
    /// c) has an associated process list element where runtime metrics are stored
    auto process_list_entry = insert_context->getProcessList().insert(
        query_for_logging,
        normalized_query_hash,
        key.query.get(),
        insert_context,
        start_watch.getStart(),
        internal);

    auto query_status = process_list_entry->getQueryStatus();

    /// What the flush reads (e.g. the scalar subqueries of the materialized views that run as the user who inserts) is
    /// charged to the quotas of the queries that submitted the inserts. The buckets that all the entries are charged to,
    /// as the bucket of a quota that the clients do not differ by the key of, are charged with it directly and are checked
    /// against their limits, as for a synchronous insert. The other buckets get their shares in `chargeFlushToQuotas`.
    /// The buckets are compared rather than the quota objects: those of two clients can differ by what the quota is not
    /// keyed by (e.g. the client key or the address under a quota keyed by the user name), and a client can be governed
    /// by several quotas, of which only some are shared with the others.
    auto shared_buckets = std::make_shared<EnabledQuota::Buckets>();
    std::shared_ptr<const EnabledQuota> quota_of_shared_buckets;
    {
        const EnabledQuota * previous_quota = nullptr;
        UInt64 previous_normalized_query_hash = 0;
        for (const auto & entry : data->entries)
        {
            if (!entry->hasQuota())
            {
                shared_buckets->clear();
                break;
            }
            if (!quota_of_shared_buckets)
            {
                quota_of_shared_buckets = entry->quota;
                *shared_buckets = entry->quota->getBucketsForQuery(entry->client_identity.normalized_query_hash);
            }
            else if (entry->quota.get() != previous_quota || entry->client_identity.normalized_query_hash != previous_normalized_query_hash)
            {
                EnabledQuota::intersectBuckets(*shared_buckets, entry->quota->getBucketsForQuery(entry->client_identity.normalized_query_hash));
            }
            if (shared_buckets->empty())
                break;
            previous_quota = entry->quota.get();
            previous_normalized_query_hash = entry->client_identity.normalized_query_hash;
        }
        if (!shared_buckets->empty())
        {
            query_status->setChargeReadOfCaller([quota = quota_of_shared_buckets, buckets = shared_buckets](UInt64 rows, UInt64 bytes)
            {
                quota->usedInBuckets(*buckets, {{QuotaType::READ_ROWS, rows}, {QuotaType::READ_BYTES, bytes}});
            });
        }
    }

    insert_context->setProcessListElement(std::move(query_status));

    String query_database;
    String query_table;

    if (insert_query.table_id)
    {
        query_database = insert_query.table_id.getDatabaseName();
        query_table = insert_query.table_id.getTableName();
        insert_context->setInsertionTable(insert_query.table_id);
    }

    std::unique_ptr<DB::IInterpreter> interpreter;
    QueryPipeline pipeline;
    QueryLogElement query_log_elem;

    auto async_insert_log = global_context->getAsynchronousInsertLog();
    std::vector<AsynchronousInsertLogElement> log_elements;
    if (async_insert_log)
        log_elements.reserve(data->entries.size());

    /// Per-entry write stats, populated during parsing/preprocessing,
    /// used later to communicate results back to waiting clients.
    PerEntryProgress per_entry_progress_results;

    auto add_entry_to_asynchronous_insert_log = [&, query_by_format = NameToNameMap{}](
        const InsertData::EntryPtr & entry,
        const String & exception,
        size_t num_rows,
        size_t num_bytes,
        bool is_flush_error = false) mutable
    {
        /// Track per-entry stats for reporting back to clients on success.
        if (exception.empty())
            per_entry_progress_results[entry.get()] = ResultProgress{num_rows, num_bytes};

        if (!async_insert_log)
            return;

        AsynchronousInsertLogElement elem;
        elem.event_time = timeInSeconds(entry->create_time);
        elem.event_time_microseconds = timeInMicroseconds(entry->create_time);
        elem.database = query_database;
        elem.table = query_table;
        elem.format = entry->format;
        elem.query_id = entry->query_id;
        elem.bytes = num_bytes;
        elem.rows = num_rows;
        elem.exception = exception;
        elem.data_kind = entry->chunk.getDataKind();
        elem.timeout_milliseconds = data->timeout_ms.count();
        elem.flush_query_id = insert_query_id;

        auto get_query_by_format = [&](const String & format) -> const String &
        {
            auto [it, inserted] = query_by_format.try_emplace(format);
            if (!inserted)
                return it->second;

            auto query = key.query->clone();
            assert_cast<ASTInsertQuery &>(*query).format = format;
            it->second = serializeQuery(*query, insert_context->getSettingsRef()[Setting::log_queries_cut_to_length]);
            return it->second;
        };

        elem.query_for_logging = get_query_by_format(entry->format);

        if (is_flush_error)
        {
            /// Per-entry conversion failure at flush: log immediately as `FlushError` with a real `flush_time`.
            appendElementsToLogSafe(*async_insert_log, {std::move(elem)}, std::chrono::system_clock::now(), exception);
        }
        else if (!elem.exception.empty())
        {
            elem.status = AsynchronousInsertLogElement::ParsingError;
            async_insert_log->add([&](AsynchronousInsertLogElement & element) { element = elem; });
        }
        else
        {
            elem.status = AsynchronousInsertLogElement::Ok;
            log_elements.push_back(std::move(elem));
        }
    };

    try
    {
        if (identity_exception)
            std::rethrow_exception(identity_exception);

        interpreter = std::make_unique<InterpreterInsertQuery>(
            key.query,
            insert_context,
            (*key.settings)[Setting::insert_allow_materialized_columns],
            false,
            false,
            true);

        pipeline = interpreter->execute().pipeline;
        chassert(pipeline.pushing());

        /// Propagate the process list element to the pipeline so that the executor enables
        /// per-processor profiling (otherwise elapsed_us and *_wait_elapsed_us stay zero in
        /// system.processors_profile_log for async insert flushes). The normal query path does
        /// this in executeQuery, but the flush builds and runs the pipeline directly.
        pipeline.setProcessListElement(insert_context->getProcessListElement());

        query_log_elem = logQueryStart(
            query_start_time,
            insert_context,
            query_for_logging,
            normalized_query_hash,
            key.query,
            pipeline,
            interpreter.get(),
            internal,
            /*log_as_internal=*/ internal,
            query_database,
            query_table,
            async_insert);
    }
    catch (...)
    {
        /// The entries are finished with the exception only later, in `finishWithException`,
        /// so count their failure now, before the snapshot of the profile events charged to the quotas.
        countFailureOfUnfinishedEntries(*data);
        logExceptionBeforeStart(query_for_logging, normalized_query_hash, insert_context, key.query, query_span, start_watch.elapsedMilliseconds(), internal, /*log_as_internal=*/ internal);
        /// A failure to charge the quotas must not replace the exception of the flush, which is reported to the clients.
        try
        {
            chargeFlushToQuotas(*data, per_entry_progress_results, insert_context->getProcessListElementSafe(), *shared_buckets, /*failed_before_start=*/ true);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Cannot charge the quotas for the failed asynchronous insert query id {}", insert_query_id));
        }

        if (async_insert_log)
        {
            for (const auto & entry : data->entries)
                add_entry_to_asynchronous_insert_log(entry, /*exception=*/ "", /*num_rows=*/ 0, entry->chunk.byteSize());

            auto exception = getCurrentExceptionMessage(false);
            auto flush_time = std::chrono::system_clock::now();
            appendElementsToLogSafe(*async_insert_log, std::move(log_elements), flush_time, exception);
        }
        throw;
    }

    /// Whether `chargeFlushToQuotas` was already called for this flush, so that a failure after it does not charge
    /// the quotas a second time.
    bool flush_charged_to_quotas = false;

    auto finish_entries = [&](QueryPipeline && pileline_, size_t num_rows, size_t num_bytes)
    {
        if (!log_elements.empty())
        {
            auto flush_time = std::chrono::system_clock::now();
            appendElementsToLogSafe(*async_insert_log, std::move(log_elements), flush_time, "");
        }

        LOG_DEBUG(log, "Flushed {} rows, {} bytes", num_rows, num_bytes);
        queue_shard_flush_time_history.updateWithCurrentTime();

        /// Run the success callbacks before the profile counters are snapshotted by `logQueryFinish`,
        /// so that the events they increment are attributed to this flush in `system.query_log`.
        for (const auto & entry : data->entries)
        {
            if (!entry->isFinished())
                entry->runOnSuccess();
        }

        LOG_DEBUG(log, "Asynchronous insert query logQueryFinish query_kind '{}', 'query_id {}'", query_log_elem.query_kind, query_log_elem.client_info.current_query_id);
        logQueryFinish(query_log_elem, insert_context, key.query, std::move(pileline_), /*pulling_pipeline=*/false, query_span, QueryResultCacheUsage::None, internal, /*log_as_internal=*/ internal);

        /// After `logQueryFinish`, which finalizes the profile events of the flush, and before the waiting clients
        /// are notified, so that a client sees its quota charged as soon as its insert returns.
        /// The rows are already written at this point, so a failure to charge the quotas (e.g. `MEMORY_LIMIT_EXCEEDED`)
        /// must not be reported to the clients as a failure of their inserts: they would retry and duplicate the data.
        /// It is logged instead, and the quotas are not charged again in the `catch` block below.
        flush_charged_to_quotas = true;
        try
        {
            chargeFlushToQuotas(*data, per_entry_progress_results, insert_context->getProcessListElementSafe(), *shared_buckets, /*failed_before_start=*/ false);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Cannot charge the quotas for the flushed asynchronous insert query id {}", insert_query_id));
        }

        /// Finish entries (and notify waiting clients) after logging,
        /// so that SYSTEM FLUSH LOGS issued right after the async insert
        /// is guaranteed to include the QueryFinish entry.
        for (const auto & entry : data->entries)
        {
            if (!entry->isFinished())
            {
                auto it = per_entry_progress_results.find(entry.get());
                chassert(it != per_entry_progress_results.end());
                entry->finish(it != per_entry_progress_results.end() ? it->second : ResultProgress{});
            }
        }
    };

    try
    {
        Chunk chunk;
        auto header = pipeline.getSharedHeader();

        if (insert_query.table_id)
        {
            if (auto table = DatabaseCatalog::instance().tryGetTable(insert_query.table_id, global_context))
            {
                /// The insert supplies the columns of the header, so their defaults are not computed, except for a value
                /// the format reports as missing (an omitted field, `NULL` as default): its default is computed while
                /// parsing, without the check before it, but the reads are still charged after the flush.
                NameSet supplied_columns;
                for (const auto & column : *header)
                    supplied_columns.insert(column.name);
                data->insert_runs_views = insertRunsViews(table, supplied_columns, global_context);
            }
        }

        if (key.data_kind == AsynchronousInsertQueueDataKind::Parsed)
            chunk = processEntriesWithParsing(key, data, *header, insert_context, log, add_entry_to_asynchronous_insert_log);
        else
            chunk = processPreprocessedEntries(data, *header, insert_context, log, add_entry_to_asynchronous_insert_log);

        ProfileEvents::increment(ProfileEvents::AsyncInsertRows, chunk.getNumRows());

        if (chunk.getNumRows() == 0)
        {
            pipeline.cancel(); // this just cancels the processors
            finish_entries(std::move(pipeline), /*num_rows=*/ 0, /*num_bytes=*/ 0);
            return;
        }

        size_t num_rows = chunk.getNumRows();
        size_t num_bytes = chunk.bytes();

        auto source = std::make_shared<SourceFromSingleChunk>(header, std::move(chunk));
        pipeline.complete(Pipe(std::move(source)));

        {
            CompletedPipelineExecutor completed_executor(pipeline);
            completed_executor.execute();
        }

        finish_entries(std::move(pipeline), num_rows, num_bytes);
    }
    catch (...)
    {
        /// See the comment above about `countFailureOfUnfinishedEntries`.
        countFailureOfUnfinishedEntries(*data);
        bool log_error = true;
        logQueryException(query_log_elem, insert_context, start_watch, key.query, query_span, internal, /*log_as_internal=*/ internal, log_error);
        if (!flush_charged_to_quotas)
        {
            /// See above: the exception of the flush is reported to the clients, and not a failure to charge the quotas.
            try
            {
                chargeFlushToQuotas(*data, per_entry_progress_results, insert_context->getProcessListElementSafe(), *shared_buckets, /*failed_before_start=*/ false);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Cannot charge the quotas for the failed asynchronous insert query id {}", insert_query_id));
            }
        }
        if (!log_elements.empty())
        {
            auto exception = getCurrentExceptionMessage(false);
            auto flush_time = std::chrono::system_clock::now();
            appendElementsToLogSafe(*async_insert_log, std::move(log_elements), flush_time, exception);
        }
        throw;
    }
}
catch (const Exception & e)
{
    finishWithException(key.query, data->entries, e);
}
catch (const Poco::Exception & e)
{
    finishWithException(key.query, data->entries, e);
}
catch (const std::exception & e)
{
    finishWithException(key.query, data->entries, Exception(Exception::CreateFromSTDTag{}, e));
}
catch (...)
{
    finishWithException(key.query, data->entries, Exception(ErrorCodes::UNKNOWN_EXCEPTION, "Unknown exception"));
}

template <typename LogFunc>
Chunk AsynchronousInsertQueue::processEntriesWithParsing(
    const InsertQuery & key,
    const InsertDataPtr & data,
    const Block & header,
    const ContextPtr & insert_context,
    LoggerPtr logger,
    LogFunc && add_to_async_insert_log)
{
    size_t total_rows = 0;
    InsertData::EntryPtr current_entry;
    String current_exception;

    auto create_format = [&] { return getInputFormatFromASTInsertQuery(key.query, false, header, insert_context, nullptr); };
    StreamingFormatExecutor::TransformCreator create_adding_defaults_transform;

    if (insert_context->getSettingsRef()[Setting::input_format_defaults_for_omitted_fields] && insert_context->hasInsertionTableColumnsDescription())
    {
        auto columns = insert_context->getInsertionTableColumnsDescription();
        if (columns->hasDefaults())
            create_adding_defaults_transform = [columns, shared_header = std::make_shared<const Block>(header), insert_context](IInputFormat & format)
            { return std::make_shared<AddingDefaultsTransform>(shared_header, *columns, format, insert_context); };
    }

    auto on_error = [&](const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e)
    {
        current_exception = e.displayText();
        LOG_ERROR(logger, "Failed parsing for insert query id {}. {}",
            current_entry->query_id, current_exception);

        for (size_t i = 0; i < result_columns.size(); ++i)
            result_columns[i]->rollback(*checkpoints[i]);

        current_entry->finish(std::current_exception());
        return 0;
    };

    StreamingFormatExecutor executor(
        header,
        std::move(create_format),
        std::move(on_error),
        data->size_in_bytes,
        data->entries.size(),
        std::move(create_adding_defaults_transform),
        [query_status = insert_context->getProcessListElement()] { return query_status && query_status->isKilled(); });

    auto deduplication_info = DeduplicationInfo::create(/*async_insert=*/true);

    for (const auto & entry : data->entries)
    {
        current_entry = entry;

        const auto * bytes = entry->chunk.asString();
        if (!bytes)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Expected entry with data kind Parsed. Got: {}", entry->chunk.getDataKind());

        size_t num_bytes = bytes->size();
        const bool has_quota = entry->hasQuota();

        if (has_quota)
        {
            /// A quota exhausted by the previous inserts rejects the entry before any work is done for it.
            try
            {
                entry->checkQuota(data->insert_runs_views);
            }
            catch (const Exception & e)
            {
                if (e.code() != ErrorCodes::QUOTA_EXCEEDED)
                    throw;
                rejectEntryByQuota(entry, num_bytes, logger, add_to_async_insert_log);
                continue;
            }
        }

        auto buffer = std::make_unique<ReadBufferFromString>(*bytes);
        executor.setQueryParameters(entry->query_parameters);

        size_t num_rows = executor.execute(*buffer, num_bytes);

        if (has_quota && num_rows)
        {
            /// The rows are charged before they are written, like a synchronous insert charges a block when it enters
            /// the pipeline. The bytes are the size of the parsed chunks of this entry, which is what a synchronous insert
            /// charges, independent of the entries of the other clients accumulated in the same columns.
            try
            {
                entry->chargeQuota(num_rows, executor.getLastExecuteBytes());
            }
            catch (const Exception & e)
            {
                if (e.code() != ErrorCodes::QUOTA_EXCEEDED)
                    throw;
                /// Only this entry is not written: the entries of the other clients are not affected by its quota.
                executor.rollbackLastExecute();
                rejectEntryByQuota(entry, num_bytes, logger, add_to_async_insert_log);
                continue;
            }
        }

        total_rows += num_rows;

        /// it is ok if total_rows is 0 here or async_dedup_token is empty
        deduplication_info->setUserToken(entry->async_dedup_token, num_rows);

        add_to_async_insert_log(entry, current_exception, num_rows, num_bytes);
        current_exception.clear();
        entry->resetChunk();
    }

    LOG_DEBUG(logger, "Processed {} rows with parsing them for {} entries", total_rows, data->entries.size());

    Chunk chunk(executor.getResultColumns(), total_rows);
    chunk.getChunkInfos().add(std::move(deduplication_info));
    return chunk;
}

template <typename LogFunc>
Chunk AsynchronousInsertQueue::processPreprocessedEntries(
    const InsertDataPtr & data,
    const Block & header,
    const ContextPtr & context_,
    LoggerPtr logger,
    LogFunc && add_to_async_insert_log)
{
    size_t total_rows = 0;
    auto deduplication_info = DeduplicationInfo::create(/*async_insert=*/true);
    auto result_columns = header.cloneEmptyColumns();

    for (const auto & entry : data->entries)
    {
        const auto * block = entry->chunk.asBlock();
        if (!block)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Expected entry with data kind Preprocessed. Got: {}", entry->chunk.getDataKind());

        Block block_to_insert = *block;
        if (block_to_insert.rows() == 0)
        {
            add_to_async_insert_log(entry, /*exception=*/ "", block_to_insert.rows(), block_to_insert.bytes());
            entry->resetChunk();
            continue;
        }

        const bool has_quota = entry->hasQuota();

        if (has_quota)
        {
            /// A quota exhausted by the previous inserts rejects the entry before any work is done for it.
            try
            {
                entry->checkQuota(data->insert_runs_views);
            }
            catch (const Exception & e)
            {
                if (e.code() != ErrorCodes::QUOTA_EXCEEDED)
                    throw;
                rejectEntryByQuota(entry, block->bytes(), logger, add_to_async_insert_log);
                continue;
            }
        }

        try
        {
            if (!isCompatibleHeader(block_to_insert, header))
                convertBlockToHeader(block_to_insert, header, context_);
        }
        catch (...)
        {
            /// Per-entry isolation: log as `FlushError` (not `ParsingError`) with a real
            /// `flush_time`, via the `is_flush_error` path in `add_to_async_insert_log`.
            const auto exception_msg = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
            LOG_ERROR(logger, "Failed conversion for insert query id {}. {}", entry->query_id, exception_msg);
            add_to_async_insert_log(entry, exception_msg, /*num_rows=*/ 0, block->bytes(), /*is_flush_error=*/ true);
            entry->finish(std::current_exception());
            entry->resetChunk();
            continue;
        }

        if (has_quota)
        {
            /// The rows are charged before they are written, like a synchronous insert charges a block when it enters
            /// the pipeline, and before they are appended to the result, so there is nothing to roll back.
            try
            {
                entry->chargeQuota(block_to_insert.rows(), block_to_insert.bytes());
            }
            catch (const Exception & e)
            {
                if (e.code() != ErrorCodes::QUOTA_EXCEEDED)
                    throw;
                /// Only this entry is not written: the entries of the other clients are not affected by its quota.
                rejectEntryByQuota(entry, block->bytes(), logger, add_to_async_insert_log);
                continue;
            }
        }

        auto columns = block_to_insert.getColumns();
        for (size_t i = 0, s = columns.size(); i < s; ++i)
            result_columns[i]->insertRangeFrom(*columns[i], 0, columns[i]->size());

        total_rows += block_to_insert.rows();

        deduplication_info->setUserToken(entry->async_dedup_token, block_to_insert.rows());

        add_to_async_insert_log(entry, /*exception=*/ "", block_to_insert.rows(), block_to_insert.bytes());
        entry->resetChunk();
    }

    LOG_DEBUG(logger, "Processed {} preprocessed rows for {} entries", total_rows, data->entries.size());

    Chunk chunk(std::move(result_columns), total_rows);
    chunk.getChunkInfos().add(std::move(deduplication_info));
    return chunk;
}

void AsynchronousInsertQueue::countFailureOfUnfinishedEntries(const InsertData & data)
{
    for (const auto & entry : data.entries)
    {
        if (!entry->isFinished())
            entry->countFailure();
    }
}

template <typename LogFunc>
void AsynchronousInsertQueue::rejectEntryByQuota(
    const InsertData::EntryPtr & entry, size_t num_bytes, LoggerPtr logger, LogFunc && add_to_async_insert_log)
{
    const auto exception_message = getCurrentExceptionMessage(/*with_stacktrace=*/ false);
    LOG_ERROR(logger, "The quota does not allow insert query id {}. {}", entry->query_id, exception_message);
    /// Logged as `FlushError` with a real `flush_time`, via the `is_flush_error` path in `add_to_async_insert_log`.
    add_to_async_insert_log(entry, exception_message, /*num_rows=*/ 0, num_bytes, /*is_flush_error=*/ true);
    entry->finish(std::current_exception());
}

void AsynchronousInsertQueue::chargeFlushToQuotas(
    const InsertData & data,
    const PerEntryProgress & per_entry_progress,
    const QueryStatusPtr & process_list_elem,
    const EnabledQuota::Buckets & shared_buckets,
    bool failed_before_start)
{
    /// Like the predefined `errors` counter of a query that failed before it started: the flush has failed for every
    /// query whose insert it carried. `check_exceeded == false`: there is nothing left to reject.
    if (failed_before_start)
    {
        for (const auto & entry : data.entries)
        {
            /// A client that waits for the flush (`wait_for_async_insert = 1`) gets its exception, and its query
            /// counts the error itself.
            if (entry->hasQuota() && !entry->client_waits)
                entry->quota->usedForQuery(entry->client_identity.normalized_query_hash, QuotaType::ERRORS, 1, /* check_exceeded = */ false);
        }
    }

    if (!process_list_elem)
        return;

    /// The entries charged together: the ones with the same quota object and, as far as it selects the bucket, with
    /// the same normalized query hash. Several of them can still belong to one bucket of a quota (the quota objects
    /// of the clients of a quota that is not keyed by the address differ by the address), so what they are charged
    /// with adds up exactly to what the flush produced, whichever way the entries are grouped.
    struct Share
    {
        std::shared_ptr<const EnabledQuota> quota;
        UInt64 normalized_query_hash = 0;
        UInt64 entries = 0;
        UInt64 rows = 0;
        UInt64 failed_entries = 0;
    };

    /// Most often no entry has a quota, and then nothing is allocated.
    VectorWithMemoryTracking<Share> shares;
    MapWithMemoryTracking<std::pair<const EnabledQuota *, UInt64>, size_t> share_index;
    UInt64 total_entries = 0;
    UInt64 total_rows = 0;
    bool has_profile_event_limits = false;

    for (const auto & entry : data.entries)
    {
        UInt64 rows = 0;
        if (auto it = per_entry_progress.find(entry.get()); it != per_entry_progress.end())
            rows = it->second.rows;

        ++total_entries;
        total_rows += rows;

        const bool entry_has_profile_event_limits = entry->quota && entry->quota->hasProfileEventLimits();
        if (!entry->hasQuota() && !entry_has_profile_event_limits)
            continue;
        has_profile_event_limits |= entry_has_profile_event_limits;

        /// The hash only matters to the quotas keyed by it, so the others have one share for all the hashes.
        UInt64 normalized_query_hash = entry->quota->isKeyedByNormalizedQueryHash() ? entry->client_identity.normalized_query_hash : 0;
        auto [it, inserted] = share_index.try_emplace({entry->quota.get(), normalized_query_hash}, shares.size());
        if (inserted)
            shares.push_back(Share{.quota = entry->quota, .normalized_query_hash = normalized_query_hash});

        auto & share = shares[it->second];
        ++share.entries;
        share.rows += rows;
        if (entry->isFailureCounted())
            ++share.failed_entries;
    }

    if (shares.empty())
        return;

    /// What the flush did, it did for all its entries at once, so it is shared in proportion to the rows the entries
    /// have in the flush, or to the number of the entries if the flush has no rows:
    /// - the rows and bytes written by the materialized views that run as the user who inserts (the views that run
    ///   as their definer charge the quota of the definer);
    /// - the rows and bytes read by them, e.g. by their scalar subqueries, except to `shared_buckets`, which are charged
    ///   with them directly (see `QueryStatus::setChargeReadOfCaller`);
    /// - the profile events of the flush, and what the remote servers did for an insert into a `Distributed` table.
    const UInt64 views_rows = process_list_elem->getWrittenRowsAccountedByCaller();
    const UInt64 views_bytes = process_list_elem->getWrittenBytesAccountedByCaller();
    const UInt64 read_rows = process_list_elem->getReadRowsAccountedByCaller();
    const UInt64 read_bytes = process_list_elem->getReadBytesAccountedByCaller();

    VectorWithMemoryTracking<std::pair<ProfileEvents::Event, ProfileEvents::Count>> flush_events;
    if (has_profile_event_limits)
    {
        auto counters = process_list_elem->getInfo(false, /* get_profile_events= */ true).profile_counters;
        auto remote_counters = process_list_elem->getRemoteProfileEvents();

        for (auto event = ProfileEvents::Event(0); event < ProfileEvents::end(); ++event)
        {
            ProfileEvents::Count value = 0;
            if (counters)
                value += (*counters)[event];
            if (remote_counters)
                value += (*remote_counters)[event];
            if (value)
                flush_events.emplace_back(event, value);
        }
    }

    if (!views_rows && !views_bytes && !read_rows && !read_bytes && flush_events.empty())
        return;

    const bool share_by_rows = total_rows != 0;
    const UInt64 total_weight = share_by_rows ? total_rows : total_entries;
    auto weight_of = [&](const Share & share) { return share_by_rows ? share.rows : share.entries; };

    /// The shares are cut off one after another, each one rounded up to what the shares before it left, so they add
    /// up to the whole (the entries with no quota take the rest). The largest go first, so an event that cannot be
    /// divided, like the `AsyncInsertFlush` of the flush itself, is charged to the query with the most rows.
    std::stable_sort(shares.begin(), shares.end(), [&](const Share & lhs, const Share & rhs) { return weight_of(lhs) > weight_of(rhs); });

    UInt64 weight_of_previous_shares = 0;
    for (const auto & share : shares)
    {
        const UInt64 weight_before = weight_of_previous_shares;
        const UInt64 weight_after = weight_before + weight_of(share);
        weight_of_previous_shares = weight_after;

        auto share_of = [&](UInt64 value)
        {
            auto part_up_to = [&](UInt64 weight) { return static_cast<UInt64>((static_cast<UInt128>(value) * weight + total_weight - 1) / total_weight); };
            return part_up_to(weight_after) - part_up_to(weight_before);
        };

        /// `check_exceeded == false` here and below: the flush has already done its work. A quota exhausted by it
        /// rejects the following inserts of its bucket (see `InsertData::Entry::checkQuota`).
        const UInt64 views_rows_of_share = share_of(views_rows);
        const UInt64 views_bytes_of_share = share_of(views_bytes);
        if (views_rows_of_share || views_bytes_of_share)
            share.quota->usedForQuery(
                share.normalized_query_hash,
                {{QuotaType::WRITTEN_ROWS, views_rows_of_share}, {QuotaType::WRITTEN_BYTES, views_bytes_of_share}},
                /* check_exceeded = */ false);

        const UInt64 read_rows_of_share = share_of(read_rows);
        const UInt64 read_bytes_of_share = share_of(read_bytes);
        if (read_rows_of_share || read_bytes_of_share)
            share.quota->usedForQueryOutsideBuckets(
                share.normalized_query_hash,
                shared_buckets,
                {{QuotaType::READ_ROWS, read_rows_of_share}, {QuotaType::READ_BYTES, read_bytes_of_share}},
                /* check_exceeded = */ false);

        if (flush_events.empty() || !share.quota->hasProfileEventLimits())
            continue;

        ProfileEvents::Counters share_counters(VariableContext::Process, /* parent = */ nullptr);
        for (const auto & [event, value] : flush_events)
        {
            /// A failed entry is a failure of the query that submitted it, and not of the others.
            const ProfileEvents::Count value_of_share = event == ProfileEvents::FailedAsyncInsertQuery ? share.failed_entries : share_of(value);
            if (value_of_share)
                share_counters.incrementNoTrace(event, value_of_share);
        }

        auto share_snapshot = share_counters.getPartiallyAtomicSnapshot();
        share.quota->usedProfileEvents(share.normalized_query_hash, {&share_snapshot}, /* check_exceeded = */ false);
    }
}

template <typename E>
void AsynchronousInsertQueue::finishWithException(
    const ASTPtr & query, const std::list<InsertData::EntryPtr> & entries, const E & exception)
{
    tryLogCurrentException("AsynchronousInsertQueue", fmt::format("Failed insertion for query '{}'", query->formatForLogging()));

    for (const auto & entry : entries)
    {
        if (!entry->isFinished())
        {
            /// Make a copy of exception to avoid concurrent usage of
            /// one exception object from several threads.
            entry->finish(std::make_exception_ptr(exception));
        }
    }
}

}
