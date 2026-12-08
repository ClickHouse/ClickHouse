#include <Storages/StorageBuffer.h>

#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnConst.h>
#include <Common/CurrentThread.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/DatabasesCommon.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/addMissingDefaults.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/getColumnFromBlock.h>
#include <Interpreters/ExpressionActions.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Planner/PlannerContext.h>
#include <Planner/Utils.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Processors/Transforms/PartialSortingTransform.h>
#include <Processors/Transforms/ReverseTransform.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <Storages/AlterCommands.h>
#include <Storages/ColumnDefault.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageValues.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/removeGroupingFunctionSpecializations.h>
#include <Storages/IStorage.h>
#include <Storages/VirtualColumnsDescription.h>
#include <base/getThreadId.h>
#include <base/range.h>
#include <base/scope_guard.h>
#include <Columns/IColumn.h>
#include <Common/CurrentMetrics.h>
#include <Common/FailPoint.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/MemoryTracker.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadStatus.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Poco/Net/SocketAddress.h>

#include <span>
#include <tuple>


namespace ProfileEvents
{
    extern const Event StorageBufferFlush;
    extern const Event StorageBufferErrorOnFlush;
    extern const Event StorageBufferPassedAllMinThresholds;
    extern const Event StorageBufferPassedTimeMaxThreshold;
    extern const Event StorageBufferPassedRowsMaxThreshold;
    extern const Event StorageBufferPassedBytesMaxThreshold;
    extern const Event StorageBufferPassedTimeFlushThreshold;
    extern const Event StorageBufferPassedRowsFlushThreshold;
    extern const Event StorageBufferPassedBytesFlushThreshold;
    extern const Event StorageBufferLayerLockReadersWaitMilliseconds;
    extern const Event StorageBufferLayerLockWritersWaitMilliseconds;
}

namespace CurrentMetrics
{
    extern const Metric StorageBufferRows;
    extern const Metric StorageBufferBytes;
    extern const Metric StorageBufferFlushThreads;
    extern const Metric StorageBufferFlushThreadsActive;
    extern const Metric StorageBufferFlushThreadsScheduled;
}


namespace DB
{
namespace Setting
{
    extern const SettingsBool insert_allow_materialized_columns;
    extern const SettingsUInt64 insert_shard_id;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool materialized_views_ignore_errors;
    extern const SettingsBool prefer_localhost_replica;
    extern const SettingsUInt64 readonly;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int INFINITE_LOOP;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
    extern const int USER_EXPIRED;
    extern const int ACCESS_ENTITY_NOT_FOUND;
    extern const int FAULT_INJECTED;
    extern const int FUNCTION_NOT_ALLOWED;
    extern const int QUERY_IS_PROHIBITED;
    extern const int READONLY;
    extern const int TOO_DEEP_RECURSION;
}

namespace FailPoints
{
    extern const char storage_buffer_fail_capturing_flush_identity[];
    extern const char storage_buffer_pause_flush_for_other_identity[];
    extern const char storage_buffer_fail_appending_block[];
    extern const char storage_buffer_fail_after_installing_columns[];
}

/// Access identity captured from the context that initiated an INSERT into a Buffer. A buffered block is
/// flushed to the destination through a nested INSERT; without this it would run under the storage's
/// long-lived, user-less buffer context, which is treated as full access (`Context::getAccess`,
/// `full_access = !user_id`), so a nested Buffer/Alias/Distributed destination would skip the originating
/// user's access checks. Replaying this identity onto the flush context bounds the write by the user who
/// issued the INSERT. Mirrors what `AsynchronousInsertQueue` captures for a deferred flush.
struct BufferWriteIdentity
{
    std::optional<UUID> user_id;
    std::vector<UUID> current_roles;
    std::vector<UUID> external_roles;
    std::shared_ptr<const AccessRightsElements> authentication_grants;
    time_t authentication_valid_until = 0;
    String current_user;
    String initial_user;
    String authenticated_user;
    String quota_key;
    /// The originating client addresses: a downstream `Distributed` destination over a cluster secret
    /// authenticates `initial_user` against `initial_address` on the remote, and IP-keyed quotas are billed
    /// by `current_address`. Without them the flush would use the buffer context's `0.0.0.0`. Their hosts are
    /// batch keys (see hasSameFlushIdentity).
    std::optional<Poco::Net::SocketAddress> current_address;
    std::optional<Poco::Net::SocketAddress> initial_address;
    /// Quota bucket selectors for `KEYED BY forwarded_ip_address` / `KEYED BY normalized_query_hash`; without
    /// them the flush would bill an empty forwarded address and hash 0 from the buffer context. Both are
    /// restored best-effort but are not batch keys (see hasSameFlushIdentity), so a batch bills its first row's
    /// selector.
    String forwarded_for;
    UInt64 normalized_query_hash = 0;

    /// An unset or wildcard address means the client host is unknown, e.g. in the flush of an asynchronous insert.
    static bool isKnownClientHost(const std::optional<Poco::Net::SocketAddress> & address)
    {
        return address && !address->host().isWildcard();
    }

    /// Hosts match for batching when neither imposes a different constraint: the client host only (not the full
    /// socket endpoint - the ephemeral source port is not an authorization boundary), with an unknown host treated
    /// as no constraint.
    static bool sameClientHost(const std::optional<Poco::Net::SocketAddress> & a, const std::optional<Poco::Net::SocketAddress> & b)
    {
        if (isKnownClientHost(a) && isKnownClientHost(b))
            return a->host() == b->host();
        return true;
    }

    /// Two rows may share a buffer shard only when the flush would authorize and attribute them identically.
    /// The comparison covers the user-identity fields that are stable however the rows arrive: the access-control
    /// fields (user, roles, grants), the authentication deadline (the expiry check), the client user names
    /// (`currentUser()` and triggered views), the quota key and the client hosts. The hosts matter because a
    /// `Distributed` over a cluster secret - reached directly or through a dependent materialized view -
    /// authenticates the forwarded `initial_address`, so mixing hosts in one flushed block would let one host's
    /// rows be authorized under another's. Only the host is compared, and an unknown host imposes no constraint, so
    /// the same user's async and sync inserts are not spuriously split (see `03554_connection_crash`); a batch that
    /// mixes them is flushed with an unknown origin (see identityForJoinedBatch).
    /// The forwarded address and normalized query hash are restored best-effort but never compared. A shard is
    /// flushed before it accepts a different identity; with several shards the sink routes different identities to
    /// different shards instead.
    [[nodiscard]] bool hasSameFlushIdentity(const BufferWriteIdentity & other) const
    {
        if (std::tie(user_id, current_roles, external_roles, authentication_valid_until,
                     current_user, initial_user, authenticated_user, quota_key)
            != std::tie(other.user_id, other.current_roles, other.external_roles, other.authentication_valid_until,
                        other.current_user, other.initial_user, other.authenticated_user, other.quota_key))
            return false;

        if (!sameClientHost(current_address, other.current_address) || !sameClientHost(initial_address, other.initial_address))
            return false;

        return sameAuthenticationGrants(other);
    }

    /// Whether a query under `other` may see the diagnostics of a flush under this identity, its log records and its
    /// exception: everything the flush restores that can change its outcome or what it logs is the same. That is the
    /// batch key, with exact client hosts, which a remote shard checks and an IP-keyed quota bills, and the forwarded
    /// address, which a quota may be keyed by. The normalized query hash is not compared: the quota bucket it selects
    /// belongs to a statement of the user, not to one of its sessions.
    [[nodiscard]] bool hasSameFlushOutcome(const BufferWriteIdentity & other) const
    {
        return hasSameFlushIdentity(other)
            && isKnownClientHost(current_address) == isKnownClientHost(other.current_address)
            && isKnownClientHost(initial_address) == isKnownClientHost(other.initial_address)
            && forwarded_for == other.forwarded_for;
    }

private:
    /// Compare the credential grant limit by content, as `AsynchronousInsertQueue` does: a shared_ptr
    /// identity comparison would wrongly split two equal limits coming from different sessions.
    [[nodiscard]] bool sameAuthenticationGrants(const BufferWriteIdentity & other) const
    {
        if (static_cast<bool>(authentication_grants) != static_cast<bool>(other.authentication_grants))
            return false;
        return !authentication_grants || authentication_grants->toStringPrecise() == other.authentication_grants->toStringPrecise();
    }
};

namespace
{

std::shared_ptr<const BufferWriteIdentity> captureWriteIdentity(const ContextPtr & context)
{
    auto identity = std::make_shared<BufferWriteIdentity>();
    identity->user_id = context->getUserID();
    if (identity->user_id)
    {
        identity->current_roles = context->getCurrentRoles();
        identity->external_roles = context->getExternalRoles();
        identity->authentication_grants = context->getAuthenticationGrants();
        identity->authentication_valid_until = context->getAuthenticationValidUntil();
    }
    const auto & client_info = context->getClientInfo();
    identity->current_user = client_info.current_user;
    identity->initial_user = client_info.initial_user;
    identity->authenticated_user = client_info.authenticated_user;
    identity->quota_key = client_info.quota_key;
    identity->current_address = client_info.current_address;
    identity->initial_address = client_info.initial_address;
    identity->forwarded_for = client_info.forwarded_for;
    identity->normalized_query_hash = context->getNormalizedQueryHash();
    return identity;
}

/// The identity to flush a batch with after rows of `joining` (accepted by `hasSameFlushIdentity`) are added to rows
/// buffered under `batch`. A remote shard authenticates the whole flushed block by its `initial_address` against the
/// shard's own policy, which may restrict a user the local policy allows from any host, so the client host is kept
/// only if every row carries it. Otherwise the batch's origin is unknown, which only a shard allowing any host
/// accepts: a row whose host is unknown is never authorized under another row's host.
std::shared_ptr<const BufferWriteIdentity> identityForJoinedBatch(
    const std::shared_ptr<const BufferWriteIdentity> & batch, const BufferWriteIdentity & joining)
{
    if (BufferWriteIdentity::isKnownClientHost(batch->initial_address)
        == BufferWriteIdentity::isKnownClientHost(joining.initial_address))
        return batch;

    auto joined = std::make_shared<BufferWriteIdentity>(*batch);
    joined->initial_address = Poco::Net::SocketAddress();
    return joined;
}

void restoreWriteIdentity(const ContextMutablePtr & insert_context, const BufferWriteIdentity & identity)
{
    /// No originating user means an internal/server-initiated insert; keep the trusted user-less buffer
    /// context, exactly as before this identity propagation was introduced.
    if (!identity.user_id)
        return;

    /// Fail closed if the authentication method that buffered these rows expired before the flush. The
    /// deferred flush has no session to re-validate the user, so without this a token could buffer rows
    /// just before expiry and have a background flush write them afterwards. `AsynchronousInsertQueue`
    /// checks the same way. 0 means no expiry.
    if (identity.authentication_valid_until != 0)
    {
        const time_t now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
        if (now > identity.authentication_valid_until)
            throw Exception(ErrorCodes::USER_EXPIRED, "Authentication method used to buffer the flushed rows has expired");
    }

    /// Replay the originating identity so the nested INSERT (and any further Buffer/Alias/Distributed hop)
    /// is authorized as the user who issued the INSERT, not as the full-access buffer context. The external
    /// roles are not granted locally, so re-apply the current roles without the grant check.
    const String database = insert_context->getCurrentDatabase();
    insert_context->setUser(*identity.user_id, identity.external_roles, identity.authentication_grants, identity.authentication_valid_until);
    insert_context->setCurrentRoles(identity.current_roles, /*check_grants=*/ false);

    /// `setUser` switches to the default database of the user, but a flush keeps the current database of the buffer
    /// context, so the names it does not qualify (the table of a `Distributed` named without a database, a dictionary in
    /// a default expression) resolve the same whoever buffered the rows.
    if (database != insert_context->getCurrentDatabase())
        insert_context->setCurrentDatabaseUnchecked(database, /*allow_empty=*/ true);

    /// setUser restores only the access-control identity, not the ClientInfo user names that
    /// currentUser()/initialUser() and any triggered materialized views observe; restore them too.
    insert_context->setCurrentUserName(identity.current_user);
    insert_context->setInitialUserName(identity.initial_user);
    insert_context->setAuthenticatedUserName(identity.authenticated_user);
    insert_context->setQuotaClientKey(identity.quota_key);

    /// Restore the originating client addresses so a downstream `Distributed` destination over a cluster
    /// secret authenticates the user against the real client address, and IP-keyed quotas bill the
    /// originating bucket, instead of the buffer context's `0.0.0.0`.
    if (identity.current_address)
        insert_context->setCurrentAddress(*identity.current_address);
    if (identity.initial_address)
        insert_context->setInitialAddress(*identity.initial_address);

    /// Restore the remaining quota bucket selectors so a `KEYED BY forwarded_ip_address` or
    /// `KEYED BY normalized_query_hash` quota bills the originating bucket instead of an empty forwarded
    /// address and hash 0 from the buffer context.
    if (!identity.forwarded_for.empty())
        insert_context->setForwardedFor(identity.forwarded_for);
    if (identity.normalized_query_hash != 0)
        insert_context->setNormalizedQueryHash(identity.normalized_query_hash);
}

/// A write forwarded through more tables than this is refused rather than authorized in part: reading the metadata of an
/// `Alias` follows its chain to the end without checks, so the hops beyond would reveal the schema of their target.
constexpr size_t max_forwarded_insert_depth = 16;

/// Checks, without writing, the `INSERT` privileges of the user of `context` that a write into `table` checks as it
/// writes: on the targets of the materialized views that depend on `table`, and hop by hop on every table the write is
/// forwarded to (the target of an `Alias`, the destination of a `Buffer`, the target of a materialized view, the table of
/// a local shard of a `Distributed`, the storage behind a proxy such as a table created from a table function), and so
/// on from each of them. Each is checked for the columns its write names: the whole table for the target of an `Alias`
/// and the destination of a `Buffer`, as `StorageAlias::write` and `BufferSink` check them, and the columns that a
/// `Distributed` sends for the table of its local shard. A materialized view and what is behind it are checked
/// with the rights of its SQL security, as its write is. A remote shard authorizes its part of the write itself. The
/// caller checks `INSERT` on `table`.
void checkForwardedInsertAccess(const StoragePtr & table, const ContextPtr & context, size_t depth = 0)
{
    if (depth >= max_forwarded_insert_depth)
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION,
            "The write into {} is forwarded through more than {} tables, more than can be authorized before writing",
            table->getStorageID().getNameForLogs(),
            max_forwarded_insert_depth);

    /// As `InsertDependenciesBuilder` and `StorageMaterializedView::write` check it.
    const auto check_view_target = [&](const StorageMaterializedView & view)
    {
        const auto target = view.tryGetTargetTable();
        if (!target)
            return;
        const auto view_metadata = view.getInMemoryMetadataPtr(context, false);
        const ContextPtr view_context = view_metadata->getSQLSecurityOverriddenContext(context);
        if (!view.hasInnerTable() && view_metadata->sql_security_type)
        {
            const auto target_metadata = target->getInMemoryMetadataPtr(view_context, false);
            view_context->checkAccess(AccessType::INSERT, target->getStorageID(), target_metadata->getSampleBlockInsertable().getNames());
        }
        checkForwardedInsertAccess(target, view_context, depth + 1);
    };

    auto & catalog = DatabaseCatalog::instance();
    /// With `materialized_views_ignore_errors` the write skips a dependent view that fails, a denial included.
    if (!context->getSettingsRef()[Setting::materialized_views_ignore_errors])
    {
        for (const auto & view_id : catalog.getDependentViews(table->getStorageID()))
        {
            const auto view = catalog.tryGetTable(view_id, context);
            if (const auto * materialized_view = view ? view->as<StorageMaterializedView>() : nullptr)
                check_view_target(*materialized_view);
        }
    }

    StoragePtr next;
    /// The columns the write into `next` names; none for the whole table.
    Names next_columns;
    if (const auto * alias = table->as<StorageAlias>())
    {
        next = alias->tryGetTargetTable();
    }
    else if (const auto * buffer = table->as<StorageBuffer>())
    {
        next = buffer->getDestinationTable();
    }
    else if (const auto * materialized_view = table->as<StorageMaterializedView>())
    {
        check_view_target(*materialized_view);
    }
    else if (const auto * distributed = table->as<StorageDistributed>())
    {
        /// A shard with a local replica among those the write selects (as `DistributedSink` selects them) is written here,
        /// by a nested `INSERT` into its table under this identity, which resolves an empty database name as it does.
        const auto & settings = context->getSettingsRef();
        const auto & remote_table = distributed->getRemoteTableName();
        if (settings[Setting::prefer_localhost_replica] && !remote_table.empty())
        {
            const auto cluster = distributed->getCluster();
            auto shards = std::span(cluster->getShardsInfo());
            if (const UInt64 insert_shard_id = settings[Setting::insert_shard_id])
                shards = insert_shard_id <= shards.size() ? shards.subspan(insert_shard_id - 1, 1) : shards.last(0);
            if (std::ranges::any_of(shards, [](const auto & shard) { return shard.isLocal(); }))
            {
                next = catalog.tryGetTable(
                    context->resolveStorageID(StorageID(distributed->getRemoteDatabaseName(), remote_table)), context);
                /// The nested `INSERT` names the columns `StorageDistributed::write` sends.
                const auto metadata = distributed->getInMemoryMetadataPtr(context, false);
                next_columns = settings[Setting::insert_allow_materialized_columns] ? metadata->getSampleBlock().getNames()
                                                                                    : metadata->getSampleBlockNonMaterialized().getNames();
            }
        }
    }
    else if (const auto * proxy = dynamic_cast<const StorageProxy *>(table.get()))
    {
        /// The same table, which the write into the proxy does not check again.
        checkForwardedInsertAccess(proxy->getNested(), context, depth + 1);
    }

    if (next)
    {
        if (next_columns.empty())
            context->checkAccess(AccessType::INSERT, next->getStorageID());
        else
            context->checkAccess(AccessType::INSERT, next->getStorageID(), next_columns);
        checkForwardedInsertAccess(next, context, depth + 1);
    }
}

/// Runs the current thread, and any thread it starts, in a child of its query's thread group without the client logs
/// queue (`createForExplainAnalyze` makes a plain child), so their log records do not reach the client of the query,
/// while memory and profile events are still accounted to it. Detaching the query's own group instead would race with
/// the other threads of the query that run in it in parallel: whichever finished first would restore the queue for the
/// others.
class LogsHiddenFromClient
{
public:
    explicit LogsHiddenFromClient(ThreadName thread_name)
    {
        if (auto query_thread_group = CurrentThread::getGroup())
        {
            auto thread_group = ThreadGroup::createForExplainAnalyze(query_thread_group);
            thread_group->attachInternalTextLogsQueue(nullptr, LogsLevel::none);
            switcher.emplace(thread_group, thread_name, /*allow_existing_group=*/ true);
            if (CurrentThread::getGroup() != thread_group)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot run in a thread group without the client logs queue");
        }
        else
        {
            /// Without a thread group no other thread can inherit the queue, so hiding the current thread's is enough.
            hide_logs_from_client.emplace();
        }
    }

private:
    std::optional<ThreadGroupSwitcher> switcher;
    std::optional<CurrentThread::HideLogsFromClientScope> hide_logs_from_client;
};

}

std::unique_lock<std::mutex> StorageBuffer::Buffer::lockForReading() const
{
    return lockImpl(/* read= */true);
}
std::unique_lock<std::mutex> StorageBuffer::Buffer::lockForWriting() const
{
    return lockImpl(/* read= */false);
}
std::unique_lock<std::mutex> StorageBuffer::Buffer::tryLock() const
{
    std::unique_lock lock(mutex, std::try_to_lock);
    return lock;
}
std::unique_lock<std::mutex> StorageBuffer::Buffer::lockImpl(bool read) const
{
    std::unique_lock lock(mutex, std::defer_lock);

    Stopwatch watch(CLOCK_MONOTONIC_COARSE);
    lock.lock();
    UInt64 elapsed = watch.elapsedMilliseconds();

    if (read)
        ProfileEvents::increment(ProfileEvents::StorageBufferLayerLockReadersWaitMilliseconds, elapsed);
    else
        ProfileEvents::increment(ProfileEvents::StorageBufferLayerLockWritersWaitMilliseconds, elapsed);

    return lock;
}


StoragePtr StorageBuffer::getDestinationTable() const
{
    if (!destination_id)
        return {};

    auto destination = DatabaseCatalog::instance().tryGetTable(destination_id, getContext());
    if (destination.get() == this)
        throw Exception(ErrorCodes::INFINITE_LOOP, "Destination table is myself. Will lead to infinite loop.");

    return destination;
}


std::string StorageBuffer::Thresholds::toString() const
{
    return fmt::format("time={}, rows={}, bytes={}", time, rows, bytes);
}

StorageBuffer::StorageBuffer(
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    ContextPtr context_,
    size_t num_shards_,
    const Thresholds & min_thresholds_,
    const Thresholds & max_thresholds_,
    const Thresholds & flush_thresholds_,
    const StorageID & destination_id_,
    bool allow_materialized_)
    : IStorage(table_id_)
    , WithContext(context_->getBufferContext())
    , num_shards(num_shards_)
    , buffers(num_shards_)
    , min_thresholds(min_thresholds_)
    , max_thresholds(max_thresholds_)
    , flush_thresholds(flush_thresholds_)
    , destination_id(destination_id_)
    , allow_materialized(allow_materialized_)
    , log(getLogger("StorageBuffer (" + table_id_.getFullTableName() + ")"))
    , bg_pool(getContext()->getBufferFlushSchedulePool())
{
    StorageInMemoryMetadata storage_metadata;
    /// Columns are always resolved by `registerStorageBuffer` under the user's context, so the
    /// destination's structure is never read here under the long-lived context this storage holds.
    storage_metadata.setColumns(columns_);

    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);

    if (num_shards > 1)
    {
        flush_pool = std::make_unique<ThreadPool>(
            CurrentMetrics::StorageBufferFlushThreads, CurrentMetrics::StorageBufferFlushThreadsActive, CurrentMetrics::StorageBufferFlushThreadsScheduled,
            num_shards, 0, num_shards);
    }
    flush_handle = bg_pool->createTask(getStorageID(), log->name() + "/Bg", [this]{ backgroundFlush(); });

    LOG_TRACE(log, "Buffer(flush: ({}), min: ({}), max: ({}))", flush_thresholds.toString(), min_thresholds.toString(), max_thresholds.toString());
}

VirtualColumnsDescription StorageBuffer::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeString>()), "", VirtualsMaterializationPlace::Reader);
    return desc;
}

/// Reads from one buffer (from one block) under its mutex.
class BufferSource final : public ISource
{
    ColumnPtr fillVirtualColumn(const String & name, const DataTypePtr & type, size_t num_rows) const
    {
        if (name == "_table")
            return type->createColumnConst(num_rows, storage_id.getTableName())->convertToFullColumnIfConst();

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown virtual column: '{}'", name);
    }

public:
    BufferSource(
        const Names & column_names_,
        StorageBuffer::Buffer & buffer_,
        const StorageSnapshotPtr & storage_snapshot,
        const StorageID & storage_id_)
        : ISource(std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(column_names_)))
        , buffer(buffer_)
        , storage_id(storage_id_)
        , metadata(storage_snapshot->metadata)
        , metadata_version(storage_snapshot->metadata->metadata_version) {}

    String getName() const override { return "Buffer"; }

protected:
    Chunk generate() override
    {
        Chunk res;

        if (has_been_read)
            return res;
        has_been_read = true;

        std::unique_lock lock(buffer.lockForReading());

        if (!buffer.data.rows() || buffer.metadata_version != metadata_version)
            return res;

        Columns columns;
        columns.reserve(getPort().getHeader().columns());
        for (const auto & packed : getPort().getHeader().getNamesAndTypes())
        {
            const auto & [name, type] = packed;

            if (metadata->isVirtualColumn(name))
                columns.push_back(fillVirtualColumn(name, type, buffer.data.rows()));
            else if (auto physical_column = tryGetColumnFromBlock(buffer.data, metadata->columns.getColumnOrSubcolumn(GetColumnsOptions::All, name)))
                columns.push_back(std::move(physical_column));
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Column or subcolumn '{}' not found in Buffer table", name);
        }

        res.setColumns(std::move(columns), buffer.data.rows());
        return res;
    }

private:
    StorageBuffer::Buffer & buffer;
    StorageID storage_id;
    StorageMetadataPtr metadata;
    int32_t metadata_version;
    bool has_been_read = false;
};


QueryProcessingStage::Enum StorageBuffer::getQueryProcessingStage(
    ContextPtr local_context,
    QueryProcessingStage::Enum to_stage,
    const StorageSnapshotPtr &,
    SelectQueryInfo & query_info) const
{
    if (auto destination = getDestinationTable())
    {
        /// `read` unites the destination with the buffers, so anything past `FetchColumns` has to be merged above both.
        const bool merged_above = to_stage > QueryProcessingStage::FetchColumns;
        if (merged_above)
            to_stage = QueryProcessingStage::WithMergeableState;

        const auto destination_metadata = destination->getInMemoryMetadataPtr(local_context, false);
        const auto stage = destination->getQueryProcessingStage(
            local_context, to_stage, destination->getStorageSnapshot(destination_metadata, local_context), query_info);
        return merged_above ? std::min(stage, QueryProcessingStage::WithMergeableState) : stage;
    }

    return QueryProcessingStage::FetchColumns;
}

bool StorageBuffer::isRemote() const
{
    auto destination = getDestinationTable();
    return destination && destination->isRemote();
}

bool StorageBuffer::readRequiresAnalyzedQuery() const
{
    auto destination = getDestinationTable();
    return destination && destination->readRequiresAnalyzedQuery();
}

void StorageBuffer::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum processed_stage,
    size_t max_block_size,
    size_t num_streams)
{
    storage_snapshot->check(column_names);

    if (processed_stage > QueryProcessingStage::FetchColumns)
    {
        /** For query processing stages after FetchColumns, we do not allow using the same table more than once in the query.
          * For example: SELECT * FROM buffer t1 JOIN buffer t2 USING (column)
          * In that case, we will execute this query separately for the destination table and for the buffer, resulting in incorrect results.
          */
        const auto & current_storage_id = getStorageID();
        auto table_nodes = extractAllTableReferences(query_info.query_tree);
        size_t count_of_current_storage = 0;
        for (const auto & node : table_nodes)
        {
            const auto & table_node = node->as<TableNode &>();
            if (table_node.getStorageID().getFullNameNotQuoted() == current_storage_id.getFullNameNotQuoted())
            {
                count_of_current_storage++;
                if (count_of_current_storage > 1)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "StorageBuffer over Distributed does not support using the same table more than once in the query");
            }
        }
    }

    const auto & metadata_snapshot = storage_snapshot->metadata;

    if (auto destination = getDestinationTable())
    {
        /// Any grant on the destination implies `SHOW_TABLES` on it, so this denies a user with no access to the
        /// destination before the refresh below, which could otherwise cost them remote I/O or show them its errors.
        /// The column-level check needs the destination's metadata, so it is done once the snapshot is taken.
        local_context->checkAccess(AccessType::SHOW_TABLES, destination->getStorageID());

        /// The analyzer refreshes only the `Buffer`, so a data lake destination would keep the snapshot of its last direct query.
        resolveStorageProxy(destination)->updateExternalDynamicMetadataIfExists(local_context);

        /// Resolve subcolumns against the destination's metadata snapshot, which the read below uses too.
        /// It may differ from the Buffer table's layout, so the same dotted identifier can resolve differently there.
        auto destination_metadata_snapshot = destination->getInMemoryMetadataPtr(local_context, false);
        local_context->checkAccess(
            AccessType::SELECT,
            destination->getStorageID(),
            destination_metadata_snapshot->getColumns().getColumnNamesForSelectAccessCheck(
                column_names, local_context, destination->getStorageID()));
        auto destination_lock
            = destination->lockForShare(local_context->getCurrentQueryId(), local_context->getSettingsRef()[Setting::lock_acquire_timeout]);

        auto destination_snapshot = destination->getStorageSnapshot(destination_metadata_snapshot, local_context);
        const auto get_columns_options = GetColumnsOptions(GetColumnsOptions::AllPhysicalAndAliases).withSubcolumns().withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);
        auto destination_columns = destination_snapshot->getColumns(get_columns_options);
        auto our_columns = storage_snapshot->getColumns(get_columns_options);

        /** A requested column can be a dynamic subcolumn - a path inside a `JSON` or a `Dynamic` column.
          * Such subcolumns cannot be enumerated, so they are missing in the lists of columns above,
          * and have to be resolved by name in the corresponding storage snapshot.
          */
        auto get_column = [&](const StorageSnapshotPtr & snapshot, const NamesAndTypesList & columns, const String & column_name)
        {
            if (auto column = columns.tryGetByName(column_name))
                return column;
            return snapshot->tryGetColumn(get_columns_options, column_name);
        };

        auto get_our_column = [&](const String & column_name)
        {
            return get_column(storage_snapshot, our_columns, column_name);
        };

        auto get_destination_column = [&](const String & column_name)
        {
            return get_column(destination_snapshot, destination_columns, column_name);
        };

        const bool dst_has_same_structure = std::all_of(column_names.begin(), column_names.end(), [&](const String & column_name)
        {
            auto dest_column = get_destination_column(column_name);
            if (!dest_column)
                return false;
            auto our_column = get_our_column(column_name);
            return our_column && dest_column->type->equals(*our_column->type);
        });

        if (dst_has_same_structure)
        {
            /// The destination table has the same structure of the requested columns and we can simply read blocks from there.
            destination->read(
                query_plan, column_names, destination_snapshot, query_info,
                local_context, processed_stage, max_block_size, num_streams);
        }
        else
        {
            /// There is a struct mismatch and we need to convert read blocks from the destination table.
            Block header = metadata_snapshot->getSampleBlock();

            /// Dynamic subcolumns are not present in the sample block of the table - add the requested ones explicitly.
            for (const String & column_name : column_names)
            {
                if (header.has(column_name))
                    continue;
                if (auto our_column = get_our_column(column_name))
                    header.insert(ColumnWithTypeAndName(our_column->type, column_name));
            }

            Names columns_intersection = column_names;
            Block header_after_adding_defaults = header;
            for (const String & column_name : column_names)
            {
                auto dest_column = get_destination_column(column_name);
                if (!dest_column)
                {
                    LOG_WARNING(log, "Destination table {} doesn't have column {}. The default values are used.", destination_id.getNameForLogs(), backQuoteIfNeed(column_name));
                    std::erase(columns_intersection, column_name);
                    continue;
                }
                auto our_column = get_our_column(column_name);
                if (our_column && !dest_column->type->equals(*our_column->type))
                {
                    LOG_WARNING(log, "Destination table {} has different type of column {} ({} != {}). Data from destination table are converted.", destination_id.getNameForLogs(), backQuoteIfNeed(column_name), dest_column->type->getName(), our_column->type->getName());
                    header_after_adding_defaults.getByName(column_name) = ColumnWithTypeAndName(dest_column->type, column_name);
                }
            }

            if (columns_intersection.empty())
            {
                LOG_WARNING(log, "Destination table {} has no common columns with block in buffer. Block of data is skipped.", destination_id.getNameForLogs());
            }
            else
            {
                auto src_table_query_info = query_info;
                ActionsDAG converting_dag;
                if (src_table_query_info.prewhere_info || src_table_query_info.row_level_filter)
                {
                    converting_dag = ActionsDAG::makeConvertingActions(
                        header_after_adding_defaults.getColumnsWithTypeAndName(),
                        header.getColumnsWithTypeAndName(),
                        ActionsDAG::MatchColumnsMode::Name,
                        local_context);
                }

                /// The prefix converts the whole sample block, but the filter runs inside the
                /// destination read, where only its own columns are known to have the declared
                /// types. Keep just the filter's outputs; the rest converts after the read as usual.
                /// Only the predicate is converted: an output that merely passes a destination
                /// column through must keep the type the destination will actually produce.
                auto merge_converting_prefix = [&](ActionsDAG filter_dag, String & filter_column_name, bool & remove_filter_column)
                {
                    /// A bare predicate ("USING f", "PREWHERE f") is the very node it carries as data,
                    /// so one name would have to hold both types at once. An alias separates the two
                    /// roles; a computed predicate is already distinct and needs nothing.
                    const auto & predicate = filter_dag.findInOutputs(filter_column_name);
                    if (predicate.type == ActionsDAG::ActionType::INPUT)
                    {
                        /// The destination may have a column of this name, and on SELECT * both reach
                        /// one block, where Block::insert throws.
                        String alias_name = "__buffer_converted_filter";
                        for (size_t i = 0; filter_dag.tryFindInOutputs(alias_name) != nullptr
                                        || header_after_adding_defaults.has(alias_name); ++i)
                            alias_name = "__buffer_converted_filter_" + std::to_string(i);
                        const auto & alias = filter_dag.addAlias(predicate, alias_name);

                        /// The predicate's first occurrence becomes the alias; the node returns once as
                        /// data where it has that role.
                        size_t occurrences = 0;
                        ActionsDAG::NodeRawConstPtrs new_outputs;
                        new_outputs.reserve(filter_dag.getOutputs().size() + 1);
                        for (const auto * output : filter_dag.getOutputs())
                        {
                            if (output != &predicate)
                                new_outputs.push_back(output);
                            else if (++occurrences == 1)
                                new_outputs.push_back(&alias);
                        }
                        if (occurrences > 1 || !remove_filter_column)
                            new_outputs.push_back(&predicate);
                        filter_dag.getOutputs() = std::move(new_outputs);

                        /// The alias is internal to the destination read, so it goes after filtering.
                        filter_column_name = alias_name;
                        remove_filter_column = true;
                    }

                    Names filter_outputs;
                    std::vector<size_t> passthrough_positions;
                    filter_outputs.reserve(filter_dag.getOutputs().size());
                    for (const auto * output : filter_dag.getOutputs())
                    {
                        if (output->type == ActionsDAG::ActionType::INPUT)
                            passthrough_positions.push_back(filter_outputs.size());
                        filter_outputs.push_back(output->result_name);
                    }

                    auto merged = ActionsDAG::merge(converting_dag.clone(), std::move(filter_dag));
                    merged.removeUnusedActions(filter_outputs);

                    /// merge() maps the filter's inputs onto the prefix's outputs, so these inputs are
                    /// the destination-typed columns and restoring a pass-through adds no actions.
                    std::unordered_map<std::string_view, const ActionsDAG::Node *> destination_inputs;
                    for (const auto * input : merged.getInputs())
                        destination_inputs.emplace(input->result_name, input);

                    auto & merged_outputs = merged.getOutputs();
                    for (size_t position : passthrough_positions)
                    {
                        auto it = destination_inputs.find(filter_outputs[position]);
                        if (it != destination_inputs.end() && merged_outputs[position]->result_name == filter_outputs[position])
                            merged_outputs[position] = it->second;
                    }

                    /// The replaced conversions are no longer reachable, but `ExpressionActions` executes every
                    /// node of the DAG. Drop them, so a column that only passes through is not cast to the
                    /// `Buffer` type at all: that costs time and can throw for a value the type cannot hold.
                    merged.removeUnusedActions(/* allow_remove_inputs = */ false);

                    return merged;
                };

                if (src_table_query_info.row_level_filter)
                {
                    auto row_level_filter = std::make_shared<FilterDAGInfo>();
                    row_level_filter->column_name = src_table_query_info.row_level_filter->column_name;
                    row_level_filter->do_remove_column = src_table_query_info.row_level_filter->do_remove_column;
                    row_level_filter->actions = merge_converting_prefix(
                        src_table_query_info.row_level_filter->actions.clone(),
                        row_level_filter->column_name,
                        row_level_filter->do_remove_column);
                    src_table_query_info.row_level_filter = std::move(row_level_filter);
                }

                if (src_table_query_info.prewhere_info)
                {
                    auto prewhere_info = std::make_shared<PrewhereInfo>(src_table_query_info.prewhere_info->clone());
                    auto merged_prewhere = merge_converting_prefix(
                        std::move(prewhere_info->prewhere_actions),
                        prewhere_info->prewhere_column_name,
                        prewhere_info->remove_prewhere_column);
                    prewhere_info->prewhere_actions = std::move(merged_prewhere);
                    src_table_query_info.prewhere_info = std::move(prewhere_info);
                }

                src_table_query_info.initial_storage_snapshot = storage_snapshot;
                destination->read(
                        query_plan, columns_intersection, destination_snapshot, src_table_query_info,
                        local_context, processed_stage, max_block_size, num_streams);

                if (query_plan.isInitialized() && processed_stage <= QueryProcessingStage::FetchColumns)
                {
                    /** The code below converts columns from metadata_snapshot to columns from destination_metadata_snapshot.
                      * This conversion is not applicable for processed_stage > FetchColumns.
                      * Instead, we rely on the converting actions at the end of this function.
                      */
                    auto actions = addMissingDefaults(
                            *query_plan.getCurrentHeader(),
                            header_after_adding_defaults.getNamesAndTypesList(),
                            metadata_snapshot->getColumns(),
                            local_context);

                    auto adding_missed = std::make_unique<ExpressionStep>(
                            query_plan.getCurrentHeader(),
                            std::move(actions));

                    adding_missed->setStepDescription("Add columns missing in destination table");
                    query_plan.addStep(std::move(adding_missed));

                    auto actions_dag = ActionsDAG::makeConvertingActions(
                            query_plan.getCurrentHeader()->getColumnsWithTypeAndName(),
                            header.getColumnsWithTypeAndName(),
                            ActionsDAG::MatchColumnsMode::Name,
                            local_context);

                    auto converting = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(actions_dag));

                    converting->setStepDescription("Convert destination table columns to Buffer table structure");
                    query_plan.addStep(std::move(converting));
                }
            }
        }

        if (query_plan.isInitialized())
        {
            query_plan.addStorageHolder(destination);
            query_plan.addTableLock(std::move(destination_lock));
        }
    }

    Pipe pipe_from_buffers;
    {
        Pipes pipes_from_buffers;
        pipes_from_buffers.reserve(num_shards);
        for (auto & buf : buffers)
            pipes_from_buffers.emplace_back(std::make_shared<BufferSource>(column_names, buf, storage_snapshot, getStorageID()));

        pipe_from_buffers = Pipe::unitePipes(std::move(pipes_from_buffers));
        if (query_info.input_order_info)
        {
            /// Each buffer has one block, and it not guaranteed that rows in each block are sorted by order keys
            pipe_from_buffers.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<PartialSortingTransform>(header, query_info.input_order_info->sort_description_for_merging, 0);
            });
        }
    }

    if (pipe_from_buffers.empty())
        return;

    QueryPlan buffers_plan;

    /** If the sources from the table were processed before some non-initial stage of query execution,
      * then sources from the buffers must also be wrapped in the processing pipeline before the same stage.
      */
    /// TODO: Find a way to support projections for StorageBuffer
    if (processed_stage > QueryProcessingStage::FetchColumns)
    {
        /// The buffers plan is united with the table plan in the same process, where nothing
        /// unmarshalls its blocks, so `BlocksMarshallingStep` must not be added to it.
        auto buffers_select_query_options = SelectQueryOptions(processed_stage).positionalArgumentsAlreadyResolved();
        buffers_select_query_options.is_local_plan_for_distributed_query = true;
        buffers_select_query_options.view_source_in_subqueries
            = query_info.planner_context && query_info.planner_context->isViewSourceInSubqueries();
        /// The query is printed from the resolved query tree: read its table names as written.
        buffers_select_query_options.allowCompoundTableIdentifierQualification(false);

        /// Column kinds must match this table, so the query below requests only the columns the buffers provide.
        auto storage = std::make_shared<StorageValues>(
                getStorageID(),
                storage_snapshot->metadata->getColumns(),
                std::move(pipe_from_buffers),
                storage_snapshot->metadata->virtuals);

        /// The buffers' analyzer rebuilds the `grouping` specializations that do not resolve from the query text.
        auto query_tree = query_info.query_tree->clone();
        removeGroupingFunctionSpecializations(query_tree, /*keep_ordinary=*/ true);

        auto interpreter
            = InterpreterSelectQueryAnalyzer(queryNodeToSelectQuery(query_tree), local_context, buffers_select_query_options, storage);
        interpreter.addStorageLimits(*query_info.storage_limits);
        buffers_plan = std::move(interpreter).extractQueryPlan();
    }
    else
    {
        if (query_info.row_level_filter)
        {
            ExpressionActionsSettings actions_settings(local_context);
            auto actions = std::make_shared<ExpressionActions>(query_info.row_level_filter->actions.clone(), actions_settings);
            pipe_from_buffers.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<FilterTransform>(
                        header,
                        actions,
                        query_info.row_level_filter->column_name,
                        query_info.row_level_filter->do_remove_column);
            });
        }

        if (query_info.prewhere_info)
        {
            ExpressionActionsSettings actions_settings(local_context);
            auto actions = std::make_shared<ExpressionActions>(query_info.prewhere_info->prewhere_actions.clone(), actions_settings);
            pipe_from_buffers.addSimpleTransform([&](const SharedHeader & header)
            {
                return std::make_shared<FilterTransform>(
                        header,
                        actions,
                        query_info.prewhere_info->prewhere_column_name,
                        query_info.prewhere_info->remove_prewhere_column);
            });
        }

        for (const auto & processor : pipe_from_buffers.getProcessors())
            processor->setStorageLimits(query_info.storage_limits);

        auto read_from_buffers = std::make_unique<ReadFromPreparedSource>(std::move(pipe_from_buffers));
        read_from_buffers->setStepDescription("Read from buffers of Buffer table");
        buffers_plan.addStep(std::move(read_from_buffers));
    }

    if (!query_plan.isInitialized())
    {
        query_plan = std::move(buffers_plan);
        return;
    }

    auto result_header = buffers_plan.getCurrentHeader();

    /// Reading the destination table can return a full column where the plan over the buffers keeps
    /// it constant (e.g. constants come back materialized from a `Distributed` destination), and a
    /// full column cannot be converted back to a constant. Materialize such constants in the buffers
    /// branch and unite the branches on the materialized header.
    {
        const auto & destination_header = *query_plan.getCurrentHeader();
        ColumnsWithTypeAndName materialized_columns;
        materialized_columns.reserve(result_header->columns());
        bool buffers_header_changed = false;
        for (const auto & column : *result_header)
        {
            auto materialized_column = column;
            if (column.column && isColumnConst(*column.column))
            {
                const auto * destination_column = destination_header.findByName(column.name);
                if (destination_column && (!destination_column->column || !isColumnConst(*destination_column->column)))
                {
                    materialized_column.column = column.column->convertToFullColumnIfConst();
                    buffers_header_changed = true;
                }
            }
            materialized_columns.push_back(std::move(materialized_column));
        }

        if (buffers_header_changed)
        {
            auto materialize_actions_dag = ActionsDAG::makeConvertingActions(
                    result_header->getColumnsWithTypeAndName(),
                    materialized_columns,
                    ActionsDAG::MatchColumnsMode::Name,
                    local_context);

            auto materializing = std::make_unique<ExpressionStep>(result_header, std::move(materialize_actions_dag));
            buffers_plan.addStep(std::move(materializing));
            result_header = buffers_plan.getCurrentHeader();
        }
    }

    /// Convert structure from table to structure from buffer.
    if (!blocksHaveEqualStructure(*query_plan.getCurrentHeader(), *result_header))
    {
        auto convert_actions_dag = ActionsDAG::makeConvertingActions(
                query_plan.getCurrentHeader()->getColumnsWithTypeAndName(),
                result_header->getColumnsWithTypeAndName(),
                ActionsDAG::MatchColumnsMode::Name,
                local_context);

        auto converting = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(convert_actions_dag));
        query_plan.addStep(std::move(converting));
    }

    SharedHeaders input_headers;
    input_headers.emplace_back(query_plan.getCurrentHeader());
    input_headers.emplace_back(buffers_plan.getCurrentHeader());

    VectorWithMemoryTracking<std::unique_ptr<QueryPlan>> plans;
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(query_plan)));
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(buffers_plan)));
    query_plan = QueryPlan();

    auto union_step = std::make_unique<UnionStep>(std::move(input_headers));
    union_step->setStepDescription("Unite sources from Buffer table");
    query_plan.unitePlans(std::move(union_step), std::move(plans));
}


static void appendBlock(LoggerPtr log, const Block & from, Block & to)
{
    size_t rows = from.rows();
    size_t old_bytes = to.bytes();

    if (to.empty())
    {
        to = from.cloneEmpty();
        fiu_do_on(FailPoints::storage_buffer_fail_after_installing_columns,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after installing the columns of an empty Buffer shard");
        });
    }

    assertBlocksHaveEqualStructure(from, to, "Buffer");

    from.checkNumberOfRows();
    to.checkNumberOfRows();

    /// Take checkpoints of all destination columns before any modifications
    /// to be able to rollback in case of an exception in the middle of insertion.
    ColumnCheckpoints checkpoints;
    checkpoints.reserve(to.columns());
    for (size_t column_no = 0; column_no < to.columns(); ++column_no)
        checkpoints.push_back(to.getByPosition(column_no).column->getCheckpoint());

    MutableColumnPtr last_col;
    size_t mutated_columns = 0;
    try
    {
        ServerOwnedMemoryScope temporarily_disable_memory_tracker;

        for (size_t column_no = 0, columns = to.columns(); column_no < columns; ++column_no)
        {
            const IColumn & col_from = *from.getByPosition(column_no).column.get();
            {
                /// Usually IColumn::mutate() here will simply move pointers,
                /// however in case of parallel reading from it via SELECT, it
                /// is possible for the full IColumn::clone() here, and in this
                /// case it may fail due to MEMORY_LIMIT_EXCEEDED, and this
                /// breaks the rollback, since the column got lost, it is
                /// neither in last_col nor in "to" block.
                ///
                /// The safest option here, is to do a full clone every time,
                /// however, it is overhead. And it looks like the only
                /// exception that is possible here is MEMORY_LIMIT_EXCEEDED,
                /// and it is better to simply suppress it, to avoid overhead
                /// for every INSERT into Buffer (Anyway we have a
                /// LOGICAL_ERROR in rollback that will bail if something else
                /// will happens here).
                LockMemoryExceptionInThread temporarily_ignore_any_memory_limits(VariableContext::Global);
                last_col = IColumn::mutate(std::move(to.getByPosition(column_no).column));
            }
            ++mutated_columns;

            /// In case of ColumnAggregateFunction aggregate states will
            /// be allocated from the query context but can be destroyed from the
            /// server context (in case of background flush), and thus memory
            /// will be leaked from the query, but only tracked memory, not
            /// memory itself.
            ///
            /// To avoid this, prohibit sharing the aggregate states.
            last_col->ensureOwnership();
            last_col->insertRangeFrom(col_from, 0, rows);

            {
                DENY_ALLOCATIONS_IN_SCOPE;
                to.getByPosition(column_no).column = std::move(last_col);
            }
        }
        CurrentMetrics::add(CurrentMetrics::StorageBufferRows, rows);
        /// `bytes` can decrease: an empty LowCardinality column that adopts a shared dictionary stops counting its own.
        CurrentMetrics::add(CurrentMetrics::StorageBufferBytes, static_cast<Int64>(to.bytes()) - static_cast<Int64>(old_bytes));
    }
    catch (...)
    {
        /// Rollback changes.

        /// In case of rollback, it is better to ignore memory limits instead of abnormal server termination.
        /// So ignore any memory limits, even global (since memory tracking has drift).
        LockMemoryExceptionInThread temporarily_ignore_any_memory_limits(VariableContext::Global);

        /// But first log exception to get more details in case of LOGICAL_ERROR
        tryLogCurrentException(log, "Caught exception while adding data to buffer, rolling back...");

        try
        {
            for (size_t column_no = 0; column_no < mutated_columns; ++column_no)
            {
                ColumnPtr & col_to = to.getByPosition(column_no).column;
                /// If there is no column, the exception was thrown in the middle of append,
                /// during insertRangeFrom() — move last_col back so we can roll it back.
                if (!col_to)
                {
                    col_to = std::move(last_col);
                    /// Suppress clang-tidy [bugprone-use-after-move]
                    last_col = {};
                }
                /// But if there is still nothing, abort
                if (!col_to)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "No column to rollback");

                /// Rollback to the state before the exception.
                auto mutable_col = IColumn::mutate(std::move(col_to));
                mutable_col->rollback(*checkpoints[column_no]);
                col_to = std::move(mutable_col);
            }
        }
        catch (...)
        {
            /// In case when we cannot rollback, do not leave incorrect state in memory.
            std::terminate();
        }

        throw;
    }
}


class BufferSink final : public SinkToStorage, WithContext
{
public:
    explicit BufferSink(
        StorageBuffer & storage_,
        const StorageMetadataPtr & metadata_snapshot_,
        const ContextPtr & context_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock())), WithContext(context_)
        , storage(storage_)
        , metadata_snapshot(metadata_snapshot_)
    {
        // Check table structure.
        metadata_snapshot->check(getHeader(), true);
        /// Captured once from the initiating query's context and replayed onto the flush context so the
        /// forwarded write is bounded by this user even on a later background flush.
        write_identity = captureWriteIdentity(getContext());
    }

    String getName() const override { return "BufferSink"; }

    void consume(Chunk & chunk) override
    {
        size_t rows = chunk.getNumRows();
        if (!rows)
            return;

        auto block = getHeader().cloneWithColumns(chunk.getColumns());

        StoragePtr destination = storage.getDestinationTable();
        if (destination)
        {
            getContext()->checkAccess(AccessType::INSERT, destination->getStorageID());
            /// Refuse rows the flush could not write now, while the user can still be told: a flush that is denied drops
            /// them with only a log record. The check runs in the context the flush runs in, whose settings come from the
            /// buffer context and the user's profile, not from this query, e.g. whether a shard with a local replica is
            /// written here. Once per insert, as it costs about as much as planning an insert into the destination.
            if (!forwarded_insert_checked)
            {
                /// Rebuilding the access of the definer of a view the check reaches logs its grants at trace level.
                LogsHiddenFromClient logs_hidden_from_client(getThreadName());
                checkForwardedInsertAccess(destination, storage.makeFlushContext(*write_identity));
                forwarded_insert_checked = true;
            }
            destination = DatabaseCatalog::instance().tryGetTable(storage.destination_id, storage.getContext());
            if (destination.get() == &storage)
                throw Exception(ErrorCodes::INFINITE_LOOP, "Destination table is myself. Write will cause infinite loop.");
        }

        size_t bytes = block.bytes();

        storage.lifetime_writes.rows += rows;
        storage.lifetime_writes.bytes += bytes;

        /// If the block already exceeds the maximum limit, then we skip the buffer.
        if (rows > storage.max_thresholds.rows || bytes > storage.max_thresholds.bytes)
        {
            if (destination)
            {
                LOG_DEBUG(storage.log, "Writing block with {} rows, {} bytes directly.", rows, bytes);
                storage.writeBlockToDestination(block, destination, write_identity, getContext().get());
            }
            return;
        }

        /// We distribute the load on the shards by the stream number.
        const auto start_shard_num = getThreadId() % storage.num_shards;

        /// We loop through the buffers, trying to lock mutex. No more than one lap.
        auto shard_num = start_shard_num;

        /// Prefer the least busy shard that is empty or already holds rows of the same access identity, so the
        /// insert does not have to flush a different identity's rows first (see insertIntoBuffer). Only if no
        /// such shard can be locked, fall back to the least busy one, which will flush before accepting this.
        StorageBuffer::Buffer * chosen_buffer = nullptr;
        std::unique_lock<std::mutex> chosen_lock;
        size_t chosen_shard_rows = 0;
        StorageBuffer::Buffer * least_busy_buffer = nullptr;
        std::unique_lock<std::mutex> least_busy_lock;
        size_t least_busy_shard_rows = 0;

        for (size_t try_no = 0; try_no < storage.num_shards; ++try_no)
        {
            std::unique_lock lock(storage.buffers[shard_num].tryLock());

            if (lock.owns_lock())
            {
                auto & candidate = storage.buffers[shard_num];
                size_t num_rows = candidate.data.rows();
                const bool same_identity = !candidate.first_write_time
                    || candidate.write_identity->hasSameFlushIdentity(*write_identity);
                if (same_identity)
                {
                    if (!chosen_buffer || num_rows < chosen_shard_rows)
                    {
                        chosen_buffer = &candidate;
                        chosen_lock = std::move(lock);
                        chosen_shard_rows = num_rows;
                    }
                }
                else if (!least_busy_buffer || num_rows < least_busy_shard_rows)
                {
                    least_busy_buffer = &candidate;
                    least_busy_lock = std::move(lock);
                    least_busy_shard_rows = num_rows;
                }
            }

            shard_num = (shard_num + 1) % storage.num_shards;
        }

        StorageBuffer::Buffer * buffer_to_use = chosen_buffer ? chosen_buffer : least_busy_buffer;
        std::unique_lock<std::mutex> & lock_to_use = chosen_buffer ? chosen_lock : least_busy_lock;
        /// Keep only the selected shard locked: the other one stays available to its own writers while this insert
        /// appends and possibly flushes, which can take a whole destination write.
        if (chosen_buffer && least_busy_lock.owns_lock())
            least_busy_lock.unlock();

        /// If you still can not lock anything at once, then we'll wait on mutex.
        if (!buffer_to_use)
        {
            buffer_to_use = &storage.buffers[start_shard_num];
            lock_to_use = buffer_to_use->lockForWriting();
        }
        insertIntoBuffer(block, *buffer_to_use, metadata_snapshot->metadata_version);
        lock_to_use.unlock();

        storage.reschedule(0);
    }
private:
    StorageBuffer & storage;
    StorageMetadataPtr metadata_snapshot;
    std::shared_ptr<const BufferWriteIdentity> write_identity;
    bool forwarded_insert_checked = false;

    void insertIntoBuffer(const Block & block, StorageBuffer::Buffer & buffer, int32_t metadata_version)
    {
        time_t current_time = time(nullptr);

        /// Sort the columns in the block. This is necessary to make it easier to concatenate the blocks later.
        Block sorted_block = block.sortColumns();

        /// Flush before mixing rows of a different access identity into a shard, so each flushed block is
        /// authorized under one identity (mirrors the metadata_version flush below). Not for a destinationless
        /// Buffer, whose flush would just discard the earlier rows. first_write_time is non-zero exactly when
        /// the shard holds data, and write_identity is set together with it.
        const bool identity_changed = static_cast<bool>(storage.destination_id)
            && buffer.first_write_time && !buffer.write_identity->hasSameFlushIdentity(*write_identity);

        if (storage.checkThresholds(buffer, /* direct= */true, current_time, sorted_block.rows(), sorted_block.bytes()) ||
            buffer.metadata_version != metadata_version ||
            identity_changed)
        {
            /** If, after inserting the buffer, the constraints are exceeded, then we will reset the buffer.
              * This also protects against unlimited consumption of RAM, since if it is impossible to write to the table,
              *  an exception will be thrown, and new data will not be added to the buffer.
              */

            LOG_DEBUG(storage.log, "Flush buffer by threshold");
            storage.flushBuffer(buffer, false /* check_thresholds */, true /* locked */);
            buffer.metadata_version = metadata_version;
        }

        /// The shard's identity, and the first write time of an empty shard which goes together with it, are published
        /// only once the block is appended: a block that fails to append must not change the authority of the rows
        /// accepted before it.
        const bool shard_was_empty = !buffer.first_write_time;
        std::shared_ptr<const BufferWriteIdentity> identity_after_append = buffer.write_identity;
        if (shard_was_empty)
            identity_after_append = write_identity;
        else if (storage.destination_id)
            identity_after_append = identityForJoinedBatch(buffer.write_identity, *write_identity);

        size_t old_rows = buffer.data.rows();
        size_t old_bytes = buffer.data.allocatedBytes();

        fiu_do_on(FailPoints::storage_buffer_fail_appending_block,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while appending a block to a Buffer shard");
        });

        /// A failed append into an empty shard leaves the columns it installed, without rows. Drop them, so that the shard
        /// is empty again instead of holding a block without the identity of any rows.
        bool appended = false;
        SCOPE_EXIT(
        {
            if (!appended && shard_was_empty)
                buffer.data = Block();
        });
        appendBlock(storage.log, sorted_block, buffer.data);
        appended = true;

        if (shard_was_empty)
            buffer.first_write_time = current_time;
        buffer.write_identity = std::move(identity_after_append);

        storage.total_writes.rows += (buffer.data.rows() - old_rows);
        /// The allocation can shrink after sorting.
        size_t new_bytes = buffer.data.allocatedBytes();
        if (new_bytes >= old_bytes)
            storage.total_writes.bytes += new_bytes - old_bytes;
        else
            storage.total_writes.bytes -= old_bytes - new_bytes;
    }
};


SinkToStoragePtr StorageBuffer::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    return std::make_shared<BufferSink>(*this, metadata_snapshot, local_context);
}


void StorageBuffer::startup()
{
    if (getContext()->getSettingsRef()[Setting::readonly])
    {
        LOG_WARNING(log, "Storage {} is run with readonly settings, it will not be able to insert data. Set appropriate buffer_profile to fix this.", getName());
    }

    flush_handle->activateAndSchedule();
}


size_t StorageBuffer::flushBufferedRowsBeforeShutdown()
{
    /// Sequential and without the threshold check: this runs once per shutdown, before any database
    /// is gone, and every buffer that holds anything has to move now. The destination may be another
    /// `Buffer` that is drained by a later pass of the caller's loop.
    size_t buffers_flushed = 0;
    for (auto & buffer : buffers)
    {
        if (flushBuffer(buffer, /*check_thresholds=*/ false, /*locked=*/ false))
            ++buffers_flushed;
    }
    return buffers_flushed;
}


void StorageBuffer::flushAndPrepareForShutdown()
{
    if (!flush_handle)
        return;

    flush_handle->deactivate();

    try
    {
        const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
        optimize(nullptr /*query*/, metadata_snapshot, {} /*partition*/, false /*final*/, false /*deduplicate*/, {}, false /*cleanup*/, getContext());
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}


/** NOTE If you do OPTIMIZE after insertion,
  * it does not guarantee, that all data will be in destination table at the time of next SELECT just after OPTIMIZE.
  *
  * Because in case if there was already running flushBuffer method,
  *  then call to flushBuffer inside OPTIMIZE will see empty buffer and return quickly,
  *  but at the same time, the already running flushBuffer method possibly is not finished,
  *  so next SELECT will observe missing data.
  *
  * This kind of race condition make very hard to implement proper tests.
  */
bool StorageBuffer::optimize(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    const ASTPtr & partition,
    bool final,
    bool deduplicate,
    const Names & /* deduplicate_by_columns */,
    bool cleanup,
    ContextPtr /*context*/)
{
    if (partition)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Partition cannot be specified when optimizing table of type Buffer");

    if (final)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "FINAL cannot be specified when optimizing table of type Buffer");

    if (deduplicate)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DEDUPLICATE cannot be specified when optimizing table of type Buffer");

    if (cleanup)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "CLEANUP cannot be specified when optimizing table of type Buffer");

    LOG_DEBUG(log, "Running optimize of buffers.");
    flushAllBuffers(false);
    return true;
}

bool StorageBuffer::supportsPrewhere() const
{
    if (auto destination = getDestinationTable())
        return destination->supportsPrewhere();
    return false;
}

std::optional<NameSet> StorageBuffer::supportedPrewhereColumns() const
{
    auto destination = getDestinationTable();
    if (!destination)
        return NameSet{};

    /// A type declared differently than in the destination is fine: read() prepends a converting
    /// prefix to the filter. But the filter is forwarded into the raw destination read, so the
    /// column must be physical there just like here: an ALIAS twin has no input the filter binds to.
    auto own_metadata = getInMemoryMetadataPtr(getContext(), false);
    const auto & own_columns_description = own_metadata->getColumns();
    auto destination_metadata = destination->getInMemoryMetadataPtr(getContext(), false);
    const auto & destination_columns = destination_metadata->getColumns();
    NameSet supported_columns;
    for (const auto & column : own_columns_description.getAll())
    {
        if (!destination_columns.tryGetColumn(GetColumnsOptions::All, column.name))
            continue;
        const auto own_kind = own_columns_description.getDefault(column.name).value_or(ColumnDefault{}).kind;
        const auto destination_kind = destination_columns.getDefault(column.name).value_or(ColumnDefault{}).kind;
        if (columnDefaultKindHasSameType(own_kind, destination_kind))
            supported_columns.insert(column.name);
    }

    /// And only if the destination itself allows them, so the constraint holds transitively.
    if (const auto destination_supported_columns = destination->supportedPrewhereColumns())
        std::erase_if(supported_columns, [&](const auto & name) { return !destination_supported_columns->contains(name); });

    return supported_columns;
}

bool StorageBuffer::supportedPrewhereColumnsIncludeSubcolumns() const
{
    if (auto destination = getDestinationTable())
        return destination->supportedPrewhereColumnsIncludeSubcolumns();
    return false;
}

bool StorageBuffer::canMoveConditionsToPrewhere() const
{
    if (auto destination = getDestinationTable())
        return destination->canMoveConditionsToPrewhere();
    return false;
}

bool StorageBuffer::supportsOptimizationToSubcolumns() const
{
    if (auto destination = getDestinationTable())
        return destination->supportsOptimizationToSubcolumns();
    return false;
}

bool StorageBuffer::supportsOptimizationToTupleElementSubcolumns() const
{
    if (auto destination = getDestinationTable())
        return destination->supportsOptimizationToTupleElementSubcolumns();
    return false;
}

bool StorageBuffer::hasBucketedMapSerialization() const
{
    if (auto destination = getDestinationTable())
        return destination->hasBucketedMapSerialization();
    return false;
}

bool StorageBuffer::checkThresholds(const Buffer & buffer, bool direct, time_t current_time, size_t additional_rows, size_t additional_bytes) const
{
    time_t time_passed = 0;
    if (buffer.first_write_time)
        time_passed = current_time - buffer.first_write_time;

    size_t rows = buffer.data.rows() + additional_rows;
    size_t bytes = buffer.data.bytes() + additional_bytes;

    return checkThresholdsImpl(direct, rows, bytes, time_passed);
}


bool StorageBuffer::checkThresholdsImpl(bool direct, size_t rows, size_t bytes, time_t time_passed) const
{
    if (time_passed > min_thresholds.time && rows > min_thresholds.rows && bytes > min_thresholds.bytes)
    {
        ProfileEvents::increment(ProfileEvents::StorageBufferPassedAllMinThresholds);
        return true;
    }

    if (time_passed > max_thresholds.time)
    {
        ProfileEvents::increment(ProfileEvents::StorageBufferPassedTimeMaxThreshold);
        return true;
    }

    if (rows > max_thresholds.rows)
    {
        ProfileEvents::increment(ProfileEvents::StorageBufferPassedRowsMaxThreshold);
        return true;
    }

    if (bytes > max_thresholds.bytes)
    {
        ProfileEvents::increment(ProfileEvents::StorageBufferPassedBytesMaxThreshold);
        return true;
    }

    if (!direct)
    {
        if (flush_thresholds.time && time_passed > flush_thresholds.time)
        {
            ProfileEvents::increment(ProfileEvents::StorageBufferPassedTimeFlushThreshold);
            return true;
        }

        if (flush_thresholds.rows && rows > flush_thresholds.rows)
        {
            ProfileEvents::increment(ProfileEvents::StorageBufferPassedRowsFlushThreshold);
            return true;
        }

        if (flush_thresholds.bytes && bytes > flush_thresholds.bytes)
        {
            ProfileEvents::increment(ProfileEvents::StorageBufferPassedBytesFlushThreshold);
            return true;
        }
    }

    return false;
}


void StorageBuffer::flushAllBuffers(bool check_thresholds)
{
    std::optional<ThreadPoolCallbackRunnerLocal<void>> runner;
    if (flush_pool)
        runner.emplace(*flush_pool, ThreadName::BACKGROUND_BUFFER_FLUSH_SCHEDULE_POOL);
    for (auto & buf : buffers)
    {
        if (runner)
        {
            /// Passing buf as a reference is fine since it's a reference to this, which outlives the runner
            runner->enqueueAndKeepTrack([this, &buf, check_thresholds]()
            {
                flushBuffer(buf, check_thresholds, false);
            });
        }
        else
        {
            flushBuffer(buf, check_thresholds, false);
        }
    }
    if (runner)
        runner->waitForAllToFinishAndRethrowFirstError();
}


bool StorageBuffer::flushBuffer(Buffer & buffer, bool check_thresholds, bool locked)
{
    Block block_to_write;
    time_t current_time = time(nullptr);

    std::optional<std::unique_lock<std::mutex>> lock;
    if (!locked)
        lock.emplace(buffer.lockForReading());

    time_t time_passed = 0;
    size_t rows = buffer.data.rows();
    size_t bytes = buffer.data.bytes();
    if (buffer.first_write_time)
        time_passed = current_time - buffer.first_write_time;

    if (check_thresholds)
    {
        if (!checkThresholdsImpl(/* direct= */false, rows, bytes, time_passed))
            return false;
    }

    buffer.data.swap(block_to_write);
    buffer.first_write_time = 0;

    size_t block_rows = block_to_write.rows();
    size_t block_bytes = block_to_write.bytes();
    size_t block_allocated_bytes_delta = block_to_write.allocatedBytes() - buffer.data.allocatedBytes();

    CurrentMetrics::sub(CurrentMetrics::StorageBufferRows, block_rows);
    CurrentMetrics::sub(CurrentMetrics::StorageBufferBytes, block_bytes);

    /// The block is out of `buffer.data` now: put it back on any exit unless it was delivered or deliberately
    /// discarded, so that no failure from here on (preparing the flush, writing, classifying a failure) loses an
    /// accepted batch. Nothing above may throw.
    bool block_settled = false;
    SCOPE_EXIT(
    {
        if (!block_settled)
        {
            CurrentMetrics::add(CurrentMetrics::StorageBufferRows, block_to_write.rows());
            CurrentMetrics::add(CurrentMetrics::StorageBufferBytes, block_to_write.bytes());
            buffer.data.swap(block_to_write);
            if (!buffer.first_write_time)
                buffer.first_write_time = current_time;
        }
    });

    ProfileEvents::increment(ProfileEvents::StorageBufferFlush);

    if (!destination_id)
    {
        block_settled = true;
        total_writes.rows -= block_rows;
        total_writes.bytes -= block_allocated_bytes_delta;

        LOG_DEBUG(log, "Flushing buffer with {} rows (discarded), {} bytes, age {} seconds {}.", rows, bytes, time_passed, (check_thresholds ? "(bg)" : "(direct)"));
        return true;
    }

    /** For simplicity, buffer is locked during write.
        * We could unlock buffer temporary, but it would lead to too many difficulties:
        * - data, that is written, will not be visible for SELECTs;
        * - new data could be appended to buffer, and in case of exception, we must merge it with old data, that has not been written;
        * - this could lead to infinite memory growth.
        */

    const bool flushed_under_user_identity = buffer.write_identity && buffer.write_identity->user_id.has_value();

    /// A flush triggered by an operation under another identity (another user, credential or roles, or a session of the
    /// same user with another quota key, client host or forwarded address; an insert, `OPTIMIZE`, `DROP`) must show it
    /// nothing of the buffering identity: neither the log records of rebuilding its access (its name, roles and grants
    /// are logged at trace level) or of the write, nor the exception, which is replaced below.
    const auto triggering_context = CurrentThread::tryGetQueryContext();
    bool flushed_for_other_identity = false;
    if (flushed_under_user_identity && triggering_context)
    {
        fiu_do_on(FailPoints::storage_buffer_fail_capturing_flush_identity,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while capturing the identity that triggered a flush");
        });
        flushed_for_other_identity = !buffer.write_identity->hasSameFlushOutcome(*captureWriteIdentity(triggering_context));
    }

    /// Its records and those of any thread it starts, e.g. the workers of a foreground `Distributed` insert, are kept
    /// from that client, even while flushes of other shards run in its thread group in parallel.
    std::optional<LogsHiddenFromClient> logs_hidden_from_client;
    if (flushed_for_other_identity)
    {
        logs_hidden_from_client.emplace(ThreadName::BACKGROUND_BUFFER_FLUSH_SCHEDULE_POOL);
        FailPointInjection::pauseFailPoint(FailPoints::storage_buffer_pause_flush_for_other_identity);
    }

    Stopwatch watch;
    FlushState flush_state;
    try
    {
        writeBlockToDestination(block_to_write, getDestinationTable(), buffer.write_identity, /*query_context=*/ nullptr, &flush_state);
    }
    catch (...)
    {
        ProfileEvents::increment(ProfileEvents::StorageBufferErrorOnFlush);

        /// A block that the identity which buffered it may no longer write is dropped with an error logged, and not
        /// retried: the user or one of their roles was dropped, their credential expired, or the write was denied one of
        /// their privileges (which their insert checked on the tables that existed then). Retaining the block would wedge
        /// the shard for every other identity, the background flush, `OPTIMIZE` and `ALTER`. A failure to rebuild the
        /// flush context that leaves the identity valid (e.g. its default database is detached) and any other failure to
        /// write, including a denial that is not of these privileges (by a remote shard, of the definer of a view, or of
        /// an operation that runs only in a query of a user), keeps the block for retry.
        const auto lost_write_access = [&]
        {
            const int code = getCurrentExceptionCode();
            if (!flush_state.context)
                return code == ErrorCodes::USER_EXPIRED || code == ErrorCodes::ACCESS_ENTITY_NOT_FOUND;
            if (code != ErrorCodes::ACCESS_DENIED && code != ErrorCodes::READONLY && code != ErrorCodes::QUERY_IS_PROHIBITED
                && code != ErrorCodes::FUNCTION_NOT_ALLOWED)
                return false;
            const auto & privileges = flush_state.context->getQueryPrivilegesInfo();
            std::lock_guard privileges_lock(privileges.mutex);
            return !privileges.missing_privileges.empty();
        };

        if (flushed_under_user_identity && lost_write_access())
        {
            block_settled = true;
            total_writes.rows -= block_rows;
            total_writes.bytes -= block_allocated_bytes_delta;
            tryLogCurrentException(
                log,
                fmt::format(
                    "Discarding {} rows ({} bytes) buffered for destination table {}: the user who inserted them may no longer write them",
                    block_rows, block_bytes, destination_id.getNameForLogs()));
            return true;
        }

        /// Downstream/transient failure, with the local identity still able to deliver: the block goes back to its
        /// place in the buffer (see above) and is retried later. Do not surface the buffering identity's exception
        /// (its name, required grants, table names, quota usage) to an operation under another identity that triggered
        /// the flush; the background flush records the cause server-side.
        if (flushed_for_other_identity)
            throw Exception(
                getCurrentExceptionCode(),
                "Could not flush a buffered batch to destination table {}; it is retained for retry.",
                destination_id.getNameForLogs());

        throw;
    }

    block_settled = true;
    total_writes.rows -= block_rows;
    total_writes.bytes -= block_allocated_bytes_delta;

    UInt64 milliseconds = watch.elapsedMilliseconds();
    LOG_DEBUG(log, "Flushing buffer with {} rows, {} bytes, age {} seconds, took {} ms {}.", rows, bytes, time_passed, milliseconds, (check_thresholds ? "(bg)" : "(direct)"));
    return true;
}


ContextMutablePtr StorageBuffer::makeFlushContext(const BufferWriteIdentity & identity) const
{
    auto flush_context = Context::createCopy(getContext());
    flush_context->makeQueryContext();
    /// A flush is a deferred background write, not an interactive query, even though it carries the
    /// originating user below: this keeps functions that may run only in user-issued queries (AI functions)
    /// rejected in it, as in merges and mutations.
    flush_context->setBackgroundOperation();
    /// Bound the forwarded INSERT by the user who initiated it, so a nested Buffer/Alias/Distributed
    /// destination is re-authorized as that user instead of the full-access buffer context.
    restoreWriteIdentity(flush_context, identity);
    return flush_context;
}


void StorageBuffer::writeBlockToDestination(
    const Block & block,
    StoragePtr table,
    const std::shared_ptr<const BufferWriteIdentity> & write_identity,
    const Context * query_context,
    FlushState * state)
{
    /// A block may have columns but no rows, and then possibly no identity either: there is nothing to write.
    if (!destination_id || block.rows() == 0)
        return;

    if (!write_identity)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A Buffer block of {} rows has no identity to be flushed under", block.rows());

    if (!table)
    {
        LOG_ERROR(log, "Destination table {} doesn't exist. Block of data is discarded.", destination_id.getNameForLogs());
        return;
    }
    ServerOwnedMemoryScope temporarily_disable_memory_tracker;

    /// Done before the destination schema is read so an `Alias` is resolved under the restored identity rather than the
    /// buffer context.
    auto insert_context = makeFlushContext(*write_identity);
    if (state)
        state->context = insert_context;
    if (query_context)
        insert_context->shareQueryMaxThreadsSnapshot(*query_context);

    /// Authorize the whole write under the restored identity before writing any of it, and before the destination schema
    /// is read, intersected, or used to emit a "columns discarded" warning, which would otherwise tell an unauthorized
    /// user a real column (a warning, then ACCESS_DENIED) from an absent one and let it probe the schema of a table it
    /// cannot see. The insert checked the same, but only for the tables that existed then, and access may have been
    /// revoked since. Reading an `Alias`'s metadata follows it through every hop to the final target, which is
    /// authorized hop by hop here too.
    insert_context->checkAccess(AccessType::INSERT, destination_id);
    checkForwardedInsertAccess(table, insert_context);

    auto destination_metadata_snapshot = table->getInMemoryMetadataPtr(insert_context, false);

    auto insert = make_intrusive<ASTInsertQuery>();
    insert->table_id = destination_id;

    /** We will insert columns that are the intersection set of columns of the buffer table and the subordinate table.
      * This will support some of the cases (but not all) when the table structure does not match.
      */
    Block structure_of_destination_table = allow_materialized ? destination_metadata_snapshot->getSampleBlock()
                                                              : destination_metadata_snapshot->getSampleBlockNonMaterialized();
    Block block_to_write;
    for (size_t i : collections::range(0, structure_of_destination_table.columns()))
    {
        const auto & dst_col = structure_of_destination_table.getByPosition(i);
        if (block.has(dst_col.name))
            block_to_write.insert(block.getByName(dst_col.name));
    }

    if (block_to_write.columns() == 0)
    {
        LOG_ERROR(log, "Destination table {} have no common columns with block in buffer. Block of data is discarded.", destination_id.getNameForLogs());
        return;
    }

    if (block_to_write.columns() != block.columns())
        LOG_WARNING(log, "Not all columns from block in buffer exist in destination table {}. Some columns are discarded.", destination_id.getNameForLogs());

    auto list_of_columns = make_intrusive<ASTExpressionList>();
    insert->columns = list_of_columns;
    list_of_columns->children.reserve(block_to_write.columns());
    for (const auto & column : block_to_write)
        list_of_columns->children.push_back(make_intrusive<ASTIdentifier>(column.name));

    InterpreterInsertQuery interpreter(
        insert,
        insert_context,
        allow_materialized,
        /* no_squash */ false,
        /* no_destination */ false,
        /* async_isnert */ false);

    auto block_io = interpreter.execute();
    PushingPipelineExecutor executor(block_io.pipeline);

    /// The interpreter takes its own (possibly refreshed) snapshot of the destination, so convert to its header.
    Block block_to_push;
    for (const auto & header_column : executor.getHeader())
    {
        auto column = block_to_write.getByName(header_column.name);
        if (!column.type->equals(*header_column.type))
        {
            LOG_WARNING(log, "Destination table {} have different type of column {} ({} != {}). Block of data is converted.", destination_id.getNameForLogs(), backQuoteIfNeed(column.name), header_column.type->getName(), column.type->getName());
            column.column = castColumn(column, header_column.type);
            column.type = header_column.type;
        }
        block_to_push.insert(std::move(column));
    }

    executor.start();
    executor.push(std::move(block_to_push));
    executor.finish();
}


void StorageBuffer::backgroundFlush()
{
    try
    {
        LOG_DEBUG(log, "Running background flush of buffers.");
        flushAllBuffers(true);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    reschedule(BACKGROUND_RESCHEDULE_MIN_DELAY);
}

void StorageBuffer::reschedule(size_t min_delay)
{
    time_t min_first_write_time = std::numeric_limits<time_t>::max();
    size_t rows = 0;
    size_t processed_buffers = 0;

    for (auto & buffer : buffers)
    {
        /// try_to_lock here to avoid waiting for other layers flushing to be finished,
        /// since the buffer table may:
        /// - push to Distributed table, that may take too much time,
        /// - push to table with materialized views attached,
        ///   this is also may take some time.
        ///
        /// try_to_lock is also ok for background flush, since if there is
        /// INSERT contended, then the reschedule will be done after
        /// INSERT will be done.
        std::unique_lock lock(buffer.tryLock());
        if (lock.owns_lock())
        {
            ++processed_buffers;
            if (!buffer.data.empty())
            {
                min_first_write_time = std::min(min_first_write_time, buffer.first_write_time);
                rows += buffer.data.rows();
            }
        }
    }

    /// will be rescheduled via INSERT
    if (!rows)
    {
        LOG_TRACE(log, "Skipping reschedule (processed buffers: {})", processed_buffers);
        return;
    }

    time_t current_time = time(nullptr);
    time_t time_passed = current_time - min_first_write_time;

    /// checkThresholdsImpl() uses strict comparison (> not >=), so we need to add offset to original time values
    static constexpr time_t THRESHOLD_COMPARISON_OFFSET = 1;

    /// For minimal threshold min_delay is ignored, since otherwise it will be triggered too frequently, once it is reached
    /// (while the Buffer cannot be flushed due to other min thresholds).
    size_t min = std::max<ssize_t>(min_thresholds.time + THRESHOLD_COMPARISON_OFFSET - time_passed, 1);
    size_t max = std::max<ssize_t>(max_thresholds.time + THRESHOLD_COMPARISON_OFFSET - time_passed, min_delay);
    size_t reschedule_sec = 0;
    if (flush_thresholds.time)
    {
        size_t flush = std::max<ssize_t>(flush_thresholds.time + THRESHOLD_COMPARISON_OFFSET - time_passed, min_delay);
        reschedule_sec = std::min({min, max, flush});
    }
    else
    {
        reschedule_sec = std::min({min, max});
    }
    /// Schedule flush in background immediately, otherwise in case of frequent INSERTs we will never schedule the background flush
    if (reschedule_sec == 0)
        flush_handle->schedule();
    else
        flush_handle->scheduleAfter(reschedule_sec * 1000);
    LOG_TRACE(log, "Reschedule in {} sec (processed buffers: {}, rows in processed buffers: {}, time passed: {})", reschedule_sec, processed_buffers, rows, time_passed);
}

void StorageBuffer::checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const
{
    std::optional<NameDependencies> name_deps{};
    for (const auto & command : commands)
    {
        if (command.type != AlterCommand::Type::ADD_COLUMN && command.type != AlterCommand::Type::MODIFY_COLUMN
            && command.type != AlterCommand::Type::DROP_COLUMN && command.type != AlterCommand::Type::COMMENT_COLUMN
            && command.type != AlterCommand::Type::COMMENT_TABLE)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}",
                command.type, getName());

        if (!command.ignore && tryExtractQuantizedCodecParams(command.codec))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Engine {} doesn't support the Quantized codec of column {}",
                getName(), backQuote(command.column_name));

        if (command.type == AlterCommand::Type::DROP_COLUMN && !command.clear)
        {
            if (!name_deps)
                name_deps = getDependentViewsByColumn(local_context);
            const auto & deps_mv = name_deps.value()[command.column_name];
            if (!deps_mv.empty())
            {
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "Trying to ALTER DROP column {} which is referenced by materialized view {}",
                    backQuoteIfNeed(command.column_name), toString(deps_mv));
            }
        }
    }
}

std::optional<UInt64> StorageBuffer::totalRows(ContextPtr query_context) const
{
    std::optional<UInt64> underlying_rows;
    /// A destination the user cannot see contributes nothing, as a missing one does.
    if (destination_id && query_context
        && query_context->getAccess()->isGranted(AccessType::SHOW_TABLES, destination_id.database_name, destination_id.table_name))
    {
        if (auto destination = getDestinationTable())
            underlying_rows = destination->totalRows(query_context);
    }

    return total_writes.rows + underlying_rows.value_or(0);
}

std::optional<UInt64> StorageBuffer::totalBytes(ContextPtr) const
{
    return total_writes.bytes;
}

void StorageBuffer::alter(const AlterCommands & params, ContextPtr local_context, AlterLockHolder &, DDLGuardPtr &)
{
    auto table_id = getStorageID();
    checkAlterIsPossible(params, local_context);
    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);

    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    params.apply(new_metadata, local_context);
    new_metadata.metadata_version += 1;

    /// Check that the resulting metadata does not exceed max_query_size before flushing buffers.
    /// Otherwise a rejected ALTER would still flush rows into the destination table, mutating user-visible data.
    checkMetadataDoesNotExceedMaxQuerySize(table_id, new_metadata, local_context);

    /// Flush buffers to the storage because BufferSource skips buffers with old metadata_version.
    optimize({} /*query*/, metadata_snapshot, {} /*partition_id*/, false /*final*/, false /*deduplicate*/, {}, false /*cleanup*/, local_context);

    DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, true);
    setInMemoryMetadata(new_metadata);
}

static UInt64 checkUnderflowAndGetUInt64(const ASTPtr & arg, const String & arg_name)
{
    /**
      * Do not force UInt64 type for args, otherwise it'll be backward incompatible,
      * there are exponential notation usages for shortness.
      */
    const auto & value = arg->as<ASTLiteral &>().value;
    if (value.getType() != Field::Types::UInt64)
    {
        Int64 val = applyVisitor(FieldVisitorConvertToNumber<Int64>(), value);
        if (val < 0)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Argument '{}' must be non-negative value, get {}",
                arg_name, val);
        }
    }

    return applyVisitor(FieldVisitorConvertToNumber<UInt64>(), value);
}

void registerStorageBuffer(StorageFactory & factory);
void registerStorageBuffer(StorageFactory & factory)
{
    /** Buffer(db, table, num_buckets, min_time, max_time, min_rows, max_rows, min_bytes, max_bytes)
      *
      * db, table - in which table to put data from buffer.
      * num_buckets - level of parallelism.
      * min_time, max_time, min_rows, max_rows, min_bytes, max_bytes - conditions for flushing the buffer,
      * flush_time, flush_rows, flush_bytes - conditions for flushing.
      */

    factory.registerStorage("Buffer", [](const StorageFactory::Arguments & args)
    {
        ASTs & engine_args = args.engine_args;

        if (engine_args.size() < 9 || engine_args.size() > 12)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Storage Buffer requires from 9 to 12 parameters: "
                            "destination_database, destination_table, num_buckets, min_time, max_time, min_rows, "
                            "max_rows, min_bytes, max_bytes[, flush_time, flush_rows, flush_bytes].");

        // Table and database name arguments accept expressions, evaluate them.
        engine_args[0] = evaluateConstantExpressionForDatabaseName(engine_args[0], args.getLocalContext());
        engine_args[1] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args[1], args.getLocalContext());

        // After we evaluated all expressions, check that all arguments are
        // literals.
        for (size_t i = 0; i < engine_args.size(); ++i)
        {
            if (!typeid_cast<ASTLiteral *>(engine_args[i].get()))
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Storage Buffer expects a literal as an argument #{}, got '{}'"
                    " instead", i, engine_args[i]->formatForErrorMessage());
            }
        }

        size_t i = 0;

        String destination_database = checkAndGetLiteralArgument<String>(engine_args[i++], "destination_database");
        String destination_table = checkAndGetLiteralArgument<String>(engine_args[i++], "destination_table");

        UInt64 num_buckets = checkUnderflowAndGetUInt64(engine_args[i++], "num_buckets");
        if (num_buckets == 0)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument 'num_buckets' must be a positive integer, got '{}'",
                num_buckets);
        }

        StorageBuffer::Thresholds min;
        StorageBuffer::Thresholds max;
        StorageBuffer::Thresholds flush;

        min.time =  checkUnderflowAndGetUInt64(engine_args[i++], "min_time");
        max.time =  checkUnderflowAndGetUInt64(engine_args[i++], "max_time");
        min.rows =  checkUnderflowAndGetUInt64(engine_args[i++], "min_rows");
        max.rows =  checkUnderflowAndGetUInt64(engine_args[i++], "max_rows");
        min.bytes = checkUnderflowAndGetUInt64(engine_args[i++], "min_bytes");
        max.bytes = checkUnderflowAndGetUInt64(engine_args[i++], "max_bytes");
        if (engine_args.size() > i)
            flush.time = checkUnderflowAndGetUInt64(engine_args[i++], "flush_time");
        if (engine_args.size() > i)
            flush.rows = checkUnderflowAndGetUInt64(engine_args[i++], "flush_rows");
        if (engine_args.size() > i)
            flush.bytes = checkUnderflowAndGetUInt64(engine_args[i++], "flush_bytes");

        /// If destination_id is not set, do not write data from the buffer, but simply empty the buffer.
        StorageID destination_id = StorageID::createEmpty();
        if (!destination_table.empty())
        {
            destination_id.database_name = args.getContext()->resolveDatabase(destination_database);
            destination_id.table_name = destination_table;
        }

        /// Infer an omitted structure here, so the constructor never reads the destination under
        /// the long-lived context it holds. A definition restored from metadata (including a short
        /// `ATTACH`) has no user, so it is neither access-checked nor resolved under one.
        ColumnsDescription columns = args.columns;
        if (columns.empty() && !destination_id.empty())
        {
            const bool from_existing_metadata = isLoadingFromExistingMetadata(args.mode) || args.query.attach_short_syntax;
            const ContextPtr & structure_context = from_existing_metadata ? args.getContext() : args.getLocalContext();
            if (!from_existing_metadata)
                args.getLocalContext()->checkAccess(AccessType::SHOW_COLUMNS, destination_id);

            auto destination = DatabaseCatalog::instance().getTable(destination_id, structure_context);

            /// An `Alias` reports its target's columns, so a structure inferred from one needs the
            /// privilege on the target that describing the target requires.
            if (const auto * alias = destination->as<StorageAlias>();
                !from_existing_metadata && alias
                && !alias->isTargetTableGranted(structure_context, AccessType::SHOW_COLUMNS, {}))
                throw Exception(
                    ErrorCodes::ACCESS_DENIED,
                    "Not enough privileges to describe metadata exposed by {}",
                    destination_id.getNameForLogs());

            auto destination_metadata = destination->getInMemoryMetadataPtr(structure_context, false);
            columns = destination_metadata->getColumns();
            columns.clearColumnTTLs();
        }

        if (!isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()))
            checkNoQuantizedCodec(columns.getAll(), args.engine_name);

        return std::make_shared<StorageBuffer>(
            args.table_id,
            columns,
            args.constraints,
            args.comment,
            args.getContext(),
            num_buckets,
            min,
            max,
            flush,
            destination_id,
            static_cast<bool>(args.getLocalContext()->getSettingsRef()[Setting::insert_allow_materialized_columns]));
    },
    SecretArgumentsSpec{},
    {
        .supports_parallel_insert = true,
        .supports_schema_inference = true,
    },
    Documentation{
        .description = R"DOCS_MD(
Buffers the data to write in RAM, periodically flushing it to another table. During the read operation, data is read from the buffer and the other table simultaneously.

<Note>
A recommended alternative to the Buffer Table Engine is enabling [asynchronous inserts](/concepts/features/operations/insert/asyncinserts).
</Note>

```sql
Buffer(database, table, num_layers, min_time, max_time, min_rows, max_rows, min_bytes, max_bytes [,flush_time [,flush_rows [,flush_bytes]]])
```

### Engine parameters {#engine-parameters}

#### `database` {#database}

`database` – Database name. You can use `currentDatabase()` or another constant expression that returns a string.

#### `table` {#table}

`table` – Table to flush data to.

#### `num_layers` {#num_layers}

`num_layers` – Parallelism layer. Physically, the table will be represented as `num_layers` of independent buffers.

#### `min_time`, `max_time`, `min_rows`, `max_rows`, `min_bytes`, and `max_bytes` {#min_time-max_time-min_rows-max_rows-min_bytes-and-max_bytes}

Conditions for flushing data from the buffer.

### Optional engine parameters {#optional-engine-parameters}

#### `flush_time`, `flush_rows`, and `flush_bytes` {#flush_time-flush_rows-and-flush_bytes}

Conditions for flushing data from the buffer in the background (omitted or zero means no `flush*` parameters).

Data is flushed from the buffer and written to the destination table if all the `min*` conditions or at least one `max*` condition are met.

Also, if at least one `flush*` condition is met, a flush is initiated in the background. This differs from `max*` since `flush*` allows you to configure background flushes separately to avoid adding latency for `INSERT` queries into Buffer tables.

#### `min_time`, `max_time`, and `flush_time` {#min_time-max_time-and-flush_time}

Condition for the time in seconds from the moment of the first write to the buffer.

#### `min_rows`, `max_rows`, and `flush_rows` {#min_rows-max_rows-and-flush_rows}

Condition for the number of rows in the buffer.

#### `min_bytes`, `max_bytes`, and `flush_bytes` {#min_bytes-max_bytes-and-flush_bytes}

Condition for the number of bytes in the buffer.

During the write operation, data is inserted into one or more random buffers (configured with `num_layers`). Or, if the data part to insert is large enough (greater than `max_rows` or `max_bytes`), it is written directly to the destination table, omitting the buffer.

The conditions for flushing the data are calculated separately for each of the `num_layers` buffers. For example, if `num_layers = 16` and `max_bytes = 100000000`, the maximum RAM consumption is 1.6 GB.

Example:

```sql
CREATE TABLE merge.hits_buffer AS merge.hits ENGINE = Buffer(merge, hits, 1, 10, 100, 10000, 1000000, 10000000, 100000000)
```

Creating a `merge.hits_buffer` table with the same structure as `merge.hits` and using the Buffer engine. When writing to this table, data is buffered in RAM and later written to the 'merge.hits' table. A single buffer is created and the data is flushed if either:
- 100 seconds have passed since the last flush (`max_time`) or
- 1 million rows have been written (`max_rows`) or
- 100 MB of data have been written (`max_bytes`) or
- 10 seconds have passed (`min_time`) and 10,000 rows (`min_rows`) and 10 MB (`min_bytes`) of data have been written

For example, if just one row has been written, after 100 seconds, it will be flushed, no matter what. But if many rows have been written, the data will be flushed sooner.

When the server is stopped, with `DROP TABLE` or `DETACH TABLE`, buffered data is also flushed to the destination table.

You can set empty strings in single quotation marks for the database and table name. This indicates the absence of a destination table. In this case, when the data flush conditions are reached, the buffer is simply cleared. This may be useful for keeping a window of data in memory.

When reading from a Buffer table, data is processed both from the buffer and from the destination table (if there is one).
Note that the Buffer table does not support an index. In other words, data in the buffer is fully scanned, which might be slow for large buffers. (For data in a subordinate table, the index that it supports will be used.)

If the set of columns in the Buffer table does not match the set of columns in a subordinate table, a subset of columns that exist in both tables is inserted.

If the types do not match for one of the columns in the Buffer table and a subordinate table, an error message is entered in the server log, and the buffer is cleared.
The same happens if the subordinate table does not exist when the buffer is flushed.

Buffered data is flushed on behalf of the user who inserted it. An `INSERT` into a Buffer table therefore requires the `INSERT` privilege on the destination table and on every table the data is forwarded to, such as the destination of a nested Buffer table, the target of an `Alias` table, or the table of a local shard of a `Distributed` table. The definers of the materialized views that write the data further need the privilege on their target tables, as for a direct `INSERT`. Otherwise the `INSERT` fails.

Access is checked again when the data is flushed, against the access-control state current then, not the state when the data was inserted. If the user who inserted the data no longer has a required privilege by then (a grant was revoked, the user or one of their roles was dropped, or the credential used for the insert expired), the data is not written. It is dropped without a retry, and an error message is entered in the server log; the query that triggered the flush, if any, does not fail. A missing privilege of a materialized view's definer, or a refusal by a remote shard, keeps the data in the buffer, and the flush is retried.

If the server is restarted abnormally, the data in the buffer is lost.

`FINAL` and `SAMPLE` do not work correctly for Buffer tables. These conditions are passed to the destination table but are not used for processing data in the buffer. If these features are required, we recommend only using the Buffer table for writing while reading from the destination table.

When adding data to a Buffer table, one of the buffers is locked. This causes delays if a read operation is simultaneously being performed from the table.

Data that is inserted into a Buffer table may end up in the subordinate table in a different order and in different blocks. Because of this, a Buffer table is difficult to use for writing to a CollapsingMergeTree correctly. To avoid problems, you can set `num_layers` to 1.

If the destination table is replicated, some expected characteristics of replicated tables are lost when writing to a Buffer table. The random changes to the order of rows and sizes of data parts cause data deduplication to quit working, which means it is not possible to have a reliable 'exactly once' write to replicated tables.

Due to these disadvantages, we can only recommend using a Buffer table in rare cases.

A Buffer table is used when too many INSERTs are received from a large number of servers over a unit of time, and data can't be buffered before insertion, which means the INSERTs can't run fast enough.

Note that it does not make sense to insert data one row at a time, even for Buffer tables. This will only produce a speed of a few thousand rows per second while inserting larger blocks of data can produce over a million rows per second.
)DOCS_MD",
        .syntax = "ENGINE = Buffer(database, table, num_buckets, min_time, max_time, min_rows, max_rows, min_bytes, max_bytes[, flush_time, flush_rows, flush_bytes])"});
}

}
