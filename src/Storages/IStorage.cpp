#include <Storages/IStorage.h>
#include <Common/AsyncTaskExecutor.h>

#include <Access/ContextAccess.h>
#include <Access/User.h>
#include <Disks/IStoragePolicy.h>
#include <Common/CurrentThread.h>
#include <Common/StringUtils.h>
#include <Common/SettingsChanges.h>
#include <Common/saturatedDuration.h>
#include <Core/Settings.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Cache/QueryResultCache.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/getEffectiveMaxThreads.h>
#include <Parsers/ASTCreateQuery.h>
#include <QueryPipeline/Pipe.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Storages/AlterCommands.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Backups/RestorerFromBackup.h>
#include <Backups/IBackup.h>
#include <Planner/collectSelectedColumnsFromTable.h>

#include <algorithm>
#include <Databases/IDatabase.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool parallelize_output_from_storages;
    extern const SettingsBool distributed_aggregation_memory_efficient;
    extern const SettingsBool async_socket_for_remote;
    extern const SettingsNonZeroUInt64 max_distributed_connections;
}

namespace ErrorCodes
{
    extern const int TABLE_IS_DROPPED;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int DEADLOCK_AVOIDED;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int TABLE_IS_BEING_RESTARTED;
}

IStorage::IStorage(StorageID storage_id_, std::unique_ptr<StorageInMemoryMetadata> metadata_)
    : storage_id(std::move(storage_id_))
{
    if (metadata_)
        metadata.set(std::move(metadata_));
    else
        metadata.set(std::make_unique<StorageInMemoryMetadata>());
}

[[noreturn]] void IStorage::throwLockTimedOut(const RWLock & rwlock, RWLockImpl::Type type, const Poco::Timespan & acquire_timeout) const
{
    const String type_str = type == RWLockImpl::Type::Read ? "READ" : "WRITE";
    throw Exception(ErrorCodes::DEADLOCK_AVOIDED,
        "{} locking attempt on \"{}\" has timed out ({}ms) Possible deadlock avoided. Client should retry. Owner query ids: {}",
        type_str, getStorageID(), acquire_timeout.totalMilliseconds(), rwlock->getOwnerQueryIdsDescription());
}

RWLockImpl::LockHolder IStorage::tryLockTimed(
    const RWLock & rwlock, RWLockImpl::Type type, const String & query_id, const Poco::Timespan & acquire_timeout) const
{
    auto lock_holder = rwlock->getLock(type, query_id, std::chrono::milliseconds(acquire_timeout.totalMilliseconds()));
    if (!lock_holder)
        throwLockTimedOut(rwlock, type, acquire_timeout);
    return lock_holder;
}

RWLockImpl::LockHolder IStorage::tryLockTimedSliced(
    const RWLock & rwlock,
    RWLockImpl::Type type,
    const String & query_id,
    const Poco::Timespan & acquire_timeout,
    const std::function<bool()> & need_stop,
    const Poco::Timespan & check_period) const
{
    const auto total_timeout = std::chrono::milliseconds(acquire_timeout.totalMilliseconds());
    const auto slice = std::chrono::milliseconds(check_period.totalMilliseconds());
    const bool infinite_timeout = total_timeout == std::chrono::milliseconds::zero();

    if (slice <= std::chrono::milliseconds::zero())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The lock acquisition check period must be positive, got {} ms", slice.count());

    auto remaining = total_timeout;
    while (true)
    {
        /// `getLock` treats a zero timeout as an infinite wait, so the slice is never zero here:
        /// it is `slice` in the infinite case and at least 1 ms otherwise (`remaining` is positive).
        const auto attempt_timeout = infinite_timeout ? slice : std::min(remaining, slice);

        /// Unlike `tryLockTimed`, an expired slice is not an exception here: `getLock` returns a nullptr
        /// on a timeout, and the loop retries after polling `need_stop`.
        if (auto lock_holder = rwlock->getLock(type, query_id, attempt_timeout))
            return lock_holder;

        if (!infinite_timeout)
        {
            remaining -= attempt_timeout;
            if (remaining <= std::chrono::milliseconds::zero())
                throwLockTimedOut(rwlock, type, acquire_timeout);
        }

        if (need_stop())
            return nullptr;
    }
}

TableLockHolder IStorage::lockForShare(const String & query_id, const Poco::Timespan & acquire_timeout)
{
    TableLockHolder result = tryLockTimed(drop_lock, RWLockImpl::Read, query_id, acquire_timeout);
    auto table_id = getStorageID();
    if (!table_id.hasUUID() && (is_dropped || is_detached))
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {}.{} is dropped or detached", table_id.database_name, table_id.table_name);

    if (is_being_restarted)
        throw Exception(
            ErrorCodes::TABLE_IS_BEING_RESTARTED, "Table {}.{} is being restarted", table_id.database_name, table_id.table_name);
    return result;
}

TableLockHolder IStorage::tryLockForShare(const String & query_id, const Poco::Timespan & acquire_timeout)
{
    TableLockHolder result = tryLockTimed(drop_lock, RWLockImpl::Read, query_id, acquire_timeout);

    auto table_id = getStorageID();
    if (is_being_restarted || (!table_id.hasUUID() && (is_dropped || is_detached)))
        // Table was dropped or is being restarted while acquiring the lock
        result = nullptr;
    return result;
}

TableLockHolder IStorage::tryLockForShare(
    const String & query_id,
    const Poco::Timespan & acquire_timeout,
    const std::function<bool()> & need_stop,
    const Poco::Timespan & check_period)
{
    TableLockHolder result = tryLockTimedSliced(drop_lock, RWLockImpl::Read, query_id, acquire_timeout, need_stop, check_period);
    if (!result)
        return nullptr;

    auto table_id = getStorageID();
    if (is_being_restarted || (!table_id.hasUUID() && (is_dropped || is_detached)))
        // Table was dropped or is being restarted while acquiring the lock
        result = nullptr;
    return result;
}

std::optional<IStorage::AlterLockHolder> IStorage::tryLockForAlter(const Poco::Timespan & acquire_timeout)
{
    AlterLockHolder lock{alter_lock, std::defer_lock};

    if (!lock.try_lock_for(saturatedMilliseconds(acquire_timeout.totalMilliseconds())))
        return {};

    if (is_dropped || is_detached)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is dropped or detached", getStorageID());

    return lock;
}

IStorage::AlterLockHolder IStorage::lockForAlter(const Poco::Timespan & acquire_timeout)
{
    auto lock = tryLockForAlter(acquire_timeout);
    if (lock == std::nullopt)
        throw Exception(ErrorCodes::DEADLOCK_AVOIDED,
                        "Locking attempt for ALTER on \"{}\" has timed out ({} ms) "
                        "Possible deadlock avoided. Client should retry.",
                        getStorageID().getFullTableName(), acquire_timeout.totalMilliseconds());
    return std::move(*lock);
}


TableExclusiveLockHolder IStorage::lockExclusively(const String & query_id, const Poco::Timespan & acquire_timeout)
{
    TableExclusiveLockHolder result;
    result.drop_lock = tryLockTimed(drop_lock, RWLockImpl::Write, query_id, acquire_timeout);

    if (is_dropped || is_detached)
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is dropped or detached", getStorageID());

    return result;
}

Pipe IStorage::read(
    const Names & /*column_names*/,
    const StorageSnapshotPtr & /*storage_snapshot*/,
    SelectQueryInfo & /*query_info*/,
    ContextPtr /*context*/,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t /*max_block_size*/,
    size_t /*num_streams*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method read is not supported by storage {}", getName());
}

SinkToStoragePtr IStorage::write(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    ContextPtr /*context*/,
    bool /*async_insert*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method write is not supported by storage {}", getName());
}

namespace
{

/// The sinks from `IStorage::write` finish their part of the insert themselves.
class StorageWriteSessionWithoutCommit final : public IStorageWriteSession
{
public:
    StorageWriteSessionWithoutCommit(
        StoragePtr storage_, ASTPtr query_, StorageMetadataPtr metadata_snapshot_, ContextPtr context_, bool async_insert_)
        : storage(std::move(storage_))
        , query(std::move(query_))
        , metadata_snapshot(std::move(metadata_snapshot_))
        , context(std::move(context_))
        , async_insert(async_insert_)
    {
    }

    SinkToStoragePtr createSink() override { return storage->write(query, metadata_snapshot, context, async_insert); }
    void commit(const QuerySnapshotPtr & /*snapshot*/) override {}

private:
    const StoragePtr storage;
    const ASTPtr query;
    const StorageMetadataPtr metadata_snapshot;
    const ContextPtr context;
    const bool async_insert;
};

}

StorageWriteSessionPtr IStorage::beginWrite(
    const ASTPtr & query,
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr context,
    bool async_insert)
{
    return std::make_shared<StorageWriteSessionWithoutCommit>(shared_from_this(), query, metadata_snapshot, context, async_insert);
}

void IStorage::truncate(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & /* metadata_snapshot */,
    ContextPtr /* context */,
    TableExclusiveLockHolder &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Truncate is not supported by storage {}", getName());
}

void IStorage::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum processed_stage,
    size_t max_block_size,
    size_t num_streams)
{
    auto pipe = read(column_names, storage_snapshot, query_info, context, processed_stage, max_block_size, num_streams);

    /// parallelize processing if not yet
    const size_t output_ports = pipe.numOutputPorts();
    const bool parallelize_output = context->getSettingsRef()[Setting::parallelize_output_from_storages];

    /// For distributed_aggregation_memory_efficient with Two-Level-Hash aggregation, the `GroupingAggregatedTransform`
    /// need to receive buckets from Remote in order of bucket number, while resize here will break the buckets order
    /// return from `RemoteSource`. See https://github.com/ClickHouse/ClickHouse/issues/76934.
    const bool should_not_resize = context->getSettingsRef()[Setting::distributed_aggregation_memory_efficient]
        && processed_stage == QueryProcessingStage::Enum::WithMergeableState;

    /// `num_streams` is a read-parallelism request, not a thread budget: the resize must not create more
    /// output ports than there are threads to consume them. That budget is the one the plan runs with, which
    /// `InterpreterSelectQuery` and `PlannerJoinTree` compute as `max_threads` - except for a synchronous
    /// remote read, where a thread blocks on a socket instead of running and they raise it to
    /// `max_distributed_connections` (and pass it to `QueryPlan::setMaxThreads`). Make the same choice here,
    /// so that such a read keeps the fan-out it asked for.
    ///
    /// This resize is picked while the query plan is being built, where there is no
    /// `BuildQueryPipelineSettings` to take the budget from, hence the direct call to
    /// `getEffectiveMaxThreads`. The other three post-read resizes are picked in
    /// `initializePipeline` and read `BuildQueryPipelineSettings::max_threads`, which is this same helper
    /// applied to the same settings.
    const auto & settings = context->getSettingsRef();
    const size_t max_threads_execute_query = isRemote() && !(can_resume_async_tasks_on_another_thread && settings[Setting::async_socket_for_remote])
        ? settings[Setting::max_distributed_connections]
        : getEffectiveMaxThreads(*context);
    const size_t resize_to = std::min(num_streams, max_threads_execute_query);

    if (!should_not_resize && parallelize_output && parallelizeOutputAfterReading(context) && output_ports > 0
        && output_ports < resize_to)
        pipe.resize(resize_to);

    readFromPipe(query_plan, std::move(pipe), column_names, storage_snapshot, query_info, context, shared_from_this());
}

void IStorage::readFromPipe(
    QueryPlan & query_plan,
    Pipe pipe,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    std::shared_ptr<IStorage> storage_)
{
    if (pipe.empty())
    {
        auto header = storage_snapshot->getSampleBlockForColumns(column_names);
        InterpreterSelectQuery::addEmptySourceToQueryPlan(query_plan, header, query_info);
    }
    else
    {
        auto read_step = std::make_unique<ReadFromStorageStep>(std::move(pipe), storage_, context, query_info);
        query_plan.addStep(std::move(read_step));
    }
}

std::optional<QueryPipeline> IStorage::distributedWrite(const ASTInsertQuery & /*query*/, ContextPtr /*context*/)
{
    return {};
}

Pipe IStorage::alterPartition(
    const StorageMetadataPtr & /* metadata_snapshot */, const PartitionCommands & /* commands */, ContextPtr /* context */)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Partition operations are not supported by storage {}", getName());
}

void IStorage::alter(const AlterCommands & params, ContextPtr context, AlterLockHolder &, DDLGuardPtr &)
{
    auto table_id = getStorageID();
    auto storage_metadata_snapshot = getInMemoryMetadataPtr(context, false);
    StorageInMemoryMetadata new_metadata = *storage_metadata_snapshot;
    params.apply(new_metadata, context);
    DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(context, table_id, new_metadata, /*validate_new_create_query=*/true);
    setInMemoryMetadata(new_metadata);
}

SettingsChanges IStorage::prepareLocalGroupSettings(const SettingsChanges &, const AlterCommands &, ContextPtr) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`ON LOCAL GROUP` is not supported by storage {}", getName());
}

void IStorage::setLocalGroupSettings(SettingsChanges, AlterLockHolder &, bool)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`ON LOCAL GROUP` is not supported by storage {}", getName());
}

void IStorage::checkAlterIsPossible(const AlterCommands & commands, ContextPtr /* context */) const
{
    for (const auto & command : commands)
    {
        if (!command.isCommentAlter())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}",
                command.type, getName());
    }
}

void IStorage::checkMutationIsPossible(const MutationCommands & /*commands*/, const Settings & /*settings*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Table engine {} doesn't support mutations", getName());
}

void IStorage::checkAlterPartitionIsPossible(
    const PartitionCommands & /*commands*/,
    const StorageMetadataPtr & /*metadata_snapshot*/,
    const Settings & /*settings*/,
    ContextPtr /*context*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Table engine {} doesn't support partitioning", getName());
}

bool IStorage::optimize(
        const ASTPtr & /*query*/,
        const StorageMetadataPtr & /*metadata_snapshot*/,
        const ASTPtr & /*partition*/,
        bool /*final*/,
        bool /*deduplicate*/,
        const Names & /* deduplicate_by_columns */,
        bool /*cleanup*/,
        ContextPtr /*context*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method optimize is not supported by storage {}", getName());
}

std::expected<void, PreformattedMessage> IStorage::supportsLightweightUpdate() const
{
    return std::unexpected(PreformattedMessage::create("Table with engine {} doesn't support lightweight updates", getName()));
}

QueryPipeline IStorage::updateLightweight(const MutationCommands &, ContextPtr)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Lightweight updates are not supported by storage {}", getName());
}

void IStorage::mutate(const MutationCommands &, ContextPtr)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Mutations are not supported by storage {}", getName());
}

Pipe IStorage::executeCommand(const String & command_name, const ASTPtr & /*args*/, ContextPtr /*context*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "EXECUTE command '{}' is not supported by storage {}", command_name, getName());
}

CancellationCode IStorage::killMutation(const String & /*mutation_id*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Mutations are not supported by storage {}", getName());
}

void IStorage::waitForMutation(const String & /*mutation_id*/, bool /*wait_for_another_mutation*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Mutations are not supported by storage {}", getName());
}

void IStorage::setMutationCSN(const String & /*mutation_id*/, UInt64 /*csn*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Mutations are not supported by storage {}", getName());
}

CancellationCode IStorage::killPartMoveToShard(const UUID & /*task_uuid*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Part moves between shards are not supported by storage {}", getName());
}

StorageID IStorage::getStorageID() const
{
    std::lock_guard lock(id_mutex);
    return storage_id;
}

NamesAndTypesList IStorage::removeUnreadableColumns(NamesAndTypesList columns, const ContextPtr & query_context) const
{
    const auto unreadable = getUnreadableColumns(query_context);
    if (unreadable.empty())
        return columns;

    NamesAndTypesList readable;
    for (const auto & column : columns)
        if (!unreadable.contains(column.getNameInStorage()))
            readable.push_back(column);

    if (readable.empty())
        return columns;
    return readable;
}

bool IStorage::supportsSampling() const
{
    auto storage_metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    return storage_metadata_snapshot->hasSamplingKey();
}

ConditionSelectivityEstimatorPtr IStorage::getConditionSelectivityEstimator(const RangesInDataParts &, const Names &, ContextPtr) const
{
    return nullptr;
}

void IStorage::renameInMemory(const StorageID & new_table_id)
{
    std::lock_guard lock(id_mutex);
    storage_id = new_table_id;
}

bool IStorage::hasUniqueKey() const
{
    return metadata.get()->hasUniqueKey();
}

void IStorage::deleteByUniqueKey(const ASTPtr &, ContextPtr)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "DELETE on a UNIQUE KEY table is not supported by engine {}", getName());
}

VectorWithMemoryTracking<String> IStorage::getAllRegisteredNames() const
{
    VectorWithMemoryTracking<String> result;
    auto getter = [](const auto & column) { return column.name; };
    const auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    const auto & available_columns = metadata_snapshot->getColumns().getAllPhysical();
    std::transform(available_columns.begin(), available_columns.end(), std::back_inserter(result), getter);
    return result;
}

NameDependencies IStorage::getDependentViewsByColumn(ContextPtr context) const
{
    NameDependencies name_deps;
    auto current_storage_id = getStorageID();
    auto view_ids = DatabaseCatalog::instance().getDependentViews(current_storage_id);
    for (const auto & view_id : view_ids)
    {
        auto view = DatabaseCatalog::instance().getTable(view_id, context);
        auto view_metadata = view->getInMemoryMetadataPtr(context, false);
        if (view_metadata->select.inner_query)
        {
            const auto & select_query = view_metadata->select.inner_query;
            auto interpreter = InterpreterSelectQueryAnalyzer(
                select_query, context, SelectQueryOptions{}.noModify().allowCompoundTableIdentifierQualification(false));
            auto query_tree = interpreter.getQueryTree();
            Names required_columns = collectSelectedColumnsFromTable(query_tree, current_storage_id, context);

            for (const auto & col_name : required_columns)
                name_deps[col_name].push_back(view_id.table_name);
        }
    }
    return name_deps;
}

bool IStorage::isStaticStorage() const
{
    auto storage_policy = getStoragePolicy();
    if (storage_policy)
    {
        for (const auto & disk : storage_policy->getDisks())
            if (!(disk->isReadOnly() || disk->isWriteOnce()))
                return false;
        return true;
    }
    return false;
}

IStorage::DataValidationTasksPtr IStorage::getCheckTaskList(const CheckTaskFilter &, ContextPtr)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Check query is not supported for {} storage", getName());
}

std::optional<CheckResult> IStorage::checkDataNext(DataValidationTasksPtr & /* check_task_list */)
{
    return {};
}

void IStorage::applyMetadataChangesToCreateQueryForBackup(const ASTPtr &) const
{
}

void IStorage::backupData(BackupEntriesCollector &, const String &, const std::optional<ASTs> &)
{
}

void IStorage::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> &)
{
    /// If an inherited class doesn't override restoreDataFromBackup() that means it doesn't backup any data.
    auto filenames = restorer.getBackup()->listFiles(data_path_in_backup, /*recursive*/ false);
    if (!filenames.empty())
        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "Cannot restore table {}: Folder {} in backup must be empty",
                        getStorageID().getFullTableName(), data_path_in_backup);
}

std::string PrewhereInfo::dump() const
{
    WriteBufferFromOwnString ss;
    ss << "PrewhereDagInfo\n";

    {
        ss << "prewhere_actions " << prewhere_actions.dumpDAG() << "\n";
    }

    ss << "remove_prewhere_column " << remove_prewhere_column
       << ", need_filter " << need_filter << "\n";

    return ss.str();
}

std::string FilterDAGInfo::dump() const
{
    WriteBufferFromOwnString ss;
    ss << "FilterDAGInfo for column '" << column_name <<"', do_remove_column "
       << do_remove_column << "\n";

    ss << "actions " << actions.dumpDAG() << "\n";

    return ss.str();
}

std::optional<UInt128> getModificationHashWithRefreshedMetadata(const StoragePtr & storage, const ContextPtr & context)
{
    if (!storage)
        return {};

    /// The same call the interpreter makes before analysis, so that the hash taken here agrees with the
    /// one taken after a read has already triggered the lazy update. It may perform credentialed I/O (an
    /// object listing), so every caller must have checked the user's access to the table first.
    auto metadata_before_refresh = storage->getInMemoryMetadataPtr(context, false);
    try
    {
        storage->updateExternalDynamicMetadataIfExists(context);
    }
    catch (...)
    {
        /// Ok to ignore: the metadata update failed, so we cannot tell whether the table changed and
        /// conservatively bail out.
        return {};
    }

    auto metadata = storage->getInMemoryMetadataPtr(context, false);

    /// The callers check access with `canComputeModificationHash` against the metadata before the refresh,
    /// but a schema-lazy storage (`Iceberg`, `Paimon`, `DeltaLake`, ...) can discover new columns during
    /// it. Inside a `ModificationHashIntrospectionScope` the user must be able to read every column the
    /// hash covers, so check the refreshed columns again. Outside of it, `SELECT` on any one column is
    /// enough, and new columns cannot take that away.
    if (isModificationHashIntrospection() && metadata->getColumns() != metadata_before_refresh->getColumns())
    {
        const auto storage_id = storage->getStorageID();
        if (!canComputeModificationHash(context, storage_id.database_name, storage_id.table_name, metadata->getColumns()))
            return {};
    }

    /// A column expression evaluated by the read can change the rows without changing the table. Checked
    /// here rather than by each consumer, so that every probe - the query cache, the local and remote shards
    /// of `Distributed` (through `system.tables.modification_hash`) - applies it.
    if (columnExpressionsMayChangeWithoutTable(storage, *metadata, context))
        return {};

    auto snapshot = storage->getStorageSnapshotWithoutData(metadata, context);
    return storage->getModificationHash(snapshot, context);
}

namespace
{

thread_local bool modification_hash_introspection = false;

}

ModificationHashIntrospectionScope::ModificationHashIntrospectionScope()
    : previous(modification_hash_introspection)
{
    modification_hash_introspection = true;
}

ModificationHashIntrospectionScope::~ModificationHashIntrospectionScope()
{
    modification_hash_introspection = previous;
}

bool isModificationHashIntrospection()
{
    return modification_hash_introspection;
}

bool clusterReaderHasCallerRoles(const ContextPtr & context)
{
    /// With an inter-server secret and `push_external_roles_in_interserver_queries` the current roles are
    /// forwarded, but only to a peer of a protocol revision that supports it
    /// (`DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_CURRENT_ROLES`). An older peer ignores them and enables the
    /// default roles of the initial user, and the peer's revision is not known before connecting. So do not
    /// trust the forwarding: whatever the peer is, it enables the caller's roles when they are the default ones.

    /// A context without a user (e.g. `SQL SECURITY NONE`) has no roles to compare.
    const auto user = context->getAccess()->tryGetUser();
    if (!user)
        return false;

    /// External roles (e.g. mapped from LDAP) belong to the caller's session, a new session does not get them.
    if (!context->getExternalRoles().empty())
        return false;

    /// Grants of the authentication method the caller logged in with (`IDENTIFIED WITH ... GRANTS ...`) limit the
    /// session's rights, but a remote probe authenticates again - with the cluster's configured credential or with
    /// the inter-server secret - and does not get that limit: it could read columns the caller cannot.
    if (context->getAuthenticationGrants())
        return false;

    auto current_roles = context->getCurrentRoles();
    auto default_roles = user->granted_roles.findGranted(user->default_roles);
    std::sort(current_roles.begin(), current_roles.end());
    std::sort(default_roles.begin(), default_roles.end());
    return current_roles == default_roles;
}

bool canComputeModificationHash(const ContextPtr & context, const String & database, const String & table, const ColumnsDescription & columns)
{
    const auto access = context->getAccess();
    if (access->isGranted(AccessType::SELECT, database, table))
        return true;

    if (columns.empty())
        return false;

    for (const auto & column : columns)
        if (!access->isGranted(AccessType::SELECT, database, table, column.name))
            return false;
    return true;
}

}
