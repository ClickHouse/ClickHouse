#include <base/pathToString.h>
#include <algorithm>
#include <DataTypes/DataTypesNumber.h>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <limits>
#include <utility>
#include <unistd.h>
#include <Access/AccessControl.h>
#include <Access/Common/AllowedClientHosts.h>
#include <Access/ContextAccess.h>
#include <Columns/ColumnString.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeString.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/enableAllExperimentalSettings.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/DiskObjectStorage/MetadataStorages/IMetadataStorage.h>
#include <Formats/FormatSchemaInfo.h>
#include <Functions/UserDefined/ExternalUserDefinedExecutableFunctionsLoader.h>
#include <Functions/pointInPolygon.h>
#include <Interpreters/ActionLocksManager.h>
#include <Interpreters/AsynchronousInsertQueue.h>
#include <Interpreters/AsynchronousMetricLog.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileCacheFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLWorker.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/DeltaMetadataLog.h>
#include <Interpreters/EmbeddedDictionaries.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterRenameQuery.h>
#include <Interpreters/InterpreterSystemQuery.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/JIT/CHJIT.h>
#include <Interpreters/JIT/CompileRegexp.h>
#include <Interpreters/JIT/CompiledExpressionCache.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Interpreters/SelectIntersectExceptQueryVisitor.h>
#include <Interpreters/SessionLog.h>
#include <Interpreters/TransactionManager.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSystemQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/Freeze.h>
#include <Storages/MaterializedView/RefreshTask.h>
#include <Storages/ObjectStorage/Azure/Configuration.h>
#include <Storages/ObjectStorage/GCS/Configuration.h>
#include <Storages/ObjectStorage/HDFS/Configuration.h>
#include <Storages/ObjectStorage/S3/Configuration.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/StorageDistributed.h>
#include <Storages/ObjectStorageQueue/StorageObjectStorageQueue.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageFile.h>
#include <Storages/MergeTree/ActiveDataPartSet.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/ManualMergeSelector.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/extractZooKeeperPathFromReplicatedTableDef.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageQueryRunner.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/StorageURL.h>
#include <base/coverage.h>
#include <Common/CoverageCollection.h>
#include <Common/ActionLock.h>
#include <Common/CurrentMetrics.h>
#include <Common/JemallocJITArena.h>
#include <Common/DNSResolver.h>
#include <Common/DynamicDelay.h>
#include <Common/ErrnoException.h>
#include <Common/FailPoint.h>
#include <Common/HostResolvePool.h>
#include <Common/ShellCommand.h>
#include <Common/ThreadFuzzer.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadStatus.h>
#include <Common/CurrentThread.h>
#include <Common/escapeForFileName.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/saturatedDuration.h>
#include <Common/typeid_cast.h>
#include <Common/formatReadable.h>
#include <Common/SystemAllocatedMemoryHolder.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <base/sleep.h>
#include <base/defines.h>

#include <map>
#include <mutex>
#include <set>

#include "config.h"

#if USE_PROTOBUF
#include <Formats/ProtobufSchemas.h>
#endif

#if USE_AVRO
#include <Processors/Formats/Impl/AvroConfluentSchemaRegistry.h>
#endif

#if USE_AWS_S3
#include <IO/S3/Client.h>
#endif

#if USE_GOOGLE_CLOUD
#include <poco_rest_options.h>
#endif

#if USE_FILELOG
#include <Storages/FileLog/StorageFileLog.h>
#endif

#if USE_JEMALLOC
#    include <Processors/Sources/JemallocProfileSource.h>
#    include <Common/Jemalloc.h>
#endif

#if ENABLE_DISTRIBUTED_CACHE
#include <DistributedCache/Utils.h>
#endif

#if USE_PARQUET && USE_DELTA_KERNEL_RS
#include <delta_kernel_ffi.hpp>
namespace DB
{
    void tracingCallback(struct ::Event event);
}
#endif

namespace CurrentMetrics
{
    extern const Metric RestartReplicaThreads;
    extern const Metric RestartReplicaThreadsActive;
    extern const Metric RestartReplicaThreadsScheduled;
    extern const Metric MergeTreePartsLoaderThreads;
    extern const Metric MergeTreePartsLoaderThreadsActive;
    extern const Metric MergeTreePartsLoaderThreadsScheduled;
}

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 keeper_max_retries;
#if USE_JEMALLOC
    extern const SettingsJemallocProfileFormat jemalloc_profile_text_output_format;
    extern const SettingsBool jemalloc_profile_text_symbolize_with_inline;
#endif
    extern const SettingsUInt64 keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 keeper_retry_max_backoff_ms;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsSeconds receive_timeout;
    extern const SettingsSeconds max_execution_time;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsSetOperationMode except_default_mode;
    extern const SettingsSetOperationMode intersect_default_mode;
    extern const SettingsSetOperationMode union_default_mode;
}

namespace ServerSetting
{
    extern const ServerSettingsDouble cannot_allocate_thread_fault_injection_probability;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsMergeSelectorAlgorithm merge_selector_algorithm;
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int ACCESS_DENIED;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_KILL;
    extern const int TIMEOUT_EXCEEDED;
    extern const int TABLE_WAS_NOT_DROPPED;
    extern const int ABORTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TOO_DEEP_RECURSION;
    extern const int UNSUPPORTED_METHOD;
    extern const int DELTA_KERNEL_ERROR;
    extern const int FAULT_INJECTED;
    extern const int QUERY_WAS_CANCELLED;
}

namespace FailPoints
{
    extern const char restart_replica_fail_after_detach[];
}

namespace ActionLocks
{
    extern const StorageActionBlockType PartsMerge;
    extern const StorageActionBlockType PartsFetch;
    extern const StorageActionBlockType PartsSend;
    extern const StorageActionBlockType ReplicationQueue;
    extern const StorageActionBlockType DistributedSend;
    extern const StorageActionBlockType PartsTTLMerge;
    extern const StorageActionBlockType PartsMove;
    extern const StorageActionBlockType PullReplicationLog;
    extern const StorageActionBlockType Cleanup;
    extern const StorageActionBlockType ViewRefresh;
    extern const StorageActionBlockType ViewRefreshPause;
    extern const StorageActionBlockType StreamConsume;
    extern const StorageActionBlockType VirtualPartsUpdate;
    extern const StorageActionBlockType ReduceBlockingParts;
}

namespace
{

/// Sequentially tries to execute all commands and throws exception with info about failed commands
void executeCommandsAndThrowIfError(std::vector<std::function<void()>> commands)
{
    ExecutionStatus result(0);
    for (auto & command : commands)
    {
        try
        {
            command();
        }
        catch (...)
        {
            ExecutionStatus current_result = ExecutionStatus::fromCurrentException();

            if (result.code == 0)
                result.code = current_result.code;

            if (!current_result.message.empty())
            {
                if (!result.message.empty())
                    result.message += '\n';
                result.message += current_result.message;
            }
        }
    }

    if (result.code != 0)
        throw Exception::createDeprecated(result.message, result.code);
}


/// The form of `SYSTEM DROP REPLICA` / `SYSTEM DROP DATABASE REPLICA` without a database or a table
/// affects every database on the server that the command can target, so it requires `SYSTEM DROP REPLICA` for all of them.
/// Instead of silently skipping the databases the user has no access to (and possibly doing nothing at all),
/// check the permissions in advance and tell the user which databases they are missing the privilege for.
/// When there is nothing to target at all, the server-wide command is still a privileged operation
/// and must not succeed for a user without any privileges, so the global privilege is required in that case.
void checkAccessForDropWholeReplica(const ContextPtr & context, const Strings & target_databases, std::string_view query_name)
{
    auto access = context->getAccess();
    if (access->isGranted(AccessType::SYSTEM_DROP_REPLICA))
        return;

    if (target_databases.empty())
        context->checkAccess(AccessType::SYSTEM_DROP_REPLICA);

    std::vector<String> databases_without_access;
    for (const auto & database_name : target_databases)
        if (!access->isGranted(AccessType::SYSTEM_DROP_REPLICA, database_name))
            databases_without_access.emplace_back(database_name);

    if (!databases_without_access.empty())
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Access denied for {}. Not enough permissions to drop these databases: {}",
            query_name,
            fmt::join(databases_without_access, ", "));
}


AccessType getRequiredAccessType(StorageActionBlockType action_type)
{
    if (action_type == ActionLocks::PartsMerge)
        return AccessType::SYSTEM_MERGES;
    if (action_type == ActionLocks::PartsFetch)
        return AccessType::SYSTEM_FETCHES;
    if (action_type == ActionLocks::PartsSend)
        return AccessType::SYSTEM_REPLICATED_SENDS;
    if (action_type == ActionLocks::ReplicationQueue)
        return AccessType::SYSTEM_REPLICATION_QUEUES;
    if (action_type == ActionLocks::DistributedSend)
        return AccessType::SYSTEM_DISTRIBUTED_SENDS;
    if (action_type == ActionLocks::PartsTTLMerge)
        return AccessType::SYSTEM_TTL_MERGES;
    if (action_type == ActionLocks::PartsMove)
        return AccessType::SYSTEM_MOVES;
    if (action_type == ActionLocks::PullReplicationLog)
        return AccessType::SYSTEM_PULLING_REPLICATION_LOG;
    if (action_type == ActionLocks::Cleanup)
        return AccessType::SYSTEM_CLEANUP;
    if (action_type == ActionLocks::ViewRefresh)
        return AccessType::SYSTEM_VIEWS;
    if (action_type == ActionLocks::ViewRefreshPause)
        return AccessType::SYSTEM_VIEWS;
    if (action_type == ActionLocks::StreamConsume)
        return AccessType::SYSTEM_STREAMING_ENGINES;
    if (action_type == ActionLocks::VirtualPartsUpdate)
        return AccessType::SYSTEM_VIRTUAL_PARTS_UPDATE;
    if (action_type == ActionLocks::ReduceBlockingParts)
        return AccessType::SYSTEM_REDUCE_BLOCKING_PARTS;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown action type: {}", std::to_string(action_type));
}

constexpr std::string_view table_is_not_replicated = "Table {} is not replicated";

/// Loads the table that `getActionLock` of `table` takes the lock from, if a database with `lazy_load_tables`
/// has not loaded it yet. That is the table itself, or the table a wrapper forwards the lock to: the inner
/// table of a materialized view or the target of an `Alias`, which are deferred while the wrapper is not.
/// A deferred table has no lock to give until it is loaded, so without this an explicit `SYSTEM STOP` would
/// do nothing and the background work would start once the table is first accessed.
void loadActionLockProvider(StoragePtr table)
{
    /// A chain of aliases can be of any length, so only a cycle ends the walk, not a depth bound.
    std::unordered_set<const IStorage *> visited;
    while (table && visited.insert(table.get()).second)
    {
        table = resolveStorageProxyLoading(table);
        if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(table.get()))
        {
            if (!materialized_view->hasInnerTable())
                return;
            table = materialized_view->tryGetTargetTable();
        }
        else if (const auto * alias = dynamic_cast<const StorageAlias *>(table.get()))
            table = alias->tryGetTargetTable();
        else
            return;
    }
}

}

/// Implements SYSTEM [START|STOP] <something action from ActionLocks>
void InterpreterSystemQuery::startStopAction(StorageActionBlockType action_type, bool start)
{
    auto manager = getContext()->getActionLocksManager();
    manager->cleanExpired();

    auto access = getContext()->getAccess();
    auto required_access_type = getRequiredAccessType(action_type);

    if (volume_ptr && action_type == ActionLocks::PartsMerge)
    {
        access->checkAccess(required_access_type);
        volume_ptr->setAvoidMergesUserOverride(!start);
    }
    else if (table_id)
    {
        access->checkAccess(required_access_type, table_id.database_name, table_id.table_name);
        auto table = DatabaseCatalog::instance().tryGetTable(table_id, getContext());
        if (table)
        {
            /// An `Alias` forwards the lock to its target, so the command controls every table of its chain,
            /// loaded or not, and requires the right on each of them.
            if (const auto * alias = dynamic_cast<const StorageAlias *>(table.get()))
                for (const auto & [database_name, table_name] : alias->getTargetChain())
                    access->checkAccess(required_access_type, database_name, table_name);

            if (start)
            {
                manager->remove(table, action_type);
                table->onActionLockRemove(action_type);
            }
            else
            {
                /// A deferred table has no lock to take until it is loaded, so the command would do nothing and
                /// the background work would start once the table is first accessed. Naming the table pays the
                /// load cost, like the other `SYSTEM` commands addressed to a table. This includes the table
                /// behind a materialized view or an `Alias`, which forward the lock to it. The lock is still
                /// kept for the catalog object that was named, so that `SYSTEM START` on the same table finds it.
                /// Loading the target of an `Alias` requires the right on every table of its chain, as elsewhere.
                checkAccessBeforeLoadingLazyTable(table, table_id, getContext(), {required_access_type});
                loadActionLockProvider(table);
                manager->add(table, action_type);
            }
        }
    }
    else
    {
        for (auto & elem : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
        {
            startStopActionInDatabase(action_type, start, elem.first, elem.second, getContext(), log);
        }
    }
}

void InterpreterSystemQuery::startStopActionInDatabase(StorageActionBlockType action_type, bool start,
                                                       const String & database_name, const DatabasePtr & database,
                                                       const ContextPtr & local_context, LoggerPtr log)
{
    auto manager = local_context->getActionLocksManager();
    auto access = local_context->getAccess();
    auto required_access_type = getRequiredAccessType(action_type);

    for (auto iterator = database->getTablesIterator(local_context); iterator->isValid(); iterator->next())
    {
        StoragePtr table = iterator->table();
        if (!table)
            continue;

        if (!access->isGranted(required_access_type, database_name, iterator->name()))
        {
            LOG_INFO(log, "Access {} denied, skipping {}.{}", toString(required_access_type), database_name, iterator->name());
            continue;
        }

        /// An `Alias` forwards the lock to its target, loaded or not, so the sweep controls every table of its chain.
        /// As with the command addressed to the alias, this requires the right on each of them; otherwise the alias is skipped.
        if (const auto * alias = dynamic_cast<const StorageAlias *>(table.get()))
        {
            bool granted_on_chain = true;
            for (const auto & [target_database, target_table] : alias->getTargetChain())
            {
                if (!access->isGranted(required_access_type, target_database, target_table))
                {
                    LOG_INFO(log, "Access {} denied on {}.{}, the target of the alias {}.{}, skipping it",
                        toString(required_access_type), target_database, target_table, database_name, iterator->name());
                    granted_on_chain = false;
                    break;
                }
            }
            if (!granted_on_chain)
                continue;
        }

        if (start)
        {
            manager->remove(table, action_type);
            table->onActionLockRemove(action_type);
        }
        else
            manager->add(table, action_type);
    }
}


static void reloadDictionaryFromSystemQuery(ExternalDictionariesLoader & loader, const ASTSystemQuery & query, ContextPtr context)
{
    std::string resolved_name = query.database
        ? loader.resolveDictionaryName(QualifiedTableName{query.getDatabase(), query.getTable()}, context)
        : loader.resolveDictionaryName(query.getTable(), context);

    context->onQueryExecutionStarted();
    loader.loadOrReload(resolved_name);
}

static void unloadDictionaryFromSystemQuery(ExternalDictionariesLoader & loader, const ASTSystemQuery & query, ContextPtr context)
{
    if (query.database)
    {
        loader.unloadDictionary({query.getDatabase(), query.getTable()}, context);
        return;
    }

    loader.unloadDictionary(query.getTable(), context);
}


InterpreterSystemQuery::InterpreterSystemQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_)
        : WithMutableContext(context_), query_ptr(query_ptr_->clone()), log(getLogger("InterpreterSystemQuery"))
{
}


BlockIO InterpreterSystemQuery::execute()
{
    auto & query = query_ptr->as<ASTSystemQuery &>();

    if (!query.cluster.empty())
    {
        DDLQueryOnClusterParams params;
        params.access_to_check = getRequiredAccessForDDLOnCluster();
        return executeDDLQueryOnCluster(query_ptr, getContext(), params);
    }

    using Type = ASTSystemQuery::Type;

    /// Use global context with fresh system profile settings
    auto system_context = Context::createCopy(getContext()->getGlobalContext());
    /// Don't check for constraints when changing profile. It was accepted before (for example it might include
    /// some experimental settings)
    bool check_constraints = false;
    system_context->setCurrentProfile(getContext()->getSystemProfileName(), check_constraints);

    /// Make canonical query for simpler processing
    if (query.type != Type::RELOAD_DICTIONARY && query.type != Type::UNLOAD_DICTIONARY && query.table)
    {
        StorageID id_in_query(query.getDatabase(), query.getTable());
        /// `IF EXISTS` (currently parsed for `SYSTEM SYNC REPLICA`) must suppress
        /// `UNKNOWN_DATABASE` in addition to `UNKNOWN_TABLE`. Plain `resolveStorageID`
        /// throws on a missing database before the per-handler `if_exists` check is
        /// reached, so use `tryResolveStorageID` here when `if_exists` is set.
        /// The handler still validates table existence via the catalog.
        if (query.if_exists)
            table_id = getContext()->tryResolveStorageID(id_in_query, Context::ResolveOrdinary);
        else
            table_id = getContext()->resolveStorageID(id_in_query, Context::ResolveOrdinary);
    }


    BlockIO result;

    volume_ptr = {};
    if (!query.storage_policy.empty() && !query.volume.empty())
        volume_ptr = getContext()->getStoragePolicy(query.storage_policy)->getVolumeByName(query.volume);

    switch (query.type)
    {
        case Type::SHUTDOWN:
        {
            getContext()->checkAccess(AccessType::SYSTEM_SHUTDOWN);
#if defined(OS_WINDOWS)
            /// Windows has no `kill` and no process groups to signal; `raise` delivers to this
            /// process, which is the whole server there.
            if (::raise(SIGTERM))
                throw ErrnoException(ErrorCodes::CANNOT_KILL, "System call raise(SIGTERM) failed");
#else
            if (kill(0, SIGTERM))
                throw ErrnoException(ErrorCodes::CANNOT_KILL, "System call kill(0, SIGTERM) failed");
#endif
            break;
        }
        case Type::KILL:
        {
            getContext()->checkAccess(AccessType::SYSTEM_SHUTDOWN);
            /// Exit with the same code as it is usually set by shell when process is terminated by SIGKILL.
            /// It's better than doing 'raise' or 'kill', because they have no effect for 'init' process (with pid = 0, usually in Docker).
            LOG_INFO(log, "Exit immediately as the SYSTEM KILL command has been issued.");
#if defined(OS_WINDOWS)
            /// There is no `SIGKILL` on Windows; 9 is the number it has everywhere else.
            _exit(128 + 9);
#else
            _exit(128 + SIGKILL);
#endif
        }
        case Type::SUSPEND:
        {
            getContext()->checkAccess(AccessType::SYSTEM_SHUTDOWN);
            auto command = fmt::format("kill -STOP {0} && sleep {1} && kill -CONT {0}", getpid(), query.seconds);
            LOG_DEBUG(log, "Will run {}", command);
            auto res = ShellCommand::execute(command);
            res->in.close();
            WriteBufferFromOwnString out;
            copyData(res->out, out);
            copyData(res->err, out);
            if (!out.str().empty())
                LOG_DEBUG(log, "The command {} returned output: {}", command, out.str());
            res->wait();
            break;
        }
        case Type::SYNC_FILE_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_SYNC_FILE_CACHE);
            LOG_DEBUG(log, "Will perform 'sync' syscall (it can take time).");
#if defined(OS_WINDOWS)
            /// Windows has no `sync`: there is no call that flushes every filesystem, only
            /// `FlushFileBuffers` per handle. `SYSTEM SYNC FILE CACHE` has nothing to ask for here.
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SYSTEM SYNC FILE CACHE is not implemented on Windows");
#else
            sync();
            break;
#endif
        }
        case Type::CLEAR_DNS_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_DNS_CACHE);
            DNSResolver::instance().dropCache();
            HostResolversPool::instance().dropCache();
            /// Reinitialize clusters to update their resolved_addresses
            system_context->reloadClusterConfig();
            break;
        }
        case Type::CLEAR_CONNECTIONS_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_CONNECTIONS_CACHE);
            HTTPConnectionPools::instance().dropCache();
#if USE_GOOGLE_CLOUD
            /// The native GCS transport keeps its idle sessions in a pool of its own.
            ClickHouse::dropPocoRestIdleSessions();
#endif
            break;
        }
        case Type::PREWARM_MARK_CACHE:
        {
            prewarmMarkCache();
            break;
        }
        case Type::PREWARM_PRIMARY_INDEX_CACHE:
        {
            prewarmPrimaryIndexCache();
            break;
        }
        case Type::CLEAR_TIME_SERIES_CACHES:
        {
            clearTimeSeriesCaches();
            break;
        }
        case Type::CLEAR_MARK_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_MARK_CACHE);
            system_context->clearMarkCache();
            break;
        case Type::CLEAR_ICEBERG_METADATA_CACHE:
#if USE_AVRO
            getContext()->checkAccess(AccessType::SYSTEM_DROP_ICEBERG_METADATA_CACHE);
            system_context->clearIcebergMetadataFilesCache();
            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The server was compiled without the support for AVRO");
#endif
        case Type::CLEAR_PAIMON_METADATA_CACHE:
#if USE_AVRO
            getContext()->checkAccess(AccessType::SYSTEM_DROP_PAIMON_METADATA_CACHE);
            system_context->clearPaimonMetadataFilesCache();
            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The server was compiled without the support for Paimon");
#endif
        case Type::CLEAR_AVRO_SCHEMA_CACHE:
#if USE_AVRO
            getContext()->checkAccess(AccessType::SYSTEM_DROP_AVRO_SCHEMA_CACHE);
            clearConfluentSchemaRegistryCache();
            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The server was compiled without the support for AVRO");
#endif
        case Type::CLEAR_PARQUET_METADATA_CACHE:
#if USE_PARQUET
            getContext()->checkAccess(AccessType::SYSTEM_DROP_PARQUET_METADATA_CACHE);
            system_context->clearParquetMetadataCache();
            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The server was compiled without the support for Parquet");
#endif
        case Type::CLEAR_POINT_IN_POLYGON_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_POINT_IN_POLYGON_CACHE);
            clearPointInPolygonCache();
            break;
        case Type::CLEAR_PRIMARY_INDEX_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_PRIMARY_INDEX_CACHE);
            system_context->clearPrimaryIndexCache();
            break;
        case Type::CLEAR_STATISTICS_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_STATISTICS_CACHE);
            system_context->clearStatisticsCache();
            break;
        case Type::CLEAR_UNCOMPRESSED_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_UNCOMPRESSED_CACHE);
            system_context->clearUncompressedCache();
            break;
        case Type::CLEAR_COLUMNS_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_COLUMNS_CACHE);
            system_context->clearColumnsCache();
            break;
        case Type::CLEAR_INDEX_MARK_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_MARK_CACHE);
            system_context->clearIndexMarkCache();
            break;
        case Type::CLEAR_INDEX_UNCOMPRESSED_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_UNCOMPRESSED_CACHE);
            system_context->clearIndexUncompressedCache();
            break;
        case Type::CLEAR_VECTOR_SIMILARITY_INDEX_CACHE:
            if (table_id.empty())
            {
                /// Clearing the whole cache evicts the entries of every table, so it requires the privilege on all tables.
                getContext()->checkAccess(AccessType::SYSTEM_DROP_VECTOR_SIMILARITY_INDEX_CACHE);
                system_context->clearVectorSimilarityIndexCache();
            }
            else
            {
                getContext()->checkAccess(AccessType::SYSTEM_DROP_VECTOR_SIMILARITY_INDEX_CACHE, table_id);
                getContext()->clearVectorSimilarityIndexCache(table_id);
            }
            break;
        case Type::CLEAR_TEXT_INDEX_TOKENS_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_TEXT_INDEX_TOKENS_CACHE);
            system_context->clearTextIndexTokensCache();
            break;
        case Type::CLEAR_TEXT_INDEX_HEADER_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_TEXT_INDEX_HEADER_CACHE);
            system_context->clearTextIndexHeaderCache();
            break;
        case Type::CLEAR_TEXT_INDEX_POSTINGS_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_TEXT_INDEX_POSTINGS_CACHE);
            system_context->clearTextIndexPostingsCache();
            break;
        case Type::CLEAR_TEXT_INDEX_CACHES:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_TEXT_INDEX_CACHES);
            system_context->clearTextIndexTokensCache();
            system_context->clearTextIndexHeaderCache();
            system_context->clearTextIndexPostingsCache();
            break;
        case Type::CLEAR_MMAP_CACHE:
            getContext()->checkAccess(AccessType::SYSTEM_DROP_MMAP_CACHE);
            system_context->clearMMappedFileCache();
            break;
        case Type::CLEAR_QUERY_CONDITION_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_QUERY_CONDITION_CACHE);
            getContext()->clearQueryConditionCache();
            break;
        }
        case Type::CLEAR_AI_CALL_RESULT_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_AI_CALL_RESULT_CACHE);
            getContext()->clearAICallResultCache();
            break;
        }
        case Type::CLEAR_ENCRYPTION_HEADERS_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_ENCRYPTION_HEADERS_CACHE);
            getContext()->clearEncryptionHeaderCache();
            break;
        }
        case Type::CLEAR_QUERY_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_QUERY_CACHE);
            getContext()->clearQueryResultCache(query.query_result_cache_tag);
            break;
        }
        case Type::CLEAR_COMPILED_EXPRESSION_CACHE:
#if USE_EMBEDDED_COMPILER
            getContext()->checkAccess(AccessType::SYSTEM_DROP_COMPILED_EXPRESSION_CACHE);
            if (auto * cache = CompiledExpressionCacheFactory::instance().tryGetCache())
                cache->clear();
            /// Drop the static CHJIT slots so persistent LLVM state (`TargetMachine`, `Subtarget`) is reclaimed too.
            /// Each in-flight compile and each cache holder retains its own `shared_ptr<CHJIT>`, so
            /// concurrent operations are not affected: the actual CHJIT survives until every user
            /// has released its handle. After the cache->clear() above, the only remaining
            /// references are from any concurrent in-flight compile (which will produce a holder
            /// pinned to the old instance) — that holder will be evicted normally later, releasing
            /// the old instance at that point.
            resetExpressionJITInstance();
            resetAggregatorJITInstance();
            resetSortDescriptionJITInstance();
            resetRegexpJITInstance();
            /// Clearing the cache invokes `~JITModuleMemoryManager` for every entry, which runs LLVM's
            /// per-module destructors and frees their bookkeeping into the dedicated JIT arena. Purge dirty
            /// pages from that arena so the freed memory is returned to the OS without waiting for the
            /// arena's decay timer.
            JemallocJITArena::purge();
            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The server was compiled without the support for JIT compilation");
#endif
        case Type::CLEAR_S3_CLIENT_CACHE:
#if USE_AWS_S3
            getContext()->checkAccess(AccessType::SYSTEM_DROP_S3_CLIENT_CACHE);
            S3::ClientCacheRegistry::instance().clearCacheForAll();
            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The server was compiled without the support for AWS S3");
#endif

        case Type::CLEAR_FILESYSTEM_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_FILESYSTEM_CACHE);

#if ENABLE_DISTRIBUTED_CACHE
            const auto user_id = DistributedCache::getFilesystemCacheUserId(getContext());
#else
            const auto user_id = FileCache::getCommonOrigin().user_id;
#endif

            if (query.filesystem_cache_name.empty())
            {
                for (const auto & cache_data : FileCacheFactory::instance().getUniqueInstances())
                {
                    if (!cache_data->cache->isInitialized())
                        continue;

                    cache_data->cache->removeAllReleasable(user_id);
                }
            }
            else
            {
                auto cache = FileCacheFactory::instance().getByName(query.filesystem_cache_name)->cache;

                if (cache->isInitialized())
                {
                    if (query.key_to_drop.empty())
                    {
                        cache->removeAllReleasable(user_id);
                    }
                    else
                    {
                        auto key = FileCacheKey::fromKeyString(query.key_to_drop);
                        if (query.offset_to_drop.has_value())
                            cache->removeFileSegment(key, query.offset_to_drop.value(), user_id);
                        else
                            cache->removeKey(key, user_id);
                    }
                }
            }
            break;
        }
#if ENABLE_DISTRIBUTED_CACHE
        case Type::CLEAR_DISTRIBUTED_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_DISTRIBUTED_CACHE);
            DistributedCache::clearDistributedCache(getContext(), query, log);
            break;
        }
#endif
        case Type::SYNC_FILESYSTEM_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_SYNC_FILESYSTEM_CACHE);

            ColumnsDescription columns{NamesAndTypesList{
                {"cache_name", std::make_shared<DataTypeString>()},
                {"path", std::make_shared<DataTypeString>()},
                {"size", std::make_shared<DataTypeUInt64>()},
            }};
            Block sample_block;
            for (const auto & column : columns)
                sample_block.insert({column.type->createColumn(), column.type, column.name});

            MutableColumns res_columns = sample_block.cloneEmptyColumns();

            auto fill_data = [&](const std::string & cache_name, const std::vector<FileSegment::Info> & file_segments)
            {
                for (const auto & file_segment : file_segments)
                {
                    size_t i = 0;
                    /// `file_segment.path` already reflects the real on-disk name (including the
                    /// size suffix for downloaded segments); do not recompute it from the offset.
                    res_columns[i++]->insert(cache_name);
                    res_columns[i++]->insert(file_segment.path);
                    res_columns[i++]->insert(file_segment.downloaded_size);
                }
            };

            if (query.filesystem_cache_name.empty())
            {
                for (const auto & cache_data : FileCacheFactory::instance().getUniqueInstances())
                {
                    auto file_segments = cache_data->cache->sync();
                    fill_data(cache_data->cache->getName(), file_segments);
                }
            }
            else
            {
                auto cache = FileCacheFactory::instance().getByName(query.filesystem_cache_name)->cache;
                auto file_segments = cache->sync();
                fill_data(query.filesystem_cache_name, file_segments);
            }

            size_t num_rows = res_columns[0]->size();
            auto source = std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(sample_block)), Chunk(std::move(res_columns), num_rows));
            result.pipeline = QueryPipeline(std::move(source));
            break;
        }
        case Type::CLEAR_DISK_METADATA_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_FILESYSTEM_CACHE);

            auto metadata = getContext()->getDisk(query.disk)->getMetadataStorage();
            if (metadata)
                metadata->dropCache();

            break;
        }
        case Type::CLEAR_PAGE_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_PAGE_CACHE);
            system_context->clearPageCache();
            break;
        }
        case Type::CLEAR_SCHEMA_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_SCHEMA_CACHE);
            std::unordered_set<String> caches_to_drop;
            if (query.schema_cache_storage.empty())
                caches_to_drop = {"FILE", "S3", "HDFS", "URL", "AZURE", "GCS"};
            else
                caches_to_drop = {query.schema_cache_storage};

            if (caches_to_drop.contains("FILE"))
                StorageFile::getSchemaCache(getContext()).clear();
#if USE_AWS_S3
            if (caches_to_drop.contains("S3"))
                StorageObjectStorage::getSchemaCache(getContext(), StorageS3Configuration::type_name).clear();
#endif
#if USE_HDFS
            if (caches_to_drop.contains("HDFS"))
                StorageObjectStorage::getSchemaCache(getContext(), StorageHDFSConfiguration::type_name).clear();
#endif
            if (caches_to_drop.contains("URL"))
                StorageURL::getSchemaCache(getContext()).clear();
#if USE_AZURE_BLOB_STORAGE
            if (caches_to_drop.contains("AZURE"))
                StorageObjectStorage::getSchemaCache(getContext(), StorageAzureConfiguration::type_name).clear();
#endif
#if USE_AWS_S3 && USE_GOOGLE_CLOUD
            if (caches_to_drop.contains("GCS"))
                StorageObjectStorage::getSchemaCache(getContext(), StorageGCSConfiguration::type_name).clear();
#endif
            break;
        }
        case Type::CLEAR_FORMAT_SCHEMA_CACHE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_DROP_FORMAT_SCHEMA_CACHE);
            std::unordered_set<String> caches_to_drop;
            if (query.schema_cache_format.empty())
                caches_to_drop = {"Protobuf", "Files"};
            else
                caches_to_drop = {query.schema_cache_format};
#if USE_PROTOBUF
            if (caches_to_drop.contains("Protobuf"))
                ProtobufSchemas::instance().clear();
#endif
            if (caches_to_drop.contains("Files"))
            {
                fs::path format_schema_cached_dir = fs::path(system_context->getFormatSchemaPath()) / FormatSchemaInfo::CACHE_DIR_NAME;
                if (fs::exists(format_schema_cached_dir))
                {
                    size_t count = 0;
                    for (const auto & entry : fs::directory_iterator(format_schema_cached_dir))
                    {
                        if (entry.is_regular_file())
                        {
                            fs::remove(entry.path());
                            count++;
                        }
                    }
                    LOG_INFO(log, "Cleared format schema cache files {}", count);
                }
            }
            break;
        }
        case Type::RELOAD_DICTIONARY:
        {
            getContext()->checkAccess(AccessType::SYSTEM_RELOAD_DICTIONARY);

            auto & external_dictionaries_loader = system_context->getExternalDictionariesLoader();
            reloadDictionaryFromSystemQuery(external_dictionaries_loader, query, getContext());

            ExternalDictionariesLoader::resetAll();
            break;
        }
        case Type::RELOAD_DICTIONARIES:
        {
            getContext()->checkAccess(AccessType::SYSTEM_RELOAD_DICTIONARY);
            getContext()->onQueryExecutionStarted();
            executeCommandsAndThrowIfError({
                [&] { system_context->getExternalDictionariesLoader().reloadAllTriedToLoadInOrder(); },
                [&] { system_context->getEmbeddedDictionaries().reload(); }
            });
            ExternalDictionariesLoader::resetAll();
            break;
        }
        case Type::UNLOAD_DICTIONARY:
        {
            getContext()->checkAccess(AccessType::SYSTEM_RELOAD_DICTIONARY);

            auto & external_dictionaries_loader = system_context->getExternalDictionariesLoader();
            unloadDictionaryFromSystemQuery(external_dictionaries_loader, query, getContext());
            ExternalDictionariesLoader::resetAll();
            break;
        }
        case Type::UNLOAD_DICTIONARIES:
        {
            getContext()->checkAccess(AccessType::SYSTEM_RELOAD_DICTIONARY);
            auto & external_dictionaries_loader = system_context->getExternalDictionariesLoader();
            external_dictionaries_loader.unloadAllDictionaries();
            ExternalDictionariesLoader::resetAll();
            break;
        }
        case Type::RELOAD_FUNCTION:
        {
            getContext()->checkAccess(AccessType::SYSTEM_RELOAD_FUNCTION);

            auto & external_user_defined_executable_functions_loader = system_context->getExternalUserDefinedExecutableFunctionsLoader();
            external_user_defined_executable_functions_loader.reloadFunction(query.target_function);
            break;
        }
        case Type::RELOAD_FUNCTIONS:
        {
            getContext()->checkAccess(AccessType::SYSTEM_RELOAD_FUNCTION);

            auto & external_user_defined_executable_functions_loader = system_context->getExternalUserDefinedExecutableFunctionsLoader();
            external_user_defined_executable_functions_loader.reloadAllTriedToLoad();
            break;
        }
        case Type::RELOAD_EMBEDDED_DICTIONARIES:
            getContext()->checkAccess(AccessType::SYSTEM_RELOAD_EMBEDDED_DICTIONARIES);
            system_context->getEmbeddedDictionaries().reload();
            break;
        case Type::RELOAD_CONFIG:
        {
            if (system_context->getApplicationType() == Context::ApplicationType::LOCAL)
                throw Exception::createDeprecated("SYSTEM RELOAD CONFIG query is not supported in clickhouse-local", ErrorCodes::UNSUPPORTED_METHOD);
            getContext()->checkAccess(AccessType::SYSTEM_RELOAD_CONFIG);
            system_context->reloadConfig();
            break;
        }
        case Type::RELOAD_USERS:
            getContext()->checkAccess(AccessType::SYSTEM_RELOAD_USERS);
            system_context->getAccessControl().reload(AccessControl::ReloadMode::ALL);
            break;
        case Type::RELOAD_ASYNCHRONOUS_METRICS:
        {
            getContext()->checkAccess(AccessType::SYSTEM_RELOAD_ASYNCHRONOUS_METRICS);
            auto * asynchronous_metrics = system_context->getAsynchronousMetrics();
            if (asynchronous_metrics)
                asynchronous_metrics->update(std::chrono::system_clock::now(), /*force_update*/ true);
            break;
        }
        case Type::RELOAD_DELTA_KERNEL_TRACING:
        {
#if USE_PARQUET && USE_DELTA_KERNEL_RS
            const auto & level_str = query.delta_kernel_tracing_level;
            ::Level level = {};

            if (level_str == "ERROR")
                level = ::Level::ERROR;
            else if (level_str == "WARN")
                level = ::Level::WARN;
            else if (level_str == "INFO")
                level = ::Level::INFO;
            else if (level_str == "DEBUG")
                level = ::Level::DEBUG;
            else if (level_str == "TRACE")
                level = ::Level::TRACE;
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid delta kernel tracing level: {}", level_str);

            /// Reload tracing with the new level (can be called multiple times)
            bool success = ::enable_event_tracing(tracingCallback, level);

            if (success)
                LOG_INFO(log, "Delta kernel tracing level reloaded to {}", level_str);
            else
                throw Exception(ErrorCodes::DELTA_KERNEL_ERROR, "Failed to reload delta kernel tracing level to {}", level_str);

            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Delta Kernel support is not enabled");
#endif
        }
        case Type::RECONNECT_ZOOKEEPER:
        {
            getContext()->checkAccess(AccessType::SYSTEM_RECONNECT_ZOOKEEPER);
            getContext()->reconnectZooKeeper("triggered via SYSTEM RECONNECT ZOOKEEPER command");
            break;
        }
        case Type::STOP_MERGES:
            startStopAction(ActionLocks::PartsMerge, false);
            break;
        case Type::START_MERGES:
            startStopAction(ActionLocks::PartsMerge, true);
            break;
        case Type::STOP_TTL_MERGES:
            startStopAction(ActionLocks::PartsTTLMerge, false);
            break;
        case Type::START_TTL_MERGES:
            startStopAction(ActionLocks::PartsTTLMerge, true);
            break;
        case Type::STOP_MOVES:
            startStopAction(ActionLocks::PartsMove, false);
            break;
        case Type::START_MOVES:
            startStopAction(ActionLocks::PartsMove, true);
            break;
        case Type::STOP_FETCHES:
            startStopAction(ActionLocks::PartsFetch, false);
            break;
        case Type::START_FETCHES:
            startStopAction(ActionLocks::PartsFetch, true);
            break;
        case Type::STOP_REPLICATED_SENDS:
            startStopAction(ActionLocks::PartsSend, false);
            break;
        case Type::START_REPLICATED_SENDS:
            startStopAction(ActionLocks::PartsSend, true);
            break;
        case Type::STOP_REPLICATION_QUEUES:
            startStopAction(ActionLocks::ReplicationQueue, false);
            break;
        case Type::START_REPLICATION_QUEUES:
            startStopAction(ActionLocks::ReplicationQueue, true);
            break;
        case Type::STOP_REPLICATED_DDL_QUERIES:
            stopReplicatedDDLQueries();
            break;
        case Type::START_REPLICATED_DDL_QUERIES:
            startReplicatedDDLQueries();
            break;
        case Type::STOP_DISTRIBUTED_SENDS:
            startStopAction(ActionLocks::DistributedSend, false);
            break;
        case Type::START_DISTRIBUTED_SENDS:
            startStopAction(ActionLocks::DistributedSend, true);
            break;
        case Type::STOP_PULLING_REPLICATION_LOG:
            startStopAction(ActionLocks::PullReplicationLog, false);
            break;
        case Type::START_PULLING_REPLICATION_LOG:
            startStopAction(ActionLocks::PullReplicationLog, true);
            break;
        case Type::STOP_CLEANUP:
            startStopAction(ActionLocks::Cleanup, false);
            break;
        case Type::START_CLEANUP:
            startStopAction(ActionLocks::Cleanup, true);
            break;
        case Type::START_VIEW:
        case Type::START_VIEWS:
            /// `SYSTEM START VIEW` must undo both `SYSTEM STOP VIEW` and `SYSTEM PAUSE VIEW`.
            /// Each call drops the corresponding lock (if any) and invokes `refresher->start()`;
            /// `start` is idempotent so calling it twice is safe.
            startStopAction(ActionLocks::ViewRefresh, true);
            startStopAction(ActionLocks::ViewRefreshPause, true);
            break;
        case Type::STOP_VIEW:
        case Type::STOP_VIEWS:
            startStopAction(ActionLocks::ViewRefresh, false);
            break;
        case Type::PAUSE_VIEW:
        case Type::PAUSE_VIEWS:
            startStopAction(ActionLocks::ViewRefreshPause, false);
            break;
        case Type::START_REPLICATED_VIEW:
            for (const auto & task : getRefreshTasks())
                task->startReplicated();
            break;
        case Type::STOP_REPLICATED_VIEW:
            for (const auto & task : getRefreshTasks())
                task->stopReplicated("SYSTEM STOP REPLICATED VIEW");
            break;
        case Type::STOP_VIRTUAL_PARTS_UPDATE:
            startStopAction(ActionLocks::VirtualPartsUpdate, false);
            break;
        case Type::START_VIRTUAL_PARTS_UPDATE:
            startStopAction(ActionLocks::VirtualPartsUpdate, true);
            break;
        case Type::STOP_REDUCE_BLOCKING_PARTS:
            startStopAction(ActionLocks::ReduceBlockingParts, false);
            break;
        case Type::START_REDUCE_BLOCKING_PARTS:
            startStopAction(ActionLocks::ReduceBlockingParts, true);
            break;
        case Type::REFRESH_VIEW:
            for (const auto & task : getRefreshTasks())
                task->run();
            break;
        case Type::WAIT_VIEW:
        {
            auto tasks = getRefreshTasks();
            getContext()->onQueryExecutionStarted();
            for (const auto & task : tasks)
                task->wait(getContext());
            break;
        }
        case Type::CANCEL_VIEW:
            for (const auto & task : getRefreshTasks())
                task->cancel();
            break;
        case Type::TEST_VIEW:
        {
            /// The parser keeps the literal text; resolving it needs the server timezone.
            std::optional<Int64> fake_time;
            if (query.fake_time_for_view)
            {
                ReadBufferFromString buf(*query.fake_time_for_view);
                time_t time = 0;
                readDateTimeText(time, buf);
                assertEOF(buf);
                fake_time = Int64(time);
            }
            for (const auto & task : getRefreshTasks())
                task->setFakeTime(fake_time);
            break;
        }
        case Type::STOP:
        case Type::START:
        case Type::PAUSE:
        case Type::CANCEL:
        case Type::REFRESH:
            controlBackgroundActivity(query);
            break;
        case Type::STOP_ALL_BACKGROUND:
            startStopAction(ActionLocks::ViewRefresh, false);
            startStopAction(ActionLocks::StreamConsume, false);
            for (const auto & streaming_storage : getAccessibleStreamingStorages())
                streaming_storage->cancelBackgroundActivity();
            break;
        case Type::START_ALL_BACKGROUND:
            startStopAction(ActionLocks::ViewRefresh, true);
            startStopAction(ActionLocks::ViewRefreshPause, true);
            startStopAction(ActionLocks::StreamConsume, true);
            break;
        case Type::PAUSE_ALL_BACKGROUND:
            startStopAction(ActionLocks::ViewRefreshPause, false);
            startStopAction(ActionLocks::StreamConsume, false);
            break;
        case Type::CANCEL_ALL_BACKGROUND:
            for (const auto & task : getAccessibleRefreshTasks())
                task->cancel();
            for (const auto & streaming_storage : getAccessibleStreamingStorages())
                streaming_storage->cancelBackgroundActivity();
            break;
        case Type::REFRESH_ALL_BACKGROUND:
            for (const auto & task : getAccessibleRefreshTasks())
                task->run();
            for (const auto & streaming_storage : getAccessibleStreamingStorages())
                streaming_storage->refreshBackgroundActivity();
            break;
        case Type::DROP_REPLICA:
            dropReplica(query);
            break;
        case Type::DROP_DATABASE_REPLICA:
            dropDatabaseReplica(query);
            break;
        case Type::SYNC_REPLICA:
            syncReplica(query);
            break;
        case Type::SYNC_DATABASE_REPLICA:
            syncReplicatedDatabase(query);
            break;
        case Type::REPLICA_UNREADY:
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Not implemented");
        case Type::REPLICA_READY:
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Not implemented");
        case Type::SYNC_TRANSACTION_LOG:
            syncTransactionLog();
            break;
        case Type::FLUSH_DISTRIBUTED:
            flushDistributed(query);
            break;
        case Type::FLUSH_OBJECT_STORAGE_QUEUE:
            flushObjectStorageQueue(query);
            break;
        case Type::RESET_FILELOG:
            resetFileLog(query);
            break;
        case Type::RESTART_REPLICAS:
            restartReplicas(system_context);
            break;
        case Type::RESTART_REPLICA:
            restartReplica(table_id, system_context);
            break;
        case Type::RESTORE_REPLICA:
            restoreReplica();
            break;
        case Type::RESTORE_DATABASE_REPLICA:
            restoreDatabaseReplica(query);
            break;
        case Type::WAIT_LOADING_PARTS:
            waitLoadingParts();
            break;
        case Type::WAIT_QUERY_RUNNER:
            waitQueryRunner();
            break;
        case Type::SCHEDULE_MERGE:
            scheduleMerge(query);
            break;
        case Type::SYNC_MERGES:
            syncMerges();
            break;
        case Type::WAIT_BLOBS_CLEANUP:
        {
            getContext()->checkAccess(AccessType::SYSTEM_WAIT_BLOBS_CLEANUP);

            auto disk_ptr = getContext()->getDisk(query.disk);
            auto * object_disk = dynamic_cast<DiskObjectStorage *>(disk_ptr.get());
            if (!object_disk)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Disk '{}' is not an object storage disk", query.disk);

            /// We wait 2 times here because a background blob cleanup round may already be running
            /// and this query must guarantee that after it returns, all expected blobs have been cleaned up.
            getContext()->onQueryExecutionStarted();
            object_disk->waitBlobsCleanup();
            object_disk->waitBlobsCleanup();

            break;
        }
        case Type::RESTART_DISK:
        {
            restartDisk(query.disk);
            break;
        }
        case Type::FLUSH_LOGS:
        {
            getContext()->checkAccess(AccessType::SYSTEM_FLUSH_LOGS);
            auto system_logs = getContext()->getSystemLogs();
            getContext()->onQueryExecutionStarted();
            system_logs.flush(query.tables);
            break;
        }
        case Type::STOP_LISTEN:
        {
            getContext()->checkAccess(AccessType::SYSTEM_LISTEN);
            getContext()->stopServers(query.server_type);
            break;
        }
        case Type::START_LISTEN:
        {
            getContext()->checkAccess(AccessType::SYSTEM_LISTEN);
            getContext()->startServers(query.server_type);
            break;
        }
        case Type::FLUSH_ASYNC_INSERT_QUEUE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_FLUSH_ASYNC_INSERT_QUEUE);
            auto * queue = getContext()->tryGetAsynchronousInsertQueue();
            if (!queue)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot flush asynchronous insert queue because it is not initialized");

            std::vector<StorageID> tables;
            for (const auto & [database, table]: query.tables)
            {
                tables.push_back(getContext()->resolveStorageID({database, table}, Context::ResolveOrdinary));
                getContext()->getQueryContext()->addQueryAccessInfo(tables.back(), {});
            }

            getContext()->onQueryExecutionStarted();
            queue->flush(tables);
            break;
        }
        case Type::STOP_THREAD_FUZZER:
            getContext()->checkAccess(AccessType::SYSTEM_THREAD_FUZZER);
            ThreadFuzzer::stop();
            CannotAllocateThreadFaultInjector::setFaultProbability(0);
            break;
        case Type::START_THREAD_FUZZER:
            getContext()->checkAccess(AccessType::SYSTEM_THREAD_FUZZER);
            ThreadFuzzer::start();
            CannotAllocateThreadFaultInjector::setFaultProbability(getContext()->getServerSettings()[ServerSetting::cannot_allocate_thread_fault_injection_probability]);
            break;
        case Type::UNFREEZE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_UNFREEZE);
            getContext()->onQueryExecutionStarted();
            /// The result contains information about deleted parts as a table. It is for compatibility with ALTER TABLE UNFREEZE query.
            result = Unfreezer(getContext()).systemUnfreeze(query.backup_name);
            break;
        }
        case Type::DISABLE_ALL_FAILPOINTS:
        {
            /// Outside the `USE_LIBFIU` guard below on purpose: this statement asks for a
            /// server that injects nothing, which a build without libfiu already is. Failing
            /// it would only make every caller - a test harness, above all - special-case a
            /// build flag to ask for a state that already holds.
            getContext()->checkAccess(AccessType::SYSTEM_FAILPOINT);
            FailPointInjection::disableAllFailPoints();
            break;
        }
#if USE_LIBFIU
        case Type::ENABLE_FAILPOINT:
        {
            getContext()->checkAccess(AccessType::SYSTEM_FAILPOINT);
            FailPointInjection::enableFailPoint(query.fail_point_name);
            break;
        }
        case Type::DISABLE_FAILPOINT:
        {
            getContext()->checkAccess(AccessType::SYSTEM_FAILPOINT);
            FailPointInjection::disableFailPoint(query.fail_point_name);
            break;
        }
        case Type::ALLOCATE_MEMORY:
        {
            getContext()->checkAccess(AccessType::SYSTEM_MEMORY);
            auto holder = getContext()->getSystemAllocatedMemoryHolder();
            if (!holder)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "SYSTEM ALLOCATE MEMORY is not enabled");
            holder->alloc(query.untracked_memory_size);
            LOG_DEBUG(log, "Total tracked memory is {}", ReadableSize(total_memory_tracker.get()));
            break;
        }
        case Type::FREE_MEMORY:
        {
            getContext()->checkAccess(AccessType::SYSTEM_MEMORY);
            auto holder = getContext()->getSystemAllocatedMemoryHolder();
            if (!holder)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "SYSTEM ALLOCATE MEMORY is not enabled");
            holder->free();
            LOG_DEBUG(log, "Total tracked memory is {}", ReadableSize(total_memory_tracker.get()));
            break;
        }
        case Type::WAIT_FAILPOINT:
        {
            getContext()->checkAccess(AccessType::SYSTEM_FAILPOINT);
            getContext()->onQueryExecutionStarted();
            if (query.fail_point_action == ASTSystemQuery::FailPointAction::PAUSE)
            {
                LOG_TRACE(log, "Waiting for failpoint {} to pause", query.fail_point_name);
                FailPointInjection::waitForPause(query.fail_point_name);
                LOG_TRACE(log, "Failpoint {} has paused", query.fail_point_name);
            }
            else
            {
                LOG_TRACE(log, "Waiting for failpoint {} to resume", query.fail_point_name);
                FailPointInjection::waitForResume(query.fail_point_name);
                LOG_TRACE(log, "Failpoint {} has resumed", query.fail_point_name);
            }

            break;
        }
        case Type::NOTIFY_FAILPOINT:
        {
            getContext()->checkAccess(AccessType::SYSTEM_FAILPOINT);
            LOG_TRACE(log, "Notifying failpoint {}", query.fail_point_name);
            FailPointInjection::notifyFailPoint(query.fail_point_name);
            LOG_TRACE(log, "Notified failpoint {}", query.fail_point_name);
            break;
        }
#else // USE_LIBFIU
        case Type::ENABLE_FAILPOINT:
        case Type::DISABLE_FAILPOINT:
        case Type::WAIT_FAILPOINT:
        case Type::NOTIFY_FAILPOINT:
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The server was compiled without FIU support");
#endif // USE_LIBFIU
        case Type::RESET_COVERAGE:
        {
            getContext()->checkAccess(AccessType::SYSTEM);
            resetCoverage();
            break;
        }
        case Type::SET_COVERAGE_TEST:
        {
            getContext()->checkAccess(AccessType::SYSTEM);
            LOG_INFO(getLogger("InterpreterSystemQuery"),
                "SYSTEM SET COVERAGE TEST '{}' received", query.coverage_test_name);
#if WITH_COVERAGE_DEPTH
#if defined(__ELF__) && !defined(OS_FREEBSD)
            /// The process writes its coverage to files, see `initCoverageFromEnvironment`.
            if (!isCoverageFileSinkEnabled())
#endif
            {
                /// Register (or re-register) the flush callback so coverage data is
                /// resolved and inserted into system.coverage_log when the previous
                /// test's counters are flushed.  We re-register on each call so the
                /// captured global context stays fresh after server restart scenarios,
                /// and so that the callback is available even on the very first call.
                ContextPtr global_ctx = getContext()->getGlobalContext();
                registerCoverageFlushCallback(
                    [global_ctx](std::string_view prev_test,
                                 const std::vector<CovCounter> & name_refs,
                                 const std::vector<IndirectCallEntry> & indirect_calls)
                    {
                        LOG_INFO(getLogger("CoverageCollection"),
                            "Flushing coverage for test '{}': {} covered counters, {} indirect calls",
                            prev_test, name_refs.size(), indirect_calls.size());
#if defined(__ELF__) && !defined(OS_FREEBSD)
                        DB::collectAndInsertCoverage(prev_test, name_refs, indirect_calls, global_ctx);
#else
                        (void)prev_test;
                        (void)name_refs;
                        (void)indirect_calls;
                        (void)global_ctx;
#endif
                    });
            }
#endif
            setCoverageTest(query.coverage_test_name);
            break;
        }
        case Type::LOAD_PRIMARY_KEY: {
            loadPrimaryKeys();
            break;
        }
        case Type::UNLOAD_PRIMARY_KEY:
        {
            unloadPrimaryKeys();
            break;
        }
#if USE_XRAY
        case Type::INSTRUMENT_ADD:
        {
            getContext()->checkAccess(AccessType::SYSTEM_INSTRUMENT_ADD);
            instrumentWithXRay(true, query);
            break;
        }
        case Type::INSTRUMENT_REMOVE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_INSTRUMENT_REMOVE);
            instrumentWithXRay(false, query);
            break;
        }
#else
        case Type::INSTRUMENT_ADD:
        case Type::INSTRUMENT_REMOVE:
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The server was compiled without XRay support");
#endif
#if USE_JEMALLOC
        case Type::JEMALLOC_PURGE:
        {
            getContext()->checkAccess(AccessType::SYSTEM_JEMALLOC);
            Jemalloc::purgeArenas();
            break;
        }
        case Type::JEMALLOC_ENABLE_PROFILE:
        {
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Queries for enabling/disabling global profiler are deprecated. Please use config 'jemalloc_enable_global_profiler' or "
                "enable it per query using setting 'jemalloc_enable_profiler'");
        }
        case Type::JEMALLOC_FLUSH_PROFILE:
        {
            auto context = getContext();
            context->checkAccess(AccessType::SYSTEM_JEMALLOC);
            /// The dump keeps runtime addresses: it stays on the local disk, and only its path is returned.
            auto filename = std::string(Jemalloc::flushProfile("/tmp/jemalloc_clickhouse"));
            auto format = context->getSettingsRef()[Setting::jemalloc_profile_text_output_format];
            auto symbolize_with_inline = context->getSettingsRef()[Setting::jemalloc_profile_text_symbolize_with_inline];

            std::string output_filename;
            if (format == JemallocProfileFormat::Raw)
            {
                output_filename = filename;
            }
            else if (format == JemallocProfileFormat::Symbolized)
            {
                output_filename = filename + ".symbolized";
                symbolizeJemallocHeapProfile(filename, output_filename, format, symbolize_with_inline);
            }
            else
            {
                output_filename = filename + ".collapsed";
                symbolizeJemallocHeapProfile(filename, output_filename, format, symbolize_with_inline);
            }
            auto col = ColumnString::create();
            col->insertData(output_filename.data(), output_filename.size());
            Columns columns;
            columns.emplace_back(std::move(col));
            Chunk chunk(std::move(columns), 1);
            SharedHeader header = std::make_shared<Block>(Block{ColumnWithTypeAndName(ColumnString::create(), std::make_shared<DataTypeString>(), "filename")});
            auto filename_source = std::make_shared<SourceFromSingleChunk>(std::move(header), std::move(chunk));
            result.pipeline = QueryPipeline(filename_source);
            break;
        }
#else
        case Type::JEMALLOC_PURGE:
        case Type::JEMALLOC_ENABLE_PROFILE:
        case Type::JEMALLOC_DISABLE_PROFILE:
        case Type::JEMALLOC_FLUSH_PROFILE:
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The server was compiled without JEMalloc");
#endif

        case Type::RESET_DDL_WORKER:
            getContext()->checkAccess(AccessType::SYSTEM_RESET_DDL_WORKER);
            getContext()->getDDLWorker().requestToResetState();
            break;
        default:
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown type of SYSTEM query");
    }

    return result;
}

void InterpreterSystemQuery::restoreReplica()
{
    getContext()->checkAccess(AccessType::SYSTEM_RESTORE_REPLICA, table_id);

    const StoragePtr table_ptr = DatabaseCatalog::instance().getTable(table_id, getContext());

    auto * const table_replicated_ptr = castStorage<StorageReplicatedMergeTree>(table_ptr, DeferredTable::Load).get();

    if (table_replicated_ptr == nullptr)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, table_is_not_replicated.data(), table_id.getNameForLogs());

    const auto & settings = getContext()->getSettingsRef();

    getContext()->onQueryExecutionStarted();
    table_replicated_ptr->restoreMetadataInZooKeeper(
        ZooKeeperRetriesInfo{
            settings[Setting::keeper_max_retries],
            settings[Setting::keeper_retry_initial_backoff_ms],
            settings[Setting::keeper_retry_max_backoff_ms],
            getContext()->getProcessListElementSafe()},
        false);
}

void InterpreterSystemQuery::restoreDatabaseReplica(ASTSystemQuery & query)
{
    const String database_name = query.getDatabase();
    getContext()->checkAccess(AccessType::SYSTEM_RESTORE_DATABASE_REPLICA, database_name);

    const auto db_ptr = DatabaseCatalog::instance().getDatabase(database_name);

    auto* replicated_db = dynamic_cast<DatabaseReplicated*>(db_ptr.get());
    if (!replicated_db)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Database {} is not Replicated", database_name);
    }

    getContext()->onQueryExecutionStarted();
    replicated_db->restoreDatabaseInKeeper(getContext());

    LOG_TRACE(log, "Replicated database {} was restored.", database_name);
}

StoragePtr InterpreterSystemQuery::doRestartReplica(const StorageID & replica, ContextMutablePtr system_context, bool throw_on_error)
{
    auto component_guard = Coordination::setCurrentComponent("InterpreterSystemQuery::doRestartReplica");
    LOG_TRACE(log, "Restarting replica {}", replica);
    auto table_ddl_guard = DatabaseCatalog::instance().getDDLGuard(replica.getDatabaseName(), replica.getTableName(), nullptr);

    auto restart_replica_lock = DatabaseCatalog::instance().tryGetLockForRestartReplica(replica.getDatabaseName());
    if (!restart_replica_lock)
        throw Exception(ErrorCodes::ABORTED, "Database {} is being dropped or detached, will not restart replica {}",
                        backQuoteIfNeed(replica.getDatabaseName()), replica.getNameForLogs());

    std::optional<Exception> exception;
    auto [database, table] = DatabaseCatalog::instance().getTableImpl(replica, getContext(), &exception);

    if (!table)
    {
        if (throw_on_error)
            throw Exception(*exception);
        LOG_WARNING(getLogger("InterpreterSystemQuery"), "Cannot RESTART REPLICA {}: {}", replica.getNameForLogs(), exception->message());
        return nullptr;
    }
    const StorageID replica_table_id = table->getStorageID();

    /// The `replica` StorageID may contain a UUID resolved before the DDL guard was acquired.
    /// If a concurrent RENAME moved the table to a different name, UUID-based resolution in
    /// `getTableImpl` finds the table at its new name, while the DDL guard only protects
    /// `replica.table_name`. Verify that the resolved table is actually at the guarded name;
    /// otherwise we would detach/attach the wrong table.
    if (replica_table_id.table_name != replica.getTableName())
    {
        if (throw_on_error)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Table {} was concurrently renamed to {} during RESTART REPLICA",
                replica.getNameForLogs(), replica_table_id.getNameForLogs());
        LOG_WARNING(getLogger("InterpreterSystemQuery"), "Cannot RESTART REPLICA {}: table was concurrently renamed to {}",
            replica.getNameForLogs(), replica_table_id.getNameForLogs());
        return nullptr;
    }

    /// The resolved pointer must not outlive this check. `waitDetachedTableNotInUse` below waits
    /// for the last reference to the detached table to be released.
    if (!castStorage<StorageReplicatedMergeTree>(table, DeferredTable::Load))
    {
        if (throw_on_error)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, table_is_not_replicated.data(), replica.getNameForLogs());
        LOG_WARNING(getLogger("InterpreterSystemQuery"), "Cannot RESTART REPLICA {}: not a ReplicatedMergeTree anymore", replica.getNameForLogs());
        return nullptr;
    }

    /// Analyze the stored definition while the table is still attached and working, so that a failure
    /// (e.g. a constraint's subquery reads a missing table) aborts the restart instead of losing the table.
    /// Not under the exclusive lock below: such a subquery may need to lock a table that is being restarted.
    /// The DDL guard held above keeps the definition from changing until the detach.
    ASTPtr create_ast = database->getCreateTableQuery(replica_table_id.table_name, getContext());

    /// getCreateTableQuery must return canonical CREATE query representation, there are no need for AST postprocessing
    auto & create = create_ast->as<ASTCreateQuery &>();
    create.attach = true;
    /// The definition comes from metadata stored on this server, not from a user, so it must load the
    /// same way a short `ATTACH TABLE t` does: storage creators read this flag to skip the validation
    /// that only a freshly introduced definition needs.
    create.attach_short_syntax = true;

    auto columns = InterpreterCreateQuery::getColumnsDescription(*create.columns_list, system_context, LoadingStrictnessLevel::ATTACH);
    auto constraints = InterpreterCreateQuery::getConstraintsDescription(create.columns_list->constraints, columns, system_context);
    auto data_path = database->getTableDataPath(create);

    SCOPE_EXIT({
        if (table)
            table->is_being_restarted = false;
    });
    table->is_being_restarted = true;
    getContext()->onQueryExecutionStarted();
    table->flushAndShutdown();

    /// The definition re-attached below was read back from this server's own metadata, so it must be
    /// accepted as it is. `system_context` is shared by every branch of `execute`, hence the copy.
    auto attach_context = Context::createCopy(system_context);
    attach_context->setRecoveryFromStoredMetadata(true);

    /// For DatabaseReplicated, suppress digest checks while the table is temporarily detached.
    /// The table is removed from the in-memory tables map between detach and attach, making it
    /// inconsistent with tables_metadata_digest (which stays correct and is not modified).
    std::optional<DatabaseReplicated::RestartReplicaGuard> restart_guard;
    if (auto * replicated_db = typeid_cast<DatabaseReplicated *>(database.get()))
        restart_guard.emplace(*replicated_db);

    {
        /// If table was already dropped by anyone, an exception will be thrown
        auto table_lock = table->lockExclusively(getContext()->getCurrentQueryId(), getContext()->getSettingsRef()[Setting::lock_acquire_timeout]);
        database->detachTable(system_context, replica_table_id.table_name);
    }
    table.reset();

    /// After the table is detached, we must re-create and re-attach it.
    /// If table creation fails (e.g. due to memory allocation failure from fault injection),
    /// the table is left permanently detached from the database while still existing in ZooKeeper
    /// metadata, which causes metadata digest mismatches in DatabaseReplicated.
    /// We retry on all exceptions, not just ZooKeeper ones, because re-creating from valid metadata
    /// should always eventually succeed for transient errors.
    /// If all retries fail (or the query is cancelled), we adjust the in-memory metadata digest
    /// to reflect the table's absence, preventing false "Digest does not match" assertions.

    StoragePtr new_table;
    try
    {
        {
            QueryStatusPtr query_status = getContext()->getProcessListElementSafe();
            database->waitDetachedTableNotInUse(replica_table_id.uuid, [&]()
            {
                if (query_status)
                    query_status->throwIfKilled();
            });
        }

        size_t non_zk_retries = 0;
        constexpr size_t max_non_zk_retries = 10;
        while (true)
        {
            try
            {
                fiu_do_on(FailPoints::restart_replica_fail_after_detach,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED,
                        "Injected failure by failpoint restart_replica_fail_after_detach");
                });

                new_table = StorageFactory::instance().get(create,
                    data_path,
                    attach_context,
                    system_context->getGlobalContext(),
                    columns,
                    constraints,
                    LoadingStrictnessLevel::ATTACH);

                break;
            }
            catch (const Coordination::Exception & e)
            {
                /// Only retry on transient ZooKeeper errors (connection loss, session expired, etc.)
                if (!Coordination::isHardwareError(e.code))
                    throw;

                tryLogCurrentException(
                    getLogger("InterpreterSystemQuery"),
                    fmt::format("Failed to restart replica {}, will retry", replica_table_id.getNameForLogs()));

                /// Check if the query was cancelled (e.g. server is shutting down)
                if (auto process_list_element = getContext()->getProcessListElementSafe())
                    process_list_element->checkTimeLimit();

                sleepForSeconds(1);
            }
            catch (...)
            {
                if (++non_zk_retries > max_non_zk_retries)
                    throw;

                tryLogCurrentException(
                    getLogger("InterpreterSystemQuery"),
                    fmt::format("Failed to restart replica {} (attempt {}/{}), will retry",
                        replica_table_id.getNameForLogs(), non_zk_retries, max_non_zk_retries));

                if (auto process_list_element = getContext()->getProcessListElementSafe())
                    process_list_element->checkTimeLimit();

                sleepForSeconds(1);
            }
        }
    }
    catch (...)
    {
        /// The table is left permanently detached from the in-memory tables map.
        /// Adjust the metadata digest so it stays consistent with the tables map,
        /// preventing false "Digest does not match" LOGICAL_ERROR exceptions.
        /// The table's metadata file still exists on disk, so it will be restored
        /// on server restart or after DatabaseReplicated recovery.
        if (auto * replicated_db = typeid_cast<DatabaseReplicated *>(database.get()))
        {
            try
            {
                replicated_db->adjustDigestOnTableLostFromRestart(replica_table_id.table_name);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to adjust digest after failed SYSTEM RESTART REPLICA for table " + replica_table_id.table_name + "; digest mismatch will persist until server restart or DatabaseReplicated recovery");
            }
        }
        throw;
    }

    database->attachTable(system_context, replica_table_id.table_name, new_table, data_path);
    restart_guard.reset();
    if (new_table->getStorageID().uuid != replica_table_id.uuid)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Tables UUID does not match after RESTART REPLICA (old: {}, new: {})", replica_table_id.uuid, new_table->getStorageID().uuid);

    new_table->startup();
    LOG_TRACE(log, "Restarted replica {}", new_table->getStorageID().getNameForLogs());
    return new_table;
}

void InterpreterSystemQuery::restartReplica(const StorageID & replica, ContextMutablePtr system_context)
{
    getContext()->checkAccess(AccessType::SYSTEM_RESTART_REPLICA, replica);
    doRestartReplica(replica, system_context, /*throw_on_error=*/ true);
}

void InterpreterSystemQuery::restartReplicas(ContextMutablePtr system_context)
{
    std::vector<StorageID> replica_names;
    auto & catalog = DatabaseCatalog::instance();

    auto access = getContext()->getAccess();
    bool access_is_granted_globally = access->isGranted(AccessType::SYSTEM_RESTART_REPLICA);
    bool show_tables_is_granted_globally = access->isGranted(AccessType::SHOW_TABLES);

    for (auto & elem : catalog.getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if (elem.second->isExternal())
            continue;

        if (!access_is_granted_globally && !show_tables_is_granted_globally && !access->isGranted(AccessType::SHOW_TABLES, elem.first))
        {
            LOG_INFO(log, "Access {} denied, skipping {}", "SHOW TABLES", elem.first);
            continue;
        }

        for (auto it = elem.second->getTablesIterator(getContext()); it->isValid(); it->next())
        {
            if (castStorage<StorageReplicatedMergeTree>(it->table(), DeferredTable::Skip))
            {
                if (!access_is_granted_globally && !access->isGranted(AccessType::SYSTEM_RESTART_REPLICA, elem.first, it->name()))
                {
                    LOG_INFO(log, "Access {} denied, skipping {}.{}", "SYSTEM RESTART REPLICA", elem.first, it->name());
                    continue;
                }
                replica_names.emplace_back(it->databaseName(), it->name());
            }
        }
    }

    if (replica_names.empty())
        return;

    size_t threads = std::min(static_cast<size_t>(getNumberOfCPUCoresToUse()), replica_names.size());
    LOG_DEBUG(log, "Will restart {} replicas using {} threads", replica_names.size(), threads);
    ThreadPool pool(CurrentMetrics::RestartReplicaThreads, CurrentMetrics::RestartReplicaThreadsActive, CurrentMetrics::RestartReplicaThreadsScheduled, threads);

    for (auto & replica : replica_names)
    {
        pool.scheduleOrThrowOnError([&]() { doRestartReplica(replica, system_context, /*throw_on_error=*/ false); });
    }
    pool.wait();
}

void InterpreterSystemQuery::dropReplica(ASTSystemQuery & query)
{
    auto component_guard = Coordination::setCurrentComponent("InterpreterSystemQuery::dropReplica");
    if (query.replica.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Replica name is empty");
    if (query.replica.contains('/'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid replica name, '/' is not allowed: {}", query.replica);

    if (!table_id.empty())
    {
        getContext()->checkAccess(AccessType::SYSTEM_DROP_REPLICA, table_id);
        StoragePtr table = DatabaseCatalog::instance().getTable(table_id, getContext());

        if (!dropStorageReplica(query.replica, table))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, table_is_not_replicated.data(), table_id.getNameForLogs());
    }
    else if (query.database)
    {
        getContext()->checkAccess(AccessType::SYSTEM_DROP_REPLICA, query.getDatabase());
        DatabasePtr database = DatabaseCatalog::instance().getDatabase(query.getDatabase());
        dropStorageReplicasFromDatabase(query.replica, database);
        LOG_TRACE(log, "Dropped replica {} from database {}", query.replica, backQuoteIfNeed(database->getDatabaseName()));
    }
    else if (query.is_drop_whole_replica)
    {
        auto databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false});
        Strings target_databases;
        for (const auto & elem : databases)
            target_databases.emplace_back(elem.first);
        checkAccessForDropWholeReplica(getContext(), target_databases, "SYSTEM DROP REPLICA");

        /// If we are here, then the user has the necessary access to drop the replica, continue with the operation.
        for (auto & elem : databases)
        {
            DatabasePtr & database = elem.second;
            dropStorageReplicasFromDatabase(query.replica, database);
            LOG_TRACE(log, "Dropped replica {} from database {}", query.replica, backQuoteIfNeed(database->getDatabaseName()));
        }
    }
    else if (query.replica_zk_path.empty())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "ZooKeeper path is empty");
    }
    else
    {
        getContext()->checkAccess(AccessType::SYSTEM_DROP_REPLICA);
        String remote_replica_path = zkutil::joinZooKeeperPath(query.replica_zk_path, "replicas", query.replica);

        /// query.replica_zk_path keeps the legacy one-slash normalization so the drop below targets the
        /// same live znode that tables store (a full collapse here would regress dropping a remote replica
        /// of a table created with a trailing slash). For the self-protection comparison, collapse both
        /// sides so a self-drop spelled with extra trailing slashes still matches the local table.
        const String canonical_remote_replica_path = zkutil::joinZooKeeperPath(
            zkutil::extractZooKeeperPathAndCollapseTrailingSlashes(query.replica_zk_path, /*check_starts_with_slash*/ false),
            "replicas",
            query.replica);

        /// This check is actually redundant, but it may prevent from some user mistakes
        for (auto & elem : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
        {
            DatabasePtr & database = elem.second;
            for (auto iterator = database->getTablesIterator(getContext()); iterator->isValid(); iterator->next())
            {
                /// The loaded storage if there is one, otherwise the lazy stand-in.
                const StoragePtr table = resolveStorageProxy(iterator->table());
                const auto * lazy_stand_in = dynamic_cast<const StorageProxy *>(table.get());
                String local_zookeeper_path;
                String local_replica_name;
                String local_zookeeper_name;
                if (lazy_stand_in && lazy_stand_in->isLazyStandIn())
                {
                    /// A lazily loaded table that nothing has accessed yet holds no session in ZooKeeper, so the
                    /// `is_active` check below would not catch it either. Skipping it is the destructive outcome,
                    /// and loading every such table defeats `lazy_load_tables`, so resolve its path from the stored
                    /// `CREATE TABLE` query the way loading the table would.
                    ASTPtr create_ast = database->tryGetCreateTableQuery(iterator->name(), getContext());
                    if (!create_ast)
                        continue; /// Dropped meanwhile.
                    create_ast = create_ast->clone();
                    auto & create_query = create_ast->as<ASTCreateQuery &>();
                    create_query.attach = true;
                    auto znode_info = extractZnodeInfoFromReplicatedTableDef(
                        create_query, table->getStorageID(), LoadingStrictnessLevel::ATTACH, getContext());
                    if (!znode_info)
                        continue;
                    local_zookeeper_path = znode_info->path;
                    local_replica_name = znode_info->replica_name;
                    local_zookeeper_name = znode_info->zookeeper_name;
                }
                else if (auto * storage_replicated = castStorage<StorageReplicatedMergeTree>(table, DeferredTable::Skip).get())
                {
                    local_zookeeper_path = storage_replicated->getZooKeeperPath();
                    local_replica_name = storage_replicated->getReplicaName();
                    local_zookeeper_name = storage_replicated->getZooKeeperName();
                }
                else
                {
                    continue;
                }

                /// getReplicaPath() is built from getZooKeeperPath(), which strips only a single trailing
                /// slash, so a table created from "/a///" metadata keeps "/a//replicas/..." and would slip
                /// past this guard against a query path canonicalized to "/a/replicas/...".
                const String local_replica_path = zkutil::joinZooKeeperPath(
                    zkutil::extractZooKeeperPathAndCollapseTrailingSlashes(local_zookeeper_path, /*check_starts_with_slash*/ false),
                    "replicas",
                    local_replica_name);
                /// Match the keeper too: a table on a different keeper with the same path string is a
                /// different znode, so it must not block a drop targeting query.zk_name.
                if (local_replica_path == canonical_remote_replica_path && local_zookeeper_name == query.zk_name)
                    throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED,
                                    "There is a local table {}, which has the same table path in ZooKeeper. "
                                    "Please check the path in query. "
                                    "If you want to drop replica "
                                    "of this table, use `DROP TABLE` "
                                    "or `SYSTEM DROP REPLICA 'name' FROM TABLE db.table`",
                                    table->getStorageID().getNameForLogs());
            }
        }

        auto zookeeper = getContext()->getDefaultOrAuxiliaryZooKeeper(query.zk_name);

        bool looks_like_table_path = zookeeper->exists(query.replica_zk_path + "/replicas") ||
                                     zookeeper->exists(query.replica_zk_path + "/dropped");
        if (!looks_like_table_path)
            throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Specified path {} does not look like a table path",
                            query.replica_zk_path);

        if (zookeeper->exists(remote_replica_path + "/is_active"))
            throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "Can't remove replica: {}, because it's active", query.replica);

        TableZnodeInfo info;
        info.path = query.replica_zk_path;
        info.replica_name = query.replica;
        StorageReplicatedMergeTree::dropReplica(zookeeper, info, log);
        LOG_INFO(log, "Dropped replica {}", remote_replica_path);
    }
}

bool InterpreterSystemQuery::dropStorageReplica(const String & query_replica, const StoragePtr & storage)
{
    /// Dropping a replica from Keeper is what the command asks for, so loading the table is warranted.
    auto * storage_replicated = castStorage<StorageReplicatedMergeTree>(storage, DeferredTable::Load).get();
    if (!storage_replicated)
        return false;

    const auto & replica_name = storage_replicated->getReplicaName();

    /// Do not allow to drop local replicas and active remote replicas
    if (query_replica == replica_name)
        throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED,
                        "We can't drop local replica, please use `DROP TABLE` if you want "
                        "to clean the data and drop this replica");

    storage_replicated->dropReplica(query_replica, log);
    LOG_TRACE(log, "Dropped replica {} of {}", query_replica, storage->getStorageID().getNameForLogs());

    return true;
}

void InterpreterSystemQuery::dropStorageReplicasFromDatabase(const String & query_replica, DatabasePtr database)
{
    for (auto iterator = database->getTablesIterator(getContext()); iterator->isValid(); iterator->next())
        dropStorageReplica(query_replica, iterator->table());

    LOG_TRACE(log, "Dropped storage replica from {} of database {}", query_replica, backQuoteIfNeed(database->getDatabaseName()));
}

DatabasePtr InterpreterSystemQuery::restoreDatabaseFromKeeperPath(
    const String & zookeeper_name, const String & zookeeper_path, const String & full_replica_name, const String & restoring_database_name)
{
    auto component_guard = Coordination::setCurrentComponent("InterpreterSystemQuery::restoreDatabaseFromKeeperPath");
    auto zookeeper = getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);

    String metadata_path = zookeeper_path + "/metadata";
    if (!zookeeper->exists(metadata_path))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Database metadata keeper path does not exists: '{}'", metadata_path);

    if (zookeeper->getChildren(metadata_path).empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Database replicas keeper path is empty: '{}", metadata_path);

    String replica_path = zookeeper_path + "/replicas/" + full_replica_name;
    if (!zookeeper->exists(replica_path))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Database replica keeper path does not exists: '{}", replica_path);

    Strings escaped_table_names;
    escaped_table_names = zookeeper->getChildren(zookeeper_path + "/metadata");

    std::vector<String> paths_to_fetch;
    paths_to_fetch.reserve(escaped_table_names.size());

    for (const auto & table : escaped_table_names)
        paths_to_fetch.push_back(zookeeper_path + "/metadata/" + table);

    auto table_metadata = zookeeper->tryGet(paths_to_fetch);
    std::map<String, String> table_name_to_metadata;
    for (size_t i = 0; i < escaped_table_names.size(); ++i)
    {
        auto & res = table_metadata[i];
        if (res.error != Coordination::Error::ZOK)
            throw zkutil::KeeperException::fromPath(res.error, zkutil::joinZooKeeperPath(zookeeper_path, "metadata"));

        table_name_to_metadata.emplace(unescapeForFileName(escaped_table_names[i]), std::move(res.data));
    }
    String create_query = fmt::format("CREATE DATABASE `{}` ENGINE=Atomic", restoring_database_name);

    auto create_ctx = Context::createCopy(Context::getGlobalContextInstance());
    create_ctx->makeQueryContext();
    create_ctx->setCurrentQueryId({});
    executeQuery(create_query, create_ctx, QueryFlags{.internal = true});

    TablesDependencyGraph tables_dependencies("Memory (" + restoring_database_name + ")");
    LOG_TEST(log, "table_name_to_metadata size={}", table_name_to_metadata.size());

    for (const auto & [table_name, create_table_query] : table_name_to_metadata)
    {
        /// Note that table_name could contain a dot inside (e.g. .inner.1234-1234-1234-1234)
        /// And QualifiedTableName::parseFromString doesn't handle this.
        auto qualified_name = QualifiedTableName{.database = restoring_database_name, .table = table_name};
        auto query_ast = DatabaseReplicated::parseQueryFromMetadataInZooKeeper(
            getContext(),
            /*database_name_=*/restoring_database_name,
            /*zookeeper_path_=*/zookeeper_path,
            /*node_name=*/table_name,
            /*query=*/create_table_query);
        LOG_TEST(
            log, "table_name {}, create_table_query: {}, query_ast: {}", table_name, create_table_query, query_ast->formatForLogging());

        const ASTCreateQuery * create_query_ast = query_ast->as<ASTCreateQuery>();
        chassert(create_query_ast);

        if (create_query_ast->is_materialized_view)
        {
            LOG_TRACE(log, "Table {} is a materialized view, skip restoring", table_name);
            continue;
        }

        if (!create_query_ast->storage)
        {
            LOG_TRACE(log, "No storage defined in table create statement: {}, '{}', skip restoring", table_name, create_table_query);
            continue;
        }
        if (!create_query_ast->storage->engine)
        {
            LOG_TRACE(log, "No engine defined in create statement: {}, '{}', skip restoring", table_name, create_table_query);
            continue;
        }

        const String & engine_name = create_query_ast->storage->engine->name;
        if (!engine_name.starts_with("Replicated") || !engine_name.ends_with("MergeTree"))
        {
            LOG_TRACE(log, "Engine of the table '{}' is not ReplicatedMergeTree: '{}', skip restoring", table_name, engine_name);
            continue;
        }

        tables_dependencies.addDependencies(
            qualified_name,
            getDependenciesFromCreateQuery(getContext()->getGlobalContext(), qualified_name, query_ast, getContext()->getCurrentDatabase())
                .dependencies);
    }

    auto make_create_context = [this, &restoring_database_name]()
    {
        auto query_context = Context::createCopy(getContext());
        query_context->makeQueryContext();
        query_context->setDDLOrOnClusterInternal(true);
        query_context->setCurrentDatabase(restoring_database_name);
        query_context->setCurrentQueryId("");

        /// The CREATE queries below come from metadata a Replicated database stored in Keeper, so they
        /// must be accepted as they are: they re-derive tables that exist elsewhere.
        query_context->setRecoveryFromStoredMetadata(true);

        /// We will execute some CREATE queries for recovery (not ATTACH queries),
        /// so we need to allow experimental features that can be used in a CREATE query
        enableAllExperimentalSettings(query_context);

        /// We apply the flatten_nested setting after writing the CREATE query to the DDL log,
        /// but before writing metadata to ZooKeeper. So we have to apply the setting on secondary replicas, but not in recovery mode.
        /// Set it to false, so it will do nothing on recovery. The metadata in ZooKeeper should be used as is.
        /// Same for data_type_default_nullable.
        query_context->setSetting("flatten_nested", false);
        query_context->setSetting("data_type_default_nullable", false);

        return query_context;
    };

    auto tables_to_create_by_level = tables_dependencies.getTablesSplitByDependencyLevel();
    for (const auto & tables_to_create : tables_to_create_by_level)
    {
        for (const auto & storage_id : tables_to_create)
        {
            auto table_name = storage_id.getTableName();

            auto metadata_it = table_name_to_metadata.find(table_name);
            if (metadata_it == table_name_to_metadata.end())
            {
                /// getTablesSortedByDependency() may return some not existing tables or tables from other databases
                LOG_WARNING(
                    log,
                    "Got table name {} when resolving table dependencies, "
                    "but database {} does not have metadata for that table. Ignoring it",
                    storage_id.getNameForLogs(),
                    restoring_database_name);
                continue;
            }
            const auto & create_query_string = metadata_it->second;
            auto query_ast = DatabaseReplicated::parseQueryFromMetadataInZooKeeper(
                getContext(),
                /*database_name_=*/restoring_database_name,
                /*zookeeper_path_=*/zookeeper_path,
                /*node_name=*/table_name,
                /*query=*/create_query_string);
            auto create_query_context = make_create_context();

            {
                SelectIntersectExceptQueryVisitor::Data data{create_query_context->getSettingsRef()[Setting::intersect_default_mode], create_query_context->getSettingsRef()[Setting::except_default_mode]};
                SelectIntersectExceptQueryVisitor{data}.visit(query_ast);
            }
            {
                NormalizeSelectWithUnionQueryVisitor::Data data{create_query_context->getSettingsRef()[Setting::union_default_mode]};
                NormalizeSelectWithUnionQueryVisitor{data}.visit(query_ast);
            }

            LOG_INFO(log, "Restoring {}", query_ast->formatForLogging());
            InterpreterCreateQuery(query_ast, create_query_context).execute();
        }
    }
    LOG_INFO(log, "All tables are restored successfully");

    auto database = DatabaseCatalog::instance().getDatabase(restoring_database_name);
    chassert(database);
    return database;
}

std::optional<String> InterpreterSystemQuery::getDetachedDatabaseFromKeeperPath(const ASTSystemQuery & query_)
{
    auto metadata_dir_path = DatabaseCatalog::getMetadataDirPath();
    auto default_db_disk = getContext()->getDatabaseDisk();
    for (const auto it = default_db_disk->iterateDirectory(pathToGenericString(metadata_dir_path)); it->isValid(); it->next())
    {
        auto sub_path = fs::path(it->path());
        if (!default_db_disk->existsFile(pathToGenericString(sub_path)))
            continue;

        String db_name = sub_path.filename().string();
        if (sub_path.extension() == ".sql")
            db_name = pathToGenericString(sub_path.stem());

        auto buf = default_db_disk->readFile(pathToGenericString(sub_path), getContext()->getReadSettings());
        std::string query;
        readStringUntilEOF(query, *buf);
        ParserCreateQuery parser;
        auto ast = parseQuery(
            parser,
            query,
            "",
            0,
            getContext()->getSettingsRef()[Setting::max_parser_depth],
            getContext()->getSettingsRef()[Setting::max_parser_backtracks]);

        const auto * create_ast = ast->as<ASTCreateQuery>();
        auto * engine_define = create_ast->storage;
        if (!engine_define)
            continue;
        const ASTFunction * engine = engine_define->engine;
        if (!engine || engine->name != "Replicated")
            continue;

        auto & arguments = engine->arguments->children;
        if (!engine->arguments || engine->arguments->children.size() != 3)
            continue;

        String engine_zookeeper_path = safeGetLiteralValue<String>(arguments[0], "Replicated");
        String shard_name = safeGetLiteralValue<String>(arguments[1], "Replicated");
        String replica_name = safeGetLiteralValue<String>(arguments[2], "Replicated");

        Macros::MacroExpansionInfo info;
        info.expand_for_database = true;
        info.table_id.database_name = unescapeForFileName(db_name);
        info.table_id.uuid = create_ast->uuid;
        engine_zookeeper_path = getContext()->getMacros()->expand(engine_zookeeper_path, info);

        info.level = 0;
        info.table_id.uuid = UUIDHelpers::Nil;
        shard_name = getContext()->getMacros()->expand(shard_name, info);

        info.level = 0;
        replica_name = getContext()->getMacros()->expand(replica_name, info);

        if (engine_zookeeper_path.empty())
            continue;

        /// The raw engine argument may carry an auxiliary keeper prefix ("aux:/path"), so extract the
        /// keeper name and fully collapse the path, then match on BOTH. Comparing the raw argument against
        /// the query path would both false-match a default-keeper database at the same path (blocking a
        /// valid auxiliary-keeper drop) and never match a detached auxiliary-keeper database (silently
        /// failing this guard). query_.replica_zk_path keeps the legacy one-slash normalization for the
        /// actual drop, so collapse it here too to compare canonical forms.
        String engine_zookeeper_name = zkutil::extractZooKeeperName(engine_zookeeper_path);
        engine_zookeeper_path = zkutil::extractZooKeeperPathAndCollapseTrailingSlashes(engine_zookeeper_path, /*check_starts_with_slash*/ false);
        const String canonical_query_zk_path
            = zkutil::extractZooKeeperPathAndCollapseTrailingSlashes(query_.replica_zk_path, /*check_starts_with_slash*/ false);

        if (engine_zookeeper_name != query_.zk_name || engine_zookeeper_path != canonical_query_zk_path)
            continue;

        String full_replica_name
            = query_.shard.empty() ? query_.replica : DatabaseReplicated::getFullReplicaName(query_.shard, query_.replica);
        if (DatabaseReplicated::getFullReplicaName(shard_name, replica_name) != full_replica_name)
            continue;

        return db_name;
    }
    return std::nullopt;
}

void InterpreterSystemQuery::dropDatabaseReplica(ASTSystemQuery & query)
{
    if (query.replica.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Replica name is empty");

    auto component_guard = Coordination::setCurrentComponent("InterpreterSystemQuery::dropDatabaseReplica");
    const String full_replica_name
        = query.shard.empty() ? query.replica : DatabaseReplicated::getFullReplicaName(query.shard, query.replica);
    if (full_replica_name.contains('/'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid replica name, '/' is not allowed: {}", full_replica_name);
    /// query.replica_zk_path keeps the legacy one-slash normalization so DatabaseReplicated::dropReplica
    /// below targets the same live znode a Replicated database stores. Collapse it here only for the
    /// self-protection comparison, so a self-drop spelled with extra trailing slashes still matches.
    const String query_replica_zk_path
        = query.replica_zk_path.empty()
        ? String{}
        : zkutil::extractZooKeeperPathAndCollapseTrailingSlashes(query.replica_zk_path, /*check_starts_with_slash*/ false);
    auto check_not_local_replica = [](const DatabaseReplicated * replicated, const String & full_replica_name_,
                                       const String & query_replica_zk_path_, const String & query_zk_name_)
    {
        /// When a ZKPATH is given, a database on a different keeper (or path) is a different znode and must
        /// not block a drop targeting query_zk_name_. Canonicalize the database path the same way we
        /// canonicalize query_replica_zk_path_: getZooKeeperPath() only strips a single trailing slash, so a
        /// database created from "/a///" metadata keeps "/a/" and would otherwise slip past this guard.
        const String replicated_zk_path
            = zkutil::extractZooKeeperPathAndCollapseTrailingSlashes(replicated->getZooKeeperPath(), /*check_starts_with_slash*/ false);
        if (!query_replica_zk_path_.empty()
            && (replicated_zk_path != query_replica_zk_path_
                || replicated->getZooKeeperName() != query_zk_name_))
            return;
        if (replicated->getFullReplicaName() != full_replica_name_)
            return;

        throw Exception(ErrorCodes::TABLE_WAS_NOT_DROPPED, "There is a local database {}, which has the same path in ZooKeeper "
                        "and the same replica name. Please check the path in query. "
                        "If you want to drop replica of this database, use `DROP DATABASE`", replicated->getDatabaseName());
    };

    if (query.database)
    {
        getContext()->checkAccess(AccessType::SYSTEM_DROP_REPLICA, query.getDatabase());
        DatabasePtr database = DatabaseCatalog::instance().getDatabase(query.getDatabase());
        if (auto * replicated = dynamic_cast<DatabaseReplicated *>(database.get()))
        {
            check_not_local_replica(replicated, full_replica_name, query_replica_zk_path, query.zk_name);
            if (query.with_tables)
                dropStorageReplicasFromDatabase(query.replica, database);
            DatabaseReplicated::dropReplica(
                replicated, replicated->getZooKeeperName(), replicated->getZooKeeperPath(), query.shard, query.replica, /*throw_if_noop*/ true);
        }
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Database {} is not Replicated, cannot drop replica", query.getDatabase());
        LOG_TRACE(log, "Dropped replica {} of Replicated database {}", query.replica, backQuoteIfNeed(database->getDatabaseName()));
    }
    else if (query.is_drop_whole_replica)
    {
        auto databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false});

        /// Only `Replicated` databases are affected by this command, so only they require the privilege:
        /// a user must not be denied because of unrelated databases the command would never touch.
        Strings target_databases;
        for (const auto & elem : databases)
            if (dynamic_cast<DatabaseReplicated *>(elem.second.get()))
                target_databases.emplace_back(elem.first);
        checkAccessForDropWholeReplica(getContext(), target_databases, "SYSTEM DROP DATABASE REPLICA");

        /// If we are here, then the user has the necessary access to drop the replica, continue with the operation.
        for (auto & elem : databases)
        {
            DatabasePtr & database = elem.second;
            auto * replicated = dynamic_cast<DatabaseReplicated *>(database.get());
            if (!replicated)
                continue;

            check_not_local_replica(replicated, full_replica_name, query_replica_zk_path, query.zk_name);
            if (query.with_tables)
                dropStorageReplicasFromDatabase(query.replica, database);
            DatabaseReplicated::dropReplica(
                replicated, replicated->getZooKeeperName(), replicated->getZooKeeperPath(), query.shard, query.replica, /*throw_if_noop*/ false);
            LOG_TRACE(log, "Dropped replica {} of Replicated database {}", query.replica, backQuoteIfNeed(database->getDatabaseName()));
        }
    }
    else if (query.replica_zk_path.empty())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "ZooKeeper path is empty");
    }
    else
    {
        getContext()->checkAccess(AccessType::SYSTEM_DROP_REPLICA);

        /// This check is actually redundant, but it may prevent from some user mistakes
        for (auto & elem : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
            if (auto * replicated = dynamic_cast<DatabaseReplicated *>(elem.second.get()))
                check_not_local_replica(replicated, full_replica_name, query_replica_zk_path, query.zk_name);

        if (query.with_tables)
        {
            auto detached_database_name = getDetachedDatabaseFromKeeperPath(query);
            if (detached_database_name)
                throw Exception(
                    ErrorCodes::TABLE_WAS_NOT_DROPPED,
                    "There is a detached database {}, which has the same path in ZooKeeper "
                    "and the same replica name. Please check the path in query. "
                    "If you want to drop replica of this database, reattach it with `ATTACH DATABASE`, then drop it with `DROP DATABASE`",
                    *detached_database_name);

            String restoring_database_name = RESTORING_DATABASE_NAME_FOR_TABLE_DROPPING_PREFIX + getRandomASCIIString(32);
            SCOPE_EXIT({
                auto drop_ctx = Context::createCopy(Context::getGlobalContextInstance());
                drop_ctx->makeQueryContext();
                drop_ctx->setCurrentQueryId(toString(UUIDHelpers::generateV4()));
                String drop_query = fmt::format("DROP DATABASE IF EXISTS `{}` SYNC", restoring_database_name);
                executeQuery(drop_query, drop_ctx);
            });
            auto database = restoreDatabaseFromKeeperPath(
                /*zookeeper_name=*/query.zk_name,
                /*zookeeper_path=*/query.replica_zk_path,
                /*full_replica_name=*/full_replica_name,
                /*restoring_database_name=*/restoring_database_name);
            if (database)
            {
                dropStorageReplicasFromDatabase(query.replica, database);
                database.reset();
            }
        }

        DatabaseReplicated::dropReplica(nullptr, query.zk_name, query.replica_zk_path, query.shard, query.replica, /*throw_if_noop*/ true);
        LOG_INFO(log, "Dropped replica {} of Replicated database with path {}", query.replica, query.full_replica_zk_path);
    }
}

bool InterpreterSystemQuery::trySyncReplica(StoragePtr table, SyncReplicaMode sync_replica_mode, const std::unordered_set<String> & src_replicas, ContextPtr context_)
 {
    auto table_id_ = table->getStorageID();

    /// If materialized view, sync its target table.
    for (int i = 0;; ++i)
    {
        if (i >= 100)
            throw Exception(ErrorCodes::TOO_DEEP_RECURSION, "Materialized view targets form a cycle or a very long chain");

        if (auto * storage_mv = dynamic_cast<StorageMaterializedView *>(table.get()))
            table = storage_mv->getTargetTable();
        else
            break;
    }

    auto log = getLogger("InterpreterSystemQuery");
    if (auto * storage_replicated = castStorage<StorageReplicatedMergeTree>(table, DeferredTable::Load).get())
    {
        LOG_TRACE(log, "Synchronizing entries in replica's queue with table's log and waiting for current last entry to be processed");
        auto sync_timeout = context_->getSettingsRef()[Setting::receive_timeout].totalMilliseconds();
        context_->onQueryExecutionStarted();
        if (!storage_replicated->waitForProcessingQueue(sync_timeout, sync_replica_mode, src_replicas))
        {
            LOG_ERROR(log, "SYNC REPLICA {}: Timed out.", table_id_.getNameForLogs());
            throw Exception(
                ErrorCodes::TIMEOUT_EXCEEDED,
                "SYNC REPLICA {}: command timed out. "
                "See the 'receive_timeout' setting",
                table_id_.getNameForLogs());
        }
        LOG_TRACE(log, "SYNC REPLICA {}: OK", table_id_.getNameForLogs());
    }
    else
        return false;

    return true;
}

void InterpreterSystemQuery::syncReplica(ASTSystemQuery & query)
{
    getContext()->checkAccess(AccessType::SYSTEM_SYNC_REPLICA, table_id);
    StoragePtr table;

    if (query.if_exists)
    {
        table = DatabaseCatalog::instance().tryGetTable(table_id, getContext());
        if (!table)
            return;
    }
    else
    {
        table = DatabaseCatalog::instance().getTable(table_id, getContext());
    }

    std::unordered_set<std::string> replicas(query.src_replicas.begin(), query.src_replicas.end());
    if (!trySyncReplica(table, query.sync_replica_mode, replicas, getContext()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, table_is_not_replicated.data(), table_id.getNameForLogs());
}

namespace
{

/// Serializes `SYSTEM STOP/START REPLICATED DDL QUERIES`, so the in-memory flag and the flags in Keeper
/// always correspond to the last completed command.
std::mutex replicated_ddl_queries_mutex;

/// Keeper name and path of the flag in Keeper, see `DatabaseReplicatedTask::getStopReplicatedDDLQueriesFlagPath`.
using StopReplicatedDDLQueriesFlag = std::pair<String, String>;

/// Flags that `SYSTEM STOP REPLICATED DDL QUERIES` has created, with the Keeper sessions that created them.
/// `START` removes all of them, even if their `Replicated` databases were detached or dropped in the meantime.
/// If the Keeper is still configured, `START` removes the flag through the current session: the expiration of the
/// creating session on the client does not prove that Keeper has already removed its ephemeral nodes (e.g. after
/// a broken connection they remain until the session timeout on the server), and the remaining flag would make
/// the DDL queries fail after the database is attached again. The session is referenced weakly only for the Keepers
/// that were removed from the configuration: their names cannot be resolved anymore, no database can be attached
/// to them, and the flag is removed with the creating session if it is still alive.
std::map<StopReplicatedDDLQueriesFlag, std::weak_ptr<zkutil::ZooKeeper>> created_stop_flags TSA_GUARDED_BY(replicated_ddl_queries_mutex);

/// Flags for all `Replicated` databases: their initial DDL entries check the flag in their replica path.
std::set<StopReplicatedDDLQueriesFlag> getStopFlagsOfReplicatedDatabases()
{
    std::set<StopReplicatedDDLQueriesFlag> flags;
    for (const auto & [_, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false, .with_remote_databases = false}))
        if (const auto * replicated = dynamic_cast<const DatabaseReplicated *>(database.get()))
            flags.emplace(replicated->getZooKeeperName(), DatabaseReplicatedTask::getStopReplicatedDDLQueriesFlagPath(*replicated));
    return flags;
}

}

void InterpreterSystemQuery::stopReplicatedDDLQueries()
{
    auto component_guard = Coordination::setCurrentComponent("InterpreterSystemQuery::stopReplicatedDDLQueries");
    getContext()->checkAccess(AccessType::SYSTEM_REPLICATION_QUEUES);

    std::lock_guard lock(replicated_ddl_queries_mutex);

    /// Reject new DDL queries first, then fence the already queued entries that have passed the in-memory check
    /// (see `DatabaseReplicatedTask::makeQueryContext`). The flag in Keeper is ephemeral, because the in-memory
    /// flag does not survive a restart of the server either.
    DatabaseCatalog::instance().stopReplicatedDDLQueries();

    for (const auto & flag : getStopFlagsOfReplicatedDatabases())
    {
        const auto & [zookeeper_name, path] = flag;
        auto zookeeper = getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);
        /// Remember the flag before creating it, so `START` removes it even if this command fails midway.
        created_stop_flags[flag] = zookeeper;
        auto code = zookeeper->tryCreate(path, "", zkutil::CreateMode::Ephemeral);
        /// `ZNONODE` means that the replica was dropped from Keeper, so its DDL entries cannot be committed anyway.
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNODEEXISTS && code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(code, path);
    }
}

void InterpreterSystemQuery::startReplicatedDDLQueries()
{
    auto component_guard = Coordination::setCurrentComponent("InterpreterSystemQuery::startReplicatedDDLQueries");
    getContext()->checkAccess(AccessType::SYSTEM_REPLICATION_QUEUES);

    std::lock_guard lock(replicated_ddl_queries_mutex);

    auto remove_flag = [](zkutil::ZooKeeper & zookeeper, const String & path)
    {
        auto code = zookeeper.tryRemove(path, -1);
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(code, path);
    };

    /// The Keepers of the attached `Replicated` databases are configured, so remove their flags with the current sessions.
    for (const auto & flag : getStopFlagsOfReplicatedDatabases())
    {
        const auto & [zookeeper_name, path] = flag;
        remove_flag(*getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name), path);
        created_stop_flags.erase(flag);
    }

    /// The flags of the detached or dropped databases.
    for (auto it = created_stop_flags.begin(); it != created_stop_flags.end();)
    {
        const auto & [zookeeper_name, path] = it->first;
        bool is_keeper_configured = zookeeper_name == zkutil::DEFAULT_ZOOKEEPER_NAME
            ? getContext()->hasZooKeeper()
            : getContext()->hasAuxiliaryZooKeeper(zookeeper_name);
        if (is_keeper_configured)
            remove_flag(*getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name), path);
        else if (auto zookeeper = it->second.lock(); zookeeper && !zookeeper->expired())
            remove_flag(*zookeeper, path);
        it = created_stop_flags.erase(it);
    }

    DatabaseCatalog::instance().startReplicatedDDLQueries();
}

void InterpreterSystemQuery::waitLoadingParts()
{
    getContext()->checkAccess(AccessType::SYSTEM_WAIT_LOADING_PARTS, table_id);
    StoragePtr table = DatabaseCatalog::instance().getTable(table_id, getContext());

    if (auto * merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load).get())
    {
        LOG_TRACE(log, "Waiting for loading of parts of table {}", table_id.getFullTableName());
        getContext()->onQueryExecutionStarted();
        merge_tree->waitForOutdatedPartsToBeLoaded();
        LOG_TRACE(log, "Finished waiting for loading of parts of table {}", table_id.getFullTableName());
    }
    else
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Command WAIT LOADING PARTS is supported only for MergeTree table, but got: {}", table->getName());
    }
}

void InterpreterSystemQuery::waitQueryRunner()
{
    getContext()->checkAccess(AccessType::SYSTEM_WAIT_QUERY_RUNNER, table_id);
    StoragePtr table = DatabaseCatalog::instance().getTable(table_id, getContext());

    if (auto * query_runner = dynamic_cast<StorageQueryRunner *>(table.get()))
    {
        getContext()->onQueryExecutionStarted();
        query_runner->waitForQueriesToFinish(getContext()->getProcessListElement());
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Command WAIT QUERY RUNNER is supported only for QueryRunner table, but got: {}", table->getName());
}

void InterpreterSystemQuery::restartDisk(const String & disk_name)
{
    auto component_guard = Coordination::setCurrentComponent("InterpreterSystemQuery::restartDisk");
    getContext()->checkAccess(AccessType::SYSTEM_RESTART_DISK);

    auto disk = getContext()->getDisk(disk_name);

    /// A loaded `MergeTree` caches its set of active parts and never re-scans it on its own, so
    /// reloading the disk alone would not surface new parts until the table is re-attached. For
    /// every already-loaded table that uses this disk and whose data is entirely on readonly disks
    /// (i.e. a readonly replica of data written elsewhere), re-scan the data directory -- the same
    /// work the background `refresh_parts_interval` task performs. `refreshDataPartsOnce` reloads
    /// the disk metadata first (for a `plain_rewritable` object-storage disk this re-reads the path
    /// map, so directories written by another writer process become visible), passing 0 to bypass
    /// the time-based refresh throttle. Tables with a writable disk own their part set and must not
    /// have it rebuilt here.
    bool disk_refreshed = false;
    for (auto & elem : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        /// skip_not_loaded: act only on already-loaded tables, do not block on async loading.
        for (auto it = elem.second->getTablesIterator(getContext(), {}, /*skip_not_loaded=*/ true); it->isValid(); it->next())
        {
            auto * merge_tree = castStorage<MergeTreeData>(it->table(), DeferredTable::Skip).get();
            if (!merge_tree)
                continue;

            auto policy = merge_tree->getStoragePolicy();
            if (!policy->tryGetDiskByName(disk_name))
                continue;

            bool all_disks_are_readonly = true;
            for (const auto & table_disk : policy->getDisks())
            {
                if (!table_disk->isReadOnly())
                {
                    all_disks_are_readonly = false;
                    break;
                }
            }
            if (!all_disks_are_readonly)
                continue;

            merge_tree->refreshDataPartsOnce(/*interval_milliseconds=*/ 0);
            disk_refreshed = true;
        }
    }

    /// No readonly table re-scanned this disk above, but the user still asked to restart it, so
    /// reload its in-memory metadata directly. Passing 0 bypasses the time-based refresh throttle.
    if (!disk_refreshed)
        disk->refresh(/*not_sooner_than_milliseconds=*/ 0);
}

namespace
{

MergeTreeData & getMergeTreeWithManualSelector(const StoragePtr & table, const StorageID & table_id, const char * action)
{
    auto resolved = resolveStorageProxyLoading(table);
    auto * merge_tree = castStorage<MergeTreeData>(resolved, DeferredTable::Load).get();
    if (!merge_tree)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Command {} is supported only for MergeTree-family tables, but got: {}",
            action, table->getName());

    const auto algorithm = (*merge_tree->getSettings())[MergeTreeSetting::merge_selector_algorithm].value;
    if (algorithm != MergeSelectorAlgorithm::MANUAL)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Command {} requires merge_selector_algorithm = 'manual' on table {}",
            action, table_id.getNameForLogs());

    return *merge_tree;
}

}

void InterpreterSystemQuery::scheduleMerge(ASTSystemQuery & query)
{
    getContext()->checkAccess(AccessType::SYSTEM_MERGES, table_id);
    StoragePtr table = DatabaseCatalog::instance().getTable(table_id, getContext());
    auto & merge_tree = getMergeTreeWithManualSelector(table, table_id, "SCHEDULE MERGE");

    if (!query.scheduled_merge_parts || query.scheduled_merge_parts->children.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SCHEDULE MERGE requires at least one part name");

    Names parts_to_merge;
    parts_to_merge.reserve(query.scheduled_merge_parts->children.size());
    for (const auto & child : query.scheduled_merge_parts->children)
        parts_to_merge.emplace_back(child->as<ASTLiteral &>().value.safeGet<String>());

    ManualMergeSelector::push(table_id, parts_to_merge);
    merge_tree.triggerBackgroundOperations();
}

void InterpreterSystemQuery::syncMerges()
{
    getContext()->checkAccess(AccessType::SYSTEM_MERGES, table_id);
    StoragePtr table = DatabaseCatalog::instance().getTable(table_id, getContext());
    auto & merge_tree = getMergeTreeWithManualSelector(table, table_id, "SYNC MERGES");

    getContext()->onQueryExecutionStarted();
    DynamicDelay poll_delay;
    poll_delay.setConfiguration(/*min_delay_=*/50, /*max_delay_=*/500, /*factor_up_=*/2.0, /*factor_lower_=*/1.0);

    /// `CancellationChecker` measures `max_execution_time` from an earlier point than `start` below, so it may cancel
    /// the query first. `throwIfKilled` then throws `TIMEOUT_EXCEEDED` too, not `QUERY_WAS_CANCELLED`.
    QueryStatusPtr query_status = getContext()->getProcessListElementSafe();

    const auto start = std::chrono::steady_clock::now();
    const auto max_execution_time_us = getContext()->getSettingsRef()[Setting::max_execution_time].totalMicroseconds();
    /// Compare the *elapsed* time against the timeout instead of building an absolute deadline:
    /// `now + max_execution_time` is not representable for the largest values `max_execution_time`
    /// accepts, and both capping the deadline at the end of the clock's range and clamping the
    /// timeout with `saturatedMilliseconds` (a one-year bound meant for a `wait_for` slice) would
    /// time the command out long before the configured limit.
    while (true)
    {
        if (max_execution_time_us != 0
            && std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count()
                >= max_execution_time_us)
            break;

        if (query_status)
            query_status->throwIfKilled();
        else if (CurrentThread::isInitialized() && CurrentThread::get().isQueryCanceled())
            throw DB::Exception(DB::ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled");

        merge_tree.triggerBackgroundOperations();

        ActiveDataPartSet active_set;
        for (const auto & part : merge_tree.getDataPartsVectorForInternalUsage())
            if (part->version->isVisibleByLatestSnapshot())
                active_set.add(part->info, part->name);

        if (ManualMergeSelector::isAllScheduledPartsCovered(table_id, active_set))
            return;

        std::this_thread::sleep_for(std::chrono::milliseconds(poll_delay.getCurrentDelay()));
        poll_delay.up();
    }

    throw DB::Exception(DB::ErrorCodes::TIMEOUT_EXCEEDED, "SYNC MERGES {}: command timed out. See the 'max_execution_time' setting", table_id.getNameForLogs());
}

void InterpreterSystemQuery::loadPrimaryKeys()
{
    loadOrUnloadPrimaryKeysImpl(true);
};

void InterpreterSystemQuery::unloadPrimaryKeys()
{
    loadOrUnloadPrimaryKeysImpl(false);
}

void InterpreterSystemQuery::loadOrUnloadPrimaryKeysImpl(bool load)
{
    if (!table_id.empty())
    {
        getContext()->checkAccess(load ? AccessType::SYSTEM_LOAD_PRIMARY_KEY : AccessType::SYSTEM_UNLOAD_PRIMARY_KEY, table_id.database_name, table_id.table_name);
        StoragePtr table = DatabaseCatalog::instance().getTable(table_id, getContext());

        if (auto * merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Load).get())
        {
            LOG_TRACE(log, "{} primary keys for table {}", load ? "Loading" : "Unloading", table_id.getFullTableName());
            getContext()->onQueryExecutionStarted();
            load ? merge_tree->loadPrimaryKeys() : merge_tree->unloadPrimaryKeys();
        }
        else
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Command {} PRIMARY KEY is supported only for MergeTree tables, but got: {}", load ? "LOAD" : "UNLOAD", table->getName());
        }
    }
    else
    {
        getContext()->checkAccess(load ? AccessType::SYSTEM_LOAD_PRIMARY_KEY : AccessType::SYSTEM_UNLOAD_PRIMARY_KEY);
        LOG_TRACE(log, "{} primary keys for all tables", load ? "Loading" : "Unloading");

        getContext()->onQueryExecutionStarted();
        for (auto & database : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
        {
            for (auto it = database.second->getTablesIterator(getContext()); it->isValid(); it->next())
            {
                if (auto * merge_tree = castStorage<MergeTreeData>(it->table(), DeferredTable::Skip).get())
                {
                    load ? merge_tree->loadPrimaryKeys() : merge_tree->unloadPrimaryKeys();
                }
            }
        }
    }
}

#if USE_XRAY
void InterpreterSystemQuery::instrumentWithXRay(bool add, ASTSystemQuery & query)
{
    /// query.handler_name -- handler to be set for the function
    /// query.function_name -- name of the function to be patched - rename in query to function name
    /// query.entry_type -- entry type: None, Entry or Exit
    /// query.arguments -- arguments for the handler. should be one of the following: string, int, float
    try
    {
        if (add)
        {
            InstrumentationManager::instance().patchFunction(getContext(), query.instrumentation_function_name, query.instrumentation_handler_name, query.instrumentation_entry_type, query.instrumentation_arguments);
        }
        else
        {
            if (!query.instrumentation_subquery.empty())
            {
                auto subquery_context = Context::createCopy(getContext());
                subquery_context->makeQueryContext();
                subquery_context->setCurrentQueryId({});
                auto [_, block_io] = executeQuery(query.instrumentation_subquery, subquery_context, QueryFlags{ .internal = true });

                if (!block_io.pipeline.initialized())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failed to execute subquery");

                PullingPipelineExecutor executor(block_io.pipeline);
                Block block;

                while (executor.pull(block))
                {
                    if (block.columns() != 1)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected only one column as result of the subquery, but {} were found", block.columns());

                    const auto & column_with_type = block.getByPosition(0);
                    const auto & column = column_with_type.column;
                    if (!isUInt(column_with_type.type))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected non-UInt column as result of the subquery: {}", column_with_type.type);

                    for (size_t i = 0; i < column->size(); ++i)
                    {
                        UInt64 id = column->getUInt(i);
                        InstrumentationManager::instance().unpatchFunction(id);
                    }
                }
            }
            else
            {
                InstrumentationManager::instance().unpatchFunction(query.instrumentation_point.value());
            }
        }
    }
    catch (const DB::Exception & e)
    {
        String id;
        if (query.instrumentation_point.has_value())
        {
            if (std::holds_alternative<Instrumentation::All>(query.instrumentation_point.value()))
                id = " and ALL ids";
            else if (std::holds_alternative<String>(query.instrumentation_point.value()))
                id = fmt::format(" and ids with function_name containing '{}'", std::get<String>(query.instrumentation_point.value()));
            else
                id = fmt::format(" and id '{}'", std::get<UInt64>(query.instrumentation_point.value()));
        }

        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Failed to instrument function '{}' with handler '{}', entry type '{}'{}: {}",
            query.instrumentation_function_name,
            query.instrumentation_handler_name,
            Instrumentation::entryTypeToString(query.instrumentation_entry_type),
            id,
            e.what());
    }
}
#endif

void InterpreterSystemQuery::syncReplicatedDatabase(ASTSystemQuery & query)
{
    const auto database_name = query.getDatabase();
    getContext()->checkAccess(AccessType::SYSTEM_SYNC_DATABASE_REPLICA, database_name);
    auto guard = DatabaseCatalog::instance().getDDLGuard(database_name, "", nullptr);
    auto database = DatabaseCatalog::instance().getDatabase(database_name);

    if (query.sync_replica_mode != SyncReplicaMode::DEFAULT && query.sync_replica_mode != SyncReplicaMode::STRICT)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SYSTEM SYNC DATABASE REPLICA supports only DEFAULT and STRICT modes");

    if (auto * ptr = typeid_cast<DatabaseReplicated *>(database.get()))
    {
        LOG_TRACE(log, "Synchronizing entries in the database replica's (name: {}) queue with the log", database_name);
        getContext()->onQueryExecutionStarted();
        if (!ptr->waitForReplicaToProcessAllEntries(getContext()->getSettingsRef()[Setting::receive_timeout].totalMilliseconds(), query.sync_replica_mode))
        {
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "SYNC DATABASE REPLICA {}: database is readonly or command timed out. " \
                    "See the 'receive_timeout' setting", database_name);
        }
        LOG_TRACE(log, "SYNC DATABASE REPLICA {}: OK", database_name);
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "SYSTEM SYNC DATABASE REPLICA query is intended to work only with Replicated engine");
}


void InterpreterSystemQuery::syncTransactionLog()
{
    getContext()->checkAccess(AccessType::SYSTEM_SYNC_TRANSACTION_LOG);
    getContext()->checkTransactionsAreAllowed(/* explicit_tcl_query */ true);
    getContext()->onQueryExecutionStarted();
    TransactionManager::instance().sync();
}


void InterpreterSystemQuery::flushDistributed(ASTSystemQuery & query)
{
    getContext()->checkAccess(AccessType::SYSTEM_FLUSH_DISTRIBUTED, table_id);

    SettingsChanges settings_changes;
    if (query.query_settings)
        settings_changes = query.query_settings->as<ASTSetQuery>()->changes;

    /// Keep the StoragePtr alive for the whole flush: the table holds no other owning
    /// reference here (DROP on an Atomic database does not take the exclusive drop_lock,
    /// and the flush does not hold an async-insert lock), so a concurrent DROP could
    /// otherwise destroy the table while flushClusterNodesAllData is still running.
    auto table = DatabaseCatalog::instance().getTable(table_id, getContext());
    if (auto * storage_distributed = dynamic_cast<StorageDistributed *>(table.get()))
    {
        getContext()->onQueryExecutionStarted();
        storage_distributed->flushClusterNodesAllData(getContext(), settings_changes);
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table {} is not distributed", table_id.getNameForLogs());
}

void InterpreterSystemQuery::flushObjectStorageQueue(ASTSystemQuery & query)
{
    auto context = getContext();
    context->checkAccess(AccessType::SYSTEM_FLUSH_OBJECT_STORAGE_QUEUE, table_id);

    if (query.queue_path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "PATH must be specified for SYSTEM FLUSH OBJECT STORAGE QUEUE");

    auto table = DatabaseCatalog::instance().getTable(table_id, context);
    auto queue = castStorage<StorageObjectStorageQueue>(table, DeferredTable::Load);
    if (!queue)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table {} is not an S3Queue or AzureQueue table", table_id.getNameForLogs());

    context->onQueryExecutionStarted();
    queue->waitForPathToBeProcessed(query.queue_path, context);
}

void InterpreterSystemQuery::resetFileLog([[maybe_unused]] ASTSystemQuery & query)
{
    getContext()->checkAccess(AccessType::SYSTEM_RESET_FILELOG, table_id);
#if USE_FILELOG
    auto file_log = castStorage<StorageFileLog>(DatabaseCatalog::instance().getTable(table_id, getContext()), DeferredTable::Load);
    if (!file_log)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table {} is not a FileLog table", table_id.getNameForLogs());
    std::optional<UInt64> offset = 0;
    if (query.filelog_file)
    {
        if (query.filelog_offset)
            offset = query.filelog_offset;
        else if (query.filelog_to_end)
            offset = std::nullopt;
    }
    file_log->resetReadPosition(query.filelog_file, offset);
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The server was compiled without FileLog support");
#endif
}

RefreshTaskList InterpreterSystemQuery::getRefreshTasks()
{
    auto ctx = getContext();
    ctx->checkAccess(AccessType::SYSTEM_VIEWS, table_id);
    auto tasks = ctx->getRefreshSet().findTasks(table_id);
    if (tasks.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Refreshable view {} doesn't exist", table_id.getNameForLogs());
    return tasks;
}

RefreshTaskList InterpreterSystemQuery::getAccessibleRefreshTasks()
{
    auto ctx = getContext();
    auto access = ctx->getAccess();
    RefreshTaskList result;
    for (const auto & task : ctx->getRefreshSet().getTasks())
    {
        auto view_id = task->getInfo().view_id;
        if (access->isGranted(AccessType::SYSTEM_VIEWS, view_id.database_name, view_id.table_name))
            result.push_back(task);
    }
    return result;
}

std::vector<StoragePtr> InterpreterSystemQuery::getAccessibleStreamingStorages()
{
    auto ctx = getContext();
    auto access = ctx->getAccess();
    std::vector<StoragePtr> result;
    for (const auto & elem : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_remote_databases = false}))
    {
        const auto & database_name = elem.first;
        for (auto iterator = elem.second->getTablesIterator(ctx); iterator->isValid(); iterator->next())
        {
            StoragePtr table = iterator->table();
            if (table && table->isStreamingStorage()
                && access->isGranted(AccessType::SYSTEM_STREAMING_ENGINES, database_name, iterator->name()))
                result.push_back(table);
        }
    }
    return result;
}

void InterpreterSystemQuery::controlBackgroundActivity(const ASTSystemQuery & query)
{
    using Type = ASTSystemQuery::Type;
    const auto type = query.type;

    auto access = getContext()->getAccess();
    const bool can_views = access->isGranted(AccessType::SYSTEM_VIEWS, table_id.database_name, table_id.table_name);
    const bool can_streaming = access->isGranted(AccessType::SYSTEM_STREAMING_ENGINES, table_id.database_name, table_id.table_name);

    auto throw_not_authorized = [&]
    {
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Not enough privileges. To execute this query, it's necessary to have the grant "
            "SYSTEM VIEWS (for refreshable materialized views) or SYSTEM STREAMING ENGINES (for "
            "streaming engines) on {}", table_id.getNameForLogs());
    };

    auto storage = DatabaseCatalog::instance().tryGetTable(table_id, getContext());
    /// Loading a lazily loaded table constructs and starts it, so it is not done for a user who does not hold
    /// the grant the table requires. A table that is not loaded yet is never a view, and its engine, known
    /// from the `CREATE` query, tells whether it is a streaming one, so this is the same decision as below.
    if (storage && !isStorageLoaded(storage))
    {
        const auto * features = StorageFactory::instance().tryGetStorageFeatures(storage->getName());
        const bool is_streaming_engine = features && features->is_streaming;
        if (!(is_streaming_engine ? can_streaming : (can_views || can_streaming)))
            throw_not_authorized();
        /// Nothing to control, and this is known without loading the table. Loading it only to reject the query
        /// would start it, which may connect to an external system or throw an exception of the engine instead.
        if (!is_streaming_engine)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Table {} has no controllable background activity", table_id.getNameForLogs());
        storage = resolveStorageProxyLoading(storage);
        chassert(storage->isStreamingStorage());
    }
    const bool is_streaming = storage && storage->isStreamingStorage();
    const auto * mv = storage ? dynamic_cast<const StorageMaterializedView *>(storage.get()) : nullptr;
    const bool is_refreshable_view = mv && mv->isRefreshable();

    const bool authorized = is_streaming ? can_streaming
        : is_refreshable_view ? can_views
        : storage ? (can_views || can_streaming)
        : (can_views && can_streaming);
    if (!authorized)
        throw_not_authorized();

    if (!storage)
        storage = DatabaseCatalog::instance().getTable(table_id, getContext()); /// throws UNKNOWN_TABLE

    if (is_streaming)
    {
        switch (type)
        {
            case Type::STOP:
                startStopAction(ActionLocks::StreamConsume, false);
                storage->cancelBackgroundActivity();
                break;
            case Type::PAUSE:
                startStopAction(ActionLocks::StreamConsume, false);
                break;
            case Type::START:
                startStopAction(ActionLocks::StreamConsume, true);
                break;
            case Type::CANCEL:
                storage->cancelBackgroundActivity();
                break;
            case Type::REFRESH:
                storage->refreshBackgroundActivity();
                break;
            default:
                break;
        }
    }
    else if (is_refreshable_view)
    {
        switch (type)
        {
            case Type::STOP:
                startStopAction(ActionLocks::ViewRefresh, false);
                break;
            case Type::START:
                startStopAction(ActionLocks::ViewRefresh, true);
                startStopAction(ActionLocks::ViewRefreshPause, true);
                break;
            case Type::PAUSE:
                startStopAction(ActionLocks::ViewRefreshPause, false);
                break;
            case Type::CANCEL:
                for (const auto & task : getRefreshTasks())
                    task->cancel();
                break;
            case Type::REFRESH:
                for (const auto & task : getRefreshTasks())
                    task->run();
                break;
            default:
                break;
        }
    }
    else
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table {} has no controllable background activity", table_id.getNameForLogs());
    }
}

void InterpreterSystemQuery::clearTimeSeriesCaches()
{
    if (table_id.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table is not specified for CLEAR TIME SERIES CACHES command");

    getContext()->checkAccess(AccessType::SYSTEM_DROP_TIME_SERIES_CACHES, table_id);

    auto table = DatabaseCatalog::instance().getTable(table_id, getContext());
    storagePtrToTimeSeries(table)->clearCaches();
}

void InterpreterSystemQuery::prewarmMarkCache()
{
    if (table_id.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table is not specified for PREWARM MARK CACHE command");

    getContext()->checkAccess(AccessType::SYSTEM_PREWARM_MARK_CACHE, table_id);

    auto table_ptr = resolveStorageProxyLoading(DatabaseCatalog::instance().getTable(table_id, getContext()));
    auto * merge_tree = castStorage<MergeTreeData>(table_ptr, DeferredTable::Load).get();
    if (!merge_tree)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Command PREWARM MARK CACHE is supported only for MergeTree table, but got: {}", table_ptr->getName());

    getContext()->onQueryExecutionStarted();
    ThreadPool pool(
        CurrentMetrics::MergeTreePartsLoaderThreads,
        CurrentMetrics::MergeTreePartsLoaderThreadsActive,
        CurrentMetrics::MergeTreePartsLoaderThreadsScheduled,
        getContext()->getSettingsRef()[Setting::max_threads]);

    MergeTreeData::CachesToPrewarm caches;
    caches.mark_cache = getContext()->getMarkCache();
    caches.index_mark_cache = getContext()->getIndexMarkCache();
    merge_tree->prewarmCaches(pool, caches);
}

void InterpreterSystemQuery::prewarmPrimaryIndexCache()
{
    if (table_id.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table is not specified for PREWARM PRIMARY INDEX CACHE command");

    getContext()->checkAccess(AccessType::SYSTEM_PREWARM_PRIMARY_INDEX_CACHE, table_id);

    auto table_ptr = resolveStorageProxyLoading(DatabaseCatalog::instance().getTable(table_id, getContext()));
    auto * merge_tree = castStorage<MergeTreeData>(table_ptr, DeferredTable::Load).get();
    if (!merge_tree)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Command PREWARM PRIMARY INDEX CACHE is supported only for MergeTree table, but got: {}", table_ptr->getName());

    auto index_cache = merge_tree->getPrimaryIndexCache();
    if (!index_cache)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Primary index cache is not configured or is not enabled for table {}", table_id.getFullTableName());

    getContext()->onQueryExecutionStarted();
    ThreadPool pool(
        CurrentMetrics::MergeTreePartsLoaderThreads,
        CurrentMetrics::MergeTreePartsLoaderThreadsActive,
        CurrentMetrics::MergeTreePartsLoaderThreadsScheduled,
        getContext()->getSettingsRef()[Setting::max_threads]);

    MergeTreeData::CachesToPrewarm caches;
    caches.primary_index_cache = index_cache;
    merge_tree->prewarmCaches(pool, caches);
}


AccessRightsElements InterpreterSystemQuery::getRequiredAccessForDDLOnCluster() const
{
    const auto & query = query_ptr->as<const ASTSystemQuery &>();
    using Type = ASTSystemQuery::Type;
    AccessRightsElements required_access;

    switch (query.type)
    {
        case Type::SHUTDOWN:
        case Type::KILL:
        case Type::SUSPEND:
        {
            required_access.emplace_back(AccessType::SYSTEM_SHUTDOWN);
            break;
        }
        /// Each cache command requires the same privilege as its non-ON CLUSTER counterpart above.
        /// CLEAR INDEX MARK CACHE and CLEAR INDEX UNCOMPRESSED CACHE have no privilege of their own
        /// and reuse the one of the cache they clear.
        case Type::CLEAR_DNS_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_DNS_CACHE);
            break;
        case Type::CLEAR_CONNECTIONS_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_CONNECTIONS_CACHE);
            break;
        case Type::CLEAR_MARK_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_MARK_CACHE);
            break;
        case Type::CLEAR_ICEBERG_METADATA_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_ICEBERG_METADATA_CACHE);
            break;
        case Type::CLEAR_PAIMON_METADATA_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_PAIMON_METADATA_CACHE);
            break;
        case Type::CLEAR_AVRO_SCHEMA_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_AVRO_SCHEMA_CACHE);
            break;
        case Type::CLEAR_PARQUET_METADATA_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_PARQUET_METADATA_CACHE);
            break;
        case Type::CLEAR_POINT_IN_POLYGON_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_POINT_IN_POLYGON_CACHE);
            break;
        case Type::CLEAR_PRIMARY_INDEX_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_PRIMARY_INDEX_CACHE);
            break;
        case Type::CLEAR_STATISTICS_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_STATISTICS_CACHE);
            break;
        case Type::CLEAR_MMAP_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_MMAP_CACHE);
            break;
        case Type::CLEAR_QUERY_CONDITION_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_QUERY_CONDITION_CACHE);
            break;
        case Type::CLEAR_AI_CALL_RESULT_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_AI_CALL_RESULT_CACHE);
            break;
        case Type::CLEAR_ENCRYPTION_HEADERS_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_ENCRYPTION_HEADERS_CACHE);
            break;
        case Type::CLEAR_QUERY_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_QUERY_CACHE);
            break;
        case Type::CLEAR_COMPILED_EXPRESSION_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_COMPILED_EXPRESSION_CACHE);
            break;
        case Type::CLEAR_COLUMNS_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_COLUMNS_CACHE);
            break;
        case Type::CLEAR_UNCOMPRESSED_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_UNCOMPRESSED_CACHE);
            break;
        case Type::CLEAR_INDEX_MARK_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_MARK_CACHE);
            break;
        case Type::CLEAR_INDEX_UNCOMPRESSED_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_UNCOMPRESSED_CACHE);
            break;
        case Type::CLEAR_VECTOR_SIMILARITY_INDEX_CACHE:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_DROP_VECTOR_SIMILARITY_INDEX_CACHE);
            else
                required_access.emplace_back(AccessType::SYSTEM_DROP_VECTOR_SIMILARITY_INDEX_CACHE, query.getDatabase(), query.getTable());
            break;
        }
        case Type::CLEAR_TEXT_INDEX_TOKENS_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_TEXT_INDEX_TOKENS_CACHE);
            break;
        case Type::CLEAR_TEXT_INDEX_HEADER_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_TEXT_INDEX_HEADER_CACHE);
            break;
        case Type::CLEAR_TEXT_INDEX_POSTINGS_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_TEXT_INDEX_POSTINGS_CACHE);
            break;
        case Type::CLEAR_TEXT_INDEX_CACHES:
            required_access.emplace_back(AccessType::SYSTEM_DROP_TEXT_INDEX_CACHES);
            break;
        case Type::CLEAR_FILESYSTEM_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_FILESYSTEM_CACHE);
            break;
        case Type::SYNC_FILESYSTEM_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_SYNC_FILESYSTEM_CACHE);
            break;
        case Type::CLEAR_PAGE_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_PAGE_CACHE);
            break;
        case Type::CLEAR_SCHEMA_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_SCHEMA_CACHE);
            break;
        case Type::CLEAR_FORMAT_SCHEMA_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_FORMAT_SCHEMA_CACHE);
            break;
        case Type::CLEAR_S3_CLIENT_CACHE:
            required_access.emplace_back(AccessType::SYSTEM_DROP_S3_CLIENT_CACHE);
            break;
        case Type::CLEAR_DISTRIBUTED_CACHE:
        {
            required_access.emplace_back(AccessType::SYSTEM_DROP_DISTRIBUTED_CACHE);
            break;
        }
        case Type::CLEAR_DISK_METADATA_CACHE:
#if CLICKHOUSE_CLOUD
            required_access.emplace_back(AccessType::SYSTEM_DROP_FILESYSTEM_CACHE);
            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Not implemented");
#endif
        case Type::RELOAD_DICTIONARY:
        case Type::RELOAD_DICTIONARIES:
        case Type::RELOAD_EMBEDDED_DICTIONARIES:
        case Type::UNLOAD_DICTIONARY:
        case Type::UNLOAD_DICTIONARIES: {
            required_access.emplace_back(AccessType::SYSTEM_RELOAD_DICTIONARY);
            break;
        }
        case Type::RELOAD_FUNCTION:
        case Type::RELOAD_FUNCTIONS:
        {
            required_access.emplace_back(AccessType::SYSTEM_RELOAD_FUNCTION);
            break;
        }
        case Type::RELOAD_CONFIG:
        {
            required_access.emplace_back(AccessType::SYSTEM_RELOAD_CONFIG);
            break;
        }
        case Type::RELOAD_USERS:
        {
            required_access.emplace_back(AccessType::SYSTEM_RELOAD_USERS);
            break;
        }
        case Type::RELOAD_ASYNCHRONOUS_METRICS:
        {
            required_access.emplace_back(AccessType::SYSTEM_RELOAD_ASYNCHRONOUS_METRICS);
            break;
        }
        case Type::RELOAD_DELTA_KERNEL_TRACING:
        {
            /// No access check required
            break;
        }
        case Type::RECONNECT_ZOOKEEPER:
        {
            required_access.emplace_back(AccessType::SYSTEM_RECONNECT_ZOOKEEPER);
            break;
        }
        case Type::STOP_MERGES:
        case Type::START_MERGES:
        case Type::SCHEDULE_MERGE:
        case Type::SYNC_MERGES:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_MERGES);
            else
                required_access.emplace_back(AccessType::SYSTEM_MERGES, query.getDatabase(), query.getTable());
            break;
        }
        case Type::STOP_TTL_MERGES:
        case Type::START_TTL_MERGES:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_TTL_MERGES);
            else
                required_access.emplace_back(AccessType::SYSTEM_TTL_MERGES, query.getDatabase(), query.getTable());
            break;
        }
        case Type::STOP_MOVES:
        case Type::START_MOVES:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_MOVES);
            else
                required_access.emplace_back(AccessType::SYSTEM_MOVES, query.getDatabase(), query.getTable());
            break;
        }
        case Type::STOP_PULLING_REPLICATION_LOG:
        case Type::START_PULLING_REPLICATION_LOG:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_PULLING_REPLICATION_LOG);
            else
                required_access.emplace_back(AccessType::SYSTEM_PULLING_REPLICATION_LOG, query.getDatabase(), query.getTable());
            break;
        }
        case Type::STOP_CLEANUP:
        case Type::START_CLEANUP:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_CLEANUP);
            else
                required_access.emplace_back(AccessType::SYSTEM_CLEANUP, query.getDatabase(), query.getTable());
            break;
        }
        case Type::STOP_FETCHES:
        case Type::START_FETCHES:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_FETCHES);
            else
                required_access.emplace_back(AccessType::SYSTEM_FETCHES, query.getDatabase(), query.getTable());
            break;
        }
        case Type::STOP_DISTRIBUTED_SENDS:
        case Type::START_DISTRIBUTED_SENDS:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_DISTRIBUTED_SENDS);
            else
                required_access.emplace_back(AccessType::SYSTEM_DISTRIBUTED_SENDS, query.getDatabase(), query.getTable());
            break;
        }
        case Type::STOP_REPLICATED_SENDS:
        case Type::START_REPLICATED_SENDS:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_REPLICATED_SENDS);
            else
                required_access.emplace_back(AccessType::SYSTEM_REPLICATED_SENDS, query.getDatabase(), query.getTable());
            break;
        }
        case Type::STOP_REPLICATION_QUEUES:
        case Type::START_REPLICATION_QUEUES:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_REPLICATION_QUEUES);
            else
                required_access.emplace_back(AccessType::SYSTEM_REPLICATION_QUEUES, query.getDatabase(), query.getTable());
            break;
        }
        case Type::STOP_REPLICATED_DDL_QUERIES:
        case Type::START_REPLICATED_DDL_QUERIES:
        {
            required_access.emplace_back(AccessType::SYSTEM_REPLICATION_QUEUES);
            break;
        }
        case Type::STOP_VIRTUAL_PARTS_UPDATE:
        case Type::START_VIRTUAL_PARTS_UPDATE:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_VIRTUAL_PARTS_UPDATE);
            else
                required_access.emplace_back(AccessType::SYSTEM_VIRTUAL_PARTS_UPDATE, query.getDatabase(), query.getTable());
            break;
        }
        case Type::STOP_REDUCE_BLOCKING_PARTS:
        case Type::START_REDUCE_BLOCKING_PARTS:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_REDUCE_BLOCKING_PARTS);
            else
                required_access.emplace_back(AccessType::SYSTEM_REDUCE_BLOCKING_PARTS, query.getDatabase(), query.getTable());
            break;
        }
        case Type::REFRESH_VIEW:
        case Type::WAIT_VIEW:
        case Type::START_VIEW:
        case Type::START_VIEWS:
        case Type::START_REPLICATED_VIEW:
        case Type::STOP_VIEW:
        case Type::STOP_VIEWS:
        case Type::STOP_REPLICATED_VIEW:
        case Type::PAUSE_VIEW:
        case Type::PAUSE_VIEWS:
        case Type::CANCEL_VIEW:
        case Type::TEST_VIEW:
        /// STOP/START/PAUSE/CANCEL/REFRESH [db.]table | ALL BACKGROUND parser rejects with SYNTAX_ERROR
        /// this is currently unreachable. It is also engine-unaware.
        case Type::STOP:
        case Type::START:
        case Type::PAUSE:
        case Type::CANCEL:
        case Type::REFRESH:
        case Type::STOP_ALL_BACKGROUND:
        case Type::START_ALL_BACKGROUND:
        case Type::PAUSE_ALL_BACKGROUND:
        case Type::CANCEL_ALL_BACKGROUND:
        case Type::REFRESH_ALL_BACKGROUND:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_VIEWS);
            else
                required_access.emplace_back(AccessType::SYSTEM_VIEWS, query.getDatabase(), query.getTable());
            break;
        }
        case Type::DROP_REPLICA:
        case Type::DROP_DATABASE_REPLICA:
        {
            /// For the whole-server form (no database and no table) this requires the global privilege.
            /// This is intentional: the initiator does not know which databases exist on the other hosts of the cluster,
            /// so it cannot narrow the check to the affected databases as `checkAccessForDropWholeReplica` does locally.
            required_access.emplace_back(AccessType::SYSTEM_DROP_REPLICA, query.getDatabase(), query.getTable());
            break;
        }
        case Type::DROP_CATALOG_REPLICA:
        {
            required_access.emplace_back(AccessType::SYSTEM_DROP_REPLICA);
            break;
        }
        case Type::RESTORE_REPLICA:
        {
            required_access.emplace_back(AccessType::SYSTEM_RESTORE_REPLICA, query.getDatabase(), query.getTable());
            break;
        }
        case Type::RESTORE_DATABASE_REPLICA:
        {
            required_access.emplace_back(AccessType::SYSTEM_RESTORE_DATABASE_REPLICA, query.getDatabase());
            break;
        }
        case Type::SYNC_REPLICA:
        {
            required_access.emplace_back(AccessType::SYSTEM_SYNC_REPLICA, query.getDatabase(), query.getTable());
            break;
        }
        case Type::REPLICA_READY:
        case Type::REPLICA_UNREADY:
        {
            required_access.emplace_back(AccessType::SYSTEM_REPLICA_READINESS);
            break;
        }
        case Type::RESTART_REPLICA:
        {
            required_access.emplace_back(AccessType::SYSTEM_RESTART_REPLICA, query.getDatabase(), query.getTable());
            break;
        }
        case Type::RESTART_REPLICAS:
        {
            required_access.emplace_back(AccessType::SYSTEM_RESTART_REPLICA);
            break;
        }
        case Type::WAIT_LOADING_PARTS:
        {
            required_access.emplace_back(AccessType::SYSTEM_WAIT_LOADING_PARTS, query.getDatabase(), query.getTable());
            break;
        }
        case Type::WAIT_QUERY_RUNNER:
        {
            required_access.emplace_back(AccessType::SYSTEM_WAIT_QUERY_RUNNER, query.getDatabase(), query.getTable());
            break;
        }
        case Type::PREWARM_MARK_CACHE:
        {
            required_access.emplace_back(AccessType::SYSTEM_PREWARM_MARK_CACHE, query.getDatabase(), query.getTable());
            break;
        }
        case Type::PREWARM_PRIMARY_INDEX_CACHE:
        {
            required_access.emplace_back(AccessType::SYSTEM_PREWARM_PRIMARY_INDEX_CACHE, query.getDatabase(), query.getTable());
            break;
        }
        case Type::CLEAR_TIME_SERIES_CACHES:
        {
            required_access.emplace_back(AccessType::SYSTEM_DROP_TIME_SERIES_CACHES, query.getDatabase(), query.getTable());
            break;
        }
        case Type::SYNC_DATABASE_REPLICA:
        {
            required_access.emplace_back(AccessType::SYSTEM_SYNC_DATABASE_REPLICA, query.getDatabase());
            break;
        }
        case Type::SYNC_TRANSACTION_LOG:
        {
            required_access.emplace_back(AccessType::SYSTEM_SYNC_TRANSACTION_LOG);
            break;
        }
        case Type::FLUSH_DISTRIBUTED:
        {
            required_access.emplace_back(AccessType::SYSTEM_FLUSH_DISTRIBUTED, query.getDatabase(), query.getTable());
            break;
        }
        case Type::FLUSH_OBJECT_STORAGE_QUEUE:
        {
            required_access.emplace_back(AccessType::SYSTEM_FLUSH_OBJECT_STORAGE_QUEUE, query.getDatabase(), query.getTable());
            break;
        }
        case Type::RESET_FILELOG:
        {
            required_access.emplace_back(AccessType::SYSTEM_RESET_FILELOG, query.getDatabase(), query.getTable());
            break;
        }
        case Type::FLUSH_LOGS:
        {
            required_access.emplace_back(AccessType::SYSTEM_FLUSH_LOGS);
            break;
        }
        case Type::FLUSH_ASYNC_INSERT_QUEUE:
        {
            required_access.emplace_back(AccessType::SYSTEM_FLUSH_ASYNC_INSERT_QUEUE);
            break;
        }
        case Type::RESTART_DISK:
        {
            required_access.emplace_back(AccessType::SYSTEM_RESTART_DISK);
            break;
        }
        case Type::WAIT_BLOBS_CLEANUP:
        {
            required_access.emplace_back(AccessType::SYSTEM_WAIT_BLOBS_CLEANUP);
            break;
        }
        case Type::UNFREEZE:
        {
            required_access.emplace_back(AccessType::SYSTEM_UNFREEZE);
            break;
        }
        case Type::SYNC_FILE_CACHE:
        {
            required_access.emplace_back(AccessType::SYSTEM_SYNC_FILE_CACHE);
            break;
        }
        case Type::STOP_LISTEN:
        case Type::START_LISTEN:
        {
            required_access.emplace_back(AccessType::SYSTEM_LISTEN);
            break;
        }
        case Type::JEMALLOC_PURGE:
        case Type::JEMALLOC_ENABLE_PROFILE:
        case Type::JEMALLOC_DISABLE_PROFILE:
        case Type::JEMALLOC_FLUSH_PROFILE:
        {
            required_access.emplace_back(AccessType::SYSTEM_JEMALLOC);
            break;
        }
        case Type::LOAD_PRIMARY_KEY:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_LOAD_PRIMARY_KEY);
            else
                required_access.emplace_back(AccessType::SYSTEM_LOAD_PRIMARY_KEY, query.getDatabase(), query.getTable());
            break;
        }
        case Type::UNLOAD_PRIMARY_KEY:
        {
            if (!query.table)
                required_access.emplace_back(AccessType::SYSTEM_UNLOAD_PRIMARY_KEY);
            else
                required_access.emplace_back(AccessType::SYSTEM_UNLOAD_PRIMARY_KEY, query.getDatabase(), query.getTable());
            break;
        }
        case Type::UNLOCK_SNAPSHOT:
        {
            required_access.emplace_back(AccessType::BACKUP);
            break;
        }
        case Type::INSTRUMENT_ADD:
        {
            required_access.emplace_back(AccessType::SYSTEM_INSTRUMENT_ADD);
            break;
        }
        case Type::INSTRUMENT_REMOVE:
        {
            required_access.emplace_back(AccessType::SYSTEM_INSTRUMENT_REMOVE);
            break;
        }
        case Type::RESET_DDL_WORKER:
        {
            required_access.emplace_back(AccessType::SYSTEM_RESET_DDL_WORKER);
            break;
        }
        case Type::ALLOCATE_MEMORY:
        case Type::FREE_MEMORY:
        {
            required_access.emplace_back(AccessType::SYSTEM_MEMORY);
            break;
        }
        case Type::STOP_THREAD_FUZZER:
        case Type::START_THREAD_FUZZER:
        {
            required_access.emplace_back(AccessType::SYSTEM_THREAD_FUZZER);
            break;
        }
        case Type::RESET_COVERAGE:
        {
            required_access.emplace_back(AccessType::SYSTEM);
            break;
        }
        /// The parser cases of the failpoint statements, of SYSTEM SET COVERAGE TEST and of the Amber
        /// statements never read an ON CLUSTER clause, so those cluster spellings do not parse and reach
        /// no host. UNKNOWN and END are not statements.
        case Type::ENABLE_FAILPOINT:
        case Type::WAIT_FAILPOINT:
        case Type::NOTIFY_FAILPOINT:
        case Type::DISABLE_FAILPOINT:
        case Type::DISABLE_ALL_FAILPOINTS:
        case Type::SET_COVERAGE_TEST:
        case Type::DROP_AMBER_NODE:
        case Type::ALLOCATE_AMBER_VOLUME:
        case Type::CREATE_AMBER_VOLUME:
        case Type::DROP_AMBER_VOLUME:
        case Type::UNKNOWN:
        case Type::END: break;
    }
    return required_access;
}

void registerInterpreterSystemQuery(InterpreterFactory & factory);
void registerInterpreterSystemQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterSystemQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterSystemQuery", create_fn);
}

}
