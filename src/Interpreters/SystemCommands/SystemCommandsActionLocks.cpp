#include <Interpreters/SystemCommands/SystemCommandsActionLocks.h>
#include <Interpreters/SystemCommands/SystemCommandHelpers.h>

#include <Access/ContextAccess.h>
#include <Databases/IDatabase.h>
#include <Interpreters/ActionLocksManager.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Common/logger_useful.h>

#include <unordered_set>


namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int LOGICAL_ERROR;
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
        else if (const auto * alias = dynamic_cast<const StorageAlias *>(table.get()); alias && !alias->isTargetInExternalDatabase())
            table = alias->tryGetTargetTable();
        else
            return;
    }
}

}

void startStopAction(SystemCommandContext & context, StorageActionBlockType action_type, bool start)
{
    auto manager = context.getContext()->getActionLocksManager();
    manager->cleanExpired();

    auto access = context.getContext()->getAccess();
    auto required_access_type = getRequiredAccessType(action_type);

    if (context.volume_ptr && action_type == ActionLocks::PartsMerge)
    {
        access->checkAccess(required_access_type);
        context.volume_ptr->setAvoidMergesUserOverride(!start);
    }
    else if (context.table_id)
    {
        access->checkAccess(required_access_type, context.table_id.database_name, context.table_id.table_name);
        auto table = DatabaseCatalog::instance().tryGetTable(context.table_id, context.getContext());
        if (table)
        {
            /// An `Alias` forwards the action lock to its target, so the action needs the privilege on every table
            /// the alias resolves through. `isTargetTableGranted` checks each table before looking it up, because
            /// looking up a table of a remote database connects to its server, and the denial names only the alias,
            /// because `system.tables` hides its target from a user without access to it.
            if (const auto * alias = table->as<StorageAlias>();
                alias && !alias->isTargetTableGranted(context.getContext(), required_access_type, {}))
                throw Exception(
                    ErrorCodes::ACCESS_DENIED,
                    "Not enough privileges. To execute this query, it's necessary to have the grant {} on every table that {} points to",
                    toString(required_access_type),
                    context.table_id.getNameForLogs());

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
                checkAccessBeforeLoadingLazyTable(table, context.table_id, context.getContext(), {required_access_type});
                loadActionLockProvider(table);
                manager->add(table, action_type);
            }
        }
    }
    else
    {
        for (const auto & elem : getDatabasesOwningLocalTables())
        {
            startStopActionInDatabase(action_type, start, elem.first, elem.second, context.getContext(), context.log);
        }
    }
}

void startStopActionInDatabase(StorageActionBlockType action_type, bool start,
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
            /// The log is sent to the client with `send_logs_level`, so it must not name a table the user cannot see.
            if (access->isGranted(AccessType::SHOW_TABLES, database_name, iterator->name()))
                LOG_INFO(log, "Access {} denied, skipping {}.{}", toString(required_access_type), database_name, iterator->name());
            continue;
        }

        /// See `startStopAction`: an `Alias` forwards the action lock to its target.
        if (const auto * alias = table->as<StorageAlias>();
            alias && !alias->isTargetTableGranted(local_context, required_access_type, {}))
        {
            LOG_INFO(log, "Access {} to the target denied, skipping {}.{}", toString(required_access_type), database_name, iterator->name());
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

Databases getDatabasesOwningLocalTables()
{
    Databases result;
    for (const auto & [name, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false, .with_remote_databases = false}))
        if (database->ownsTables())
            result.emplace(name, database);
    return result;
}

void registerSystemCommandsActionLocks(SystemCommandFactory & factory)
{
    using Type = ASTSystemQuery::Type;

    auto register_start_stop = [&](Type stop_type, Type start_type, StorageActionBlockType action_type)
    {
        const auto access_on_cluster = tableOrGlobalAccessOnCluster(getRequiredAccessType(action_type));
        for (const bool start : {false, true})
        {
            factory.registerCommand(
                start ? start_type : stop_type,
                access_on_cluster,
                [action_type, start](ASTSystemQuery &, SystemCommandContext & context)
                {
                    startStopAction(context, action_type, start);
                    return BlockIO{};
                });
        }
    };

    register_start_stop(Type::STOP_MERGES, Type::START_MERGES, ActionLocks::PartsMerge);
    register_start_stop(Type::STOP_TTL_MERGES, Type::START_TTL_MERGES, ActionLocks::PartsTTLMerge);
    register_start_stop(Type::STOP_MOVES, Type::START_MOVES, ActionLocks::PartsMove);
    register_start_stop(Type::STOP_FETCHES, Type::START_FETCHES, ActionLocks::PartsFetch);
    register_start_stop(Type::STOP_REPLICATED_SENDS, Type::START_REPLICATED_SENDS, ActionLocks::PartsSend);
    register_start_stop(Type::STOP_REPLICATION_QUEUES, Type::START_REPLICATION_QUEUES, ActionLocks::ReplicationQueue);
    register_start_stop(Type::STOP_DISTRIBUTED_SENDS, Type::START_DISTRIBUTED_SENDS, ActionLocks::DistributedSend);
    register_start_stop(Type::STOP_PULLING_REPLICATION_LOG, Type::START_PULLING_REPLICATION_LOG, ActionLocks::PullReplicationLog);
    register_start_stop(Type::STOP_CLEANUP, Type::START_CLEANUP, ActionLocks::Cleanup);
    register_start_stop(Type::STOP_VIRTUAL_PARTS_UPDATE, Type::START_VIRTUAL_PARTS_UPDATE, ActionLocks::VirtualPartsUpdate);
    register_start_stop(Type::STOP_REDUCE_BLOCKING_PARTS, Type::START_REDUCE_BLOCKING_PARTS, ActionLocks::ReduceBlockingParts);
}

}
