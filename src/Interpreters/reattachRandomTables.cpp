#include <Interpreters/reattachRandomTables.h>

#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/thread_local_rng.h>
#include <Access/Common/AccessType.h>
#include <Access/AccessRights.h>
#include <Access/ContextAccess.h>
#include <Core/Settings.h>
#include <Databases/IDatabase.h>
#include <Disks/IDisk.h>
#include <Interpreters/ActionLocksManager.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterDropQuery.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/TemporaryReplaceTableName.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <Storages/tryGetOwnerTable.h>

#include <random>
#include <unordered_set>


namespace DB
{

namespace ErrorCodes
{
    extern const int DEADLOCK_AVOIDED;
    extern const int TABLE_IS_DROPPED;
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char reattach_tables_throw_after_detach[];
    extern const char reattach_tables_pause_before_detach[];
}

namespace Setting
{
    extern const SettingsFloat reattach_tables_before_query_execution_probability;
    extern const SettingsBool implicit_transaction;
    extern const SettingsBool database_atomic_wait_for_drop_and_detach_synchronously;
    extern const SettingsSeconds max_execution_time;
    extern const SettingsSeconds max_execution_time_leaf;
    extern const SettingsSeconds max_estimated_execution_time;
}

namespace
{

/// The storage that the operations on `table` are forwarded to: the one behind a lazily loaded table,
/// the target of a materialized view or an alias. Null if there is none, or it is not loaded.
StoragePtr getForwardedStorage(const StoragePtr & table)
{
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(table.get()))
        return proxy->tryGetNested();
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(table.get()))
        return materialized_view->tryGetTargetTable();
    if (const auto * alias = dynamic_cast<const StorageAlias *>(table.get()))
        return alias->tryGetTargetTable();
    return nullptr;
}

/// The action locks (e.g. from `SYSTEM STOP MERGES`) belong to the storage object and are lost on reattach.
/// `ActionLocksManager` keeps a lock under the storage it was requested for, but the lock may block the actions
/// of another storage: `SYSTEM STOP MERGES mv` stops merges of the inner table of `mv`.
/// So collect the storages with action locks together with all storages they forward to.
/// The owner of a lock may be in another database (e.g. an `Alias` of a table of the current database),
/// so look at the tables of all local databases.
std::unordered_set<const IStorage *> getStoragesWithActionLocks(const ContextPtr & context)
{
    std::unordered_set<const IStorage *> result;
    const auto action_locks_manager = context->getActionLocksManager();

    /// Usually there are no action locks at all, then there is no need to look at all tables.
    if (!action_locks_manager->hasAny())
        return result;

    const auto databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false, .with_remote_databases = false});
    for (const auto & [_, database] : databases)
    {
        for (auto it = database->getTablesIterator(context, {}, /* skip_not_loaded= */ true); it->isValid(); it->next())
        {
            const auto & table = it->table();
            if (!table || !action_locks_manager->hasAny(table))
                continue;

            /// The set also protects from cycles of aliases.
            for (StoragePtr storage = table; storage && result.insert(storage.get()).second; storage = getForwardedStorage(storage))
            {
                /// The catalog may hold the target as a lazily loaded table.
                if (auto * proxy = dynamic_cast<StorageProxy *>(storage.get()))
                    if (auto nested = proxy->tryGetNested())
                        result.insert(nested.get());
            }
        }
    }

    return result;
}

/// Reattaching these tables would change what the queries see, which is not a bug.
bool canBeReattached(const StoragePtr & table, const std::unordered_set<const IStorage *> & storages_with_action_locks)
{
    if (storages_with_action_locks.contains(table.get()))
        return false;

    /// A table of a database with `lazy_load_tables` is a proxy, look at the storage behind it.
    /// If it is not loaded yet, it has no data in memory.
    StoragePtr storage = table;
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(table.get()); proxy && proxy->isLazyStandIn())
    {
        storage = proxy->tryGetNested();
        if (!storage)
            return true;
    }

    if (storage->isDictionary() || storage->isSystemStorage())
        return false;

    /// `SYSTEM STOP VIEW` and `SYSTEM PAUSE VIEW` do not hold an action lock, they change the state of the refresh task,
    /// and a reattached view would start refreshing again.
    if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(storage.get()); materialized_view && materialized_view->isRefreshable())
        return false;

    const String engine = storage->getName();
    /// `Buffer` keeps data in memory and flushes it on `DETACH`, which loses the data if there is no destination.
    if (engine == "Memory" || engine == "Buffer")
        return false;

    /// `Set` and `Join` with `persistent = 0` keep their data only in memory.
    if ((engine == "Set" || engine == "Join") && !storage->hasUnreplicatedTableDataOnDisk())
        return false;

    return true;
}

/// The internal queries run with full access, so require that the user could run them.
/// Short `ATTACH` checks much more than `CREATE` on the table: `TABLE ENGINE` on the engine from the metadata,
/// `NAMED COLLECTION` on the collection of the engine, the grants on the targets of a materialized view,
/// the access to the tables read by its query, and the access of a table function. Instead of mirroring all of these
/// checks, require full access: `ALL ON *.*` in the grants of the user (independently of the settings of the query,
/// e.g. `allow_introspection_functions` does not matter). Only `ACCESS MANAGEMENT` and `IMPERSONATE` are not required: `ATTACH` does not check them.
/// `SHOW NAMED COLLECTIONS SECRETS` is required: `ATTACH` checks it for an engine definition which overrides
/// the parameters of a named collection.
/// The grants for `DROP` and `CREATE` on the table are also checked with the settings of the query,
/// which applies `readonly` and `allow_ddl`.
/// A table defined with a table function is not reattached at all.
bool isGrantedToReattach(const DatabasePtr & database, const String & table_name, const ContextPtr & context, const ContextPtr & query_context)
{
    const String & database_name = database->getDatabaseName();
    const auto access = query_context->getAccess();

    const auto access_rights = access->getAccessRights();
    const AccessFlags full_access = AccessFlags::allFlags() - AccessType::ACCESS_MANAGEMENT - AccessType::IMPERSONATE;
    if (!access_rights || !access_rights->isGranted(full_access))
        return false;

    const AccessFlags flags = AccessFlags(AccessType::DROP_TABLE) | AccessType::DROP_VIEW | AccessType::CREATE_TABLE | AccessType::CREATE_VIEW;
    if (!access->isGranted(flags, database_name, table_name))
        return false;

    const auto create_query = database->tryGetCreateTableQuery(table_name, context);
    if (!create_query)
        return false;

    /// A table defined as `AS <table function>` is recreated by executing the table function on `ATTACH`
    /// (e.g. `executable` runs a script), so such tables are never reattached.
    if (create_query->as<const ASTCreateQuery &>().as_table_function)
        return false;

    return true;
}

/// Not zero: zero means an infinite wait.
const Poco::Timespan probe_timeout(0, 1000);

/// A table used by another query must not be reattached: `DETACH ... SYNC` would wait for that query to finish,
/// and in an `Atomic` database it shuts the storage down under the running query.
/// Another DDL on the table is excluded by the DDL guard held by the caller.
/// This is a best-effort check: queries do not take the DDL guard, so a query can start using the table after the probe
/// and before `DETACH`. It sees the same as with a concurrent `DETACH TABLE` by a user (an `Atomic` database lets it finish
/// on the detached storage), and the table is attached back only after it stops using the table.
/// Holding the probe lock until the `DETACH` would not help: the query would wait for it and then run on the detached storage,
/// and `DETACH` from an `Ordinary` database takes the exclusive lock itself.
bool isIdle(const StoragePtr & table, const ContextPtr & context)
{
    /// The queries using a lazily loaded table lock the storage behind it, not the stand-in.
    std::vector<StoragePtr> storages_to_probe{table};
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(table.get()); proxy && proxy->isLazyStandIn())
        if (auto nested = proxy->tryGetNested())
            storages_to_probe.push_back(std::move(nested));

    try
    {
        for (const auto & storage : storages_to_probe)
            auto lock = storage->lockExclusively(context->getCurrentQueryId(), probe_timeout);
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::DEADLOCK_AVOIDED || e.code() == ErrorCodes::TABLE_IS_DROPPED)
            return false;
        throw;
    }

    return true;
}

/// `wait_for_detached_table` is set for `ATTACH`: it waits until the old instance of the table is no longer in use.
ContextMutablePtr createInternalContext(const ContextPtr & context, const ContextPtr & query_context, bool wait_for_detached_table)
{
    /// A copy of the global context has full access, so the result does not depend on the user
    /// (it is checked in `isGrantedToReattach` that the user could run the query).
    /// But use the settings of the outer query: `ATTACH` of some engines still depends on them
    /// (e.g. `Elasticsearch` requires `enable_elasticsearch`), and the user would `ATTACH` the table with these settings.
    auto internal_context = Context::createCopy(context->getGlobalContext());
    internal_context->makeQueryContext();
    Settings settings = query_context->getSettingsCopy();
    settings[Setting::reattach_tables_before_query_execution_probability] = 0;
    settings[Setting::implicit_transaction] = false;
    /// `detachLocked` does not wait: the caller waits for the detached table itself, after releasing the DDL guard.
    /// But `ATTACH` must wait: if the wait after `DETACH` was cancelled, the old instance can still be in use,
    /// and `ATTACH` without waiting would fail with `TABLE_ALREADY_EXISTS`, leaving the table detached.
    /// The internal queries have no process list entry, so killing the outer query does not cancel this wait.
    settings[Setting::database_atomic_wait_for_drop_and_detach_synchronously] = wait_for_detached_table;
    /// The deadline of the outer query must not cancel the internal queries: otherwise, when the outer query times out
    /// while waiting for the detached table, the `ATTACH` that brings the table back would time out as well,
    /// leaving the table detached. The outer query still enforces its own deadline while waiting after `DETACH`.
    settings[Setting::max_execution_time] = 0;
    settings[Setting::max_execution_time_leaf] = 0;
    settings[Setting::max_estimated_execution_time] = 0;
    internal_context->setSettings(settings);
    internal_context->setCurrentQueryId({});
    return internal_context;
}

void attachInternal(const DatabasePtr & database, const String & table_name, const ContextPtr & context, const ContextPtr & query_context)
{
    auto internal_context = createInternalContext(context, query_context, /* wait_for_detached_table= */ true);
    /// Resolve unqualified dependencies in the table's database during `ATTACH`.
    internal_context->setCurrentDatabase(database->getDatabaseName());

    /// Use a separate thread group, so that the work of the internal query is not accounted to the outer query:
    /// its memory tracker, profile events and threads stay as without reattaching.
    ThreadGroupSwitcher thread_group_switcher(ThreadGroup::createForQuery(internal_context), ThreadName::REATTACH_TABLES, /* allow_existing_group= */ true);

    /// Like `detachLocked`, not through `executeQuery`: the internal query is neither logged nor checked as a query text.
    auto attach = make_intrusive<ASTCreateQuery>();
    attach->attach = true;
    attach->setDatabase(database->getDatabaseName());
    attach->setTable(table_name);

    InterpreterCreateQuery interpreter(attach, internal_context);
    interpreter.setInternal(true);
    auto io = interpreter.execute();
    executeTrivialBlockIO(io, internal_context);
}

/// `DETACH` the table while the caller holds the DDL guard for it, so that it is the same table that was checked:
/// otherwise a concurrent `RENAME` or `EXCHANGE` could put another table under this name after the checks.
/// Returns the UUID of the detached table to wait for after releasing the guard.
UUID detachLocked(const DatabasePtr & database, const String & table_name, const ContextPtr & context, const ContextPtr & query_context)
{
    auto internal_context = createInternalContext(context, query_context, /* wait_for_detached_table= */ false);
    ThreadGroupSwitcher thread_group_switcher(ThreadGroup::createForQuery(internal_context), ThreadName::REATTACH_TABLES, /* allow_existing_group= */ true);

    const UUID uuid = database->tryGetTableUUID(table_name);

    auto drop = make_intrusive<ASTDropQuery>();
    drop->kind = ASTDropQuery::Kind::Detach;
    drop->setDatabase(database->getDatabaseName());
    drop->setTable(table_name);
    drop->sync = false;
    drop->no_ddl_lock = true;

    InterpreterDropQuery interpreter(drop, internal_context);
    interpreter.setInternal(true);
    interpreter.execute();

    return uuid;
}

void reattachTables(const DatabasePtr & database, const std::vector<String> & table_names, const ContextPtr & context, const ContextPtr & query_context)
{
    /// The checks below can read the metadata of the database from a disk with the metadata in Keeper.
    auto component_guard = Coordination::setCurrentComponent("reattachRandomTables");

    auto log = getLogger("reattachRandomTables");
    const String & database_name = database->getDatabaseName();
    const auto action_locks_manager = context->getActionLocksManager();

    for (const auto & table_name : table_names)
    {
        const String quoted_name = backQuoteIfNeed(database_name) + "." + backQuoteIfNeed(table_name);

        /// The DDL guard is held from the checks until the table is detached,
        /// so that a concurrent `RENAME` or `EXCHANGE` cannot replace the checked table.
        DDLGuardPtr ddl_guard;
        StoragePtr table;
        {
            table = database->tryGetTable(table_name, context);
            if (!table)
                continue;

            /// Another DDL on the table is running.
            ddl_guard = DatabaseCatalog::instance().tryGetDDLGuardForStorage(table, probe_timeout);
            if (!ddl_guard)
                continue;

            /// The table could be renamed or replaced before the guard was taken.
            if (database->tryGetTable(table_name, context) != table)
                continue;

            /// Collected for each table separately, right before its `DETACH`, so that it does not miss the action locks
            /// added while the previous tables were reattached. `SYSTEM STOP ...` does not take the DDL guard.
            if (!isGrantedToReattach(database, table_name, context, query_context)
                || !canBeReattached(table, getStoragesWithActionLocks(context))
                || !isIdle(table, context))
                continue;
        }

        /// The action locks added to the table after the check above, e.g. by a concurrent `SYSTEM STOP MERGES`
        /// which found the table before it was detached. They are carried over to the reattached table.
        VectorWithMemoryTracking<StorageActionBlockType> late_action_types;
        /// The same for an inner table: the locks taken through its materialized view are kept under the view.
        std::weak_ptr<IStorage> late_owner;
        VectorWithMemoryTracking<StorageActionBlockType> late_owner_action_types;

        FailPointInjection::pauseFailPoint(FailPoints::reattach_tables_pause_before_detach);

        /// A `DETACH` which failed before removing the table from the database (e.g. it was dropped concurrently)
        /// leaves the table as it was, so skip it. But the table is removed first and then we wait
        /// until it is no longer in use, and the wait can be cancelled. Then the table is detached already
        /// and must be attached back: `ATTACH` waits until the old instance is released by whoever still holds it.
        try
        {
            /// Renaming an `Ordinary` view does not rename its detached inner table, so the view is looked up before the `DETACH`.
            late_owner = tryGetOwnerStorage(database, table_name, context);
            const UUID uuid = detachLocked(database, table_name, context, query_context);
            ddl_guard.reset();

            /// The detached table cannot be found by name anymore, so only a query which already holds it can add a lock.
            late_action_types = action_locks_manager->getActionTypes(table);
            if (auto owner = late_owner.lock())
                late_owner_action_types = action_locks_manager->getActionTypes(owner);
            /// Otherwise the wait below would never finish.
            table.reset();

            /// As `DETACH ... SYNC` does. The outer query can be cancelled while waiting.
            if (uuid != UUIDHelpers::Nil)
            {
                QueryStatusPtr query_status = query_context->getProcessListElementSafe();
                database->waitDetachedTableNotInUse(uuid, [&]
                {
                    if (query_status)
                        query_status->throwIfKilled();
                });
            }

            fiu_do_on(FailPoints::reattach_tables_throw_after_detach,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after detaching table {}", quoted_name);
            });
        }
        catch (...)
        {
            /// `ATTACH` takes the DDL guard itself.
            ddl_guard.reset();
            table.reset();

            /// The metadata of a detached table stays in the database, the metadata of a dropped table does not.
            if (database->isTableExist(table_name, context) || !database->getDisk()->existsFile(database->getObjectMetadataPath(table_name)))
            {
                tryLogCurrentException(log, "Cannot detach table " + quoted_name + ", skipping it", LogsLevel::information);
                continue;
            }
            tryLogCurrentException(log, "Detaching table " + quoted_name + " failed after it was detached, attaching it back", LogsLevel::information);
        }

        /// A failed `ATTACH` after a successful `DETACH` is what we are looking for, so let it fail the query.
        try
        {
            attachInternal(database, table_name, context, query_context);
        }
        catch (Exception & e)
        {
            e.addMessage("While attaching table {} back (reattach_tables_before_query_execution_probability)", quoted_name);
            throw;
        }

        if (!late_action_types.empty())
        {
            if (auto reattached_table = database->tryGetTable(table_name, context))
            {
                for (const auto action_type : late_action_types)
                    action_locks_manager->add(reattached_table, action_type);
            }
        }

        /// A lock taken through the view applies to its current inner table, i.e. the reattached one.
        if (auto owner = late_owner.lock(); owner && !late_owner_action_types.empty()
            && DatabaseCatalog::instance().tryGetTable(owner->getStorageID(), context) == owner)
        {
            for (const auto action_type : late_owner_action_types)
                action_locks_manager->add(owner, action_type);
        }

        LOG_TEST(log, "Reattached table {}", quoted_name);
    }
}

}

void reattachRandomTablesInCurrentDatabase(const ContextPtr & context)
{
    const double probability = static_cast<double>(context->getSettingsRef()[Setting::reattach_tables_before_query_execution_probability].value);
    if (probability <= 0)
        return;

    /// A transaction keeps references to the storages it has modified until it is finished,
    /// so `DETACH ... SYNC` would wait for the `COMMIT` or `ROLLBACK` of the same session forever.
    if (context->getCurrentTransaction() || context->getSettingsRef()[Setting::implicit_transaction])
        return;

    const String database_name = context->getCurrentDatabase();
    if (database_name.empty() || DatabaseCatalog::isPredefinedDatabase(database_name))
        return;

    auto database = DatabaseCatalog::instance().tryGetDatabase(database_name);
    if (!database)
        return;

    /// Other engines either do not support a non-permanent `DETACH` (e.g. `Replicated`, `Memory`), or do not own their tables.
    const String database_engine = database->getEngineName();
    if (database_engine != "Atomic" && database_engine != "Ordinary")
        return;

    auto global_context = context->getGlobalContext();

    std::bernoulli_distribution distribution(std::min(probability, 1.0));
    std::vector<String> table_names;
    for (auto it = database->getTablesIterator(global_context, {}, /* skip_not_loaded= */ true); it->isValid(); it->next())
    {
        /// The temporary table of a running `CREATE ... AS SELECT` or `CREATE OR REPLACE`: the query renames it
        /// to the final name later and holds no lock on it in between, so it looks idle.
        if (TemporaryReplaceTableName::fromString(it->name()))
            continue;
        if (distribution(thread_local_rng))
            table_names.push_back(it->name());
    }

    if (table_names.empty())
        return;

    reattachTables(database, table_names, global_context, context);
}

}
