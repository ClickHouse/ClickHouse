#include <Databases/PostgreSQL/DatabaseMaterializedPostgreSQL.h>
#include <Storages/PostgreSQL/MaterializedPostgreSQLSettings.h>

#if USE_LIBPQXX

#include <Storages/PostgreSQL/StorageMaterializedPostgreSQL.h>
#include <Databases/PostgreSQL/fetchPostgreSQLTableStructure.h>

#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/StringUtils.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/Macros.h>
#include <Common/PoolId.h>
#include <Common/parseAddress.h>
#include <Common/quoteString.h>
#include <Common/parseRemoteDescription.h>
#include <Common/RemoteHostFilter.h>
#include <Common/AsyncLoader.h>
#include <IO/WriteHelpers.h>
#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeArray.h>
#include <Databases/DatabaseOrdinary.h>
#include <Databases/DatabaseAtomic.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StoragePostgreSQL.h>
#include <Storages/AlterCommands.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/parseQuery.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/InterpreterAlterQuery.h>
#include <Common/escapeForFileName.h>
#include <base/scope_guard.h>
#include <Disks/IDisk.h>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 postgresql_connection_attempt_timeout;
    extern const SettingsBool enable_database_materialized_postgresql;
    extern const SettingsBool fsync_metadata;
}

namespace MaterializedPostgreSQLSetting
{
    extern const MaterializedPostgreSQLSettingsString materialized_postgresql_keeper_path;
    extern const MaterializedPostgreSQLSettingsString materialized_postgresql_tables_list;
    extern const MaterializedPostgreSQLSettingsString materialized_postgresql_replication_slot;
    extern const MaterializedPostgreSQLSettingsString materialized_postgresql_unmaterialized_tables_list;
}

namespace FailPoints
{
    extern const char database_materialized_postgresql_pause_before_table_drop[];
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int QUERY_NOT_ALLOWED;
    extern const int UNKNOWN_TABLE;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int CANNOT_GET_CREATE_TABLE_QUERY;
    extern const int UNKNOWN_DATABASE_ENGINE;
    extern const int CANNOT_BACKUP_TABLE;
    extern const int FAULT_INJECTED;
    extern const int POSTGRESQL_REPLICATION_INTERNAL_ERROR;
}

namespace FailPoints
{
    extern const char materialized_postgresql_fail_nested_table_drop[];
    extern const char materialized_postgresql_fail_nested_drop_on_detach[];
    extern const char materialized_postgresql_fail_persist_reload_marker[];
    extern const char materialized_postgresql_fail_nested_drop_on_attach[];
    extern const char materialized_postgresql_fail_database_startup[];
    extern const char materialized_postgresql_pause_after_stop_replication[];
}

DatabaseMaterializedPostgreSQL::DatabaseMaterializedPostgreSQL(
        ContextPtr context_,
        const String & metadata_path_,
        UUID uuid_,
        bool is_attach_,
        const String & database_name_,
        const String & postgres_database_name,
        const postgres::ConnectionInfo & connection_info_,
        std::unique_ptr<MaterializedPostgreSQLSettings> settings_,
        ASTPtr table_overrides_)
    : DatabaseAtomic(database_name_, metadata_path_, uuid_, "DatabaseMaterializedPostgreSQL (" + database_name_ + ")", context_)
    , is_attach(is_attach_)
    , adopt_legacy_replication_identity(is_attach_)
    , remote_database_name(postgres_database_name)
    , connection_info(connection_info_)
    , settings(std::move(settings_))
    , table_overrides(std::move(table_overrides_))
    , startup_task(getContext()->getSchedulePool()->createTask(StorageID::createEmpty(), "MaterializedPostgreSQLDatabaseStartup", [this]{ tryStartSynchronization(); }))
{
    /// A partially applied `DROP DATABASE` survives a server restart as a marker file (see
    /// `persistPartialDropRecoveryMarker`). `startSynchronization` re-applies the recovery decision from it,
    /// but user-facing lookups can arrive before the startup task runs, so hide the surviving nested tables
    /// from the very beginning (see `partial_drop_recovery_in_progress`).
    /// The database disk can keep its metadata in Keeper, which requires a component for every request.
    auto component_guard = Coordination::setCurrentComponent("DatabaseMaterializedPostgreSQL::DatabaseMaterializedPostgreSQL");
    if (getDisk()->existsFile(getPartialDropRecoveryMarkerPath()))
    {
        std::lock_guard tables_lock(tables_mutex);
        partial_drop_recovery_in_progress = true;
    }
}

void DatabaseMaterializedPostgreSQL::tryStartSynchronization()
{
    if (shutdown_called)
        return;

    try
    {
        startSynchronization();
        LOG_INFO(log, "Successfully loaded tables from PostgreSQL and started replication");
    }
    catch (...)
    {
        LOG_ERROR(log, "Failed to start replication from PostgreSQL, "
                  "will retry. Error: {}", getCurrentExceptionMessage(true));

        if (!shutdown_called)
            startup_task->scheduleAfter(5000);
    }
}

std::shared_ptr<PostgreSQLReplicationHandler> DatabaseMaterializedPostgreSQL::makeReplicationHandler()
{
    auto handler = std::make_shared<PostgreSQLReplicationHandler>(
            remote_database_name,
            /* table_name */"",
            TSA_SUPPRESS_WARNING_FOR_READ(database_name),     /// FIXME
            toString(getUUID()),
            connection_info,
            getContext(),
            is_attach,
            *settings,
            /* is_materialized_postgresql_database = */ true,
            table_overrides.get());
    handler->setAdoptLegacyReplicationIdentity(adopt_legacy_replication_identity);
    return handler;
}


void DatabaseMaterializedPostgreSQL::startSynchronization()
{
    /// Runs in the background startup task. The database disk can keep its metadata in Keeper (the
    /// partial-drop recovery marker is checked and removed below), which requires a component.
    auto component_guard = Coordination::setCurrentComponent("DatabaseMaterializedPostgreSQL::startSynchronization");
    std::lock_guard lock(handler_mutex);
    if (shutdown_called)
        return;

    /// The startup task can be rescheduled after synchronization has already started - e.g. by a refused
    /// (fail-close) DROP DATABASE, which had deactivated it up front and must restore it on failure (see
    /// `beforeDropDatabase`). Replacing a live handler here would leak its running consumer, so make the
    /// task idempotent instead. Failed startups never set the flag: `tryStartSynchronization` keeps
    /// retrying them as before.
    if (synchronization_started)
    {
        /// The only thing an already started synchronization can still owe is the removal of the
        /// partial-drop recovery marker (see `removePartialDropRecoveryMarker` below). Retry just that:
        /// rebuilding the handler is neither needed nor safe here.
        if (partial_drop_recovery_marker_removal_pending)
        {
            removePartialDropRecoveryMarker();
            partial_drop_recovery_marker_removal_pending = false;
        }
        return;
    }

    /// Simulates the background startup failing before the replication handler has been built, to make the
    /// attach/restart window - in which `replication_handler` is still null while the database is already
    /// mounted and accepts DDL - deterministically testable.
    fiu_do_on(FailPoints::materialized_postgresql_fail_database_startup,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED,
            "Injected failure of the MaterializedPostgreSQL database startup");
    });

    /// A partially applied `DROP DATABASE` is recorded next to the database metadata, because the
    /// recovery this database object performs (see `recoverAfterRefusedDrop`) can be interrupted by a
    /// server restart, which reconstructs the object from that metadata and loses the in-memory decision.
    /// Re-apply it on every startup until one of them completes: for a ClickHouse-managed slot this
    /// re-arms the create-style startup that reloads the removed tables, and for a user-managed slot it
    /// fails closed again below.
    bool partial_drop_recovery_pending = false;
    {
        std::lock_guard tables_lock(tables_mutex);
        partial_drop_recovery_pending = partial_drop_recovery_in_progress;
    }
    if (getDisk()->existsFile(getPartialDropRecoveryMarkerPath()))
        applyPartialDropRecoveryMode();
    else if (partial_drop_recovery_pending)
    {
        /// `recoverAfterRefusedDrop` could not persist the marker. Do not start the create-style startup,
        /// which drops the replication slot and clears the surviving nested tables, until the marker is
        /// durable: a restart in the middle of it would otherwise take the steady-state attach path and
        /// resume from the new slot into partially loaded tables. A failure propagates, and
        /// `tryStartSynchronization` retries the startup later.
        persistPartialDropRecoveryMarker();
    }

    /// A refused DROP DATABASE removed some of the nested tables of a database with a user-managed
    /// replication slot, which cannot be repaired automatically (see `recoverAfterRefusedDrop`). Refuse to
    /// resume replication rather than replicate a silently truncated set of tables while the slot advances.
    if (manual_repair_required)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Replication of database {} cannot be resumed: a refused DROP DATABASE has removed some of its nested "
            "tables and they cannot be reloaded automatically, because the replication slot is user-managed. Drop "
            "the database and recreate it with a freshly created replication slot and the snapshot exported with it",
            backQuote(TSA_SUPPRESS_WARNING_FOR_READ(database_name)));

    replication_handler = makeReplicationHandler();

    std::set<String> tables_to_replicate;
    std::set<String> new_unmaterialized_published_tables;
    try
    {
        /// The tables that were already replicated before the restart: their nested tables exist.
        std::set<String> nested_tables_on_disk;
        if (is_attach)
            for (auto iterator = getTablesIterator(getContext(), {}, /* skip_not_loaded */ false); iterator->isValid(); iterator->next())
                nested_tables_on_disk.insert(iterator->name());

        tables_to_replicate = replication_handler->fetchRequiredTables(nested_tables_on_disk, new_unmaterialized_published_tables);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        LOG_ERROR(log, "Unable to load replicated tables list");
        throw;
    }

    if (tables_to_replicate.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Got empty list of tables to replicate");

    /// Build the wrappers into a local map and publish them in one go below, so that `tables_mutex`
    /// is only held for the assignment: `DatabaseAtomic::tryGetTable` takes the base class mutex,
    /// and nesting that inside `tables_mutex` would introduce a second lock order.
    std::map<std::string, StoragePtr> new_materialized_tables;

    /// The nested tables that survived a partially applied `DROP DATABASE` are stale: the create-style startup
    /// below truncates and reloads them (see `applyPartialDropRecoveryMode`).
    bool recovering_from_partial_drop = false;
    {
        std::lock_guard tables_lock(tables_mutex);
        recovering_from_partial_drop = partial_drop_recovery_in_progress;
    }
    /// Keep the repair pending (and the marker on disk) until every table has been reloaded: a failure propagates,
    /// and `tryStartSynchronization` retries the create-style startup.
    if (recovering_from_partial_drop)
    {
        replication_handler->requireCompleteInitialSnapshot();
        /// In coordinated mode the tables the refused drop removed may have held the last copy of the data.
        replication_handler->markMissingNestedTablesAsLost();
    }

    for (const auto & table_name : tables_to_replicate)
    {
        /// Check nested ReplacingMergeTree table.
        auto storage = DatabaseAtomic::tryGetTable(table_name, getContext());

        if (storage && !isCoordinated())
        {
            /// Nested table was already created and synchronized.
            storage = std::make_shared<StorageMaterializedPostgreSQL>(storage, getContext(), remote_database_name, table_name);

            /// A survivor of a partially applied `DROP DATABASE` must stay unavailable until it is reloaded:
            /// publishing the wrappers below ends the database-wide fail-closed window, and from then on the
            /// visibility of each table is decided by its `hasNested`. `loadFromSnapshot` publishes the table
            /// again once the snapshot is reloaded into it.
            if (recovering_from_partial_drop)
                storage->as<StorageMaterializedPostgreSQL>()->resetNested();
        }
        else
        {
            /// Nested table does not exist and will be created by replication thread.
            /// In coordinated mode an existing nested table is not necessarily complete on this replica: after a
            /// restart or a rejoin the initial snapshot may still be loading on the active worker, or this replica
            /// may not have fetched it yet. Start with a wrapper that is not available yet and let
            /// `PostgreSQLReplicationHandler::markCaughtUpNestedTablesAvailable` publish it once it has caught up.
            /// FIXME TSA
            storage = std::make_shared<StorageMaterializedPostgreSQL>(StorageID(TSA_SUPPRESS_WARNING_FOR_READ(database_name), table_name), getContext(), remote_database_name, table_name);
        }

        storage->as<StorageMaterializedPostgreSQL>()->setCoordinated(isCoordinated());

        /// Cache MaterializedPostgreSQL wrapper over nested table.
        new_materialized_tables[table_name] = storage;

        /// Let replication thread know, which tables it needs to keep in sync.
        replication_handler->addStorage(table_name, storage->as<StorageMaterializedPostgreSQL>());
    }

    LOG_TRACE(log, "Loaded {} tables. Starting synchronization", new_materialized_tables.size());

    {
        std::lock_guard tables_lock(tables_mutex);
        materialized_tables = std::move(new_materialized_tables);
        unmaterialized_published_tables = std::move(new_unmaterialized_published_tables);
        /// A consistent set of wrappers is published, so from now on visibility is decided per table.
        partial_drop_recovery_in_progress = false;
    }

    replication_handler->startup(/* delayed */false);
    {
        std::lock_guard tables_lock(tables_mutex);
        for (const auto & [_, storage] : materialized_tables)
            storage->as<StorageMaterializedPostgreSQL>()->setDatabaseReplicationReady();
    }
    synchronization_started = true;

    /// The initial synchronization has completed (or, in coordinated mode, this replica has joined the shared
    /// setup), so from now on the database is in the same state as after a server restart: its nested tables
    /// hold replicated data and the replication slot is the source of truth. A handler rebuilt later without a
    /// restart - e.g. by `recoverAfterRefusedDrop` after a refused `DROP DATABASE` that removed no nested
    /// table - must therefore resume attach-style from the slot. A create-style startup would clear the intact
    /// nested tables and, with a user-managed slot, try to load them back from the original
    /// `materialized_postgresql_snapshot`, which may already be invalid. A refused drop that did remove a nested
    /// table switches back to the create-style startup in `applyPartialDropRecoveryMode`.
    is_attach = true;

    /// Replication is running with the full set of tables again, so a partially applied `DROP DATABASE`
    /// (if there was one) is repaired and must not force a create-style startup after the next restart.
    /// A failure here must not be lost: the flag makes the startup task, which `tryStartSynchronization`
    /// reschedules on any exception, retry the removal alone through the branch at the top of this method.
    partial_drop_recovery_marker_removal_pending = true;
    removePartialDropRecoveryMarker();
    partial_drop_recovery_marker_removal_pending = false;
}


LoadTaskPtr DatabaseMaterializedPostgreSQL::startupDatabaseAsync(AsyncLoader & async_loader, LoadJobSet startup_after, LoadingStrictnessLevel mode)
{
    auto base = DatabaseAtomic::startupDatabaseAsync(async_loader, std::move(startup_after), mode);
    auto job = makeLoadJob(
        base->goals(),
        TablesLoaderBackgroundStartupPoolId,
        fmt::format("startup MaterializedPostgreSQL database {}", getDatabaseName()),
        [this] (AsyncLoader &, const LoadJobPtr &)
        {
            startup_task->activateAndSchedule();
        });
    std::scoped_lock lock(mutex);
    return startup_postgresql_database_task = makeLoadTask(async_loader, {job});
}

void DatabaseMaterializedPostgreSQL::waitDatabaseStarted() const
{
    LoadTaskPtr task;
    {
        std::scoped_lock lock(mutex);
        task = startup_postgresql_database_task;
    }
    if (task)
        waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), task);
}

void DatabaseMaterializedPostgreSQL::stopLoading()
{
    LoadTaskPtr stop_startup_postgresql_database;
    {
        std::scoped_lock lock(mutex);
        stop_startup_postgresql_database.swap(startup_postgresql_database_task);
    }
    stop_startup_postgresql_database.reset();
    DatabaseAtomic::stopLoading();
}

void DatabaseMaterializedPostgreSQL::applySettingsChanges(const SettingsChanges & settings_changes, ContextPtr query_context)
{
    std::lock_guard lock(handler_mutex);

    /// Validate the whole list before applying anything. Otherwise a rejected change (an unknown,
    /// immutable, or not-allowed setting) combined with an accepted one in the same statement could
    /// leave the database partially modified: the accepted change would already be applied to the live
    /// `replication_handler` and in-memory `settings` while the rejected change aborts the statement
    /// before the on-disk metadata is updated, so the live state would diverge from the metadata until
    /// the next restart. Checking everything first makes the `ALTER DATABASE ... MODIFY SETTING` atomic.
    for (const auto & change : settings_changes)
    {
        if (!settings->has(change.name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Database engine {} does not support setting `{}`", getEngineName(), change.name);

        if (change.name == "materialized_postgresql_tables_list" || change.name == "materialized_postgresql_unmaterialized_tables_list")
        {
            if (!query_context->isInternalQuery())
                throw Exception(ErrorCodes::QUERY_NOT_ALLOWED, "Changing setting `{}` is not allowed", change.name);
        }
        else if (change.name == "materialized_postgresql_use_extended_date_and_time_types")
        {
            throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
                            "Setting `{}` only controls the column types chosen when the nested tables are created "
                            "by type inference, and cannot be changed for an existing database: the already created "
                            "nested tables keep their fixed column types. Recreate the database to change it.", change.name);
        }
        else if (change.name == "materialized_postgresql_table_engine"
                 || change.name == "materialized_postgresql_keeper_path"
                 || change.name == "materialized_postgresql_replica_name")
        {
            throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
                            "Setting `{}` defines the engine of the nested tables and the coordination identity of this "
                            "replica, and can only be set at CREATE time: the nested tables and the coordination state in "
                            "Keeper are already built from it. Recreate the database to change it.", change.name);
        }
        else if ((change.name != "materialized_postgresql_allow_automatic_update") && (change.name != "materialized_postgresql_max_block_size"))
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown setting");
        }
    }

    /// All changes are valid; apply them.
    bool need_update_on_disk = false;
    for (const auto & change : settings_changes)
    {
        if (change.name == "materialized_postgresql_tables_list")
        {
            /// The handler keeps its own quoted copy of the list and reads the column subsets of the tables it
            /// adds from it (`getTableAllowedColumns`). Keep it in sync with the persisted list: otherwise a table
            /// detached permanently and then attached again would be loaded with the column subset of the old
            /// list, while the persisted list (and so the next startup) has all its columns, and the next startup
            /// would leave the table out of replication because its structure does not match the nested table.
            /// `handler_mutex` is held, which serializes this with every reader of the list.
            if (replication_handler)
                replication_handler->setTablesList(change.value.safeGet<String>());
            need_update_on_disk = true;
        }
        else if (change.name == "materialized_postgresql_unmaterialized_tables_list")
        {
            need_update_on_disk = true;
        }
        else if ((change.name == "materialized_postgresql_allow_automatic_update") || (change.name == "materialized_postgresql_max_block_size"))
        {
            /// The replication handler is built by the background startup task, so right after CREATE / ATTACH
            /// or a server restart it may not exist yet (and it keeps not existing while the startup task is
            /// retrying an unreachable PostgreSQL). The change is still applied to the in-memory `settings` and
            /// persisted to the on-disk metadata below, and `makeReplicationHandler` reads `*settings`, so a
            /// handler built later picks the new value up. A handler that exists but has no consumer yet (a
            /// coordinated standby, or a failed startup being retried) stores the value and passes it to the
            /// consumer it creates later.
            if (replication_handler)
                replication_handler->setSetting(change);
            need_update_on_disk = true;
        }

        settings->applyChange(change);
    }

    if (need_update_on_disk)
        DatabaseOnDisk::modifySettingsMetadata(settings_changes, query_context);
}


bool DatabaseMaterializedPostgreSQL::isCoordinated() const
{
    return !(*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_keeper_path].value.empty();
}


StoragePtr DatabaseMaterializedPostgreSQL::tryGetTable(const String & name, ContextPtr local_context) const
{
    /// In order to define which table access is needed - to MaterializedPostgreSQL table (only in case of SELECT queries) or
    /// to its nested ReplacingMergeTree table (in all other cases), the context of a query is modified.
    ///
    /// Note: In select query we call MaterializedPostgreSQL table and it calls tryGetTable from its nested.
    /// So the only point, where synchronization is needed - access to MaterializedPostgreSQL table wrapper over nested table.
    /// The emptiness check belongs inside the critical section as well: reading it without the lock
    /// races with `stopReplication`, which clears the map.
    if (!local_context->isInternalQuery())
    {
        bool wrap_nested = false;
        {
            std::lock_guard lock(tables_mutex);
            if (!materialized_tables.empty())
            {
                auto table = materialized_tables.find(name);

                /// Return wrapper over ReplacingMergeTree table. If table synchronization just started, table will not
                /// be accessible immediately. Table is considered to exist once its nested table holds the initial
                /// snapshot (in coordinated mode: once the snapshot is complete and this replica has caught up with it).
                if (table != materialized_tables.end() && table->second->as <StorageMaterializedPostgreSQL>()->hasNested())
                    return table->second;

                return StoragePtr{};
            }

            /// The map is empty in two different states. After `stopReplication` (server shutdown or
            /// `DROP DATABASE`) all access goes to the nested tables. But it is also empty right after
            /// `CREATE` / `ATTACH DATABASE` and after a server restart, until `startSynchronization`
            /// has fetched the tables list from PostgreSQL and published the wrappers - including the
            /// whole time that first connection attempt is failing and retrying. In that startup
            /// window a user-facing read must not fall back to the nested table - that would bypass
            /// the forced `FINAL` and the `_sign = 1` filter and expose stale and deleted row
            /// versions - so wrap the nested table on the fly instead.
            /// In coordinated mode the local nested table may not hold the complete initial snapshot yet,
            /// and only `PostgreSQLReplicationHandler::markCaughtUpNestedTablesAvailable` can tell, so the
            /// table stays invisible until `startSynchronization` has published the wrappers and that check
            /// has marked it available.
            /// The same applies while the database recovers from a partially applied `DROP DATABASE`: the
            /// surviving nested tables are stale (a create-style startup will clear and reload them), and with
            /// a user-managed replication slot they stay stale until the operator repairs the database.
            if (!replication_stopped && (isCoordinated() || partial_drop_recovery_in_progress))
                return StoragePtr{};

            /// After `stopReplication` a table that did not hold a consistent snapshot stays hidden.
            if (isHiddenAfterStopReplication(name))
                return StoragePtr{};

            wrap_nested = !replication_stopped;
        }

        if (wrap_nested)
        {
            /// `tables_mutex` is released: the base class lookup takes its own mutex, and taking it
            /// while holding `tables_mutex` would introduce a second lock order. If
            /// `startSynchronization` publishes the wrappers concurrently, the wrapper built here is
            /// equivalent to the published one.
            auto nested = DatabaseAtomic::tryGetTable(name, local_context);
            if (!nested)
                return StoragePtr{};

            auto wrapper = std::make_shared<StorageMaterializedPostgreSQL>(nested, getContext(), remote_database_name, name);
            /// Carry the coordinated flag exactly like the published wrappers do, so the storage-level
            /// DDL guards (`checkTableCanBeDetached`, `checkTableCanBeDropped`) refuse a name-based
            /// DETACH / DROP / TRUNCATE of an individual table before `InterpreterDropQuery` calls
            /// `flushAndShutdown` even in this window. Otherwise a DETACH right after a restart would
            /// shut the local nested replicated table down before the database-level method rejects
            /// the statement, and the promised no-op rejection would be lost.
            wrapper->setCoordinated(isCoordinated());
            /// ... and the replication-readiness state too, for the same reason: this wrapper can be the
            /// object a `DETACH TABLE ... PERMANENTLY` is checked against.
            if (isReplicationReady())
                wrapper->setDatabaseReplicationReady();
            return wrapper;
        }
    }

    /// `tables_mutex` is released before the call: the base class takes its own mutex, and taking it
    /// while holding `tables_mutex` would introduce a second lock order.
    return DatabaseAtomic::tryGetTable(name, local_context);
}


/// `except` is not empty in case it is detach and it will contain only one table name - name of detached table.
/// In case we have a user defined setting `materialized_postgresql_tables_list`, then list of tables is always taken there.
/// Otherwise we traverse materialized storages to find out the list.
namespace
{

[[noreturn]] void throwCannotDetachLastTable(const String & table_name)
{
    /// The empty tables list that the detach would persist does not mean "replicate no tables" - an empty
    /// `materialized_postgresql_tables_list` makes the table set be re-derived from the current PostgreSQL schema
    /// on the next startup (or whenever the publication has to be recreated), so the detach would not stick:
    /// every current source table would be re-imported, or the startup would fail if the source schema is empty.
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Cannot detach table `{}`: it is the last replicated table, and an empty "
        "materialized_postgresql_tables_list means the whole PostgreSQL database is replicated, "
        "so the detach would not survive a restart. Drop the database instead", table_name);
}

}


void DatabaseMaterializedPostgreSQL::checkTableCanBeDetachedPermanently(const String & table_name) const
{
    /// `getFormattedTablesList` below reads the persisted `materialized_postgresql_tables_list`, which a concurrent
    /// `ATTACH TABLE` or `DETACH TABLE ... PERMANENTLY` of another table rewrites (through its internal `ALTER`)
    /// while holding `table_membership_mutex` but not `tables_mutex`. Without the membership lock the precheck
    /// could parse a string that is being reassigned, and it could also miss a wrapper the attach publishes
    /// right after. `detachTablePermanently` takes the same lock later in the same statement, so this only moves
    /// the wait earlier.
    std::lock_guard membership_lock(table_membership_mutex);
    std::lock_guard tables_lock(tables_mutex);
    if (!materialized_tables.contains(table_name))
        return;

    std::erase_if(pending_permanent_detaches, [](const auto & entry) { return entry.second.expired(); });

    bool has_remaining_table = false;
    for (const auto & [name, _] : materialized_tables)
    {
        if (name != table_name && !pending_permanent_detaches.contains(name))
        {
            has_remaining_table = true;
            break;
        }
    }

    if (!has_remaining_table)
    {
        if (getFormattedTablesList(table_name).empty())
            throwCannotDetachLastTable(table_name);

        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot detach table `{}`: all other replicated tables are being detached concurrently, and the last "
            "replicated table cannot be detached. Retry once the other detaches have finished", table_name);
    }

    QueryStatusPtr query_status;
    if (auto query_context = CurrentThread::tryGetQueryContext())
        query_status = query_context->getProcessListElement();
    pending_permanent_detaches[table_name] = query_status;
}


/// The column projections of a tables list (`table1(col1, col2), table2` -> `table1` -> `(col1, col2)`), by the
/// table name as it is spelled in the list. The list is in the form the user wrote it (not yet quoted by
/// `PostgreSQLReplicationHandler::fetchRequiredTables`), so a bracket always delimits a column list.
static MapWithMemoryTracking<String, String> parseTablesListColumnProjections(std::string_view tables_list)
{
    MapWithMemoryTracking<String, String> projections;
    size_t pos = 0;
    while (pos < tables_list.size())
    {
        const size_t name_end = tables_list.find_first_of("(,", pos);
        if (name_end == std::string_view::npos || tables_list[name_end] == ',')
        {
            pos = name_end == std::string_view::npos ? tables_list.size() : name_end + 1;
            continue;
        }

        size_t projection_end = tables_list.find(')', name_end);
        projection_end = projection_end == std::string_view::npos ? tables_list.size() : projection_end + 1;

        projections.emplace(
            String(trimWhitespace(tables_list.substr(pos, name_end - pos))),
            String(tables_list.substr(name_end, projection_end - name_end)));
        pos = projection_end;
    }
    return projections;
}


String DatabaseMaterializedPostgreSQL::getFormattedTablesList(const String & except) const
{
    /// A table replicated with a column subset (`table(col1, col2)`) must keep it in the rewritten list. Its
    /// nested table has only these columns, so without the subset the next startup would fetch the full
    /// PostgreSQL structure, fail to match it with the nested table, and leave the table out of the consumer
    /// while the replication slot keeps advancing.
    const auto projections = parseTablesListColumnProjections(
        (*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_tables_list].value);

    String tables_list;
    for (const auto & table : materialized_tables)
    {
        if (table.first == except)
            continue;

        if (!tables_list.empty())
            tables_list += ',';

        tables_list += table.first;
        if (auto it = projections.find(table.first); it != projections.end())
            tables_list += it->second;
    }
    return tables_list;
}


void DatabaseMaterializedPostgreSQL::addUnmaterializedTablesListChange(SettingsChanges & changes, const String & except) const
{
    String unmaterialized_tables_list;
    for (const auto & table_name : unmaterialized_published_tables)
    {
        if (table_name == except)
            continue;

        if (!unmaterialized_tables_list.empty())
            unmaterialized_tables_list += ',';

        /// Quoted, because a PostgreSQL table name can contain commas and leading or trailing whitespace.
        unmaterialized_tables_list += backQuote(table_name);
    }

    if (unmaterialized_tables_list.empty() && (*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_unmaterialized_tables_list].value.empty())
        return;

    changes.emplace_back("materialized_postgresql_unmaterialized_tables_list", unmaterialized_tables_list);
}


SettingsChanges DatabaseMaterializedPostgreSQL::createTablesListsRollback(
    const String & original_tables_list, const String & original_unmaterialized_tables_list) const
{
    SettingsChanges changes;
    changes.emplace_back("materialized_postgresql_tables_list", original_tables_list);
    if (!original_unmaterialized_tables_list.empty()
        || !(*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_unmaterialized_tables_list].value.empty())
        changes.emplace_back("materialized_postgresql_unmaterialized_tables_list", original_unmaterialized_tables_list);
    return changes;
}


ASTPtr DatabaseMaterializedPostgreSQL::getCreateTableQueryImpl(const String & table_name, ContextPtr local_context, bool throw_on_error) const
{
    /// An existing table is described by its nested table: its columns and sorting key are fixed when it is
    /// created and can differ from the current PostgreSQL table.
    if (!local_context->hasQueryContext() || DatabaseAtomic::tryGetTable(table_name, getContext()))
        return DatabaseAtomic::getCreateTableQueryImpl(table_name, local_context, throw_on_error);

    std::lock_guard lock(handler_mutex);

    /// The replication handler is built by the background startup task and may not exist yet in the
    /// attach/restart window (a null dereference below would not be caught by the try/catch).
    if (!replication_handler)
    {
        if (throw_on_error)
            throw Exception(ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                "Cannot get the definition of table `{}`: the database has not finished starting replication yet. "
                "Retry once synchronization has started", table_name);
        return nullptr;
    }

    ASTPtr ast_storage;
    try
    {
        auto storage = std::make_shared<StorageMaterializedPostgreSQL>(StorageID(TSA_SUPPRESS_WARNING_FOR_READ(database_name), table_name), getContext(), remote_database_name, table_name);
        ast_storage = replication_handler->getCreateNestedTableQuery(storage.get(), table_name);
        assert_cast<ASTCreateQuery *>(ast_storage.get())->uuid = UUIDHelpers::generateV4();
    }
    catch (...)
    {
        if (throw_on_error)
        {
            throw Exception(ErrorCodes::CANNOT_GET_CREATE_TABLE_QUERY,
                            "Received error while fetching table structure for table {} from PostgreSQL: {}",
                            backQuote(table_name), getCurrentExceptionMessage(true));
        }

        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    return ast_storage;
}


ASTPtr DatabaseMaterializedPostgreSQL::createAlterSettingsQuery(const SettingsChanges & new_settings)
{
    auto set = make_intrusive<ASTSetQuery>();
    set->is_standalone = false;
    set->changes = new_settings;

    auto command = make_intrusive<ASTAlterCommand>();
    command->type = ASTAlterCommand::Type::MODIFY_DATABASE_SETTING;
    command->settings_changes = command->children.emplace_back(std::move(set)).get();

    auto command_list = make_intrusive<ASTExpressionList>();
    command_list->children.push_back(command);

    auto query = make_intrusive<ASTAlterQuery>();
    auto * alter = query->as<ASTAlterQuery>();

    alter->alter_object = ASTAlterQuery::AlterObjectType::DATABASE;
    alter->setDatabase(TSA_SUPPRESS_WARNING_FOR_READ(database_name));     /// FIXME
    alter->set(alter->command_list, command_list);

    return query;
}


void DatabaseMaterializedPostgreSQL::createTable(ContextPtr local_context, const String & table_name, const StoragePtr & table, const ASTPtr & query)
{
    /// Create table query can only be called from replication thread.
    if (local_context->isInternalQuery())
    {
        DatabaseAtomic::createTable(local_context, table_name, table, query);
        return;
    }

    const auto & create = query->as<ASTCreateQuery>();
    if (!create->attach) // STYLE_CHECK_ALLOW_ATTACH_FLAG
        throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
                        "CREATE TABLE is not allowed for database engine {}. Use ATTACH TABLE instead", getEngineName());

    /// Refuse before creating the nested table below (it would be left behind by a throw later in
    /// attachTable): see PostgreSQLReplicationHandler::addTableToReplication for the reasoning.
    /// Checked on the settings (not on the handler, which is only created by the background startup task).
    if (!(*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_keeper_path].value.empty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "ATTACH TABLE is not supported for a coordinated MaterializedPostgreSQL setup "
            "(materialized_postgresql_keeper_path is set). "
            "Recreate the database with an updated materialized_postgresql_tables_list instead");

    /// `attachTable` needs a live handler to update the PostgreSQL publication. Check this before
    /// `DatabaseAtomic::createTable`: otherwise a startup-window refusal leaves a physical nested
    /// table and UUID mapping behind, and the retry collides with that orphan. A non-null handler is not
    /// enough: `startSynchronization` assigns it before fetching the tables and starting it up, and a failed
    /// attempt leaves an uninitialized handler behind for the retry, which `addTableToReplication` would
    /// reject only after the nested table had been created. `synchronization_started` is set (under
    /// `handler_mutex`) only once the handler has started up.
    {
        std::lock_guard lock(handler_mutex);
        if (!replication_handler || !synchronization_started)
            throw Exception(ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                "Cannot add table `{}` to replication: the database has not finished starting replication yet. "
                "Retry once synchronization has started", table_name);
    }

    /// Create ReplacingMergeTree table.
    auto query_copy = query->clone();
    auto * create_query = assert_cast<ASTCreateQuery *>(query_copy.get());
    create_query->attach = false;
    create_query->attach_short_syntax = false;
    DatabaseCatalog::instance().addUUIDMapping(create->uuid);
    DatabaseAtomic::createTable(StorageMaterializedPostgreSQL::makeNestedTableContext(local_context), table_name, table, query_copy);

    /// Attach MaterializedPostgreSQL table.
    attachTable(local_context, table_name, table, {});
}


void DatabaseMaterializedPostgreSQL::attachTable(ContextPtr context_, const String & table_name, const StoragePtr & table, const String & relative_table_path)
{
    /// If there is query context then we need to attach materialized storage.
    /// If there is no query context then we need to attach internal storage from atomic database.
    if (CurrentThread::isInitialized() && CurrentThread::get().tryGetQueryContext())
    {
        std::lock_guard membership_lock(table_membership_mutex);

        /// Refuse before mutating anything (the tables-list setting is altered below and would not be
        /// rolled back): see PostgreSQLReplicationHandler::addTableToReplication for the reasoning.
        /// Checked on the settings (not on the handler, which is only created by the background startup task).
        if (!(*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_keeper_path].value.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "ATTACH TABLE is not supported for a coordinated MaterializedPostgreSQL setup "
                "(materialized_postgresql_keeper_path is set). "
                "Recreate the database with an updated materialized_postgresql_tables_list instead");

        /// The replication handler is built by the background startup task, so right after CREATE / ATTACH or a
        /// server restart it may not exist yet (and it keeps not existing while the startup task is retrying an
        /// unreachable PostgreSQL). Adding a table requires the live handler, so refuse cleanly - and do it
        /// before mutating anything: the tables-list setting altered below would not be rolled back.
        {
            std::lock_guard lock(handler_mutex);
            if (!replication_handler)
                throw Exception(ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                    "Cannot add table `{}` to replication: the database has not finished starting replication yet. "
                    "Retry once synchronization has started", table_name);
        }

        auto current_context = Context::createCopy(getContext()->getGlobalContext());
        current_context->setInternalQuery(true);

        /// We just came from createTable() and created nested table there. Add assert.
        auto nested_table = DatabaseAtomic::tryGetTable(table_name, current_context);
        chassert(nested_table != nullptr);

        /// The attach becomes durable only once `addTableToReplication` succeeds: everything published
        /// before that - the persisted tables-list setting and the wrapper in `materialized_tables` - is
        /// rolled back on failure, or the database would keep claiming the table is attached (in
        /// `SHOW TABLES` and after a restart) although it never joined the publication and the handler
        /// state, so nothing would ever replicate into it.
        const auto original_tables_list = (*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_tables_list].value;
        const auto original_unmaterialized_tables_list = (*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_unmaterialized_tables_list].value;
        bool tables_list_altered = false;
        bool wrapper_published = false;
        try
        {
            SettingsChanges new_settings;
            {
                std::lock_guard tables_lock(tables_mutex);
                auto tables_to_replicate = original_tables_list;
                if (tables_to_replicate.empty())
                    tables_to_replicate = getFormattedTablesList();

                /// tables_to_replicate can be empty if postgres database had no tables when this database was created.
                new_settings.emplace_back("materialized_postgresql_tables_list", tables_to_replicate.empty() ? table_name : (tables_to_replicate + "," + table_name));
                addUnmaterializedTablesListChange(new_settings, table_name);
            }
            auto alter_query = createAlterSettingsQuery(new_settings);

            /// Executed without `tables_mutex`: the ALTER reaches `applySettingsChanges`, which takes
            /// `handler_mutex`, and the two mutexes must always be taken in that order.
            InterpreterAlterQuery(alter_query, current_context).execute();
            tables_list_altered = true;

            auto storage = std::make_shared<StorageMaterializedPostgreSQL>(table, getContext(), remote_database_name, table_name);
            /// This code path runs only with a live replication handler (checked above), so the startup
            /// window is over for this wrapper too. Without this, a table added by `ATTACH TABLE` would stay
            /// on the startup-window guard of `checkTableCanBeDetachedPermanently` forever, and the
            /// supported `DETACH TABLE ... PERMANENTLY` round-trip would be impossible for it.
            storage->setDatabaseReplicationReady();
            {
                std::lock_guard tables_lock(tables_mutex);
                materialized_tables[table_name] = storage;
                wrapper_published = true;
            }

            {
                std::lock_guard lock(handler_mutex);
                if (!replication_handler)
                    throw Exception(ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                        "Cannot add table `{}` to replication: the replication handler is gone. Retry later", table_name);
                replication_handler->addTableToReplication(dynamic_cast<StorageMaterializedPostgreSQL *>(storage.get()), table_name);
            }

            /// Only after the replication of the table is set up: if it fails, the nested table is dropped below,
            /// and `getTablesForBackup` must keep refusing to omit the table.
            {
                std::lock_guard tables_lock(tables_mutex);
                unmaterialized_published_tables.erase(table_name);
            }
        }
        catch (...)
        {
            /// This is a failed attach table. The nested table created by `createTable` is dropped
            /// FIRST, and the visible state (the wrapper and the persisted tables-list setting) is
            /// rolled back only once that drop really succeeded - the same transactional boundary as
            /// the failed-DETACH path. Rolling the visible state back while the physical nested table
            /// survives (its drop can fail on a disk error, or with Keeper unavailable for a replicated
            /// nested table) would make the failure unrecoverable: the retried ATTACH would collide
            /// with the leftover table instead of starting clean.
            bool nested_dropped = false;
            try
            {
                /// Simulates that cleanup drop failing (a filesystem error, or Keeper disappearing while a
                /// replicated nested table removes its own metadata). The failpoint of
                /// `DatabaseMaterializedPostgreSQL::dropTable` does not fire here: this calls the base
                /// implementation directly.
                fiu_do_on(FailPoints::materialized_postgresql_fail_nested_drop_on_attach,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED,
                        "Injected failure while dropping the nested table of a failed attach");
                });

                DatabaseAtomic::dropTable(current_context, table_name, true);
                nested_dropped = true;
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format(
                    "Failed to drop the nested table after a failed attach of table `{}`", table_name));
                /// `DatabaseAtomic::dropTable` can throw after it has already detached the nested table (in
                /// the cleanup steps that follow the metadata rename). Then the table is gone all the same,
                /// and keeping the wrapper published would leave a dead table that can be neither read nor
                /// detached, so roll the visible state back as for a successful drop.
                nested_dropped = !DatabaseAtomic::isTableExist(table_name, current_context);
            }

            if (nested_dropped)
            {
                if (wrapper_published)
                {
                    std::lock_guard tables_lock(tables_mutex);
                    materialized_tables.erase(table_name);
                }
                if (tables_list_altered)
                {
                    /// Best-effort: if this fails too, the original error still propagates, and the
                    /// leftover list entry is repaired by the next successful ATTACH / DETACH
                    /// PERMANENTLY of the same table.
                    try
                    {
                        auto rollback_query = createAlterSettingsQuery(
                            createTablesListsRollback(original_tables_list, original_unmaterialized_tables_list));
                        InterpreterAlterQuery(rollback_query, current_context).execute();
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, fmt::format(
                            "Failed to restore materialized_postgresql_tables_list after a failed attach of table `{}`",
                            table_name));
                    }
                }
            }
            else
            {
                /// The nested table is still there, so the attach stays visible: the wrapper, the persisted
                /// tables-list entry and the nested table keep describing the same table. That state can
                /// really be recovered from - `DETACH TABLE ... PERMANENTLY` removes the table (it tolerates
                /// a table that never made it into the publication, see `removeTableFromPublication`), after
                /// which the `ATTACH TABLE` can be retried from a clean state. Rolling the visible state back
                /// instead would leave an invisible nested table that nothing can remove any more, and every
                /// retry of the attach would collide with it.
                LOG_WARNING(log, "Table `{}` could not be added to replication, and the nested table created for "
                    "it could not be dropped either, so the table stays attached (but does not replicate). "
                    "Remove it with DETACH TABLE ... PERMANENTLY and retry the ATTACH TABLE", table_name);
            }
            throw;
        }
    }
    else
    {
        DatabaseAtomic::attachTable(context_, table_name, table, relative_table_path);
    }
}

void DatabaseMaterializedPostgreSQL::exchangeDatabase(ContextPtr, IDatabase &)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{}: EXCHANGE DATABASES is not supported", getEngineName());
}

StoragePtr DatabaseMaterializedPostgreSQL::detachTable(ContextPtr local_context, const String & table_name)
{
    /// The table walk of `DETACH DATABASE` (InterpreterDropQuery::executeToDatabaseImpl) runs with an internal
    /// context and detaches every nested table before the database itself is detached; replication has already
    /// been stopped by then, and nothing here must throw - otherwise the database is left mounted but no longer
    /// replicating. Only a user-issued `DETACH TABLE` is rejected: it would remove the local nested table while
    /// the publication, the consumer and the persisted tables list keep feeding it, unlike
    /// `DETACH TABLE ... PERMANENTLY`, which removes the table from replication.
    if (local_context->isInternalQuery())
        return DatabaseAtomic::detachTable(local_context, table_name);

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DETACH TABLE not allowed, use DETACH PERMANENTLY");
}

void DatabaseMaterializedPostgreSQL::detachTablePermanently(ContextPtr, const String & table_name)
{
    /// If there is query context then we need to detach materialized storage.
    /// If there is no query context then we need to detach internal storage from atomic database.
    if (CurrentThread::isInitialized() && CurrentThread::get().tryGetQueryContext())
    {
        std::lock_guard membership_lock(table_membership_mutex);

        /// The detach is no longer in flight once this returns, whatever the outcome.
        SCOPE_EXIT({
            std::lock_guard tables_lock(tables_mutex);
            pending_permanent_detaches.erase(table_name);
        });

        /// Refuse before mutating anything (the tables-list setting is altered below and would not be
        /// rolled back): see PostgreSQLReplicationHandler::removeTableFromReplication for the reasoning.
        /// Checked on the settings (not on the handler, which is only created by the background startup task).
        if (!(*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_keeper_path].value.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "DETACH TABLE PERMANENTLY is not supported for a coordinated MaterializedPostgreSQL setup "
                "(materialized_postgresql_keeper_path is set). "
                "Recreate the database with an updated materialized_postgresql_tables_list instead");

        /// Same startup-window handling as in `attachTable`: removing a table requires the live replication
        /// handler, which the background startup task may not have built yet. Refuse cleanly before mutating
        /// anything (the tables-list setting altered below would not be rolled back).
        {
            std::lock_guard lock(handler_mutex);
            if (!replication_handler)
                throw Exception(ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                    "Cannot remove table `{}` from replication: the database has not finished starting replication yet. "
                    "Retry once synchronization has started", table_name);
        }

        StoragePtr table_to_delete;
        SettingsChanges new_settings;
        {
            std::lock_guard tables_lock(tables_mutex);

            /// Look the table up instead of using `materialized_tables[table_name]`: the latter inserts
            /// an empty entry for an unknown name, and that null `StoragePtr` stayed in the map after
            /// the exception below, so a later `tryGetTable` would dereference it.
            auto it = materialized_tables.find(table_name);
            if (it == materialized_tables.end() || !it->second)
                throw Exception(ErrorCodes::UNKNOWN_TABLE, "Materialized table `{}` does not exist", table_name);

            table_to_delete = it->second;

            /// The list of tables can be empty if postgres database had no tables when this database was created.
            new_settings.emplace_back("materialized_postgresql_tables_list", getFormattedTablesList(table_name));
            addUnmaterializedTablesListChange(new_settings, table_name);
        }

        /// Normally refused already by `checkTableCanBeDetachedPermanently`, before the table was shut down.
        if (new_settings.front().value.safeGet<String>().empty())
            throwCannotDetachLastTable(table_name);

        auto * materialized_storage = table_to_delete->as<StorageMaterializedPostgreSQL>();
        if (!materialized_storage->getNested())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Inner table `{}` does not exist", table_name);

        /// The detach becomes durable only once the local nested drop succeeds: everything committed
        /// before that - the persisted tables-list setting and the publication / consumer removal - is
        /// rolled back on failure, mirroring `attachTable`. Otherwise a throw from the nested drop left
        /// a live nested table stranded outside the logical database while the setting and the publication
        /// no longer knew it: the failed `DETACH` was silently half-applied, and neither retrying it
        /// (the wrapper was gone) nor `ATTACH`-ing the table back (the leaked nested table collides with
        /// the one the attach creates) could recover.
        const auto original_tables_list = (*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_tables_list].value;
        const auto original_unmaterialized_tables_list = (*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_unmaterialized_tables_list].value;
        auto restore_tables_list = [&]
        {
            auto rollback_context = Context::createCopy(getContext()->getGlobalContext());
            rollback_context->setInternalQuery(true);
            auto rollback_query = createAlterSettingsQuery(
                createTablesListsRollback(original_tables_list, original_unmaterialized_tables_list));
            InterpreterAlterQuery(rollback_query, rollback_context).execute();
        };
        auto rollback_tables_list = [&]
        {
            try
            {
                restore_tables_list();
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format(
                    "Failed to restore materialized_postgresql_tables_list after a failed detach of table `{}`",
                    table_name));
            }
        };

        /// Brings the table back after a failed detach that may already have removed it from the publication and
        /// the consumer.
        auto readd_table_with_reload = [&]
        {
            /// The table is (or may already be) out of the publication and the consumer, and the WAL that PostgreSQL
            /// sent past that point no longer carries its changes, so merely re-registering the consumer
            /// state would lose data. Re-add through `addTableToReplication`: it clears the surviving nested
            /// table and reloads it from a fresh snapshot, and restores the publication and the consumer
            /// state. Appending the snapshot to the surviving rows would not be enough: a row deleted in
            /// PostgreSQL while the table was out of the publication has no tombstone, so it would be
            /// resurrected. If the reload fails, the table stays hidden. On success the wrapper stays
            /// published and the setting is restored, so the failed `DETACH` was a no-op and can be
            /// retried.
            bool table_readded = false;
            bool reload_marker_persisted = false;
            try
            {
                /// The re-add truncates the surviving nested table before it reloads it. If the reload fails, or
                /// the server restarts in the middle of it, nothing else records that the table is now empty or
                /// partially loaded: the next startup would wrap it as available and resume from the existing
                /// slot, which never brings the historical rows back. The same is true even before the re-add:
                /// the table has been out of the publication, so the slot has already advanced past changes it
                /// never received. Persist the reload intent first, reusing the partial-drop recovery marker:
                /// until a startup completes, it keeps the tables hidden and forces a create-style startup that
                /// reloads every table from a new snapshot. It must be durable before the original membership
                /// is restored below, so that no restart can see the restored membership without it. A failure
                /// to persist it skips the restore and the re-add (see `reload_marker_persisted`).
                bool reload_marker_existed = false;
                {
                    /// The database disk can keep its metadata in Keeper, which requires a component for every request.
                    auto component_guard = Coordination::setCurrentComponent("DatabaseMaterializedPostgreSQL::detachTablePermanently");
                    reload_marker_existed = getDisk()->existsFile(getPartialDropRecoveryMarkerPath());
                }

                fiu_do_on(FailPoints::materialized_postgresql_fail_persist_reload_marker,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED,
                        "Injected failure while persisting the reload marker of detached table `{}`", table_name);
                });

                persistPartialDropRecoveryMarker();
                reload_marker_persisted = true;

                /// Restore the persisted tables list durably before the re-add below truncates the surviving table:
                /// a restart in the middle of the reload builds the replacement snapshot (and the publication) from
                /// that list, and without this table in it the truncated nested table would be left out of
                /// replication for good. Done before taking `handler_mutex`: the ALTER reaches
                /// `applySettingsChanges`, which takes it.
                restore_tables_list();

                std::lock_guard lock(handler_mutex);
                if (!replication_handler)
                    throw Exception(ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                        "The replication handler is gone");

                replication_handler->addTableToReplication(materialized_storage, table_name, /* clear_existing_data */ true);
                table_readded = true;
                /// A marker that existed before belongs to a recovery that is still pending, keep it.
                if (!reload_marker_existed)
                    removePartialDropRecoveryMarker();
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format(
                    "Failed to re-add table `{}` to replication after a failed detach", table_name));
            }

            if (!table_readded)
            {
                /// Keep the wrapper published. The nested table still exists, and removing its wrapper
                /// would strand it: a subsequent `DETACH TABLE ... PERMANENTLY` could no longer find it,
                /// while `ATTACH TABLE` would collide with its physical metadata. Restore the persisted
                /// tables-list even though the publication may currently lack the table (the re-add puts it
                /// back into the publication first, but it may have failed before that): after a restart,
                /// `fetchRequiredTables` detects the mismatch, removes the stale publication, and
                /// `startSynchronization` recreates it from the persisted list before it republishes the
                /// wrapper. `removeTableFromReplication` is idempotent when the table is already absent
                /// from that publication, so after the transient re-add failure is resolved the user can
                /// retry this detach and remove the nested table cleanly.
            }

            /// This must be durable even if `addTableToReplication` failed: keeping the wrapper only
            /// in memory makes the recovery path disappear after a server restart. But only together with
            /// the reload marker: restored membership without it lets the next startup resume this table
            /// from the existing slot, which has already skipped the changes made while the table was out
            /// of the publication (a row deleted meanwhile would survive for good). Without the marker the
            /// table stays out of the persisted tables list instead: it is not replicated after a restart,
            /// which fails closed, and until then the detach can be retried.
            if (reload_marker_persisted)
                rollback_tables_list();
        };

        auto alter_query = createAlterSettingsQuery(new_settings);

        {
            auto current_context = Context::createCopy(getContext()->getGlobalContext());
            current_context->setInternalQuery(true);
            InterpreterAlterQuery(alter_query, current_context).execute();
        }

        bool removal_started = false;
        try
        {
            /// Scoped tightly: the rollback ALTER below reaches `applySettingsChanges`, which takes
            /// `handler_mutex`, so it must run only after the guard is destroyed during unwinding.
            std::lock_guard lock(handler_mutex);
            if (!replication_handler)
                throw Exception(ErrorCodes::POSTGRESQL_REPLICATION_INTERNAL_ERROR,
                    "Cannot remove table `{}` from replication: the replication handler is gone. Retry later", table_name);
            removal_started = true;
            replication_handler->removeTableFromReplication(table_name);
        }
        catch (...)
        {
            if (!removal_started)
            {
                /// Nothing besides the tables-list setting is committed yet - restore it and propagate.
                rollback_tables_list();
                throw;
            }

            /// A failed removal must be treated as potentially committed: `removeTableFromReplication` removes the
            /// table from the consumer before the publication, and `ALTER PUBLICATION ... DROP TABLE` runs in a
            /// `pqxx::nontransaction`, so PostgreSQL can have applied it even if the response was lost. Restoring
            /// the original membership as is would let the table resume from the slot, which has already skipped
            /// the changes made while the table was out of the publication (a row deleted meanwhile would survive
            /// for good). Recover the same way as from a failed nested drop below.
            readd_table_with_reload();
            throw;
        }

        try
        {
            fiu_do_on(FailPoints::materialized_postgresql_fail_nested_drop_on_detach,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED,
                    "Injected failure while dropping the nested table of detached table `{}`", table_name);
            });

            auto current_context = Context::createCopy(getContext()->getGlobalContext());
            current_context->makeQueryContext();
            DatabaseAtomic::dropTable(current_context, table_name, true);
        }
        catch (Exception & e)
        {
            /// `DatabaseAtomic::dropTable` can throw after it has already detached the nested table (in the
            /// cleanup steps that follow the metadata rename). Then the detach has in fact completed: the
            /// table is out of the publication, the consumer, the persisted tables list and the catalog. Do
            /// not try to re-add a table that is gone (it would fail and leave a dead wrapper published);
            /// finish the detach by removing the wrapper, and report the cleanup error.
            if (!DatabaseAtomic::isTableExist(table_name, getContext()))
            {
                {
                    std::lock_guard tables_lock(tables_mutex);
                    materialized_tables.erase(table_name);
                }
                e.addMessage("while cleaning up the dropped nested table of detached table `" + table_name
                    + "`; the table is detached");
                throw;
            }

            readd_table_with_reload();

            e.addMessage("while dropping the nested table of detached table `" + table_name + "`");
            throw;
        }

        {
            std::lock_guard tables_lock(tables_mutex);
            materialized_tables.erase(table_name);
        }
    }
}


void DatabaseMaterializedPostgreSQL::shutdown()
{
    if (drop_in_progress)
        shutdown_by_drop = true;
    shutdown_called = true;
    startup_task->deactivate();
    stopReplication();
    DatabaseAtomic::shutdown();
}


void DatabaseMaterializedPostgreSQL::stopReplication()
{
    /// Cancel the startup retry loop first: `tryStartSynchronization` keeps re-scheduling itself
    /// every 5 seconds until startup succeeds, and `InterpreterDropQuery` calls this method long
    /// before `shutdown` deactivates the task. Without this, a queued retry could re-enter
    /// `startSynchronization` and recreate `replication_handler` and the wrapper map while the
    /// database tables are being flushed and dropped. Deactivate before taking `handler_mutex`:
    /// the task body locks the same mutex, and `deactivate` waits for a running execution.
    startup_task->deactivate();

    {
        std::lock_guard lock(handler_mutex);
        if (replication_handler)
            replication_handler->shutdown();
        synchronization_started = false;
    }

    /// Clear wrappers over nested, all access is not done to nested tables directly.
    /// Take the map out under `tables_mutex` and destroy the wrappers only after releasing it: readers
    /// dereference the stored `StorageMaterializedPostgreSQL` pointers while holding `tables_mutex`,
    /// so freeing a wrapper without it is a use-after-free, while running the storage destructors
    /// inside the critical section would block those readers for no reason.
    std::map<std::string, StoragePtr> tables_to_destroy;
    {
        std::lock_guard tables_lock(tables_mutex);
        /// From now on an empty map means "replication was stopped", not "startup has not finished",
        /// so user-facing reads stop wrapping the nested tables on the fly (see tryGetTable).
        replication_stopped = true;
        /// Remember which tables did not hold a consistent snapshot when replication stopped: their wrappers are
        /// gone now, but user-facing lookups must keep hiding them until the database is detached or dropped,
        /// instead of falling back to the incomplete nested tables (see `isHiddenAfterStopReplication`).
        tables_unavailable_after_stop.clear();
        /// If the wrappers were never published (the startup window, e.g. after a restart while the first
        /// `startSynchronization` keeps failing), a coordinated replica or a database recovering from a partially
        /// applied `DROP DATABASE` kept every table hidden, because its nested tables may be incomplete or stale.
        /// Keep all of them hidden: there is no wrapper to tell which ones hold a consistent snapshot.
        all_tables_unavailable_after_stop = materialized_tables.empty() && (isCoordinated() || partial_drop_recovery_in_progress);
        for (const auto & [table_name, storage] : materialized_tables)
            if (!storage->as<StorageMaterializedPostgreSQL>()->hasNested())
                tables_unavailable_after_stop.insert(table_name);
        tables_to_destroy.swap(materialized_tables);
    }

    /// Holds the drop path inside the window of DROP DATABASE between stopping replication and shutting the
    /// database down (see `InterpreterDropQuery::executeToDatabaseImpl`), in which a still-armed background
    /// startup retry could restart replication and recreate the PostgreSQL publication and slot while the drop
    /// is in flight - `beforeDropDatabase` deactivates the startup task to make that impossible. Paused outside
    /// `handler_mutex` so such a retry could actually run if it were still armed.
    fiu_do_on(FailPoints::materialized_postgresql_pause_after_stop_replication,
    {
        LOG_INFO(log, "Pausing after stopping replication until failpoint "
                 "materialized_postgresql_pause_after_stop_replication is disabled");
        FailPointInjection::pauseFailPoint(FailPoints::materialized_postgresql_pause_after_stop_replication);
    });
}


void DatabaseMaterializedPostgreSQL::dropTable(ContextPtr local_context, const String & table_name, bool sync)
{
    /// Defense-in-depth for the guards in `StorageMaterializedPostgreSQL::checkTableCanBeDropped`:
    /// a user-issued `DROP TABLE` of an individual table would remove the local nested table without
    /// updating the persisted tables list, the PostgreSQL publication or the replication handler's state
    /// (and, in coordinated mode, would silently diverge the replicas). The storage-level check already
    /// rejects it before `flushAndShutdown`; reject here too in case the storage check is ever bypassed.
    /// DROP DATABASE and internal cleanup (including the nested-table drop of DETACH TABLE PERMANENTLY,
    /// which goes through `DatabaseAtomic::dropTable` directly) run with an internal context and must
    /// still be able to drop the nested tables, so only a genuine (non-internal) user query is refused.
    if (!local_context->isInternalQuery())
    {
        if (isCoordinated())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "DROP TABLE is not supported for a coordinated MaterializedPostgreSQL setup "
                "(materialized_postgresql_keeper_path is set). "
                "Recreate the database with an updated materialized_postgresql_tables_list instead");
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "DROP TABLE is not supported for a MaterializedPostgreSQL database: it would remove only the "
            "local nested table, while the table remains in materialized_postgresql_tables_list and in the "
            "PostgreSQL publication, so its replication would silently stop. "
            "Use DETACH TABLE ... PERMANENTLY to remove the table from replication");
    }

    /// Parks the drop of every table before it happens. It comes BEFORE the injected failure below, so a
    /// test that holds the drop here can decide per table whether that failure fires: with the order
    /// reversed, arming the failure while the drop is parked would come too late for the parked table.
    FailPointInjection::pauseFailPoint(FailPoints::database_materialized_postgresql_pause_before_table_drop);

    /// Simulates the nested-table drop of a DROP DATABASE failing (e.g. Keeper disappearing while a nested
    /// ReplicatedReplacingMergeTree deletes its own Keeper metadata, or a filesystem error for a plain nested
    /// table) after `beforeDropDatabase` has already deactivated the startup task, to test recovery via
    /// `onDropDatabaseFailed` in both modes.
    if (local_context->isInternalQuery())
        fiu_do_on(FailPoints::materialized_postgresql_fail_nested_table_drop,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED,
                "Injected failure while dropping a nested table of a coordinated MaterializedPostgreSQL database");
        });

    /// Modify context into nested_context and pass query to Atomic database.
    /// In coordinated mode drop the nested replicated table without the usual
    /// `database_atomic_delay_before_drop_table_sec` delay. The DROP DATABASE teardown removes this replica's
    /// registration (and, for the last replica, the shared coordination nodes) synchronously, so leaving the
    /// nested tables' Keeper trees behind for the delay window would let a prompt CREATE on the same keeper
    /// path adopt a half-dead shared tree: a ghost replica that never answers part fetches, and stale block
    /// deduplication hashes.
    auto nested_context = StorageMaterializedPostgreSQL::makeNestedTableContext(local_context);

    /// Record the intent to recover from a partially applied `DROP DATABASE` durably before the first nested
    /// table is removed. Persisting it only in `recoverAfterRefusedDrop`, after the removal, would leave a
    /// window in which a failed write followed by a server restart loses the decision: the reconstructed
    /// database would take the steady-state attach path over the tables the refused drop has already removed.
    /// A failure to write the marker refuses the drop before any data is removed.
    if (drop_in_progress && local_context->isInternalQuery())
    {
        bool marker_exists = false;
        {
            /// The database disk can keep its metadata in Keeper, which requires a component for every request.
            auto component_guard = Coordination::setCurrentComponent("DatabaseMaterializedPostgreSQL::dropTable");
            marker_exists = getDisk()->existsFile(getPartialDropRecoveryMarkerPath());
        }
        if (!marker_exists)
        {
            persistPartialDropRecoveryMarker();
            partial_drop_marker_written_by_drop = true;
        }
    }

    try
    {
        DatabaseAtomic::dropTable(nested_context, table_name, isCoordinated() || sync);
    }
    catch (...)
    {
        /// `DatabaseAtomic::dropTable` can throw after it has already detached the nested table from the
        /// database (in the cleanup steps that follow the metadata rename). Such a drop has removed the table
        /// all the same, so derive the flag from the actual presence of the table: otherwise
        /// `onDropDatabaseFailed` would restart in attach mode against a table that is gone.
        if (!DatabaseAtomic::isTableExist(table_name, nested_context))
            nested_table_removed_during_drop = true;
        throw;
    }
    nested_table_removed_during_drop = true;
}


void DatabaseMaterializedPostgreSQL::renameDatabase(ContextPtr /*query_context*/, const String & /*new_name*/)
{
    /// Refuse it before any metadata is changed. `DatabaseAtomic::renameDatabase` renames the nested tables, but
    /// the wrappers in `materialized_tables` and the replication handler keep the nested table IDs with the old
    /// database name, so every lookup of a nested table would fail with `TABLE_UUID_MISMATCH` until a restart.
    /// This does not depend on the nested engine. Besides, in a coordinated setup, when
    /// `materialized_postgresql_keeper_path` or `materialized_postgresql_replica_name` expands `{database}`, the
    /// nested tables keep the coordination identity expanded with the old name, and the next startup would
    /// reject it as an identity change.
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "RENAME DATABASE is not supported for a MaterializedPostgreSQL database: "
        "the replication state is bound to the database name");
}


void DatabaseMaterializedPostgreSQL::renameTable(
    ContextPtr local_context, const String & table_name, IDatabase & to_database,
    const String & to_table_name, bool exchange, bool dictionary)
{
    /// Reject RENAME / EXCHANGE TABLE. The base `DatabaseAtomic::renameTable` would rename only the local nested
    /// table, while the replication state keeps the PostgreSQL table name: the cached `materialized_tables`
    /// wrappers (so `tryGetTable` still serves the old key), the handler's `materialized_storages`, the persisted
    /// `materialized_postgresql_tables_list` and - in coordinated mode - the shared publication and every peer
    /// replica. `SHOW TABLES` would follow the renamed nested metadata while reads and the replication startup
    /// still look for the original name, and a coordinated setup would silently diverge from its peers. Renaming
    /// a replicated table is not meaningful anyway: the name mirrors the PostgreSQL table it replicates. Only
    /// genuine (non-internal) user queries are refused; internal cleanup must still be able to move nested tables.
    if (!local_context->isInternalQuery())
    {
        if (isCoordinated())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "RENAME / EXCHANGE TABLE is not supported for a coordinated MaterializedPostgreSQL setup "
                "(materialized_postgresql_keeper_path is set). "
                "Recreate the database with an updated materialized_postgresql_tables_list instead");

        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "RENAME / EXCHANGE TABLE is not supported for a MaterializedPostgreSQL database: the name of a "
            "replicated table mirrors the name of the PostgreSQL table it replicates");
    }

    DatabaseAtomic::renameTable(local_context, table_name, to_database, to_table_name, exchange, dictionary);
}


void DatabaseMaterializedPostgreSQL::beforeTruncateDatabase(ContextPtr local_context)
{
    /// Reject a database-wide TRUNCATE. Both `TRUNCATE DATABASE db` (which drops each nested table) and
    /// `TRUNCATE ALL TABLES FROM db` (which truncates each one) are executed by walking the nested tables through
    /// an internal context (see `InterpreterDropQuery::executeToDatabaseImpl`, which also deliberately skips
    /// `stopReplication` for a truncate), so they operate on the local nested storages directly and never reach
    /// the per-table `StorageMaterializedPostgreSQL::checkTableCanBeDropped` guard. The replication handler stays
    /// live with its slot and publication, so the local copy is wiped while replication keeps advancing from the
    /// current `confirmed_flush_lsn`: the truncated rows are never reloaded and the database stops reflecting
    /// PostgreSQL. In coordinated mode this additionally wipes one replica's copy of the shared replicated data
    /// while the shared slot/publication/`snapshot_completed` marker survive. There is no stop/drop/resnapshot
    /// path behind a truncate, so refuse it up front. Only genuine (non-internal) user queries are refused;
    /// internal cleanup must still be able to remove nested tables.
    if (!local_context->isInternalQuery())
    {
        if (isCoordinated())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "TRUNCATE DATABASE / TRUNCATE ALL TABLES is not supported for a coordinated MaterializedPostgreSQL "
                "setup (materialized_postgresql_keeper_path is set). "
                "Recreate the database with an updated materialized_postgresql_tables_list instead");

        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "TRUNCATE DATABASE / TRUNCATE ALL TABLES is not supported for a MaterializedPostgreSQL database: "
            "it would delete the local copy of the replicated data while replication continues from the current "
            "position in PostgreSQL, so the deleted rows would never be reloaded. "
            "Recreate the database to reload it from a fresh snapshot instead");
    }
}


void DatabaseMaterializedPostgreSQL::beforeDropDatabase(ContextPtr)
{
    nested_table_removed_during_drop = false;
    partial_drop_marker_written_by_drop = false;
    shutdown_by_drop = false;
    drop_in_progress = true;

    /// The generic DROP DATABASE path drops every nested table (in `InterpreterDropQuery::executeToDatabaseImpl`)
    /// before it ever reaches `DatabaseMaterializedPostgreSQL::drop` / `PostgreSQLReplicationHandler::
    /// shutdownFinal`. In coordinated mode the nested tables are this replica's local copy of the shared
    /// replicated data, so the last-replica teardown of the shared slot/publication/marker has to be decided
    /// here - while the nested tables still exist - not after they are gone.
    ///
    /// Stop the background startup task first, in every mode (outside `handler_mutex`, which
    /// `startSynchronization` also takes). The generic drop path calls `stopReplication` right after this hook,
    /// which clears `synchronization_started` without quiescing the task - so a still-armed startup retry waking
    /// mid-drop could re-enter `startSynchronization` and recreate the PostgreSQL publication and replication
    /// slot (and even nested tables) while the drop is already tearing the database down. In coordinated mode it
    /// additionally must not build the handler / create the nested tables concurrently with the teardown below.
    /// A refused drop re-arms the task in `onDropDatabaseFailed` (or in the catch below), so deactivating it
    /// never leaves a database whose background startup had not run yet (attach/restart window) mounted but
    /// permanently not synchronizing.
    startup_task->deactivate();

    /// Only coordinated databases have teardown work to do here.
    if (!isCoordinated())
        return;

    std::lock_guard lock(handler_mutex);

    /// `coordinatedTeardownBeforeDataDrop` makes the last-replica decision fail-close: if Keeper is unreachable
    /// it throws, aborting the drop before any nested table is removed (retry once Keeper is reachable again); if
    /// this is the last replica it removes the shared coordination nodes now so a Keeper outage or a failure
    /// during the subsequent nested-table drop can never leave the shared state behind after the last copy is
    /// deleted; and if it is not the last replica it keeps this replica registered until `drop` removes it, after
    /// the nested tables have actually been dropped.
    try
    {
        /// `startSynchronization` may never have run: on attach or after a restart the coordinated nested tables
        /// and the persistent `<keeper_path>/replicas/<name>` registration already exist, but `replication_handler`
        /// is still null until the background startup task builds it. Build it from the persisted settings now,
        /// purely to run the fail-close teardown below (constructing the handler only resolves the coordination
        /// path / replica-name macros; it does not connect to PostgreSQL or start replication). Without this,
        /// dropping the database in that window would delete the local nested tables without unregistering this
        /// replica or removing the shared slot/publication/`snapshot_completed` marker, and a later recreate on
        /// the same keeper path could resume from `confirmed_flush_lsn` into empty tables.
        if (!replication_handler)
            replication_handler = makeReplicationHandler();

        replication_handler->coordinatedTeardownBeforeDataDrop();
    }
    catch (...)
    {
        /// The drop is refused and the database stays alive, so recover: undo the `deactivate` above and, if the
        /// teardown had already stopped the live handler, discard it so the startup task rebuilds replication.
        recoverAfterRefusedDrop();
        throw;
    }
}


void DatabaseMaterializedPostgreSQL::recoverAfterRefusedDrop(bool force_resnapshot)
{
    /// Undo the `deactivate` from `beforeDropDatabase`: a database whose background startup had not run yet
    /// (attach/restart window) must still be able to build its handler and start (or, in coordinated mode,
    /// rejoin) replication; without this it would stay mounted but dead until a server restart. For a database
    /// whose synchronization already started the rescheduled task is a no-op (see the `synchronization_started`
    /// guard in `startSynchronization`).
    ///
    /// If the handler had already been stopped when the drop was refused - by `stopReplication` in the generic
    /// drop path, or by the coordinated teardown's one post-shutdown step (the last replica's removal of the
    /// shared coordination nodes) - re-arming the startup task alone would not recover while
    /// `synchronization_started` is still set: the flag would make the restarted task a no-op with the handler
    /// staying dead. Discard the stopped handler and clear the flag, so the startup task rebuilds replication
    /// from scratch.
    /// The nested tables that the refused drop removed must be brought back - or the database must fail
    /// closed, when they cannot be. `applyPartialDropRecoveryMode` decides which of the two applies.
    if (force_resnapshot)
    {
        /// The decision below lives in this object only, but the re-armed startup can be interrupted by a
        /// server restart, which reconstructs the database from its metadata - with `is_attach` back to
        /// true and `manual_repair_required` back to false. The steady-state attach path would then look
        /// for the nested tables the refused drop has removed and retry forever. Record the partial drop
        /// next to the database metadata first, so the same decision is taken again on every startup until
        /// one completes (see `startSynchronization`).
        try
        {
            persistPartialDropRecoveryMarker();
        }
        catch (...)
        {
            /// This runs while the refused drop's exception is being propagated, and the startup task must still
            /// be re-armed below, so do not throw. The decision is not lost: `applyPartialDropRecoveryMode` sets
            /// `partial_drop_recovery_in_progress`, and `startSynchronization` refuses to start the create-style
            /// startup until it has persisted the marker itself.
            tryLogCurrentException(log,
                "Could not persist the partial-drop recovery marker " + getPartialDropRecoveryMarkerPath()
                + ", the startup will retry persisting it before reloading the nested tables");
        }
        applyPartialDropRecoveryMode();
    }

    if (replication_handler && replication_handler->isStopped())
    {
        replication_handler.reset();
        synchronization_started = false;
    }
    if (!shutdown_called)
    {
        /// If the refused drop had already run through `stopReplication` (the generic drop path), it set
        /// `replication_stopped` when it emptied the wrapper map. Control is handed back to the startup
        /// task now, so restore the startup-window semantics as well: until `startSynchronization`
        /// republishes the wrappers - indefinitely, if startup keeps failing and retrying - user-facing
        /// reads must wrap the nested tables on the fly again (see `tryGetTable` / `getTableForRead`)
        /// instead of falling back to the raw nested tables, which would expose stale and deleted row
        /// versions. After a partially applied drop (`force_resnapshot`) they stay hidden instead, because
        /// `applyPartialDropRecoveryMode` has set `partial_drop_recovery_in_progress`. `handler_mutex` is held by the caller; taking `tables_mutex` inside it is the
        /// documented lock order.
        {
            std::lock_guard tables_lock(tables_mutex);
            replication_stopped = false;
            tables_unavailable_after_stop.clear();
            all_tables_unavailable_after_stop = false;
        }
        startup_task->activateAndSchedule();
    }
}


String DatabaseMaterializedPostgreSQL::getPartialDropRecoveryMarkerPath() const
{
    /// The name starts with a dot on purpose: `DatabaseOnDisk::iterateMetadataFiles` skips such entries,
    /// while every other extension in a metadata directory is rejected as an incorrect file name.
    /// `getMetadataPath` ends with a separator, exactly like in `DatabaseOnDisk::getObjectMetadataPath`.
    return getMetadataPath() + ".partial_drop_recovery";
}


void DatabaseMaterializedPostgreSQL::persistPartialDropRecoveryMarker()
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseMaterializedPostgreSQL::persistPartialDropRecoveryMarker");
    const auto marker_path = getPartialDropRecoveryMarkerPath();
    auto db_disk = getDisk();

    /// Callers treat the return of this function as a durable boundary: right after it they truncate or
    /// remove nested data. The marker is an empty file, so only its directory entry matters, and it must
    /// survive a power loss together with that destructive step. Sync the parent directory explicitly
    /// (not in the guard's destructor, which only logs a failure), so that an error propagates before any
    /// data is touched. Like `DatabaseOnDisk::markTableDetachedPermanently`, this follows `fsync_metadata`.
    /// The directory is synced even if the marker already exists: an earlier call may have created it
    /// without the sync completing.
    SyncGuardPtr dir_sync_guard;
    if (getContext()->getSettingsRef()[Setting::fsync_metadata])
        dir_sync_guard = db_disk->getDirectorySyncGuard(getMetadataPath());

    if (!db_disk->existsFile(marker_path))
        db_disk->createFile(marker_path);

    if (dir_sync_guard)
        dir_sync_guard->sync();
}


void DatabaseMaterializedPostgreSQL::removePartialDropRecoveryMarker()
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseMaterializedPostgreSQL::removePartialDropRecoveryMarker");
    const auto marker_path = getPartialDropRecoveryMarkerPath();
    auto db_disk = getDisk();
    if (db_disk->existsFile(marker_path))
    {
        db_disk->removeFileIfExists(marker_path);
        LOG_INFO(log, "The database does not need a create-style reload anymore, removed {}", marker_path);
    }
}


void DatabaseMaterializedPostgreSQL::applyPartialDropRecoveryMode()
{
    /// A refused generic `DROP DATABASE` can already have removed some nested tables before a
    /// later removal throws. This is also possible in the attach/restart window, before a
    /// replication handler has been rebuilt. Rebuild as a CREATE-style startup in either case:
    /// it recreates the missing nested tables, clears the ones that survived the partial drop
    /// (otherwise the reloaded snapshot would be appended to their pre-drop contents, resurrecting
    /// the rows PostgreSQL deleted while replication was down) and reloads a snapshot from an
    /// empty slot.
    ///
    /// This is impossible for a user-managed replication slot (`materialized_postgresql_replication_slot`):
    /// the slot belongs to the user, so the create-style startup neither drops nor recreates it and there is
    /// no fresh exported snapshot to load - it would reuse the original `materialized_postgresql_snapshot`
    /// token, which the documentation explicitly allows the user to invalidate (by ending the exporting
    /// PostgreSQL transaction) once the initial sync is confirmed. Forcing a create-style startup there would
    /// first clear the nested tables that survived the partial drop and only then fail to load them back.
    /// Fail close instead: keep the attach-style recovery, which touches no data, and refuse to resume
    /// replication until the operator repairs the database. Resuming would be worse than refusing: the tables
    /// the refused drop removed would be silently skipped while the shared slot's `confirmed_flush_lsn`
    /// advances past their changes, so their data would be lost for good.
    ///
    /// In both cases the nested tables that survived the partial drop are not a consistent database until
    /// `startSynchronization` publishes the wrappers again, so user-facing lookups must not wrap them on the fly
    /// as in the ordinary startup window (see `tryGetTable` / `getTableForRead`). `handler_mutex` is held by the
    /// caller; taking `tables_mutex` inside it is the documented lock order.
    {
        std::lock_guard tables_lock(tables_mutex);
        partial_drop_recovery_in_progress = true;
    }

    if (!(*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_replication_slot].value.empty())
    {
        manual_repair_required = true;

        LOG_ERROR(log,
            "A refused DROP DATABASE has already removed some of the nested tables, and this database uses a "
            "user-managed replication slot `{}`, for which the missing tables cannot be reloaded automatically "
            "(a new snapshot cannot be exported from a slot this server does not manage, and the original "
            "`materialized_postgresql_snapshot` token is not guaranteed to be valid anymore). Replication will "
            "not be resumed, so that the changes of the removed tables are not skipped while the replication "
            "slot advances past them. Drop the database and recreate it with a freshly created replication slot "
            "and the snapshot exported with it",
            (*settings)[MaterializedPostgreSQLSetting::materialized_postgresql_replication_slot].value);
    }
    else
        is_attach = false;
}


void DatabaseMaterializedPostgreSQL::onDropDatabaseFailed(ContextPtr)
{
    /// Reached when a DROP DATABASE was refused (threw) after `beforeDropDatabase` returned successfully - most
    /// importantly when the generic drop path then failed to remove one of the nested tables (e.g. Keeper
    /// disappeared while a nested ReplicatedReplacingMergeTree was deleting its own Keeper metadata). By that
    /// point `beforeDropDatabase` has already deactivated the startup task and the generic drop path has already
    /// run `stopReplication`, so without this the database would stay mounted but permanently not consuming until
    /// a server restart, which violates the contract that a refused drop never leaves the database silently dead.
    /// This applies to both modes: the coordinated teardown ran in `beforeDropDatabase`, but the startup-task
    /// re-arm is needed for a plain database just as much. Recovery is idempotent, so a double call (a failure
    /// inside `beforeDropDatabase`, which recovers in its own catch, is also routed here) is harmless.
    std::lock_guard lock(handler_mutex);

    /// The interpreter calls this hook for any failed DROP DATABASE, including one that failed before
    /// `beforeDropDatabase` was reached (e.g. `DROP DATABASE ... IF EMPTY`, an access or validation error).
    /// Such an attempt has neither stopped anything nor removed a table, so there is nothing to recover - and
    /// recovering anyway would consume a `nested_table_removed_during_drop` left over from an earlier refused
    /// drop and needlessly re-persist the partial drop recovery marker.
    if (!drop_in_progress.exchange(false))
        return;

    /// The drop can also fail in `drop` itself - for example, the non-last coordinated replica's post-data
    /// teardown in `shutdownFinal` (`unregisterReplicaAndCheckLast` / `removeCoordinationNodes`) throws when
    /// Keeper is unavailable. `DatabaseCatalog::detachDatabase` has already called `shutdown` by then and
    /// reattaches this object, so `shutdown_called` is set although the server is not shutting down, and the
    /// recovery below would skip re-arming the startup task: the database would stay mounted, empty and not
    /// replicating until a server restart. Undo that shutdown. `DatabaseAtomic::shutdown` only shut down the
    /// tables, and none are left at that point (they had all been dropped before `drop` was called).
    if (shutdown_by_drop.exchange(false) && !DatabaseCatalog::instance().isShuttingDown())
        shutdown_called = false;

    /// `dropTable` writes the partial-drop recovery marker before it removes the first nested table. If that
    /// removal then failed without removing anything, the drop left every table in place, so the marker must
    /// not force a resnapshot after the next restart. Failing to remove it is not dangerous (it only forces
    /// an unnecessary resnapshot), so just log it.
    if (partial_drop_marker_written_by_drop.exchange(false) && !nested_table_removed_during_drop)
    {
        try
        {
            removePartialDropRecoveryMarker();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Could not remove the partial-drop recovery marker " + getPartialDropRecoveryMarkerPath()
                + " written by a refused DROP DATABASE that has not removed any nested table");
        }
    }

    recoverAfterRefusedDrop(/* force_resnapshot */ nested_table_removed_during_drop);
}


void DatabaseMaterializedPostgreSQL::drop(ContextPtr local_context)
{
    /// Reached after the generic DROP DATABASE path has already dropped the nested tables. In coordinated mode
    /// the last-replica decision (and, for the last replica, the removal of the shared coordination nodes) has
    /// already been made in `beforeDropDatabase`, while the nested tables still existed. `shutdownFinal` here is
    /// the authoritative post-data teardown: it removes this replica's registration for the non-last case (now
    /// that its nested tables are gone) and cleans up the shared PostgreSQL slot/publication for the last case;
    /// running it after `beforeDropDatabase` is idempotent. In non-coordinated mode this is the only teardown.
    std::lock_guard lock(handler_mutex);

    /// `replication_handler` may still be null here if the drop happened before the background startup task ever
    /// ran (attach/restart window; in coordinated mode `beforeDropDatabase` has already built it). The PostgreSQL
    /// publication and the logical replication slot exist independently of the handler object, so skipping the
    /// teardown would leak them in PostgreSQL after the database is gone (a leaked slot retains WAL and can
    /// exhaust `max_replication_slots`). Build the handler from the persisted settings, purely to run the final
    /// cleanup (constructing it does not connect to PostgreSQL or start replication).
    if (!replication_handler)
        replication_handler = makeReplicationHandler();
    replication_handler->shutdownFinal();

    DatabaseAtomic::drop(StorageMaterializedPostgreSQL::makeNestedTableContext(local_context));
}


DatabaseTablesIteratorPtr DatabaseMaterializedPostgreSQL::getTablesIterator(
    ContextPtr local_context, const DatabaseOnDisk::FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const
{
    /// Enumeration always exposes the physical nested ReplacingMergeTree tables, together with their
    /// Atomic UUIDs. Generic consumers of the iterator - `system.tables`, `system.parts`,
    /// `ServerAsynchronousMetrics`, backups - need the real MergeTree storages, and wrapping them
    /// here would make those tables lose their UUID and disappear from the parts and metrics views.
    ///
    /// Consumers that read the data through the iterator - `StorageMerge` - must not read the nested
    /// table directly, because that bypasses the `_sign = 1` filter and the forced `FINAL` and
    /// exposes stale and deleted row versions. They map every enumerated table through
    /// `getTableForRead` below, which hands out the same wrappers `tryGetTable` returns.
    return DatabaseAtomic::getTablesIterator(StorageMaterializedPostgreSQL::makeNestedTableContext(local_context), filter_by_table_name, skip_not_loaded);
}


std::vector<LightWeightTableDetails> DatabaseMaterializedPostgreSQL::getLightweightTablesIterator(
    ContextPtr local_context, const FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const
{
    auto result = DatabaseAtomic::getLightweightTablesIterator(local_context, filter_by_table_name, skip_not_loaded);

    /// The full iterator keeps exposing the nested tables for `system.tables`, `system.parts` and backups (see
    /// `getTablesIterator`), but the name-only listing is what users see as "the table exists". Hide a coordinated
    /// table there until this replica has caught up, by the same rule as `tryGetTable`. The availability check takes
    /// `tables_mutex`, so it runs after the base class has released its own mutex.
    if (!local_context->isInternalQuery() && isTableVisibilityGated())
        std::erase_if(result, [this](const LightWeightTableDetails & details) { return !isCoordinatedTableAvailable(details.name); });

    return result;
}


VectorWithMemoryTracking<String> DatabaseMaterializedPostgreSQL::getAllTableNames(ContextPtr local_context) const
{
    auto result = DatabaseAtomic::getAllTableNames(local_context);

    /// Do not suggest a coordinated table that user-facing lookups do not expose yet, see `getLightweightTablesIterator`.
    if (!local_context->isInternalQuery() && isTableVisibilityGated())
        std::erase_if(result, [this](const String & name) { return !isCoordinatedTableAvailable(name); });

    return result;
}


bool DatabaseMaterializedPostgreSQL::isTableVisibilityGated() const
{
    if (isCoordinated())
        return true;

    std::lock_guard lock(tables_mutex);
    return partial_drop_recovery_in_progress;
}


bool DatabaseMaterializedPostgreSQL::isTableHiddenFromUserAccess(const String & table_name) const
{
    if (isTableVisibilityGated())
        return !isCoordinatedTableAvailable(table_name);

    std::lock_guard lock(tables_mutex);
    if (isHiddenAfterStopReplication(table_name))
        return true;
    auto it = materialized_tables.find(table_name);
    return it != materialized_tables.end() && !it->second->as<StorageMaterializedPostgreSQL>()->hasNested();
}


StoragePtr DatabaseMaterializedPostgreSQL::tryGetPublishedWrapper(const String & table_name) const
{
    std::lock_guard lock(tables_mutex);
    auto it = materialized_tables.find(table_name);
    if (it == materialized_tables.end())
        return {};
    return it->second;
}


bool DatabaseMaterializedPostgreSQL::isHiddenAfterStopReplication(const String & table_name) const
{
    return materialized_tables.empty() && replication_stopped
        && (all_tables_unavailable_after_stop || tables_unavailable_after_stop.contains(table_name));
}


bool DatabaseMaterializedPostgreSQL::isCoordinatedTableAvailable(const String & table_name) const
{
    std::lock_guard lock(tables_mutex);

    /// After `stopReplication` user-facing access falls back to the nested tables; before `startSynchronization`
    /// has published the wrappers a coordinated table stays invisible (see tryGetTable). A table that did not hold a
    /// consistent snapshot when replication stopped stays invisible as well.
    if (materialized_tables.empty())
        return replication_stopped && !isHiddenAfterStopReplication(table_name);

    auto it = materialized_tables.find(table_name);
    return it != materialized_tables.end() && it->second->as<StorageMaterializedPostgreSQL>()->hasNested();
}


Exception DatabaseMaterializedPostgreSQL::makeCoordinatedTableNotAvailableException(const String & table_name) const
{
    if (!isCoordinated())
        return Exception(ErrorCodes::UNKNOWN_TABLE,
            "Table {}.{} is not available: its nested table does not hold a consistent snapshot of the PostgreSQL table "
            "yet (the initial synchronization or a reload is in progress, or the database is recovering from a "
            "partially applied DROP DATABASE). Failing closed instead of reading stale or partial data. Retry the query "
            "once the table is available",
            backQuoteIfNeed(getDatabaseName()), backQuoteIfNeed(table_name));

    return Exception(ErrorCodes::UNKNOWN_TABLE,
        "Table {}.{} is not available yet: this replica of the coordinated MaterializedPostgreSQL setup has not "
        "caught up with its initial snapshot. Failing closed instead of reading a partial result. Retry the query "
        "once the table is available",
        backQuoteIfNeed(getDatabaseName()), backQuoteIfNeed(table_name));
}


StoragePtr DatabaseMaterializedPostgreSQL::getTableForRead(const String & table_name, const StoragePtr & table, ContextPtr local_context) const
{
    /// Internal queries (replication machinery, DDL, backups) work on the nested tables directly.
    if (!table || local_context->isInternalQuery())
        return table;

    /// Everything that touches `materialized_tables`, including the emptiness check, has to happen
    /// under `tables_mutex`: `stopReplication` clears the map and destroys the wrappers, so both the
    /// lookup and the `hasNested` call on a stored pointer would otherwise race with it.
    bool fail_closed = false;
    {
        std::lock_guard lock(tables_mutex);

        if (!materialized_tables.empty())
        {
            auto it = materialized_tables.find(table_name);

            /// A table is considered to exist once its nested table holds the initial snapshot (see tryGetTable).
            if (it != materialized_tables.end() && it->second->as<StorageMaterializedPostgreSQL>()->hasNested())
                return it->second;

            /// The nested table of a replicated table exists, but it does not hold a consistent snapshot: in
            /// coordinated mode this replica has not caught up with the initial snapshot yet, and in any mode
            /// the table may still be loading or be cleared for a reload (e.g. by the create-style startup that
            /// finishes the recovery from a partially applied `DROP DATABASE`), see tryGetTable. The callers
            /// (`StorageMerge`) skip a table for which this method returns nothing, so a read over the database
            /// would silently return a partial result. Fail closed instead.
            /// The exception is thrown after `tables_mutex` is released, because building its message takes the
            /// base class mutex (see the lock order note on `materialized_tables`).
            if (it == materialized_tables.end())
            {
                /// The table is not replicated - it is not visible to user-facing lookups either, see tryGetTable.
                return StoragePtr{};
            }
            fail_closed = true;
        }
        else if (isHiddenAfterStopReplication(table_name))
        {
            /// The table did not hold a consistent snapshot when replication stopped, see tryGetTable.
            fail_closed = true;
        }
        else if (replication_stopped)
        {
            /// After `stopReplication` (server shutdown or `DROP DATABASE`) user-facing access
            /// legitimately falls back to the nested tables, see tryGetTable.
            return table;
        }
        else
            fail_closed = partial_drop_recovery_in_progress;
    }

    /// Either the coordinated table found above is not available yet, or this is the startup window, in which
    /// a coordinated table stays invisible (see tryGetTable), or the database is recovering from a partially
    /// applied `DROP DATABASE` and its nested tables are stale. Fail closed in all cases, for the reason above.
    if (isCoordinated() || fail_closed)
        throw makeCoordinatedTableNotAvailableException(table_name);

    /// Startup window: the map is empty because `startSynchronization` has not published the wrappers
    /// yet (see tryGetTable), so wrap the nested table on the fly. If `startSynchronization` publishes
    /// the wrappers concurrently, the wrapper built here is equivalent to the published one - including
    /// the coordinated flag, which the storage-level DDL guards check (see tryGetTable).
    auto wrapper = std::make_shared<StorageMaterializedPostgreSQL>(table, getContext(), remote_database_name, table_name);
    wrapper->setCoordinated(isCoordinated());
    if (isReplicationReady())
        wrapper->setDatabaseReplicationReady();
    return wrapper;
}


std::vector<std::pair<ASTPtr, StoragePtr>>
DatabaseMaterializedPostgreSQL::getTablesForBackup(const FilterByNameFunction & filter, const ContextPtr & local_context) const
{
    /// Fail closed instead of silently producing a partial backup. The base implementation enumerates tables
    /// through `getTablesIterator`, which (in the nested context) only sees the already-created nested
    /// ReplacingMergeTree tables. A table that this database is configured to replicate but whose nested table
    /// has not been created yet - its initial snapshot from PostgreSQL is still in progress or failed, e.g. the
    /// PostgreSQL table has no primary key and no replica identity index - would therefore be omitted from the
    /// backup without any error. Refuse the whole backup in that case, mirroring the fail-closed check in
    /// `StorageMaterializedPostgreSQL::backupData`, which the database backup path bypasses because it backs up
    /// the nested tables directly rather than the `StorageMaterializedPostgreSQL` wrappers.
    {
        std::lock_guard lock(tables_mutex);

        /// `startupDatabaseAsync` only *schedules* the background synchronization task, and `waitDatabaseStarted`
        /// returns as soon as that scheduling job has run - not once `startSynchronization` has actually populated
        /// `materialized_tables`. So right after `CREATE DATABASE` or a server restart - in particular for the
        /// whole time the initial `fetchRequiredTables` call to PostgreSQL is in flight, or while synchronization
        /// is failing and retrying - this method can run with an empty map, before any wrapper (and possibly any
        /// nested table) exists. Backing up in that window would fall through to `DatabaseAtomic::getTablesForBackup`
        /// and silently produce an empty or partial database backup. A database that finished starting up always
        /// has at least one table (`startSynchronization` refuses an empty tables list), so an empty map here means
        /// synchronization has not populated it yet: fail closed.
        if (materialized_tables.empty())
            throw Exception(
                ErrorCodes::CANNOT_BACKUP_TABLE,
                "Cannot back up database {}: it has not finished its initial synchronization from PostgreSQL yet "
                "(the list of replicated tables has not been populated - the database may have just been created, "
                "the server may have just restarted, or synchronization may be failing and retrying). Failing "
                "closed instead of producing an empty or partial database backup. Retry the backup once "
                "synchronization has populated the tables.",
                getDatabaseName());

        for (const auto & [table_name, storage] : materialized_tables)
        {
            if (filter && !filter(table_name))
                continue;

            if (!storage->as<StorageMaterializedPostgreSQL>()->hasNested())
                throw Exception(
                    ErrorCodes::CANNOT_BACKUP_TABLE,
                    "Cannot back up table {}: its nested ReplacingMergeTree table does not exist (the table may not "
                    "have finished its initial synchronization from PostgreSQL yet). Failing closed instead of "
                    "producing a partial database backup that silently omits this table.",
                    storage->getStorageID().getNameForLogs());
        }

        for (const auto & table_name : unmaterialized_published_tables)
        {
            if (filter && !filter(table_name))
                continue;

            throw Exception(
                ErrorCodes::CANNOT_BACKUP_TABLE,
                "Cannot back up table {}.{}: it is in the publication, but it is not replicated, because its nested "
                "ReplacingMergeTree table does not exist (for example, its initial snapshot from PostgreSQL has failed). "
                "Failing closed instead of producing a partial database backup that silently omits this table. "
                "Run `ATTACH TABLE` to replicate it.",
                backQuoteIfNeed(getDatabaseName()), backQuoteIfNeed(table_name));
        }
    }

    auto tables = DatabaseAtomic::getTablesForBackup(filter, local_context);

    /// In coordinated mode the nested tables are `ReplicatedReplacingMergeTree` / `SharedReplacingMergeTree`
    /// whose first two arguments are the literal Keeper path and replica name of the live setup. Backing up that
    /// definition as is would make a restore under another name fail with `REPLICA_ALREADY_EXISTS` while that
    /// replica exists, or silently join the live shared tree once it was dropped, instead of producing an
    /// independent copy of the backed up data. So the backup stores the plain `ReplacingMergeTree` definition,
    /// the same one a non-coordinated database has.
    for (auto & [create_query_ptr, storage] : tables)
    {
        const auto * create = create_query_ptr ? create_query_ptr->as<ASTCreateQuery>() : nullptr;
        if (!create || !create->storage || !create->storage->engine)
            continue;

        const auto & engine = *create->storage->engine;
        if ((engine.name != "ReplicatedReplacingMergeTree" && engine.name != "SharedReplacingMergeTree")
            || !engine.arguments || engine.arguments->children.size() < 2
            || !engine.arguments->children[0]->as<ASTLiteral>() || !engine.arguments->children[1]->as<ASTLiteral>())
            continue;

        auto independent_create = create_query_ptr->clone();
        auto & independent_engine = *independent_create->as<ASTCreateQuery &>().storage->engine;
        independent_engine.name = "ReplacingMergeTree";
        auto & arguments = independent_engine.arguments->children;
        arguments.erase(arguments.begin(), arguments.begin() + 2);
        create_query_ptr = std::move(independent_create);
    }

    return tables;
}

void registerDatabaseMaterializedPostgreSQL(DatabaseFactory & factory);
void registerDatabaseMaterializedPostgreSQL(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args)
    {
        auto * engine_define = args.create_query.storage;
        const ASTFunction * engine = engine_define->engine;

        if (!engine->arguments)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Engine `MaterializedPostgreSQL` must have arguments");

        ASTs & engine_args = engine->arguments->children;
        const String & engine_name = engine_define->engine->name;

        StoragePostgreSQL::Configuration configuration;

        if (!engine->arguments)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Engine `{}` must have arguments", engine_name);

        if (auto named_collection = tryGetNamedCollectionWithOverrides(engine_args, args.context, mysqlPostgreSQLSecretArguments(3)))
        {
            /// The `PostgreSQLSettings` are not passed: this engine does not use a connection pool,
            /// so the `postgresql_*` pool settings are rejected instead of being silently ignored.
            configuration = StoragePostgreSQL::processNamedCollectionResult(
                *named_collection, /*storage_settings=*/ nullptr, args.context,
                globCaller(fmt::format("Database engine '{}'", engine_name)), /*require_table=*/ false);
        }
        else
        {
            /// The TLS/SSL parameters are trailing `key = value` arguments; the copy keeps them in
            /// the stored `CREATE DATABASE` query, where they are masked when it is formatted.
            ASTs positional_arguments = engine_args;
            configuration.ssl = StoragePostgreSQL::extractSSLParamsFromArguments(positional_arguments, args.context);

            if (positional_arguments.size() != 4)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "MaterializedPostgreSQL Database require `host:port`, `database_name`, `username`, `password` "
                                "(optionally followed by sslmode = '...', sslrootcert_pem = '...', "
                                "sslcert_pem = '...', sslkey_pem = '...').");

            for (auto & positional_argument : positional_arguments)
                positional_argument = evaluateConstantExpressionOrIdentifierAsLiteral(positional_argument, args.context);

            auto parsed_host_port = parseAddress(safeGetLiteralValue<String>(positional_arguments[0], engine_name), 5432);

            configuration.host = parsed_host_port.first;
            configuration.port = parsed_host_port.second;
            configuration.addresses = {std::make_pair(configuration.host, configuration.port)};
            configuration.database = safeGetLiteralValue<String>(positional_arguments[1], engine_name);
            configuration.username = safeGetLiteralValue<String>(positional_arguments[2], engine_name);
            configuration.password = safeGetLiteralValue<String>(positional_arguments[3], engine_name);
        }

        /// The server's own replay of stored metadata (server startup, the same distinction
        /// `DatabaseDataLake` uses) must keep loading whatever definition was already persisted:
        /// startup rebuilds every database from persisted metadata with an ATTACH query and
        /// `loadMetadata` aborts on the first exception, so a validation added after the database
        /// was created must not turn its stored definition into a server that cannot boot.
        /// The loader flag, not `internal`, is the discriminator: wrappers such as `PARALLEL WITH`
        /// run user statements as internal ones, and those must stay fail-closed.
        const bool is_internal_metadata_replay = args.is_metadata_replay && expectsExistingState(args.mode);

        /// `InterpreterCreateQuery` enforces the experimental opt-in only for `CREATE DATABASE`
        /// (it skips the check for every `ATTACH`, so that a database created earlier keeps loading
        /// after the setting is turned off). A user `ATTACH DATABASE ... ENGINE =
        /// MaterializedPostgreSQL(...)` that spells out the full definition does not replay anything
        /// though - it instantiates a brand new experimental database - so without the check here it
        /// would be a plain bypass of the opt-in. Enforce it on exactly the paths that are treated as
        /// fresh user input below (an internal metadata replay and the short `ATTACH DATABASE name`
        /// syntax stay exempt). That is exactly `ATTACH_FULL_DEFINITION`: a fresh definition that
        /// expects existing state.
        if (isFreshDefinition(args.mode) && expectsExistingState(args.mode) && !is_internal_metadata_replay
            && !args.context->getSettingsRef()[Setting::enable_database_materialized_postgresql])
            throw Exception(ErrorCodes::UNKNOWN_DATABASE_ENGINE,
                            "MaterializedPostgreSQL is an experimental database engine. "
                            "Enable setting `enable_database_materialized_postgresql` to use it");

        /// A named collection may specify the endpoint as `addresses_expr`, which fills only
        /// `configuration.addresses` and leaves `host` / `port` empty, while the connection string
        /// below is built from `host` / `port`. This engine keeps a single replication connection,
        /// so exactly one address is accepted; canonicalize it back into `host` / `port`.
        if (configuration.host.empty())
        {
            if (configuration.addresses.size() == 1)
            {
                configuration.host = configuration.addresses.front().first;
                configuration.port = configuration.addresses.front().second;
            }
            else if (!is_internal_metadata_replay)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Engine `{}` requires a single `host:port` address, but `addresses_expr` defines {} addresses",
                                engine_name, configuration.addresses.size());
            }
            /// On a replay a legacy multi-address definition keeps its historical behavior: it could
            /// be created before this validation existed (replication starts asynchronously, so the
            /// broken connection string never aborted the CREATE), and the database must keep loading
            /// with replication failing and retrying in the background rather than abort startup.
        }

        /// Enforce the server's outbound-host policy, exactly like the table engine and the table
        /// function do in `StoragePostgreSQL::getConfiguration`: a user must not be able to open a
        /// long-lived replication connection to a host that `remote_url_allow_hosts` forbids elsewhere.
        /// Skip it only for the server's own metadata replay: enforcing the policy there would turn one
        /// database created before the whitelist was tightened into a server that cannot boot.
        /// A user-issued `ATTACH DATABASE` is not a replay and stays fail-closed, otherwise it
        /// would be a direct bypass of the policy.
        if (!is_internal_metadata_replay)
        {
            for (const auto & address : configuration.addresses)
                args.context->getRemoteHostFilter().checkHostAndPort(address.first, toString(address.second));
        }

        auto postgresql_replica_settings = std::make_unique<MaterializedPostgreSQLSettings>();
        if (engine_define->settings)
            postgresql_replica_settings->loadFromQuery(*engine_define);

        /// A definition stored by an older version, which did not check it, must still be loaded.
        if (!is_internal_metadata_replay && isFreshDefinition(args.mode))
            postgresql_replica_settings->checkConsistencyForFreshDefinition();

        auto connection_info = postgres::formatConnectionString(
            configuration.database,
            configuration.host,
            configuration.port,
            configuration.username,
            configuration.password,
            args.context->getSettingsRef()[Setting::postgresql_connection_attempt_timeout],
            configuration.ssl);

        /// The coordination validator is skipped only when an already-persisted definition is replayed:
        /// an internal metadata replay (server startup / restore) and the short attach syntax
        /// (`ATTACH DATABASE name`, which re-reads the stored definition). Those were validated when they
        /// were created, and re-validating them here could turn a later server-side change (for example a
        /// macro edit) into a database that cannot load. A user `ATTACH DATABASE ... ENGINE =
        /// MaterializedPostgreSQL(...)` with a full definition is fresh user input, exactly like a CREATE,
        /// and stays fail-closed: nothing re-validates the definition later, so letting it through would
        /// accept the very combinations the validator exists to reject (a coordinated keeper path with a
        /// plain `ReplacingMergeTree` nested engine, a user-managed slot or snapshot, a per-replica macro
        /// in the shared path, and so on).
        if (!is_internal_metadata_replay && !args.create_query.attach_short_syntax)
        {
            /// `{uuid}` in the coordination path is only safe when every replica ends up with the same
            /// UUID, which is the case exactly when the DDL carries it: an ON CLUSTER query, or an
            /// explicit `UUID '...'` clause. Otherwise each server generates its own UUID. This mirrors
            /// how `TableZnodeInfo::resolve` decides whether a ReplicatedMergeTree path may use `{uuid}`.
            const bool allow_uuid_macro = args.context->isDDLOrOnClusterInternal() || args.create_query.has_uuid;
            validateMaterializedPostgreSQLCoordinationSettings(
                *postgresql_replica_settings, args.context, args.database_name, args.uuid,
                configuration.database, /* postgres_table */ "", args.create_query.table_overrides, allow_uuid_macro);
        }

        return std::make_shared<DatabaseMaterializedPostgreSQL>(
            args.context, args.metadata_path, args.uuid, args.create_query.attach, // STYLE_CHECK_ALLOW_ATTACH_FLAG
            args.database_name, configuration.database, connection_info,
            std::move(postgresql_replica_settings),
            args.create_query.table_overrides ? args.create_query.table_overrides->clone() : nullptr);
    };
    factory.registerDatabase("MaterializedPostgreSQL", create_fn, mysqlPostgreSQLSecretArguments(3), {
        .supports_arguments = true,
        .supports_settings = true,
        .supports_table_overrides = true,
        .is_external = true,
        .source_access_type = AccessTypeObjects::Source::POSTGRES,
        .named_collection_argument = true,
        .has_builtin_setting_fn = MaterializedPostgreSQLSettings::hasBuiltin,
    }, Documentation{
        .description = R"DOCS_MD(
# MaterializedPostgreSQL

<ExperimentalBadge/>
<CloudNotSupportedBadge/>

<Note>
ClickHouse Cloud users are recommended to use [ClickPipes](/integrations/clickpipes/home) for PostgreSQL replication to ClickHouse. This natively supports high-performance Change Data Capture (CDC) for PostgreSQL.
</Note>

Creates a ClickHouse database with tables from PostgreSQL database. Firstly, database with engine `MaterializedPostgreSQL` creates a snapshot of PostgreSQL database and loads required tables. Required tables can include any subset of tables from any subset of schemas from specified database. Along with the snapshot database engine acquires LSN and once initial dump of tables is performed - it starts pulling updates from WAL. After database is created, newly added tables to PostgreSQL database are not automatically added to replication. They have to be added manually with `ATTACH TABLE db.table` query.

Replication is implemented with PostgreSQL Logical Replication Protocol, which does not allow to replicate DDL, but allows to know whether replication breaking changes happened (column type changes, adding/removing columns). Such changes are detected and according tables stop receiving updates. In a non-coordinated setup, use `DETACH TABLE ... PERMANENTLY` and `ATTACH TABLE` to reload the table completely. In a coordinated setup, individual table changes are unsupported because they would affect only one replica; reconcile the PostgreSQL schema and recreate the database instead. If DDL does not break replication (for example, renaming a column) table will still receive updates (insertion is done by position).

<Note>
This database engine is experimental. To use it, set `enable_database_materialized_postgresql` to 1 in your configuration files or by using the `SET` command:
```sql
SET enable_database_materialized_postgresql=1
```
The setting is required for every fresh database definition: for `CREATE DATABASE`, and also for an `ATTACH DATABASE` that spells out the full engine definition. Only replaying an already-persisted definition - server startup, and the short `ATTACH DATABASE name` syntax - does not need it, so a database created earlier keeps loading after the setting has been turned off.
</Note>

## Creating a database {#creating-a-database}

```sql
CREATE DATABASE [IF NOT EXISTS] db_name [ON CLUSTER cluster]
ENGINE = MaterializedPostgreSQL('host:port', 'database', 'user', 'password') [SETTINGS ...]
```

**Engine Parameters**

- `host:port` — PostgreSQL server endpoint.
- `database` — PostgreSQL database name.
- `user` — PostgreSQL user.
- `password` — User password.

## Example of use {#example-of-use}

```sql
CREATE DATABASE postgres_db
ENGINE = MaterializedPostgreSQL('postgres1:5432', 'postgres_database', 'postgres_user', 'postgres_password');

SHOW TABLES FROM postgres_db;

┌─name───┐
│ table1 │
└────────┘

SELECT * FROM postgres_db.postgres_table;
```

## Dynamically adding new tables to replication {#dynamically-adding-table-to-replication}

After `MaterializedPostgreSQL` database is created, it does not automatically detect new tables in according PostgreSQL database. Such tables can be added manually:

```sql
ATTACH TABLE postgres_database.new_table;
```

An `ATTACH TABLE` becomes durable only once the table has really joined the publication and the running replication: on failure the table, its entry in [`materialized_postgresql_tables_list`](#materialized-postgresql-tables-list) and the nested table created for it are removed together, so a failed attach can simply be retried. If the nested table cannot be removed either (for example a disk error), the table is deliberately left attached instead of becoming an invisible leftover that every retry would collide with; remove it with `DETACH TABLE ... PERMANENTLY` (see below) and retry the attach.

<Warning>
Before version 22.1, adding a table to replication left a non-removed temporary replication slot (named `{db_name}_ch_replication_slot_tmp`). If attaching tables in ClickHouse version before 22.1, make sure to delete it manually (`SELECT pg_drop_replication_slot('{db_name}_ch_replication_slot_tmp')`). Otherwise disk usage will grow. This issue is fixed in 22.1.
</Warning>

## Dynamically removing tables from replication {#dynamically-removing-table-from-replication}

It is possible to remove specific tables from replication:

```sql
DETACH TABLE postgres_database.table_to_remove PERMANENTLY;
```

`DROP TABLE` of an individual table is not supported for a `MaterializedPostgreSQL` database: it would remove only the local nested table, while the table remains in the persisted [`materialized_postgresql_tables_list`](#materialized-postgresql-tables-list) and in the PostgreSQL publication, so its replication would silently stop. Use `DETACH TABLE ... PERMANENTLY` as shown above, which also removes the table from the tables list and the publication.

Detaching the last replicated table is rejected: it would persist an empty [`materialized_postgresql_tables_list`](#materialized-postgresql-tables-list), and an empty list does not mean "replicate no tables" - it makes the table set be re-derived from the current PostgreSQL schema on the next startup, so the detach would not stick. Drop the database instead.

`RENAME TABLE` and `EXCHANGE TABLES` are not supported for a `MaterializedPostgreSQL` database: the name of a replicated table mirrors the name of the PostgreSQL table it replicates, and renaming only the local table would leave the replication state (including the persisted [`materialized_postgresql_tables_list`](#materialized-postgresql-tables-list)) pointing at the original name. A database-wide truncate (`TRUNCATE DATABASE` / `TRUNCATE ALL TABLES FROM`) is not supported either: it would delete the local copy of the replicated data while replication continues from the current position in PostgreSQL, so the deleted rows would never be reloaded. Recreate the database to reload it from a fresh snapshot instead.

In coordinated mode (see [`materialized_postgresql_keeper_path`](#materialized-postgresql-keeper-path)) adding and removing individual tables is not supported at all, because it would change only the local replica; recreate the database with an updated table list instead.

## PostgreSQL schema {#schema}

PostgreSQL [schema](https://www.postgresql.org/docs/9.1/ddl-schemas.html) can be configured in 3 ways (starting from version 21.12).

1. One schema for one `MaterializedPostgreSQL` database engine. Requires to use setting `materialized_postgresql_schema`.
Tables are accessed via table name only:

```sql
CREATE DATABASE postgres_database
ENGINE = MaterializedPostgreSQL('postgres1:5432', 'postgres_database', 'postgres_user', 'postgres_password')
SETTINGS materialized_postgresql_schema = 'postgres_schema';

SELECT * FROM postgres_database.table1;
```

2. Any number of schemas with specified set of tables for one `MaterializedPostgreSQL` database engine. Requires to use setting `materialized_postgresql_tables_list`. Each table is written along with its schema.
Tables are accessed via schema name and table name at the same time:

```sql
CREATE DATABASE database1
ENGINE = MaterializedPostgreSQL('postgres1:5432', 'postgres_database', 'postgres_user', 'postgres_password')
SETTINGS materialized_postgresql_tables_list = 'schema1.table1,schema2.table2,schema1.table3',
         materialized_postgresql_tables_list_with_schema = 1;

SELECT * FROM database1.`schema1.table1`;
SELECT * FROM database1.`schema2.table2`;
```

But in this case all tables in `materialized_postgresql_tables_list` must be written with its schema name.
Requires `materialized_postgresql_tables_list_with_schema = 1`.

Warning: for this case dots in table name are not allowed.

3. Any number of schemas with full set of tables for one `MaterializedPostgreSQL` database engine. Requires to use setting `materialized_postgresql_schema_list`.

```sql
CREATE DATABASE database1
ENGINE = MaterializedPostgreSQL('postgres1:5432', 'postgres_database', 'postgres_user', 'postgres_password')
SETTINGS materialized_postgresql_schema_list = 'schema1,schema2,schema3';

SELECT * FROM database1.`schema1.table1`;
SELECT * FROM database1.`schema1.table2`;
SELECT * FROM database1.`schema2.table2`;
```

Warning: for this case dots in table name are not allowed.

## Requirements {#requirements}

1. The [wal_level](https://www.postgresql.org/docs/current/runtime-config-wal.html) setting must have a value `logical` and `max_replication_slots` parameter must have a value at least `2` in the PostgreSQL config file.

2. Each replicated table must have one of the following [replica identity](https://www.postgresql.org/docs/10/sql-altertable.html#SQL-CREATETABLE-REPLICA-IDENTITY):

- primary key (by default)

- index

```bash
postgres# CREATE TABLE postgres_table (a Integer NOT NULL, b Integer, c Integer NOT NULL, d Integer, e Integer NOT NULL);
postgres# CREATE unique INDEX postgres_table_index on postgres_table(a, c, e);
postgres# ALTER TABLE postgres_table REPLICA IDENTITY USING INDEX postgres_table_index;
```

The primary key is always checked first. If it is absent, then the index, defined as replica identity index, is checked.
If the index is used as a replica identity, there has to be only one such index in a table.
You can check what type is used for a specific table with the following command:

```bash
postgres# SELECT CASE relreplident
          WHEN 'd' THEN 'default'
          WHEN 'n' THEN 'nothing'
          WHEN 'f' THEN 'full'
          WHEN 'i' THEN 'index'
       END AS replica_identity
FROM pg_class
WHERE oid = 'postgres_table'::regclass;
```

<Note>
[**TOAST**](https://www.postgresql.org/docs/current/storage-toast.html) values are replicated. When PostgreSQL sends an unchanged TOAST reference during an update, the existing value is preserved. An unchanged TOAST replica identity column requires PostgreSQL to send an old key tuple, otherwise the row cannot be identified.
</Note>

## Settings {#settings}

### `materialized_postgresql_tables_list` {#materialized-postgresql-tables-list}

Sets a comma-separated list of PostgreSQL database tables, which will be replicated via [MaterializedPostgreSQL](/reference/engines/database-engines/materialized-postgresql) database engine.

Each table can have subset of replicated columns in brackets. If subset of columns is omitted, then all columns for table will be replicated.

```sql
materialized_postgresql_tables_list = 'table1(co1, col2),table2,table3(co3, col5, col7)
```

Default value: empty list — means whole PostgreSQL database will be replicated.

### `materialized_postgresql_schema` {#materialized-postgresql-schema}

Default value: empty string. (Default schema is used)

### `materialized_postgresql_schema_list` {#materialized-postgresql-schema-list}

Default value: empty list. (Default schema is used)

### `materialized_postgresql_max_block_size` {#materialized-postgresql-max-block-size}

Sets the number of rows collected in memory before flushing data into PostgreSQL database table.

Possible values:

- Positive integer.

Default value: `65536`.

### `materialized_postgresql_replication_slot` {#materialized-postgresql-replication-slot}

A user-created replication slot. Must be used together with `materialized_postgresql_snapshot`.
Cannot be used together with `materialized_postgresql_use_unique_replication_consumer_identifier`.

### `materialized_postgresql_snapshot` {#materialized-postgresql-snapshot}

A text string identifying a snapshot, from which [initial dump of PostgreSQL tables](/reference/engines/database-engines/materialized-postgresql) will be performed. Must be used together with `materialized_postgresql_replication_slot`.

```sql
CREATE DATABASE database1
ENGINE = MaterializedPostgreSQL('postgres1:5432', 'postgres_database', 'postgres_user', 'postgres_password')
SETTINGS materialized_postgresql_tables_list = 'table1,table2,table3';

SELECT * FROM database1.table1;
```

The settings can be changed, if necessary, using a DDL query. But it is impossible to change the setting `materialized_postgresql_tables_list`. To update the list of tables in this setting use the `ATTACH TABLE` query.

```sql
ALTER DATABASE postgres_database MODIFY SETTING materialized_postgresql_max_block_size = <new_size>;
```

In coordinated mode the query is also accepted on a standby replica (which has no active consumer) - including a former active worker that has been demoted back to standby: the new value is applied when that replica later becomes the active worker.

### `materialized_postgresql_use_unique_replication_consumer_identifier` {#materialized_postgresql_use_unique_replication_consumer_identifier}

Use a unique replication consumer identifier for replication. Default: `0`.
If set to `1`, allows to setup several `MaterializedPostgreSQL` tables pointing to the same `PostgreSQL` table.
Cannot be used together with `materialized_postgresql_replication_slot`: a user-managed replication slot has a single fixed name and cannot be unique per consumer. Such a combination is rejected on `CREATE` and on `ATTACH` with a full definition, but a database or table that was already created with it can still be loaded.

### `materialized_postgresql_use_extended_date_and_time_types` {#materialized-postgresql-use-extended-date-and-time-types}

Map the PostgreSQL `date` and `timestamp`/`timestamptz` types to ClickHouse `Date32` and `DateTime64`, which cover the wider value range of the PostgreSQL types. Default: `1`.
If set to `0`, the narrower `Date` and `DateTime` types are used instead (values outside their range or with sub-second precision are not representable).

This setting only controls the column types chosen by type inference when the nested tables are created, so it must be specified at `CREATE DATABASE` time. It cannot be changed afterwards with `ALTER DATABASE ... MODIFY SETTING` (the already created nested tables keep their fixed column types, and such a change is rejected); recreate the database to change it. It is not applicable to the `MaterializedPostgreSQL` table engine, where the column types are declared explicitly.

### `materialized_postgresql_table_engine` {#materialized-postgresql-table-engine}

Engine used for the nested tables that the engine creates. One of `ReplacingMergeTree` (default), `ReplicatedReplacingMergeTree`, `SharedReplacingMergeTree`. The replicated and shared variants require [`materialized_postgresql_keeper_path`](#materialized-postgresql-keeper-path) to be set, which enables cross-replica coordination of the replication slot. `SharedReplacingMergeTree` is only available in ClickHouse Cloud.

It must be specified at `CREATE` time (it determines how the nested tables are created and cannot be changed afterwards).

### `materialized_postgresql_keeper_path` {#materialized-postgresql-keeper-path}

Keeper (or ZooKeeper) path used to coordinate the PostgreSQL logical replication slot across ClickHouse replicas. Default: empty (coordination disabled).

When set, coordination is enabled: exactly one replica (the "active worker") consumes the replication slot at a time, and the others stand by and take over automatically when it becomes unavailable. This is what makes it safe to use a replicated/shared nested table engine for high availability - a PostgreSQL logical replication slot allows only one active consumer, so without coordination two replicas would race and lose changes. The active worker is elected with an ephemeral node in Keeper (similar to `S3Queue`, the Keeper-coordinated `Kafka` engine, and refreshable materialized views), so failover happens once the previous worker's Keeper session ends. A graceful stop of the active worker (`DETACH DATABASE`, a non-last `DROP DATABASE`, server shutdown) releases the leader node explicitly and confirms the removal in Keeper - the node lives under the server's shared Keeper session, which outlives the database - so a peer takes over promptly instead of staying on standby for as long as that session lives. On every replica, including the active worker after a restart, a table becomes visible to queries (and is included in `BACKUP`) only once the initial snapshot is complete and that replica has fetched it, so a replica never serves an empty or partially replicated snapshot.

The path supports the `{uuid}` and `{shard}` macros. It **must resolve to the same value on every participating replica** (it is both the coordination namespace and the root of the shared nested tables), so a per-replica or per-server macro such as `{replica}` or `{server_uuid}` is **rejected at `CREATE` time** - including when it is reached indirectly through a config macro that expands to one - because it would place each replica on a disjoint Keeper subtree. Put the per-replica part in [`materialized_postgresql_replica_name`](#materialized-postgresql-replica-name) instead. A misspelled or unsupported macro in this path or in `materialized_postgresql_replica_name` is also rejected at `CREATE` time (both settings are macro-expanded during validation exactly as the replication handler expands them later), instead of surfacing only in the background startup task. The `{uuid}` macro is accepted only when the UUID is guaranteed to be identical on every replica - an `ON CLUSTER` query, a table inside a `Replicated` database, or an explicit `UUID '...'` clause in the `CREATE` query. A plain `CREATE` generates its own UUID on every server, so `{uuid}` is **rejected at `CREATE` time** there: the replicas would not only sit on disjoint Keeper subtrees, they would still contend for the same PostgreSQL replication slot and publication (their names are derived from the PostgreSQL source, not from the keeper path), each believing it is the only active worker, and WAL could be lost. It cannot be combined with [`materialized_postgresql_use_unique_replication_consumer_identifier`](#materialized_postgresql_use_unique_replication_consumer_identifier), because coordination relies on a single shared replication slot. For the same reason it cannot be combined with a user-managed [`materialized_postgresql_replication_slot`](#materialized-postgresql-replication-slot) or [`materialized_postgresql_snapshot`](#materialized-postgresql-snapshot): coordination owns the shared slot and must be able to drop and recreate it (re-exporting a fresh snapshot) if the active worker dies before the initial snapshot completes, which is impossible for a slot it does not manage. It also requires [`materialized_postgresql_table_engine`](#materialized-postgresql-table-engine) to be set to `ReplicatedReplacingMergeTree` or `SharedReplacingMergeTree`: with a plain `ReplacingMergeTree` the standby replicas would hold no data, so a takeover would lose every row replicated before the failover. Coordination stores its leader/replica/snapshot nodes in Keeper and the nested tables are replicated, so Keeper (or ZooKeeper) must be configured on the server; a coordinated `CREATE DATABASE` on a server with no Keeper is rejected at `CREATE` time rather than left retrying in the background. All of this validation also applies to a user `ATTACH DATABASE` that spells out the full engine definition - it is fresh user input, exactly like a `CREATE`; only replaying an already-persisted definition (server startup, and the short `ATTACH DATABASE name` syntax, which re-reads the stored definition) is exempt.

Only the active worker loads the initial snapshot; the other replicas receive the data (both the snapshot and ongoing changes) through ClickHouse replication of the shared replicated nested tables. A durable snapshot marker in Keeper records that the initial snapshot loaded every table: a new active worker resumes from the slot's confirmed position only when the marker exists, and otherwise clears the nested tables and redoes the snapshot from scratch. The marker is fenced on the live leadership session - a worker whose Keeper session expires mid-snapshot aborts instead of publishing the marker or starting a consumer, so a deposed worker can never mask its successor's replacement snapshot with a stale marker. The redo of the snapshot is fenced the same way: a worker whose leadership session is no longer alive aborts before truncating the nested tables and before dropping or recreating the shared slot, so a deposed worker cannot wipe the tables its successor has already reloaded or discard the slot the successor just created. An active worker whose startup fails before its consumer is running (for example, the snapshot of any of the tables cannot be loaded) aborts the whole attempt - it never starts a consumer that would advance the shared replication slot while skipping the tables whose snapshot failed - and releases the leadership instead of retrying while holding it, so a healthy replica can take over and redo the full snapshot. If that release cannot be confirmed in Keeper (the removal of the leader node failed, which does not prove the node is still there), the leadership claim is given up anyway and a leftover leader node is recognized and removed on the next election: a replica never keeps acting as the active worker, and never touches the shared slot or snapshot state, without provably holding the leader node. The replication slot and the PostgreSQL publication are shared by all participating replicas: dropping the database on one replica keeps them for the others and only dropping the last replica removes them from PostgreSQL. That last-replica decision is made in Keeper *before* any nested table is dropped: if this is the last replica, the shared coordination nodes (including the snapshot marker) are removed first, so that even if the subsequent nested-table drop (or the process) fails, the shared state is never left behind after the last copy is deleted; and a `DROP DATABASE` while Keeper is unreachable fails instead of removing the local nested tables - otherwise it could delete the last copy of the data while leaving the shared slot and snapshot marker behind (a later recreate would then resume into empty tables); retry the drop once Keeper is reachable. This holds even for a `DROP DATABASE` issued immediately after a restart, before the background replication has finished starting up (and a `DROP DATABASE` refused in that window leaves the background startup intact, so the replica still rejoins the setup). More generally, a refused (failed) drop never leaves the replica silently dead: if the failure happened only after the drop had already stopped the replica's consumer - including a failure while deleting this replica's own local nested tables (for example if Keeper disappears while a nested replicated table is removing its own Keeper metadata) - replication is rebuilt in the background and the replica rejoins the setup once Keeper is reachable again. The last-replica decision is fenced in Keeper (on the shared `replicas` node) so that even with concurrent `DROP DATABASE` on different replicas only one of them can ever act as the last replica. A replica that is not the last one keeps its registration in Keeper until its local nested tables have actually been dropped - removing the registration and winning the fence is a single atomic operation, never two steps - so even a server that dies in the middle of a non-last `DROP DATABASE` stays visible to every later last-replica check: no peer can tear down the shared slot, publication and Keeper subtrees around its surviving local data, and after a restart the replica simply resumes replicating (the drop can then be retried). The last replica's teardown also holds an ownership token under the keeper path from the moment it wins that fence until the shared PostgreSQL slot and publication have actually been dropped; while the token is held, a fresh coordinated `CREATE DATABASE` on the same keeper path is rejected - the token's absence is asserted atomically with the joining replica's registration in Keeper, so even a `CREATE` racing the very start of a teardown cannot slip past the fence - and the pending by-name drops can never delete a new setup's slot or publication. If the tearing-down server dies before completing the teardown, the leftover `teardown` node under the keeper path must be removed manually (after dropping the leftover replication slot and publication in PostgreSQL) before the path can be reused. The nested tables of a coordinated database are dropped without the usual delayed-drop window (as with `DROP TABLE ... SYNC`), so their shared Keeper subtrees do not outlive the `DROP DATABASE`; and if the final PostgreSQL cleanup of the last replica still fails, a leftover publication with no surviving coordination state in Keeper is detected on the next coordinated `CREATE DATABASE` and dropped rather than silently adopted with its stale table set. All replicas of one coordinated setup must also agree on the naming-affecting settings - [`materialized_postgresql_table_engine`](#materialized-postgresql-table-engine), [`materialized_postgresql_schema`](#materialized-postgresql-schema), [`materialized_postgresql_schema_list`](#materialized-postgresql-schema-list) and `materialized_postgresql_tables_list_with_schema` - and must replicate the same PostgreSQL source: the same source database and, for the single-table `MaterializedPostgreSQL` table engine, the same source table (in particular, a coordinated single-table engine and a coordinated database engine can never share one keeper path, because they derive different replication slot and publication names even for the same source table). These determine how the ClickHouse names of the shared nested tables (and the names of the shared replication slot and publication) are derived. The first replica publishes this identity under the keeper path, and a replica that disagrees with it is rejected (at `CREATE` time when the setup already exists in Keeper): it would either adopt the same publication yet build a disjoint replicated tree that never receives the other replicas' data, or share the coordination bookkeeping while working against a different PostgreSQL slot and publication, so that dropping one setup could tear down or leak the other's PostgreSQL objects. The set of replicated tables is fenced the same way: the first replica publishes its derived table set under the keeper path before it builds any nested table (the shared publication is only created later, by the elected active worker), and a replica whose derived set differs is refused - so two replicas created concurrently with different `materialized_postgresql_tables_list` values (or with the same empty value around a source schema change) cannot silently build diverging nested tables on one keeper path. Once the shared publication exists, joining replicas derive their table set from it, so a refused join converges by itself when the lists are reconciled. If the shared publication is temporarily absent - for example it was dropped externally and has to be recreated - the table set fenced in Keeper is used instead of the local `materialized_postgresql_tables_list`, so a replica that once adopted the publication's table set over a mismatching local list keeps that set across restarts and recreates the publication with it. The shared nested-table schema is authoritative: a replica whose PostgreSQL schema has drifted from it (e.g. the source table was altered or renamed after the coordinated database was first created, since `MaterializedPostgreSQL` continues by column position and does not track PostgreSQL DDL) cannot join and reports a schema-drift error; reconcile the PostgreSQL schema or recreate the database. Dynamically adding, removing, or renaming individual tables (`ATTACH TABLE` / `DETACH TABLE PERMANENTLY` / `DROP TABLE` / `RENAME TABLE` / `EXCHANGE TABLES`) is not supported in coordinated mode: each would only change the local replica while the shared publication, tables-list setting and peer replicas keep the old set, silently diverging the replicas. Recreate the database with an updated `materialized_postgresql_tables_list` instead. For the same reason a database-wide truncate (`TRUNCATE DATABASE` / `TRUNCATE ALL TABLES FROM`) is also rejected: it would locally wipe this replica's copy of the shared replicated data while the shared slot, publication and snapshot marker (and the live consumer) stay in place.

Coordinated mode also does not support a column-filtered `materialized_postgresql_tables_list` (e.g. `table1(col1, col2)`): all replicas share one set of nested tables on the same Keeper path and must agree on the exact column projection, but the per-table column list is taken from each replica's local setting rather than from the shared publication, so a column filter is rejected at `CREATE` time. List the tables without column filters so every replica builds the identical shared schema.

### `materialized_postgresql_replica_name` {#materialized-postgresql-replica-name}

Replica identity used for the coordination node and for the nested replicated table engine. Default: `{replica}`. Supports the `{uuid}`, `{shard}` and `{replica}` macros. It **must resolve to a distinct value on every replica**, and this is enforced: each replica's registration node stores its identity, so a `CREATE` whose replica name is already registered by another replica is rejected (synchronously when the registration is already visible in Keeper) instead of silently collapsing two replicas onto one registration, which would corrupt the bookkeeping that decides when the last replica removes the shared replication slot and publication.

The expanded value must also be a **single Keeper node name**: an empty value, or a value containing `/` (such as `'{shard}/{replica}'`), is rejected at `CREATE` time and again when the replica registers itself. Replicas are tracked as `<keeper_path>/replicas/<name>`, and the last-replica fence fires by removing the `/replicas` node once it becomes empty; with an extra path level in between it never becomes empty, so the shared replication slot, publication and snapshot marker would leak forever, even after the last replica is dropped.

Together with [`materialized_postgresql_keeper_path`](#materialized-postgresql-keeper-path), this setting forms the **coordination identity** of the replica, which must stay the same for the lifetime of the coordinated setup. Both settings are re-expanded from the current server configuration on every startup, while the shared nested tables keep the expansion they were created with and the `<keeper_path>/replicas/<name>` registration is persistent. A configuration-only change of a macro they expand through (directly, or through an intermediate config macro) is therefore refused when the replica starts up, with an error naming both the new and the previously used identity: continuing would make the replica elect, register and tear down under a different Keeper identity than the shared data it already holds, leaving the old `/replicas` subtree unable to drain (leaking the shared replication slot, publication and snapshot marker) and possibly splitting leader election from the shared nested-table path. Restore the configuration to the values the replica was created with, or drop the engine on that replica and recreate it on the new coordination path.

The refusal keeps the engine mounted and droppable, and dropping it in that state tears down the coordination state that actually exists: the drop path takes the identity persisted in the metadata of the nested tables the replica owns, not the one the current configuration expands to, so it unregisters and makes its last-replica decision under the original identity instead of orphaning it. This also holds when the settings cannot be expanded at all any more, for instance because a macro they go through was removed from the configuration. A replica whose name changed while it had registered itself but had not created any nested table yet - the one window in which no nested-table metadata records the original identity - is recovered from its registration in Keeper instead: that registration stores an identity of the replica that no macro feeds into, so the stale node is recognized and removed (both when the replica starts up and when it is dropped) rather than being left behind to keep the shared `replicas` node non-empty forever, which would stop any future drop from ever becoming the last-replica drop.

## TLS/SSL {#tls-ssl}

TLS/SSL parameters are forwarded to `libpq` and can be supplied through a [named collection](/concepts/features/configuration/server-config/named-collections) or as trailing key-value arguments of the engine: `sslmode` (`disable`, `allow`, `prefer`, `require`, `verify-ca` or `verify-full`; when unset, the `libpq` default of `prefer` applies), and the certificates and the key in one of two forms. `sslrootcert` (CA certificate), `sslcert` (client certificate) and `sslkey` (client private key) are paths to server-local files, accepted only from a named collection defined in the server configuration file. `sslrootcert_pem`, `sslcert_pem` and `sslkey_pem` accept the literal contents of the corresponding file instead, can be specified from SQL, and are masked in logs and `SHOW` queries like a password. Unless both a client certificate (`sslcert` or `sslcert_pem`) and a client key (`sslkey` or `sslkey_pem`) are configured, ClickHouse sends `sslcertmode=disable`, so `libpq` does not authenticate with the service account's ambient default certificate or key (`~/.postgresql/postgresql.{crt,key}`).

Example of connecting to a PostgreSQL server that enforces TLS, verifying the server certificate:

```sql
CREATE DATABASE postgres_db
ENGINE = MaterializedPostgreSQL('postgres-host:5432', 'postgres_database', 'postgres_user', 'postgres_password',
                                sslmode = 'verify-full', sslrootcert_pem = '-----BEGIN CERTIFICATE-----
...
-----END CERTIFICATE-----');
```

The TLS/SSL parameters are part of the PostgreSQL connection parameters, which are fixed when the database is created; recreate the database to change them.

## Notes {#notes}

### Refused `DROP DATABASE` {#refused-drop-database}

A `DROP DATABASE` that fails (for example because a nested table cannot be removed) never leaves the database silently dead: replication is rebuilt in the background and the database keeps replicating as if the statement had never been issued, so the drop can simply be retried. Such a failure can happen after some of the replicated tables have already been removed. The recovery then reloads a fresh snapshot of every table, clearing the tables that survived the failed drop first, so the database converges to the exact current state of PostgreSQL instead of keeping rows that were deleted in PostgreSQL while replication was down.

This automatic repair is not possible for a user-managed replication slot (see [`materialized_postgresql_replication_slot`](#materialized-postgresql-replication-slot) and the section below): a snapshot cannot be exported from a slot ClickHouse does not manage, and the snapshot identifier passed in [`materialized_postgresql_snapshot`](#materialized-postgresql-snapshot) is only valid as long as the exporting PostgreSQL transaction is open. If a failed `DROP DATABASE` of such a database has already removed some of the replicated tables, replication is not resumed - the removed tables would be silently skipped while the replication slot advances past their changes, losing their data. The refusal is reported in the server log and the database has to be dropped and recreated with a freshly created replication slot and the snapshot exported with it.

### Schema changes in PostgreSQL {#postgresql-schema-changes}

Changing the structure of a replicated table in PostgreSQL (for example, adding or dropping a column) is not propagated to the nested ClickHouse table. Without coordination such a table is skipped from replication - the other tables keep replicating, and the skipped one is brought back with `DETACH TABLE ... PERMANENTLY` followed by `ATTACH TABLE`, which recreates it from a fresh snapshot.

In coordinated mode that per-table repair is not available, so a table whose structure no longer matches is not skipped: starting replication is aborted instead and the replication leadership is released, letting a peer try. This is deliberate - a consumer running with only a part of the table set keeps confirming the shared replication slot, so the changes of the skipped table would be acknowledged in PostgreSQL and lost. Reconcile the PostgreSQL schema with the replicated tables, or recreate the database to reload it from a fresh snapshot.

### Failover of the logical replication slot {#logical-replication-slot-failover}

Logical Replication Slots which exist on the primary are not available on standby replicas.
So if there is a failover, new primary (the old physical standby) won't be aware of any slots which were existing with old primary. This will lead to a broken replication from PostgreSQL.
A solution to this is to manage replication slots yourself and define a permanent replication slot (some information can be found [here](https://patroni.readthedocs.io/en/latest/SETTINGS.html)). You'll need to pass slot name via `materialized_postgresql_replication_slot` setting, and it has to be exported with `EXPORT SNAPSHOT` option. The snapshot identifier needs to be passed via `materialized_postgresql_snapshot` setting.

Please note that this should be used only if it is actually needed. If there is no real need for that or full understanding why, then it is better to allow the table engine to create and manage its own replication slot.

Alternatively, for high availability across ClickHouse replicas, set [`materialized_postgresql_keeper_path`](#materialized-postgresql-keeper-path) together with a replicated nested table engine ([`materialized_postgresql_table_engine`](#materialized-postgresql-table-engine)). Several ClickHouse replicas then share one replication slot: exactly one of them consumes it at a time and the others take over automatically on failure, while the nested tables are kept in sync as ClickHouse replicas.

**Example (from [@bchrobot](https://github.com/bchrobot))**

1. Configure replication slot in PostgreSQL.

    ```yaml
    apiVersion: "acid.zalan.do/v1"
    kind: postgresql
    metadata:
      name: acid-demo-cluster
    spec:
      numberOfInstances: 2
      postgresql:
        parameters:
          wal_level: logical
      patroni:
        slots:
          clickhouse_sync:
            type: logical
            database: demodb
            plugin: pgoutput
    ```

2. Wait for replication slot to be ready, then begin a transaction and export the transaction snapshot identifier:

    ```sql
    BEGIN;
    SELECT pg_export_snapshot();
    ```

3. In ClickHouse create database:

    ```sql
    CREATE DATABASE demodb
    ENGINE = MaterializedPostgreSQL('postgres1:5432', 'postgres_database', 'postgres_user', 'postgres_password')
    SETTINGS
      materialized_postgresql_replication_slot = 'clickhouse_sync',
      materialized_postgresql_snapshot = '0000000A-0000023F-3',
      materialized_postgresql_tables_list = 'table1,table2,table3';
    ```

4. End the PostgreSQL transaction once replication to ClickHouse DB is confirmed. Verify that replication continues after failover:

    ```bash
    kubectl exec acid-demo-cluster-0 -c postgres -- su postgres -c 'patronictl failover --candidate acid-demo-cluster-1 --force'
    ```

### Required permissions {#required-permissions}

1. [CREATE PUBLICATION](https://www.postgresql.org/docs/14/sql-createpublication.html) -- create query privilege.

2. [CREATE_REPLICATION_SLOT](https://www.postgresql.org/docs/10/protocol-replication.html#PROTOCOL-REPLICATION-CREATE-SLOT) -- replication privilege.

3. [pg_drop_replication_slot](https://www.postgresql.org/docs/9.5/functions-admin.html#FUNCTIONS-REPLICATION) -- replication privilege or superuser.

4. [DROP PUBLICATION](https://www.postgresql.org/docs/10/sql-droppublication.html) -- owner of publication (`username` in MaterializedPostgreSQL engine itself).

It is possible to avoid executing `2` and `3` commands and having those permissions. Use settings `materialized_postgresql_replication_slot` and `materialized_postgresql_snapshot`. But with much care.

Access to tables:

1. pg_publication

2. pg_replication_slots

3. pg_publication_tables

### Backup and restore {#backup-and-restore}

A `MaterializedPostgreSQL` database can be backed up. The data of every replicated table lives in a nested `ReplacingMergeTree` table, so `BACKUP DATABASE` captures that data by delegating to the nested table.

```sql
BACKUP DATABASE postgres_db TO Disk('backups', 'postgres_db.zip');
```

Restoring a `MaterializedPostgreSQL` database or table **in place is not supported**. A restored `MaterializedPostgreSQL` object immediately starts replicating from the live PostgreSQL source, so restoring the backup snapshot on top of it would mix the snapshot with the current remote state. RESTORE therefore fails closed in this case. Restore the captured data into plain `ReplacingMergeTree` tables instead:

- In a database backup, each table's stored definition is already the synthetic nested `ReplacingMergeTree` (not the `MaterializedPostgreSQL` engine), so each table can be restored straight into a new, not-yet-existing table. This also holds for a database with Keeper coordination: its backup stores the plain `ReplacingMergeTree` definition rather than the replicated one, so the restored table is an independent copy that does not join the live shared replicated tree:

    ```sql
    RESTORE TABLE postgres_db.table1 AS restored_db.table1
    FROM Disk('backups', 'postgres_db.zip')
    SETTINGS allow_different_table_def = 1;
    ```

- For a standalone `MaterializedPostgreSQL` table backup, the stored definition is the `MaterializedPostgreSQL` engine itself. Create a `ReplacingMergeTree` table beforehand with the same structure as the nested table (including the `_sign` and `_version` columns) and restore into it:

    ```sql
    RESTORE TABLE src AS existing_replacing_mergetree
    FROM Disk('backups', 'table.zip')
    SETTINGS allow_different_table_def = 1;
    ```
)DOCS_MD",
        .syntax = "ENGINE = MaterializedPostgreSQL('host:port', 'database', 'user', 'password')",
        .related = {"PostgreSQL"}});
}
}

#endif
