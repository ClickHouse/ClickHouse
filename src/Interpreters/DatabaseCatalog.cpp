#include <base/pathToString.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>

#include <Access/ContextAccess.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DDLLoadingDependencyVisitor.h>
#include <Databases/DatabaseMemory.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/IDatabase.h>
#include <Disks/IDisk.h>
#include <IO/ReadHelpers.h>
#include <IO/SharedThreadPools.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/TableNameHints.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Storages/IStorage.h>
#include <Storages/MemorySettings.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageMemory.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageView.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/UniqueLock.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/levenshteinDistance.h>
#include <Common/logger_useful.h>
#include <Common/noexcept_scope.h>
#include <base/scope_guard.h>
#include <Common/quoteString.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <algorithm>
#include <ranges>
#include <mutex>
#include <string>
#include <utility>
#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif

#include <base/isSharedPtrUnique.h>
#include <fmt/ranges.h>

#include <config.h>
#include <base/sleep.h>

#if USE_LIBPQXX
#    include <Databases/PostgreSQL/DatabaseMaterializedPostgreSQL.h>
#    include <Storages/PostgreSQL/StorageMaterializedPostgreSQL.h>
#endif

namespace CurrentMetrics
{
    extern const Metric TablesToDropQueueSize;
    extern const Metric DatabaseCatalogThreads;
    extern const Metric DatabaseCatalogThreadsActive;
    extern const Metric DatabaseCatalogThreadsScheduled;
}

namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsUInt64 database_atomic_delay_before_drop_table_sec;
    extern const ServerSettingsUInt64 database_catalog_drop_error_cooldown_sec;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_TABLE;
    extern const int TABLE_UUID_MISMATCH;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int DATABASE_ALREADY_EXISTS;
    extern const int DATABASE_NOT_EMPTY;
    extern const int DATABASE_ACCESS_DENIED;
    extern const int LOGICAL_ERROR;
    extern const int HAVE_DEPENDENT_OBJECTS;
    extern const int UNFINISHED;
    extern const int INFINITE_LOOP;
    extern const int THERE_IS_NO_QUERY;
    extern const int TIMEOUT_EXCEEDED;
}

namespace Setting
{
    extern const SettingsBool fsync_metadata;
    extern const SettingsBool show_data_lake_catalogs_in_system_tables;
    extern const SettingsBool show_remote_databases_in_system_tables;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsSearchOrphanedPartsDisks search_orphaned_parts_disks;
}

namespace FailPoints
{
    extern const char database_catalog_drop_finally_before_id_erase[];
    extern const char database_catalog_drop_finally_after_notify[];
}

/// The host of a distributed DDL entry replays it without the initiator's user (see `DDLTaskBase::makeQueryContext`):
/// its full access says nothing about what the initiator may see, and its error is sent back to the initiator.
static bool isReplayWithoutUser(const Context & context)
{
    return context.getClientInfo().is_restricted_replay && !context.getUserID();
}

class DatabaseNameHints : public IHints<>
{
public:
    explicit DatabaseNameHints(
        const DatabaseCatalog & database_catalog_
    )
        : database_catalog(database_catalog_)
    {}

    [[nodiscard]] VectorWithMemoryTracking<String> getAllRegisteredNames() const override
    {
        auto context = CurrentThread::tryGetQueryContext();
        if (!context || isReplayWithoutUser(*context))
            return {};

        const auto access = context->getAccess();
        const bool need_to_check_access_for_databases = !access->isGranted(AccessType::SHOW_DATABASES);

        VectorWithMemoryTracking<String> result;
        auto databases_list = database_catalog.getDatabases(GetDatabasesOptions{.with_datalake_catalogs = true, .with_remote_databases = true});
        for (const auto & database_name : databases_list | std::views::keys)
        {
            if (need_to_check_access_for_databases && !access->isGranted(AccessType::SHOW_DATABASES, database_name))
                continue;

            if (database_name == DatabaseCatalog::TEMPORARY_DATABASE)
                continue;

            result.emplace_back(database_name);
        }
        return result;
    }
private:
    const DatabaseCatalog & database_catalog;
};

TemporaryTableHolder::TemporaryTableHolder(ContextPtr context_, const TemporaryTableHolder::Creator & creator, const ASTPtr & query)
    : WithContext(context_->getGlobalContext())
    , temporary_tables(DatabaseCatalog::instance().getDatabaseForTemporaryTables())
{
    ASTPtr original_create;
    ASTCreateQuery * create = dynamic_cast<ASTCreateQuery *>(query.get());
    String global_name;
    if (create)
    {
        original_create = create->clone();
        if (create->uuid == UUIDHelpers::Nil)
            create->uuid = UUIDHelpers::generateV4();
        id = create->uuid;
        create->setTable("_tmp_" + toString(id));
        global_name = create->getTable();
        create->setDatabase(DatabaseCatalog::TEMPORARY_DATABASE);
    }
    else
    {
        id = UUIDHelpers::generateV4();
        global_name = "_tmp_" + toString(id);
    }
    auto table_id = StorageID(DatabaseCatalog::TEMPORARY_DATABASE, global_name, id);
    /// Reserve the UUID first, so the storage constructor never registers the UUID of another table (e.g. in `DefinerDependencies`).
    DatabaseCatalog::instance().addUUIDMapping(id);
    StoragePtr table;
    try
    {
        table = creator(table_id);
    }
    catch (...)
    {
        DatabaseCatalog::instance().removeUUIDMappingFinally(id);
        throw;
    }
    getDatabase()->createTable(getContext(), global_name, table, original_create);
    table->startup();
}


TemporaryTableHolder::TemporaryTableHolder(
    ContextPtr context_,
    const ColumnsDescription & columns,
    const ConstraintsDescription & constraints,
    const ASTPtr & query,
    bool create_for_global_subquery)
    : TemporaryTableHolder(
        context_,
        [&](const StorageID & table_id)
        {
            auto storage = std::make_shared<StorageMemory>(table_id, ColumnsDescription{columns}, ConstraintsDescription{constraints}, String{}, MemorySettings{});

            if (create_for_global_subquery)
                storage->delayReadForGlobalSubqueries();

            return storage;
        },
        query)
{
}

TemporaryTableHolder::TemporaryTableHolder(TemporaryTableHolder && rhs) noexcept
        : WithContext(rhs.context), temporary_tables(std::move(rhs.temporary_tables)), id(rhs.id), future_set(std::move(rhs.future_set))
{
    rhs.id = UUIDHelpers::Nil;
}

TemporaryTableHolder & TemporaryTableHolder::operator=(TemporaryTableHolder && rhs) noexcept
{
    id = rhs.id;
    rhs.id = UUIDHelpers::Nil;
    return *this;
}

TemporaryTableHolder::~TemporaryTableHolder()
{
    if (id != UUIDHelpers::Nil)
    {
        try
        {
            auto table = getTable();
            table->flushAndShutdown(/*is_drop=*/ true);
            getDatabase()->dropTable(getContext(), "_tmp_" + toString(id));
        }
        catch (...)
        {
            tryLogCurrentException("TemporaryTableHolder");
        }
    }
}

StorageID TemporaryTableHolder::getGlobalTableID() const
{
    return StorageID{DatabaseCatalog::TEMPORARY_DATABASE, "_tmp_" + toString(id), id};
}

std::shared_ptr<IDatabase> TemporaryTableHolder::getDatabase() const
{
    auto database = temporary_tables.lock();
    if (!database)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Database for temporary tables is already destroyed, but TemporaryTableHolder for {} is still alive",
            getGlobalTableID().getNameForLogs());
    return database;
}

StoragePtr TemporaryTableHolder::getTable() const
{
    auto table = getDatabase()->tryGetTable("_tmp_" + toString(id), getContext());
    if (!table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary table {} not found", getGlobalTableID().getNameForLogs());
    return table;
}

void DatabaseCatalog::initializeAndLoadTemporaryDatabase()
{
    auto db_for_temporary_and_external_tables = std::make_shared<DatabaseMemory>(TEMPORARY_DATABASE, getContext());
    attachDatabase(TEMPORARY_DATABASE, db_for_temporary_and_external_tables);
}

void DatabaseCatalog::createBackgroundTasks()
{
    /// It has to be done before databases are loaded (to avoid a race condition on initialization)
    auto drop_task_holder = getContext()->getSchedulePool()->createTask(StorageID::createEmpty(), "DatabaseCatalogDropTableTask", [this](){ this->dropTableDataTask(); });
    drop_task = std::make_unique<BackgroundSchedulePoolTaskHolder>(std::move(drop_task_holder));

    auto reload_disks_task_holder = getContext()->getSchedulePool()->createTask(StorageID::createEmpty(), "DatabaseCatalogReloadDisksTask", [this](){ this->reloadDisksTask(); });
    reload_disks_task = std::make_unique<BackgroundSchedulePoolTaskHolder>(std::move(reload_disks_task_holder));
}

void DatabaseCatalog::startupBackgroundTasks()
{
    (*drop_task)->activate();
    std::lock_guard lock{tables_marked_dropped_mutex};
    if (!tables_marked_dropped.empty())
        (*drop_task)->schedule();
}

void DatabaseCatalog::shutdownImpl(std::function<void()> shutdown_system_logs)
{
    is_shutting_down = true;
    wait_table_finally_dropped.notify_all();

    if (drop_task)
        (*drop_task)->deactivate();

    /** At this point, some tables may have threads that block our mutex.
      * To shutdown them correctly, we will copy the current list of tables,
      *  and ask them all to finish their work.
      * Then delete all objects with tables.
      */

    Databases current_databases;
    {
        std::lock_guard lock(databases_mutex);
        current_databases = databases;
    }

    /// We still hold "databases" (instead of std::move) for Buffer tables to flush data correctly.

    /// Delay shutdown of temporary and system databases. They will be shutdown last.
    /// Because some databases might use them until their shutdown is called, but calling shutdown
    /// on temporary database means clearing its set of tables, which will lead to unnecessary errors like "table not found".
    std::vector<DatabasePtr> databases_with_delayed_shutdown;
    std::vector<DatabasePtr> databases_to_shutdown;
    for (const auto & database : current_databases)
    {
        if (database.first == TEMPORARY_DATABASE || database.first == SYSTEM_DATABASE)
            databases_with_delayed_shutdown.push_back(database.second);
        else
            databases_to_shutdown.push_back(database.second);
    }

    /// Runs the shutdown work whose order does not matter: stopping background writers and shutting databases down.
    /// Each database waits for its tables in the shared shutdown pool, so as many threads as that pool keep it busy.
    /// Its threads are not from the global pool, as the table workers that a database waits for are taken from there.
    auto & tables_pool = getDatabaseCatalogShutdownTablesThreadPool();
    tables_pool.initializeWithDefaultSettingsIfNotInitialized();
    FreeThreadPool shutdown_pool(
        CurrentMetrics::DatabaseCatalogThreads,
        CurrentMetrics::DatabaseCatalogThreadsActive,
        CurrentMetrics::DatabaseCatalogThreadsScheduled,
        tables_pool.get().getMaxThreads(),
        /*max_free_threads=*/ 0,
        /*queue_size=*/ 0,
        /*shutdown_on_exception=*/ false);

    /// Runs inline if the OS refuses a new thread, so the work is still done.
    auto run_concurrently = [&](const std::function<void()> & task)
    {
        auto job = [task]
        {
            ThreadStatus thread_status;
            task();
        };

        if (!shutdown_pool.trySchedule(job))
            task();
    };

    auto wait_for_concurrent_work = [&]
    {
        try
        {
            shutdown_pool.wait();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to wait for the shutdown work");
        }
    };

    /** Hand the buffered rows over before any database goes away.
      *
      * A `Buffer` table flushes into its destination when it is prepared for shutdown below, one table
      * at a time: its destination can already be prepared and reject the rows by then, and a chain
      * of `Buffer` tables moves rows at most one link per pass, so the rows left in an
      * already-prepared `Buffer` die with it. Both are silent losses of acknowledged rows on a
      * graceful shutdown.
      *
      * So drain every table of every database here, repeating while a pass still moves something -
      * one pass per link of the longest chain. The number of tables bounds the number of passes; a
      * `Buffer` whose destination is itself would otherwise keep the loop alive forever.
      */
    {
        auto list_user_tables = [&]
        {
            std::vector<StoragePtr> tables;
            for (const auto & database : current_databases)
            {
                /// The predefined databases shut down last, and `list_tables` takes their tables.
                if (isPredefinedDatabase(database.first))
                    continue;

                /// Neither a data lake catalog nor a `Remote` database: listing their tables is a request
                /// to another server, which can be retried for minutes when that server is unreachable,
                /// and their tables hold no buffered rows.
                if (database.second->isDatalakeCatalog() || database.second->isRemoteDatabase())
                    continue;

                /// Nor an `Overlay` database: it forwards the listing to its sources, which can be the databases
                /// skipped above, and returns `StorageAlias` tables, which hold no buffered rows either.
                /// Its sources are visited by this loop on their own.
                if (!database.second->ownsTables())
                    continue;

                try
                {
                    for (auto it = database.second->getTablesIterator(getContext(), {}, /*skip_not_loaded=*/ true); it->isValid(); it->next())
                        tables.push_back(it->table());
                }
                catch (...)
                {
                    tryLogCurrentException(
                        log, fmt::format("Failed to list tables of database {} before shutdown", backQuoteIfNeed(database.first)));
                }
            }
            return tables;
        };

        /// Also the tables already attached to the predefined databases, such as a user's `Buffer` table.
        /// Enumerating such a database would create its lazily created system tables during shutdown.
        auto list_tables = [&]
        {
            auto tables = list_user_tables();
            for (const auto & database : current_databases)
            {
                if (!isPredefinedDatabase(database.first))
                    continue;
                if (const auto * own_tables = dynamic_cast<const DatabaseWithOwnTablesBase *>(database.second.get()))
                    for (const auto & [_, table] : own_tables->getAttachedTables())
                        tables.push_back(table);
            }
            return tables;
        };

        /// Background writers do not depend on each other, so they stop concurrently, and all of them before returning.
        /// Returns whether it stopped a writer for the first time.
        std::unordered_set<StoragePtr> stopped_writers;
        auto stop_background_writes = [&](const std::vector<StoragePtr> & tables)
        {
            bool stopped_new = false;
            for (const auto & table : tables)
            {
                try
                {
                    if (!table || stopped_writers.contains(table) || !table->hasBackgroundWrites())
                        continue;
                    stopped_writers.insert(table);
                }
                catch (...)
                {
                    tryLogCurrentException(log, "Failed to check whether a table writes in the background");
                    continue;
                }

                stopped_new = true;
                run_concurrently([this, table]
                {
                    auto component_guard = Coordination::setCurrentComponent("DatabaseCatalog::shutdown");
                    try
                    {
                        table->stopBackgroundWrites();
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, fmt::format("Failed to stop background writes of table {}", table->getStorageID().getNameForLogs()));
                    }
                });
            }
            wait_for_concurrent_work();
            return stopped_new;
        };

        /// Returns whether a pass moved nothing.
        auto drain_buffers = [&](const std::vector<StoragePtr> & tables)
        {
            for (size_t pass = 0; pass <= tables.size(); ++pass)
            {
                size_t flushed = 0;
                for (const auto & table : tables)
                {
                    if (!table)
                        continue;

                    try
                    {
                        flushed += table->flushBufferedRowsBeforeShutdown();
                    }
                    catch (...)
                    {
                        tryLogCurrentException(
                            log, fmt::format("Failed to flush buffered rows of table {}", table->getStorageID().getNameForLogs()));
                    }
                }

                if (flushed == 0)
                    return true;

                LOG_TRACE(log, "Flushed {} buffers of tables before shutdown (pass {})", flushed, pass + 1);
            }
            return false;
        };

        drain_buffers(list_tables());

        /// After the drain, which can wait for a destination that is still starting, nothing may load,
        /// start or replicate tables anymore. Replicated DDL must not drop or detach a table prepared below.
        for (const auto & database : databases_to_shutdown)
        {
            try
            {
                database->stopLoading();
                if (database->hasReplicationThread())
                    database->stopReplication();
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to stop loading or replication of database {}", backQuoteIfNeed(database->getDatabaseName())));
            }
        }

        /// Collect what was written until loading and replication stopped.
        bool drained = drain_buffers(list_tables());

        /// Background writers stop before all tables are prepared, and what they wrote is drained while destinations still accept it.
        /// Every call lists the tables anew, so a writer that a stop creates or a drain loads is found by the next stop.
        while (stop_background_writes(list_tables()))
            drained = drain_buffers(list_tables());

        if (!drained)
            LOG_WARNING(log, "Buffered rows still move between tables after all flush passes, the tables likely write into each other in a loop");

        /// List again to include the tables that finished loading meanwhile.
        for (const auto & table : list_user_tables())
        {
            if (!table)
                continue;

            try
            {
                table->flushAndPrepareForShutdown();
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to prepare to shut down table {}", table->getStorageID().getNameForLogs()));
            }
        }
    }

    /// A database shutdown() can throw (e.g. a table flushAndShutdown hitting a ZooKeeper timeout).
    /// It must not skip the steps below: shutdown_system_logs() joins the system log flush threads,
    /// and if one stays alive into the static thread pool teardown in `main` its lazy backing-table
    /// (re)creation hits an already-reset pool and aborts. So log and continue, keeping the ordering
    /// user databases -> system logs -> system / temporary databases. The throwing shutdown() still
    /// releases that database's table references (see DatabaseWithOwnTablesBase::shutdown), so the
    /// UUID mappings below are emptied as usual.
    for (const auto & database : databases_to_shutdown)
    {
        run_concurrently([this, database]
        {
            auto component_guard = Coordination::setCurrentComponent("DatabaseCatalog::shutdown");
            try
            {
                LOG_TRACE(log, "Shutting down database {}", database->getDatabaseName());
                database->shutdown();
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to shut down database {}", backQuoteIfNeed(database->getDatabaseName())));
            }
        });
    }
    wait_for_concurrent_work();

    LOG_TRACE(log, "Shutting down system logs");
    shutdown_system_logs();

    LOG_TRACE(log, "Shutting down system databases");
    for (auto & database : databases_with_delayed_shutdown)
    {
        database->shutdown();
    }

    TablesMarkedAsDropped tables_marked_dropped_to_destroy;
    {
        std::lock_guard lock(tables_marked_dropped_mutex);
        tables_marked_dropped.swap(tables_marked_dropped_to_destroy);
    }
    tables_marked_dropped_to_destroy.clear();

    std::lock_guard lock(databases_mutex);
    for (const auto & db : databases)
    {
        UUID db_uuid = db.second->getUUID();
        if (db_uuid != UUIDHelpers::Nil)
            removeUUIDMapping(db_uuid);
    }
    chassert(std::find_if(uuid_map.begin(), uuid_map.end(), [](const auto & elem)
    {
        /// Ensure that all UUID mappings are empty (i.e. all mappings contain nullptr instead of a pointer to storage)
        const auto & not_empty_mapping = [] (const auto & mapping)
        {
            auto & db = mapping.second.first;
            auto & table = mapping.second.second;
            return db || table;
        };
        std::lock_guard map_lock{elem.mutex};
        auto it = std::find_if(elem.map.begin(), elem.map.end(), not_empty_mapping);
        return it != elem.map.end();
    }) == uuid_map.end());

    databases.clear();
    databases_without_datalake_catalogs.clear();
    databases_without_remote.clear();

    referential_dependencies.clear();
    loading_dependencies.clear();
    view_dependencies.clear();
    plain_view_dependencies.clear();
}

bool DatabaseCatalog::isPredefinedDatabase(std::string_view database_name)
{
    return database_name == TEMPORARY_DATABASE || database_name == SYSTEM_DATABASE || database_name == INFORMATION_SCHEMA
        || database_name == INFORMATION_SCHEMA_UPPERCASE;
}


DatabaseAndTable DatabaseCatalog::tryGetByUUID(const UUID & uuid) const
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    const UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    auto it = map_part.map.find(uuid);
    if (it == map_part.map.end())
        return {};
    return it->second;
}


DatabaseAndTable DatabaseCatalog::getTableImpl(
    const StorageID & table_id,
    ContextPtr context_,
    std::optional<Exception> * exception) const
{
    checkStackSize();

    if (!table_id)
    {
        if (exception)
            exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Cannot find table: StorageID is empty"));
        return {};
    }

    if (table_id.hasUUID())
    {
        /// Shortcut for tables which have persistent UUID
        auto db_and_table = tryGetByUUID(table_id.uuid);
        if (!db_and_table.first || !db_and_table.second)
        {
            if (db_and_table.first && !db_and_table.second)
            {
                /// UUID is used by a database, not a table: the user specified a table UUID that collides with a database UUID.
                if (exception)
                    exception->emplace(Exception(
                        ErrorCodes::TABLE_ALREADY_EXISTS,
                        "Table UUID {} is already used by database {}",
                        table_id.uuid,
                        db_and_table.first->getDatabaseName()));
                return {};
            }
            chassert(!db_and_table.first && !db_and_table.second);
            if (exception)
            {
                TableNameHints hints(this->tryGetDatabase(table_id.getDatabaseName()), context_);
                auto [hint_db_name, hint_table_name] = hints.getHintForTable(table_id.getTableName());
                if (hint_db_name.empty())
                    exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist", table_id.getNameForLogs()));
                else
                    exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist. Maybe you meant {}.{}?", table_id.getNameForLogs(), backQuoteIfNeed(hint_db_name), backQuoteIfNeed(hint_table_name)));
            }
            return {};
        }
        else
        {
            const auto & table_storage_id = db_and_table.second->getStorageID();
            if (db_and_table.first->getDatabaseName() != table_id.database_name ||
                std::tie(table_storage_id.database_name, table_storage_id.table_name) != std::tie(table_id.database_name, table_id.table_name))
            {
                if (exception)
                    exception->emplace(Exception(ErrorCodes::TABLE_UUID_MISMATCH, "Table {} does not match {}", table_id.getNameForLogs(), table_storage_id.getNameForLogs()));
                return {};
            }
        }

        /// Wait for table to be started because we are going to return StoragePtr
        db_and_table.first->waitTableStarted(table_id.getTableName());

#if USE_LIBPQXX
        if (!context_->isInternalQuery() && (db_and_table.first->getEngineName() == "MaterializedPostgreSQL"))
        {
            db_and_table.second = std::make_shared<StorageMaterializedPostgreSQL>(std::move(db_and_table.second), getContext(),
                                        assert_cast<const DatabaseMaterializedPostgreSQL *>(db_and_table.first.get())->getPostgreSQLDatabaseName(),
                                        db_and_table.second->getStorageID().table_name);
        }
#endif

        return db_and_table;
    }

    if (table_id.database_name == TEMPORARY_DATABASE)
    {
        /// For temporary tables UUIDs are set in Context::resolveStorageID(...).
        /// If table_id has no UUID, then the name of database was specified by user and table_id was not resolved through context.
        /// Do not allow access to TEMPORARY_DATABASE because it contains all temporary tables of all contexts and users.
        if (exception)
            exception->emplace(Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Direct access to `{}` database is not allowed", TEMPORARY_DATABASE));
        return {};
    }

    DatabasePtr database;
    {
        // Callers assume that this method doesn't throw exceptions, but getDatabaseName() will throw if there is no database part.
        // So, fail early and gracefully...
        if (!table_id.hasDatabase())
        {
            if (exception)
                exception->emplace(Exception(ErrorCodes::UNKNOWN_DATABASE, "Empty database name"));
            return {};
        }

        std::lock_guard lock{databases_mutex};
        auto it = databases.find(table_id.getDatabaseName());
        if (databases.end() != it)
            database = it->second;
    }

    if (!database)
    {
        if (exception)
        {
            DatabaseNameHints hints(*this);
            auto names = hints.getHints(table_id.getDatabaseName());
            if (names.empty())
            {
                exception->emplace(Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(table_id.getDatabaseName())));
            }
            else
            {
                exception->emplace(Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist. Maybe you meant {}?", backQuoteIfNeed(table_id.getDatabaseName()), backQuoteIfNeed(names[0])));
            }
        }
        return {};
    }

    StoragePtr table;
    if (exception)
    {
        try
        {
            table = database->getTable(table_id.table_name, context_);
        }
        catch (const Exception & e)
        {
            exception->emplace(e);
        }
    }
    else
    {
        table = database->tryGetTable(table_id.table_name, context_);
    }

    if (!table && exception && !exception->has_value())
    {
        TableNameHints hints(this->tryGetDatabase(table_id.getDatabaseName()), context_);
        auto [hint_db_name, hint_table_name] = hints.getHintForTable(table_id.getTableName());
        if (hint_db_name.empty())
        {
            exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist", table_id.getNameForLogs()));
        }
        else
        {
            exception->emplace(Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist. Maybe you meant {}.{}?", table_id.getNameForLogs(), backQuoteIfNeed(hint_db_name), backQuoteIfNeed(hint_table_name)));
        }
    }
    if (!table)
        database = nullptr;

    return {database, table};
}

bool DatabaseCatalog::isPredefinedTable(const StorageID & table_id) const
{
    static const char * information_schema_views[] = {
        "schemata", "tables", "views", "columns", "key_column_usage", "referential_constraints", "statistics",
        "engines", "character_sets", "collations", "user_privileges", "schema_privileges", "table_privileges", "column_privileges"};
    static const char * information_schema_views_uppercase[] = {
        "SCHEMATA", "TABLES", "VIEWS", "COLUMNS", "KEY_COLUMN_USAGE", "REFERENTIAL_CONSTRAINTS", "STATISTICS",
        "ENGINES", "CHARACTER_SETS", "COLLATIONS", "USER_PRIVILEGES", "SCHEMA_PRIVILEGES", "TABLE_PRIVILEGES", "COLUMN_PRIVILEGES"};

    auto check_database_and_table_name = [&](const String & database_name, const String & table_name)
    {
        if (database_name == SYSTEM_DATABASE)
        {
            auto storage = getSystemDatabase()->tryGetTable(table_name, getContext());
            return storage && storage->isSystemStorage();
        }
        /// Each view is attached under both its lowercase and its UPPERCASE name in both databases
        /// (see attachInformationSchema), so both spellings are predefined in both databases.
        if (database_name == INFORMATION_SCHEMA || database_name == INFORMATION_SCHEMA_UPPERCASE)
        {
            return std::find(std::begin(information_schema_views), std::end(information_schema_views), table_name)
                    != std::end(information_schema_views)
                || std::find(std::begin(information_schema_views_uppercase), std::end(information_schema_views_uppercase), table_name)
                    != std::end(information_schema_views_uppercase);
        }
        return false;
    };

    if (table_id.hasUUID())
    {
        if (auto storage = tryGetByUUID(table_id.uuid).second)
        {
            if (storage->isSystemStorage())
                return true;
            auto res_id = storage->getStorageID();
            String database_name = res_id.getDatabaseName();
            if (database_name != SYSTEM_DATABASE) /// If (database_name == SYSTEM_DATABASE) then we have already checked it (see isSystemStorage() above).
                return check_database_and_table_name(database_name, res_id.getTableName());
        }
        return false;
    }

    return check_database_and_table_name(table_id.getDatabaseName(), table_id.getTableName());
}

void DatabaseCatalog::assertDatabaseExists(const String & database_name) const
{
    if (database_name.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Database name cannot be empty");

    DatabasePtr db;
    {
        std::lock_guard lock{databases_mutex};
        if (auto it = databases.find(database_name); it != databases.end())
            db = it->second;
    }
    if (!db)
    {
        DatabaseNameHints hints(*this);
        auto names = hints.getHints(database_name);
        if (names.empty())
        {
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(database_name));
        }

        throw Exception(
            ErrorCodes::UNKNOWN_DATABASE,
            "Database {} does not exist. Maybe you meant {}?",
            backQuoteIfNeed(database_name),
            backQuoteIfNeed(names[0]));
    }
}

bool DatabaseCatalog::hasDatalakeCatalogs() const
{
    std::lock_guard lock{databases_mutex};
    return databases.size() != databases_without_datalake_catalogs.size();
}

bool DatabaseCatalog::isDatalakeCatalog(const String & database_name) const
{
    std::lock_guard lock{databases_mutex};
    return databases.contains(database_name) && !databases_without_datalake_catalogs.contains(database_name);
}

bool DatabaseCatalog::hasRemoteDatabases() const
{
    std::lock_guard lock{databases_mutex};
    return databases.size() != databases_without_remote.size();
}

bool DatabaseCatalog::isRemoteDatabase(const String & database_name) const
{
    std::lock_guard lock{databases_mutex};
    return databases.contains(database_name) && !databases_without_remote.contains(database_name);
}

void DatabaseCatalog::assertDatabaseDoesntExist(const String & database_name) const
{
    std::lock_guard lock{databases_mutex};
    assertDatabaseDoesntExistUnlocked(database_name);
}

void DatabaseCatalog::assertDatabaseDoesntExistUnlocked(const String & database_name) const
{
    chassert(!database_name.empty());
    if (databases.contains(database_name))
        throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS, "Database {} already exists", backQuoteIfNeed(database_name));
}

void DatabaseCatalog::attachDatabase(const String & database_name, const DatabasePtr & database)
{
    std::lock_guard lock{databases_mutex};
    /// Shutdown sets the flag before it copies the databases under this mutex, so a database attached later never shuts down.
    if (is_shutting_down)
        throw Exception(ErrorCodes::ABORTED, "Cannot attach database {}, the server is shutting down", backQuoteIfNeed(database_name));
    attachDatabaseUnlocked(database_name, database);
}

void DatabaseCatalog::attachDatabaseUnlocked(const String & database_name, const DatabasePtr & database)
{
    assertDatabaseDoesntExistUnlocked(database_name);
    databases.emplace(database_name, database);
    if (!database->isDatalakeCatalog())
        databases_without_datalake_catalogs.emplace(database_name, database);
    if (!database->isRemoteDatabase())
        databases_without_remote.emplace(database_name, database);

    NOEXCEPT_SCOPE({
        UUID db_uuid = database->getUUID();
        if (db_uuid != UUIDHelpers::Nil)
            addUUIDMapping(db_uuid, database, nullptr);
    });
}


DatabasePtr DatabaseCatalog::detachDatabase(ContextPtr local_context, const String & database_name, bool drop, bool check_empty)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseCatalog::detachDatabase");
    if (database_name == TEMPORARY_DATABASE)
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Cannot detach database with temporary tables.");
    chassert(!database_name.empty());
    DatabasePtr db;
    {
        std::lock_guard lock{databases_mutex};
        if (auto it = databases.find(database_name); it != databases.end())
        {
            db = it->second;

            UUID db_uuid = db->getUUID();
            if (db_uuid != UUIDHelpers::Nil)
                removeUUIDMapping(db_uuid);
            databases.erase(database_name);
        }
        if (auto it = databases_without_datalake_catalogs.find(database_name); it != databases_without_datalake_catalogs.end())
            databases_without_datalake_catalogs.erase(it);
        if (auto it = databases_without_remote.find(database_name); it != databases_without_remote.end())
            databases_without_remote.erase(it);
    }
    if (!db)
    {
        DatabaseNameHints hints(*this);
        auto names = hints.getHints(database_name);
        if (names.empty())
        {
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(database_name));
        }

        throw Exception(
            ErrorCodes::UNKNOWN_DATABASE,
            "Database {} does not exist. Maybe you meant {}?",
            backQuoteIfNeed(database_name),
            backQuoteIfNeed(names[0]));
    }
    if (check_empty)
    {
        try
        {
            if (!db->empty())
                throw Exception(ErrorCodes::DATABASE_NOT_EMPTY, "New table appeared in database being dropped or detached. Try again.");
            if (!drop)
                db->assertCanBeDetached(false);
        }
        catch (...)
        {
            std::lock_guard lock{databases_mutex};
            attachDatabaseUnlocked(database_name, db);
            throw;
        }
    }
    db->shutdown();

    if (drop)
    {
        UUID db_uuid = db->getUUID();
        auto default_db_disk = getContext()->getDatabaseDisk();

        try
        {
            /// Delete the database.
            db->drop(local_context);
        }
        catch (...)
        {
            std::lock_guard lock{databases_mutex};
            attachDatabaseUnlocked(database_name, db);
            throw;
        }

        /// Databases managed by Shared Catalog keep no metadata on disk.
        /// Skip the removal to avoid a needless metadata-disk transaction that could fail.
#if CLICKHOUSE_CLOUD
        const bool managed_by_shared_catalog = SharedDatabaseCatalog::initialized() && SharedDatabaseCatalog::isDatabaseEngineSupported(db->getEngineName());
#else
        const bool managed_by_shared_catalog = false;
#endif

        if (!managed_by_shared_catalog)
        {
            /// Old ClickHouse versions did not store database.sql files
            /// Remove metadata dir (if exists) to avoid recreation of .sql file on server startup
            default_db_disk->removeDirectoryIfExists(pathToGenericString(getMetadataDirPath(database_name)));
            default_db_disk->removeFileIfExists(pathToGenericString(getMetadataFilePath(database_name)));
        }

        if (db_uuid != UUIDHelpers::Nil)
            removeUUIDMappingFinally(db_uuid);
    }
    return db;
}

/// Moves the dependencies of the tables of the renamed databases to their new names.
/// The tables they depend on keep their names, except that a table whose dependencies were recomputed
/// from its stored definition against the new database name gets exactly those (see `RecomputedDependencies`).
static void renameDatabasesInGraph(
    TablesDependencyGraph & graph,
    const DatabaseCatalog::DatabaseRenames & renames,
    TableNamesSet DatabaseCatalog::RecomputedDependencies::*recomputed_field)
{
    std::vector<std::pair<StorageID, std::vector<StorageID>>> moved;
    std::vector<std::pair<StorageID, const TableNamesSet *>> recomputed_moved;
    for (const auto & rename : renames)
    {
        for (const auto & table_name : rename.tables)
        {
            auto dependencies = graph.removeDependencies(StorageID{rename.old_name, table_name}, /* remove_isolated_tables= */ true);
            if (auto recomputed = rename.recomputed_dependencies.find(table_name); recomputed != rename.recomputed_dependencies.end())
                recomputed_moved.emplace_back(StorageID{rename.new_name, table_name}, &(recomputed->second.*recomputed_field));
            else if (!dependencies.empty())
                moved.emplace_back(StorageID{rename.new_name, table_name}, std::move(dependencies));
        }
    }

    for (const auto & [table_id, dependencies] : moved)
        graph.addDependencies(table_id, dependencies);
    for (const auto & [table_id, dependencies] : recomputed_moved)
        graph.addDependencies(table_id, *dependencies);
}

void DatabaseCatalog::updateDatabaseName(
    const String & old_name,
    const String & new_name,
    const Strings & tables_in_database,
    const RecomputedDependenciesByTable & recomputed_dependencies)
{
    renameDatabases({{old_name, new_name, tables_in_database, recomputed_dependencies}}, /* keep_source_view_dependencies= */ false);
}

void DatabaseCatalog::renameDatabases(const DatabaseRenames & renames, bool keep_source_view_dependencies, bool check_cyclic_dependencies)
{
    chassert(!renames.empty());

    /// The new database name of every renamed table by its old name.
    std::unordered_map<QualifiedTableName, String> new_database_names;
    for (const auto & rename : renames)
        for (const auto & table_name : rename.tables)
            new_database_names.emplace(QualifiedTableName{rename.old_name, table_name}, rename.new_name);

    auto renamed = [&](const StorageID & table_id)
    {
        auto it = new_database_names.find(table_id.getQualifiedName());
        return it == new_database_names.end() ? table_id : StorageID{it->second, table_id.table_name};
    };

    std::lock_guard lock{databases_mutex};

    /// Re-check under the same lock as the rewrite: a concurrent `CREATE TABLE` in another database may
    /// have added an edge to a table under the new name since the preflight check of the caller.
    /// Nothing is modified yet, so the exception leaves the catalog intact.
    if (check_cyclic_dependencies)
        checkDatabasesCanBeRenamedWithNoCyclicDependenciesUnlocked(renames);

    /// All the old names are released before any new name is taken, so that the databases can swap names.
    auto rename_in = [&](Databases & map)
    {
        std::vector<std::pair<String, DatabasePtr>> renamed_databases;
        for (const auto & rename : renames)
            if (auto node = map.extract(rename.old_name))
                renamed_databases.emplace_back(rename.new_name, std::move(node.mapped()));

        for (auto & [new_name, database] : renamed_databases)
        {
            [[maybe_unused]] bool inserted = map.emplace(new_name, std::move(database)).second;
            chassert(inserted);
        }
    };

    for (const auto & rename : renames)
        chassert(databases.contains(rename.old_name));
    rename_in(databases);
    rename_in(databases_without_datalake_catalogs);
    rename_in(databases_without_remote);

    /// The recomputed dependencies are applied here, in the same critical section that publishes the new names,
    /// so that the graphs are already correct when the renamed databases become observable.
    renameDatabasesInGraph(referential_dependencies, renames, &RecomputedDependencies::referential_dependencies);
    renameDatabasesInGraph(loading_dependencies, renames, &RecomputedDependencies::loading_dependencies);

    /// All the edges of the renamed tables are removed before any is added back, as the old and the new names overlap.
    std::vector<std::pair<StorageID, StorageID>> view_edges;
    for (const auto & [old_name, _] : new_database_names)
    {
        StorageID table_id{old_name};
        for (const auto & source : view_dependencies.getDependents(table_id))
            view_edges.emplace_back(source, table_id);
        for (const auto & view : view_dependencies.getDependencies(table_id))
            view_edges.emplace_back(table_id, view);
    }

    for (const auto & [source, view] : view_edges)
        view_dependencies.removeDependency(source, view, /* remove_isolated_tables= */ true);
    /// The definition of a materialized view is not rewritten, so its source keeps the name it has in the definition.
    for (const auto & [source, view] : view_edges)
        addViewDependencyUnlocked(keep_source_view_dependencies ? source : renamed(source), renamed(view));

    /// `plain_view_dependencies` is re-keyed on the view side only: a renamed table may be a plain view,
    /// and it moves into its new database. The source side stays where it is: a source is written in the
    /// definition of a view either qualified, and then it keeps naming the database written there, or without
    /// a database, and then it is resolved against the database of the view - which is what the recomputed
    /// dependencies of the views of the renamed databases express.
    std::vector<std::pair<StorageID, StorageID>> plain_view_edges;
    for (const auto & rename : renames)
    {
        for (const auto & table_name : rename.tables)
        {
            StorageID old_view_id{rename.old_name, table_name};
            StorageID new_view_id{rename.new_name, table_name};
            auto sources = plain_view_dependencies.getDependents(old_view_id);
            for (const auto & source : sources)
                plain_view_dependencies.removeDependency(source, old_view_id, /* remove_isolated_tables= */ true);

            if (auto recomputed = rename.recomputed_dependencies.find(table_name); recomputed != rename.recomputed_dependencies.end())
            {
                for (const auto & source : recomputed->second.plain_view_dependencies)
                    plain_view_edges.emplace_back(StorageID{source}, new_view_id);
            }
            else
            {
                for (const auto & source : sources)
                    plain_view_edges.emplace_back(source, new_view_id);
            }
        }
    }
    for (const auto & [source, view] : plain_view_edges)
        plain_view_dependencies.addDependency(source, view);
}

std::optional<DatabaseCatalog::RecomputedDependencies> DatabaseCatalog::getDependenciesRecomputedForNewName(
    const IDatabase & database,
    const String & table_name,
    const StoragePtr & table,
    const QualifiedTableName & new_name,
    ContextPtr query_context,
    bool is_database_rename)
{
    bool is_ordinary_view = dynamic_cast<const StorageView *>(table.get()) != nullptr;
    const auto * alias = dynamic_cast<const StorageAlias *>(table.get());
    bool is_alias_to_own_database = alias && alias->isTargetDatabaseOwnDatabase();
    if (!is_ordinary_view && !is_alias_to_own_database)
        return std::nullopt;

    /// The target of such an alias follows it into the new database, and a target equal to the alias itself
    /// is erased from the dependencies below, so it would escape the cycle check.
    if (is_alias_to_own_database && alias->getTargetTableName() == new_name.table)
        throw Exception(
            ErrorCodes::INFINITE_LOOP,
            "Cannot move {}.{} to {}, because the Alias table would refer to itself",
            backQuoteIfNeed(database.getDatabaseName()),
            backQuoteIfNeed(table_name),
            new_name.getFullName());

    auto ast = database.getCreateTableQuery(table_name, query_context);
    if (is_ordinary_view)
    {
        /// The query of the loaded view is the one the view reads, so take it rather than the stored definition.
        auto & create = ast->as<ASTCreateQuery &>();
        auto metadata = table->getInMemoryMetadataPtr(query_context, false);
        create.replace(create.select, metadata->getSelectQuery().inner_query->clone());
    }
    auto global_context = query_context->getGlobalContext();

    /// The visitor erases the name it is given from the dependencies. For an ordinary view it is given the
    /// current name, so that a reference to the destination stays visible and is rejected below.
    QualifiedTableName name_to_erase = is_ordinary_view ? QualifiedTableName{database.getDatabaseName(), table_name} : new_name;
    /// The names which are resolved in the context of the query that runs the view (e.g. of `joinGet`) do not follow
    /// the view into the new database. They are resolved against a placeholder database here, which no real database
    /// can be named like, and then bound as they were bound before the move, see `bind_execution_time_names` below.
    const String unbound_database("\0unbound", 8);
    auto dependencies = getDependenciesFromCreateQuery(
        global_context, name_to_erase, ast, new_name.database, /*can_throw*/ false, /*validate_current_database*/ false,
        /*max_expanded_ast_elements*/ 0, unbound_database);

    /// The dependencies count a name which is a table only in a session with `enable_global_with_statement` disabled,
    /// e.g. the reference of a recursive common table expression to itself, which is named like the view. The view
    /// refers to itself there before the move as well, so only a reference which is a table with the setting enabled is rejected.
    auto self_reference_dependencies = is_ordinary_view
        ? getDependenciesFromCreateQuery(
              global_context, name_to_erase, ast, new_name.database, /*can_throw*/ false, /*validate_current_database*/ false,
              /*max_expanded_ast_elements*/ 0, unbound_database, /*enable_global_with_statement*/ true).dependencies
        : TableNamesSet{};

    auto has_unbound_names = [&](const TableNamesSet & names)
    {
        return std::ranges::any_of(names, [&](const QualifiedTableName & name) { return name.database == unbound_database; });
    };

    if (has_unbound_names(dependencies.dependencies) || has_unbound_names(dependencies.plain_view_dependencies)
        || has_unbound_names(self_reference_dependencies))
    {
        /// An execution-time name was bound to the current database of the query which created or altered the view,
        /// and the session which renames it may have another current database. So the binding is taken from the edges
        /// recorded under the current name: an edge to a table named like the unbound name, preferably one which
        /// the definition does not explain by a name bound to the database of the view or written with a database.
        const String & old_database = database.getDatabaseName();
        auto old_dependencies = getDependenciesFromCreateQuery(
            global_context, name_to_erase, ast, old_database, /*can_throw*/ false, /*validate_current_database*/ false,
            /*max_expanded_ast_elements*/ 0, unbound_database);

        auto & catalog = instance();
        const StorageID old_id{old_database, table_name};
        const auto old_referential_edges = catalog.getReferentialDependencies(old_id);
        const auto old_plain_view_edges = catalog.getPlainViewSources(old_id);
        const String & current_database = query_context->getCurrentDatabase();

        auto bind_execution_time_names = [&](TableNamesSet & names, const std::vector<StorageID> & old_edges, const TableNamesSet & old_names)
        {
            /// An edge which the definition does not explain comes from an execution-time name, so it is kept as is.
            /// Such a name can evaluate to another table name against the placeholder (e.g. through `currentDatabase`),
            /// so an edge left unmatched by the names below is still its binding.
            TableNamesSet unexplained;
            TableNamesSet explained;
            for (const auto & edge : old_edges)
            {
                auto edge_name = edge.getQualifiedName();
                bool is_explained = old_names.contains(edge_name);
                /// When the whole database is renamed, no session can have the old name as its current database anymore.
                if (is_database_rename && edge_name.database == old_database)
                    edge_name.database = new_name.database;
                (is_explained ? explained : unexplained).insert(std::move(edge_name));
            }

            TableNamesSet result = unexplained;
            TableNamesSet matched_unexplained;
            NameSet unmatched_tables;
            for (const auto & name : names)
            {
                if (name.database != unbound_database)
                {
                    result.insert(name);
                    continue;
                }

                auto has_table = [&](const QualifiedTableName & edge_name) { return edge_name.table == name.table; };
                bool is_matched = false;
                for (const auto & edge_name : unexplained | std::views::filter(has_table))
                {
                    matched_unexplained.insert(edge_name);
                    is_matched = true;
                }
                if (is_matched)
                    continue;

                for (const auto & edge_name : explained | std::views::filter(has_table))
                {
                    result.insert(edge_name);
                    is_matched = true;
                }
                if (!is_matched)
                    unmatched_tables.insert(name.table);
            }

            /// No edge is recorded for such a name (e.g. it named the view itself), so bind it as `CREATE` would.
            if (matched_unexplained.size() == unexplained.size())
            {
                for (const auto & unmatched_table : unmatched_tables)
                    result.insert(QualifiedTableName{current_database, unmatched_table});
            }

            names = std::move(result);
        };

        bind_execution_time_names(dependencies.dependencies, old_referential_edges, old_dependencies.dependencies);
        bind_execution_time_names(self_reference_dependencies, old_referential_edges, old_dependencies.dependencies);
        bind_execution_time_names(dependencies.plain_view_dependencies, old_plain_view_edges, old_dependencies.plain_view_dependencies);
    }

    if (is_ordinary_view && self_reference_dependencies.contains(new_name))
        throw Exception(
            ErrorCodes::INFINITE_LOOP,
            "Cannot move {}.{} to {}, because the view would refer to itself",
            backQuoteIfNeed(database.getDatabaseName()),
            backQuoteIfNeed(table_name),
            new_name.getFullName());

    /// A reference to the new name which is not rejected above is a table only where the view refers to itself anyway.
    dependencies.dependencies.erase(new_name);
    dependencies.plain_view_dependencies.erase(new_name);

    auto loading_dependencies = getLoadingDependenciesFromCreateQuery(global_context, new_name, ast, new_name.database);

    return RecomputedDependencies{
        std::move(dependencies.dependencies), std::move(loading_dependencies), std::move(dependencies.plain_view_dependencies)};
}

void DatabaseCatalog::updateMetadataFile(const String & database_name, const ASTPtr & create_query)
{
    std::lock_guard lock{databases_mutex};
    if (!create_query)
        throw Exception(ErrorCodes::THERE_IS_NO_QUERY, "Unable to show the create query of database {}", backQuoteIfNeed(database_name));

    auto * ast_create_query = create_query->as<ASTCreateQuery>();
    ast_create_query->attach = true;

    WriteBufferFromOwnString statement_buf;
    IAST::FormatSettings format_settings(/*one_line=*/false);
    ast_create_query->format(statement_buf, format_settings);
    writeChar('\n', statement_buf);
    String statement = statement_buf.str();

    auto metadata_file_path = getMetadataFilePath(database_name);
    auto metadata_tmp_file_path = getMetadataTmpFilePath(database_name);
    auto default_db_disk = getContext()->getDatabaseDisk();

    writeMetadataFile(
        default_db_disk,
        pathToGenericString(metadata_tmp_file_path),
        /*content=*/statement,
        getContext()->getSettingsRef()[Setting::fsync_metadata]);

    try
    {
        /// rename atomically replaces the old file with the new one.
        default_db_disk->replaceFile(pathToGenericString(metadata_tmp_file_path), pathToGenericString(metadata_file_path));
    }
    catch (...)
    {
        default_db_disk->removeFileIfExists(pathToGenericString(metadata_tmp_file_path));
        throw;
    }
}

DatabasePtr DatabaseCatalog::getDatabase(std::string_view database_name) const
{
    chassert(!database_name.empty());
    DatabasePtr db;
    {
        std::lock_guard lock{databases_mutex};
        if (auto it = databases.find(database_name); it != databases.end())
            db = it->second;
    }

    if (!db)
    {
        DatabaseNameHints hints(*this);
        auto names = hints.getHints(std::string{database_name});
        if (names.empty())
        {
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(database_name));
        }

        throw Exception(
            ErrorCodes::UNKNOWN_DATABASE,
            "Database {} does not exist. Maybe you meant {}?",
            backQuoteIfNeed(database_name),
            backQuoteIfNeed(names[0]));
    }
    return db;
}

DatabasePtr DatabaseCatalog::tryGetDatabase(std::string_view database_name) const
{
    chassert(!database_name.empty());
    std::lock_guard lock{databases_mutex};
    auto it = databases.find(database_name);
    if (it == databases.end())
        return {};
    return it->second;
}

DatabasePtr DatabaseCatalog::getDatabase(const UUID & uuid) const
{
    auto db_and_table = tryGetByUUID(uuid);
    if (!db_and_table.first || db_and_table.second)
        throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database UUID {} does not exist", uuid);
    return db_and_table.first;
}

DatabasePtr DatabaseCatalog::tryGetDatabase(const UUID & uuid) const
{
    chassert(uuid != UUIDHelpers::Nil);
    auto db_and_table = tryGetByUUID(uuid);
    if (!db_and_table.first || db_and_table.second)
        return {};
    return db_and_table.first;
}

bool DatabaseCatalog::isDatabaseExist(std::string_view database_name) const
{
    chassert(!database_name.empty());
    std::lock_guard lock{databases_mutex};
    return databases.contains(database_name);
}

Databases DatabaseCatalog::getDatabases(GetDatabasesOptions options) const
{
    std::lock_guard lock{databases_mutex};
    if (options.with_datalake_catalogs && options.with_remote_databases)
        return databases;

    if (options.with_datalake_catalogs)
        return databases_without_remote;

    if (options.with_remote_databases)
        return databases_without_datalake_catalogs;

    Databases res;
    for (const auto & [database_name, database] : databases_without_datalake_catalogs)
    {
        if (databases_without_remote.contains(database_name))
            res.emplace(database_name, database);
    }
    return res;
}

void DatabaseCatalog::assertNotTemporaryDatabase(std::string_view database_name)
{
    if (database_name == TEMPORARY_DATABASE)
        throw Exception(ErrorCodes::DATABASE_ACCESS_DENIED, "Direct access to `{}` database is not allowed", TEMPORARY_DATABASE);
}

bool DatabaseCatalog::isTableExist(const DB::StorageID & table_id, ContextPtr context_) const
{
    if (table_id.hasUUID())
        return tryGetByUUID(table_id.uuid).second != nullptr;

    /// A name in the database of temporary tables is not resolved, the same way as in `getTableImpl`:
    /// it is the name of a temporary table of some session, not necessarily of this one.
    if (table_id.database_name == TEMPORARY_DATABASE)
        return false;

    DatabasePtr db;
    {
        std::lock_guard lock{databases_mutex};
        auto iter = databases.find(table_id.database_name);
        if (iter != databases.end())
            db = iter->second;
    }
    return db && db->isTableExist(table_id.table_name, context_);
}

void DatabaseCatalog::assertTableDoesntExist(const StorageID & table_id, ContextPtr context_) const
{
    if (isTableExist(table_id, context_))
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {} already exists.", table_id);
}

DatabasePtr DatabaseCatalog::getDatabaseForTemporaryTables() const
{
    return getDatabase(TEMPORARY_DATABASE);
}

DatabasePtr DatabaseCatalog::getSystemDatabase() const
{
    return getDatabase(SYSTEM_DATABASE);
}

void DatabaseCatalog::addUUIDMapping(const UUID & uuid)
{
    addUUIDMapping(uuid, nullptr, nullptr);
}

void DatabaseCatalog::addUUIDMapping(const UUID & uuid, const DatabasePtr & database, const StoragePtr & table)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    chassert(database || !table);
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    auto [it, inserted] = map_part.map.try_emplace(uuid, database, table);
    if (inserted)
    {
        /// Mapping must be locked before actually inserting something
        chassert((!database && !table));
        return;
    }

    auto & prev_database = it->second.first;
    auto & prev_table = it->second.second;
    chassert(prev_database || !prev_table);

    if (!prev_database && database)
    {
        /// It's empty mapping, it was created to "lock" UUID and prevent collision. Just update it.
        prev_database = database;
        prev_table = table;
        return;
    }

    /// We are trying to replace existing mapping (prev_database != nullptr), it's logical error
    if (database || table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mapping for table with UUID={} already exists", uuid);
    /// Normally this should never happen, but it's possible when the same UUIDs are explicitly specified in different CREATE queries,
    /// so it's not LOGICAL_ERROR
    throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Mapping for table with UUID={} already exists. It happened due to UUID collision, "
                    "most likely because some not random UUIDs were manually specified in CREATE queries.", uuid);
}

void DatabaseCatalog::removeUUIDMapping(const UUID & uuid)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    auto it = map_part.map.find(uuid);
    if (it == map_part.map.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mapping for table with UUID={} doesn't exist", uuid);
    it->second = {nullptr, nullptr};
}

void DatabaseCatalog::removeUUIDMappingFinally(const UUID & uuid)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    if (!map_part.map.erase(uuid))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mapping for table with UUID={} doesn't exist", uuid);
}

void DatabaseCatalog::updateUUIDMapping(const UUID & uuid, DatabasePtr database, StoragePtr table)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    chassert(database && table);
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    auto it = map_part.map.find(uuid);
    if (it == map_part.map.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mapping for table with UUID={} doesn't exist", uuid);
    auto & prev_database = it->second.first;
    auto & prev_table = it->second.second;
    chassert(prev_database && prev_table);
    prev_database = std::move(database);
    prev_table = std::move(table);
}

bool DatabaseCatalog::replaceUnusedTableInUUIDMapping(const UUID & uuid, const StoragePtr & old_table, StoragePtr new_table)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    chassert(old_table && new_table);
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    auto it = map_part.map.find(uuid);
    if (it == map_part.map.end() || it->second.second != old_table)
        return false;
    /// The mapping and the caller.
    if (old_table.use_count() != 2)
        return false;
    it->second.second = std::move(new_table);
    return true;
}

bool DatabaseCatalog::hasUUIDMapping(const UUID & uuid)
{
    chassert(uuid != UUIDHelpers::Nil && getFirstLevelIdx(uuid) < uuid_map.size());
    UUIDToStorageMapPart & map_part = uuid_map[getFirstLevelIdx(uuid)];
    std::lock_guard lock{map_part.mutex};
    return map_part.map.contains(uuid);
}

std::unique_ptr<DatabaseCatalog> DatabaseCatalog::database_catalog;

DatabaseCatalog::DatabaseCatalog(ContextMutablePtr global_context_)
    : WithMutableContext(global_context_)
    , referential_dependencies{"ReferentialDeps"}
    , loading_dependencies{"LoadingDeps"}
    , view_dependencies{"ViewDeps"}
    , plain_view_dependencies{"PlainViewDeps"}
    , log(getLogger("DatabaseCatalog"))
    , first_async_drop_in_queue(tables_marked_dropped.end())
{
}

DatabaseCatalog & DatabaseCatalog::init(ContextMutablePtr global_context_)
{
    if (database_catalog)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Database catalog is initialized twice. This is a bug.");
    }

    database_catalog.reset(new DatabaseCatalog(global_context_));

    return *database_catalog;
}

DatabaseCatalog & DatabaseCatalog::instance()
{
    if (!database_catalog)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Database catalog is not initialized. This is a bug.");
    }

    return *database_catalog;
}

void DatabaseCatalog::shutdown(std::function<void()> shutdown_system_logs)
{
    auto compoment_guard = Coordination::setCurrentComponent("DatabaseCatalog::shutdown");
    // The catalog might not be initialized yet by init(global_context). It can
    // happen if some exception was thrown on first steps of startup.
    if (database_catalog)
    {
        database_catalog->shutdownImpl(std::move(shutdown_system_logs));
    }
}

DatabasePtr DatabaseCatalog::getDatabase(const String & database_name, ContextPtr local_context) const
{
    String resolved_database = local_context->resolveDatabase(database_name);
    return getDatabase(resolved_database);
}

void DatabaseCatalog::addViewDependencyUnlocked(const StorageID & source_table_id, const StorageID & view_id)
{
    /// By name only, see the comment for `view_dependencies`.
    view_dependencies.addDependency(StorageID{source_table_id.getQualifiedName()}, StorageID{view_id.getQualifiedName()});
}

void DatabaseCatalog::removeViewDependency(const StorageID & source_table_id, const StorageID & view_id)
{
    std::lock_guard lock{databases_mutex};
    view_dependencies.removeDependency(StorageID{source_table_id.getQualifiedName()}, StorageID{view_id.getQualifiedName()}, /* remove_isolated_tables= */ true);
}

std::vector<StorageID> DatabaseCatalog::getDependentViews(const StorageID & source_table_id) const
{
    std::lock_guard lock{databases_mutex};
    auto views = view_dependencies.getDependencies(source_table_id);
    /// See the comment for `view_dependencies`.
    chassert(std::ranges::none_of(views, &StorageID::hasUUID));
    return views;
}

void DatabaseCatalog::addPlainViewDependencies(const QualifiedTableName & table_name, const TableNamesSet & new_plain_view_dependencies)
{
    if (new_plain_view_dependencies.empty())
        return;
    std::lock_guard lock{databases_mutex};
    for (const auto & source_table : new_plain_view_dependencies)
        plain_view_dependencies.addDependency(StorageID{source_table}, StorageID{table_name});
}

void DatabaseCatalog::removePlainViewDependencies(const StorageID & view_id)
{
    std::lock_guard lock{databases_mutex};
    StorageID view_by_name{view_id.database_name, view_id.table_name};
    for (const auto & source : plain_view_dependencies.getDependents(view_by_name))
        plain_view_dependencies.removeDependency(source, view_by_name, /* remove_isolated_tables= */ true);
}

std::vector<StorageID> DatabaseCatalog::getPlainViewSources(const StorageID & view_id) const
{
    std::lock_guard lock{databases_mutex};
    return plain_view_dependencies.getDependents(StorageID{view_id.database_name, view_id.table_name});
}

std::vector<StorageID> DatabaseCatalog::getAllDependentViews(const StorageID & source_table_id) const
{
    std::lock_guard lock{databases_mutex};
    auto result = view_dependencies.getDependencies(source_table_id);
    auto plain_views = plain_view_dependencies.getDependencies(source_table_id);
    result.insert(result.end(), plain_views.begin(), plain_views.end());
    return result;
}

std::vector<StorageID> DatabaseCatalog::takePlainViewDependents(const StorageID & source_table_id)
{
    std::lock_guard lock{databases_mutex};
    return plain_view_dependencies.removeDependencies(source_table_id, /* remove_isolated_tables= */ true);
}

std::vector<StorageID> DatabaseCatalog::takeSourceViewDependencies(const StorageID & source_table_id)
{
    std::lock_guard lock{databases_mutex};
    auto views = view_dependencies.getDependencies(source_table_id);
    for (const auto & view : views)
        view_dependencies.removeDependency(source_table_id, view, /* remove_isolated_tables= */ true);
    return views;
}

void DatabaseCatalog::addSourceViewDependencies(const StorageID & source_table_id, const std::vector<StorageID> & view_ids)
{
    if (view_ids.empty())
        return;
    std::lock_guard lock{databases_mutex};
    for (const auto & view_id : view_ids)
        addViewDependencyUnlocked(source_table_id, view_id);
}

std::vector<StorageID> DatabaseCatalog::getReadyDependentViews(const StorageID & source_table_id, const ContextPtr & query_context) const
{
    /// During server startup, not all dependent views may be registered yet.
    /// Return empty to prevent streaming engines from processing with a
    /// partial dependency graph, which would permanently lose data for
    /// views not yet loaded.
    auto global_context = Context::getGlobalContextInstance();
    if (global_context->getApplicationType() == Context::ApplicationType::SERVER
        && !global_context->isServerCompletelyStarted())
        return {};

    auto view_ids = getDependentViews(source_table_id);
    if (view_ids.empty())
        return {};

    for (const auto & view_id : view_ids)
    {
        auto view = tryGetTable(view_id, query_context);
        if (!view)
            return {};

        auto * materialized_view = dynamic_cast<StorageMaterializedView *>(view.get());
        if (materialized_view && !materialized_view->tryGetTargetTable())
            return {};
    }

    return view_ids;
}

DDLGuardPtr DatabaseCatalog::getDDLGuard(const String & database, const String & table, const IDatabase * expected_database)
{
    if (database.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot obtain lock for empty database");

    DDLGuardPtr guard;
    {
        std::unique_lock lock(ddl_guards_mutex);
        /// TSA does not support unique_lock
        auto db_guard_iter = TSA_SUPPRESS_WARNING_FOR_WRITE(ddl_guards).try_emplace(database).first;
        DatabaseGuard & db_guard = db_guard_iter->second;
        guard = std::make_unique<DDLGuard>(db_guard.table_guards, db_guard.database_ddl_mutex, std::move(lock), table, database);
    }

    if (expected_database && expected_database != tryGetDatabase(database).get())
        throw Exception(ErrorCodes::UNFINISHED, "The database {} was dropped or renamed concurrently", database);

    return guard;
}

DDLGuardPtr DatabaseCatalog::tryGetDDLGuard(
    const String & database, const String & table, const IDatabase * expected_database, std::chrono::milliseconds table_lock_timeout)
{
    if (database.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot obtain lock for empty database");

    DDLGuardPtr guard;
    {
        std::unique_lock lock(ddl_guards_mutex);
        auto db_guard_iter = TSA_SUPPRESS_WARNING_FOR_WRITE(ddl_guards).try_emplace(database).first;
        DatabaseGuard & db_guard = db_guard_iter->second;
        guard = std::make_unique<DDLGuard>(db_guard.table_guards, db_guard.database_ddl_mutex, std::move(lock), table, database, table_lock_timeout);
    }

    if (!guard->ownsTableLock())
        return guard;

    if (expected_database && expected_database != tryGetDatabase(database).get())
        throw Exception(ErrorCodes::UNFINISHED, "The database {} was dropped or renamed concurrently", database);

    return guard;
}

DDLGuardPtr DatabaseCatalog::tryGetDDLGuardForStorage(
    const StoragePtr & storage,
    const Poco::Timespan & timeout,
    std::function<bool()> is_alive)
{
    /// Wait in short chunks: each chunk blocks on the guard mutex and wakes up as soon as it is
    /// released, the chunk boundary only re-checks `is_alive` and the rename check below.
    static constexpr auto wait_chunk = std::chrono::milliseconds(50);

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(timeout.totalMicroseconds());
    /// A zero or exhausted budget still gets one attempt, `try_lock_for` degrades to `try_lock`.
    for (bool attempted = false; is_alive(); attempted = true)
    {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
        if (attempted && remaining <= std::chrono::milliseconds::zero())
            return nullptr;
        const auto attempt_timeout = std::max(std::chrono::milliseconds::zero(), std::min(wait_chunk, remaining));

        StorageID before = storage->getStorageID();
        DDLGuardPtr guard = tryGetDDLGuard(before.database_name, before.table_name, /*expected_database=*/nullptr, attempt_timeout);
        if (guard->ownsTableLock())
        {
            /// Re-check StorageID: a RENAME could have moved the storage while we were waiting.
            StorageID after = storage->getStorageID();
            if (after.database_name == before.database_name
                && after.table_name == before.table_name
                && after.uuid == before.uuid)
                return guard;
            continue;
        }

        /// An exclusive database DDL is running, waiting it out on the table mutex is pointless.
        if (guard->databaseLockBusy())
            return nullptr;
    }
    return nullptr;
}

DDLGuardPtr DatabaseCatalog::getDDLGuardForStorage(const StoragePtr & storage, const Poco::Timespan & timeout)
{
    auto guard = tryGetDDLGuardForStorage(storage, timeout);
    if (!guard)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
            "Cannot acquire the DDL guard for {}, lock_acquire_timeout is {} ms",
            storage->getStorageID().getNameForLogs(), timeout.totalMilliseconds());
    return guard;
}

DatabaseCatalog::DatabaseGuard & DatabaseCatalog::getDatabaseGuard(const String & database)
{
    DDLGuards::iterator db_guard_iter;
    {
        std::lock_guard lock(ddl_guards_mutex);
        db_guard_iter = ddl_guards.try_emplace(database).first;
    }
    DatabaseGuard & db_guard = db_guard_iter->second;
    return db_guard;
}

std::unique_lock<SharedMutex> DatabaseCatalog::getExclusiveDDLGuardForDatabase(const String & database)
{
    return std::unique_lock{getDatabaseGuard(database).database_ddl_mutex};
}

std::pair<std::unique_lock<SharedMutex>, std::unique_lock<SharedMutex>> DatabaseCatalog::getExclusiveDDLGuardsForDatabases(
    const String & first_database, const String & second_database)
{
    std::unique_lock first_lock{getDatabaseGuard(first_database).database_ddl_mutex, std::defer_lock};
    std::unique_lock second_lock{getDatabaseGuard(second_database).database_ddl_mutex, std::defer_lock};
    std::lock(first_lock, second_lock);
    return {std::move(first_lock), std::move(second_lock)};
}

std::unique_lock<SharedMutex> DatabaseCatalog::getLockForDropDatabase(const String & database)
{
    return std::unique_lock{getDatabaseGuard(database).restart_replica_mutex};
}

std::optional<std::shared_lock<SharedMutex>> DatabaseCatalog::tryGetLockForRestartReplica(const String & database)
{
    DatabaseGuard & db_guard = getDatabaseGuard(database);
    std::shared_lock lock(db_guard.restart_replica_mutex, std::defer_lock);
    if (lock.try_lock())
        return lock;
    return {};
}

bool DatabaseCatalog::isDictionaryExist(const StorageID & table_id) const
{
    auto storage = tryGetTable(table_id, getContext());
    bool storage_is_dictionary = storage && storage->isDictionary();

    return storage_is_dictionary;
}

StoragePtr DatabaseCatalog::getTable(const StorageID & table_id, ContextPtr local_context) const
{
#if CLICKHOUSE_CLOUD
    if (SharedDatabaseCatalog::initialized())
    {
        if (auto res = SharedDatabaseCatalog::instance().tryGetStorageFromIntentions(table_id, local_context))
            return res;
    }
#endif
    std::optional<Exception> exc;
    auto table = local_context->hasQueryContext() ?
        local_context->getQueryContext()->getOrCacheStorage(table_id, [&](){ return getTableImpl(table_id, local_context, &exc); }).second :
        getTableImpl(table_id, local_context, &exc).second;
    if (!table)
        throw Exception(*exc);
    return table;
}

StoragePtr DatabaseCatalog::tryGetTable(const StorageID & table_id, ContextPtr local_context) const
{
    return local_context->hasQueryContext() ?
        local_context->getQueryContext()->getOrCacheStorage(table_id, [&](){ return getTableImpl(table_id, local_context, nullptr); }).second :
        getTableImpl(table_id, local_context, nullptr).second;
}

DatabaseAndTable DatabaseCatalog::getDatabaseAndTable(const StorageID & table_id, ContextPtr local_context) const
{
    std::optional<Exception> exc;
    auto res = local_context->hasQueryContext() ?
        local_context->getQueryContext()->getOrCacheStorage(table_id, [&](){ return getTableImpl(table_id, local_context, &exc); }) :
        getTableImpl(table_id, local_context, &exc);
    if (!res.second)
        throw Exception(*exc);
    return res;
}

DatabaseAndTable DatabaseCatalog::tryGetDatabaseAndTable(const StorageID & table_id, ContextPtr local_context) const
{
    return local_context->hasQueryContext() ?
        local_context->getQueryContext()->getOrCacheStorage(table_id, [&](){ return getTableImpl(table_id, local_context, nullptr); }) :
        getTableImpl(table_id, local_context, nullptr);
}

void DatabaseCatalog::loadMarkedAsDroppedTables()
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseCatalog::loadMarkedAsDroppedTables");
    // Because some DBs might have a `disk` setting defining the disk to store the table metadata files,
    // we need to check the dropped metadata on these disks, not just the default database disk.
    std::map<String, std::pair<StorageID, DiskPtr>> dropped_metadata;
    String path = pathToGenericString(fs::path("metadata_dropped") / "");

    auto db_map = getDatabases(GetDatabasesOptions{.with_datalake_catalogs = true, .with_remote_databases = true});
    std::set<DiskPtr> metadata_disk_list;
    for (const auto & [_, db] : db_map)
    {
        auto db_disk = db->getDisk();
        if (!db_disk->existsDirectory(path))
            continue;

        metadata_disk_list.insert(std::move(db_disk));
    }

    /// Startup may already have dropped tables, e.g. `SystemLog::prepareUnionTable` replaces union tables.
    /// They are queued with their storage and their UUID mapping is still registered, so only drops of previous runs are loaded here.
    auto is_drop_queued = [this](const DiskPtr & disk, const String & metadata_path)
    {
        std::lock_guard lock(tables_marked_dropped_mutex);
        return std::ranges::any_of(tables_marked_dropped, [&](const TableMarkedAsDropped & dropped)
        {
            return dropped.metadata_path == metadata_path && dropped.db_disk->getName() == disk->getName();
        });
    };

    /// /clickhouse_root/metadata_dropped/ contains files with metadata of tables,
    /// which where marked as dropped by Atomic databases.
    /// Data directories of such tables still exists in store/
    /// and metadata still exists in ZooKeeper for ReplicatedMergeTree tables.
    /// If server restarts before such tables was completely dropped,
    /// we should load them and enqueue cleanup to remove data from store/ and metadata from ZooKeeper
    for (const auto & db_disk : metadata_disk_list)
    {
        for (const auto it = db_disk->iterateDirectory(path); it->isValid(); it->next())
        {
            /// File name has the following format:
            /// database_name.table_name.uuid.sql

            auto sub_path_filename = it->name();

            /// Ignore unexpected files
            if (!sub_path_filename.ends_with(".sql"))
                continue;

            /// Process .sql files with metadata of tables which were marked as dropped
            StorageID dropped_id = StorageID::createEmpty();
            size_t dot_pos = sub_path_filename.find('.');
            if (dot_pos == std::string::npos)
                continue;
            dropped_id.database_name = unescapeForFileName(sub_path_filename.substr(0, dot_pos));

            size_t prev_dot_pos = dot_pos;
            dot_pos = sub_path_filename.find('.', prev_dot_pos + 1);
            if (dot_pos == std::string::npos)
                continue;
            dropped_id.table_name = unescapeForFileName(sub_path_filename.substr(prev_dot_pos + 1, dot_pos - prev_dot_pos - 1));

            prev_dot_pos = dot_pos;
            dot_pos = sub_path_filename.find('.', prev_dot_pos + 1);
            if (dot_pos == std::string::npos)
                continue;
            dropped_id.uuid = parse<UUID>(sub_path_filename.substr(prev_dot_pos + 1, dot_pos - prev_dot_pos - 1));

            String full_path = path + sub_path_filename;
            if (is_drop_queued(db_disk, full_path))
            {
                LOG_DEBUG(log, "Table {} was dropped during this startup and is already queued for removal", dropped_id.getNameForLogs());
                continue;
            }

            dropped_metadata.emplace(std::move(full_path), std::pair{std::move(dropped_id), db_disk});
        }
    }

    if (dropped_metadata.empty())
        return;

    LOG_INFO(log, "Found {} partially dropped tables. Will load them and retry removal.", dropped_metadata.size());

    ThreadPoolCallbackRunnerLocal<void> runner(getDatabaseCatalogDropTablesThreadPool().get(), ThreadName::DROP_TABLES);
    for (const auto & elem : dropped_metadata)
    {
        auto full_path = elem.first;
        auto storage_id = elem.second.first;
        auto db_disk = elem.second.second;
        runner.enqueueAndKeepTrack([this, full_path, storage_id, db_disk]()
        {
            this->addUUIDMapping(storage_id.uuid);
            this->enqueueDroppedTableCleanup(storage_id, nullptr, db_disk, full_path);
        });
    }
    runner.waitForAllToFinishAndRethrowFirstError();
}

String DatabaseCatalog::getPathForDroppedMetadata(const StorageID & table_id) const
{
    return pathToGenericString(fs::path("metadata_dropped")
        / fmt::format(
               "{}.{}.{}.sql",
               escapeForFileName(table_id.getDatabaseName()),
               escapeForFileName(table_id.getTableName()),
               toString(table_id.uuid)));
}

String DatabaseCatalog::getPathForMetadata(const StorageID & table_id) const
{
    auto database = getDatabase(table_id.getDatabaseName());
    auto * database_ptr = dynamic_cast<DatabaseOnDisk *>(database.get());

    if (!database_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to get metadata path from database {}", table_id.getDatabaseName());

    auto metadata_path = database_ptr->getMetadataPath();
    if (metadata_path.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty metadata path in database {}", table_id.getDatabaseName());

    return metadata_path + escapeForFileName(table_id.getTableName()) + ".sql";
}

void DatabaseCatalog::enqueueDroppedTableCleanup(
    const StorageID & table_id, StoragePtr table, DiskPtr db_disk, String dropped_metadata_path, bool ignore_delay)
{
    chassert(table_id.hasUUID());
    chassert(!table || table->getStorageID().uuid == table_id.uuid);
    chassert(dropped_metadata_path == getPathForDroppedMetadata(table_id));
    chassert(hasUUIDMapping(table_id.uuid));

    /// Table was removed from database. Enqueue removal of its data from disk.
    time_t drop_time = 0;
    bool skip_disk_cleanup = false;
    if (table)
    {
        drop_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
        /// Do not postpone removal of in-memory tables
        ignore_delay = ignore_delay || !table->storesDataOnDisk();
        table->is_dropped = true;
    }
    else
    {
        /// Try load table from metadata to drop it correctly (e.g. remove metadata from zk or remove data from all volumes)
        LOG_INFO(log, "Trying load partially dropped table {} from {}", table_id.getNameForLogs(), dropped_metadata_path);
        ASTPtr ast = DatabaseOnDisk::parseQueryFromMetadata(
            log, getContext(), db_disk, dropped_metadata_path, /*throw_on_error*/ false, /*remove_empty*/ false);
        auto * create = typeid_cast<ASTCreateQuery *>(ast.get());
        chassert(!create || create->uuid == table_id.uuid);

        if (create)
        {
            String data_path = pathToGenericString(getStoreDirPath(table_id.uuid));
            create->setDatabase(table_id.database_name);
            create->setTable(table_id.table_name);
            try
            {
                table = createTableFromAST(*create, table_id.getDatabaseName(), data_path, getContext(), LoadingStrictnessLevel::FORCE_RESTORE).second;
                table->is_dropped = true;
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot load partially dropped table " + table_id.getNameForLogs() +
                                            " from: " + dropped_metadata_path +
                                            ". Parsed query: " + create->formatForLogging() +
                                            ". Will remove metadata and " + data_path +
                                            ". Garbage may be left in ZooKeeper.");
            }

            /// Fail close: if the storage object could not be materialized but the
            /// metadata declares `leader_election = 1`, the table's data lives on
            /// shared object storage owned by another node. `removeRecursive` here
            /// would delete data the live leader still owns. Skip per-disk cleanup
            /// instead — leaking the metadata file is preferable to destroying
            /// shared data on a transient load failure.
            if (!table && create->storage && create->storage->settings)
            {
                /// The last occurrence of the setting: a definition may state it several times, and the last
                /// one is the value that the table had.
                const Field * value = nullptr;
                for (const auto & change : create->storage->settings->changes)
                    if (change.name == "leader_election")
                        value = &change.value;

                if (value)
                {
                    try
                    {
                        skip_disk_cleanup = !value->isNull() && applyVisitor(FieldVisitorConvertToNumber<bool>(), *value);
                    }
                    catch (...) /// Ok: fail close on any parse error
                    {
                        /// Treat an unparsable `leader_election` value as fail close: we
                        /// cannot prove the table is local, so do not risk a destructive
                        /// `removeRecursive` against shared object storage.
                        skip_disk_cleanup = true;
                    }
                }
            }
        }
        else
        {
            LOG_WARNING(log, "Cannot parse metadata of partially dropped table {} from {}. Will remove metadata file and data directory. Garbage may be left in /store directory and ZooKeeper.", table_id.getNameForLogs(), dropped_metadata_path);
        }

        drop_time = db_disk->getLastModified(dropped_metadata_path).epochTime();
    }

    std::lock_guard lock(tables_marked_dropped_mutex);
    if (ignore_delay)
    {
        /// Insert it before first_async_drop_in_queue, so sync drop queries will have priority over async ones,
        /// but the queue will remain fair for multiple sync drop queries.
        tables_marked_dropped.emplace(
            first_async_drop_in_queue,
            TableMarkedAsDropped{table_id, table, db_disk, dropped_metadata_path, drop_time, skip_disk_cleanup});
    }
    else
    {
        tables_marked_dropped.push_back(
            {table_id,
             table,
             db_disk,
             dropped_metadata_path,
             drop_time
                 + static_cast<time_t>(getContext()->getServerSettings()[ServerSetting::database_atomic_delay_before_drop_table_sec]),
             skip_disk_cleanup});
        if (first_async_drop_in_queue == tables_marked_dropped.end())
            --first_async_drop_in_queue;
    }
    tables_marked_dropped_ids.insert(table_id.uuid);
    CurrentMetrics::add(CurrentMetrics::TablesToDropQueueSize, 1);

    /// If list of dropped tables was empty, start a drop task.
    /// If ignore_delay is set, schedule drop task as soon as possible.
    if (drop_task && (tables_marked_dropped.size() == 1 || ignore_delay))
        (*drop_task)->schedule();
}

void DatabaseCatalog::undropTable(const StorageID & table_id, std::function<void()> throw_if_cancelled)
{
    auto database = getDatabase(table_id.database_name);
    auto db_disk = database->getDisk();

    /// The table limit is checked below; wait for the database to finish loading first, otherwise
    /// its table list is incomplete and the check would undercount. Do it before taking
    /// `tables_marked_dropped_mutex`, because startup can drop tables.
    database->waitDatabaseStarted();

    String latest_metadata_dropped_path;
    TableMarkedAsDropped dropped_table;
    {
        std::lock_guard lock(tables_marked_dropped_mutex);
        auto latest_drop_time = std::numeric_limits<time_t>::min();
        auto it_dropped_table = tables_marked_dropped.end();
        for (auto it = tables_marked_dropped.begin(); it != tables_marked_dropped.end(); ++it)
        {
            auto storage_ptr = it->table;
            if (it->table_id.uuid == table_id.uuid &&
                it->table_id.database_name == table_id.database_name &&
                it->table_id.table_name == table_id.table_name)
            {
                it_dropped_table = it;
                dropped_table = *it;
                break;
            }
            /// If table uuid exists, only find tables with equal uuid.
            if (table_id.uuid != UUIDHelpers::Nil)
                continue;
            if (it->table_id.database_name == table_id.database_name &&
                it->table_id.table_name == table_id.table_name &&
                it->drop_time >= latest_drop_time)
            {
                latest_drop_time = it->drop_time;
                it_dropped_table = it;
                dropped_table = *it;
            }
        }
        if (it_dropped_table == tables_marked_dropped.end() || !dynamic_cast<DatabaseOnDisk *>(database.get()))
            throw Exception(ErrorCodes::UNKNOWN_TABLE,
                "Table {} is being dropped, has been dropped, or the database engine does not support UNDROP",
                table_id.getNameForLogs());
        if (!dropped_table.table)
            throw Exception(ErrorCodes::UNKNOWN_TABLE,
                "Table {} cannot be undropped because it could not be loaded",
                dropped_table.table_id.getNameForLogs());
        /// Check the limit before moving the metadata file: a table that cannot be attached must
        /// stay in the dropped-table queue, so that `UNDROP` can be retried after freeing a slot.
        if (auto * database_on_disk = dynamic_cast<DatabaseOnDisk *>(database.get()))
            database_on_disk->checkTablesLimit();

        latest_metadata_dropped_path = it_dropped_table->metadata_path;
        String table_metadata_path = getPathForMetadata(it_dropped_table->table_id);

        /// a table is successfully marked undropped,
        /// if and only if its metadata file was moved to a database.
        /// This maybe throw exception.
        db_disk->moveFile(latest_metadata_dropped_path, table_metadata_path);

        if (first_async_drop_in_queue == it_dropped_table)
            ++first_async_drop_in_queue;
        tables_marked_dropped.erase(it_dropped_table);
        /// Erase a single occurrence: the same UUID may be present more than once (CREATE OR REPLACE with a fixed UUID).
        auto id_it = tables_marked_dropped_ids.find(dropped_table.table_id.uuid);
        chassert(id_it != tables_marked_dropped_ids.end());
        if (id_it != tables_marked_dropped_ids.end())
            tables_marked_dropped_ids.erase(id_it);
        else
            LOG_ERROR(log, "Table {} is missing from tables_marked_dropped_ids while being undropped, it's a bug",
                      dropped_table.table_id.getNameForLogs());
        CurrentMetrics::sub(CurrentMetrics::TablesToDropQueueSize, 1);
    }

    LOG_INFO(log, "Attaching undropped table {} (metadata moved from {})",
             dropped_table.table_id.getNameForLogs(), latest_metadata_dropped_path);

    /// It's unsafe to create another instance while the old one exists
    /// We cannot wait on shared_ptr's refcount, so it's busy wait
    while (!isSharedPtrUnique(dropped_table.table))
    {
        if (throw_if_cancelled)
            throw_if_cancelled(); /// throws QUERY_WAS_CANCELLED if the query has been killed
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    dropped_table.table.reset();

    auto ast_attach = make_intrusive<ASTCreateQuery>();
    ast_attach->attach = true;
    ast_attach->setDatabase(dropped_table.table_id.database_name);
    ast_attach->setTable(dropped_table.table_id.table_name);

    auto query_context = Context::createCopy(getContext());
    /// Attach table needs to acquire ddl guard, that has already been acquired in undrop table,
    /// and cannot be acquired in the attach table again.
    InterpreterCreateQuery interpreter(ast_attach, query_context);
    interpreter.setForceAttach(true);
    interpreter.setForceRestoreData(true);
    interpreter.setDontNeedDDLGuard();  /// It's already locked by caller
    interpreter.execute();

    LOG_INFO(log, "Table {} was successfully undropped.", dropped_table.table_id.getNameForLogs());
}

std::tuple<size_t, size_t> DatabaseCatalog::getDroppedTablesCountAndInuseCount()
{
    std::lock_guard lock(tables_marked_dropped_mutex);

    size_t in_use_count = 0;
    for (const auto & item : tables_marked_dropped)
    {
        bool in_use = item.table && !isSharedPtrUnique(item.table);
        in_use_count += in_use;
    }
    return {tables_marked_dropped.size(), in_use_count};
}

time_t DatabaseCatalog::getMinDropTime()
{
    time_t min_drop_time = std::numeric_limits<time_t>::max();
    for (const auto & item : tables_marked_dropped)
    {
        min_drop_time = std::min(min_drop_time, item.drop_time);
    }
    return min_drop_time;
}

DatabaseCatalog::TablesMarkedAsDropped DatabaseCatalog::getTablesToDrop()
{
    time_t current_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    TablesMarkedAsDropped result;

    std::lock_guard lock(tables_marked_dropped_mutex);

    for (auto it = tables_marked_dropped.begin(); it != tables_marked_dropped.end();)
    {
        bool in_use = it->table && !isSharedPtrUnique(it->table);
        bool old_enough = it->drop_time <= current_time;
        if (!in_use && old_enough)
        {
            if (first_async_drop_in_queue == it)
                ++first_async_drop_in_queue;
            /// Advance before `splice`: after it, the iterator of the moved element belongs to `result`.
            auto to_move = it;
            ++it;
            result.splice(result.end(), tables_marked_dropped, to_move);
        }
        else
            ++it;
    }

    return result;
}

void DatabaseCatalog::rescheduleDropTableTask()
{
    std::lock_guard lock(tables_marked_dropped_mutex);

    if (tables_marked_dropped.empty())
        return;

    if (first_async_drop_in_queue != tables_marked_dropped.begin())
    {
        (*drop_task)->scheduleAfter(0);
        return;
    }

    time_t current_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    auto min_drop_time = getMinDropTime();
    time_t schedule_after_ms = min_drop_time > current_time ? (min_drop_time - current_time) * 1000 : 0;

    (*drop_task)->scheduleAfter(schedule_after_ms);
}

void DatabaseCatalog::dropTablesParallel(TablesMarkedAsDropped tables_to_drop)
{
    if (tables_to_drop.empty())
        return;

    ThreadPoolCallbackRunnerLocal<void> runner(getDatabaseCatalogDropTablesThreadPool().get(), ThreadName::DROP_TABLES);

    /// Handle cases when enqueueAndKeepTrack() **itself** throws, i.e. CANNOT_SCHEDULE_TASK
    auto it = tables_to_drop.begin();
    SCOPE_EXIT({
        runner.waitForAllToFinish();
        if (it != tables_to_drop.end())
        {
            std::lock_guard lock(tables_marked_dropped_mutex);
            tables_marked_dropped.splice(tables_marked_dropped.end(), tables_to_drop, it, tables_to_drop.end());
        }
    });

    for (; it != tables_to_drop.end(); ++it)
    {
        auto job = [this, table_iterator = it] ()
        {
            try
            {
                dropTableFinally(*table_iterator);

                /// The UUID mapping is gone (dropTableFinally above) but the id is still in
                /// tables_marked_dropped_ids until the guarded erase below: window for a same-UUID re-drop.
                FailPointInjection::pauseFailPoint(FailPoints::database_catalog_drop_finally_before_id_erase);

                /// The dropped storage is destroyed before the waiters of `DROP ... SYNC` see the drop finished.
                table_iterator->table.reset();

                TableMarkedAsDropped table_to_delete_without_lock;
                {
                    std::lock_guard lock(tables_marked_dropped_mutex);

                    /// Erase a single occurrence: the same UUID may be present more than once (CREATE OR REPLACE with a fixed UUID).
                    auto id_it = tables_marked_dropped_ids.find(table_iterator->table_id.uuid);
                    chassert(id_it != tables_marked_dropped_ids.end());
                    if (id_it != tables_marked_dropped_ids.end())
                        tables_marked_dropped_ids.erase(id_it);
                    else
                        LOG_ERROR(log, "Table {} is missing from tables_marked_dropped_ids while being dropped, it's a bug",
                                  table_iterator->table_id.getNameForLogs());

                    table_to_delete_without_lock = std::move(*table_iterator);

                    wait_table_finally_dropped.notify_all();
                }

                FailPointInjection::pauseFailPoint(FailPoints::database_catalog_drop_finally_after_notify);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot drop table " + table_iterator->table_id.getNameForLogs() +
                                            ". Will retry later.");
                std::lock_guard lock(tables_marked_dropped_mutex);

                table_iterator->drop_time = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()) + getContext()->getServerSettings()[ServerSetting::database_catalog_drop_error_cooldown_sec];
                tables_marked_dropped.emplace_back(std::move(*table_iterator));

                if (first_async_drop_in_queue == tables_marked_dropped.end())
                    --first_async_drop_in_queue;
            }
        };

        runner.enqueueAndKeepTrack(std::move(job));
    }

    runner.waitForAllToFinishAndRethrowFirstError();
}

void DatabaseCatalog::dropTableDataTask()
{
    /// Background task that removes data of tables which were marked as dropped by Atomic databases.
    /// Table can be removed when it's not used by queries and drop_delay_sec elapsed since it was marked as dropped.

    auto [drop_tables_count, drop_tables_in_use_count] = getDroppedTablesCountAndInuseCount();

    auto tables_to_drop = getTablesToDrop();

    if (!tables_to_drop.empty())
    {
        LOG_INFO(log, "Have {} tables in drop queue ({} of them are in use), will try drop {} tables",
            drop_tables_count, drop_tables_in_use_count, tables_to_drop.size());

        try
        {
            dropTablesParallel(std::move(tables_to_drop));
        }
        catch (...)
        {
            /// We don't re-throw exception, because we are in a background pool.
            tryLogCurrentException(log, "Cannot drop tables. Will retry later.");
        }
    }

    rescheduleDropTableTask();
}

void DatabaseCatalog::dropTableFinally(const TableMarkedAsDropped & table)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseCatalog::dropTableFinally");
    auto db_disk = table.db_disk;

    if (table.table)
    {
        table.table->drop();
    }

    /// Check if we are interested in a particular disk
    ///   or it is better to bypass it e.g. to avoid interactions with a remote storage
    auto is_disk_eligible_for_search = [](DiskPtr disk, std::shared_ptr<MergeTreeData> storage)
    {
        bool is_disk_eligible = !disk->isBroken() && !disk->isReadOnly();

        /// Disk is not actually used by MergeTree table
        if (is_disk_eligible && storage && !storage->getStoragePolicy()->tryGetVolumeIndexByDiskName(disk->getName()).has_value())
        {
            SearchOrphanedPartsDisks mode = (*storage->getSettings())[MergeTreeSetting::search_orphaned_parts_disks];
            is_disk_eligible = mode == SearchOrphanedPartsDisks::ANY || (mode == SearchOrphanedPartsDisks::LOCAL && !disk->isRemote());
        }

        return is_disk_eligible;
    };

    /// Storages whose data lives on shared object storage (for example, `MergeTree`
    /// with `leader_election = 1`) manage cleanup externally. Their own `drop()` has
    /// already skipped local cleanup; iterating disks here would have us retry the
    /// `removeRecursive` against a prefix that the leader has already deleted, and
    /// the per-table dropper retries indefinitely on every failure — hanging
    /// `DROP TABLE ... SYNC` on every node except the one that actually owned the
    /// data when it was dropped.
    ///
    /// If the storage object itself could not be materialized (`table.table` is
    /// null because `createTableFromAST` failed during dropped-metadata recovery),
    /// `enqueueDroppedTableCleanup` precomputes the same skip from the metadata
    /// AST — see `TableMarkedAsDropped::skip_disk_cleanup`.
    bool skip_disk_cleanup = table.skip_disk_cleanup
        || (table.table && table.table->dropSkipsDataDirectoryCleanup());
    if (skip_disk_cleanup)
    {
        LOG_INFO(log,
            "Skipping per-disk data cleanup of dropped table {}: storage manages its data externally",
            table.table_id.getNameForLogs());
    }
    else
    {
        /// Even if table is not loaded, try remove its data from disks.
        for (const auto & [disk_name, disk] : getContext()->getDisksMap())
        {
            String data_path = pathToGenericString(getStoreDirPath(table.table_id.uuid));
            auto table_merge_tree = castStorage<MergeTreeData>(table.table, DeferredTable::Skip);
            if (!is_disk_eligible_for_search(disk, table_merge_tree) || !disk->existsDirectory(data_path))
                continue;

            LOG_INFO(log, "Removing data directory {} of dropped table {} from disk {}", data_path, table.table_id.getNameForLogs(), disk_name);
            disk->removeRecursive(data_path);
        }
    }

    LOG_INFO(log, "Removing metadata {} of dropped table {}", table.metadata_path, table.table_id.getNameForLogs());
    db_disk->removeFileIfExists(pathToGenericString(fs::path(table.metadata_path)));

    removeUUIDMappingFinally(table.table_id.uuid);
    CurrentMetrics::sub(CurrentMetrics::TablesToDropQueueSize, 1);
}

String DatabaseCatalog::getPathForUUID(const UUID & uuid)
{
    const size_t uuid_prefix_len = 3;
    return toString(uuid).substr(0, uuid_prefix_len) + '/' + toString(uuid) + '/';
}

void DatabaseCatalog::waitTableFinallyDropped(const UUID & uuid, std::function<void()> throw_if_cancelled)
{
    if (uuid == UUIDHelpers::Nil)
        return;

    LOG_DEBUG(log, "Waiting for table {} to be finally dropped", toString(uuid));
    UniqueLock lock{tables_marked_dropped_mutex};

    while (tables_marked_dropped_ids.contains(uuid) && !is_shutting_down)
    {
        if (throw_if_cancelled)
            throw_if_cancelled(); /// throws QUERY_WAS_CANCELLED or TIMEOUT_EXCEEDED if the query has been killed
        wait_table_finally_dropped.wait_for(lock.getUnderlyingLock(), std::chrono::seconds(1));
    }

    const bool has_table = tables_marked_dropped_ids.contains(uuid);
    LOG_DEBUG(log, "Done waiting for the table {} to be dropped. The outcome: {}", toString(uuid), has_table ? "table still exists" : "table dropped successfully");

    if (has_table)
        throw Exception(ErrorCodes::UNFINISHED, "Did not finish dropping the table with UUID {} because the server is shutting down, "
                                                "will finish after restart", uuid);
}

void DatabaseCatalog::addDependencies(
    const StorageID & table_id,
    const std::vector<StorageID> & new_referential_dependencies,
    const std::vector<StorageID> & new_loading_dependencies,
    const std::vector<StorageID> & new_view_dependencies,
    const std::vector<StorageID> & new_plain_view_dependencies,
    const std::vector<StorageID> & new_plain_view_dependents)
{
    if (new_referential_dependencies.empty() && new_loading_dependencies.empty() && new_view_dependencies.empty()
        && new_plain_view_dependencies.empty() && new_plain_view_dependents.empty())
        return;
    std::lock_guard lock{databases_mutex};
    if (!new_referential_dependencies.empty())
        referential_dependencies.addDependencies(table_id, new_referential_dependencies);
    if (!new_loading_dependencies.empty())
        loading_dependencies.addDependencies(table_id, new_loading_dependencies);
    if (!new_view_dependencies.empty())
    {
        for (const auto & new_view_dependency : new_view_dependencies)
            addViewDependencyUnlocked(new_view_dependency, table_id);
    }
    /// The plain-view graph is name-bound, so strip the UUIDs before touching it.
    StorageID table_by_name{table_id.database_name, table_id.table_name};
    if (!new_plain_view_dependencies.empty())
    {
        /// table_id is the view; sources feed into it
        for (const auto & source_table_id : new_plain_view_dependencies)
            plain_view_dependencies.addDependency(StorageID{source_table_id.database_name, source_table_id.table_name}, table_by_name);
    }
    if (!new_plain_view_dependents.empty())
    {
        /// table_id is the source; plain views read from it
        for (const auto & view_id : new_plain_view_dependents)
            plain_view_dependencies.addDependency(table_by_name, StorageID{view_id.database_name, view_id.table_name});
    }
}

void DatabaseCatalog::addDependencies(
    const QualifiedTableName & table_name,
    const TableNamesSet & new_referential_dependencies,
    const TableNamesSet & new_loading_dependencies,
    const TableNamesSet & new_view_dependencies)
{
    if (new_referential_dependencies.empty() && new_loading_dependencies.empty() && new_view_dependencies.empty())
        return;
    std::lock_guard lock{databases_mutex};
    if (!new_referential_dependencies.empty())
        referential_dependencies.addDependencies(table_name, new_referential_dependencies);
    if (!new_loading_dependencies.empty())
        loading_dependencies.addDependencies(table_name, new_loading_dependencies);

    if (!new_view_dependencies.empty())
    {
        for (const auto & new_view_dependency : new_view_dependencies)
            addViewDependencyUnlocked(StorageID{new_view_dependency}, StorageID{table_name});
    }
    view_dependencies.log();
}

void DatabaseCatalog::addDependencies(
    const TablesDependencyGraph & new_referential_dependencies,
    const TablesDependencyGraph & new_loading_dependencies,
    const TablesDependencyGraph & new_view_dependencies)
{
    std::lock_guard lock{databases_mutex};
    referential_dependencies.mergeWith(new_referential_dependencies);
    loading_dependencies.mergeWith(new_loading_dependencies);

    for (auto & table_id : new_view_dependencies.getTables())
    {
        for (auto & dependency : new_view_dependencies.getDependencies(table_id))
            addViewDependencyUnlocked(table_id, dependency);
    }
}

std::vector<StorageID> DatabaseCatalog::getReferentialDependencies(const StorageID & table_id) const
{
    std::lock_guard lock{databases_mutex};
    return referential_dependencies.getDependencies(table_id);
}

std::vector<StorageID> DatabaseCatalog::getReferentialDependents(const StorageID & table_id) const
{
    std::lock_guard lock{databases_mutex};
    return referential_dependencies.getDependents(table_id);
}

std::vector<StorageID> DatabaseCatalog::getLoadingDependencies(const StorageID & table_id) const
{
    std::lock_guard lock{databases_mutex};
    return loading_dependencies.getDependencies(table_id);
}

std::vector<StorageID> DatabaseCatalog::getLoadingDependents(const StorageID & table_id) const
{
    std::lock_guard lock{databases_mutex};
    return loading_dependencies.getDependents(table_id);
}

std::tuple<std::vector<StorageID>, std::vector<StorageID>, std::vector<StorageID>, std::vector<StorageID>> DatabaseCatalog::removeDependencies(
    const StorageID & table_id, bool check_referential_dependencies, bool check_loading_dependencies, bool is_drop_database, bool is_view)
{
    std::lock_guard lock{databases_mutex};
    checkTableCanBeRemovedOrRenamedUnlocked(table_id, check_referential_dependencies, check_loading_dependencies, is_drop_database);
    std::vector<StorageID> old_view_dependencies;
    std::vector<StorageID> old_plain_view_dependencies;

    /// Remove view from dependency graphs
    if (is_view)
    {
        StorageID view_by_name{table_id.database_name, table_id.table_name};
        auto view_sources = view_dependencies.getDependents(view_by_name);
        for (const auto & source_table_id : view_sources)
            view_dependencies.removeDependency(source_table_id, view_by_name, /* remove_isolated_tables= */ true);
        old_view_dependencies.insert(old_view_dependencies.end(), view_sources.begin(), view_sources.end());

        auto plain_view_sources = plain_view_dependencies.getDependents(view_by_name);
        for (const auto & source_table_id : plain_view_sources)
            plain_view_dependencies.removeDependency(source_table_id, view_by_name, /* remove_isolated_tables= */ true);
        old_plain_view_dependencies.insert(old_plain_view_dependencies.end(), plain_view_sources.begin(), plain_view_sources.end());
    }

    return {
        referential_dependencies.removeDependencies(table_id, /* remove_isolated_tables= */ true),
        loading_dependencies.removeDependencies(table_id, /* remove_isolated_tables= */ true),
        old_view_dependencies,
        old_plain_view_dependencies};
}

void DatabaseCatalog::updateDependencies(
    const StorageID & table_id,
    const TableNamesSet & new_referential_dependencies,
    const TableNamesSet & new_loading_dependencies,
    const TableNamesSet & new_view_dependencies,
    const TableNamesSet & new_plain_view_dependencies)
{
    std::lock_guard lock{databases_mutex};
    /// By name only, like every other edge of these graphs.
    const StorageID table_name_id{table_id.getQualifiedName()};
    referential_dependencies.removeDependencies(table_name_id, /* remove_isolated_tables= */ true);
    loading_dependencies.removeDependencies(table_name_id, /* remove_isolated_tables= */ true);
    if (!new_referential_dependencies.empty())
        referential_dependencies.addDependencies(table_name_id, new_referential_dependencies);
    if (!new_loading_dependencies.empty())
        loading_dependencies.addDependencies(table_name_id, new_loading_dependencies);
    auto tables_from = view_dependencies.getDependents(table_id);
    for (const auto & the_table_from : tables_from)
        view_dependencies.removeDependency(the_table_from, table_id, /* remove_isolated_tables= */ true);
    if (!new_view_dependencies.empty())
    {
        chassert(new_view_dependencies.size() == 1);
        /// `table_id` comes from `ALTER` and has the UUID of the view, unlike the ids of the other queries.
        addViewDependencyUnlocked(StorageID{*new_view_dependencies.begin()}, table_id);
    }
    /// Remove stale plain_view_dependencies edges where this view is a dependent, then add the new ones.
    /// The plain-view graph is name-bound: an entry must never be re-keyed by UUID here, otherwise a later
    /// drop and recreate of the same view name makes `TablesDependencyGraph` treat it as a name conflict
    /// and silently drop the edges of the views depending on it.
    StorageID view_by_name{table_id.database_name, table_id.table_name};
    auto old_plain_view_sources = plain_view_dependencies.getDependents(view_by_name);
    for (const auto & source_table_id : old_plain_view_sources)
        plain_view_dependencies.removeDependency(source_table_id, view_by_name, /* remove_isolated_tables= */ true);
    for (const auto & source_table : new_plain_view_dependencies)
        plain_view_dependencies.addDependency(StorageID{source_table}, view_by_name);
}

void DatabaseCatalog::checkTableCanBeRemovedOrRenamed(
    const StorageID & table_id, bool check_referential_dependencies, bool check_loading_dependencies, bool is_drop_database) const
{
    if (!check_referential_dependencies && !check_loading_dependencies)
        return;
    std::lock_guard lock{databases_mutex};
    checkTableCanBeRemovedOrRenamedUnlocked(table_id, check_referential_dependencies, check_loading_dependencies, is_drop_database);
}

void DatabaseCatalog::checkTableCanBeRemovedOrRenamedUnlocked(
    const StorageID & removing_table, bool check_referential_dependencies, bool check_loading_dependencies, bool is_drop_database) const
{
    chassert(!check_referential_dependencies || !check_loading_dependencies); /// These flags must not be both set.
    std::vector<StorageID> dependents;
    if (check_referential_dependencies)
        dependents = referential_dependencies.getDependents(removing_table);
    else if (check_loading_dependencies)
        dependents = loading_dependencies.getDependents(removing_table);
    else
        return;

    if (!is_drop_database)
    {
        if (!dependents.empty())
            throw Exception(ErrorCodes::HAVE_DEPENDENT_OBJECTS, "Cannot drop or rename {}, because some tables depend on it: {}",
                            removing_table, fmt::join(dependents, ", "));
        return;
    }

    /// For DROP DATABASE we should ignore dependent tables from the same database.
    /// `InterpreterDropQuery::executeToDatabaseImpl` unloads tables in reverse topological order of loading
    /// and referential dependencies, so a dependent is always dropped before the tables it depends on.
    std::vector<StorageID> from_other_databases;
    for (const auto & dependent : dependents)
        if (dependent.database_name != removing_table.database_name)
            from_other_databases.push_back(dependent);

    if (!from_other_databases.empty())
        throw Exception(ErrorCodes::HAVE_DEPENDENT_OBJECTS, "Cannot drop or rename {}, because some tables depend on it: {}",
                        removing_table, fmt::join(from_other_databases, ", "));
}

void DatabaseCatalog::checkTableCanBeAddedWithNoCyclicDependencies(
    const QualifiedTableName & table_name,
    const TableNamesSet & new_referential_dependencies,
    const TableNamesSet & new_loading_dependencies)
{
    if (new_referential_dependencies.empty() && new_loading_dependencies.empty())
        return;

    std::lock_guard lock{databases_mutex};

    StorageID table_id = StorageID{table_name};

    auto check = [&](TablesDependencyGraph & dependencies, const TableNamesSet & new_dependencies)
    {
        auto old_dependencies = dependencies.removeDependencies(table_id);
        dependencies.addDependencies(table_name, new_dependencies);
        auto restore_dependencies = [&]()
        {
            dependencies.removeDependencies(table_id);
            if (!old_dependencies.empty())
                dependencies.addDependencies(table_id, old_dependencies);
        };

        if (dependencies.hasCyclicDependencies())
        {
            auto cyclic_dependencies_description = dependencies.describeCyclicDependencies();
            restore_dependencies();
            throw Exception(
                ErrorCodes::INFINITE_LOOP,
                "Cannot add dependencies for '{}', because it will lead to cyclic dependencies: {}",
                table_name.getFullName(),
                cyclic_dependencies_description);
        }

        restore_dependencies();
    };

    check(referential_dependencies, new_referential_dependencies);
    check(loading_dependencies, new_loading_dependencies);
}

void DatabaseCatalog::checkTableCanBeRenamedWithNoCyclicDependencies(
    const StorageID & from_table_id,
    const StorageID & to_table_id,
    const std::optional<RecomputedDependencies> & recomputed_dependencies)
{
    std::lock_guard lock{databases_mutex};

    auto check = [&](TablesDependencyGraph & dependencies, const TableNamesSet * new_dependencies)
    {
        auto old_dependencies = dependencies.removeDependencies(from_table_id);
        if (new_dependencies)
            dependencies.addDependencies(to_table_id, *new_dependencies);
        else
            dependencies.addDependencies(to_table_id, old_dependencies);
        auto restore_dependencies = [&]()
        {
            dependencies.removeDependencies(to_table_id);
            dependencies.addDependencies(from_table_id, old_dependencies);
        };

        if (dependencies.hasCyclicDependencies())
        {
            auto cyclic_dependencies_description = dependencies.describeCyclicDependencies();
            restore_dependencies();
            throw Exception(
                ErrorCodes::INFINITE_LOOP,
                "Cannot rename '{}' to '{}', because it will lead to cyclic dependencies: {}",
                from_table_id.getFullTableName(),
                to_table_id.getFullTableName(),
                cyclic_dependencies_description);
        }

        restore_dependencies();
    };

    check(referential_dependencies, recomputed_dependencies ? &recomputed_dependencies->referential_dependencies : nullptr);
    check(loading_dependencies, recomputed_dependencies ? &recomputed_dependencies->loading_dependencies : nullptr);
}

void DatabaseCatalog::checkTablesCanBeExchangedWithNoCyclicDependencies(
    const StorageID & table_id_1,
    const StorageID & table_id_2,
    const std::optional<RecomputedDependencies> & recomputed_dependencies_1,
    const std::optional<RecomputedDependencies> & recomputed_dependencies_2)
{
    std::lock_guard lock{databases_mutex};

    auto check = [&](TablesDependencyGraph & dependencies, const TableNamesSet * new_dependencies_1, const TableNamesSet * new_dependencies_2)
    {
        auto old_dependencies_1 = dependencies.removeDependencies(table_id_1);
        auto old_dependencies_2 = dependencies.removeDependencies(table_id_2);
        if (new_dependencies_2)
            dependencies.addDependencies(table_id_1, *new_dependencies_2);
        else
            dependencies.addDependencies(table_id_1, old_dependencies_2);
        if (new_dependencies_1)
            dependencies.addDependencies(table_id_2, *new_dependencies_1);
        else
            dependencies.addDependencies(table_id_2, old_dependencies_1);
        auto restore_dependencies = [&]()
        {
            dependencies.removeDependencies(table_id_1);
            dependencies.removeDependencies(table_id_2);
            dependencies.addDependencies(table_id_1, old_dependencies_1);
            dependencies.addDependencies(table_id_2, old_dependencies_2);
        };

        if (dependencies.hasCyclicDependencies())
        {
            auto cyclic_dependencies_description = dependencies.describeCyclicDependencies();
            restore_dependencies();
            throw Exception(
                ErrorCodes::INFINITE_LOOP,
                "Cannot exchange '{}' and '{}', because it will lead to cyclic dependencies: {}",
                table_id_1.getFullTableName(),
                table_id_2.getFullTableName(),
                cyclic_dependencies_description);
        }

        restore_dependencies();
    };

    check(
        referential_dependencies,
        recomputed_dependencies_1 ? &recomputed_dependencies_1->referential_dependencies : nullptr,
        recomputed_dependencies_2 ? &recomputed_dependencies_2->referential_dependencies : nullptr);
    check(
        loading_dependencies,
        recomputed_dependencies_1 ? &recomputed_dependencies_1->loading_dependencies : nullptr,
        recomputed_dependencies_2 ? &recomputed_dependencies_2->loading_dependencies : nullptr);
}

/// `RENAME DATABASE` re-keys every table of the database under the new name (see `updateDatabaseName`),
/// which can merge a renamed table into a node that other tables already reference by the future name -
/// the simplest case being a table `db.t = Alias(<new name>, t)` accepted at `CREATE` because the target
/// database did not exist yet, and thus becoming a self-reference. Such a cycle in the server-wide
/// dependency graph then makes every later DDL statement that adds a dependency edge fail with
/// `INFINITE_LOOP`, anywhere on the server, and the database stops being listable after a restart.
/// The check applies the rename to a copy of the graph and refuses the rename if it becomes cyclic, the
/// same way `RENAME TABLE` and `EXCHANGE TABLES` do for a single table. The caller passes the exact set
/// of tables it is about to re-key and holds the locks that keep that set stable until `updateDatabaseName`.
/// This is a preflight check that lets the rename fail before anything is modified; `updateDatabaseName`
/// repeats it in the same critical section as the rewrite, because DDL in other databases can add edges
/// to the dependency graph in between.
void DatabaseCatalog::checkDatabaseCanBeRenamedWithNoCyclicDependencies(
    const String & old_database_name,
    const String & new_database_name,
    const Strings & tables_in_database,
    const RecomputedDependenciesByTable & recomputed_dependencies)
{
    checkDatabasesCanBeRenamedWithNoCyclicDependencies({{old_database_name, new_database_name, tables_in_database, recomputed_dependencies}});
}

void DatabaseCatalog::checkDatabasesCanBeRenamedWithNoCyclicDependencies(const DatabaseRenames & renames)
{
    std::lock_guard lock{databases_mutex};
    checkDatabasesCanBeRenamedWithNoCyclicDependenciesUnlocked(renames);
}

void DatabaseCatalog::checkDatabasesCanBeRenamedWithNoCyclicDependenciesUnlocked(const DatabaseRenames & renames) const
{
    /// Applies the renames the way `renameDatabases` does: recomputed dependencies replace the re-keyed ones.
    auto check = [&](const TablesDependencyGraph & dependencies, TableNamesSet RecomputedDependencies::*recomputed_field)
    {
        TablesDependencyGraph after_rename = dependencies;
        renameDatabasesInGraph(after_rename, renames, recomputed_field);

        if (after_rename.hasCyclicDependencies())
            throw Exception(
                ErrorCodes::INFINITE_LOOP,
                "Cannot rename database {} to {}, because it will lead to cyclic dependencies: {}",
                backQuoteIfNeed(renames.front().old_name),
                backQuoteIfNeed(renames.front().new_name),
                after_rename.describeCyclicDependencies());
    };

    check(referential_dependencies, &RecomputedDependencies::referential_dependencies);
    check(loading_dependencies, &RecomputedDependencies::loading_dependencies);
}

void DatabaseCatalog::reloadDisksTask()
{
    std::set<String> disks;
    {
        std::lock_guard lock{reload_disks_mutex};
        disks.swap(disks_to_reload);
    }

    for (auto & database : getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        // WARNING: In case of `async_load_databases = true` getTablesIterator() call wait for all table in the database to be loaded.
        // WARNING: It means that no database will be able to update configuration until all databases are fully loaded.
        // TODO: We can split this task by table or by database to make loaded table operate as usual.
        auto it = database.second->getTablesIterator(getContext());
        while (it->isValid())
        {
            auto table = it->table();
            try
            {
                table->initializeDiskOnConfigChange(disks);
            }
            catch (const std::exception & e)
            {
                LOG_WARNING(log, "Fail to reinitialize disks [{}] for table {}, error: {}", fmt::join(disks, ","), table->getName(), e.what());
            }
            catch (...)
            {
                LOG_WARNING(log, "Fail to reinitialize disks [{}] for table {}", fmt::join(disks, ","), table->getName());
            }
            it->next();
        }
    }

    std::lock_guard lock{reload_disks_mutex};
    if (!disks_to_reload.empty()) /// during reload, another disks configuration change
        (*reload_disks_task)->scheduleAfter(DBMS_DEFAULT_DISK_RELOAD_PERIOD_SEC * 1000);
}

void DatabaseCatalog::triggerReloadDisksTask(const Strings & new_added_disks)
{
    std::lock_guard lock{reload_disks_mutex};
    disks_to_reload.insert(new_added_disks.begin(), new_added_disks.end());
    (*reload_disks_task)->schedule();
}

void DatabaseCatalog::stopReplicatedDDLQueries()
{
    replicated_ddl_queries_enabled = false;
}

void DatabaseCatalog::startReplicatedDDLQueries()
{
    replicated_ddl_queries_enabled = true;
}

bool DatabaseCatalog::canPerformReplicatedDDLQueries() const
{
    return replicated_ddl_queries_enabled;
}

static void maybeUnlockUUID(UUID uuid)
{
    if (uuid == UUIDHelpers::Nil)
        return;

    chassert(DatabaseCatalog::instance().hasUUIDMapping(uuid));
    auto db_and_table = DatabaseCatalog::instance().tryGetByUUID(uuid);
    if (!db_and_table.first && !db_and_table.second)
    {
        DatabaseCatalog::instance().removeUUIDMappingFinally(uuid);
        return;
    }
    chassert(db_and_table.first || !db_and_table.second);
}

TemporaryLockForUUIDDirectory::TemporaryLockForUUIDDirectory(UUID uuid_)
    : uuid(uuid_)
{
    if (uuid != UUIDHelpers::Nil)
        DatabaseCatalog::instance().addUUIDMapping(uuid);
}

TemporaryLockForUUIDDirectory::~TemporaryLockForUUIDDirectory()
{
    maybeUnlockUUID(uuid);
}

TemporaryLockForUUIDDirectory::TemporaryLockForUUIDDirectory(TemporaryLockForUUIDDirectory && rhs) noexcept
    : uuid(rhs.uuid)
{
    rhs.uuid = UUIDHelpers::Nil;
}

TemporaryLockForUUIDDirectory & TemporaryLockForUUIDDirectory::operator = (TemporaryLockForUUIDDirectory && rhs) noexcept
{
    maybeUnlockUUID(uuid);
    uuid = rhs.uuid;
    rhs.uuid = UUIDHelpers::Nil;
    return *this;
}


DDLGuard::DDLGuard(Map & map_, SharedMutex & db_mutex_, std::unique_lock<std::mutex> guards_lock_, const String & elem, const String & database_name, std::optional<std::chrono::milliseconds> try_timeout)
        : map(map_), db_mutex(db_mutex_), guards_lock(std::move(guards_lock_))
{
    it = map.emplace(elem, Entry{std::make_unique<std::timed_mutex>(), 0}).first;
    ++it->second.counter;
    guards_lock.unlock();
    if (try_timeout)
    {
        table_lock = std::unique_lock(*it->second.mutex, std::defer_lock);
        if (!table_lock.try_lock_for(*try_timeout))
            return;
    }
    else
    {
        table_lock = std::unique_lock(*it->second.mutex);
    }
    is_database_guard = elem.empty();
    if (is_database_guard)
        return;

    if (try_timeout)
    {
        /// Single attempt: try-variant callers handle contention themselves, never sleep or throw here.
        if (!db_mutex.try_lock_shared())
        {
            database_lock_busy = true;
            table_lock.unlock();
            return;
        }
    }
    else
    {
        static constexpr int MAX_TRY = 10;
        static constexpr UInt64 INTERVAL_MS = 100;
        bool acquired_db_mutex_lock = false;
        for (int i = 0; i < MAX_TRY; ++i)
        {
            acquired_db_mutex_lock = db_mutex.try_lock_shared();
            if (acquired_db_mutex_lock)
                break;

            if (!DatabaseCatalog::instance().isDatabaseExist(database_name))
            {
                releaseTableLock();
                throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} is currently dropped or renamed", database_name);
            }

            sleepForMilliseconds(INTERVAL_MS);
        }
        if (!acquired_db_mutex_lock)
        {
            releaseTableLock();
            throw Exception(
                ErrorCodes::TIMEOUT_EXCEEDED,
                "Unable to acquire the database lock of {} after {} ms",
                database_name,
                MAX_TRY * INTERVAL_MS);
        }
    }
    db_mutex_held = true;
}

void DDLGuard::releaseTableLock() noexcept
{
    if (table_lock_removed)
        return;

    table_lock_removed = true;
    guards_lock.lock();
    --it->second.counter;
    UInt32 counter = it->second.counter;
    if (table_lock.owns_lock())
        table_lock.unlock();
    if (counter == 0)
        map.erase(it);
    guards_lock.unlock();
}

DDLGuard::~DDLGuard()
{
    if (db_mutex_held)
        db_mutex.unlock_shared();
    releaseTableLock();
}


std::pair<String, String> TableNameHints::getHintForTable(const String & table_name) const
{
    /// Ask the prompter for several ranked candidates (closest first), not only the single closest
    /// one. A `SHOW_DICTIONARIES`-only grant can make the closest raw name a hidden table that must
    /// not be suggested; in that case we still want to offer a slightly farther dictionary the user
    /// is allowed to see, instead of masking it and falling back to the bare error.
    auto results = NamePrompter<max_hint_candidates>::getHints(table_name, getAllRegisteredNames());

    /// Return the closest candidate the user is actually allowed to see. Scanning past hidden names
    /// (rather than checking only the closest) is what lets a `SHOW_DICTIONARIES`-only user still get
    /// a dictionary hint when a closer hidden table would otherwise mask it. The visibility check is
    /// cheap for `SHOW_TABLES`-covered names and loads at most one table per remaining candidate.
    for (const auto & candidate : results)
    {
        /// Skip an exact match from the same database - suggesting the same name is not helpful. This
        /// can happen when a table name appears in `getAllRegisteredNames` but the table itself cannot
        /// be retrieved (e.g., during server startup when a table has not yet been loaded, or when the
        /// table is looked up by a stale UUID and a new table with the same name exists), and also on
        /// the remasked `SHOW CREATE DICTIONARY` path where the exact name is a hidden table. Skip only
        /// this one candidate and keep scanning - a slightly farther but visible name in this database
        /// (e.g. a dictionary such a user may see) is still a useful hint and must not be masked by it.
        if (candidate == table_name)
            continue;

        if (isHintNameVisible(candidate))
            return std::make_pair(database->getDatabaseName(), candidate);
    }

    /// Nothing else visible in this database - the table may still exist in another one.
    return getExtendedHintForTable(table_name);
}

std::pair<String, String> TableNameHints::getExtendedHintForTable(const String & table_name) const
{
    /// load all available databases from the DatabaseCatalog instance
    auto & database_catalog = DatabaseCatalog::instance();
    /// Data lake catalogs and remote databases are skipped: listing their tables is a request to another server.
    auto all_databases = database_catalog.getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false, .with_remote_databases = false});

    /// Cross-database hints would otherwise leak existence of databases the user cannot `SHOW`.
    /// Match the access checks done by `DatabaseNameHints`: skip databases the user does not have
    /// `SHOW_DATABASES` on. Per-table `SHOW_TABLES` filtering is applied inside `getAllRegisteredNames`.
    auto access = context ? context->getAccess() : nullptr;
    const bool need_to_check_access_for_databases = access && !access->isGranted(AccessType::SHOW_DATABASES);

    /// Pick the closest match across all databases, not just the first match found.
    /// Returning the first database with any match is non-deterministic when several
    /// databases contain similarly named tables (e.g. concurrent runs of the same
    /// stateless test in the flaky check), and the closest hint is more useful.
    std::pair<String, String> best_match;
    size_t best_distance = std::numeric_limits<size_t>::max();

    for (const auto & [db_name, db] : all_databases)
    {
        /// this case should be covered already by getHintForTable
        if (database && db_name == database->getDatabaseName())
            continue;

        /// An `Overlay` database lists the tables of its sources, which can be remote databases; its sources are visited on their own.
        if (!db->ownsTables())
            continue;

        if (need_to_check_access_for_databases && !access->isGranted(AccessType::SHOW_DATABASES, db_name))
            continue;

        TableNameHints hints(db, context);
        auto results = NamePrompter<max_hint_candidates>::getHints(table_name, hints.getAllRegisteredNames());
        /// As in `getHintForTable`, pick the closest candidate the user may actually see. Scanning
        /// past hidden names (rather than checking only the closest) means a `SHOW_DICTIONARIES`-only
        /// user still gets a dictionary hint when a closer hidden table would otherwise mask it.
        for (const auto & candidate : results)
        {
            if (!hints.isHintNameVisible(candidate))
                continue;

            /// Candidates are ordered closest-first, so the first visible one is the closest visible
            /// one for this database and no farther candidate here can beat it.
            size_t distance = levenshteinDistanceCaseInsensitive(candidate, table_name);
            if (distance < best_distance)
            {
                best_distance = distance;
                best_match = std::make_pair(db_name, candidate);
            }
            break;
        }
    }
    return best_match;
}

VectorWithMemoryTracking<String> TableNameHints::getAllRegisteredNames() const
{
    if (!database)
        return {};
    if (context && isReplayWithoutUser(*context))
        return {};
    /// `DataLakeCatalog::getAllTableNames` lists all tables from remote catalog - expensive. Skip when user opted out.
    if (database->isDatalakeCatalog() && context && !context->getSettingsRef()[Setting::show_data_lake_catalogs_in_system_tables])
        return {};
    if (database->isRemoteDatabase() && context && !context->getSettingsRef()[Setting::show_remote_databases_in_system_tables])
        return {};
    auto names = database->getAllTableNames(context);

    /// Filter out names the user cannot `SHOW`, otherwise the hint can leak the existence of
    /// tables (e.g. for the cross-database hint search in `getExtendedHintForTable`).
    ///
    /// This is a cheap, name-only filter - it never loads a table. `SHOW CREATE DICTIONARY` is
    /// authorized with `SHOW_DICTIONARIES`, which does not imply `SHOW_TABLES`, so a name visible
    /// only through that grant is kept here as a candidate. Whether such a candidate is really a
    /// dictionary (and not a table whose existence must stay hidden) is verified later by
    /// `isHintNameVisible`, which runs only for the few names that actually match the query - not
    /// for every table, which would otherwise foreground-load the whole database on a single typo.
    if (context)
    {
        const auto access = context->getAccess();
        const String & database_name = database->getDatabaseName();
        const bool need_to_check_access_for_tables = !access->isGranted(AccessType::SHOW_TABLES, database_name);
        if (need_to_check_access_for_tables)
        {
            std::erase_if(names, [&](const String & name)
            {
                return !access->isGranted(AccessType::SHOW_TABLES, database_name, name)
                    && !access->isGranted(AccessType::SHOW_DICTIONARIES, database_name, name);
            });
        }
    }
    return names;
}

bool TableNameHints::isHintNameVisible(const String & name) const
{
    if (!database || !context)
        return true;

    const auto access = context->getAccess();
    const String & database_name = database->getDatabaseName();

    /// Fast path: a name the user may `SHOW TABLES` is always safe to suggest, without any load.
    if (access->isGranted(AccessType::SHOW_TABLES, database_name, name))
        return true;

    /// Otherwise the name survived `getAllRegisteredNames` only because of a `SHOW_DICTIONARIES`
    /// grant. That grant does not tell tables and dictionaries apart, so verify the object really
    /// is a dictionary before suggesting it - suggesting a table here would leak the existence of a
    /// table the user is not allowed to see. This loads a single table (the matched candidate),
    /// never the whole database.
    if (access->isGranted(AccessType::SHOW_DICTIONARIES, database_name, name))
    {
        /// Fail closed. `TableNameHints` is shared by generic unknown-table lookups
        /// (`IDatabase::getTable`, `DatabaseCatalog::tryGetTable`, `IdentifierResolver`, ...), not
        /// only by the guarded `SHOW CREATE` wrapper, and `tryGetTable` on ordinary/atomic databases
        /// waits for the matched table to start up and rethrows any load error. Computing a hint must
        /// never replace the original `UNKNOWN_TABLE` with an unrelated startup/load failure, so treat
        /// any such error - like a name that turned out not to be a dictionary - as "not visible".
        try
        {
            auto table = database->tryGetTable(name, context);
            return table && table->isDictionary();
        }
        catch (...)
        {
            /// Ok to swallow: this runs only while formatting a hint. Any load error is not the
            /// reason the lookup failed, and it will resurface when the user really touches the table.
            return false;
        }
    }

    return false;
}

}
