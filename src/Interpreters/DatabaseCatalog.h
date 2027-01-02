#pragma once

#include <Access/Common/AccessType.h>
#include <Core/UUID.h>
#include <Databases/TablesDependencyGraph.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/DDLGuard.h>
#include <Parsers/StorageID.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Common/SharedMutex.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/filesystemHelpers.h>
#include <Common/escapeForFileName.h>

#include <boost/noncopyable.hpp>
#include <Poco/Logger.h>

#include <array>
#include <condition_variable>
#include <functional>
#include <initializer_list>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace DB
{

class IDatabase;
class Exception;
class ColumnsDescription;
struct ConstraintsDescription;
class IDisk;

using DatabasePtr = std::shared_ptr<IDatabase>;
using DatabaseAndTable = std::pair<DatabasePtr, StoragePtr>;
using Databases = std::map<String, std::shared_ptr<IDatabase>, std::less<>>;
using DiskPtr = std::shared_ptr<IDisk>;
using TableNamesSet = std::unordered_set<QualifiedTableName>;


class FutureSetFromSubquery;
using FutureSetFromSubqueryPtr = std::shared_ptr<FutureSetFromSubquery>;

/// Creates temporary table in `_temporary_and_external_tables` with randomly generated unique StorageID.
/// Such table can be accessed from everywhere by its ID.
/// Removes the table from database on destruction.
/// TemporaryTableHolder object can be attached to a query or session Context, so table will be accessible through the context.
struct TemporaryTableHolder : boost::noncopyable, WithContext
{
    using Creator = std::function<StoragePtr (const StorageID &)>;

    TemporaryTableHolder(ContextPtr context, const Creator & creator, const ASTPtr & query = {});

    /// Creates temporary table with Engine=Memory
    TemporaryTableHolder(
        ContextPtr context,
        const ColumnsDescription & columns,
        const ConstraintsDescription & constraints,
        const ASTPtr & query = {},
        bool create_for_global_subquery = false);

    TemporaryTableHolder(TemporaryTableHolder && rhs) noexcept;
    TemporaryTableHolder & operator=(TemporaryTableHolder && rhs) noexcept;

    ~TemporaryTableHolder();

    [[nodiscard]] StorageID getGlobalTableID() const;

    [[nodiscard]] StoragePtr getTable() const;

    [[nodiscard]] std::shared_ptr<IDatabase> getDatabase() const;

    operator bool () const { return id != UUIDHelpers::Nil; } /// NOLINT

    std::weak_ptr<IDatabase> temporary_tables;
    UUID id = UUIDHelpers::Nil;
    FutureSetFromSubqueryPtr future_set;
};

using TemporaryTableHolderPtr = std::shared_ptr<TemporaryTableHolder>;

///TODO maybe remove shared_ptr from here?
using TemporaryTablesMapping = std::map<String, TemporaryTableHolderPtr>;

class BackgroundSchedulePoolTaskHolder;

struct GetDatabasesOptions
{
    bool with_datalake_catalogs{false};
    bool with_remote_databases{true};
};

/// For some reason Context is required to get Storage from Database object.
/// This must not hold the Database mutex.
class DatabaseCatalog : boost::noncopyable, WithMutableContext
{
public:
    /// Names of predefined databases.
    static constexpr const char * TEMPORARY_DATABASE = "_temporary_and_external_tables";
    static constexpr const char * SYSTEM_DATABASE = "system";
    static constexpr const char * INFORMATION_SCHEMA = "information_schema";
    static constexpr const char * INFORMATION_SCHEMA_UPPERCASE = "INFORMATION_SCHEMA";
    static constexpr const char * DEFAULT_DATABASE = "default";

    /// Returns true if a passed name is one of the predefined databases' names.
    static bool isPredefinedDatabase(std::string_view database_name);

    static fs::path getMetadataDirPath() { return fs::path("metadata"); }
    static fs::path getMetadataDirPath(const String & database_name) { return getMetadataDirPath() / escapeForFileName(database_name); }
    static fs::path getMetadataFilePath(const String & database_name) { return getMetadataDirPath() / (escapeForFileName(database_name) + ".sql"); }
    static fs::path getMetadataTmpFilePath(const String & database_name) { return getMetadataDirPath() / (escapeForFileName(database_name) + ".sql.tmp"); }

    static fs::path getDataDirPath() { return fs::path("data"); }
    static fs::path getDataDirPath(const String & database_name) { return getDataDirPath() / escapeForFileName(database_name); }

    static fs::path getStoreDirPath() { return fs::path("store"); }
    static fs::path getStoreDirPath(const UUID & uuid) { return getStoreDirPath() / getPathForUUID(uuid); }

    static DatabaseCatalog & init(ContextMutablePtr global_context_);
    static DatabaseCatalog & instance();
    static void shutdown(std::function<void()> shutdown_system_logs);

    void createBackgroundTasks();
    void initializeAndLoadTemporaryDatabase();
    void startupBackgroundTasks();
    void loadMarkedAsDroppedTables();

    /// Get an object that protects the table from concurrently executing multiple DDL operations.
    DDLGuardPtr getDDLGuard(const String & database, const String & table, const IDatabase * expected_database);

    /// Guards the storage under its current name, following a concurrent RENAME. Waits without
    /// polling sleeps. Returns nullptr on timeout, when `is_alive()` turns false, or right away
    /// when an exclusive database DDL holds the database lock.
    DDLGuardPtr tryGetDDLGuardForStorage(
        const StoragePtr & storage,
        const Poco::Timespan & timeout,
        std::function<bool()> is_alive = [] { return true; });

    /// Same, but throws TIMEOUT_EXCEEDED instead of returning nullptr.
    DDLGuardPtr getDDLGuardForStorage(const StoragePtr & storage, const Poco::Timespan & timeout);
    /// Get an object that protects the database from concurrent DDL queries all tables in the database
    std::unique_lock<SharedMutex> getExclusiveDDLGuardForDatabase(const String & database);
    /// The same for two databases. Does not hold the lock of one database while it waits for the other.
    std::pair<std::unique_lock<SharedMutex>, std::unique_lock<SharedMutex>> getExclusiveDDLGuardsForDatabases(
        const String & first_database, const String & second_database) TSA_NO_THREAD_SAFETY_ANALYSIS;

    /// We need special synchronization between DROP/DETACH DATABASE and SYSTEM RESTART REPLICA
    /// because IStorage::flushAndPrepareForShutdown cannot be protected by DDLGuard (and a race with IStorage::startup is possible)
    std::unique_lock<SharedMutex> getLockForDropDatabase(const String & database);
    std::optional<std::shared_lock<SharedMutex>> tryGetLockForRestartReplica(const String & database);


    void assertDatabaseExists(const String & database_name) const;
    void assertDatabaseDoesntExist(const String & database_name) const;

    /// The database of temporary tables holds the temporary tables of all sessions, and every privilege on it
    /// is granted to everyone (see `ContextAccess`). A query names a temporary table without a database,
    /// so a query that names this database (as the database of a table, as a source of a database engine,
    /// as the database of a view target) is refused.
    static void assertNotTemporaryDatabase(std::string_view database_name);

    DatabasePtr getDatabaseForTemporaryTables() const;
    DatabasePtr getSystemDatabase() const;

    void attachDatabase(const String & database_name, const DatabasePtr & database);
    DatabasePtr detachDatabase(ContextPtr local_context, const String & database_name, bool drop = false, bool check_empty = true);
    void updateDatabaseName(const String & old_name, const String & new_name, const Strings & tables_in_database);

    /// A database getting a new name, with the tables that are re-keyed under it.
    struct DatabaseRename
    {
        String old_name;
        String new_name;
        Strings tables;
    };
    using DatabaseRenames = std::vector<DatabaseRename>;

    /// Renames the databases in one step. A new name may be the old name of another database of the list.
    /// The sources of materialized views keep their names if `keep_source_view_dependencies`, as in `EXCHANGE TABLES`.
    /// `check_cyclic_dependencies` is false if the rename is already committed elsewhere and must not be refused.
    void renameDatabases(const DatabaseRenames & renames, bool keep_source_view_dependencies, bool check_cyclic_dependencies = true);

    /// database_name must be not empty
    DatabasePtr getDatabase(std::string_view database_name) const;
    DatabasePtr tryGetDatabase(std::string_view database_name) const;
    DatabasePtr getDatabase(const UUID & uuid) const;
    DatabasePtr tryGetDatabase(const UUID & uuid) const;
    bool isDatabaseExist(std::string_view database_name) const;
    /// Datalake catalogs are implemented at `IDatabase` level in ClickHouse.
    /// In general case Datalake catalog is a remote service which contains iceberg/delta tables.
    /// Sometimes this service charges money for requests. With this flag we explicitly protect ourselves
    /// to not accidentally query external non-free service for some trivial things like
    /// autocompletion hints or `system.tables` / `system.columns` queries. We have a setting which allows showing
    /// these databases everywhere, but user must explicitly specify it.
    /// Remote databases such as `MySQL`/`PostgreSQL` are controlled separately by `GetDatabasesOptions::with_remote_databases`.
    /// Note: `system.databases` always passes both flags as true because listing a database name
    /// is purely local metadata and never requires calls to an external service.
    Databases getDatabases(GetDatabasesOptions options) const;

    /// Same as getDatabase(const String & database_name), but if database_name is empty, current database of local_context is used
    DatabasePtr getDatabase(const String & database_name, ContextPtr local_context) const;

    /// Real names of the databases whose name is equal to `database_name` ignoring ASCII case.
    VectorWithMemoryTracking<String> getDatabaseNamesCaseInsensitive(const String & database_name) const;

    /// The name as written if the table exists or the database lists tables remotely, else the table names equal ignoring ASCII case.
    VectorWithMemoryTracking<String> getTableNamesCaseInsensitive(const String & database_name, const String & table_name, ContextPtr local_context) const;

    /// For all of the following methods database_name in table_id must be not empty (even for temporary tables).
    void assertTableDoesntExist(const StorageID & table_id, ContextPtr context) const;
    bool isTableExist(const StorageID & table_id, ContextPtr context) const;
    bool isDictionaryExist(const StorageID & table_id) const;

    StoragePtr getTable(const StorageID & table_id, ContextPtr context) const;
    StoragePtr tryGetTable(const StorageID & table_id, ContextPtr context) const;
    DatabaseAndTable getDatabaseAndTable(const StorageID & table_id, ContextPtr context) const;
    DatabaseAndTable tryGetDatabaseAndTable(const StorageID & table_id, ContextPtr context) const;
    DatabaseAndTable getTableImpl(const StorageID & table_id,
                                  ContextPtr context,
                                  std::optional<Exception> * exception = nullptr) const;

    /// Returns true if a passed table_id refers to one of the predefined tables' names.
    /// All tables in the "system" database with System* table engine are predefined.
    /// Four views (tables, views, columns, schemata) in the "information_schema" database are predefined too.
    bool isPredefinedTable(const StorageID & table_id) const;

    /// View dependencies between a source table and its view.
    void removeViewDependency(const StorageID & source_table_id, const StorageID & view_id);
    std::vector<StorageID> getDependentViews(const StorageID & source_table_id) const;

    /// Detach all source-side view-dependency edges of a source table (the table is the source of one
    /// or more materialized views) and return the list of dependent views. Used by `RENAME TABLE`
    /// to re-key these edges under the new storage id via `addSourceViewDependencies`.
    std::vector<StorageID> takeSourceViewDependencies(const StorageID & source_table_id);
    void addSourceViewDependencies(const StorageID & source_table_id, const std::vector<StorageID> & view_ids);

    /// Check that all dependent views of a streaming source table are ready.
    /// Returns the list of ready views, or empty if not all are ready yet.
    /// During server startup, returns empty to prevent streaming engines from
    /// processing data before all MV dependencies are registered.
    std::vector<StorageID> getReadyDependentViews(const StorageID & source_table_id, const ContextPtr & query_context) const;

    /// If table has UUID, addUUIDMapping(...) must be called when table attached to some database
    /// removeUUIDMapping(...) must be called when it detached,
    /// and removeUUIDMappingFinally(...) must be called when table is dropped and its data removed from disk.
    /// Such tables can be accessed by persistent UUID instead of database and table name.
    void addUUIDMapping(const UUID & uuid, const DatabasePtr & database, const StoragePtr & table);
    void removeUUIDMapping(const UUID & uuid);
    void removeUUIDMappingFinally(const UUID & uuid);
    /// For moving table between databases
    void updateUUIDMapping(const UUID & uuid, DatabasePtr database, StoragePtr table);
    /// Replaces `old_table` with `new_table` in the mapping of `uuid`, but only if the mapping holds
    /// `old_table` and nobody holds it apart from the mapping and the caller, who holds one reference.
    /// Returns whether the mapping was replaced. For a lazily loaded table, see
    /// `DatabaseWithOwnTablesBase::replaceLoadedLazyTableUnlocked`.
    bool replaceUnusedTableInUUIDMapping(const UUID & uuid, const StoragePtr & old_table, StoragePtr new_table);
    /// This method adds empty mapping (with database and storage equal to nullptr).
    /// It's required to "lock" some UUIDs and protect us from collision.
    /// Collisions of random 122-bit integers are very unlikely to happen,
    /// but we allow to explicitly specify UUID in CREATE query (in particular for testing).
    /// If some UUID was already added and we are trying to add it again,
    /// this method will throw an exception.
    void addUUIDMapping(const UUID & uuid);

    bool hasUUIDMapping(const UUID & uuid);

    static String getPathForUUID(const UUID & uuid);

    DatabaseAndTable tryGetByUUID(const UUID & uuid) const;

    String getPathForDroppedMetadata(const StorageID & table_id) const;
    String getPathForMetadata(const StorageID & table_id) const;
    void enqueueDroppedTableCleanup(
        const StorageID & table_id, StoragePtr table, DiskPtr db_disk, String dropped_metadata_path, bool ignore_delay = false);
    void undropTable(const StorageID & table_id, std::function<void()> throw_if_cancelled = {});

    void waitTableFinallyDropped(const UUID & uuid, std::function<void()> throw_if_cancelled = {});

    bool isShuttingDown() const { return is_shutting_down.load(); }

    /// Referential dependencies between tables: table "A" depends on table "B"
    /// if "B" is referenced in the definition of "A".
    /// Loading dependencies were used to check whether a table can be removed before we had those referential dependencies.
    /// Now we support this mode (see `check_table_referential_dependencies` in Setting.h) for compatibility.
    void addDependencies(const StorageID & table_id, const std::vector<StorageID> & new_referential_dependencies, const std::vector<StorageID> & new_loading_dependencies, const std::vector<StorageID> & new_view_dependencies);
    void addDependencies(const QualifiedTableName & table_name, const TableNamesSet & new_referential_dependencies, const TableNamesSet & new_loading_dependencies, const TableNamesSet & new_view_dependencies);
    void addDependencies(const TablesDependencyGraph & new_referential_dependencies, const TablesDependencyGraph & new_loading_dependencies, const TablesDependencyGraph & new_view_dependencies);
    std::tuple<std::vector<StorageID>, std::vector<StorageID>, std::vector<StorageID>> removeDependencies(const StorageID & table_id, bool check_referential_dependencies, bool check_loading_dependencies, bool is_drop_database = false, bool is_mv = false);
    std::vector<StorageID> getReferentialDependencies(const StorageID & table_id) const;
    std::vector<StorageID> getReferentialDependents(const StorageID & table_id) const;
    std::vector<StorageID> getLoadingDependencies(const StorageID & table_id) const;
    std::vector<StorageID> getLoadingDependents(const StorageID & table_id) const;
    void updateDependencies(const StorageID & table_id, const TableNamesSet & new_referential_dependencies, const TableNamesSet & new_loading_dependencies, const TableNamesSet & new_view_dependencies);

    void checkTableCanBeRemovedOrRenamed(const StorageID & table_id, bool check_referential_dependencies, bool check_loading_dependencies, bool is_drop_database = false) const;

    void checkTableCanBeAddedWithNoCyclicDependencies(const QualifiedTableName & table_name, const TableNamesSet & new_referential_dependencies, const TableNamesSet & new_loading_dependencies);
    void checkTableCanBeRenamedWithNoCyclicDependencies(const StorageID & from_table_id, const StorageID & to_table_id);
    void checkTablesCanBeExchangedWithNoCyclicDependencies(const StorageID & table_id_1, const StorageID & table_id_2);
    void checkDatabaseCanBeRenamedWithNoCyclicDependencies(const String & old_database_name, const String & new_database_name, const Strings & tables_in_database);
    void checkDatabasesCanBeRenamedWithNoCyclicDependencies(const DatabaseRenames & renames);

    struct TableMarkedAsDropped
    {
        StorageID table_id = StorageID::createEmpty();
        StoragePtr table;
        DiskPtr db_disk;
        String metadata_path;
        time_t drop_time{};
        /// Set when the storage object could not be materialized but the metadata
        /// signals that table data lives on shared object storage (for example,
        /// `MergeTree` with `leader_election = 1`). In that case `dropTableFinally`
        /// must fail close: it must not run `removeRecursive` against disks because
        /// the data is shared with another node that still owns the lease.
        bool skip_disk_cleanup = false;
    };
    using TablesMarkedAsDropped = std::list<TableMarkedAsDropped>;

    TablesMarkedAsDropped getTablesMarkedDropped()
    {
        std::lock_guard lock(tables_marked_dropped_mutex);
        return tables_marked_dropped;
    }

    void triggerReloadDisksTask(const Strings & new_added_disks);

    void stopReplicatedDDLQueries();
    void startReplicatedDDLQueries();
    bool canPerformReplicatedDDLQueries() const;

    void updateMetadataFile(const String & database_name, const ASTPtr & create_query);
    bool hasDatalakeCatalogs() const;
    bool isDatalakeCatalog(const String & database_name) const;
    bool hasRemoteDatabases() const;
    bool isRemoteDatabase(const String & database_name) const;

private:
    // The global instance of database catalog. unique_ptr is to allow
    // deferred initialization. Thought I'd use std::optional, but I can't
    // make emplace(global_context_) compile with private constructor ¯\_(ツ)_/¯.
    static std::unique_ptr<DatabaseCatalog> database_catalog;

    explicit DatabaseCatalog(ContextMutablePtr global_context_);
    /// Attaches even during shutdown, so `detachDatabase` can put back a database it failed to detach.
    void attachDatabaseUnlocked(const String & database_name, const DatabasePtr & database) TSA_REQUIRES(databases_mutex);
    void assertDatabaseDoesntExistUnlocked(const String & database_name) const TSA_REQUIRES(databases_mutex);
    void checkDatabasesCanBeRenamedWithNoCyclicDependenciesUnlocked(const DatabaseRenames & renames) const TSA_REQUIRES(databases_mutex);

    /// Waits on the table lock at most `table_lock_timeout`, single attempt on the database lock.
    /// Always returns a guard, check `ownsTableLock` for the outcome.
    DDLGuardPtr tryGetDDLGuard(
        const String & database, const String & table, const IDatabase * expected_database, std::chrono::milliseconds table_lock_timeout);

    void shutdownImpl(std::function<void()> shutdown_system_logs);

    void checkTableCanBeRemovedOrRenamedUnlocked(const StorageID & removing_table, bool check_referential_dependencies, bool check_loading_dependencies, bool is_drop_database) const TSA_REQUIRES(databases_mutex);

    struct UUIDToStorageMapPart
    {
        std::unordered_map<UUID, DatabaseAndTable> map TSA_GUARDED_BY(mutex);
        mutable std::mutex mutex;
    };

    static constexpr UInt64 bits_for_first_level = 4;
    using UUIDToStorageMap = std::array<UUIDToStorageMapPart, 1ull << bits_for_first_level>;

    static size_t getFirstLevelIdx(const UUID & uuid)
    {
        return UUIDHelpers::getHighBytes(uuid) >> (64 - bits_for_first_level);
    }

    void dropTableDataTask();
    void dropTableFinally(const TableMarkedAsDropped & table);

    time_t getMinDropTime() TSA_REQUIRES(tables_marked_dropped_mutex);
    std::tuple<size_t, size_t> getDroppedTablesCountAndInuseCount();
    TablesMarkedAsDropped getTablesToDrop();
    void dropTablesParallel(TablesMarkedAsDropped tables);
    void rescheduleDropTableTask();

    void reloadDisksTask();

    static constexpr size_t reschedule_time_ms = 100;

    mutable std::mutex databases_mutex;

    Databases databases TSA_GUARDED_BY(databases_mutex);
    Databases databases_without_datalake_catalogs TSA_GUARDED_BY(databases_mutex);
    Databases databases_without_remote TSA_GUARDED_BY(databases_mutex);
    UUIDToStorageMap uuid_map;

    /// Referential dependencies between tables: table "A" depends on table "B"
    /// if the table "B" is referenced in the definition of the table "A".
    TablesDependencyGraph referential_dependencies TSA_GUARDED_BY(databases_mutex);

    /// Loading dependencies were used to check whether a table can be removed before we had referential dependencies.
    TablesDependencyGraph loading_dependencies TSA_GUARDED_BY(databases_mutex);

    /// View dependencies between a source table and its view.
    ///
    /// Both tables of an edge are identified by name only, never by UUID. The edges come from the names in the
    /// definitions of the views (they are added while the metadata is loaded, before the tables exist), and they
    /// follow the names on `RENAME` and `EXCHANGE`.
    ///
    /// `getDependentViews` returns the id of a view as it is stored here, and the insert pipeline uses this id as
    /// the identity of the view: it is a part of the insert deduplication token, see `DeduplicationInfo::setViewID`.
    /// So the id of a view must not depend on which query has added the edge: a node of `TablesDependencyGraph`
    /// remembers a UUID once any query mentions it, and then the same view would be `db.view` after `CREATE` or
    /// a server restart, but a UUID after `ALTER`, and a retried `INSERT` would not be deduplicated in the view.
    ///
    /// Add edges only with `addViewDependencyUnlocked`, which maintains this.
    TablesDependencyGraph view_dependencies TSA_GUARDED_BY(databases_mutex);

    void addViewDependencyUnlocked(const StorageID & source_table_id, const StorageID & view_id) TSA_REQUIRES(databases_mutex);

    LoggerPtr log;

    std::atomic_bool is_shutting_down = false;

    /// Do not allow simultaneous execution of DDL requests on the same table.
    /// database name -> database guard -> (table name mutex, counter),
    /// counter: how many threads are running a query on the table at the same time
    /// For the duration of the operation, an element is placed here, and an object is returned,
    /// which deletes the element in the destructor when counter becomes zero.
    /// In case the element already exists, waits when query will be executed in other thread. See class DDLGuard below.
    struct DatabaseGuard
    {
        SharedMutex database_ddl_mutex;
        SharedMutex restart_replica_mutex;

        DDLGuard::Map table_guards;
    };
    DatabaseGuard & getDatabaseGuard(const String & database);

    using DDLGuards = std::map<String, DatabaseGuard>;
    DDLGuards ddl_guards TSA_GUARDED_BY(ddl_guards_mutex);
    /// If you capture mutex and ddl_guards_mutex, then you need to grab them strictly in this order.
    mutable std::mutex ddl_guards_mutex;

    TablesMarkedAsDropped tables_marked_dropped TSA_GUARDED_BY(tables_marked_dropped_mutex);
    TablesMarkedAsDropped::iterator first_async_drop_in_queue TSA_GUARDED_BY(tables_marked_dropped_mutex);
    /// A multiset: the same UUID may appear more than once when a fixed explicit UUID is reused across
    /// CREATE OR REPLACE TABLE, which enqueues several intermediate tables sharing that UUID for drop.
    std::unordered_multiset<UUID> tables_marked_dropped_ids TSA_GUARDED_BY(tables_marked_dropped_mutex);
    mutable std::mutex tables_marked_dropped_mutex;

    std::unique_ptr<BackgroundSchedulePoolTaskHolder> drop_task;
    std::condition_variable wait_table_finally_dropped;

    std::unique_ptr<BackgroundSchedulePoolTaskHolder> reload_disks_task;
    std::mutex reload_disks_mutex;
    std::set<String> disks_to_reload;
    static constexpr time_t DBMS_DEFAULT_DISK_RELOAD_PERIOD_SEC = 5;

    std::atomic<bool> replicated_ddl_queries_enabled = false;
};


/// Materializes a table that a database with `lazy_load_tables` has not loaded yet, if the user holds
/// the given right on it (on at least one of its columns, for a right that can be granted per column). Commands
/// that read the passive system tables need this to observe keys and indices. For an `Alias`, this is about
/// the last table of its chain, whose metadata the alias reports, and it is loaded only if the user also holds
/// the right on every alias of the chain.
void loadTableIfLazy(const StorageID & table_id, ContextPtr context, AccessType access);

/// Whether `checkAccessBeforeLoadingLazyTable` follows an `Alias` to the last table of its chain.
enum class LazyTableThroughAlias : uint8_t
{
    /// The command asks the alias for engine facts or metadata, which loads the target.
    Check,
    /// The command never asks the alias anything that loads its target.
    Ignore,
};

/// Throws `ACCESS_DENIED` if `table` is a table that a database with `lazy_load_tables` has not loaded yet and
/// the user holds none of `accesses` neither on it nor (for a right that can be granted per column) on any of its
/// columns. The exception names the first of `accesses`. For an `Alias`, with `LazyTableThroughAlias::Check`,
/// this is about every table of its chain, since the alias loads the last one before checking the rights on them.
/// If the chain is broken (a cycle or a missing target), the rights on every table of the chain are required too,
/// so that a user without them gets `ACCESS_DENIED` instead of an error about a table they may not access.
/// Loading constructs and starts the storage under the global context, which runs expensive initialization and
/// background work, and reports errors from the table definition. So a command that names a table explicitly
/// checks this before loading it, and keeps its precise checks (per column, per engine) for later.
/// If `named_alias_accesses` is not empty, the named `Alias` itself is checked for any of them instead of `accesses`:
/// e.g. `ALTER TABLE alias ADD COLUMN` needs `ALTER ADD COLUMN` on the alias, but full `ALTER` on its target.
void checkAccessBeforeLoadingLazyTable(
    const StoragePtr & table,
    const StorageID & table_id,
    const ContextPtr & context,
    std::initializer_list<AccessType> accesses,
    LazyTableThroughAlias through_alias = LazyTableThroughAlias::Check,
    const std::vector<AccessType> & named_alias_accesses = {});

/// The same check as `checkAccessBeforeLoadingLazyTable`, without throwing: returns the table of the chain whose
/// rights are missing, or nothing if the table may be loaded. For a caller that resolves a name with several
/// interpretations and must not fail on an interpretation the user cannot see.
std::optional<StorageID> findAccessDeniedBeforeLoadingLazyTable(
    const StoragePtr & table,
    const StorageID & table_id,
    const ContextPtr & context,
    std::initializer_list<AccessType> accesses,
    LazyTableThroughAlias through_alias = LazyTableThroughAlias::Check,
    const std::vector<AccessType> & named_alias_accesses = {});


/// This class is useful when creating a table or database.
/// Usually we create IStorage/IDatabase object first and then add it to IDatabase/DatabaseCatalog.
/// But such object may start using a directory in store/ since its creation.
/// To prevent another table or database from using the same UUID (and so the same directory)
/// concurrently, we have to mark UUID as used first.
/// Then we can either add DatabasePtr/StoragePtr to the created UUID mapping
/// or remove the lock if creation failed.
/// See also addUUIDMapping(...)
class TemporaryLockForUUIDDirectory : private boost::noncopyable
{
    UUID uuid = UUIDHelpers::Nil;
public:
    TemporaryLockForUUIDDirectory() = default;
    explicit TemporaryLockForUUIDDirectory(UUID uuid_);
    ~TemporaryLockForUUIDDirectory();

    TemporaryLockForUUIDDirectory(TemporaryLockForUUIDDirectory && rhs) noexcept;
    TemporaryLockForUUIDDirectory & operator = (TemporaryLockForUUIDDirectory && rhs) noexcept;
};

}
