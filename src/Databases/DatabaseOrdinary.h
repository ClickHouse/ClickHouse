#pragma once

#include <Databases/DatabaseMetadataDiskSettings.h>
#include <Databases/DatabaseOnDisk.h>
#include <Disks/CustomDiskRegistration.h>
#include <Storages/TableZnodeInfo.h>

#include <Common/Stopwatch.h>

namespace DB
{

class StorageTableProxy;

/** Default engine of databases.
  * It stores tables list in filesystem using list of .sql files,
  *  that contain declaration of table represented by SQL ATTACH TABLE query.
  */
class DatabaseOrdinary : public DatabaseOnDisk
{
public:
    DatabaseOrdinary(
        const String & name_,
        const String & metadata_path_,
        ContextPtr context,
        DatabaseMetadataDiskSettings database_metadata_disk_settings_ = {});
    DatabaseOrdinary(
        const String & name_,
        const String & metadata_path_,
        const String & data_path_,
        const String & logger,
        ContextPtr context_,
        DatabaseMetadataDiskSettings database_metadata_disk_settings_ = {});

    String getEngineName() const override { return "Ordinary"; }

    void loadStoredObjects(ContextMutablePtr context, LoadingStrictnessLevel mode) override;

    bool supportsLoadingInTopologicalOrder() const override { return true; }

    void loadTablesMetadata(ContextPtr context, ParsedTablesMetadata & metadata, bool is_startup) override;

    void loadTableFromMetadata(
        ContextMutablePtr local_context,
        const String & file_path,
        const QualifiedTableName & name,
        const ASTPtr & ast,
        LoadingStrictnessLevel mode) override;

    LoadTaskPtr loadTableFromMetadataAsync(
        AsyncLoader & async_loader,
        LoadJobSet load_after,
        ContextMutablePtr local_context,
        const String & file_path,
        const QualifiedTableName & name,
        const ASTPtr & ast,
        LoadingStrictnessLevel mode) override;

    LoadTaskPtr startupTableAsync(
        AsyncLoader & async_loader,
        LoadJobSet startup_after,
        const QualifiedTableName & name,
        LoadingStrictnessLevel mode) override;

    void waitTableStarted(const String & name) const override;

    void waitDatabaseStarted() const override;
    void stopLoading() override;

    LoadTaskPtr startupDatabaseAsync(AsyncLoader & async_loader, LoadJobSet startup_after, LoadingStrictnessLevel mode) override;

    DatabaseTablesIteratorPtr getTablesIterator(ContextPtr local_context, const DatabaseOnDisk::FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const override;
    DatabaseDetachedTablesSnapshotIteratorPtr getDetachedTablesIterator(
        ContextPtr local_context, const DatabaseOnDisk::FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const override;

    VectorWithMemoryTracking<String> getAllTableNames(ContextPtr context) const override;

    StoragePtr detachTableUnlocked(const String & table_name) TSA_REQUIRES(mutex) override;

    /// Remembers the detached storage for the liveness guard below.
    StoragePtr detachTable(ContextPtr context, const String & name) override;

    /// The detached-table liveness guard for tables without a UUID, keyed by table name. `ATTACH ... AS REPLICATED`
    /// deletes transaction metadata files from disk, which must not happen while the previous storage instance of
    /// the same table is still alive: its parts remember those files and check them on destruction.
    /// `DatabaseAtomic` keeps its own UUID-keyed bookkeeping (`checkDetachedTableNotInUse`) and never fills this one.
    void waitDetachedTableByNameNotInUse(const String & table_name, std::function<void()> throw_if_cancelled);
    void checkDetachedTableByNameNotInUse(const String & table_name);

    void alterTable(
        ContextPtr context,
        const StorageID & table_id,
        const StorageInMemoryMetadata & metadata,
        bool validate_new_create_query) override;

    Strings getNamesOfPermanentlyDetachedTables() const override
    {
        std::lock_guard lock(mutex);
        return permanently_detached_tables;
    }

    DiskPtr getDisk() const override { return metadata_disk_ptr; }

    /// `ordinary_znode_info` is the result of `checkReplicaPathIsSafe` for a conversion to a replicated engine
    /// of a table of an `Ordinary` database, and null otherwise. Such a table stores the path as a literal and
    /// the replica name with {database} and {table} unfolded, the way a `CREATE` stores them, so that a later
    /// `RENAME TABLE` neither moves the table to another znode nor is refused because of those macros.
    static void setMergeTreeEngine(ASTCreateQuery & create_query, ContextPtr context, bool replicated, const TableZnodeInfo * ordinary_znode_info);

    /// The name of the engine that `setMergeTreeEngine` sets for a table of the engine `engine_name`.
    /// For `replicated = false`, `engine_name` must start with `Replicated`.
    static String getConvertedMergeTreeEngineName(const String & engine_name, bool replicated);

    /// Rejects a conversion to a replicated engine whose Keeper path would not be a safe one.
    /// Contacts nothing and mutates nothing, so a caller can run it before its own side effects.
    /// Returns the resolved path, split into the Keeper cluster name and the raw path inside it.
    /// `stores_path_literally` is set for a table of an `Ordinary` database: its metadata keeps the fully
    /// expanded path instead of the template, so the path must also survive being read back as a literal.
    static TableZnodeInfo checkReplicaPathIsSafe(const ASTCreateQuery & create_query, ContextPtr context, bool stores_path_literally);

    /// Whether the table would have `table_readonly = 1` as a `ReplicatedMergeTree`: from its stored
    /// definition, or, if that does not set it, from the server's `merge_tree` / `replicated_merge_tree`
    /// defaults. A converted table keeps the settings of the table it was converted from, and
    /// `table_readonly` is not supported for `ReplicatedMergeTree`, so both conversion entrypoints
    /// (the `convert_to_replicated` flag and `ATTACH TABLE ... AS REPLICATED`) have to refuse such a
    /// table before their side effects.
    static bool isTableReadonlyAsReplicated(const ASTCreateQuery & create_query, ContextPtr local_context);

    /// The same for `leader_election`, which `StorageReplicatedMergeTree` refuses to attach with.
    static bool hasLeaderElectionAsReplicated(const ASTCreateQuery & create_query, ContextPtr local_context);

    /// Whether the table has `leader_election = 1` as it is (not replicated): from its stored definition, or, if that
    /// does not set it, from the server's `merge_tree` defaults. Both conversion entrypoints refuse such a table too.
    static bool hasLeaderElectionAsNotReplicated(const ASTCreateQuery & create_query, ContextPtr local_context);

protected:
    /// Erase pending async load/startup task references for a table. Must hold `mutex`.
    /// Shared by detachTableUnlocked and the Atomic rename detach path (issue #91777).
    void eraseAsyncLoadState(const String & table_name) TSA_REQUIRES(mutex);

    virtual void commitAlterTable(
        const StorageID & table_id,
        const String & table_metadata_tmp_path,
        const String & table_metadata_path,
        const String & statement,
        ContextPtr query_context);

    Strings permanently_detached_tables TSA_GUARDED_BY(mutex);

    /// Weak references: tracking must never extend the lifetime of a detached storage.
    /// A name may have several live detached instances at once: a plain `ATTACH TABLE` of an `Ordinary` table
    /// (no UUID) does not wait for the previous instance, so `DETACH` -> `ATTACH` -> `DETACH` leaves two of them.
    /// Every instance is kept until it expires, so that none of them is forgotten while its parts are alive.
    std::unordered_multimap<String, std::weak_ptr<IStorage>> detached_tables_by_name TSA_GUARDED_BY(mutex);
    /// Forgets the storages that are gone or were renamed away. Every strong reference the sweep takes is
    /// handed to `keep_alive`, so that the caller lets it go only after releasing `mutex`: had the sweep been the
    /// last owner of a storage, the storage would otherwise be destroyed under the database mutex, which
    /// `DatabaseAtomic::cleanupDetachedTables` avoids for the same reason (that destruction can deadlock).
    void forgetExpiredDetachedTablesByName(std::vector<StoragePtr> & keep_alive) TSA_REQUIRES(mutex);
    /// Forgets the storages that are gone or were renamed away, then tells whether `table_name` is still in use.
    /// `keep_alive` has the same contract as above.
    bool isDetachedTableByNameInUse(const String & table_name, std::vector<StoragePtr> & keep_alive) TSA_REQUIRES(mutex);

    std::unordered_map<String, LoadTaskPtr> load_table TSA_GUARDED_BY(mutex);
    std::unordered_map<String, LoadTaskPtr> startup_table TSA_GUARDED_BY(mutex);
    LoadTaskPtr startup_database_task TSA_GUARDED_BY(mutex);
    std::atomic<size_t> total_tables_to_startup{0};
    std::atomic<size_t> tables_started{0};
    AtomicStopwatch startup_watch;

    [[nodiscard]] bool loadsTablesLazily() const override;

    DatabaseMetadataDiskSettings database_metadata_disk_settings;
    DiskPtr metadata_disk_ptr;

    /// The CREATE queries of the `Replicated*MergeTree` tables of a database with `lazy_load_tables`, found by the
    /// metadata scan and consumed by `restoreMetadataAfterConvertingToReplicated` at table startup.
    std::unordered_map<String, ASTPtr> lazy_replicated_create_queries TSA_GUARDED_BY(mutex);

    /// The registrations of the disks defined inline with `disk(...)` that the metadata scan created. They keep the
    /// disks registered until the tables are loaded and acquire their own registrations, because a table may refer
    /// by name to a disk that another table defines (e.g. `disk(type = cache, disk = '<name>')`).
    /// Released when the database is started up or its loading is stopped.
    CustomDiskRegistrations custom_disk_registrations_of_metadata_scan TSA_GUARDED_BY(mutex);

    /// With `lazy_load_tables`, the stand-ins of the tables defining a disk inline with `disk(...)`, see
    /// `loadLazyTablesDefiningDisks`. Not under `mutex`: a table is loaded while the database holds `mutex`, e.g. by
    /// `RENAME TABLE` of an `Atomic` database, which asks the table for its data paths.
    mutable std::mutex lazy_tables_defining_disks_mutex;
    struct LazyTableDefiningDisks
    {
        std::weak_ptr<StorageTableProxy> table;
        /// The CREATE query from the metadata, to find the names of the disks the table defines.
        ASTPtr create_query;
    };
    std::vector<LazyTableDefiningDisks> lazy_tables_defining_disks TSA_GUARDED_BY(lazy_tables_defining_disks_mutex);

    /// With `lazy_load_tables`, the CREATE queries of the tables defining a disk inline with `disk(...)`, found by the
    /// metadata scan, see `createDisksDefinedByLazyTables`. Released together with `custom_disk_registrations_of_metadata_scan`.
    std::vector<ASTPtr> lazy_create_queries_defining_disks_of_metadata_scan TSA_GUARDED_BY(mutex);

public:
    /// With `lazy_load_tables`, loads the tables defining the disks `missing_disks` inline with `disk(...)` that are not
    /// loaded yet, together with the tables defining the disks those refer to by name. Called before a table referring by
    /// name to disks that do not exist is loaded. Locks neither `mutex` nor a stand-in of a table that does not define a
    /// disk, so a table loaded while they are held does not wait for them.
    void loadLazyTablesDefiningDisks(const NameSet & missing_disks) const;

private:
    bool shouldLazyLoad(const ASTCreateQuery & query, const QualifiedTableName & name, LoadingStrictnessLevel mode) const;
    void loadTableLazy(
        ContextMutablePtr local_context,
        const QualifiedTableName & name,
        const ASTPtr & ast,
        LoadingStrictnessLevel mode);

    void convertMergeTreeToReplicatedIfNeeded(ASTPtr ast, const QualifiedTableName & qualified_name, const String & file_name);
    void restoreMetadataAfterConvertingToReplicated(StoragePtr table, const QualifiedTableName & name);
    void releaseCustomDiskRegistrationsOfMetadataScan();
    /// With `lazy_load_tables`, creates the disks `missing_disks` defined inline with `disk(...)` by the tables of the metadata
    /// scan, together with the disks those refer to by name, without loading these tables. Called before a table that is
    /// never loaded lazily (such as `Distributed`) and refers by name to disks that do not exist is loaded: the tables
    /// defining these disks may be loaded only on first access. The returned registrations keep the disks registered
    /// until the table is created and holds registrations of its own.
    CustomDiskRegistrations createDisksDefinedByLazyTables(const NameSet & missing_disks) const;
    /// The flag lives in the table's data directory. Take the create query for a table that is not
    /// attached yet: the data path then comes from the UUID in the query, whereas the name overload
    /// resolves the path through the database's attached-table map.
    String getConvertToReplicatedFlagPath(const ASTCreateQuery & create_query);
    String getConvertToReplicatedFlagPath(const String & table_name);
    /// With `create_custom_disk`, `custom_disk_registration` receives the registration of the inline disk, which
    /// keeps the disk registered while the returned policy is in use.
    StoragePolicyPtr getStoragePolicyFromCreateQuery(
        const ASTCreateQuery & create_query, bool create_custom_disk, CustomDiskRegistrationPtr & custom_disk_registration) const;
};

}
