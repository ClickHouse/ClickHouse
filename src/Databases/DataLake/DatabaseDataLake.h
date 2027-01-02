#pragma once
#include "config.h"

#if USE_AVRO && USE_PARQUET

#include <Databases/DataLake/DataLakeConstants.h>
#include <Databases/DatabasesCommon.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Databases/DataLake/DatabaseDataLakeSettings.h>
#include <Databases/DataLake/ICatalog.h>
#include <Databases/DataLake/IcebergViewQuery.h>
#include <Disks/DiskType.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Common/MultiVersion.h>
#include <Common/SecretString.h>
#include <Common/SettingsChanges.h>
#include <Poco/Net/HTTPBasicCredentials.h>

#include <condition_variable>
#include <mutex>

namespace DB
{

class DatabaseDataLake final : public IDatabase, WithContext
{
public:
    explicit DatabaseDataLake(
        const std::string & database_name_,
        const std::string & url_,
        const DatabaseDataLakeSettings & settings_,
        ASTPtr database_engine_definition_,
        ASTPtr table_engine_definition_,
        UUID uuid,
        bool allow_server_credentials_in_user_queries_,
        bool is_loading_from_existing_metadata_,
        LoadingStrictnessLevel table_definition_mode_,
        /// The definition is replayed (`ATTACH DATABASE`, including server startup, or `RESTORE DATABASE`) rather than
        /// written by this query: the catalog is built lazily, and a combination of settings that a new definition
        /// refuses is accepted with a warning so that an existing database keeps loading.
        bool is_fresh_definition,
        bool defer_catalog_initialization);

    String getEngineName() const override { return DataLake::DATABASE_ENGINE_NAME; }
    UUID getUUID() const override { return db_uuid; }

    bool shouldBeEmptyOnDetach() const override { return false; }
    bool isDatalakeCatalog() const override { return true; }

    /// validates the table path before CREATE performs any side effect
    void checkMetadataFilenameAvailability(const String & table_name) const override;

    bool empty() const override;

    bool isTableExist(const String & name, ContextPtr context) const override;
    StoragePtr tryGetTable(const String & name, ContextPtr context) const override;

    /// skip_not_loaded flag ignores all non-iceberg tables
    DatabaseTablesIteratorPtr getTablesIterator(
        ContextPtr context,
        const FilterByNameFunction & filter_by_table_name,
        bool skip_not_loaded) const override;

    DatabaseTablesIteratorPtr getTablesIteratorWithHint(
        ContextPtr context,
        const FilterByNameFunction & filter_by_table_name,
        bool skip_not_loaded,
        const TablesFilter & tables_filter) const override;

    /// skip_not_loaded flag ignores all non-iceberg tables
    std::vector<LightWeightTableDetails> getLightweightTablesIterator(
        ContextPtr context,
        const FilterByNameFunction & filter_by_table_name,
        bool skip_not_loaded) const override;

    std::vector<LightWeightTableDetails> getLightweightTablesIteratorWithHint(
        ContextPtr context,
        const FilterByNameFunction & filter_by_table_name,
        bool skip_not_loaded,
        const TablesFilter & tables_filter) const override;

    VectorWithMemoryTracking<String> getAllTableNames(ContextPtr context) const override;

    void checkDatabase() const override;

    void shutdown() override;

    std::vector<std::pair<ASTPtr, StoragePtr>> getTablesForBackup(const FilterByNameFunction &, const ContextPtr &) const override { return {}; }

    void createTable(
        ContextPtr /*context*/,
        const String & name,
        const StoragePtr & table,
        const ASTPtr & /*query*/) override;

    void dropTable( /// NOLINT
        ContextPtr context_,
        const String & name,
        bool /*sync*/) override;

    void applySettingsChanges(const SettingsChanges & settings_changes, ContextPtr query_context) override;

    std::shared_ptr<DataLake::ICatalog> getCatalog() const;

    String getDefaultTableEngineName(const String & name) const override;

    /// Creates an Iceberg table in the catalog if there are no engine arguments and the catalog writes the first metadata file.
    /// Otherwise returns nullptr. In such cases the storage factory creates the table.
    StoragePtr maybeCreateTableInExternalCatalog(ContextPtr context_, const ASTCreateQuery & create, const ColumnsDescription & columns) const override;

    ASTs getEngineArgsForNewTable(const String & name, ObjectStorageType engine_storage_type) const;

    /// The settings of the database that all its tables take, also a new table unless the `CREATE TABLE` query sets them.
    SettingsChanges getSettingsForTables() const;

    void applyCatalogSpecificConfiguration(StorageObjectStorageConfiguration & configuration) const;

    static bool catalogManagesProviderChain(const DataLake::ICatalog & catalog);
    static bool catalogConfiguresStorageAccess(const DataLake::ICatalog & catalog);
protected:
    ASTPtr getCreateDatabaseQueryImpl() const override TSA_REQUIRES(mutex);
    ASTPtr getCreateTableQueryImpl(const String & table_name, ContextPtr context, bool throw_on_error) const override;

private:
    /// Iceberg Catalog url.
    const std::string url;
    /// SETTINGS from CREATE query.
    MultiVersion<DatabaseDataLakeSettings> database_settings;
    /// Database engine definition taken from initial CREATE DATABASE query.
    SecretString database_engine_definition TSA_GUARDED_BY(mutex);
    const SecretString table_engine_definition;
    const LoggerPtr log;
    /// Crendetials to authenticate Iceberg Catalog.
    Poco::Net::HTTPBasicCredentials credentials;
    /// Effective `s3_allow_server_credentials_in_user_queries` captured when the database was created (or
    /// implied when it is loaded from existing metadata). The catalog clients are built once and cached, so
    /// the restriction cannot be read from the query context of whichever query touches the catalog first.
    const bool allow_server_credentials_in_user_queries;
    /// True when the database is loaded from existing metadata (server startup or RESTORE). If the catalog
    /// then fails to authenticate because its credentials are server-managed and restricted, the catalog is
    /// left unavailable (rather than aborting startup), so the server still starts and only this database is
    /// inaccessible -- mirroring the behavior of persistent S3/S3Queue tables.
    const bool is_loading_from_existing_metadata;
    /// The mode the per-table engine definition derived from `table_engine_definition` is initialized with.
    /// The table engine arguments (credentials, `format`, `compression_method`, ...) are the positional
    /// arguments of the `CREATE DATABASE` query passed through verbatim, so they are a fresh user-supplied
    /// definition on `CREATE DATABASE` and on a full-definition `ATTACH DATABASE ... ENGINE = ...`. Server
    /// startup, a short `ATTACH DATABASE db` and `RESTORE DATABASE` replay a definition that was already accepted, and the
    /// fresh-definition-only validations of `StorageObjectStorageConfiguration::initialize` (for example
    /// the data lake `compression_method` / `format` rejection) must not stop an existing database from
    /// working after an upgrade. Hence `CREATE` for a fresh definition and `ATTACH` for a replayed one.
    const LoadingStrictnessLevel table_definition_mode;

    /// The catalog and the settings it was built with. `getCatalog` builds the catalog again when the settings differ
    /// from `database_settings`, so a catalog built while `ALTER DATABASE` changed them is not used after the change.
    struct CatalogWithSettings
    {
        std::shared_ptr<const DatabaseDataLakeSettings> settings;
        std::shared_ptr<DataLake::ICatalog> catalog;

        /// Whether the settings were changed since the catalog was built.
        [[nodiscard]] bool isChanged(const std::shared_ptr<const DatabaseDataLakeSettings> & current_settings) const
        {
            return settings != current_settings;
        }
    };
    mutable MultiVersion<CatalogWithSettings> catalog_impl;

    void validateSettings(bool is_fresh_definition);

    /// Builds the catalog based on the configured catalog type. Constructing a catalog can
    /// validate credentials and perform network I/O (e.g. RestCatalog reads the catalog config),
    /// so on ATTACH (server startup) it is deferred to the first access via `getCatalog` instead
    /// of running eagerly in the constructor. That keeps one misconfigured or unreachable database
    /// from blocking server startup. On CREATE it still runs eagerly so problems are reported up
    /// front. No lock is held meanwhile, so a slow catalog does not block other users of the database.
    std::shared_ptr<DataLake::ICatalog> createCatalog(const DatabaseDataLakeSettings & settings) const;

    /// `createCatalog`, but when loading from existing metadata a catalog that resolves the now-restricted server
    /// identity is left unavailable instead of propagating, so server startup is not aborted: returns nullptr and
    /// sets `unavailable_reason`. A user-initiated create/attach stays fail-closed and the `ACCESS_DENIED` propagates.
    std::shared_ptr<DataLake::ICatalog> createCatalogOrLeaveUnavailable(const DatabaseDataLakeSettings & settings, String & unavailable_reason) const;

    std::shared_ptr<StorageObjectStorageConfiguration> getConfiguration(
        DatabaseDataLakeStorageType type,
        DataLakeStorageSettingsPtr storage_settings,
        DataLake::DataLakeTableFormat table_format) const;

    std::string getStorageEndpointForTable(const DataLake::ICatalog & catalog, const DataLake::TableMetadata & table_metadata) const;

    struct TableEngineArgs
    {
        ASTs args;
        DatabaseDataLakeStorageType storage_type = DatabaseDataLakeStorageType::Other;
        /// The credentials of the table metadata are in `args`, and not the static ones.
        bool catalog_credentials_applied = false;
    };

    TableEngineArgs buildTableEngineArgs(
        const DatabaseDataLakeSettings & settings,
        const DataLake::ICatalog & catalog,
        const DataLake::TableMetadata & table_metadata,
        bool lightweight) const;

    std::optional<DataLake::TableMetadata> tryGetNewTableMetadata(
        const DatabaseDataLakeSettings & settings,
        const DataLake::ICatalog & catalog,
        const String & name) const;

    Exception cannotTellNewTableLocation(const String & name) const;

    /// Throws when the catalog places the table on a different storage than the table engine writes to.
    void checkStorageTypeMatchesEngine(const String & name, DatabaseDataLakeStorageType engine_type, DatabaseDataLakeStorageType catalog_type) const;

    /// Validates the engine arguments that a new table at the location of `new_table_metadata` inherits from the
    /// database definition, as a fresh definition, before the catalog creates the table.
    void checkInheritedEngineArguments(
        const DatabaseDataLakeSettings & settings,
        const DataLake::ICatalog & catalog,
        const DataLake::TableMetadata & new_table_metadata,
        ContextPtr context_) const;

    /// Loads the table that the catalog has just created. Drops it from the catalog if the load fails.
    StoragePtr loadCreatedTable(const DataLake::ICatalog & catalog, const String & name, ContextPtr context_) const;

    /// Shared implementation of getTablesIterator / getTablesIteratorWithHint.
    /// keep_unresolved_tables controls what happens when a single table's metadata cannot
    /// be resolved: when true (system.tables path) the table is kept in the listing with a
    /// null storage object so metadata-dependent columns degrade to defaults instead of the
    /// whole scan aborting; when false (every other consumer, e.g. StorageMerge, which
    /// dereferences the storage unconditionally) the original contract is preserved -- the
    /// error is propagated when database_datalake_require_metadata_access=1 and the table is
    /// dropped from the listing otherwise. This confines null-storage rows to system.tables.
    DatabaseTablesIteratorPtr getTablesIteratorImpl(
        ContextPtr context,
        const FilterByNameFunction & filter_by_table_name,
        bool skip_not_loaded,
        const TablesFilter & tables_filter,
        bool keep_unresolved_tables) const;

    /// Can return nullptr in case of *expected* issues with response from catalog. Sometimes
    /// catalogs can produce completely unexpected responses. In such cases this function may throw.
    StoragePtr tryGetTableImpl(
        const String & name, ContextPtr context, bool lightweight, bool ignore_if_not_iceberg, bool use_stateful_tables = true) const;

    void evictStatefulTable(const String & name) const;

    /// The Iceberg view `name` as a `StorageView`, or nullptr if the catalog has no such view.
    /// With `check_references`, the view also checks that it does not refer to itself and is not nested deeper than
    /// `max_iceberg_view_depth`; if it does, its query throws. A query of the view needs the check; a listing does not run the view.
    StoragePtr tryGetViewImpl(const String & name, ContextPtr context_, bool check_references) const;

    IcebergViewDefinition buildViewDefinition(const Iceberg::ViewMetadata & metadata, const String & name, ContextPtr context_) const;

    /// Follows the views among `referenced_tables`, the tables read by the last view of `chain`, down to the tables.
    void checkViewReferences(
        const DataLake::ICatalog & catalog, std::vector<String> & chain, const std::vector<String> & referenced_tables, ContextPtr context_) const;

    ASTPtr getCreateViewQuery(const String & name, const Iceberg::ViewMetadata & metadata, ContextPtr context_) const;

    /// Shuts down all the cached tables with background compaction, and waits for the tables that were taken from the cache
    /// before and that another thread still shuts down. A query builds them again.
    void shutdownStatefulTables();

    /// Called when the shutdown of `count` tables counted in `stateful_tables_shutting_down` is done.
    void finishStatefulTablesShutdown(size_t count) const;

    /// For tables which have merges.
    struct StatefulTable
    {
        StoragePtr storage;
        String endpoint;
        UUID uuid;
        MultiVersion<DatabaseDataLakeSettings>::Version settings_version;
    };

    mutable std::mutex stateful_tables_mutex;
    mutable std::unordered_map<String, StatefulTable> stateful_tables TSA_GUARDED_BY(stateful_tables_mutex);
    /// The tables taken from `stateful_tables` whose shutdown is not done yet. The cache is the only registry of the started
    /// tables, so `shutdownStatefulTables` waits for these too: the background jobs of a table with the previous settings
    /// must not run after `ALTER DATABASE ... MODIFY SETTING` returns.
    mutable size_t stateful_tables_shutting_down TSA_GUARDED_BY(stateful_tables_mutex) = 0;
    mutable std::condition_variable stateful_tables_shut_down;

    const UUID db_uuid;
};

}
#endif
