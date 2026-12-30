#pragma once
#include <Core/SchemaInferenceMode.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/BackgroundJobsAssignee.h>
#include <Storages/ObjectStorage/IObjectIterator.h>
#include <Storages/prepareReadingFromFormat.h>
#include <Interpreters/ActionsDAG.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ObjectStorage/DataLakes/IDataLakeMetadata.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/StorageObjectStorageConfiguration.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/Context_fwd.h>
#include <Databases/DataLake/ICatalog.h>
#include <Storages/MutationCommands.h>

#include <memory>
#include <mutex>
#include <unordered_map>

#include <Common/MultiVersion.h>
#include <Storages/IPartitionStrategy.h>
namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

class ReadBufferIterator;
class SchemaCache;
struct StorageObjectStorageSettings;
using StorageObjectStorageSettingsPtr = std::shared_ptr<StorageObjectStorageSettings>;
struct IPartitionStrategy;
class CursorTreeNode;
using CursorTreeNodePtr = std::shared_ptr<CursorTreeNode>;

/**
 * A general class containing implementation for external table engines
 * such as StorageS3, StorageAzure, StorageHDFS.
 * Works with an object of IObjectStorage class.
 */
class StorageObjectStorage : public IStorage, public IBackgroundOperation
{
public:
    StorageObjectStorage(
        StorageObjectStorageConfigurationPtr configuration_,
        ObjectStoragePtr object_storage_,
        ContextPtr context_,
        const StorageID & table_id_,
        const ColumnsDescription & columns_in_table_or_function_definition,
        const ConstraintsDescription & constraints_,
        const String & comment,
        std::optional<FormatSettings> format_settings_,
        LoadingStrictnessLevel mode,
        std::shared_ptr<DataLake::ICatalog> catalog_,
        bool if_not_exists_,
        bool is_datalake_query,
        bool distributed_processing_ = false,
        ASTPtr partition_by_ = nullptr,
        ASTPtr order_by_ = nullptr,
        bool is_table_function_ = false,
        bool lazy_init = false);

    String getName() const override;

    /// The concrete data format resolved for this table (after schema/format inference).
    /// Used by the unified `URL` engine to persist the delegate's inferred format.
    String getFormatName() const { return configuration->format; }

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr local_context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    /// Requires `updateExternalDynamicMetadataIfExists` to have run for `context` before `storage_snapshot` was taken.
    StoragePtr getStorageForParallelReplicasRead(const StorageSnapshotPtr & storage_snapshot, const ContextPtr & context) const override;

    void setHasClusterVariant() { has_cluster_variant = true; }

    SinkToStoragePtr write(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr context,
        bool async_insert) override;

    StorageWriteSessionPtr beginWrite(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr context,
        bool async_insert) override;

    /// nullptr if the sinks from `createSink` finish their part of the insert themselves.
    static StorageWriteSessionPtr createWriteSession(
        const StorageObjectStorageConfigurationPtr & configuration,
        const ObjectStoragePtr & object_storage,
        const StorageID & storage_id,
        const std::optional<FormatSettings> & format_settings,
        const std::shared_ptr<DataLake::ICatalog> & catalog,
        const StorageMetadataPtr & metadata_snapshot,
        const ContextPtr & local_context);

    static SinkToStoragePtr createSink(
        const StorageObjectStorageConfigurationPtr & configuration,
        const ObjectStoragePtr & object_storage,
        const StorageID & storage_id,
        const std::optional<FormatSettings> & format_settings,
        const std::shared_ptr<DataLake::ICatalog> & catalog,
        const StorageMetadataPtr & metadata_snapshot,
        const ContextPtr & context,
        const PartitionedWriteAccessCheck & write_access_check);

    void truncate(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr local_context,
        TableExclusiveLockHolder &) override;

    void drop() override;

    void checkTableCanBeDropped(ContextPtr query_context) const override;

    bool supportsPartitionBy() const override { return true; }

    bool supportsSubcolumns() const override { return true; }

    /// Reading a `.null`/`.size0`/... subcolumn does not skip reading the parent column from
    /// these file formats, and the native readers (e.g. Parquet V3 `PREWHERE`) cannot supply such
    /// subcolumns as standalone inputs, so `isNotNull(x)` -> `not(x.null)` pushed into `PREWHERE`
    /// throws `NOT_FOUND_COLUMN_IN_BLOCK`. Disable the optimization, like `StorageFile`/`StorageURL`.
    bool supportsOptimizationToSubcolumns() const override { return false; }
    /// Unlike `.null`/`.size0`, a tuple element is a real leaf in the file, so the format can serve
    /// `t.x` on its own and prune on it.
    bool supportsOptimizationToTupleElementSubcolumns() const override { return true; }
    bool supportsOptimizationToMapKeysAndValuesSubcolumns() const override { return true; }

    bool supportsColumnsWithDynamicStructure() const override { return true; }

    bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr) const override { return true; }

    bool supportsSubsetOfColumns(const ContextPtr & context) const;

    bool isDataLake() const override { return configuration->isDataLakeConfiguration(); }

    bool isIcebergStorage() const { return configuration->isIcebergConfiguration(); }

    bool isObjectStorage() const override { return true; }

    bool supportsReplication() const override { return configuration->isDataLakeConfiguration(); }

    /// Things required for PREWHERE.
    bool supportsPrewhere() const override;
    bool canMoveConditionsToPrewhere() const override;
    std::optional<NameSet> supportedPrewhereColumns() const override;
    ColumnSizeByName getColumnSizes() const override;

    bool prefersLargeBlocks() const override;

    bool parallelizeOutputAfterReading(ContextPtr context) const override;

    size_t getMaxReadStreams(size_t num_streams, ContextPtr context) override;

    static SchemaCache & getSchemaCache(const ContextPtr & context, const std::string & storage_engine_name);

    static ColumnsDescription resolveSchemaFromData(
        const ObjectStoragePtr & object_storage,
        const StorageObjectStorageConfigurationPtr & configuration,
        const std::optional<FormatSettings> & format_settings,
        std::string & sample_path,
        const ContextPtr & context);

    static std::string resolveFormatFromData(
        const ObjectStoragePtr & object_storage,
        const StorageObjectStorageConfigurationPtr & configuration,
        const std::optional<FormatSettings> & format_settings,
        std::string & sample_path,
        const ContextPtr & context);

    static std::pair<ColumnsDescription, std::string> resolveSchemaAndFormatFromData(
        const ObjectStoragePtr & object_storage,
        const StorageObjectStorageConfigurationPtr & configuration,
        const std::optional<FormatSettings> & format_settings,
        std::string & sample_path,
        const ContextPtr & context);

    void addInferredEngineArgsToCreateQuery(ASTs & args, const ContextPtr & context) const override;

    void updateExternalDynamicMetadataIfExists(ContextPtr query_context) override;

    /// For a data lake table, returns the metadata published by `updateExternalDynamicMetadataIfExists`
    /// for this query, so a concurrent query refreshing the same table cannot replace the analyzed snapshot.
    StorageMetadataHandle getInMemoryMetadataPtr(ContextPtr query_context, bool bypass_metadata_cache) const override;

    std::shared_ptr<IDataLakeMetadata> getExternalMetadata(ContextPtr query_context);

    std::shared_ptr<DataLake::ICatalog> getCatalog() const { return catalog; }

    /// The body of `drop`, shared with `StorageObjectStorageCluster`.
    static void dropTable(
        const StorageObjectStorageConfigurationPtr & configuration,
        const std::shared_ptr<DataLake::ICatalog> & catalog,
        const StorageID & storage_id);

    /// `OPTIMIZE` of an object storage table compacts the whole table and removes no rows, so the modifiers that ask otherwise are refused.
    static void checkOptimizeModifiers(const ASTPtr & partition, bool deduplicate, bool cleanup, const String & engine_name);

    /// True when the target commits the refresh cursor atomically with the data (Iceberg on a CAS catalog),
    /// so the refresh reads/persists the cursor here instead of in the Keeper znode.
    bool isTransactionalRefreshTarget();
    CursorTreeNodePtr loadRefreshCursor(ContextPtr query_context);

    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalRowsInSnapshot(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;
    std::optional<MinMaxCountStatistics>
    getMinMaxCountStatistics(const MinMaxCountColumns & columns, const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override;

    bool optimize(
        const ASTPtr & /*query*/,
        const StorageMetadataPtr & metadata_snapshot,
        const ASTPtr & /*partition*/,
        bool /*final*/,
        bool /*deduplicate*/,
        const Names & /* deduplicate_by_columns */,
        bool /*cleanup*/,
        ContextPtr context) override;

    bool supportsDelete() const override;

    bool supportsTruncate() const override;

    bool supportsParallelInsert() const override;

    void mutate(const MutationCommands &, ContextPtr) override;
    void checkMutationIsPossible(const MutationCommands & commands, const Settings & /* settings */) const override;

    Pipe executeCommand(const String & command_name, const ASTPtr & args, ContextPtr context) override;

    void alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & alter_lock_holder, DDLGuardPtr & ddl_guard) override;

    Pipe alterPartition(
        const StorageMetadataPtr & /* metadata_snapshot */, const PartitionCommands & /* commands */, ContextPtr /* context */) override;

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;
    void checkAlterPartitionIsPossible(
        const PartitionCommands & commands,
        const StorageMetadataPtr & metadata_snapshot,
        const Settings & settings,
        ContextPtr context) const override;

    ObjectStoragePtr getObjectStorage() const
    {
        return object_storage;
    }

    StorageObjectStorageConfigurationPtr getObjectStorageConfiguration() const
    {
        return configuration;
    }

    bool scheduleDataProcessingJob(BackgroundJobsAssignee & assignee) override;

    bool scheduleDataMovingJob(BackgroundJobsAssignee & /*assignee*/) override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "scheduleDataMovingJob is not implemented for object storage");
    }

    void startup() override;
    void shutdown(bool is_drop) override;

    Int32 getBiasBackoffSeconds() const override
    {
        return configuration->getBiasBackoffSeconds();
    }

protected:
    /// Remembers `metadata` as the metadata of this table for the rest of the query of `query_context`.
    void pinQueryMetadata(const ContextPtr & query_context, StorageMetadataPtr metadata) const;

    void addFilterPushedDownByInitiator(QueryPlan & query_plan, const ContextPtr & local_context);

    /// `ALTER TABLE ... MODIFY SETTING` and `RESET SETTING` of a data lake table.
    void alterSettings(const StorageInMemoryMetadata & new_metadata, ContextPtr context);

    /// Whether this table is the whole FROM of a query that a replica runs for the initiator's cluster read,
    /// so the replica reads only the files the initiator gives it. Only `IStorageCluster` sends such a query.
    bool isReadOnReplicaForInitiator(const ContextPtr & context, const SelectQueryInfo & query_info) const;

    /// Get path sample for hive partitioning implementation.
    String getPathSample(ContextPtr context);

    /// Resolve the deferred hive partitioning sample path. Requires listing the object storage.
    void resolveHivePartitioningSamplePathIfDeferred(const ContextPtr & query_context);
    /// `http_forbid_headers` can change after the table is loaded, and a stored definition can load with the format unresolved.
    void checkHeadersAndFormat(const ContextPtr & context) const;
    /// Throws if the table uses the `hive` partition strategy and its format is unresolved. Makes no request.
    void checkHiveFormat() const;

    VirtualColumnsDescription createVirtualColumns(ColumnsDescription & columns, const std::string & sample_path, const ContextPtr & context) const;

    /// Creates ReadBufferIterator for schema inference implementation.
    static std::unique_ptr<ReadBufferIterator> createReadBufferIterator(
        const ObjectStoragePtr & object_storage,
        const StorageObjectStorageConfigurationPtr & configuration,
        const std::optional<FormatSettings> & format_settings,
        ObjectInfos & read_keys,
        const ContextPtr & context);

    /// Storage configuration (S3, Azure, HDFS, Local, DataLake).
    /// Contains information about table engine configuration
    /// and underlying storage access.
    StorageObjectStorageConfigurationPtr configuration;
    /// `object_storage` to allow direct access to data storage.
    const ObjectStoragePtr object_storage;
    const std::optional<FormatSettings> format_settings;
    /// Whether this engine is a part of according Cluster engine implementation.
    /// (One of the reading replicas, not the initiator).
    const bool distributed_processing;
    bool supports_prewhere = false;
    bool supports_tuple_elements = false;
    /// Set only in the constructor: the format stays `auto`, see `checkHeadersAndFormat`.
    bool format_unresolved = false;
    bool is_table_function = false;
    bool has_cluster_variant = false;

    /// `PARTITION BY` and `ORDER BY` of a data lake table as in its stored definition. The partitioning and the sorting
    /// of a data lake are in its own metadata, which refers to the columns by id, so they are not in the in-memory
    /// metadata of the table, but the stored definition names the columns and has to follow their renames.
    /// Accessed under the alter lock.
    ASTPtr data_lake_partition_by;
    ASTPtr data_lake_order_by;

    struct HivePartitioningColumns
    {
        NamesAndTypesList hive_partition_columns_to_read_from_file_path;
        NamesAndTypesList file_columns;
    };
    /// Replaced as a whole by a deferred resolution while other queries read it.
    MultiVersion<HivePartitioningColumns> hive_partitioning_columns;

    /// Set only in the constructor when hive partitioning detection is deferred to the first use.
    bool hive_partitioning_sample_path_deferred = false;
    std::mutex hive_partitioning_resolution_mutex;
    std::mutex settings_changes_mutex;
    /// Stays false on a failed resolution, so the next query retries it.
    bool hive_partitioning_sample_path_resolved TSA_GUARDED_BY(hive_partitioning_resolution_mutex) = false;

    /// Metadata pinned by `pinQueryMetadata` for each running query, keyed by its query context.
    /// It does not depend on `QueryMetadataCache`, which exists only with `enable_shared_storage_snapshot_in_query`.
    /// The weak pointer tells a live query context from a destroyed one whose address was reused.
    struct QueryPinnedMetadata
    {
        ContextWeakPtr query_context;
        StorageMetadataPtr metadata;
    };
    mutable std::mutex query_pinned_metadata_mutex;
    mutable std::unordered_map<const Context *, QueryPinnedMetadata> query_pinned_metadata TSA_GUARDED_BY(query_pinned_metadata_mutex);

    LoggerPtr log;

    std::shared_ptr<DataLake::ICatalog> catalog;
    StorageID storage_id;
    BackgroundJobsAssignee background_operations_assignee;
};

}
