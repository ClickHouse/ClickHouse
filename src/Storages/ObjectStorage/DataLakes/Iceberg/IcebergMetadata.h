#pragma once
#include "config.h"

#if USE_AVRO

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

#include <Core/Types.h>
#include <Common/MultiVersion.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Snapshot.h>

#include <mutex>
#include <optional>
#include <unordered_set>
#include <base/defines.h>

#include <Storages/ObjectStorage/DataLakes/IDataLakeMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>

#include <IO/CompressionMethod.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDataObjectInfo.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergIterator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStateSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotFilesTraversal.h>


namespace DB
{

struct IcebergFileRecord
{
    Int64 snapshot_id = 0;
    Iceberg::FileContentType content{};
    String file_path;
    String file_format;
    Int64 record_count = 0;
    Int64 file_size_in_bytes = 0;
    String partition;
    Int32 schema_id = 0;
    Int64 sequence_number = 0;
    std::optional<Int32> sort_order_id;
    std::map<Int32, Int64> null_value_counts;
    std::map<Int32, Int64> column_sizes;
    std::map<Int32, Int64> value_counts;
    std::vector<Int32> equality_ids;
    std::optional<UInt64> first_row_id;
};

struct IcebergMetadataLogEntry
{
    DateTime64 timestamp{};
    String file;
    std::optional<Int64> latest_snapshot_id;
    std::optional<Int32> latest_schema_id;
    std::optional<Int64> latest_sequence_number;
};

class IcebergMetadata : public IDataLakeMetadata
{
public:
    using IcebergHistory = std::vector<Iceberg::IcebergHistoryRecord>;
    using IcebergFiles = std::vector<IcebergFileRecord>;
    using IcebergMetadataLogEntries = std::vector<IcebergMetadataLogEntry>;

    static constexpr auto name = "Iceberg";

    const char * getName() const override { return name; }

    IcebergMetadata(
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationPtr configuration_,
        Iceberg::PersistentTableComponents && persistent_components_,
        ContextPtr context_,
        std::optional<Iceberg::MetadataFileWithInfo> cached_latest_metadata_ = std::nullopt);

    ~IcebergMetadata() override;

    /// Get table schema parsed from metadata.
    NamesAndTypesList getTableSchema(ContextPtr local_context) const override;

    std::optional<DataLakeTableStateSnapshot> getTableStateSnapshot(ContextPtr local_context) const override;
    std::unique_ptr<StorageInMemoryMetadata> buildStorageMetadataFromState(const DataLakeTableStateSnapshot &, ContextPtr local_context) const override;
    SettingsChanges getSettingsToResolveState(const DataLakeTableStateSnapshot & state) const override;
    bool shouldReloadSchemaForConsistency(ContextPtr local_context) const override;

    bool operator==(const IDataLakeMetadata & /*other*/) const override { return false; }

    static void createInitial(
        const ObjectStoragePtr & object_storage,
        const StorageObjectStorageConfigurationWeakPtr & configuration,
        const ContextPtr & local_context,
        const std::optional<ColumnsDescription> & columns,
        ASTPtr partition_by,
        ASTPtr order_by,
        bool if_not_exists,
        std::shared_ptr<DataLake::ICatalog> catalog,
        const StorageID & table_id_);

    static DataLakeMetadataPtr create(
        const ObjectStoragePtr & object_storage,
        const StorageObjectStorageConfigurationWeakPtr & configuration,
        const ContextPtr & local_context);

    std::shared_ptr<NamesAndTypesList> getInitialSchemaByPath(ContextPtr local_context, ObjectInfoPtr object_info) const override;
    std::shared_ptr<const ActionsDAG> getSchemaTransformer(ContextPtr local_context, ObjectInfoPtr object_info) const override;

    static Int32 parseTableSchema(const Poco::JSON::Object::Ptr & metadata_object, Iceberg::IcebergSchemaProcessor & schema_processor);

    bool supportsUpdate() const override { return true; }

    void update(const ContextPtr & context) override;

    void setExplicitMetadataFilePath(const String & path) override;

    bool supportsWrites() const override { return true; }
    bool supportsParallelInsert() const override { return true; }

    std::optional<String> getRefreshCursor(ContextPtr local_context) const override;

    IcebergHistory getHistory(ContextPtr local_context) const;
    IcebergMetadataLogEntries getMetadataLogEntries(ContextPtr local_context) const;

    /// Returns file records contributed by a single manifest list entry of `data_snapshot`.
    IcebergFiles getFilesForManifest(
        const Iceberg::IcebergDataSnapshotPtr & data_snapshot,
        const Iceberg::TableStateSnapshot & table_state,
        size_t manifest_index,
        ContextPtr local_context,
        VerifiedLocalDirectories & verified_directories) const;

    static bool supportsTotalRows(ContextPtr, ObjectStorageType) { return true; }
    std::optional<size_t> totalRows(ContextPtr local_context, const std::optional<DataLakeTableStateSnapshot> & state) const override;
    static bool supportsTotalBytes(ContextPtr, ObjectStorageType) { return true; }
    std::optional<size_t> totalBytes(ContextPtr Local_context) const override;
    std::optional<MinMaxCountStatistics> getMinMaxCountStatistics(
        const MinMaxCountColumns & columns, ContextPtr local_context, const std::optional<DataLakeTableStateSnapshot> & state) const override;

    bool isDataSortedBySortingKey(StorageMetadataPtr storage_metadata_snapshot, ContextPtr context) const override;

    bool supportsLazyMaterialization(StorageMetadataPtr storage_metadata_snapshot, ContextPtr context) const override;

    std::optional<DataLakeReadEstimate>
    estimateRead(StorageMetadataPtr storage_metadata_snapshot, const ActionsDAG * filter, const Names & column_names, ContextPtr context) const override;

    ColumnMapperPtr getColumnMapperForObject(ObjectInfoPtr object_info) const override;

    ColumnMapperPtr getColumnMapperForCurrentSchema(StorageMetadataPtr storage_metadata_snapshot, ContextPtr context) const override;
    ColumnMapperPtr getCurrentSchemaColumnMapperForFilters(StorageMetadataPtr storage_metadata_snapshot, ContextPtr context) const override;

    /// The table is written only through a session: `write` is not implemented.
    StorageWriteSessionPtr beginWrite(
        SharedHeader sample_block,
        StorageMetadataPtr metadata_snapshot,
        const StorageID & table_id,
        ObjectStoragePtr object_storage,
        StorageObjectStorageConfigurationPtr configuration,
        const std::optional<FormatSettings> & format_settings,
        ContextPtr context,
        std::shared_ptr<DataLake::ICatalog> catalog) override;

    CompressionMethod getCompressionMethod() const { return persistent_components.metadata_compression_method; }

    std::string getTableLocation() const override { return persistent_components.table_location; }

    bool optimize(
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr context,
        const std::optional<FormatSettings> & format_settings,
        std::shared_ptr<DataLake::ICatalog> catalog) override;
    bool optimizeManifestFiles(
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr context,
        std::shared_ptr<DataLake::ICatalog> catalog,
        const StorageID & storage_id);
    bool supportsDelete() const override { return true; }
    void mutate(
        const MutationCommands & commands,
        StoragePtr storage_ptr,
        ContextPtr context,
        const StorageID & storage_id,
        StorageMetadataPtr metadata_snapshot,
        std::shared_ptr<DataLake::ICatalog> catalog,
        const std::optional<FormatSettings> & format_settings) override;

    void checkMutationIsPossible(const MutationCommands & commands) override;

    static bool supportsTruncate() { return true; }
    void truncate(ContextPtr context, std::shared_ptr<DataLake::ICatalog> catalog, const StorageID & storage_id) override;

    void modifyFormatSettings(FormatSettings & format_settings, const Context & local_context) const override;
    void addDeleteTransformers(ObjectInfoPtr object_info, QueryPipelineBuilder & builder, const std::optional<FormatSettings> & format_settings, FormatParserSharedResourcesPtr parser_shared_resources, ContextPtr local_context) const override;
    void checkAlterIsPossible(const AlterCommands & commands) override;
    void checkAlterPartitionIsPossible(const PartitionCommands & commands) const override;
    void alter(
        const AlterCommands & params,
        ContextPtr context,
        const StorageID & storage_id,
        std::shared_ptr<DataLake::ICatalog> catalog) override;
    Pipe alterPartition(
        const PartitionCommands & commands,
        ContextPtr context,
        std::shared_ptr<DataLake::ICatalog> catalog,
        StorageID storage_id) override;

    Pipe executeCommand(
        const String & command_name,
        const ASTPtr & args,
        ObjectStoragePtr object_storage,
        StorageObjectStorageConfigurationPtr configuration,
        std::shared_ptr<DataLake::ICatalog> catalog,
        ContextPtr context,
        const StorageID & storage_id) override;

    ObjectIterator iterate(
        const ActionsDAG * filter_dag,
        FileProgressCallback callback,
        size_t list_batch_size,
        StorageMetadataPtr storage_metadata,
        ContextPtr local_context) const override;

    static bool deletesDataOnDrop(ContextPtr query_context);
    void checkCanBeDropped(ContextPtr query_context, bool catalog_purges_files) const override;
    void drop(ContextPtr context) override;

    DataLakeMetadataPtr cloneWithNewSettings(StorageObjectStorageConfigurationPtr configuration, ContextPtr context) const override;

    static DataLakeMetadataPtr createWithDeserialization(
        const ObjectStoragePtr & object_storage,
        const StorageObjectStorageConfigurationWeakPtr & configuration,
        const ContextPtr & local_context,
        ReadBuffer & in);

    std::pair<Iceberg::IcebergDataSnapshotPtr, Iceberg::TableStateSnapshot> getRelevantState(
        const ContextPtr & context,
        bool force_fetch_latest_metadata = false,
        bool ignore_metadata_pointer_overrides = false) const;

    std::pair<Iceberg::IcebergDataSnapshotPtr, Iceberg::TableStateSnapshot> getRelevantState(
        const ContextPtr & context, const Iceberg::MetadataFileWithInfo & metadata_file) const;

    const DB::Iceberg::PersistentTableComponents & getPersistentComponents() const
    {
        return persistent_components;
    }

private:
    static std::pair<Iceberg::PersistentTableComponents, Iceberg::MetadataFileWithInfo> initializePersistentTableComponents(
        ObjectStoragePtr object_storage,
        StorageObjectStorageConfigurationPtr configuration,
        IcebergMetadataFilesCachePtr cache_ptr,
        ContextPtr context_,
        LoggerPtr log);

    Iceberg::IcebergDataSnapshotPtr
    getIcebergDataSnapshot(const IcebergMetadataFilesCacheCellPtr & metadata_cell, Int64 snapshot_id, ContextPtr local_context) const;

    Iceberg::IcebergDataSnapshotPtr createIcebergDataSnapshotFromSnapshotJSON(Poco::JSON::Object::Ptr metadata_object, Poco::JSON::Object::Ptr snapshot_object, Int64 snapshot_id, ContextPtr local_context) const;
    std::pair<Iceberg::IcebergDataSnapshotPtr, Int32>
    getStateImpl(const ContextPtr & local_context, const IcebergMetadataFilesCacheCellPtr & metadata_cell) const;
    std::pair<Iceberg::IcebergDataSnapshotPtr, Iceberg::TableStateSnapshot>
    getState(const ContextPtr & local_context, const String & metadata_path, Int32 metadata_version) const;
    Iceberg::IcebergDataSnapshotPtr
    getRelevantDataSnapshotFromTableStateSnapshot(Iceberg::TableStateSnapshot table_state_snapshot, ContextPtr local_context) const;
    StorageObjectStorageConfigurationPtr getConfiguration() const;
    DataLakeStorageSettings getMetadataLookupSettings() const;

    /// A negative schema id is the one of a manifest schema without `schema-id`, which only a server that has read the manifest knows,
    /// and a cluster function worker does not read the manifests.
    void registerManifestSchemaIfUnknown(const ContextPtr & local_context, Int32 schema_id) const;

    /// Refuse `operation` while the table root is deeper than the queried path, because anything
    /// scoped to the queried path reaches beyond this table there.
    void checkTableRootIsQueriedPath(std::string_view operation) const;

    /// Files outside the table directory that `iceberg_delete_data_on_drop` deletes.
    /// A catalog purge also deletes the files of `DELETED` manifest entries, see `include_deleted_entries`.
    /// `check_before_read`, if set, is called with each manifest list and manifest before it is opened.
    std::vector<Iceberg::ExternalFile> collectExternalFilesToDeleteOnDrop(
        ContextPtr context, bool include_deleted_entries, const Iceberg::VisitPathFn & check_before_read) const;
    /// Same, but returns nothing when the files cannot be enumerated for a reason that retrying does not fix.
    /// An exception thrown by `check_before_read` is always rethrown.
    std::vector<Iceberg::ExternalFile>
    tryCollectExternalFilesToDeleteOnDrop(ContextPtr context, const Iceberg::VisitPathFn & check_before_read) const;

    LoggerPtr log;
    const ObjectStoragePtr object_storage;
    mutable std::shared_ptr<ExternalStorageCache> external_storages;
    /// Set by `checkCanBeDropped`: the external files the dropping user is allowed to delete.
    mutable std::mutex external_files_drop_authorized_mutex;
    mutable std::unordered_set<String> external_files_drop_authorized TSA_GUARDED_BY(external_files_drop_authorized_mutex);
    /// The dropping session's `s3_allow_server_credentials_in_user_queries`, applied to the clients that delete those files.
    mutable bool external_files_drop_allow_server_credentials TSA_GUARDED_BY(external_files_drop_authorized_mutex) = false;
    /// The dropping session's `object_storage_propagate_credentials_to_other_storages`, applied the same way.
    mutable bool external_files_drop_propagate_credentials TSA_GUARDED_BY(external_files_drop_authorized_mutex) = false;
    const DB::Iceberg::PersistentTableComponents persistent_components;
    const DataLakeStorageSettingsPtr data_lake_settings;
    MultiVersion<String> explicit_metadata_file_path;
    const String write_format;
    BackgroundSchedulePoolTaskHolder background_metadata_prefetch_task;
    ObjectIterator prepared_iterator;

    mutable std::mutex cached_latest_metadata_mutex;
    mutable std::optional<Iceberg::MetadataFileWithInfo> cached_latest_metadata TSA_GUARDED_BY(cached_latest_metadata_mutex);

    /// The name mapping of the `metadata.json` at the paired path.
    mutable std::mutex last_name_mapping_mutex;
    mutable std::optional<std::pair<String, IcebergNameMappingPtr>> last_name_mapping TSA_GUARDED_BY(last_name_mapping_mutex);

    IcebergNameMappingPtr getNameMappingOfMetadataFile(const String & metadata_file_path, ContextPtr local_context) const;

    Iceberg::MetadataFileWithInfo fetchLatestMetadata(
        const ContextPtr & context, bool force_fetch_latest_metadata, bool ignore_metadata_pointer_overrides) const;

    KeyDescription getSortingKey(ContextPtr local_context, const Iceberg::TableStateSnapshot & actual_table_state_snapshot) const;

    void backgroundMetadataPrefetcherThread();

    void alterPartitionDropImpl(
        const PartitionCommand & command, ContextPtr context, std::shared_ptr<DataLake::ICatalog> catalog, StorageID storage_id);
};
}

#endif
