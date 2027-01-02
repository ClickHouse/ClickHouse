#pragma once

#include <Common/SharedLockGuard.h>
#include "config.h"

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/KeyDescription.h>
#include <Core/Range.h>
#include <DataTypes/IDataType.h>

#include <atomic>
#include <functional>
#include <mutex>
#include <unordered_map>

namespace DB::Iceberg
{

class ManifestFilesPruner;
class SharedManifestFilesPruners;

/**
 * Manifest file has the following format: '/iceberg_data/db/table_name/metadata/c87bfec7-d36c-4075-ad04-600b6b0f2020-m0.avro'
 *
 * `manifest file` is different in format version V1 and V2 and has the following contents:
 *                        v1     v2
 * status                 req    req
 * snapshot_id            req    opt
 * sequence_number               opt
 * file_sequence_number          opt
 * data_file              req    req
 * Example format version V1:
 * ┌─status─┬─────────snapshot_id─┬─data_file───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
 * │      1 │ 2819310504515118887 │ ('/iceberg_data/db/table_name/data/00000-1-3edca534-15a0-4f74-8a28-4733e0bf1270-00001.parquet','PARQUET',(),100,1070,67108864,[(1,233),(2,210)],[(1,100),(2,100)],[(1,0),(2,0)],[],[(1,'\0'),(2,'0')],[(1,'c'),(2,'99')],NULL,[4],0) │
 * └────────┴─────────────────────┴─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 * Example format version V2:
 * ┌─status─┬─────────snapshot_id─┬─sequence_number─┬─file_sequence_number─┬─data_file───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
 * │      1 │ 5887006101709926452 │            ᴺᵁᴸᴸ │                 ᴺᵁᴸᴸ │ (0,'/iceberg_data/db/table_name/data/00000-1-c8045c90-8799-4eac-b957-79a0484e223c-00001.parquet','PARQUET',(),100,1070,[(1,233),(2,210)],[(1,100),(2,100)],[(1,0),(2,0)],[],[(1,'\0'),(2,'0')],[(1,'c'),(2,'99')],NULL,[4],[],0) │
 * └────────┴─────────────────────┴─────────────────┴──────────────────────┴─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 * In case of partitioned data we'll have extra directory partition=value:
 * ─status─┬─────────snapshot_id─┬─data_file──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
 * │      1 │ 2252246380142525104 │ ('/iceberg_data/db/table_name/data/a=0/00000-1-c9535a00-2f4f-405c-bcfa-6d4f9f477235-00001.parquet','PARQUET',(0),1,631,67108864,[(1,46),(2,48)],[(1,1),(2,1)],[(1,0),(2,0)],[],[(1,'\0\0\0\0\0\0\0\0'),(2,'1')],[(1,'\0\0\0\0\0\0\0\0'),(2,'1')],NULL,[4],0) │
 * │      1 │ 2252246380142525104 │ ('/iceberg_data/db/table_name/data/a=1/00000-1-c9535a00-2f4f-405c-bcfa-6d4f9f477235-00002.parquet','PARQUET',(1),1,631,67108864,[(1,46),(2,48)],[(1,1),(2,1)],[(1,0),(2,0)],[],[(1,'\0\0\0\0\0\0\0'),(2,'2')],[(1,'\0\0\0\0\0\0\0'),(2,'2')],NULL,[4],0) │
 * │      1 │ 2252246380142525104 │ ('/iceberg_data/db/table_name/data/a=2/00000-1-c9535a00-2f4f-405c-bcfa-6d4f9f477235-00003.parquet','PARQUET',(2),1,631,67108864,[(1,46),(2,48)],[(1,1),(2,1)],[(1,0),(2,0)],[],[(1,'\0\0\0\0\0\0\0'),(2,'3')],[(1,'\0\0\0\0\0\0\0'),(2,'3')],NULL,[4],0) │
 * └────────┴─────────────────────┴────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
 */

class ManifestFileIterator : public boost::noncopyable
{
public:
    struct ManifestFileEntriesHandle
    {
        using FilesPtr = std::shared_ptr<const std::vector<ProcessedManifestFileEntryPtr>>;

        [[nodiscard]] const std::vector<ProcessedManifestFileEntryPtr> & getFilesWithoutDeleted(FileContentType content_type) const;

        [[nodiscard]] bool areAllDataFilesSortedBySortOrderID(Int32 sort_order_id) const;

        /// Whether LIMIT lazy materialization can re-read every data file of this manifest
        /// by physical row numbers: all data files are Parquet, none of them needs schema
        /// evolution, and there are no equality deletes (both schema evolution and equality
        /// deletes force reading all physical columns, see IcebergMetadata::getInitialSchemaByPath).
        [[nodiscard]] bool areAllDataFilesEligibleForLazyMaterialization(Int32 table_schema_id) const;

        /// Sum of the file-level `record_count` over the live files of the given content type.
        /// Returns std::nullopt if any file carries a malformed (negative) record count.
        [[nodiscard]] std::optional<UInt64> getRowsCountInAllFilesExcludingDeleted(FileContentType content) const;

        [[nodiscard]] std::optional<Int64> getBytesCountInAllDataFilesExcludingDeleted() const;

        /// nullptr if the partition spec has no usable field. Kept in the handle so files can be pruned after the iterator is gone.
        [[nodiscard]] const DB::KeyDescription * getPartitionKeyDescription() const { return partition_key.get(); }

        [[nodiscard]] const std::shared_ptr<const DB::KeyDescription> & getSharedPartitionKeyDescription() const { return partition_key; }
        [[nodiscard]] const String & getPartitionSpecificationHeader() const { return partition_specification_header; }
        [[nodiscard]] Int32 getManifestSchemaId() const { return manifest_schema_id; }
        [[nodiscard]] const String & getSchemaHeader() const { return schema_header; }

    private:
        friend class ManifestFileIterator;

        ManifestFileEntriesHandle(
            FilesPtr data_files_,
            FilesPtr position_delete_files_,
            FilesPtr equality_delete_files_,
            String partition_specification_header_,
            Int32 manifest_schema_id_,
            String schema_header_,
            std::shared_ptr<const DB::KeyDescription> partition_key_)
            : data_files(std::move(data_files_))
            , position_delete_files(std::move(position_delete_files_))
            , equality_delete_files(std::move(equality_delete_files_))
            , partition_specification_header(std::move(partition_specification_header_))
            , manifest_schema_id(manifest_schema_id_)
            , schema_header(std::move(schema_header_))
            , partition_key(std::move(partition_key_))
        {
        }

        FilesPtr data_files;
        FilesPtr position_delete_files;
        FilesPtr equality_delete_files;
        String partition_specification_header;
        Int32 manifest_schema_id;
        String schema_header;
        std::shared_ptr<const DB::KeyDescription> partition_key;
    };

    /// `table_format_version_` is the `format-version` of the metadata.json that the manifest is read for: a manifest whose
    /// own format version is newer is refused.
    /// `legacy_schema_scope_` is the one of the same metadata.json, see `IcebergSchemaProcessor::LegacySchemaScope`.
    /// Without it, a manifest that names no schema is not read with the legacy `schema`.
    /// `table_partition_specs_` are the partition specs of the same metadata.json.
    /// Without them, a format version 1 manifest that has a `partition-spec` but no `partition-spec-id` is refused.
    /// `name_mapping_` is `schema.name-mapping.default` of the same metadata.json, nullptr when absent: with `filter_dag_`,
    /// data files are not skipped by the statistics and the partition values of the fields that the mapping does not bind.
    static std::shared_ptr<ManifestFileIterator> create(
        std::shared_ptr<AvroForIcebergDeserializer> manifest_file_deserializer,
        const IcebergPathFromMetadata & path_to_manifest_file,
        const IcebergPathResolver & path_resolver,
        IcebergSchemaProcessor & schema_processor,
        Int64 inherited_sequence_number,
        Int64 inherited_snapshot_id,
        std::optional<UInt64> inherited_first_row_id,
        Int32 partition_spec_id,
        DB::ContextPtr context,
        std::shared_ptr<const ActionsDAG> filter_dag_,
        Int32 table_snapshot_schema_id_,
        Int32 table_format_version_,
        IcebergSchemaProcessor::LegacySchemaScopePtr legacy_schema_scope_ = nullptr,
        Poco::JSON::Array::Ptr table_partition_specs_ = nullptr,
        IcebergNameMappingPtr name_mapping_ = nullptr,
        std::shared_ptr<SharedManifestFilesPruners> shared_pruners_ = nullptr);

    ManifestFileEntriesHandle getFilesWithoutDeletedHandle() const;

    /// Fields with rows count in manifest files are optional
    /// they can be absent.
    std::optional<Int64> getRowsCountInAllFilesExcludingDeleted(FileContentType content) const;
    std::optional<Int64> getBytesCountInAllDataFilesExcludingDeleted() const;

    bool areAllDataFilesSortedBySortOrderID(Int32 sort_order_id) const;

    /// Returns true if all manifest file entries have been processed
    bool isInitialized() const;
    /// Process the next manifest file entry and return it. Skips pruned entries.
    /// Returns nullptr only when all entries have been processed (iterator is fully initialized).
    ProcessedManifestFileEntryPtr next();

    [[nodiscard]] bool hasUnpartitionedSpec() const { return has_unpartitioned_spec; }

    ~ManifestFileIterator();

    ManifestFileIterator(ManifestFileIterator &&) = delete;
    ManifestFileIterator & operator=(ManifestFileIterator &&) = delete;

private:
    ManifestFileIterator(
        std::shared_ptr<AvroForIcebergDeserializer> manifest_file_deserializer,
        const IcebergPathFromMetadata & path_to_manifest_file,
        Int32 format_version,
        const IcebergPathResolver & path_resolver,
        IcebergSchemaProcessor & schema_processor,
        Int64 inherited_sequence_number,
        Int64 inherited_snapshot_id,
        std::optional<UInt64> inherited_first_row_id,
        DB::ContextPtr context,
        Int32 manifest_schema_id,
        Int32 partition_spec_id,
        bool manifest_schema_covers_all_entries,
        IcebergSchemaProcessor::LegacySchemaScopePtr legacy_schema_scope,
        String partition_specification_header,
        String schema_header,
        std::shared_ptr<const PartitionSpecification> common_partition_specification,
        std::optional<DB::KeyDescription> partition_key_description,
        size_t partition_spec_fields_count,
        bool has_unpartitioned_spec,
        std::vector<std::optional<size_t>> partition_value_positions,
        size_t partition_record_fields_count,
        size_t total_rows,
        std::shared_ptr<const ActionsDAG> filter_dag,
        Int32 table_snapshot_schema_id,
        IcebergNameMappingPtr name_mapping,
        std::shared_ptr<SharedManifestFilesPruners> shared_pruners);

    ProcessedManifestFileEntryPtr processRow(size_t row_index);

    /// Constant properties of this manifest file
    const std::shared_ptr<AvroForIcebergDeserializer> manifest_file_deserializer;
    const IcebergPathFromMetadata path_to_manifest_file;
    const Int32 format_version;
    const IcebergPathResolver path_resolver;
    // always zero in case of format version 1
    const Int64 inherited_sequence_number;
    const Int64 inherited_snapshot_id;
    std::vector<std::optional<UInt64>> entry_first_row_ids;
    const DB::ContextPtr context;
    const Int32 manifest_schema_id;
    const Int32 partition_spec_id;
    /// Whether `manifest_schema_id` is the schema of every entry, not only of those added by `inherited_snapshot_id`.
    const bool manifest_schema_covers_all_entries;
    /// Set if `manifest_schema_id` is the legacy `schema` of a table without `schemas`: the snapshots whose entries have it too.
    const IcebergSchemaProcessor::LegacySchemaScopePtr legacy_schema_scope;
    const String partition_specification_header;
    const String schema_header;
    const std::shared_ptr<const PartitionSpecification> common_partition_specification;
    const std::shared_ptr<const DB::KeyDescription> partition_key_description;
    const size_t partition_spec_fields_count;
    const bool has_unpartitioned_spec;
    /// Position in the partition record of the value of each spec field, nullopt for NULL. Empty if no reordering is needed.
    const std::vector<std::optional<size_t>> partition_value_positions;
    const size_t partition_record_fields_count;
    const Int32 table_snapshot_schema_id;

    /// Iteration state
    const size_t total_rows;
    std::atomic<size_t> current_row_index{0};
    std::atomic<bool> fully_initialized{false};
    std::atomic<size_t> active_fetchers{0};
    std::atomic<bool> logged_missing_snapshot_metadata{false};

    /// Cached results accumulated during iteration
    mutable SharedMutex files_mutex;
    std::shared_ptr<std::vector<ProcessedManifestFileEntryPtr>> data_files_without_deleted TSA_GUARDED_BY(files_mutex);
    std::shared_ptr<std::vector<ProcessedManifestFileEntryPtr>> position_deletes_files_without_deleted TSA_GUARDED_BY(files_mutex);
    std::shared_ptr<std::vector<ProcessedManifestFileEntryPtr>> equality_deletes_files_without_deleted TSA_GUARDED_BY(files_mutex);

    /// Filtering (partition and min-max index pruning)
    const std::shared_ptr<const ActionsDAG> filter_dag;
    IcebergSchemaProcessor * const schema_processor_ptr;
    const IcebergNameMappingPtr name_mapping;
    const std::shared_ptr<SharedManifestFilesPruners> shared_pruners;

    /// Cache of pruner pointers by schema_id to avoid recreation on each row.
    /// Pruners are owned by shared_pruners, or by owned_pruners when no shared cache is supplied.
    mutable std::mutex pruners_mutex;
    std::unordered_map<Int32, const ManifestFilesPruner *> pruners_by_schema_id;
    std::vector<std::unique_ptr<ManifestFilesPruner>> owned_pruners;
    const ManifestFilesPruner * getOrCreatePruner(Int32 schema_id);
};

using ManifestIteratorPtr = std::shared_ptr<ManifestFileIterator>;

/// Value ranges of a data file, decoded from its manifest bounds, for the columns of `column_types`
/// (field id -> type in the file's schema), plus the row lineage columns. Empty for a delete file.
std::unordered_map<Int32, DB::Range> getDataFileHyperrectangles(
    const ProcessedManifestFileEntry & entry,
    const std::unordered_map<Int32, DB::DataTypePtr> & column_types,
    const IcebergPathFromMetadata & path_to_manifest_file);

/// Lower and upper bound of the column with field id `column_id` in a data file, exactly as its manifest declares them,
/// decoded as `column_type`, the column's type in the schema with which the file was written. nullopt for a delete file
/// or when the bounds are missing or do not decode.
std::optional<std::pair<DB::Field, DB::Field>> getDataFileColumnBounds(
    const ProcessedManifestFileEntry & entry,
    Int32 column_id,
    const DB::DataTypePtr & column_type,
    const IcebergPathFromMetadata & path_to_manifest_file);
}

#endif
