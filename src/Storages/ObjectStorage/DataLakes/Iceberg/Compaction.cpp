#include <algorithm>
#include <filesystem>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <unordered_set>
#include <base/pathToString.h>
#include <Columns/IColumn.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Formats/FormatFactory.h>
#include <Databases/DataLake/Common.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/CompressionMethod.h>
#include <Interpreters/FileCache/FileSegment.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/IRowOutputFormat.h>
#include <Processors/Formats/Impl/ORC/Writer.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Compaction.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/DataManifestsRewriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStatisticsNdv.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergWrites.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PositionDeleteTransform.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Snapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotSummary.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ExternalPathResolver.h>
#include <fmt/format.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <Poco/String.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorDump.h>
#include <Common/Logger.h>

#if USE_AVRO && !CLICKHOUSE_CLOUD

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int FILE_ALREADY_EXISTS;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_UNLINK;
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
    extern const int NOT_IMPLEMENTED;
    extern const int ICEBERG_COMMIT_STATE_UNKNOWN;
}

namespace DB::Setting
{
    extern const SettingsUInt64 iceberg_manifest_min_count_to_compact;
    extern const SettingsBool iceberg_insert_single_manifest_for_all_partitions;
    extern const SettingsNonZeroUInt64 iceberg_metadata_previous_versions_max;
}

namespace DB::DataLakeStorageSetting
{
    extern const DataLakeStorageSettingsBool iceberg_use_version_hint;
}

namespace DB::Iceberg
{

static constexpr size_t MAX_COMPACTION_RETRIES = 100;

using namespace DB;

struct DataFilePlan
{
    IcebergDataObjectInfoPtr data_object_info;
    std::shared_ptr<const Iceberg::PartitionSpecification> partition_specification;

    Iceberg::IcebergPathFromMetadata patched_path;
    DataFileStatistics statistics;
    UInt64 new_records_count = 0;
    UInt64 new_bytes_count = 0;
    Iceberg::PositionDeleteMatchKey match_key; /// positionDeleteMatchKey of the data file path, set once the file is resolved
};

struct ManifestFilePlan
{
    struct Entry
    {
        std::shared_ptr<DataFilePlan> data_file;
        Int64 added_snapshot_id = 0;
        size_t partition_index = 0;
    };

    Iceberg::IcebergPathFromMetadata path;
    std::vector<Entry> entries;
};

/// Compaction plan: all data files, the delete files applied to them, and prior metadata.
struct Plan
{
    bool need_optimize = false;
    bool has_equality_deletes = false;
    using PartitionPlan = std::vector<std::shared_ptr<DataFilePlan>>;
    std::vector<PartitionPlan> partitions;
    std::vector<ManifestFilePlan> data_manifests;
    IcebergHistory history;
    std::unordered_map<Iceberg::IcebergPathFromMetadata, Int64> manifest_file_to_first_snapshot;
    /// Original manifest-list entry lineage per manifest path: `added_snapshot_id` of the
    /// snapshot that actually added the manifest. This is taken from the source manifest-list
    /// entries rather than derived from retained history order, because the adding snapshot
    /// may already be expired from table metadata while later snapshots still carry the
    /// manifest forward. Sequence numbers are not preserved here: the rewrite renumbers the
    /// history, so they are remapped onto the new numbering when the manifests are rewritten.
    struct ManifestFileLineage
    {
        Int64 added_snapshot_id = 0;
    };
    std::unordered_map<Iceberg::IcebergPathFromMetadata, ManifestFileLineage> manifest_file_lineage;
    std::unordered_map<Iceberg::IcebergPathFromMetadata, std::vector<Iceberg::IcebergPathFromMetadata>> manifest_list_to_manifest_files;
    std::unordered_map<Int64, std::vector<std::shared_ptr<DataFilePlan>>> snapshot_id_to_data_files;
    /// Keyed per data file (file_path_key). One manifest can hold several DATA entries (MultipleFileWriter
    /// splits a partition into several files), so keying per manifest would collapse them into one plan.
    std::unordered_map<Iceberg::IcebergPathFromMetadata, std::shared_ptr<DataFilePlan>> path_to_data_file;
    std::vector<Iceberg::IcebergPathFromMetadata> external_files;
    /// Per DATA entry validation info: the read schema id. Used to reject files written under a different
    /// schema id than the current one before rewriting.
    struct DataFileValidationInfo
    {
        String path;
        Int32 read_schema_id;
    };
    std::vector<DataFileValidationInfo> data_file_validation_infos;
    FileNamesGenerator generator;
    Poco::JSON::Object::Ptr initial_metadata_object;
    String initial_metadata_path;
    Poco::JSON::Array::Ptr current_schema_fields;
    /// The storage paths of the files that the metadata being replaced references. The rewrite removes only them, because
    /// the other files in the directories of the table may belong to a concurrent write that has not committed yet.
    std::unordered_set<String> replaced_files;

    class ParititonEncoder
    {
    public:
        size_t encodePartition(const Row & row)
        {
            if (auto it = partition_value_to_index.find(row); it != partition_value_to_index.end())
                return it->second;

            partition_value_to_index[row] = partition_values.size();
            partition_values.push_back(row);
            return partition_value_to_index[row];
        }

        [[nodiscard]] const Row & getPartitionValue(size_t partition_index) const { return partition_values.at(partition_index); }

    private:
        struct PartitionValueHasher
        {
            std::hash<String> hasher;
            size_t operator()(const Row & row) const
            {
                size_t result = 0;
                for (const auto & value : row)
                    result ^= hasher(value.dump());
                return result;
            }
        };

        std::unordered_map<Row, size_t, PartitionValueHasher> partition_value_to_index;
        std::vector<Row> partition_values;
    } partition_encoder;
};

/// Cheap pre-check for `compactIcebergManifests`: read just the current manifest list and report whether its entry count exceeds `threshold`.
static bool isCurrentManifestListAboveThreshold(
    Poco::JSON::Object::Ptr metadata_object,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ExternalStorageCache & external_storages,
    ContextPtr context,
    size_t threshold)
{
    LoggerPtr log = getLogger("IcebergCompaction::isCurrentManifestListAboveThreshold");

    if (!metadata_object->has(Iceberg::f_current_snapshot_id) || metadata_object->isNull(Iceberg::f_current_snapshot_id))
        return false;
    Int64 current_snapshot_id = metadata_object->getValue<Int64>(Iceberg::f_current_snapshot_id);
    if (current_snapshot_id < 0)
        return false;

    String current_manifest_list_path;
    auto snapshots = metadata_object->get(Iceberg::f_snapshots).extract<Poco::JSON::Array::Ptr>();
    for (size_t i = 0; i < snapshots->size(); ++i)
    {
        const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
        if (snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == current_snapshot_id)
        {
            current_manifest_list_path = getManifestListPathForWrite(snapshot);
            break;
        }
    }
    if (current_manifest_list_path.empty())
        return false;

    auto filename = IcebergPathFromMetadata::deserialize(current_manifest_list_path);
    auto [storage_to_use, key_in_storage] = resolveObjectStorageForPath(
        persistent_table_components.table_location, current_manifest_list_path, object_storage,
        external_storages, context, persistent_table_components.path_resolver);
    RelativePathWithMetadata object_info(key_in_storage);
    auto manifest_list_buf = createReadBuffer(object_info, storage_to_use, context, log);
    AvroForIcebergDeserializer manifest_list_deserializer(
        std::move(manifest_list_buf), filename, getFormatSettings(context));
    return manifest_list_deserializer.rows() > threshold;
}

static Plan getPlan(
    IcebergHistory snapshots_info,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ExternalStorageCache & external_storages,
    const String & write_format,
    ContextPtr context)
{
    LoggerPtr log = getLogger("IcebergCompaction::getPlan");

    Plan plan;

    const auto [metadata_version, metadata_file_path, compression_method, _] = getLatestOrExplicitMetadataFileAndVersion(
        object_storage,
        persistent_table_components.table_path,
        data_lake_settings,
        persistent_table_components.metadata_cache,
        context,
        log.get(),
        persistent_table_components.table_uuid,
        persistent_table_components.metadata_compression_method,
        /* force_fetch_latest_metadata */ true,
        /* ignore_metadata_pointer_overrides */ true);

    /// The rewritten metadata is written under the codec of the file it is rewritten from: an external
    /// writer may have published the current version under another codec. The resolver reads the codec
    /// out of the file name and reports `None` for a name that carries none, so
    /// `iceberg_metadata_compression_method` stays the codec of a suffix-less file.
    const auto written_metadata_compression_method
        = compression_method != CompressionMethod::None ? compression_method : persistent_table_components.metadata_compression_method;
    plan.generator = FileNamesGenerator(
        persistent_table_components.path_resolver.getTableLocation(), false, written_metadata_compression_method, write_format);
    plan.generator.setVersion(metadata_version + 1);

    Poco::JSON::Object::Ptr initial_metadata_object
        = deepCopy(getMetadataJSONObject(metadata_file_path, object_storage, persistent_table_components.metadata_cache, context, log, persistent_table_components.table_uuid));

    /// Exactly version 2: v1 lacks the sequence-number machinery the rewrite relies on, and
    /// a v3 table must not be accepted either -- writeMetadataFiles rebuilds the metadata
    /// from createEmptyMetadataFile, which produces format_version 2, so a v3 table would be
    /// silently downgraded and lose v3-only state such as row lineage (first_row_id /
    /// next_row_id).
    if (initial_metadata_object->getValue<Int32>(Iceberg::f_format_version) != 2)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Compaction is supported only for format_version 2.");
    persistent_table_components.schema_processor->registerMetadata(initial_metadata_object);

    auto current_schema_id = initial_metadata_object->getValue<Int64>(Iceberg::f_current_schema_id);
    auto schemas = initial_metadata_object->getArray(Iceberg::f_schemas);
    Poco::JSON::Array::Ptr current_schema;
    for (size_t i = 0; i < schemas->size(); ++i)
    {
        if (schemas->getObject(static_cast<UInt32>(i))->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
        {
            current_schema = schemas->getObject(static_cast<UInt32>(i))->getArray(Iceberg::f_fields);
            break;
        }
    }
    /// DataFileStatistics (built below for each DataFilePlan) dereferences the schema, and the sink's
    /// validate helper runs only after getPlan; reject a malformed table here.
    if (!current_schema)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg table metadata has no schema matching current-schema-id {}",
            current_schema_id);
    plan.initial_metadata_object = initial_metadata_object;
    plan.initial_metadata_path = metadata_file_path;
    plan.current_schema_fields = current_schema;

    std::unordered_set<Iceberg::IcebergPathFromMetadata> referenced_file_paths;

    /// The history was collected from an earlier read of the metadata, while the rewrite is based on
    /// `initial_metadata_object`. If another writer committed or rolled the table back in between, the
    /// snapshot list, the parent links, or the `is_current_ancestor` flags of the history may not describe
    /// this revision, and the rewrite could rebuild the table from snapshots that are no longer current.
    /// Require the history to describe exactly this revision.
    {
        auto snapshots = initial_metadata_object->has(Iceberg::f_snapshots)
            ? initial_metadata_object->getArray(Iceberg::f_snapshots)
            : Poco::JSON::Array::Ptr(new Poco::JSON::Array);

        std::unordered_map<Int64, Int64> parents;
        for (UInt32 i = 0; i < snapshots->size(); ++i)
        {
            const auto snapshot = snapshots->getObject(i);
            Int64 parent_id = 0;
            if (snapshot->has(Iceberg::f_parent_snapshot_id) && !snapshot->isNull(Iceberg::f_parent_snapshot_id))
                parent_id = snapshot->getValue<Int64>(Iceberg::f_parent_snapshot_id);
            parents[snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id)] = parent_id;
        }

        std::unordered_set<Int64> current_ancestors;
        if (initial_metadata_object->has(Iceberg::f_current_snapshot_id) && !initial_metadata_object->isNull(Iceberg::f_current_snapshot_id))
        {
            Int64 id = initial_metadata_object->getValue<Int64>(Iceberg::f_current_snapshot_id);
            while (id != 0 && current_ancestors.insert(id).second)
            {
                auto it = parents.find(id);
                if (it == parents.end())
                    break;
                id = it->second;
            }
        }

        bool same_revision = snapshots_info.size() == snapshots->size();
        for (size_t i = 0; same_revision && i < snapshots_info.size(); ++i)
        {
            const auto & record = snapshots_info[i];
            const auto snapshot_id = snapshots->getObject(static_cast<UInt32>(i))->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
            same_revision = record.snapshot_id == snapshot_id
                && record.parent_id == parents[snapshot_id]
                && record.is_current_ancestor == current_ancestors.contains(snapshot_id);
        }
        if (!same_revision)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The snapshots of the Iceberg table were changed concurrently while preparing the compaction. "
                "The table is left unchanged, retry the query.");
    }
    if (const auto statistics = initial_metadata_object->getArray(Iceberg::f_statistics))
        for (UInt32 i = 0; i < statistics->size(); ++i)
            referenced_file_paths.insert(
                Iceberg::IcebergPathFromMetadata::deserialize(statistics->getObject(i)->getValue<String>(Iceberg::f_statistics_path)));

    /// A snapshot's manifest list also lists the manifests of the earlier snapshots.
    std::vector<ProcessedManifestFileEntryPtr> all_positional_delete_files;
    std::unordered_set<String> seen_position_delete_files;
    std::optional<Iceberg::IcebergPathFromMetadata> live_equality_delete_file;
    std::unordered_map<Iceberg::IcebergPathFromMetadata, size_t> data_manifest_indexes;
    std::unordered_map<Int64, std::unordered_set<Iceberg::IcebergPathFromMetadata>> snapshot_id_to_live_files;
    /// A manifest is listed by every later snapshot of an append-only history; read and authorize it once.
    std::unordered_map<Iceberg::IcebergPathFromMetadata, Iceberg::ManifestFileIterator::ManifestFileEntriesHandle> manifest_file_handles;
    for (const auto & snapshot : snapshots_info)
    {
        if (snapshot.manifest_list_path.empty())
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Writing to an Iceberg table is not supported when its snapshot {} lists its manifests in '{}' instead of a manifest list",
                snapshot.snapshot_id, Iceberg::f_manifests);
        referenced_file_paths.insert(snapshot.manifest_list_path);
        auto manifest_list = getManifestList(object_storage, persistent_table_components, context, snapshot.manifest_list_path, log, external_storages);
        for (const auto & manifest_file : manifest_list)
        {
            plan.manifest_list_to_manifest_files[snapshot.manifest_list_path].push_back(manifest_file.manifest_file_path);
            if (!plan.manifest_file_to_first_snapshot.contains(manifest_file.manifest_file_path))
                plan.manifest_file_to_first_snapshot[manifest_file.manifest_file_path] = snapshot.snapshot_id;
            referenced_file_paths.insert(manifest_file.manifest_file_path);
            if (!plan.manifest_file_lineage.contains(manifest_file.manifest_file_path))
                plan.manifest_file_lineage[manifest_file.manifest_file_path] = {manifest_file.added_snapshot_id};
            auto handle_it = manifest_file_handles.find(manifest_file.manifest_file_path);
            if (handle_it == manifest_file_handles.end())
                handle_it = manifest_file_handles
                                .emplace(
                                    manifest_file.manifest_file_path,
                                    getManifestFileEntriesHandle(
                                        object_storage, persistent_table_components, context, log, manifest_file,
                                        static_cast<Int32>(current_schema_id),
                                        initial_metadata_object->getValue<Int32>(Iceberg::f_format_version), external_storages,
                                        Iceberg::tryGetPartitionSpecs(initial_metadata_object)))
                                .first;
            const auto & files_handle = handle_it->second;

            ManifestFilePlan * new_data_manifest = nullptr;
            if (data_manifest_indexes.emplace(manifest_file.manifest_file_path, plan.data_manifests.size()).second)
                new_data_manifest = &plan.data_manifests.emplace_back(ManifestFilePlan{.path = manifest_file.manifest_file_path, .entries = {}});
            auto & live_files = snapshot_id_to_live_files[snapshot.snapshot_id];
            if (!live_equality_delete_file)
            {
                const auto & equality_delete_files = files_handle.getFilesWithoutDeleted(FileContentType::EQUALITY_DELETE);
                if (!equality_delete_files.empty())
                    live_equality_delete_file = equality_delete_files.front()->parsed_entry->file_path_key;
            }
            for (const auto & pos_delete_file : files_handle.getFilesWithoutDeleted(FileContentType::POSITION_DELETE))
            {
                const auto & delete_file_path = pos_delete_file->parsed_entry->file_path_key;
                referenced_file_paths.insert(delete_file_path);
                live_files.insert(delete_file_path);
                auto [delete_file_storage, delete_file_key] = resolveObjectStorageForPath(
                    persistent_table_components.table_location,
                    delete_file_path.serialize(),
                    object_storage,
                    external_storages,
                    context,
                    persistent_table_components.path_resolver);
                if (seen_position_delete_files
                        .insert(IcebergPathFromMetadata::makeStorageIdentity(delete_file_storage, delete_file_key).serialize())
                        .second)
                    all_positional_delete_files.push_back(pos_delete_file);
            }
            if (!files_handle.getFilesWithoutDeleted(FileContentType::EQUALITY_DELETE).empty())
                plan.has_equality_deletes = true;

            for (const auto & data_file : files_handle.getFilesWithoutDeleted(FileContentType::DATA))
            {
                auto partition_index = plan.partition_encoder.encodePartition(data_file->normalized_partition_key_value);
                if (plan.partitions.size() <= partition_index)
                    plan.partitions.push_back({});

                /// Per DATA entry: files written under another schema id are rejected before rewriting.
                plan.data_file_validation_infos.push_back({data_file->parsed_entry->file_path_key.serialize(), data_file->resolved_schema_id});
                std::shared_ptr<DataFilePlan> data_file_ptr;
                /// Keyed by the metadata path rather than the physical file: position deletes match a data file by that spelling.
                const auto & data_file_path = data_file->parsed_entry->file_path_key;
                live_files.insert(data_file_path);
                if (!plan.path_to_data_file.contains(data_file_path))
                {
                    IcebergDataObjectInfoPtr data_object_info = std::make_shared<IcebergDataObjectInfo>(
                        data_file,
                        data_file_path.serialize(),
                        0,
                        Iceberg::getIdentityPartitionColumnValues(*data_file, *persistent_table_components.schema_processor));
                    data_file_ptr = std::make_shared<DataFilePlan>(DataFilePlan{
                        .data_object_info = data_object_info,
                        .partition_specification = data_file->common_partition_specification,
                        .patched_path = plan.generator.generateDataFileName(),
                        .statistics = DataFileStatistics(current_schema),
                        .match_key = {}});
                    plan.path_to_data_file[data_file_path] = data_file_ptr;
                    plan.partitions[partition_index].push_back(data_file_ptr);
                }
                else
                {
                    data_file_ptr = plan.path_to_data_file[data_file_path];
                }
                if (new_data_manifest)
                    new_data_manifest->entries.push_back(
                        {.data_file = data_file_ptr,
                         .added_snapshot_id = data_file->parsed_entry->parsed_snapshot_id.value_or(manifest_file.added_snapshot_id),
                         .partition_index = partition_index});
                plan.snapshot_id_to_data_files[snapshot.snapshot_id].push_back(data_file_ptr);
            }
        }
    }

    plan.history = std::move(snapshots_info);
    plan.need_optimize = !all_positional_delete_files.empty();

    /// The rewrite reads the data files applying only position deletes, and writes no replacement for an equality delete
    /// manifest, so the rows removed by a live equality delete file would reappear in the rewritten table, while the
    /// original files are removed. The snapshot summaries cannot prove the absence of such files (e.g. after the snapshot
    /// which added one was expired), so check the manifest entries themselves and fail before anything is written.
    if (plan.need_optimize && live_equality_delete_file)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Iceberg compaction does not support equality deletes, but the table has a live equality delete file {}. "
            "The table is left unchanged.",
            live_equality_delete_file->serialize());

    /// Without position deletes nothing is rewritten or deleted, so the files are neither opened nor checked for being external.
    if (!plan.need_optimize)
        return plan;

    /// The storage object that each file names, so that different spellings of one file compare equal.
    std::unordered_map<Iceberg::IcebergPathFromMetadata, String> storage_identities;

    for (const auto & [data_file_path, data_file] : plan.path_to_data_file)
    {
        auto [resolved_storage, resolved_key] = resolveObjectStorageForPath(
            persistent_table_components.table_location,
            data_file_path.serialize(),
            object_storage,
            external_storages,
            context,
            persistent_table_components.path_resolver);

        const auto & identity
            = storage_identities.emplace(data_file_path, IcebergPathFromMetadata::makeStorageIdentity(resolved_storage, resolved_key).serialize())
                  .first->second;
        data_file->match_key = Iceberg::IcebergPathResolver::positionDeleteMatchKey(data_file_path, identity);
        if (isObjectInTableDirectory(
                resolved_storage, resolved_key, object_storage, persistent_table_components.table_path))
            plan.replaced_files.insert(resolved_key);
        else
            plan.external_files.push_back(data_file_path);

        data_file->data_object_info->setResolvedStorage(std::move(resolved_storage));
        data_file->data_object_info->relative_path_with_metadata.relative_path = std::move(resolved_key);
    }

    for (const auto & raw_path : referenced_file_paths)
    {
        auto [storage_to_use, key_in_storage] = resolveObjectStorageForPath(
            persistent_table_components.table_location,
            raw_path.serialize(),
            object_storage,
            external_storages,
            context,
            persistent_table_components.path_resolver);

        storage_identities.emplace(raw_path, IcebergPathFromMetadata::makeStorageIdentity(storage_to_use, key_in_storage).serialize());
        if (isObjectInTableDirectory(
                storage_to_use, key_in_storage, object_storage, persistent_table_components.table_path))
            plan.replaced_files.insert(key_in_storage);
        else
            plan.external_files.push_back(raw_path);
    }

    for (const auto & snapshot : plan.history)
    {
        const auto parent_live_files = snapshot_id_to_live_files.find(snapshot.parent_id);
        if (parent_live_files == snapshot_id_to_live_files.end())
            continue;
        std::unordered_set<String> live_identities;
        if (const auto live_files = snapshot_id_to_live_files.find(snapshot.snapshot_id); live_files != snapshot_id_to_live_files.end())
            for (const auto & file : live_files->second)
                live_identities.insert(storage_identities.at(file));
        for (const auto & file : parent_live_files->second)
            if (!live_identities.contains(storage_identities.at(file)))
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Iceberg compaction does not support a table history with a snapshot that removes files, such as `DROP PARTITION`: "
                    "snapshot {} removes {}. The table is left unchanged.",
                    snapshot.snapshot_id,
                    file);
    }

    for (const auto & delete_file : all_positional_delete_files)
    {
        auto partition_index = plan.partition_encoder.encodePartition(delete_file->normalized_partition_key_value);
        if (partition_index >= plan.partitions.size())
            continue;

        if (delete_file->parsed_entry->isDeletionVector())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Compaction of Iceberg tables with deletion vectors is not supported");

        /// `lower/upper_reference_data_file_path` bound the delete file's own `file_path` column,
        /// so a data file outside them has no deleted rows recorded in this delete file.
        const auto & lower = delete_file->parsed_entry->lower_reference_data_file_path;
        const auto & upper = delete_file->parsed_entry->upper_reference_data_file_path;
        const auto [lower_key, upper_key] = Iceberg::IcebergPathResolver::positionDeleteBoundKeys(
            lower,
            upper,
            [&](const Iceberg::IcebergPathFromMetadata & path)
            {
                return tryResolveStorageIdentity(
                    persistent_table_components.table_location, path, object_storage, external_storages, context,
                    persistent_table_components.path_resolver);
            });
        const auto & delete_file_specification = *delete_file->common_partition_specification;

        for (auto & data_file : plan.partitions[partition_index])
        {
            if (data_file->data_object_info->info.sequence_number > delete_file->sequence_number)
                continue;

            /// Buckets are keyed by partition value alone, and a position delete applies only within its own partition spec.
            const auto & data_file_specification = *data_file->partition_specification;
            if (data_file_specification < delete_file_specification || delete_file_specification < data_file_specification)
                continue;

            const auto & data_file_path = data_file->data_object_info->info.data_object_file_path_key;
            const auto scope = persistent_table_components.path_resolver.matchPositionDeleteBounds(
                lower, lower_key, upper, upper_key, data_file_path, data_file->match_key);
            if (scope == Iceberg::PositionDeleteScope::None)
                continue;

            /// Compaction reads the data files under the current schema, which the ORC and Avro readers resolve by name, not by field id.
            const auto & data_file_format = data_file->data_object_info->info.file_format;
            const auto & delete_file_format = delete_file->parsed_entry->file_format;
            if (Poco::toUpper(data_file_format) != "PARQUET" || Poco::toUpper(delete_file_format) != "PARQUET")
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Compaction of Iceberg tables with position deletes is supported only for data and delete files of Parquet format, "
                    "but got a data file of format {} with a delete file of format {}",
                    data_file_format,
                    delete_file_format);

            data_file->data_object_info->addPositionDeleteFile(
                delete_file,
                delete_file->parsed_entry->file_path_key.serialize(),
                scope == Iceberg::PositionDeleteScope::ThisFile);
        }
    }
    return plan;
}

static void writeDataFiles(
    Plan & initial_plan,
    SharedHeader sample_block,
    ObjectStoragePtr object_storage,
    const IcebergPathResolver & path_resolver,
    const std::optional<FormatSettings> & format_settings,
    ContextPtr context,
    const String & write_format,
    std::shared_ptr<ExternalStorageCache> external_storages,
    IcebergColumnSketches * column_sketches)
{
    ColumnMapperPtr column_mapper;
    {
        auto current_schema_id = initial_plan.initial_metadata_object->getValue<Int64>(Iceberg::f_current_schema_id);
        auto schemas = initial_plan.initial_metadata_object->getArray(Iceberg::f_schemas);
        for (size_t i = 0; i < schemas->size(); ++i)
        {
            auto schema_object = schemas->getObject(static_cast<UInt32>(i));
            if (schema_object->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
            {
                column_mapper = createColumnMapper(schema_object);
                column_mapper->setIcebergNameMapping(Iceberg::getNameMapping(initial_plan.initial_metadata_object));
                break;
            }
        }
    }

    FormatSettings iceberg_format_settings = format_settings ? *format_settings : getFormatSettings(context);
    Iceberg::useUTCForORCTimestamps(iceberg_format_settings);
    const bool write_orc = Poco::toUpper(write_format) == "ORC";

    for (auto & [_, data_file] : initial_plan.path_to_data_file)
    {
        /// Only data files with position deletes need the transform; `addPositionDeleteFile` admits
        /// only formats whose readers attach `ChunkInfoRowNumbers`.
        std::shared_ptr<IcebergBitmapPositionDeleteTransform> delete_file_transform;
        if (data_file->data_object_info->info.hasPositionDeletes())
            delete_file_transform = std::make_shared<IcebergBitmapPositionDeleteTransform>(
                sample_block,
                data_file->data_object_info,
                object_storage,
                path_resolver,
                iceberg_format_settings,
                // todo make compaction using same FormatParserSharedResources
                std::make_shared<FormatParserSharedResources>(context->getSettingsRef(), 1),
                context,
                external_storages);

        ObjectStoragePtr storage_to_use = data_file->data_object_info->getResolvedStorage(object_storage);
        RelativePathWithMetadata relative_path(data_file->data_object_info->getPath());
        /// A data file may be Parquet/ORC/Avro; only the ones that will actually seek to a footer at
        /// the tail should skip the generic from-start prefetch.
        auto read_settings = context->getReadSettings();
        read_settings.remote_fs_settings.random_access = FormatFactory::instance().checkIfFormatIsRandomAccessInput(
            data_file->data_object_info->getFileFormat().value_or(write_format), context);
        auto read_buffer = createReadBuffer(relative_path, storage_to_use, context, getLogger("IcebergCompaction"), read_settings);

        const Settings & settings = context->getSettingsRef();
        auto parser_shared_resources = std::make_shared<FormatParserSharedResources>(
            settings,
            /*num_streams_=*/1);

        auto input_format_filter_info = std::make_shared<FormatFilterInfo>(nullptr, context, column_mapper, nullptr, nullptr);
        input_format_filter_info->need_row_numbers = delete_file_transform != nullptr;
        auto input_format = FormatFactory::instance().getInput(
            data_file->data_object_info->getFileFormat().value_or(write_format),
            *read_buffer,
            *sample_block,
            context,
            8192,
            iceberg_format_settings,
            parser_shared_resources,
            input_format_filter_info,
            object_storage->isRemote(),
            chooseCompressionMethod(data_file->data_object_info->getPath(), "auto"),
            false);

        auto write_buffer = object_storage->writeObject(
            StoredObject(path_resolver.resolve(data_file->patched_path)),
            WriteMode::Rewrite,
            std::nullopt,
            DBMS_DEFAULT_BUFFER_SIZE,
            context->getWriteSettings());

        FormatFilterInfoPtr output_format_filter_info
            = std::make_shared<FormatFilterInfo>(nullptr, context, column_mapper, nullptr, nullptr);
        auto output_format = FormatFactory::instance().getOutputFormat(
            write_format, *write_buffer, *sample_block, context, iceberg_format_settings, output_format_filter_info);

        while (true)
        {
            auto chunk = input_format->read();
            if (chunk.empty())
                break;

            /// The bounds must describe the stored values.
            if (write_orc)
                ORC::replaceTimestampsStoredAsEpoch(chunk);
            if (delete_file_transform)
                delete_file_transform->transform(chunk);
            data_file->statistics.update(chunk);
            if (column_sketches)
                column_sketches->update(chunk.getColumns());
            data_file->new_records_count += chunk.getNumRows();
            ColumnsWithTypeAndName columns_with_types_and_name;
            for (size_t i = 0; i < sample_block->columns(); ++i)
            {
                ColumnWithTypeAndName column(chunk.getColumns()[i], sample_block->getDataTypes()[i], sample_block->getNames()[i]);
                columns_with_types_and_name.push_back(std::move(column));
            }
            auto block = Block(columns_with_types_and_name);
            output_format->write(block);
        }
        output_format->flush();
        output_format->finalize();
        data_file->statistics.addColumnSizesOnDisk(output_format->getColumnSizesOnDisk(), *sample_block);
        write_buffer->finalize();
        auto file_bytes = write_buffer->count();
        if (file_bytes == 0 && !data_file->patched_path.empty())
        {
            /// Some storage backends (e.g. Azure) don't track bytes in the write buffer; query the object size.
            auto obj_metadata = object_storage->getObjectMetadata(path_resolver.resolve(data_file->patched_path), /*with_tags=*/false);
            file_bytes = obj_metadata.size_bytes;
        }
        data_file->new_bytes_count = file_bytes;
    }
}

static bool writeConsolidatedManifestFile(
    int metadata_version,
    Poco::JSON::Object::Ptr metadata_object,
    const String & base_catalog_metadata_location,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage, ContextPtr context,
    SharedHeader sample_block_,
    const String & write_format,
    CompressionMethod compression_method,
    const DataLakeStorageSettings & data_lake_settings,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const StorageID & table_id,
    std::shared_ptr<ExternalStorageCache> external_storages)
{
    auto log = getLogger("IcebergManifestConsolidation");

    // Derive current snapshot info directly from the metadata file.
    if (!metadata_object->has(Iceberg::f_current_snapshot_id) || metadata_object->isNull(Iceberg::f_current_snapshot_id))
    {
        LOG_INFO(log, "No current snapshot found, skipping manifest consolidation");
        return true;
    }
    Int64 current_snapshot_id_val = metadata_object->getValue<Int64>(Iceberg::f_current_snapshot_id);
    if (current_snapshot_id_val < 0)
    {
        LOG_INFO(log, "No current snapshot found, skipping manifest consolidation");
        return true;
    }

    Int64 current_snapshot_id = current_snapshot_id_val;
    String current_manifest_list_path;

    {
        auto snapshots = metadata_object->get(Iceberg::f_snapshots).extract<Poco::JSON::Array::Ptr>();
        for (size_t i = 0; i < snapshots->size(); ++i)
        {
            const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
            if (snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id) == current_snapshot_id)
            {
                current_manifest_list_path = getManifestListPathForWrite(snapshot);
                break;
            }
        }
    }

    if (current_manifest_list_path.empty())
    {
        LOG_INFO(log, "No current snapshot found, skipping manifest consolidation");
        return true;
    }

    LOG_INFO(log, "Writing consolidated manifest file from current snapshot {}", current_snapshot_id);

    auto current_schema_id = metadata_object->getValue<Int64>(Iceberg::f_current_schema_id);
    Poco::JSON::Object::Ptr current_schema;
    auto schemas = metadata_object->getArray(Iceberg::f_schemas);
    for (size_t i = 0; i < schemas->size(); ++i)
    {
        if (schemas->getObject(static_cast<UInt32>(i))->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
        {
            current_schema = schemas->getObject(static_cast<UInt32>(i));
            break;
        }
    }

    if (!current_schema)
        throw Exception(
            ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
            "Iceberg metadata does not contain a schema entry matching current-schema-id {}",
            current_schema_id);

    /// Manifests that are carried forward unchanged:
    /// - delete-file manifests (only data manifests are consolidated), so deleted rows do not reappear;
    /// - data manifests the rewriter keeps as they are (see `DataManifestsRewriter::getKeptManifestPaths`).
    std::unordered_set<String> carried_forward_manifest_paths;
    /// The data manifests of the current snapshot, i.e. exactly the ones a rewrite would replace.
    ManifestFileCacheKeys data_manifests;
    for (auto & manifest_file : getManifestList(
             object_storage, persistent_table_components, context, IcebergPathFromMetadata::deserialize(current_manifest_list_path), log,
             *external_storages))
    {
        if (manifest_file.content_type == ManifestFileContentType::DELETE)
            carried_forward_manifest_paths.insert(manifest_file.manifest_file_path.serialize());
        else
            data_manifests.push_back(std::move(manifest_file));
    }

    /// Collect live data files from the current snapshot only; iterating older snapshots would resurrect deleted files.
    DataManifestsRewriter rewriter(
        metadata_object,
        persistent_table_components,
        object_storage,
        external_storages,
        context,
        sample_block_,
        write_format,
        /// With `iceberg_insert_single_manifest_for_all_partitions`, the manifests of different partitions are merged too.
        context->getSettingsRef()[Setting::iceberg_insert_single_manifest_for_all_partitions]
            ? DataManifestsRewriter::Grouping::SpanPartitions
            : DataManifestsRewriter::Grouping::PerPartition,
        DataManifestsRewriter::UnrewritableManifests::Refuse);
    rewriter.collect(data_manifests);
    const size_t total_data_files = rewriter.getDataFilesCount();
    carried_forward_manifest_paths.insert(rewriter.getKeptManifestPaths().begin(), rewriter.getKeptManifestPaths().end());
    const size_t rewritten_data_manifests_count = data_manifests.size() - rewriter.getKeptManifestPaths().size();

    /// Not a single live data file was collected: every DATA manifest still listed by the current snapshot holds
    /// only deleted entries (e.g. every row was deleted). There is nothing to consolidate, and a rewrite would ask
    /// the Avro writer to close a manifest list that was never written to, dereferencing a null stream.
    /// This is not the "unpartitioned table" case: the grouping always carries the source spec-id and schema-id,
    /// so an unpartitioned table with live files still forms one group and is consolidated as before.
    /// Live files of a manifest whose partition spec cannot be read by the rewrite are not collected, so they do not
    /// count here: such a table is rejected below instead.
    if (total_data_files == 0 && !rewriter.hasUnsupportedPartitionValues())
    {
        LOG_INFO(log, "No live data files in the current snapshot ({} data manifests hold only deleted entries); nothing to do",
                 data_manifests.size());
        return true;
    }

    /// Data manifests already optimally consolidated (at most one per partition): rewriting cannot reduce the count, so report success.
    const size_t output_manifests_count = rewriter.getOutputManifestsCount(/* max_entries_per_manifest */ 0);
    if (output_manifests_count >= rewritten_data_manifests_count)
    {
        LOG_INFO(log, "Manifests already optimally consolidated ({} data manifests, {} groups); nothing to do",
                 rewritten_data_manifests_count, output_manifests_count);
        return true;
    }

    const auto & path_resolver = persistent_table_components.path_resolver;

    /// A manifest-only rewrite cannot round-trip per-file `key_metadata` (data-file encryption keys), so reject
    /// rather than silently dropping it and making an encrypted table unreadable. This is checked only here,
    /// past the early returns above: those leave every manifest exactly as it is, so for a table that needs no
    /// rewrite at all - in particular an emptied one, whose deleted-only manifests are never read again - there
    /// is no encryption metadata to lose and reporting success must not turn into a hard error.
    if (rewriter.hasEncryptedDataFiles())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "OPTIMIZE TABLE ... MANIFEST is not supported for Iceberg tables with per-file key_metadata "
            "(encrypted data files): preserving the encryption metadata across a manifest rewrite is not implemented");
    if (rewriter.hasUnsupportedPartitionValues())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "OPTIMIZE TABLE ... MANIFEST is not supported for Iceberg tables with partition values that cannot be written: "
            "e.g. of a nested source column");

    // Create file name generator for new metadata files
    FileNamesGenerator generator(
        path_resolver.getTableLocation(),
        /* use_uuid_in_metadata */ catalog != nullptr,
        compression_method,
        write_format);
    generator.setVersion(metadata_version + 1);

    MetadataGenerator metadata_generator(metadata_object, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]);
    auto generated_metadata_info = generator.generateMetadataPathWithInfo();

    // Manifest-only rewrite: use a snapshot type that carries all total-* counters forward unchanged, since passing deltas would inflate the totals.
    auto new_snapshot = metadata_generator.generateManifestOnlySnapshot(
        generator,
        generated_metadata_info.path,
        current_snapshot_id);

    /// One manifest file per (partition spec, partition value) group.
    DataManifestsRewriter::Result rewritten;
    Iceberg::Snapshot snapshot(metadata_object, new_snapshot.snapshot, new_snapshot.manifest_list_path);

    const bool write_statistics = shouldWriteIcebergTableStatisticsNdv(context, catalog);
    std::optional<String> statistics_file_path;

    /// Cleanup for both commit conflict and exceptions; paths are tracked before writeObject so partially-created objects are removed (removeObjectIfExists tolerates missing objects).
    auto cleanup = [&]()
    {
        for (const auto & mp : rewritten.paths)
        {
            try
            {
                object_storage->removeObjectIfExists(StoredObject(path_resolver.resolve(mp)));
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to remove orphaned manifest file during cleanup");
            }
        }
        try
        {
            object_storage->removeObjectIfExists(StoredObject(path_resolver.resolve(new_snapshot.manifest_list_path)));
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to remove orphaned manifest list during cleanup");
        }
        if (statistics_file_path)
        {
            try
            {
                object_storage->removeObjectIfExists(StoredObject(*statistics_file_path));
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to remove orphaned statistics file during cleanup");
            }
        }
    };

    try
    {
        rewriter.write(generator, new_snapshot.snapshot, /* max_entries_per_manifest */ 0, rewritten);
        for (const auto & manifest : rewritten.manifests)
            snapshot.addManifest(manifest);

        // Create manifest list pointing to all consolidated manifest files
        LOG_INFO(log, "Creating manifest list with {} consolidated manifest(s): {}",
                 rewritten.paths.size(), path_resolver.resolve(new_snapshot.manifest_list_path));

        snapshot.carryOverParentManifests(carried_forward_manifest_paths);
        snapshot.writeManifestListToObjectStorage(object_storage, *external_storages, path_resolver, context);

        /// A manifest-only rewrite keeps every row.
        if (write_statistics)
            statistics_file_path = writeIcebergTableStatisticsNdv(
                /*column_sketches=*/ nullptr, /*union_with_parent=*/ true, metadata_object, new_snapshot.snapshot, generator,
                path_resolver, object_storage, *external_storages, context);

        // Commit: write metadata file with If-None-Match + ETag-based CAS version hint; returns false if another writer claimed this version, so the caller retries.
        {
            std::string json_representation = stringifyJSON(metadata_object, 4);

            auto hint_path = generator.generateVersionHint();
            LOG_INFO(log, "Committing metadata file: {}",
                     path_resolver.resolve(generated_metadata_info.path));

            /// A transactional catalog is the source of truth for the current metadata; for it the storage-side
            /// version hint is irrelevant, so only write the metadata file + version hint when no such catalog owns the table.
            const bool catalog_writes_metadata_file = catalog && catalog->isTransactional();
            if (!catalog_writes_metadata_file
                && !writeMetadataFileAndVersionHint(
                    path_resolver,
                    generated_metadata_info,
                    json_representation,
                    hint_path,
                    object_storage,
                    context,
                    data_lake_settings[DataLakeStorageSetting::iceberg_use_version_hint]))
            {
                LOG_INFO(log, "Metadata commit conflict detected, cleaning up temporary files");
                cleanup();
                return false;
            }

            /// Advance the catalog pointer to the new metadata so catalog-based readers see the compacted snapshot.
            if (catalog)
            {
                auto catalog_filename = path_resolver.resolveForCatalog(generated_metadata_info.path);
                const auto & [namespace_name, table_name] = DataLake::parseTableName(table_id.getTableName());
                if (!catalog->updateMetadata(namespace_name, table_name, catalog_filename, base_catalog_metadata_location, new_snapshot.snapshot, metadata_object))
                {
                    LOG_INFO(log, "Metadata commit conflict detected via catalog, cleaning up temporary files");
                    if (!catalog_writes_metadata_file)
                        removeRejectedMetadataFile(path_resolver, generated_metadata_info, object_storage);
                    cleanup();
                    return false;
                }
            }
        }
    }
    catch (const Exception & e)
    {
        /// The snapshot may already reference these files even though the commit was not confirmed.
        if (e.code() != ErrorCodes::ICEBERG_COMMIT_STATE_UNKNOWN)
            cleanup();
        throw;
    }
    catch (...)
    {
        cleanup();
        throw;
    }

    LOG_INFO(log, "Successfully created {} consolidated manifest file(s) covering {} data files",
             rewritten.paths.size(), total_data_files);
    return true;
}

bool overwriteIsPositionDeleteOnly(const SnapshotSummaryUpdateOverwrite & update)
{
    /// Every declared added file and row must be accounted for as a position delete: the
    /// breakdown counters are optional and read as 0 when absent, so their absence is not
    /// evidence. One delete file with deleted rows but no file count is a position delete file.
    return update.added_files == 0 && update.added_records == 0 && update.added_delete_files != 0
        && (update.added_position_delete_files == update.added_delete_files
            || (update.added_position_delete_files == 0 && update.added_position_deletes != 0
                && update.added_delete_files == 1))
        && update.added_equality_delete_files == 0 && update.added_equality_deletes == 0
        && update.deleted_data_files == 0 && update.removed_records == 0 && update.removed_files_size == 0;
}

[[nodiscard]] std::optional<SnapshotSummaryUpdateAppend> tryGetAppendUpdate(const Iceberg::IcebergHistoryRecord & history_record)
{
    if (!history_record.snapshot_summary)
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Missing summary, snapshot={}", history_record.snapshot_id);

    const auto & summary = history_record.snapshot_summary;
    switch (summary->getOperation())
    {
        case SnapshotSummaryOperation::APPEND:
            return summary->getUpdate<SnapshotSummaryUpdateAppend>();
        case SnapshotSummaryOperation::DELETE:
            /// TODO: `TRUNCATE` writes an empty `delete` snapshot. Compaction drops it from the rewritten history. Support it before compaction leaves experimental.
            return std::nullopt;
        case SnapshotSummaryOperation::OVERWRITE: {
            if (overwriteIsPositionDeleteOnly(summary->getUpdate<Iceberg::SnapshotSummaryUpdateOverwrite>()))
                return std::nullopt;
            [[fallthrough]];
        }
        case SnapshotSummaryOperation::REPLACE:
            throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported snapshot's operation type {}", summary->getOperation());
    }
};

namespace
{

/// Current experimental compact implementation expects snapshots to be either appends or overwrites which has only position deletes
/// Lets force this invariant
void checkIfIcebergHistorySupported(const IcebergHistory & history)
{
    for (const auto & history_record : history)
    {
        auto append = tryGetAppendUpdate(history_record);
        if (append && append->added_files == 0)
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS, "Found an append with 0 added_files, snapshot={}", history_record.snapshot_id);
    }
}

}

static bool writeMetadataFiles(
    Plan & plan,
    const IcebergPathResolver & path_resolver,
    ObjectStoragePtr object_storage,
    ExternalStorageCache & external_storages,
    ContextPtr context,
    SharedHeader sample_block_,
    const String & write_format,
    String table_path,
    IcebergColumnSketches * column_sketches)
{
    auto log = getLogger("IcebergCompaction");

    ColumnsDescription columns_description = ColumnsDescription::fromNamesAndTypes(sample_block_->getNamesAndTypes());
    auto [metadata_object, metadata_object_str] = createEmptyMetadataFile(table_path, columns_description, nullptr, nullptr, context);
    /// Keep the table-level metadata; only the snapshot state is rebuilt below. The rewritten data files, manifests
    /// and manifest list use the source table's field ids and partition specs, so the new metadata must define them.
    static const std::unordered_set<std::string_view> snapshot_state_keys{
        Iceberg::f_snapshots, Iceberg::f_current_snapshot_id, Iceberg::f_refs, Iceberg::f_snapshot_log, Iceberg::f_metadata_log,
        Iceberg::f_last_sequence_number, Iceberg::f_last_updated_ms, Iceberg::f_statistics, Iceberg::f_partition_statistics};
    for (const auto & [key, value] : *plan.initial_metadata_object)
        if (!snapshot_state_keys.contains(key))
            metadata_object->set(key, value);
    metadata_object->set(Iceberg::f_last_column_id, getLastAssignedFieldId(metadata_object));

    auto current_schema_id = metadata_object->getValue<Int64>(Iceberg::f_current_schema_id);
    Poco::JSON::Object::Ptr current_schema;
    auto schemas = metadata_object->getArray(Iceberg::f_schemas);
    for (size_t i = 0; i < schemas->size(); ++i)
    {
        if (schemas->getObject(static_cast<UInt32>(i))->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
        {
            current_schema = schemas->getObject(static_cast<UInt32>(i));
            break;
        }
    }

    MetadataGenerator metadata_generator(metadata_object, context->getSettingsRef()[Setting::iceberg_metadata_previous_versions_max]);
    std::vector<MetadataGenerator::NextMetadataResult> new_snapshots;
    auto generated_metadata_info = plan.generator.generateMetadataPathWithInfo();
    std::unordered_map<Int64, Poco::JSON::Object::Ptr> snapshot_id_to_snapshot;

    struct LiveTotals
    {
        Int64 records = 0;
        Int64 data_files = 0;
        Int64 files_size = 0;
    };
    std::unordered_map<Int64, LiveTotals> snapshot_id_to_live_totals;
    /// Delete-only snapshots are not rebuilt, so their children are re-parented onto the nearest rebuilt ancestor.
    std::unordered_map<Int64, Int64> skipped_snapshot_to_parent;

    for (const auto & history_record : plan.history)
    {
        Int64 parent_id = history_record.parent_id;
        if (auto it = skipped_snapshot_to_parent.find(parent_id); it != skipped_snapshot_to_parent.end())
            parent_id = it->second;

        auto append = tryGetAppendUpdate(history_record);
        if (!append)
        {
            skipped_snapshot_to_parent[history_record.snapshot_id] = parent_id;
            new_snapshots.push_back(MetadataGenerator::NextMetadataResult{});
            continue;
        }

        LiveTotals live;
        for (const auto & data_file : plan.snapshot_id_to_data_files[history_record.snapshot_id])
        {
            live.records += data_file->new_records_count;
            live.files_size += data_file->new_bytes_count;
            ++live.data_files;
        }
        /// The `total-*` counters add the `added_*` values to the parent's totals only when the parent is rewritten too.
        LiveTotals parent;
        if (auto it = snapshot_id_to_live_totals.find(parent_id); it != snapshot_id_to_live_totals.end())
            parent = it->second;
        snapshot_id_to_live_totals[history_record.snapshot_id] = live;

        auto new_snapshot = metadata_generator.generateNextMetadata(
            plan.generator,
            generated_metadata_info.path,
            parent_id,
            live.data_files - parent.data_files,
            live.records - parent.records,
            live.files_size - parent.files_size,
            append->num_partitions,
            0,
            0,
            history_record.snapshot_id,
            history_record.made_current_at.value);

        /// Writers read their own summary properties back through the ancestry, e.g. the refresh cursor
        /// of an incremental refreshable materialized view or the commit markers of a streaming writer.
        for (const auto & [key, value] : history_record.snapshot_summary->getExtraFields())
            new_snapshot.snapshot->getObject(Iceberg::f_summary)->set(key, value);

        new_snapshots.push_back(new_snapshot);
        snapshot_id_to_snapshot[history_record.snapshot_id] = new_snapshot.snapshot;
    }

    /// `main` keeps its retention policy, only its snapshot id is rebuilt.
    if (const auto refs = plan.initial_metadata_object->getObject(Iceberg::f_refs); refs && refs->has(Iceberg::f_main))
        if (const auto new_refs = metadata_object->getObject(Iceberg::f_refs); new_refs && new_refs->has(Iceberg::f_main))
            for (const auto & [key, value] : *refs->getObject(Iceberg::f_main))
                if (key != Iceberg::f_metadata_snapshot_id)
                    new_refs->getObject(Iceberg::f_main)->set(key, value);

    Poco::JSON::Object::Ptr initial_metadata_object = plan.initial_metadata_object;
    std::unordered_map<Iceberg::IcebergPathFromMetadata, Iceberg::IcebergPathFromMetadata> manifest_file_renamings;
    /// Per rewritten manifest: its manifest-list entry in the snapshot that added it, with the actual file/row counts of its
    /// content so that metadata row counts stay exact after compaction.
    std::unordered_map<Iceberg::IcebergPathFromMetadata, Iceberg::ManifestListEntry> rewritten_manifests;

    {
        auto partition_spec_id = initial_metadata_object->getValue<Int32>(f_default_spec_id);
        auto partitions_specs = initial_metadata_object->getArray(f_partition_specs);
        Poco::JSON::Object::Ptr partititon_spec;

        for (size_t i = 0; i < partitions_specs->size(); ++i)
        {
            auto current_partition_spec = partitions_specs->getObject(static_cast<UInt32>(i));
            if (current_partition_spec->getValue<Int64>(Iceberg::f_spec_id) == partition_spec_id)
            {
                partititon_spec = current_partition_spec;
                break;
            }
        }

        if (!partititon_spec)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg table metadata has no partition spec matching default-spec-id {}",
                partition_spec_id);

        std::vector<String> partition_columns;
        auto fields_from_partition_spec = partititon_spec->getArray(f_fields);
        for (UInt32 i = 0; i < fields_from_partition_spec->size(); ++i)
        {
            partition_columns.push_back(fields_from_partition_spec->getObject(i)->getValue<String>(f_name));
        }
        const auto partition_types
            = ChunkPartitioner(fields_from_partition_spec, current_schema->getArray(Iceberg::f_fields), context, sample_block_).getResultTypes();

        for (const auto & data_manifest : plan.data_manifests)
        {
            if (data_manifest.entries.empty())
                continue;
            const auto patched_path = plan.generator.generateManifestEntryName();
            manifest_file_renamings[data_manifest.path] = patched_path;

            auto snapshot_id = plan.manifest_file_to_first_snapshot[data_manifest.path];
            auto snapshot = snapshot_id_to_snapshot[snapshot_id];
            /// Fail closed rather than skip: a live manifest can have no rewritten snapshot for
            /// its first retained reference when that reference is a delete-only snapshot
            /// (tryGetAppendUpdate skips those when generating new snapshots), e.g. after the
            /// appending snapshot was expired and the manifest survives only through a later
            /// delete-only overwrite. Skipping would silently drop the manifest from the
            /// rewritten table -- and clearOldFiles would then delete its original files after
            /// commit. Throwing here aborts OPTIMIZE before any metadata is committed and
            /// before any original file is removed, leaving the table intact.
            if (!snapshot)
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Iceberg compaction does not support this table history: live manifest {} is first referenced "
                    "by snapshot {} which produced no rewritten snapshot (e.g. a delete-only snapshot). "
                    "The table is left unchanged.",
                    data_manifest.path,
                    snapshot_id);

            Iceberg::Manifest manifest(
                patched_path,
                Iceberg::FileContentType::DATA,
                Iceberg::ManifestPartitioning{
                    .spec_id = partition_spec_id, .spec = partititon_spec, .columns = partition_columns, .types = partition_types},
                write_format,
                sample_block_,
                /*with_partition_summary=*/ !partition_types.empty());

            /// The manifest's original lineage, taken from the source manifest-list entry: the
            /// snapshot that actually added the manifest may already be expired from table
            /// metadata, in which case `plan.manifest_file_to_first_snapshot` (first *retained*
            /// snapshot referencing the manifest) would wrongly re-attribute it.
            const auto manifest_lineage = plan.manifest_file_lineage[data_manifest.path];

            /// The rewritten history is renumbered by generateNextMetadata (sequence numbers
            /// restart from 1), so the source sequence number must be remapped onto the new
            /// numbering rather than copied verbatim: a stale higher value would make the
            /// compacted files sort as *newer* than deletes committed after OPTIMIZE, and
            /// those deletes would silently stop applying. Snapshot ids are preserved by the
            /// rewrite, so the adding snapshot's new sequence number is used when that
            /// snapshot is retained; when it has been expired, fall back to the first
            /// retained snapshot referencing the manifest -- the earliest point in the
            /// rewritten history where the manifest exists.
            auto remap_sequence_number = [&](Int64 added_snapshot_id)
            {
                Poco::JSON::Object::Ptr sequence_source = snapshot;
                if (auto it = snapshot_id_to_snapshot.find(added_snapshot_id); it != snapshot_id_to_snapshot.end() && it->second)
                    sequence_source = it->second;
                if (sequence_source->has(Iceberg::f_metadata_sequence_number))
                    return sequence_source->getValue<Int64>(Iceberg::f_metadata_sequence_number);
                return Int64{0};
            };
            const Int64 remapped_sequence_number = remap_sequence_number(manifest_lineage.added_snapshot_id);

            /// An entry that an `INSERT` merged into this manifest was added by an earlier snapshot, so it stays `EXISTING` with that snapshot's lineage.
            for (const auto & member : data_manifest.entries)
            {
                Iceberg::ManifestEntry entry{
                    .path = member.data_file->patched_path,
                    .record_count = member.data_file->new_records_count,
                    .file_size_in_bytes = member.data_file->new_bytes_count,
                    .partition_value = plan.partition_encoder.getPartitionValue(member.partition_index),
                    .statistics = &member.data_file->statistics};
                if (member.added_snapshot_id != manifest_lineage.added_snapshot_id)
                {
                    const Int64 sequence_number = remap_sequence_number(member.added_snapshot_id);
                    entry.existing_lineage = DataFileEntryLineage{
                        .added_snapshot_id = member.added_snapshot_id,
                        .sequence_number = sequence_number,
                        .file_sequence_number = sequence_number};
                }
                manifest.addEntry(std::move(entry));
            }

            /// Stamp the added entries with the manifest's original adding snapshot and the remapped sequence number,
            /// keeping the manifest file consistent with its manifest-list entries and with the renumbered history.
            manifest.setAddedEntriesLineage(manifest_lineage.added_snapshot_id, remapped_sequence_number);
            manifest.writeToObjectStorage(object_storage, path_resolver, metadata_object, snapshot, context->getWriteSettings());

            /// added_snapshot_id preserves which snapshot added the manifest, so manifest lists of later snapshots that carry
            /// it forward do not claim they added it; the sequence numbers use the remapped value.
            Iceberg::ManifestListEntry list_entry(manifest);
            list_entry.added_snapshot_id = manifest_lineage.added_snapshot_id;
            list_entry.sequence_number = remapped_sequence_number;
            list_entry.min_sequence_number = std::min(remapped_sequence_number, list_entry.min_sequence_number.value_or(remapped_sequence_number));
            rewritten_manifests.emplace(patched_path, std::move(list_entry));
        }
    }

    std::unordered_map<Iceberg::IcebergPathFromMetadata, Iceberg::IcebergPathFromMetadata> manifest_list_renamings;
    for (size_t i = 0; i < plan.history.size(); ++i)
    {
        if (auto append = tryGetAppendUpdate(plan.history[i]); !append)
            continue;

        manifest_list_renamings[plan.history[i].manifest_list_path] = new_snapshots[i].manifest_list_path;
    }

    for (size_t i = 0; i < plan.history.size(); ++i)
    {
        if (auto append = tryGetAppendUpdate(plan.history[i]); !append)
            continue;

        auto initial_manifest_list_name = plan.history[i].manifest_list_path;
        auto initial_manifest_entries = plan.manifest_list_to_manifest_files[initial_manifest_list_name];
        auto renamed_manifest_list = manifest_list_renamings[initial_manifest_list_name];
        std::vector<Iceberg::IcebergPathFromMetadata> renamed_manifest_entries;
        for (const auto & initial_manifest_entry : initial_manifest_entries)
        {
            auto renamed_manifest_entry = manifest_file_renamings[initial_manifest_entry];
            if (!renamed_manifest_entry.empty())
            {
                renamed_manifest_entries.push_back(renamed_manifest_entry);
            }
        }
        /// Pass the actual per-manifest counts: a consumer summing the manifest-list row counts (including our own trivial
        /// count) must get the row count of the table. Each manifest's entries are emitted as ADDED in the snapshot that
        /// first added it, so its counts are reported as added_* only in that snapshot's manifest list; manifest lists of
        /// later snapshots carry the manifest forward and report the counts as existing_*, preserving the original
        /// added_snapshot_id / sequence_number.
        const Int64 list_snapshot_id = new_snapshots[i].snapshot->getValue<Int64>(Iceberg::f_metadata_snapshot_id);
        Iceberg::Snapshot snapshot(metadata_object, new_snapshots[i].snapshot, renamed_manifest_list);
        for (const auto & entry : renamed_manifest_entries)
        {
            auto list_entry = rewritten_manifests.at(entry);
            if (list_entry.added_snapshot_id != list_snapshot_id)
            {
                list_entry.existing_files_count += std::exchange(list_entry.added_files_count, 0);
                list_entry.existing_rows_count += std::exchange(list_entry.added_rows_count, 0);
            }
            snapshot.addManifest(std::move(list_entry));
        }
        snapshot.writeManifestListToObjectStorage(object_storage, external_storages, path_resolver, context);
    }

    /// The current snapshot holds every rewritten row.
    /// TODO: keep the statistics of the retained snapshots, whose files `clearOldFiles` deletes.
    std::optional<String> statistics_file_path;
    if (column_sketches && metadata_object->has(Iceberg::f_current_snapshot_id) && !metadata_object->isNull(Iceberg::f_current_snapshot_id))
        if (auto current = snapshot_id_to_snapshot.find(metadata_object->getValue<Int64>(Iceberg::f_current_snapshot_id));
            current != snapshot_id_to_snapshot.end())
            statistics_file_path = writeIcebergTableStatisticsNdv(
                column_sketches, /*union_with_parent=*/ false, metadata_object, current->second, plan.generator, path_resolver,
                object_storage, external_storages, context);

    {
        std::string json_representation = stringifyJSON(metadata_object, 4);

        auto hint_path = plan.generator.generateVersionHint();
        if (!writeMetadataFile(
                path_resolver,
                generated_metadata_info,
                json_representation,
                object_storage,
                context))
        {
            if (statistics_file_path)
            {
                try
                {
                    object_storage->removeObjectIfExists(StoredObject(*statistics_file_path));
                }
                catch (...)
                {
                    tryLogCurrentException(log, "Failed to remove orphaned statistics file during cleanup");
                }
            }
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS, "Metadata file {} already exists", generated_metadata_info.path);
        }

        return tryWriteVersionHintFile(
            path_resolver,
            generated_metadata_info,
            hint_path,
            object_storage,
            context,
            /* create */ true,
            /* assert_version_exactly */ true);
    }
}

struct OldFiles
{
    std::vector<String> metadata_files;
    std::vector<String> data_files;
};

/// Remove the old head after other metadata, then its dependencies, so a partial failure leaves it readable.
static OldFiles getOldFiles(ObjectStoragePtr object_storage, const String & table_path, const Plan & plan)
{
    constexpr std::string_view metadata_suffix = ".metadata.json";

    /// A filesystem names `a//b` and `a/./b` as `a/b`; an object key is a byte string.
    const auto storage_type = object_storage->getType();
    const bool is_filesystem = storage_type == ObjectStorageType::Local || storage_type == ObjectStorageType::HDFS;
    const String key_prefix = object_storage->getCommonKeyPrefix();
    auto normalize = [&](const String & path)
    {
        if (!is_filesystem)
            return path;
        std::filesystem::path file(path);
        if (storage_type == ObjectStorageType::Local && file.is_relative())
            file = std::filesystem::absolute(resolvePathRelativelyToBase(path, key_prefix));
        return file.lexically_normal().string();
    };
    std::unordered_set<String> replaced_files;
    for (const auto & file : plan.replaced_files)
        replaced_files.insert(normalize(file));

    auto metadata_prefix_files = listFilesNonRecursive(*object_storage, table_path, "metadata", "");
    std::erase_if(metadata_prefix_files, [&](const String & file)
    {
        return !file.ends_with(metadata_suffix) && !replaced_files.contains(normalize(file));
    });

    /// A configured metadata path may differ from the listing key; compare filenames.
    const String head_file_name = pathToGenericString(std::filesystem::path(plan.initial_metadata_path).filename());
    auto is_head = [&](const String & key) { return std::filesystem::path(key).filename() == head_file_name; };

    std::vector<String> ordered;
    ordered.reserve(metadata_prefix_files.size());
    auto append_matching = [&](const auto & predicate)
    {
        for (const auto & key : metadata_prefix_files)
            if (predicate(key))
                ordered.push_back(key);
    };

    append_matching([&](const String & key) { return !is_head(key) && key.ends_with(metadata_suffix); });
    append_matching([&](const String & key) { return is_head(key); });
    append_matching([&](const String & key) { return !is_head(key) && !key.ends_with(metadata_suffix); });

    std::vector<String> data_files;
    for (auto && data_file : listFiles(*object_storage, table_path, "data", ""))
        if (replaced_files.contains(normalize(data_file)))
            data_files.push_back(data_file);

    return {std::move(ordered), std::move(data_files)};
}

/// The replacement is `v0.metadata.json`, so the old head remains current until higher versions are removed.
/// Stop on metadata deletion failures to preserve its dependencies.
static void clearOldFiles(ObjectStoragePtr object_storage, const OldFiles & old_files)
{
    auto log = getLogger("IcebergCompaction");

    for (const auto & key : old_files.metadata_files)
    {
        LOG_DEBUG(log, "Removing old file during compaction: {}", key);
        try
        {
            object_storage->removeObjectIfExists(StoredObject(key));
        }
        catch (Exception & e)
        {
            e.addMessage(
                "while removing '{}', one of the metadata files the compaction replaced. The table is still at its "
                "previous state and its data is intact; the compacted files written next to it are orphaned and the "
                "old files that were not reached are left in place",
                key);
            throw;
        }
    }

    std::vector<String> not_removed;
    for (const auto & key : old_files.data_files)
    {
        LOG_DEBUG(log, "Removing old file during compaction: {}", key);
        try
        {
            object_storage->removeObjectIfExists(StoredObject(key));
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to remove the old file " + key);
            not_removed.push_back(key);
        }
    }

    if (not_removed.empty())
        return;

    const size_t total = not_removed.size();
    if (total > 10)
        not_removed.resize(10);

    throw Exception(
        ErrorCodes::CANNOT_UNLINK,
        "The table has been compacted, but {} of the files it replaced could not be removed and have to be deleted "
        "by hand (the log names all of them): {}",
        total,
        fmt::join(not_removed, ", "));
}

void compactIcebergManifests(
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage_,
    const DataLakeStorageSettings & data_lake_settings,
    SharedHeader sample_block_,
    ContextPtr context_,
    const String & write_format,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const StorageID & table_id,
    std::shared_ptr<ExternalStorageCache> external_storages)
{
    auto log = getLogger("IcebergManifestCompaction");
    LOG_INFO(log, "Starting manifest-only compaction for Iceberg table");

    const size_t min_count_to_compact = context_->getSettingsRef()[DB::Setting::iceberg_manifest_min_count_to_compact];

    for (size_t attempt = 0; attempt < MAX_COMPACTION_RETRIES; ++attempt)
    {
        if (attempt > 0)
            LOG_INFO(log, "Retrying manifest compaction (attempt {}/{})", attempt + 1, MAX_COMPACTION_RETRIES);

        const auto [metadata_version, metadata_file_path, compression_method, base_catalog_metadata_location] = getLatestMetadataFileAndVersionWithCatalog(
            object_storage_,
            catalog,
            table_id.getTableName(),
            persistent_table_components.table_path,
            data_lake_settings,
            persistent_table_components.metadata_cache,
            context_,
            log.get(),
            persistent_table_components.table_uuid,
            persistent_table_components.metadata_compression_method,
            /* ignore_metadata_pointer_overrides */ true);

        auto metadata_object = deepCopy(getMetadataJSONObject(
            metadata_file_path,
            object_storage_,
            persistent_table_components.metadata_cache,
            context_,
            log,
            persistent_table_components.table_uuid));

        /// Validate the format version on the freshly-fetched metadata (before the threshold early-return), since the table may have been upgraded to v3 by another writer after this table object was created.
        const Int32 format_version = metadata_object->getValue<Int32>(Iceberg::f_format_version);
        if (format_version < 2)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "OPTIMIZE TABLE ... MANIFEST is supported only for Iceberg format_version 2.");
        if (format_version >= 3)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "OPTIMIZE TABLE ... MANIFEST is not yet supported for Iceberg format-version 3: "
                "row-lineage 'first_row_id' round-trip is not implemented");
        persistent_table_components.schema_processor->registerMetadata(metadata_object);

        /// Cheap pre-check: read just the current manifest list to decide whether the table is above the configured threshold.
        if (!isCurrentManifestListAboveThreshold(
                metadata_object, persistent_table_components, object_storage_, *external_storages, context_, min_count_to_compact))
        {
            LOG_INFO(log, "Manifest compaction is not needed (manifest list is within threshold {})",
                     min_count_to_compact);
            return;
        }

        if (writeConsolidatedManifestFile(
                metadata_version,
                metadata_object,
                base_catalog_metadata_location,
                persistent_table_components,
                object_storage_,
                context_,
                sample_block_,
                write_format,
                /// As in `getPlan`: the consolidated metadata follows the codec of the file it
                /// consolidates, and a file whose name carries no codec keeps the configured one.
                compression_method != CompressionMethod::None ? compression_method
                                                              : persistent_table_components.metadata_compression_method,
                data_lake_settings,
                catalog,
                table_id,
                external_storages))
        {
            // Invalidate metadata cache so the next reader picks up the new state
            if (persistent_table_components.metadata_cache)
            {
                persistent_table_components.metadata_cache->remove(persistent_table_components.table_path);
                if (persistent_table_components.table_uuid)
                    persistent_table_components.metadata_cache->remove(*persistent_table_components.table_uuid);
            }
            LOG_INFO(log, "Successfully compacted manifest list");
            return;
        }
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Manifest compaction failed to commit after {} attempts",
                MAX_COMPACTION_RETRIES);
}

void compactIcebergTable(
    IcebergHistory snapshots_info,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage_,
    std::shared_ptr<ExternalStorageCache> external_storages_,
    const DataLakeStorageSettings & data_lake_settings,
    const std::optional<FormatSettings> & format_settings_,
    SharedHeader sample_block_,
    ContextPtr context_,
    const String & write_format)
{
    checkIfIcebergHistorySupported(snapshots_info);

    auto plan = getPlan(
        std::move(snapshots_info),
        data_lake_settings,
        persistent_table_components,
        object_storage_,
        *external_storages_,
        write_format,
        context_);

    if (!plan.external_files.empty())
    {
        constexpr size_t max_files_to_name = 10;
        auto named = plan.external_files;
        if (named.size() > max_files_to_name)
            named.resize(max_files_to_name);

        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "OPTIMIZE is not supported for Iceberg tables that reference files outside the table's base "
            "directory (found {} such file(s), including: {}): compaction deletes the files it replaces, "
            "and a file outside the table location may be owned or shared by something else. "
            "Aborting to avoid deleting it",
            plan.external_files.size(),
            fmt::join(named, ", "));
    }

    if (plan.need_optimize)
    {
        /// The rewrite applies only position deletes and replays, in array order, only the history of the current snapshot under `main`.
        if (plan.has_equality_deletes)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Compaction of Iceberg tables with equality deletes is not supported. The table is left unchanged.");
        if (const auto refs = plan.initial_metadata_object->getObject(Iceberg::f_refs))
            for (const auto & ref_name : refs->getNames())
                if (ref_name != Iceberg::f_main)
                    throw Exception(
                        ErrorCodes::NOT_IMPLEMENTED,
                        "Compaction of Iceberg tables with snapshot references other than `main` is not supported, found `{}`. "
                        "The table is left unchanged.",
                        ref_name);
        for (size_t i = 0; i < plan.history.size(); ++i)
        {
            const auto & history_record = plan.history[i];
            if (!history_record.is_current_ancestor)
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Compaction of Iceberg tables with snapshots outside the history of the current snapshot is not supported, "
                    "found snapshot {}. The table is left unchanged.",
                    history_record.snapshot_id);
            if (i > 0 && history_record.parent_id != plan.history[i - 1].snapshot_id)
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Compaction of Iceberg tables whose snapshots are not listed in commit order is not supported, "
                    "found snapshot {} after snapshot {}. The table is left unchanged.",
                    history_record.snapshot_id,
                    plan.history[i - 1].snapshot_id);
        }

        /// Compaction rewrites files through the same positional mapping as the sink/UPDATE while
        /// the file is shaped by the possibly-stale `sample_block_`; guard against schema drift.
        auto current_schema_id = plan.initial_metadata_object->getValue<Int64>(Iceberg::f_current_schema_id);
        Poco::JSON::Object::Ptr current_schema;
        auto schemas = plan.initial_metadata_object->getArray(Iceberg::f_schemas);
        for (size_t i = 0; i < schemas->size(); ++i)
        {
            if (schemas->getObject(static_cast<UInt32>(i))->getValue<Int32>(Iceberg::f_schema_id) == current_schema_id)
            {
                current_schema = schemas->getObject(static_cast<UInt32>(i));
                break;
            }
        }
        /// The helper rejects a null current_schema, so no explicit check is needed here.
        validateInputSchemaMatchesCurrentIcebergSchema(
            persistent_table_components.schema_processor,
            current_schema,
            static_cast<Int32>(current_schema_id),
            sample_block_->getNamesAndTypesList(),
            /*allow_missing_fields=*/false);

        /// Every data file is rewritten under the default partition spec, so its partition tuple must have that spec's arity.
        const auto default_spec_id = plan.initial_metadata_object->getValue<Int32>(Iceberg::f_default_spec_id);
        Poco::JSON::Array::Ptr default_spec_fields;
        if (const auto partition_specs = plan.initial_metadata_object->getArray(Iceberg::f_partition_specs))
            for (UInt32 i = 0; i < partition_specs->size(); ++i)
                if (partition_specs->getObject(i)->getValue<Int32>(Iceberg::f_spec_id) == default_spec_id)
                    default_spec_fields = partition_specs->getObject(i)->getArray(Iceberg::f_fields);
        if (!default_spec_fields)
            throw Exception(
                ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION,
                "Iceberg table metadata has no partition spec with the default spec id {}",
                default_spec_id);
        for (size_t i = 0; i < plan.partitions.size(); ++i)
        {
            const auto tuple_size = plan.partition_encoder.getPartitionValue(i).size();
            if (!plan.partitions[i].empty() && tuple_size != default_spec_fields->size())
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Iceberg compaction cannot rewrite data file '{}' under the default partition spec {}: its partition tuple has {} "
                    "values but the spec defines {} fields (e.g. after a partition spec change). The table is left unchanged.",
                    plan.partitions[i].front()->data_object_info->getPath(),
                    default_spec_id,
                    tuple_size,
                    default_spec_fields->size());
        }

        /// writeMetadataFiles re-tags every rewritten file with the current schema, so reject files written under
        /// another schema. Check before writeDataFiles, which leaves no cleanup behind.
        for (const auto & info : plan.data_file_validation_infos)
        {
            if (info.read_schema_id != static_cast<Int32>(current_schema_id))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Cannot compact Iceberg table: data file '{}' was written under schema-id {} but the current "
                    "schema-id is {}. Compaction rewrites files under the current schema without applying per-file "
                    "schema evolution, so this would commit the file's values under the wrong field ids. Rewrite or "
                    "re-insert the affected data before compacting across a schema evolution.",
                    info.path,
                    info.read_schema_id,
                    current_schema_id);
        }

        /// The partition tuples are reused as is, so they are only valid under the default spec if each data file was written
        /// with the same partition fields: the same source columns and transforms in the same order. A spec with the same
        /// number of fields but other sources, e.g. `identity(a)` after the default spec changed to `identity(b)`, would make
        /// the rewritten files claim wrong partition values.
        for (const auto & partition : plan.partitions)
        {
            for (const auto & data_file : partition)
            {
                const auto & data_file_specification = *data_file->partition_specification;
                bool same_fields = data_file_specification.size() == default_spec_fields->size();
                for (size_t i = 0; same_fields && i < data_file_specification.size(); ++i)
                {
                    const auto default_field = default_spec_fields->getObject(static_cast<UInt32>(i));
                    same_fields = default_field->has(Iceberg::f_source_id)
                        && data_file_specification[i].source_id == default_field->getValue<Int32>(Iceberg::f_source_id)
                        && data_file_specification[i].transform_name == default_field->getValue<String>(Iceberg::f_partition_transform);
                }
                if (!same_fields)
                    throw Exception(
                        ErrorCodes::NOT_IMPLEMENTED,
                        "Iceberg compaction cannot rewrite data file '{}' under the default partition spec {}: the file was written "
                        "with other partition fields (e.g. after a partition spec change). The table is left unchanged.",
                        data_file->data_object_info->getPath(),
                        default_spec_id);
            }
        }
        std::optional<IcebergColumnSketches> column_sketches;
        if (shouldWriteIcebergTableStatisticsNdv(context_, /*catalog=*/ nullptr))
            column_sketches.emplace(*sample_block_, plan.current_schema_fields);

        auto old_files = getOldFiles(object_storage_, persistent_table_components.table_path, plan);
        writeDataFiles(
            plan,
            sample_block_,
            object_storage_,
            persistent_table_components.path_resolver,
            format_settings_,
            context_,
            write_format,
            external_storages_,
            column_sketches ? &*column_sketches : nullptr);
        if (writeMetadataFiles(
                plan,
                persistent_table_components.path_resolver,
                object_storage_,
                *external_storages_,
                context_,
                sample_block_,
                write_format,
                persistent_table_components.table_path,
                column_sketches ? &*column_sketches : nullptr))
            clearOldFiles(object_storage_, old_files);
        else
            LOG_WARNING(getLogger("IcebergCompaction"), "Compacted metadata was written but its version hint was not confirmed; old files were retained");
    }
}

}

#endif
