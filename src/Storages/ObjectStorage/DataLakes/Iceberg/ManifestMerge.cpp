#include "config.h"

#if USE_AVRO

#include <algorithm>

#include <Core/Settings.h>
#include <Core/SettingsFieldsConversionHelpers.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergFieldParseHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFileIterator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestMerge.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/logger_useful.h>
#include <Poco/String.h>

#include <cmath>

namespace DB::Setting
{
    extern const SettingsBool iceberg_insert_merge_manifests;
    extern const SettingsBool iceberg_insert_single_manifest_for_all_partitions;
    extern const SettingsUInt64 iceberg_insert_manifest_min_count_to_merge;
    extern const SettingsUInt64 iceberg_insert_manifest_target_size_bytes;
}

namespace DB::ErrorCodes
{
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace DB::Iceberg
{

DataFileColumnStatistics getColumnStatisticsForRewrite(const ParsedManifestFileEntry & entry)
{
    DataFileColumnStatistics stats;
    for (const auto & [field_id, column_info] : entry.columns_infos)
    {
        if (column_info.bytes_size.has_value())
            stats.column_sizes.emplace_back(field_id, *column_info.bytes_size);
        if (column_info.rows_count.has_value())
            stats.value_counts.emplace_back(field_id, *column_info.rows_count);
        if (column_info.nulls_count.has_value())
            stats.null_value_counts.emplace_back(field_id, *column_info.nulls_count);
        if (column_info.nans_count.has_value())
            stats.nan_value_counts.emplace_back(field_id, *column_info.nans_count);
    }
    /// Bounds stay the raw serialized bytes, so they round-trip whatever the column type.
    for (const auto & [field_id, bounds] : entry.value_bounds)
    {
        if (!bounds.first.isNull())
            stats.lower_bounds.emplace_back(field_id, bounds.first.safeGet<String>());
        if (!bounds.second.isNull())
            stats.upper_bounds.emplace_back(field_id, bounds.second.safeGet<String>());
    }
    stats.split_offsets = entry.split_offsets;
    return stats;
}

/// Lineage of an existing manifest entry with the values inherited from its manifest resolved, since an EXISTING entry requires them non-null.
DataFileEntryLineage getEntryLineageForRewrite(const ParsedManifestFileEntry & entry, const ManifestFileCacheKey & manifest)
{
    DataFileEntryLineage lineage;
    lineage.added_snapshot_id = entry.parsed_snapshot_id.value_or(manifest.added_snapshot_id);
    lineage.sequence_number = entry.parsed_sequence_number.value_or(manifest.added_sequence_number);
    /// It can differ from the data sequence number, and when null it inherits the manifest's sequence number too.
    lineage.file_sequence_number = entry.parsed_file_sequence_number.value_or(manifest.added_sequence_number);
    return lineage;
}

bool manifestHasKeyMetadata(const AvroForIcebergDeserializer & deserializer)
{
    if (!deserializer.hasPath(Iceberg::c_data_file_key_metadata))
        return false;
    for (size_t row = 0; row < deserializer.rows(); ++row)
        if (!deserializer.getValueFromRowByName(row, Iceberg::c_data_file_key_metadata).isNull())
            return true;
    return false;
}

namespace
{

bool isSamePartition(const Row & lhs, const Row & rhs)
{
    if (lhs.size() != rhs.size())
        return false;
    for (size_t i = 0; i < lhs.size(); ++i)
    {
        if (!accurateEquals(lhs[i], rhs[i]))
            return false;
        if (lhs[i].getType() == Field::Types::Float64 && rhs[i].getType() == Field::Types::Float64
            && std::signbit(lhs[i].safeGet<Float64>()) != std::signbit(rhs[i].safeGet<Float64>()))
            return false;
    }
    return true;
}

std::optional<Row> getSinglePartition(const PartitionFieldSummaries & summaries, const DataTypes & partition_types)
{
    if (summaries.size() != partition_types.size())
        return std::nullopt;

    Row partition;
    for (size_t i = 0; i < summaries.size(); ++i)
    {
        const auto & summary = summaries[i];
        if (summary.contains_nan)
            return std::nullopt;
        if (summary.contains_null)
        {
            if (summary.lower_bound || summary.upper_bound)
                return std::nullopt;
            partition.emplace_back();
            continue;
        }
        if (!summary.lower_bound || summary.lower_bound != summary.upper_bound)
            return std::nullopt;

        const auto value = removeNullable(partition_types[i])->getTypeId() == TypeIndex::UUID
            ? deserializeUUIDFromBinaryRepr(*summary.lower_bound)
            : deserializeFieldFromBinaryRepr(*summary.lower_bound, partition_types[i], /*lower_bound=*/ true, /*compensate_rounding=*/ false);
        if (!value)
            return std::nullopt;
        partition.push_back(*value);
    }
    return partition;
}

IcebergPathFromMetadata getManifestListPath(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id)
{
    const auto snapshots = metadata->getArray(f_snapshots);
    for (size_t i = 0; i < snapshots->size(); ++i)
    {
        const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
        if (snapshot->getValue<Int64>(f_metadata_snapshot_id) == snapshot_id)
            return IcebergPathFromMetadata::deserialize(snapshot->getValue<String>(f_manifest_list));
    }
    throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Iceberg metadata has no snapshot with the id {}", snapshot_id);
}

}

std::unique_ptr<MergeAppend> MergeAppend::create(
    const Poco::JSON::Object::Ptr & metadata,
    Int64 parent_snapshot_id,
    Int32 partition_spec_id,
    const DataTypes & partition_types,
    Int32 schema_id,
    const String & write_format,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ContextPtr context)
{
    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::iceberg_insert_merge_manifests] || settings[Setting::iceberg_insert_single_manifest_for_all_partitions])
        return nullptr;
    if (metadata->getValue<Int32>(f_format_version) != 2)
        return nullptr;

    std::unique_ptr<MergeAppend> merge_append(new MergeAppend);
    merge_append->min_count_to_merge = settings[Setting::iceberg_insert_manifest_min_count_to_merge];
    merge_append->target_size_bytes = settings[Setting::iceberg_insert_manifest_target_size_bytes];

    if (const auto properties = metadata->has(f_properties) ? metadata->getObject(f_properties) : nullptr)
    {
        if (properties->has("commit.manifest-merge.enabled")
            && !stringToBoolSettingValue(properties->getValue<String>("commit.manifest-merge.enabled")))
            return nullptr;
        if (properties->has("commit.manifest.min-count-to-merge"))
            merge_append->min_count_to_merge = parse<UInt64>(properties->getValue<String>("commit.manifest.min-count-to-merge"));
        if (properties->has("commit.manifest.target-size-bytes"))
            merge_append->target_size_bytes = parse<UInt64>(properties->getValue<String>("commit.manifest.target-size-bytes"));
    }

    merge_append->schema_id = schema_id;
    merge_append->write_format = write_format;
    merge_append->persistent_table_components = &persistent_table_components;
    merge_append->object_storage = object_storage;
    merge_append->context = context;

    if (parent_snapshot_id == -1)
        return merge_append;

    merge_append->parent_manifests = getManifestList(
        object_storage, persistent_table_components, context, getManifestListPath(metadata, parent_snapshot_id), getLogger("IcebergMergeAppend"));
    for (auto it = merge_append->parent_manifests.rbegin(); it != merge_append->parent_manifests.rend(); ++it)
    {
        if (it->content_type != ManifestFileContentType::DATA || it->partition_spec_id != partition_spec_id)
            continue;
        if (auto partition = getSinglePartition(it->partition_summaries, partition_types))
            merge_append->candidates.push_back({*it, std::move(*partition)});
    }
    return merge_append;
}

std::vector<ManifestEntry> MergeAppend::takeEntries(const Row & partition)
{
    auto log = getLogger("IcebergMergeAppend");
    std::vector<ManifestEntry> entries;
    std::vector<String> manifests;
    size_t total_size = 0;
    for (const auto & [manifest, manifest_partition] : candidates)
    {
        if (!isSamePartition(manifest_partition, partition))
            continue;
        if (total_size + manifest.manifest_file_byte_size > target_size_bytes)
            break;

        auto manifest_file = getManifestFile(object_storage, *persistent_table_components, context, log, manifest.manifest_file_path);
        if (manifestHasKeyMetadata(*manifest_file.getDeserializer()))
            continue;
        auto files_handle = getManifestFileEntriesHandle(manifest_file, *persistent_table_components, context, manifest, schema_id);
        const auto & files = files_handle.getFilesWithoutDeleted(FileContentType::DATA);
        if (std::any_of(
                files.begin(),
                files.end(),
                [&](const auto & file)
                {
                    return file->resolved_schema_id != schema_id || Poco::icompare(file->parsed_entry->file_format, write_format) != 0
                        || !isSamePartition(file->normalized_partition_key_value, partition);
                }))
            continue;

        for (const auto & file : files)
        {
            const auto & entry = *file->parsed_entry;
            entries.push_back(ManifestEntry{
                .path = entry.file_path_key,
                .record_count = static_cast<UInt64>(entry.record_count),
                .file_size_in_bytes = static_cast<UInt64>(entry.file_size_in_bytes),
                .partition_value = partition,
                .sort_order_id = entry.sort_order_id,
                .statistics = getColumnStatisticsForRewrite(entry),
                .existing_lineage = getEntryLineageForRewrite(entry, manifest)});
        }
        manifests.push_back(manifest.manifest_file_path.serialize());
        total_size += manifest.manifest_file_byte_size;
        LOG_DEBUG(log, "Merging manifest file {} with {} data files into the new manifest", manifests.back(), files.size());
    }

    if (manifests.size() + 1 < min_count_to_merge)
        return {};
    replaced_manifests.insert(manifests.begin(), manifests.end());
    return entries;
}

std::unordered_set<String> MergeAppend::getCarriedOverManifests() const
{
    std::unordered_set<String> carried_over;
    for (const auto & manifest : parent_manifests)
    {
        auto path = manifest.manifest_file_path.serialize();
        if (!replaced_manifests.contains(path))
            carried_over.insert(std::move(path));
    }
    return carried_over;
}

}

#endif
