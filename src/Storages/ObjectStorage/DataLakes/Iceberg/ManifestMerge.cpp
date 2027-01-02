#include "config.h"

#if USE_AVRO

#include <algorithm>

#include <Core/Settings.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/DataLakes/Common/AvroForIcebergDeserializer.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergFieldParseHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFileIterator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestMerge.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/StatelessMetadataFileGetter.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>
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

namespace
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

DataFileEntryLineage getEntryLineageForRewrite(const ParsedManifestFileEntry & entry, const ManifestFileCacheKey & manifest)
{
    DataFileEntryLineage lineage;
    lineage.added_snapshot_id = entry.parsed_snapshot_id.value_or(manifest.added_snapshot_id);
    lineage.sequence_number = entry.parsed_sequence_number.value_or(manifest.added_sequence_number);
    /// It can differ from the data sequence number, and when null it inherits the manifest's sequence number too.
    lineage.file_sequence_number = entry.parsed_file_sequence_number.value_or(manifest.added_sequence_number);
    return lineage;
}

}

ManifestEntry makeExistingManifestEntry(const ProcessedManifestFileEntry & file, const ManifestFileCacheKey & manifest)
{
    const auto & entry = *file.parsed_entry;
    return ManifestEntry{
        .path = entry.file_path_key,
        .record_count = static_cast<UInt64>(entry.record_count),
        .file_size_in_bytes = static_cast<UInt64>(entry.file_size_in_bytes),
        .partition_value = file.normalized_partition_key_value,
        .file_format = entry.file_format,
        .sort_order_id = entry.sort_order_id,
        .statistics = getColumnStatisticsForRewrite(entry),
        .existing_lineage = getEntryLineageForRewrite(entry, manifest)};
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

}

IcebergPathFromMetadata getManifestListPath(const Poco::JSON::Object::Ptr & metadata, Int64 snapshot_id)
{
    const auto snapshots = metadata->getArray(f_snapshots);
    for (size_t i = 0; i < snapshots->size(); ++i)
    {
        const auto snapshot = snapshots->getObject(static_cast<UInt32>(i));
        if (snapshot->getValue<Int64>(f_metadata_snapshot_id) == snapshot_id)
            return IcebergPathFromMetadata::deserialize(getManifestListPathForWrite(snapshot));
    }
    throw Exception(ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION, "Iceberg metadata has no snapshot with the id {}", snapshot_id);
}

std::optional<ManifestMergeSettings> getManifestMergeSettings(const Poco::JSON::Object::Ptr & metadata, const Settings & settings)
{
    if (!settings[Setting::iceberg_insert_merge_manifests] || settings[Setting::iceberg_insert_single_manifest_for_all_partitions])
        return std::nullopt;
    if (metadata->getValue<Int32>(f_format_version) != 2)
        return std::nullopt;

    return ManifestMergeSettings{
        .min_count_to_merge = settings[Setting::iceberg_insert_manifest_min_count_to_merge],
        .target_size_bytes = settings[Setting::iceberg_insert_manifest_target_size_bytes]};
}

ManifestCompactionSearcher::ManifestCompactionSearcher(ManifestMergeSettings settings_, Int32 partition_spec_id_, DataTypes partition_types_)
    : settings(settings_)
    , partition_spec_id(partition_spec_id_)
    , partition_types(std::move(partition_types_))
{
}

void ManifestCompactionSearcher::addManifest(const ManifestFileCacheKey & manifest)
{
    if (manifest.content_type != ManifestFileContentType::DATA || manifest.partition_spec_id != partition_spec_id)
        return;
    if (auto partition = getSinglePartition(manifest.partition_summaries, partition_types))
        manifests.push_back({manifest, std::move(*partition)});
}

ManifestsToMerge ManifestCompactionSearcher::getManifestsForMerge(const Row & partition, const ReadManifestIfMergeable & read_if_mergeable) const
{
    const auto candidates_count = std::ranges::count_if(manifests, [&](const auto & candidate) { return isSamePartition(candidate.partition, partition); });
    if (static_cast<size_t>(candidates_count) + 1 < settings.min_count_to_merge)
        return {};

    ManifestsToMerge result;
    size_t total_size = 0;
    for (auto it = manifests.rbegin(); it != manifests.rend(); ++it)
    {
        if (!isSamePartition(it->partition, partition))
            continue;
        auto data_files = read_if_mergeable(it->manifest);
        if (!data_files)
            continue;
        if (total_size + it->manifest.manifest_file_byte_size > settings.target_size_bytes)
            break;
        result.push_back({it->manifest, std::move(*data_files)});
        total_size += it->manifest.manifest_file_byte_size;
    }
    if (result.size() + 1 < settings.min_count_to_merge)
        return {};
    return result;
}

std::optional<VectorWithMemoryTracking<ProcessedManifestFileEntryPtr>> readManifestIfMergeable(
    const ManifestFileCacheKey & manifest,
    const Row & partition,
    Int32 schema_id,
    Int32 table_format_version,
    const Poco::JSON::Array::Ptr & table_partition_specs,
    const String & file_format,
    const PersistentTableComponents & persistent_table_components,
    ObjectStoragePtr object_storage,
    ExternalStorageCache & external_storages,
    ContextPtr context)
{
    auto log = getLogger("IcebergManifestMerge");
    auto manifest_file = getManifestFile(
        object_storage, persistent_table_components, context, log, manifest.manifest_file_path, external_storages);
    if (manifestHasKeyMetadata(*manifest_file.getDeserializer()))
        return std::nullopt;
    auto files_handle
        = getManifestFileEntriesHandle(
            manifest_file, persistent_table_components, context, manifest, schema_id, table_format_version, table_partition_specs);
    const auto & files = files_handle.getFilesWithoutDeleted(FileContentType::DATA);
    const bool mergeable = std::none_of(
        files.begin(),
        files.end(),
        [&](const auto & file)
        {
            return file->resolved_schema_id != schema_id || Poco::icompare(file->parsed_entry->file_format, file_format) != 0
                || !isSamePartition(file->normalized_partition_key_value, partition);
        });
    if (!mergeable)
        return std::nullopt;
    return VectorWithMemoryTracking<ProcessedManifestFileEntryPtr>(files.begin(), files.end());
}

void mergeManifests(Manifest & target, const ManifestsToMerge & manifests)
{
    auto log = getLogger("IcebergManifestMerge");
    for (const auto & [manifest, data_files] : manifests)
    {
        for (const auto & file : data_files)
            target.addEntry(makeExistingManifestEntry(*file, manifest));
        LOG_DEBUG(log, "Merged manifest file {} with {} data files into {}", manifest.manifest_file_path.serialize(), data_files.size(), target.getPath().serialize());
    }
}

}

#endif
