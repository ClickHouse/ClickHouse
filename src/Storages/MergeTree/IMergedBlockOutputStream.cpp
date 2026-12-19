#include <Storages/MergeTree/IMergedBlockOutputStream.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/IMergeTreeDataPartWriter.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool compute_exact_num_defaults_for_sparse_columns;
    extern const MergeTreeSettingsFloat ratio_of_defaults_for_sparse_serialization;
    extern const MergeTreeSettingsMergeTreeSerializationInfoVersion serialization_info_version;
    extern const MergeTreeSettingsMergeTreeStringSerializationVersion string_serialization_version;
    extern const MergeTreeSettingsMergeTreeNullableSerializationVersion nullable_serialization_version;
    extern const MergeTreeSettingsBool propagate_types_serialization_versions_to_nested_types;
    extern const MergeTreeSettingsMergeTreeMapSerializationVersion map_serialization_version;
}

IMergedBlockOutputStream::IMergedBlockOutputStream(
    MergeTreeSettingsPtr storage_settings_,
    MutableDataPartStoragePtr data_part_storage_,
    const StorageMetadataPtr & metadata_snapshot_,
    const NamesAndTypesList & columns_list,
    bool reset_columns_,
    const SerializationInfoByName & part_serialization_infos_)
    : storage_settings(std::move(storage_settings_))
    , metadata_snapshot(metadata_snapshot_)
    , data_part_storage(std::move(data_part_storage_))
    , reset_columns(reset_columns_)
    , info_settings
    {
        static_cast<double>((*storage_settings)[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization]),
        false,
        (*storage_settings)[MergeTreeSetting::compute_exact_num_defaults_for_sparse_columns],
        (*storage_settings)[MergeTreeSetting::serialization_info_version],
        (*storage_settings)[MergeTreeSetting::string_serialization_version],
        (*storage_settings)[MergeTreeSetting::nullable_serialization_version],
        (*storage_settings)[MergeTreeSetting::map_serialization_version],
        (*storage_settings)[MergeTreeSetting::propagate_types_serialization_versions_to_nested_types],
    }
    , new_serialization_infos(info_settings)
{
    if (reset_columns)
    {
        new_serialization_infos = SerializationInfoByName(columns_list, info_settings);

        /// Keep the info for an already encoded column even when sparse serialization is disabled.
        /// Do not create entries for unrelated String columns: that would add `serialization.json`
        /// when a part is rewritten while automatic LowCardinality is disabled.
        for (const auto & column : columns_list)
        {
            auto part_info = part_serialization_infos_.tryGet(column.name);
            if (isStringOrFixedString(column.type)
                && part_info
                && ISerialization::hasKind(part_info->getKindStack(), ISerialization::Kind::LOW_CARDINALITY)
                && !new_serialization_infos.contains(column.name))
                new_serialization_infos.emplace(column.name, column.type->createSerializationInfo(info_settings));
        }
    }
}

namespace
{

/// Names of the streams of `column` present in `checksums`. The recorded substreams list them exactly. The
/// serialization is enumerated only without them: without the data it misses the streams of `Dynamic` and `JSON`.
std::vector<String> getColumnStreams(
    const NameAndTypePair & column,
    const ColumnsSubstreams & columns_substreams,
    const IMergeTreeDataPart & data_part,
    const MergeTreeDataPartChecksums & checksums)
{
    std::vector<String> streams;
    if (const auto * substreams = columns_substreams.tryGetColumnSubstreams(column.name))
    {
        for (const auto & substream : *substreams)
        {
            if (auto stream_name = IMergeTreeDataPart::getStreamNameOrHash(substream, ".bin", checksums))
                streams.push_back(std::move(*stream_name));
        }
        return streams;
    }

    data_part.getSerialization(column.name)->enumerateStreams([&](const ISerialization::SubstreamPath & substream_path)
    {
        if (auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(column, substream_path, ".bin", checksums, data_part.storage.getSettings()))
            streams.push_back(std::move(*stream_name));
    });
    return streams;
}

}

NameSet IMergedBlockOutputStream::removeEmptyColumnsFromPart(
    const MergeTreeDataPartPtr & data_part,
    NamesAndTypesList & columns,
    const ColumnsSubstreams & columns_substreams,
    const NameSet & empty_columns,
    SerializationInfoByName & serialization_infos,
    MergeTreeData::DataPart::Checksums & checksums)
{
    /// For compact part we have to override whole file with data, it's not
    /// worth it
    if (empty_columns.empty() || isCompactPart(data_part))
        return {};

    /// A part must keep at least one physical column: `loadColumns` and `loadIndexGranularity`
    /// throw NO_FILE_IN_DATA_PART "No columns in part" for a zero-column part.
    NameSet columns_to_remove = empty_columns;
    size_t columns_kept = 0;
    for (const auto & column : columns)
        columns_kept += !columns_to_remove.contains(column.name);

    if (columns_kept == 0 && !columns.empty())
        columns_to_remove.erase(columns.back().name);

    if (columns_to_remove.empty())
        return {};

    for (const auto & column : columns_to_remove)
        LOG_TRACE(data_part->storage.log, "Skipping expired/empty column {} for part {}", column, data_part->name);

    /// Collect counts for shared streams of different columns. As an example, Nested columns have shared stream with array sizes.
    std::map<String, size_t> stream_counts;
    for (const auto & column : columns)
    {
        for (const auto & stream_name : getColumnStreams(column, columns_substreams, *data_part, checksums))
            ++stream_counts[stream_name];
    }

    NameSet remove_files;
    const String mrk_extension = data_part->getMarksFileExtension();
    for (const auto & column_name : columns_to_remove)
    {
        /// A column the part does not hold has no files to remove. Its serialization must not be
        /// looked up by name either: a column named like a subcolumn of another column (`a.size0`
        /// next to an `Array` column `a`) resolves to that subcolumn's serialization once the column
        /// itself is gone from the part, and the streams enumerated from it are the other column's -
        /// removing them would take the array's offsets away and leave the part unreadable.
        auto column_it = std::find_if(
            columns.begin(), columns.end(), [&](const auto & column) { return column.name == column_name; });

        if (column_it == columns.end())
            continue;

        for (const auto & stream_name : getColumnStreams(*column_it, columns_substreams, *data_part, checksums))
        {
            /// Delete files if they are no longer shared with another column.
            if (--stream_counts[stream_name] == 0)
            {
                remove_files.emplace(stream_name + ".bin");
                remove_files.emplace(stream_name + mrk_extension);
            }
        }

        serialization_infos.erase(column_name);
    }

    /// Remove files on disk and checksums
    for (auto itr = remove_files.begin(); itr != remove_files.end();)
    {
        if (checksums.files.contains(*itr))
        {
            checksums.files.erase(*itr);
            ++itr;
        }
        else /// If we have no file in checksums it doesn't exist on disk
        {
            LOG_TRACE(data_part->storage.log, "Files {} doesn't exist in checksums so it doesn't exist on disk, will not try to remove it", *itr);
            itr = remove_files.erase(itr);
        }
    }

    /// Remove columns from columns array
    for (const String & empty_column_name : columns_to_remove)
    {
        auto find_func = [&empty_column_name](const auto & pair) -> bool
        {
            return pair.name == empty_column_name;
        };
        auto remove_it
            = std::find_if(columns.begin(), columns.end(), find_func);

        if (remove_it != columns.end())
            columns.erase(remove_it);
    }

    return remove_files;
}

}
