#include <Storages/MergeTree/IMergedBlockOutputStream.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/IMergeTreeDataPartWriter.h>
#include <DataTypes/Utils.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/Serializations/SerializationInfoTuple.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace
{

/// Build a `SerializationInfo` for the narrowed type by reusing the matching element
/// infos from the old `SerializationInfo`. This preserves the per-element kind stack
/// (sparse vs default, etc.) and the `num_rows` / `num_defaults` statistics that the
/// reader relies on to pick the correct deserialization path.
///
/// Falls back to creating a fresh `SerializationInfo` from `new_type` if anything in
/// the structure does not match expectations (e.g. the old info is not a tuple info
/// even though `old_type` is `Tuple`, or the narrowing crosses a wrapper we don't
/// know how to unwrap).
MutableSerializationInfoPtr narrowSerializationInfo(
    const MutableSerializationInfoPtr & old_info,
    const DataTypePtr & old_type,
    const DataTypePtr & new_type)
{
    if (!old_info || !old_type)
        return new_type->createSerializationInfo({});

    /// Same type: reuse the old info as-is.
    if (new_type->equals(*old_type))
        return old_info;

    /// Tuple-to-Tuple: zip elements by name from old to new.
    if (const auto * old_tuple = typeid_cast<const DataTypeTuple *>(old_type.get()))
    {
        if (const auto * new_tuple = typeid_cast<const DataTypeTuple *>(new_type.get()))
        {
            const auto * old_info_tuple = typeid_cast<const SerializationInfoTuple *>(old_info.get());
            if (!old_info_tuple || !old_tuple->hasExplicitNames() || !new_tuple->hasExplicitNames())
                return new_type->createSerializationInfo(old_info->getSettings());

            const auto & old_names = old_tuple->getElementNames();
            const auto & old_elements = old_tuple->getElements();
            const auto & new_names = new_tuple->getElementNames();
            const auto & new_elements = new_tuple->getElements();

            std::unordered_map<String, size_t> old_name_to_index;
            for (size_t i = 0; i < old_names.size(); ++i)
                old_name_to_index.emplace(old_names[i], i);

            MutableSerializationInfos new_elem_infos;
            new_elem_infos.reserve(new_elements.size());
            for (size_t i = 0; i < new_elements.size(); ++i)
            {
                auto it = old_name_to_index.find(new_names[i]);
                if (it == old_name_to_index.end())
                {
                    /// Should not happen: narrowing only removes elements, never adds them.
                    new_elem_infos.push_back(new_elements[i]->createSerializationInfo(old_info->getSettings()));
                    continue;
                }
                const auto & old_elem_info = old_info_tuple->getElementInfo(it->second);
                new_elem_infos.push_back(narrowSerializationInfo(old_elem_info, old_elements[it->second], new_elements[i]));
            }
            return std::make_shared<SerializationInfoTuple>(std::move(new_elem_infos), Names(new_names));
        }
        /// Tuple narrowed to scalar — only happens if the original Tuple had a single named
        /// element which got fully expired. Fall through to default-info creation.
        return new_type->createSerializationInfo(old_info->getSettings());
    }

    /// Wrappers: `Array`/`Nullable`/`Map` use the base `SerializationInfo` (only `Tuple` has a
    /// dedicated subclass with per-element infos). The wrapper info carries the column-level kind
    /// (sparse vs default) and statistics, which are independent of how the inner type is shaped.
    /// So when we narrow inside an `Array(Tuple(...))` / `Map(K, Tuple(...))` / `Nullable(Tuple(...))`,
    /// the wrapper info stays valid and we hand the old wrapper info back.
    if (typeid_cast<const DataTypeArray *>(old_type.get()) && typeid_cast<const DataTypeArray *>(new_type.get()))
        return old_info;
    if (typeid_cast<const DataTypeNullable *>(old_type.get()) && typeid_cast<const DataTypeNullable *>(new_type.get()))
        return old_info;
    if (typeid_cast<const DataTypeMap *>(old_type.get()) && typeid_cast<const DataTypeMap *>(new_type.get()))
        return old_info;

    /// Anything we don't recognize: rebuild from scratch.
    return new_type->createSerializationInfo(old_info->getSettings());
}

}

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
    bool reset_columns_)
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
        new_serialization_infos = SerializationInfoByName(columns_list, info_settings);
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
    const std::map<String, NameSet> & expired_subfields_by_column_in,
    SerializationInfoByName & serialization_infos,
    MergeTreeData::DataPart::Checksums & checksums,
    NameSet * removed_unhashed_stream_names)
{
    /// For compact part we have to override whole file with data, it's not
    /// worth it
    if ((empty_columns.empty() && expired_subfields_by_column_in.empty()) || isCompactPart(data_part))
        return {};

    auto find_column = [&](const String & name)
    {
        return std::find_if(columns.begin(), columns.end(), [&](const NameAndTypePair & column) { return column.name == name; });
    };

    /// A column the part does not hold has no files to remove. Its serialization must not be
    /// looked up by name either: a column named like a subcolumn of another column (`a.size0`
    /// next to an `Array` column `a`) resolves to that subcolumn's serialization once the column
    /// itself is gone from the part, and the streams enumerated from it are the other column's -
    /// removing them would take the array's offsets away and leave the part unreadable.
    NameSet columns_to_remove;
    for (const auto & name : empty_columns)
    {
        if (find_column(name) != columns.end())
            columns_to_remove.insert(name);
    }

    /// Compute the narrowed types for columns with subfield prunings (named-`Tuple` subfields
    /// whose values in the part are all type-defaults), and promote fully-pruned columns into
    /// the top-level removal set. Columns whose type does not change are left untouched.
    std::map<String, DataTypePtr> narrowed_types;
    for (const auto & [column_name, expired_subfields] : expired_subfields_by_column_in)
    {
        if (expired_subfields.empty() || columns_to_remove.contains(column_name))
            continue;

        auto column_it = find_column(column_name);
        if (column_it == columns.end())
            continue;

        auto narrowed = narrowDataTypeByExpiredSubstreams(column_it->type, column_name, expired_subfields);
        if (!narrowed)
            columns_to_remove.insert(column_name);
        else if (!narrowed->equals(*column_it->type))
            narrowed_types.emplace(column_name, std::move(narrowed));
    }

    /// A part must keep at least one physical column: `loadColumns` and `loadIndexGranularity`
    /// throw NO_FILE_IN_DATA_PART "No columns in part" for a zero-column part.
    size_t columns_kept = 0;
    for (const auto & column : columns)
        columns_kept += !columns_to_remove.contains(column.name);

    if (columns_kept == 0 && !columns.empty())
        columns_to_remove.erase(columns.back().name);

    if (columns_to_remove.empty() && narrowed_types.empty())
        return {};

    for (const auto & column : columns_to_remove)
        LOG_TRACE(data_part->storage.log, "Skipping expired/empty column {} for part {}", column, data_part->name);

    for (const auto & [column_name, narrowed_type] : narrowed_types)
        LOG_TRACE(data_part->storage.log, "Narrowing column {} to type {} for part {} by pruning all-default subfields",
            column_name, narrowed_type->getName(), data_part->name);

    /// Collect counts for shared streams of different columns. As an example, Nested columns have shared stream with array sizes.
    /// Use the original serialization (before narrowing) so we count every stream that physically exists on disk.
    std::map<String, size_t> stream_counts;
    for (const auto & column : columns)
    {
        for (const auto & stream_name : getColumnStreams(column, columns_substreams, *data_part, checksums))
            ++stream_counts[stream_name];
    }

    NameSet remove_files;
    const String mrk_extension = data_part->getMarksFileExtension();

    auto mark_for_removal = [&](const String & owner_column_name, const ISerialization::SubstreamPath & substream_path)
    {
        auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(owner_column_name, substream_path, ".bin", checksums, data_part->storage.getSettings());

        if (!stream_name)
            return;

        /// Delete files if they are no longer shared with another column.
        size_t & stream_count = stream_counts[*stream_name];
        --stream_count;
        if (stream_count == 0)
        {
            remove_files.emplace(*stream_name + ".bin");
            remove_files.emplace(*stream_name + mrk_extension);
            if (removed_unhashed_stream_names)
            {
                /// `columns_substreams.txt` records the unhashed name; compute it directly.
                ISerialization::StreamFileNameSettings stream_file_name_settings(*data_part->storage.getSettings());
                removed_unhashed_stream_names->insert(
                    ISerialization::getFileNameForStream(owner_column_name, substream_path, stream_file_name_settings));
            }
        }
    };

    auto get_serialization = [&](const NameAndTypePair & column)
    {
        auto info_it = serialization_infos.find(column.name);
        return info_it == serialization_infos.end()
            ? IDataType::getSerialization(column, serialization_infos.getSettings())
            : IDataType::getSerialization(column, *info_it->second);
    };

    /// Whole-column removal: enumerate all substreams of the column and mark them for removal.
    for (const auto & column_name : columns_to_remove)
    {
        auto column_it = find_column(column_name);
        if (column_it == columns.end())
            continue;

        for (const auto & stream_name : getColumnStreams(*column_it, columns_substreams, *data_part, checksums))
        {
            /// Delete files if they are no longer shared with another column.
            size_t & stream_count = stream_counts[stream_name];
            --stream_count;
            if (stream_count == 0)
            {
                remove_files.emplace(stream_name + ".bin");
                remove_files.emplace(stream_name + mrk_extension);
            }
        }
        serialization_infos.erase(column_name);
    }

    /// Subfield-only removal: enumerate substreams of the original type and of the narrowed
    /// type. Any stream present in the original but absent from the narrowed type - including
    /// wrapper streams like `Array.size0` or `Nullable.null` whose owning subtree was dropped
    /// entirely - is removed.
    ///
    /// The narrowed serialization must mirror the part's actual on-disk encoding for every kept
    /// leaf - including `String` with `with_size_stream` (which adds a `.size` substream) and
    /// per-element `Sparse` / `Nullable` wrappers. We get this by narrowing the old
    /// `SerializationInfo` (which keeps each element's `KindStack` and the container's settings)
    /// and calling `getSerialization` of the narrowed type with it.
    std::map<String, MutableSerializationInfoPtr> narrowed_infos;
    for (const auto & [column_name, narrowed_type] : narrowed_types)
    {
        if (columns_to_remove.contains(column_name))
            continue;

        auto column_it = find_column(column_name);
        if (column_it == columns.end())
            continue;

        auto serialization = get_serialization(*column_it);
        if (!serialization)
            continue;

        SerializationPtr narrowed_serialization;
        if (auto info_it = serialization_infos.find(column_name); info_it != serialization_infos.end())
        {
            auto narrowed_info = narrowSerializationInfo(info_it->second, column_it->type, narrowed_type);
            narrowed_serialization = narrowed_type->getSerialization(*narrowed_info);
            narrowed_infos.emplace(column_name, std::move(narrowed_info));
        }
        else
        {
            narrowed_serialization = narrowed_type->getSerialization(serialization_infos.getSettings());
        }

        NameSet kept_streams;
        narrowed_serialization->enumerateStreams([&](const ISerialization::SubstreamPath & path)
        {
            kept_streams.insert(ISerialization::getSubcolumnNameForStream(path));
        });

        serialization->enumerateStreams([&](const ISerialization::SubstreamPath & path)
        {
            if (!kept_streams.contains(ISerialization::getSubcolumnNameForStream(path)))
                mark_for_removal(column_name, path);
        });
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
        auto remove_it = find_column(empty_column_name);
        if (remove_it != columns.end())
            columns.erase(remove_it);
    }

    /// For columns that had only some subfields pruned, replace the type with the narrowed
    /// type, and the serialization info with the narrowed one.
    for (const auto & [column_name, narrowed_type] : narrowed_types)
    {
        if (columns_to_remove.contains(column_name))
            continue;

        auto column_it = find_column(column_name);
        if (column_it == columns.end())
            continue;

        column_it->type = narrowed_type;
        if (auto info_it = narrowed_infos.find(column_name); info_it != narrowed_infos.end())
        {
            serialization_infos.erase(column_name);
            serialization_infos.emplace(column_name, info_it->second);
        }
    }

    return remove_files;
}

}
