#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Compression/CompressionFactory.h>
#include <Storages/MergeTree/IMergeTreeDataPartWriter.h>
#include <Storages/MergeTree/IMergedBlockOutputStream.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <base/defines.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/ServerOwnedMemory.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
}

Block getIndexBlockAndPermute(const Block & block, const Names & names, const IColumnPermutation * permutation, Block * permuted_columns_cache)
{
    /// The cache is meaningful only when a permutation is applied: it stores the result
    /// of `permute()` so that subsequent lookups by name return the already-permuted column.
    /// If `permutation == nullptr`, there is nothing to amortize, so we ignore the cache.
    Block * cache = permutation ? permuted_columns_cache : nullptr;

    Block result;
    for (size_t i = 0, size = names.size(); i < size; ++i)
    {
        if (cache && cache->has(names[i]))
        {
            result.insert(i, cache->getByName(names[i]));
            continue;
        }

        auto src_column = block.getColumnOrSubcolumnByName(names[i]);
        src_column.column = removeSpecialRepresentations(src_column.column);
        src_column.column = src_column.column->convertToFullColumnIfConst();

        /// Reorder primary key columns in advance and add them to `primary_key_columns`.
        if (permutation)
            src_column.column = src_column.column->permute(*permutation, 0);

        if (cache)
            cache->insert(src_column);

        result.insert(i, src_column);
    }

    return result;
}

bool isColumnOfTypeDefaults(const IColumn & column)
{
    if (column.isConst() || column.isSparse())
        return false;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
        return nullable->hasOnlyTypeDefaults() && isColumnOfTypeDefaults(nullable->getNestedColumn());
    if (typeid_cast<const ColumnLowCardinality *>(&column) || typeid_cast<const ColumnString *>(&column) || column.isFixedAndContiguous())
        return column.hasOnlyTypeDefaults();
    return false;
}

IMergeTreeDataPartWriter::IMergeTreeDataPartWriter(
    const String & data_part_name_,
    const SerializationByName & serializations_,
    MutableDataPartStoragePtr data_part_storage_,
    const MergeTreeIndexGranularityInfo & index_granularity_info_,
    const MergeTreeSettingsPtr & storage_settings_,
    const NamesAndTypesList & columns_list_,
    const StorageMetadataPtr & metadata_snapshot_,
    const MergeTreeWriterSettings & settings_,
    MergeTreeIndexGranularityPtr index_granularity_)
    : data_part_name(data_part_name_)
    , serializations(serializations_)
    , index_granularity_info(index_granularity_info_)
    , storage_settings(storage_settings_)
    , metadata_snapshot(metadata_snapshot_)
    , columns_list(columns_list_)
    , settings(settings_)
    , with_final_mark(settings.can_use_adaptive_granularity)
    , data_part_storage(data_part_storage_)
    , index_granularity(std::move(index_granularity_))
{
}

std::optional<Columns> IMergeTreeDataPartWriter::releaseIndexColumns()
{
    if (!settings.save_primary_index_in_memory)
        return {};

    /// The memory for index was allocated without thread memory tracker.
    /// We need to deallocate it in shrinkToFit without memory tracker as well.
    ServerOwnedMemoryScope temporarily_disable_memory_tracker;

    /// `shrinkToFit` reallocates each index column to a right-sized buffer, and that buffer is the
    /// resident primary index kept for the part's whole lifetime. Route it into the dedicated arena
    /// (the reload path does the same in `loadIndex`).
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    Columns result;
    result.reserve(index_columns.size());

    for (auto & column : index_columns)
    {
        column->shrinkToFit();
        result.push_back(std::move(column));
    }

    index_columns.clear();
    return result;
}

PlainMarksByName IMergeTreeDataPartWriter::releaseCachedMarks()
{
    PlainMarksByName res;
    std::swap(cached_marks, res);
    return res;
}

PlainMarksByName IMergeTreeDataPartWriter::releaseCachedIndexMarks()
{
    PlainMarksByName res;
    std::swap(cached_index_marks, res);
    return res;
}

SerializationPtr IMergeTreeDataPartWriter::getSerialization(const String & column_name) const
{
    auto it = serializations.find(column_name);
    if (it == serializations.end())
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
            "There is no column or subcolumn {} in part {}", column_name, data_part_name);

    return it->second;
}

IMergeTreeDataPartWriter::~IMergeTreeDataPartWriter()
{
    /// The index columns are the server's (see `savePrimaryIndexRowInMemory`), also of a part that is not finished.
    ServerOwnedMemoryScope index_columns_are_the_servers;
    MutableColumns().swap(index_columns);
}


MergeTreeDataPartWriterPtr createMergeTreeDataPartCompactWriter(
        const String & data_part_name_,
        const String & logger_name_,
        const SerializationByName & serializations_,
        MutableDataPartStoragePtr data_part_storage_,
        const MergeTreeIndexGranularityInfo & index_granularity_info_,
        const MergeTreeSettingsPtr & storage_settings_,
        const NamesAndTypesList & columns_list,
        const ColumnPositions & column_positions,
        const StorageMetadataPtr & metadata_snapshot,
        const std::vector<MergeTreeIndexPtr> & indices_to_recalc,
        const String & marks_file_extension_,
        const CompressionCodecPtr & default_codec_,
        const MergeTreeWriterSettings & writer_settings,
        MergeTreeIndexGranularityPtr computed_index_granularity);

MergeTreeDataPartWriterPtr createMergeTreeDataPartWideWriter(
        const String & data_part_name_,
        const String & logger_name_,
        const SerializationByName & serializations_,
        MutableDataPartStoragePtr data_part_storage_,
        const MergeTreeIndexGranularityInfo & index_granularity_info_,
        const MergeTreeSettingsPtr & storage_settings_,
        const NamesAndTypesList & columns_list,
        const StorageMetadataPtr & metadata_snapshot,
        const std::vector<MergeTreeIndexPtr> & indices_to_recalc,
        const String & marks_file_extension_,
        const CompressionCodecPtr & default_codec_,
        const MergeTreeWriterSettings & writer_settings,
        MergeTreeIndexGranularityPtr computed_index_granularity,
        WrittenOffsetSubstreams * written_offset_substreams);

MergeTreeDataPartWriterPtr createMergeTreeDataPartWriter(
        MergeTreeDataPartType part_type,
        const String & data_part_name_,
        const String & logger_name_,
        const SerializationByName & serializations_,
        MutableDataPartStoragePtr data_part_storage_,
        const MergeTreeIndexGranularityInfo & index_granularity_info_,
        const MergeTreeSettingsPtr & storage_settings_,
        const NamesAndTypesList & columns_list,
        const ColumnPositions & column_positions,
        const StorageMetadataPtr & metadata_snapshot,
        const std::vector<MergeTreeIndexPtr> & indices_to_recalc,
        const String & marks_file_extension_,
        const CompressionCodecPtr & default_codec_,
        const MergeTreeWriterSettings & writer_settings,
        MergeTreeIndexGranularityPtr computed_index_granularity,
        WrittenOffsetSubstreams * written_offset_substreams)
{
    if (part_type == MergeTreeDataPartType::Compact)
        return createMergeTreeDataPartCompactWriter(
            data_part_name_,
            logger_name_,
            serializations_,
            data_part_storage_,
            index_granularity_info_,
            storage_settings_,
            columns_list,
            column_positions,
            metadata_snapshot,
            indices_to_recalc,
            marks_file_extension_,
            default_codec_,
            writer_settings,
            std::move(computed_index_granularity));
    if (part_type == MergeTreeDataPartType::Wide)
        return createMergeTreeDataPartWideWriter(
            data_part_name_,
            logger_name_,
            serializations_,
            data_part_storage_,
            index_granularity_info_,
            storage_settings_,
            columns_list,
            metadata_snapshot,
            indices_to_recalc,
            marks_file_extension_,
            default_codec_,
            writer_settings,
            std::move(computed_index_granularity),
            written_offset_substreams);
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown part type: {}", part_type.toString());
}

}
