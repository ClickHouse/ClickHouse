#include <Storages/MergeTree/MergedColumnOnlyOutputStream.h>
#include <Storages/MergeTree/MergeTreeDataPartWriterOnDisk.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <IO/WriteSettings.h>

namespace DB
{

MergedColumnOnlyOutputStream::MergedColumnOnlyOutputStream(
    const MergeTreeMutableDataPartPtr & data_part,
    MergeTreeSettingsPtr data_settings,
    const StorageMetadataPtr & metadata_snapshot_,
    const NamesAndTypesList & columns_list_,
    const MergeTreeIndices & indices_to_recalc,
    CompressionCodecPtr default_codec,
    MergeTreeIndexGranularityPtr index_granularity_ptr,
    size_t part_uncompressed_bytes,
    WrittenOffsetSubstreams * written_offset_substreams,
    bool try_adaptive_codec,
    PackedFilesWriter * external_packed_skip_indices_writer,
    StreamBaseManifestPtr stream_base_manifest,
    std::unordered_map<String, size_t> low_cardinality_raised_max_dictionary_size_by_column)
    : IMergedBlockOutputStream(
          std::move(data_settings),
          data_part->getDataPartStoragePtr(),
          metadata_snapshot_,
          columns_list_,
          /*reset_columns=*/true)
{
    /// Save marks in memory if prewarm is enabled to avoid re-reading marks file.
    auto prewarm_caches = data_part->storage.getCachesToPrewarm(part_uncompressed_bytes);
    bool save_marks_in_cache = prewarm_caches.mark_cache != nullptr || prewarm_caches.index_mark_cache != nullptr;
    /// Save primary index in memory if cache is disabled or is enabled with prewarm to avoid re-reading primary index file.
    bool save_primary_index_in_memory = !data_part->storage.getPrimaryIndexCache() || prewarm_caches.primary_index_cache;

    /// Granularity is never recomputed while writing only columns.
    /// Only merges and mutations write columns separately.
    MergeTreeWriterSettings writer_settings(
        data_part->storage.getContext()->getSettingsRef(),
        getWriteSettingsForMergeOrMutation(data_part->storage.getContext()->getWriteSettings(), data_part->storage.supportsReplication()),
        storage_settings,
        data_part,
        data_part->index_granularity_info.mark_type.adaptive,
        /*rewrite_primary_key=*/ false,
        save_marks_in_cache,
        save_primary_index_in_memory,
        /*blocks_are_granules_size=*/ false,
        try_adaptive_codec);

    writer_settings.external_packed_skip_indices_writer = external_packed_skip_indices_writer;
    writer_settings.stream_base_manifest = std::move(stream_base_manifest);
    writer_settings.low_cardinality_raised_max_dictionary_size_by_column = std::move(low_cardinality_raised_max_dictionary_size_by_column);
    writer_settings.temporary_data_scope = data_part->storage.getContext()->getSerializationSpillsParentScope();
    if (auto disk = data_part->storage.getStoragePolicy()->tryGetDiskByName(data_part_storage->getDiskName()))
    {
        writer_settings.create_part_disk_temporary_data_scope = [&storage = data_part->storage, disk](const TemporaryDataOnDiskSettings & settings)
        {
            return storage.createPartDiskTemporaryDataScope(disk, settings);
        };
    }

    writer = createMergeTreeDataPartWriter(
        data_part->getType(),
        data_part->name, data_part->storage.getLogName(), data_part->getSerializations().toSerializationByName(),
        data_part_storage, data_part->index_granularity_info,
        storage_settings,
        columns_list_,
        data_part->getColumnPositions(),
        metadata_snapshot_,
        indices_to_recalc,
        data_part->getMarksFileExtension(),
        default_codec,
        writer_settings,
        std::move(index_granularity_ptr),
        written_offset_substreams);
}

void MergedColumnOnlyOutputStream::write(const Block & block)
{
    if (!block.rows())
        return;

    writer->write(block, nullptr, nullptr);
    new_serialization_infos.add(block);
}

MergeTreeData::DataPart::Checksums MergedColumnOnlyOutputStream::fillChecksums(MergeTreeData::MutableDataPartPtr & new_part, MergeTreeDataPartChecksums & all_checksums)
{
    /// Finish columns serialization.
    MergeTreeData::DataPart::Checksums checksums;
    NameSet checksums_to_remove;
    writer->fillChecksums(checksums, checksums_to_remove);

    for (const auto & filename : checksums_to_remove)
        all_checksums.files.erase(filename);

    auto columns = new_part->getColumns();
    auto serialization_infos = new_part->getSerializationInfos();
    serialization_infos.replaceData(new_serialization_infos);

    NameSet empty_columns;
    for (const auto & column : writer->getColumnsSample())
    {
        if (new_part->expired_columns.contains(column.name))
            empty_columns.emplace(column.name);
    }
    auto removed_files = removeEmptyColumnsFromPart(new_part, columns, writer->getColumnsSubstreams(), empty_columns, serialization_infos, checksums);

    for (const String & removed_file : removed_files)
    {
        files_to_remove_after_finish.insert(removed_file);
        all_checksums.files.erase(removed_file);
    }

    new_part->setColumns(columns, serialization_infos, metadata_snapshot->getMetadataVersion());
    return checksums;
}

void MergedColumnOnlyOutputStream::finish(bool sync)
{
    writer->finish(sync);

    /// Only after the writer finishes: a disk transaction registers a written file when its buffer is finalized.
    for (const auto & file : files_to_remove_after_finish)
        data_part_storage->removeFileIfExists(file);
}

void MergedColumnOnlyOutputStream::cancel() noexcept
{
    writer->cancel();
}

}
