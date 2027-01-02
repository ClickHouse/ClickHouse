#include <Storages/MergeTree/IMergedBlockOutputStream.h>
#include <Storages/MergeTree/MergedBlockOutputStream.h>

#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/FailPoint.h>
#include <IO/HashingWriteBuffer.h>
#include <Interpreters/Context.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityConstant.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ParallelSyncFiles.h>
#include <Storages/MergeTree/StatisticsSerialization.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool enable_index_granularity_compression;
}

namespace FailPoints
{
    extern const char patch_part_index_write_empty[];
}

namespace
{

/// Stands for the writer of the columns finished by `finalizeDataFiles`, so that the finalization of the part adds what they
/// left: their checksums, substreams, granularity, primary index and marks.
class FinishedColumnsWriter final : public IMergeTreeDataPartWriter
{
public:
    FinishedColumnsWriter(
        const MergeTreeMutableDataPartPtr & part,
        const MergeTreeSettingsPtr & storage_settings_,
        const NamesAndTypesList & columns_list_,
        const StorageMetadataPtr & metadata_snapshot_,
        const MergeTreeWriterSettings & settings_,
        MergedBlockOutputStream::FinishedColumns finished_,
        std::optional<Columns> index_ = {},
        PlainMarksByName cached_marks_ = {},
        PlainMarksByName cached_index_marks_ = {},
        MergeTreeMarksBlocksFile::MarksFiles marks_blocks_ = {})
        : IMergeTreeDataPartWriter(
              part->name,
              part->getSerializations().toSerializationByName(),
              part->getDataPartStoragePtr(),
              part->index_granularity_info,
              storage_settings_,
              columns_list_,
              metadata_snapshot_,
              settings_,
              finished_.index_granularity)
        , finished(std::move(finished_))
    {
        if (index_)
        {
            /// Like the writer that built them, see `~IMergeTreeDataPartWriter`.
            ServerOwnedMemoryScope index_columns_are_the_servers;
            for (auto & column : *index_)
                index_columns.push_back(IColumn::mutate(std::move(column)));
        }
        cached_marks = std::move(cached_marks_);
        marks_blocks = std::move(marks_blocks_);
        cached_index_marks = std::move(cached_index_marks_);
    }

    void write(const Block &, const IColumnPermutation *, Block *) override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot write into the finished columns of part {}", data_part_name);
    }

    void finalizeIndexGranularity() override { }
    void fillChecksums(MergeTreeDataPartChecksums & checksums, NameSet &) override
    {
        checksums.add(MergeTreeDataPartChecksums(finished.checksums));
    }
    void finish(bool) override { }
    void cancel() noexcept override { }
    [[nodiscard]] size_t getNumberOfOpenStreams() const override { return 0; }
    [[nodiscard]] const Block & getColumnsSample() const override { return columns_sample; }
    [[nodiscard]] const ColumnsSubstreams & getColumnsSubstreams() const override { return finished.columns_substreams; }

    [[nodiscard]] const MergedBlockOutputStream::FinishedColumns & getFinishedColumns() const { return finished; }

private:
    MergedBlockOutputStream::FinishedColumns finished;
    Block columns_sample;
};

}

MergedBlockOutputStream::MergedBlockOutputStream(
    const MergeTreeMutableDataPartPtr & data_part,
    MergeTreeSettingsPtr data_settings,
    const StorageMetadataPtr & metadata_snapshot_,
    const NamesAndTypesList & columns_list_,
    const MergeTreeIndices & skip_indices,
    CompressionCodecPtr default_codec_,
    MergeTreeIndexGranularityPtr index_granularity_ptr,
    TransactionID tid,
    size_t part_uncompressed_bytes,
    bool reset_columns_,
    bool blocks_are_granules_size,
    const WriteSettings & write_settings_,
    WrittenOffsetSubstreams * written_offset_substreams,
    bool try_adaptive_codec,
    StreamBaseManifestPtr stream_base_manifest,
    std::optional<FinishedColumns> finished_columns)
    : IMergedBlockOutputStream(
          std::move(data_settings), data_part->getDataPartStoragePtr(), metadata_snapshot_, columns_list_, reset_columns_)
    , columns_list(columns_list_)
    , default_codec(default_codec_)
{
    /// Save marks in memory if prewarm is enabled to avoid re-reading marks file.
    auto prewarm_caches = data_part->storage.getCachesToPrewarm(part_uncompressed_bytes);
    bool save_marks_in_cache = prewarm_caches.mark_cache != nullptr || prewarm_caches.index_mark_cache != nullptr;
    /// Save primary index in memory if cache is disabled or is enabled with prewarm to avoid re-reading primary index file.
    bool save_primary_index_in_memory = !data_part->storage.getPrimaryIndexCache() || prewarm_caches.primary_index_cache;

    writer_settings = MergeTreeWriterSettings(
        data_part->storage.getContext()->getSettingsRef(),
        write_settings_,
        storage_settings,
        data_part,
        data_part->index_granularity_info.mark_type.adaptive,
        /* rewrite_primary_key = */ true,
        save_marks_in_cache,
        save_primary_index_in_memory,
        blocks_are_granules_size,
        try_adaptive_codec);

    writer_settings.stream_base_manifest = std::move(stream_base_manifest);
    writer_settings.temporary_data_scope = data_part->storage.getContext()->getSerializationSpillsParentScope();
    if (auto disk = data_part->storage.getStoragePolicy()->tryGetDiskByName(data_part_storage->getDiskName()))
    {
        writer_settings.create_part_disk_temporary_data_scope = [&storage = data_part->storage, disk](const TemporaryDataOnDiskSettings & settings)
        {
            return storage.createPartDiskTemporaryDataScope(disk, settings);
        };
    }

    data_part_storage->createDirectories();

    /// NOTE do not pass context for writing to system.transactions_info_log,
    /// because part may have temporary name (with temporary block numbers). Will write it later.
    data_part->version->setAndStoreCreationTID(tid, nullptr);

    /// Finished by `finalizeDataFiles` of an earlier attempt.
    if (finished_columns)
    {
        rows_count = finished_columns->index_granularity->getTotalRows();
        /// Only the columns of this stream.
        for (auto & [name, info] : new_serialization_infos)
            info->replaceData(*finished_columns->serialization_infos.at(name));
        finished_columns->serialization_infos = new_serialization_infos.clone();
        /// A resumed part has no primary index in memory: it is loaded from the file.
        auto finished_writer_settings = writer_settings;
        finished_writer_settings.save_primary_index_in_memory = false;
        /// The earlier attempt had the sizes of the blocks of the marks files it wrote, and they are not in the
        /// checkpoint. They are read from the files, so that the part gets the same `marks_blocks.dat` as a part
        /// that one attempt writes: the file has a checksum, which replicas compare.
        MergeTreeMarksBlocksFile::MarksFiles marks_blocks_of_finished_columns;
        if (writer_settings.write_marks_blocks_offsets)
            marks_blocks_of_finished_columns = MergeTreeMarksBlocksFile::readFromMarksFiles(
                data_part->getDataPartStorage(), finished_columns->checksums, data_part->storage.getContext()->getReadSettings());
        writer = std::make_unique<FinishedColumnsWriter>(
            data_part,
            storage_settings,
            columns_list,
            metadata_snapshot,
            finished_writer_settings,
            std::move(*finished_columns),
            std::optional<Columns>{},
            PlainMarksByName{},
            PlainMarksByName{},
            std::move(marks_blocks_of_finished_columns));
        return;
    }

    writer = createMergeTreeDataPartWriter(data_part->getType(),
        data_part->name,
        data_part->storage.getLogName(),
        data_part->getSerializations().toSerializationByName(),
        data_part_storage,
        data_part->index_granularity_info,
        storage_settings,
        columns_list,
        data_part->getColumnPositions(),
        metadata_snapshot,
        skip_indices,
        data_part->getMarksFileExtension(),
        default_codec,
        writer_settings,
        std::move(index_granularity_ptr),
        written_offset_substreams);
}

/// If data is pre-sorted.
void MergedBlockOutputStream::write(const Block & block)
{
    writeImpl(block, nullptr);
}

void MergedBlockOutputStream::cancel() noexcept
{
    if (writer)
        writer->cancel();
}


/** If the data is not sorted, but we pre-calculated the permutation, after which they will be sorted.
    * This method is used to save RAM, since you do not need to keep two blocks at once - the source and the sorted.
    */
void MergedBlockOutputStream::writeWithPermutation(const Block & block, const IColumn::Permutation * permutation, Block * permuted_columns_cache)
{
    writeImpl(block, permutation, permuted_columns_cache);
}

struct MergedBlockOutputStream::Finalizer::Impl
{
    IMergeTreeDataPartWriter & writer;
    MergeTreeData::MutableDataPartPtr part;
    NameSet files_to_remove_after_finish;
    std::vector<std::unique_ptr<WriteBufferFromFileBase>> written_files;
    bool sync;

    Impl(IMergeTreeDataPartWriter & writer_, MergeTreeData::MutableDataPartPtr part_, const NameSet & files_to_remove_after_finish_, bool sync_)
        : writer(writer_)
        , part(std::move(part_))
        , files_to_remove_after_finish(files_to_remove_after_finish_)
        , sync(sync_)
    {
    }

    void finish();
    void cancel() noexcept;
};

void MergedBlockOutputStream::Finalizer::finish()
{
    std::unique_ptr<Impl> to_finish = std::move(impl);
    impl.reset();
    if (to_finish)
        to_finish->finish();
}

void MergedBlockOutputStream::Finalizer::cancel() noexcept
{
    std::unique_ptr<Impl> to_cancel = std::move(impl);
    impl.reset();
    if (to_cancel)
        to_cancel->cancel();
}

void MergedBlockOutputStream::Finalizer::Impl::finish()
{
    writer.finish(sync);

    /// Finalize all files first (writes any pending bytes to the OS),
    /// then sync them in parallel — fsync of independent files can run concurrently
    /// and is a major contributor to part finalization latency when many small files are involved.
    for (auto & file : written_files)
        file->finalize();

    if (sync)
    {
        std::vector<WriteBufferFromFileBase *> files_to_sync;
        files_to_sync.reserve(written_files.size());
        for (auto & file : written_files)
            files_to_sync.push_back(file.get());
        parallelSyncFiles(files_to_sync);
    }

    for (const auto & file_name : files_to_remove_after_finish)
        part->getDataPartStorage().removeFile(file_name);
}

void MergedBlockOutputStream::Finalizer::Impl::cancel() noexcept
{
    writer.cancel();

    for (auto & file : written_files)
    {
        file->cancel();
    }
}

MergedBlockOutputStream::Finalizer::Finalizer(Finalizer &&) noexcept = default;
MergedBlockOutputStream::Finalizer & MergedBlockOutputStream::Finalizer::operator=(Finalizer &&) noexcept = default;
MergedBlockOutputStream::Finalizer::Finalizer(std::unique_ptr<Impl> impl_) : impl(std::move(impl_)) {}

MergedBlockOutputStream::Finalizer::~Finalizer()
{
    if (impl)
        cancel();
}


void MergedBlockOutputStream::finalizePart(
    const MergeTreeMutableDataPartPtr & new_part,
    const GatheredData & gathered_data,
    bool sync,
    const NamesAndTypesList * total_columns_list)
{
    finalizePartAsync(new_part, gathered_data, sync, total_columns_list).finish();
}

const MergedBlockOutputStream::FinishedColumns & MergedBlockOutputStream::finalizeDataFiles(const MergeTreeMutableDataPartPtr & part, bool sync)
{
    if (const auto * finished = dynamic_cast<const FinishedColumnsWriter *>(writer.get()))
        return finished->getFinishedColumns();

    MergeTreeDataPartChecksums checksums;
    NameSet removed;
    writer->fillChecksums(checksums, removed);
    for (const auto & name : removed)
        checksums.files.erase(name);
    auto columns_substreams = writer->getColumnsSubstreams();
    auto index_granularity = writer->getIndexGranularity();
    writer->finish(sync);
    FinishedColumns finished{
        .serialization_infos = new_serialization_infos,
        .checksums = std::move(checksums),
        .columns_substreams = std::move(columns_substreams),
        .index_granularity = std::move(index_granularity),
    };
    auto index = writer->releaseIndexColumns();
    /// Keep the marks for prewarming the caches once the part is committed.
    auto marks = writer->releaseCachedMarks();
    auto index_marks = writer->releaseCachedIndexMarks();
    /// And the sizes of the blocks of the marks files, for `marks_blocks.dat` of the part.
    auto marks_blocks = writer->releaseMarksBlocks();
    writer = std::make_unique<FinishedColumnsWriter>(
        part, storage_settings, columns_list, metadata_snapshot, writer_settings, std::move(finished),
        std::move(index), std::move(marks), std::move(index_marks), std::move(marks_blocks));

    return static_cast<FinishedColumnsWriter*>(writer.get())->getFinishedColumns();
}

MergedBlockOutputStream::Finalizer MergedBlockOutputStream::finalizePartAsync(
    const MergeTreeMutableDataPartPtr & new_part,
    const GatheredData & gathered_data,
    bool sync,
    const NamesAndTypesList * total_columns_list)
{
    /// Finish write and get checksums.
    MergeTreeData::DataPart::Checksums checksums = gathered_data.checksums;
    NameSet checksums_to_remove;

    /// Finish columns serialization.
    writer->fillChecksums(checksums, checksums_to_remove);

    for (const auto & name : checksums_to_remove)
        checksums.files.erase(name);

    LOG_TRACE(getLogger("MergedBlockOutputStream"), "filled checksums {}", new_part->getNameWithState());

    for (const auto & [projection_name, projection_part] : new_part->getProjectionParts())
    {
        checksums.addFile(
            projection_name + ".proj",
            projection_part->checksums.getTotalSizeOnDisk(),
            projection_part->checksums.getTotalChecksumUInt128());
    }

    NameSet files_to_remove_after_sync;
    if (reset_columns)
    {
        auto part_columns = total_columns_list ? *total_columns_list : columns_list;
        auto serialization_infos = new_part->getSerializationInfos();

        serialization_infos.replaceData(new_serialization_infos);
        auto columns_substreams = ColumnsSubstreams::merge(writer->getColumnsSubstreams(), gathered_data.columns_substreams, part_columns.getNames());
        files_to_remove_after_sync
            = removeEmptyColumnsFromPart(new_part, part_columns, columns_substreams, new_part->expired_columns, serialization_infos, checksums);

        new_part->setColumns(part_columns, serialization_infos, metadata_snapshot->getMetadataVersion());
    }

    std::vector<std::unique_ptr<WriteBufferFromFileBase>> written_files;
    written_files = finalizePartOnDisk(new_part, checksums, gathered_data);

    new_part->rows_count = rows_count;
    new_part->modification_time = time(nullptr);

    /// Everything assigned onto the part below (checksums, index granularity, primary index, TTL infos,
    /// column sizes) lives as long as the part and is freed by a background thread, so it must not be
    /// charged to the query writing it; see `IMergeTreeDataPart::setColumns` for why that would drift
    /// onto the per-user tracker permanently. Reset before the finalizer, which is the query's own work.
    /// Deliberately starts after `finalizePartOnDisk` above: the blocker is thread-wide and the block
    /// write must stay accounted.
    ServerOwnedMemoryScope not_charged_to_the_query;

    {
        /// The checksums map lives on the part for its whole lifetime: copy it into the part under the
        /// dedicated arena directly, rather than assigning and re-homing with a second copy later.
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        new_part->checksums = checksums;
    }
    new_part->setBytesOnDisk(checksums.getTotalSizeOnDisk());
    new_part->setBytesUncompressedOnDisk(checksums.getTotalSizeUncompressedOnDisk());
    new_part->index_granularity = writer->getIndexGranularity();
    new_part->calculateColumnsAndSecondaryIndicesSizesOnDisk();

    if ((*new_part->storage.getSettings())[MergeTreeSetting::enable_index_granularity_compression])
    {
        if (auto new_index_granularity = new_part->index_granularity->optimize())
            new_part->index_granularity = std::move(new_index_granularity);
    }

    /// For constant granularity parts (non-adaptive marks), the writer's in-memory
    /// granularity has all marks at the constant value. Fix the last mark granularity
    /// to match the actual row count, same as done when loading parts from disk.
    /// Note: the granularity pointer may be shared with the source part (mutations reuse it),
    /// so we use fixedFromRowsCount which returns a new object to avoid racing with concurrent readers.
    if (const auto * constant_granularity = dynamic_cast<const MergeTreeIndexGranularityConstant *>(new_part->index_granularity.get()))
        new_part->index_granularity = constant_granularity->fixedFromRowsCount(rows_count);

    /// It's important to set index after index granularity.
    if (auto computed_index = writer->releaseIndexColumns())
        new_part->setIndex(std::move(*computed_index), /* server_owned */ true);

    /// In mutation, existing_rows_count is already calculated in PartMergerWriter
    /// In merge situation, lightweight deleted rows was physically deleted, existing_rows_count equals rows_count
    if (!new_part->existing_rows_count.has_value())
        new_part->existing_rows_count = rows_count;

    if (default_codec != nullptr)
        new_part->default_codec = default_codec;

    /// The TTL infos and the index granularity are built during the write (in the default arenas) and
    /// assigned above; re-home them into the dedicated MergeTree arena so a freshly written part's
    /// long-lived metadata lives there, like a reloaded part's. The in-memory primary index is
    /// already built in the arena by the writer, and `checksums` was copied under the arena above.
    /// Runs for insert / merge / mutation, and for projections via each projection part's own
    /// finalize. When the feature is off, skip the O(marks) copies rather than paying them for nothing.
    if (JemallocMergeTreeArena::isEnabled())
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        /// `TTLTransform` rebuilds `ttl_infos` from scratch during the write (in the default arenas),
        /// discarding the copy re-homed at prepare time, so re-home the final maps here. `checksums`
        /// was already copied into the part under the arena above.
        reallocateByCopy(new_part->ttl_infos);
        if (new_part->index_granularity)
            new_part->index_granularity = new_part->index_granularity->clone();
    }

    not_charged_to_the_query.reset();

    auto finalizer = std::make_unique<Finalizer::Impl>(*writer, new_part, files_to_remove_after_sync, sync);
    finalizer->written_files = std::move(written_files);
    return Finalizer(std::move(finalizer));
}

MergedBlockOutputStream::WrittenFiles MergedBlockOutputStream::finalizePartOnDisk(
    const MergeTreeMutableDataPartPtr & new_part,
    MergeTreeData::DataPart::Checksums & checksums,
    const GatheredData & gathered_data)
{
    /// NOTE: You do not need to call fsync here, since it will be called later for the all written_files.
    WrittenFiles written_files;

    auto write_hashed_file = [&](const auto & filename, auto && writer)
    {
        auto out = new_part->getDataPartStorage().writeFile(filename, 4096, writer_settings.query_write_settings);
        HashingWriteBuffer out_hashing(*out);
        writer(out_hashing);
        out_hashing.finalize();
        checksums.files[filename].file_size = out_hashing.count();
        checksums.files[filename].file_hash = out_hashing.getHash();
        out->preFinalize();
        written_files.emplace_back(std::move(out));
    };

    auto write_plain_file = [&](const auto & filename, auto && writer)
    {
        auto out = new_part->getDataPartStorage().writeFile(filename, 4096, writer_settings.query_write_settings);
        writer(*out);
        out->preFinalize();
        written_files.emplace_back(std::move(out));
    };

    if (!new_part->isProjectionPart())
    {
        if (new_part->uuid != UUIDHelpers::Nil)
        {
            write_hashed_file(IMergeTreeDataPart::UUID_FILE_NAME, [&](auto & buffer)
            {
                writeUUIDText(new_part->uuid, buffer);
            });
        }

        if (new_part->storage.format_version >= MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
        {
            if (auto file = new_part->partition.store(
                    metadata_snapshot, new_part->storage.getContext(), new_part->getDataPartStorage(), checksums, writer_settings.query_write_settings))
            {
                written_files.emplace_back(std::move(file));
            }

            if (new_part->getMinMaxIndex()->initialized)
            {
                auto files = new_part->getMinMaxIndex()->store(
                    metadata_snapshot, new_part->getDataPartStorage(), checksums, storage_settings, writer_settings.query_write_settings);
                for (auto & file : files)
                    written_files.emplace_back(std::move(file));
            }
            else if (rows_count)
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR, "MinMax index was not initialized for new non-empty part {}", new_part->name);
            }

            /// Every patch part must have `source_parts.dat` on disk: `loadPatchPartIndex`
            /// throws `CORRUPTED_DATA` otherwise, including for empty covering parts.
            if (new_part->info.isPatch())
            {
                /// Writes an index without source parts, which is the corruption shape the load path
                /// rejects: a patch part that holds rows but names no part it patches. Only for tests.
                bool write_empty_index = false;
                fiu_do_on(FailPoints::patch_part_index_write_empty, { write_empty_index = true; });

                write_hashed_file(PatchPartIndex::FILENAME, [&](auto & buffer)
                {
                    const auto & patch_part_index = new_part->getPatchPartIndex();

                    if (write_empty_index)
                        patch_part_index.cloneEmpty().writeBinary(buffer);
                    else
                        patch_part_index.writeBinary(buffer);
                });
            }
        }
    }

    write_hashed_file("count.txt", [&](auto & buffer)
    {
        writeIntText(rows_count, buffer);
    });

    if (new_part->ttl_infos.needWriteTTLFile())
    {
        write_hashed_file("ttl.txt", [&](auto & buffer)
        {
            new_part->ttl_infos.write(buffer);
        });
    }

    const auto & serialization_infos = new_part->getSerializationInfos();
    if (serialization_infos.needsPersistence())
    {
        write_hashed_file(IMergeTreeDataPart::SERIALIZATION_FILE_NAME, [&](auto & buffer)
        {
            serialization_infos.writeJSON(buffer);
        });
    }

    const auto & statistics = gathered_data.statistics;
    new_part->setEstimates(statistics.getEstimates());

    if (!statistics.empty())
    {
        if (isFullPartStorage(new_part->getDataPartStorage()))
        {
            auto out = serializeStatisticsPacked(new_part->getDataPartStorage(), checksums, statistics, default_codec, writer_settings.query_write_settings, getStatisticsFileVersion(*new_part->storage.getSettings()));
            written_files.emplace_back(std::move(out));
        }
        /// Write statistics as separate compressed files in packed parts to avoid double buffering.
        else
        {
            auto files = serializeStatisticsWide(new_part->getDataPartStorage(), checksums, statistics, default_codec, writer_settings.query_write_settings, getStatisticsFileVersion(*new_part->storage.getSettings()));
            std::move(files.begin(), files.end(), std::back_inserter(written_files));
        }
    }

    write_plain_file("columns.txt", [&](auto & buffer)
    {
        new_part->getColumns().writeText(buffer);
    });

    /// Merge columns substreams from current writer and additional columns substreams
    /// from other writers (that could be used during vertical merge).
    /// If there are no additional columns substreams we still need to call merge
    /// so we will keep only columns that are present in new_part->getColumns().
    /// It may happen that new_part->getColumns() has less columns then columns substreams
    /// from writer because of expired TTL.
    auto columns_substreams = ColumnsSubstreams::merge(
        writer->getColumnsSubstreams(),
        gathered_data.columns_substreams,
        new_part->getColumns().getNames());

    if (!columns_substreams.empty())
    {
        write_plain_file(IMergeTreeDataPart::COLUMNS_SUBSTREAMS_FILE_NAME, [&](auto & buffer)
        {
            columns_substreams.writeText(buffer);
        });

        new_part->setColumnsSubstreams(columns_substreams);
    }

    if (!new_part->storage.storesMetadataVersionInPartAttributes())
    {
        write_plain_file(IMergeTreeDataPart::METADATA_VERSION_FILE_NAME, [&](auto & buffer)
        {
            writeIntText(new_part->getMetadataVersion(), buffer);
        });
    }

    if (default_codec != nullptr)
    {
        write_plain_file(IMergeTreeDataPart::DEFAULT_COMPRESSION_CODEC_FILE_NAME, [&](auto & buffer)
        {
            if (new_part->default_codec_is_approximate)
                writeText(IMergeTreeDataPart::UNKNOWN_DEFAULT_COMPRESSION_CODEC, buffer);
            else
                writeText(default_codec->getFullCodecDescription()->formatWithSecretsOneLine(), buffer);
        });
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Compression codec have to be specified for part on disk, empty for {}", new_part->name);
    }

    /// The sizes of the compressed blocks of the marks files that this writer and the writers of the gathered
    /// columns have written, see `MergeTreeMarksBlocksFile`.
    auto marks_blocks = writer->releaseMarksBlocks();
    marks_blocks.insert(marks_blocks.end(), gathered_data.marks_blocks.begin(), gathered_data.marks_blocks.end());
    if (!marks_blocks.empty())
    {
        write_hashed_file(MergeTreeMarksBlocksFile::FILE_NAME, [&](auto & buffer)
        {
            MergeTreeMarksBlocksFile::write(buffer, std::move(marks_blocks));
        });
    }

    write_plain_file("checksums.txt", [&](auto & buffer)
    {
        checksums.write(buffer);
    });

    return written_files;
}

void MergedBlockOutputStream::writeImpl(const Block & block, const IColumn::Permutation * permutation, Block * permuted_columns_cache)
{
    block.checkNumberOfRows();
    size_t rows = block.rows();
    if (!rows)
        return;

    writer->write(block, permutation, permuted_columns_cache);
    if (reset_columns)
        new_serialization_infos.add(block);

    rows_count += rows;
}

}
