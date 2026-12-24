#include <base/pathToString.h>
#include <Formats/FormatSettings.h>
#include <sys/types.h>

#include <optional>

#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/FailPoint.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/saturatedDuration.h>

#include <Core/Settings.h>

#include <IO/WriteBufferFromFileBase.h>
#include <Compression/CompressionFactory.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedReadBufferFromFile.h>
#include <Compression/CompressedWriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>

#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>

#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>

#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>

#include <Storages/StorageFactory.h>
#include <Storages/StorageStripeLog.h>
#include <Storages/StorageLogSettings.h>
#include <Storages/VirtualColumnUtils.h>
#include <Processors/ISource.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <QueryPipeline/Pipe.h>

#include <Backups/BackupPathUtils.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupEntryFromAppendOnlyFile.h>
#include <Backups/BackupEntryFromMemory.h>
#include <Backups/BackupEntryFromSmallFile.h>
#include <Backups/BackupEntryWrappedWith.h>
#include <Backups/IBackup.h>
#include <Backups/RestorerFromBackup.h>

#include <Disks/TemporaryFileOnDisk.h>
#include <Disks/IDiskTransaction.h>

#include <base/insertAtEnd.h>

namespace DB
{
namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_compress_block_size;
    extern const SettingsSeconds max_execution_time;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int INCORRECT_FILE_NAME;
    extern const int LOGICAL_ERROR;
    extern const int TIMEOUT_EXCEEDED;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int INCORRECT_INDEX;
    extern const int NOT_IMPLEMENTED;
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char stripe_log_sink_write_fallpoint[];
}

/// NOTE: The lock `StorageStripeLog::rwlock` is NOT kept locked while reading,
/// because we read ranges of data that do not change.
class StripeLogSource final : public ISource
{
    static Block getHeader(const NamesAndTypesList & physical, const NamesAndTypesList & virtuals)
    {
        Block res;
        for (const auto & name_type : physical)
            res.insert({name_type.type->createColumn(), name_type.type, name_type.name});
        for (const auto & name_type : virtuals)
            res.insert({name_type.type->createColumn(), name_type.type, name_type.name});
        return res;
    }

public:
    StripeLogSource(
        NamesAndTypesList physical_columns_,
        NamesAndTypesList virtual_columns_,
        std::shared_ptr<const StorageStripeLog> storage_,
        ReadSettings read_settings_,
        std::shared_ptr<const IndexForNativeFormat> indices_,
        IndexForNativeFormat::Blocks::const_iterator index_begin_,
        IndexForNativeFormat::Blocks::const_iterator index_end_,
        size_t file_size_)
        : ISource(std::make_shared<const Block>(getHeader(physical_columns_, virtual_columns_)))
        , physical_columns(std::move(physical_columns_))
        , virtual_columns(std::move(virtual_columns_))
        , storage(std::move(storage_))
        , read_settings(std::move(read_settings_))
        , indices(indices_)
        , index_begin(index_begin_)
        , index_end(index_end_)
        , file_size(file_size_)
    {
    }

    String getName() const override { return "StripeLog"; }

protected:
    Chunk generate() override
    {
        auto component_guard = Coordination::setCurrentComponent("StripeLogSource::generate");
        Columns result_columns;
        result_columns.reserve(getPort().getHeader().columns());
        fillPhysicalColumns(result_columns);

        UInt64 num_rows = result_columns.empty() ? 0 : result_columns.front()->size();
        if (!result_columns.empty())
            fillVirtualColumns(result_columns, num_rows);

        return Chunk(std::move(result_columns), num_rows);
    }

private:
    const NamesAndTypesList physical_columns;
    const NamesAndTypesList virtual_columns;
    const std::shared_ptr<const StorageStripeLog> storage;
    ReadSettings read_settings;

    std::shared_ptr<const IndexForNativeFormat> indices;
    IndexForNativeFormat::Blocks::const_iterator index_begin;
    IndexForNativeFormat::Blocks::const_iterator index_end;
    size_t file_size;

    /** optional - to create objects only on first reading
      *  and delete objects (release buffers) after the source is exhausted
      * - to save RAM when using a large number of sources.
      */
    bool started = false;
    std::optional<CompressedReadBufferFromFile> data_in;
    std::optional<NativeReader> block_in;

    void start()
    {
        if (!started)
        {
            started = true;

            String data_file_path = storage->table_path + "data.bin";
            /// `allow_different_codecs = true`: the data file is append-only, so blocks written by
            /// different inserts may use different codecs - in particular after a server upgrade that
            /// changes the default compression codec (e.g. `LZ4` -> `ZSTD`). Each compressed block is
            /// self-describing (the codec method byte is in its header), so a mixed-codec stream is valid.
            data_in.emplace(storage->disk->readFile(data_file_path, read_settings.adjustBufferSize(file_size)), /* allow_different_codecs = */ true);

            /// Limit reads to the file size that was snapshotted under the read lock.
            /// The file may have grown since (due to concurrent inserts after lock release),
            /// but we must not read beyond the snapshotted range that the index covers.
            data_in->setReadUntilPosition(file_size);

            block_in.emplace(*data_in, 0, index_begin, index_end);
        }
    }

    void fillPhysicalColumns(Columns & result_columns)
    {
        start();

        if (!block_in)
            return;

        Block res = block_in->read();

        /// Freeing memory before destroying the object.
        if (res.empty())
        {
            block_in.reset();
            data_in.reset();
            indices.reset();
            return;
        }

        /// The types of the columns of a block are written in the data file, and they are not always the types of the table:
        /// the files can be restored from a backup of a table with another definition (`allow_different_table_def`).
        /// The header of this source has the types of the table, so convert the columns to them.
        for (const auto & col : physical_columns)
            result_columns.emplace_back(castColumn(res.getByName(col.name), col.type));
    }

    void fillVirtualColumns([[maybe_unused]] Columns & result_columns, [[maybe_unused]] UInt64 num_rows) const
    {
        if (!virtual_columns.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown virtual columns: '{}'", virtual_columns.getNames());
    }
};


/// NOTE: The lock `StorageStripeLog::rwlock` is kept locked in exclusive mode while writing.
class StripeLogSink final : public SinkToStorage
{
public:
    using WriteLock = std::unique_lock<std::shared_timed_mutex>;

    explicit StripeLogSink(StorageStripeLog & storage_, const StorageMetadataPtr & metadata_snapshot_, WriteLock && lock_)
        : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
        , storage(storage_)
        , metadata_snapshot(metadata_snapshot_)
        , lock(std::move(lock_))
        , data_out_compressed(storage.disk->writeFile(storage.data_file_path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Append))
        , data_out(std::make_unique<CompressedWriteBuffer>(
              *data_out_compressed, CompressionCodecFactory::instance().getDefaultCodec(), storage.max_compress_block_size))
    {
        if (!lock)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

        /// Ensure that indices are loaded because we're going to update them.
        storage.loadIndices(lock);

        /// If there were no files, save zero file sizes to be able to rollback in case of error.
        storage.saveFileSizes(lock);

        size_t initial_data_size = storage.file_checker.getFileSize(storage.data_file_path);
        block_out = std::make_unique<NativeWriter>(*data_out, 0, std::make_shared<const Block>(metadata_snapshot->getSampleBlock()), std::nullopt, false, &storage.indices, initial_data_size);
    }

    String getName() const override { return "StripeLogSink"; }

    ~StripeLogSink() override
    {
        auto component_guard = Coordination::setCurrentComponent("StripeLogSink::~StripeLogSink");
        try
        {
            if (!done)
            {
                /// Rollback partial writes.
                /// It must not be interrupted by the memory limit: otherwise the table is left with
                /// unsaved indices in memory, which are written by the next `INSERT`.
                LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

                /// Remove excessive indices first: it cannot fail, unlike the truncation of files below.
                storage.removeUnsavedIndices(lock);

                /// No more writing.
                data_out->cancel();
                data_out.reset();

                data_out_compressed->cancel();
                data_out_compressed.reset();

                /// Truncate files to the older sizes.
                storage.file_checker.repair();
            }
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    void consume(Chunk & chunk) override
    {
        block_out->write(getHeader().cloneWithColumns(chunk.getColumns()));
    }

    void onFinish() override
    {
        auto component_guard = Coordination::setCurrentComponent("StripeLogSink::onFinish");
        if (done)
            return;

        data_out->finalize();
        data_out_compressed->finalize();

        storage.saveIndicesAndFileSizes(lock);

        storage.updateTotalRows(lock);
        ++storage.data_version;

        done = true;

        /// unlock should be done from the same thread as lock, and dtor may be
        /// called from different thread, so it should be done here (at least in
        /// case of no exceptions occurred)
        lock.unlock();
    }

private:
    StorageStripeLog & storage;
    StorageMetadataPtr metadata_snapshot;
    WriteLock lock;

    std::unique_ptr<WriteBuffer> data_out_compressed;
    std::unique_ptr<CompressedWriteBuffer> data_out;
    std::unique_ptr<NativeWriter> block_out;

    bool done = false;
};


StorageStripeLog::StorageStripeLog(
    DiskPtr disk_,
    const String & relative_path_,
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    LoadingStrictnessLevel mode,
    ContextMutablePtr context_)
    : StorageWithCommonVirtualColumns(table_id_)
    , WithMutableContext(context_)
    , disk(std::move(disk_))
    , table_path(relative_path_)
    , data_file_path(table_path + "data.bin")
    , index_file_path(table_path + "index.mrk")
    , file_checker(disk, table_path + "sizes.json")
    , max_compress_block_size(context_->getSettingsRef()[Setting::max_compress_block_size])
    , log(getLogger("StorageStripeLog"))
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);

    if (relative_path_.empty())
        throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "Storage {} requires data path", getName());

    /// Ensure the file checker is initialized.
    if (file_checker.empty())
    {
        file_checker.setEmpty(data_file_path);
        file_checker.setEmpty(index_file_path);
    }

    if (!expectsExistingState(mode))
    {
        /// create directories if they do not exist
        disk->createDirectories(table_path);
    }
    else
    {
        try
        {
            file_checker.repair();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    total_bytes = file_checker.getTotalSize();
}


StorageStripeLog::~StorageStripeLog() = default;


void StorageStripeLog::rename(const String & new_path_to_table_data, const StorageID & new_table_id)
{
    chassert(table_path != new_path_to_table_data);
    {
        disk->createDirectories(new_path_to_table_data);
        disk->moveDirectory(table_path, new_path_to_table_data);

        table_path = new_path_to_table_data;
        data_file_path = table_path + "data.bin";
        index_file_path = table_path + "index.mrk";
        file_checker.setPath(table_path + "sizes.json");
    }
    renameInMemory(new_table_id);
}


static std::chrono::seconds getLockTimeout(ContextPtr local_context)
{
    const Settings & settings = local_context->getSettingsRef();
    Int64 lock_timeout = settings[Setting::lock_acquire_timeout].totalSeconds();
    if (settings[Setting::max_execution_time].totalSeconds() != 0 && settings[Setting::max_execution_time].totalSeconds() < lock_timeout)
        lock_timeout = settings[Setting::max_execution_time].totalSeconds();
    return saturatedSeconds(lock_timeout);
}

size_t StorageStripeLog::getMaxReadStreams(size_t num_streams, ContextPtr local_context)
{
    auto component_guard = Coordination::setCurrentComponent("StorageStripeLog::getMaxReadStreams");
    const auto lock_timeout = getLockTimeout(local_context);
    loadIndices(lock_timeout);

    ReadLock lock{rwlock, lock_timeout};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    return std::min(num_streams, std::max(1uz, indices.blocks.size()));
}

VirtualColumnsDescription StorageStripeLog::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

Pipe StorageStripeLog::read(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & /*query_info*/,
    ContextPtr local_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    const size_t /*max_block_size*/,
    size_t num_streams)
{
    auto component_guard = Coordination::setCurrentComponent("StorageStripeLog::read");
    storage_snapshot->check(column_names);

    auto lock_timeout = getLockTimeout(local_context);
    loadIndices(lock_timeout);

    ReadLock lock{rwlock, lock_timeout};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    size_t data_file_size = file_checker.getFileSize(data_file_path);
    if (!data_file_size)
        return Pipe(std::make_shared<NullSource>(std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(column_names))));

    /// Filter out virtual columns - they are not stored on disk and not in the index.
    auto [physical_column_names, virtual_column_names] = VirtualColumnUtils::splitPhysicalAndVirtualColumnNames(column_names, storage_snapshot);
    auto indices_for_selected_columns = std::make_shared<IndexForNativeFormat>(indices.extractIndexForColumns(NameSet{physical_column_names.begin(), physical_column_names.end()}));
    auto physical_columns = storage_snapshot->getColumnsByNames(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), physical_column_names);
    auto virtual_columns = storage_snapshot->getColumnsByNames(GetColumnsOptions(GetColumnsOptions::All).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader), virtual_column_names);

    size_t size = indices_for_selected_columns->blocks.size();
    num_streams = std::min(num_streams, size);

    ReadSettings read_settings = local_context->getReadSettings();
    Pipes pipes;

    for (size_t stream = 0; stream < num_streams; ++stream)
    {
        IndexForNativeFormat::Blocks::const_iterator begin = indices_for_selected_columns->blocks.begin();
        IndexForNativeFormat::Blocks::const_iterator end = indices_for_selected_columns->blocks.begin();

        std::advance(begin, stream * size / num_streams);
        std::advance(end, (stream + 1) * size / num_streams);

        pipes.emplace_back(std::make_shared<StripeLogSource>(
            physical_columns, virtual_columns,
            std::static_pointer_cast<const StorageStripeLog>(shared_from_this()),
            read_settings,
            indices_for_selected_columns, begin, end, data_file_size));
    }

    /// We do not keep read lock directly at the time of reading, because we read ranges of data that do not change.

    return Pipe::unitePipes(std::move(pipes));
}


SinkToStoragePtr StorageStripeLog::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    auto component_guard = Coordination::setCurrentComponent("StorageStripeLog::write");
    WriteLock lock{rwlock, getLockTimeout(local_context)};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    return std::make_shared<StripeLogSink>(*this, metadata_snapshot, std::move(lock));
}

IStorage::DataValidationTasksPtr StorageStripeLog::getCheckTaskList(
    const std::variant<std::monostate, ASTPtr, String> & check_task_filter, ContextPtr local_context)
{
    if (!std::holds_alternative<std::monostate>(check_task_filter))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "CHECK PART/PARTITION are not supported for {}", getName());

    ReadLock lock{rwlock, getLockTimeout(local_context)};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");
    return std::make_unique<DataValidationTasks>(file_checker.getDataValidationTasks(), std::move(lock));
}

std::optional<CheckResult> StorageStripeLog::checkDataNext(DataValidationTasksPtr & check_task_list)
{
    auto component_guard = Coordination::setCurrentComponent("StorageStripeLog::checkDataNext");
    return file_checker.checkNextEntry(assert_cast<DataValidationTasks *>(check_task_list.get())->file_checker_tasks);
}

void StorageStripeLog::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr local_context, TableExclusiveLockHolder &)
{
    auto component_guard = Coordination::setCurrentComponent("StorageStripeLog::truncate");
    WriteLock lock{rwlock, getLockTimeout(local_context)};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    /// We need to remove files here instead of doing truncate because truncate can break hardlinks used by concurrent backups
    auto clear_tx = disk->createTransaction();
    clear_tx->removeFileIfExists(data_file_path);
    clear_tx->removeFileIfExists(index_file_path);
    clear_tx->removeFileIfExists(file_checker.getPath());
    clear_tx->commit();

    indices.clear();
    file_checker.setEmpty(data_file_path);
    file_checker.setEmpty(index_file_path);

    indices_loaded = true;
    num_indices_saved = 0;
    total_rows = 0;
    total_bytes = 0;
    ++data_version;
    getContext()->clearMMappedFileCache();
}


void StorageStripeLog::loadIndices(std::chrono::seconds lock_timeout)
{
    if (indices_loaded)
        return;

    /// We load indices with an exclusive lock (i.e. the write lock) because we don't want
    /// a data race between two threads trying to load indices simultaneously.
    WriteLock lock{rwlock, lock_timeout};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    loadIndices(lock);
}


void StorageStripeLog::loadIndices(const WriteLock & lock /* already locked exclusively */)
{
    if (indices_loaded)
        return;

    if (disk->existsFile(index_file_path))
    {
        /// `allow_different_codecs = true`: the index file is append-only and may mix codecs across
        /// inserts (e.g. after a server upgrade that changes the default compression codec).
        CompressedReadBufferFromFile index_in(disk->readFile(index_file_path, getContext()->getReadSettings().adjustBufferSize(4096)), /* allow_different_codecs = */ true);
        indices.read(index_in);
    }

    indices_loaded = true;
    num_indices_saved = indices.blocks.size();

    /// We need indices to calculate the number of rows, and now we have the indices.
    updateTotalRows(lock);
}


void StorageStripeLog::saveIndices(const WriteLock & /* already locked for writing */)
{
    size_t num_indices = indices.blocks.size();
    if (num_indices_saved == num_indices)
        return;

    size_t start = num_indices_saved;
    auto index_out_compressed = disk->writeFile(index_file_path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Append);
    auto index_out = std::make_unique<CompressedWriteBuffer>(*index_out_compressed);

    for (size_t i = start; i != num_indices; ++i)
        indices.blocks[i].write(*index_out);

    index_out->finalize();
    index_out_compressed->finalize();

    num_indices_saved = num_indices;
}


void StorageStripeLog::removeUnsavedIndices(const WriteLock & /* already locked for writing */)
{
    if (indices.blocks.size() > num_indices_saved)
        indices.blocks.resize(num_indices_saved);
}


void StorageStripeLog::saveFileSizes(const WriteLock & /* already locked for writing */)
{
    file_checker.updateAndSave({data_file_path, index_file_path});
    total_bytes = file_checker.getTotalSize();
}


void StorageStripeLog::saveIndicesAndFileSizes(const WriteLock & lock)
{
    /// The index file is itself one of the files whose size is recorded, so the count of saved indices
    /// is only valid while those sizes are: repair() truncates the file back to the recorded size.
    size_t num_indices_saved_before = num_indices_saved;
    try
    {
        saveIndices(lock);

        // While executing save file sizes the exception might occurs. S3::TooManyRequests for example.
        fiu_do_on(FailPoints::stripe_log_sink_write_fallpoint,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault for inserting into StipeLog table");
        });

        saveFileSizes(lock);
    }
    catch (...)
    {
        num_indices_saved = num_indices_saved_before;
        throw;
    }
}


void StorageStripeLog::updateTotalRows(const WriteLock &)
{
    if (!indices_loaded)
        return;

    size_t new_total_rows = 0;
    for (const auto & block : indices.blocks)
        new_total_rows += block.num_rows;
    total_rows = new_total_rows;
}

std::optional<UInt64> StorageStripeLog::totalRows(ContextPtr) const
{
    if (indices_loaded)
        return total_rows;

    if (!total_bytes)
        return 0;

    return {};
}

std::optional<UInt64> StorageStripeLog::totalBytes(ContextPtr) const
{
    return total_bytes;
}

std::optional<UInt128> StorageStripeLog::getModificationHash(const StorageSnapshotPtr & storage_snapshot, ContextPtr) const
{
    /// The hash relies on the table UUID to distinguish incarnations of a same-named table together with
    /// the monotonic `data_version`. Without a UUID (e.g. a table in an `Ordinary` database) DROP + CREATE
    /// restarts `data_version` from the same value, so a recreated table holding different data could
    /// produce the same hash. There is no per-incarnation identity to fold in, so fail closed.
    if (!getStorageID().hasUUID())
        return {};

    /// Sample under the read lock so the hash observes the same committed state a normal read would.
    /// An in-progress INSERT/TRUNCATE/restore holds `rwlock` exclusively and may have already changed the
    /// files without yet publishing the new `data_version`/totals; sampling without the lock could read
    /// the pre-write state while a read starting at the same moment would see post-write data, letting
    /// `query_cache_use_only_when_data_was_not_changed` serve a stale result.
    ///
    /// The lock must be non-blocking: `getModificationHash` is called while scanning `system.tables`,
    /// which can happen while this very table is being written - e.g. `CREATE ... ENGINE = Log AS SELECT
    /// * FROM system.tables` holds the write lock during its INSERT and `system.tables` then computes the
    /// new table's hash. A blocking lock would self-deadlock there. So if a write currently holds the
    /// lock, fail closed (return nullopt): a write is in progress, so we conservatively treat the data as
    /// changed rather than risk a stale-but-consistent sample.
    ReadLock lock{rwlock, std::try_to_lock};
    if (!lock)
        return {};

    SipHash hash;
    /// The table UUID distinguishes different incarnations of a table with the same name. The monotonic
    /// `data_version` (bumped on every insert, truncate and restore) guarantees the hash changes whenever
    /// the data changes, even for TRUNCATE followed by reinserting different rows with the same row/byte
    /// counts. The version resets to 0 on restart, so it is paired with the random `data_version_nonce`
    /// of this storage object.
    hash.update(getStorageID().uuid);
    hash.update(storage_snapshot->metadata->getColumns().toString(/*include_comments=*/ false));
    /// Loop-free metadata version: the column string above repeats under a reverted metadata-only `ALTER`
    /// and `data_version` does not move (no data changed). See `IStorage::getMetadataVersionForModificationHash`.
    hash.update(getMetadataVersionForModificationHash());
    hash.update(data_version_nonce);
    hash.update(data_version.load(std::memory_order_relaxed));
    hash.update(total_rows.load(std::memory_order_relaxed));
    hash.update(total_bytes.load(std::memory_order_relaxed));
    return hash.get128();
}


void StorageStripeLog::backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & /* partitions */)
{
    auto component_guard = Coordination::setCurrentComponent("StorageStripeLog::backupData");
    auto lock_timeout = getLockTimeout(backup_entries_collector.getContext());

    loadIndices(lock_timeout);

    ReadLock lock{rwlock, lock_timeout};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    if (!file_checker.getFileSize(data_file_path))
        return;

    auto temp_dir_owner = std::make_shared<TemporaryFileOnDisk>(disk, "tmp/");
    fs::path temp_dir = temp_dir_owner->getRelativePath();
    disk->createDirectories(pathToGenericString(temp_dir));

    const auto & read_settings = backup_entries_collector.getReadSettings();
    const auto & backup_settings = backup_entries_collector.getBackupSettings();
    bool copy_encrypted = !backup_settings.decrypt_files_from_encrypted_disks;
    bool allow_checksums_from_remote_paths = backup_settings.allow_checksums_from_remote_paths;

    /// data.bin
    {
        /// We make a copy of the data file because it can be changed later in write() or in truncate().
        String data_file_name = fileName(data_file_path);
        String hardlink_file_path = pathToGenericString(temp_dir / data_file_name);
        disk->createHardLink(data_file_path, hardlink_file_path);
        BackupEntryPtr backup_entry = std::make_unique<BackupEntryFromAppendOnlyFile>(
            disk, hardlink_file_path, copy_encrypted, file_checker.getFileSize(data_file_path), allow_checksums_from_remote_paths);
        backup_entry = wrapBackupEntryWith(std::move(backup_entry), temp_dir_owner);
        backup_entries_collector.addBackupEntry(joinBackupPath(data_path_in_backup, data_file_name), std::move(backup_entry));
    }

    /// index.mrk
    {
        /// We make a copy of the data file because it can be changed later in write() or in truncate().
        String index_file_name = fileName(index_file_path);
        String hardlink_file_path = pathToGenericString(temp_dir / index_file_name);
        disk->createHardLink(index_file_path, hardlink_file_path);
        BackupEntryPtr backup_entry = std::make_unique<BackupEntryFromAppendOnlyFile>(
            disk, hardlink_file_path, copy_encrypted, file_checker.getFileSize(index_file_path), allow_checksums_from_remote_paths);
        backup_entry = wrapBackupEntryWith(std::move(backup_entry), temp_dir_owner);
        backup_entries_collector.addBackupEntry(joinBackupPath(data_path_in_backup, index_file_name), std::move(backup_entry));
    }

    /// sizes.json
    String files_info_path = file_checker.getPath();
    backup_entries_collector.addBackupEntry(
        joinBackupPath(data_path_in_backup, fileName(files_info_path)), std::make_unique<BackupEntryFromSmallFile>(disk, files_info_path, read_settings, copy_encrypted));

    /// columns.txt
    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    backup_entries_collector.addBackupEntry(
        joinBackupPath(data_path_in_backup, "columns.txt"),
        std::make_unique<BackupEntryFromMemory>(metadata_snapshot->getColumns().getAllPhysical().toString()));

    /// count.txt
    size_t num_rows = 0;
    for (const auto & block : indices.blocks)
        num_rows += block.num_rows;
    backup_entries_collector.addBackupEntry(
        joinBackupPath(data_path_in_backup, "count.txt"), std::make_unique<BackupEntryFromMemory>(toString(num_rows)));
}

void StorageStripeLog::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & /* partitions */)
{
    auto backup = restorer.getBackup();
    if (!backup->hasFiles(data_path_in_backup))
        return;

    if (!restorer.isNonEmptyTableAllowed() && total_bytes)
        RestorerFromBackup::throwTableIsNotEmpty(getStorageID());

    auto lock_timeout = getLockTimeout(restorer.getContext());
    bool check_columns = !restorer.getRestoreSettings().allow_different_table_def;
    restorer.addDataRestoreTask(
        [storage = std::static_pointer_cast<StorageStripeLog>(shared_from_this()), backup, data_path_in_backup, lock_timeout, check_columns]
        { storage->restoreDataImpl(backup, data_path_in_backup, lock_timeout, check_columns); });
}

void StorageStripeLog::restoreDataImpl(
    const BackupPtr & backup, const String & data_path_in_backup, std::chrono::seconds lock_timeout, bool check_columns)
{
    auto component_guard = Coordination::setCurrentComponent("StorageStripeLog::restoreDataImpl");
    WriteLock lock{rwlock, lock_timeout};
    if (!lock)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Lock timeout exceeded");

    /// Load the indices if not loaded yet. We have to do that now because we're going to update these indices.
    loadIndices(lock);

    /// If there were no files, save zero file sizes to be able to rollback in case of error.
    saveFileSizes(lock);

    try
    {

        /// Append the data file.
        auto old_data_size = file_checker.getFileSize(data_file_path);
        String data_path_in_backup_file = joinBackupPath(data_path_in_backup, fileName(data_file_path));
        {
            if (!backup->fileExists(data_path_in_backup_file))
                throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File {} in backup is required to restore table", data_path_in_backup_file);

            backup->copyFileToDisk(data_path_in_backup_file, disk, data_file_path, WriteMode::Append, /* sync= */ false);
        }

        /// Append the index.
        {
            String index_path_in_backup = joinBackupPath(data_path_in_backup, fileName(index_file_path));
            IndexForNativeFormat extra_indices;
            if (!backup->fileExists(index_path_in_backup))
                throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File {} in backup is required to restore table", index_path_in_backup);

            auto index_in = backup->readFile(index_path_in_backup);
            /// `allow_different_codecs = true`: the backed-up index may mix codecs across inserts
            /// (e.g. if it was written across a server upgrade that changed the default codec).
            CompressedReadBuffer index_compressed_in{*index_in, /* allow_different_codecs = */ true};
            extra_indices.read(index_compressed_in);

            /// The index comes from the backup: check that reads of the table can use it on the appended data.
            auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
            const auto physical_columns = metadata_snapshot->getColumns().getAllPhysical();

            /// Adjust the offsets.
            size_t new_data_size = disk->getFileSize(data_file_path);
            for (auto & block : extra_indices.blocks)
            {
                if (block.columns.empty())
                    throw Exception(ErrorCodes::INCORRECT_INDEX, "File {} in backup has a block without columns", index_path_in_backup);
                UnorderedSetWithMemoryTracking<std::string_view> names;
                for (auto & column : block.columns)
                {
                    if (!names.insert(column.name).second)
                        throw Exception(ErrorCodes::INCORRECT_INDEX, "File {} in backup has column {} twice in a block",
                            index_path_in_backup, column.name);
                    if (column.location.offset_in_compressed_file >= new_data_size - old_data_size)
                        throw Exception(ErrorCodes::INCORRECT_INDEX, "File {} in backup refers to data outside of file {}",
                            index_path_in_backup, data_path_in_backup_file);
                    column.location.offset_in_compressed_file += old_data_size;
                }
                /// The backup has the definition of the table unless `allow_different_table_def`, so each block has all its columns.
                if (check_columns)
                    for (const auto & column : physical_columns)
                        if (!names.contains(column.name))
                            throw Exception(ErrorCodes::INCORRECT_INDEX, "File {} in backup has no column {} in a block",
                                index_path_in_backup, column.name);
            }

            {
                CompressedReadBufferFromFile data_in(
                    disk->readFile(data_file_path, getContext()->getReadSettings().adjustBufferSize(new_data_size)),
                    /* allow_different_codecs = */ true);
                data_in.setReadUntilPosition(new_data_size);
                NativeReader reader(data_in, 0, extra_indices.blocks.begin(), extra_indices.blocks.end());
                for (size_t i = 0; i != extra_indices.blocks.size(); ++i)
                {
                    Block block = reader.read();
                    if (check_columns)
                        for (const auto & column : physical_columns)
                            std::ignore = castColumn(block.getByName(column.name), column.type);
                }
            }

            insertAtEnd(indices.blocks, std::move(extra_indices.blocks));
        }

        /// Finish writing.
        saveIndicesAndFileSizes(lock);
        updateTotalRows(lock);
        ++data_version;
    }
    catch (...)
    {
        /// Rollback partial writes. It must not be interrupted by the memory limit, as in `StripeLogSink`.
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
        removeUnsavedIndices(lock);
        file_checker.repair();
        throw;
    }
}


void registerStorageStripeLog(StorageFactory & factory);
void registerStorageStripeLog(StorageFactory & factory)
{
    StorageFactory::StorageFeatures features{
        .supports_settings = true,
        .has_builtin_setting_fn = StorageLogSettings::hasBuiltin,
        .stores_data_on_disk = true,
        .supports_temporary = true,
    };

    factory.registerStorage("StripeLog", [](const StorageFactory::Arguments & args)
    {
        auto component_guard = Coordination::setCurrentComponent("registerStorageStripeLog");
        checkStorageSettingNames(args);

        if (!args.engine_args.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Engine {} doesn't support any arguments ({} given)",
                args.engine_name, args.engine_args.size());

        String disk_name = getDiskName(*args.storage_def, args.getContext());
        DiskPtr disk = args.getDisk(disk_name);

        return std::make_shared<StorageStripeLog>(
            disk,
            args.relative_data_path,
            args.table_id,
            args.columns,
            args.constraints,
            args.comment,
            args.mode,
            args.getContext());
    }, SecretArgumentsSpec{}, features, Documentation{
        .description = R"DOCS_MD(
# StripeLog table engine

<CloudNotSupportedBadge/>

This engine belongs to the family of log engines. See the common properties of log engines and their differences in the [Log Engine Family](/reference/engines/table-engines/log-family/index) article.

Use this engine in scenarios when you need to write many tables with a small amount of data (less than 1 million rows). For example, this table can be used to store incoming data batches for transformation where atomic processing of them is required. 100k instances of this table type are viable for a ClickHouse server. This table engine should be preferred over [Log](/reference/engines/table-engines/log-family/log) when a high number of tables are required. This is at the expense of read efficiency.

## Creating a table {#table_engines-stripelog-creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster]
(
    column1_name [type1] [DEFAULT|MATERIALIZED|ALIAS expr1],
    column2_name [type2] [DEFAULT|MATERIALIZED|ALIAS expr2],
    ...
) ENGINE = StripeLog
```

See the detailed description of the [CREATE TABLE](/reference/statements/create/table) query.

## Writing the data {#table_engines-stripelog-writing-the-data}

The `StripeLog` engine stores all the columns in one file. For each `INSERT` query, ClickHouse appends the data block to the end of a table file, writing columns one by one.

For each table ClickHouse writes the files:

- `data.bin` — Data file.
- `index.mrk` — File with marks. Marks contain offsets for each column of each data block inserted.

The `StripeLog` engine does not support the `ALTER UPDATE` and `ALTER DELETE` operations.

## Reading the data {#table_engines-stripelog-reading-the-data}

The file with marks allows ClickHouse to parallelize the reading of data. This means that a `SELECT` query returns rows in an unpredictable order. Use the `ORDER BY` clause to sort rows.

## Example of use {#table_engines-stripelog-example-of-use}

Creating a table:

```sql
CREATE TABLE stripe_log_table
(
    timestamp DateTime,
    message_type String,
    message String
)
ENGINE = StripeLog
```

Inserting data:

```sql
INSERT INTO stripe_log_table VALUES (now(),'REGULAR','The first regular message')
INSERT INTO stripe_log_table VALUES (now(),'REGULAR','The second regular message'),(now(),'WARNING','The first warning message')
```

We used two `INSERT` queries to create two data blocks inside the `data.bin` file.

ClickHouse uses multiple threads when selecting data. Each thread reads a separate data block and returns resulting rows independently as it finishes. As a result, the order of blocks of rows in the output does not match the order of the same blocks in the input in most cases. For example:

```sql
SELECT * FROM stripe_log_table
```

```text
┌───────────timestamp─┬─message_type─┬─message────────────────────┐
│ 2019-01-18 14:27:32 │ REGULAR      │ The second regular message │
│ 2019-01-18 14:34:53 │ WARNING      │ The first warning message  │
└─────────────────────┴──────────────┴────────────────────────────┘
┌───────────timestamp─┬─message_type─┬─message───────────────────┐
│ 2019-01-18 14:23:43 │ REGULAR      │ The first regular message │
└─────────────────────┴──────────────┴───────────────────────────┘
```

Sorting the results (ascending order by default):

```sql
SELECT * FROM stripe_log_table ORDER BY timestamp
```

```text
┌───────────timestamp─┬─message_type─┬─message────────────────────┐
│ 2019-01-18 14:23:43 │ REGULAR      │ The first regular message  │
│ 2019-01-18 14:27:32 │ REGULAR      │ The second regular message │
│ 2019-01-18 14:34:53 │ WARNING      │ The first warning message  │
└─────────────────────┴──────────────┴────────────────────────────┘
```
)DOCS_MD",
        .syntax = "ENGINE = StripeLog",
        .related = {"Log", "TinyLog"}});
}

}
