#include <base/pathToString.h>
#include <filesystem>
#include <optional>
#include <vector>
#include <Access/Common/AccessFlags.h>
#include <Access/EnabledRowPolicies.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Disks/IDisk.h>
#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteBufferFromFile.h>
#include <Interpreters/Context.h>
#include <Interpreters/Set.h>
#include <Parsers/ASTCreateQuery.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <QueryPipeline/ProfileInfo.h>
#include <Storages/SetSettings.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageSet.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <IO/ReadHelpers.h>

namespace fs = std::filesystem;


namespace DB
{

namespace SetSetting
{
    extern const SetSettingsString disk;
    extern const SetSettingsBool persistent;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int FAULT_INJECTED;
    extern const int INCORRECT_FILE_NAME;
    extern const int NOT_INITIALIZED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace FailPoints
{
    extern const char set_or_join_sink_pause_before_publish[];
    extern const char set_or_join_sink_pause_before_replay[];
    extern const char set_or_join_sink_pause_before_discard[];
    extern const char storage_set_fail_during_backup_replay[];
    extern const char storage_set_publish_fail_during_rollback[];
    extern const char set_or_join_sink_fail_removing_promoted_backup[];
    extern const char storage_set_or_join_fail_quarantining_backup[];
}

class SetOrJoinSink final : public SinkToStorage, WithContext
{
public:
    SetOrJoinSink(
        ContextPtr ctx, StorageSetOrJoinBase & table_, const StorageMetadataPtr & metadata_snapshot_,
        const String & backup_path_, const String & backup_tmp_path_,
        const String & backup_file_name_, bool persistent_);
    ~SetOrJoinSink() override;

    String getName() const override { return "SetOrJoinSink"; }
    void consume(Chunk & chunk) override;
    void onFinish() override;
    void onException(std::exception_ptr exception) override;
    void onPipelineFinished() override;

private:
    void cancelBuffers() noexcept;

    /// Cancel the buffers and remove the staged or promoted file. A failed `INSERT` must not
    /// leave data that would be restored after a restart.
    void discardStagedBackup() noexcept;

    StorageSetOrJoinBase & table;
    StorageMetadataPtr metadata_snapshot;
    String backup_path;
    String backup_tmp_path;
    /// The name of the staged file in `backup_tmp_path`. It is reserved when the `INSERT` starts and
    /// only has to be unique among the staged files.
    String backup_file_name;
    /// The name of the committed file in `backup_path`, assigned when the staged file is promoted.
    String promoted_file_name;
    std::unique_ptr<WriteBufferFromFileBase> backup_buf;
    std::optional<CompressedWriteBuffer> compressed_backup_buf;
    std::optional<NativeWriter> backup_stream;
    bool backup_promoted = false;
    /// Set when `onFinish` published the backup and the live state. Until then the staged file
    /// belongs to an unfinished `INSERT` and must be removed if the sink goes away.
    bool insert_finished = false;
    bool persistent;
};


SetOrJoinSink::SetOrJoinSink(
    ContextPtr ctx,
    StorageSetOrJoinBase & table_,
    const StorageMetadataPtr & metadata_snapshot_,
    const String & backup_path_,
    const String & backup_tmp_path_,
    const String & backup_file_name_,
    bool persistent_)
    : SinkToStorage(std::make_shared<const Block>(metadata_snapshot_->getSampleBlock()))
    , WithContext(ctx)
    , table(table_)
    , metadata_snapshot(metadata_snapshot_)
    , backup_path(backup_path_)
    , backup_tmp_path(backup_tmp_path_)
    , backup_file_name(backup_file_name_)
    , persistent(persistent_)
{
}

SetOrJoinSink::~SetOrJoinSink()
{
    /// Do not look at `isCancelled` here: a pipeline is also cancelled after it has completed
    /// successfully, and the backup of a finished `INSERT` must survive that.
    if (!insert_finished)
    {
        /// The rollback of a concurrently failed insert reads the committed backup files, so
        /// removing one must not interleave with it.
        std::lock_guard publish_lock(table.mutate_mutex);
        discardStagedBackup();
    }
}

void SetOrJoinSink::cancelBuffers() noexcept
{
    if (compressed_backup_buf)
        compressed_backup_buf->cancel();
    if (backup_buf)
        backup_buf->cancel();
}

void SetOrJoinSink::discardStagedBackup() noexcept
{
    if (!backup_buf)
        return;

    /// Called from `onException` and from the destructor, which are not covered by the guards of `consume` and `onFinish`.
    auto component_guard = Coordination::setCurrentComponent("SetOrJoinSink::discardStagedBackup");

    cancelBuffers();

    /// The buffers are cancelled above, so nothing writes to the file after this point. Cancelling
    /// leaves nothing behind on object storage (the metadata file is created on finalize), but a
    /// local disk keeps whatever was flushed, so remove the file explicitly in both cases.
    if (backup_promoted)
    {
        /// A promoted file left in the table directory would be replayed by the next publish and
        /// restored on restart, bringing back the rows of this failed `INSERT`. Usually it is
        /// already gone: `onFinish` discards it before leaving the publish critical section.
        table.discardPromotedBackup(promoted_file_name);
    }
    else
    {
        try
        {
            table.disk->removeFileIfExists(pathToGenericString(fs::path(backup_tmp_path) / backup_file_name));
        }
        catch (...)
        {
            tryLogCurrentException(
                getLogger("SetOrJoinSink"),
                fmt::format(
                    "Cannot remove the staged backup file {} of table {} on disk {}",
                    pathToGenericString(fs::path(backup_tmp_path) / backup_file_name),
                    table.getStorageID().getNameForLogs(),
                    table.disk->getName()));
        }
    }

    backup_stream.reset();
    compressed_backup_buf.reset();
    backup_buf.reset();
}

void SetOrJoinSink::onException(std::exception_ptr)
{
    /// If the failure happened after the backup was promoted, the live state has already been
    /// restored (`publishBackup` gives the strong exception guarantee) and the promoted file
    /// discarded by `onFinish`, so only the file of an earlier failure remains to clean up.
    FailPointInjection::pauseFailPoint(FailPoints::set_or_join_sink_pause_before_discard);

    /// The same critical section as the publish phase in `onFinish`: the rollback of a concurrently
    /// failed insert rebuilds the live state from the committed backup files, so removing the
    /// staged or promoted file must not interleave with it.
    std::lock_guard publish_lock(table.mutate_mutex);
    discardStagedBackup();
}


void SetOrJoinSink::consume(Chunk & chunk)
{
    auto component_guard = Coordination::setCurrentComponent("SetOrJoinSink::consume");
    Block block = getHeader().cloneWithColumns(chunk.getColumns());

    /// Stage blocks in a temporary backup file and keep them out of the live state until the whole
    /// file has been finalized and promoted. The backup is replayed in `onFinish`, so an INSERT
    /// does not retain a second in-memory copy of all its input blocks.
    if (persistent)
    {
        if (!backup_buf)
        {
            /// The staged blocks are published to the live state only in `onFinish`. Check right away
            /// that this query is allowed to update the state, so a query that reads from the same
            /// table fails as early as it did when blocks were inserted one by one.
            table.checkInsertIsPossible(getContext());

            backup_buf = table.disk->writeFile(pathToGenericString(fs::path(backup_tmp_path) / backup_file_name));
            compressed_backup_buf.emplace(*backup_buf);
            backup_stream.emplace(*compressed_backup_buf, 0, std::make_shared<const Block>(metadata_snapshot->getSampleBlock()));
        }
        backup_stream->write(block);
        return;
    }

    table.insertBlock(block, getContext());
}

void SetOrJoinSink::onFinish()
{
    auto component_guard = Coordination::setCurrentComponent("SetOrJoinSink::onFinish");
    if (backup_buf)
    {
        FailPointInjection::pauseFailPoint(FailPoints::set_or_join_sink_pause_before_publish);

        /// The whole publish phase (promote the staged file, then replay it into the live state)
        /// must be atomic with respect to other persistent inserts and their rollbacks: if the
        /// rollback of a concurrently failed insert rebuilt the live state from the committed
        /// backups while this insert is still replaying its own committed backup, the remaining
        /// blocks of the replay would be applied on top of a state that already contains them.
        std::lock_guard publish_lock(table.mutate_mutex);

        /// Fail before the staged file is promoted: publishing it and only then discovering that the
        /// live state cannot be updated would leave the backup and the state out of sync.
        table.checkInsertIsPossible(getContext());

        backup_stream->flush();
        compressed_backup_buf->finalize();
        backup_buf->finalize();

        /// Committed backups are replayed in the order of their numbers (on restart, and by the
        /// rebuild of the live state after a failed `INSERT` or a mutation), which must be the order
        /// in which they were published: for `Join(ANY, ...)` it decides which row of a duplicate key
        /// is kept. The number reserved in `write` does not give that order, because concurrent
        /// inserts can finish in any order, so take a new number here, in the publish critical
        /// section. It is greater than the number of every committed backup.
        promoted_file_name = toString(++table.increment) + ".bin";
        table.disk->replaceFile(pathToGenericString(fs::path(backup_tmp_path) / backup_file_name), pathToGenericString(fs::path(backup_path) / promoted_file_name));
        backup_promoted = true;

        /// From here on, any exception (a lock timeout, a failed rebuild of a lost state, a failed
        /// replay) must discard the promoted file before it leaves the publish critical section:
        /// otherwise a concurrent publish or rollback could replay the rows of this failed insert
        /// before `onException` reacquires `mutate_mutex`.
        try
        {
            FailPointInjection::pauseFailPoint(FailPoints::set_or_join_sink_pause_before_replay);

            /// Replays the promoted backup into the live state with the strong exception guarantee:
            /// if the replay fails, the state is restored before the exception leaves this call.
            table.publishBackup(pathToGenericString(fs::path(backup_path) / promoted_file_name), getContext());
        }
        catch (...)
        {
            table.discardPromotedBackup(promoted_file_name);
            throw;
        }
    }
    else
    {
        table.finishInsert();
    }
    setCurrentQueryMemoryDriftExpected();

    insert_finished = true;
}

void SetOrJoinSink::onPipelineFinished()
{
    /// A `timeout_overflow_mode = 'break'` stop cancels the sink before `onFinish` but is a successful exit.
    /// A pipeline is also cancelled after it has completed successfully, so do not publish twice.
    if (isCancelled() && stage != Stage::Exception && !insert_finished)
        onFinish();
}


SinkToStoragePtr StorageSetOrJoinBase::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool /*async_insert*/)
{
    /// Only a persistent table writes files into its directory.
    if (persistent)
        createTableDirectoryIfNeeded();

    UInt64 id = ++increment;
    return std::make_shared<SetOrJoinSink>(
        context, *this, metadata_snapshot, path, pathToGenericString(fs::path(path) / "tmp/"), toString(id) + ".bin", persistent);
}


StorageSetOrJoinBase::StorageSetOrJoinBase(
    DiskPtr disk_,
    const String & relative_path_,
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    bool persistent_)
    : StorageWithCommonVirtualColumns(table_id_), disk(disk_), persistent(persistent_)
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);

    if (relative_path_.empty())
        throw Exception(ErrorCodes::INCORRECT_FILE_NAME, "Join and Set storages require data path");

    path = relative_path_;
}

VirtualColumnsDescription StorageSetOrJoinBase::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}


StorageSet::StorageSet(
    DiskPtr disk_,
    const String & relative_path_,
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    bool persistent_)
    : StorageSetOrJoinBase{disk_, relative_path_, table_id_, columns_, constraints_, comment, persistent_}
    , set(std::make_shared<Set>(SizeLimits(), 0, true))
{
    auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    Block header = metadata_snapshot->getSampleBlock();
    set->setHeader(header.getColumnsWithTypeAndName());

    restore();
}


SetPtr StorageSet::getSet() const
{
    std::lock_guard lock(mutex);
    if (live_state_lost)
        throw Exception(ErrorCodes::NOT_INITIALIZED,
            "The in-memory state of table {} is unavailable: a failed INSERT could not be rolled back. "
            "It is rebuilt from the backup files by the next INSERT or on restart",
            getStorageID().getNameForLogs());
    return set;
}


namespace
{

void checkSetOperandAccess(const StorageID & storage_id, const ColumnsDescription & columns, const ContextPtr & context)
{
    context->checkAccess(
        AccessType::SELECT, storage_id, columns.getColumnNamesForSelectAccessCheck(columns.getNamesOfPhysical(), context, storage_id));

    auto row_policy_filter
        = context->getRowPolicyFilter(storage_id.getDatabaseName(), storage_id.getTableName(), RowPolicyFilterType::SELECT_FILTER);

    if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Cannot use table {} on the right side of IN because a row policy applies to it. "
            "The Set engine has no read path that could filter the rows",
            storage_id.getNameForLogs());
}

}

void StorageSet::checkNoRowPolicy(const ContextPtr & context) const
{
    auto metadata_snapshot = getInMemoryMetadataPtr(context, false);
    checkSetOperandAccess(getStorageID(), metadata_snapshot->getColumns(), context);
}


std::shared_ptr<StorageSet> getSetStorageFromTable(const StoragePtr & storage, const ContextPtr & context)
{
    VectorWithMemoryTracking<StorageID> alias_ids;
    UnorderedSetWithMemoryTracking<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual> visited;
    StoragePtr current = storage;

    while (current)
    {
        if (auto storage_set = castStorage<StorageSet>(current, DeferredTable::Load))
        {
            if (context && !alias_ids.empty())
            {
                const auto metadata = storage_set->getInMemoryMetadataPtr(context, false);
                for (const auto & alias_id : alias_ids)
                    checkSetOperandAccess(alias_id, metadata->getColumns(), context);
            }
            return storage_set;
        }

        auto alias = castStorage<StorageAlias>(current, DeferredTable::Load);
        /// A repeated name means a cyclic chain, which reaches no table.
        if (!alias || !visited.insert(alias->getStorageID()).second)
            return nullptr;

        alias_ids.push_back(alias->getStorageID());
        /// As in `StorageAlias::read`, the target is looked up only once the user may see it.
        current = context ? alias->getTargetTable(StorageAlias::TargetAccess{context, AccessType::SHOW_TABLES}) : alias->tryGetTargetTable();
    }

    return nullptr;
}


void StorageSet::insertBlock(const Block & block, ContextPtr)
{
    SetPtr current_set;
    {
        std::lock_guard lock(mutex);
        current_set = set;
    }
    current_set->insertFromBlock(block.getColumnsWithTypeAndName());
}

void StorageSet::finishInsert()
{
    SetPtr current_set;
    {
        std::lock_guard lock(mutex);
        current_set = set;
    }
    current_set->finishInsert();
}

SetPtr StorageSet::buildFromBackups(const String & exclude_file_name, ContextPtr context) const
{
    auto metadata_snapshot = getInMemoryMetadataPtr(context, false);
    auto new_set = std::make_shared<Set>(SizeLimits(), 0, true);
    new_set->setHeader(metadata_snapshot->getSampleBlock().getColumnsWithTypeAndName());

    forEachBackupBlock([&](const Block & block)
    {
        new_set->insertFromBlock(block.getColumnsWithTypeAndName());
    }, exclude_file_name);
    new_set->finishInsert();
    return new_set;
}

void StorageSet::publishBackup(const String & backup_file_path, ContextPtr context)
{
    /// Replay only the promoted backup into the live `Set`, so an `INSERT` costs as much as the rows it adds,
    /// and not as much as the whole table. `getSet` hands out a bare `SetPtr` and `Set::insertFromBlock` only
    /// takes the per-call `Set::rwlock`, so a running `... IN set_table` query can observe the rows of this
    /// `INSERT` while it is being published, as it always could. The backup is already complete and committed
    /// at this point, so the replay normally fails only on a memory limit. If it does, the rows must not stay:
    /// a new state is built from the other committed backups and swapped in, so that every query started
    /// afterwards sees exactly the committed rows. A query that captured the `SetPtr` before the swap keeps
    /// the rows of the failed `INSERT` until it finishes.
    const String backup_file_name = pathToString(fs::path(backup_file_path).filename());

    SetPtr current_set;
    bool rebuild_lost_state = false;
    {
        std::lock_guard lock(mutex);
        rebuild_lost_state = live_state_lost;
        current_set = set;
    }

    if (rebuild_lost_state)
    {
        /// An earlier failed `INSERT` could not be rolled back. `mutate_mutex` is held by the caller, so nothing
        /// else publishes or rebuilds the state concurrently.
        current_set = buildFromBackups(backup_file_name, context);

        /// Table data belongs to the server, not to the query releasing it.
        ServerOwnedMemoryScope table_data_not_charged_to_the_query;
        std::lock_guard lock(mutex);
        set = current_set;
        live_state_lost = false;
        LOG_INFO(getLogger("StorageSet"), "Rebuilt the in-memory state of table {} from the backup files", getStorageID().getNameForLogs());
    }

    try
    {
        forEachBlockInBackupFile(backup_file_path, [&](const Block & block)
        {
            current_set->insertFromBlock(block.getColumnsWithTypeAndName());
            fiu_do_on(FailPoints::storage_set_fail_during_backup_replay,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault while replaying the backup of an INSERT into a Set");
            });
        });
        current_set->finishInsert();
    }
    catch (...)
    {
        /// The rollback builds a second copy of the table, so it can fail as well (for example, on memory
        /// limits). The partially updated state must not stay in use then: mark it as lost, so that queries
        /// get an exception instead of the rows of the failed insert, until the next `INSERT` rebuilds it
        /// from the backup files. The rebuild skips the backup of the failed insert, which the caller
        /// discards before leaving the publish critical section.
        {
            std::lock_guard lock(mutex);
            live_state_lost = true;
        }
        try
        {
            fiu_do_on(FailPoints::storage_set_publish_fail_during_rollback,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault during the rollback of a failed INSERT into a Set");
            });
            auto rebuilt_set = buildFromBackups(backup_file_name, context);

            ServerOwnedMemoryScope table_data_not_charged_to_the_query;
            current_set.reset();
            std::lock_guard lock(mutex);
            set = std::move(rebuilt_set);
            live_state_lost = false;
        }
        catch (...)
        {
            tryLogCurrentException(
                getLogger("StorageSet"),
                fmt::format("Cannot restore the in-memory state of table {} after a failed INSERT", getStorageID().getNameForLogs()));
        }
        throw;
    }
}

size_t StorageSet::getSize(ContextPtr) const
{
    SetPtr current_set;
    {
        std::lock_guard lock(mutex);
        current_set = set;
    }
    return current_set->getTotalRowCount();
}

std::optional<UInt64> StorageSet::totalRows(ContextPtr) const
{
    SetPtr current_set;
    {
        std::lock_guard lock(mutex);
        if (live_state_lost)
            return {};
        current_set = set;
    }
    return current_set->getTotalRowCount();
}

std::optional<UInt64> StorageSet::totalBytes(ContextPtr) const
{
    SetPtr current_set;
    {
        std::lock_guard lock(mutex);
        if (live_state_lost)
            return {};
        current_set = set;
    }
    return current_set->getTotalByteCount();
}

void StorageSet::truncate(const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr, TableExclusiveLockHolder &)
{
    auto component_guard = Coordination::setCurrentComponent("StorageSet::truncate");
    if (disk->existsDirectory(path))
        disk->removeRecursive(path);
    else
        LOG_INFO(getLogger("StorageSet"), "Path {} is already removed from disk {}", path, disk->getName());

    disk->createDirectories(path);
    disk->createDirectories(pathToGenericString(fs::path(path) / "tmp/"));
    markTableDirectoryCreated();

    Block header = metadata_snapshot->getSampleBlock();

    increment = 0;
    {
        /// Backup numbers start over, so a discarded name could match a future committed backup.
        std::lock_guard mutate_lock(mutate_mutex);
        discarded_backups.clear();
    }

    auto new_set = std::make_shared<Set>(SizeLimits(), 0, true);
    new_set->setHeader(header.getColumnsWithTypeAndName());
    {
        /// Table data belongs to the server, not to the query releasing it.
        ServerOwnedMemoryScope table_data_not_charged_to_the_query;
        std::lock_guard lock(mutex);
        set = new_set;
        live_state_lost = false;
    }
}


void StorageSetOrJoinBase::restore()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSetOrJoinBase::restore");
    if (!disk->existsDirectory(pathToGenericString(fs::path(path) / "tmp")))
    {
        /// Not every disk keeps its metadata across restarts: with a non-persistent metadata type
        /// (such as `memory`, used by the `borrow_from_cache` object storage) the table directory is
        /// gone when the table is reattached. Such a disk is read-only while the cache it borrows
        /// from is not registered yet; attach the table empty then, and recreate the directory
        /// before the first write, the same way the `Log` family does. On a durable disk keep the
        /// previous behavior.
        if (!disk->keepsMetadataAcrossRestarts() && disk->isReadOnly())
        {
            std::lock_guard lock(table_directory_mutex);
            table_directory_is_missing = true;
            return;
        }
        disk->createDirectories(pathToGenericString(fs::path(path) / "tmp"));
        return;
    }

    static const char * file_suffix = ".bin";
    static const auto file_suffix_size = strlen(".bin");

    using FilePriority = std::pair<UInt64, String>;
    std::priority_queue<FilePriority, std::vector<FilePriority>, std::greater<>> backup_files;
    for (auto dir_it{disk->iterateDirectory(path)}; dir_it->isValid(); dir_it->next())
    {
        const auto & name = dir_it->name();
        const auto & file_path = dir_it->path();

        if (disk->existsFile(file_path)
            && endsWith(name, file_suffix)
            && disk->getFileSize(file_path) > 0)
        {
            /// Calculate the maximum number of available files with a backup to add the following files with large numbers.
            UInt64 file_num = parse<UInt64>(name.substr(0, name.size() - file_suffix_size));
            if (file_num > increment)
                increment = file_num;

            backup_files.push({file_num, file_path});
        }
    }

    /// Restore in the same order as blocks were written
    /// It may be important for storage Join, user expect to get the first row (unless `join_any_take_last_row` setting is set)
    /// but after restart we may have different order of blocks in memory.
    while (!backup_files.empty())
    {
        restoreFromFile(backup_files.top().second);
        backup_files.pop();
    }
}


void StorageSetOrJoinBase::createTableDirectoryIfNeeded()
{
    std::lock_guard lock(table_directory_mutex);
    if (!table_directory_is_missing)
        return;

    disk->createDirectories(pathToGenericString(fs::path(path) / "tmp"));
    table_directory_is_missing = false;
}


void StorageSetOrJoinBase::markTableDirectoryCreated()
{
    std::lock_guard lock(table_directory_mutex);
    table_directory_is_missing = false;
}


void StorageSetOrJoinBase::restoreFromFile(const String & file_path, ContextPtr context)
{
    auto read_settings = getReadSettings();
    /// A cancellation exception only fails the table load, so a killed query may stop the read.
    if (auto query_context = CurrentThread::tryGetQueryContext(); query_context && query_context->getProcessListElementSafe())
        read_settings.remote_fs_settings.interruptible_reads = true;
    auto backup_buf = disk->readFile(file_path, read_settings);
    CompressedReadBuffer compressed_backup_buf(*backup_buf);

    /// The blocks of the file carry their own types. Read them with the structure of the table as the header, so that
    /// a block with a column of another type is rejected: a set and a join choose how to read the keys by the types
    /// of the table, and do not check the columns they are given.
    auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    NativeReader backup_stream(compressed_backup_buf, metadata_snapshot->getSampleBlock(), 0);

    ProfileInfo info;
    for (Block block = backup_stream.read(); !block.empty(); block = backup_stream.read())
    {
        info.update(block);
        insertBlock(block, context);
    }

    finishInsert();

    /// TODO Add speed, compressed bytes, data volume in memory, compression ratio ... Generalize all statistics logging in project.
    LOG_INFO(getLogger("StorageSetOrJoinBase"), "Loaded from backup file {}. {} rows, {}. State has {} unique rows.",
        file_path, info.rows, ReadableSize(info.bytes), getSize(context));
}

void StorageSetOrJoinBase::forEachBackupBlock(const std::function<void(const Block &)> & callback, const String & exclude_file_name) const
{
    static const char * file_suffix = ".bin";
    static const auto file_suffix_size = strlen(".bin");

    using FilePriority = std::pair<UInt64, String>;
    std::priority_queue<FilePriority, std::vector<FilePriority>, std::greater<>> backup_files;
    for (auto dir_it{disk->iterateDirectory(path)}; dir_it->isValid(); dir_it->next())
    {
        const auto & name = dir_it->name();
        const auto & file_path = dir_it->path();
        if (name == exclude_file_name || discarded_backups.contains(name))
            continue;
        if (disk->existsFile(file_path) && endsWith(name, file_suffix) && disk->getFileSize(file_path) > 0)
            backup_files.push({parse<UInt64>(name.substr(0, name.size() - file_suffix_size)), file_path});
    }

    while (!backup_files.empty())
    {
        forEachBlockInBackupFile(backup_files.top().second, callback);
        backup_files.pop();
    }
}

void StorageSetOrJoinBase::discardPromotedBackup(const String & file_name) noexcept
{
    try
    {
        fiu_do_on(FailPoints::set_or_join_sink_fail_removing_promoted_backup,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault while removing the promoted backup of a failed INSERT");
        });
        disk->removeFileIfExists(pathToGenericString(fs::path(path) / file_name));
        return;
    }
    catch (...)
    {
        tryLogCurrentException(
            getLogger("StorageSetOrJoinBase"),
            fmt::format(
                "Cannot remove the backup file {} of a failed INSERT into table {} on disk {}",
                pathToGenericString(fs::path(path) / file_name),
                getStorageID().getNameForLogs(),
                disk->getName()));
    }

    quarantineDiscardedBackup(file_name);
}

void StorageSetOrJoinBase::quarantineDiscardedBackup(const String & file_name) noexcept
{
    try
    {
        fiu_do_on(FailPoints::storage_set_or_join_fail_quarantining_backup,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault while moving the backup of a failed INSERT out of the table directory");
        });
        const auto file_path = pathToGenericString(fs::path(path) / file_name);
        if (!disk->existsFile(file_path))
            return;
        disk->replaceFile(file_path, pathToGenericString(fs::path(path) / "tmp" / file_name));
        LOG_WARNING(getLogger("StorageSetOrJoinBase"), "Moved the backup file {} of a failed INSERT into table {} to tmp/",
            file_name, getStorageID().getNameForLogs());
        return;
    }
    catch (...)
    {
        tryLogCurrentException(
            getLogger("StorageSetOrJoinBase"),
            fmt::format(
                "Cannot move the backup file {} of a failed INSERT out of the directory of table {}. It is excluded from replays "
                "until the table is detached, but will be restored on restart unless it is removed manually",
                file_name,
                getStorageID().getNameForLogs()));
    }

    try
    {
        discarded_backups.insert(file_name);
    }
    catch (...)
    {
        tryLogCurrentException(getLogger("StorageSetOrJoinBase"), "Cannot exclude the backup file of a failed INSERT from replays");
    }
}

void StorageSetOrJoinBase::forEachBlockInBackupFile(const String & file_path, const std::function<void(const Block &)> & callback) const
{
    auto backup_buf = disk->readFile(file_path, getReadSettings());
    CompressedReadBuffer compressed_backup_buf(*backup_buf);
    /// The same as in `restoreFromFile`: read with the structure of the table as the header, so that a block with a
    /// column of another type is rejected instead of reaching a set or a join that reads the keys by the table types.
    auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    NativeReader backup_stream(compressed_backup_buf, metadata_snapshot->getSampleBlock(), 0);
    for (Block block = backup_stream.read(); !block.empty(); block = backup_stream.read())
        callback(block);
}


void StorageSetOrJoinBase::rename(const String & new_path_to_table_data, const StorageID & new_table_id)
{
    /// Rename directory with data. Use a directory move rather than `replaceFile`: on
    /// `DiskObjectStorage` `replaceFile` has file-only semantics and cannot rename a directory.
    {
        std::lock_guard lock(table_directory_mutex);
        /// If the table was attached while the disk was read-only, its directory does not exist,
        /// so there is nothing to move; just adopt the new path, and the directory will be created
        /// there before the first write.
        if (!table_directory_is_missing)
        {
            disk->createDirectories(parentPath(new_path_to_table_data));
            disk->moveDirectory(path, new_path_to_table_data);
        }

        path = new_path_to_table_data;
    }
    renameInMemory(new_table_id);
}


void registerStorageSet(StorageFactory & factory);
void registerStorageSet(StorageFactory & factory)
{
    factory.registerStorage("Set", [](const StorageFactory::Arguments & args)
    {
        if (!args.engine_args.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Engine {} doesn't support any arguments ({} given)",
                args.engine_name, args.engine_args.size());

        bool has_settings = args.storage_def->settings;
        SetSettings set_settings;
        if (has_settings)
            set_settings.loadFromQuery(*args.storage_def);

        DiskPtr disk = args.getDisk(set_settings[SetSetting::disk]);
        return std::make_shared<StorageSet>(
            disk, args.relative_data_path, args.table_id, args.columns, args.constraints, args.comment, set_settings[SetSetting::persistent]);
    }, SecretArgumentsSpec{}, StorageFactory::StorageFeatures{ .supports_settings = true, .has_builtin_setting_fn = SetSettings::hasBuiltin, .stores_data_on_disk = true, .supports_temporary = true, },
    Documentation{
        .description = R"DOCS_MD(
<Note>
In ClickHouse Cloud, if your service was created with a version earlier than 25.4, you will need to set the compatibility to at least 25.4 using  `SET compatibility=25.4`.
</Note>

A data set that is always in RAM. It is intended for use on the right side of the `IN` operator (see the section "IN operators").

You can use `INSERT` to insert data in the table. New elements will be added to the data set, while duplicates will be ignored.
But you can't perform `SELECT` from the table. The only way to retrieve data is by using it in the right half of the `IN` operator.

Data is always located in RAM. For `INSERT`, the blocks of inserted data are also written to the directory of tables on the disk. When starting the server, this data is loaded to RAM. In other words, after restarting, the data remains in place.

For a rough server restart, the block of data on the disk might be lost or damaged. In the latter case, you may need to manually delete the file with damaged data.

### Limitations and settings {#join-limitations-and-settings}

When creating a table, the following settings are applied:

#### Persistent {#persistent}

Disables persistency for the Set and [Join](/reference/engines/table-engines/special/join) table engines.

Reduces the I/O overhead. Suitable for scenarios that pursue performance and do not require persistence.

Possible values:

- 1 — Enabled.
- 0 — Disabled.

Default value: `1`.
)DOCS_MD",
        .syntax = "ENGINE = Set",
        .related = {"Join"}});
}


}
