#include <base/pathToString.h>
#include <filesystem>
#include <optional>
#include <Access/Common/AccessFlags.h>
#include <Access/EnabledRowPolicies.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupEntryFromImmutableFile.h>
#include <Backups/BackupPathUtils.h>
#include <Backups/BackupSettings.h>
#include <Backups/IBackup.h>
#include <Backups/RestorerFromBackup.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Disks/IDisk.h>
#include <Disks/TemporaryFileOnDisk.h>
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
    extern const int INCORRECT_FILE_NAME;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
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
    void onPipelineFinished() override;

private:
    void cancelBuffers() noexcept;

    StorageSetOrJoinBase & table;
    StorageMetadataPtr metadata_snapshot;
    String backup_path;
    String backup_tmp_path;
    String backup_file_name;
    std::unique_ptr<WriteBufferFromFileBase> backup_buf;
    std::optional<CompressedWriteBuffer> compressed_backup_buf;
    std::optional<NativeWriter> backup_stream;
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
    if (isCancelled())
        cancelBuffers();
}

void SetOrJoinSink::cancelBuffers() noexcept
{
    if (compressed_backup_buf)
        compressed_backup_buf->cancel();
    if (backup_buf)
        backup_buf->cancel();
}


void SetOrJoinSink::consume(Chunk & chunk)
{
    auto component_guard = Coordination::setCurrentComponent("SetOrJoinSink::consume");
    Block block = getHeader().cloneWithColumns(chunk.getColumns());

    table.insertBlock(block, getContext());
    if (persistent)
    {
        if (!backup_buf)
        {
            backup_buf = table.disk->writeFile(pathToGenericString(fs::path(backup_tmp_path) / backup_file_name));
            compressed_backup_buf.emplace(*backup_buf);
            backup_stream.emplace(*compressed_backup_buf, 0, std::make_shared<const Block>(metadata_snapshot->getSampleBlock()));
        }
        backup_stream->write(block);
    }
}

void SetOrJoinSink::onFinish()
{
    auto component_guard = Coordination::setCurrentComponent("SetOrJoinSink::onFinish");
    table.finishInsert();
    setCurrentQueryMemoryDriftExpected();
    if (backup_buf)
    {
        backup_stream->flush();
        compressed_backup_buf->finalize();
        backup_buf->finalize();

        table.disk->replaceFile(pathToGenericString(fs::path(backup_tmp_path) / backup_file_name), pathToGenericString(fs::path(backup_path) / backup_file_name));

        backup_stream.reset();
        compressed_backup_buf.reset();
        backup_buf.reset();
    }
}

void SetOrJoinSink::onPipelineFinished()
{
    /// A `timeout_overflow_mode = 'break'` stop cancels the sink before `onFinish` but is a successful exit.
    if (isCancelled() && stage != Stage::Exception)
        onFinish();
}


SinkToStoragePtr StorageSetOrJoinBase::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool /*async_insert*/)
{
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
        current_set = set;
    }
    return current_set->getTotalRowCount();
}

std::optional<UInt64> StorageSet::totalBytes(ContextPtr) const
{
    SetPtr current_set;
    {
        std::lock_guard lock(mutex);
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

    Block header = metadata_snapshot->getSampleBlock();

    increment = 0;

    auto new_set = std::make_shared<Set>(SizeLimits(), 0, true);
    new_set->setHeader(header.getColumnsWithTypeAndName());
    {
        /// Table data belongs to the server, not to the query releasing it.
        ServerOwnedMemoryScope table_data_not_charged_to_the_query;
        std::lock_guard lock(mutex);
        set = new_set;
    }
}


void StorageSetOrJoinBase::restore()
{
    auto component_guard = Coordination::setCurrentComponent("StorageSetOrJoinBase::restore");
    if (!disk->existsDirectory(pathToGenericString(fs::path(path) / "tmp")))
    {
        disk->createDirectories(pathToGenericString(fs::path(path) / "tmp"));
        return;
    }

    /// Cancelling `ATTACH` discards the whole table. During `RESTORE` the table is already
    /// visible, so interrupting a read could leave part of a file in memory only.
    auto read_settings = getReadSettings();
    if (auto query_context = CurrentThread::tryGetQueryContext(); query_context && query_context->getProcessListElementSafe())
        read_settings.remote_fs_settings.interruptible_reads = true;

    /// Replay files in insertion order so that `Join` with `ANY` strictness keeps the same row for each key.
    for (const auto & [file_num, file_path] : listDataFiles())
    {
        if (file_num > increment)
            increment = file_num;

        restoreFromFile(file_path, read_settings);
    }
}


std::vector<std::pair<UInt64, String>> StorageSetOrJoinBase::listDataFiles() const
{
    static const char * file_suffix = ".bin";
    static const auto file_suffix_size = strlen(".bin");

    std::vector<std::pair<UInt64, String>> files;
    if (!disk->existsDirectory(path))
        return files;

    for (auto dir_it{disk->iterateDirectory(path)}; dir_it->isValid(); dir_it->next())
    {
        const auto & name = dir_it->name();
        const auto & file_path = dir_it->path();

        if (disk->existsFile(file_path)
            && endsWith(name, file_suffix)
            && disk->getFileSize(file_path) > 0)
        {
            UInt64 file_num = parse<UInt64>(name.substr(0, name.size() - file_suffix_size));
            files.emplace_back(file_num, file_path);
        }
    }

    std::sort(files.begin(), files.end());
    return files;
}


void StorageSetOrJoinBase::restoreFromFile(const String & file_path, const ReadSettings & read_settings)
{
    ContextPtr ctx = nullptr;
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
        insertBlock(block, ctx);
    }

    finishInsert();

    /// TODO Add speed, compressed bytes, data volume in memory, compression ratio ... Generalize all statistics logging in project.
    LOG_INFO(getLogger("StorageSetOrJoinBase"), "Loaded from backup file {}. {} rows, {}. State has {} unique rows.",
        file_path, info.rows, ReadableSize(info.bytes), getSize(ctx));
}


void StorageSetOrJoinBase::backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & /* partitions */)
{
    /// The data files are what a restart loads, so they are what the backup holds.
    /// A table with `persistent = 0` writes none, and its backup has only the metadata, as after a restart.
    std::lock_guard mutate_lock(mutate_mutex);
    auto files = listDataFiles();
    if (files.empty())
        return;

    const auto & backup_settings = backup_entries_collector.getBackupSettings();

    /// Hardlink the files: TRUNCATE or a Join mutation can remove them before the backup reads them.
    auto temp_dir_owner = std::make_shared<TemporaryFileOnDisk>(disk, "tmp/");
    String temp_dir = temp_dir_owner->getRelativePath();
    disk->createDirectories(temp_dir);

    auto directory = std::make_shared<const BackupEntryFromImmutableFile::Directory>(
        disk,
        temp_dir,
        /* copy_encrypted_= */ !backup_settings.decrypt_files_from_encrypted_disks,
        backup_settings.allow_checksums_from_remote_paths,
        temp_dir_owner);

    for (const auto & [file_num, file_path] : files)
    {
        String file_name = pathToGenericString(fs::path(file_path).filename());
        disk->createHardLink(file_path, pathToGenericString(fs::path(temp_dir) / file_name));
        backup_entries_collector.addBackupEntry(
            joinBackupPath(data_path_in_backup, file_name), std::make_shared<BackupEntryFromImmutableFile>(directory, file_name));
    }
}


void StorageSetOrJoinBase::restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & /* partitions */)
{
    auto backup = restorer.getBackup();
    if (!backup->hasFiles(data_path_in_backup))
        return;

    if (!restorer.isNonEmptyTableAllowed() && getSize(restorer.getContext()))
        RestorerFromBackup::throwTableIsNotEmpty(getStorageID());

    restorer.addDataRestoreTask(
        [storage = std::static_pointer_cast<StorageSetOrJoinBase>(shared_from_this()), backup, data_path_in_backup]
        { storage->restoreDataImpl(backup, data_path_in_backup); });
}


void StorageSetOrJoinBase::restoreDataImpl(const BackupPtr & backup, const String & data_path_in_backup)
{
    static const char * file_suffix = ".bin";
    static const auto file_suffix_size = strlen(".bin");

    std::vector<std::pair<UInt64, String>> files_in_backup;
    for (const auto & name : backup->listFiles(data_path_in_backup, /* recursive= */ false))
    {
        if (endsWith(name, file_suffix))
            files_in_backup.emplace_back(parse<UInt64>(name.substr(0, name.size() - file_suffix_size)), name);
    }
    std::sort(files_in_backup.begin(), files_in_backup.end());

    std::lock_guard mutate_lock(mutate_mutex);

    /// Load the files in the order they were written. A persistent table also keeps them as its own data files,
    /// numbered after the ones it already has, the same way an INSERT writes them.
    for (const auto & [file_num, name] : files_in_backup)
    {
        String file_name = toString(++increment) + ".bin";
        String tmp_file_path = pathToGenericString(fs::path(path) / "tmp" / file_name);

        /// Copy the file to the table's disk even for a table with `persistent = 0`: a backup of an encrypted disk keeps
        /// the file encrypted, and only an encrypted destination disk can read it.
        backup->copyFileToDisk(joinBackupPath(data_path_in_backup, name), disk, tmp_file_path, WriteMode::Rewrite, /* sync= */ false);

        /// Load the file before it becomes a data file of the table, as an INSERT does:
        /// a data file that does not load would make the table fail to load at the next start.
        try
        {
            restoreFromFile(tmp_file_path, getReadSettings());
        }
        catch (...)
        {
            disk->removeFileIfExists(tmp_file_path);
            throw;
        }

        if (persistent)
            disk->replaceFile(tmp_file_path, pathToGenericString(fs::path(path) / file_name));
        else
            disk->removeFile(tmp_file_path);
    }
}


void StorageSetOrJoinBase::rename(const String & new_path_to_table_data, const StorageID & new_table_id)
{
    /// Rename directory with data.
    disk->replaceFile(path, new_path_to_table_data);

    path = new_path_to_table_data;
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
