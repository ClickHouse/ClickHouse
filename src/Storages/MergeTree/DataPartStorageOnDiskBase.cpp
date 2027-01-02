#include <base/pathToString.h>
#include <string_view>
#include <Backups/BackupPathUtils.h>
#include <Backups/BackupEntryFromImmutableFile.h>
#include <Backups/BackupSettings.h>
#include <Disks/IDiskTransaction.h>
#include <Disks/SingleDiskVolume.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Disks/TemporaryFileOnDisk.h>
#include <IO/Expect404ResponseScope.h>
#include <IO/HashingWriteBuffer.h>
#include <IO/PackedFilesReader.h>
#include <IO/PackedFilesWriter.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadPipeline.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/copyData.h>
#include <Interpreters/Context.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadataOnDisk.h>
#include <Storages/MergeTree/Backup.h>
#include <Storages/MergeTree/DataPartStorageOnDiskBase.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Storages/MergeTree/MergeTreeIndicesSerialization.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>

#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int DIRECTORY_ALREADY_EXISTS;
    extern const int NOT_ENOUGH_SPACE;
    extern const int LOGICAL_ERROR;
    extern const int FILE_DOESNT_EXIST;
    extern const int CORRUPTED_DATA;
    extern const int DATA_PART_CHANGED_ON_SHARED_STORAGE;
}

namespace
{
    /// fsync `dir_path` and every subdirectory below it (children first), so that the directory
    /// entries created by a freeze/hardlink clone become durable. Used only for local disks
    /// (on remote/object disks getDirectorySyncGuard() returns nullptr and this is a no-op).
    void syncDirectoryTree(IDisk & disk, const std::string & dir_path)
    {
        for (auto it = disk.iterateDirectory(dir_path); it->isValid(); it->next())
        {
            if (disk.existsDirectory(it->path()))
                syncDirectoryTree(disk, it->path());
        }
        /// Children are synced first; this guard fsyncs `dir_path` itself on destruction.
        SyncGuardPtr guard = disk.getDirectorySyncGuard(dir_path);
    }
}

void fsyncFrozenCloneTree(IDisk & disk, const std::string & clone_dir_path)
{
    /// Subtree first (children before parents), then the ancestor chain up to the disk root ("").
    syncDirectoryTree(disk, clone_dir_path);

    fs::path dir = pathFromString(clone_dir_path).parent_path();
    while (true)
    {
        SyncGuardPtr guard = disk.getDirectorySyncGuard(pathToGenericString(dir));
        guard.reset();
        if (dir.empty())
            break;
        dir = dir.parent_path();
    }
}

std::unique_ptr<ReadBufferFromFileBase> IDataPartStorage::readFile(
    const std::string & name,
    const ReadSettings & settings,
    std::optional<size_t> read_hint) const
{
    ReadPipeline pipeline;
    prepareRead(name, settings, read_hint, pipeline);
    return pipeline.build();
}

DataPartStorageOnDiskBase::DataPartStorageOnDiskBase(VolumePtr volume_, std::string root_path_, std::string part_dir_)
    : volume(std::move(volume_)), root_path(std::move(root_path_)), part_dir(std::move(part_dir_))
{
}

DataPartStorageOnDiskBase::DataPartStorageOnDiskBase(
    VolumePtr volume_, std::string root_path_, std::string part_dir_, DiskTransactionPtr transaction_)
    : volume(std::move(volume_))
    , root_path(std::move(root_path_))
    , part_dir(std::move(part_dir_))
    , transaction(std::move(transaction_))
    , has_shared_transaction(transaction != nullptr)
{
}

DiskPtr DataPartStorageOnDiskBase::getDisk() const
{
    return volume->getDisk();
}

std::string DataPartStorageOnDiskBase::getFullPath() const
{
    return pathToGenericString(pathFromString(volume->getDisk()->getPath()) / pathFromString(root_path) / pathFromString(part_dir) / "");
}

std::string DataPartStorageOnDiskBase::getRelativePath() const
{
    return pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / "");
}

std::string DataPartStorageOnDiskBase::getParentDirectory() const
{
    /// Cut last "/" if it exists (it shouldn't). Otherwise fs::path behave differently.
    fs::path part_dir_without_slash = pathFromString(part_dir.ends_with("/") ? part_dir.substr(0, part_dir.size() - 1) : part_dir);

    if (part_dir_without_slash.has_parent_path())
        return pathToGenericString(part_dir_without_slash.parent_path());
    return "";
}

std::optional<String> DataPartStorageOnDiskBase::getRelativePathForPrefix(LoggerPtr log, const String & prefix, bool detached, bool broken,
                                                                         const NameTakenChecker & name_taken_anywhere) const
{
    chassert(!broken || detached);
    String res;

    auto full_relative_path = pathFromString(root_path);
    if (detached)
        full_relative_path /= MergeTreeData::DETACHED_DIR_NAME;

    std::optional<String> original_checksums_content;
    std::optional<Strings> original_files_list;

    for (int try_no = 0; try_no < 10; ++try_no)
    {
        res = getPartDirForPrefix(prefix, detached, try_no);

        bool taken_here = volume->getDisk()->existsDirectory(pathToGenericString(full_relative_path / res));
        /// Our own disk is always probed, so the answer is only ever wider than that probe alone:
        /// the predicate adds the other disks sharing this table-wide namespace.
        bool taken = taken_here || (name_taken_anywhere && name_taken_anywhere(res));

        if (!taken)
            return res;

        /// If part with compacted storage is broken then we probably
        /// cannot read the single file with data and check its content.
        /// The content comparison can only read a directory on our own disk, so "is it taken here"
        /// stays a narrower question than the "is the name free at all" decision above.
        if (broken
            && isFullPartStorage(*this)
            && taken_here
            && looksLikeBrokenDetachedPartHasTheSameContent(res, original_checksums_content, original_files_list))
        {
            LOG_WARNING(log, "Directory {} (to detach to) already exists, "
                        "but its content looks similar to content of the broken part which we are going to detach. "
                        "Assuming it was already cloned to detached, will not do it again to avoid redundant copies of broken part.", res);
            return {};
        }

        LOG_WARNING(log, "Directory {} (to detach to) already exists. Will detach to directory with '_tryN' suffix.", res);
    }

    /// Returning a name we know is taken relies on the caller's own collision guard, and every such
    /// guard only looks at our own disk. Fail closed instead, or a name taken on another disk would
    /// produce a second directory under the same name in a table-wide namespace.
    if (name_taken_anywhere)
        throw Exception(ErrorCodes::DIRECTORY_ALREADY_EXISTS,
                        "Cannot find a free directory name to detach to, last tried: {}", res);

    return res;
}

String DataPartStorageOnDiskBase::getPartDirForPrefix(const String & prefix, bool detached, int try_no) const
{
    /// This function joins `prefix` and the part name and an attempt number returning something like "<prefix>_<part_name>_<tryN>".
    String res = prefix;
    if (!prefix.empty() && !prefix.ends_with("_"))
        res += "_";

    /** The part's directory is usually a bare name, but it can be a relative path: the `ATTACH_PART`
      * executor builds its candidate part with `detached/attaching_<name>` so that it can read the
      * candidate straight out of `detached/`. Prefixing that whole path names a directory inside a
      * `broken_detached/` subdirectory that nothing ever creates, so the quarantine rename of a broken
      * detached part failed with ENOENT and the part kept its valid name in `detached/` - failing every
      * later attach the same way. Only the last component is the part's own directory name.
      */
    const String part_dir_name = pathToGenericString(pathFromString(part_dir).filename());

    /** That name can still be a temporary rename of the part rather than the part's own name, and a
      * temporary marker has to be dropped rather than prefixed: a detached directory must remain a name
      * `DetachedPartInfo::parseDetachedPartName` can parse, or `system.detached_parts` reports it with a
      * `NULL` `reason` and `partition_id` while partition-scoped `DROP DETACHED` and `ATTACH PARTITION`
      * skip it - the part becomes impossible to inspect or to get rid of. RESTORE names its temporary
      * directories "tmp_restore_all_2_2_0-XXXXXXXX", where the random suffix goes away together with the
      * prefix; the `ATTACH_PART` candidate above is `attaching_<name>`, so its quarantined directory has
      * to become a plain `broken_<name>`.
      */
    String part_name;
    if (detached && part_dir_name.starts_with("tmp_restore_"))
    {
        part_name = part_dir_name.substr(strlen("tmp_restore_"));
        size_t endpos = part_name.find('-');
        if (endpos != String::npos)
            part_name.erase(endpos, String::npos);
    }
    else if (detached && part_dir_name.starts_with("attaching_"))
    {
        part_name = part_dir_name.substr(strlen("attaching_"));
    }

    if (!part_name.empty())
        res += part_name;
    else
        res += part_dir_name;

    if (try_no)
        res += DetachedPartInfo::TRY_N_SUFFIX + DB::toString(try_no);

    return res;
}

bool DataPartStorageOnDiskBase::looksLikeBrokenDetachedPartHasTheSameContent(const String & detached_part_path,
                                                                         std::optional<String> & original_checksums_content,
                                                                         std::optional<Strings> & original_files_list) const
{
    /// We cannot know for sure that content of detached part is the same,
    /// but in most cases it's enough to compare checksums.txt and list of files.

    if (!existsFile("checksums.txt"))
        return false;

    auto storage_from_detached = create(volume, pathToGenericString(pathFromString(root_path) / MergeTreeData::DETACHED_DIR_NAME), detached_part_path, /*initialize=*/ true);
    if (!storage_from_detached->existsFile("checksums.txt"))
        return false;

    if (!original_checksums_content)
    {
        auto in = storage_from_detached->readFile("checksums.txt", /* settings */ {}, /* read_hint */ {});
        original_checksums_content.emplace();
        readStringUntilEOF(*original_checksums_content, *in);
    }

    if (original_checksums_content->empty())
        return false;

    String detached_checksums_content;
    {
        auto in = readFile("checksums.txt", /* settings */ {}, /* read_hint */ {});
        readStringUntilEOF(detached_checksums_content, *in);
    }

    if (original_checksums_content != detached_checksums_content)
        return false;

    if (!original_files_list)
    {
        original_files_list.emplace();
        for (auto it = iterate(); it->isValid(); it->next())
            original_files_list->emplace_back(it->name());
        std::sort(original_files_list->begin(), original_files_list->end());
    }

    Strings detached_files_list;
    for (auto it = storage_from_detached->iterate(); it->isValid(); it->next())
        detached_files_list.emplace_back(it->name());
    std::sort(detached_files_list.begin(), detached_files_list.end());

    return original_files_list == detached_files_list;
}

void DataPartStorageOnDiskBase::setRelativePath(const std::string & path)
{
    part_dir = path;
    /// Unlike rename/changeRootPath, this can repoint the storage at an unrelated directory whose
    /// archive has a different index, so the cached reader must be dropped. The reset is safe for
    /// concurrent readers because the reader is shared-owned: a reader still using it keeps it
    /// alive until done.
    {
        std::lock_guard lock(skip_indices_packed_mutex);
        skip_indices_packed_probed = false;
        skip_indices_packed_reader.reset();
        skip_indices_packed_unsupported = false;
    }
}

std::string DataPartStorageOnDiskBase::getPartDirectory() const
{
    return part_dir;
}

std::string DataPartStorageOnDiskBase::getFullRootPath() const
{
    return pathToGenericString(pathFromString(volume->getDisk()->getPath()) / pathFromString(root_path) / "");
}

Poco::Timestamp DataPartStorageOnDiskBase::getLastModified() const
{
    return volume->getDisk()->getLastModified(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir)));
}

static UInt64 calculateTotalSizeOnDiskImpl(const DiskPtr & disk, const String & from)
{
    if (disk->existsFile(from))
        return disk->getFileSize(from);

    std::vector<std::string> files;
    disk->listFiles(from, files);

    UInt64 res = 0;
    for (const auto & file : files)
        res += calculateTotalSizeOnDiskImpl(disk, pathToGenericString(fs::path(from) / file));

    return res;
}

UInt64 DataPartStorageOnDiskBase::calculateTotalSizeOnDisk() const
{
    return calculateTotalSizeOnDiskImpl(volume->getDisk(), pathToGenericString(pathFromString(root_path) / pathFromString(part_dir)));
}

std::string DataPartStorageOnDiskBase::getDiskName() const
{
    return volume->getDisk()->getName();
}

std::string DataPartStorageOnDiskBase::getDiskType() const
{
    return volume->getDisk()->getDataSourceDescription().name();
}

bool DataPartStorageOnDiskBase::isStoredOnRemoteDisk() const
{
    return volume->getDisk()->isRemote();
}

std::optional<String> DataPartStorageOnDiskBase::getCacheName() const
{
    if (volume->getDisk()->supportsCache())
        return volume->getDisk()->getCacheName();
    return std::nullopt;
}

bool DataPartStorageOnDiskBase::supportZeroCopyReplication() const
{
    return volume->getDisk()->supportZeroCopyReplication();
}

bool DataPartStorageOnDiskBase::isStoredOnPlainDisk() const
{
    return volume->getDisk()->isPlain();
}

bool DataPartStorageOnDiskBase::supportParallelWrite() const
{
    return volume->getDisk()->supportParallelWrite();
}

bool DataPartStorageOnDiskBase::isBroken() const
{
    return volume->getDisk()->isBroken();
}

bool DataPartStorageOnDiskBase::isReadonly() const
{
    return volume->getDisk()->isReadOnly() || volume->getDisk()->isWriteOnce();
}

std::string DataPartStorageOnDiskBase::getDiskPath() const
{
    return volume->getDisk()->getPath();
}

ReservationPtr DataPartStorageOnDiskBase::reserve(UInt64 bytes) const
{
    auto res = volume->reserve(bytes);
    if (!res)
        throw Exception(ErrorCodes::NOT_ENOUGH_SPACE, "Cannot reserve {}, not enough space", ReadableSize(bytes));

    return res;
}

ReservationPtr DataPartStorageOnDiskBase::tryReserve(UInt64 bytes) const
{
    return volume->reserve(bytes);
}

IDataPartStorage::ReplicatedFilesDescription
DataPartStorageOnDiskBase::getReplicatedFilesDescription(const NameSet & file_names) const
{
    ReplicatedFilesDescription description;
    auto relative_path = pathFromString(root_path) / pathFromString(part_dir);
    auto disk = volume->getDisk();
    auto read_settings = getReadSettings();

    auto actual_file_names = getActualFileNamesOnDisk(file_names);
    for (const auto & name : actual_file_names)
    {
        auto path = relative_path / pathFromString(name);
        size_t file_size = disk->getFileSize(pathToGenericString(path));

        auto & file_desc = description.files[name];

        file_desc.file_size = file_size;
        file_desc.input_buffer_getter = [disk, path, file_size, read_settings]
        {
            return disk->readFile(pathToGenericString(path), read_settings.adjustBufferSize(file_size), file_size);
        };
    }

    return description;
}

IDataPartStorage::ReplicatedFilesDescription
DataPartStorageOnDiskBase::getReplicatedFilesDescriptionForRemoteDisk(const NameSet & file_names) const
{
    ReplicatedFilesDescription description;
    auto relative_path = pathFromString(root_path) / pathFromString(part_dir);

    auto disk = volume->getDisk();
    if (!disk->supportZeroCopyReplication())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Disk {} doesn't support zero-copy replication", disk->getName());

    description.unique_id = getUniqueId();

    Names paths;
    auto actual_file_names = getActualFileNamesOnDisk(file_names);

    for (const auto & name : actual_file_names)
    {
        /// Just some additional checks
        auto metadata_full_file_path = fs::path(getFullPath()) / name;
        if (!fs::exists(metadata_full_file_path))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Remote metadata '{}' is not exists", name);
        if (!fs::is_regular_file(metadata_full_file_path))
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Remote metadata '{}' is not a file", name);

        paths.emplace_back(pathToGenericString(relative_path / name));
    }

    auto serialized_metadata = disk->getSerializedMetadata(paths);
    for (const auto & name : actual_file_names)
    {
        auto & file_desc = description.files[name];
        const auto & metadata_str = serialized_metadata.at(pathToGenericString(relative_path / name));

        file_desc.file_size = metadata_str.size();
        file_desc.input_buffer_getter = [metadata_str]
        {
            return std::make_unique<ReadBufferFromString>(metadata_str);
        };
    }

    return description;
}

void DataPartStorageOnDiskBase::backup(
    const MergeTreeDataPartChecksums & checksums,
    const NameSet & files_without_checksums,
    const String & path_in_backup,
    const BackupSettings & backup_settings,
    bool make_temporary_hard_links,
    const std::shared_ptr<const void> & files_holder,
    BackupEntries & backup_entries,
    TemporaryFilesOnDisks * temp_dirs,
    bool is_projection_part,
    bool allow_backup_broken_projection) const
{
    fs::path part_path_on_disk = pathFromString(root_path) / pathFromString(part_dir);
    const String part_path_in_backup = joinBackupPath(path_in_backup, part_dir);

    auto disk = volume->getDisk();

    fs::path temp_part_dir;
    std::shared_ptr<TemporaryFileOnDisk> temp_dir_owner;
    if (make_temporary_hard_links)
    {
        chassert(temp_dirs);
        auto temp_dir_it = temp_dirs->find(disk);
        if (temp_dir_it == temp_dirs->end())
            temp_dir_it = temp_dirs->emplace(disk, std::make_shared<TemporaryFileOnDisk>(disk, "tmp/")).first;

        temp_dir_owner = temp_dir_it->second;
        fs::path temp_dir = temp_dir_owner->getRelativePath();
        /// A path in a backup is absolute, and the temporary directory mirrors it below
        /// `temp_dir`, so drop the leading separator - which is what `relative_path` did while
        /// this was an `fs::path`.
        std::string_view part_path_below_root = part_path_in_backup;
        while (part_path_below_root.starts_with('/'))
            part_path_below_root.remove_prefix(1);
        temp_part_dir = temp_dir / pathFromString(part_path_below_root);
        disk->createDirectories(pathToGenericString(temp_part_dir));
    }

    /// For example,
    /// part_path_in_backup = /data/test/table/0_1_1_0
    /// part_path_on_disk = store/f57/f5728353-44bb-4575-85e8-28deb893657a/0_1_1_0
    /// tmp_part_dir = tmp/1aaaaaa/data/test/table/0_1_1_0
    /// Or, for projections:
    /// part_path_in_backup = /data/test/table/0_1_1_0/prjmax.proj
    /// part_path_on_disk = store/f57/f5728353-44bb-4575-85e8-28deb893657a/0_1_1_0/prjmax.proj
    /// tmp_part_dir = tmp/1aaaaaa/data/test/table/0_1_1_0/prjmax.proj

    auto files_to_backup = files_without_checksums;
    for (const auto & [name, _] : checksums.files)
    {
        if (!name.ends_with(".proj"))
            files_to_backup.insert(name);
    }

    files_to_backup = getActualFileNamesOnDisk(files_to_backup);

    /// The entries keep only the names of the files: they share the directory they read the files from, of the part or of
    /// its hard links, and what keeps the files there.
    chassert(!make_temporary_hard_links || !files_holder);
    auto directory = std::make_shared<const BackupEntryFromImmutableFile::Directory>(
        disk,
        pathToGenericString(make_temporary_hard_links ? temp_part_dir : part_path_on_disk),
        /* copy_encrypted_= */ !backup_settings.decrypt_files_from_encrypted_disks,
        backup_settings.allow_checksums_from_remote_paths,
        make_temporary_hard_links ? std::shared_ptr<const void>(temp_dir_owner) : files_holder);

    auto backup_file = [&](const String & filepath)
    {
        /// `filepath` is UTF-8, so it enters `fs::path` through `pathFromString`, and the path stays an `fs::path`
        /// until the `IDisk` boundaries: assigning a `String` to it would use the narrow (active code page)
        /// conversion on Windows.
        const fs::path filepath_on_disk = part_path_on_disk / pathFromString(filepath);
        auto filepath_in_backup = joinBackupPath(part_path_in_backup, filepath);

        if (is_projection_part && allow_backup_broken_projection && !disk->existsFile(pathToGenericString(filepath_on_disk)))
            return;

        if (make_temporary_hard_links)
        {
            fs::path hardlink_filepath = temp_part_dir / pathFromString(filepath);
            disk->createHardLink(pathToGenericString(filepath_on_disk), pathToGenericString(hardlink_filepath));
        }

        std::optional<UInt64> file_size;
        std::optional<UInt128> file_hash;

        auto it = checksums.files.find(filepath);
        if (it != checksums.files.end())
        {
            file_size = it->second.file_size;
            file_hash = it->second.file_hash;
        }

        backup_entries.emplace_back(
            filepath_in_backup, std::make_shared<BackupEntryFromImmutableFile>(directory, filepath, file_size, file_hash));
    };

    auto * log = &Poco::Logger::get("DataPartStorageOnDiskBase::backup");

    for (const auto & filepath : files_to_backup)
    {
        if (is_projection_part && allow_backup_broken_projection)
        {
            try
            {
                backup_file(filepath);
            }
            catch (Exception & e)
            {
                if (e.code() != ErrorCodes::FILE_DOESNT_EXIST)
                    throw;

                LOG_ERROR(log, "Cannot backup file {} of projection part {}. Will try to ignore it", filepath, part_dir);
                continue;
            }
        }
        else
        {
            backup_file(filepath);
        }
    }
}

MutableDataPartStoragePtr DataPartStorageOnDiskBase::freeze(
    const std::string & to,
    const std::string & dir_path,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    std::function<void(const DiskPtr &)> save_metadata_callback,
    const ClonePartParams & params) const
{
    auto disk = volume->getDisk();
    if (params.external_transaction)
        params.external_transaction->createDirectories(to);
    else
        disk->createDirectories(to);

    Backup(
        disk,
        disk,
        getRelativePath(),
        pathToGenericString(fs::path(to) / dir_path),
        read_settings,
        write_settings,
        params.make_source_readonly,
        /* max_level= */ {},
        params.copy_instead_of_hardlink,
        params.files_to_copy_instead_of_hardlinks,
        params.external_transaction,
        params.may_remove_after_failure);

    if (save_metadata_callback)
        save_metadata_callback(disk);

    /// Also remove any leftover `txn_version.txt.tmp`: leaving it without the main file makes the
    /// cloned/frozen part load as a rolled-back transaction (see `VersionMetadataOnDisk::loadMetadata`)
    /// and get discarded as `Outdated`. Remove the temporary file before the main file so the cleanup
    /// is fail-closed: a failure between the two removals leaves a valid `txn_version.txt` rather than
    /// the dangerous tmp-only state.
    if (params.external_transaction)
    {
        params.external_transaction->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / "delete-on-destroy.txt"));
        params.external_transaction->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME));
        params.external_transaction->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / VersionMetadata::TXN_VERSION_METADATA_FILE_NAME));
        if (!params.keep_metadata_version)
            params.external_transaction->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / IMergeTreeDataPart::METADATA_VERSION_FILE_NAME));
        IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(*params.external_transaction, *disk, fs::path(to) / dir_path, params.invalidated_columns_to_write, write_settings);
    }
    else
    {
        disk->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / "delete-on-destroy.txt"));
        disk->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME));
        disk->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / VersionMetadata::TXN_VERSION_METADATA_FILE_NAME));
        if (!params.keep_metadata_version)
            disk->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / IMergeTreeDataPart::METADATA_VERSION_FILE_NAME));
        IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(*disk, fs::path(to) / dir_path, params.invalidated_columns_to_write, write_settings);
    }

    /// Make the hardlink clone durable (the Backup loop above fsyncs nothing). This runs
    /// synchronously before freeze returns, so a caller that afterwards makes a destructive change
    /// (e.g. DETACH commits a covering empty part and drops the source) sees the clone already on
    /// disk. See the commit message / #111382 for the full rationale.
    if (params.fsync_part_directory && !params.external_transaction && !disk->isRemote())
        fsyncFrozenCloneTree(*disk, pathToGenericString(fs::path(to) / dir_path));

    /// The SingleDiskVolume and the DataPartStorageOnDiskFull built by `create` are stored on the
    /// frozen part for its whole lifetime; route them into the dedicated MergeTree arena, like the
    /// builder-owned storage path.
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    auto single_disk_volume = std::make_shared<SingleDiskVolume>(disk->getName(), disk, 0);

    /// Do not initialize storage in case of DETACH because part may be broken.
    bool to_detached = dir_path.starts_with(pathToGenericString(fs::path(MergeTreeData::DETACHED_DIR_NAME) / ""));
    auto frozen_storage = create(single_disk_volume, to, dir_path, /*initialize=*/ !to_detached && !params.external_transaction);

    return frozen_storage;
}

MutableDataPartStoragePtr DataPartStorageOnDiskBase::freezeRemote(
    const std::string & to,
    const std::string & dir_path,
    const DiskPtr & dst_disk,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    std::function<void(const DiskPtr &)> save_metadata_callback,
    const ClonePartParams & params) const
{
    auto src_disk = volume->getDisk();
    if (params.external_transaction)
        params.external_transaction->createDirectories(to);
    else
        dst_disk->createDirectories(to);

    /// freezeRemote() using copy instead of hardlinks for all files
    /// In this case, files_to_copy_intead_of_hardlinks is set by empty
    Backup(
        src_disk,
        dst_disk,
        getRelativePath(),
        pathToGenericString(fs::path(to) / dir_path),
        read_settings,
        write_settings,
        params.make_source_readonly,
        /* max_level= */ {},
        true,
        /* files_to_copy_intead_of_hardlinks= */ {},
        params.external_transaction,
        params.may_remove_after_failure);

    /// The save_metadata_callback function acts on the target dist.
    if (save_metadata_callback)
        save_metadata_callback(dst_disk);

    /// Also remove any leftover `txn_version.txt.tmp`: leaving it without the main file makes the
    /// cloned/frozen part load as a rolled-back transaction (see `VersionMetadataOnDisk::loadMetadata`)
    /// and get discarded as `Outdated`. Remove the temporary file before the main file so the cleanup
    /// is fail-closed: a failure between the two removals leaves a valid `txn_version.txt` rather than
    /// the dangerous tmp-only state.
    if (params.external_transaction)
    {
        params.external_transaction->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / "delete-on-destroy.txt"));
        params.external_transaction->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME));
        params.external_transaction->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / VersionMetadata::TXN_VERSION_METADATA_FILE_NAME));
        if (!params.keep_metadata_version)
            params.external_transaction->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / IMergeTreeDataPart::METADATA_VERSION_FILE_NAME));
        IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(*params.external_transaction, *dst_disk, fs::path(to) / dir_path, params.invalidated_columns_to_write, write_settings);
    }
    else
    {
        dst_disk->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / "delete-on-destroy.txt"));
        dst_disk->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME));
        dst_disk->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / VersionMetadata::TXN_VERSION_METADATA_FILE_NAME));
        if (!params.keep_metadata_version)
            dst_disk->removeFileIfExists(pathToGenericString(fs::path(to) / dir_path / IMergeTreeDataPart::METADATA_VERSION_FILE_NAME));
        IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(*dst_disk, fs::path(to) / dir_path, params.invalidated_columns_to_write, write_settings);
    }

    /// The SingleDiskVolume and the DataPartStorageOnDiskFull built by `create` are stored on the
    /// frozen part for its whole lifetime; route them into the dedicated MergeTree arena.
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    auto single_disk_volume = std::make_shared<SingleDiskVolume>(dst_disk->getName(), dst_disk, 0);

    /// Do not initialize storage in case of DETACH because part may be broken.
    bool to_detached = dir_path.starts_with(pathToGenericString(fs::path(MergeTreeData::DETACHED_DIR_NAME) / ""));
    auto frozen_storage = create(single_disk_volume, to, dir_path, /*initialize=*/ !to_detached && !params.external_transaction);

    return frozen_storage;
}

MutableDataPartStoragePtr DataPartStorageOnDiskBase::clonePart(
    const std::string & to,
    const std::string & dir_path,
    const DiskPtr & dst_disk,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    LoggerPtr log,
    const std::function<void()> & cancellation_hook,
    const std::function<bool()> & may_remove_after_failure) const
{
    String path_to_clone = pathToGenericString(fs::path(to) / dir_path / "");
    auto src_disk = volume->getDisk();

    if (dst_disk->existsDirectory(path_to_clone))
    {
        throw Exception(ErrorCodes::DIRECTORY_ALREADY_EXISTS,
                        "Cannot clone part {} from '{}' to '{}': path '{}' already exists",
                        dir_path, getRelativePath(), path_to_clone, fullPath(dst_disk, path_to_clone));
    }

    try
    {
        dst_disk->createDirectories(to);
        src_disk->copyDirectoryContent(getRelativePath(), dst_disk, path_to_clone, read_settings, write_settings, cancellation_hook);
    }
    catch (...)
    {
        /// It's safe to remove it recursively (even with zero-copy-replication)
        /// because we've just did full copy through copyDirectoryContent
        LOG_WARNING(log, "Removing directory {} after failed attempt to move a data part", path_to_clone);
        if (!may_remove_after_failure)
        {
            dst_disk->removeRecursive(path_to_clone);
            throw;
        }

        /// On a storage shared with other servers the removal may be refused, and it must not replace the error
        /// of the copy: the directory is left then.
        try
        {
            removeDirectoryOfFailedCopy(dst_disk, path_to_clone, /*keep_all_shared_data=*/ false, may_remove_after_failure);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Cannot remove directory {} after failed attempt to move a data part", path_to_clone));
        }
        throw;
    }

    /// The SingleDiskVolume and the DataPartStorageOnDiskFull built by `create` are stored on the
    /// cloned part for its whole lifetime; route them into the dedicated MergeTree arena.
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    auto single_disk_volume = std::make_shared<SingleDiskVolume>(dst_disk->getName(), dst_disk, 0);
    return create(single_disk_volume, to, dir_path, /*initialize=*/ true);
}

void DataPartStorageOnDiskBase::rename(
    std::string new_root_path,
    std::string new_part_dir,
    LoggerPtr log,
    bool remove_new_dir_if_exists,
    bool fsync_part_dir)
{
    if (new_root_path.ends_with('/'))
        new_root_path.pop_back();
    if (new_part_dir.ends_with('/'))
        new_part_dir.pop_back();

    String to = pathToGenericString(pathFromString(new_root_path) / pathFromString(new_part_dir) / "");

    if (volume->getDisk()->existsDirectory(to))
    {
        /// FIXME it should be logical error
        if (remove_new_dir_if_exists)
        {
            Names files;
            volume->getDisk()->listFiles(to, files);

            if (log)
                LOG_WARNING(log,
                    "Part directory {} already exists and contains {} files. Removing it.",
                    fullPath(volume->getDisk(), to), files.size());

            /// Do not remove blobs if they exist
            executeWriteOperation([&](auto & disk) { disk.removeSharedRecursive(to, true, {}); });
        }
        else
        {
            throw Exception(
                ErrorCodes::DIRECTORY_ALREADY_EXISTS,
                "Part directory {} already exists",
                fullPath(volume->getDisk(), to));
        }
    }

    String from = getRelativePath();

    /// Why?
    executeWriteOperation([&](auto & disk)
    {
        disk.setLastModified(from, Poco::Timestamp::fromEpochTime(time(nullptr)));
        disk.moveDirectory(from, to);

        /// Only after moveDirectory() since before the directory does not exist.
        if (fsync_part_dir)
        {
            /// Sync child before parent so a parent dentry never points at a not-yet-synced
            /// child: the moved dir, then the parent(s) holding the renamed dentry.
            { SyncGuardPtr to_sync_guard = volume->getDisk()->getDirectorySyncGuard(to); }

            /// parent_path() twice: step past the trailing slash on `to`/`from`, then to the container.
            const String to_parent = pathToGenericString(pathFromString(to).parent_path().parent_path());
            const String from_parent = pathToGenericString(pathFromString(from).parent_path().parent_path());

            if (!to_parent.empty())
                { SyncGuardPtr to_parent_sync_guard = volume->getDisk()->getDirectorySyncGuard(to_parent); }

            if (!from_parent.empty() && from_parent != to_parent)
                { SyncGuardPtr from_parent_sync_guard = volume->getDisk()->getDirectorySyncGuard(from_parent); }
        }
    });

    part_dir = new_part_dir;
    root_path = new_root_path;

    /// A successfully-loaded reader stays valid: its archive index is path-independent and reads
    /// resolve the archive's current location through readFile, so keep it (dropping it could also
    /// race a concurrent query holding it). But a cached *miss* may be stale: a probe that ran while
    /// this rename was in progress could have built packed_path from the old location and found no
    /// file. Clear that stale miss (only when there is no reader) so the next access re-probes the
    /// new path.
    {
        std::lock_guard lock(skip_indices_packed_mutex);
        if (!skip_indices_packed_reader)
            skip_indices_packed_probed = false;
    }
}

void DataPartStorageOnDiskBase::remove(
    CanRemoveCallback && can_remove_callback,
    const MergeTreeDataPartChecksums & checksums,
    std::list<ProjectionChecksums> projections,
    bool is_temp,
    LoggerPtr log)
{
    /// NOTE We rename part to delete_tmp_<relative_path> instead of delete_tmp_<name> to avoid race condition
    /// when we try to remove two parts with the same name, but different relative paths,
    /// for example all_1_2_1 (in Deleting state) and tmp_merge_all_1_2_1 (in Temporary state).
    fs::path from = pathFromString(root_path) / pathFromString(part_dir);
    // TODO directory delete_tmp_<name> is never removed if server crashes before returning from this function

    /// Cut last "/" if it exists (it shouldn't). Otherwise fs::path behave differently.
    fs::path part_dir_without_slash = part_dir.ends_with("/") ? part_dir.substr(0, part_dir.size() - 1) : part_dir;

    /// NOTE relative_path can contain not only part name itself, but also some prefix like
    /// "moving/all_1_1_1" or "detached/all_2_3_5". We should handle this case more properly.

    /// File might be already renamed on previous try
    bool has_delete_prefix = pathToGenericString(part_dir_without_slash.filename()).starts_with("delete_tmp_");
    std::optional<CanRemoveDescription> can_remove_description;
    auto disk = volume->getDisk();
    fs::path to = pathFromString(root_path) / part_dir_without_slash;

    if (!has_delete_prefix)
    {
        auto parent_path = getParentDirectory();
        if (!parent_path.empty())
        {
            if (parent_path == MergeTreeData::DETACHED_DIR_NAME)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Trying to remove detached part {} with path {} in remove function. It shouldn't happen",
                    part_dir,
                    root_path);

            part_dir_without_slash = pathFromString(parent_path) / ("delete_tmp_" + std::string{pathToGenericString(part_dir_without_slash.filename())});
        }
        else
        {
            part_dir_without_slash = ("delete_tmp_" + std::string{pathToGenericString(part_dir_without_slash.filename())});
        }

        to = pathFromString(root_path) / part_dir_without_slash;

        if (disk->existsDirectory(pathToGenericString(to)))
        {
            LOG_WARNING(log, "Directory {} (to which part must be renamed before removing) already exists. "
                        "Most likely this is due to unclean restart or race condition. Removing it.", fullPath(disk, pathToGenericString(to)));
            try
            {
                can_remove_description.emplace(can_remove_callback());
                disk->removeSharedRecursive(
                    pathToGenericString(fs::path(to) / ""), !can_remove_description->can_remove_anything, can_remove_description->files_not_to_remove);
            }
            catch (const fs::filesystem_error & e)
            {
                if (e.code() == std::errc::no_such_file_or_directory)
                {
                    /// If the directory was already removed (e.g. by clearOldTemporaryDirectories), nothing to do.
                }
                else
                    throw;
            }
            catch (...)
            {
                LOG_ERROR(
                    log, "Cannot recursively remove directory {}. Exception: {}", fullPath(disk, pathToGenericString(to)), getCurrentExceptionMessage(false));
                throw;
            }
        }

        if (!disk->existsDirectory(pathToGenericString(from)))
        {
            LOG_WARNING(log, "Directory {} (part to remove) doesn't exist or one of nested files has gone. Most likely this is due to manual removing. This should be discouraged. Ignoring.", fullPath(disk, pathToGenericString(from)));
            /// We will never touch this part again, so unlocking it from zero-copy
            if (!can_remove_description)
                can_remove_description.emplace(can_remove_callback());
            return;
        }

        /// Evaluate can_remove_callback before moving the directory so zero-copy reference checks
        /// use the current (existing) path. We intentionally don't update part_dir to avoid races.
        if (!can_remove_description)
            can_remove_description.emplace(can_remove_callback());

        try
        {
            /// A storage bound to its directory on a storage shared with other servers (see `pinSharedStorageIdentity`)
            /// renames only that directory: the name may refer to a directory of another server by now. The rest of
            /// the removal works on the renamed directory.
            if (const auto identity_check = getSharedStorageIdentityCheck())
            {
                auto rename_transaction = disk->createTransaction();
                rename_transaction->expectDirectoryIdentity(pathToGenericString(from), identity_check->identity);
                rename_transaction->moveDirectory(pathToGenericString(from), pathToGenericString(to));
                rename_transaction->commit();
            }
            else
            {
                disk->moveDirectory(pathToGenericString(from), pathToGenericString(to));
            }
            /// NOTE: we intentionally don't update part_dir here because it would cause a data race
            /// with concurrent readers (e.g. system.parts table queries calling getFullPath()).
            /// The part is being removed anyway, so the path doesn't need to be updated.
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::FILE_DOESNT_EXIST)
            {
                LOG_WARNING(log, "Directory {} (part to remove) doesn't exist or one of nested files has gone. Most likely this is due to manual removing. This should be discouraged. Ignoring.", fullPath(disk, pathToGenericString(from)));
                return;
            }
            throw;
        }
        catch (const fs::filesystem_error & e)
        {
            if (e.code() == std::errc::no_such_file_or_directory)
            {
                LOG_WARNING(log, "Directory {} (part to remove) doesn't exist or one of nested files has gone. "
                          "Most likely this is due to manual removing. This should be discouraged. Ignoring.", fullPath(disk, pathToGenericString(from)));
                return;
            }
            throw;
        }
    }

    if (!can_remove_description)
        can_remove_description.emplace(can_remove_callback());

    // Record existing projection directories so we don't remove them twice
    std::unordered_set<String> projection_directories;
    std::string proj_suffix = ".proj";
    for (const auto & projection : projections)
    {
        std::string proj_dir_name = projection.name + proj_suffix;
        projection_directories.emplace(proj_dir_name);

        NameSet files_not_to_remove_for_projection;
        for (const auto & file_name : can_remove_description->files_not_to_remove)
            if (file_name.starts_with(proj_dir_name))
                files_not_to_remove_for_projection.emplace(pathToGenericString(fs::path(file_name).filename()));

        if (!files_not_to_remove_for_projection.empty())
            LOG_DEBUG(
                log, "Will not remove files [{}] for projection {}", fmt::join(files_not_to_remove_for_projection, ", "), projection.name);

        CanRemoveDescription proj_description
        {
            can_remove_description->can_remove_anything,
            std::move(files_not_to_remove_for_projection),
        };

        clearDirectory(pathToGenericString(fs::path(to) / proj_dir_name), proj_description, projection.checksums, is_temp, log);
    }

    /// It is possible that we are removing the part which have a written but not loaded projection.
    /// Such a part can appear server was restarted after DROP PROJECTION but before old part was removed.
    /// In this case, the old part will load only projections from metadata.
    /// See test 01701_clear_projection_and_part.
    for (const auto & [name, _] : checksums.files)
    {
        if (endsWith(name, proj_suffix) && !projection_directories.contains(name))
        {
            static constexpr auto checksums_name = "checksums.txt";
            auto projection_storage = create(volume, pathToGenericString(to), name, /*initialize=*/ true);

            /// If we have a directory with suffix '.proj' it is likely a projection.
            /// Try to load checksums for it (to avoid recursive removing fallback).
            if (projection_storage->existsFile(checksums_name))
            {
                try
                {
                    MergeTreeDataPartChecksums tmp_checksums;
                    auto in = projection_storage->readFile(checksums_name, {}, {});
                    tmp_checksums.read(*in);

                    clearDirectory(pathToGenericString(fs::path(to) / name), *can_remove_description, tmp_checksums, is_temp, log);
                }
                catch (...)
                {
                    LOG_ERROR(log, "Cannot load checksums from {}", fs::path(projection_storage->getRelativePath()) / checksums_name);
                }
            }
        }
    }

    clearDirectory(pathToGenericString(to), *can_remove_description, checksums, is_temp, log);
}

void DataPartStorageOnDiskBase::clearDirectory(
    const std::string & dir,
    const CanRemoveDescription & can_remove_description,
    const MergeTreeDataPartChecksums & checksums,
    bool is_temp,
    LoggerPtr log)
{
    auto disk = volume->getDisk();
    auto [can_remove_shared_data, names_not_to_remove] = can_remove_description;
    names_not_to_remove = getActualFileNamesOnDisk(names_not_to_remove);

    /// It does not make sense to try fast path for incomplete temporary parts, because some files are probably absent.
    /// Sometimes we add something to checksums.files before actually writing checksums and columns on disk.
    /// Also sometimes we write checksums.txt and columns.txt in arbitrary order, so this check becomes complex...
    bool incomplete_temporary_part = is_temp && (!disk->existsFile(pathToGenericString(fs::path(dir) / "checksums.txt")) || !disk->existsFile(pathToGenericString(fs::path(dir) / "columns.txt")));
    if (checksums.empty() || incomplete_temporary_part || disk->prefersRecursiveRemoval())
    {
        /// The fast path by listing files cannot be used for an incomplete part and is not faster on this disk.
        try
        {
            disk->removeSharedRecursive(pathToGenericString(fs::path(dir) / ""), !can_remove_shared_data, names_not_to_remove);
        }
        catch (const fs::filesystem_error & e)
        {
            if (e.code() == std::errc::no_such_file_or_directory)
            {
                /// If the directory was already removed (e.g. by clearOldTemporaryDirectories), nothing to do.
            }
            else
                throw;
        }
        return;
    }

    try
    {
        NameSet names_to_remove = {"checksums.txt", "columns.txt"};
        for (const auto & [file, _] : checksums.files)
            if (!endsWith(file, ".proj"))
                names_to_remove.emplace(file);

        names_to_remove = getActualFileNamesOnDisk(names_to_remove);

        /// Remove each expected file in directory, then remove directory itself.
        RemoveBatchRequest request;
        for (const auto & file : names_to_remove)
            request.emplace_back(pathToGenericString(fs::path(dir) / file));
        request.emplace_back(pathToGenericString(fs::path(dir) / "default_compression_codec.txt"), true);
        request.emplace_back(pathToGenericString(fs::path(dir) / "delete-on-destroy.txt"), true);
        request.emplace_back(pathToGenericString(fs::path(dir) / VersionMetadata::TXN_VERSION_METADATA_FILE_NAME), true);
        /// A leftover `txn_version.txt.tmp` would otherwise be missed here and leave the directory
        /// non-empty, forcing the slow recursive-removal fallback below.
        request.emplace_back(pathToGenericString(fs::path(dir) / VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME), true);
        request.emplace_back(pathToGenericString(fs::path(dir) / "metadata_version.txt"), true);
        request.emplace_back(pathToGenericString(fs::path(dir) / IMergeTreeDataPart::COLUMNS_SUBSTREAMS_FILE_NAME), true);
        request.emplace_back(pathToGenericString(fs::path(dir) / IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME), true);

        disk->removeSharedFiles(request, !can_remove_shared_data, names_not_to_remove);
        disk->removeDirectory(dir);
    }
    catch (...)
    {
        /// Recursive directory removal does many excessive "stat" syscalls under the hood.

        LOG_ERROR(log, "Cannot quickly remove directory {} by removing files; fallback to recursive removal. Reason: {}", fullPath(disk, dir), getCurrentExceptionMessage(false));
        try
        {
            disk->removeSharedRecursive(pathToGenericString(fs::path(dir) / ""), !can_remove_shared_data, names_not_to_remove);
        }
        catch (const fs::filesystem_error & e)
        {
            if (e.code() == std::errc::no_such_file_or_directory)
            {
                /// If the directory was already removed (e.g. by clearOldTemporaryDirectories), nothing to do.
            }
            else
                throw;
        }
    }
}

void DataPartStorageOnDiskBase::changeRootPath(const std::string & from_root, const std::string & to_root)
{
    /// This is a very dumb implementation, here for root path like
    /// "some/current/path/to/part" and change like
    /// "some/current" -> "other/different", we just replace prefix to make new root like
    /// "other/different/path/to/part".
    /// Here we expect that actual move was done by somebody else.

    size_t prefix_size = from_root.size();
    if (prefix_size > 0 && from_root.back() == '/')
        --prefix_size;

    if (prefix_size > root_path.size()
        || std::string_view(from_root).substr(0, prefix_size) != std::string_view(root_path).substr(0, prefix_size))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot change part root to {} because it is not a prefix of current root {}",
            from_root, root_path);

    size_t dst_size = to_root.size();
    if (dst_size > 0 && to_root.back() == '/')
        --dst_size;

    /// `root_path` is part-lifetime metadata of this (arena-owned) storage, so build its new value in
    /// the dedicated arena instead of the caller's default arena. Parent-part commit calls this for
    /// every projection storage, so otherwise the projection path escapes back to the default arena.
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        root_path = to_root.substr(0, dst_size) + root_path.substr(prefix_size);
    }

    /// See rename: keep a successfully-loaded (path-independent) reader, but clear a stale cached
    /// miss so the next access re-probes the new path.
    {
        std::lock_guard lock(skip_indices_packed_mutex);
        if (!skip_indices_packed_reader)
            skip_indices_packed_probed = false;
    }
}

SyncGuardPtr DataPartStorageOnDiskBase::getDirectorySyncGuard() const
{
    return volume->getDisk()->getDirectorySyncGuard(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir)));
}

std::unique_ptr<WriteBufferFromFileBase> DataPartStorageOnDiskBase::writeTransactionFile(const String & txn_file_name, WriteMode mode) const
{
    return volume->getDisk()->writeFile(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(txn_file_name)), 256, mode);
}

void DataPartStorageOnDiskBase::removeRecursive()
{
    executeWriteOperation([&](auto & disk) { disk.removeRecursive(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir))); });
}

void DataPartStorageOnDiskBase::removeSharedRecursive(bool keep_in_remote_fs)
{
    executeWriteOperation([&](auto & disk) { disk.removeSharedRecursive(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir)), keep_in_remote_fs, {}); });
}

void DataPartStorageOnDiskBase::createDirectories()
{
    executeWriteOperation([&](auto & disk) { disk.createDirectories(pathToGenericString(pathFromString(root_path) / pathFromString(part_dir))); });
}

bool DataPartStorageOnDiskBase::hasActiveTransaction() const
{
    return transaction != nullptr;
}

bool DataPartStorageOnDiskBase::isCaseInsensitive() const
{
    return getDisk()->isCaseInsensitive();
}

std::optional<String> DataPartStorageOnDiskBase::getSharedStorageIdentity(const IDisk & disk, const String & directory)
{
    /// The identity is the one that the disk gives to the directory itself (on `plain_rewritable`, the key prefix
    /// that the directory got when it was created). It does not depend on the files of the directory: the key of
    /// a file is the key of its blob, and a hard link keeps the blob of its source, so the files of a part cloned
    /// with hard links have the keys of the files of the source, and so have the files of another clone made
    /// later under the same name.
    return disk.getDirectoryIdentity(directory);
}

std::optional<String> DataPartStorageOnDiskBase::getSharedStorageIdentity() const
{
    return getSharedStorageIdentity(*volume->getDisk(), pathToGenericString(pathFromString(root_path) / pathFromString(part_dir)));
}

DataPartStorageOnDiskBase::~DataPartStorageOnDiskBase()
{
    /// Owns the identity the storage is bound to, and through it the previous ones.
    delete pinned_shared_storage_identity.load(std::memory_order_acquire);
}

void DataPartStorageOnDiskBase::pinSharedStorageIdentity(const String & identity)
{
    const auto * current = pinned_shared_storage_identity.load(std::memory_order_acquire);
    while (!current || current->identity != identity)
    {
        auto pinned = std::make_unique<PinnedSharedStorageIdentity>();
        pinned->identity = identity;
        /// The previous identity stays alive: another thread may be reading it right now.
        pinned->previous.reset(current);

        if (pinned_shared_storage_identity.compare_exchange_strong(
                current, pinned.get(), std::memory_order_release, std::memory_order_acquire))
        {
            [[maybe_unused]] const auto * owned_by_the_storage_now = pinned.release();
            return;
        }

        /// Another thread has bound the storage in between, and what it published keeps the previous identity
        /// alive. The object that was not published must not delete it.
        [[maybe_unused]] const auto * owned_by_the_published_identity = pinned->previous.release();
    }
}

bool DataPartStorageOnDiskBase::isPinnedToSharedStorageIdentity() const
{
    return pinned_shared_storage_identity.load(std::memory_order_acquire) != nullptr;
}

std::optional<DataPartStorageOnDiskBase::SharedStorageIdentityCheck> DataPartStorageOnDiskBase::getSharedStorageIdentityCheck() const
{
    const auto * pinned = pinned_shared_storage_identity.load(std::memory_order_acquire);
    if (!pinned)
        return std::nullopt;

    return SharedStorageIdentityCheck{
        .disk = volume->getDisk(),
        .directory = pathToGenericString(pathFromString(root_path) / pathFromString(part_dir)),
        .identity = pinned->identity};
}

void DataPartStorageOnDiskBase::SharedStorageIdentityCheck::operator()() const
{
    const auto current_identity = getSharedStorageIdentity(*disk, directory);
    if (current_identity && *current_identity == identity)
        return;

    /// A file may have been opened in the other directory, or the index of an archive read from it, before this check.
    /// The caller does not use what it got.
    if (current_identity)
        throw Exception(ErrorCodes::DATA_PART_CHANGED_ON_SHARED_STORAGE,
            "The directory {} of a data part on disk {} was replaced by another directory with the same name "
            "on the shared storage by another server while the part was in use. "
            "The data of the other directory was not used. Retry the query",
            directory, disk->getName());

    throw Exception(ErrorCodes::DATA_PART_CHANGED_ON_SHARED_STORAGE,
        "The directory {} of a data part on disk {} was removed from the shared storage by another server "
        "while the part was in use. Retry the query",
        directory, disk->getName());
}

void DataPartStorageOnDiskBase::assertSharedStorageIdentityUnchanged() const
{
    if (const auto check = getSharedStorageIdentityCheck())
        (*check)();
}

void DataPartStorageOnDiskBase::pinProjectionStorage(DataPartStorageOnDiskBase & projection_storage) const
{
    const auto check = getSharedStorageIdentityCheck();
    if (!check)
        return;

    /// The directory of the projection is found by the name of this directory, so it belongs to the bound directory
    /// only if the name still refers to that directory afterwards (see `getSharedStorageIdentityCheck`). A projection
    /// directory that does not exist (yet) has no identity and stays unbound.
    if (const auto projection_identity = projection_storage.getSharedStorageIdentity())
    {
        (*check)();
        projection_storage.pinSharedStorageIdentity(*projection_identity);
    }
}

std::shared_ptr<const PackedFilesReader> DataPartStorageOnDiskBase::getArchiveReaderForFile(const std::string & name) const
{
    /// Prefix gate: only "skp_idx_..." names can be archive members, so unrelated files never load
    /// or probe skp_idx.packed.
    if (!looksLikePackedSkipIndexFile(name))
        return nullptr;
    auto reader = getSkipIndicesPackedReader();
    return (reader && reader->exists(name)) ? reader : nullptr;
}

bool DataPartStorageOnDiskBase::existsFile(const std::string & name) const
{
    if (getArchiveReaderForFile(name))
        return true;
    return existsFileImpl(name);
}

size_t DataPartStorageOnDiskBase::getFileSize(const std::string & file_name) const
{
    if (auto reader = getArchiveReaderForFile(file_name))
        return reader->getFileSize(file_name);
    return getFileSizeImpl(file_name);
}

void DataPartStorageOnDiskBase::prepareRead(
    const std::string & name,
    const ReadSettings & settings,
    std::optional<size_t> read_hint,
    ReadPipeline & pipeline) const
{
    if (auto reader = getArchiveReaderForFile(name))
    {
        /// Members of skp_idx.packed skip the disk's normal pipeline (filesystem cache, async
        /// prefetch) and read through PackedFilesReader::readFile, which opens the archive via the
        /// underlying disk and wraps the result with ReadBufferFromFileView at the right offset.
        /// The archive's current location is captured here, so the reader holds no path of its own.
        auto disk = volume->getDisk();
        String archive_path = pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(SKIP_INDICES_PACKED_FILENAME));
        /// The archive is opened when the pipeline is built, so that is when the directory is checked.
        ReadPipeline::BufferCreator creator =
            [reader, disk, archive_path, name, read_hint, identity_check = getSharedStorageIdentityCheck()]
            (const StoredObject &, const ReadSettings & s, bool, bool)
            {
                auto buf = reader->readFile(disk, archive_path, name, s, read_hint);
                if (identity_check)
                    (*identity_check)();
                return buf;
            };
        pipeline.setSource(std::move(creator), StoredObjects{StoredObject{}}, settings);
        return;
    }
    prepareReadImpl(name, settings, read_hint, pipeline);

    /// The pipeline of a file on the disk already holds the objects it will read. A storage that opens its files
    /// when the pipeline is built (`Packed`) checks the directory again at that point.
    assertSharedStorageIdentityUnchanged();
}

std::unique_ptr<ReadBufferFromFileBase> DataPartStorageOnDiskBase::readFileIfExists(
    const std::string & name,
    const ReadSettings & settings,
    std::optional<size_t> read_hint) const
{
    std::unique_ptr<ReadBufferFromFileBase> buf;
    if (auto reader = getArchiveReaderForFile(name))
        buf = reader->readFile(
            volume->getDisk(),
            pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(SKIP_INDICES_PACKED_FILENAME)),
            name, settings, read_hint);
    else
        buf = readFileIfExistsImpl(name, settings, read_hint);

    /// The file is resolved to its objects by now. A file reported as missing is checked too: it may be missing
    /// only in the directory that replaced the one this storage is bound to.
    assertSharedStorageIdentityUnchanged();
    return buf;
}

std::shared_ptr<const PackedFilesReader> DataPartStorageOnDiskBase::getSkipIndicesPackedReader() const
{
    std::lock_guard lock(skip_indices_packed_mutex);
    if (skip_indices_packed_probed)
        return skip_indices_packed_reader;

    auto component_guard = Coordination::setCurrentComponent("DataPartStorageOnDiskBase::getSkipIndicesPackedReader");

    const String packed_path = pathToGenericString(pathFromString(root_path) / pathFromString(part_dir) / pathFromString(SKIP_INDICES_PACKED_FILENAME));
    auto disk = volume->getDisk();
    if (disk->existsFile(packed_path))
    {
        std::shared_ptr<const PackedFilesReader> found_reader;
        bool found_unsupported = false;

        /// On shared storage another replica may delete or relocate skp_idx.packed between the
        /// existence check above and the open below, so the open fails with a "no such key" error.
        /// Expect404ResponseScope keeps that 404 from being logged or counted as a DiskS3NoSuchKeyError
        /// (which fails stress tests); catching alone is not enough. If the archive is still present
        /// it is a genuine read error -> rethrow. Otherwise it was removed or moved: do NOT cache a
        /// miss (return without setting probed), so the next access re-probes against the current
        /// path -- after a rename the archive lives at the new path and must not be lost. A part that
        /// genuinely has no archive is cached as a miss via the existsFile-false branch above, so this
        /// does not loop.
        Expect404ResponseScope scope;
        try
        {
            auto buf = disk->readFile(packed_path, ReadSettings{}.adjustBufferSize(4096));
            auto index = readSkipIndicesPackedIndex(*buf, packed_path);
            found_unsupported = !index;
            found_reader = std::make_shared<PackedFilesReader>(index ? std::move(*index) : PackedFilesIO::Index{});
        }
        catch (const Exception &)
        {
            if (disk->existsFile(packed_path))
                throw;
            return nullptr;
        }

        /// The index was read from the directory the name of the part refers to now, and it is remembered for the
        /// lifetime of this storage. So it is kept only if that is still the directory this storage is bound to.
        /// See `pinSharedStorageIdentity`.
        assertSharedStorageIdentityUnchanged();

        skip_indices_packed_unsupported = found_unsupported;
        skip_indices_packed_reader = std::move(found_reader);
    }

    skip_indices_packed_probed = true;
    return skip_indices_packed_reader;
}

std::optional<PackedFilesIO::Index> DataPartStorageOnDiskBase::readSkipIndicesPackedIndex(ReadBuffer & in, const String & archive_path)
{
    /// An empty buffer is left to readIndex, which reports the truncated archive.
    if (!in.eof())
    {
        const auto version = static_cast<UInt8>(*in.position());
        if (version > PackedFilesIO::MAX_VERSION)
        {
            LOG_DEBUG(getLogger("DataPartStorageOnDiskBase"),
                "Skip indices archive {} has format version {}, newer than the supported {}. Skip indices stored in it will not be used",
                archive_path, static_cast<UInt32>(version), static_cast<UInt32>(PackedFilesIO::MAX_VERSION));
            return std::nullopt;
        }
    }
    return PackedFilesReader::readIndex(in);
}

void DataPartStorageOnDiskBase::seedSkipIndicesPackedReader(const PackedFilesIO::Index & index) const
{
    std::lock_guard lock(skip_indices_packed_mutex);
    skip_indices_packed_reader = std::make_shared<PackedFilesReader>(index);
    skip_indices_packed_probed = true;
}

void DataPartStorageOnDiskBase::seedSkipIndicesPackedReaderFrom(const IDataPartStorage & source) const
{
    const auto * source_disk = dynamic_cast<const DataPartStorageOnDiskBase *>(&source);
    if (!source_disk)
        return;

    /// Same-class access to the protected probe is allowed; this also triggers the source's lazy
    /// load if it hasn't been read yet.
    auto source_archive = source_disk->getSkipIndicesPackedReader();
    if (!source_archive)
        return;

    seedSkipIndicesPackedReader(source_archive->getIndex());
}

bool DataPartStorageOnDiskBase::isFileInPackedSkipIndicesArchive(const std::string & name) const
{
    auto reader = getSkipIndicesPackedReader();
    return reader != nullptr && reader->exists(name);
}

bool DataPartStorageOnDiskBase::hasSkipIndicesPackedArchive() const
{
    return getSkipIndicesPackedReader() != nullptr;
}

bool DataPartStorageOnDiskBase::hasUnsupportedSkipIndicesPackedArchive() const
{
    if (!getSkipIndicesPackedReader())
        return false;
    std::lock_guard lock(skip_indices_packed_mutex);
    return skip_indices_packed_unsupported;
}

void DataPartStorageOnDiskBase::copyArchiveEntryTo(
    const PackedFilesReader & source_archive,
    const String & file_name,
    PackedFilesWriter & target,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings) const
{
    /// Route the read through this storage's readFile (the overlay), not source_archive.readFile,
    /// so a storage where skp_idx.packed isn't a flat disk file still composes the read correctly.
    const auto file_size = source_archive.getFileSize(file_name);
    auto src = readFile(file_name, read_settings, file_size);
    auto dst = target.writeFile(file_name, write_settings);
    copyData(*src, *dst);
    dst->finalize();
    /// Carry over the uncompressed size so the rewritten archive keeps v1 accounting.
    if (auto uncompressed = source_archive.getFileUncompressedSize(file_name))
        target.setUncompressedSize(file_name, *uncompressed);
}

void DataPartStorageOnDiskBase::copyPackedSkipIndicesFilesInto(
    const NameSet & file_names,
    PackedFilesWriter & target,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings) const
{
    if (file_names.empty())
        return;

    auto source_archive = getSkipIndicesPackedReader();
    if (!source_archive)
        return;

    for (const auto & file_name : file_names)
    {
        if (source_archive->exists(file_name))
            copyArchiveEntryTo(*source_archive, file_name, target, read_settings, write_settings);
    }
}

void DataPartStorageOnDiskBase::filterPackedSkipIndicesArchiveTo(
    const NameSet & dropped_skip_index_archive_file_names,
    IDataPartStorage & new_storage,
    const WriteSettings & write_settings,
    const ReadSettings & read_settings,
    MergeTreeDataPartChecksums & checksums,
    bool sync) const
{
    auto source_archive = getSkipIndicesPackedReader();
    if (!source_archive)
        return;

    const String packed_filename{SKIP_INDICES_PACKED_FILENAME};
    /// Drop the inherited archive entry up front; we either re-add it below with the new
    /// contents or, if all virtual files were dropped, leave it removed so the new part
    /// reflects "no skip-index archive at all".
    checksums.remove(packed_filename);

    PackedFilesWriter writer;
    bool any_kept = false;

    for (const auto & file_name : source_archive->getFileNames())
    {
        /// Exact match: dropped_skip_index_archive_file_names lists the full virtual filenames inside the
        /// archive, not name prefixes. This is what prevents an index named "a" from also
        /// dropping files belonging to "a.b" when escape_index_filenames is off.
        if (dropped_skip_index_archive_file_names.contains(file_name))
            continue;

        any_kept = true;
        copyArchiveEntryTo(*source_archive, file_name, writer, read_settings, write_settings);
    }

    if (!any_kept)
        return;

    auto out = new_storage.writeFile(packed_filename, DBMS_DEFAULT_BUFFER_SIZE, write_settings);
    HashingWriteBuffer hashing(*out);
    auto [packed_index, _] = writer.finalize(hashing, {}, PackedFilesIO::VERSION_WITH_UNCOMPRESSED_SIZE);
    hashing.finalize();

    auto & checksum = checksums.files[packed_filename];
    checksum.file_size = hashing.count();
    checksum.file_hash = hashing.getHash();

    out->finalize();
    /// Match the rest of the mutated part's durability: with need_sync=true the caller fsyncs
    /// other on-disk artifacts (checksums.txt, column streams), so the rewritten archive must
    /// reach the device too. Otherwise a crash between finalize and checksum publication could
    /// leave the new part referencing an archive whose contents weren't flushed.
    if (sync)
        out->sync();

    /// Seed new_storage's reader from the in-memory index, mirroring fillSkipIndicesChecksums.
    /// On object-storage disks with a non-fake transaction (Keeper metadata) the archive's
    /// metadata isn't committed until the part transaction commits, which happens after
    /// finalizeMutatedPart. With columns_and_secondary_indices_sizes_lazy_calculation=0 the
    /// size accounting runs inside finalizeMutatedPart, before that commit; without this seed
    /// getSkipIndicesPackedReader probes the disk, misses the not-yet-committed archive, caches
    /// nullptr, and the surviving packed index's size is latched at zero.
    if (auto * disk_storage = dynamic_cast<DataPartStorageOnDiskBase *>(&new_storage))
        disk_storage->seedSkipIndicesPackedReader(packed_index);
}

}
