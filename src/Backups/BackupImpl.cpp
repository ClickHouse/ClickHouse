#include <Backups/BackupImpl.h>
#include <Access/Common/AccessRightsElement.h>
#include <Backups/BackupFactory.h>
#include <Backups/BackupFileInfo.h>
#include <Backups/BackupMetadataHandler.h>
#include <Backups/BackupUtils.h>
#include <Backups/BackupIO.h>
#include <Backups/IBackupEntry.h>
#include <Backups/BackupIO_S3.h>
#include <Backups/findCharacterNotPreservedByXML.h>
#include <Interpreters/Context.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <IO/PackedFilesReader.h>
#include <IO/PackedFilesIO.h>
#include <fmt/format.h>
#include <Common/SharedLockGuard.h>
#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/FailPoint.h>
#include <Common/StackTrace.h>
#include <Common/StringUtils.h>
#include <Common/Hex.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <base/pathToString.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <IO/Archives/IArchiveReader.h>
#include <IO/Archives/IArchiveWriter.h>
#include <IO/Archives/PackedArchiveWriter.h>
#include <IO/Archives/createArchiveReader.h>
#include <IO/Archives/createArchiveWriter.h>
#include <IO/ConcatReadBufferFromFile.h>
#include <IO/ReadBufferFromFileDecorator.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/XMLInputFromReadBuffer.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <IO/copyData.h>
#include <Interpreters/getNamedCollectionsOfQuery.h>
#include <Poco/Util/XMLConfiguration.h>
#if CLICKHOUSE_CLOUD && USE_SSL
#include <Backups/BackupEncryptionSidecar.h>
#endif
#include <Common/OpenSSLHelpers.h>
#include <Poco/SAX/InputSource.h>
#include <Poco/SAX/SAXParser.h>
#include <Poco/SAX/XMLReader.h>
#include <city.h>

#include <charconv>
#include <filesystem>
#include <optional>
#include <set>


namespace ProfileEvents
{
    extern const Event BackupsOpenedForRead;
    extern const Event BackupsOpenedForWrite;
    extern const Event BackupsOpenedForUnlock;
    extern const Event BackupReadMetadataMicroseconds;
    extern const Event BackupWriteMetadataMicroseconds;
    extern const Event BackupLockFileReads;
    extern const Event BackupPackDownloads;
    extern const Event BackupPackDownloadBytes;
}

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForBackupPacks;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 min_free_disk_space_for_temporary_data;
}

namespace FailPoints
{
    extern const char backup_fail_before_writing_metadata[];
    extern const char backup_fail_while_finalizing_archive[];
    extern const char backup_fail_before_removing_lock_file[];
    extern const char backup_fail_lock_file_check_after_creation[];
    extern const char backup_fail_lock_file_removal[];
    extern const char backup_fail_lock_file_write_after_commit[];
    extern const char backup_fail_lock_file_write_after_open[];
    extern const char backup_fail_reading_archive_size[];
    extern const char backup_pause_before_lock_file_creation[];
    extern const char backup_pause_after_lock_file_creation[];
}

namespace ErrorCodes
{
    extern const int BACKUP_NOT_FOUND;
    extern const int BACKUP_ALREADY_EXISTS;
    extern const int BACKUP_VERSION_NOT_SUPPORTED;
    extern const int BACKUP_DAMAGED;
    extern const int BAD_ARGUMENTS;
    extern const int NO_BASE_BACKUP;
    extern const int WRONG_BASE_BACKUP;
    extern const int BACKUP_ENTRY_ALREADY_EXISTS;
    extern const int BACKUP_ENTRY_NOT_FOUND;
    extern const int BACKUP_IS_EMPTY;
    extern const int CANNOT_RESTORE_TO_NONENCRYPTED_DISK;
    extern const int FAILED_TO_SYNC_BACKUP_OR_RESTORE;
    extern const int LOGICAL_ERROR;
    extern const int INSECURE_PATH;
    extern const int FAULT_INJECTED;
    extern const int TOO_MANY_ROWS_OR_BYTES;
    extern const int NOT_ENOUGH_SPACE;
}

namespace fs = std::filesystem;

namespace
{
    const int INITIAL_BACKUP_VERSION = 1;
    const int LIGHTWEIGHT_SNAPSHOT_VERSION = 2;
    /// Packed backups are version 3: a member isn't a standalone object, so a pre-v3 server must refuse
    /// one rather than read a whole pack as a single file.
    const int PACKED_FORMAT_VERSION = 3;
    const int CURRENT_BACKUP_VERSION = 3;
    constexpr auto BASE_BACKUP_COPY_S3_CREDENTIALS_FROM_BACKUP = "base_backup_copy_s3_credentials_from_backup";
    constexpr auto METADATA_FILE_NAME = ".backup";

    using SizeAndChecksum = IBackup::SizeAndChecksum;

    /// The manifest stores only the number of packs, so a pack object's name derives from its id.
    String getBackupPackObjectName(size_t pack_id)
    {
        return fmt::format("packs_{:04}", pack_id);
    }

    String hexChecksum(UInt128 checksum)
    {
        return getHexUIntLowercase(checksum);
    }

    UInt128 unhexChecksum(const String & checksum)
    {
        constexpr size_t num_chars_in_checksum = sizeof(UInt128) * 2;
        if (checksum.size() != num_chars_in_checksum)
            throw Exception(ErrorCodes::BACKUP_DAMAGED, "Unexpected size of checksum: {}, must be {}", checksum.size(), num_chars_in_checksum);
        return unhexUInt<UInt128>(checksum.data());
    }

    String formatSizeAndChecksum(const SizeAndChecksum & size_and_checksum)
    {
        return hexChecksum(size_and_checksum.second) + std::to_string(size_and_checksum.first);
    }

    UInt128 hashFileName(const String & file_name)
    {
        return CityHash_v1_0_2::CityHash128(file_name.data(), file_name.size());
    }

    /// Passes the metadata to the parser and computes its SHA-256 from the same bytes, so the digest describes exactly
    /// what was parsed.
    class XMLInputWithSHA256 final : public XML::IInput
    {
    public:
        explicit XMLInputWithSHA256(XML::IInput & in_) : in(in_), digest(EVP_sha256()) {}

        size_t read(char * to, size_t size) override
        {
            size_t bytes_read = in.read(to, size);
            digest.update(to, bytes_read);
            return bytes_read;
        }

        /// Lowercase hex. A successful parse reads the input to its end (see `XML::Parser::parseEpilog`), so then it
        /// covers the whole metadata.
        String finalize()
        {
            const String raw = digest.finalize();
            return hexString(raw.data(), raw.size());
        }

    private:
        XML::IInput & in;
        MessageDigest digest;
    };

    /// We store entries' file names in the backup without leading slashes.
    String removeLeadingSlash(const String & path)
    {
        if (path.starts_with('/'))
            return path.substr(1);
        return path;
    }

    /// A backup stores one object per data_file_name -- byte-identical files share one, and a file that is empty
    /// or comes entirely from the base backup has none. A plain backup (`deduplicate_files` = 0) instead stores one
    /// object per file, empty files included. This is what `num_entries` / `size_of_entries` count on read; the
    /// write side counts the same objects in `BackupCoordinationFileInfos::prepare`.
    bool claimPhysicalEntry(
        const BackupFileInfo & info, bool deduplicate_files, UnorderedSetWithMemoryTracking<String> & counted_objects)
    {
        if (!deduplicate_files)
            return true;
        if (info.data_file_name.empty())
            return false;
        return counted_objects.emplace(info.data_file_name).second;
    }

    /// Validate that a file name from a backup does not contain path traversal sequences.
    /// This prevents a corrupted or tampered backup from accessing files outside the intended directories during restore.
    void validateFileNameFromBackup(const String & file_name, const String & field_name, const String & backup_name_for_logging)
    {
        /// `pathFromString`, not the `fs::path` constructor: the name is UTF-8, which on Windows the
        /// constructor would decode through the active code page.
        fs::path path = pathFromString(file_name);

        /// Reject absolute or rooted paths.
        if (path.is_absolute() || path.has_root_name() || path.has_root_directory())
            throw Exception(
                ErrorCodes::INSECURE_PATH,
                "Backup {}: <{}> {} is an absolute path, which is not allowed",
                backup_name_for_logging,
                field_name,
                quoteString(file_name));

        /// Normalize the path and check that it does not escape the backup root.
        auto normalized = path.lexically_normal();

        /// Reject empty or degenerate paths.
        if (normalized.empty() || normalized == fs::path("."))
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED,
                "Backup {}: <{}> {} is empty or invalid",
                backup_name_for_logging,
                field_name,
                quoteString(file_name));

        /// After normalization, a path that escapes the root starts with "..".
        if (*normalized.begin() == "..")
            throw Exception(
                ErrorCodes::INSECURE_PATH,
                "Backup {}: <{}> {} resolves to a path outside the backup, which is not allowed",
                backup_name_for_logging,
                field_name,
                quoteString(file_name));

        /// The name is kept verbatim, and `listFiles` cuts a directory prefix off it by byte offset, so a
        /// name that is not already normalized yields a remainder that is rooted or escapes its directory.
        /// Compare the strings: two `fs::path` objects compare element-wise, so "a//b" equals "a/b".
        /// `pathToGenericString`: a path inside a backup is always `/`-separated and UTF-8, while
        /// `string` renders the preferred separator of the host and, on Windows, the active code page,
        /// which would make every name with a directory or a non-ASCII character in it compare unequal
        /// to itself.
        if (pathToGenericString(normalized) != file_name)
            throw Exception(
                ErrorCodes::INSECURE_PATH,
                "Backup {}: <{}> {} is not a normalized path, which is not allowed",
                backup_name_for_logging,
                field_name,
                quoteString(file_name));
    }

    /// Reads a member from a downloaded pack. The read outlives `readPackedMember` and can outlive the pack's release,
    /// so the buffer holds a reference to the file.
    class ReadBufferFromPackDownload final : public ReadBufferFromFileDecorator
    {
    public:
        ReadBufferFromPackDownload(
            std::shared_ptr<const TemporaryDataRawFile> file_, std::unique_ptr<SeekableReadBuffer> impl_, const String & file_name_)
            : ReadBufferFromFileDecorator(std::move(impl_), file_name_)
            , file(std::move(file_))
        {
        }

        /// Members are destroyed before the base class: close the reader before `file` can remove the temporary file under it.
        ~ReadBufferFromPackDownload() override { impl.reset(); }

    private:
        std::shared_ptr<const TemporaryDataRawFile> file;
    };

    void writeDataFileAndCopiesToArchive(
        IArchiveWriter & archive_writer, const IBackupWriter & writer, const BackupFileInfo & info, const BackupEntryPtr & entry)
    {
        const auto write_file = [&](const String & file_name)
        {
            auto out = archive_writer.writeFile(file_name, info.size);
            auto read_buffer = entry->getReadBuffer(writer.getReadSettings());
            if (info.base_size != 0)
                read_buffer->seek(info.base_size, SEEK_SET);
            copyData(*read_buffer, *out);
            out->finalize();
        };

        write_file(info.data_file_name);
        for (const auto & data_file_copy : info.dataFileCopies())
            write_file(data_file_copy);
    }
}


BackupImpl::BackupImpl(
    BackupFactory::CreateParams params_,
    const ArchiveParams & archive_params_,
    std::shared_ptr<IBackupReader> reader_,
    SnapshotReaderCreator lightweight_snapshot_reader_creator_)
    : params(std::move(params_))
    , backup_info(params.backup_info)
    , backup_name_for_logging(backup_info.toStringForLogging())
    , layout(!archive_params_.archive_name.empty() ? BackupLayout::Archive : BackupLayout::PerFile)
    , archive_params(archive_params_)
    , open_mode(OpenMode::READ)
    , reader(std::move(reader_))
    , lightweight_snapshot_reader_creator(std::move(lightweight_snapshot_reader_creator_))
    , version(INITIAL_BACKUP_VERSION)
    , base_backup_info(params.base_backup_info)
    , log(getLogger("BackupImpl"))
{
    open();
}


BackupImpl::BackupImpl(
    BackupFactory::CreateParams params_,
    const ArchiveParams & archive_params_,
    std::shared_ptr<IBackupWriter> writer_)
    : params(std::move(params_))
    , backup_info(params.backup_info)
    , backup_name_for_logging(backup_info.toStringForLogging())
    , layout(!archive_params_.archive_name.empty()
            ? BackupLayout::Archive
            : (params.backup_use_packed_format ? BackupLayout::Packed : BackupLayout::PerFile))
    , archive_params(archive_params_)
    , open_mode(OpenMode::WRITE)
    , writer(std::move(writer_))
    , coordination(params.backup_coordination)
    , uuid(params.backup_uuid)
    , backup_id(params.backup_id)
    , version(CURRENT_BACKUP_VERSION)
    , base_backup_info(params.base_backup_info)
    , log(getLogger("BackupImpl"))
{
    /// Checked here so that every destination engine rejects it.
    if (!archive_params_.archive_name.empty() && params.backup_use_packed_format)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "backup_use_packed_format is not supported with an archive destination");

#if CLICKHOUSE_CLOUD
    /// TODO: account packs when a resumed attempt recounts the written objects, and stop writing them once the
    /// metadata is published, like `writeFile` does.
    if (params.resume && params.backup_use_packed_format)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "backup_use_packed_format is not supported with a resumed backup yet");
#endif

    open();
}

BackupImpl::BackupImpl(
    const BackupInfo & backup_info_,
    const ArchiveParams & archive_params_,
    std::shared_ptr<IBackupReader> reader_)
    : backup_info(backup_info_)
    , backup_name_for_logging(backup_info.toStringForLogging())
    , layout(!archive_params_.archive_name.empty() ? BackupLayout::Archive : BackupLayout::PerFile)
    , archive_params(archive_params_)
    , open_mode(OpenMode::UNLOCK)
    , reader(reader_)
    , log(getLogger("BackupImpl"))
{
    open();
}

BackupImpl::~BackupImpl()
{
    if ((open_mode == OpenMode::WRITE) && !writing_finalized && !corrupted)
    {
        /// It is suspicious to destroy BackupImpl without finalization while writing a backup when there is no exception.
        LOG_ERROR(log, "BackupImpl is not finalized or marked as corrupted when destructor is called. Stack trace: {}", StackTrace().toString());
        chassert(false, "BackupImpl is not finalized or marked as corrupted when destructor is called.");
    }

    try
    {
        close();
    }
    catch (...)
    {
        DB::tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void BackupImpl::open()
{
    std::lock_guard lock{mutex};

#if CLICKHOUSE_CLOUD && USE_SSL
    encryption_sidecar = std::make_unique<BackupEncryptionSidecar>(*this);
#endif

    if (open_mode == OpenMode::UNLOCK)
    {
        ProfileEvents::increment(ProfileEvents::BackupsOpenedForUnlock);
        LOG_INFO(log, "Unlocking backup: {}", backup_name_for_logging);
    }
    else if (open_mode == OpenMode::READ)
    {
        ProfileEvents::increment(ProfileEvents::BackupsOpenedForRead);
        LOG_INFO(log, "Reading backup: {}", backup_name_for_logging);
    }
    else
    {
        ProfileEvents::increment(ProfileEvents::BackupsOpenedForWrite);
        timestamp = std::time(nullptr);
        lock_file_name = isArchive() ? (archive_params.archive_name + ".lock") : ".lock";
        lock_file_before_first_file_checked = false;
        writing_finalized = false;

        /// `open` runs from the constructor, so a throw anywhere below leaves no backup behind for
        /// anything else to clean up. The lock must not outlive the attempt that created it: it fences
        /// the destination against every later one, which cannot match it either, because a retry picks
        /// a fresh backup UUID. That covers opening the archive as much as taking the lock.
        try
        {
#if CLICKHOUSE_CLOUD
            if (params.resume)
                BackupResumer(*this, *params.resume).openDestination();
            else
#endif
            {
                LOG_INFO(log, "Writing backup: {}", backup_name_for_logging);
                if (!uuid)
                    uuid = UUIDHelpers::generateV4();

                /// Check that we can write a backup there and create the lock file to own this destination.
                checkBackupDoesntExist();
                if (!params.is_internal_backup)
                    createLockFile();

                /// `createLockFile` can already have proven the lock is ours: it created the lock exclusively,
                /// or read it back and found this attempt's own contents in it. Reading it a second time right
                /// away cannot make that ownership any more certain, and it can fail on its own: that would
                /// abort an uncontended backup and leave behind a lock nothing can remove, because removal
                /// needs a readable lock too.
                ///
                /// An archive is the exception: `openArchive` below truncates the archive file right away, before
                /// any checked write. The lock being ours when it was created does not keep it ours: a `File(...)`
                /// destination is reachable through `Disk(...)` too, whose writer overwrites `.lock` in rewrite
                /// mode. So check the lock again before touching the archive, or a backup that has lost its lock
                /// can truncate the archive of the one that took it.
                if (!lock_file_verified_on_create || isArchive())
                {
                    fiu_do_on(FailPoints::backup_fail_lock_file_check_after_creation,
                    {
                        throw Exception(
                            ErrorCodes::FAULT_INJECTED,
                            "Failpoint backup_fail_lock_file_check_after_creation is triggered");
                    });
                    checkLockFile(true);
                }
                FailPointInjection::pauseFailPoint(FailPoints::backup_pause_after_lock_file_creation);
            }

            if (isArchive())
                openArchive();
        }
        catch (...)
        {
            if (!params.is_internal_backup)
                tryRemoveOwnLockFile();
            throw;
        }
    }

    /// A write opens the archive inside the guard above, where a failure still removes the lock.
    if (isArchive() && open_mode != OpenMode::WRITE)
        openArchive();

    if (open_mode == OpenMode::READ || open_mode == OpenMode::UNLOCK)
        readBackupMetadata();
}

void BackupImpl::close()
{
    std::lock_guard lock{mutex};
    closeArchive(/* finalize= */ false);
    writer.reset();
    reader.reset();
    lightweight_snapshot_reader.reset();
    coordination.reset();
}

void BackupImpl::openArchive()
{
    if (!isArchive())
        return;

    const String & archive_name = archive_params.archive_name;

    if (open_mode == OpenMode::READ)
    {
        if (!reader->fileExists(archive_name))
            throw Exception(ErrorCodes::BACKUP_NOT_FOUND, "Backup {} not found", backup_name_for_logging);
        size_t archive_size = reader->getFileSize(archive_name);
        archive_reader = createArchiveReader(archive_name, [my_reader = reader, archive_name]{ return my_reader->readFile(archive_name); }, archive_size);
        archive_reader->setPassword(archive_params.password);
    }
    else
    {
        archive_writer = createArchiveWriter(
            archive_name, writer->writeFile(archive_name), DBMS_DEFAULT_BUFFER_SIZE, archive_params.adaptive_buffer_max_size);
        archive_writer->setPassword(archive_params.password);
        archive_writer->setCompression(archive_params.compression_method, archive_params.compression_level);
    }
}

void BackupImpl::closeArchive(bool finalize)
{
    if (archive_writer)
    {
        if (finalize)
        {
            fiu_do_on(FailPoints::backup_fail_while_finalizing_archive,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Failpoint backup_fail_while_finalizing_archive is triggered");
            });
            archive_writer->finalize();
        }
        else
            archive_writer->cancel();
    }

    archive_reader.reset();
    archive_writer.reset();
}

/// The UUIDs of the backups opened so far in a chain of base backups.
struct BaseBackupChain
{
    explicit BaseBackupChain(const UUID & first_uuid) : uuids{first_uuid} {}

    bool contains(const UUID & uuid) const
    {
        std::lock_guard lock{mutex};
        return uuids.contains(uuid);
    }

    void add(const UUID & uuid)
    {
        std::lock_guard lock{mutex};
        uuids.insert(uuid);
    }

private:
    mutable std::mutex mutex;
    SetWithMemoryTracking<UUID> uuids TSA_GUARDED_BY(mutex);
};

std::shared_ptr<const IBackup> BackupImpl::getBaseBackup() const
{
    /// An incremental RESTORE asks for the base backup once per file that has data in it, so the common
    /// case - the base is already open - must not take the lock exclusively: a writer blocks every new
    /// shared locker, and these calls sit between the lookups that this mutex is shared for.
    {
        SharedLockGuard lock{mutex};
        if (base_backup || !base_backup_info)
            return base_backup;
    }
    std::lock_guard lock{mutex};
    /// `getBaseBackupUnlocked` re-checks the same condition, so two threads that both miss here still
    /// open the base once, and a base that failed its checks is still retried on the next call.
    return getBaseBackupUnlocked();
}

std::shared_ptr<const IBackup> BackupImpl::getBaseBackupUnlocked() const
{
    if (!base_backup && base_backup_info)
    {
        /// Copy the credentials into a local copy only used for opening the base backup.
        /// The stored `base_backup_info` must stay unchanged because `writeBackupMetadata`
        /// serializes it into the `.backup` file, and the copied credentials must not be persisted there.
        BackupInfo effective_base_backup_info = *base_backup_info;
        if (params.use_same_s3_credentials_for_base_backup)
        {
            backup_info.copyS3CredentialsTo(effective_base_backup_info, params.context);
        }
        else if (base_backup_copy_s3_credentials_from_backup && backup_info.canCopyS3CredentialsTo(effective_base_backup_info, params.context))
        {
            /// Metadata marker asks to copy credentials from this backup locator at restore time.
            backup_info.copyS3CredentialsTo(effective_base_backup_info, params.context);
        }

        BackupFactory::CreateParams base_params = params.getCreateParamsForBaseBackup(std::move(effective_base_backup_info), archive_params.password);
        /// A host of `RESTORE ... ON CLUSTER` takes the base backup from the metadata of this backup, as its initiator did.
        if (open_mode == OpenMode::READ && !base_params.backup_info.id_arg.empty())
        {
            auto base_context = Context::createCopy(base_params.context);
            base_context->addReplayNamedCollectionRights(getNamedCollectionsOfBackupDestination(base_params.backup_info).getRights());
            base_params.context = std::move(base_context);
        }
        /// A backup being written only looks up the sizes and checksums of the files of its base, to skip the files the base
        /// already has. For a base of millions of files, the rest of the information about its files takes gigabytes.
        base_params.for_file_lookups_only = (open_mode == OpenMode::WRITE);
        if (open_mode == OpenMode::READ)
        {
            base_params.base_backup_chain = params.base_backup_chain ? params.base_backup_chain : std::make_shared<BaseBackupChain>(*uuid);
            if (base_backup_uuid && base_params.base_backup_chain->contains(*base_backup_uuid))
                throw Exception(
                    ErrorCodes::WRONG_BASE_BACKUP,
                    "Backup {}: Its chain of base backups returns to {}",
                    backup_name_for_logging,
                    base_params.backup_info.toStringForLogging());
        }
        auto opened_base_backup = BackupFactory::instance().createBackup(base_params);

        if ((open_mode == OpenMode::READ) && (base_backup_uuid != opened_base_backup->getUUID()))
        {
            throw Exception(
                ErrorCodes::WRONG_BASE_BACKUP,
                "Backup {}: The base backup {} has different UUID ({} != {})",
                backup_name_for_logging,
                opened_base_backup->getNameForLogging(),
                toString(opened_base_backup->getUUID()),
                (base_backup_uuid ? toString(*base_backup_uuid) : ""));
        }

        if (open_mode == OpenMode::READ)
            base_params.base_backup_chain->add(opened_base_backup->getUUID());

        /// Cached only after the checks pass, so a base that fails them is checked again on the next call.
        base_backup_uuid = opened_base_backup->getUUID();
        base_backup = std::move(opened_base_backup);
    }
    return base_backup;
}

std::map<String, String> BackupImpl::getEngineSettings() const
{
    SharedLockGuard lock{mutex};

    /// Both a BACKUP and a RESTORE can involve more than one engine with different endpoint settings, which
    /// a flat map cannot represent: an incremental BACKUP writes through `writer` but also reads from the
    /// base backup, and a RESTORE reads from the base backup (incremental restores) and/or the lightweight
    /// snapshot reader in addition to the top-level backup. Report the engine settings only when a single
    /// engine is involved; otherwise omit them.
    if (base_backup_info || lightweight_snapshot_reader)
        return {};

    if (writer)
        return writer->getSerializedSettings();

    if (reader)
        return reader->getSerializedSettings();

    return {};
}

size_t BackupImpl::getNumFiles() const
{
    return num_files.load(std::memory_order_relaxed);
}

UInt64 BackupImpl::getTotalSize() const
{
    return total_size.load(std::memory_order_relaxed);
}

size_t BackupImpl::getNumEntries() const
{
    return num_entries.load(std::memory_order_relaxed);
}

UInt64 BackupImpl::getSizeOfEntries() const
{
    return size_of_entries.load(std::memory_order_relaxed);
}

UInt64 BackupImpl::getUncompressedSize() const
{
    return uncompressed_size.load(std::memory_order_relaxed);
}

UInt64 BackupImpl::getCompressedSize() const
{
    return compressed_size.load(std::memory_order_relaxed);
}

size_t BackupImpl::getNumReadFiles() const
{
    return num_read_files.load(std::memory_order_relaxed);
}

UInt64 BackupImpl::getNumReadBytes() const
{
    return num_read_bytes.load(std::memory_order_relaxed);
}

void BackupImpl::writeBackupMetadata()
{
    LOG_TRACE(log, "Backup {}: Writing metadata", backup_name_for_logging);
    auto timer = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::BackupWriteMetadataMicroseconds);

    chassert(!params.is_internal_backup);
    checkLockFile(true);

#if CLICKHOUSE_CLOUD
    /// A Keeper session can expire while this upload is in flight. The progress fingerprint covers every
    /// input written to the manifest, so a new owner can only publish the same metadata bytes.
    if (params.resume)
        params.resume->check_owner();
#endif

    std::unique_ptr<WriteBuffer> out;
    if (isArchive())
        out = archive_writer->writeFile(METADATA_FILE_NAME);
    else
        out = writer->writeFile(METADATA_FILE_NAME);

    /// A value XML cannot carry unchanged has no escaped form either, and writing it raw reported
    /// `BACKUP_CREATED` over a manifest that reads back wrong, or not at all.
    ///
    /// The value is never quoted in the message: `<base_backup>` holds a locator that can carry credentials.
    auto xml_string = [](std::string_view element, const String & str)
    {
        if (auto offset = findCharacterNotPreservedByXML(str))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot write the backup metadata: the value of <{}> has a character at byte offset {} that "
                "XML cannot carry unchanged. The value is not shown because it may carry credentials",
                element,
                *offset);
        return std::string_view(str.data(), str.size());
    };

    /// Iterate in place instead of copying all file infos (a backup can contain millions).
    size_t num_all_file_infos = 0;
    bool base_backup_in_use = false;
    /// Keyed by data_file_name, not pack_id: a reference inherits its target's name but keeps pack_id == -1,
    /// so a per-file test on pack_id would answer differently for the two depending on the iteration order.
    UnorderedSetWithMemoryTracking<String> packed_data_file_names;
    coordination->forEachFileInfoForAllHosts([&](const BackupFileInfo & info)
    {
        ++num_all_file_infos;
        if (info.base_size)
            base_backup_in_use = true;
        if (info.pack_id >= 0)
            packed_data_file_names.emplace(info.data_file_name);
    });

    if (num_all_file_infos == 0)
        throw Exception(ErrorCodes::BACKUP_IS_EMPTY, "Backup must not be empty");

    /// Bump the version and emit num_packs only if a pack was actually written; an all-large-file packed
    /// backup is a one-object-per-file backup and stays readable by older servers.
    const bool has_packs = isPacked() && (packs.count > 0);

    int version_to_write = INITIAL_BACKUP_VERSION;
    if (has_packs)
        version_to_write = PACKED_FORMAT_VERSION;
    else if (params.is_lightweight_snapshot)
        version_to_write = LIGHTWEIGHT_SNAPSHOT_VERSION;

    *out << "<config>";
    *out << "<version>" << version_to_write << "</version>";
    *out << "<deduplicate_files>" << params.deduplicate_files << "</deduplicate_files>";
    *out << "<timestamp>"
#if CLICKHOUSE_CLOUD
         /// A continued attempt republishes the timestamp of the one it continues, byte for byte.
         << (params.resume ? params.resume->timestamp_text : toString(LocalDateTime{timestamp}))
#else
         << toString(LocalDateTime{timestamp})
#endif
         << "</timestamp>";
    *out << "<uuid>" << toString(*uuid) << "</uuid>";
    if (!backup_id.empty())
        *out << "<backup_id>" << xml << xml_string("backup_id", backup_id) << "</backup_id>";
    if (params.data_file_name_generator != BackupDataFileNameGeneratorType::FirstFileName)
        *out << "<data_file_name_generator>" << SettingFieldBackupDataFileNameGeneratorTypeTraits::toString(params.data_file_name_generator)
             << "</data_file_name_generator>";

    if (has_packs)
        *out << "<num_packs>" << packs.count << "</num_packs>";

    if (base_backup_info)
    {
        if (base_backup_in_use)
        {
            /// Persist base backup locators without inline `S3` credentials.
            BackupInfo effective_base_backup_info = *base_backup_info;
            if (params.use_same_s3_credentials_for_base_backup)
                backup_info.copyS3CredentialsTo(effective_base_backup_info, params.context);

            const BackupInfo base_backup_info_for_metadata = effective_base_backup_info.withoutS3Credentials(params.context);
            const bool base_backup_credentials_were_stripped = base_backup_info_for_metadata.toString() != effective_base_backup_info.toString();
            bool base_backup_can_use_this_backup_credentials = false;

            if (base_backup_credentials_were_stripped && backup_info.canCopyS3CredentialsTo(base_backup_info_for_metadata, params.context))
            {
                BackupInfo base_backup_info_with_this_backup_credentials = base_backup_info_for_metadata;
                backup_info.copyS3CredentialsTo(base_backup_info_with_this_backup_credentials, params.context);
                base_backup_can_use_this_backup_credentials = base_backup_info_with_this_backup_credentials.toString() == effective_base_backup_info.toString();
            }

            /// Named for readability. Inline would be safe too: the temporary lives to the end of the
            /// full-expression, which is the whole statement.
            const String base_backup_text = base_backup_info_for_metadata.toString();
            *out << "<base_backup>" << xml << xml_string("base_backup", base_backup_text) << "</base_backup>";
            *out << "<base_backup_uuid>" << getBaseBackupUnlocked()->getUUID() << "</base_backup_uuid>";
            if (base_backup_can_use_this_backup_credentials)
                *out << "<" << BASE_BACKUP_COPY_S3_CREDENTIALS_FROM_BACKUP << ">true</"
                     << BASE_BACKUP_COPY_S3_CREDENTIALS_FROM_BACKUP << ">";
        }
    }

    if (params.is_lightweight_snapshot)
    {
        *out << "<original_endpoint>" << xml << xml_string("original_endpoint", original_endpoint) << "</original_endpoint>";
        *out << "<original_namespace>" << xml << xml_string("original_namespace", original_namespace) << "</original_namespace>";
    }

    num_files = num_all_file_infos;
    total_size = 0;
    num_entries = coordination->getNumEntries();
    size_of_entries = coordination->getSizeOfEntries();

    *out << "<contents>";
    coordination->forEachFileInfoForAllHosts([&](const BackupFileInfo & info)
    {
        *out << "<file>";

        *out << "<name>" << xml << xml_string("name", info.file_name) << "</name>";
        *out << "<size>" << info.size << "</size>";

        if (info.hasObjectKey())
        {
            *out << "<object_key>" << xml << xml_string("object_key", info.objectKey()) << "</object_key>";
            if (original_endpoint.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "In lightweight snapshot backup, the endpoint should not be empty. Do not run this command with `ON CLUSTER`");
        }

        if (info.size)
        {
            *out << "<checksum>" << hexChecksum(info.checksum) << "</checksum>";
            if (info.base_size)
            {
                *out << "<use_base>true</use_base>";
                if (info.base_size != info.size)
                {
                    *out << "<base_size>" << info.base_size << "</base_size>";
                    *out << "<base_checksum>" << hexChecksum(info.base_checksum) << "</base_checksum>";
                }
            }
            if (!info.data_file_name.empty() && (info.data_file_name != info.file_name))
                *out << "<data_file>" << xml << xml_string("data_file", info.data_file_name) << "</data_file>";
            if (packed_data_file_names.contains(info.data_file_name))
                *out << "<packed>true</packed>";
            if (info.encrypted_by_disk)
                *out << "<encrypted_by_disk>true</encrypted_by_disk>";
        }

        total_size += info.size;

        *out << "</file>";
    });
    *out << "</contents>";

    *out << "</config>";

    out->finalize();

    uncompressed_size = size_of_entries + out->count();
#if CLICKHOUSE_CLOUD && USE_SSL
    uncompressed_size += encryption_sidecar->getFileSize();
#endif

    LOG_TRACE(log, "Backup {}: Metadata was written", backup_name_for_logging);
}


#if CLICKHOUSE_CLOUD
void BackupImpl::recalculateMetadataCounters()
{
    num_files = 0;
    total_size = 0;
    num_entries = coordination->getNumEntries();
    size_of_entries = coordination->getSizeOfEntries();

    coordination->forEachFileInfoForAllHosts([&](const BackupFileInfo & info)
    {
        ++num_files;
        total_size += info.size;
    });

    uncompressed_size = size_of_entries + writer->getFileSize(METADATA_FILE_NAME);
#if USE_SSL
    uncompressed_size += encryption_sidecar->getFileSize();
#endif
}
#endif


void BackupImpl::readBackupMetadata()
{
    LOG_TRACE(log, "Backup {}: Reading metadata", backup_name_for_logging);
    auto timer = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::BackupReadMetadataMicroseconds);

    std::unique_ptr<ReadBuffer> in;
    if (isArchive())
    {
        if (!archive_reader->fileExists(METADATA_FILE_NAME))
            throw Exception(ErrorCodes::BACKUP_NOT_FOUND, "Archive {} is not a backup", backup_name_for_logging);
        setCompressedSize();
        in = archive_reader->readFile(METADATA_FILE_NAME, /*throw_on_not_found=*/true);
    }
    else
    {
        if (!reader->fileExists(METADATA_FILE_NAME))
            throw Exception(ErrorCodes::BACKUP_NOT_FOUND, "Backup {} not found", backup_name_for_logging);
        in = reader->readFile(METADATA_FILE_NAME);
    }

    num_files = 0;
    total_size = 0;
    num_entries = 0;
    size_of_entries = 0;
    /// UNLOCK and lookup-only bases never read file data, so they skip pack loading and entry counting.
    const bool reads_data = (open_mode == OpenMode::READ) && !params.for_file_lookups_only;
    UnorderedSetWithMemoryTracking<String> counted_objects;
    UnorderedSetWithMemoryTracking<String> declared_packed_files;

    bool contents_seen = false;
    /// Absent in manifests written before the setting existed, when every backup was deduplicated.
    bool deduplicate_files = true;

    /// Strict parsers: reject trailing garbage / unknown boolean text (fail closed with BACKUP_DAMAGED)
    /// instead of DB::parse's lenient truncation (e.g. <size>12x34</size> read as 12).
    auto to_uint64 = [&](const String & value, const String & key) -> UInt64
    {
        UInt64 result = 0;
        const char * begin = value.data();
        const char * end = begin + value.size();
        auto [ptr, ec] = std::from_chars(begin, end, result);
        if (ec != std::errc{} || ptr != end)
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED, "Backup {}: Cannot parse <{}> value {}", backup_name_for_logging, key, quoteString(value));
        return result;
    };
    auto to_bool = [&](const String & value, std::string_view key) -> bool
    {
        if (value == "true" || value == "1")
            return true;
        if (value == "false" || value == "0")
            return false;
        throw Exception(
            ErrorCodes::BACKUP_DAMAGED, "Backup {}: Cannot parse <{}> boolean value {}", backup_name_for_logging, key, quoteString(value));
    };

    BackupMetadataHandler handler;

    handler.on_header = [&](const BackupMetadataHandler::Fields & h) TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        auto req = [&](const Poco::XML::XMLString & key) -> const String &
        {
            auto it = h.find(key);
            if (it == h.end())
                throw Exception(
                    ErrorCodes::BACKUP_DAMAGED, "Backup {}: Cannot read <{}> from metadata", backup_name_for_logging, key);
            return it->second;
        };

        /// Range-check the parsed UInt64 before narrowing to int: a value that fits in UInt64 but not in
        /// int would otherwise wrap (e.g. 4294967298 -> 2) and pass the supported-range check.
        const auto version_value = to_uint64(req("version"), "version");
        if ((version_value < INITIAL_BACKUP_VERSION) || (version_value > CURRENT_BACKUP_VERSION))
            throw Exception(
                ErrorCodes::BACKUP_VERSION_NOT_SUPPORTED, "Backup {}: Version {} is not supported", backup_name_for_logging, version_value);
        version = static_cast<int>(version_value);

        timestamp = parse<::LocalDateTime>(req("timestamp")).to_time_t();
        uuid = parse<UUID>(req("uuid"));

        if (h.contains("backup_id"))
            backup_id = req("backup_id");

        if (h.contains("deduplicate_files"))
            deduplicate_files = to_bool(req("deduplicate_files"), "deduplicate_files");

        if (h.contains("num_packs"))
        {
            packs.count = to_uint64(req("num_packs"), "num_packs");
            if (packs.count > 0)
            {
                if (layout == BackupLayout::Archive)
                    throw Exception(ErrorCodes::BACKUP_DAMAGED,
                        "Archive backup cannot contain packed objects (num_packs > 0)");
                /// Keep the version field authoritative: an older server would misread packs_* as ordinary files.
                if (version < PACKED_FORMAT_VERSION)
                    throw Exception(ErrorCodes::BACKUP_DAMAGED,
                        "Backup {}: Metadata declares {} packs but its version {} predates the packed format (version {})",
                        backup_name_for_logging, packs.count, version, PACKED_FORMAT_VERSION);
            }
        }

        if (h.contains("base_backup") && !base_backup_info)
        {
            base_backup_info = BackupInfo::fromString(req("base_backup"));

            /// The marker is honored only when the base backup locator itself comes from the metadata:
            /// if the locator was overridden with the `base_backup` setting, the override is used as is.
            auto it = h.find(BASE_BACKUP_COPY_S3_CREDENTIALS_FROM_BACKUP);
            base_backup_copy_s3_credentials_from_backup
                = (it != h.end()) && to_bool(it->second, BASE_BACKUP_COPY_S3_CREDENTIALS_FROM_BACKUP);
        }

        if (h.contains("base_backup_uuid"))
            base_backup_uuid = parse<UUID>(req("base_backup_uuid"));

        if (h.contains("original_endpoint"))
            original_endpoint = req("original_endpoint");
        if (h.contains("original_namespace"))
            original_namespace = req("original_namespace");

        contents_seen = true;
    };

    /// Many files of a backup have the same size and checksum (e.g. `columns.txt` of the parts of a table), so the keys
    /// are deduplicated while they are read, whenever their number doubles since the previous time: this keeps the vector
    /// at about twice the number of distinct keys, however many duplicates there are.
    static constexpr size_t min_num_sizes_and_checksums_to_deduplicate = 65536;
    size_t num_sizes_and_checksums_after_deduplication = 0;
    auto deduplicate_sizes_and_checksums = [&]() TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        std::ranges::sort(sizes_and_checksums);
        sizes_and_checksums.erase(std::ranges::unique(sizes_and_checksums).begin(), sizes_and_checksums.end());
        num_sizes_and_checksums_after_deduplication = sizes_and_checksums.size();
    };

    auto add_file_name = [&](const String & file_name, const SizeAndChecksum & size_and_checksum) TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        if (params.for_file_lookups_only)
            sizes_and_checksums_by_name_hash.emplace_back(hashFileName(file_name), size_and_checksum);
        else
            file_names.emplace(file_name, size_and_checksum);
    };

    /// `readBackupMetadata` runs under `mutex` (TSA_REQUIRES), and `on_file` is invoked synchronously from
    /// `parse` below while that lock is held, so the guarded members are safe to touch here. TSA cannot
    /// see through the lambda boundary, hence the explicit suppression.
    handler.on_file = [&](const BackupMetadataHandler::Fields & f) TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        auto req = [&](const Poco::XML::XMLString & key) -> const String &
        {
            auto it = f.find(key);
            if (it == f.end())
                throw Exception(
                    ErrorCodes::BACKUP_DAMAGED, "Backup {}: Cannot read <{}> of a file from metadata", backup_name_for_logging, key);
            return it->second;
        };
        auto opt = [&](const Poco::XML::XMLString & key, const String & def) -> String
        {
            auto it = f.find(key);
            return it == f.end() ? def : it->second;
        };
        auto get_bool = [&](const Poco::XML::XMLString & key, bool def)
        {
            auto it = f.find(key);
            return it == f.end() ? def : to_bool(it->second, key);
        };

        BackupFileInfo info;
        info.file_name = req("name");
        validateFileNameFromBackup(info.file_name, "name", backup_name_for_logging);
        info.setObjectKey(opt("object_key", ""));
        info.size = to_uint64(req("size"), "size");
        if (info.size)
        {
            info.checksum = unhexChecksum(req("checksum"));

            bool use_base = get_bool("use_base", false);
            auto base_size_it = f.find("base_size");
            info.base_size = (base_size_it != f.end()) ? to_uint64(base_size_it->second, "base_size") : (use_base ? info.size : 0);
            if (info.base_size)
                use_base = true;

            if (info.base_size > info.size)
            {
                throw Exception(
                    ErrorCodes::BACKUP_DAMAGED,
                    "Backup {}: Base size must not be greater than the size of entry {}",
                    backup_name_for_logging,
                    quoteString(info.file_name));
            }

            if (use_base)
            {
                if (info.base_size == info.size)
                    info.base_checksum = info.checksum;
                else
                    info.base_checksum = unhexChecksum(req("base_checksum"));
            }

            if (info.size > info.base_size)
            {
                info.data_file_name = opt("data_file", info.file_name);
                if (info.data_file_name != info.file_name)
                    validateFileNameFromBackup(info.data_file_name, "data_file", backup_name_for_logging);
            }
            info.encrypted_by_disk = get_bool("encrypted_by_disk", false);
        }

        const bool packed = get_bool("packed", false);
        if (packed)
        {
            if (info.data_file_name.empty())
                throw Exception(
                    ErrorCodes::BACKUP_DAMAGED,
                    "Backup {}: File {} is marked as packed but stores no data in this backup",
                    backup_name_for_logging,
                    quoteString(info.file_name));
            if (reads_data)
                declared_packed_files.emplace(info.data_file_name);
        }

        const auto size_and_checksum = std::pair{info.size, info.checksum};

        /// Update counters before `info` is moved below.
        ++num_files;
        total_size += info.size;
        /// Pack entries are counted in loadPackIndexes.
        if (reads_data && !packed && claimPhysicalEntry(info, deduplicate_files, counted_objects))
        {
            ++num_entries;
            size_of_entries += info.size - info.base_size;
        }

        /// UNLOCK keeps no state per data part (see below) and releases the locks of a snapshot, so it is not refused at the memory limit.
        if (open_mode != OpenMode::UNLOCK)
            BackupUtils::checkMemoryLimitPeriodically(num_files);

        if (info.hasObjectKey())
        {
            if (original_endpoint.empty() || original_namespace.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "In lightweight snapshot backup, the endpoint or namespace should be not empty. We cannot restore this file.");

            /// UNLOCK only reads table metadata to remove the snapshot's locks, never the data parts
            /// (`object_key` entries). Skipping their bookkeeping avoids holding one `BackupFileInfo` per
            /// part, which OOMs the server for snapshots with millions of parts.
            if (open_mode != OpenMode::UNLOCK)
            {
                if (open_mode == OpenMode::READ)
                    lightweight_snapshot_reader = lightweight_snapshot_reader_creator(original_endpoint, original_namespace);

                add_file_name(info.file_name, size_and_checksum);
                file_object_keys.emplace(info.file_name, info.objectKey());
                /// The key is copied from `info.objectKey()` before `info` is moved into the value.
                lightweight_snapshot_file_infos.try_emplace(info.objectKey(), std::move(info));
            }
        }
        else
        {
            add_file_name(info.file_name, size_and_checksum);
            if (info.size)
            {
                if (params.for_file_lookups_only)
                {
                    sizes_and_checksums.push_back(size_and_checksum);
                    if (sizes_and_checksums.size()
                        >= std::max(min_num_sizes_and_checksums_to_deduplicate, 2 * num_sizes_and_checksums_after_deduplication))
                        deduplicate_sizes_and_checksums();
                }
                else
                    file_infos.try_emplace(size_and_checksum, std::move(info));
            }
        }
    };

    Poco::XML::SAXParser xml_parser;
    xml_parser.setContentHandler(&handler);
    /// Keep the namespace prefix in the element name (the old DOM parser enabled this too). Without it a
    /// prefixed element like <x:contents> arrives as local name "contents" and would be accepted as an
    /// ordinary element; with it the handler sees "x:contents" and ignores it (writeBackupMetadata never
    /// emits namespaces, so this only rejects hand-crafted manifests).
    xml_parser.setFeature(Poco::XML::XMLReader::FEATURE_NAMESPACE_PREFIXES, true);
    /// The metadata is parsed while it is read, in chunks, instead of being read into one string first: it has
    /// a record per file and can take gigabytes for a backup of many files.
    ReadBuffer & metadata_in = *in;
    /// An exception thrown by the buffer passes through the parser, so a read error isn't reported as a malformed manifest.
    XMLInputFromReadBuffer metadata_input(metadata_in);
    XMLInputWithSHA256 hashed_metadata_input(metadata_input);
    Poco::XML::InputSource metadata_source(hashed_metadata_input);
    try
    {
        xml_parser.parse(&metadata_source);
    }
    catch (...)
    {
        /// A callback exception captured earlier is the root cause; prefer it over a secondary XML parse
        /// error that a callback failure may have led to.
        if (handler.saved_exception)
            std::rethrow_exception(handler.saved_exception);
        throw;
    }

    /// Callbacks do not throw through the parser; a captured exception is rethrown here.
    if (handler.saved_exception)
        std::rethrow_exception(handler.saved_exception);

    metadata_sha256 = hashed_metadata_input.finalize();

    /// A well-formed but incomplete manifest (no <contents>) leaves the header unapplied - version/uuid
    /// unset - and must be rejected instead of being treated as an empty backup.
    if (!contents_seen)
        throw Exception(ErrorCodes::BACKUP_DAMAGED, "Backup {}: Metadata has no <contents>", backup_name_for_logging);

    deduplicate_sizes_and_checksums();
    sizes_and_checksums.shrink_to_fit();
    std::ranges::sort(sizes_and_checksums_by_name_hash);
    sizes_and_checksums_by_name_hash.shrink_to_fit();

    if (reads_data)
    {
        const auto query_temporary_data = (params.download_packs && reader->isRemote()) ? params.context->getTempDataOnDisk() : nullptr;
        if (query_temporary_data)
        {
            /// The packs are stored as is, so one counter serves for both sizes.
            pack_downloads.temporary_data = query_temporary_data->childScope(
                {
                    .current_metric = CurrentMetrics::TemporaryFilesForBackupPacks,
                    .bytes_compressed = ProfileEvents::BackupPackDownloadBytes,
                });
            pack_downloads.slots = VectorWithMemoryTracking<PackDownload>(packs.count);
        }
        else if (packs.count && reader->isRemote())
            LOG_INFO(
                log,
                "Backup {}: {} packs are read with one request per packed file, not downloaded: {}",
                backup_name_for_logging,
                packs.count,
                params.download_packs ? "there is no temporary data" : "downloading is off for this reader");
        loadPackIndexes();
        checkPacksMatchManifest(declared_packed_files);

        /// Restore reads a file name at most once, and byte-identical files share one member, so a pack's expected reads
        /// are counted by file name, not by member. Names never read (files restore skips, like `metadata_version.txt`, or
        /// outside a partial restore) keep their pack until the backup is closed.
        if (!pack_downloads.slots.empty())
        {
            for (const auto & [_, size_and_checksum] : file_names)
            {
                auto info_it = file_infos.find(size_and_checksum);
                if (info_it == file_infos.end())
                    continue;
                auto member_it = packs.member_locations.find(info_it->second.data_file_name);
                if (member_it == packs.member_locations.end())
                    continue;
                auto & pack_download = pack_downloads.slots[member_it->second.pack_id];
                std::lock_guard pack_lock{pack_download.mutex};
                ++pack_download.reads_left;
            }
        }
    }

    uncompressed_size = size_of_entries + metadata_in.count();

#if CLICKHOUSE_CLOUD && USE_SSL
    /// A backup written with an encryption config file next to it carries the TDE key information of that
    /// file (a backup created from this one may carry it further, see `BACKUP FROM SNAPSHOT`), and counts
    /// the file in its sizes the same way as when it was written.
    if (open_mode == OpenMode::READ)
    {
        encryption_sidecar->read();
        uncompressed_size += encryption_sidecar->getFileSize();
    }
#endif
    compressed_size = uncompressed_size.load();
    if (!isArchive())
        setCompressedSize();

    LOG_TRACE(log, "Backup {}: Metadata was read", backup_name_for_logging);
}

void BackupImpl::checkBackupDoesntExist() const
{
    String file_name_to_check_existence;
    if (isArchive())
        file_name_to_check_existence = archive_params.archive_name;
    else
        file_name_to_check_existence = METADATA_FILE_NAME;

    if (writer->fileExists(file_name_to_check_existence))
        throw Exception(ErrorCodes::BACKUP_ALREADY_EXISTS, "Backup {} already exists", backup_name_for_logging);
#if CLICKHOUSE_CLOUD && USE_SSL
    if (encryption_sidecar->existsInDestination())
        throw Exception(ErrorCodes::BACKUP_ALREADY_EXISTS, "Backup {} already exists", backup_name_for_logging);
#endif

    /// Check that no other backup (excluding internal backups) is writing to the same destination.
    if (!params.is_internal_backup)
    {
        chassert(!lock_file_name.empty());
        if (writer->fileExists(lock_file_name))
            throw Exception(ErrorCodes::BACKUP_ALREADY_EXISTS, "Backup {} is being written already", backup_name_for_logging);
    }
}

void BackupImpl::createLockFile()
{
    /// Internal backup must not create the lock file (it should be created by the initiator).
    chassert(!params.is_internal_backup);

    chassert(uuid);
    if (lock_file_contents.empty())
        lock_file_contents = toString(*uuid);
    const String completed_file = isArchive() ? archive_params.archive_name : METADATA_FILE_NAME;
    FailPointInjection::pauseFailPoint(FailPoints::backup_pause_before_lock_file_creation);
    /// Set once the lock has been created exclusively by the open itself, before its contents are written.
    bool created_exclusively_on_open = false;
    try
    {
        auto out = writer->writeFileIfNotExists(lock_file_name);
        created_exclusively_on_open = writer->createsFileOnOpenIfNotExists();
        fiu_do_on(FailPoints::backup_fail_lock_file_write_after_open,
        {
            throw Exception(
                ErrorCodes::FAULT_INJECTED, "Failpoint backup_fail_lock_file_write_after_open is triggered");
        });
        *out << lock_file_contents;
        out->finalize();
        fiu_do_on(FailPoints::backup_fail_lock_file_write_after_commit,
        {
            throw Exception(
                ErrorCodes::FAULT_INJECTED, "Failpoint backup_fail_lock_file_write_after_commit is triggered");
        });
        created_own_lock_file = true;
        /// A backend with conditional-create semantics has just created the lock exclusively, so reading it
        /// back right away cannot tell anything new. Elsewhere the write ran in rewrite mode and could have
        /// raced with another backup, so the caller still checks the lock.
        lock_file_verified_on_create = writer->supportsAtomicCreateIfNotExists();
    }
    catch (...)
    {
        auto exception = std::current_exception();
        String actual_file_contents;
        bool lock_contents_match = false;
        /// The write may have committed the lock, and no check below is guaranteed to observe it: each
        /// issues its own request and can fail on its own. So the lock is this `open`'s to take back
        /// unless it continues an earlier attempt; `removeLockFile` re-reads it and has the final say,
        /// and removes the lock only while it still holds this attempt's contents.
        ///
        /// That holds on a backend without conditional-create semantics too, where the write ran in
        /// rewrite mode and may have replaced the lock of the backup that got to the destination first.
        /// Keeping the lock would not protect that backup: its own lock is gone the moment it was written
        /// over, so its next `checkLockFile` fails whether the lock still holds this attempt's contents or
        /// nothing at all. A lock left in place would then fence a destination nobody owns any more,
        /// against every later attempt, until somebody removes it by hand. So the failed attempt takes
        /// back the lock that carries its contents, and the destination is free again for the next one.
#if CLICKHOUSE_CLOUD
        if (!params.resume || !params.resume->continuing_existing_progress)
#endif
            created_own_lock_file = true;
        try
        {
            lock_contents_match = writer->fileContentsEqual(lock_file_name, lock_file_contents, actual_file_contents);
        }
        catch (...)
        {
            /// The lock can be removed while we read it, by the backup that created it. The existence
            /// checks below decide who owns the destination, and rethrow if they find nothing.
            tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("Could not read lock file {}", lock_file_name));
        }
        /// Matching contents identify this attempt's own write only when that write could not have replaced
        /// somebody else's lock. A writer without conditional-create semantics (`Disk`, `Memory`) writes the
        /// lock in rewrite mode, so a second backup can clobber the lock of the backup that got to the
        /// destination first and then read back its own contents here. Treating that as ownership would let
        /// the second attempt take a destination that is taken, and both would then write to it. On such
        /// backends the destination stays reported as taken, which is the safe answer; the lock itself goes
        /// back with the failed attempt (see `created_own_lock_file` above), so nothing stays fenced.
        const bool own_write_committed = lock_contents_match && writer->supportsAtomicCreateIfNotExists();

        /// The open created the lock exclusively, and writing its contents failed afterwards (`ENOSPC`, `EIO`,
        /// a failed `finalize`, ...). No other `O_EXCL` create can have replaced that file, but the same local
        /// directory is reachable through `Disk(...)` too, whose writer opens the lock in rewrite mode and can
        /// write over it. So the file is this attempt's own half-written lock only while it holds a prefix of
        /// this attempt's contents (nothing at all, or a short write). Anything else - foreign contents, or a
        /// lock that could not be read - stays on the fail-closed path below and is reported as taken.
        bool own_half_written_lock = false;
        if (created_exclusively_on_open && !lock_contents_match)
        {
            try
            {
                const UInt64 lock_file_size = writer->getFileSize(lock_file_name);
                String unused_contents;
                own_half_written_lock = lock_file_size <= lock_file_contents.size()
                    && writer->fileContentsEqual(lock_file_name, lock_file_contents.substr(0, lock_file_size), unused_contents);
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("Could not read lock file {}", lock_file_name));
            }
        }

        if (own_half_written_lock)
        {
            /// This is not a concurrent backup's lock: reporting the destination as taken would misreport a
            /// local I/O error. `removeLockFile` cannot take it back either, because it needs the lock to hold
            /// this attempt's whole contents, so remove it here and rethrow the original error.
            try
            {
                writer->removeFile(lock_file_name);
                own_lock_cleanup_result = true;
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("Could not remove lock file {}", lock_file_name));
                own_lock_cleanup_result = false;
            }
            std::rethrow_exception(exception);
        }
#if CLICKHOUSE_CLOUD
        /// A resumable attempt whose own contents are already there falls through, so a later failure lands
        /// inside `BackupResumer`'s inner try, which reports the lock and keeps its progress. Its contents
        /// come from the progress record of the very attempt that wrote them, so this does not depend on how
        /// the lock was written.
        const bool continues_own_attempt = lock_contents_match && params.resume;
#else
        const bool continues_own_attempt = false;
#endif
        if (lock_contents_match && !own_write_committed && !continues_own_attempt)
            throw Exception(
                ErrorCodes::BACKUP_ALREADY_EXISTS,
                "A concurrent backup writing to the same destination {} detected",
                backup_name_for_logging);

        if (own_write_committed)
        {
            /// The write reported a failure after it had committed: a conditional `PutObject` that times
            /// out on the client can still have been applied, and its retry then fails `If-None-Match`
            /// against the object the first attempt wrote. `lock_file_contents` belongs to this attempt
            /// alone -- `open` picks a fresh backup UUID for every retry, and a resumed attempt continues
            /// the very attempt that wrote them -- so finding them in the destination means the lock is
            /// this backup's own. Reporting a concurrent backup here fails an uncontended destination.
            LOG_INFO(
                log,
                "Lock file {} of backup {} already holds the contents of this attempt: the write that "
                "reported a failure had committed",
                lock_file_name,
                backup_name_for_logging);
            /// The lock has just been read back and it is ours: the caller does not have to check it again.
            lock_file_verified_on_create = true;
        }
        else if (!lock_contents_match)
        {
            if (writer->fileExists(lock_file_name))
                throw Exception(
                    ErrorCodes::BACKUP_ALREADY_EXISTS,
                    "A concurrent backup writing to the same destination {} detected",
                    backup_name_for_logging);
            if (writer->fileExists(completed_file))
                throw Exception(ErrorCodes::BACKUP_ALREADY_EXISTS, "Backup {} already exists", backup_name_for_logging);
            std::rethrow_exception(exception);
        }
    }

    if (writer->fileExists(completed_file))
    {
        tryRemoveOwnLockFile();
        throw Exception(ErrorCodes::BACKUP_ALREADY_EXISTS, "Backup {} already exists", backup_name_for_logging);
    }
}

bool BackupImpl::checkLockFile(bool throw_if_failed) const
{
    try
    {
        if (!lock_file_name.empty() && uuid)
        {
            LOG_TRACE(log, "Checking lock file {}", lock_file_name);
            ProfileEvents::increment(ProfileEvents::BackupLockFileReads);
            String actual_file_contents;
            const String expected_file_contents = lock_file_contents.empty() ? toString(*uuid) : lock_file_contents;
            if (writer->fileContentsEqual(lock_file_name, expected_file_contents, actual_file_contents))
                return true;
            LOG_TRACE(log, "Lock file {} contents do not match, expected: {}, actual: {}", lock_file_name, expected_file_contents, actual_file_contents);
        }
    }
    catch (...)
    {
        if (throw_if_failed)
        {
            throw;
        }

        tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("Could not verify lock file {} for backup {}",
            lock_file_name, backup_name_for_logging));
        return false;
    }

    if (throw_if_failed)
    {
        if (!writer->fileExists(lock_file_name))
        {
            throw Exception(
                ErrorCodes::FAILED_TO_SYNC_BACKUP_OR_RESTORE,
                "Lock file {} suddenly disappeared while writing backup {}",
                lock_file_name,
                backup_name_for_logging);
        }

        throw Exception(
            ErrorCodes::BACKUP_ALREADY_EXISTS, "A concurrent backup writing to the same destination {} detected", backup_name_for_logging);
    }
    return false;
}

bool BackupImpl::removeLockFile()
{
    /// `checkLockFile(false)` returns false both for a foreign lock and for one it could not read, so a
    /// caller cannot tell "the lock is not ours" from "we do not know" -- and in the second case the lock
    /// is still there. Report that as a failure to remove: everything upstream that decides whether the
    /// destination is clean has to treat an unverifiable lock as one that survived.
    fiu_do_on(FailPoints::backup_fail_lock_file_removal, { return false; });
    if (!checkLockFile(false))
        return false;
    writer->removeFile(lock_file_name);
    return true;
}

bool BackupImpl::tryRemoveOwnLockFile() noexcept
{
    /// A failed `open` must leave the destination as it found it. Otherwise the lock it just created
    /// outlives it and fences the destination against every later attempt, which cannot match it either:
    /// a retry that finds no progress picks a fresh backup UUID, so the orphaned lock's UUID belongs to
    /// nobody. `removeLockFile` only removes a lock this backup still owns, so a foreign lock -- which may
    /// belong to a concurrent attempt that won the race -- is deliberately left alone. Never throws: it
    /// runs from an exception handler, where throwing would hide the original error.
    ///
    /// At most one attempt per `open`, and a repeat call answers with what that attempt found. A second
    /// removal could delete a lock the first attempt reported as left behind, leaving the record of that
    /// report describing a destination it no longer matches.
    if (own_lock_cleanup_result.has_value())
        return *own_lock_cleanup_result;
    /// Only a lock this `open` wrote is ours to take back: a continued attempt holds the contents of the
    /// lock the attempt it continues wrote, which `removeLockFile` cannot tell from its own, so removing it
    /// would leave the progress naming a lock that is gone and fail every later attempt.
    if (!created_own_lock_file)
        return false;
    try
    {
        own_lock_cleanup_result = removeLockFile();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        own_lock_cleanup_result = false;
    }
    return *own_lock_cleanup_result;
}

bool BackupImpl::directoryExists(const String & directory) const
{
    return !listFiles(directory, true /*recursive*/).empty();
}

Strings BackupImpl::listFiles(const String & directory, bool recursive) const
{
    if (open_mode == OpenMode::WRITE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for writing. Something is wrong internally");

    if (params.for_file_lookups_only)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup {}: Opened only to look up its files, it can't list them", backup_name_for_logging);

    String prefix = removeLeadingSlash(directory);
    if (!prefix.empty() && !prefix.ends_with('/'))
        prefix += '/';
    String terminator = recursive ? "" : "/";
    Strings elements;

    SharedLockGuard lock{mutex};
    for (auto it = file_names.lower_bound(prefix); it != file_names.end(); ++it)
    {
        const String & name = it->first;
        if (!name.starts_with(prefix))
            break;
        size_t start_pos = prefix.length();
        size_t end_pos = String::npos;
        if (!terminator.empty())
            end_pos = name.find(terminator, start_pos);
        std::string_view new_element = std::string_view{name}.substr(start_pos, end_pos - start_pos);
        if (!elements.empty() && (elements.back() == new_element))
            continue;
        elements.push_back(String{new_element});
    }

    return elements;
}

bool BackupImpl::hasFiles(const String & directory) const
{
    if (open_mode == OpenMode::WRITE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for writing. Something is wrong internally");

    if (params.for_file_lookups_only)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup {}: Opened only to look up its files, it can't list them", backup_name_for_logging);

    String prefix = removeLeadingSlash(directory);
    if (!prefix.empty() && !prefix.ends_with('/'))
        prefix += '/';

    SharedLockGuard lock{mutex};
    auto it = file_names.lower_bound(prefix);
    if (it == file_names.end())
        return false;

    const String & name = it->first;
    return name.starts_with(prefix);
}

bool BackupImpl::fileExists(const String & file_name) const
{
    if (open_mode == OpenMode::WRITE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for writing. Something is wrong internally");

    auto adjusted_path = removeLeadingSlash(file_name);
    SharedLockGuard lock{mutex};
    return findFileUnlocked(adjusted_path) != nullptr;
}

bool BackupImpl::fileExists(const SizeAndChecksum & size_and_checksum) const
{
    if (open_mode == OpenMode::WRITE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for writing. Something is wrong internally");

    SharedLockGuard lock{mutex};
    if (params.for_file_lookups_only)
        return std::ranges::binary_search(sizes_and_checksums, size_and_checksum);
    return file_infos.contains(size_and_checksum);
}

UInt64 BackupImpl::getFileSize(const String & file_name) const
{
    return getFileSizeAndChecksum(file_name).first;
}

UInt128 BackupImpl::getFileChecksum(const String & file_name) const
{
    return getFileSizeAndChecksum(file_name).second;
}

SizeAndChecksum BackupImpl::getFileSizeAndChecksum(const String & file_name) const
{
    if (open_mode == OpenMode::WRITE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for writing. Something is wrong internally");

    auto adjusted_path = removeLeadingSlash(file_name);

    SharedLockGuard lock{mutex};
    const auto * size_and_checksum = findFileUnlocked(adjusted_path);
    if (!size_and_checksum)
    {
        throw Exception(
            ErrorCodes::BACKUP_ENTRY_NOT_FOUND,
            "Backup {}: Entry {} not found in the backup",
            backup_name_for_logging,
            quoteString(file_name));
    }

    return *size_and_checksum;
}

const SizeAndChecksum * BackupImpl::findFileUnlocked(const String & file_name) const
{
    if (params.for_file_lookups_only)
    {
        const UInt128 name_hash = hashFileName(file_name);
        auto it = std::ranges::lower_bound(sizes_and_checksums_by_name_hash, name_hash, {}, &std::pair<UInt128, SizeAndChecksum>::first);
        if (it == sizes_and_checksums_by_name_hash.end() || it->first != name_hash)
            return nullptr;
        return &it->second;
    }

    auto it = file_names.find(file_name);
    if (it == file_names.end())
        return nullptr;
    return &it->second;
}

std::unique_ptr<ReadBufferFromFileBase> BackupImpl::readFile(const String & file_name) const
{
    return readFile(file_name, getFileSizeAndChecksum(file_name));
}

std::unique_ptr<ReadBufferFromFileBase> BackupImpl::readFile(const String & file_name, const SizeAndChecksum & size_and_checksum) const
{
    return readFileImpl(file_name, size_and_checksum, /* read_encrypted= */ false);
}

std::unique_ptr<ReadBufferFromFileBase> BackupImpl::readFileByObjectKey(const BackupFileInfo & info) const
{
    if (open_mode == OpenMode::WRITE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for writing. Something is wrong internally");

    if (!info.hasObjectKey())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Object key of {} is empty string", info.data_file_name);

    return lightweight_snapshot_reader->readFile(info.objectKey());
}

void BackupImpl::loadPackIndexes()
{
    for (size_t pack_id = 0; pack_id < packs.count; ++pack_id)
    {
        const String pack_object = getBackupPackObjectName(pack_id);

        const UInt64 pack_object_size = reader->getFileSize(pack_object);
        if (!pack_downloads.slots.empty())
            pack_downloads.slots[pack_id].size = pack_object_size;
        /// One entry per pack, sized as the whole object.
        ++num_entries;
        size_of_entries += pack_object_size;

        /// No catch-all below: transport and auth errors must keep their type so a retry can succeed, not become BACKUP_DAMAGED.
        auto in = reader->readFile(pack_object);
        const auto index = PackedFilesReader::readIndex(*in);

        for (const auto & [member_name, file_offset] : index)
        {
            if ((file_offset.offset > pack_object_size) || (file_offset.size > pack_object_size - file_offset.offset))
                throw Exception(
                    ErrorCodes::BACKUP_DAMAGED,
                    "Backup {}: Pack member {} at offset {} with size {} does not fit in its pack object {} of {} bytes",
                    backup_name_for_logging,
                    quoteString(member_name),
                    file_offset.offset,
                    file_offset.size,
                    quoteString(pack_object),
                    pack_object_size);

            if (!packs.member_locations.emplace(member_name, MemberLocation{pack_id, file_offset.offset, file_offset.size}).second)
                throw Exception(
                    ErrorCodes::BACKUP_DAMAGED,
                    "Backup {}: Member {} appears in more than one pack",
                    backup_name_for_logging,
                    quoteString(member_name));
        }
    }
}

void BackupImpl::checkPacksMatchManifest(const UnorderedSetWithMemoryTracking<String> & declared_packed_files) const
{
    for (const auto & data_file_name : declared_packed_files)
    {
        if (!packs.member_locations.contains(data_file_name))
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED,
                "Backup {}: Data file {} is marked as packed in the metadata but no pack contains it",
                backup_name_for_logging,
                quoteString(data_file_name));
    }

    for (const auto & [member_name, _] : packs.member_locations)
    {
        if (!declared_packed_files.contains(member_name))
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED,
                "Backup {}: Pack member {} is not marked as packed in the metadata",
                backup_name_for_logging,
                quoteString(member_name));
    }

    if (packs.member_locations.empty())
        return; /// Nothing packed: skip the walk over file_infos, which can hold millions of entries.

    /// Restore reads the index's byte range verbatim (see readPackedMember), so an index that
    /// understates a member's length would hand out a short file. `file_infos` is keyed by
    /// (size, checksum), so a deduplicated data file is checked once, against the entry restore resolves.
    for (const auto & [size_and_checksum, info] : file_infos)
    {
        auto it = packs.member_locations.find(info.data_file_name);
        if (it == packs.member_locations.end())
            continue;

        const auto & member = it->second;
        if (member.size + info.base_size != info.size)
            throw Exception(
                ErrorCodes::BACKUP_DAMAGED,
                "Backup {}: Pack member {} holds {} bytes in the pack index but the metadata declares {} bytes "
                "for it (entry size {}, base size {})",
                backup_name_for_logging,
                quoteString(info.data_file_name),
                member.size,
                info.size - info.base_size,
                info.size,
                info.base_size);
    }
}

std::unique_ptr<ReadBufferFromFileBase> BackupImpl::readPackedMember(const MemberLocation & member, PackDownload * pack_download) const
{
    const String pack_object = getBackupPackObjectName(member.pack_id);

    /// On object storage a request costs more than its bytes: the first reader downloads the whole pack under its mutex
    /// (concurrent readers wait), and every member is read from the temporary file. The file is released after the
    /// pack's last expected read; a pack that doesn't fit is not tried again, and a read after the release is not downloaded again.
    std::shared_ptr<const TemporaryDataRawFile> file;
    if (pack_download)
    {
        std::lock_guard pack_lock{pack_download->mutex};
        if (!pack_download->file && !pack_download->failed && !pack_download->released)
        {
            pack_download->file = downloadPack(pack_object, *pack_download);
            pack_download->failed = !pack_download->file;
        }
        file = pack_download->file;
        if (pack_download->reads_left > 0)
        {
            --pack_download->reads_left;
            if (pack_download->reads_left == 0)
            {
                pack_download->file.reset();
                pack_download->released = true;
            }
        }
    }

    if (!file)
        return PackedFilesReader::viewMember(reader->readFileForPackedMember(pack_object), pack_object, member.offset, member.size);

    /// The decorator does not forward `viewMember`'s bound; without it a remote temporary file gets an open-ended read.
    /// The buffer is allocated whole, so it is bounded by the query's read buffer size, not only by the member.
    auto raw = file->read(std::min<size_t>(member.size, params.read_settings.local_fs_settings.buffer_size));
    raw->setReadUntilPosition(member.offset + member.size);
    auto in = std::make_unique<ReadBufferFromPackDownload>(std::move(file), std::move(raw), pack_object);
    return PackedFilesReader::viewMember(std::move(in), pack_object, member.offset, member.size);
}

std::unique_ptr<TemporaryDataRawFile> BackupImpl::downloadPack(const String & pack_object, PackDownload & pack_download) const
{
    /// A raw file, not a `TemporaryDataBuffer`: that one stores compressed blocks, so `viewMember` can't read a member
    /// at its offset in the pack.
    try
    {
        const size_t min_free_disk_space = params.context->getSettingsRef()[Setting::min_free_disk_space_for_temporary_data];
        auto file = std::make_unique<TemporaryDataRawFile>(pack_downloads.temporary_data, pack_download.size, min_free_disk_space);
        file->writeFrom(*reader->readFile(pack_object));
        ProfileEvents::increment(ProfileEvents::BackupPackDownloads);
        return file;
    }
    catch (const Exception & e)
    {
        /// The download is an optimization: a pack that doesn't fit the temporary data limit or the free space is read
        /// from the backup instead. A filesystem cache finds out only while writing; unwinding releases the partial file.
        if (e.code() != ErrorCodes::TOO_MANY_ROWS_OR_BYTES && e.code() != ErrorCodes::NOT_ENOUGH_SPACE)
            throw;
        LOG_WARNING(log, "Backup {}: Pack {} is read with one request per packed file, not downloaded: {}",
            backup_name_for_logging, quoteString(pack_object), e.message());
        return nullptr;
    }
}

std::unique_ptr<ReadBufferFromFileBase>
BackupImpl::readFileImpl(const String & file_name, const SizeAndChecksum & size_and_checksum, bool read_encrypted) const

{
    if (open_mode == OpenMode::WRITE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for writing. Something is wrong internally");

    if (params.for_file_lookups_only)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup {}: Opened only to look up its files, it can't be read from", backup_name_for_logging);

    // Zero-sized files are not inserted into `file_infos` during metadata load,
    // but they are present in `file_names`. Short-circuit them here and return
    // an empty buffer without consulting `file_infos`.
    if (size_and_checksum.first == 0)
    {
        num_read_files.fetch_add(1, std::memory_order_relaxed);
        return std::make_unique<ReadBufferFromOutsideMemoryFile>(file_name, std::string_view{});
    }

    BackupFileInfo info;
    std::optional<MemberLocation> packed_location;
    PackDownload * pack_download = nullptr;
    {
        SharedLockGuard lock{mutex};
        auto it = file_infos.find(size_and_checksum);
        if (it == file_infos.end())
        {
            throw Exception(
                ErrorCodes::BACKUP_ENTRY_NOT_FOUND,
                "Backup {}: Entry {} for file '{}' not found in the backup",
                backup_name_for_logging,
                formatSizeAndChecksum(size_and_checksum),
                file_name);
        }
        info = it->second;
        if (auto pit = packs.member_locations.find(info.data_file_name); pit != packs.member_locations.end())
        {
            packed_location = pit->second;
            if (!pack_downloads.slots.empty())
                pack_download = &pack_downloads.slots[pit->second.pack_id];
        }
    }

    if (info.encrypted_by_disk != read_encrypted)
    {
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TO_NONENCRYPTED_DISK,
            "File {} is encrypted in the backup, it can be restored only to an encrypted disk",
            info.data_file_name);
    }

    std::unique_ptr<ReadBufferFromFileBase> read_buffer;
    std::unique_ptr<ReadBufferFromFileBase> base_read_buffer;

    if (info.size > info.base_size)
    {
        /// Make `read_buffer` if there is data for this backup entry in this backup.
        if (isArchive())
            read_buffer = archive_reader->readFile(info.data_file_name, /*throw_on_not_found=*/true);
        else if (packed_location)
            read_buffer = readPackedMember(*packed_location, pack_download);
        else
            read_buffer = reader->readFile(info.data_file_name);
    }

    if (info.base_size)
    {
        /// Make `base_read_buffer` if there is data for this backup entry in the base backup.
        auto base = getBaseBackup();
        if (!base)
        {
            throw Exception(
                ErrorCodes::NO_BASE_BACKUP,
                "Backup {}: Entry {} is marked to be read from a base backup, but there is no base backup specified",
                backup_name_for_logging, formatSizeAndChecksum(size_and_checksum));
        }

        if (!base->fileExists(std::pair(info.base_size, info.base_checksum)))
        {
            throw Exception(
                ErrorCodes::WRONG_BASE_BACKUP,
                "Backup {}: Entry {} is marked to be read from a base backup, but doesn't exist there",
                backup_name_for_logging, formatSizeAndChecksum(size_and_checksum));
        }

        base_read_buffer = base->readFile(info.file_name, std::pair{info.base_size, info.base_checksum});
    }

    /// Update number of read files.
    num_read_files.fetch_add(1, std::memory_order_relaxed);
    num_read_bytes.fetch_add(info.size, std::memory_order_relaxed);

    if (!info.base_size)
    {
        /// Data comes completely from this backup, the base backup isn't used.
        return read_buffer;
    }
    if (info.size == info.base_size)
    {
        /// Data comes completely from the base backup (nothing comes from this backup).
        return base_read_buffer;
    }

    /// The beginning of the data comes from the base backup,
    /// and the ending comes from this backup.
    return std::make_unique<ConcatReadBufferFromFile>(
        info.data_file_name, std::move(base_read_buffer), info.base_size, std::move(read_buffer), info.size - info.base_size);
}

String BackupImpl::getObjectKey(const String & file_name) const
{
    if (open_mode == OpenMode::WRITE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for writing. Something is wrong internally");

    auto adjusted_path = removeLeadingSlash(file_name);

    SharedLockGuard lock{mutex};
    auto it = file_object_keys.find(adjusted_path);
    if (it != file_object_keys.end())
        return it->second;
    return "";
}

size_t BackupImpl::copyFileToDisk(const String & file_name,
                                  DiskPtr destination_disk, const String & destination_path, WriteMode write_mode, bool sync,
                                  const CopyFileToDiskWrapper & wrapper) const
{
    String object_key = getObjectKey(file_name);
    if (!object_key.empty())
    {
        /// The optimized object-key copy exposes no buffer to fsync, so the sync case needs a buffered path.
        if (sync)
            return copyObjectKeyEntryToDiskSynced(object_key, destination_disk, destination_path, write_mode, wrapper);
#if CLICKHOUSE_CLOUD
        return copyFileToDiskByObjectKey(object_key, destination_disk, destination_path, write_mode);
#endif
    }
    return copyFileToDisk(getFileSizeAndChecksum(file_name), destination_disk, destination_path, write_mode, sync, wrapper);
}

size_t BackupImpl::copyObjectKeyEntryToDiskSynced(
    const String & object_key, DiskPtr destination_disk, const String & destination_path, WriteMode write_mode,
    const CopyFileToDiskWrapper & wrapper) const
{
    if (open_mode == OpenMode::WRITE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for writing. Something is wrong internally");

    BackupFileInfo info;
    {
        SharedLockGuard lock{mutex};
        auto it = lightweight_snapshot_file_infos.find(object_key);
        if (it == lightweight_snapshot_file_infos.end())
            throw Exception(
                ErrorCodes::BACKUP_ENTRY_NOT_FOUND,
                "Backup {}: Entry with object key {} not found in the backup",
                backup_name_for_logging, object_key);
        info = it->second;
    }

    if (info.encrypted_by_disk && !destination_disk->getDataSourceDescription().is_encrypted)
    {
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TO_NONENCRYPTED_DISK,
            "File {} is encrypted in the backup, it can be restored only to an encrypted disk",
            info.data_file_name);
    }

    auto read_buffer = readFileByObjectKey(info);
    size_t buf_size = std::min<size_t>(info.size ? info.size : DBMS_DEFAULT_BUFFER_SIZE, reader->getWriteBufferSize());
    std::unique_ptr<WriteBufferFromFileBase> write_buffer;
    /// readFileByObjectKey returns the bytes as stored (still encrypted for encrypted-by-disk entries),
    /// so write them through writeEncryptedFile to avoid re-encrypting, mirroring the generic copy path.
    if (info.encrypted_by_disk)
        write_buffer = destination_disk->writeEncryptedFile(destination_path, buf_size, write_mode, reader->getWriteSettings());
    else
        write_buffer = destination_disk->writeFile(destination_path, buf_size, write_mode, reader->getWriteSettings());
    WriteBuffer & out = (wrapper && !info.encrypted_by_disk) ? wrapper(*write_buffer) : *write_buffer;
    copyData(*read_buffer, out, info.size);
    if (&out != write_buffer.get())
        out.finalize();
    write_buffer->finalize();
    /// fdatasync the contents so a restored part survives power loss (see copyFileToDisk above).
    write_buffer->sync();

    num_read_files.fetch_add(1, std::memory_order_relaxed);
    num_read_bytes.fetch_add(info.size, std::memory_order_relaxed);
    return info.size;
}

size_t BackupImpl::copyFileToDisk(const SizeAndChecksum & size_and_checksum,
                                  DiskPtr destination_disk, const String & destination_path, WriteMode write_mode, bool sync,
                                  const CopyFileToDiskWrapper & wrapper) const
{
    if (open_mode == OpenMode::WRITE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for writing. Something is wrong internally");

    if (params.for_file_lookups_only)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup {}: Opened only to look up its files, it can't be read from", backup_name_for_logging);

    if (size_and_checksum.first == 0)
    {
        /// Entry's data is empty.
        /// The destination must exist afterwards either way: the non-empty path below writes through
        /// writeFile(), which creates a missing file, while createFile() throws on an existing one.
        const bool create_destination
            = (write_mode == WriteMode::Rewrite) || !destination_disk->existsFile(destination_path);
        if (create_destination)
        {
            if (sync || wrapper)
            {
                /// createFile() leaves the empty contents unsynced and gives `wrapper` no buffer; a live buffer covers both.
                auto write_buffer = destination_disk->writeFile(destination_path, DBMS_DEFAULT_BUFFER_SIZE, write_mode, reader->getWriteSettings());
                if (wrapper)
                {
                    WriteBuffer & out = wrapper(*write_buffer);
                    if (&out != write_buffer.get())
                        out.finalize();
                }
                write_buffer->finalize();
                if (sync)
                    write_buffer->sync();
            }
            else
            {
                /// Just create an empty file.
                destination_disk->createFile(destination_path);
            }
        }
        num_read_files.fetch_add(1, std::memory_order_relaxed);
        return 0;
    }

    BackupFileInfo info;
    bool is_packed = false;
    {
        SharedLockGuard lock{mutex};
        auto it = file_infos.find(size_and_checksum);
        if (it == file_infos.end())
        {
            throw Exception(
                ErrorCodes::BACKUP_ENTRY_NOT_FOUND,
                "Backup {}: Entry {} not found in the backup",
                backup_name_for_logging,
                formatSizeAndChecksum(size_and_checksum));
        }
        info = it->second;
        is_packed = packs.member_locations.contains(info.data_file_name);
    }

    if (info.encrypted_by_disk && !destination_disk->getDataSourceDescription().is_encrypted)
    {
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TO_NONENCRYPTED_DISK,
            "File {} is encrypted in the backup, it can be restored only to an encrypted disk",
            info.data_file_name);
    }

    bool file_copied = false;

    /// When `sync` is requested we must copy through a live destination buffer so we can fsync its
    /// contents below. The optimized delegate paths (reader->copyFileToDisk / base backup) may use
    /// fs::copy or an object-storage copy and expose no buffer, so skip them and take the buffered
    /// branch, which is already correct for every source (this backup, base backup, archive).
    if (!sync && info.size && !info.base_size && !isArchive() && !is_packed)
    {
        /// Data comes completely from this backup. The reader copies without exposing a write
        /// buffer we could fsync, so this fast path is used only when `sync` isn't requested.
        reader->copyFileToDisk(info.data_file_name, info.size, info.encrypted_by_disk, destination_disk, destination_path, write_mode, wrapper);
        file_copied = true;
    }
    else if (info.size && (info.size == info.base_size))
    {
        /// Data comes completely from the base backup (nothing comes from this backup). The base
        /// backup is itself a BackupImpl that honours `sync` and can read its own encrypted-by-disk
        /// entries, so forward the copy (and the `sync` request) there. Going through the generic
        /// branch below instead would read the base via the public readFile(), which always requests
        /// unencrypted data and would fail on an encrypted entry (CANNOT_RESTORE_TO_NONENCRYPTED_DISK).
        auto base = getBaseBackup();
        if (!base)
        {
            throw Exception(
                ErrorCodes::NO_BASE_BACKUP,
                "Backup {}: Entry {} is marked to be read from a base backup, but there is no base backup specified",
                backup_name_for_logging, formatSizeAndChecksum(size_and_checksum));
        }

        base->copyFileToDisk(std::pair{info.base_size, info.base_checksum}, destination_disk, destination_path, write_mode, sync, wrapper);
        file_copied = true;
    }

    if (file_copied)
    {
        /// The file is already copied, but `num_read_files` is not updated yet.
        num_read_files.fetch_add(1, std::memory_order_relaxed);
        num_read_bytes.fetch_add(info.size, std::memory_order_relaxed);
    }
    else
    {
        /// Use the generic way to copy data. `readFile()` will update `num_read_files`.
        auto read_buffer = readFileImpl(info.file_name, size_and_checksum, /* read_encrypted= */ info.encrypted_by_disk);
        std::unique_ptr<WriteBufferFromFileBase> write_buffer;
        size_t buf_size = std::min<size_t>(info.size, reader->getWriteBufferSize());
        if (info.encrypted_by_disk)
            write_buffer = destination_disk->writeEncryptedFile(destination_path, buf_size, write_mode, reader->getWriteSettings());
        else
            write_buffer = destination_disk->writeFile(destination_path, buf_size, write_mode, reader->getWriteSettings());
        WriteBuffer & out = (wrapper && !info.encrypted_by_disk) ? wrapper(*write_buffer) : *write_buffer;
        copyData(*read_buffer, out, info.size);
        if (&out != write_buffer.get())
            out.finalize();
        write_buffer->finalize();
        /// fdatasync the contents so a restored part survives power loss, matching the durability
        /// an inserted part gets from fsync_after_insert (the caller passes `sync` accordingly).
        if (sync)
            write_buffer->sync();
    }

    return info.size;
}


void BackupImpl::checkDataFileNamesDoNotCollideIgnoringCase()
{
    /// The checksum generator names data files in lowercase hex.
    if (params.deduplicate_files && (params.data_file_name_generator == BackupDataFileNameGeneratorType::Checksum))
        return;

    if (!writer->isCaseInsensitive())
        return;

    std::vector<std::string_view> names;
    coordination->forEachFileInfoForAllHosts([&](const BackupFileInfo & info)
    {
        /// Files with an object key are not written to the destination.
        if (info.hasObjectKey())
            return;
        if (!info.data_file_name.empty())
            names.emplace_back(info.data_file_name);
        for (const auto & data_file_copy : info.dataFileCopies())
            names.emplace_back(data_file_copy);
    });

    auto less_ignoring_case = [](std::string_view lhs, std::string_view rhs)
    {
        return std::lexicographical_compare(
            lhs.begin(), lhs.end(), rhs.begin(), rhs.end(), [](char x, char y) { return toLowerASCII(x) < toLowerASCII(y); });
    };
    std::sort(names.begin(), names.end(), less_ignoring_case);

    /// Equal names belong to deduplicated files, which share one data file.
    auto it = std::adjacent_find(
        names.begin(), names.end(), [](std::string_view lhs, std::string_view rhs) { return (lhs != rhs) && equalsCaseInsensitive(lhs, rhs); });
    if (it == names.end())
        return;

    throw Exception(
        ErrorCodes::BACKUP_ENTRY_ALREADY_EXISTS,
        "Cannot write backup {} to a case-insensitive destination: its files {} and {} differ only in case, so one would overwrite "
        "the other. Use {}",
        backup_name_for_logging,
        quoteString(*it),
        quoteString(*std::next(it)),
        params.deduplicate_files ? "the setting data_file_name_generator = 'checksum', an archive, or a case-sensitive destination"
                                 : "an archive or a case-sensitive destination");
}


void BackupImpl::writeFile(const BackupFileInfo & info, BackupEntryPtr entry)
{
    /// we don't write anything for reference files
    if (entry->isReference())
        return;

    if (open_mode == OpenMode::READ)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for reading. Something is wrong internally");

    if (writing_finalized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup is already finalized");

#if CLICKHOUSE_CLOUD
    /// Only a continued attempt can find the manifest already published.
    if (params.resume && params.resume->metadata_published())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup metadata is already published");
#endif

    ++num_files;
    total_size += info.size;

    auto src_disk = entry->getDisk();
    auto src_file_path = entry->getFilePath();
    bool from_immutable_file = entry->isFromImmutableFile();
    String src_file_desc = src_file_path.empty() ? "memory buffer" : ("file " + src_file_path);

    if (!info.hasDataToWrite())
    {
        LOG_TRACE(log, "Writing backup for file {} from {}: skipped, {}", info.data_file_name, src_file_desc, !info.size ? "empty" : "base backup has it");
        return;
    }

    if (!isArchive())
        callOnce(data_file_names_check_once, [this] { checkDataFileNamesDoNotCollideIgnoringCase(); });

    if (!coordination->startWritingFile(info.data_file_index))
    {
        LOG_TRACE(log, "Writing backup for file {} from {}: skipped, data file #{} is already being written", info.data_file_name, src_file_desc, info.data_file_index);
        return;
    }

    if (!lock_file_before_first_file_checked.exchange(true))
        checkLockFile(true);

    /// NOTE: `mutex` must be unlocked during copying otherwise writing will be in one thread maximum and hence slow.

    if (isArchive())
    {
        LOG_TRACE(log, "Writing backup for file {} from {}: data file #{}, adding to archive", info.data_file_name, src_file_desc, info.data_file_index);
        writeDataFileAndCopiesToArchive(*archive_writer, *writer, info, entry);
    }
    else
    {
        if (src_disk && from_immutable_file)
        {
            LOG_TRACE(log, "Writing backup for file {} from {} (disk {}): data file #{}", info.data_file_name, src_file_desc, src_disk->getName(), info.data_file_index);
            if (!writer->copyFileFromDiskNatively(
                    info.data_file_name, src_disk, src_file_path, info.encrypted_by_disk, info.base_size, info.size - info.base_size))
            {
                writer->copyFileFromDiskWithFallback(
                    info.data_file_name, src_disk, src_file_path, info.encrypted_by_disk, info.base_size, info.size - info.base_size);
            }
        }
        else
        {
            LOG_TRACE(log, "Writing backup for file {} from {}: data file #{}", info.data_file_name, src_file_desc, info.data_file_index);
            auto create_read_buffer = [entry, read_settings = writer->getReadSettings()] { return entry->getReadBuffer(read_settings); };
            writer->copyDataToFile(info.data_file_name, create_read_buffer, info.base_size, info.size - info.base_size);
        }

        for (const auto & data_file_copy : info.dataFileCopies())
            writer->copyFile(data_file_copy, info.data_file_name, info.size - info.base_size);
    }

    /// Make the just-written data file and its copies durable. Archives are synced as a single
    /// file in finalizeWriting instead. Concurrency-safe: each call fsyncs its own file.
    if (params.fsync_backup_files && !isArchive())
    {
        writer->syncFileToDisk(info.data_file_name);
        for (const auto & data_file_copy : info.dataFileCopies())
            writer->syncFileToDisk(data_file_copy);
    }

    ++num_entries;
    size_of_entries += info.size - info.base_size;
    uncompressed_size += info.size - info.base_size;
}


void BackupImpl::writeFilePack(size_t pack_id, const PackMembers & members)
{
    chassert(!isArchive());

    if (open_mode == OpenMode::READ)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for reading. Something is wrong internally");

    if (writing_finalized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup is already finalized");

    if (members.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup pack {} has no members", getBackupPackObjectName(pack_id));

    if (!lock_file_before_first_file_checked.exchange(true))
        checkLockFile(true);

    /// Each member streams its physical suffix [base_size, size), like own-object writes. Every entry of a data file
    /// has the same base_size after `prepare`, so whichever one selectPackMembers chose writes the same bytes.
    VectorWithMemoryTracking<PackedArchiveWriter::Member> member_sizes;
    member_sizes.reserve(members.size());
    UInt64 total_logical_size = 0;
    for (const auto & [info, backup_entry] : members)
    {
        total_logical_size += info->size;
        member_sizes.push_back({info->data_file_name, info->size - info->base_size});
    }

    const String pack_object = getBackupPackObjectName(pack_id);
    LOG_TRACE(log, "Writing backup pack {} with {} members", pack_object, members.size());
    auto out = writer->writeFile(pack_object);
    PackedArchiveWriter pack_writer(std::move(out), std::move(member_sizes), PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE);
    const auto read_settings = writer->getReadSettings();
    for (const auto & [info, backup_entry] : members)
    {
        /// Opened one at a time: a pack can hold thousands of small members.
        auto read_buffer = backup_entry->getReadBuffer(read_settings);
        if (info->base_size != 0)
            read_buffer->seek(info->base_size, SEEK_SET);
        pack_writer.writeMember(info->data_file_name, *read_buffer);
    }
    const UInt64 pack_object_size = pack_writer.finalize();

    if (params.fsync_backup_files)
        writer->syncFileToDisk(pack_object);

    /// A pack is one entry sized as the whole object, front index included; num_files/total_size still track
    /// logical files. writeBackupMetadata replaces these counters with the ones `assignPacks` computed;
    /// readBackupMetadata counts the packs in loadPackIndexes.
    std::lock_guard lock{mutex};
    num_files += members.size();
    total_size += total_logical_size;
    ++num_entries;
    size_of_entries += pack_object_size;
    uncompressed_size += pack_object_size;
    ++packs.count;
}


void BackupImpl::finalizeWriting()
{
    std::lock_guard lock{mutex};
    if (open_mode == OpenMode::READ)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup file should not be opened for reading. Something is wrong internally");

    if (corrupted)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Backup can't be finalized after an error happened");

    if (writing_finalized)
        return;

    if (!params.is_internal_backup)
    {
        LOG_TRACE(log, "Finalizing backup {}", backup_name_for_logging);
        fiu_do_on(FailPoints::backup_fail_before_writing_metadata,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Failpoint backup_fail_before_writing_metadata is triggered");
        });
        started_writing_metadata = true;
#if CLICKHOUSE_CLOUD && USE_SSL
        if (!isArchive())
            uncompressed_size += encryption_sidecar->write();
#endif
#if CLICKHOUSE_CLOUD
        /// A continued attempt whose manifest is already in the destination republishes nothing; it only
        /// recomputes the counters it reports.
        if (params.resume && params.resume->metadata_published())
            recalculateMetadataCounters();
        else
#endif
            writeBackupMetadata();
#if CLICKHOUSE_CLOUD && USE_SSL
        if (isArchive())
            uncompressed_size += encryption_sidecar->write();
#endif
        closeArchive(/* finalize= */ true);
    }

    /// The backup is published at this point: `.backup` is readable at the destination, or the
    /// archive has been finalized. A published backup must never be removed as a failed one, so arm
    /// the guard read by `setIsCorrupted` before the steps below, which can still throw.
    writing_finalized = true;

    if (params.fsync_backup_files && writer)
    {
        /// Sync the manifest (or, for archives, the archive file) last, after all data files were
        /// synced in writeFile, so a persisted manifest never precedes its payload. Only the
        /// initiator writes the manifest.
        if (!params.is_internal_backup)
        {
#if CLICKHOUSE_CLOUD && USE_SSL
            /// Payload, not metadata: written outside the archive and not a backup entry, so no other
            /// sync covers it, and the data files do not decrypt without it. Key infos exist iff it does.
            if (!encryption_sidecar->getKeyInfos().empty())
                writer->syncFileToDisk(encryption_sidecar->fileName());
#endif
            writer->syncFileToDisk(isArchive() ? archive_params.archive_name : ".backup");
        }

        /// Every writer syncs its directory entries, including the internal writers of BACKUP ON
        /// CLUSTER, which write their own data files.
        writer->syncDirectoriesToDisk();
    }

    if (!params.is_internal_backup)
    {
        fiu_do_on(FailPoints::backup_fail_before_removing_lock_file,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Failpoint backup_fail_before_removing_lock_file is triggered");
        });
        /// For an archive this reads the size back off the destination disk and can throw, so it
        /// must stay below the guard above.
        setCompressedSize();
#if CLICKHOUSE_CLOUD
        if (params.resume)
            params.resume->check_owner();
#endif
        removeLockFile();
        LOG_TRACE(log, "Finalized backup {}", backup_name_for_logging);
    }
}


void BackupImpl::setCompressedSize()
{
    if (isArchive())
    {
        fiu_do_on(FailPoints::backup_fail_reading_archive_size,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Failpoint backup_fail_reading_archive_size is triggered");
        });
        compressed_size = writer ? writer->getFileSize(archive_params.archive_name) : reader->getFileSize(archive_params.archive_name);
#if CLICKHOUSE_CLOUD && USE_SSL
        /// The encryption config file is written outside of the archive, so its size must be added
        /// to the size of the archive to get the physical footprint of the backup.
        compressed_size += encryption_sidecar->getFileSize();
#endif
    }
    else
        compressed_size = uncompressed_size.load();
}


void BackupImpl::setOriginalEndpointAndNamespaceIfEmpty(const String & endpoint_, const String & namespace_) noexcept
{
    if (original_endpoint.empty())
    {
        original_endpoint = endpoint_;
        original_namespace = namespace_;
    }
}


bool BackupImpl::setIsCorrupted() noexcept
{
    try
    {
        std::lock_guard lock{mutex};
        if (open_mode != OpenMode::WRITE)
        {
            LOG_ERROR(log, "Backup is not opened for writing. Stack trace: {}", StackTrace().toString());
            chassert(false, "Backup is not opened for writing when setIsCorrupted() is called");
            return false;
        }

        if (writing_finalized)
        {
            LOG_WARNING(log, "An error happened after the backup was completed successfully, the backup must be correct");
            return false;
        }

        if (corrupted)
            return true;

        LOG_WARNING(log, "An error happened, the backup won't be completed");

        closeArchive(/* finalize= */ false);

        corrupted = true;
        return true;
    }
    catch (...)
    {
        DB::tryLogCurrentException(log, "Caught exception while setting that the backup was corrupted");
        return false;
    }
}


bool BackupImpl::tryRemoveAllFiles() noexcept
{
    try
    {
        /// The cleanup must not be interrupted by the memory limit: it runs after a failure, often on that limit,
        /// and an interrupted cleanup leaves the files of the backup behind, its lock file included.
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

        std::lock_guard lock{mutex};
        if (!corrupted)
        {
            LOG_ERROR(log, "Backup is not set as corrupted. Stack trace: {}", StackTrace().toString());
            chassert(false, "Backup is not set as corrupted when tryRemoveAllFiles() is called");
            return false;
        }

        LOG_INFO(log, "Removing all files of backup {}", backup_name_for_logging);

        Strings files_to_remove;

        if (isArchive())
        {
            files_to_remove.push_back(archive_params.archive_name);
        }
        else
        {
            files_to_remove.push_back(METADATA_FILE_NAME);
            std::set<size_t> pack_ids;
            coordination->forEachFileInfoForAllHosts([&](const BackupFileInfo & file_info)
            {
                /// A member's data_file_name is a key inside a pack, not an object; remove pack objects once.
                if (file_info.pack_id >= 0)
                    pack_ids.insert(static_cast<size_t>(file_info.pack_id));
                /// Skip entries with no data file — an empty file, or one wholly covered by the base backup.
                /// Their `data_file_name` is empty, which would otherwise resolve to the backup root.
                else if (!file_info.data_file_name.empty())
                    files_to_remove.push_back(file_info.data_file_name);
                /// Copies are materialized next to the data file, so a failure after copying
                /// (e.g. in a durability fsync) must not leave them behind.
                for (const auto & data_file_copy : file_info.dataFileCopies())
                    files_to_remove.push_back(data_file_copy);
            });
            for (size_t pack_id : pack_ids)
                files_to_remove.push_back(getBackupPackObjectName(pack_id));
        }

#if CLICKHOUSE_CLOUD && USE_SSL
        /// The encryption config file is written outside of the archive, so it must be removed in both cases.
        if (!encryption_sidecar->getKeyInfos().empty())
            files_to_remove.push_back(encryption_sidecar->fileName());
#endif

        if (!checkLockFile(false))
            return false;

        writer->removeFiles(files_to_remove);
        /// The lock is the last thing to go, and it can survive its removal: `removeLockFile` gives up
        /// when it cannot verify the lock is still ours. Returning true then would tell the caller the
        /// destination is empty while it is still fenced by a lock no later attempt can match.
        const bool removed_lock_file = removeLockFile();
        writer->removeEmptyDirectories();
        return removed_lock_file;
    }
    catch (...)
    {
        DB::tryLogCurrentException(log, "Caught exception while removing files of a corrupted backup");
        return false;
    }
}


bool BackupImpl::tryRemoveLockFileIfNothingWritten() noexcept
{
    try
    {
        std::lock_guard lock{mutex};
        if (!corrupted || isArchive() || lock_file_before_first_file_checked || started_writing_metadata)
            return false;

        LOG_INFO(log, "Removing the lock file of backup {}, nothing else was written", backup_name_for_logging);
        if (!tryRemoveOwnLockFile())
            return false;
        writer->removeEmptyRootDirectory();
        return true;
    }
    catch (...)
    {
        DB::tryLogCurrentException(log, "Caught exception while removing the lock file of a corrupted backup");
        return false;
    }
}

}
