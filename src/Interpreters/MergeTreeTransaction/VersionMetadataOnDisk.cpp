#include <optional>
#include <Interpreters/MergeTreeTransaction/VersionInfo.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadataOnDisk.h>

#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/TransactionManager.h>
#include <Interpreters/TransactionsInfoLog.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/retryTransientStoreError.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/TransactionID.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int CANNOT_OPEN_FILE;
extern const int NOT_IMPLEMENTED;
extern const int CANNOT_WRITE_TO_OSTREAM;
extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char transaction_metadata_store_fail[];
}

namespace FailPoints
{
extern const char version_metadata_on_disk_store_fail[];
extern const char version_metadata_store_pause_before_rename[];
}

namespace MergeTreeSetting
{
extern const MergeTreeSettingsBool fsync_part_directory;
}

VersionMetadataOnDisk::VersionMetadataOnDisk(IMergeTreeDataPart * merge_tree_data_part_, PartDirIntent intent)
    : VersionMetadata(merge_tree_data_part_->name, &merge_tree_data_part_->storage)
    , merge_tree_data_part(merge_tree_data_part_)
    , can_write_metadata(merge_tree_data_part->storage.supportsTransactions() && !merge_tree_data_part->getDataPartStorage().isReadonly())
{
    log = ::getLogger("VersionMetadataOnDisk");
    /// A `CreateFresh` directory is clean, so it reads nothing and keeps the member default (true).
    if (intent == PartDirIntent::OpenExisting)
        is_persist_deferrable = !merge_tree_data_part->getDataPartStorage().existsFile(TXN_VERSION_METADATA_FILE_NAME);
    LOG_TEST(
        log, "Object {}, can_write_metadata {}, is_persist_deferrable {}", getObjectName(), can_write_metadata, is_persist_deferrable);
}

bool VersionMetadataOnDisk::hasValidMetadata()
{
    auto current_info = getInfo();
    try
    {
        return validateAgainstPersistedMetadata(current_info);
    }
    catch (const Exception & e)
    {
        /// Part dir removed externally (e.g. between DETACH/ATTACH) — nothing
        /// to validate. https://github.com/ClickHouse/ClickHouse/pull/99399
        if (e.code() == ErrorCodes::CANNOT_OPEN_FILE && !merge_tree_data_part->getDataPartStorage().exists())
            return true;
        throw;
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Object {}, current_info: {}", getObjectName(), current_info.toString(/*one_line=*/true)));
        return false;
    }
}

VersionInfo VersionMetadataOnDisk::loadMetadata()
{
    LOG_TRACE(log, "Object {}, loading metadata", getObjectName());
    std::optional<VersionInfo> loading_info = std::nullopt;
    bool has_tmp_metadata_file = false;
    auto & data_part_storage = merge_tree_data_part->getDataPartStorage();
    {
        std::lock_guard lock_persisted_metadata{persisted_info_mutex};
        loading_info = readMetadataUnlocked();
        has_tmp_metadata_file = data_part_storage.existsFile(TMP_TXN_VERSION_METADATA_FILE_NAME);
        /// Under `leader_election` a part does not change its files while it is loaded, on the leader
        /// either (see `IMergeTreeDataPart::loadChecksums`): the removal goes by the name of the directory,
        /// which another leader may have reused for other data. The in-memory rollback handling below is
        /// unaffected, and a leftover `txn_version.txt.tmp` stays in place.
        if (has_tmp_metadata_file && !merge_tree_data_part->storage.hasLeaderElection())
            removeTmpMetadataFile();
    }

    if (loading_info)
    {
        LOG_DEBUG(log, "Object {}, load metadata: {}", getObjectName(), (*loading_info).toString(/*one_line=*/true));
        return *loading_info;
    }

    LOG_TEST(log, "Object {}, no metadata", getObjectName());

    /// Possible cases (metadata file missing):
    /// 1. Part was created without transactions.
    /// 2. Version metadata file was not renamed from *.tmp on part creation.
    /// 3. Version metadata were written to *.tmp file, but hard restart happened before fsync.
    /// 4. Fsyncs in storeMetadata() work incorrectly.

    if (has_tmp_metadata_file)
    {
        /// Content of *.tmp file may be broken, just use fake TID.
        /// Transaction was not committed if *.tmp file was not renamed, so we should complete rollback by removing part.
        VersionInfo new_info;
        new_info.creation_tid = Tx::DummyTID;
        new_info.creation_csn = Tx::RolledBackCSN;
        return new_info;
    }

    /// We have no version metadata or transaction history for old parts, so treat them as
    /// created before transactions existed and committed with `NonTransactionalCSN`.
    VersionInfo new_info;
    new_info.creation_tid = Tx::NonTransactionalTID;
    new_info.creation_csn = Tx::NonTransactionalCSN;
    return new_info;
}

void VersionMetadataOnDisk::setAndStoreNonTransactionalRemovalTID(const TransactionInfoContext & transaction_context)
{
    if (getInfo().isRemoved())
    {
        LOG_INFO(log, "Object {} is already removed", getObjectName());
        return;
    }
    bool is_locked = false;
    /// Release via `unlockRemovalTID` so `UNLOCK_PART` pairs with the acquire's `LOCK_PART`.
    SCOPE_EXIT({
        if (is_locked)
            unlockRemovalTID(Tx::NonTransactionalTID, transaction_context, {});
    });

    /// Disk-backed parts never vanish while locking, so this always returns true.
    lockRemovalTID(Tx::NonTransactionalTID, LockKind::NONE, transaction_context);
    is_locked = true;

    finalizeNonTransactionalRemoval(Tx::NonTransactionalTID, LockKind::NONE, {});
}

bool VersionMetadataOnDisk::finalizeNonTransactionalRemoval(
    const TransactionID & tid, LockKind /*kind*/, LockFingerprint /*acquired_fp*/)
{
    setAndStoreRemovalTID(tid);
    /// The in-process lock is untouched, so the caller releases it.
    return true;
}

bool VersionMetadataOnDisk::tryLockRemovalTID(
    const TransactionID & tid, LockKind /*kind*/, const TransactionInfoContext & context, TIDHash * locked_by_id, LockFingerprint * /*acquired*/)
{
    LOG_TEST(
        log,
        "Object {}, tryLockRemovalTID by {}, table: {}, part: {}",
        getObjectName(),
        tid,
        context.table.getNameForLogs(),
        context.part_name);

    auto current_info = getInfo();

    chassert(!tid.isEmpty());
    chassert(!current_info.creation_tid.isEmpty());

    TIDHash removal_lock_value = tid.getHash();
    TIDHash expected_removal_lock_value = 0;

    bool locked = removal_tid_lock_hash.compare_exchange_strong(expected_removal_lock_value, removal_lock_value);
    if (!locked)
    {
        /// Same TID re-locking: a transactional re-lock is a logic error. The non-transactional
        /// case is excluded here (its same-TID lock-ownership handling is a separate follow-up).
        if (!tid.isNonTransactional() && expected_removal_lock_value == removal_lock_value)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Tried to lock part {} for removal second time by {}", context.part_name, tid);

        if (locked_by_id)
            *locked_by_id = expected_removal_lock_value;
        return false;
    }

    tryWriteEventToSystemLog(log, TransactionsInfoLogElement::LOCK_PART, tid, context);
    return true;
}

void VersionMetadataOnDisk::unlockRemovalTID(
    const TransactionID & tid, const TransactionInfoContext & context, LockFingerprint /*expected*/)
{
    LOG_TEST(
        log,
        "Object {}, unlockRemovalTID by {}, table: {}, part: {}",
        getObjectName(),
        tid,
        context.table.getNameForLogs(),
        context.part_name);

    chassert(!tid.isEmpty());
    TIDHash tid_hash = tid.getHash();

    bool unlocked = removal_tid_lock_hash.compare_exchange_strong(tid_hash, 0);
    if (!unlocked)
    {
        // `tid_hash` is now the hash of `removal_tid_lock_hash`
        auto locked_by_txn = TransactionManager::instance().tryGetRunningTransaction(tid_hash);
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot unlock removal_tid, it's a bug. Current: {} {}, actual: {} {}",
            tid.getHash(),
            tid,
            tid_hash,
            locked_by_txn ? locked_by_txn->tid : Tx::EmptyTID);
    }

    tryWriteEventToSystemLog(log, TransactionsInfoLogElement::UNLOCK_PART, tid, context);
}


bool VersionMetadataOnDisk::isRemovalTIDLocked()
{
    return removal_tid_lock_hash.load() != 0;
}

bool VersionMetadataOnDisk::hasPersistedMetadata() const
{
    std::lock_guard lock_persisted_metadata{persisted_info_mutex};
    if (deferred_persist_info)
        return true;

    return merge_tree_data_part->getDataPartStorage().existsFile(TXN_VERSION_METADATA_FILE_NAME);
}

std::expected<Int32, StaleVersion> VersionMetadataOnDisk::storeInfoUnlocked(VersionInfo new_info)
{
    LOG_TEST(log, "Object {}, storeInfoUnlocked {}", getObjectName(), new_info.toString(/*one_line=*/true));

    bool involved_in_transaction = new_info.wasInvolvedInTransaction();
    if (!can_write_metadata)
    {
        if (involved_in_transaction)
        {
            if (merge_tree_data_part->isStoredOnReadonlyDisk())
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED, "Object {} was involved in transaction but cannot write metadata", getObjectName());

            throw Exception(ErrorCodes::LOGICAL_ERROR, "Object {} was involved in transaction but cannot write metadata", getObjectName());
        }

        return VersionInfo::UNSTORED_VERSION;
    }

    /// Same rationale, but dynamic: under `leader_election` only the lease-holding leader may
    /// persist version metadata to shared storage; a follower (or a node loading parts before it
    /// has acquired the lease) keeps the resolved info in memory only and leaves the on-disk
    /// repair to the leader. Today this is also implied by `can_write_metadata` — the disks that
    /// `leader_election` accepts do not support writing with append, so the storage does not
    /// support transactions — but the write must stay fail-closed on its own.
    if (!involved_in_transaction && !merge_tree_data_part->storage.mayMutateSharedStorage())
        return VersionInfo::UNSTORED_VERSION;

    if (!involved_in_transaction && is_persist_deferrable)
    {
        LOG_TEST(log, "Object {}, pending store metadata", getObjectName());
        deferred_persist_info = new_info;
        ++(*deferred_persist_info).storing_version;
        return (*deferred_persist_info).storing_version;
    }

    Int32 expected_storing_version = 0;
    if (deferred_persist_info)
    {
        LOG_DEBUG(log, "Object {}, get expected storing version from pending info", getObjectName());
        expected_storing_version = (*deferred_persist_info).storing_version;
    }
    else
    {
        expected_storing_version = getExpectedStoringVersionUnlocked();
    }

    if (expected_storing_version != new_info.storing_version)
    {
        LOG_DEBUG(
            log,
            "Object {}, mismatched storing version {}, expected {}",
            getObjectName(),
            new_info.storing_version,
            expected_storing_version);
        return std::unexpected(TOO_OLD_VERSION);
    }

    // Increase storing version
    ++new_info.storing_version;

    fiu_do_on(FailPoints::version_metadata_on_disk_store_fail,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure of storing version metadata of {}", getObjectName());
    });
    storeInfoToDataPartStorage(merge_tree_data_part->storage, merge_tree_data_part->getDataPartStorage(), new_info);
    LOG_DEBUG(log, "Object {}, stored metadata content:\n{}", getObjectName(), new_info.toString(/*one_line=*/true));

    is_persist_deferrable = false;
    deferred_persist_info = std::nullopt;

    return new_info.storing_version;
}

Int32 VersionMetadataOnDisk::getExpectedStoringVersionUnlocked()
{
    auto persisted_info = readMetadataUnlocked();
    if (persisted_info)
        return (*persisted_info).storing_version;
    else
        return VersionInfo::UNSTORED_VERSION;
}

std::optional<VersionInfo> VersionMetadataOnDisk::readMetadataUnlocked()
{
    if (deferred_persist_info)
        return deferred_persist_info;

    auto & data_part_storage = merge_tree_data_part->getDataPartStorage();
    if (!data_part_storage.existsFile(TXN_VERSION_METADATA_FILE_NAME))
        return std::nullopt;


    size_t small_file_size = 4096;
    auto read_settings = getReadSettings().adjustBufferSize(small_file_size);
    /// Avoid cannot allocated thread error. No need in threadpool read method here.
    read_settings.local_fs_settings.method = LocalFSReadMethod::pread;
    auto buf = data_part_storage.readFile(TXN_VERSION_METADATA_FILE_NAME, read_settings, small_file_size);

    String content;
    readStringUntilEOF(content, *buf);
    LOG_DEBUG(log, "Object {}, read content:\n{}", getObjectName(), content);

    VersionInfo info;
    info.fromString(content, /*one_line=*/false);
    return info;
}

std::expected<Int32, StaleVersion> VersionMetadataOnDisk::storeInfo(const VersionInfo & new_info)
{
    std::lock_guard lock_storing_version{persisted_info_mutex};
    return storeInfoUnlocked(new_info);
}

VersionInfo VersionMetadataOnDisk::readMetadata()
{
    std::lock_guard lock_persisted_metadata{persisted_info_mutex};
    auto info = readMetadataUnlocked();
    if (!info)
        throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "Object {}, cannot read metadata", getObjectName());

    return *info;
}

void VersionMetadataOnDisk::removeTmpMetadataFile()
{
    auto & data_part_storage = merge_tree_data_part->getDataPartStorage();
    if (!data_part_storage.existsFile(TMP_TXN_VERSION_METADATA_FILE_NAME))
        return;

    /// The dump of the leftover file below is purely diagnostic and must be best-effort: the file
    /// is an artifact of an interrupted write, so not only its content but even the disk-level
    /// metadata describing it can be broken (e.g. a partially written local metadata file of an
    /// object storage disk, for which already `getFileSize` throws while deserializing it).
    /// A failure to read it must not prevent the cleanup, let alone fail the part loading and
    /// with it the server startup. The removal itself is tolerant to such files:
    /// `UnlinkFileOperation` reads the disk-level metadata with `tryReadMetadataFile`.
    try
    {
        auto last_modified = data_part_storage.getLastModified();
        size_t file_size = data_part_storage.getFileSize(TMP_TXN_VERSION_METADATA_FILE_NAME);
        auto buf = data_part_storage.readFile(TMP_TXN_VERSION_METADATA_FILE_NAME, getReadSettings().adjustBufferSize(file_size), file_size);

        String content;
        readStringUntilEOF(content, *buf);
        LOG_WARNING(
            log,
            "Object {}, found file {} that was last modified on {}, has size {} and the following content: {}",
            getObjectName(),
            TMP_TXN_VERSION_METADATA_FILE_NAME,
            last_modified.epochTime(),
            content.size(),
            content);
    }
    catch (...)
    {
        tryLogCurrentException(
            log,
            fmt::format("Object {}, cannot read the content of {}", getObjectName(), TMP_TXN_VERSION_METADATA_FILE_NAME));
    }

    if (!merge_tree_data_part->isStoredOnReadonlyDisk())
        data_part_storage.removeFile(TMP_TXN_VERSION_METADATA_FILE_NAME);
    else
        LOG_WARNING(log, "Object {}, disk is readonly, will not remove {}", getObjectName(), TMP_TXN_VERSION_METADATA_FILE_NAME);
}

void VersionMetadataOnDisk::storeInfoToDataPartStorage(
    const MergeTreeData & mt_data, IDataPartStorage & data_part_storage, const VersionInfo & new_info)
{
    static constexpr auto filename = TXN_VERSION_METADATA_FILE_NAME;
    static constexpr auto tmp_filename = TMP_TXN_VERSION_METADATA_FILE_NAME;

    /// A transient storage error is retried here, in the one place that writes the file, when
    /// the caller is a `noexcept` transaction callback that could only terminate otherwise.
    /// A failed attempt removes its temporary file below; when that removal fails too, the file
    /// is this call's own leftover, not the stale one `createFile` guards against, and the next
    /// attempt removes it first.
    bool own_tmp_left = false;
    retryTransientStoreError(
        mt_data.log.load(),
        fmt::format("part {} of {}", data_part_storage.getPartDirectory(), mt_data.getStorageID().getNameForLogs()),
        [&]
    {
    /// Fault injection for tests: a transient failure before any I/O, so the old file stays intact.
    fiu_do_on(FailPoints::transaction_metadata_store_fail,
    {
        throw Exception(ErrorCodes::CANNOT_WRITE_TO_OSTREAM, "Injected transient failure while storing version metadata");
    });

    try
    {
        {
            if (own_tmp_left)
            {
                data_part_storage.removeFileIfExists(tmp_filename);
                own_tmp_left = false;
            }
            /// TODO IDisk interface does not allow to open file with O_EXCL flag (for DiskLocal),
            /// so we create empty file at first (expecting that createFile throws if file already exists)
            /// and then overwrite it.
            data_part_storage.createFile(tmp_filename);
            own_tmp_left = true;
            auto write_settings = getWriteSettings();
            auto buf = data_part_storage.writeFile(tmp_filename, 256, write_settings);
            new_info.writeToBuffer(*buf, /*one_line=*/false);
            buf->finalize();
            buf->sync();
        }

        /// The sync is explicit: the guard's destructor only logs a failure, and the retry
        /// above must see it.
        SyncGuardPtr sync_guard;
        if ((*mt_data.getSettings())[MergeTreeSetting::fsync_part_directory])
            sync_guard = data_part_storage.getDirectorySyncGuard();
        FailPointInjection::pauseFailPoint(FailPoints::version_metadata_store_pause_before_rename);
        data_part_storage.replaceFile(tmp_filename, filename);
        if (sync_guard)
            sync_guard->sync();
    }
    catch (...)
    {
        try
        {
            data_part_storage.removeFileIfExists(tmp_filename);
            own_tmp_left = false;
        }
        catch (...)
        {
            tryLogCurrentException("DataPartStorageOnDiskFull");
        }
        throw;
    }
    });
}
}
