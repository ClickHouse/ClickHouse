#include <base/pathToString.h>
#include <filesystem>
#include <Disks/IDisk.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/WriteMode.h>
#include <Disks/supportWritingWithAppend.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/MergeTreeDeduplicationLog.h>
#include <boost/algorithm/string/join.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>

#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CANNOT_FSYNC;
}

namespace FailPoints
{
    extern const char deduplication_log_fail_durable_drop_sync[];
    extern const char deduplication_log_fail_checkpoint[];
}

namespace
{

/// Deduplication operation part was dropped or added
enum class MergeTreeDeduplicationOp : uint8_t
{
    ADD = 1,
    DROP = 2,
};

/// Record for deduplication on disk
struct MergeTreeDeduplicationLogRecord
{
    MergeTreeDeduplicationOp operation{};
    std::string part_name;
    std::string block_id;
};

void writeRecord(const MergeTreeDeduplicationLogRecord & record, WriteBuffer & out)
{
    writeIntText(static_cast<uint8_t>(record.operation), out);
    writeChar('\t', out);
    writeString(record.part_name, out);
    writeChar('\t', out);
    writeString(record.block_id, out);
    writeChar('\n', out);
    out.next();
}

void readRecord(MergeTreeDeduplicationLogRecord & record, ReadBuffer & in)
{
    uint8_t op = 0;
    readIntText(op, in);
    record.operation = static_cast<MergeTreeDeduplicationOp>(op);
    assertChar('\t', in);
    readString(record.part_name, in);
    assertChar('\t', in);
    readString(record.block_id, in);
    assertChar('\n', in);
}


std::string getLogPath(const std::string & prefix, size_t number)
{
    std::filesystem::path path(prefix);
    path /= std::filesystem::path(std::string{"deduplication_log_"} + std::to_string(number) + ".txt");
    return pathToGenericString(path);
}

/// A checkpoint is written to a file with this suffix, which is not a log, and renamed when complete.
constexpr std::string_view checkpoint_temporary_suffix = ".tmp";

size_t getLogNumber(const std::string & path_str)
{
    std::filesystem::path path(path_str);
    std::string filename = pathToGenericString(path.stem());
    Strings filename_parts;
    boost::split(filename_parts, filename, boost::is_any_of("_"));

    return parse<size_t>(filename_parts[2]);
}

}

MergeTreeDeduplicationLog::MergeTreeDeduplicationLog(
    const std::string & logs_dir_, size_t deduplication_window_, const MergeTreeDataFormatVersion & format_version_, DiskPtr disk_)
    : logs_dir(logs_dir_)
    , deduplication_window(deduplication_window_)
    , rotate_interval(deduplication_window_ * 2) /// actually it doesn't matter
    , format_version(format_version_)
    , deduplication_map(deduplication_window)
    , disk(disk_)
    , disk_supports_writing_with_append(supportWritingWithAppend(disk))
{
    if (deduplication_window != 0 && !disk->existsDirectory(logs_dir))
        disk->createDirectories(logs_dir);
}

void MergeTreeDeduplicationLog::load()
{
    /// Table state: not charged to the query that happens to touch it, and kept in the arena for state
    /// that outlives queries rather than fragmenting the ones serving them.
    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    ScopedJemallocThreadArena table_state_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    if (!disk->existsDirectory(logs_dir))
    {
        if (auto * object_storage = dynamic_cast<DiskObjectStorage *>(disk.get()))
        {
            // MetadataStorageType::Plain does not have directory concept. When checking `logs_dir` existence, it might return false.
            if (object_storage->getMetadataStorage()->getType() != MetadataStorageType::Plain)
                return;
        }
    }

    /// A checkpoint that was not published, see `dropOutdatedLogs`. Its records are in the logs it was to replace.
    Strings unpublished_checkpoints;
    for (auto it = disk->iterateDirectory(logs_dir); it->isValid(); it->next())
    {
        const auto & path = it->path();
        if (path.ends_with(checkpoint_temporary_suffix))
        {
            unpublished_checkpoints.push_back(path);
            continue;
        }
        auto log_number = getLogNumber(path);
        existing_logs[log_number] = {path, 0};
    }
    for (const auto & path : unpublished_checkpoints)
        disk->removeFileIfExists(path);

    /// We should know which logs are exist even in case
    /// of deduplication_window = 0
    if (!existing_logs.empty())
        current_log_number = existing_logs.rbegin()->first;

    if (deduplication_window != 0)
    {
        /// Order important, we load history from the begging to the end
        for (auto & [log_number, desc] : existing_logs)
        {
            try
            {
                desc.entries_count = loadSingleLog(desc.path);
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__, "Error while loading MergeTree deduplication log on path " + desc.path);
            }
        }

        /// Start new log, drop previous
        rotateAndDropIfNeeded();

        /// If the current log is unfinished, an appending writer for it is opened lazily on the first
        /// written record (see `prepareToWrite`). Opening it eagerly here would add a phantom blob to the
        /// log file on object storages when the table is shut down without writing any record: finalizing
        /// an empty `WriteMode::Append` buffer registers the blob in the metadata without uploading any
        /// object, and a subsequent load would fail to read it (e.g. with `NoSuchKey` on S3).
    }
}

size_t MergeTreeDeduplicationLog::loadSingleLog(const std::string & path)
{
    auto read_buf = disk->readFile(path, getReadSettings());

    size_t total_entries = 0;
    size_t drop_entries = 0;
    while (!read_buf->eof())
    {
        MergeTreeDeduplicationLogRecord record;
        readRecord(record, *read_buf);
        if (record.operation == MergeTreeDeduplicationOp::DROP)
        {
            deduplication_map.erase(record.block_id);
            drop_entries++;
        }
        else
            deduplication_map.insert(record.block_id, MergeTreePartInfo::fromPartName(record.part_name, format_version));
        total_entries++;
    }
    existing_logs[getLogNumber(path)].drop_entries_count = drop_entries;
    return total_entries;
}

void MergeTreeDeduplicationLog::rotate()
{
    /// We don't deduplicate anything so we don't need any writers
    if (deduplication_window == 0)
        return;

    /// Open the new log before finalizing the current one. If opening fails, nothing has changed
    /// and `current_writer` still points to a live buffer, so the log stays usable.
    /// Otherwise, `current_writer` would be left finalized and the next write to it would fail
    /// with the logical error "Cannot write to finalized buffer".
    size_t new_log_number = current_log_number + 1;
    MergeTreeDeduplicationLogNameDescription new_log_description{getLogPath(logs_dir, new_log_number), 0};
    auto new_writer = disk->writeFile(new_log_description.path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite);
    existing_logs.emplace(new_log_number, new_log_description);

    /// Nothing below can throw.
    /// `finalize` throws a logical error on a canceled buffer, which has nothing left to flush.
    if (current_writer && !current_writer->isCanceled())
    {
        try
        {
            current_writer->finalize();
            current_writer->sync();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__, "Error while writing MergeTree deduplication log on path " + existing_logs[current_log_number].path + ", lost records: " + DB::toString(existing_logs[current_log_number].entries_count));
            current_writer->cancel();
            records_may_be_lost = true;
        }
    }

    current_log_number = new_log_number;
    current_writer = std::move(new_writer);
}

void MergeTreeDeduplicationLog::dropOutdatedLogs()
{
    /// How many entries the logs add to the deduplication window. A DROP record removes the entry of the
    /// ADD record it cancels, so it counts against the window. Otherwise the pairs of ADD and DROP records
    /// of the dropped parts would fill the window and the log with the ADD records of the entries that are
    /// still in it would be deleted.
    Int64 current_sum = 0;
    size_t remove_from_value = 0;
    /// Go from end to the beginning
    for (auto itr = existing_logs.rbegin(); itr != existing_logs.rend(); ++itr)
    {
        const auto & description = itr->second;
        const Int64 window_entries = static_cast<Int64>(description.entries_count) - 2 * static_cast<Int64>(description.drop_entries_count);

        /// Never drop the current active log — it may still be open for writing
        if (itr->first == current_log_number)
        {
            current_sum += window_entries;
            continue;
        }

        if (static_cast<size_t>(std::max<Int64>(current_sum, 0)) >= deduplication_window)
        {
            /// We have more logs than required, all older files (excluding current) can be dropped
            remove_from_value = itr->first;
            break;
        }

        current_sum += window_entries;
    }

    /// If we found some logs to drop
    if (remove_from_value != 0)
    {
        /// Go from the beginning to the end and drop all outdated logs
        for (auto itr = existing_logs.begin(); itr != existing_logs.end();)
        {
            size_t number = itr->first;
            LOG_DEBUG(getLogger("MergeTreeDeduplicationLog"), "Dropping outdated deduplication log {}", itr->second.path);
            /// A writer that was canceled instead of finalized never published its path on an
            /// object-storage disk, so the log this entry names may not exist.
            disk->removeFileIfExists(itr->second.path);
            itr = existing_logs.erase(itr);
            if (remove_from_value == number)
                break;
        }
    }

    /// The ADD and DROP records of a dropped part cancel each other out above, so a table that keeps inserting and
    /// dropping parts never fills the window and would keep every log. When the older logs hold much more than a window
    /// of records, write the entries that are still in the window to the current log and delete all the older ones.
    /// The current log is the one that was just rotated, so it has no records of its own yet.
    size_t old_records = 0;
    for (const auto & [number, description] : existing_logs)
    {
        if (number != current_log_number)
            old_records += description.entries_count;
    }

    if (old_records <= 2 * rotate_interval || !current_writer)
        return;

    /// The metadata of the plain object storage does not implement renaming a file, so there the logs are kept as before.
    if (auto * object_storage = dynamic_cast<DiskObjectStorage *>(disk.get());
        object_storage && object_storage->getMetadataStorage()->getType() == MetadataStorageType::Plain)
        return;

    /// Nothing is in the window, so the older logs have nothing to carry over.
    if (deduplication_map.begin() == deduplication_map.end())
    {
        for (auto itr = existing_logs.begin(); itr != existing_logs.end() && itr->first != current_log_number;)
        {
            disk->removeFileIfExists(itr->second.path);
            itr = existing_logs.erase(itr);
        }
        return;
    }

    /// The entries that are still in the window go to a new log, which is written to a temporary file and renamed when it is complete
    /// and durable. So a log that is incomplete, or not yet published on an object storage, never replaces the older ones.
    const size_t checkpoint_log_number = current_log_number + 1;
    const std::string checkpoint_path = getLogPath(logs_dir, checkpoint_log_number);
    const std::string temporary_path = checkpoint_path + std::string(checkpoint_temporary_suffix);
    size_t checkpoint_entries = 0;
    try
    {
        auto writer = disk->writeFile(temporary_path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite);
        try
        {
            for (const auto & node : deduplication_map)
            {
                MergeTreeDeduplicationLogRecord record;
                record.operation = MergeTreeDeduplicationOp::ADD;
                record.part_name = node.value.getPartNameAndCheckFormat(format_version);
                record.block_id = node.key;
                writeRecord(record, *writer);
                ++checkpoint_entries;

                fiu_do_on(FailPoints::deduplication_log_fail_checkpoint,
                {
                    throw Exception(ErrorCodes::CANNOT_FSYNC, "Injected failure to write the deduplication log checkpoint");
                });
            }
            writer->finalize();
            writer->sync();
        }
        catch (...)
        {
            writer->cancel();
            throw;
        }

        disk->moveFile(temporary_path, checkpoint_path);
        if (auto guard = disk->getDirectorySyncGuard(logs_dir))
            guard->sync();
    }
    catch (...)
    {
        /// The older logs are not touched, and the next rotation tries again.
        tryLogCurrentException(
            __PRETTY_FUNCTION__,
            "Error while checkpointing MergeTree deduplication log in " + logs_dir + ", will retry on the next rotation",
            LogsLevel::warning);
        try
        {
            disk->removeFileIfExists(temporary_path);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
        return;
    }

    /// The checkpoint is published. The log that `rotate` opened is empty and the checkpoint takes its place as the last one.
    /// A writer for the checkpoint is opened by `prepareToWrite` when the next record is written.
    current_writer->cancel();
    current_writer.reset();

    for (auto itr = existing_logs.begin(); itr != existing_logs.end();)
    {
        LOG_DEBUG(getLogger("MergeTreeDeduplicationLog"), "Dropping deduplication log {}, its entries are in {}", itr->second.path, checkpoint_path);
        try
        {
            disk->removeFileIfExists(itr->second.path);
        }
        catch (...)
        {
            /// It is replayed before the checkpoint if it stays, which does not change the result.
            tryLogCurrentException(__PRETTY_FUNCTION__, "Cannot remove deduplication log " + itr->second.path);
            ++itr;
            continue;
        }
        itr = existing_logs.erase(itr);
    }

    existing_logs[checkpoint_log_number] = {checkpoint_path, checkpoint_entries, 0};
    current_log_number = checkpoint_log_number;
}

void MergeTreeDeduplicationLog::rotateAndDropIfNeeded()
{
    /// If we don't have logs at all or already have enough records in current
    /// For the disk that doesn't support writing with append, we can't append logs to the last file.
    if (existing_logs.empty() || existing_logs[current_log_number].entries_count >= rotate_interval || !disk_supports_writing_with_append)
    {
        rotate();
        dropOutdatedLogs();
    }
}

void MergeTreeDeduplicationLog::rotateAndDropIfNeededAfterWrite()
{
    /// The records are already written and applied to the in-memory map, so failing here would
    /// report an operation that has actually succeeded as failed. For an insert this means that the
    /// block IDs stay published for a part that never became active, and a retry of the insert
    /// would be wrongly deduplicated. Rotation is only housekeeping, and it is retried on the next
    /// operation, because `rotate` leaves the state untouched when it fails.
    try
    {
        rotateAndDropIfNeeded();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, "Error while rotating MergeTree deduplication log in " + logs_dir + ", will retry on the next operation");
    }
}

void MergeTreeDeduplicationLog::prepareToWrite()
{
    /// A failed flush cancels the writer, and a canceled buffer rejects every later write, so a dead
    /// writer must be replaced. `rotate` also works on a disk that cannot append.
    if (current_writer && (current_writer->isCanceled() || current_writer->isFinalized()))
    {
        /// A canceled writer has failed to flush, so the records written to it may be lost.
        if (current_writer->isCanceled())
            records_may_be_lost = true;
        rotate();
    }
    else if (!current_writer)
    {
        /// There is no writer for an unfinished log until the first record is written to it, so open
        /// it here (see the comment in `load`). A disk that cannot append gets a new log instead.
        if (disk_supports_writing_with_append && !existing_logs.empty())
            current_writer = disk->writeFile(existing_logs.rbegin()->second.path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Append);
        else
            rotate();
    }

    chassert(current_writer != nullptr);
}

bool MergeTreeDeduplicationLog::containsAny(const std::vector<std::string> & block_ids)
{
    std::lock_guard lock(state_mutex);

    if (deduplication_window == 0)
        return false;

    for (const auto & block_id : block_ids)
        if (deduplication_map.contains(block_id))
            return true;

    return false;
}

std::vector<MergeTreeDeduplicationLog::AddPartResult> MergeTreeDeduplicationLog::addPart(const std::vector<std::string> & block_ids, const MergeTreePartInfo & part_info)
{
    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    ScopedJemallocThreadArena table_state_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    std::lock_guard lock(state_mutex);

    /// We support zero case because user may want to disable deduplication with
    /// ALTER MODIFY SETTING query. It's much more simpler to handle zero case
    /// here then destroy whole object, check for null pointer from different
    /// threads and so on.
    if (deduplication_window == 0)
        return {};

    std::vector<MergeTreeDeduplicationLog::AddPartResult> result;

    /// If we already have this block let's deduplicate it
    for (const auto & block_id : block_ids)
    {
        if (deduplication_map.contains(block_id))
        {
            auto info = deduplication_map.get(block_id);
            result.emplace_back(info, block_id);
        }
    }

    if (!result.empty())
        return result;

    if (stopped)
    {
        throw Exception(ErrorCodes::ABORTED, "Storage has been shutdown when we add this part.");
    }

    prepareToWrite();

    for (const auto & block_id : block_ids)
    {
        /// Create new record
        MergeTreeDeduplicationLogRecord record;
        record.operation = MergeTreeDeduplicationOp::ADD;
        record.part_name = part_info.getPartNameAndCheckFormat(format_version);
        record.block_id = block_id;
        /// Write it to disk
        writeRecord(record, *current_writer);
        /// We have one more record in current log
        existing_logs[current_log_number].entries_count++;
        /// Add to deduplication map
        deduplication_map.insert(record.block_id, part_info);
    }

    rotateAndDropIfNeededAfterWrite();

    return {};
}

void MergeTreeDeduplicationLog::dropPart(const MergeTreePartInfo & drop_part_info, bool sync_to_disk, bool include_covered_parts)
{
    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    ScopedJemallocThreadArena table_state_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    std::lock_guard lock(state_mutex);

    /// We support zero case because user may want to disable deduplication with
    /// ALTER MODIFY SETTING query. It's much more simpler to handle zero case
    /// here then destroy whole object, check for null pointer from different
    /// threads and so on.
    if (deduplication_window == 0)
        return;

    if (stopped)
    {
        throw Exception(ErrorCodes::ABORTED, "Storage has been shutdown when we drop this part.");
    }

    /// A previous durable removal failed after removing its records from memory, so this call would not write them again,
    /// and a later successful sync of the log does not make the earlier records durable.
    if (sync_to_disk && durable_drop_failed)
        throw Exception(ErrorCodes::CANNOT_FSYNC,
            "Cannot durably remove part {} from the deduplication log, because a previous durable removal failed",
            drop_part_info.getPartNameForLogs());

    /// Reset only after everything is synced, so it remains set if anything below throws.
    if (sync_to_disk)
        durable_drop_failed = true;

    for (auto itr = deduplication_map.begin(); itr != deduplication_map.end(); /* no increment here, we erasing from map */)
    {
        const auto & part_info = itr->value;
        /// Part is covered by dropped part, let's remove it from
        /// deduplication history
        if (include_covered_parts ? drop_part_info.contains(part_info) : drop_part_info == part_info)
        {
            prepareToWrite();

            /// Create drop record
            MergeTreeDeduplicationLogRecord record;
            record.operation = MergeTreeDeduplicationOp::DROP;
            record.part_name = part_info.getPartNameAndCheckFormat(format_version);
            record.block_id = itr->key;
            /// Write it to disk
            writeRecord(record, *current_writer);
            /// We have one more record on disk
            existing_logs[current_log_number].entries_count++;
            existing_logs[current_log_number].drop_entries_count++;

            /// Increment itr before erase, otherwise it will invalidated
            ++itr;
            /// Remove block_id from in-memory table
            deduplication_map.erase(record.block_id);

            /// A rotation syncs the log it finalizes, and a failure to sync it sets `records_may_be_lost`, which is checked below.
            rotateAndDropIfNeededAfterWrite();
        }
        else
        {
            ++itr;
        }
    }

    if (!sync_to_disk)
        return;

    /// Everything written so far is synced, even if there were no records to remove. The records of the part may have been
    /// evicted from the window by newer records rather than removed, and if those newer records were lost after a power loss,
    /// the old records would be restored on load, although the part is detached.
    if (records_may_be_lost || (current_writer && current_writer->isCanceled()))
        throw Exception(ErrorCodes::CANNOT_FSYNC,
            "Cannot durably remove part {} from the deduplication log, because some records of the log may be lost",
            drop_part_info.getPartNameForLogs());

    fiu_do_on(FailPoints::deduplication_log_fail_durable_drop_sync,
    {
        throw Exception(ErrorCodes::CANNOT_FSYNC, "Injected failure to sync the deduplication log");
    });

    if (current_writer && !current_writer->isFinalized())
        current_writer->sync();

    /// The records may be in a log that was created just now, so its directory entry must be durable too.
    if (auto guard = disk->getDirectorySyncGuard(logs_dir))
        guard->sync();

    durable_drop_failed = false;
}

void MergeTreeDeduplicationLog::setDeduplicationWindowSize(size_t deduplication_window_)
{
    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    ScopedJemallocThreadArena table_state_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    std::lock_guard lock(state_mutex);

    if (stopped)
        return;

    /// `load` replays the logs with the new window, which can bring back block ids that are no longer in memory,
    /// so the block ids that stay in the window are written to a new log, and all the older logs are dropped.
    if (deduplication_window != deduplication_window_ && (deduplication_window != 0 || !existing_logs.empty()))
    {
        size_t evicted = deduplication_map.size() > deduplication_window_ ? deduplication_map.size() - deduplication_window_ : 0;
        size_t snapshot_log_number = current_log_number + 1;
        MergeTreeDeduplicationLogNameDescription snapshot_log_description{getLogPath(logs_dir, snapshot_log_number), 0};
        auto snapshot_writer = disk->writeFile(snapshot_log_description.path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite);

        /// The new log is added to `existing_logs` only when it is complete, so if anything fails, the old logs stay as they were.
        try
        {
            for (const auto & [block_id, part_info] : deduplication_map)
            {
                if (evicted > 0)
                {
                    --evicted;
                    continue;
                }

                MergeTreeDeduplicationLogRecord record;
                record.operation = MergeTreeDeduplicationOp::ADD;
                record.part_name = part_info.getPartNameAndCheckFormat(format_version);
                record.block_id = block_id;
                writeRecord(record, *snapshot_writer);
                snapshot_log_description.entries_count++;
            }

            snapshot_writer->finalize();
            snapshot_writer->sync();
        }
        catch (...)
        {
            snapshot_writer->cancel();
            disk->removeFileIfExists(snapshot_log_description.path);
            throw;
        }

        /// The current log is dropped below with the other old logs, so its writer is not needed anymore.
        if (current_writer)
            current_writer->cancel();
        current_writer.reset();

        existing_logs.emplace(snapshot_log_number, snapshot_log_description);
        current_log_number = snapshot_log_number;

        for (auto itr = existing_logs.begin(); itr != existing_logs.end() && itr->first < snapshot_log_number;)
        {
            LOG_DEBUG(getLogger("MergeTreeDeduplicationLog"), "Dropping outdated deduplication log {}", itr->second.path);
            /// A writer that was canceled instead of finalized never published its path on an
            /// object-storage disk, so the log this entry names may not exist.
            disk->removeFileIfExists(itr->second.path);
            itr = existing_logs.erase(itr);
        }
    }

    deduplication_window = deduplication_window_;
    rotate_interval = deduplication_window * 2;

    /// If settings was set for the first time with ALTER MODIFY SETTING query
    if (deduplication_window != 0 && !disk->existsDirectory(logs_dir))
        disk->createDirectories(logs_dir);

    deduplication_map.setMaxSize(deduplication_window);
    rotateAndDropIfNeeded();

    /// If the current log is unfinished, an appending writer for it is opened lazily on the first
    /// written record (see `prepareToWrite` and the comment in `load`).
}


void MergeTreeDeduplicationLog::shutdown()
{
    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    ScopedJemallocThreadArena table_state_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    std::lock_guard lock(state_mutex);
    if (stopped)
        return;

    stopped = true;
    if (current_writer)
    {
        /// If an error has occurred during finalize, we'd like to have the exception set for reset.
        /// Otherwise, we'll be in a situation when a finalization didn't happen, and we didn't get
        /// any error, causing logical error (see ~MemoryBuffer()).
        try
        {
            /// `finalize` throws a logical error on a canceled buffer, which has nothing left to flush.
            if (!current_writer->isCanceled())
            {
                current_writer->finalize();
                current_writer->sync();
            }
            current_writer.reset();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
            current_writer->cancel();
            current_writer.reset();
        }
    }
}

MergeTreeDeduplicationLog::~MergeTreeDeduplicationLog()
{
    shutdown();

    ServerOwnedMemoryScope table_state_not_charged_to_the_query;
    deduplication_map.clear();
    existing_logs.clear();
}

}
