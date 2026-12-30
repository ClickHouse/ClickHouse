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
    extern const int CANNOT_READ_ALL_DATA;
    extern const int TABLE_IS_READ_ONLY;
}

namespace FailPoints
{
    extern const char merge_tree_leader_election_stale_lease_dedup_log_write[];
    extern const char merge_tree_leader_election_stale_lease_dedup_log_mid_batch[];
    extern const char merge_tree_leader_election_stale_lease_dedup_log_before_rotate[];
    extern const char merge_tree_deduplication_log_throw_on_load[];
    extern const char deduplication_log_fail_durable_drop_sync[];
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
    const std::string & logs_dir_, size_t deduplication_window_, const MergeTreeDataFormatVersion & format_version_, DiskPtr disk_,
    std::function<bool()> may_write_shared_state_)
    : logs_dir(logs_dir_)
    , deduplication_window(deduplication_window_)
    , may_write_shared_state(std::move(may_write_shared_state_))
    , rotate_interval(deduplication_window_ * 2) /// actually it doesn't matter
    , format_version(format_version_)
    , deduplication_map(deduplication_window)
    , disk(disk_)
    , disk_supports_writing_with_append(supportWritingWithAppend(disk))
{
    if (deduplication_window != 0 && !disk->existsDirectory(logs_dir))
        disk->createDirectories(logs_dir);
}

void MergeTreeDeduplicationLog::load(bool throw_on_broken_log)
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

    for (auto it = disk->iterateDirectory(logs_dir); it->isValid(); it->next())
    {
        const auto & path = it->path();
        auto log_number = getLogNumber(path);
        existing_logs[log_number] = {path, 0};
    }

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
                /// Simulates a transient read error of a log during a `leader_election` takeover.
                if (throw_on_broken_log)
                    fiu_do_on(FailPoints::merge_tree_deduplication_log_throw_on_load,
                        { throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Injected read error of deduplication log {}", desc.path); });
                desc.entries_count = loadSingleLog(desc.path);
            }
            catch (Exception & e)
            {
                if (throw_on_broken_log)
                {
                    e.addMessage("while loading MergeTree deduplication log on path {}", desc.path);
                    throw;
                }
                tryLogCurrentException(__PRETTY_FUNCTION__, "Error while loading MergeTree deduplication log on path " + desc.path);
            }
            catch (...)
            {
                if (throw_on_broken_log)
                    throw;
                tryLogCurrentException(__PRETTY_FUNCTION__, "Error while loading MergeTree deduplication log on path " + desc.path);
            }
        }

        /// Re-check that this node may still rewrite the shared log state immediately before the
        /// rotation/drop below. Reading the history above can take long; under `leader_election`
        /// the post-failover reload runs on the heartbeat task, which cannot renew the lease
        /// meanwhile, so the lease can expire mid-load and rotating/dropping shared logs then
        /// would race the next leader's own deduplication log.
        assertMayWriteSharedState();

        if (may_write_shared_state)
        {
            /// Every log has been read completely (a read error has thrown above), so a log with no
            /// records is known to be empty, and not merely unreadable.
            if (throw_on_broken_log)
                dropEmptyLogsOfFormerLeaders();
            skipLogNumberOfFormerLeader();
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

void MergeTreeDeduplicationLog::dropEmptyLogsOfFormerLeaders()
{
    /// Every takeover publishes an empty log (see `skipLogNumberOfFormerLeader`), and `dropOutdatedLogs` drops old
    /// logs only once the newer ones hold `deduplication_window` records. Without this, the logs of a table where
    /// the leadership changes more often than blocks are inserted would pile up, and every takeover would list and
    /// read all of them. An empty log holds no records: it matters only while it has the highest number, because the
    /// next leader starts numbering after it. So the newest log is kept, and the empty ones before it are removed.
    /// None of them is written by anyone: a former leader writes only its newest log and the one after it, which
    /// is not visible yet.
    if (existing_logs.size() < 2)
        return;

    const size_t newest_log_number = existing_logs.rbegin()->first;
    for (auto it = existing_logs.begin(); it != existing_logs.end() && it->first != newest_log_number;)
    {
        if (it->second.entries_count == 0)
        {
            LOG_DEBUG(getLogger("MergeTreeDeduplicationLog"), "Dropping empty deduplication log {}", it->second.path);
            disk->removeFileIfExists(it->second.path);
            it = existing_logs.erase(it);
        }
        else
            ++it;
    }
}

void MergeTreeDeduplicationLog::skipLogNumberOfFormerLeader()
{
    /// A former leader may still have an upload of the log `current_log_number + 1` in flight: it finalizes a log
    /// after its lease check, and the check cannot fence a request that has already started. Its log is not
    /// visible yet, so without this, this node would write the log with the same number, and the delayed upload
    /// would overwrite it, losing the records of the inserts this node has acknowledged. So that number is skipped.
    ///
    /// The log after it is published empty and synchronously, before this node writes anything. Then every log
    /// of this node before the one it is writing is visible, and the next leader skips the only number this node
    /// can have in flight. A failure propagates and aborts the takeover, which is retried on the next heartbeat.
    const size_t reserved_log_number = current_log_number + 2;
    MergeTreeDeduplicationLogNameDescription reserved_log_description{getLogPath(logs_dir, reserved_log_number), 0};
    auto writer = disk->writeFile(reserved_log_description.path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite);
    try
    {
        writer->finalize();
        writer->sync();
    }
    catch (...)
    {
        writer->cancel();
        throw;
    }

    existing_logs.emplace(reserved_log_number, reserved_log_description);
    current_log_number = reserved_log_number;
}

size_t MergeTreeDeduplicationLog::loadSingleLog(const std::string & path)
{
    auto read_buf = disk->readFile(path, getReadSettings());

    size_t total_entries = 0;
    while (!read_buf->eof())
    {
        MergeTreeDeduplicationLogRecord record;
        readRecord(record, *read_buf);
        if (record.operation == MergeTreeDeduplicationOp::DROP)
        {
            deduplication_map.erase(record.block_id);
        }
        else
        {
            /// The logs are replayed in the order of their numbers, so a later `ADD` of the same block id is the newer
            /// one, and it replaces the earlier: the part of the earlier one may be gone without a `DROP` record for it.
            /// Under `leader_election` a former leader may upload its log after its successor has dropped that part
            /// without knowing the block id and inserted the block again: the log of the former leader has a smaller
            /// number, and keeping its `ADD` would bind the block id to the dropped part instead of the live one.
            deduplication_map.erase(record.block_id);
            deduplication_map.insert(record.block_id, MergeTreePartInfo::fromPartName(record.part_name, format_version));
        }
        total_entries++;
    }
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
    size_t current_sum = 0;
    size_t remove_from_value = 0;
    /// Go from end to the beginning
    for (auto itr = existing_logs.rbegin(); itr != existing_logs.rend(); ++itr)
    {
        /// Never drop the current active log — it may still be open for writing
        if (itr->first == current_log_number)
        {
            current_sum += itr->second.entries_count;
            continue;
        }

        if (current_sum >= deduplication_window)
        {
            /// We have more logs than required, all older files (excluding current) can be dropped
            remove_from_value = itr->first;
            break;
        }

        auto & description = itr->second;
        current_sum += description.entries_count;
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

void MergeTreeDeduplicationLog::assertMayWriteSharedState(WriteStage stage) const
{
    if (!may_write_shared_state)
        return;

    bool lease_went_stale = !may_write_shared_state();

    /// Test hook: deterministically simulate a heartbeat that stalled after the caller's
    /// entry-point lease check but before the log mutation. Fires only for shared logs
    /// (`may_write_shared_state` set), i.e. under `leader_election`.
    fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_dedup_log_write, { lease_went_stale = true; });

    /// Test hook: simulate the lease going stale in the middle of a multi-record batch, after
    /// at least one record of this `dropPart` call has already been written — the
    /// per-record re-check must stop the batch instead of letting the stale leader keep
    /// rotating and rewriting shared log files.
    if (stage != WriteStage::FirstRecordOfBatch)
        fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_dedup_log_mid_batch, { lease_went_stale = true; });

    /// Test hook: simulate the lease going stale in the narrower window between a written record
    /// and the rotation that follows it, which finalizes the current shared log file and creates
    /// the next one. Only the fence in front of the rotation itself can close this window.
    if (stage == WriteStage::RotationAfterRecord)
        fiu_do_on(FailPoints::merge_tree_leader_election_stale_lease_dedup_log_before_rotate, { lease_went_stale = true; });

    if (lease_went_stale)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "Refusing to write the deduplication log: the leader lease is no longer fresh (leader_election)");
}

std::vector<MergeTreeDeduplicationLog::AddPartResult> MergeTreeDeduplicationLog::getDuplicates(const std::vector<std::string> & block_ids)
{
    std::lock_guard lock(state_mutex);

    if (deduplication_window == 0)
        return {};

    std::vector<MergeTreeDeduplicationLog::AddPartResult> result;
    for (const auto & block_id : block_ids)
    {
        if (deduplication_map.contains(block_id))
        {
            auto info = deduplication_map.get(block_id);
            result.emplace_back(info, block_id);
        }
    }
    return result;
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

    /// Under `leader_election`, check the lease immediately before the first mutation of the shared
    /// log (`prepareToWrite` can rotate), but not between the records of the batch: one part can
    /// carry several block ids, and the next leader cannot rebuild missing `ADD` records from the
    /// part set, so a batch stopped in the middle would leave a prefix of the part's block ids, and
    /// a retry of the insert would be partially deduplicated. The records are buffered in the
    /// writer, and on object storage without append support they become durable together, when
    /// the rotation below finalizes the log file, which has a fence of its own. When the lease is
    /// lost before that, `discard` cancels the writer, and none of the records becomes durable.
    assertMayWriteSharedState();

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
    /// The rotation below also finalizes and rewrites shared log files.
    assertMayWriteSharedState(block_ids.empty() ? WriteStage::FirstRecordOfBatch : WriteStage::RotationAfterRecord);
    /// Rotate and drop old logs if needed. The fence above rejects a stale leader before the
    /// rotation touches the shared files, while a rotation that fails on its own is housekeeping
    /// and must not fail the records already written (see `rotateAndDropIfNeededAfterWrite`).
    rotateAndDropIfNeededAfterWrite();

    return {};
}

std::vector<MergeTreePartInfo> MergeTreeDeduplicationLog::getPartInfos() const
{
    std::lock_guard lock(state_mutex);
    std::vector<MergeTreePartInfo> part_infos;
    for (const auto & entry : deduplication_map)
        part_infos.push_back(entry.value);
    std::sort(part_infos.begin(), part_infos.end());
    part_infos.erase(std::unique(part_infos.begin(), part_infos.end()), part_infos.end());
    return part_infos;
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

    /// See the matching check in `addPart`: the lease is re-checked before every record, not
    /// only once per call, because on the `S3` path `rotateAndDropIfNeeded` rotates/finalizes a
    /// whole log file after every record (append is unsupported), so dropping a large covering
    /// part can realistically run past `leader_election_session_timeout`. Stopping mid-batch is
    /// safe: the records written so far match the in-memory map, the caller can retry the whole
    /// drop later, and the next leader reconciles the log against the part set after `load`.
    size_t records_written_in_batch = 0;

    /// A previous durable removal failed after removing its records from memory, so this call would not write them again,
    /// and a later successful sync of the log does not make the earlier records durable.
    if (sync_to_disk && durable_drop_failed)
        throw Exception(ErrorCodes::CANNOT_FSYNC,
            "Cannot durably remove part {} from the deduplication log, because a previous durable removal failed",
            drop_part_info.getPartNameForLogs());

    for (auto itr = deduplication_map.begin(); itr != deduplication_map.end(); /* no increment here, we erasing from map */)
    {
        const auto & part_info = itr->value;
        /// Part is covered by dropped part, let's remove it from
        /// deduplication history
        if (include_covered_parts ? drop_part_info.contains(part_info) : drop_part_info == part_info)
        {
            /// The fence comes first because `prepareToWrite` can rotate, which finalizes and
            /// rewrites shared log files — a mutation a stale leader must not reach either.
            assertMayWriteSharedState(records_written_in_batch > 0 ? WriteStage::NextRecordOfBatch : WriteStage::FirstRecordOfBatch);

            /// Set the flag only once the removal begins to change the log: a lease check that rejects the first
            /// record throws before anything is written or removed from memory, so it must not block later durable
            /// removals. It is reset only after everything is synced, so it remains set if anything below throws.
            if (sync_to_disk)
                durable_drop_failed = true;

            prepareToWrite();

            /// Create drop record
            MergeTreeDeduplicationLogRecord record;
            record.operation = MergeTreeDeduplicationOp::DROP;
            record.part_name = part_info.getPartNameAndCheckFormat(format_version);
            record.block_id = itr->key;
            /// Write it to disk
            writeRecord(record, *current_writer);
            ++records_written_in_batch;
            /// We have one more record on disk
            existing_logs[current_log_number].entries_count++;

            /// Increment itr before erase, otherwise it will invalidated
            ++itr;
            /// Remove block_id from in-memory table
            deduplication_map.erase(record.block_id);

            /// The rotation is a shared-state mutation of its own — on the `S3` path it finalizes
            /// this numbered log file and opens the next one with `WriteMode::Rewrite` — so it
            /// needs its own fence: the lease can expire in the gap between the record above and
            /// the rotation, and a stale writer must not create or rewrite log files of a
            /// sequence the next leader already owns.
            assertMayWriteSharedState(WriteStage::RotationAfterRecord);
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

    /// A disk that cannot append makes a record durable only by finalizing its log, which the rotation after every record
    /// does. If that rotation failed to open the next log, the records stay in an unfinalized log, and syncing it does not
    /// complete the upload, so they are not durable yet.
    if (!disk_supports_writing_with_append && current_writer && !current_writer->isFinalized()
        && existing_logs[current_log_number].entries_count > 0)
        throw Exception(ErrorCodes::CANNOT_FSYNC,
            "Cannot durably remove part {} from the deduplication log, because its log on a disk without append support "
            "is not finalized yet", drop_part_info.getPartNameForLogs());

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

    /// Defense in depth: `ALTER ... MODIFY SETTING` is rejected under `leader_election`, so a
    /// shared log should never get here, but the rotation below rewrites shared state.
    assertMayWriteSharedState();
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
        /// Fail-closed for shared logs: finalizing rewrites a whole shared log file on object
        /// storage without append support, so if the lease is no longer fresh — the leadership-loss
        /// callback may not have fired yet — cancel the writer instead of letting the finalize
        /// clobber a log file the next leader may already own.
        if (may_write_shared_state && !may_write_shared_state())
        {
            current_writer->cancel();
            current_writer.reset();
            return;
        }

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

void MergeTreeDeduplicationLog::discard()
{
    std::lock_guard lock(state_mutex);
    if (stopped)
        return;

    stopped = true;
    if (current_writer)
    {
        current_writer->cancel();
        current_writer.reset();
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
