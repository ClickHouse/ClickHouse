#include <Coordination/KeeperLogStore.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfiledLocks.h>
#include <Common/Stopwatch.h>
#include <IO/CompressionMethod.h>
#include <Disks/DiskLocal.h>
#include <base/scope_guard.h>
#include <Common/logger_useful.h>

namespace ProfileEvents
{
    extern const Event KeeperChangelogLockWaitMicroseconds;
    extern const Event KeeperLogStoreAppend;
    extern const Event KeeperLogStoreAppendMicroseconds;
    extern const Event KeeperLogsReadAheadPlanEpochMismatches;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int RAFT_ERROR;
}

namespace FailPoints
{
    extern const char keeper_changelog_read_plan_resolved[];
}
}

namespace DB
{

KeeperLogStore::KeeperLogStore(LogFileSettings log_file_settings, FlushSettings flush_settings, ReadAheadSettings readahead_settings, KeeperContextPtr keeper_context)
    : log(getLogger("KeeperLogStore")), changelog(log, log_file_settings, flush_settings, readahead_settings, keeper_context)
{
    if (log_file_settings.force_sync)
        LOG_INFO(log, "force_sync enabled");
    else
        LOG_INFO(log, "force_sync disabled");
}

uint64_t KeeperLogStore::start_index() const
{
    ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.getStartIndex();
}

void KeeperLogStore::init(uint64_t last_commited_log_index, uint64_t logs_to_keep, bool load_last_commited_entry)
{
    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    changelog.readChangelogAndInitWriter(last_commited_log_index, logs_to_keep, load_last_commited_entry);
}

uint64_t KeeperLogStore::next_slot() const
{
    ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.getNextEntryIndex();
}

nuraft::ptr<nuraft::log_entry> KeeperLogStore::last_entry() const
{
    /// Exclusive: getLastEntry -> getEntry may mutate LogEntryStorage::first_log_entry.
    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.getLastEntry();
}

uint64_t KeeperLogStore::append(nuraft::ptr<nuraft::log_entry> & entry)
{
    Stopwatch watch;
    SCOPE_EXIT({
        ProfileEvents::increment(ProfileEvents::KeeperLogStoreAppend);
        ProfileEvents::increment(ProfileEvents::KeeperLogStoreAppendMicroseconds, watch.elapsedMicroseconds());
    });

    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    uint64_t idx = changelog.getNextEntryIndex();
    changelog.appendEntry(idx, entry);
    return idx;
}


void KeeperLogStore::write_at(uint64_t index, nuraft::ptr<nuraft::log_entry> & entry)
{
    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    try
    {
        changelog.writeAt(index, entry);
    }
    catch (...)
    {
        /// NuRaft has already rolled back the state machine before it calls `write_at`, and it does not undo
        /// the rollback when this throws: it only stops the session. The log store would still hold the old
        /// entries, so the next `append_entries` would roll them back again and fail, leaving the follower
        /// stuck. Terminate, so that startup resolves the state of the changelog on disk.
        tryLogCurrentException(log, fmt::format("Failed to write the changelog entry at index {}, terminating", index), LogsLevel::fatal);
        std::terminate();
    }
}

nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>> KeeperLogStore::log_entries(uint64_t start, uint64_t end)
{
    return log_entries_ext(start, end, /*batch_size_hint_in_bytes=*/0, NO_PEER_ID);
}

nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>>
KeeperLogStore::log_entries_ext(uint64_t start, uint64_t end, int64_t batch_size_hint_in_bytes, int32_t peer_id)
{
    const auto build_plan_under_lock = [&](auto && build)
    {
        LogReadPlan plan;
        {
            ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
            plan = build();
        }
        FailPointInjection::pauseFailPoint(FailPoints::keeper_changelog_read_plan_resolved);
        return plan;
    };

    try
    {
        if (peer_id != NO_PEER_ID && changelog.isPeerReadAheadEnabled())
        {
            auto plan = build_plan_under_lock([&] TSA_NO_THREAD_SAFETY_ANALYSIS
                                              { return changelog.getReadAheadPlan(start, end, batch_size_hint_in_bytes); });
            return changelog.serveReadAhead(peer_id, plan);
        }

        auto plan
            = build_plan_under_lock([&] TSA_NO_THREAD_SAFETY_ANALYSIS { return changelog.getReadPlan(start, end, batch_size_hint_in_bytes); });
        return changelog.executeReadPlan(plan);
    }
    catch (...)
    {
        /// NuRaft's log_entries_ext contract: return nullptr when an entry cannot be retrieved
        /// (e.g. a concurrent writeAt truncation races with the lock-free read phase).
        /// NuRaft treats nullptr as a signal to trigger snapshot fallback.
        tryLogCurrentException(log, fmt::format("While reading changelog entries [{}, {})", start, end));
        return nullptr;
    }
}

nuraft::ptr<nuraft::log_entry> KeeperLogStore::entry_at(uint64_t index)
{
    /// Exclusive: entryAt -> getEntry may mutate LogEntryStorage::first_log_entry.
    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.entryAt(index);
}

nuraft::ptr<nuraft::log_entry> KeeperLogStore::entry_at_ext(uint64_t index, bool for_commit)
{
    if (!for_commit)
        return entry_at(index);

    /// A concurrent write_at can invalidate the plan's read-ahead cursors past `index` (index itself is
    /// always safe); retry with a fresh plan when the truncation epoch moved.
    for (size_t attempt = 0;; ++attempt)
    {
        LogReadPlan plan;
        {
            ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
            /// Cheap hits: in-memory (config/first entry/latest cache), then commit read-ahead front.
            if (auto entry = changelog.entryFromMemory(index))
                return entry;
            if (auto entry = changelog.tryPopCommitReadAhead(index))
                return entry;
            /// Miss: build a plan plus read-ahead cursors under the lock; serve outside it.
            plan = changelog.getCommitReadPlan(index);
        }
        FailPointInjection::pauseFailPoint(FailPoints::keeper_changelog_read_plan_resolved);
        /// Exceptions propagate (like entry_at) — nullptr would turn a transient error into a fatal
        /// raft_err::N19_bad_log_idx_for_term system_exit in NuRaft.
        auto entry = changelog.serveCommitEntry(index, plan);

        if (plan.epoch == changelog.currentTruncationEpoch())
            return entry;

        ProfileEvents::increment(ProfileEvents::KeeperLogsReadAheadPlanEpochMismatches);
        if (attempt > 0 && attempt % 10 == 0)
            LOG_WARNING(
                log,
                "Commit read for index {} retried {} times so far due to concurrent log truncation (write_at)",
                index,
                attempt + 1);
    }
}

bool KeeperLogStore::is_conf(uint64_t index)
{
    ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.isConfigLog(index);
}

uint64_t KeeperLogStore::term_at(uint64_t index)
{
    ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.termAt(index);
}

nuraft::ptr<nuraft::buffer> KeeperLogStore::pack(uint64_t index, int32_t cnt)
{
    const uint64_t end = index + cnt;

    /// NuRaft uses the result without a check, so this returns a pack or throws.
    while (true)
    {
        LogReadPlan plan;
        {
            ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
            /// A `write_at` can truncate the range. `getReadPlan` would report that as a broken log.
            if (end > changelog.getNextEntryIndex())
                throw Exception(
                    ErrorCodes::RAFT_ERROR,
                    "Cannot pack log entries [{}, {}): the next log index is {}",
                    index,
                    end,
                    changelog.getNextEntryIndex());
            plan = changelog.getReadPlan(index, end, /*max_size_bytes=*/0);
        }
        FailPointInjection::pauseFailPoint(FailPoints::keeper_changelog_read_plan_resolved);

        if (auto entries = changelog.executeReadPlan(plan))
        {
            if (entries->size() != static_cast<size_t>(cnt))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Read {} log entries of [{}, {})", entries->size(), index, end);
            return Changelog::serializeEntriesToBuffer(*entries);
        }

        /// `write_at` removes files before it changes the epoch. The lock waits until it is finished.
        ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
        if (plan.epoch == changelog.currentTruncationEpoch())
            throw Exception(
                ErrorCodes::RAFT_ERROR,
                "Cannot pack log entries [{}, {}): they are compacted, the first log index is {}",
                index,
                end,
                changelog.getStartIndex());
    }
}

bool KeeperLogStore::compact(uint64_t last_log_index)
{
    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    changelog.compact(last_log_index);
    return true;
}

bool KeeperLogStore::discard_all(uint64_t last_log_index)
{
    {
        ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
        try
        {
            changelog.discardAllEntries(last_log_index);
        }
        catch (...)
        {
            /// NuRaft has already installed the snapshot that conflicts with the log. Terminate, so that startup
            /// detects the conflict again and repeats the discard, see `write_at`.
            tryLogCurrentException(
                log, fmt::format("Failed to discard all changelog entries up to index {}, terminating", last_log_index), LogsLevel::fatal);
            std::terminate();
        }
    }

    if (discard_all_callback)
        discard_all_callback(last_log_index);
    return true;
}

void KeeperLogStore::setDiscardAllCallback(std::function<void(uint64_t)> callback)
{
    discard_all_callback = std::move(callback);
}

bool KeeperLogStore::flush()
{
    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.flush();
}

void KeeperLogStore::apply_pack(uint64_t index, nuraft::buffer & pack)
{
    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    changelog.applyEntriesFromBuffer(index, pack);
}

uint64_t KeeperLogStore::size() const
{
    ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.size();
}

void KeeperLogStore::end_of_append_batch(uint64_t /*start_index*/, uint64_t /*count*/)
{
    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    changelog.flushAsync();
}

nuraft::ptr<nuraft::log_entry> KeeperLogStore::getLatestConfigChange() const
{
    ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.getLatestConfigChange();
}

bool KeeperLogStore::flushChangelogAndShutdown()
{
    {
        ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
        if (changelog.isInitialized())
            changelog.flush();
        changelog.shutdownWriteThreads();
    }

    /// The append completion thread calls into NuRaft, which reads this log store, so it is joined without `changelog_lock`.
    TSA_SUPPRESS_WARNING_FOR_WRITE(changelog).shutdownAppendCompletionThread();

    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    changelog.shutdown();
    return true;
}

uint64_t KeeperLogStore::last_durable_index()
{
    ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.lastDurableIndex();
}

void KeeperLogStore::waitAllLogsDurable()
{
    /// Uses only the durability state of `Changelog`, which has its own mutex. Without `changelog_lock`,
    /// other threads can append and request the flush during the wait.
    TSA_SUPPRESS_WARNING_FOR_WRITE(changelog).waitAllLogsDurable();
}

void KeeperLogStore::setRaftServer(const nuraft::ptr<nuraft::raft_server> & raft_server)
{
    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    changelog.setRaftServer(raft_server);
}

void KeeperLogStore::getKeeperLogInfo(KeeperLogInfo & log_info) const
{
    ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    changelog.getKeeperLogInfo(log_info);
}

std::vector<KeeperChangelogStatus> KeeperLogStore::getChangelogsStatus() const
{
    ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.getChangelogsStatus();
}

size_t KeeperLogStore::getReaderDecodedBytesForTests(int32_t reader_id) const
{
    ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.getReaderDecodedBytesForTests(reader_id);
}

bool KeeperLogStore::hasCommitReaderForTests() const
{
    ProfiledSharedLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    return changelog.hasCommitReaderForTests();
}

void KeeperLogStore::setForceSerialStartupReadForTesting(bool value)
{
    ProfiledExclusiveLock lock(changelog_lock, ProfileEvents::KeeperChangelogLockWaitMicroseconds);
    changelog.setForceSerialStartupReadForTesting(value);
}

}
