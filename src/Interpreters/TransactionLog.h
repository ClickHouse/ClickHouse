#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <optional>
#include <set>
#include <unordered_map>
#include <vector>

#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/TransactionPayloads.h>
#include <Interpreters/TransactionSession.h>
#include <base/types.h>
#include <Common/TransactionID.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/logger_useful.h>

namespace DB
{

/// The CSN log at `/clickhouse/txn/log/csn-<N>` and this replica's in-memory view of it. A commit
/// appends one sequential znode and its number is the CSN; every replica mirrors the log into
/// `tid_to_csn` so `getCSN` answers locally, and the cleanup-lease holder trims the front once
/// every replica's `_tail_ptr` has passed it.
///
/// Owned by `TransactionManager`. Keeper-facing methods take the handle as an argument, because
/// the Manager owns it and its reconnection; the two that retry across a reconnection take a
/// getter instead, so each attempt re-reads the current handle.
class TransactionLog
{
public:
    using GetZooKeeper = std::function<zkutil::ZooKeeperPtr()>;

    TransactionLog(
        const String & zookeeper_path_,
        const TransactionSession & session_,
        const std::atomic_bool & stop_flag_,
        size_t csn_log_retention_,
        Int64 stamp_cleanup_interval_seconds_,
        size_t prune_probe_batch_size_,
        size_t load_batch_size_,
        UInt64 log_gap_check_interval_seconds_,
        LoggerPtr log_);

    const String & logPath() const { return zookeeper_path_log; }
    String tableLastCommittedTidPath(Int64 cross_replica_id) const;
    String tableProcessedCSNPath(Int64 cross_replica_id) const;

    CSN getLatestSnapshot() const;
    CSN getOwnTailPtr() const { return tail_ptr.load(); }
    CSN getGlobalTailPtr() const { return global_tail_ptr.load(); }
    void notifyUpdated();

    void initLogRoot(const zkutil::ZooKeeperPtr & zookeeper);
    /// Parents for the per-table stamp and processed-CSN znodes.
    void initTableNodes(const zkutil::ZooKeeperPtr & zookeeper);
    void restoreOwnTailPtr(const zkutil::ZooKeeperPtr & zookeeper);
    /// Block until a commit or the timeout, so the periodic tasks still run on an idle cluster.
    void waitForUpdate(size_t milliseconds);
    /// Return the newest CSN loaded, or nullopt if nothing was new.
    std::optional<CSN> reloadCSNLogs(const zkutil::ZooKeeperPtr & zookeeper);
    std::optional<CSN> loadNewEntries(const zkutil::ZooKeeperPtr & zookeeper);
    /// Every `log_gap_check_interval`, list `/log` and load the entries after a gap, where `loadNewEntries` stops.
    std::optional<CSN> checkLogGap(const zkutil::ZooKeeperPtr & zookeeper);
    /// Call under the lock `beginTransaction` uses: it pairs this with the local-TID counter, and
    /// an old `start_csn` beside a rewound `local_tid` mints a TID that already exists.
    void publishSnapshot(CSN csn);
    void assertLoaded() const;

    /// Waits for `csn` and everything before it. False if interrupted by shutdown or a cancelled query.
    bool waitForCSNLoaded(CSN csn) const;
    bool waitForWatermark(CSN csn, UInt64 timeout_ms) const;
    CSN sync(const GetZooKeeper & get_zookeeper) const;

    CSN lookupCSNInMap(const TIDHash & tid_hash) const;
    /// A CSN an earlier gap read already resolved. `UnknownCSN` on miss.
    CSN lookupGapCSN(const TIDHash & tid_hash) const;
    /// For our own commit, once its Multi landed: `/log` already holds this pair, so a read right
    /// after `COMMIT` resolves it without Keeper. `publishSnapshot` drops it once `tid_to_csn` has it.
    void rememberCommittedCSN(const TIDHash & tid_hash, CSN csn);
    /// For a TID newer than `latest_snapshot`: read it from Keeper rather than waiting for the
    /// updating thread, which may be blocked on a lock the caller holds.
    CSN resolveGapCSNFromKeeper(const GetZooKeeper & get_zookeeper, const TIDHash & tid_hash);

    /// The snapshot that a new transaction on this replica gets: the CSN just below the oldest commit,
    /// on any table, whose parts this replica has not picked up yet.
    CSN getGlobalWatermark() const;
    /// Restore `table_stamp_csns` from the `stamp_csn/<id>` znodes. Call after the log load and
    /// before the first `advanceOwnTailPtr`. Without it, the watermark after a restart drops to
    /// the first affected CSN - 1, below the persisted `_tail_ptr`.
    void seedTableStampsFromKeeper(const zkutil::ZooKeeperPtr & zookeeper);
    void updateTableStamp(Int64 cross_replica_id, CSN stamp_csn);
    void updateTableProcessedCSN(Int64 cross_replica_id, CSN processed_csn);
    void forgetDroppedTable(const zkutil::ZooKeeperPtr & zookeeper, Int64 cross_replica_id);

    /// The caller supplies the two clamps only it knows; this applies the stamp watermark on top.
    void advanceOwnTailPtr(
        const zkutil::ZooKeeperPtr & zookeeper, CSN oldest_snapshot, CSN oldest_unfinalized_start_csn, size_t unfinalized_count);

    /// Cleanup-lease holder only. `lease_czxid` guards every write, so a lost lease cannot trim.
    void removeOldEntries(const zkutil::ZooKeeperPtr & zookeeper, const String & lease_path, int64_t lease_czxid);
    void cleanupOrphanStampZnodes(const zkutil::ZooKeeperPtr & zookeeper);
    void pruneInMemoryStampOrphans(const zkutil::ZooKeeperPtr & zookeeper);
    bool stampCleanupDue();
    bool stampOrphanPruneDue();

    /// Drop `tid_to_csn` entries whose CSN is already gone from `/log`. Runs on every replica, or
    /// a peer's map grows forever. Prunes by what Keeper no longer holds, never by a floor of our
    /// own: the map has to stay a superset of `/log`.
    void pruneInMemoryEntriesRemovedFromLog(const zkutil::ZooKeeperPtr & zookeeper);
    /// The oldest CSN in `/log` at the last `pruneInMemoryEntriesRemovedFromLog`: every entry below it was
    /// trimmed. `UnknownCSN` before the first read. Updating thread only. Set even when nothing is pruned:
    /// the cleanup-lease holder already evicts what it trims in `removeOldEntries`.
    CSN getOldestLogEntryCSN() const { return last_pruned_below; }

private:
    /// CSNs in `tid_to_csn`, unordered.
    std::vector<CSN> getLoadedCSNs() const;
    /// Set `TransactionLogEntries` from `tid_to_csn`, without listing `/log`.
    void updateLogEntriesMetric() const;
    /// Read `csn-<from>`, `csn-<from + 1>`, ... until the first missing one, and return it. Relies on Keeper
    /// numbering `/log` children without gaps. Throws on shutdown.
    CSN readLogForward(const zkutil::ZooKeeperPtr & zookeeper, CSN from, Strings & names, Strings & data) const;
    std::optional<CSN> loadEntries(const zkutil::ZooKeeperPtr & zookeeper, Strings::const_iterator beg, Strings::const_iterator end);
    std::optional<CSN> processCSNLogs(const Strings & names, const Strings & data);
    std::optional<CSN> computeGlobalMinTailPtr(const zkutil::ZooKeeperPtr & zookeeper) const;
    void notifySnapshotWaiters();
    void refreshTableProcessedCSNsFromKeeper(const zkutil::ZooKeeperPtr & zookeeper);
    /// The lowest CSN `/log` cleanup must keep: the first commit that some table has not processed
    /// yet (`processed_csn + 1`, or its first commit without `processed_csn`).
    /// A table that processed all its commits sets no limit.
    CSN getOldestProcessedCSNAcrossTables() const;
    CSN computeWatermarkForTable(Int64 cross_replica_id) const TSA_REQUIRES(mutex);

    const String zookeeper_path_log;
    const String zookeeper_path_tables;
    const String zookeeper_path_tables_stamp;
    const String zookeeper_path_tables_processed;
    const TransactionSession & session;
    const std::atomic_bool & stop_flag;
    const size_t csn_log_retention;
    const Int64 stamp_cleanup_interval_seconds;
    const size_t prune_probe_batch_size;
    const size_t load_batch_size;
    const std::chrono::seconds log_gap_check_interval;
    LoggerPtr log;

    std::atomic<CSN> latest_snapshot;
    mutable std::mutex latest_snapshot_mutex;
    mutable std::condition_variable latest_snapshot_changed;
    Coordination::EventPtr log_updated_event = std::make_shared<Poco::Event>();

    mutable std::mutex mutex;
    /// Signalled when a `table_stamp_csns` entry grows, which lifts the watermark.
    mutable std::condition_variable stamp_advanced;

    /// `csn` is separate from the payload because the log entry carries it in the znode name.
    struct CSNEntry
    {
        CSN csn{};
        Tx::CSNEntryData data;
    };
    using TIDMap = std::unordered_map<TIDHash, CSNEntry>;
    /// Commit entries only: reserved CSNs are not loaded, so cleanup never trims them.
    TIDMap tid_to_csn TSA_GUARDED_BY(mutex);
    /// Highest CSN absorbed into `tid_to_csn`. A number, not a znode name (see `serializeCSN`).
    CSN last_loaded_csn TSA_GUARDED_BY(mutex) = Tx::UnknownCSN;

    /// Kept out of `tid_to_csn` on purpose: feeding it there would trip the dedup guard in
    /// `loadEntries` and starve `table_affected_csns`. A CSN never changes, so a hit is correct.
    mutable std::mutex gap_csn_cache_mutex;
    std::unordered_map<TIDHash, CSN> gap_csn_cache TSA_GUARDED_BY(gap_csn_cache_mutex);

    /// `cross_replica_id -> CSNs that touched the table`. `std::set` gives `upper_bound` in
    /// O(log N) for the watermark walk. Pruned in lockstep with `tid_to_csn`.
    using TableAffectedCSNs = std::unordered_map<Int64, std::set<CSN>>;
    TableAffectedCSNs table_affected_csns TSA_GUARDED_BY(mutex);
    /// What this replica's local view has absorbed. Missing entry treated as 0.
    using TableStampCSNs = std::unordered_map<Int64, CSN>;
    TableStampCSNs table_stamp_csns TSA_GUARDED_BY(mutex);
    /// What `processPartsUpdate` has reconciled. Holds the cleanup floor below anything unapplied.
    using TableProcessedCSNs = std::unordered_map<Int64, CSN>;
    TableProcessedCSNs table_processed_csns TSA_GUARDED_BY(mutex);

    /// One entry eligible for removal from `/log`: below `global_min`, and all its SMT mutations
    /// CSN-stamped.
    struct RemovableEntry
    {
        CSN csn = Tx::UnknownCSN;
        TransactionID tid;
        UUID replica_id;
        std::vector<MergeTreeTransaction::AffectedSMTTable> smt;
        TIDHash hash = 0;
    };

    /// One cleanup pass's Keeper writes, batched into a single Multi and built offline from a
    /// read-only snapshot.
    struct CleanupPlan
    {
        std::vector<CSN> log_removes;
        CSN new_watermark = Tx::UnknownCSN;
    };

    /// Returns the entries that `/log` cleanup can remove, oldest first. Stops at the first entry that
    /// must stay: its CSN is `>= global_min`, or it is the last commit (`latest_entry_csn`).
    /// Remove only from the oldest end: other replicas take the oldest entry left in `/log` as the trim point.
    std::vector<RemovableEntry> collectRemovableEntries(CSN global_min, CSN latest_entry_csn);
    /// Keeps the newest `csn_log_retention` entries; emits removes for the older rest.
    CleanupPlan computeCleanupPlan(const std::vector<RemovableEntry> & removable_list) const;
    /// Drop the in-memory entries matching the prefix the Multi just removed, and no more, so the
    /// mirror stays consistent with Keeper.
    void evictInMemoryPrefix(const std::vector<RemovableEntry> & removable_list, size_t log_removed_idx);

    std::atomic<CSN> tail_ptr = Tx::UnknownCSN;
    /// min(`tail_ptr`) over live replicas — what cleanup may trim below.
    std::atomic<CSN> global_tail_ptr = Tx::UnknownCSN;
    CSN last_pruned_below = Tx::UnknownCSN;

    /// Updating thread only.
    std::chrono::steady_clock::time_point last_log_gap_check_time{};
    std::chrono::steady_clock::time_point last_stamp_cleanup_time{};
    std::chrono::steady_clock::time_point last_stamp_orphan_prune_time{};
};

}
