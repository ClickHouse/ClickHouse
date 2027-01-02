#include "config.h"

#include <Interpreters/TransactionLog.h>

#include <algorithm>
#include <limits>

#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/defines.h>
#include <base/scope_guard.h>
#include <base/sort.h>
#include <fmt/ranges.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/noexcept_scope.h>
#include <Common/iota.h>
#include <Common/timespanFromSeconds.h>

namespace CurrentMetrics
{
    extern const Metric TransactionLatestSnapshot;
    extern const Metric TransactionWatermark;
    extern const Metric TransactionWatermarkLag;
    extern const Metric TransactionLogEntries;
}

namespace ProfileEvents
{
    extern const Event TransactionLogLoadMicroseconds;
    extern const Event TransactionLogLoads;
    extern const Event TransactionLogLoadedEntries;
    extern const Event TransactionWaitCSNLoaded;
    extern const Event TransactionWaitCSNLoadedMicroseconds;
    extern const Event TransactionWaitWatermark;
    extern const Event TransactionWaitWatermarkMicroseconds;
}

namespace DB
{

/// Only `SharedMergeTree` tables are stamped, so only a Cloud build holds the watermark for the tables of a CSN entry.
static constexpr bool hold_watermark_for_affected_tables = CLICKHOUSE_CLOUD;

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char transaction_log_pause_before_loading_entries[];
    extern const char tx_log_abort_cleanup_multi[];
}

TransactionLog::TransactionLog(
    const String & zookeeper_path_,
    const TransactionSession & session_,
    const std::atomic_bool & stop_flag_,
    size_t csn_log_retention_,
    Int64 stamp_cleanup_interval_seconds_,
    size_t prune_probe_batch_size_,
    size_t load_batch_size_,
    UInt64 log_gap_check_interval_seconds_,
    LoggerPtr log_)
    : zookeeper_path_log(zookeeper_path_ + "/log")
    , zookeeper_path_tables(zookeeper_path_ + "/tables")
    , zookeeper_path_tables_stamp(zookeeper_path_ + "/tables/stamp_csn")
    , zookeeper_path_tables_processed(zookeeper_path_ + "/tables/processed_csn")
    , session(session_)
    , stop_flag(stop_flag_)
    , csn_log_retention(csn_log_retention_)
    , stamp_cleanup_interval_seconds(stamp_cleanup_interval_seconds_)
    , prune_probe_batch_size(prune_probe_batch_size_)
    , load_batch_size(load_batch_size_)
    , log_gap_check_interval(std::chrono::seconds(log_gap_check_interval_seconds_))
    , log(std::move(log_))
{
}

void TransactionLog::notifyUpdated()
{
    log_updated_event->set();
    notifySnapshotWaiters();
}

void TransactionLog::notifySnapshotWaiters()
{
    /// Under the mutex, so a waiter cannot miss the notify.
    std::lock_guard lock{latest_snapshot_mutex};
    latest_snapshot_changed.notify_all();
}

void TransactionLog::initLogRoot(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::initLogRoot");
    {
        std::lock_guard lock{mutex};
        chassert(tid_to_csn.empty());
        chassert(last_loaded_csn == Tx::UnknownCSN);
    }

    /// No fresh CSN at startup: `session_node_version` in the TID already keeps TIDs of a
    /// previous run apart.
    if (zookeeper->exists(zookeeper_path_log))
        return;

    zookeeper->createAncestors(zookeeper_path_log);
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path_log, "", zkutil::CreateMode::Persistent));

    /// Fast-forward sequential counter to skip reserved CSNs
    for (size_t i = 0; i <= Tx::MaxReservedCSN; ++i)
        ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path_log + "/csn-", "", zkutil::CreateMode::PersistentSequential));
    Coordination::Responses res;
    auto code = zookeeper->tryMulti(ops, res);
    /// A peer created `/log` first.
    if (code != Coordination::Error::ZNODEEXISTS)
        zkutil::KeeperMultiException::check(code, ops, res);
}

void TransactionLog::initTableNodes(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::initTableNodes");
    zookeeper->createAncestors(zookeeper_path_tables_stamp + "/");
    zookeeper->createAncestors(zookeeper_path_tables_processed + "/");
}

void TransactionLog::waitForUpdate(size_t milliseconds)
{
    log_updated_event->tryWait(toPocoMilliseconds(milliseconds));
}

CSN TransactionLog::lookupGapCSN(const TIDHash & tid_hash) const
{
    std::lock_guard lock{gap_csn_cache_mutex};
    auto it = gap_csn_cache.find(tid_hash);
    return it == gap_csn_cache.end() ? Tx::UnknownCSN : it->second;
}

void TransactionLog::restoreOwnTailPtr(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::restoreOwnTailPtr");
    /// Do NOT seed `global_tail_ptr` here; it is computed from the live replica set.
    String own_tail_str;
    if (zookeeper->tryGet(session.replicaTailPtrPath(), own_tail_str))
        tail_ptr.store(Tx::deserializeCSN(own_tail_str));
}

void TransactionLog::publishSnapshot(CSN csn)
{
    latest_snapshot = csn;
    notifySnapshotWaiters();
    /// The watermark includes `latest_snapshot`.
    stamp_advanced.notify_all();

    /// CSNs up to `csn` are in `tid_to_csn` now.
    std::lock_guard lock{gap_csn_cache_mutex};
    std::erase_if(gap_csn_cache, [csn](const auto & kv) { return kv.second <= csn; });
}

void TransactionLog::rememberCommittedCSN(const TIDHash & tid_hash, CSN csn)
{
    if (csn <= latest_snapshot.load())
        return;
    std::lock_guard lock{gap_csn_cache_mutex};
    gap_csn_cache[tid_hash] = csn;
}

void TransactionLog::assertLoaded() const
{
    std::lock_guard lock{mutex};
    chassert(last_loaded_csn != Tx::UnknownCSN);
    chassert(latest_snapshot == last_loaded_csn);
}

bool TransactionLog::stampCleanupDue()
{
    auto now = std::chrono::steady_clock::now();
    if (now - last_stamp_cleanup_time < std::chrono::seconds(stamp_cleanup_interval_seconds))
        return false;
    last_stamp_cleanup_time = now;
    return true;
}

bool TransactionLog::stampOrphanPruneDue()
{
    auto now = std::chrono::steady_clock::now();
    if (now - last_stamp_orphan_prune_time < std::chrono::seconds(stamp_cleanup_interval_seconds))
        return false;
    last_stamp_orphan_prune_time = now;
    return true;
}

String TransactionLog::tableLastCommittedTidPath(Int64 cross_replica_id) const { return zkutil::joinZooKeeperPath(zookeeper_path_tables_stamp, std::to_string(cross_replica_id)); }

String TransactionLog::tableProcessedCSNPath(Int64 cross_replica_id) const { return zkutil::joinZooKeeperPath(zookeeper_path_tables_processed, std::to_string(cross_replica_id)); }

void TransactionLog::forgetDroppedTable(const zkutil::ZooKeeperPtr & zookeeper, Int64 cross_replica_id)
{
    /// `try_remove=true` lets either znode be already absent without rolling
    /// back the Multi. On any other failure (hardware error, etc.) the
    /// orphan sweep is the fallback — log and proceed with the in-memory
    /// cleanup so the floor on this replica advances regardless.
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeRemoveRequest(tableLastCommittedTidPath(cross_replica_id), -1, /*try_remove=*/true));
    ops.emplace_back(zkutil::makeRemoveRequest(tableProcessedCSNPath(cross_replica_id), -1, /*try_remove=*/true));
    Coordination::Responses responses;
    const auto code = zookeeper->tryMultiNoThrow(ops, responses);
    if (code != Coordination::Error::ZOK)
        LOG_WARNING(log, "forgetDroppedTable: Multi for cross_replica_id={} failed ({}); orphan sweep will retry",
            cross_replica_id, code);

    std::lock_guard lock{mutex};
    table_affected_csns.erase(cross_replica_id);
    table_stamp_csns.erase(cross_replica_id);
    table_processed_csns.erase(cross_replica_id);
}

void TransactionLog::cleanupOrphanStampZnodes(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::cleanupOrphanStampZnodes");
    const auto & zk = zookeeper;
    auto responses = zk->tryGetChildren(
        std::vector<std::string>{zookeeper_path_tables_stamp, zookeeper_path_tables_processed},
        Coordination::ListRequestType::ALL,
        /*with_stat=*/true,
        /*with_data=*/true);
    const auto & stamp_list = responses[0];
    const auto & processed_list = responses[1];
    if (stamp_list.error == Coordination::Error::ZNONODE)
        return;
    if (stamp_list.error != Coordination::Error::ZOK)
    {
        LOG_WARNING(log, "Stamp cleanup: failed to list children of {} ({})", zookeeper_path_tables_stamp, stamp_list.error);
        return;
    }

    struct StampOrphan { String stamp_path; Int32 stamp_version; Int64 cross_replica_id; String zk_path; bool path_exists; Int64 current_czxid; };
    std::vector<StampOrphan> stamp_orphans;
    std::unordered_set<Int64> alive_stamp_ids;
    alive_stamp_ids.reserve(stamp_list.names.size());

    for (size_t i = 0; i < stamp_list.names.size(); ++i)
    {
        const String & child = stamp_list.names[i];
        Int64 stamp_cross_replica_id = 0;
        if (!tryParse(stamp_cross_replica_id, child))
        {
            LOG_WARNING(log, "Stamp cleanup: unparsable child {} in {}", child, zookeeper_path_tables_stamp);
            continue;
        }
        alive_stamp_ids.insert(stamp_cross_replica_id);

        const Tx::StampData parsed = Tx::StampData::deserialize(stamp_list.data[i]);
        if (parsed.zk_path.empty())
            continue;

        Coordination::Stat path_stat;
        const bool path_exists = zk->exists(parsed.zk_path, &path_stat);
        const bool orphan = !path_exists || path_stat.czxid != stamp_cross_replica_id;
        if (!orphan)
            continue;

        stamp_orphans.push_back({
            zkutil::joinZooKeeperPath(zookeeper_path_tables_stamp, child),
            stamp_list.stats[i].version,
            stamp_cross_replica_id,
            parsed.zk_path,
            path_exists,
            path_exists ? path_stat.czxid : -1,
        });
    }

    /// A peer can write `processed_csn/<id>` after `stamp_csn/<id>` was removed. Remove those too.
    std::vector<Int64> processed_orphans;
    if (processed_list.error == Coordination::Error::ZOK)
    {
        for (const auto & child : processed_list.names)
        {
            Int64 id = 0;
            if (!tryParse(id, child))
                continue;
            if (alive_stamp_ids.contains(id))
                continue;
            processed_orphans.push_back(id);
        }
    }
    else if (processed_list.error != Coordination::Error::ZNONODE)
    {
        LOG_DEBUG(log, "Stamp cleanup: failed to list children of {} ({}); skipping orphan processed_csn sweep this pass",
            zookeeper_path_tables_processed, processed_list.error);
    }

    if (stamp_orphans.empty() && processed_orphans.empty())
        return;

    constexpr size_t MAX_ORPHANS_PER_MULTI = 50;
    size_t stamp_idx = 0;
    size_t processed_idx = 0;
    size_t submitted_stamps = 0;
    size_t submitted_processed_only = 0;
    while (stamp_idx < stamp_orphans.size() || processed_idx < processed_orphans.size())
    {
        Coordination::Requests ops;
        size_t added = 0;
        for (; stamp_idx < stamp_orphans.size() && added < MAX_ORPHANS_PER_MULTI; ++stamp_idx, ++added)
        {
            const auto & o = stamp_orphans[stamp_idx];
            ops.emplace_back(zkutil::makeRemoveRequest(o.stamp_path, o.stamp_version, /*try_remove=*/true));
            ops.emplace_back(zkutil::makeRemoveRequest(
                tableProcessedCSNPath(o.cross_replica_id), -1, /*try_remove=*/true));
            ++submitted_stamps;
            LOG_DEBUG(log, "Stamp cleanup: scheduling orphan stamp {} (zk_path={}, path_exists={}, current_czxid={})",
                o.stamp_path, o.zk_path, o.path_exists, o.current_czxid);
        }
        for (; processed_idx < processed_orphans.size() && added < MAX_ORPHANS_PER_MULTI; ++processed_idx, ++added)
        {
            ops.emplace_back(zkutil::makeRemoveRequest(
                tableProcessedCSNPath(processed_orphans[processed_idx]), -1, /*try_remove=*/true));
            ++submitted_processed_only;
        }

        Coordination::Responses resp;
        const auto err = zk->tryMulti(ops, resp);
        if (err != Coordination::Error::ZOK)
            LOG_WARNING(log, "Stamp cleanup Multi failed ({} ops): {}; will retry next pass", ops.size(), err);
    }

    if (submitted_stamps > 0 || submitted_processed_only > 0)
        LOG_INFO(log, "Stamp cleanup: submitted removal of {} stamp orphan(s) and {} stamp-less processed_csn orphan(s)",
            submitted_stamps, submitted_processed_only);
}

void TransactionLog::pruneInMemoryStampOrphans(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::pruneInMemoryStampOrphans");
    Strings children;
    auto err = zookeeper->tryGetChildren(zookeeper_path_tables_stamp, children);
    if (err == Coordination::Error::ZNONODE)
        children.clear(); /// No `stamp_csn/<id>` znode exists, so every entry is an orphan.
    else if (err != Coordination::Error::ZOK)
    {
        LOG_DEBUG(log, "Stamp orphan prune: failed to list {} ({}); will retry next pass", zookeeper_path_tables_stamp, err);
        return;
    }

    std::unordered_set<Int64> alive_ids;
    alive_ids.reserve(children.size());
    for (const auto & child : children)
    {
        Int64 id = 0;
        if (tryParse(id, child))
            alive_ids.insert(id);
    }

    std::vector<Int64> pruned_ids;
    std::vector<Int64> pruned_stamp_only_ids;
    std::lock_guard lock{mutex};
    for (auto it = table_affected_csns.begin(); it != table_affected_csns.end();)
    {
        if (alive_ids.contains(it->first))
        {
            ++it;
            continue;
        }
        pruned_ids.push_back(it->first);
        table_stamp_csns.erase(it->first);
        table_processed_csns.erase(it->first);
        it = table_affected_csns.erase(it);
    }
    /// The entries below hold nothing back. Clear them to keep the maps consistent.
    for (auto it = table_stamp_csns.begin(); it != table_stamp_csns.end();)
    {
        if (alive_ids.contains(it->first))
        {
            ++it;
        }
        else
        {
            pruned_stamp_only_ids.push_back(it->first);
            it = table_stamp_csns.erase(it);
        }
    }
    for (auto it = table_processed_csns.begin(); it != table_processed_csns.end();)
    {
        if (alive_ids.contains(it->first))
            ++it;
        else
            it = table_processed_csns.erase(it);
    }

    if (!pruned_ids.empty())
        LOG_INFO(log, "Stamp orphan prune: cleared {} in-memory blocker(s) for tables no longer in {}: cross_replica_ids=[{}]",
            pruned_ids.size(), zookeeper_path_tables, fmt::join(pruned_ids, ", "));
    if (!pruned_stamp_only_ids.empty())
        LOG_DEBUG(log, "Stamp orphan prune: cleared {} stamp-only entries: cross_replica_ids=[{}]",
            pruned_stamp_only_ids.size(), fmt::join(pruned_stamp_only_ids, ", "));
}

std::optional<CSN> TransactionLog::loadEntries(const zkutil::ZooKeeperPtr & zookeeper, Strings::const_iterator beg, Strings::const_iterator end)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::loadEntries");
    size_t entries_count = std::distance(beg, end);
    if (!entries_count)
        return {};

    std::vector<std::string> entry_paths;
    entry_paths.reserve(entries_count);
    for (auto it = beg; it != end; ++it)
        entry_paths.emplace_back(zkutil::joinZooKeeperPath(zookeeper_path_log, *it));

    auto entries = zookeeper->get(entry_paths);

    Strings names(beg, end);
    Strings data;
    data.reserve(entries_count);
    for (size_t i = 0; i < entries_count; ++i)
        data.push_back(entries[i].data);

    return processCSNLogs(names, data);
}

std::optional<CSN> TransactionLog::processCSNLogs(const Strings & names, const Strings & data)
{
    chassert(names.size() == data.size());
    size_t entries_count = names.size();
    if (!entries_count)
        return {};

    const String & last_entry = names.back();
    const CSN last_csn = Tx::deserializeCSN(last_entry);
    LOG_TRACE(log, "Loading {} entries from {}: {}..{}", entries_count, zookeeper_path_log, names.front(), last_entry);

    if (last_csn < TSA_READ_ONE_THREAD(last_loaded_csn))
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The newest entry in {} is {}, below the loaded CSN {}",
            zookeeper_path_log, last_entry, TSA_READ_ONE_THREAD(last_loaded_csn));

    std::vector<std::pair<TIDHash, CSNEntry>> loaded;
    loaded.reserve(entries_count);
    for (size_t i = 0; i < entries_count; ++i)
    {
        CSN csn = Tx::deserializeCSN(names[i]);
        /// Reserved CSNs hold no transaction.
        if (csn <= Tx::MaxReservedCSN)
            continue;
        auto entry_data = Tx::CSNEntryData::deserialize(data[i]);
        const TIDHash tid_hash = entry_data.tid.getHash();
        LOG_TEST(log, "Got entry {} -> {}", entry_data.tid, csn);
        loaded.emplace_back(tid_hash, CSNEntry{csn, std::move(entry_data)});
    }

    NOEXCEPT_SCOPE_STRICT({
        std::lock_guard lock{mutex};
        for (const auto & entry : loaded)
        {
            auto [_, inserted] = tid_to_csn.emplace(entry.first, entry.second);
            if (!inserted)
                continue;

            if (!hold_watermark_for_affected_tables)
                continue;

            /// CSNs must arrive in increasing order per table, or `getGlobalWatermark` is wrong.
            for (const auto & smt_row : entry.second.data.smt)
            {
                auto & csn_set = table_affected_csns[smt_row.cross_replica_id];
                if (!csn_set.empty() && entry.second.csn <= *csn_set.rbegin())
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "table_affected_csns[{}] received CSN {} out of order; existing max is {} (processCSNLogs)",
                        smt_row.cross_replica_id, entry.second.csn, *csn_set.rbegin());
                csn_set.insert(entry.second.csn);
            }
        }
        last_loaded_csn = last_csn;
    });

    return last_csn;
}
std::optional<CSN> TransactionLog::reloadCSNLogs(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::reloadCSNLogs");
    /// `sync` first: a full reload published unconditionally, so a node trailing the leader would
    /// move `latest_snapshot` backwards. Pipelined with the read, so the fence is one round trip.
    Stopwatch watch;
    auto log_sync = zookeeper->asyncSync(zookeeper_path_log);
    auto log_children = zookeeper->asyncTryGetChildren(
        zookeeper_path_log,
        Coordination::ListRequestType::ALL,
        /*with_stat=*/false,
        /*with_data=*/true);
    [[maybe_unused]] const auto log_synced = log_sync.get();
    auto log_resp = log_children.get();
    if (log_resp.error != Coordination::Error::ZOK)
        throw Coordination::Exception::fromMessage(log_resp.error,
            "reloadCSNLogs: failed to list " + zookeeper_path_log);
    chassert(!log_resp.names.empty());

    /// By CSN, not by name (see `serializeCSN`).
    std::vector<CSN> csns(log_resp.names.size());
    for (size_t i = 0; i < log_resp.names.size(); ++i)
        csns[i] = Tx::deserializeCSN(log_resp.names[i]);
    std::vector<size_t> order(log_resp.names.size());
    iota(order.data(), order.size(), size_t{0});
    std::sort(order.begin(), order.end(), [&](size_t a, size_t b) { return csns[a] < csns[b]; });
    Strings sorted_names;
    Strings sorted_data;
    sorted_names.reserve(order.size());
    sorted_data.reserve(order.size());
    for (size_t i : order)
    {
        sorted_names.push_back(std::move(log_resp.names[i]));
        sorted_data.push_back(std::move(log_resp.data[i]));
    }

    auto result = processCSNLogs(sorted_names, sorted_data);
    updateLogEntriesMetric();
    ProfileEvents::increment(ProfileEvents::TransactionLogLoadMicroseconds, watch.elapsedMicroseconds());
    ProfileEvents::increment(ProfileEvents::TransactionLogLoads);
    ProfileEvents::increment(ProfileEvents::TransactionLogLoadedEntries, sorted_names.size());
    return result;
}

void TransactionLog::advanceOwnTailPtr(
    const zkutil::ZooKeeperPtr & zookeeper, CSN oldest_snapshot, CSN oldest_unfinalized_start_csn, size_t unfinalized_count)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::advanceOwnTailPtr");
    /// Runs once per updating-thread iteration.
    const CSN snapshot = latest_snapshot.load();
    const CSN watermark = getGlobalWatermark();
    CurrentMetrics::set(CurrentMetrics::TransactionLatestSnapshot, snapshot);
    CurrentMetrics::set(CurrentMetrics::TransactionWatermark, watermark);
    CurrentMetrics::set(CurrentMetrics::TransactionWatermarkLag, snapshot > watermark ? snapshot - watermark : 0);

    CSN new_tail = std::min({
        oldest_snapshot,
        getGlobalWatermark(),
        oldest_unfinalized_start_csn});
    /// An unfinalized transaction blocks `/log` cleanup on every replica.
    if (unfinalized_count != 0)
        LOG_WARNING(log, "Own tail_ptr is held at {} while {} transaction(s) are unfinalized, {} CSNs behind the "
                         "latest snapshot; cluster-wide CSN log cleanup cannot advance past it",
            new_tail, unfinalized_count, latest_snapshot.load() - new_tail);

    /// Every term above is monotonically non-decreasing, so the floor can only rise or hold.
    CSN old_tail = tail_ptr.load();
    if (new_tail < old_tail)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Own tail_ptr went backwards, from {} to {}", old_tail, new_tail);
    if (new_tail == old_tail)
        return;

    LOG_TRACE(log, "Updating own tail_ptr from {} to {}", old_tail, new_tail);
    auto code = zookeeper->trySet(session.replicaTailPtrPath(), Tx::serializeCSN(new_tail));
    if (code == Coordination::Error::ZNONODE)
        code = zookeeper->tryCreate(session.replicaTailPtrPath(), Tx::serializeCSN(new_tail), zkutil::CreateMode::Persistent);
    if (code != Coordination::Error::ZOK)
    {
        LOG_WARNING(log, "Failed to persist own tail_ptr to Keeper ({}); will retry on next iteration", code);
        return;
    }
    tail_ptr.store(new_tail);
}

void TransactionLog::removeOldEntries(const zkutil::ZooKeeperPtr & zookeeper, const String & lease_path, int64_t lease_czxid)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::removeOldEntries");
    auto global_min_opt = computeGlobalMinTailPtr(zookeeper);
    if (!global_min_opt)
        return;

    /// Also keep CSNs that some table has not processed yet (`processed_csn`).
    refreshTableProcessedCSNsFromKeeper(zookeeper);
    const CSN global_min = std::min(*global_min_opt, getOldestProcessedCSNAcrossTables());

    const CSN prev_global_tail = global_tail_ptr.load();
    if (global_min <= prev_global_tail)
        return;

    const CSN latest_entry_csn = latest_snapshot.load();
    auto removable_list = collectRemovableEntries(global_min, latest_entry_csn);
    if (removable_list.size() <= csn_log_retention)
        return;

    const CleanupPlan plan = computeCleanupPlan(removable_list);
    if (plan.log_removes.empty())
        return;

    /// One Multi for all writes. First op is CheckStat(czxid=my_lease_czxid)
    /// — atomically catches both a delete and a peer's re-create.
    Coordination::Stat lease_check{
        .czxid = lease_czxid,
        .mzxid = -1,
        .ctime = -1,
        .mtime = -1,
        .version = -1,
        .cversion = -1,
        .aversion = -1,
        .ephemeralOwner = -1,
        .dataLength = -1,
        .numChildren = -1,
        .pzxid = -1,
    };
    Coordination::Requests requests;
    requests.emplace_back(zkutil::makeCheckRequest(lease_path, /*version=*/-1, /*not_exists=*/false, std::move(lease_check)));

    for (const CSN csn : plan.log_removes)
    {
        /// Another replica's cleanup may have removed it already.
        requests.emplace_back(zkutil::makeRemoveRequest(
            zookeeper_path_log + "/" + Tx::serializeCSN(csn), -1, /*try_remove=*/true));
    }

    /// Test-only: simulate Multi abort so the next pass retries cleanly.
    fiu_do_on(FailPoints::tx_log_abort_cleanup_multi, { return; });

    Coordination::Responses responses;
    const auto err = zookeeper->tryMulti(requests, responses);
    if (err != Coordination::Error::ZOK)
    {
        /// Diagnostic: pinpoint which op tripped the rollback.
        for (size_t i = 0; i < responses.size() && i < requests.size(); ++i)
        {
            if (responses[i] && responses[i]->error != Coordination::Error::ZOK)
            {
                const String op_path = requests[i] ? requests[i]->getPath() : String("?");
                LOG_WARNING(log,
                    "removeOldEntries Multi op {}/{} failed: {} on path {}",
                    i, requests.size(), responses[i]->error, op_path);
            }
        }
        LOG_WARNING(log,
            "removeOldEntries Multi failed ({} ops): {}; will retry next pass",
            requests.size(), err);
        return;
    }

    evictInMemoryPrefix(removable_list, plan.log_removes.size());

    /// `std::max` keeps the watermark monotonic; a regression would make
    /// `assertTIDIsNotOutdated` accept outdated TIDs.
    global_tail_ptr.store(std::max(prev_global_tail, plan.new_watermark));

    const size_t deferred = removable_list.size() - csn_log_retention - plan.log_removes.size();
    LOG_INFO(log, "removeOldEntries: removed {} entries from /log, watermark {} -> {}, {} deferred to the next pass",
        plan.log_removes.size(), prev_global_tail, global_tail_ptr.load(), deferred);
}

std::vector<CSN> TransactionLog::getLoadedCSNs() const
{
    std::vector<CSN> csns;
    std::lock_guard lock{mutex};
    csns.reserve(tid_to_csn.size());
    for (const auto & [_, entry] : tid_to_csn)
        csns.push_back(entry.csn);
    return csns;
}

void TransactionLog::updateLogEntriesMetric() const
{
    std::lock_guard lock{mutex};
    CurrentMetrics::set(CurrentMetrics::TransactionLogEntries, tid_to_csn.size());
}

void TransactionLog::pruneInMemoryEntriesRemovedFromLog(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::pruneInMemoryEntriesRemovedFromLog");
    SCOPE_EXIT(updateLogEntriesMetric());
    /// `/log` is trimmed from the front: the oldest loaded entry still there is the boundary.
    auto csns = getLoadedCSNs();
    if (csns.empty())
        return;
    auto log_path = [&](CSN csn) { return zkutil::joinZooKeeperPath(zookeeper_path_log, Tx::serializeCSN(csn)); };
    const CSN min_loaded = *std::min_element(csns.begin(), csns.end());
    if (zookeeper->exists(log_path(min_loaded)))
    {
        last_pruned_below = std::max(last_pruned_below, min_loaded);
        return;
    }

    ::sort(csns.begin(), csns.end());
    std::optional<CSN> first_present;
    for (size_t begin = 0; begin < csns.size() && !first_present; begin += prune_probe_batch_size)
    {
        const size_t end = std::min(begin + prune_probe_batch_size, csns.size());
        std::vector<std::string> paths;
        paths.reserve(end - begin);
        for (size_t i = begin; i < end; ++i)
            paths.push_back(log_path(csns[i]));
        auto responses = zookeeper->exists(paths);
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (responses[i].error == Coordination::Error::ZOK)
            {
                first_present = csns[begin + i];
                break;
            }
            if (responses[i].error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(responses[i].error, paths[i]);
        }
    }
    /// None found: every loaded entry was trimmed.
    const CSN min_present = first_present.value_or(csns.back() + 1);

    {
        std::lock_guard lock{mutex};
        for (auto it = tid_to_csn.begin(); it != tid_to_csn.end();)
        {
            if (it->second.csn >= min_present)
            {
                ++it;
                continue;
            }
            /// Unindex `table_affected_csns` in lockstep, as `evictInMemoryPrefix` does.
            for (const auto & smt_row : it->second.data.smt)
            {
                auto map_it = table_affected_csns.find(smt_row.cross_replica_id);
                if (map_it == table_affected_csns.end())
                    continue;
                map_it->second.erase(it->second.csn);
                if (map_it->second.empty())
                    table_affected_csns.erase(map_it);
            }
            it = tid_to_csn.erase(it);
        }
    }

    last_pruned_below = min_present;

    /// A replica without the cleanup lease learns the trim here, for `assertTIDIsNotOutdated`.
    CSN prev = global_tail_ptr.load();
    while (prev < min_present && !global_tail_ptr.compare_exchange_weak(prev, min_present))
        ;
}

std::optional<CSN> TransactionLog::computeGlobalMinTailPtr(const zkutil::ZooKeeperPtr & zookeeper) const
{
    /// One round-trip: list `/replicas` with each child's data inline. The `_session`
    /// payload tells us whether to skip a dead replica; the `_tail_ptr` payload IS the
    /// CSN we need. Replaces 1 list + N×2 per-replica `tryGet` (one per `_session`
    /// plus one per `_tail_ptr`).
    auto responses = zookeeper->tryGetChildren(
        std::vector<std::string>{session.replicasPath()},
        Coordination::ListRequestType::ALL,
        /*with_stat=*/false,
        /*with_data=*/true);
    const auto & list_resp = responses[0];
    if (list_resp.error != Coordination::Error::ZOK)
        return std::nullopt;

    /// Classify by `_session`: dead replicas (data == "DEAD") are excluded so a crashed
    /// node doesn't freeze GC; live replicas must each contribute a `_tail_ptr` below.
    std::unordered_set<UUID> dead_replicas;
    std::unordered_set<UUID> live_replicas;
    static constexpr size_t UUID_LEN = 36;
    for (size_t i = 0; i < list_resp.names.size(); ++i)
    {
        const String & child = list_resp.names[i];
        if (child.size() < UUID_LEN + 1)
            continue;
        std::string_view suffix = std::string_view(child).substr(UUID_LEN);
        if (suffix != "_session")
            continue;
        UUID rid;
        try
        {
            rid = parseFromString<UUID>(child.substr(0, UUID_LEN));
        }
        catch (...)
        {
            LOG_WARNING(log, "Skipping unexpected Keeper child '{}' under {} (unparsable UUID prefix)",
                child, session.replicasPath());
            continue;
        }
        if (list_resp.data[i] == "DEAD")
            dead_replicas.insert(rid);
        else
            live_replicas.insert(rid);
    }

    /// Fold each live replica's `_tail_ptr` into `global_min`. Defer on empty data:
    /// GC would otherwise prune past what that replica still needs.
    CSN global_min = latest_snapshot.load();
    std::unordered_set<UUID> live_replicas_with_tail_ptr;
    for (size_t i = 0; i < list_resp.names.size(); ++i)
    {
        const String & child = list_resp.names[i];
        if (!child.ends_with("_tail_ptr"))
            continue;
        if (child.size() < UUID_LEN + 1)
            continue;

        UUID rid;
        try { rid = parseFromString<UUID>(child.substr(0, UUID_LEN)); }
        catch (...)
        {
            LOG_WARNING(log, "Skipping unexpected Keeper child '{}' under {} (unparsable UUID prefix)",
                child, session.replicasPath());
            continue;
        }

        if (dead_replicas.contains(rid))
            continue;

        if (list_resp.data[i].empty())
        {
            LOG_WARNING(log, "Replica {} has empty `_tail_ptr` — deferring cluster log cleanup to next pass", rid);
            return std::nullopt;
        }
        global_min = std::min(global_min, Tx::deserializeCSN(list_resp.data[i]));
        live_replicas_with_tail_ptr.insert(rid);
    }

    /// Defer if any live replica is missing `_tail_ptr` (init race or operator interference).
    for (const UUID & rid : live_replicas)
    {
        if (!live_replicas_with_tail_ptr.contains(rid))
        {
            LOG_WARNING(log, "Live replica {} has no `_tail_ptr` znode — deferring cluster log cleanup", rid);
            return std::nullopt;
        }
    }

    /// Do NOT advance `global_tail_ptr` here. The watermark moves at the end of the
    /// orchestrator, once we know which CSNs we actually removed.
    /// Advancing up front would stall: any failure below would return early with the
    /// watermark already advanced, and the next pass would short-circuit here.
    if (global_min <= global_tail_ptr.load())
        return std::nullopt;
    return global_min;
}

std::vector<TransactionLog::RemovableEntry>
TransactionLog::collectRemovableEntries(CSN global_min, CSN latest_entry_csn)
{
    std::vector<std::pair<TIDHash, CSNEntry>> sorted;
    {
        std::lock_guard lock{mutex};
        /// Only entries below the floor can be removed.
        for (const auto & kv : tid_to_csn)
            if (kv.second.csn < global_min)
                sorted.push_back(kv);
    }
    std::sort(sorted.begin(), sorted.end(),
        [](const auto & a, const auto & b) { return a.second.csn < b.second.csn; });

    std::vector<RemovableEntry> removable_list;
    std::string_view stop_reason;
    for (const auto & [hash, entry] : sorted)
    {
        if (global_min <= entry.csn)
        {
            stop_reason = "above_floor";
            break;
        }
        if (entry.csn == latest_entry_csn)
        {
            stop_reason = "is_latest";
            break;
        }

        removable_list.push_back({entry.csn, entry.data.tid, entry.data.replica_id, entry.data.smt, hash});
    }

    LOG_TEST(log, "collectRemovableEntries: global_min={} latest_entry_csn={} tid_to_csn_size={} eligible={} stop_reason={}",
        global_min, latest_entry_csn, sorted.size(), removable_list.size(),
        stop_reason.empty() ? std::string_view{"end_of_list"} : stop_reason);

    return removable_list;
}

TransactionLog::CleanupPlan TransactionLog::computeCleanupPlan(
    const std::vector<RemovableEntry> & removable_list) const
{
    CleanupPlan plan;

    /// Bounded: one Multi carries every removal, and Keeper caps the request size.
    constexpr size_t MAX_LOG_REMOVES_PER_MULTI = 1000;

    if (removable_list.size() <= csn_log_retention)
        return plan;
    const size_t remove_count
        = std::min(removable_list.size() - csn_log_retention, MAX_LOG_REMOVES_PER_MULTI);

    plan.log_removes.reserve(remove_count);
    for (size_t i = 0; i < remove_count; ++i)
        plan.log_removes.push_back(removable_list[i].csn);

    plan.new_watermark = removable_list[remove_count - 1].csn;
    return plan;
}


void TransactionLog::evictInMemoryPrefix(const std::vector<RemovableEntry> & removable_list, size_t log_removed_idx)
{
    std::lock_guard lock{mutex};
    for (size_t i = 0; i < log_removed_idx; ++i)
    {
        auto it = tid_to_csn.find(removable_list[i].hash);
        if (it == tid_to_csn.end())
            continue;
        /// The entry is gone from `/log`: drop it from both maps.
        for (const auto & smt_row : it->second.data.smt)
        {
            auto map_it = table_affected_csns.find(smt_row.cross_replica_id);
            if (map_it == table_affected_csns.end())
                continue;
            map_it->second.erase(it->second.csn);
            if (map_it->second.empty())
                table_affected_csns.erase(map_it);
        }
        tid_to_csn.erase(it);
    }
}

CSN TransactionLog::readLogForward(const zkutil::ZooKeeperPtr & zookeeper, CSN from, Strings & names, Strings & data) const
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::readLogForward");
    CSN next = from;
    while (true)
    {
        if (stop_flag.load())
            throw Exception(ErrorCodes::ABORTED, "The server is shutting down");
        CurrentThread::checkIfNotCancelled();

        std::vector<std::string> paths;
        paths.reserve(load_batch_size);
        for (size_t i = 0; i < load_batch_size; ++i)
            paths.push_back(zkutil::joinZooKeeperPath(zookeeper_path_log, Tx::serializeCSN(next + i)));
        auto responses = zookeeper->tryGet(paths);
        size_t found = 0;
        for (; found < paths.size() && responses[found].error == Coordination::Error::ZOK; ++found)
        {
            names.push_back(Tx::serializeCSN(next + found));
            data.push_back(std::move(responses[found].data));
        }
        next += found;
        if (found == paths.size())
            continue;
        if (responses[found].error != Coordination::Error::ZNONODE)
            throw zkutil::KeeperException::fromPath(responses[found].error, paths[found]);
        return next;
    }
}

std::optional<CSN> TransactionLog::loadNewEntries(const zkutil::ZooKeeperPtr & zookeeper)
{
    FailPointInjection::pauseFailPoint(FailPoints::transaction_log_pause_before_loading_entries);

    auto component_guard = Coordination::setCurrentComponent("TransactionLog::loadNewEntries");
    Stopwatch watch;
    Strings names;
    Strings data;
    const CSN next = readLogForward(zookeeper, TSA_READ_ONE_THREAD(last_loaded_csn) + 1, names, data);

    /// Watch the next entry; if it already exists, wake at once.
    if (zookeeper->exists(zkutil::joinZooKeeperPath(zookeeper_path_log, Tx::serializeCSN(next)), nullptr, log_updated_event))
        log_updated_event->set();

    /// Last: a Keeper error after this would lose the loaded entries.
    auto result = processCSNLogs(names, data);

    ProfileEvents::increment(ProfileEvents::TransactionLogLoadMicroseconds, watch.elapsedMicroseconds());
    ProfileEvents::increment(ProfileEvents::TransactionLogLoads);
    ProfileEvents::increment(ProfileEvents::TransactionLogLoadedEntries, names.size());
    return result;
}

std::optional<CSN> TransactionLog::checkLogGap(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::checkLogGap");
    const auto now = std::chrono::steady_clock::now();
    if (now - last_log_gap_check_time < log_gap_check_interval)
        return {};
    last_log_gap_check_time = now;

    Strings entries_list = zookeeper->getChildren(zookeeper_path_log);

    const CSN last_loaded = TSA_READ_ONE_THREAD(last_loaded_csn);
    auto it = std::partition(entries_list.begin(), entries_list.end(),
        [last_loaded](const String & name) { return Tx::deserializeCSN(name) <= last_loaded; });
    /// `csn-<last + 1>` in the list is a commit made after the reads, not a gap.
    const bool gap = it != entries_list.end()
        && std::none_of(it, entries_list.end(), [last_loaded](const String & name) { return Tx::deserializeCSN(name) == last_loaded + 1; });
    if (!gap)
        return {};

    ::sort(it, entries_list.end(), [](const String & a, const String & b)
        { return Tx::deserializeCSN(a) < Tx::deserializeCSN(b); });
    LOG_ERROR(log, "`/log` has no entry csn-{}, but has {} newer entries from {}: loading them from the listing",
        last_loaded + 1, std::distance(it, entries_list.end()), *it);
    ProfileEvents::increment(ProfileEvents::TransactionLogLoadedEntries, std::distance(it, entries_list.end()));
    return loadEntries(zookeeper, it, entries_list.end());
}

CSN TransactionLog::getLatestSnapshot() const
{
    return latest_snapshot.load();
}

CSN TransactionLog::computeWatermarkForTable(Int64 cross_replica_id) const
{
    const CSN current_horizon = latest_snapshot.load();

    auto affected_it = table_affected_csns.find(cross_replica_id);
    if (affected_it == table_affected_csns.end())
        return current_horizon;

    // A missing `table_stamp_csns` entry counts as 0 — this replica hasn't absorbed any commit on
    // the table, so every affected CSN constrains the walk.
    CSN stamp_csn = 0;
    auto stamp_it = table_stamp_csns.find(cross_replica_id);
    if (stamp_it != table_stamp_csns.end())
        stamp_csn = stamp_it->second;

    // Watermark sits just below the first unabsorbed commit on this table.
    auto blocker = affected_it->second.upper_bound(stamp_csn);
    if (blocker == affected_it->second.end())
        return current_horizon;
    return *blocker - 1;
}

CSN TransactionLog::getGlobalWatermark() const
{
    std::lock_guard lock{mutex};
    CSN min_watermark = latest_snapshot.load();
    for (const auto & [cross_replica_id, _] : table_affected_csns)
        min_watermark = std::min(min_watermark, computeWatermarkForTable(cross_replica_id));
    return min_watermark;
}

void TransactionLog::seedTableStampsFromKeeper(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::seedTableStampsFromKeeper");
    auto responses = zookeeper->tryGetChildren(
        std::vector<std::string>{zookeeper_path_tables_stamp},
        Coordination::ListRequestType::ALL,
        /*with_stat=*/false,
        /*with_data=*/true);
    const auto & list = responses[0];
    if (list.error == Coordination::Error::ZNONODE)
        return;
    if (list.error != Coordination::Error::ZOK)
        throw Coordination::Exception::fromMessage(list.error,
            "seedTableStampsFromKeeper: failed to list " + zookeeper_path_tables_stamp);

    size_t seeded = 0;
    for (size_t i = 0; i < list.names.size(); ++i)
    {
        Int64 cross_replica_id = 0;
        if (!tryParse(cross_replica_id, list.names[i]))
        {
            LOG_WARNING(log, "seedTableStampsFromKeeper: unparsable child {}", list.names[i]);
            continue;
        }

        const TransactionID stamp_tid = Tx::StampData::deserialize(list.data[i]).tid;
        if (stamp_tid == Tx::EmptyTID)
            continue;

        CSN stamp_csn = Tx::NonTransactionalCSN;
        if (stamp_tid != Tx::NonTransactionalTID)
        {
            /// Its commit was trimmed from `/log`, and so were the table's older commits: skipping it changes nothing.
            stamp_csn = lookupCSNInMap(stamp_tid.getHash());
            if (stamp_csn == Tx::UnknownCSN)
                continue;
        }
        updateTableStamp(cross_replica_id, stamp_csn);
        ++seeded;
    }
    if (seeded)
        LOG_DEBUG(log, "Seeded {} per-table stamp(s) from Keeper", seeded);
}

void TransactionLog::updateTableStamp(Int64 cross_replica_id, CSN stamp_csn)
{
    {
        std::lock_guard lock{mutex};
        auto [it, inserted] = table_stamp_csns.emplace(cross_replica_id, stamp_csn);
        /// Never move backwards: an older discovery racing in must not undo a newer one.
        if (!inserted && stamp_csn > it->second)
            it->second = stamp_csn;
        else if (!inserted)
            return;
    }
    stamp_advanced.notify_all();
}

bool TransactionLog::waitForWatermark(CSN csn, UInt64 timeout_ms) const
{
    ProfileEvents::increment(ProfileEvents::TransactionWaitWatermark);
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::TransactionWaitWatermarkMicroseconds);
    static constexpr auto slice = std::chrono::milliseconds(100);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);

    while (!stop_flag)
    {
        if (getGlobalWatermark() >= csn)
            return true;
        if (std::chrono::steady_clock::now() >= deadline)
            return false;
        CurrentThread::checkIfNotCancelled();

        std::unique_lock lock{mutex};
        stamp_advanced.wait_for(lock, slice);
    }
    return false;
}

void TransactionLog::updateTableProcessedCSN(Int64 cross_replica_id, CSN processed_csn)
{
    /// Monotonic update — a racing older fetch must not move the value back.
    std::lock_guard lock{mutex};
    auto [it, inserted] = table_processed_csns.emplace(cross_replica_id, processed_csn);
    if (!inserted && processed_csn > it->second)
        it->second = processed_csn;
}

void TransactionLog::refreshTableProcessedCSNsFromKeeper(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::refreshTableProcessedCSNsFromKeeper");
    auto responses = zookeeper->tryGetChildren(
        std::vector<std::string>{zookeeper_path_tables_processed},
        Coordination::ListRequestType::ALL,
        /*with_stat=*/false,
        /*with_data=*/true);
    const auto & list_resp = responses[0];
    if (list_resp.error == Coordination::Error::ZNONODE)
        return;
    if (list_resp.error != Coordination::Error::ZOK)
    {
        LOG_DEBUG(log, "Failed to list {} ({}); will retry next cleanup cycle", zookeeper_path_tables_processed, list_resp.error);
        return;
    }
    for (size_t i = 0; i < list_resp.names.size(); ++i)
    {
        Int64 cross_replica_id = 0;
        if (!tryParse(cross_replica_id, list_resp.names[i]))
            continue;
        try
        {
            const Tx::ProcessedData parsed = Tx::ProcessedData::deserialize(list_resp.data[i]);
            updateTableProcessedCSN(cross_replica_id, parsed.csn);
        }
        catch (...)
        {
            LOG_WARNING(log, "Failed to deserialize processed_csn data for cross_replica_id={}", cross_replica_id);
        }
    }
}

CSN TransactionLog::getOldestProcessedCSNAcrossTables() const
{
    std::lock_guard lock{mutex};
    CSN floor = latest_snapshot.load();
    for (const auto & [cross_replica_id, affected] : table_affected_csns)
    {
        if (affected.empty())
            continue;
        auto proc_it = table_processed_csns.find(cross_replica_id);
        if (proc_it == table_processed_csns.end())
        {
            floor = std::min(floor, *affected.begin());
            LOG_TRACE(log, "Table {} has no processed_csn yet, pins the log cleanup floor at {}",
                cross_replica_id, *affected.begin());
            continue;
        }
        if (*affected.rbegin() <= proc_it->second)
            continue;
        floor = std::min(floor, proc_it->second + 1);
        LOG_TRACE(log, "Table {} processed up to {} of affected up to {}, pins the log cleanup floor at {}",
            cross_replica_id, proc_it->second, *affected.rbegin(), proc_it->second + 1);
    }
    return floor;
}

bool TransactionLog::waitForCSNLoaded(CSN csn) const
{
    ProfileEvents::increment(ProfileEvents::TransactionWaitCSNLoaded);
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::TransactionWaitCSNLoadedMicroseconds);
    static constexpr auto poll_interval = std::chrono::milliseconds(100);
    const auto loaded_or_stopped = [&] { return csn <= latest_snapshot.load() || stop_flag.load(); };
    while (true)
    {
        {
            std::unique_lock lock{latest_snapshot_mutex};
            latest_snapshot_changed.wait_for(lock, poll_interval, loaded_or_stopped);
        }
        if (csn <= latest_snapshot.load())
            return true;
        if (stop_flag.load() || (CurrentThread::isInitialized() && CurrentThread::get().isQueryCanceled()))
            return false;
    }
}

CSN TransactionLog::lookupCSNInMap(const TIDHash & tid_hash) const
{
    chassert(tid_hash);
    chassert(tid_hash != Tx::EmptyTID.getHash());

    std::lock_guard lock{mutex};
    if (auto it = tid_to_csn.find(tid_hash); it != tid_to_csn.end())
        return it->second.csn;
    return Tx::UnknownCSN;
}

CSN TransactionLog::resolveGapCSNFromKeeper(const GetZooKeeper & get_zookeeper, const TIDHash & tid_hash)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::resolveGapCSNFromKeeper");

    CSN result = Tx::UnknownCSN;

    /// One retry loop around all Keeper access (same policy as `sync()`); re-running the cache
    /// update changes nothing, so a retried iteration just re-writes the same TID -> CSN pairs.
    ZooKeeperRetriesControl retries{
        "TransactionLog::resolveGapCSNFromKeeper", log,
        ZooKeeperRetriesInfo{/*max_retries=*/10, /*initial_backoff_ms=*/100, /*max_backoff_ms=*/5000, /*query_status=*/nullptr}};
    retries.retryLoop([&]
    {
        auto zk = get_zookeeper();

        /// `sync` first: a node that trails the leader reports a committed TID as absent, and this
        /// function turns absence into `RolledBackCSN`. Presence needs no fence - the log only grows.
        /// Sent first, so the reads below are ordered after it.
        auto log_sync = zk->asyncSync(zookeeper_path_log);

        /// The gap is everything newer than what `runUpdatingThread` has absorbed. Entries at or
        /// below `latest_snapshot` are already in `tid_to_csn`, which the fast path checked.
        const CSN snapshot = latest_snapshot.load();
        Strings names;
        Strings data;
        readLogForward(zk, snapshot + 1, names, data);
        [[maybe_unused]] const auto log_synced = log_sync.get();

        result = Tx::UnknownCSN;
        if (!names.empty())
        {
            std::lock_guard lock{gap_csn_cache_mutex};
            /// Drop entries `tid_to_csn` now owns, so the cache stays about the size of the gap.
            std::erase_if(gap_csn_cache, [snapshot](const auto & kv) { return kv.second <= snapshot; });
            for (size_t i = 0; i < names.size(); ++i)
            {
                /// `readLogForward` returns consecutive CSNs.
                const CSN csn = snapshot + 1 + i;
                TIDHash entry_tid_hash = Tx::CSNEntryData::deserialize(data[i]).tid.getHash();
                gap_csn_cache[entry_tid_hash] = csn;
                if (entry_tid_hash == tid_hash)
                    result = csn;
            }
        }

        /// Not committed in the `/log` tail. Check the invalidation list in Keeper directly, so a
        /// TID a peer just invalidated reads as rolled back even before our in-memory copy catches up.
        /// Fenced like the tail read above: it is the other half of the same verdict.
        if (result == Tx::UnknownCSN)
        {
            /// Sync the parent, which always exists - the record we are asking about may not.
            auto invalidation_sync = zk->asyncSync(session.invalidJobsPath());
            auto invalidation_exists
                = zk->asyncTryExistsNoThrow(session.invalidJobsPath() + "/" + toString(tid_hash));
            [[maybe_unused]] const auto invalidation_synced = invalidation_sync.get();
            if (invalidation_exists.get().error == Coordination::Error::ZOK)
                result = Tx::RolledBackCSN;
        }
    });

    /// Nudge `runUpdatingThread` to load these entries into `tid_to_csn` and advance the snapshot.
    log_updated_event->set();
    return result;
}

CSN TransactionLog::sync(const GetZooKeeper & get_zookeeper) const
{
    auto component_guard = Coordination::setCurrentComponent("TransactionLog::sync");

    Strings entries_list;
    ZooKeeperRetriesControl retries{
        "TransactionLog::sync",
        log,
        ZooKeeperRetriesInfo{/*max_retries=*/10, /*initial_backoff_ms=*/100, /*max_backoff_ms=*/5000, /*query_status=*/nullptr}};
    retries.retryLoop([&]
    {
        CurrentThread::checkIfNotCancelled();
        entries_list = get_zookeeper()->getChildren(zookeeper_path_log);
    });

    chassert(!entries_list.empty());
    /// By CSN, not by name (see `serializeCSN`).
    CSN newest_csn = Tx::UnknownCSN;
    for (const auto & name : entries_list)
        newest_csn = std::max(newest_csn, Tx::deserializeCSN(name));
    if (!waitForCSNLoaded(newest_csn))
        CurrentThread::checkIfNotCancelled();
    return newest_csn;
}


}
