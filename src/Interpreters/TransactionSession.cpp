#include <Interpreters/TransactionSession.h>

#include <algorithm>
#include <chrono>
#include <span>

#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>

namespace ProfileEvents
{
    extern const Event TransactionTIDsInvalidated;
    extern const Event TransactionDeadReplicasMarked;
}

namespace fs = std::filesystem;

namespace DB
{

namespace FailPoints
{
extern const char transaction_skip_store_pending_invalid_tids[];
}

namespace
{
    /// Steady clock: a wall clock stepping backwards would stall dead-replica detection.
    Int64 monotonicNowMs()
    {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
    }

    struct ReplicaScan
    {
        struct SessionState
        {
            ZooKeeperNodeVersion session_version;
            bool already_marked_dead = false;
        };
        std::unordered_set<UUID> seen_active;
        std::unordered_map<UUID, SessionState> session_states;
    };

    ReplicaScan parseSessionState(
        const Coordination::ListResponse & list_resp, const String & parent_path, const LoggerPtr & log)
    {
        ReplicaScan scan;
        for (size_t i = 0; i < list_resp.names.size(); ++i)
        {
            const String & child = list_resp.names[i];
            static constexpr size_t UUID_LEN = 36;
            if (child.size() < UUID_LEN + 1)
                continue;

            UUID replica_id;
            try { replica_id = parseFromString<UUID>(child.substr(0, UUID_LEN)); }
            catch (...)
            {
                LOG_WARNING(log, "Skipping unexpected Keeper child '{}' under {} (unparsable UUID prefix)", child, parent_path);
                continue;
            }

            const std::string_view suffix = std::string_view(child).substr(UUID_LEN);
            if (suffix == "_active")
                scan.seen_active.insert(replica_id);
            else if (suffix == "_session")
                scan.session_states[replica_id] = {ZooKeeperNodeVersion(list_resp.stats[i].version), list_resp.data[i] == "DEAD"};
        }
        return scan;
    }

    constexpr UInt64 INVALID_TID_RECORD_FORMAT_V1 = 1;

    /// `<format> <tid>[ <reason>]`. The reason is never parsed back.
    String serializeInvalidTidRecord(const TransactionID & tid, const String & reason = {})
    {
        WriteBufferFromOwnString buf;
        writeText(INVALID_TID_RECORD_FORMAT_V1, buf);
        writeChar(' ', buf);
        TransactionID::write(tid, buf);
        if (!reason.empty())
        {
            writeChar(' ', buf);
            writeString(reason, buf);
        }
        return buf.str();
    }

    std::optional<TransactionID> parseInvalidTidRecord(const String & data)
    {
        try
        {
            ReadBufferFromString buf{data};
            UInt64 version = 0;
            readText(version, buf);
            if (version != INVALID_TID_RECORD_FORMAT_V1)
                return std::nullopt;
            assertChar(' ', buf);
            return TransactionID::read(buf);
        }
        catch (...)
        {
            /// Skip a malformed record rather than abort cleanup.
            tryLogCurrentException(
                getLogger("TransactionSession"),
                fmt::format("Failed to parse invalid_tid record, content: '{}'", data));
            return std::nullopt;
        }
    }

    /// `Tx::MainJobId` (0) maps to the plain TID hash, so a whole-transaction key reads exactly like
    /// a TID hash; a non-zero job mixes in the job to get a key of its own.
    TIDHash invalidationKey(TIDHash tid_hash, JobId job_id)
    {
        if (job_id == Tx::MainJobId)
            return tid_hash;
        SipHash hash;
        hash.update(tid_hash);
        hash.update(job_id);
        return hash.get64();
    }

    /// Names of the records in `list` whose owner session moved past their TID, at most `max_records`.
    /// `owner_sessions` has the `_session` version of each known replica.
    Strings collectEvictableJobRecords(
        const Coordination::ListResponse & list, const std::unordered_map<UUID, ZooKeeperNodeVersion> & owner_sessions, size_t max_records)
    {
        Strings names;
        if (list.error != Coordination::Error::ZOK)
            return names;

        for (size_t i = 0; i < list.names.size() && names.size() < max_records; ++i)
        {
            const auto tid = parseInvalidTidRecord(list.data[i]);
            if (!tid)
                continue;

            auto it = owner_sessions.find(tid->host_id);
            if (it == owner_sessions.end())
                continue; /// Owning replica unknown — can't prove the record redundant, so keep it.

            if (ZooKeeperNodeVersion{tid->session_node_version} < it->second)
                names.push_back(list.names[i]);
        }
        return names;
    }

    size_t removeJobRecords(
        zkutil::ZooKeeper & zookeeper,
        const String & invalid_jobs_path,
        const String & succeeded_jobs_path,
        const Strings & invalid_job_keys,
        const Strings & succeeded_job_keys,
        std::vector<TIDHash> & removed_invalid_keys,
        const LoggerPtr & log)
    {
        Coordination::Requests ops;
        for (const String & name : invalid_job_keys)
            ops.push_back(zkutil::makeRemoveRequest(invalid_jobs_path + "/" + name, -1, /*try_remove=*/true));
        for (const String & name : succeeded_job_keys)
            ops.push_back(zkutil::makeRemoveRequest(succeeded_jobs_path + "/" + name, -1, /*try_remove=*/true));

        size_t removed = 0;
        for (size_t begin = 0; begin < ops.size(); begin += zkutil::MULTI_BATCH_SIZE)
        {
            const size_t end = std::min(ops.size(), begin + zkutil::MULTI_BATCH_SIZE);
            const Coordination::Requests batch(ops.begin() + begin, ops.begin() + end);
            Coordination::Responses responses;
            const Coordination::Error code = zookeeper.tryMulti(batch, responses);
            if (code != Coordination::Error::ZOK)
            {
                LOG_WARNING(log, "Failed to remove {} job records ({})", end - begin, Coordination::toString(code));
                continue;
            }
            removed += end - begin;
            for (size_t i = begin; i < std::min(end, invalid_job_keys.size()); ++i)
                removed_invalid_keys.push_back(parseFromString<TIDHash>(invalid_job_keys[i]));
        }
        return removed;
    }
}

TransactionSession::TransactionSession(
    String replicas_path_,
    String invalid_jobs_path_,
    String succeeded_jobs_path_,
    UUID my_replica_id_,
    Int64 dead_replica_threshold_ms_,
    LoggerPtr log_)
    : replicas_path(std::move(replicas_path_))
    , invalid_jobs_path(std::move(invalid_jobs_path_))
    , succeeded_jobs_path(std::move(succeeded_jobs_path_))
    , my_replica_id(my_replica_id_)
    , dead_replica_threshold_ms(dead_replica_threshold_ms_)
    , log(std::move(log_))
{
}

/// These are ZooKeeper paths, not filesystem paths: they are always separated by `/`, and
/// `replicas_path` is itself built by plain concatenation (see `TransactionManager`). Joining them
/// with `std::filesystem::path` would use the platform's preferred separator - a backslash on
/// Windows - and would not even convert back to `String` there, because `path::string_type` is
/// `std::wstring`.
String TransactionSession::replicaTailPtrPath() const { return replicas_path + "/" + toString(my_replica_id) + "_tail_ptr"; }
String TransactionSession::replicaActivePath() const  { return replicas_path + "/" + toString(my_replica_id) + "_active"; }
String TransactionSession::replicaSessionPath() const { return replicas_path + "/" + toString(my_replica_id) + "_session"; }

String TransactionSession::replicaTailPtrPath(const UUID & id) const { return replicas_path + "/" + toString(id) + "_tail_ptr"; }
String TransactionSession::replicaActivePath(const UUID & id) const  { return replicas_path + "/" + toString(id) + "_active"; }
String TransactionSession::replicaSessionPath(const UUID & id) const { return replicas_path + "/" + toString(id) + "_session"; }

void TransactionSession::initSessionNode(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::initSessionNode");
    zookeeper->createAncestors(replicas_path + "/");

    /// Overwrite unconditionally and read the version back from the write. A guarded write would
    /// race `markDeadReplicas`, and `ZBADVERSION` here lands before `_active` exists, so nothing
    /// would repair it.
    zookeeper->createIfNotExists(replicaSessionPath(), toString(my_replica_id));
    Coordination::Stat stat;
    zookeeper->set(replicaSessionPath(), toString(my_replica_id), -1, &stat);
    session_node_version.store(ZooKeeperNodeVersion(stat.version));
}

void TransactionSession::initJobStatusNodes(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::initJobStatusNodes");
    zookeeper->createAncestors(invalid_jobs_path + "/");
    zookeeper->createAncestors(succeeded_jobs_path + "/");
}

void TransactionSession::createActiveNode(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::createActiveNode");
    /// A session that is not reaped yet still owns its node, and a bare create would fail with
    /// `ZNODEEXISTS`. The replica UUID is ours, so we are the rightful owner.
    if (zookeeper->tryRemove(replicaActivePath()) == Coordination::Error::ZOK)
        LOG_DEBUG(log, "Removed a stale _active node at {}", replicaActivePath());
    releaseActiveNode();
    active_node_zookeeper = zookeeper;
    active_node_holder = zkutil::EphemeralNodeHolder::create(replicaActivePath(), *active_node_zookeeper, "");
}

void TransactionSession::releaseActiveNode()
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::releaseActiveNode");
    active_node_holder.reset();
    active_node_zookeeper.reset();
}

std::optional<ZooKeeperNodeVersion> TransactionSession::renewSession(const zkutil::ZooKeeperPtr & zookeeper)
{
    /// `_active` first, or a peer can declare us dead again between the two writes.
    createActiveNode(zookeeper);
    return updateSessionVersionIfChanged(zookeeper, SessionCheck::AfterReconnect);
}

std::optional<ZooKeeperNodeVersion> TransactionSession::updateSessionVersionIfChanged(
    const zkutil::ZooKeeperPtr & zookeeper, SessionCheck check)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::updateSessionVersionIfChanged");
    Coordination::Stat stat;
    String content;
    if (!zookeeper->tryGet(replicaSessionPath(), content, &stat))
        return std::nullopt;

    const ZooKeeperNodeVersion observed_version{stat.version};
    if (observed_version == session_node_version.load())
        return std::nullopt;

    const std::string_view when = check == SessionCheck::AfterReconnect
        ? "during disconnection" : "while we were starting up";
    LOG_WARNING(log, "Our _session node version changed from {} to {} — a peer declared us dead {}. "
        "Claiming a new session.", session_node_version.load(), observed_version, when);
    Coordination::Stat claimed;
    zookeeper->set(replicaSessionPath(), toString(my_replica_id), stat.version, &claimed);
    return ZooKeeperNodeVersion{claimed.version};
}

void TransactionSession::loadReplicaMap(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::loadReplicaMap");
    /// Children of `/replicas` with stat and data in one round-trip, rather than 1 list + N
    /// `tryGet`. A `_session` child holds the peer's UUID, or "DEAD" if a peer marked it.
    auto responses = zookeeper->tryGetChildren(
        std::vector<std::string>{replicas_path},
        Coordination::ListRequestType::ALL,
        /*with_stat=*/true,
        /*with_data=*/true);
    const auto & list_resp = responses[0];
    if (list_resp.error != Coordination::Error::ZOK)
        return;

    const auto [seen_active, session_states] = parseSessionState(list_resp, replicas_path, log);

    Int64 now_ms = monotonicNowMs();

    std::lock_guard lock{replicas_mutex};
    for (auto & [rid, info] : replica_info_map)
    {
        if (auto it = session_states.find(rid); it != session_states.end())
        {
            info.session_node_version = it->second.session_version;
            info.already_marked_dead = it->second.already_marked_dead;
        }
        if (seen_active.contains(rid))
            info.last_active_ts_ms = now_ms;
    }
    for (const auto & [rid, state] : session_states)
    {
        if (!replica_info_map.contains(rid))
        {
            ReplicaInfo info;
            info.session_node_version = state.session_version;
            info.already_marked_dead = state.already_marked_dead;
            /// Seed with now_ms even though `_active` was not seen: left at 0, the replica stays
            /// invisible to `markDeadReplicas` forever and freezes `global_min` cleanup.
            info.last_active_ts_ms = now_ms;
            replica_info_map.emplace(rid, info);
        }
    }

    /// Still missing after a fresh scan is a real anomaly, so warn. One that appeared was cache lag.
    for (auto it = replicas_pending_session_check.begin(); it != replicas_pending_session_check.end();)
    {
        if (!replica_info_map.contains(it->first))
            LOG_WARNING(
                log,
                "Cannot determine session state for TID {} — replica {} absent from replica_info_map "
                "after a fresh scan. Treating session as alive.",
                it->second,
                it->first);
        it = replicas_pending_session_check.erase(it);
    }
}

void TransactionSession::markDeadReplicas(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::markDeadReplicas");
    Int64 now_ms = monotonicNowMs();
    /// The observed `_session` version travels with each candidate, so the Set below is guarded.
    std::vector<std::pair<UUID, ZooKeeperNodeVersion>> dead_candidates;
    {
        std::lock_guard lock{replicas_mutex};
        for (const auto & [rid, info] : replica_info_map)
        {
            if (rid == my_replica_id)
                continue;
            /// Already "DEAD": a prior pass marked it, and re-firing would just bump the version
            /// every iteration until the peer reconnects and writes its UUID back.
            if (info.already_marked_dead)
                continue;
            if (info.last_active_ts_ms > 0 && now_ms - info.last_active_ts_ms > dead_replica_threshold_ms)
            {
                LOG_INFO(log, "Replica {} is a dead candidate: last_active_ts {} ms ago (> {} ms threshold), session_v {}",
                    rid, now_ms - info.last_active_ts_ms, dead_replica_threshold_ms, info.session_node_version);
                dead_candidates.emplace_back(rid, info.session_node_version);
            }
        }
    }

    for (const auto & [rid, observed_session_version] : dead_candidates)
    {
        /// Create _active (fails if the replica reconnected) → bump _session → remove _active, as
        /// one Multi. The Set is version-guarded, so a peer that bumped `_session` after we read it
        /// keeps its own version and we retry next pass with a fresh map.
        Coordination::Requests ops;
        ops.push_back(zkutil::makeCreateRequest(replicaActivePath(rid), "", zkutil::CreateMode::Ephemeral));
        ops.push_back(zkutil::makeSetRequest(replicaSessionPath(rid), "DEAD", observed_session_version.toInt32()));
        ops.push_back(zkutil::makeRemoveRequest(replicaActivePath(rid), -1));

        Coordination::Responses responses;
        auto code = zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZOK)
        {
            ProfileEvents::increment(ProfileEvents::TransactionDeadReplicasMarked);
            /// The new version correlates this with later takeovers of locks stamped by the dead TIDs.
            const auto * set_response = dynamic_cast<const Coordination::SetResponse *>(responses[1].get());
            const int32_t new_session_v = set_response ? set_response->stat.version : -1;
            LOG_WARNING(log, "Marked replica {} as dead (absent for >{}ms); _session bumped to version {}",
                rid, dead_replica_threshold_ms, new_session_v);
        }
        else if (code == Coordination::Error::ZNODEEXISTS)
            LOG_INFO(log, "Replica {} reconnected before we could mark it dead", rid);
        else if (code == Coordination::Error::ZBADVERSION)
            LOG_INFO(log, "Replica {} bumped its _session (version was {}) before we could mark it dead", rid, observed_session_version);
        else
            LOG_WARNING(log, "Failed to mark replica {} as dead: {}", rid, Coordination::toString(code));
    }
}

bool TransactionSession::isTIDInvalid(const TransactionID & tid) const
{
    {
        std::lock_guard lock{invalid_tids_mutex};
        if (invalid_tids.contains(invalidationKey(tid.getHash(), Tx::MainJobId)))
            return true;
    }
    return isSessionGone(tid);
}

bool TransactionSession::isJobValid(const TransactionID & tid, JobId job_id) const
{
    {
        /// The whole transaction's record covers every job of it.
        std::lock_guard lock{invalid_tids_mutex};
        if (invalid_tids.contains(invalidationKey(tid.getHash(), job_id))
            || invalid_tids.contains(invalidationKey(tid.getHash(), Tx::MainJobId)))
            return false;
    }
    return !isSessionGone(tid);
}

bool TransactionSession::isSessionGone(const TransactionID & tid) const
{
    /// Our own session was bumped by a restart or by a peer's `markDeadReplicas`.
    if (tid.host_id == my_replica_id)
        return ZooKeeperNodeVersion{tid.session_node_version} < session_node_version.load();

    std::lock_guard lock{replicas_mutex};
    auto it = replica_info_map.find(tid.host_id);
    if (it == replica_info_map.end())
    {
        /// Usually bootstrap lag. `loadReplicaMap` re-checks and warns if it is not.
        replicas_pending_session_check.emplace(tid.host_id, tid);
        LOG_DEBUG(
            log,
            "Session state for TID {} unknown — replica {} not in cache yet. Treating as alive.",
            tid,
            tid.host_id);
        return false;
    }
    replicas_pending_session_check.erase(tid.host_id);
    return ZooKeeperNodeVersion{tid.session_node_version} < it->second.session_node_version;
}

bool TransactionSession::isInvalidated(TIDHash tid_hash) const
{
    std::lock_guard lock{invalid_tids_mutex};
    return invalid_tids.contains(tid_hash);
}

void TransactionSession::invalidateTID(const TransactionID & tid, const String & reason) noexcept
{
    invalidateJob(tid, Tx::MainJobId, reason);
}

void TransactionSession::invalidateJob(const TransactionID & tid, JobId job_id, const String & reason) noexcept
{
    std::lock_guard lock{invalid_tids_mutex};
    if (pending_invalid_keys.insert(invalidationKey(tid.getHash(), job_id)).second)
        pending_invalid_store.push_back(PendingInvalidation{tid, job_id, reason});
}

void TransactionSession::markTIDInvalidInMemory(const TransactionID & tid, JobId job_id) noexcept
{
    std::lock_guard lock{invalid_tids_mutex};
    invalid_tids.insert(invalidationKey(tid.getHash(), job_id));
}

String TransactionSession::getInvalidTIDRecordPath(const TransactionID & tid, JobId job_id) const
{
    return invalid_jobs_path + "/" + toString(invalidationKey(tid.getHash(), job_id));
}

String TransactionSession::getSucceededJobRecordPath(const TransactionID & tid, JobId job_id) const
{
    return succeeded_jobs_path + "/" + toString(invalidationKey(tid.getHash(), job_id));
}

void TransactionSession::addInvalidateRequests(
    Coordination::Requests & ops, const zkutil::ZooKeeper & zookeeper, const TransactionID & tid, JobId job_id, const String & reason) const
{
    ops.push_back(zkutil::makeCreateRequest(
        getInvalidTIDRecordPath(tid, job_id), serializeInvalidTidRecord(tid, reason), zkutil::CreateMode::Persistent,
        /*ignore_if_exists=*/true));
    zkutil::addCheckNotExistsRequest(ops, zookeeper, getSucceededJobRecordPath(tid, job_id));
}

void TransactionSession::addSucceededRequests(
    Coordination::Requests & ops, const zkutil::ZooKeeper & zookeeper, const TransactionID & tid, JobId job_id) const
{
    ops.push_back(zkutil::makeCreateRequest(
        getSucceededJobRecordPath(tid, job_id), serializeInvalidTidRecord(tid), zkutil::CreateMode::Persistent));
    zkutil::addCheckNotExistsRequest(ops, zookeeper, getInvalidTIDRecordPath(tid, job_id));
}

void TransactionSession::forgetSucceededJob(const TransactionID & tid, JobId job_id) noexcept
{
    try
    {
        std::lock_guard lock{invalid_tids_mutex};
        succeeded_records_to_remove.push_back(getSucceededJobRecordPath(tid, job_id));
    }
    catch (...)
    {
        /// The session rule in `evictInvalidTids` removes it later.
        tryLogCurrentException(log, "Failed to queue a succeeded_jobs record for removal");
    }
}

void TransactionSession::removeForgottenSucceededJobs(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::removeForgottenSucceededJobs");
    std::vector<String> paths;
    {
        std::lock_guard lock{invalid_tids_mutex};
        paths.swap(succeeded_records_to_remove);
    }
    if (paths.empty())
        return;

    std::vector<zkutil::ZooKeeper::FutureRemove> futures;
    futures.reserve(paths.size());
    for (const auto & path : paths)
        futures.push_back(zookeeper->asyncTryRemoveNoThrow(path));

    std::vector<String> failed;
    for (size_t i = 0; i < paths.size(); ++i)
    {
        const auto code = futures[i].get().error;
        if (code != Coordination::Error::ZOK && code != Coordination::Error::ZNONODE)
            failed.push_back(paths[i]);
    }
    auto record_names = [&]
    {
        String names;
        for (const auto & path : paths)
        {
            if (!names.empty())
                names += ", ";
            names += fs::path(path).filename().string();
        }
        return names;
    };
    LOG_DEBUG(
        log,
        "Removed {} succeeded_jobs records of non-transactional jobs ({} to retry): {}",
        paths.size() - failed.size(),
        failed.size(),
        record_names());
    if (!failed.empty())
    {
        std::lock_guard lock{invalid_tids_mutex};
        succeeded_records_to_remove.insert(succeeded_records_to_remove.end(), failed.begin(), failed.end());
    }
}

TransactionSession::JobOutcome TransactionSession::tryInvalidateJob(
    const zkutil::ZooKeeperPtr & zookeeper, const TransactionID & tid, JobId job_id, const String & reason) noexcept
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::tryInvalidateJob");
    try
    {
        Coordination::Requests ops;
        addInvalidateRequests(ops, *zookeeper, tid, job_id, reason);
        Coordination::Responses responses;
        const auto code = zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZOK)
        {
            std::lock_guard lock{invalid_tids_mutex};
            if (invalid_tids.insert(invalidationKey(tid.getHash(), job_id)).second)
                ProfileEvents::increment(ProfileEvents::TransactionTIDsInvalidated);
            return JobOutcome::Invalidated;
        }
        if (code == Coordination::Error::ZNODEEXISTS)
            return JobOutcome::Succeeded;
        LOG_INFO(log, "Cannot settle TID {} (job {}): {}", tid, job_id, Coordination::toString(code));
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Cannot settle TID {} (job {})", tid, job_id));
    }
    return JobOutcome::Unknown;
}

void TransactionSession::storePendingInvalidTids(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::storePendingInvalidTids");
    fiu_do_on(FailPoints::transaction_skip_store_pending_invalid_tids, { return; });

    std::vector<PendingInvalidation> to_store;
    {
        std::lock_guard lock{invalid_tids_mutex};
        to_store = pending_invalid_store;  /// Keep the entries queued until Keeper confirms the write.
    }
    if (to_store.empty())
        return;

    auto key = [](const PendingInvalidation & e) { return invalidationKey(e.tid.getHash(), e.job_id); };

    auto store_in_batch = [&](const Coordination::Requests & ops, std::span<PendingInvalidation * const> entries)
    {
        Coordination::Responses responses;
        if (zookeeper->tryMulti(ops, responses) == Coordination::Error::ZOK)
        {
            for (auto * entry : entries)
                entry->outcome = JobOutcome::Invalidated;
            return;
        }

        for (auto * entry : entries)
            entry->outcome = storeInvalidation(*zookeeper, *entry);
    };

    ZooKeeperRetriesControl retries{
        "TransactionSession::storePendingInvalidTids", log,
        ZooKeeperRetriesInfo{/*max_retries=*/10, /*initial_backoff_ms=*/100, /*max_backoff_ms=*/5000, /*query_status=*/nullptr}};
    retries.retryLoop(
        [&]
        {
            std::vector<PendingInvalidation *> todo;
            for (auto & entry : to_store)
                if (entry.outcome == JobOutcome::Unknown)
                    todo.push_back(&entry);

            for (size_t begin = 0; begin < todo.size();)
            {
                Coordination::Requests ops;
                size_t end = begin;
                for (; end < todo.size(); ++end)
                {
                    Coordination::Requests entry_ops;
                    addInvalidateRequests(entry_ops, *zookeeper, todo[end]->tid, todo[end]->job_id, todo[end]->reason);
                    if (!ops.empty() && ops.size() + entry_ops.size() > zkutil::MULTI_BATCH_SIZE)
                        break;
                    std::move(entry_ops.begin(), entry_ops.end(), std::back_inserter(ops));
                }

                store_in_batch(ops, std::span<PendingInvalidation * const>(todo.data() + begin, end - begin));
                begin = end;
            }
        });

    std::unordered_set<TIDHash> done;
    std::lock_guard lock{invalid_tids_mutex};
    for (const auto & entry : to_store)
    {
        if (entry.outcome == JobOutcome::Unknown)
            continue;
        if (entry.outcome == JobOutcome::Invalidated && invalid_tids.insert(key(entry)).second)
            ProfileEvents::increment(ProfileEvents::TransactionTIDsInvalidated);
        pending_invalid_keys.erase(key(entry));
        done.insert(key(entry));
    }
    std::erase_if(pending_invalid_store, [&](const PendingInvalidation & e) { return done.contains(key(e)); });
}

TransactionSession::JobOutcome TransactionSession::storeInvalidation(zkutil::ZooKeeper & zookeeper, const PendingInvalidation & entry)
{
    Coordination::Requests ops;
    addInvalidateRequests(ops, zookeeper, entry.tid, entry.job_id, entry.reason);
    Coordination::Responses responses;
    const Coordination::Error code = zookeeper.tryMulti(ops, responses);
    if (code == Coordination::Error::ZOK)
        return JobOutcome::Invalidated;
    if (code != Coordination::Error::ZNODEEXISTS)
    {
        LOG_WARNING(log, "Failed to store invalid TID {} (job {}): {}", entry.tid, entry.job_id, Coordination::toString(code));
        return JobOutcome::Unknown;
    }

    /// The job succeeded, so it must not be invalidated: expected for a job whose commit
    /// outcome was unknown. A whole transaction is never invalidated after it committed.
    if (entry.job_id == Tx::MainJobId)
    {
        LOG_ERROR(log, "Not invalidating TID {}: it committed", entry.tid);
        chassert(false, "invalidating a committed transaction");
    }
    else
        LOG_INFO(log, "Not invalidating TID {} (job {}): it succeeded", entry.tid, entry.job_id);
    /// A non-transactional job: nothing checks it later. A transaction's records go when it ends.
    if (entry.tid.isNonTransactional())
        forgetSucceededJob(entry.tid, entry.job_id);
    return JobOutcome::Succeeded;
}

void TransactionSession::loadInvalidTids(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::loadInvalidTids");
    Strings children;
    if (zookeeper->tryGetChildren(invalid_jobs_path, children) != Coordination::Error::ZOK)
        return;

    std::unordered_set<TIDHash> fresh;
    fresh.reserve(children.size());
    for (const String & name : children)
        fresh.insert(parseFromString<TIDHash>(name));

    std::lock_guard lock{invalid_tids_mutex};
    invalid_tids = std::move(fresh);
}

void TransactionSession::evictInvalidTids(const zkutil::ZooKeeperPtr & zookeeper)
{
    auto component_guard = Coordination::setCurrentComponent("TransactionSession::evictInvalidTids");
    /// Both directories in one round trip, the same rule for each record.
    const std::vector<std::string> dirs{invalid_jobs_path, succeeded_jobs_path};
    auto responses = zookeeper->tryGetChildren(
        dirs,
        Coordination::ListRequestType::ALL,
        /*with_stat=*/false,
        /*with_data=*/true);

    std::unordered_map<UUID, ZooKeeperNodeVersion> owner_sessions;
    {
        std::lock_guard lock{replicas_mutex};
        for (const auto & [rid, info] : replica_info_map)
            owner_sessions[rid] = info.session_node_version;
    }
    const ZooKeeperNodeVersion own_session = session_node_version.load();
    owner_sessions[my_replica_id] = own_session;

    static constexpr size_t max_records_per_pass = 1024;
    const Strings invalid_job_keys = collectEvictableJobRecords(responses[0], owner_sessions, max_records_per_pass);
    const Strings succeeded_job_keys
        = collectEvictableJobRecords(responses[1], owner_sessions, max_records_per_pass - invalid_job_keys.size());
    if (invalid_job_keys.empty() && succeeded_job_keys.empty())
        return;

    std::vector<TIDHash> removed_invalid_keys;
    const size_t removed = removeJobRecords(
        *zookeeper, invalid_jobs_path, succeeded_jobs_path, invalid_job_keys, succeeded_job_keys, removed_invalid_keys, log);
    LOG_DEBUG(
        log,
        "Removed {} of {} job records whose owner session moved on (the rest retry later), own session {}",
        removed,
        invalid_job_keys.size() + succeeded_job_keys.size(),
        own_session);

    if (!removed_invalid_keys.empty())
    {
        std::lock_guard lock{invalid_tids_mutex};
        for (const TIDHash & key : removed_invalid_keys)
            invalid_tids.erase(key);
    }
}

}
