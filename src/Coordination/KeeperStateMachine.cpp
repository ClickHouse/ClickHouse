#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <exception>
#include <limits>
#include <optional>
#include <string>
#include <Coordination/CoordinationSettings.h>
#include <Coordination/KeeperCommon.h>
#include <Coordination/KeeperConstants.h>
#include <Disks/IDisk.h>
#include <Coordination/KeeperDispatcher.h>
#include <Coordination/KeeperReconfiguration.h>
#include <Common/ZooKeeper/KeeperSpans.h>
#include <Coordination/KeeperStorage.h>
#include <Coordination/KeeperSnapshotManager.h>
#include <Coordination/KeeperStateMachine.h>
#include <Common/ProfiledLocks.h>
#include <Coordination/ReadBufferFromNuraftBuffer.h>
#include <Coordination/WriteBufferFromNuraftBuffer.h>
#include <boost/noncopyable.hpp>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadSettings.h>
#include <IO/copyData.h>
#include <base/defines.h>
#include <base/errnoToString.h>
#include <base/move_extend.h>
#include <base/scope_guard.h>
#include <fmt/ranges.h>
#include <sys/mman.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/ZooKeeper/ZooKeeperIO.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <Interpreters/Context.h>


namespace ProfileEvents
{
    extern const Event KeeperCommits;
    extern const Event KeeperReconfigRequest;
    extern const Event KeeperSnapshotCreations;
    extern const Event KeeperSnapshotCreationsFailed;
    extern const Event KeeperSnapshotLoadFromFileFailed;
    extern const Event KeeperSnapshotApplys;
    extern const Event KeeperSnapshotApplysFailed;
    extern const Event KeeperSnapshotApplyMicroseconds;
    extern const Event KeeperSnapshotWriteMicroseconds;
    extern const Event KeeperReadSnapshot;
    extern const Event KeeperReadSnapshotObject;
    extern const Event KeeperReadSnapshotFailed;
    extern const Event KeeperReadSnapshotDeferred;
    extern const Event KeeperReadSnapshotStreamingSeeks;
    extern const Event KeeperSnapshotRemoteLoaderErrors;
    extern const Event KeeperSaveSnapshotObject;
    extern const Event KeeperSaveSnapshotFailed;
    extern const Event KeeperSaveSnapshot;
    extern const Event KeeperStorageLockWaitMicroseconds;
    extern const Event KeeperStorageSharedLockWaitMicroseconds;
    extern const Event KeeperProcessAndResponsesLockWaitMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric KeeperAliveConnections;
}

namespace DB
{

namespace FailPoints
{
    extern const char keeper_save_snapshot_pause_mid_transfer[];
}

namespace CoordinationSetting
{
    extern const CoordinationSettingsBool compress_snapshots_with_zstd_format;
    extern const CoordinationSettingsMilliseconds dead_session_check_period_ms;
    extern const CoordinationSettingsInt64 snapshot_zstd_compression_level;
    extern const CoordinationSettingsUInt64 snapshots_to_keep;
    extern const CoordinationSettingsUInt64 snapshot_transfer_chunk_size;
    extern const CoordinationSettingsBool snapshot_transfer_remote_disk_streaming;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int CORRUPTED_DATA;
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int CANNOT_ALLOCATE_MEMORY;
}

static constexpr uint64_t nuraft_snapshot_sync_req_framing_size = 89;

/// Called in a catch block: whether the current exception says that memory ran out.
static bool currentExceptionIsOutOfMemory()
{
    try
    {
        throw;
    }
    catch (const std::bad_alloc &)
    {
        return true;
    }
    catch (const Exception & e)
    {
        return e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED || e.code() == ErrorCodes::CANNOT_ALLOCATE_MEMORY;
    }
    catch (...) /// Ok: the exception is still handled by the caller
    {
        return false;
    }
}

/// nuraft::snapshot holds only Raft metadata (last_log_idx, last_log_term, size, cluster_config).
static nuraft::ptr<nuraft::snapshot> cloneSnapshotMeta(nuraft::snapshot & s)
{
    auto buf = s.serialize();
    return nuraft::snapshot::deserialize(*buf);
}

/// Snapshot identity is (last_log_idx, last_log_term); Raft log matching guarantees one per committed prefix.
static bool sameSnapshotIdentity(const nuraft::snapshot & lhs, const nuraft::snapshot & rhs)
{
    return lhs.get_last_log_idx() == rhs.get_last_log_idx()
        && lhs.get_last_log_term() == rhs.get_last_log_term();
}

/// A legacy entry from a very old leader has no zxid. Such leaders used the log index as the zxid.
/// This is safe: the log index is never smaller than the zxid, because every log entry advances
/// the log index, but only requests advance the zxid. Batch entries always have a zxid.
static void assignZxidToLegacyEntry(KeeperRequestBatch & batch, uint64_t log_idx)
{
    if (batch.first_zxid != 0)
        return;
    if (batch.requests.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Request batch without zxid in log: log_idx={}, requests={}", log_idx, batch.requests.size());
    batch.first_zxid = static_cast<int64_t>(log_idx);
}

KeeperStateMachine::KeeperStateMachine(
    KeeperResponseCallback response_callback_,
    SnapshotsQueue & snapshots_queue_,
    const KeeperContextPtr & keeper_context_,
    KeeperSnapshotManagerS3 * snapshot_manager_s3_,
    CommitCallback commit_callback_,
    const std::string & superdigest_)
    : commit_callback(commit_callback_)
    , response_callback(response_callback_)
    , snapshots_queue(snapshots_queue_)
    , log(getLogger("KeeperStateMachine"))
    , read_pool(CurrentMetrics::KeeperAliveConnections, CurrentMetrics::KeeperAliveConnections, CurrentMetrics::KeeperAliveConnections, 100, 10000, 10000)
    , superdigest(superdigest_)
    , keeper_context(keeper_context_)
    , snapshot_manager_s3(snapshot_manager_s3_)
    , snapshot_manager(
          keeper_context_->getCoordinationSettings()[CoordinationSetting::snapshots_to_keep],
          keeper_context_,
          keeper_context_->getCoordinationSettings()[CoordinationSetting::compress_snapshots_with_zstd_format],
          keeper_context_->getCoordinationSettings()[CoordinationSetting::snapshot_zstd_compression_level])
{
}

void KeeperStateMachine::setLogStore(KeeperLogStore * log_store_)
{
    chassert(!log_store);
    log_store = log_store_;
}

void KeeperStateMachine::init()
{
    /// Do everything without mutexes, no other threads exist.
    bool has_snapshots = snapshot_manager.totalSnapshots() != 0;
    /// Deserialize latest snapshot from disk
    uint64_t latest_log_index = snapshot_manager.getLatestSnapshotIndex();
    LOG_DEBUG(log, "Have {} snapshots, trying to load state machine from snapshot up to log index {}", snapshot_manager.totalSnapshots(), latest_log_index);

    if (has_snapshots)
    {
        try
        {
            std::lock_guard lock(snapshots_lock);

            const auto snapshot_file_info = snapshot_manager.getSnapshotPin(latest_log_index);
            if (!snapshot_file_info)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "No snapshot file for the latest snapshot {}", latest_log_index);
            const auto throw_if_no_next_log_index = [](uint64_t last_log_index)
            {
                if (last_log_index == std::numeric_limits<uint64_t>::max())
                    throw Exception(
                        ErrorCodes::CORRUPTED_DATA, "The last log index of the snapshot is the maximum value and has no next log index");
            };
            throw_if_no_next_log_index(latest_log_index);

            const auto create_storage = [&]
            {
                return KeeperStorage::create(
                    keeper_context->getCoordinationSettings()[CoordinationSetting::dead_session_check_period_ms].totalMilliseconds(),
                    superdigest, keeper_context, /* initialize_system_nodes */ false);
            };
            /// Loading the latest local snapshot during startup — the only place where
            /// `remove_orphaned_nodes_on_startup` recovery is allowed to remove orphaned nodes.
            /// A load from the file checks each frame only when it reads it, so on an error the half-loaded
            /// storage is dropped and the snapshot is loaded again from a buffer, which checks all frames first.
            auto new_storage = create_storage();
            SnapshotDeserializationResult snapshot_deserialization_result;
            try
            {
                snapshot_deserialization_result
                    = snapshot_manager.deserializeSnapshotFromDisk(*snapshot_file_info, *new_storage, /*allow_orphaned_nodes_removal=*/ true);
            }
            catch (...)
            {
                if (currentExceptionIsOutOfMemory())
                    throw;
                ProfileEvents::increment(ProfileEvents::KeeperSnapshotLoadFromFileFailed);
                tryLogCurrentException(
                    log, fmt::format("Failed to load snapshot {} from its file, loading it again from a buffer of the whole file", latest_log_index));
                new_storage.reset();
                new_storage = create_storage();
                auto snapshot_buf = snapshot_manager.deserializeSnapshotBufferFromDisk(*snapshot_file_info);
                snapshot_deserialization_result
                    = snapshot_manager.deserializeSnapshotFromBuffer(snapshot_buf, *new_storage, /*allow_orphaned_nodes_removal=*/ true);
            }
            /// Checked after the load, so that the metadata is not read separately (a request on a remote disk).
            throw_if_no_next_log_index(snapshot_deserialization_result.snapshot_meta->get_last_log_idx());
            auto latest_snapshot_info = snapshot_manager.getLatestSnapshotInfo();
            chassert(latest_snapshot_info);

            try
            {
                latest_snapshot_size.store(
                    latest_snapshot_info->disk->getFileSize(latest_snapshot_info->path),
                    std::memory_order_relaxed);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to get snapshot size during init");
            }

            storage = std::move(new_storage);
            advanceLatestSnapshotMeta(snapshot_deserialization_result.snapshot_meta);
            setClusterConfig(snapshot_deserialization_result.cluster_config, /*from_snapshot=*/ true);
            keeper_context->setLastCommitIndex(latest_snapshot_meta->get_last_log_idx());
            /// Verified by `KeeperServer::startup` via `findOrphanConflictInLogTail` once the log store
            /// is loaded -- we cannot check it here because the log store does not exist yet.
            removed_orphan_subtree_roots = std::move(snapshot_deserialization_result.removed_orphan_subtree_roots);
            removed_orphan_ephemeral_sessions = std::move(snapshot_deserialization_result.removed_orphan_ephemeral_sessions);
        }
        catch (...)
        {
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Failure to load from latest snapshot with index {}: {}. Manual intervention is necessary for recovery. Problematic "
                "snapshot can be removed but it will lead to data loss",
                latest_log_index,
                getCurrentExceptionMessage(/* with_stacktrace= */ false, /* check_embedded_stacktrace= */ true));
            }
    }

    auto last_committed_idx = keeper_context->lastCommittedIndex();
    if (has_snapshots)
        LOG_DEBUG(log, "Loaded snapshot with last committed log index {}", last_committed_idx);
    else
        LOG_DEBUG(log, "No existing snapshots, last committed log index {}", last_committed_idx);

    if (!storage)
        storage = KeeperStorage::create(
            keeper_context->getCoordinationSettings()[CoordinationSetting::dead_session_check_period_ms].totalMilliseconds(), superdigest, keeper_context);
}

void KeeperStateMachine::preprocessUncommittedLogEntries(uint64_t start_idx, uint64_t end_idx, bool lock_mutex)
{
    if (!log_store)
        /// We're in a unit test or a tool, not keeper server.
        return;

    start_idx = std::min(start_idx, end_idx);
    auto entries = log_store->log_entries(start_idx, end_idx);
    if (!entries)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Log entries [{}, {}) unavailable due to concurrent truncation or compaction", start_idx, end_idx);

    if (entries->size() != end_idx - std::min(start_idx, end_idx))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected number of log entries returned by log store: start_idx={}, end_idx={}, count={}", start_idx, end_idx, entries->size());

    if (entries->empty())
    {
        LOG_INFO(log, "No uncommitted log entries to preprocess ({} - {})", start_idx, end_idx);
        return;
    }

    LOG_INFO(log, "Preprocessing {} uncommitted log entries ({} - {})", entries->size(), start_idx, end_idx);
    for (size_t i = 0; i < entries->size(); ++i)
    {
        auto & entry = (*entries)[i];
        uint64_t log_idx = start_idx + i;

        if (entry && entry->get_val_type() == nuraft::log_val_type::app_log)
        {
            auto batch = parseRequestBatch(entry->get_buf(), /*final=*/false, nullptr, nullptr, entry.get());
            assignZxidToLegacyEntry(*batch, log_idx);
            batch->log_idx = log_idx;

            preprocessBatch(*batch, lock_mutex);
        }

        if ((i + 1) % 50000 == 0)
            LOG_TRACE(log, "Preprocessed {}/{} entries", i + 1, entries->size());
    }
    LOG_INFO(log, "Preprocessing done");
}

namespace
{

/// How much of the tree around an enumerated path a request observes; decides how far from a removed
/// subtree the path may sit before the request would replay differently.
enum class RequestPathKind
{
    /// Only the node itself: whether it exists and stats that removing a subtree never touches (its
    /// `version`, `mzxid`, `pzxid`, ACL, and anything else in `Stat` except `numChildren` and
    /// `cversion`). Orphan cleanup repairs only `numChildren` and the children set of the removed
    /// root's direct parent, so such a request replays identically unless the node itself was removed.
    /// This also covers writes that rewrite only such fields of the node (`Set`, `SetACL`).
    NodeOnly,
    /// The node itself and its direct children: whether it exists, its data, version and ACL, and the
    /// `Stat` it reports (which carries `numChildren` and `cversion`) or an explicit children listing.
    /// Nothing below the children is observed.
    NodeAndChildren,
    /// The whole subtree rooted at this path: a recursive listing or a recursive removal walks every
    /// descendant, so losing any of them changes the result.
    Subtree,
    /// Only the stats this node accumulates as the *parent* of a created or removed child: a
    /// create/remove bumps the parent's `numChildren`, `cversion` and `pzxid`.
    ParentStats,
};

/// Enumerate the node paths a request refers to, calling `f(std::string_view, RequestPathKind)` for
/// each. Returns false for request types we do not recognise, so the caller can fail closed.
///
/// Keep in sync with `callOnConcreteRequestType` in KeeperStorageImpl.cpp: a new op num that is not
/// listed here is reported as a conflict rather than silently skipped.
template <typename F>
bool forEachRequestPath(const Coordination::ZooKeeperRequest & request, F && f)
{
    using Coordination::OpNum;
    switch (request.getOpNum())
    {
        case OpNum::Multi:
        case OpNum::MultiRead:
        {
            /// `ZooKeeperMultiRequest::getPath()` returns an empty string, so the sub-requests
            /// carry the actual paths and must be walked.
            const auto & multi = dynamic_cast<const Coordination::ZooKeeperMultiRequest &>(request);

            /// A sub-request that follows an `Increment` with a placeholder can have the placeholder in its path. The node it
            /// touches has the new value of the `Increment` there (see `IncrementedValueSubstitution` in KeeperStorageImpl.cpp),
            /// which is not known here. The node is somewhere below the directory of the path component with the placeholder,
            /// so the whole subtree of that directory is reported: it covers everything the sub-request can observe.
            std::string_view placeholder;
            for (const auto & sub_request : multi.requests)
            {
                if (!sub_request)
                    return false;

                const auto sub_path = sub_request->getPath();
                const auto placeholder_pos = placeholder.empty() ? std::string::npos : sub_path.find(placeholder);
                if (placeholder_pos != std::string::npos)
                {
                    const auto last_slash = std::string_view{sub_path}.substr(0, placeholder_pos).rfind('/');
                    const std::string directory
                        = (last_slash == std::string_view::npos || last_slash == 0) ? "/" : sub_path.substr(0, last_slash);
                    f(directory, RequestPathKind::Subtree);
                }
                else if (!forEachRequestPath(*sub_request, f))
                    return false;

                if (const auto * increment = dynamic_cast<const Coordination::ZooKeeperIncrementRequest *>(sub_request.get());
                    increment != nullptr && !increment->placeholder.empty())
                    placeholder = increment->placeholder;
            }
            return true;
        }
        /// These touch no node path at all.
        ///
        /// `Sync` carries a path but never reads or writes the tree -- its handler ignores the storage
        /// argument entirely and just echoes the path back (see `process(const ZooKeeperSyncRequest &,
        /// KeeperStorage & /* storage */, ...)` in KeeperStorageImpl.cpp). Treating its path as touched
        /// would make a harmless tail entry such as `Sync("/")` conflict with every removed subtree and
        /// block recovery for no reason.
        ///
        /// `AddWatch`, `CheckWatch` and `RemoveWatch` carry a path too, but their handlers only add,
        /// look up or drop entries in the watch maps (`KeeperStorage::addPersistentWatch`,
        /// `containsWatch`, `removePersistentWatch`); they never consult the node tree or its stats,
        /// and no watch map is restored from a snapshot. Replaying them after orphan cleanup therefore
        /// produces exactly the state an unrepaired replica ends up with, even when the path lies in a
        /// pruned subtree. These read requests land in the log only under `quorum_reads`, and treating
        /// them as touched paths would turn a safe recovery tail into a false `CORRUPTED_DATA`.
        ///
        case OpNum::Heartbeat:
        case OpNum::Auth:
        case OpNum::SessionID:
        case OpNum::Error:
        case OpNum::Sync:
        case OpNum::AddWatch:
        case OpNum::CheckWatch:
        case OpNum::RemoveWatch:
            return true;
        /// `Close` is deliberately NOT path-free: it carries no path, but its handler removes every
        /// ephemeral node owned by the session and updates their parents' stats
        /// (`prepareRemoveEphemeralNodes` in KeeperStorageImpl.cpp). The paths it touches are only known
        /// from the session's ephemeral bookkeeping, so `findOrphanConflictInLogTail` verifies it
        /// separately before calling this function; reaching it here (e.g. nested in a `Multi`) fails closed.
        ///
        /// `EnablePipelinedRequests` is answered by `KeeperTCPHandler` and never reaches the log, so seeing it here
        /// is unexpected and fails closed.
        case OpNum::Close:
        case OpNum::EnablePipelinedRequests:
            return false;
        /// `SetWatches`/`SetWatches2` carry lists of paths rather than a single one (`getPath()` returns
        /// only the first data watch, or an empty string if there are no data watches).
        /// `KeeperStorage::setWatches` resolves the data, child (list), and exist watch paths
        /// against the tree -- whether the node exists, its `mzxid` for a data watch and its `pzxid` for a
        /// child watch decide between an immediate `DELETED`/`CHANGED`/`CREATED` watch event and
        /// re-registering the watch -- so a watch on a pruned path would replay differently after orphan
        /// cleanup. None of these fields is touched on a surviving node, so they only conflict inside the
        /// removed region. The persistent (and persistent recursive) watch lists of `SetWatches2` are
        /// registered without consulting the tree, exactly like `AddWatch` above, so they are not checked.
        case OpNum::SetWatch:
        case OpNum::SetWatch2:
        {
            const auto & set_watches = dynamic_cast<const Coordination::SetWatchesRequest &>(request);
            for (const auto & path : set_watches.data_watches)
                f(path, RequestPathKind::NodeOnly);
            for (const auto & path : set_watches.child_watches)
                f(path, RequestPathKind::NodeOnly);
            for (const auto & path : set_watches.exist_watches)
                f(path, RequestPathKind::NodeOnly);
            return true;
        }
        /// Everything else has a meaningful single path.
        case OpNum::Reconfig:
        case OpNum::Get:
        case OpNum::Exists:
        case OpNum::Create:
        case OpNum::Create2:
        case OpNum::CreateContainer:
        case OpNum::CreateIfNotExists:
        case OpNum::CreateTTL:
        case OpNum::Remove:
        case OpNum::TryRemove:
        case OpNum::RemoveRecursive:
        case OpNum::Set:
        case OpNum::Increment:
        case OpNum::SetACL:
        case OpNum::GetACL:
        case OpNum::List:
        case OpNum::SimpleList:
        case OpNum::FilteredList:
        case OpNum::FilteredListWithStatsAndData:
        case OpNum::ListRecursive:
        case OpNum::ListWithOptions:
        case OpNum::Check:
        case OpNum::CheckNotExists:
        case OpNum::CheckStat:
        {
            const auto path = request.getPath();

            /// Some request forms are rejected by their handlers before the tree is consulted, on every
            /// replica alike, so they change nothing and replay identically after orphan cleanup:
            ///  - `RemoveRecursive` of `/` or of anything under the internal Keeper path returns
            ///    `ZBADARGUMENTS` (`preprocess` for `ZooKeeperRemoveRecursiveRequest` in
            ///    KeeperStorageImpl.cpp);
            ///  - `ListWithOptions` with an unsupported options version (`ZUNIMPLEMENTED`), or recursive
            ///    with a watch (`ZBADARGUMENTS`), in its `processLocal`.
            /// Reporting their paths would turn a harmless tail entry such as `RemoveRecursive("/")` into
            /// a false conflict with every removed subtree.
            if (request.getOpNum() == OpNum::RemoveRecursive
                && (path == "/" || Coordination::matchPath(path, keeper_system_path) != Coordination::PathMatchResult::NOT_MATCH))
                return true;
            if (request.getOpNum() == OpNum::ListWithOptions)
            {
                const auto & lwo = dynamic_cast<const Coordination::ZooKeeperListWithOptionsRequest &>(request);
                if (lwo.options_version != Coordination::ListOptionsVersion::V1 || (lwo.options.recursive && lwo.has_watch))
                    return true;
            }

            /// `RemoveRecursive` walks and deletes the whole subtree (and compares its size against
            /// `remove_nodes_limit`), `ListRecursive` returns every descendant, and `Reconfig` rewrites
            /// the configuration subtree: all three observe arbitrarily deep descendants, so a removed
            /// subtree anywhere below them changes the outcome. `ListWithOptions` can be recursive
            /// depending on its options. `Check` and `CheckNotExists` compare only the node's existence,
            /// ACL and `version`. `Set` and `SetACL` check the node's existence, ACL and `version`/`aversion`
            /// and rewrite only the node's own data or ACL and version fields (`Set` also increments the
            /// parent's `cversion`, which orphan cleanup never changes); neither reads the node's children or
            /// `numChildren`, so the state they leave is the same after orphan cleanup. `CheckStat` compares exactly the fields of `stat_to_check` that are not
            /// `-1` (`checkNodeStat` in KeeperStorageImpl.cpp), so it observes the children only when it
            /// compares `numChildren` or `cversion`. Everything else in this group resolves the node
            /// itself and at most its direct children.
            auto kind = RequestPathKind::NodeAndChildren;
            if (request.getOpNum() == OpNum::RemoveRecursive || request.getOpNum() == OpNum::ListRecursive
                || request.getOpNum() == OpNum::Reconfig)
                kind = RequestPathKind::Subtree;
            else if (request.getOpNum() == OpNum::Check || request.getOpNum() == OpNum::CheckNotExists
                || request.getOpNum() == OpNum::Set || request.getOpNum() == OpNum::SetACL)
                kind = RequestPathKind::NodeOnly;
            else if (request.getOpNum() == OpNum::CheckStat)
            {
                const auto & check = dynamic_cast<const Coordination::ZooKeeperCheckRequest &>(request);
                if (check.stat_to_check && check.stat_to_check->numChildren == -1 && check.stat_to_check->cversion == -1)
                    kind = RequestPathKind::NodeOnly;
            }
            if (request.getOpNum() == OpNum::ListWithOptions)
            {
                const auto & lwo = dynamic_cast<const Coordination::ZooKeeperListWithOptionsRequest &>(request);
                if (lwo.options.recursive)
                    kind = RequestPathKind::Subtree;
            }
            f(path, kind);

            /// A sequential create does not touch the path it carries: the storage appends a zero-padded
            /// sequence number taken from the parent, so the node actually created is
            /// `<path><seq_num>` (`path_created` in KeeperStorageImpl.cpp). We cannot know the sequence
            /// number here, but the created node is always a direct child of the same parent, and the
            /// parent's children set and `seq_num`/`numChildren` are exactly what the create resolves
            /// against, so checking the parent covers it.
            if (const auto * create = dynamic_cast<const Coordination::ZooKeeperCreateRequest *>(&request);
                create != nullptr && create->is_sequential)
                f(Coordination::parentNodePath(path), RequestPathKind::NodeAndChildren);

            /// Creates and removes also mutate the stats of the target's parent (`numChildren`,
            /// `cversion`, `pzxid` -- see the create/remove handlers in KeeperStorageImpl.cpp), so a
            /// sibling operation under a parent whose children were pruned replays against repaired
            /// stats and silently diverges from replicas that still hold the lost children.
            switch (request.getOpNum())
            {
                case OpNum::Create:
                case OpNum::Create2:
                case OpNum::CreateContainer:
                case OpNum::CreateIfNotExists:
                case OpNum::CreateTTL:
                case OpNum::Remove:
                case OpNum::TryRemove:
                case OpNum::RemoveRecursive:
                    f(Coordination::parentNodePath(path), RequestPathKind::ParentStats);
                    break;
                /// `Increment` creates the node if it does not exist, as `Create` does. If the node exists, it rewrites
                /// only the data of the node, as `Set` does, and the caller drops this conflict as a false positive.
                case OpNum::Increment:
                    f(Coordination::parentNodePath(path), RequestPathKind::ParentStats);
                    break;
                default:
                    break;
            }

            return true;
        }
    }
    return false;
}

/// Whether a request that observes `path` in the way described by `kind` would replay differently
/// after the subtree rooted at `subtree_root` was removed.
///
/// Removing that subtree changes exactly two things: the root and its descendants are gone, and the
/// root's direct parent lost a child (`numChildren`, `cversion`, `pzxid`, children set). Every other
/// node in the tree -- including strict ancestors further up the chain -- is byte for byte what a
/// replica that still holds the lost nodes has, so a request observing only such a node replays
/// identically and must not block recovery. Hence:
///  - the path is the removed root or below it: our tree lost those nodes, so the request resolves
///    differently (`Create`/`Set` -> `ZNONODE`). Conflicts for every kind;
///  - the path is the direct parent of the removed root: its children set and `numChildren` differ
///    from the tree the log was written against, so e.g. `Remove` returns `ZOK` here but was
///    `ZNOTEMPTY`, `Create <root>` succeeds here but was `ZNODEEXISTS`, and a sibling create/remove
///    updates the parent's stats from a repaired base. Conflicts for every kind except `NodeOnly`,
///    whose observed fields are unchanged there;
///  - the path is a higher strict ancestor: only a request that walks the whole subtree
///    (`RemoveRecursive`, `ListRecursive`) sees the difference. A `Set`, `Get`, `List` or sibling
///    create on such an ancestor does not, and returns `false` here.
bool conflictsWithRemovedSubtree(std::string_view path, RequestPathKind kind, std::string_view subtree_root)
{
    if (Coordination::matchPath(path, subtree_root) != Coordination::PathMatchResult::NOT_MATCH)
        return true;

    if (kind == RequestPathKind::NodeOnly)
        return false;

    if (Coordination::matchPath(subtree_root, path) != Coordination::PathMatchResult::IS_CHILD)
        return false;

    return kind == RequestPathKind::Subtree || path == Coordination::parentNodePath(subtree_root);
}

}

bool KeeperStateMachine::discardLogNotContinuingSnapshot()
{
    auto snapshot = last_snapshot();
    if (!log_store || !snapshot)
        return false;

    const uint64_t snapshot_idx = snapshot->get_last_log_idx();
    const uint64_t snapshot_term = snapshot->get_last_log_term();
    const uint64_t start_idx = log_store->start_index();
    const uint64_t next_slot = log_store->next_slot();

    uint64_t checked_idx = 0;
    if (snapshot_idx >= start_idx && snapshot_idx < next_slot)
    {
        if (log_store->term_at(snapshot_idx) == snapshot_term)
            return false;
        checked_idx = snapshot_idx;
    }
    else if (snapshot_idx + 1 == start_idx && start_idx < next_slot)
    {
        /// A compaction or a `discard_all` up to the snapshot's index left this log. Only an older version, whose install
        /// compacted before checking the term, leaves one that does not continue the snapshot. Terms never decrease along a log,
        /// so a log continuing the snapshot starts with a term >= the snapshot's; a higher term proves nothing, so the log is kept.
        if (log_store->term_at(start_idx) >= snapshot_term)
            return false;
        checked_idx = start_idx;
    }
    else
        return false;

    LOG_WARNING(
        log,
        "Log entry {} has term {}, so the log does not continue the snapshot at index {} with term {}, discarding logs {} - {}",
        checked_idx,
        log_store->term_at(checked_idx),
        snapshot_idx,
        snapshot_term,
        start_idx,
        next_slot - 1);
    log_store->discard_all(snapshot_idx);
    return true;
}

std::optional<KeeperStateMachine::OrphanLogTailConflict>
KeeperStateMachine::findOrphanConflictInLogTail(uint64_t start_idx, uint64_t end_idx)
{
    if (removed_orphan_subtree_roots.empty())
        return {};

    const auto roots_str = fmt::format("{}", fmt::join(removed_orphan_subtree_roots, ", "));

    start_idx = std::min(start_idx, end_idx);
    if (start_idx == end_idx)
    {
        LOG_INFO(
            log,
            "No local log entries above the snapshot, nothing can reference the {} removed orphaned subtree root(s): [{}]",
            removed_orphan_subtree_roots.size(),
            roots_str);
        persistRepairedSnapshot();
        removed_orphan_subtree_roots.clear();
        removed_orphan_ephemeral_sessions.clear();
        return {};
    }

    /// Fail closed on anything that prevents us from reading the range. Neither branch is reachable
    /// today (`KeeperServer::startup` attaches the log store first, and `Changelog` already refuses to
    /// start on a gap between the snapshot and the oldest log entry), but a future reordering must
    /// fail loudly instead of skipping the verification.
    if (!log_store)
    {
        OrphanLogTailConflict conflict;
        conflict.reason = "the log store is not available, so the local log tail cannot be verified";
        return conflict;
    }

    if (log_store->start_index() > start_idx)
    {
        OrphanLogTailConflict conflict;
        conflict.reason = fmt::format(
            "log entries between the snapshot and the start of the log are missing (need from {}, log starts at {}), so the "
            "local log tail cannot be verified",
            start_idx,
            log_store->start_index());
        return conflict;
    }

    LOG_INFO(
        log,
        "Verifying local log entries [{}, {}) against {} removed orphaned subtree root(s): [{}]",
        start_idx,
        end_idx,
        removed_orphan_subtree_roots.size(),
        roots_str);

    static constexpr uint64_t max_entries_without_warning = 1'000'000;
    if (end_idx - start_idx > max_entries_without_warning)
        LOG_WARNING(log, "There are {} local log entries to verify, this may take a while", end_idx - start_idx);

    /// Read in batches: the same range is materialised again by `preprocessUncommittedLogEntries`
    /// right after startup, so keep this verification's peak memory flat.
    static constexpr uint64_t batch_size = 10'000;
    for (uint64_t batch_begin = start_idx; batch_begin < end_idx; batch_begin += batch_size)
    {
        const uint64_t batch_end = std::min(batch_begin + batch_size, end_idx);
        auto entries = log_store->log_entries(batch_begin, batch_end);
        if (!entries || entries->size() != batch_end - batch_begin)
        {
            OrphanLogTailConflict conflict;
            conflict.reason = fmt::format(
                "the log store returned {} entries for the range [{}, {}), so the local log tail cannot be verified",
                entries ? entries->size() : 0,
                batch_begin,
                batch_end);
            return conflict;
        }

        for (size_t i = 0; i < entries->size(); ++i)
        {
            auto & entry = (*entries)[i];
            const uint64_t log_idx = batch_begin + i;

            if (!entry || entry->get_val_type() != nuraft::log_val_type::app_log)
                continue;

            KeeperRequestBatchPtr batch;
            try
            {
                /// No `entry` is passed, so this scan neither reads nor drops a parse kept in the entry.
                batch = parseRequestBatch(entry->get_buf(), /*final=*/true);
            }
            catch (...)
            {
                OrphanLogTailConflict conflict;
                conflict.log_idx = log_idx;
                conflict.reason
                    = fmt::format("the entry cannot be parsed ({}), so it cannot be verified", getCurrentExceptionMessage(false));
                return conflict;
            }

            if (!batch)
                continue;

            /// A batch is applied request by request in order, so checking each request against the
            /// removed subtrees in order is the same as checking a tail of single-request entries.
            for (const auto & request_for_session : batch->requests)
            {
                if (!request_for_session.request)
                    continue;

                const auto & request = *request_for_session.request;

                /// `Close` names no path itself: the storage removes every ephemeral node owned by the
                /// session and decrements each parent's `numChildren` / `cversion`
                /// (`prepareRemoveEphemeralNodes`). Two ways this replays differently after orphan cleanup:
                ///  - the session owned a pruned ephemeral: other replicas still remove it (and update its
                ///    parent), we have nothing to remove;
                ///  - the session owns a surviving ephemeral under a repaired parent: the parent's stats
                ///    are updated from a different base, exactly like a sibling `Remove` in the tail.
                if (request.getOpNum() == Coordination::OpNum::Close)
                {
                    const auto session_id = request_for_session.session_id;
                    if (std::binary_search(removed_orphan_ephemeral_sessions.begin(), removed_orphan_ephemeral_sessions.end(), session_id))
                    {
                        OrphanLogTailConflict found;
                        found.log_idx = log_idx;
                        found.op_num = std::string{Coordination::opNumToString(request.getOpNum())};
                        found.reason = fmt::format(
                            "the entry closes session {} which owned ephemeral nodes that were removed from the snapshot, so the close "
                            "would no longer remove them and update their parents' stats",
                            session_id);
                        return found;
                    }

                    std::vector<std::string> session_ephemerals;
                    {
                        std::lock_guard ephemeral_lock(storage->ephemeral_mutex);
                        if (auto ephemerals_it = storage->committed_ephemerals.find(session_id);
                            ephemerals_it != storage->committed_ephemerals.end())
                            session_ephemerals.assign(ephemerals_it->second.begin(), ephemerals_it->second.end());
                    }
                    std::sort(session_ephemerals.begin(), session_ephemerals.end());

                    for (const auto & ephemeral_path : session_ephemerals)
                    {
                        const auto parent = Coordination::parentNodePath(ephemeral_path);
                        for (const auto & subtree_root : removed_orphan_subtree_roots)
                        {
                            if (conflictsWithRemovedSubtree(ephemeral_path, RequestPathKind::NodeAndChildren, subtree_root)
                                || conflictsWithRemovedSubtree(parent, RequestPathKind::ParentStats, subtree_root))
                            {
                                OrphanLogTailConflict found;
                                found.log_idx = log_idx;
                                found.op_num = std::string{Coordination::opNumToString(request.getOpNum())};
                                found.request_path = ephemeral_path;
                                found.subtree_root = subtree_root;
                                found.reason = fmt::format(
                                    "the entry closes session {} which owns this ephemeral node under a parent whose children were removed "
                                    "from the snapshot, so the parent's stats would be updated from a repaired base",
                                    session_id);
                                return found;
                            }
                        }
                    }
                    continue;
                }

                std::optional<OrphanLogTailConflict> conflict;
                const bool recognised = forEachRequestPath(
                    request,
                    [&](std::string_view path, RequestPathKind kind)
                    {
                        if (conflict)
                            return;

                        /// Every request routed here carries a real path (the ones that do not are handled
                        /// above), so this means a new request type was added without deciding which group it
                        /// belongs to. Fail closed explicitly rather than leaning on what `matchPath` happens
                        /// to return for an empty path.
                        if (path.empty())
                        {
                            OrphanLogTailConflict empty_path;
                            empty_path.log_idx = log_idx;
                            empty_path.op_num = std::string{Coordination::opNumToString(request.getOpNum())};
                            empty_path.reason = "the request has no path, so the nodes it touches cannot be determined";
                            conflict = std::move(empty_path);
                            return;
                        }

                        for (const auto & subtree_root : removed_orphan_subtree_roots)
                        {
                            if (conflictsWithRemovedSubtree(path, kind, subtree_root))
                            {
                                /// Some create/remove variants are no-ops that return before touching the
                                /// parent's stats. `CreateIfNotExists` returns `ZOK` without modifying the
                                /// parent when the target already exists; `TryRemove` returns `ZOK` and
                                /// `Remove` returns `ZNONODE` when the target does not exist. In all three
                                /// cases the request replays identically after orphan cleanup, so the
                                /// `ParentStats` conflict is a false positive.
                                ///
                                /// We check the committed snapshot state: the log tail has not been replayed
                                /// yet, so the snapshot reflects the last committed tree. An earlier tail
                                /// entry that flips this node's existence would itself conflict with the same
                                /// removed subtree (it is a create/remove under the repaired parent) and
                                /// would have already been reported, so reaching this point means no earlier
                                /// entry has changed the node.
                                if (kind == RequestPathKind::ParentStats)
                                {
                                    const auto op = request.getOpNum();
                                    const auto target = request.getPath();
                                    const bool target_exists = storage->nodes_storage->getCommittedNodeSimple(target, nullptr, nullptr);

                                    if (op == Coordination::OpNum::CreateIfNotExists && target_exists)
                                        return;

                                    if ((op == Coordination::OpNum::TryRemove || op == Coordination::OpNum::Remove) && !target_exists)
                                        return;

                                    if (op == Coordination::OpNum::Increment && target_exists)
                                        return;
                                }

                                OrphanLogTailConflict found;
                                found.log_idx = log_idx;
                                found.op_num = std::string{Coordination::opNumToString(request.getOpNum())};
                                found.request_path = std::string{path};
                                found.subtree_root = subtree_root;
                                found.reason = kind == RequestPathKind::ParentStats
                                    ? "the entry creates or removes a node under a parent whose children were removed from the snapshot, "
                                      "so the parent's stats would be updated from a repaired base"
                                    : "the entry references a path that was removed from the snapshot, or the parent of one";
                                conflict = std::move(found);
                                return;
                            }
                        }
                    });

                if (!recognised)
                {
                    OrphanLogTailConflict unrecognised;
                    unrecognised.log_idx = log_idx;
                    unrecognised.op_num = std::string{Coordination::opNumToString(request.getOpNum())};
                    unrecognised.reason = "the request type is not recognised, so the paths it touches cannot be determined";
                    return unrecognised;
                }

                if (conflict)
                    return conflict;
            }
        }

        if ((batch_end - start_idx) % 50'000 == 0)
            LOG_TRACE(log, "Verified {}/{} entries", batch_end - start_idx, end_idx - start_idx);
    }

    LOG_INFO(
        log,
        "Verified local log entries [{}, {}): none of them reference the {} removed orphaned subtree root(s)",
        start_idx,
        end_idx,
        removed_orphan_subtree_roots.size());

    persistRepairedSnapshot();

    /// One-shot startup token: clearing makes a second call a no-op and keeps a stale value from
    /// surviving into a later `apply_snapshot` that replaces `storage`.
    removed_orphan_subtree_roots.clear();
    removed_orphan_subtree_roots.shrink_to_fit();
    removed_orphan_ephemeral_sessions.clear();
    removed_orphan_ephemeral_sessions.shrink_to_fit();
    return {};
}

namespace
{

/// Macros to construct timed lock guards for state_machine_storage_mutex with appropriate ProfileEvents.
/// We cannot use a factory function because TSA does not track lock ownership across function boundaries.
#define KEEPER_STORAGE_LOCK_EXCLUSIVE(name) \
    ProfiledExclusiveLock name(state_machine_storage_mutex, ProfileEvents::KeeperStorageLockWaitMicroseconds)

#define KEEPER_STORAGE_LOCK_SHARED(name) \
    ProfiledSharedLock name(state_machine_storage_mutex, ProfileEvents::KeeperStorageSharedLockWaitMicroseconds)

union XidHelper
{
    struct
    {
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_BIG_ENDIAN__
        uint32_t upper;
        uint32_t lower;
#else
        uint32_t lower;
        uint32_t upper;
#endif
    } parts;
    int64_t xid;
};

}

nuraft::ptr<nuraft::buffer> KeeperStateMachine::pre_commit(uint64_t log_idx, nuraft::buffer & data)
{
    return preCommitImpl(log_idx, data, nullptr);
}

nuraft::ptr<nuraft::buffer> KeeperStateMachine::pre_commit_ext(const nuraft::state_machine::ext_op_params & params)
{
    return preCommitImpl(params.log_idx, *params.data, params.entry.get());
}

nuraft::ptr<nuraft::buffer> KeeperStateMachine::preCommitImpl(uint64_t log_idx, nuraft::buffer & data, nuraft::log_entry * entry)
{
    LockMemoryExceptionInThread blocker{VariableContext::Global};

    const UInt64 start_time_us = ZooKeeperOpentelemetrySpans::now();

    double sleep_probability = keeper_context->getPrecommitSleepProbabilityForTesting();
    int64_t sleep_ms = keeper_context->getPrecommitSleepMillisecondsForTesting();
    if (sleep_ms != 0 && sleep_probability != 0)
    {
        std::uniform_real_distribution<double> distribution{0., 1.};
        if (distribution(thread_local_rng) > (1 - sleep_probability))
        {
            LOG_WARNING(log, "Precommit sleep enabled, will pause for {} ms", sleep_ms);
            std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
        }
    }

    auto result = nuraft::buffer::alloc(sizeof(log_idx));
    nuraft::buffer_serializer ss(result);
    ss.put_u64(log_idx);

    /// Don't preprocess anything until the first commit when we will manually pre_commit and commit
    /// all needed logs
    if (!keeper_context->localLogsPreprocessed())
        return result;

    auto batch = parseRequestBatch(data, /*final=*/false, nullptr, nullptr, entry);
    assignZxidToLegacyEntry(*batch, log_idx);
    batch->log_idx = log_idx;

    const auto maybe_log_opentelemetry_spans = [&](OpenTelemetry::SpanStatus status, const std::string & error_message)
    {
        for (const auto & request_for_session : batch->requests)
        {
            ZooKeeperOpentelemetrySpans::record(
                KeeperSpan::PreCommit,
                request_for_session.request->tracing_context.get(),
                start_time_us,
                [&]
                {
                    return std::vector<OpenTelemetry::SpanAttribute>{
                        {"keeper.operation", Coordination::opNumToString(request_for_session.request->getOpNum())},
                        {"keeper.session_id", request_for_session.session_id},
                        {"keeper.xid", request_for_session.request->xid},
                        {"raft.log_idx", log_idx},
                    };
                },
                status,
                error_message);
        }
    };

    try
    {
        preprocessBatch(*batch, /*lock_mutex=*/ true);
    }
    catch (...)
    {
        maybe_log_opentelemetry_spans(OpenTelemetry::SpanStatus::ERROR, getCurrentExceptionMessage(true));
        throw;
    }

    maybe_log_opentelemetry_spans(OpenTelemetry::SpanStatus::OK, "");

    return result;
}

nuraft::ptr<nuraft::buffer> KeeperStateMachine::serializeRequestInOldFormat(const KeeperRequestForSession & request_for_session)
{
    DB::WriteBufferFromNuraftBuffer write_buf;
    DB::writeIntBinary(request_for_session.session_id, write_buf);

    const auto & request = request_for_session.request;
    size_t request_size = sizeof(uint32_t) + Coordination::size(request->getOpNum()) + request->sizeImpl();
    Coordination::write(static_cast<int32_t>(request_size), write_buf);

    XidHelper xid_helper{.xid = request->xid};
    Coordination::write(xid_helper.parts.lower, write_buf);

    Coordination::write(request->getOpNum(), write_buf);
    request->writeImpl(write_buf);

    DB::writeIntBinary(request_for_session.time, write_buf);
    /// we fill with dummy values to eliminate unnecessary copy later on when we will write correct values
    DB::writeIntBinary(static_cast<int64_t>(0), write_buf); /// zxid
    DB::writeIntBinary(static_cast<uint8_t>(KeeperDigestVersion::NO_DIGEST), write_buf); /// digest version or NO_DIGEST flag
    DB::writeIntBinary(static_cast<uint64_t>(0), write_buf); /// digest value

    /// Write upper part of XID if either:
    /// 1. use_xid_64
    /// 2. !use_xid_64 && request->tracing_context -> pass zeroes
    if (request_for_session.use_xid_64 || request->tracing_context)
    {
        Coordination::write(xid_helper.parts.upper, write_buf);
    }

    if (request->tracing_context)
    {
        request->tracing_context->serialize(write_buf);
    }

    /// if new fields are added, update KeeperStateMachine::ZooKeeperLogSerializationVersion along with parseRequestInOldFormat,
    /// patchSerializedRequestBatch and the PreAppendLogLeader callback handler (which adds bytes missing in older versions)
    return write_buf.getBuffer();
}

KeeperRequestBatchPtr KeeperStateMachine::parseRequestInOldFormat(
    nuraft::buffer & data,
    bool final,
    ZooKeeperLogSerializationVersion * serialization_version,
    size_t * patched_fields_offset,
    nuraft::log_entry * entry)
{
    ReadBufferFromNuraftBuffer buffer(data);
    int64_t session_id = 0;
    readIntBinary(session_id, buffer);

    int32_t length = 0;
    Coordination::read(length, buffer);
    if (length < static_cast<int32_t>(sizeof(uint32_t)))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted log entry: invalid request length {}", length);

    /// because of backwards compatibility, only 32bit xid could be written
    /// for that reason we serialize XID in 2 parts:
    /// - lower: 32 least significant bits of 64bit XID OR 32bit XID
    /// - upper: 32 most significant bits of 64bit XID
    XidHelper xid_helper{};
    Coordination::read(xid_helper.parts.lower, buffer);

    /// go to end of the buffer and read extra information including second part of XID
    auto buffer_position = buffer.getPosition();
    buffer.seek(length - sizeof(uint32_t), SEEK_CUR);

    if (patched_fields_offset)
        *patched_fields_offset = buffer.getPosition();

    using enum ZooKeeperLogSerializationVersion;
    ZooKeeperLogSerializationVersion version = INITIAL;

    int64_t time = 0;
    int64_t zxid = 0;
    KeeperDigest digest;

    if (!buffer.eof())
    {
        version = WITH_TIME;
        readIntBinary(time, buffer);
    }
    else
        time = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

    if (!buffer.eof())
    {
        version = WITH_ZXID_DIGEST;

        readIntBinary(zxid, buffer);

        if (buffer.eof())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Corrupted log entry: zxid is not followed by a digest");

        readIntBinary(digest.version, buffer);
        if (digest.version != KeeperDigestVersion::NO_DIGEST || !buffer.eof())
            readIntBinary(digest.value, buffer);
    }

    if (!buffer.eof())
    {
        version = WITH_XID_64;
        Coordination::read(xid_helper.parts.upper, buffer);
    }
    else
    {
        xid_helper.xid = static_cast<int32_t>(xid_helper.parts.lower);
    }

    std::shared_ptr<OpenTelemetry::TracingContext> tracing_context;
    if (!buffer.eof())
    {
        version = WITH_OPTIONAL_TRACING_CONTEXT;

        tracing_context = std::make_shared<OpenTelemetry::TracingContext>();
        tracing_context->deserialize(buffer);
    }

    if (serialization_version)
        *serialization_version = version;

    const int64_t xid = xid_helper.xid;

    if (entry && entry->user_data)
    {
        auto batch = std::static_pointer_cast<KeeperRequestBatch>(entry->user_data);
        chassert(batch->requests.size() == 1);
        /// Reapply the patchable fields on every parse: the leader may have patched the
        /// buffer in place since a previous parse cached the entry.
        batch->first_zxid = zxid;
        batch->digest = digest;
        if (final)
            entry->user_data.reset();
        return batch;
    }

    buffer.seek(buffer_position, SEEK_SET);

    Coordination::OpNum opnum = {};
    Coordination::read(opnum, buffer);

    auto batch = std::make_shared<KeeperRequestBatch>();
    batch->first_zxid = zxid;
    batch->digest = digest;
    auto & request_for_session = batch->requests.emplace_back();
    request_for_session.session_id = session_id;
    request_for_session.time = time;
    request_for_session.request = Coordination::ZooKeeperRequestFactory::instance().get(opnum);
    request_for_session.request->xid = xid;
    request_for_session.request->readImpl(buffer);

    if (tracing_context)
        request_for_session.request->tracing_context = std::move(tracing_context);

    if (entry && !final)
        entry->user_data = batch;

    return batch;
}

std::vector<nuraft::ptr<nuraft::buffer>> KeeperStateMachine::serializeRequestBatch(const KeeperRequestBatch & batch, uint64_t log_entry_version)
{
    chassert(!batch.requests.empty());

    if (log_entry_version > MAX_SUPPORTED_LOG_ENTRY_VERSION)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported log entry version {}", log_entry_version);

    if (log_entry_version == 0)
    {
        /// Legacy format: one log entry per request, for compatibility with older servers.
        std::vector<nuraft::ptr<nuraft::buffer>> entries;
        entries.reserve(batch.requests.size());
        for (const auto & request_for_session : batch.requests)
            entries.push_back(serializeRequestInOldFormat(request_for_session));
        return entries;
    }

    DB::WriteBufferFromNuraftBuffer write_buf;

    writeIntBinary(BATCH_ENTRY_MARKER_BASE + static_cast<int64_t>(log_entry_version), write_buf);
    /// See `BATCH_ENTRY_MARKER_BASE` for the rules of changing this format.
    constexpr uint32_t header_size = BATCH_ENTRY_PATCHABLE_FIELDS_OFFSET
        + sizeof(int64_t) /*first_zxid*/ + sizeof(uint8_t) + sizeof(uint64_t) /*digest*/
        + sizeof(int64_t) /*committed_log_idx*/ + sizeof(int32_t) /*dispatcher_server_id*/
        + sizeof(uint32_t) /*request count*/;
    writeIntBinary(header_size, write_buf);

    /// Patchable fields. On the dispatcher side these are placeholders (zxids are not assigned
    /// yet); the leader overwrites them in place in the PreAppendLogLeader callback
    /// (patchSerializedRequestBatch).
    chassert(write_buf.offset() == BATCH_ENTRY_PATCHABLE_FIELDS_OFFSET);
    writeIntBinary(batch.first_zxid, write_buf);
    writeIntBinary(static_cast<uint8_t>(batch.digest.version), write_buf);
    writeIntBinary(batch.digest.value, write_buf);
    writeIntBinary(batch.committed_log_idx, write_buf);

    writeIntBinary(batch.dispatcher_server_id, write_buf);
    writeIntBinary(static_cast<uint32_t>(batch.requests.size()), write_buf);

    for (const auto & request_for_session : batch.requests)
    {
        const auto & request = request_for_session.request;

        writeIntBinary(request_for_session.session_id, write_buf);
        writeIntBinary(request->xid, write_buf);
        writeIntBinary(request_for_session.time, write_buf);

        writeIntBinary(static_cast<uint8_t>(request->tracing_context != nullptr), write_buf);
        if (request->tracing_context)
            request->tracing_context->serialize(write_buf);

        /// Similarly to header_size, new fields can be added after the request.
        uint32_t request_size = static_cast<uint32_t>(Coordination::size(request->getOpNum()) + request->sizeImpl());
        writeIntBinary(request_size, write_buf);
        Coordination::write(request->getOpNum(), write_buf);
        request->writeImpl(write_buf);
    }

    return {write_buf.getBuffer()};
}

void KeeperStateMachine::patchSerializedRequestBatch(
    nuraft::buffer & data, ZooKeeperLogSerializationVersion serialization_version, size_t patched_fields_offset, const KeeperRequestBatch & batch)
{
    chassert(data.size() > patched_fields_offset);
    if (serialization_version < KeeperStateMachine::ZooKeeperLogSerializationVersion::REQUEST_BATCH)
        chassert(batch.requests.size() == 1);

    auto * fields_start = reinterpret_cast<BufferBase::Position>(data.data_begin() + patched_fields_offset);
    WriteBufferFromPointer write_buf(fields_start, data.size() - patched_fields_offset);
    if (serialization_version < KeeperStateMachine::ZooKeeperLogSerializationVersion::REQUEST_BATCH)
        writeIntBinary(batch.requests[0].time, write_buf);
    writeIntBinary(batch.first_zxid, write_buf);
    writeIntBinary(static_cast<uint8_t>(batch.digest.version), write_buf);
    writeIntBinary(batch.digest.value, write_buf);
    if (serialization_version >= KeeperStateMachine::ZooKeeperLogSerializationVersion::REQUEST_BATCH)
        writeIntBinary(batch.committed_log_idx, write_buf);
    write_buf.finalize();
}

KeeperRequestBatchPtr KeeperStateMachine::parseRequestBatch(
    nuraft::buffer & data,
    bool final,
    ZooKeeperLogSerializationVersion * serialization_version,
    size_t * patched_fields_offset,
    nuraft::log_entry * entry)
{
    ReadBufferFromNuraftBuffer buffer(data);

    int64_t marker = 0;
    readIntBinary(marker, buffer);

    if (marker >= BATCH_ENTRY_MARKER_BASE + BATCH_ENTRY_VERSION_RANGE)
    {
        /// Legacy format: the entry is a single request, and `marker` is its session id.
        /// For legacy versions `patched_fields_offset` is the request end position; which
        /// patchable fields follow it is determined by `serialization_version`.
        return parseRequestInOldFormat(data, final, serialization_version, patched_fields_offset, entry);
    }

    const auto batch_version = static_cast<uint64_t>(marker - BATCH_ENTRY_MARKER_BASE);
    if (batch_version != 1)
        throw Exception(
            ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Unsupported batch log entry version {} (supported: 1). Upgrade all servers in the cluster "
            "before increasing `write_log_entry_version`",
            batch_version);

    if (serialization_version)
        *serialization_version = ZooKeeperLogSerializationVersion::REQUEST_BATCH;
    if (patched_fields_offset)
        *patched_fields_offset = BATCH_ENTRY_PATCHABLE_FIELDS_OFFSET;

    uint32_t header_size = 0;
    readIntBinary(header_size, buffer);

    int64_t committed_log_idx = 0;
    int64_t first_zxid = 0;
    KeeperDigest digest;
    readIntBinary(first_zxid, buffer);
    uint8_t digest_version = 0;
    readIntBinary(digest_version, buffer);
    digest.version = static_cast<KeeperDigestVersion>(digest_version);
    readIntBinary(digest.value, buffer);
    readIntBinary(committed_log_idx, buffer);

    int32_t dispatcher_server_id = -1;
    readIntBinary(dispatcher_server_id, buffer);
    uint32_t request_count = 0;
    readIntBinary(request_count, buffer);

    /// Skip header fields appended by future format extensions.
    if (header_size < static_cast<size_t>(buffer.getPosition()) || header_size > data.size())
        throw Exception(
            ErrorCodes::CORRUPTED_DATA, "Corrupted batch log entry: invalid header size {} in entry of {} bytes", header_size, data.size());
    buffer.seek(header_size, SEEK_SET);

    /// Loose lower bound on the serialized size of one request, only used to reject corrupted
    /// counts before reserving memory.
    constexpr size_t min_request_record_size = 3 * sizeof(int64_t) + sizeof(uint8_t) + sizeof(uint32_t) + sizeof(int32_t);
    if (request_count == 0 || request_count > (data.size() - header_size) / min_request_record_size)
        throw Exception(
            ErrorCodes::CORRUPTED_DATA, "Corrupted batch log entry: {} requests don't fit in {} bytes", request_count, data.size());

    /// Reapply the patchable fields on every parse: the leader may have patched the buffer in
    /// place since a previous parse cached the batch.
    const auto update_patched_fields = [&](KeeperRequestBatch & batch)
    {
        batch.committed_log_idx = committed_log_idx;
        batch.first_zxid = first_zxid;
        batch.digest = digest;
    };

    if (entry && entry->user_data)
    {
        auto batch = std::static_pointer_cast<KeeperRequestBatch>(entry->user_data);
        chassert(batch->requests.size() == request_count);
        update_patched_fields(*batch);
        if (final)
            entry->user_data.reset();
        return batch;
    }

    auto batch = std::make_shared<KeeperRequestBatch>();
    batch->dispatcher_server_id = dispatcher_server_id;
    batch->requests.reserve(request_count);

    for (uint32_t i = 0; i < request_count; ++i)
    {
        auto & request_for_session = batch->requests.emplace_back();
        readIntBinary(request_for_session.session_id, buffer);
        int64_t xid = 0;
        readIntBinary(xid, buffer);
        readIntBinary(request_for_session.time, buffer);

        uint8_t has_tracing_context = 0;
        readIntBinary(has_tracing_context, buffer);
        std::shared_ptr<OpenTelemetry::TracingContext> tracing_context;
        if (has_tracing_context)
        {
            tracing_context = std::make_shared<OpenTelemetry::TracingContext>();
            tracing_context->deserialize(buffer);
        }

        uint32_t request_size = 0;
        readIntBinary(request_size, buffer);
        const size_t body_end_position = static_cast<size_t>(buffer.getPosition()) + request_size;
        if (body_end_position > data.size())
            throw Exception(
                ErrorCodes::CORRUPTED_DATA, "Corrupted batch log entry: request {} of {} exceeds the entry", i, request_count);

        Coordination::OpNum opnum = {};
        Coordination::read(opnum, buffer);
        request_for_session.request = Coordination::ZooKeeperRequestFactory::instance().get(opnum);
        request_for_session.request->xid = xid;
        request_for_session.request->readImpl(buffer);
        if (static_cast<size_t>(buffer.getPosition()) > body_end_position)
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Corrupted batch log entry: request {} of {} has declared size {} but parsing consumed more",
                i,
                request_count,
                request_size);
        /// Skip request fields appended by future format extensions.
        buffer.seek(body_end_position, SEEK_SET);

        if (tracing_context)
            request_for_session.request->tracing_context = std::move(tracing_context);
    }

    if (static_cast<size_t>(buffer.getPosition()) != data.size())
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Corrupted batch log entry: {} bytes left over after parsing {} requests",
            data.size() - buffer.getPosition(),
            request_count);

    update_patched_fields(*batch);

    if (entry && !final)
        entry->user_data = batch;

    return batch;
}

std::optional<KeeperDigest> KeeperStateMachine::preprocessBatch(const KeeperRequestBatch & batch, bool lock_mutex) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    /// `findOrphanConflictInLogTail` must have run (and cleared this) before any request is
    /// preprocessed. If it did not, orphaned nodes were removed from the snapshot without verifying the
    /// local log tail against them -- see `KeeperServer::startup`.
    chassert(removed_orphan_subtree_roots.empty());
    chassert(!batch.requests.empty());
    chassert(batch.first_zxid != 0);

    std::optional<KeeperDigest> digest_after_preprocessing;
    try
    {
        ProfiledSharedLock lock(state_machine_storage_mutex, ProfileEvents::KeeperStorageSharedLockWaitMicroseconds, std::defer_lock);
        if (lock_mutex)
            lock.lock();

        digest_after_preprocessing = storage->preprocessBatch(batch, /*check_acl=*/true);
    }
    catch (...)
    {
        LOG_FATAL(
            log,
            "Failed to preprocess stored log at index {}: {}",
            batch.log_idx,
            getCurrentExceptionMessage(true, true, false));
        LOG_FATAL(log, "Aborting to avoid inconsistent state");
        abort();
    }

    if (!digest_after_preprocessing)
        return std::nullopt;

    if (keeper_context->digestEnabled())
        assertDigest(batch, *digest_after_preprocessing, "preprocessing");

    return digest_after_preprocessing;
}

void KeeperStateMachine::reconfigure(const KeeperRequestForSession & request_for_session)
{
    KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
    KeeperResponseForSession response = processReconfiguration(request_for_session);
    if (response_callback)
        response_callback(std::move(response));
}

KeeperResponseForSession KeeperStateMachine::processReconfiguration(
    const KeeperRequestForSession & request_for_session)
{
    ProfileEvents::increment(ProfileEvents::KeeperReconfigRequest);

    const auto & request = static_cast<const Coordination::ZooKeeperReconfigRequest &>(*request_for_session.request);
    const int64_t session_id = request_for_session.session_id;
    /// Reconfig requests don't go through raft, so they have no zxid.
    const int64_t zxid = 0;

    using enum Coordination::Error;
    auto bad_request = [&](Coordination::Error code = ZBADARGUMENTS) -> KeeperResponseForSession
    {
        auto res = std::make_shared<Coordination::ZooKeeperReconfigResponse>();
        res->xid = request.xid;
        res->zxid = zxid;
        res->error = code;
        return { session_id, std::move(res) };
    };

    if (!storage->checkCommittedACL(keeper_config_path, Coordination::ACL::Write, session_id))
        return bad_request(ZNOAUTH);

    KeeperDispatcher & dispatcher = *keeper_context->getDispatcher();
    if (!dispatcher.reconfigEnabled())
        return bad_request(ZUNIMPLEMENTED);
    if (request.version != -1)
        return bad_request(ZBADVERSION);

    const bool has_new_members = !request.new_members.empty();
    const bool has_joining = !request.joining.empty();
    const bool has_leaving = !request.leaving.empty();
    const bool incremental_reconfig = (has_joining || has_leaving) && !has_new_members;
    if (!incremental_reconfig)
        return bad_request();

    const ClusterConfigPtr config = getClusterConfig();
    if (!config) // Server can be uninitialized yet
        return bad_request();

    ClusterUpdateActions updates;

    if (has_joining)
    {
        if (auto join_updates = joiningToClusterUpdates(config, request.joining); !join_updates.empty())
            moveExtend(updates, std::move(join_updates));
        else
            return bad_request();
    }

    if (has_leaving)
    {
        if (auto leave_updates = leavingToClusterUpdates(config, request.leaving); !leave_updates.empty())
            moveExtend(updates, std::move(leave_updates));
        else
            return bad_request();
    }

    if (!isValidClusterUpdate(config, updates, dispatcher.getLeaderID()))
        return bad_request();

    auto response = std::make_shared<Coordination::ZooKeeperReconfigResponse>();
    response->xid = request.xid;
    response->zxid = zxid;
    response->error = Coordination::Error::ZOK;
    response->value = serializeClusterConfig(config, updates);

    dispatcher.pushClusterUpdates(std::move(updates));
    return { session_id, std::move(response) };
}

nuraft::ptr<nuraft::buffer> KeeperStateMachine::commit(const uint64_t log_idx, nuraft::buffer & data)
{
    return commitImpl(log_idx, data, nullptr);
}

nuraft::ptr<nuraft::buffer> KeeperStateMachine::commit_ext(const nuraft::state_machine::ext_op_params & params)
{
    return commitImpl(params.log_idx, *params.data, params.entry.get());
}

nuraft::ptr<nuraft::buffer> KeeperStateMachine::commitImpl(uint64_t log_idx, nuraft::buffer & data, nuraft::log_entry * entry)
{
    auto batch = parseRequestBatch(data, true, nullptr, nullptr, entry);
    assignZxidToLegacyEntry(*batch, log_idx);
    batch->log_idx = log_idx;

    if (!keeper_context->localLogsPreprocessed() && !preprocessBatch(*batch, /*lock_mutex=*/ true))
        return nullptr;

    /// Responses are only needed on the server that owns the batch's client sessions (the one
    /// whose dispatcher produced the batch); other servers would just discard them in their
    /// response threads. -1 means the owner is unknown (e.g. a legacy log entry), then produce
    /// responses everywhere. `Close` is the exception: `sessionCleanerTask` on the leader sends
    /// it for sessions whose connection is on another server, so its response is always produced.
    const bool produce_responses = batch->dispatcher_server_id == -1
        || batch->dispatcher_server_id == keeper_context->getServerID();

    for (size_t request_idx = 0; request_idx < batch->requests.size(); ++request_idx)
    {
        const UInt64 start_time_us = ZooKeeperOpentelemetrySpans::now();

        const auto & request_for_session = batch->requests[request_idx];
        bool is_last_in_batch = request_idx + 1 == batch->requests.size();

        const auto maybe_log_opentelemetry_span = [&](OpenTelemetry::SpanStatus status, const std::string & error_message)
        {
            ZooKeeperOpentelemetrySpans::record(
                KeeperSpan::Commit,
                request_for_session.request->tracing_context.get(),
                start_time_us,
                [&]
                {
                    return std::vector<OpenTelemetry::SpanAttribute>{
                        {"keeper.operation", Coordination::opNumToString(request_for_session.request->getOpNum())},
                        {"keeper.session_id", request_for_session.session_id},
                        {"keeper.xid", request_for_session.request->xid},
                        {"raft.log_idx", log_idx},
                    };
                },
                status,
                error_message);
        };

        try
        {
            const auto op_num = request_for_session.request->getOpNum();
            if (op_num == Coordination::OpNum::SessionID)
            {
                const Coordination::ZooKeeperSessionIDRequest & session_id_request
                    = dynamic_cast<const Coordination::ZooKeeperSessionIDRequest &>(*request_for_session.request);

                KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
                int64_t session_id = storage->getSessionID(session_id_request.session_timeout_ms);
                LOG_DEBUG(log, "Session ID response {} with timeout {}", session_id, session_id_request.session_timeout_ms);

                if (produce_responses && response_callback)
                {
                    std::shared_ptr<Coordination::ZooKeeperSessionIDResponse> response
                        = std::dynamic_pointer_cast<Coordination::ZooKeeperSessionIDResponse>(session_id_request.makeResponse());
                    response->session_id = session_id;
                    KeeperResponseForSession response_for_session;
                    response_for_session.session_id = -1;
                    response_for_session.response = std::move(response);
                    response_for_session.request = request_for_session.request;
                    response_callback(std::move(response_for_session));
                }

                if (is_last_in_batch)
                    storage->endProcessBatch(*batch);
            }
            else
            {
                KEEPER_STORAGE_LOCK_SHARED(lock);
                ProfiledExclusiveLock response_lock(process_and_responses_lock, ProfileEvents::KeeperProcessAndResponsesLockWaitMicroseconds);
                KeeperResponsesForSessions responses_for_sessions = storage->processOneRequest(
                    request_for_session.request, request_for_session.session_id, batch->getZxid(request_idx), produce_responses);
                for (auto & response_for_session : responses_for_sessions)
                {
                    if (response_for_session.response->xid != Coordination::WATCH_XID)
                        response_for_session.request = request_for_session.request;

                    if (response_callback)
                        response_callback(std::move(response_for_session));
                }

                if (is_last_in_batch)
                    storage->endProcessBatch(*batch);
            }

            ProfileEvents::increment(ProfileEvents::KeeperCommits);

            if (commit_callback)
                commit_callback(log_idx, request_for_session, batch->dispatcher_server_id);
        }
        catch (...)
        {
            maybe_log_opentelemetry_span(OpenTelemetry::SpanStatus::ERROR, getCurrentExceptionMessage(true));
            tryLogCurrentException(log, fmt::format("Failed to commit stored log at index {}", log_idx));
            throw;
        }

        maybe_log_opentelemetry_span(OpenTelemetry::SpanStatus::OK, "");
    }

    keeper_context->setLastCommitIndex(log_idx);
    releaseReceivedSnapshotCoveredByCommits(log_idx);

    return nullptr;
}

bool KeeperStateMachine::apply_snapshot(nuraft::snapshot & s)
{
    Stopwatch watch;
    SCOPE_EXIT({ ProfileEvents::increment(ProfileEvents::KeeperSnapshotApplyMicroseconds, watch.elapsedMicroseconds()); });

    try
    {
        LOG_DEBUG(log, "Applying snapshot {}", s.get_last_log_idx());

        bool snapshot_apply_finished = false;
        SCOPE_EXIT({
            if (!snapshot_apply_finished)
                ProfileEvents::increment(ProfileEvents::KeeperSnapshotApplysFailed);
        });

        /// Consume the pending install context for THIS snapshot (matched by identity) on every
        /// exit; a different identity belongs to another install. Runs after inner lock_guards unwind.
        SCOPE_EXIT({
            std::lock_guard lock(snapshots_lock);
            if (pending_snapshot_to_apply && sameSnapshotIdentity(*pending_snapshot_to_apply, s))
            {
                pending_snapshot_to_apply.reset();
                pending_snapshot_to_apply_log_idx.store(0, std::memory_order_relaxed);
                /// Release the pending-install retention protection; on a successful apply the
                /// mark already advanced to this index and protects it as the mark instead.
                snapshot_manager.setProtectedPendingSnapshotIndex(0);
            }
        });

        const auto validate_pending_snapshot_to_apply = [&]() TSA_REQUIRES(snapshots_lock)
        {
            if (!pending_snapshot_to_apply)
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Required to apply snapshot with last log index {}, but there is no pending snapshot "
                    "saved by a preceding save_logical_snp_obj",
                    s.get_last_log_idx());
            }
            if (s.get_last_log_idx() > pending_snapshot_to_apply->get_last_log_idx())
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Required to apply snapshot with last log index {}, but the pending snapshot saved by "
                    "save_logical_snp_obj is for smaller log index {}",
                    s.get_last_log_idx(),
                    pending_snapshot_to_apply->get_last_log_idx());
            }
            if (s.get_last_log_idx() < pending_snapshot_to_apply->get_last_log_idx())
            {
                /// A newer install's save displaced this pending context (NuRaft drops its lock
                /// between save and apply). Skip-as-success is sound only when local commits
                /// already cover the snapshot; otherwise fail closed — NuRaft exits the process
                /// and `init` recovers from the displacing install, which is fully saved on disk.
                const auto last_committed = keeper_context->lastCommittedIndex();
                if (last_committed >= s.get_last_log_idx())
                {
                    LOG_INFO(
                        log,
                        "A pending snapshot with a larger last log index ({}) was saved after this one and "
                        "local commits (last committed index {}) already cover snapshot {}; skipping its apply",
                        pending_snapshot_to_apply->get_last_log_idx(),
                        last_committed,
                        s.get_last_log_idx());
                    return false;
                }
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Snapshot with last log index {} was displaced by a newer pending snapshot ({}) before it "
                    "could be applied, and local commits (last committed index {}) do not cover it",
                    s.get_last_log_idx(),
                    pending_snapshot_to_apply->get_last_log_idx(),
                    last_committed);
            }

            /// Equal index — require full identity; a term mismatch means the pairing broke.
            if (s.get_last_log_term() != pending_snapshot_to_apply->get_last_log_term())
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Required to apply snapshot with last log index {} and term {}, but the pending snapshot "
                    "saved by save_logical_snp_obj for the same index has term {}",
                    s.get_last_log_idx(),
                    s.get_last_log_term(),
                    pending_snapshot_to_apply->get_last_log_term());
            }

            /// Defensive: an apply at the mark's own index must carry the mark's term, otherwise
            /// storage would silently diverge from what `last_snapshot` advertises.
            if (latest_snapshot_meta
                && s.get_last_log_idx() == latest_snapshot_meta->get_last_log_idx()
                && s.get_last_log_term() != latest_snapshot_meta->get_last_log_term())
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Required to apply snapshot with last log index {} and term {}, but the latest snapshot "
                    "metadata for the same index has term {}",
                    s.get_last_log_idx(),
                    s.get_last_log_term(),
                    latest_snapshot_meta->get_last_log_term());
            }

            return true;
        };

        /// If there are uncommitted log entries above the snapshot, we re-preprocess them in the new
        /// KeeperStorage. This is unusual; normally apply_snapshot is called in order to fast-forward
        /// follower's state to a log_idx far above the tail of this follower's log_store.
        /// Call this with storage mutex locked.
        auto preprocess_uncommitted_entries = [&](uint64_t last_uncommitted_log_idx)
        {
            uint64_t uncommitted_start_idx = s.get_last_log_idx() + 1;
            uint64_t uncommitted_end_idx = last_uncommitted_log_idx + 1;
            preprocessUncommittedLogEntries(uncommitted_start_idx, uncommitted_end_idx, /*lock_mutex=*/ false);
        };

        /// Apply received snapshots in three phases to reduce peak memory:
        /// 1. Under `snapshots_lock`, validate metadata and pin the snapshot file.
        /// 2. Outside locks, read the file and validate its metadata prefix.
        /// 3. Under `snapshots_lock` and exclusive storage lock, drop old storage, deserialize
        ///    replacement storage, replay the tail, and publish the storage.
        /// Any failure after `storage.reset` is not recoverable, so it terminates.
        SnapshotFileInfoPtr snapshot_file_info;
        {
            std::lock_guard lock(snapshots_lock);
            if (!validate_pending_snapshot_to_apply())
            {
                snapshot_apply_finished = true;
                return true;
            }

            snapshot_file_info = getSnapshotPinUnlocked(s.get_last_log_idx());
            if (!snapshot_file_info)
            {
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Required to apply snapshot with last log index {}, but snapshot file info is not available",
                    s.get_last_log_idx());
            }
        }

        auto snapshot_buf = snapshot_manager.deserializeSnapshotBufferFromDisk(*snapshot_file_info);
        auto snapshot_meta_from_buffer = snapshot_manager.deserializeSnapshotMetadataFromBuffer(snapshot_buf);
        if (!sameSnapshotIdentity(*snapshot_meta_from_buffer, s))
        {
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Required to apply snapshot with last log index {} and term {}, but snapshot buffer "
                "metadata has last log index {} and term {}",
                s.get_last_log_idx(), s.get_last_log_term(),
                snapshot_meta_from_buffer->get_last_log_idx(), snapshot_meta_from_buffer->get_last_log_term());
        }

        {
            std::lock_guard lock(snapshots_lock);
            if (!validate_pending_snapshot_to_apply())
            {
                snapshot_apply_finished = true;
                return true;
            }

            {
                KEEPER_STORAGE_LOCK_EXCLUSIVE(storage_lock);

                std::optional<uint64_t> latest_snapshot_meta_index_before_reset;
                if (latest_snapshot_meta)
                    latest_snapshot_meta_index_before_reset = latest_snapshot_meta->get_last_log_idx();
                uint64_t last_uncommitted_log_idx = storage->getLastUncommittedLogIdx();

                try
                {
                    storage.reset();
                    storage = KeeperStorage::create(
                        keeper_context->getCoordinationSettings()[CoordinationSetting::dead_session_check_period_ms].totalMilliseconds(),
                        superdigest, keeper_context, /* initialize_system_nodes */ false);
                    /// A snapshot received from another node must be applied faithfully — orphaned
                    /// nodes must never be removed here, otherwise this replica would diverge.
                    auto snapshot_deserialization_result
                        = snapshot_manager.deserializeSnapshotFromBuffer(snapshot_buf, *storage, /*allow_orphaned_nodes_removal=*/ false);
                    /// This repeats the pre-reset prefix check deliberately. It
                    /// catches future divergence between
                    /// `deserializeSnapshotMetadataFromBuffer` and
                    /// `deserializeSnapshotFromBuffer`.
                    if (!sameSnapshotIdentity(*snapshot_deserialization_result.snapshot_meta, s))
                        throw Exception(
                            ErrorCodes::LOGICAL_ERROR,
                            "Required to apply snapshot with last log index {} and term {}, but fully "
                            "deserialized snapshot metadata has last log index {} and term {}",
                            s.get_last_log_idx(), s.get_last_log_term(),
                            snapshot_deserialization_result.snapshot_meta->get_last_log_idx(),
                            snapshot_deserialization_result.snapshot_meta->get_last_log_term());

                    snapshot_buf = nullptr;
                    preprocess_uncommitted_entries(last_uncommitted_log_idx);
                    /// An apply may legitimately target an index at or below the mark — never regress.
                    advanceLatestSnapshotMeta(snapshot_deserialization_result.snapshot_meta);

                    {
                        std::lock_guard cluster_config_guard(cluster_config_lock);
                        setClusterConfig(snapshot_deserialization_result.cluster_config, /*from_snapshot=*/ true);
                    }
                }
                catch (...)
                {
                    LOG_FATAL(
                        log,
                        "Failed to apply snapshot {} after dropping old `KeeperStorage` "
                        "(latest snapshot metadata index before reset: {}): {}. Terminating to avoid inconsistent Keeper state",
                        s.get_last_log_idx(),
                        latest_snapshot_meta_index_before_reset ? std::to_string(*latest_snapshot_meta_index_before_reset) : "(None)",
                        getCurrentExceptionMessage(true, true, false));
                    std::terminate();
                }
            }

            snapshot_loader_info.reset();
            snapshot_loader_info_log_idx = 0;
            cancelIfHasUnfinishedSnapshotReceive();
        }

        ProfileEvents::increment(ProfileEvents::KeeperSnapshotApplys);
        keeper_context->setLastCommitIndex(s.get_last_log_idx());
        snapshot_apply_finished = true;
        return true;
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to apply snapshot");
        /// (It doesn't really matter if we throw or std::terminate, NuRaft exits on exception here anyway.)
        throw;
    }
}

void KeeperStateMachine::commit_config(const uint64_t log_idx, nuraft::ptr<nuraft::cluster_config> & new_conf)
{
    {
        std::lock_guard lock(cluster_config_lock);
        auto tmp = new_conf->serialize();
        setClusterConfig(ClusterConfig::deserialize(*tmp), /*from_snapshot=*/ false);
        keeper_context->setLastCommitIndex(log_idx);
    }
    releaseReceivedSnapshotCoveredByCommits(log_idx);
}

void KeeperStateMachine::releaseReceivedSnapshotCoveredByCommits(uint64_t log_idx)
{
    const uint64_t pending_log_idx = pending_snapshot_to_apply_log_idx.load(std::memory_order_relaxed);
    const uint64_t receive_log_idx = snapshot_receive_log_idx.load(std::memory_order_relaxed);
    if ((pending_log_idx == 0 || log_idx < pending_log_idx) && (receive_log_idx == 0 || log_idx < receive_log_idx))
        return;

    std::optional<DetachedSnapshotReceiveFiles> detached_receive_files;
    {
        std::lock_guard lock(snapshots_lock);
        if (pending_snapshot_to_apply && log_idx >= pending_snapshot_to_apply->get_last_log_idx())
        {
            LOG_INFO(
                log,
                "Local commits up to log index {} cover the received snapshot {}, it will not be applied",
                log_idx,
                pending_snapshot_to_apply->get_last_log_idx());
            pending_snapshot_to_apply.reset();
            pending_snapshot_to_apply_log_idx.store(0, std::memory_order_relaxed);
            snapshot_manager.setProtectedPendingSnapshotIndex(0);
        }
        if (snapshot_receive_ctx && log_idx >= snapshot_receive_ctx->log_idx)
            detached_receive_files = detachUnfinishedSnapshotReceiveForCleanup();
    }

    if (detached_receive_files)
        cleanupDetachedSnapshotReceive(*detached_receive_files);
}

void KeeperStateMachine::setClusterConfig(ClusterConfigPtr config, bool from_snapshot)
{
    /// A snapshot keeps only its last configuration, so the ones after ours up to its `prev_log_idx` are skipped
    if (from_snapshot && config && config->get_prev_log_idx() > (cluster_config ? cluster_config->get_log_idx() : 0))
        last_skipped_config_log_idx = std::max(last_skipped_config_log_idx, config->get_prev_log_idx());

    cluster_config = std::move(config);
    if (!cluster_config)
        return;
    for (const auto & server : cluster_config->get_servers())
    {
        auto & config_log_idx = last_config_log_idx_with_server[server->get_id()];
        config_log_idx = std::max(config_log_idx, cluster_config->get_log_idx());
    }
}

void KeeperStateMachine::rollback(uint64_t log_idx, nuraft::buffer & data)
{
    rollbackImpl(log_idx, data, nullptr);
}

void KeeperStateMachine::rollback_ext(const nuraft::state_machine::ext_op_params & params)
{
    rollbackImpl(params.log_idx, *params.data, params.entry.get());
}

void KeeperStateMachine::rollbackImpl(uint64_t log_idx, nuraft::buffer & data, nuraft::log_entry * entry)
{
    /// Don't rollback anything until the first commit because nothing was preprocessed
    if (!keeper_context->localLogsPreprocessed())
        return;

    auto batch = parseRequestBatch(data, true, nullptr, nullptr, entry);
    assignZxidToLegacyEntry(*batch, log_idx);
    rollbackRequestBatch(*batch, false);
}

void KeeperStateMachine::rollbackRequestBatch(const KeeperRequestBatch & batch, bool allow_missing)
{
    KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
    storage->rollbackBatch(batch, allow_missing);
}

nuraft::ptr<nuraft::snapshot> KeeperStateMachine::last_snapshot()
{
    /// Just return the latest snapshot.
    std::lock_guard lock(snapshots_lock);
    return latest_snapshot_meta;
}

void KeeperStateMachine::persistRepairedSnapshot()
{
    std::lock_guard snapshots_guard(snapshots_lock);
    KEEPER_STORAGE_LOCK_EXCLUSIVE(storage_guard);
    KeeperStorageSnapshot snapshot(storage.get(), latest_snapshot_meta, getClusterConfig(), keeper_context->getWriteSnapshotVersion());
    auto file_info = snapshot_manager.rewriteSnapshotAfterRecovery(snapshot);
    latest_snapshot_size.store(file_info->disk->getFileSize(file_info->path), std::memory_order_relaxed);
}

SnapshotFileInfoPtr KeeperStateMachine::writeSnapshotToDisk(const KeeperStorageSnapshot & snapshot)
{
    Stopwatch watch;
    SCOPE_EXIT({ ProfileEvents::increment(ProfileEvents::KeeperSnapshotWriteMicroseconds, watch.elapsedMicroseconds()); });
    return snapshot_manager.writeSnapshotFile(snapshot);
}

typename KeeperStateMachine::LocalSnapshotPublishOutcome KeeperStateMachine::publishWrittenSnapshot(
    const SnapshotFileInfoPtr & written_file_info,
    const SnapshotMetadataPtr & written_snapshot_meta,
    std::optional<uint64_t> written_size)
{
    LocalSnapshotPublishOutcome outcome;
    const uint64_t requested_idx = written_snapshot_meta->get_last_log_idx();

    if (latest_snapshot_meta && requested_idx <= latest_snapshot_meta->get_last_log_idx())
    {
        /// A concurrent create at the same or higher index won; adopt the mark's entry and retire ours.
        outcome.published = snapshot_manager.getSnapshotPin(latest_snapshot_meta->get_last_log_idx());
        chassert(outcome.published);
        snapshot_manager.retireUnpublishedSnapshotFile(written_file_info);
        outcome.loser_to_remove = written_file_info;
        LOG_INFO(
            log,
            "Snapshot with last log idx {} was created while writing snapshot {}; reusing it and retiring our file",
            latest_snapshot_meta->get_last_log_idx(),
            requested_idx);
        return outcome;
    }

    /// Drop the cached loader before maintenance retires snapshots.
    snapshot_loader_info.reset();
    snapshot_loader_info_log_idx = 0;

    outcome.published = snapshot_manager.publishSnapshotFile(requested_idx, written_file_info);
    if (outcome.published != written_file_info)
    {
        /// A saved-but-not-applied install already registered this index; validate it is still
        /// present before retiring our freshly written file (fail-closed: if the registered file
        /// is gone we must not silently adopt a missing path).
        bool registered_accessible = false;
        try
        {
            registered_accessible = outcome.published->disk->existsFile(outcome.published->path);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to check existence of registered snapshot file");
        }
        if (!registered_accessible)
            throw Exception(
                ErrorCodes::CORRUPTED_DATA,
                "Snapshot with last log idx {} is already registered (file {} on disk {}) but cannot "
                "be confirmed present; refusing to adopt it",
                requested_idx,
                outcome.published->path,
                outcome.published->disk->getName());

        snapshot_manager.retireUnpublishedSnapshotFile(written_file_info);
        outcome.loser_to_remove = written_file_info;
        advanceLatestSnapshotMeta(written_snapshot_meta);
        LOG_INFO(
            log,
            "Snapshot with last log idx {} was already registered at {} while we were writing {}; reusing it and retiring our file",
            requested_idx,
            outcome.published->path,
            written_file_info->path);
        return outcome;
    }

    advanceLatestSnapshotMeta(written_snapshot_meta);
    /// Don't clobber the size cache if a higher-index install is already registered.
    if (written_size && snapshot_manager.getLatestSnapshotIndex() == requested_idx)
        latest_snapshot_size.store(*written_size, std::memory_order_relaxed);
    ProfileEvents::increment(ProfileEvents::KeeperSnapshotCreations);
    LOG_DEBUG(log, "Created persistent snapshot {} with path {}", requested_idx, outcome.published->path);
    outcome.won = true;
    return outcome;
}

void KeeperStateMachine::create_snapshot(nuraft::snapshot & s, nuraft::async_result<bool>::handler_type & when_done)
{
    LOG_DEBUG(log, "Creating snapshot {}", s.get_last_log_idx());

    auto snapshot_meta_copy = cloneSnapshotMeta(s);
    CreateSnapshotTask snapshot_task;
    std::shared_ptr<KeeperStorage> captured_storage;
    { /// lock storage for a short period time to turn on "snapshot mode". After that we can read consistent storage state without locking.
        KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
        /// `apply_snapshot` may replace (and briefly empty) the member while this task runs;
        /// all task work and cleanup must use the captured storage.
        captured_storage = storage;
        snapshot_task.snapshot = std::make_shared<KeeperStorageSnapshot>(
            captured_storage.get(), snapshot_meta_copy, getClusterConfig(), keeper_context->getWriteSnapshotVersion());
    }

    /// Guard snapshot cleanup until responsibility transfers to the task.
    bool snapshot_cleanup_transferred = false;
    SCOPE_EXIT({
        if (!snapshot_cleanup_transferred)
        {
            KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
            snapshot_task.snapshot = KeeperStorageSnapshotPtr{};
        }
    });

    /// create snapshot task for background execution (in snapshot thread)
    snapshot_task.create_snapshot = [this, when_done, captured_storage](KeeperStorageSnapshotPtr && snapshot_, bool execute_only_cleanup)
    {
        nuraft::ptr<std::exception> exception(nullptr);
        bool snapshot_published = false;
        SnapshotFileInfoPtr snapshot_file_info;
        auto && snapshot = std::move(snapshot_);
        if (!execute_only_cleanup)
        {
            const uint64_t requested_idx = snapshot->snapshot_meta->get_last_log_idx();
            SnapshotFileInfoPtr written_file_info; /// non-null while unpublished; catch retires it
            SnapshotFileInfoPtr loser_file_info;   /// unlinked outside the lock
            std::optional<DetachedSnapshotReceiveFiles> detached_receive_files;
            SnapshotMaintenanceTasks maintenance_tasks;
            try
            {
                /// Phase 1: pre-check under the lock — reuse the mark's file if already covered.
                bool already_covered = false;
                {
                    std::lock_guard lock(snapshots_lock);
                    if (latest_snapshot_meta && requested_idx <= latest_snapshot_meta->get_last_log_idx())
                    {
                        /// Probe existence; the result feeds S3/shutdown upload paths, consumers handle nullptr.
                        snapshot_file_info = getSnapshotPinUnlocked(latest_snapshot_meta->get_last_log_idx());
                        if (snapshot_file_info)
                        {
                            try
                            {
                                if (!snapshot_file_info->disk->existsFile(snapshot_file_info->path))
                                    snapshot_file_info = nullptr;
                            }
                            catch (...)
                            {
                                tryLogCurrentException(log);
                                snapshot_file_info = nullptr;
                            }
                        }
                        LOG_INFO(
                            log,
                            "Will not create a snapshot with last log idx {} because a snapshot with last log idx >= {} is already "
                            "created",
                            requested_idx,
                            latest_snapshot_meta->get_last_log_idx());
                        already_covered = true;
                    }
                }

                if (already_covered)
                {
                    snapshot_published = true;
                }
                else
                {
                    /// Phase 2: write + sync under a fresh unique name, outside the lock.
                    written_file_info = writeSnapshotToDisk(*snapshot);

                    std::optional<uint64_t> written_size;
                    try
                    {
                        written_size = written_file_info->disk->getFileSize(written_file_info->path);
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, "Failed to get snapshot size after creation");
                    }

                    /// Phase 3: metadata-only publication under the lock.
                    {
                        std::lock_guard lock(snapshots_lock);
                        auto outcome = publishWrittenSnapshot(written_file_info, snapshot->snapshot_meta, written_size);
                        snapshot_file_info = std::move(outcome.published);
                        loser_file_info = std::move(outcome.loser_to_remove);
                        written_file_info.reset(); /// ownership transferred; catch must not retire a published file
                        snapshot_published = true; /// publication decided — later exceptions are post-commit failures
                        if (outcome.won)
                        {
                            /// Cancel any in-flight receive; partial files are deleted outside the lock.
                            detached_receive_files = detachUnfinishedSnapshotReceiveForCleanup();
                            maintenance_tasks = snapshot_manager.prepareSnapshotMaintenanceTasks(requested_idx);
                        }
                    }

                    /// Phase 4: deferred disk I/O, outside the lock.
                    loser_file_info.reset(); /// pin deleter unlinks it
                    if (detached_receive_files)
                        cleanupDetachedSnapshotReceive(*detached_receive_files);
                    runSnapshotMaintenance(std::move(maintenance_tasks));
                }
            }
            catch (...)
            {
                if (written_file_info)
                {
                    /// Written but never published — retire and unlink it.
                    snapshot_manager.retireUnpublishedSnapshotFile(written_file_info);
                    written_file_info.reset();
                }
                loser_file_info.reset();
                if (snapshot_published)
                {
                    if (detached_receive_files)
                        cleanupDetachedSnapshotReceive(*detached_receive_files);
                    tryLogCurrentException(log, "Exception happened after snapshot metadata was published: post-commit cleanup or maintenance failed");
                }
                else
                {
                    ProfileEvents::increment(ProfileEvents::KeeperSnapshotCreationsFailed);
                    LOG_TRACE(log, "Exception happened during snapshot");
                    tryLogCurrentException(log);
                }
            }
        }
        {
            /// Destroy snapshot under storage lock against the captured storage (member may differ after `apply_snapshot`).
            KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
            LOG_TRACE(log, "Clearing garbage after snapshot");
            /// Turn off "snapshot mode" and clear outdated part of storage state
            snapshot.reset();
            LOG_TRACE(log, "Cleared garbage after snapshot");
        }

        when_done(snapshot_published, exception);

        return snapshot_published ? snapshot_file_info : nullptr;
    };

    if (keeper_context->getServerState() == KeeperContext::Phase::SHUTDOWN)
    {
        LOG_INFO(log, "Creating a snapshot during shutdown because 'create_snapshot_on_exit' is enabled.");
        snapshot_cleanup_transferred = true;
        auto snapshot_file_info = snapshot_task.create_snapshot(std::move(snapshot_task.snapshot), /*execute_only_cleanup=*/false);

        if (snapshot_file_info && snapshot_manager_s3)
        {
            LOG_INFO(log, "Uploading snapshot {} during shutdown because 'upload_snapshot_on_exit' is enabled.", snapshot_file_info->path);
            snapshot_manager_s3->uploadSnapshot(snapshot_file_info, /* asnyc_upload */ false);
        }

        return;
    }

    LOG_DEBUG(log, "In memory snapshot {} created, queueing task to flush to disk", s.get_last_log_idx());
    /// Move, not copy: a copy would leave a second `KeeperStorageSnapshot` reference whose
    /// destruction at function exit could run `~KeeperStorageSnapshot` off the storage lock.
    /// `push` only consumes the task when it returns true, so the fallback below is safe.
    bool pushed = false;
    try
    {
        pushed = snapshots_queue.push(std::move(snapshot_task));
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to push snapshot task into queue");
    }

    if (pushed)
    {
        snapshot_cleanup_transferred = true;
    }
    else
    {
        LOG_WARNING(log, "Cannot push snapshot task into queue");
        /// Run cleanup inline so the read view is retired and `when_done(false)` fires once.
        snapshot_cleanup_transferred = true;
        /// push returned false, so the task was not consumed; the use-after-move is unreachable.
        /// NOLINTNEXTLINE(bugprone-use-after-move,hicpp-invalid-access-moved)
        snapshot_task.create_snapshot(std::move(snapshot_task.snapshot), /*execute_only_cleanup=*/true);
    }
}

void KeeperStateMachine::save_logical_snp_obj(
    nuraft::snapshot & s, uint64_t & obj_id, nuraft::buffer & data, bool is_first_obj, bool is_last_obj)
{
    LOG_DEBUG(log, "Saving snapshot {} obj_id {}", s.get_last_log_idx(), obj_id);

    std::lock_guard lock(snapshots_lock);

    /// A concurrent local create writes its own unique file — never this receive's path.
    /// Whoever publishes first owns the map entry; the loser retires its file.
    try
    {
        SnapshotFileInfoPtr snapshot_file_info;
        if (is_first_obj && is_last_obj)
        {
            /// If there is non-finalized state from previous call - clean it up.
            cancelIfHasUnfinishedSnapshotReceive();
            /// Drop the cached loader before `serializeSnapshotBufferToDisk` retires snapshots.
            snapshot_loader_info.reset();
            snapshot_loader_info_log_idx = 0;
            /// Reuses an already-registered same-index snapshot without rewriting its bytes
            /// (idempotent leader retries); otherwise writes a fresh unique file and publishes.
            snapshot_file_info = snapshot_manager.serializeSnapshotBufferToDisk(data, s.get_last_log_idx());
            ++obj_id;
        }
        else
        {
            if (is_first_obj)
            {
                /// If there is non-finalized state from previous call - clean it up.
                cancelIfHasUnfinishedSnapshotReceive();
                snapshot_receive_ctx = snapshot_manager.beginSnapshotReceiveToDisk(s.get_last_log_idx());
                snapshot_receive_log_idx.store(s.get_last_log_idx(), std::memory_order_relaxed);
            }

            if (!snapshot_receive_ctx || snapshot_receive_ctx->log_idx != s.get_last_log_idx())
            {
                /// Stale context — ask leader to restart.
                LOG_WARNING(
                    log,
                    "Snapshot receive context is missing or stale for snapshot {} obj_id {} "
                    "(context log_idx: {}). Resetting to obj_id=0 to restart transfer.",
                    s.get_last_log_idx(),
                    obj_id,
                    snapshot_receive_ctx ? snapshot_receive_ctx->log_idx : 0);
                cancelIfHasUnfinishedSnapshotReceive();
                obj_id = 0;
                return;
            }

            if (!is_first_obj && obj_id != snapshot_receive_ctx->expected_obj_id)
            {
                if (obj_id < snapshot_receive_ctx->expected_obj_id)
                {
                    /// Duplicate — skip, advance leader.
                    LOG_WARNING(
                        log,
                        "Snapshot {} received duplicate chunk {} (expected {}), skipping.",
                        s.get_last_log_idx(),
                        obj_id,
                        snapshot_receive_ctx->expected_obj_id);
                    obj_id = snapshot_receive_ctx->expected_obj_id;
                }
                else
                {
                    /// Gap — restart.
                    LOG_WARNING(
                        log,
                        "Snapshot {} received out-of-order chunk {} (expected {}), restarting.",
                        s.get_last_log_idx(),
                        obj_id,
                        snapshot_receive_ctx->expected_obj_id);
                    obj_id = 0;
                }
                if (!obj_id)
                    cancelIfHasUnfinishedSnapshotReceive();
                return;
            }

            ReadBufferFromNuraftBuffer reader(data);
            copyData(reader, *snapshot_receive_ctx->write_buf);
            /// Advance obj_id to the next chunk we want; NuRaft forwards it to the leader as the next offset.
            ++snapshot_receive_ctx->expected_obj_id;
            obj_id = snapshot_receive_ctx->expected_obj_id;

            if (!is_first_obj && !is_last_obj)
                FailPointInjection::pauseFailPoint(FailPoints::keeper_save_snapshot_pause_mid_transfer);

            if (is_last_obj)
            {
                /// Drop the cached loader before `finalizeSnapshotReceiveToDisk` retires snapshots.
                snapshot_loader_info.reset();
                snapshot_loader_info_log_idx = 0;
                snapshot_file_info = snapshot_manager.finalizeSnapshotReceiveToDisk(*snapshot_receive_ctx);
                /// Registered now — a later throw must not let the catch's cancel unlink it.
                snapshot_receive_ctx.reset();
                snapshot_receive_log_idx.store(0, std::memory_order_relaxed);
            }
        }

        ProfileEvents::increment(ProfileEvents::KeeperSaveSnapshotObject);
        if (is_last_obj)
        {
            /// NOT `latest_snapshot_meta`: an install may target an index below it.
            pending_snapshot_to_apply = cloneSnapshotMeta(s);
            pending_snapshot_to_apply_log_idx.store(s.get_last_log_idx(), std::memory_order_relaxed);
            /// Protect its file from retention until the matching apply consumes it: the pending
            /// index is not the mark, and a concurrent local create can otherwise advance the
            /// mark and prune this file before apply reads it.
            snapshot_manager.setProtectedPendingSnapshotIndex(s.get_last_log_idx());

            uint64_t snp_size = 0;
            try
            {
                if (snapshot_file_info)
                {
                    snp_size = snapshot_file_info->disk->getFileSize(snapshot_file_info->path);
                    /// A stale lower-index install must not clobber the size cache.
                    if (snapshot_manager.getLatestSnapshotIndex() == s.get_last_log_idx())
                        latest_snapshot_size.store(snp_size, std::memory_order_relaxed);
                }
            }
            catch (...)
            {
                tryLogCurrentException(log, "Failed to get snapshot size after save");
            }

            ProfileEvents::increment(ProfileEvents::KeeperSaveSnapshot);
            LOG_DEBUG(log, "Saved snapshot {} ({} chunks, {} bytes)", s.get_last_log_idx(), obj_id, snp_size);
        }
    }
    catch (...)
    {
        cancelIfHasUnfinishedSnapshotReceive();
        tryLogCurrentException(log);
        ProfileEvents::increment(ProfileEvents::KeeperSaveSnapshotFailed);
        if (is_first_obj && is_last_obj)
            throw; /// NuRaft applies a single-object snapshot regardless of obj_id; re-throw so it aborts instead.
        obj_id = 0; /// Ask leader to restart the transfer from the beginning.
    }
}


/// Shared buffer for serving a remote-disk snapshot to lagging
/// followers without re-reading from remote storage.
/// Abstract interface for reading snapshot chunks. Implementations for local (mmap) and remote (buffered read) disks.
struct ISnapshotLoader
{
    virtual ~ISnapshotLoader() = default;

    /// Initialize the loader. Safe to call concurrently — implementations serialize internally.
    /// Returns false on any error; the caller is responsible for invalidating the cached loader.
    virtual bool init(uint64_t log_idx, const SnapshotFileInfo & info, LoggerPtr log) = 0;

    [[nodiscard]] virtual uint64_t fileSize() const = 0;

    /// Copy bytes [offset, offset+length) into `dst`; throws on error.
    virtual void readChunk(uint64_t offset, uint64_t length, char * dst, LoggerPtr log) = 0;
};

/// Remote disk loader: reads the snapshot file from remote storage into a shared in-memory buffer,
/// serving chunks to concurrent followers without re-reading from remote storage.
/// All fields are protected by `load_mutex`; `init` and `readChunk` acquire it internally.
struct RemoteSnapshotLoader : public ISnapshotLoader
{
    uint64_t snapshot_id = 0;
    uint64_t file_size = 0;
    nuraft::ptr<nuraft::buffer> buf; /// pre-allocated full-size buffer; chunks are served from it
    std::unique_ptr<ReadBufferFromFileBase> reader; /// null until initialized, null again once fully loaded
    std::atomic<uint64_t> loaded_bytes = 0;
    std::atomic<bool> has_error = false; /// set on readStrict failure; prevents retrying a broken reader
    std::exception_ptr last_error;
    mutable std::mutex load_mutex;

    void onException(LoggerPtr log_, const std::string & message)
    {
        last_error = std::current_exception();
        has_error.store(true, std::memory_order_release);
        tryLogCurrentException(log_, message);
    }

    bool init(uint64_t log_idx, const SnapshotFileInfo & info, LoggerPtr log_) override
    {
        if (has_error.load(std::memory_order_relaxed))
            return false;
        std::lock_guard lock(load_mutex);
        if (has_error.load(std::memory_order_relaxed))
            return false;
        if (buf)
        {
            /// Already initialized by a previous follower — just verify it's the same snapshot.
            chassert(snapshot_id == log_idx);
            return true;
        }
        snapshot_id = log_idx;
        try
        {
            file_size = info.disk->getFileSize(info.path);
        }
        catch (...) /// Ok: exception is saved and logged via onException
        {
            onException(log_, "Failed to get snapshot size for transfer");
            return false;
        }
        if (file_size == 0)
        {
            LOG_WARNING(log_, "Snapshot {} on remote disk has zero size", log_idx);
            return false;
        }
        try
        {
            reader = info.disk->readFile(info.path, getReadSettings(), file_size);
        }
        catch (...) /// Ok: exception is saved and logged via onException
        {
            onException(log_, "Failed to open snapshot for transfer");
            return false;
        }
        try
        {
            buf = nuraft::buffer::alloc(file_size);
        }
        catch (...) /// Ok: exception is saved and logged via onException
        {
            reader.reset();
            onException(log_, fmt::format("Failed to allocate {} bytes for snapshot {} transfer", file_size, log_idx));
            return false;
        }
        return true;
    }

    uint64_t fileSize() const override
    {
        std::lock_guard lock(load_mutex);
        return file_size;
    }

    void readChunk(uint64_t offset, uint64_t length, char * dst, LoggerPtr log_) override
    {
        if (has_error.load(std::memory_order_acquire))
            std::rethrow_exception(last_error);

        const uint64_t needed = offset + length;

        /// Once bytes [0, needed) are written into buf they are never modified,
        /// so an acquire-load of loaded_bytes is sufficient to observe them without the mutex.
        if (loaded_bytes.load(std::memory_order_acquire) >= needed)
        {
            LOG_TEST(log_, "Snapshot at offset {} is already loaded (lock-free)", offset);
            memcpy(dst, buf->data_begin() + offset, length);
            return;
        }

        std::lock_guard lock(load_mutex);
        if (has_error.load(std::memory_order_relaxed))
            std::rethrow_exception(last_error);
        const uint64_t current = loaded_bytes.load(std::memory_order_relaxed);
        if (current < needed)
        {
            chassert(reader != nullptr);
            try
            {
                LOG_TEST(log_, "Loading at offset {} size {}", offset, length);
                reader->readStrict(
                    reinterpret_cast<char *>(buf->data_begin()) + current,
                    needed - current);
            }
            catch (...) /// Ok: exception is saved and logged via onException
            {
                onException(log_, "Failed to read snapshot chunk");
                ProfileEvents::increment(ProfileEvents::KeeperSnapshotRemoteLoaderErrors);
                throw;
            }
            loaded_bytes.store(needed, std::memory_order_release);
            if (needed == file_size)
            {
                LOG_DEBUG(log_, "Snapshot {} fully loaded into memory, closing reader", snapshot_id);
                reader.reset();
            }
        }
        else
            LOG_TEST(log_, "Snapshot at offset {} is already loaded", offset);
        memcpy(dst, buf->data_begin() + offset, length);
    }
};

namespace
{

/// Local disk loader: owns fd + mmap for a single follower, RAII cleanup on destruction.
struct LocalSnapshotLoader : private boost::noncopyable, public ISnapshotLoader
{
    int fd = -1;
    nuraft::byte * mmap_ptr = nullptr;
    uint64_t file_size = 0;

    LocalSnapshotLoader() = default;

    bool init(uint64_t /*log_idx*/, const SnapshotFileInfo & info, LoggerPtr log_) override
    {
        const auto full_path = fs::path(info.disk->getPath()) / info.path;
        if (!std::filesystem::exists(full_path))
        {
            LOG_WARNING(log_, "Snapshot file {} does not exist", full_path);
            return false;
        }

        LOG_INFO(log_, "Opening snapshot file {} for chunked transfer", full_path);
        fd = ::open(full_path.string().c_str(), O_RDONLY | O_CLOEXEC);
        if (fd < 0)
        {
            LOG_WARNING(log_, "Error opening {}, error: {}, errno: {}", full_path, errnoToString(), errno);
            return false;
        }

        auto raw_file_size = ::lseek(fd, 0, SEEK_END);
        if (raw_file_size < 0)
        {
            LOG_WARNING(log_, "Error getting size of {}, error: {}, errno: {}", full_path, errnoToString(), errno);
            [[maybe_unused]] int err = ::close(fd);
            chassert(!err || errno == EINTR);
            fd = -1;
            return false;
        }

        file_size = static_cast<uint64_t>(raw_file_size);
        if (file_size == 0)
        {
            LOG_WARNING(log_, "Snapshot file {} is empty", full_path);
            [[maybe_unused]] int err = ::close(fd);
            chassert(!err || errno == EINTR);
            fd = -1;
            return false;
        }

        mmap_ptr = reinterpret_cast<nuraft::byte *>(::mmap(nullptr, file_size, PROT_READ, MAP_FILE | MAP_SHARED, fd, 0));
        if (mmap_ptr == MAP_FAILED)
        {
            LOG_WARNING(log_, "Error mmapping {}, error: {}, errno: {}", full_path, errnoToString(), errno);
            [[maybe_unused]] int err = ::close(fd);
            chassert(!err || errno == EINTR);
            fd = -1;
            mmap_ptr = nullptr;
            return false;
        }

        return true;
    }

    [[nodiscard]] uint64_t fileSize() const override { return file_size; }

    void readChunk(uint64_t offset, uint64_t length, char * dst, LoggerPtr /*log_*/) override
    {
        memcpy(dst, mmap_ptr + offset, length);
    }

    ~LocalSnapshotLoader() override
    {
        if (mmap_ptr)
        {
            ::munmap(mmap_ptr, file_size);
            [[maybe_unused]] int err = ::close(fd);
            chassert(!err || errno == EINTR);
        }
    }

};

/// Remote disk loader for `snapshot_transfer_remote_disk_streaming`: owned by one transfer, so followers
/// never share a cursor or an error, and no copy of the whole snapshot is kept in memory.
struct StreamingSnapshotLoader : public ISnapshotLoader
{
    uint64_t file_size = 0;
    std::unique_ptr<ReadBufferFromFileBase> reader;

    bool init(uint64_t log_idx, const SnapshotFileInfo & info, LoggerPtr log_) override
    {
        try
        {
            file_size = info.disk->getFileSize(info.path);
            if (file_size == 0)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Snapshot {} on remote disk has zero size", log_idx);
            reader = info.disk->readFile(info.path, getReadSettings(), file_size);
            return true;
        }
        catch (...)
        {
            tryLogCurrentException(log_, fmt::format("Failed to open snapshot {} for streaming transfer", log_idx));
            return false;
        }
    }

    [[nodiscard]] uint64_t fileSize() const override { return file_size; }

    void readChunk(uint64_t offset, uint64_t length, char * dst, LoggerPtr /*log_*/) override
    {
        /// NuRaft re-requests an object after an RPC error or a requeue, so the reader may be elsewhere.
        const auto position = static_cast<off_t>(offset);
        if (reader->getPosition() != position)
        {
            if (reader->seek(position, SEEK_SET) != position)
                throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Cannot seek snapshot reader to offset {}", offset);
            ProfileEvents::increment(ProfileEvents::KeeperReadSnapshotStreamingSeeks);
        }
        reader->readStrict(dst, length);
    }
};

/// Per-follower state kept alive across chunked snapshot transfer on the leader.
struct SnapshotTransferCtx
{
    uint64_t chunk_size = 0;
    /// Holds the snapshot file alive for this transfer. Declared before
    /// `loader` so destruction closes loader handles before the pin may unlink.
    SnapshotFileInfoPtr pin;
    std::shared_ptr<ISnapshotLoader> loader;
};

}

int KeeperStateMachine::read_logical_snp_obj(
    nuraft::snapshot & s, void *& user_snp_ctx, uint64_t obj_id, nuraft::ptr<nuraft::buffer> & data_out, bool & is_last_obj)
{
    LOG_DEBUG(log, "Reading snapshot {} obj_id {}", s.get_last_log_idx(), obj_id);

    /// Release leftover context before locking; the pin deleter can perform disk I/O.
    if (obj_id == 0 && user_snp_ctx)
        free_user_snp_ctx(user_snp_ctx);

    bool success = false;
    SCOPE_EXIT({
        if (!success)
            ProfileEvents::increment(ProfileEvents::KeeperReadSnapshotFailed);
    });

    SnapshotFileInfoPtr pin;  // populated under the lock for obj_id == 0
    std::shared_ptr<ISnapshotLoader> remote_loader;
    const uint64_t configured_chunk_size = keeper_context->getCoordinationSettings()[CoordinationSetting::snapshot_transfer_chunk_size];
    const bool streaming = keeper_context->getCoordinationSettings()[CoordinationSetting::snapshot_transfer_remote_disk_streaming];

    if (obj_id == 0)
    {
        std::lock_guard lock(snapshots_lock);

        /// Cached remote loaders must always have a nonzero `log_idx` key.
        chassert(!snapshot_loader_info || snapshot_loader_info_log_idx != 0);

        /// Pin the requested snapshot so removal and moves wait for this transfer.
        /// Missing snapshots are deferred to NuRaft; loader and chunk errors still fail.
        pin = getSnapshotPinUnlocked(s.get_last_log_idx());
        if (!pin)
        {
            LOG_WARNING(log,
                "Snapshot with last log index {} is no longer available locally; declining transfer",
                s.get_last_log_idx());
            /// NuRaft will retry against `latest_snapshot_meta`; this is a
            /// deferral, not a loader or chunk-read failure.
            ProfileEvents::increment(ProfileEvents::KeeperReadSnapshotDeferred);
            success = true;
            return -1;
        }

        /// Cache one remote loader. A request for another `log_idx` replaces
        /// the cache, while active transfers keep their own `shared_ptr`.
        if (!streaming && !isLocalDisk(*pin->disk))
        {
            /// The remote loader cache is valid for exactly one `log_idx`.
            /// Drop it before serving a different retained snapshot.
            if (snapshot_loader_info && snapshot_loader_info_log_idx != s.get_last_log_idx())
            {
                LOG_DEBUG(log,
                    "Dropping cached remote snapshot loader for log_idx {} - request is for log_idx {}",
                    snapshot_loader_info_log_idx, s.get_last_log_idx());
                snapshot_loader_info.reset();
                snapshot_loader_info_log_idx = 0;
            }
            if (!snapshot_loader_info)
            {
                snapshot_loader_info = std::make_shared<RemoteSnapshotLoader>();
                snapshot_loader_info_log_idx = s.get_last_log_idx();
            }
            remote_loader = snapshot_loader_info;
        }
    }

    if (obj_id == 0)
    {
        const bool is_local_disk = isLocalDisk(*pin->disk);

        std::shared_ptr<ISnapshotLoader> loader;
        if (is_local_disk)
            loader = std::make_shared<LocalSnapshotLoader>();
        else if (streaming)
            loader = std::make_shared<StreamingSnapshotLoader>();
        else
            loader = remote_loader;

        /// Initialize against the pinned `SnapshotFileInfo`.
        if (!loader->init(s.get_last_log_idx(), *pin, log))
        {
            if (remote_loader)
            {
                std::lock_guard lock(snapshots_lock);
                if (snapshot_loader_info == remote_loader)
                {
                    snapshot_loader_info.reset();
                    snapshot_loader_info_log_idx = 0;
                }
            }
            /// Release the pin outside `snapshots_lock`; the deleter may unlink.
            return -1;
        }

        const uint64_t file_size = loader->fileSize();
        /// `chunk_size == 0` sends the whole file in one object.
        const uint64_t effective_chunk_size = configured_chunk_size == 0 ? file_size : configured_chunk_size;
        if (configured_chunk_size == 0
            && file_size + s.serialize()->size() + nuraft_snapshot_sync_req_framing_size > static_cast<uint64_t>(std::numeric_limits<int32_t>::max()))
        {
            LOG_ERROR(log, "Snapshot {} of size {} does not fit into a single NuRaft message and cannot be sent with "
                "`snapshot_transfer_chunk_size` = 0. Set `snapshot_transfer_chunk_size` after all Keeper nodes are upgraded to 26.5 or newer",
                s.get_last_log_idx(), file_size);
            return -1;
        }
        LOG_DEBUG(log, "Serving snapshot {} from {}: {} bytes in objects of {} bytes", s.get_last_log_idx(),
                  is_local_disk ? "local disk" : (streaming ? "remote disk, streaming" : "remote disk through the shared in-memory copy"),
                  file_size, effective_chunk_size);
        /// Member order makes `loader` close handles before `pin` may unlink.
        user_snp_ctx = new SnapshotTransferCtx{
            .chunk_size = effective_chunk_size,
            .pin = std::move(pin),
            .loader = std::move(loader),
        };
    }

    auto * ctx = reinterpret_cast<SnapshotTransferCtx *>(user_snp_ctx);
    if (!ctx)
    {
        LOG_WARNING(log, "Snapshot transfer context is null for obj_id {}", obj_id);
        free_user_snp_ctx(user_snp_ctx);
        chassert(false); /// This should not happen, catch in CI.
        return -1;
    }

    const uint64_t file_size = ctx->loader->fileSize();

    /// Guard against multiplication overflow before computing offset.
    if (ctx->chunk_size != 0 && obj_id > file_size / ctx->chunk_size)
    {
        LOG_WARNING(log, "Snapshot obj_id {} would overflow offset computation (file_size={}, chunk_size={})",
            obj_id, file_size, ctx->chunk_size);
        free_user_snp_ctx(user_snp_ctx);
        return -1;
    }
    const auto offset = obj_id * ctx->chunk_size;
    if (offset >= file_size)
    {
        LOG_WARNING(log, "Snapshot obj_id {} is out of range (file_size={})", obj_id, file_size);
        free_user_snp_ctx(user_snp_ctx);
        chassert(false); /// This should not happen, catch in CI.
        return -1;
    }

    chassert(ctx->chunk_size != 0);
    const auto chunk_size = std::min(ctx->chunk_size, file_size - offset);
    is_last_obj = (offset + chunk_size == file_size);

    try
    {
        data_out = nuraft::buffer::alloc(chunk_size);
        ctx->loader->readChunk(offset, chunk_size, reinterpret_cast<char *>(data_out->data_begin()), log);
    }
    catch (...)
    {
        tryLogCurrentException(log);
        {
            std::lock_guard lock(snapshots_lock);
            if (snapshot_loader_info == ctx->loader)
            {
                snapshot_loader_info.reset();
                snapshot_loader_info_log_idx = 0;
            }
        }
        free_user_snp_ctx(user_snp_ctx);
        return -1;
    }

    success = true;
    ProfileEvents::increment(ProfileEvents::KeeperReadSnapshotObject);
    if (is_last_obj)
        ProfileEvents::increment(ProfileEvents::KeeperReadSnapshot);
    return 1;
}

void KeeperStateMachine::free_user_snp_ctx(void *& user_snp_ctx)
{
    if (!user_snp_ctx)
        return;

    delete reinterpret_cast<SnapshotTransferCtx *>(user_snp_ctx);
    user_snp_ctx = nullptr;
}

void KeeperStateMachine::processReadRequests(const KeeperRequestsForSessions & requests)
{
    /// Pure local request, just process them with storage
    KEEPER_STORAGE_LOCK_SHARED(storage_lock);
    ProfiledExclusiveLock response_lock(process_and_responses_lock, ProfileEvents::KeeperProcessAndResponsesLockWaitMicroseconds);

    auto responses = storage->processLocalRequests(requests, /*check_acl=*/ true);

    for (auto & response_for_session : responses)
    {
        if (response_callback)
            response_callback(std::move(response_for_session));
    }
}

void KeeperStateMachine::shutdownStorage()
{
    KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
    if (!storage)
        return;
    storage->finalize();
}

std::vector<int64_t> KeeperStateMachine::getDeadSessions()
{
    KEEPER_STORAGE_LOCK_SHARED(lock);
    return storage->getDeadSessions();
}

int64_t KeeperStateMachine::getNextZxid() const
{
    KEEPER_STORAGE_LOCK_SHARED(lock);
    return storage->getNextZXID();
}

KeeperDigest KeeperStateMachine::getNodesDigest() const
{
    KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
    return storage->getNodesDigest(false, /*lock_transaction_mutex=*/true);
}

int64_t KeeperStateMachine::getLastProcessedZxid() const
{
    KEEPER_STORAGE_LOCK_SHARED(lock);
    return storage->getZXID();
}

KeeperStorageStats KeeperStateMachine::getStorageStats() const
{
    /// (Unprofiled because we don't care how long the monitoring threads wait for locks.)
    std::shared_lock storage_lock(state_machine_storage_mutex);
    std::lock_guard response_lock(process_and_responses_lock);
    return storage->getStorageStats();
}

KeeperStorageStats KeeperStateMachine::getStorageStatsAndAsynchronousMetrics(AsynchronousMetricValues & new_values) const
{
    /// (Unprofiled because we don't care how long the monitoring threads wait for locks.)
    std::shared_lock storage_lock(state_machine_storage_mutex);
    std::lock_guard response_lock(process_and_responses_lock);
    auto stats = storage->getStorageStats();
    storage->nodes_storage->fillAsynchronousMetrics(new_values);
    return stats;
}

std::unique_ptr<KeeperNodesReadView> KeeperStateMachine::getStorageReadView() const
{
    KEEPER_STORAGE_LOCK_SHARED(lock);
    return storage->issueReadView();
}

void KeeperStateMachine::dumpWatches(WriteBufferFromOwnString & buf) const
{
    KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
    storage->dumpWatches(buf);
}

void KeeperStateMachine::dumpWatchesByPath(WriteBufferFromOwnString & buf) const
{
    KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
    storage->dumpWatchesByPath(buf);
}

void KeeperStateMachine::dumpSessionsAndEphemerals(WriteBufferFromOwnString & buf) const
{
    KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
    storage->dumpSessionsAndEphemerals(buf);
}

uint64_t KeeperStateMachine::getLatestSnapshotSize() const
{
    return latest_snapshot_size.load(std::memory_order_relaxed);
}

ClusterConfigPtr KeeperStateMachine::getClusterConfig() const
{
    std::lock_guard lock(cluster_config_lock);
    if (cluster_config)
    {
        /// dumb way to return copy...
        auto tmp = cluster_config->serialize();
        return ClusterConfig::deserialize(*tmp);
    }
    return nullptr;
}

uint64_t KeeperStateMachine::getLastConfigLogIdxWithServer(int32_t server_id) const
{
    std::lock_guard lock(cluster_config_lock);
    auto it = last_config_log_idx_with_server.find(server_id);
    return std::max(last_skipped_config_log_idx, it == last_config_log_idx_with_server.end() ? 0 : it->second);
}

void KeeperStateMachine::recalculateStorageStats()
{
    KEEPER_STORAGE_LOCK_EXCLUSIVE(lock);
    LOG_INFO(log, "Recalculating storage stats");
    storage->nodes_storage->recalculateStats();
    LOG_INFO(log, "Done recalculating storage stats");
}

SnapshotFileInfoPtr KeeperStateMachine::getSnapshotPinUnlocked(uint64_t log_idx) const
{
    return snapshot_manager.getSnapshotPin(log_idx);
}

void KeeperStateMachine::advanceLatestSnapshotMeta(const SnapshotMetadataPtr & candidate)
{
    chassert(candidate);
    if (latest_snapshot_meta)
    {
        if (candidate->get_last_log_idx() < latest_snapshot_meta->get_last_log_idx())
            return;
        if (candidate->get_last_log_idx() == latest_snapshot_meta->get_last_log_idx())
        {
            /// Unreachable invariant backstop — see the declaration comment.
            if (candidate->get_last_log_term() != latest_snapshot_meta->get_last_log_term())
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Refusing to advance latest snapshot metadata: candidate for index {} has term {} "
                    "while the current metadata for the same index has term {}",
                    candidate->get_last_log_idx(),
                    candidate->get_last_log_term(),
                    latest_snapshot_meta->get_last_log_term());
            return;
        }
    }
    latest_snapshot_meta = candidate;
    /// NuRaft retries snapshot sends against this exact index until the mark advances.
    snapshot_manager.setProtectedSnapshotIndex(candidate->get_last_log_idx());
}

void KeeperStateMachine::cancelIfHasUnfinishedSnapshotReceive()
{
    if (!snapshot_receive_ctx)
        return;

    /// Cancel the write buffer before removing the file.
    const auto disk = snapshot_receive_ctx->disk;
    const auto snapshot_file_name = snapshot_receive_ctx->snapshot_file_name;
    snapshot_receive_ctx.reset();
    snapshot_receive_log_idx.store(0, std::memory_order_relaxed);

    try
    {
        const auto tmp_snapshot_file_name = "tmp_" + snapshot_file_name;
        LOG_INFO(log, "Canceling unfinished snapshot receive, removing partial files {} and {}", snapshot_file_name, tmp_snapshot_file_name);
        disk->removeFileIfExists(snapshot_file_name);
        disk->removeFileIfExists(tmp_snapshot_file_name);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to remove partial snapshot files");
    }
}

std::optional<typename KeeperStateMachine::DetachedSnapshotReceiveFiles>
KeeperStateMachine::detachUnfinishedSnapshotReceiveForCleanup()
{
    if (!snapshot_receive_ctx)
        return std::nullopt;

    DetachedSnapshotReceiveFiles files{
        .disk = snapshot_receive_ctx->disk,
        .snapshot_file_name = snapshot_receive_ctx->snapshot_file_name,
        .log_idx = snapshot_receive_ctx->log_idx,
    };

    snapshot_receive_ctx.reset(); /// ~SnapshotReceiveCtx cancels the write buffer
    snapshot_receive_log_idx.store(0, std::memory_order_relaxed);
    return files;
}

void KeeperStateMachine::cleanupDetachedSnapshotReceive(const DetachedSnapshotReceiveFiles & files)
{
    /// No claim: the detached file name is unique, so no restarted receive can be using it.
    try
    {
        const auto tmp_snapshot_file_name = "tmp_" + files.snapshot_file_name;
        LOG_INFO(
            log,
            "Cleaning detached unfinished snapshot receive {}, removing partial files {} and {}",
            files.log_idx,
            files.snapshot_file_name,
            tmp_snapshot_file_name);
        files.disk->removeFileIfExists(files.snapshot_file_name);
        files.disk->removeFileIfExists(tmp_snapshot_file_name);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to remove detached partial snapshot files");
    }
}

void KeeperStateMachine::runSnapshotMaintenance(SnapshotMaintenanceTasks && tasks)
{
    try
    {
        /// May overlap save-path inline maintenance: each candidate holds an extra pin, so
        /// concurrent selection skips it; publication stays serialized by `snapshots_lock`.
        tasks.retired_snapshots.clear();

        for (const auto & candidate : tasks.move_candidates)
        {
            snapshot_manager.moveSnapshotCandidate(candidate, [this](const SnapshotMoveCandidate & move_candidate)
            {
                std::lock_guard lock(snapshots_lock);
                return snapshot_manager.publishMovedSnapshotIfValid(move_candidate);
            });
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to run snapshot maintenance after local creation");
    }
}

std::vector<std::pair<std::string, Int32>> KeeperStateMachine::getExpiredTTLPathsForGarbageCollector(size_t batch_size) const
{
    KEEPER_STORAGE_LOCK_SHARED(lock);
    const int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    return storage->collectExpiredTTLPaths(now_ms, batch_size);
}

std::vector<std::pair<std::string, Int32>> KeeperStateMachine::getContainerCandidatesForGarbageCollector(size_t batch_size, UInt64 max_never_used_interval_ms) const
{
    KEEPER_STORAGE_LOCK_SHARED(lock);
    return storage->collectContainerCandidates(batch_size, max_never_used_interval_ms);
}

std::vector<KeeperSnapshotStatus> KeeperStateMachine::getSnapshotsStatus() const
{
    std::lock_guard lock(snapshots_lock);

    auto existing = snapshot_manager.getExistingSnapshots(lock);

    std::vector<KeeperSnapshotStatus> result;
    result.reserve(existing.size() + (snapshot_receive_ctx ? 1 : 0));

    for (auto & [log_idx, file_info] : existing)
    {
        result.push_back(KeeperSnapshotStatus{
            log_idx,
            file_info->path,
            file_info->disk,
            std::move(file_info),
            /*is_received=*/ false,
        });
    }

    if (snapshot_receive_ctx)
    {
        result.push_back(KeeperSnapshotStatus{
            snapshot_receive_ctx->log_idx,
            snapshot_receive_ctx->snapshot_file_name,
            snapshot_receive_ctx->disk,
            /*pin=*/ nullptr,
            /*is_received=*/ true,
        });
    }

    return result;
}

}
