#include <Storages/MergeTree/MergeTreeLeaderElection.h>

#include <Core/ServerUUID.h>
#include <Core/UUID.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Storages/IStorage.h>
#include <Common/CurrentMetrics.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/StringUtils.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>

#include <base/JSON.h>
#include <base/defines.h>
#include <base/getFQDNOrHostName.h>

#include <unordered_set>


namespace ProfileEvents
{
    extern const Event MergeTreeLeaderElectionAcquired;
    extern const Event MergeTreeLeaderElectionLost;
    extern const Event MergeTreeLeaderElectionLeaseRenewals;
    extern const Event MergeTreeLeaderElectionLeaseTakeovers;
    extern const Event MergeTreeLeaderElectionLeaseConflicts;
    extern const Event MergeTreeLeaderElectionLeaseParseErrors;
    extern const Event MergeTreeLeaderElectionUnknownVersionRejections;
    extern const Event MergeTreeLeaderElectionHeartbeatErrors;
}

namespace CurrentMetrics
{
    extern const Metric MergeTreeLeaderElectionLeader;
    extern const Metric MergeTreeLeaderElectionFollower;
}


namespace DB
{

namespace ErrorCodes
{
    extern const int S3_ERROR;
    extern const int AZURE_BLOB_STORAGE_ERROR;
    extern const int TABLE_IS_READ_ONLY;
}

static constexpr size_t MAX_LEASE_FILE_SIZE = 4096;

/// A reader file lists the parts that the queries of a node still hold, so it is not bounded like the lease.
/// A larger file is not read: its node keeps everything.
static constexpr size_t MAX_READER_FILE_SIZE = 64 * 1024 * 1024;

/// How many bytes of the beginning of a reader file larger than `MAX_READER_FILE_SIZE` are read to find the session
/// timeout of its writer: the fields before `pinned_parts` are short.
static constexpr size_t READER_FILE_HEADER_SIZE = 4096;

/// Returns the value of the `session_timeout_ms` field in the beginning of the content of a reader file, or 0 if it is
/// not there (a writer that does not write it).
static UInt64 parseReaderFileSessionTimeoutFromHeader(std::string_view header)
{
    static constexpr std::string_view field = R"("session_timeout_ms":)";
    const size_t pos = header.find(field);
    if (pos == std::string_view::npos)
        return 0;

    UInt64 value = 0;
    size_t i = pos + field.size();
    bool has_digits = false;
    while (i < header.size() && isNumericASCII(header[i]))
    {
        value = value * 10 + (header[i] - '0');
        has_digits = true;
        ++i;
    }
    /// The number may be cut by the end of the header.
    if (!has_digits || i == header.size())
        return 0;
    return value;
}

/// How many writes of the lease a node remembers until it publishes a view of the parts that is newer than them.
static constexpr size_t MAX_OBSERVED_LEASE_WRITES = 1024;

MergeTreeLeaderElection::MergeTreeLeaderElection(
    const StorageID & storage_id_,
    ObjectStoragePtr object_storage_,
    String lease_path_,
    ContextPtr context_,
    UInt64 heartbeat_interval_ms_,
    UInt64 session_timeout_ms_)
    : storage_id(storage_id_)
    , object_storage(std::move(object_storage_))
    , lease_path(std::move(lease_path_))
    , context(std::move(context_))
    , heartbeat_interval_ms(heartbeat_interval_ms_)
    , session_timeout_ms(session_timeout_ms_)
    , leader_id(generateLeaderId())
    , incarnation(toString(UUIDHelpers::generateV4()))
    , readers_path_prefix(lease_path + "_readers/")
    , own_readers_path_prefix(readers_path_prefix + escapeForFileName(leader_id) + "_")
    , reader_path(own_readers_path_prefix + incarnation)
    , log(getLogger("MergeTreeLeaderElection"))
{
    /// Every participating table starts as a follower. `stop` always brings the
    /// instance back to the follower state before the destructor decrements this
    /// gauge, so the increment + decrement pair is balanced regardless of how
    /// leadership transitions during the table's lifetime.
    CurrentMetrics::add(CurrentMetrics::MergeTreeLeaderElectionFollower);
}

MergeTreeLeaderElection::~MergeTreeLeaderElection()
{
    stop();
    CurrentMetrics::sub(CurrentMetrics::MergeTreeLeaderElectionFollower);
}

void MergeTreeLeaderElection::start()
{
    task = context->getSchedulePool()->createTask(storage_id, "MergeTreeLeaderElection", [this] { run(); });
    task->activateAndSchedule();
}

void MergeTreeLeaderElection::stop()
{
    stopped.store(true, std::memory_order_release);
    wakeWaitersForLeaseRecords();

    if (task)
        task->deactivate();

    /// Hold the same lock that `run` uses while updating leadership state.
    /// `task->deactivate` waits for the current scheduled execution to finish, but
    /// the task may have been already running concurrently when `stop` was called,
    /// so we serialize the final transition here to avoid a stale `on_leadership_change(true)`
    /// being invoked after `stop` returns.
    std::lock_guard lock(leadership_change_mutex);
    bool was_leader = leadership_state.exchange(LeadershipState::Follower, std::memory_order_acq_rel) != LeadershipState::Follower;
    if (was_leader)
    {
        ProfileEvents::increment(ProfileEvents::MergeTreeLeaderElectionLost);
        CurrentMetrics::sub(CurrentMetrics::MergeTreeLeaderElectionLeader);
        CurrentMetrics::add(CurrentMetrics::MergeTreeLeaderElectionFollower);
        if (on_leadership_change)
        {
            /// Shield the callback so an exception cannot escape the destructor
            /// (which calls `stop`) and trigger `std::terminate`.
            try
            {
                on_leadership_change(false);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Exception in leadership-loss callback during stop");
            }
        }
    }
}

void MergeTreeLeaderElection::relinquishLeadership()
{
    demoteToFollower("after a write-side state reconciliation failure");
}

void MergeTreeLeaderElection::stepDownFromEpoch(UInt64 epoch) noexcept
{
    /// The newest epoch is kept: a late request of an operation of an earlier epoch must not replace it.
    UInt64 requested = step_down_epoch.load(std::memory_order_acquire);
    while (requested < epoch)
    {
        if (step_down_epoch.compare_exchange_weak(requested, epoch, std::memory_order_acq_rel))
            break;
    }

    /// Writes are refused from this moment (see `isLeader`). The transition itself waits for the background
    /// operations of the table, so it is left to the heartbeat task: run it now instead of at the next heartbeat.
    try
    {
        if (task)
            task->schedule();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot schedule the heartbeat task for a requested step-down");
    }
}

void MergeTreeLeaderElection::onStorageRollbackAbandoned(UInt64 epoch) noexcept
{
    abandoned_storage_rollbacks.fetch_add(1, std::memory_order_acq_rel);
    stepDownFromEpoch(epoch);
}

bool MergeTreeLeaderElection::isStepDownRequested() const
{
    const UInt64 requested = step_down_epoch.load(std::memory_order_acquire);
    return requested != 0 && requested == leadership_epoch.load(std::memory_order_acquire);
}

void MergeTreeLeaderElection::demoteToFollower(std::string_view reason)
{
    std::lock_guard lock(leadership_change_mutex);

    bool was_leader = leadership_state.exchange(LeadershipState::Follower, std::memory_order_acq_rel) != LeadershipState::Follower;
    if (!was_leader)
        return;

    wakeWaitersForLeaseRecords();

    LOG_WARNING(log, "Relinquishing leadership for lease at '{}' {}", lease_path, reason);
    ProfileEvents::increment(ProfileEvents::MergeTreeLeaderElectionLost);
    CurrentMetrics::sub(CurrentMetrics::MergeTreeLeaderElectionLeader);
    CurrentMetrics::add(CurrentMetrics::MergeTreeLeaderElectionFollower);

    if (on_leadership_change)
    {
        try
        {
            on_leadership_change(false);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Exception in leadership-loss callback while relinquishing leadership");
        }
    }
}

bool MergeTreeLeaderElection::isLeader() const
{
    if (leadership_state.load(std::memory_order_acquire) == LeadershipState::Follower)
        return false;

    /// This leadership epoch was asked to end (`stepDownFromEpoch`). The heartbeat task publishes `Follower`,
    /// but nothing may be written from the moment of the request.
    if (isStepDownRequested())
        return false;

    /// Protect against stalled heartbeat thread: if the last successful renewal
    /// was too long ago, we cannot be sure the lease is still valid.
    /// We use 2x heartbeat interval as the threshold — this gives a comfortable margin
    /// for scheduling jitter while being well within the session timeout.
    ///
    /// During an in-progress takeover-sync callback, the heartbeat task is busy executing
    /// the callback itself (no other heartbeat can run until it returns), so the "stalled
    /// thread" interpretation does not apply. Relax the threshold to `session_timeout_ms`
    /// — the remote lease is valid for that long, so commits issued by the callback are
    /// still backed by a legitimate lease. Beyond `session_timeout_ms`, another node may
    /// have legitimately taken over and commits must fail.
    return std::chrono::steady_clock::now() < leaseValidUntil();
}

std::chrono::steady_clock::time_point MergeTreeLeaderElection::leaseValidUntil() const
{
    /// See `isLeader` for the two thresholds.
    const UInt64 threshold_ms = in_takeover_sync.load(std::memory_order_acquire)
        ? session_timeout_ms
        : heartbeat_interval_ms * 2;
    return last_renewal_time.load(std::memory_order_acquire) + std::chrono::milliseconds(threshold_ms);
}

MergeTreeLeaderElection::TakeoverSyncScope::TakeoverSyncScope(MergeTreeLeaderElection & election_)
    : election(election_)
{
    election.in_takeover_sync.store(true, std::memory_order_release);
}

MergeTreeLeaderElection::TakeoverSyncScope::~TakeoverSyncScope()
{
    election.in_takeover_sync.store(false, std::memory_order_release);
}

void MergeTreeLeaderElection::assertIsLeader() const
{
    if (!isLeader())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY, "Table is in readonly mode because this instance is not the leader");
}

bool MergeTreeLeaderElection::isLeaderAndWritable() const
{
    /// Take one state snapshot. A concurrent loss publishes `Follower` with one
    /// atomic exchange, so the admission gate cannot combine a stale leader bit
    /// with a stale writable bit from another atomic variable.
    ///
    /// The writable state and the freshness of the lease must also belong to one leadership epoch: between the
    /// first read of the state and `isLeader`, this epoch can be lost and a new takeover can begin, and `isLeader`
    /// accepts the `LeaderSyncing` state of that takeover. A takeover increments the epoch before it publishes
    /// `LeaderSyncing` (see `run`), so the state is read again after `isLeader`, together with the epoch read
    /// before the first one. A renewal keeps the epoch and the state, so it does not reject writes.
    const UInt64 epoch = leadership_epoch.load(std::memory_order_acquire);
    if (leadership_state.load(std::memory_order_acquire) != LeadershipState::LeaderWritable)
        return false;

    if (!isLeader())
        return false;

    return leadership_state.load(std::memory_order_acquire) == LeadershipState::LeaderWritable
        && leadership_epoch.load(std::memory_order_acquire) == epoch;
}

void MergeTreeLeaderElection::assertIsLeaderAndWritable() const
{
    if (!isLeaderAndWritable())
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "Table is in readonly mode because this instance is not the leader "
            "or the post-failover sync is still in progress");
}

UInt64 MergeTreeLeaderElection::getBlockNumberFloor() const
{
    std::lock_guard lock(block_numbers_mutex);
    return block_number_floor;
}

void MergeTreeLeaderElection::reserveBlockNumber(UInt64 block_number)
{
    std::unique_lock lock(block_numbers_mutex);

    /// Renew the lease ahead of its schedule once half of the reservation is used, so that the
    /// writes do not have to wait for it.
    if (task && block_number + BLOCK_NUMBER_RESERVATION_STEP / 2 > block_number_reservation)
        task->schedule();

    /// A number at or below the floor is never reserved: the counter of this node is behind the
    /// previous leaders until the takeover sync advances it. A follower does not renew its lease.
    auto no_reason_to_wait = [&]
    {
        return block_number <= block_number_reservation
            || block_number <= block_number_floor
            || leadership_state.load(std::memory_order_acquire) == LeadershipState::Follower;
    };
    block_numbers_extended.wait_for(lock, std::chrono::milliseconds(heartbeat_interval_ms), no_reason_to_wait);

    if (block_number <= block_number_floor || block_number > block_number_reservation)
        throw Exception(ErrorCodes::TABLE_IS_READ_ONLY,
            "Block number {} is not among the block numbers reserved in the leader lease of this instance "
            "(above {}, up to {}): it is not the leader, has not finished the post-failover sync, "
            "or could not renew the lease in time to extend the reservation",
            block_number, block_number_floor, block_number_reservation);
}

void MergeTreeLeaderElection::run()
{
    /// This run has acquired the lease and has finished the takeover sync, see the scheduling of the next run below.
    bool synced_after_takeover = false;

    try
    {
        /// See `stepDownFromEpoch`. The lease still carries the id of this node, and it is not renewed below
        /// once the node is a follower: it expires, and the takeover that follows, by this node or by another
        /// one, reads the parts from the shared storage again.
        if (isStepDownRequested())
            demoteToFollower("because a failed operation left its published parts on the shared storage");

        bool became_leader = false;
        /// Whether the successful write (if any) was a renewal of an already-held lease
        /// or a takeover of a missing/expired lease. Used to attribute the operation
        /// to the right ProfileEvent counter.
        bool was_renewal_attempt = false;

        /// Try to read the existing lease file.
        /// Disable filesystem cache for lease reads — the lease file is tiny and
        /// must not go through CachedOnDiskReadBufferFromFile, which can cause
        /// use-after-free during table shutdown when the cache is destroyed
        /// before the background task fully stops.
        auto read_settings = context->getReadSettings();
        read_settings.enable_filesystem_cache = false;
        auto result = object_storage->tryGetObjectMetadata(lease_path, /* with_tags= */ false);

        if (!result)
        {
            /// Lease file does not exist. Try to create it.
            LOG_TRACE(log, "Lease file does not exist at '{}', trying to create", lease_path);
            demoteBeforeTakeover();
            became_leader = tryWriteLease(/* if_match= */ "", /* if_none_match= */ "*", /* previous_reservation= */ 0, /* is_renewal= */ false);
        }
        else if (result->is_size_known && result->size_bytes > MAX_LEASE_FILE_SIZE)
        {
            /// A lease is a few hundred bytes of JSON, and `MAX_LEASE_FILE_SIZE` is part of the
            /// format contract: no version of this code writes a larger one, so a larger object is
            /// corrupt by definition. It must be recognized here, from the metadata we already
            /// have: `readSmallObjectAndGetObjectMetadata` below throws `CANNOT_READ_ALL_DATA`
            /// before `parseLeaseContent` ever sees the payload, and the outer catch would then
            /// demote and retry against the very same object on every heartbeat — leaving the table
            /// read-only forever, until someone deletes the object by hand.
            ///
            /// Self-heal exactly like the `ParseError` branch below: claim the lease with a
            /// conditional write against the `etag` of the object we just inspected, so a
            /// concurrent writer (another node healing the same lease, or the legitimate leader
            /// rewriting it) still wins the race and this node stays a follower.
            LOG_WARNING(log,
                "Lease at '{}' is {} bytes, larger than the maximum lease size of {} bytes: it cannot have been "
                "written by any version of the lease protocol. Treating it as corrupted and trying to claim",
                lease_path, result->size_bytes, MAX_LEASE_FILE_SIZE);
            ProfileEvents::increment(ProfileEvents::MergeTreeLeaderElectionLeaseParseErrors);
            demoteBeforeTakeover();
            became_leader = tryWriteLease(/* if_match= */ result->etag, /* if_none_match= */ "", /* previous_reservation= */ 0, /* is_renewal= */ false);
        }
        else
        {
            /// Lease file exists. Read its content and ETag.
            auto data_with_metadata = object_storage->readSmallObjectAndGetObjectMetadata(
                StoredObject(lease_path), read_settings, MAX_LEASE_FILE_SIZE);

            String etag = data_with_metadata.metadata.etag;
            auto parsed = parseLeaseContent(data_with_metadata.data);

            /// Expiry never compares the wall clock of the writer with ours: the persisted
            /// `timestamp` is diagnostic only. A foreign lease expires once its ETag stayed unchanged
            /// for `session_timeout` of our own steady time, counted from when we first observed that
            /// ETag. The first observation happens after the write completed, so after the writer
            /// sampled its freshness anchor (`tryWriteLease`), hence we cannot expire a lease before
            /// the writer's own `isLeader` check stops passing - whatever the clock offset between the
            /// nodes, even during the takeover sync, which relaxes that check to the full
            /// `session_timeout`. Only the clock rate is assumed equal. The sample is taken after the
            /// read returned, never before it: a write completing during the read must not be
            /// attributed an earlier observation time. The cost is that a node that has just started
            /// waits a full `session_timeout` before it can claim an orphaned lease.
            const auto steady_now = std::chrono::steady_clock::now();
            if (etag != observed_etag)
            {
                observed_etag = etag;
                observed_etag_since = steady_now;
            }

            /// For the reader file of this node: a set of parts listed from the storage after this moment is not
            /// older than this write of the lease (see `publishReaderView`).
            if (parsed.status == LeaseParseStatus::Ok)
                observeLeaseWrite(parsed, steady_now);

            /// A foreign lease is valid for as long as its writer may keep passing its own `isLeader`
            /// check, which is bounded by the writer's `session_timeout`, not ours: nodes may run the
            /// same table with different timing settings. So wait for the longer of the two. A lease
            /// that does not record the writer's timeout is judged by ours.
            const auto session_timeout = std::chrono::milliseconds(std::max(session_timeout_ms, parsed.writer_session_timeout_ms));
            const bool serving_as_leader = leadership_state.load(std::memory_order_acquire) != LeadershipState::Follower;
            const bool own_lease = parsed.status == LeaseParseStatus::Ok && parsed.leader_id == leader_id;

            /// Our own lease, while we serve as leader, is judged by our own freshness anchor: no
            /// other node can observe the ETag of our last write before that anchor, so it is the
            /// earliest instant any of them could consider the lease expired. This catches a heartbeat
            /// stalled past `session_timeout` - it then goes through `demoteBeforeTakeover` and a full
            /// re-acquisition below. Every other lease, including one still carrying our `leader_id`
            /// while we are a follower (e.g. after a failed takeover sync, or after a restart), is
            /// judged by the observation time computed above, like a foreign lease, so that a node
            /// which cannot complete takeover does not monopolize the lease.
            const bool lease_expired = (own_lease && serving_as_leader)
                ? steady_now - last_renewal_time.load(std::memory_order_acquire) >= session_timeout
                : steady_now - observed_etag_since >= session_timeout;

            if (parsed.status == LeaseParseStatus::UnknownVersion)
            {
                /// Fail closed for forward compatibility: a newer binary may write a lease
                /// in a format we do not understand. Taking it over with our older format
                /// would let an old node steal leadership from a healthy newer leader and
                /// silently downgrade the on-disk lease format. Stay a follower until the
                /// binary is upgraded.
                LOG_WARNING(log, "Lease at '{}' has unknown payload version, refusing to take over (rolling-upgrade safety)", lease_path);
                ProfileEvents::increment(ProfileEvents::MergeTreeLeaderElectionUnknownVersionRejections);
                became_leader = false;
            }
            else if (own_lease && !lease_expired)
            {
                /// The remote lease still carries our `leader_id`. Only renew it while we are
                /// actually serving as the local leader. If a previous takeover-sync callback
                /// threw, the catch handler published `Follower` locally, yet the
                /// remote lease kept our id. Renewing it here would let a node that cannot complete
                /// takeover monopolize the lease: it would keep the lease alive (so healthy
                /// followers never observe it expire) while never enabling writes itself, livelocking
                /// failover. By not renewing, the lease ages out and another node — or this one, via
                /// the expiry branch below on a later heartbeat — can claim it and retry takeover.
                if (serving_as_leader)
                {
                    LOG_TRACE(log, "Renewing leader lease at '{}'", lease_path);
                    was_renewal_attempt = true;
                    became_leader = tryWriteLease(/* if_match= */ etag, /* if_none_match= */ "", parsed.block_number_reservation, /* is_renewal= */ true);
                }
                else
                {
                    LOG_WARNING(log,
                        "Remote lease at '{}' still carries our leader id, but this node is not "
                        "serving as leader (a previous takeover sync likely failed). Not renewing, "
                        "so the lease can expire and another node can take over.",
                        lease_path);
                    became_leader = false;
                }
            }
            else if (parsed.status == LeaseParseStatus::ParseError || lease_expired)
            {
                /// The lease has expired (`lease_expired`, see above), or the content was corrupted.
                /// This also covers an expired lease that still carries our own `leader_id`, so this
                /// node can reclaim it after a failed takeover. Try to claim leadership.
                LOG_INFO(log, "Leader lease at '{}' expired or corrupted (leader_id: {}, timestamp: {}), trying to claim",
                    lease_path, parsed.leader_id, parsed.timestamp);
                demoteBeforeTakeover();
                /// The write below replaces exactly the lease that was read here (`if_match`), so the highest
                /// version of a mutation that the lease records does not decrease. A lease that cannot be parsed
                /// records nothing: the versions of the mutations that are on the storage are announced when the
                /// takeover loads them.
                if (parsed.status == LeaseParseStatus::Ok)
                    announceMutationVersion(parsed.max_mutation_version);
                became_leader = tryWriteLease(/* if_match= */ etag, /* if_none_match= */ "", parsed.block_number_reservation, /* is_renewal= */ false);
            }
            else
            {
                /// Another leader holds a valid lease.
                LOG_TRACE(log, "Another leader holds the lease at '{}' (leader_id: {}, unchanged for {} ms)",
                    lease_path, parsed.leader_id,
                    std::chrono::duration_cast<std::chrono::milliseconds>(steady_now - observed_etag_since).count());
                became_leader = false;
            }
        }

        if (became_leader)
        {
            ProfileEvents::increment(was_renewal_attempt
                ? ProfileEvents::MergeTreeLeaderElectionLeaseRenewals
                : ProfileEvents::MergeTreeLeaderElectionLeaseTakeovers);
        }

        /// Serialize the leadership transition with `stop`. Without this lock, a heartbeat
        /// task in flight when `stop` is called could re-acquire leadership and invoke
        /// `on_leadership_change(true)` after `stop` has already relinquished it,
        /// leaving background tasks running during shutdown.
        std::lock_guard lock(leadership_change_mutex);

        /// Re-check `stopped` while holding the lock — another thread may have called
        /// `stop` between the slow lease I/O above and acquiring this mutex.
        if (stopped.load(std::memory_order_acquire))
            return;

        /// A loss is published as one atomic transition to `Follower`, so user
        /// writes cannot observe independent leader and writable values. A lease
        /// renewal keeps its existing state: demoting a writable leader to
        /// `LeaderSyncing` on every successful heartbeat would block writes.
        bool was_leader = leadership_state.load(std::memory_order_acquire) != LeadershipState::Follower;

        /// A successful write through the create/claim path is always an acquisition here:
        /// `demoteBeforeTakeover` published `Follower` before the write, so a node that still
        /// considered itself the leader (its lease expired unnoticed) takes the epoch bump and the
        /// takeover sync below like any other new leader.
        chassert(!(became_leader && was_leader && !was_renewal_attempt));

        if (!became_leader)
        {
            leadership_state.store(LeadershipState::Follower, std::memory_order_release);
            /// Before the callback below, which waits for the moves of parts.
            wakeWaitersForLeaseRecords();
        }
        else if (!was_leader)
        {
            /// New leadership epoch. Incremented before the leadership is published (`isLeader` is true for
            /// `LeaderSyncing` already) and before the takeover callback, so any write or cleanup admitted under
            /// a previous lease observes a different epoch at commit time and is rejected (see `leadershipEpoch`).
            /// The order matters for a check that reads `isLeader` and then the epoch: if the leadership were
            /// published first, such a check could see the lease of this acquisition with the previous epoch.
            leadership_epoch.fetch_add(1, std::memory_order_acq_rel);
            leadership_state.store(LeadershipState::LeaderSyncing, std::memory_order_release);
        }

        if (became_leader && !was_leader)
        {
            /// What this node published as a reader describes the set of parts it had as a follower. If the
            /// takeover fails, or when leadership is lost later, its reader file must keep everything until
            /// the next refresh as a follower publishes a new view.
            resetReaderView();

            LOG_INFO(log, "Acquired leadership for lease at '{}'", lease_path);
            ProfileEvents::increment(ProfileEvents::MergeTreeLeaderElectionAcquired);
            CurrentMetrics::sub(CurrentMetrics::MergeTreeLeaderElectionFollower);
            CurrentMetrics::add(CurrentMetrics::MergeTreeLeaderElectionLeader);
            if (on_leadership_change)
            {
                /// Relax the `isLeader` freshness check while the takeover callback is
                /// running. The callback (`loadNewlyAppearedParts` + counter advance)
                /// checks the lease (`isLeader`) before it detaches or removes a part
                /// and before it returns. Without this scope,
                /// any sync that exceeds `2 * heartbeat_interval` would self-fail and
                /// drop leadership, livelocking failover with a non-trivial part backlog.
                ///
                /// The state remains `LeaderSyncing` at this point, so user `INSERT`s
                /// are still rejected by
                /// `assertIsLeaderAndWritable`. Only after the callback returns —
                /// when the part view reflects the previous leader's commits and the
                /// block-number counter has been advanced past them — do we publish
                /// the writable flag.
                TakeoverSyncScope sync_scope(*this);
                on_leadership_change(true);
            }
            leadership_state.store(LeadershipState::LeaderWritable, std::memory_order_release);
            synced_after_takeover = true;

            /// The leader holds its parts by itself: its queries are seen by its own cleanup, which skips the reader
            /// file of this instance. The file is not removed here: a removal is a request like any other, and one
            /// that reaches the object storage late (after a timeout and a retry) would remove the file that this
            /// node has written after it lost the leadership again. The file stays as it is, the next leader
            /// ignores it once it has expired, and the first heartbeat after the leadership is lost rewrites it.
        }
        else if (!became_leader && was_leader)
        {
            LOG_INFO(log, "Lost leadership for lease at '{}'", lease_path);
            ProfileEvents::increment(ProfileEvents::MergeTreeLeaderElectionLost);
            CurrentMetrics::sub(CurrentMetrics::MergeTreeLeaderElectionLeader);
            CurrentMetrics::add(CurrentMetrics::MergeTreeLeaderElectionFollower);
            if (on_leadership_change)
            {
                /// Shield the callback, like the `stop` and error paths do. Leadership-change
                /// callbacks fire only on transitions: the state is already `Follower` here, so a
                /// later heartbeat would see `was_leader == false` and never retry the follower
                /// transition — an escaping exception would otherwise permanently skip whatever
                /// part of it had not run yet. Writes are already fail-closed by the state
                /// transition above, and the storage-side callback orders its own
                /// steps fail-closed, so logging is the correct handling here.
                try
                {
                    on_leadership_change(false);
                }
                catch (...)
                {
                    tryLogCurrentException(log, "Exception in leadership-loss callback");
                }
            }
        }

        /// This node either leads now, with the takeover finished, or has found the lease held by another node.
        if (!election_attempt_finished.exchange(true, std::memory_order_acq_rel))
            wakeWaitersForLeaseRecords();
    }
    catch (...)
    {
        /// On any error, conservatively assume we are not the leader.
        ProfileEvents::increment(ProfileEvents::MergeTreeLeaderElectionHeartbeatErrors);
        std::lock_guard lock(leadership_change_mutex);
        /// A single state exchange closes the user-write gate, including when the
        /// exception was raised by a takeover-sync callback.
        bool was_leader = leadership_state.exchange(LeadershipState::Follower, std::memory_order_acq_rel) != LeadershipState::Follower;
        wakeWaitersForLeaseRecords();
        if (was_leader)
        {
            LOG_WARNING(log, "Lost leadership due to exception for lease at '{}'", lease_path);
            ProfileEvents::increment(ProfileEvents::MergeTreeLeaderElectionLost);
            CurrentMetrics::sub(CurrentMetrics::MergeTreeLeaderElectionLeader);
            CurrentMetrics::add(CurrentMetrics::MergeTreeLeaderElectionFollower);
            if (on_leadership_change)
            {
                /// Shield the callback so that an exception thrown from the
                /// leadership-loss notification cannot escape `run` and skip the
                /// `scheduleAfter` call below, which would permanently stop the
                /// heartbeat task with no recovery path.
                try
                {
                    on_leadership_change(false);
                }
                catch (...)
                {
                    tryLogCurrentException(log, "Exception in leadership-loss callback");
                }
            }
        }

        tryLogCurrentException(log, "Error in leader election heartbeat");
    }

    /// Every node that is not the leader keeps its reader file fresh, see the description of the class.
    /// A failure is not fatal for the node: the leader ignores the file once it has expired, and then a query
    /// of this node may find its parts removed.
    if (!stopped.load(std::memory_order_acquire) && leadership_state.load(std::memory_order_acquire) == LeadershipState::Follower)
    {
        try
        {
            writeReaderFile();
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Cannot write the reader file at '{}'", reader_path));
        }
    }

    if (!stopped.load(std::memory_order_acquire))
    {
        UInt64 delay_ms = heartbeat_interval_ms;
        if (synced_after_takeover)
        {
            /// The lease was renewed last before the takeover sync, which may take longer than the heartbeat interval,
            /// and `isLeader` is false when the renewal is older than two intervals. So the next heartbeat is counted
            /// from that renewal, not from now: otherwise the writes that were just allowed would be refused again
            /// until the heartbeat that follows a long sync.
            const auto since_renewal = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - last_renewal_time.load(std::memory_order_acquire)).count();
            delay_ms = since_renewal >= static_cast<Int64>(heartbeat_interval_ms) ? 0 : heartbeat_interval_ms - static_cast<UInt64>(since_renewal);
        }
        task->scheduleAfter(delay_ms);
    }
}

void MergeTreeLeaderElection::demoteBeforeTakeover()
{
    if (leadership_state.load(std::memory_order_acquire) == LeadershipState::Follower)
        return;

    /// We still consider ourselves the leader, yet the lease is not ours to renew: it has expired,
    /// was taken over by another node and expired again, or disappeared - all unnoticed, typically
    /// because this heartbeat was stalled past `session_timeout`. Another node may have written into
    /// the table in between, so continuing as the same leader after re-taking the lease would keep
    /// serving with a part set, block-number counter and deduplication log that predate its writes,
    /// and would let writes admitted under the old lease commit. Publish `Follower` BEFORE the write:
    /// `tryWriteLease` refreshes the lease freshness anchor, and a fresh lease must never be observed
    /// together with the stale leader state. The successful write is then a regular acquisition -
    /// new epoch, takeover sync - in `run`.
    demoteToFollower("before re-taking a lease that expired unnoticed while this node was serving as leader");
}

bool MergeTreeLeaderElection::tryWriteLease(const String & if_match, const String & if_none_match, UInt64 previous_reservation, bool is_renewal)
{
    try
    {
        /// See `setBlockNumberCounter`. The write is conditional on the ETag of the lease that
        /// `previous_reservation` was read from, so no reservation is written in between. What this
        /// node has reserved itself stays known to it also when the lease is lost.
        {
            std::lock_guard lock(block_numbers_mutex);
            previous_reservation = std::max(previous_reservation, block_number_reservation);
        }
        UInt64 counter = block_number_counter ? block_number_counter() : 0;
        if (!is_renewal)
            counter = std::max(counter, previous_reservation);
        const UInt64 reservation = std::max(previous_reservation, counter + BLOCK_NUMBER_RESERVATION_STEP);

        /// Anchor local lease freshness to the instant before the write starts, NOT to the moment
        /// the write finishes. Remote observers start counting `session_timeout` when they first see
        /// the ETag of this write, which cannot happen before the write starts, so this anchor is
        /// never later than the earliest instant at which another node may consider the lease
        /// expired. If the conditional write / `finalize` stalls, anchoring `last_renewal_time` to
        /// the end of the write would not have that property. Capturing the monotonic anchor here
        /// can only make us fail closed slightly sooner, which is the safe direction.
        const auto renewal_anchor = std::chrono::steady_clock::now();

        /// See `moved_parts_generation`. The number is read once: the write records what was announced before it started.
        if (!is_renewal)
            moved_parts_generation.fetch_add(1, std::memory_order_acq_rel);
        const UInt64 moved_parts_generation_to_record = moved_parts_generation.load(std::memory_order_acquire);
        /// See `max_mutation_version`. Read once as well: a version that is announced later waits for the next write.
        const UInt64 max_mutation_version_to_record = max_mutation_version.load(std::memory_order_acquire);
        /// See `waitForLeaseRenewalStartedAfterNow`. Read before the write starts, like the numbers above.
        const UInt64 lease_renewal_requests_to_serve = lease_renewal_requests.load(std::memory_order_acquire);

        String content = buildLeaseContent(reservation, moved_parts_generation_to_record, max_mutation_version_to_record);

        auto write_settings = context->getWriteSettings();
        write_settings.object_storage_write_if_match = if_match;
        write_settings.object_storage_write_if_none_match = if_none_match;
        /// Disable filesystem cache for lease writes — the lease file is tiny and
        /// rewritten frequently. Writing through CachedOnDiskWriteBufferFromFile
        /// causes "Having intersection with already existing cache" errors.
        write_settings.enable_filesystem_cache_on_write_operations = false;

        auto buffer = object_storage->writeObject(
            StoredObject(lease_path),
            WriteMode::Rewrite,
            /* attributes= */ std::nullopt,
            DBMS_DEFAULT_BUFFER_SIZE,
            write_settings);

        buffer->write(content.data(), content.size());
        buffer->finalize();

        /// The next heartbeat will read the lease back together with its ETag
        /// (single round-trip via `readSmallObjectAndGetObjectMetadata`), so an
        /// extra `getObjectMetadata` call here would only add a chance for a
        /// transient remote failure to surface as spurious leadership loss
        /// without providing any value to subsequent renewals.
        last_renewal_time.store(renewal_anchor, std::memory_order_release);

        /// The previous copies of the moved parts that were announced before this write may be removed now,
        /// and the files of the mutations whose versions were announced before it may be published or removed.
        {
            std::lock_guard lock(lease_records_mutex);
            moved_parts_generation_in_lease = moved_parts_generation_to_record;
            max_mutation_version_in_lease = max_mutation_version_to_record;
            /// A write that acquires the lease says nothing about the time before it.
            if (is_renewal)
                lease_renewal_requests_served = lease_renewal_requests_to_serve;
        }
        lease_record_written.notify_all();

        {
            std::lock_guard lock(block_numbers_mutex);
            if (!is_renewal)
                block_number_floor = previous_reservation;
            block_number_reservation = reservation;
        }
        block_numbers_extended.notify_all();

        return true;
    }
    catch (const Exception & e)
    {
        if ((e.code() == ErrorCodes::S3_ERROR || e.code() == ErrorCodes::AZURE_BLOB_STORAGE_ERROR)
            && (e.message().contains("PreconditionFailed")
                || e.message().contains("ConditionNotMet")))
        {
            LOG_TRACE(log, "Conditional write failed (precondition not met) for lease at '{}'", lease_path);
            ProfileEvents::increment(ProfileEvents::MergeTreeLeaderElectionLeaseConflicts);
            return false;
        }
        throw;
    }
}

String MergeTreeLeaderElection::buildLeaseContent(UInt64 reservation, UInt64 moved_parts_generation_to_record, UInt64 max_mutation_version_to_record)
{
    /// `sequence` and `incarnation` make the content, and thus the ETag, of every write unique (see
    /// `lease_write_sequence` and `incarnation`). The other nodes also read them back as the logical clock
    /// of the leader, which they name in their reader files. Older binaries ignore unknown fields of version 1.
    WriteBufferFromOwnString out;
    writeString(R"({"version":1,"leader_id":")", out);
    writeString(leader_id, out);
    writeString(R"(","timestamp":)", out);
    writeIntText(time(nullptr), out);
    writeString(R"(,"sequence":)", out);
    const UInt64 sequence = lease_write_sequence.fetch_add(1) + 1;
    writeIntText(sequence, out);
    writeString(R"(,"incarnation":")", out);
    writeString(incarnation, out);
    writeChar('"', out);
    /// The validity interval this writer relies on: other nodes must not expire the lease sooner
    /// than this, even if their own `session_timeout` is shorter (see `run`).
    writeString(R"(,"session_timeout_ms":)", out);
    writeIntText(session_timeout_ms, out);
    /// What the other nodes compare before they take a part that no disk lists for a removed one
    /// (see "Moves of parts between the disks" in the description of the class).
    writeString(R"(,"moved_parts_generation":)", out);
    writeIntText(moved_parts_generation_to_record, out);
    /// What a node that acquires the lease counts the block numbers from, so that the name of the file of a
    /// mutation is not given to another mutation (see "Versions of mutations" in the description of the class).
    writeString(R"(,"max_mutation_version":)", out);
    writeIntText(max_mutation_version_to_record, out);
    /// See `setBlockNumberCounter`.
    writeString(R"(,"block_number_reservation":)", out);
    writeIntText(reservation, out);
    writeChar('}', out);
    return out.str();
}

String MergeTreeLeaderElection::getLeadershipEpochName(UInt64 epoch) const
{
    String instance = incarnation;
    std::erase(instance, '-');
    return fmt::format("{}_{}", epoch, instance);
}

MergeTreeLeaderElection::ParsedLease MergeTreeLeaderElection::parseLeaseContent(const String & content)
{
    try
    {
        JSON json(content);

        /// An unknown payload version is a forward-compatibility signal — a newer binary
        /// may have written this lease. Distinguishing it from a parse error matters: a
        /// parse error self-heals via lease takeover, but an unknown version must NOT,
        /// otherwise an older node would silently downgrade the lease format mid-cluster.
        Int64 version = json["version"].getInt();
        if (version != 1)
        {
            LOG_WARNING(
                getLogger("MergeTreeLeaderElection"),
                "Lease file has unknown version {}; treating as held by a newer binary",
                version);
            ParsedLease unknown;
            unknown.status = LeaseParseStatus::UnknownVersion;
            return unknown;
        }

        ParsedLease result;
        result.leader_id = json["leader_id"].getString();
        result.timestamp = json["timestamp"].getInt();
        if (json.has("session_timeout_ms"))
            result.writer_session_timeout_ms = json["session_timeout_ms"].getUInt();
        if (json.has("sequence") && json.has("incarnation"))
        {
            result.sequence = json["sequence"].getUInt();
            result.incarnation = json["incarnation"].getString();
        }
        if (json.has("moved_parts_generation"))
            result.moved_parts_generation = json["moved_parts_generation"].getUInt();
        if (json.has("max_mutation_version"))
            result.max_mutation_version = json["max_mutation_version"].getUInt();
        if (json.has("block_number_reservation"))
            result.block_number_reservation = json["block_number_reservation"].getUInt();
        result.status = LeaseParseStatus::Ok;
        return result;
    }
    catch (const JSONException &)
    {
        /// Corrupted lease file: caller will treat it as expired and overwrite it.
        /// Only an error of the parser says that the content is corrupted. Any other exception says nothing about
        /// the lease: reading the strings allocates, so a valid lease of a healthy leader can fail here with a
        /// memory limit. Taking the lease over on that would leave two nodes that consider themselves the leader,
        /// so such an exception propagates to the heartbeat, which stays (or becomes) a follower and retries.
        tryLogCurrentException("MergeTreeLeaderElection", "Failed to parse lease file content");
        ProfileEvents::increment(ProfileEvents::MergeTreeLeaderElectionLeaseParseErrors);
        ParsedLease error;
        error.status = LeaseParseStatus::ParseError;
        return error;
    }
}

String MergeTreeLeaderElection::generateLeaderId()
{
    return getFQDNOrHostName() + ":" + toString(ServerUUID::get());
}

void MergeTreeLeaderElection::observeLeaseWrite(const ParsedLease & lease, std::chrono::steady_clock::time_point observed_at)
{
    /// A lease that does not record the number of its write cannot be named in a reader file.
    if (lease.incarnation.empty())
        return;

    std::lock_guard lock(reader_mutex);

    /// One entry per write, with the time it was first seen: the earlier, the more views it applies to.
    if (!observed_lease_writes.empty()
        && observed_lease_writes.back().incarnation == lease.incarnation
        && observed_lease_writes.back().sequence == lease.sequence)
        return;

    observed_lease_writes.push_back(ObservedLeaseWrite{lease.incarnation, lease.sequence, lease.moved_parts_generation, observed_at});

    /// The entries are dropped once a newer view is published. If no view is published for long (the refresh of
    /// the parts fails), dropping the oldest ones can only make the node name an older write than it could, or none.
    if (observed_lease_writes.size() > MAX_OBSERVED_LEASE_WRITES)
        observed_lease_writes.pop_front();
}

namespace
{

String makeMovedPartsMark(const String & incarnation, UInt64 moved_parts_generation)
{
    return fmt::format("{}:{}", incarnation, moved_parts_generation);
}

}

UInt64 MergeTreeLeaderElection::getMovedPartsGenerationInLease() const
{
    std::lock_guard lock(lease_records_mutex);
    return moved_parts_generation_in_lease;
}

UInt64 MergeTreeLeaderElection::waitForMovedPartsGenerationInLease(UInt64 generation)
{
    {
        std::lock_guard lock(lease_records_mutex);
        if (moved_parts_generation_in_lease >= generation)
            return moved_parts_generation_in_lease;
    }

    /// The lease is renewed now instead of at the next heartbeat, like in `stepDownFromEpoch`: the caller is a move
    /// of a part, and `heartbeat_interval` can be long.
    try
    {
        if (task)
            task->schedule();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot schedule the heartbeat task to record the removal of the previous copy of a moved part");
    }

    std::unique_lock lock(lease_records_mutex);

    /// The heartbeat task writes the lease, and it notifies after every write and after every change of the state
    /// to `Follower` (`wakeWaitersForLeaseRecords`). A node that is still the leader writes the lease again
    /// within `heartbeat_interval`, or stops being the leader.
    auto must_stop_waiting = [&]
    {
        return moved_parts_generation_in_lease >= generation
            || stopped.load(std::memory_order_acquire)
            || !isLeader();
    };

    /// If the heartbeat task is stalled, nothing notifies, and the lease of this node stops being valid (`isLeader`)
    /// while its state is still the state of a leader. The wait ends then, as in `waitForMutationVersionInLease`:
    /// the caller keeps the previous copies of the moved parts, and they are let go later, by the cleanup thread
    /// once the lease has recorded their removal, or by the loss of leadership.
    while (!must_stop_waiting())
        lease_record_written.wait_until(lock, leaseValidUntil());

    return moved_parts_generation_in_lease;
}

void MergeTreeLeaderElection::announceMutationVersion(UInt64 version)
{
    UInt64 announced = max_mutation_version.load(std::memory_order_acquire);
    while (announced < version && !max_mutation_version.compare_exchange_weak(announced, version, std::memory_order_acq_rel))
    {
    }
}

UInt64 MergeTreeLeaderElection::getMaxMutationVersionInLease() const
{
    std::lock_guard lock(lease_records_mutex);
    return max_mutation_version_in_lease;
}

bool MergeTreeLeaderElection::waitForMutationVersionInLease(UInt64 version, UInt64 epoch)
{
    announceMutationVersion(version);

    {
        std::lock_guard lock(lease_records_mutex);
        if (max_mutation_version_in_lease >= version)
            return true;
    }

    /// The lease is renewed now instead of at the next heartbeat, as in `waitForMovedPartsGenerationInLease`: the
    /// caller is a query that starts or kills a mutation, and `heartbeat_interval` can be long.
    try
    {
        if (task)
            task->schedule();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot schedule the heartbeat task to record the version of a mutation");
    }

    std::unique_lock lock(lease_records_mutex);

    /// It waits only while this node is the writable leader of `epoch`. Such a node writes the lease again within
    /// `heartbeat_interval`, or stops being the leader, and the heartbeat task notifies after both. It is the
    /// heartbeat task that runs the takeover of the next leadership epoch, and the takeover takes the locks of the
    /// table that the caller may hold: a caller that was admitted in an earlier epoch must not wait for it.
    auto must_stop_waiting = [&]
    {
        return max_mutation_version_in_lease >= version
            || stopped.load(std::memory_order_acquire)
            || leadership_epoch.load(std::memory_order_acquire) != epoch
            || !isLeaderAndWritable();
    };

    /// If the heartbeat task is stalled, nothing notifies. The lease of this node is then valid for two heartbeat
    /// intervals after its last write (`isLeader`), and the wait ends when it is not: the caller fails like any
    /// other write of a node with such a lease.
    while (!must_stop_waiting())
        lease_record_written.wait_until(lock, leaseValidUntil());

    return max_mutation_version_in_lease >= version;
}

bool MergeTreeLeaderElection::waitForLeaseRenewalStartedAfterNow(UInt64 epoch)
{
    const UInt64 request = lease_renewal_requests.fetch_add(1, std::memory_order_acq_rel) + 1;

    /// The lease is renewed now instead of at the next heartbeat, as in `waitForMutationVersionInLease`.
    try
    {
        if (task)
            task->schedule();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot schedule the heartbeat task to renew the lease");
    }

    std::unique_lock lock(lease_records_mutex);

    /// The same rules as in `waitForMutationVersionInLease`.
    auto must_stop_waiting = [&]
    {
        return lease_renewal_requests_served >= request
            || stopped.load(std::memory_order_acquire)
            || leadership_epoch.load(std::memory_order_acquire) != epoch
            || !isLeaderAndWritable();
    };

    while (!must_stop_waiting())
        lease_record_written.wait_until(lock, leaseValidUntil());

    /// A renewal in a later leadership epoch does not count: this node has lost the lease in between.
    return lease_renewal_requests_served >= request && leadership_epoch.load(std::memory_order_acquire) == epoch;
}

bool MergeTreeLeaderElection::waitForElectionAttempt()
{
    /// The first attempt reads the lease, and acquires it if it is absent, together with the takeover. The bound is
    /// for the attempts that fail and are retried at the next heartbeats.
    const auto deadline = std::chrono::steady_clock::now()
        + std::chrono::milliseconds(session_timeout_ms + 2 * heartbeat_interval_ms);

    std::unique_lock lock(lease_records_mutex);
    while (!election_attempt_finished.load(std::memory_order_acquire) && !stopped.load(std::memory_order_acquire))
    {
        if (lease_record_written.wait_until(lock, deadline) == std::cv_status::timeout)
            break;
    }

    return isLeaderAndWritable();
}

void MergeTreeLeaderElection::wakeWaitersForLeaseRecords()
{
    /// The mutex is taken and released so that a waiter that has checked the state and has not started to wait yet
    /// is not missed.
    {
        std::lock_guard lock(lease_records_mutex);
    }
    lease_record_written.notify_all();
}

std::optional<String> MergeTreeLeaderElection::getObservedMovedPartsMark(std::chrono::steady_clock::time_point time)
{
    std::lock_guard lock(reader_mutex);

    for (auto it = observed_lease_writes.rbegin(); it != observed_lease_writes.rend(); ++it)
    {
        if (it->observed_at <= time)
            return makeMovedPartsMark(it->incarnation, it->moved_parts_generation);
    }

    return {};
}

std::optional<String> MergeTreeLeaderElection::readMovedPartsMark() const
{
    /// As in `run`: the lease must not be read through the filesystem cache.
    auto read_settings = context->getReadSettings();
    read_settings.enable_filesystem_cache = false;

    auto data_with_metadata = object_storage->readSmallObjectAndGetObjectMetadata(
        StoredObject(lease_path), read_settings, MAX_LEASE_FILE_SIZE);

    const auto parsed = parseLeaseContent(data_with_metadata.data);
    if (parsed.status != LeaseParseStatus::Ok || parsed.incarnation.empty())
        return {};

    return makeMovedPartsMark(parsed.incarnation, parsed.moved_parts_generation);
}

void MergeTreeLeaderElection::resetReaderView()
{
    std::lock_guard lock(reader_mutex);
    reader_view_lease_incarnation.clear();
    reader_view_lease_sequence = 0;
    reader_pinned_parts.clear();
}

void MergeTreeLeaderElection::publishReaderView(std::chrono::steady_clock::time_point view_time, Names pinned_parts)
{
    std::lock_guard lock(reader_mutex);

    /// Only a follower has a set of parts built from a listing. The state is read under the mutex: `run` publishes
    /// the new state before it calls `resetReaderView`, so a refresh that was still running when this node acquired
    /// leadership either is undone by that reset or sees the new state here.
    if (leadership_state.load(std::memory_order_acquire) != LeadershipState::Follower)
        return;

    /// The newest write of the lease that this node had read before the listing started: the listing shows
    /// everything that the leader had committed before it started that write. If there is none, the previous
    /// value stays: a newer listing shows at least what an older one showed.
    for (size_t end = observed_lease_writes.size(); end > 0; --end)
    {
        const size_t i = end - 1;
        if (observed_lease_writes[i].observed_at <= view_time)
        {
            reader_view_lease_incarnation = observed_lease_writes[i].incarnation;
            reader_view_lease_sequence = observed_lease_writes[i].sequence;
            /// The older writes are not needed anymore. This one is kept for a later view that finds no newer one.
            observed_lease_writes.erase(observed_lease_writes.begin(), observed_lease_writes.begin() + static_cast<std::ptrdiff_t>(i));
            break;
        }
    }

    reader_pinned_parts = std::move(pinned_parts);
}

String MergeTreeLeaderElection::buildReaderFileContent()
{
    std::lock_guard lock(reader_mutex);

    /// `sequence` and `incarnation` make the content, and thus the ETag, of every write unique, like in the lease:
    /// the leader tells a live reader from a dead one by the ETag of its file.
    const FormatSettings format_settings;
    WriteBufferFromOwnString out;
    writeString(R"({"version":1,"reader_id":)", out);
    writeJSONString(leader_id, out, format_settings);
    writeString(R"(,"incarnation":)", out);
    writeJSONString(incarnation, out, format_settings);
    writeString(R"(,"sequence":)", out);
    ++reader_write_sequence;
    writeIntText(reader_write_sequence, out);
    /// The leader must not consider this file expired sooner than this, even if its own `session_timeout` is shorter.
    writeString(R"(,"session_timeout_ms":)", out);
    writeIntText(session_timeout_ms, out);
    /// Empty and zero until the first view is published: the file then keeps everything.
    writeString(R"(,"lease_incarnation":)", out);
    writeJSONString(reader_view_lease_incarnation, out, format_settings);
    writeString(R"(,"lease_sequence":)", out);
    writeIntText(reader_view_lease_sequence, out);
    writeString(R"(,"pinned_parts":[)", out);
    for (size_t i = 0; i < reader_pinned_parts.size(); ++i)
    {
        if (i)
            writeChar(',', out);
        writeJSONString(reader_pinned_parts[i], out, format_settings);
    }
    writeString("]}", out);
    return out.str();
}

void MergeTreeLeaderElection::writeReaderFile()
{
    String content = buildReaderFileContent();

    auto write_settings = context->getWriteSettings();
    /// As for the lease: a tiny object that is rewritten all the time must not go through the filesystem cache.
    write_settings.enable_filesystem_cache_on_write_operations = false;

    auto buffer = object_storage->writeObject(
        StoredObject(reader_path),
        WriteMode::Rewrite,
        /* attributes= */ std::nullopt,
        DBMS_DEFAULT_BUFFER_SIZE,
        write_settings);

    buffer->write(content.data(), content.size());
    buffer->finalize();
}

void MergeTreeLeaderElection::registerReader()
{
    writeReaderFile();
    removeReaderFilesOfPreviousInstancesNoThrow();
}

void MergeTreeLeaderElection::unregisterReader() const
{
    try
    {
        object_storage->removeObjectIfExists(StoredObject(reader_path));
    }
    catch (...)
    {
        /// The leader ignores the file once it has expired.
        tryLogCurrentException(log, fmt::format("Cannot remove the reader file at '{}'", reader_path));
    }
}

void MergeTreeLeaderElection::removeReaderFilesOfPreviousInstancesNoThrow() const
{
    try
    {
        RelativePathsWithMetadata files;
        object_storage->listObjects(readers_path_prefix, files, /* max_keys= */ 0);

        for (const auto & file : files)
        {
            const String & key = file->relative_path;
            if (!key.starts_with(own_readers_path_prefix) || key == reader_path)
                continue;

            LOG_DEBUG(log, "Removing the reader file '{}' of a previous instance of the table on this node", key);
            object_storage->removeObjectIfExists(StoredObject(key));
        }
    }
    catch (...)
    {
        /// The leader ignores a file once it has expired, and the next instance tries to remove the files again.
        tryLogCurrentException(log, fmt::format("Cannot remove the reader files of the previous instances at '{}'", own_readers_path_prefix));
    }
}

MergeTreeLeaderElection::ObservedReaderFile MergeTreeLeaderElection::parseReaderFile(const String & reader_key, const String & content) const
{
    ObservedReaderFile observed;
    observed.reader.id = reader_key;

    try
    {
        JSON json(content);

        /// A newer binary may keep parts in a way this one does not understand, so its file keeps everything.
        Int64 version = json["version"].getInt();
        if (version != 1)
        {
            LOG_WARNING(log, "Reader file '{}' has unknown version {}; no outdated part is removed while it is fresh", reader_key, version);
            observed.reader.keeps_everything = true;
            return observed;
        }

        if (json.has("session_timeout_ms"))
            observed.session_timeout_ms = json["session_timeout_ms"].getUInt();

        if (json.has("incarnation") && json.has("sequence"))
        {
            observed.writer_incarnation = json["incarnation"].getString();
            observed.write_sequence = json["sequence"].getUInt();
        }

        const String lease_incarnation = json["lease_incarnation"].getString();
        observed.reader.names_own_lease = !lease_incarnation.empty() && lease_incarnation == incarnation;
        observed.reader.lease_sequence = json["lease_sequence"].getUInt();

        const JSON pinned_parts = json["pinned_parts"];
        for (auto && pinned_part : pinned_parts)
            observed.reader.pinned_parts.insert(pinned_part.getString());
    }
    catch (...)
    {
        /// The node keeps rewriting its file, so this is not permanent unless the node is broken; and the file
        /// of a node that is gone expires.
        tryLogCurrentException(log, fmt::format("Cannot parse the reader file '{}'; no outdated part is removed while it is fresh", reader_key));
        observed.reader.keeps_everything = true;
        observed.reader.pinned_parts.clear();
        observed.writer_incarnation.clear();
        observed.write_sequence = 0;
    }

    return observed;
}

MergeTreeLeaderElection::ReadersSnapshot MergeTreeLeaderElection::scanReaders()
{
    std::lock_guard lock(readers_scan_mutex);

    /// The listing describes the reader files at some moment between the start of the request and its answer, which
    /// can come late. A reader file is considered expired only after its ETag stayed unchanged for the session timeout
    /// of our own steady time, so the two ends of that interval are taken from the two ends of the request:
    /// - an ETag seen for the first time is counted from the moment the listing returned (`steady_now`), like the
    ///   observation time of the lease in `run`, which is after its writer anchored its own freshness;
    /// - the time it stayed unchanged is counted until the moment the listing started (`listing_started`), because
    ///   the listing may show it as it was then. Counted until the answer, a delayed listing that still shows an
    ///   ETag that its writer has replaced since would expire a node that keeps renewing its file, and the parts
    ///   that its queries read would be removed.
    const auto listing_started = std::chrono::steady_clock::now();

    RelativePathsWithMetadata files;
    object_storage->listObjects(readers_path_prefix, files, /* max_keys= */ 0);

    const auto steady_now = std::chrono::steady_clock::now();

    auto read_settings = context->getReadSettings();
    read_settings.enable_filesystem_cache = false;

    ReadersSnapshot snapshot;
    std::unordered_set<String> listed_keys;
    size_t expired_readers = 0;

    for (const auto & file : files)
    {
        const String & key = file->relative_path;

        /// The file of this instance from the time it was not the leader: the leader holds its parts by itself.
        /// A file that a previous instance of the table on this node has left is not skipped: the queries that
        /// still run on that instance are not seen by the cleanup of this one, so it expires like the file of
        /// another node.
        if (key == reader_path)
            continue;

        listed_keys.insert(key);

        /// The token that changes with every write of the file. An object storage that does not report an ETag
        /// in the listing gets the content itself, which is unique for every write.
        String version_token = file->metadata ? file->metadata->etag : String();
        std::optional<String> content;
        const bool too_large = file->metadata && file->metadata->is_size_known && file->metadata->size_bytes > MAX_READER_FILE_SIZE;
        if (version_token.empty() && !too_large)
        {
            content = object_storage->readSmallObjectAndGetObjectMetadata(StoredObject(key), read_settings, MAX_READER_FILE_SIZE).data;
            version_token = *content;
        }

        auto it = observed_reader_files.find(key);
        if (it == observed_reader_files.end() || it->second.etag != version_token)
        {
            ObservedReaderFile observed;
            if (too_large)
            {
                LOG_WARNING(log, "Reader file '{}' is {} bytes, larger than the maximum of {} bytes; no outdated part is removed while it is fresh",
                    key, file->metadata->size_bytes, MAX_READER_FILE_SIZE);
                observed.reader.id = key;
                observed.reader.keeps_everything = true;

                /// The file expires only after the session timeout of its writer, as a file that is read does: a
                /// writer with a longer timeout than ours is not considered gone while it is alive.
                auto buf = object_storage->readObject(StoredObject(key), read_settings);
                String header(READER_FILE_HEADER_SIZE, '\0');
                header.resize(buf->read(header.data(), header.size()));
                observed.session_timeout_ms = parseReaderFileSessionTimeoutFromHeader(header);
            }
            else
            {
                if (!content)
                    content = object_storage->readSmallObjectAndGetObjectMetadata(StoredObject(key), read_settings, MAX_READER_FILE_SIZE).data;
                observed = parseReaderFile(key, *content);
            }

            /// A write of the file that is older than the one seen before: a request of its writer that was sent
            /// again by the transport, or that was delayed, landed after a newer one. Its pinned parts are not what
            /// the reader keeps now, so the newer registration stays. The time of the newer write stays as well: a
            /// late write does not say that the reader is alive. Only the ETag is updated, so the file is not read
            /// again on every scan.
            if (it != observed_reader_files.end()
                && !observed.writer_incarnation.empty()
                && observed.writer_incarnation == it->second.writer_incarnation
                && observed.write_sequence < it->second.write_sequence)
            {
                LOG_DEBUG(log, "Reader file '{}' went back from write {} to write {}; the newer one is kept",
                    key, it->second.write_sequence, observed.write_sequence);
                it->second.etag = std::move(version_token);
            }
            else
            {
                /// The content may be of a later write than the listed ETag. The next scan then sees another ETag and
                /// reads the file again; meanwhile a newer content only says more precisely what the reader keeps now.
                observed.etag = std::move(version_token);
                observed.etag_since = steady_now;
                it = observed_reader_files.insert_or_assign(key, std::move(observed)).first;
            }
        }

        const auto & reader_file = it->second;
        const auto timeout = std::chrono::milliseconds(std::max(session_timeout_ms, reader_file.session_timeout_ms));
        /// A file seen for the first time in this listing has `etag_since` after `listing_started`, so it is fresh.
        const auto unchanged_for = listing_started - reader_file.etag_since;
        if (unchanged_for >= timeout)
        {
            /// Its node did not rewrite it for the whole session timeout: the node is gone or stalled, and, like a
            /// leader in that state, it cannot rely on its registration anymore.
            ///
            /// The file is only ignored, never removed from here: the removal cannot be made conditional on the
            /// version that was observed, so it could remove the registration of a node that has just come back
            /// from a stall. A node removes its own file when the table is dropped on it, and the files of
            /// the previous instances of the table when it starts.
            ++expired_readers;
            continue;
        }

        snapshot.readers.push_back(reader_file.reader);
    }

    std::erase_if(observed_reader_files, [&](const auto & entry) { return !listed_keys.contains(entry.first); });

    LOG_TRACE(log, "Found {} reader files at '{}': {} fresh, {} expired",
        listed_keys.size(), readers_path_prefix, snapshot.readers.size(), expired_readers);

    return snapshot;
}

bool MergeTreeLeaderElection::ReadersSnapshot::allowsRemoval(const String & part_name, UInt64 removal_sequence) const
{
    for (const auto & reader : readers)
    {
        if (reader.keeps_everything)
            return false;

        /// The reader has not listed the storage since this leader instance started to write the lease, or it
        /// listed it before the write that followed `removal_sequence` started. The part may still be active for it,
        /// and then any of its queries may take the part.
        if (!reader.names_own_lease || reader.lease_sequence <= removal_sequence)
            return false;

        /// The part is not active for the reader, but its queries still hold it, or it could not load the replacement.
        if (reader.pinned_parts.contains(part_name))
            return false;
    }

    return true;
}

}
