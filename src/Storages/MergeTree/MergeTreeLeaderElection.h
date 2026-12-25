#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Names.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Common/Logger.h>

#include <base/defines.h>


namespace DB
{

/** Leader election for non-replicated MergeTree tables on shared storage.
  *
  * Uses conditional writes (If-Match / If-None-Match) on object storage (S3, Azure)
  * to implement a lease-based leader election protocol without external coordination.
  *
  * Protocol:
  * - A lease file is stored on the object storage at a well-known path.
  * - The leader periodically renews the lease using a conditional write (If-Match: current_etag).
  * - Followers periodically read the lease. If its ETag stayed unchanged for `session_timeout`
  *   of their own steady time, they try to claim leadership with a conditional write
  *   (If-Match: stale_etag). The lease records the writer's `session_timeout`, and a follower
  *   waits for the longer of its own and the writer's, so nodes configured with different
  *   timing settings for the same table cannot expire each other's leases early.
  * - If the lease file doesn't exist, any replica can create it with (If-None-Match: *).
  * - If a conditional write fails (PreconditionFailed), the writer lost the race and stays a follower.
  * - The lease file is never removed: a node that stops leading leaves it to expire, and `DROP TABLE` keeps it
  *   with the data of the table. The table relies on that to find the disk of its storage policy that keeps the
  *   lease (see `chooseLeaseLocation` in `StorageMergeTree.cpp`), so a removal would let the nodes disagree on it.
  *
  * Clock assumption:
  * - No wall clock of one node is ever compared with the wall clock of another (the Chubby /
  *   Raft-lease approach). The leader anchors the freshness of its lease to its steady clock
  *   right before the write; a follower counts `session_timeout` on its own steady clock from
  *   the moment it first observed the ETag of that write, which is necessarily later. So a
  *   follower cannot claim the lease before the leader's own `isLeader` check stops passing,
  *   regardless of the clock offset between the nodes, including during the takeover sync,
  *   when that check is relaxed to the full `session_timeout`. Only the rates of the steady
  *   clocks are assumed to be equal. The wall-clock `timestamp` persisted in the lease is for
  *   diagnostics; together with `sequence` and `incarnation` it keeps the content of successive
  *   writes, and thus their ETags (which are content hashes on S3), distinct, also across
  *   instances of the same table (re-attach, restart).
  *
  * Readers:
  * - The lease decides who writes. It does not tell the leader what the other nodes read: a query on a
  *   follower holds its parts only in the memory of the follower, and the leader would remove an outdated
  *   part from the shared storage while that query still reads it. So every node that is not the leader
  *   keeps a reader file next to the lease (`<lease>_readers/<node>_<instance>`) and rewrites it on every
  *   heartbeat.
  * - The reader file names the latest write of the lease (`incarnation` and `sequence`, the logical clock
  *   of the leader) that the node had read before it listed the storage for its current set of parts,
  *   and the parts that the leader must keep although that set no longer needs them: the outdated parts
  *   that its queries still hold, and the parts it keeps active because it could not load their replacement.
  * - The leader removes an outdated part only if every reader names a write of the lease that started
  *   after the part became outdated, and does not list the part. Such a reader listed the storage after
  *   the replacement of the part was committed, so the part is not active for it anymore, and no new query
  *   of it can take the part. A reader file that names no write, or a write of another leader, keeps
  *   everything.
  * - A node writes its reader file before it lists the storage for the first time, so the leader, which
  *   lists the reader files after the part became outdated, cannot miss a node that still considers the
  *   part active.
  * - A reader file expires like the lease: the leader ignores it once its ETag stayed unchanged for
  *   `session_timeout` of the leader's own steady time (the longer of its own and the reader's). A node
  *   that stalled for that long may find its parts removed; its queries then fail with an exception
  *   (see `IDataPartStorage::pinSharedStorageIdentity` for the case of a part name that was reused).
  *   The leader never removes the reader file of another node: it cannot do that conditionally on the
  *   version it observed, and the node may have just written the file again.
  * - A request to the object storage can be applied after the node got its answer or gave up (a timeout
  *   and a retry), so a removal of a reader file must never be followed by a write of the same key: the late
  *   removal would take the registration away. So the key has the identifier of the instance (`incarnation`)
  *   in it, the file is removed only when the table is dropped, which is the last request for this key, and
  *   a node that becomes the leader leaves its file to expire. An instance removes the files that the previous
  *   instances of the table on its node have left (a restart, `DETACH` / `ATTACH`) when it starts.
  *
  * Moves of parts between the disks:
  * - A node that is not the leader builds its set of parts from the listings of the disks, and the listings
  *   are not taken at one moment. The leader moves a part by writing its copy to another disk and removing
  *   the previous copy, so a moved part can be missing from every listing: the listing of its new disk is
  *   older than the copy, and the listing of its previous disk is newer than the removal. Such a part must
  *   not be taken for a removed one.
  * - So the lease records a number (`moved_parts_generation`) that the leader increments before it removes
  *   the previous copy of a moved part, and every time it acquires the lease. The leader removes the copy
  *   only after a write of the lease that was started after the increment has succeeded.
  * - A node that finds an active part in no listing compares what the lease said before the listings were
  *   started with what it says after they were read. The same instance of the leader and the same number
  *   mean that every copy that was removed meanwhile had been announced before the listings were started,
  *   and its part was on the new disk by then: the listings show every part that was active when they
  *   were started. Otherwise the node keeps its set of parts.
  *
  * Versions of mutations:
  * - The file of a mutation is in the directory of the table itself, and its name is the version of the
  *   mutation, which is a block number: `mutation_<version>.txt`. A node counts the block numbers from what
  *   it finds on the storage, so once the file was removed (the mutation was killed, or it has finished and
  *   was cleaned up) and no part has such a block number, the name would be given to another mutation. A
  *   request of a node that has lost the lease can reach the storage late, and a late removal of the file
  *   would then remove the mutation that the next leader has accepted under the same name.
  * - So the lease records the highest version of a mutation (`max_mutation_version`). The leader publishes
  *   or removes the file of a mutation only after a write of the lease has recorded its version. A node
  *   that acquires the lease keeps the number that the lease had, and counts the block numbers from at
  *   least that number. The name of the file of a mutation is therefore not given to another mutation,
  *   and a late request affects only the file of its own mutation.
  * - The request that publishes the file can reach the storage late as well, after the next leader has
  *   listed the mutations of the table: that leader does not have the mutation and does not execute it.
  *   So the leader reports a mutation as accepted only after a write that renews the lease, and that it has
  *   started after the file was published, has succeeded in the same leadership epoch
  *   (`waitForLeaseRenewalStartedAfterNow`). The lease is written with a condition on what this node wrote
  *   before, so no other node had acquired it by then, and a node that acquires it later lists the file.
  */
class MergeTreeLeaderElection
{
public:
    MergeTreeLeaderElection(
        const StorageID & storage_id_,
        ObjectStoragePtr object_storage_,
        String lease_path_,
        ContextPtr context_,
        UInt64 heartbeat_interval_ms_,
        UInt64 session_timeout_ms_);

    ~MergeTreeLeaderElection();

    /// Start the background heartbeat task.
    void start();

    /// Stop the background heartbeat task and relinquish leadership.
    void stop();

    /// Immediately stop serving writes while keeping the heartbeat task alive. The lease is
    /// deliberately not renewed after this transition, so it expires and the normal takeover
    /// path rebuilds all write-side state before this or another replica serves writes again.
    void relinquishLeadership();

    /// The same for a caller that must not wait for the background operations of the table, because it may be one
    /// of them: an operation that failed and had to leave its published parts on the shared storage, so that the
    /// parts of this node no longer match the storage (see `MergeTreeData::Transaction::undoPublishedRenames`).
    /// `isLeader` is false in the given leadership epoch from this call on, and the heartbeat task does the
    /// transition to a follower. A request for an epoch that is already over does nothing: the takeover that
    /// ended it has read the parts from the storage.
    void stepDownFromEpoch(UInt64 epoch) noexcept;

    /// The disk has left on the shared storage a change of a transaction that failed in `epoch`, see
    /// `ISharedPathWriter::onRollbackAbandoned`. The leadership of that epoch ends as by `stepDownFromEpoch`, and
    /// the event is counted: an operation whose rename of a part has thrown meanwhile learns from the count that
    /// the part may be under its new name all the same (`MergeTreeData::Transaction::onPublishingRenameFailed`).
    void onStorageRollbackAbandoned(UInt64 epoch) noexcept;
    [[nodiscard]] UInt64 getAbandonedStorageRollbacks() const { return abandoned_storage_rollbacks.load(std::memory_order_acquire); }

    /// Returns true if this instance currently holds the leader lease
    /// and the heartbeat thread has renewed it recently enough.
    /// Normally the freshness threshold is `2 * heartbeat_interval`, which protects against
    /// a stalled heartbeat thread by failing closed before the remote lease can expire.
    /// During an in-progress takeover-sync callback (see `TakeoverSyncScope` below), the
    /// threshold is relaxed to `session_timeout` instead: the heartbeat thread is busy
    /// executing the callback itself, so the "stalled thread" interpretation does not
    /// apply, and the remote lease is still valid for the full session-timeout window.
    ///
    /// This check answers "do we hold the lease?" and is used by the commit of a part,
    /// by the takeover-sync callback itself and by background-job gates.
    /// User-facing write paths must use `isLeaderAndWritable` / `assertIsLeaderAndWritable`
    /// instead so that writes are blocked until the takeover-sync callback finishes
    /// `loadNewlyAppearedParts` and advances the block-number counter.
    bool isLeader() const;

    /// Throw `TABLE_IS_READ_ONLY` if not the leader. See `isLeader` for the semantics.
    void assertIsLeader() const;

    /// Returns true iff this instance holds the lease AND the takeover-sync callback
    /// has finished. User-facing write paths consult this so that a client `INSERT`
    /// cannot slip into the window where the leadership has been published but the
    /// callback has not yet refreshed the part view or advanced the block-number
    /// counter — both prerequisites for safe failover writes.
    bool isLeaderAndWritable() const;

    /// Throw `TABLE_IS_READ_ONLY` if not the leader or if takeover sync is still in
    /// progress. Used by user-facing write entry points (`assertNotReadonly`).
    void assertIsLeaderAndWritable() const;

    /// Waits until the heartbeat task has finished an attempt of the election without an error: this node has
    /// acquired the lease and finished the takeover, or it has found the lease held by another node. The election
    /// starts in the background (`start`), so a command that writes into a table that has just been created, such as
    /// a `RESTORE` that has created it, would otherwise be rejected only because the first attempt is still running.
    /// The wait is bounded. Returns `isLeaderAndWritable`. The caller must not hold the locks that the takeover takes.
    bool waitForElectionAttempt();

    /// A monotonically increasing counter incremented on every leadership acquisition (each
    /// follower -> leader transition). A write path captures this value when it is admitted /
    /// allocates block numbers and re-checks it before publishing the part: if leadership was
    /// lost and reacquired in between, the epoch differs and the stale write must be rejected.
    /// This is what distinguishes "we are the leader now" from "we are the same leader that
    /// admitted this write" — `isLeader` alone cannot, because a reacquired lease looks fresh.
    UInt64 leadershipEpoch() const { return leadership_epoch.load(std::memory_order_acquire); }

    /// A name of the leadership epoch `epoch` of this instance that no other leadership epoch has, of this node or
    /// of another one: `<epoch>_<the identifier of the instance, 32 hexadecimal digits>`. The epoch alone is a
    /// counter of the instance: it starts from 1 on every node and again after a restart, while the identifier of
    /// the instance is new every time (see `incarnation`).
    String getLeadershipEpochName(UInt64 epoch) const;

    /// ---- Readers. See the description of the class. ----

    /// Writes the reader file of this node right now. Called before the storage lists its parts for the first
    /// time, so that the registration precedes the listing; the heartbeat task keeps the file fresh afterwards.
    /// Also removes the reader files that the previous instances of the table on this node have left.
    void registerReader();

    /// Removes the reader file of this node. Only when nothing on this node can read the table anymore and the
    /// heartbeat task is stopped (the table is dropped): the leader then does not wait for the file to expire.
    void unregisterReader() const;

    /// Called by the storage after it has refreshed its set of parts from the shared storage as a follower.
    /// `view_time` is a moment of this node's steady clock not later than the start of the listing the set was
    /// built from. `pinned_parts` are the parts the leader must not remove although the set does not need them
    /// (see the description of the class); they must be collected after the refresh, under the lock of the parts.
    void publishReaderView(std::chrono::steady_clock::time_point view_time, Names pinned_parts);

    /// The number of the latest write of the lease that this instance has started. Outdated parts are stamped
    /// with it (while the lock of the parts is held), see `ReadersSnapshot::allowsRemoval`.
    [[nodiscard]] UInt64 currentLeaseSequence() const { return lease_write_sequence.load(std::memory_order_acquire); }

    /// The state of the reader files, as needed by the leader to decide which outdated parts it may remove.
    class ReadersSnapshot
    {
    public:
        /// Whether no reader can still use the part. `removal_sequence` is the value of `currentLeaseSequence`
        /// sampled when the part was already outdated, before the reader files were listed for this snapshot.
        [[nodiscard]] bool allowsRemoval(const String & part_name, UInt64 removal_sequence) const;

        struct Reader
        {
            String id;
            /// The reader file could not be understood: it keeps everything.
            bool keeps_everything = false;
            /// Whether the write of the lease named by the reader is of this leader instance, and its number.
            bool names_own_lease = false;
            UInt64 lease_sequence = 0;
            NameSet pinned_parts;
        };

    private:
        friend class MergeTreeLeaderElection;

        std::vector<Reader> readers;
    };

    /// Lists and reads the reader files. Only for the leader. Does I/O on the object storage and may throw:
    /// the caller then must not remove anything.
    ReadersSnapshot scanReaders();

    /// ---- Moves of parts between the disks. See the description of the class. ----

    /// For the leader: says that the previous copy of a moved part is going to be removed from the storage.
    /// Returns the number that the lease must record before the copy is removed. Must be called when the
    /// part is on its new disk already.
    UInt64 announceRemovalOfMovedPart() { return moved_parts_generation.fetch_add(1, std::memory_order_acq_rel) + 1; }

    /// The number recorded by the latest successful write of the lease of this instance.
    UInt64 getMovedPartsGenerationInLease() const;

    /// For the leader: waits until a write of the lease has recorded `generation`, or until this node stops
    /// being the leader, which includes a lease that is not valid anymore because the heartbeat is stalled
    /// (`isLeader`). Returns the number that the lease records.
    UInt64 waitForMovedPartsGenerationInLease(UInt64 generation);

    /// For a node that is not the leader. What a write of the lease says about the removal of the previous
    /// copies of moved parts: the instance of the leader and `moved_parts_generation`, as one string to compare.
    /// This one is of the latest write of the lease that this node had read by `time`; nothing if there is none.
    std::optional<String> getObservedMovedPartsMark(std::chrono::steady_clock::time_point time);
    /// And this one is read from the storage now. Nothing if the lease does not name the instance of its writer.
    std::optional<String> readMovedPartsMark() const;

    /// ---- Versions of mutations. See the description of the class. ----

    /// Says that a mutation has this version: the next write of the lease records it, if it is higher than
    /// what the lease records.
    void announceMutationVersion(UInt64 version);

    /// For the leader: announces the version and waits until a write of the lease has recorded it, for as
    /// long as this node is the writable leader of the leadership epoch `epoch`. Returns whether the lease
    /// records the version.
    bool waitForMutationVersionInLease(UInt64 version, UInt64 epoch);

    /// For the leader: waits until a write that renews the lease, and that this node has started after this
    /// call, has succeeded, for as long as this node is the writable leader of the leadership epoch `epoch`.
    /// Returns whether it has, and this node is still in that epoch. Then no other node had acquired the lease
    /// by the time of the call, so what this node has written to the storage before the call is there for
    /// the takeover of every later leader.
    bool waitForLeaseRenewalStartedAfterNow(UInt64 epoch);

    /// The highest version recorded by the latest successful write of the lease of this instance. A write
    /// that acquires the lease records at least what the lease had.
    UInt64 getMaxMutationVersionInLease() const;

    using CallbackOnLeadershipChange = std::function<void(bool /* is_leader */)>;

    /// Set a callback to be invoked when leadership status changes.
    /// Used by StorageMergeTree to start/stop background threads.
    void setOnLeadershipChangeCallback(CallbackOnLeadershipChange callback) { on_leadership_change = std::move(callback); }

    /// Block numbers, and with them the names of parts, are never assigned twice, also not by
    /// another leader and not after every part that had them is removed. The name of a part
    /// identifies its data on every node: in the caches (marks, the query condition cache and
    /// others), in the set of parts of a follower, and for a query that started before the part
    /// was removed and writes into a cache after it. If a name could be assigned again, all of
    /// these would attribute the data of the removed part to the new one.
    ///
    /// The counter of block numbers lives in the memory of the leader, and the parts left in the
    /// storage do not tell how far it went. So the lease records `block_number_reservation`: a
    /// leader assigns only the block numbers up to the reservation of a lease that it has written
    /// (`reserveBlockNumber`), and every write of the lease extends the reservation to
    /// `BLOCK_NUMBER_RESERVATION_STEP` above the counter. A node that acquires the lease continues
    /// above the reservation of the lease that it replaces (`getBlockNumberFloor`), so the numbers
    /// of two leaders never intersect. An acquisition therefore skips at most one step of numbers.
    /// The step is small, because the block numbers of a table are not unlimited
    /// (`MergeTreePartInfo::MAX_BLOCK_NUMBER`) and a lease can change hands often when the storage
    /// is unstable; the lease is renewed ahead of its schedule when half of the step is used.
    ///
    /// A lease that does not exist or cannot be parsed records nothing: the table then continues
    /// from the parts in the storage, like a table without `leader_election`.
    static constexpr UInt64 BLOCK_NUMBER_RESERVATION_STEP = 1000;

    /// The current value of the counter of block numbers of the table, see above.
    using BlockNumberCounter = std::function<UInt64()>;
    void setBlockNumberCounter(BlockNumberCounter counter) { block_number_counter = std::move(counter); }

    /// The block numbers up to this one may have been assigned by the leaders before the last
    /// acquisition of the lease by this node. The takeover-sync callback advances the counter to it.
    UInt64 getBlockNumberFloor() const;

    /// Called for every block number that the table assigns. Returns once a lease of this node
    /// has reserved `block_number`. If the reservation is used up, waits for the renewal of the
    /// lease that extends it, for at most `heartbeat_interval`. Throws `TABLE_IS_READ_ONLY` if the
    /// number is not reserved: this node is not the leader or the lease was not renewed in time.
    void reserveBlockNumber(UInt64 block_number);

    /// RAII scope that relaxes the `isLeader` freshness threshold while a synchronous
    /// takeover-sync callback (e.g. `loadNewlyAppearedParts`) is running. The heartbeat
    /// task is the caller of the callback, so the next heartbeat cannot run until the
    /// callback returns — making the usual "stalled thread" check spuriously fail the
    /// checks of the lease that the callback itself performs. Constructed by `run` around the
    /// `on_leadership_change(true)` invocation.
    class TakeoverSyncScope
    {
    public:
        explicit TakeoverSyncScope(MergeTreeLeaderElection & election_);
        ~TakeoverSyncScope();
    private:
        MergeTreeLeaderElection & election;
    };

private:
    /// The periodic task body.
    void run();

    /// Publish `Follower` (running the leadership-loss callback) with the given reason for the log,
    /// if this node is not already a follower. Serialized with `run` and `stop`.
    void demoteToFollower(std::string_view reason);

    /// Called by `run` right before it creates or claims a lease: a node that still considers itself
    /// the leader at that point lost its lease unnoticed and must go through a full re-election.
    void demoteBeforeTakeover();

    /// Try to write the lease file with conditional headers.
    /// Returns true if the write succeeded (we are the leader).
    /// `previous_reservation` is `block_number_reservation` of the lease that the write replaces,
    /// 0 if there is no lease or it cannot be parsed. `is_renewal` tells the renewal of the lease
    /// that this node holds as the leader from an acquisition.
    bool tryWriteLease(const String & if_match, const String & if_none_match, UInt64 previous_reservation, bool is_renewal);

    /// Build the lease file content as JSON.
    String buildLeaseContent(UInt64 reservation, UInt64 moved_parts_generation_to_record, UInt64 max_mutation_version_to_record);

    /// Result of parsing a lease file. The `status` field disambiguates how the caller
    /// should react to non-`Ok` outcomes — in particular, an unknown payload version
    /// must not be treated the same as a parse error, otherwise older binaries would
    /// silently overwrite leases written by newer binaries during a rolling upgrade.
    enum class LeaseParseStatus
    {
        Ok,
        ParseError,        /// Unparsable / out-of-range timestamp — treat as a stale lease and self-heal.
        UnknownVersion,    /// Valid JSON, version not understood — fail closed: stay a follower.
    };

    struct ParsedLease
    {
        String leader_id;
        time_t timestamp = 0;
        /// `session_timeout` of the node that wrote the lease, 0 if the lease does not record it.
        UInt64 writer_session_timeout_ms = 0;
        /// The instance that wrote the lease and the number of the write, empty and 0 if the lease does not
        /// record them. Together they are the logical clock of the leader that the readers refer to.
        String incarnation;
        UInt64 sequence = 0;
        /// See `moved_parts_generation`, 0 if the lease does not record it.
        UInt64 moved_parts_generation = 0;
        /// See `max_mutation_version`, 0 if the lease does not record it.
        UInt64 max_mutation_version = 0;
        /// See `setBlockNumberCounter`. 0 if the lease does not record it.
        UInt64 block_number_reservation = 0;
        LeaseParseStatus status = LeaseParseStatus::ParseError;
    };

    /// Parse the lease file content. See `LeaseParseStatus` for the meaning of each outcome.
    static ParsedLease parseLeaseContent(const String & content);

    /// Generate a unique leader ID for this server instance.
    static String generateLeaderId();

    StorageID storage_id;
    ObjectStoragePtr object_storage;
    String lease_path;
    ContextPtr context;
    UInt64 heartbeat_interval_ms;
    UInt64 session_timeout_ms;

    enum class LeadershipState : UInt8
    {
        Follower,
        LeaderSyncing,
        LeaderWritable,
    };

    /// Published as a single state so that user-write admission cannot combine
    /// leadership from one instant with writability from another.
    std::atomic<LeadershipState> leadership_state{LeadershipState::Follower};
    std::atomic<bool> stopped{false};

    /// Whether an attempt of the election has finished without an error, see `waitForElectionAttempt`.
    std::atomic<bool> election_attempt_finished{false};

    /// Incremented under `leadership_change_mutex` on every follower -> leader transition.
    /// See `leadershipEpoch`.
    std::atomic<UInt64> leadership_epoch{0};

    /// The newest leadership epoch that `stepDownFromEpoch` asked to end, or 0 if there was no such request
    /// (the epochs of a leader start from 1).
    std::atomic<UInt64> step_down_epoch{0};

    /// See `onStorageRollbackAbandoned`.
    std::atomic<UInt64> abandoned_storage_rollbacks{0};

    /// Whether the current leadership epoch was asked to end.
    bool isStepDownRequested() const;

    /// True while the heartbeat task is synchronously executing the takeover-sync
    /// callback (`on_leadership_change(true)`). Set via `TakeoverSyncScope`.
    /// `isLeader` relaxes its freshness check while this is true.
    std::atomic<bool> in_takeover_sync{false};

    /// Serializes leadership transitions in `run` and `stop` so that a heartbeat task
    /// in flight when `stop` is called cannot re-enable leadership or fire the
    /// `on_leadership_change(true)` callback after shutdown has begun.
    std::mutex leadership_change_mutex;

    /// Monotonic time of the last successful lease renewal.
    /// Used to detect stalled heartbeat threads.
    std::atomic<std::chrono::steady_clock::time_point> last_renewal_time{std::chrono::steady_clock::time_point{}};

    /// The time until which `isLeader` takes the lease of this node as valid, if nothing else ends its leadership
    /// and the lease is not renewed. The waits for a write of the lease wake up at this time.
    std::chrono::steady_clock::time_point leaseValidUntil() const;

    /// The ETag of the lease seen by the last successful read, and the steady time at which it was
    /// first seen. Lease expiry is judged by these, not by the persisted wall-clock `timestamp`.
    /// Only accessed by `run`.
    String observed_etag;
    std::chrono::steady_clock::time_point observed_etag_since;

    /// Incremented on every lease write and persisted as `sequence`, so that two writes of this
    /// instance never produce the same content, and thus the same ETag, even if the wall clock steps
    /// back. Only modified by `run`. It is also the logical clock that the readers refer to, see
    /// `currentLeaseSequence`.
    std::atomic<UInt64> lease_write_sequence{0};

    String leader_id;

    /// A random identifier of this instance, persisted as `incarnation`. `leader_id` survives
    /// restarts and `DETACH`/`ATTACH` and `lease_write_sequence` restarts from zero in every
    /// instance, so without it a new instance whose wall clock stepped back could reproduce the
    /// exact content, and thus the ETag, of a lease written by the previous instance, and a
    /// follower that observed that earlier write would wrongly consider the fresh lease expired.
    String incarnation;

    /// ---- Moves of parts between the disks. See the description of the class. ----

    /// Incremented when the leader announces the removal of the previous copy of a moved part, and before
    /// every write that acquires the lease: what another leader has removed meanwhile is not counted here,
    /// so two reigns of this instance must not record the same number.
    std::atomic<UInt64> moved_parts_generation{0};
    /// The number recorded by the latest successful write of the lease. Guarded by `lease_records_mutex`.
    UInt64 moved_parts_generation_in_lease = 0;

    /// ---- Versions of mutations. See the description of the class. ----

    /// The highest version that was announced, or that the lease had when this node acquired it. It never
    /// decreases, so neither does the number in the lease while the lease passes from one node to another.
    std::atomic<UInt64> max_mutation_version{0};
    /// The number recorded by the latest successful write of the lease. Guarded by `lease_records_mutex`.
    UInt64 max_mutation_version_in_lease = 0;

    /// See `waitForLeaseRenewalStartedAfterNow`: the number of its calls, and the number of them that the latest
    /// successful write that renewed the lease has found before it started (guarded by `lease_records_mutex`).
    std::atomic<UInt64> lease_renewal_requests{0};
    UInt64 lease_renewal_requests_served = 0;

    /// For what the latest successful write of the lease has recorded. The condition variable is notified
    /// after every successful write of the lease.
    mutable std::mutex lease_records_mutex;
    std::condition_variable lease_record_written;
    /// Called after this node has stopped being the leader, so that nothing waits for a write of the lease
    /// that is not going to happen.
    void wakeWaitersForLeaseRecords();
    /// See `setBlockNumberCounter`. The floor and the reservation are of the lease that this node
    /// acquired last: an acquisition changes both at once, a renewal extends the reservation.
    /// Both are guarded by `block_numbers_mutex`.
    BlockNumberCounter block_number_counter;
    mutable std::mutex block_numbers_mutex;
    std::condition_variable block_numbers_extended;
    UInt64 block_number_floor = 0;
    UInt64 block_number_reservation = 0;

    CallbackOnLeadershipChange on_leadership_change;

    /// ---- Readers: the side of a node that is not the leader. ----

    /// Records a write of the lease read by `run`, for `publishReaderView`.
    void observeLeaseWrite(const ParsedLease & lease, std::chrono::steady_clock::time_point observed_at);
    /// Forgets what this node has published as a reader: after a change of its role, its previous view of the
    /// parts says nothing about the queries it runs now. The reader file then keeps everything until the next
    /// `publishReaderView`.
    void resetReaderView();
    /// Writes the reader file with the current view. Throws on failure.
    void writeReaderFile();
    /// Removes the reader files of the previous instances of the table on this node, logging a failure.
    void removeReaderFilesOfPreviousInstancesNoThrow() const;
    String buildReaderFileContent();

    struct ObservedLeaseWrite
    {
        String incarnation;
        UInt64 sequence = 0;
        UInt64 moved_parts_generation = 0;
        /// Steady time after the read of the lease that showed this write returned.
        std::chrono::steady_clock::time_point observed_at;
    };

    String readers_path_prefix;
    /// The prefix of the reader files of this node: of this instance and of the previous ones.
    String own_readers_path_prefix;
    /// `<own_readers_path_prefix><incarnation>`: no other instance writes or removes this key.
    String reader_path;

    std::mutex reader_mutex;
    /// The writes of the lease seen by `run`, the oldest first: one entry per write, with the time it was first seen.
    std::deque<ObservedLeaseWrite> observed_lease_writes TSA_GUARDED_BY(reader_mutex);
    /// The write of the lease that the published set of parts is not older than; empty if nothing is published.
    String reader_view_lease_incarnation TSA_GUARDED_BY(reader_mutex);
    UInt64 reader_view_lease_sequence TSA_GUARDED_BY(reader_mutex) = 0;
    Names reader_pinned_parts TSA_GUARDED_BY(reader_mutex);
    /// Makes the content, and thus the ETag, of every write of the reader file unique.
    UInt64 reader_write_sequence TSA_GUARDED_BY(reader_mutex) = 0;

    /// ---- Readers: the side of the leader. ----

    struct ObservedReaderFile
    {
        String etag;
        /// Steady time at which this ETag was first seen, for the expiration.
        std::chrono::steady_clock::time_point etag_since;
        UInt64 session_timeout_ms = 0;
        /// The instance of the table that wrote the file and the number of the write (see `buildReaderFileContent`).
        /// Empty and zero if the file could not be understood.
        String writer_incarnation;
        UInt64 write_sequence = 0;
        ReadersSnapshot::Reader reader;
    };

    /// Parses a reader file. A file that cannot be understood yields a reader that keeps everything.
    [[nodiscard]] ObservedReaderFile parseReaderFile(const String & reader_key, const String & content) const;

    std::mutex readers_scan_mutex;
    /// By the key of the reader file.
    std::unordered_map<String, ObservedReaderFile> observed_reader_files TSA_GUARDED_BY(readers_scan_mutex);

    BackgroundSchedulePoolTaskHolder task;
    LoggerPtr log;
};

}
