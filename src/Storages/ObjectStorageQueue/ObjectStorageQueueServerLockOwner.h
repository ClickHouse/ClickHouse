#pragma once
#include <atomic>
#include <functional>
#include <mutex>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/Names.h>
#include <Core/Types.h>
#include <Common/Logger.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <base/defines.h>

namespace DB
{

class ZooKeeperWithFaultInjection;

/// The owner of the persistent locks (bucket locks and processing nodes) which one
/// server process takes for one queue path: a node `owners/<id>` in keeper.
/// Every lock stores the id of its owner, see `ObjectStorageQueueServerLockOwnerHolder`.
class ObjectStorageQueueServerLockOwner
{
public:
    /// An owner for the case when lock owners are not used.
    ObjectStorageQueueServerLockOwner() = default;
    ObjectStorageQueueServerLockOwner(const std::string & id_, const std::string & path_, size_t generation_);

    /// False if lock owners are not used (`server_lock_owner_timeout_seconds` is zero).
    [[nodiscard]] bool isEnabled() const { return !path.empty(); }
    /// The id which is stored in every lock of this owner. Empty if lock owners are not used.
    [[nodiscard]] const std::string & getID() const { return id; }

    /// Add a check that the owner node exists: an owner which was considered dead
    /// must not take, refresh or remove a lock. Does nothing if lock owners are not used.
    void addOwnerCheckRequest(Coordination::Requests & requests) const;
    /// Whether a multi request failed on the check from `addOwnerCheckRequest`. Does not ask keeper.
    [[nodiscard]] bool isOwnerCheckFailed(
        Coordination::Error code,
        const Coordination::Requests & requests,
        const Coordination::Responses & responses) const;
    /// Ask keeper if the owner node exists. True if lock owners are not used.
    [[nodiscard]] bool existsInKeeper(std::shared_ptr<ZooKeeperWithFaultInjection> zk_client) const;

private:
    friend class ObjectStorageQueueServerLockOwnerHolder;

    std::string id;
    /// Path of the owner node in keeper.
    std::string path;
    /// The generation of the holder when this owner was returned, see `isCurrentOwner`.
    size_t generation = 0;
};

/// Remembers since when the heartbeats of this server succeed without a break.
class ObjectStorageQueueHeartbeatHistory
{
public:
    /// A gap longer than `max_gap_ms` between two successful heartbeats is a break.
    explicit ObjectStorageQueueHeartbeatHistory(UInt64 max_gap_ms_) : max_gap_ms(max_gap_ms_) {}

    void add(bool success);
    /// Whether the heartbeats succeeded without a break for at least the last `period_ms`.
    [[nodiscard]] bool coversLastMS(UInt64 period_ms) const;

private:
    const UInt64 max_gap_ms;
    mutable std::mutex mutex;
    /// Monotonic time of the first and of the last heartbeat in the current row of
    /// successful heartbeats. Zero if the last heartbeat failed.
    UInt64 ok_since_ms TSA_GUARDED_BY(mutex) = 0;
    UInt64 ok_last_ms TSA_GUARDED_BY(mutex) = 0;
};

/// Keeps the owner node of this server process for one queue path.
///
/// The node is created when the first lock is taken and is updated by a background task
/// several times per timeout. When an owner does not update its node for its timeout,
/// cleanup removes the node and after that releases the locks which point to it. Every
/// request which takes, refreshes or removes a lock checks that its owner node still
/// exists, so an owner which was considered dead cannot take, commit or release anything.
class ObjectStorageQueueServerLockOwnerHolder
{
public:
    /// `timeout_seconds_` is zero if lock owners are not used.
    /// `on_owner_lost_` is called when this process finds out that its owner was removed.
    ObjectStorageQueueServerLockOwnerHolder(
        const std::string & zookeeper_name_,
        const std::string & zookeeper_path_,
        size_t timeout_seconds_,
        size_t keeper_multiread_batch_size_,
        std::function<void()> on_owner_lost_,
        LoggerPtr log_);

    void startup();
    void shutdown();

    [[nodiscard]] size_t getTimeoutSeconds() const { return timeout_seconds; }

    /// Returns the owner and creates its node if needed.
    ObjectStorageQueueServerLockOwner get();
    /// Update the owner node, so that the owner is not considered dead.
    /// Finds out if the node was removed, which means that all locks are lost.
    /// Returns false if there is no owner node to update.
    bool update();
    /// False if this process found out that `owner` was removed, see `update`.
    /// True if lock owners are not used.
    [[nodiscard]] bool isCurrentOwner(const ObjectStorageQueueServerLockOwner & owner) const;

    struct OwnersState
    {
        /// Owners whose node exists.
        NameSet alive;
        /// Owners whose node was removed by this call. They cannot take locks anymore.
        NameSet removed;
    };
    /// Remove owners which did not update their node for longer than their timeout.
    /// `cleanup_session` is the keeper session which holds the cleanup lock. It is used without
    /// retries: a new session does not hold the lock, so any keeper error ends the cleanup pass.
    OwnersState removeDeadOwners(Int64 keeper_time_ms, const zkutil::ZooKeeper::Ptr & cleanup_session);
    /// Add a check that the owner with this id does not exist, for a request which releases its lock.
    void addOwnerNotExistsCheckRequest(
        Coordination::Requests & requests,
        const zkutil::ZooKeeper & zk_client,
        const std::string & owner_id) const;

private:
    /// Data of an owner node in keeper.
    struct OwnerInfo
    {
        /// For debugging.
        std::string hostname;
        std::string server_uuid;
        /// Stored in the node, so that cleanup on any server uses the timeout
        /// of the owner and not its own setting.
        UInt64 timeout_seconds = 0;

        [[nodiscard]] std::string toString() const;
        static OwnerInfo fromString(const std::string & str);
    };

    void heartbeatFunc();
    void registerOwner() TSA_REQUIRES(mutex);
    std::string getOwnerData() const;
    std::string getOwnerPath(const std::string & owner_id) const;
    size_t getHeartbeatIntervalMS() const;
    /// An owner is also silent when keeper was not available. So a silent owner is removed
    /// only if the heartbeats of this server succeeded for the whole timeout of that owner.
    bool canRemoveSilentOwner(size_t owner_timeout_seconds) const;

    const std::string zookeeper_name;
    const std::string owners_path;
    const size_t timeout_seconds;
    const size_t keeper_multiread_batch_size;
    const std::function<void()> on_owner_lost;
    const LoggerPtr log;

    std::atomic_bool shutdown_called = false;
    std::mutex mutex;
    /// Empty until the first lock is taken, and after the owner was considered dead.
    std::string owner_id TSA_GUARDED_BY(mutex);
    /// Changes when this process finds out that it lost all its locks.
    std::atomic<size_t> generation = 0;
    ObjectStorageQueueHeartbeatHistory heartbeat_history;
    BackgroundSchedulePoolTaskHolder heartbeat_task;
};

}
