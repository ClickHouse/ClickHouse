#pragma once

#include <Server/Kafka/KafkaProtocol.h>
#include <Server/Kafka/KafkaTopics.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/defines.h>

#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <optional>


namespace DB::KafkaBroker
{

/** The coordinator of consumer groups of the classic protocol (JoinGroup, SyncGroup, Heartbeat, LeaveGroup).
  * The state of the groups is kept in memory of this server, and every server is the coordinator of all groups,
  * so the members of a group must connect to the same server.
  * The committed offsets are stored in a table, see `commitOffsets`.
  *
  * A member with a group instance id (`group.instance.id` of the client) is a static member (KIP-345).
  * When it restarts and joins without a member id, it takes the place of the member with the same instance id:
  * it gets a new member id and keeps the assignment, without a rebalance if the group is stable.
  * The requests with the previous member id get the error `FENCED_INSTANCE_ID`, so only one client
  * with an instance id is a member of the group. A static member does not leave the group when it stops:
  * it is removed when its session times out.
  *
  * The members keep the data from their requests (the protocol metadata, the assignments, the ids) until they leave or their
  * sessions time out, also after the clients disconnect. The total size of this data is limited by `max_retained_bytes`:
  * a member that would exceed it is not admitted (`JoinGroup` gets `COORDINATOR_NOT_AVAILABLE`, the client retries),
  * and the assignments that would exceed it are not stored (`SyncGroup` of the leader gets the same error).
  */
class GroupCoordinator
{
public:
    static GroupCoordinator & instance();

    static constexpr size_t max_retained_bytes = 256 * 1024 * 1024;

    using IsCancelled = std::function<bool()>;

    struct JoinRequest
    {
        String group_id;
        Int32 session_timeout_ms = 0;
        Int32 rebalance_timeout_ms = 0;
        String member_id;
        std::optional<String> group_instance_id;
        String protocol_type;
        std::vector<std::pair<String, String>> protocols;
        String client_id;
        String client_host;
    };

    struct JoinedMember
    {
        String member_id;
        std::optional<String> group_instance_id;
        String metadata;
    };

    struct JoinResult
    {
        ErrorCode error = ErrorCode::NONE;
        Int32 generation_id = -1;
        String protocol_type;
        std::optional<String> protocol_name;
        String leader;
        String member_id;
        /// Only for the leader.
        std::vector<JoinedMember> members;
    };

    JoinResult joinGroup(const JoinRequest & request, UInt64 initial_rebalance_delay_ms, const IsCancelled & is_cancelled);

    struct SyncResult
    {
        ErrorCode error = ErrorCode::NONE;
        String protocol_type;
        String protocol_name;
        String assignment;
    };

    SyncResult syncGroup(
        const String & group_id,
        Int32 generation_id,
        const String & member_id,
        const std::optional<String> & group_instance_id,
        const std::vector<std::pair<String, String>> & assignments,
        const IsCancelled & is_cancelled);

    ErrorCode heartbeat(const String & group_id, Int32 generation_id, const String & member_id, const std::optional<String> & group_instance_id);

    /// A static member can be removed by its instance id, with an empty member id.
    ErrorCode leaveGroup(const String & group_id, const String & member_id, const std::optional<String> & group_instance_id);

    /// Whether a member may commit offsets for the group.
    ErrorCode validateOffsetCommit(const String & group_id, Int32 generation_id, const String & member_id, const std::optional<String> & group_instance_id);

    struct GroupListing
    {
        String group_id;
        String protocol_type;
        String state;
    };

    std::vector<GroupListing> listGroups();

    struct MemberDescription
    {
        String member_id;
        std::optional<String> group_instance_id;
        String client_id;
        String client_host;
        String metadata;
        String assignment;
    };

    struct GroupDescription
    {
        String group_id;
        String state;
        String protocol_type;
        String protocol_name;
        std::vector<MemberDescription> members;
    };

    GroupDescription describeGroup(const String & group_id);

    /// The producer ids are random, so that the servers that expose the same replicated table, or a server after a restart,
    /// do not give the same id to different producers: the batches of idempotent producers are deduplicated by the id.
    static Int64 allocateProducerId();

private:
    GroupCoordinator();

    using Clock = std::chrono::steady_clock;

    /// The part of `retained_bytes` that belongs to a member: it is released when the member is removed.
    class RetainedBytesCharge
    {
    public:
        RetainedBytesCharge() = default;
        RetainedBytesCharge(const RetainedBytesCharge &) = delete;
        RetainedBytesCharge & operator=(const RetainedBytesCharge &) = delete;
        ~RetainedBytesCharge();

        [[nodiscard]] size_t bytes() const { return charged; }
        void set(size_t & total_, size_t bytes_);

    private:
        size_t * total = nullptr;
        size_t charged = 0;
    };

    struct Member
    {
        String member_id;
        /// Set for a static member.
        std::optional<String> group_instance_id;
        String client_id;
        String client_host;
        Int32 session_timeout_ms = 0;
        Int32 rebalance_timeout_ms = 0;
        std::vector<std::pair<String, String>> protocols;
        String assignment;
        Clock::time_point last_heartbeat;
        /// Has joined in the current rebalance.
        bool joined = false;
        /// Is waiting in JoinGroup or SyncGroup, so it is alive.
        enum class Awaiting : uint8_t
        {
            None,
            Join,
            Sync,
        };
        Awaiting awaiting = Awaiting::None;
        /// The size of the id of the group, which is a part of `charge`: a group exists while it has members.
        size_t group_id_size = 0;
        /// The size of the protocol type of the group, which is charged to every member, as the id of the group.
        size_t protocol_type_size = 0;
        RetainedBytesCharge charge;
    };

    enum class State : uint8_t
    {
        Empty,
        PreparingRebalance,
        CompletingRebalance,
        Stable,
    };

    using Members = std::map<String, Member>;

    struct Group
    {
        State state = State::Empty;
        Int32 generation = 0;
        String protocol_type;
        String protocol_name;
        String leader;
        Members members;
        Clock::time_point rebalance_deadline;
        Clock::time_point initial_delay_deadline;
        /// The number of requests that refer to the group while they wait without the lock, so it cannot be removed.
        size_t waiters = 0;
    };

    using Groups = std::map<String, Group>;

    static const char * stateName(State state);

    void prepareRebalance(Group & group, Clock::time_point now, std::chrono::milliseconds initial_delay);
    void tryCompleteJoin(Group & group, Clock::time_point now);
    void expireMembers(Group & group, Clock::time_point now);
    static String metadataForProtocol(const Member & member, const String & protocol);

    /// The size of the data from the requests that a member keeps, including its share of the group.
    static size_t retainedBytes(const Member & member);
    /// Whether the members may keep `new_bytes` instead of `old_bytes`.
    [[nodiscard]] bool canRetain(size_t old_bytes, size_t new_bytes) const;

    /// The member with the group instance id, if any.
    static Members::iterator findStaticMember(Group & group, const std::optional<String> & group_instance_id);

    /// Checks that the member id is of a member of the group, and that it is the current member id of the static member
    /// with the group instance id, if it is set.
    static ErrorCode checkMember(Group & group, const String & member_id, const std::optional<String> & group_instance_id);

    /// A group without members is removed, so that the groups that are not used do not accumulate.
    void removeGroupIfUnused(Groups::iterator it);
    /// Removes the members whose sessions have timed out of all groups, and the groups that are not used.
    void removeExpired(Clock::time_point now);

    std::mutex mutex;
    std::condition_variable cv;
    /// The total size of the data that the members of all groups keep, see `max_retained_bytes`. Protected by `mutex`.
    size_t retained_bytes = 0;
    /// Declared before `groups`, so that it is destroyed after the members that refer to it.
    Groups groups;
};

/** The current epochs of idempotent producers, to fence the requests of an older epoch.
  * A producer bumps its epoch with `InitProducerId` after an error and resets its sequence numbers, so a delayed request
  * of the previous epoch and the retry of the same records in the new epoch have different deduplication tokens:
  * the requests of the previous epoch are rejected with `INVALID_PRODUCER_EPOCH` instead.
  * The epochs are kept in memory of this server, so a producer must send its requests to the same server, as for consumer groups.
  * Only the producers that have bumped their epoch are tracked. A producer is forgotten only when its latest bump is older than
  * `retention`, which is much longer than a Kafka client waits for a request (`delivery.timeout.ms` is two minutes by default),
  * so no delayed request of a forgotten epoch can arrive anymore. At most `max_producers` producers are tracked:
  * when all of them have bumped their epoch within `retention`, a new bump is refused with a retriable error
  * instead of forgetting a producer whose delayed requests could still arrive.
  */
class ProducerEpochs
{
public:
    static ProducerEpochs & instance();

    static constexpr size_t max_producers = 100000;
    static constexpr std::chrono::seconds retention{1800};

    struct BumpResult
    {
        ErrorCode error = ErrorCode::NONE;
        Int16 epoch = -1;
    };

    /// Bumps the epoch of a producer that has the epoch `epoch` and returns the new epoch.
    /// Returns `INVALID_PRODUCER_EPOCH` if the producer is fenced: another `InitProducerId` has already bumped the epoch
    /// past `epoch + 1`, and `COORDINATOR_NOT_AVAILABLE` if `max_producers` producers have bumped their epochs within `retention`.
    /// A retry of the same `InitProducerId` gets the same new epoch.
    BumpResult bump(Int64 producer_id, Int16 epoch);

    /// Throws `INVALID_PRODUCER_EPOCH` if the epoch of a batch is older than the current epoch of the producer.
    void check(Int64 producer_id, Int16 epoch);

private:
    using Clock = std::chrono::steady_clock;

    struct Producer
    {
        Int16 epoch = 0;
        Clock::time_point last_bump;
        /// The position in `order`.
        ListWithMemoryTracking<Int64>::iterator position;
    };

    /// Forgets the producers whose latest bump is older than `retention`.
    void expire(Clock::time_point now) TSA_REQUIRES(mutex);

    std::mutex mutex;
    UnorderedMapWithMemoryTracking<Int64, Producer> producers TSA_GUARDED_BY(mutex);
    /// The producers in the order of their latest bump, to forget the expired ones.
    ListWithMemoryTracking<Int64> order TSA_GUARDED_BY(mutex);
};

struct CommittedOffset
{
    String topic;
    Int32 partition = 0;
    Int64 offset = -1;
    String metadata;
};

/// The committed offsets are stored in the table `BrokerSettings::offsets_table` (in the default database of topics),
/// created on the first commit as a `ReplacingMergeTree`. It can be created in advance with another engine,
/// e.g. `ReplicatedReplacingMergeTree`, with the columns `group_id`, `topic`, `partition`, `committed_offset`, `metadata`, `commit_time`.
void commitOffsets(const String & group_id, const std::vector<CommittedOffset> & offsets, const BrokerSettings & settings, const QueryContextFactory & make_context);

std::vector<CommittedOffset> fetchCommittedOffsets(const String & group_id, const BrokerSettings & settings, const QueryContextFactory & make_context);

}
