#pragma once

/// A member of a Kafka consumer group: subscribes to topics, takes part in the eager
/// (classic) rebalance protocol - `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup` -
/// and fetches from the partitions the group assigned to it.
///
/// Like the rest of the client it owns no threads:
///   - `poll` (and everything else that is not marked thread-safe) belongs to one thread, the
///     consuming one. Joining the group is a state machine advanced by `poll`: a `JoinGroup`
///     can stay unanswered for as long as the rebalance timeout, so `poll` sends it, returns
///     at its own deadline and picks the answer up on a later call.
///   - `heartbeat` is thread-safe and has to be called periodically by the owner (the table
///     engine schedules a background task for it), because a session must stay alive while
///     the consuming thread is busy with a batch for longer than the session timeout.
///
/// Fetching: one request in flight per partition leader, with all partitions of this consumer
/// that live there. `poll` waits for whichever broker answers first; requests that are still
/// unanswered at the deadline stay in flight and are picked up by the next `poll`.

#include <Storages/Kafka/Clients/Cluster.h>
#include <Storages/Kafka/Clients/ClientConfig.h>
#include <Storages/Kafka/Clients/Types.h>

#include <Common/MapWithMemoryTracking.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

namespace DB::Kafka
{

namespace Protocol
{
struct FetchResponse;
struct JoinGroupResponse;
struct SyncGroupAssignment;
struct SyncGroupResponse;
}

struct GroupConsumerConfig
{
    String group_id;
    /// Static membership (KIP-345): the member keeps its partitions over a restart that is
    /// shorter than the session timeout, and does not leave the group on close.
    std::optional<String> group_instance_id;
    std::vector<String> topics;
    /// In the order of preference; the coordinator picks the first one all members support.
    std::vector<String> assignment_strategies = {"range", "roundrobin"};

    std::chrono::milliseconds session_timeout{45'000};
    std::chrono::milliseconds heartbeat_interval{3'000};
    /// The longest pause between two calls of `poll` before the member leaves the group, and
    /// the time the coordinator waits for the members to rejoin during a rebalance.
    std::chrono::milliseconds max_poll_interval{300'000};

    OffsetResetPolicy auto_offset_reset = OffsetResetPolicy::Latest;

    /// How long a broker may hold a fetch request while it has less than `fetch_min_bytes`.
    std::chrono::milliseconds fetch_max_wait{500};
    Int32 fetch_min_bytes = 1;
    Int32 fetch_max_bytes = 52'428'800;
    Int32 max_partition_fetch_bytes = 1'048'576;
    /// The pause after a failure (of a connection, of a request for the offsets, of a fetch, of a heartbeat,
    /// of a join of the group) before what has failed is tried again. The joins double it with every failure
    /// in a row.
    std::chrono::milliseconds retry_backoff{500};
    /// Sent to the brokers, so that they can serve fetches from a replica in the same rack (KIP-392).
    String client_rack;
    /// Ask the brokers to create the subscribed topics that do not exist.
    bool allow_auto_create_topics = false;
};

struct ConsumedRecord
{
    /// Shared with all other records of the same topic.
    std::shared_ptr<const String> topic;
    Int32 partition = 0;
    Record record;
};

class GroupConsumer
{
public:
    struct Callbacks
    {
        /// Both are called on the consuming thread, from `poll`, `rejoin` or `close`.
        /// `on_revoked` gets everything that was assigned; after it returns the partitions
        /// are not consumed anymore. It may call `commit`: when the group merely started a
        /// rebalance, or the consumer is being closed, the consumer is still a member of
        /// the generation at that moment (`commit` throws when it was kicked out).
        std::function<void(const std::vector<TopicPartition> &)> on_assigned;
        std::function<void(const std::vector<TopicPartition> &)> on_revoked;
        /// Non-fatal errors that are handled by retrying: an unreachable broker, a rebalance
        /// that failed, a partition without a leader. Called on the thread that hit the error
        /// (the consuming one or the one that calls `heartbeat`).
        std::function<void(const Exception &)> on_error;
        /// An attempt to join the group failed and is going to be repeated. Called on the
        /// consuming thread, before `on_error` for the same failure.
        std::function<void()> on_rebalance_failed;
    };

    /// `factory` is for the tests, see `Cluster`.
    GroupConsumer(ClientConfig client_config, GroupConsumerConfig config_, Callbacks callbacks_, TransportFactory factory = {});
    /// Leaves the group (see `close`), with a short timeout.
    ~GroupConsumer();

    GroupConsumer(const GroupConsumer &) = delete;
    GroupConsumer & operator=(const GroupConsumer &) = delete;

    /// Up to `max_records` records from the assigned partitions. Returns what is already
    /// buffered at once; otherwise waits up to `timeout` for the group to give an assignment
    /// and for the brokers to send data. An empty result means that nothing arrived in time.
    /// Throws `Exception` for the errors that retrying is not going to fix (authentication,
    /// authorization, an unsupported assignment strategy) and when interrupted by `wakeup`.
    std::vector<ConsumedRecord> poll(std::chrono::milliseconds timeout, size_t max_records);

    /// Commit the offsets (the offset of the next record to consume, for every partition)
    /// as a member of the current generation of the group. Throws if the group is being
    /// rebalanced or the member is not a part of it anymore.
    void commit(const std::vector<TopicPartitionOffset> & offsets, std::chrono::milliseconds timeout);

    /// The committed offsets of the group; -1 when there is none for a partition.
    std::vector<TopicPartitionOffset> committed(const std::vector<TopicPartition> & partitions, std::chrono::milliseconds timeout);

    /// Continue the consumption of an assigned partition from the given offset. Buffered
    /// records of the partition are dropped. Partitions that are not assigned are ignored.
    void seek(const TopicPartitionOffset & offset);
    /// Continue from the committed offset (or according to `auto_offset_reset` when there is
    /// none). It is resolved by the next `poll`.
    void seekToCommitted(const TopicPartition & partition);

    /// Leave the group and forget the assignment; the next `poll` joins again, as a new member.
    void rejoin(std::chrono::milliseconds timeout);

    /// Revoke the assignment and leave the group. `poll` after it joins again.
    void close(std::chrono::milliseconds timeout);

    /// Thread-safe. Interrupts a blocked call on any thread, see `Client::wakeup`.
    void wakeup();

    /// Thread-safe. Makes the calls that are blocked look at the flag of the `Net::InterruptionScope`
    /// of their thread at once, see `Client::notify`.
    void notify() const;

    /// Thread-safe. Sends a heartbeat when it is due, and makes the member leave the group
    /// when `poll` was not called for longer than `max_poll_interval`. Never throws for errors
    /// of the broker or of the network: they are reported through `Callbacks::on_error`, and
    /// the consuming thread acts on them in `poll`. Returns the time until the next call is due.
    std::chrono::milliseconds heartbeat();

    /// Thread-safe.
    std::vector<TopicPartition> getAssignment() const;
    /// Thread-safe. For every assigned partition, the offset after the last record `poll`
    /// returned; -1 when nothing was returned since the partition was assigned or sought.
    std::vector<TopicPartitionOffset> getPositions() const;
    /// Thread-safe. Empty when the consumer is not a member of the group.
    String getMemberID() const;

    struct PartitionStatistics
    {
        TopicPartition partition;
        /// See `getPositions`.
        Int64 position = -1;
        /// The next offset to request from the broker; -1 while it is not resolved.
        Int64 fetch_offset = -1;
        /// The last offset committed through this consumer; -1 when there was none.
        Int64 committed_offset = -1;
        Int64 high_watermark = -1;
        Int64 last_stable_offset = -1;
        Int64 log_start_offset = -1;
        Int32 leader = -1;
        UInt64 records_consumed = 0;
        UInt64 bytes_consumed = 0;
        size_t records_buffered = 0;
    };

    struct Statistics
    {
        String state;
        String member_id;
        Int32 generation_id = -1;
        String assignment_strategy;
        UInt64 rebalances = 0;
        /// Milliseconds since the last rebalance finished; -1 when there was none.
        Int64 rebalance_age_ms = -1;
        UInt64 fetch_requests = 0;
        UInt64 fetch_errors = 0;
        UInt64 records_consumed = 0;
        UInt64 bytes_consumed = 0;
        UInt64 commits = 0;
        UInt64 heartbeats = 0;
        std::vector<PartitionStatistics> partitions;
    };
    /// Thread-safe.
    Statistics getStatistics() const;

    const GroupConsumerConfig & getConfig() const { return config; }

private:
    using Clock = std::chrono::steady_clock;

    enum class State : UInt8
    {
        /// Not a member. `poll` starts joining (not earlier than `next_join_attempt`).
        Unjoined,
        /// `JoinGroup` is sent, the response did not arrive yet.
        Joining,
        /// `SyncGroup` is sent, the response did not arrive yet.
        Syncing,
        /// A member of the current generation, with an assignment.
        Stable,
    };

    static const char * stateName(State value);

    struct ReadReplica
    {
        Int32 node_id = -1;
        BrokerAddress address;
        Clock::time_point expires_at{};
    };

    struct PartitionState
    {
        std::shared_ptr<const String> topic;
        /// The next offset to request; negative while it is not resolved.
        Int64 fetch_offset = -1;
        /// Resolve `fetch_offset` from the committed offset of the group first.
        bool use_committed = true;
        /// There is no valid offset and the policy is `OffsetResetPolicy::Error`:
        /// the partition is not consumed until somebody seeks it.
        bool offset_reset_failed = false;
        /// Incremented by `seek`: a response to a request sent before it must be dropped.
        UInt64 seek_epoch = 0;
        bool fetch_in_flight = false;
        /// Fetched records that `poll` did not return yet. The next fetch of the partition
        /// is sent only when all of them are returned, which bounds the memory.
        VectorWithMemoryTracking<Record> buffer;
        size_t buffer_pos = 0;
        std::optional<LeaderRef> leader;
        Clock::time_point leader_resolved_at{};
        /// The replica that the leader told the consumer to fetch from instead of it (KIP-392:
        /// the one in the rack of the consumer), until it fails or the choice gets old.
        std::optional<ReadReplica> read_replica;
        /// Do not touch the partition before this time (after an error).
        Clock::time_point retry_at{};
        /// Do not ask the leader for the offset to start from before this time (after an error).
        Clock::time_point offset_retry_at{};

        PartitionStatistics statistics;
    };

    struct FetchedPartition
    {
        TopicPartition partition;
        Int64 fetch_offset = 0;
        UInt64 seek_epoch = 0;
    };

    /// The connection to one broker that partitions are fetched from (the leader, or the replica
    /// the leader prefers), with at most one fetch request in flight.
    struct Fetcher
    {
        std::optional<Cluster::Lease> lease;
        std::optional<BrokerConnection::PendingResponse> pending;
        /// When the request in flight was sent: a broker that does not answer it is given up.
        Clock::time_point sent_at{};
        /// What the request in flight asked for.
        std::vector<FetchedPartition> fetched;
        /// Do not connect to the broker before this time (after an error).
        Clock::time_point retry_at{};
        /// The partition that the last request to the broker started with: the next one starts after it.
        std::optional<TopicPartition> last_start;
    };

    /// The partitions of an assignment, as `poll` takes them: with all that they need allocated.
    struct PreparedAssignment
    {
        MapWithMemoryTracking<TopicPartition, PartitionState> partitions;
        /// The same partitions, for `Callbacks::on_assigned`.
        std::vector<TopicPartition> list;
    };

    /// Deadlines of the steps `poll` cannot abandon in the middle because its own timeout is
    /// short: connecting to a broker, and a request with its response.
    Net::Deadline connectDeadline() const;
    Net::Deadline requestDeadline() const;
    /// Gives up the fetch requests that the brokers took and did not answer in time.
    void expireFetches();

    /// Joining the group; the consuming thread, `coordinator_mutex` is held.
    void driveJoin(const Net::Deadline & deadline);
    /// The connection for the next request of a join: the one of the join, or another one when the
    /// session of that one is about to expire.
    BrokerConnection & joinConnection();
    void sendJoinGroup();
    void onJoinGroupResponse(const Protocol::JoinGroupResponse & response);
    void onSyncGroupResponse(const Protocol::SyncGroupResponse & response);
    VectorWithMemoryTracking<Protocol::SyncGroupAssignment> assignAsLeader(const Protocol::JoinGroupResponse & response);
    /// Forget the join that is in progress; the next `poll` starts a new one after a pause.
    void abandonJoin();
    /// The pause before the next attempt to join, after one that has failed: twice as long as after the failure
    /// before it.
    void delayNextJoin();
    /// Returns true when the error has to be thrown to the caller of `poll`.
    bool failJoin(const Exception & e);
    /// `coordinator_mutex` is held.
    void onMembershipError(Int16 code, Int32 for_generation);

    std::map<String, Int32> loadPartitionCounts(const std::vector<String> & topics_);
    void checkSubscribedTopicsChanged();
    void leaveGroup(const String & member_id_, const Net::Deadline & deadline);

    /// The assignment; the consuming thread.
    static PreparedAssignment prepareAssignment(const MapWithMemoryTracking<String, VectorWithMemoryTracking<Int32>> & assigned);
    void applyAssignment(PreparedAssignment && assigned);
    void revokeAssignment();
    void publishSnapshot();

    /// What a part of a pass of `poll` may still wait for. A pass has three parts that wait for the brokers:
    /// the offsets to start from (`resolveFetchOffsets`), the fetches (`sendFetches`) and their responses
    /// (`receiveFetches`). The steps of a part go one after another: the committed offsets and the start or
    /// the end of every partition that has none; the leader of every partition and the connection to every
    /// broker that partitions are fetched from; the rest of every response that has started to come.
    /// A broker that does not answer takes the whole timeout of its step, and several such brokers together
    /// take many times longer than the poll. So when a broker has not answered a step of a part in time
    /// and the time of the poll is over, the part starts no other step that waits: what is left is done by
    /// the next poll, which starts after the offset, after the connection and after the response that were
    /// tried last, so each of them has its turn. With brokers that do not answer, a poll lasts for its own
    /// time and one timeout of the client for each of the parts at most.
    /// A part does not cut the other one: the offset of a partition whose leader does not answer fails in
    /// every pass, and it would leave the other partitions without their fetches.
    /// A failure that is an answer cuts nothing: an error of a broker (a partition without a leader)
    /// and a refused connection (a broker that is down) take no time, and they can last for hours.
    /// An answer that comes slowly and within its timeout cuts nothing either: each of them is waited for,
    /// so a poll of brokers that answer slowly lasts longer than that.
    /// While the brokers answer nothing is cut, whatever the time of the poll is: a poll with no time to
    /// wait does as much as a long one.
    struct PassWaits
    {
        const Net::Deadline & deadline;
        bool timed_out = false;

        void onFailure(const Exception & e) { timed_out |= e.getKind() == ErrorKind::Timeout; }
        [[nodiscard]] bool allowed() const { return !timed_out || !deadline.expired(); }
    };

    /// Fetching; the consuming thread. `now` is one reading of the clock for a whole pass of
    /// `poll`: all of them compare the retry times with it, so what one skips, another waits for.
    /// `deadline` is the one of the poll, see `PassWaits`.
    void serveBuffered(std::vector<ConsumedRecord> & out, size_t max_records);
    void resolveFetchOffsets(Clock::time_point now, const Net::Deadline & deadline);
    void resetOffset(const TopicPartition & tp, PartitionState & partition);
    void sendFetches(Clock::time_point now, const Net::Deadline & deadline);
    bool receiveFetches(const Net::Deadline & deadline, Clock::time_point now);
    void onFetchResponse(Int32 node_id, Fetcher & fetcher, const Protocol::FetchResponse & response, Int16 version);
    void failFetcher(Int32 node_id, Fetcher & fetcher, const Exception & e);
    /// Forgets the connection to the broker and the request in flight, without an error and without a pause.
    void dropFetcher(Fetcher & fetcher);
    /// The earliest of the retry times that are after `now`.
    std::optional<Clock::time_point> nextRetryTime(Clock::time_point now) const;
    void waitUntil(const Net::Deadline & deadline);
    bool waitReadable(const std::vector<BrokerConnection *> & connections, const Net::Deadline & deadline);

    /// May be called with `coordinator_mutex` held: `Callbacks::on_error` must not call the consumer back.
    void reportError(const Exception & e) const;

    const GroupConsumerConfig config;
    /// `GroupConsumerConfig::topics` without the ones that the client excludes (`ClientConfig::excluded_topics`).
    std::vector<String> subscription;
    const Callbacks callbacks;
    Cluster cluster;
    LoggerPtr log;

    /// Membership. Changed by the consuming thread and by `heartbeat`.
    mutable std::mutex coordinator_mutex;
    /// Set by `close` and cleared by `heartbeat` when the consumer is a member again, both under
    /// `coordinator_mutex`: a heartbeat of a membership that the consumer has given up does not wait for its
    /// answer. The coordinator may never answer, and the one who closes the consumers of a table waits for
    /// the task that sends the heartbeats.
    std::atomic<bool> heartbeat_interrupted{false};
    /// Atomic for a cheap look from `heartbeat`; changed only under `coordinator_mutex`.
    std::atomic<State> state{State::Unjoined};
    String member_id;
    Int32 generation_id = -1;
    String assignment_strategy;
    bool is_leader = false;
    /// Set when the group started a rebalance or kicked the member out: the next `poll`
    /// revokes the assignment and joins again.
    bool rejoin_needed = false;
    Clock::time_point next_join_attempt{};
    /// How many attempts to join the group have failed in a row.
    size_t failed_joins = 0;
    Clock::time_point last_poll{};
    Clock::time_point last_heartbeat{};
    std::optional<Clock::time_point> last_rebalance;
    UInt64 rebalances = 0;
    UInt64 heartbeats = 0;
    UInt64 commits = 0;

    /// The consuming thread only (the first four are also guarded by `coordinator_mutex`,
    /// because `close` resets them together with the membership).
    /// The connection with the unanswered `JoinGroup` or `SyncGroup`.
    std::optional<Cluster::Lease> join_connection;
    std::optional<BrokerConnection::PendingResponse> join_pending;
    Clock::time_point join_sent_at{};
    /// The assignment from `SyncGroup` that `poll` has to apply.
    std::optional<PreparedAssignment> new_assignment;
    /// For the group leader: the topics of all members and the partition counts used for the
    /// assignment. When the counts change, the leader starts a rebalance.
    std::vector<String> group_topics;
    std::map<String, Int32> assigned_partition_counts;
    Clock::time_point partition_counts_checked_at{};

    /// True between `Callbacks::on_assigned` and `Callbacks::on_revoked`; the assignment can be empty.
    bool has_assignment = false;
    MapWithMemoryTracking<TopicPartition, PartitionState> partitions;
    /// Round-robin over the partitions between the calls of `poll`.
    std::optional<TopicPartition> last_served;
    MapWithMemoryTracking<Int32, Fetcher> fetchers;
    /// The broker that a pass tried to connect to last, see `sendFetches`.
    std::optional<Int32> last_connect_attempt;
    /// The broker whose response a pass waited for last and did not get whole, see `receiveFetches`.
    std::optional<Int32> last_receive_timeout;
    /// The partition whose leader a pass asked for the offset to start from last, see `resolveFetchOffsets`.
    std::optional<TopicPartition> last_offset_reset;
    /// Do not ask the coordinator for the committed offsets before this time (after an error).
    Clock::time_point offsets_retry_at{};
    UInt64 fetch_requests = 0;
    UInt64 fetch_errors = 0;
    /// Records and bytes consumed from the partitions that are not assigned anymore.
    std::pair<UInt64, UInt64> consumed_before{0, 0};

    /// What the thread-safe getters return; refreshed by the consuming thread.
    mutable std::mutex snapshot_mutex;
    Statistics snapshot;
};

}
