#pragma once

#include <atomic>
#include <chrono>
#include <filesystem>
#include <limits>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <IO/ReadBuffer.h>
#include <Storages/Kafka/KafkaConsumer2.h>
#include <Storages/Kafka/StorageKafkaUtils.h>
#include <base/scope_guard.h>
#include <Common/ZooKeeper/ZooKeeper.h>

namespace DB
{

/// Wrapper around KafkaConsumer2 that manages locks, committed offsets and intent sizes in Keeper.
///
/// It assigns a specific list of topic partitions to KafkaConsumer2 without relying on the rebalance logic of Kafka.
/// The general workflow to use this class:
///   1. If `isInUse()` returns false, `startUsing` must be called before calling `prepareToPoll` or `poll`. This will
/// create the Kafka client inside KafkaConsumer2 if necessary
///   2. If `needsKeeper()` returns true, then `setKeeper` must be called to set the new Keeper session.
///   3. If `prepareToPoll` returns an empty optional, then it is possible to call `poll` to start to consume some
/// messages.
///   4. If the consumed messages are processed successfully, then the the batch must be committed using  the returned
/// `OffsetGuard`.
///
/// From thread-safety perspective the functions of this class falls into three categories:
///   a) Functions `startUsing` and `stopUsing`: they need exclusive access to the object, so they
/// cannot be called simultaneously with other functions. No exceptions.
///   b) Function `getStat`: it can be called simultaneously with any other functions (including itself), except for
/// the functions of category a).
///   c) All other functions: they can be called simultaneously with `getStat`, but nothing else, not even each other
/// or themselves.
class KeeperHandlingConsumer
{
public:
    enum class CannotPollReason : uint8_t
    {
        NoMetadata,
        KeeperSessionEnded,
        NoPartitions,
    };

    class MessageInfo
    {
    public:
        explicit MessageInfo(const KafkaConsumer2 & kafka_consumer_);

        [[nodiscard]] String currentTopic() const;
        [[nodiscard]] int32_t currentPartition() const;
        [[nodiscard]] int64_t currentOffset() const;
        /// Views into the message, see `KafkaConsumer2::currentKey`.
        [[nodiscard]] std::string_view currentKey() const;
        [[nodiscard]] std::string_view currentPayload() const;
        /// Milliseconds since epoch, nullopt when the broker sent no timestamp.
        [[nodiscard]] std::optional<int64_t> currentTimestampMs() const;
        [[nodiscard]] const VectorWithMemoryTracking<Kafka::RecordHeader> & currentHeaderList() const;

    private:
        const KafkaConsumer2 & kafka_consumer;
    };

    class OffsetGuard
    {
    public:
        OffsetGuard(KeeperHandlingConsumer & consumer_, int64_t new_offset_, bool replays_existing_intent_);
        OffsetGuard(OffsetGuard && other) noexcept;
        ~OffsetGuard();

        void commit();
        /// Rolls back the offsets. Only valid when the insert of the batch has not started in this
        /// attempt. If the batch is fresh, its intent is discarded too: nobody tried to insert its
        /// messages, so there is nothing to deduplicate, and the intent would only force the next
        /// batch to replay the same messages for no reason. If the batch replays an existing
        /// intent, the intent is preserved: the insert of an earlier attempt may have committed the
        /// rows (e.g. it reported an unknown status), so a later batch must still replay the same
        /// messages for deduplication.
        void rollbackBeforeInsert();
    private:
        bool needs_rollback{true};
        KeeperHandlingConsumer * consumer;
        int64_t new_offset;
        /// Whether the intent existed before the batch of this guard was collected.
        bool replays_existing_intent;
    };

    using MessageSinkFunction = std::function<bool(
        ReadBufferPtr, const MessageInfo &, bool /*has_more_polled_messages*/, bool /*stalled*/, bool /*replaying_intent*/, bool /*retry*/)>;

    static constexpr auto DEMAND_AWARE_SUFFIX = ":demand_aware";

    ~KeeperHandlingConsumer();

    KeeperHandlingConsumer(
        const KafkaConsumer2Ptr & kafka_consumer_,
        const std::shared_ptr<zkutil::ZooKeeper> & keeper_,
        const std::filesystem::path & keeper_path_,
        const String & replica_name_,
        size_t idx_,
        const LoggerPtr & log_,
        size_t num_consumers_,
        std::atomic<bool> & replica_holds_tmp_lock_,
        UInt64 partition_shard_num_ = 0,
        UInt64 shard_count_ = 0);

    /// It is important that the consumer is using the same Keeper session as the storage to make sure all ephemeral
    /// nodes are handled at the same time, e.g.: if a replica is deactivated because of session loss, all of its
    /// consumers should lose connection to keeper.
    bool needsNewKeeper() const;
    void setKeeper(const std::shared_ptr<zkutil::ZooKeeper> & keeper_);

    /// The concept of `prepareToPoll` and `poll` is quite a bit quirky, but I didn't find a better way to:
    ///   1. Separate the logic of converting messages to rows with virtual columns and everything else
    ///   2. Do not expose KafkaConsumer2, so KeeperHandlingConsumer has some kind of control over the offsets
    ///   3. Only do the heavy initialization once the consumer can actually poll messages
    /// 1: KeeperHandlingConsumer shouldn't be aware of the logic how a single message is turned into rows. It doesn't
    /// need to know about virtual columns, error streams, etc.
    /// 2: By polling `KafkaConsumer2` directly the user (StorageKafka2) should report back the intent size in order to
    /// be able to save it before pushing the block. Yes, the current solution does not solve this (in
    /// MessageSinkFunction KeeperHandlingConsumer has no control over the blocks) completely, but I think it is a good
    /// compromise. In the future we might add a similar class than `KafkaSource` to handle the conversion of messages
    /// to rows, but right now this is not the priority.
    /// 3: There are several reasons why KeeperHandlingConsumer might not be able to poll messages:
    ///   - Keeper session has ended
    ///   - Couldn't get the list of topic partitions from Kafka
    ///   - Couldn't lock any topic partitions
    /// In case of these reasons it doesn't make sense to set up the whole pipeline, which not the lightest operation.
    /// As a result we have the the MessageSink callback. In the end I think the extra complexity worth it.
    /// `locks_refresh_polls` is how many extra poll cycles the consumer may keep its current
    /// assignment before this does a full Keeper round (refresh locks + rebalance). It is passed in
    /// rather than captured in the constructor because consumers are built once in
    /// `StorageKafka2::startup()` and reused across Keeper sessions, so a captured value would stay
    /// frozen for the lifetime of the attachment. 0 refreshes on every cycle.
    std::optional<CannotPollReason> prepareToPoll(UInt64 locks_refresh_polls, size_t retry_interval_ms);
    void markDemandInKeeper(size_t retry_interval_ms);
    void removeDemandInKeeper();

    /// Returns empty optional if polling it not possible or no messages were polled.
    /// Returns an OffsetGuard that rollbacks the offsets unless it is committed or deactivated.
    std::optional<OffsetGuard> poll(MessageSinkFunction & message_sink);

    /// Only from the message sink of `poll`: until a batch is sealed, batches of that partition read one message or the intent.
    void markCurrentPartitionForRetry() noexcept;

    using ConfigCreator = std::function<KafkaConsumer2::Configuration()>;
    /// Returns true if a new consumer was created
    bool startUsing(const ConfigCreator & config_creator);
    void stopUsing();
    bool isInUse() const { return in_use; }
    UInt64 getLastUsedUsec() const { return last_used_usec; }
    bool hasConsumer() const { return kafka_consumer->hasConsumer(); }

    /// Can be called simultaneously with most of the functions, see the class comment for details.
    StorageKafkaUtils::ConsumerStatistics getStat() const;
    /// The same. Makes a poll that waits for a broker look at the flag that stops the consumer.
    void notifyStopped() const { kafka_consumer->notifyStopped(); }
    IKafkaExceptionInfoSinkPtr getExceptionInfoSink() const;
    void addNumMessagesSkipped(UInt64 num) { kafka_consumer->addNumMessagesSkipped(num); }
private:
    using TopicPartition = KafkaConsumer2::TopicPartition;
    using TopicPartitions = KafkaConsumer2::TopicPartitions;
    using TopicPartitionOffset = KafkaConsumer2::TopicPartitionOffset;
    using TopicPartitionOffsets = KafkaConsumer2::TopicPartitionOffsets;

    struct LockedTopicPartitionInfo
    {
        /// Gives back the temporary lock of the replica. Declared before `lock`, so it runs after the lock node is removed.
        scope_guard release_replica_tmp_lock;
        zkutil::EphemeralNodeHolderPtr lock;
        std::optional<int64_t> committed_offset;
        std::optional<uint64_t> intent_size;
    };

    using TopicPartitionLocks = std::
        unordered_map<TopicPartition, LockedTopicPartitionInfo, KafkaConsumer2::TopicPartitionHash, KafkaConsumer2::TopicPartitionEquality>;

    using TopicPartitionSet
        = std::unordered_set<TopicPartition, KafkaConsumer2::TopicPartitionHash, KafkaConsumer2::TopicPartitionEquality>;

    struct ActiveReplicasInfo
    {
        UInt64 active_replica_count{0};
        std::vector<String> lockless_active_replicas;
        std::unordered_map<String, String> demand_of_lockless;
        std::unordered_set<String> demand_unaware_lockless;
        /// The fewest locks held by an active replica that holds some.
        size_t min_locks_of_replica_with_locks{std::numeric_limits<size_t>::max()};
    };

    std::filesystem::path keeper_path;
    const String replica_name;
    const size_t idx;

    /// Consumers configured on this node (`kafka_num_consumers`). Fixed for the lifetime of
    /// the storage; used to split the node's lock quota. See `computeConsumerQuota`.
    const size_t num_consumers;

    /// Shared by the consumers of the storage on this replica, so the replica holds at most one temporary lock while every
    /// active replica holds locks and none of them stays below its permanent quota. Owned by the storage, which outlives
    /// its consumers.
    std::atomic<bool> & replica_holds_tmp_lock;

    /// Partition affinity settings (enabled when shard_count > 0)
    UInt64 partition_shard_num = 0;
    UInt64 shard_count = 0;

    KafkaConsumer2Ptr kafka_consumer;
    zkutil::ZooKeeperPtr keeper;
    size_t topic_partition_index_to_consume_from{0};
    // TODO: handle KafkaAssignedPartitions and KafkaConsumersWithAssignment metric when assigned_topic_partitions is modified
    TopicPartitions assigned_topic_partitions{};
    size_t poll_count = 0;
    TopicPartitionSet partitions_to_retry;

    /// Protects access to the locks, because they are accessed simultaneously when statistics are collected
    mutable std::mutex topic_partition_locks_mutex;
    TopicPartitionLocks TSA_GUARDED_BY(topic_partition_locks_mutex) permanent_locks{};
    TopicPartitionLocks TSA_GUARDED_BY(topic_partition_locks_mutex) tmp_locks{};
    LoggerPtr log;

    // Quota, how many temporary locks can be taken in current round
    size_t tmp_locks_quota{};
    // Consecutive rounds, in which this consumer polled its assignment, with an active replica below its permanent quota
    size_t rounds_with_replica_below_quota{};

    std::unordered_map<String, size_t> TSA_GUARDED_BY(topic_partition_locks_mutex) lockless_rounds_by_replica;

    bool demand_published = false;

    std::chrono::steady_clock::time_point last_demand_time{};

    struct DemandState
    {
        String last_value;
        size_t retention_ms = 1500;
        std::chrono::steady_clock::time_point last_change{};
    };
    std::unordered_map<String, DemandState> TSA_GUARDED_BY(topic_partition_locks_mutex) demand_state_by_replica;

    std::atomic<UInt64> last_poll_timestamp = 0;
    std::atomic<UInt64> last_commit_timestamp = 0;
    std::atomic<UInt64> num_commits = 0;
    std::atomic<bool> in_use = false;
    /// Last used time (for TTL)
    std::atomic<UInt64> last_used_usec = 0;

    /// Computes this consumer's share of node_quota, distributing remainder by consumer
    /// index so all consumers' quotas sum to exactly node_quota.
    size_t computeConsumerQuota(size_t node_quota) const;

    std::pair<TopicPartitionSet, ActiveReplicasInfo> getLockedTopicPartitions();
    ActiveReplicasInfo getActiveReplicasInfo(const std::unordered_map<String, size_t> & lock_count_by_replica);
    std::pair<TopicPartitions, ActiveReplicasInfo> getAvailableTopicPartitions(const TopicPartitionOffsets & all_topic_partitions);
    std::optional<LockedTopicPartitionInfo> createLocksInfoIfFree(const TopicPartition & partition_to_lock);

    LockedTopicPartitionInfo & getTopicPartitionLockLocked(const TopicPartition & topic_partition) TSA_REQUIRES(topic_partition_locks_mutex);
    void updatePermanentLocksLocked(const TopicPartitions & available_topic_partitions, size_t topic_partitions_count, size_t active_replica_count) TSA_REQUIRES(topic_partition_locks_mutex);
    void lockTemporaryLocksLocked(
        const TopicPartitions & available_topic_partitions,
        size_t node_quota,
        bool has_replica_below_quota,
        bool polled_assignment,
        const std::vector<String> & lockless_active_replicas,
        const std::unordered_map<String, String> & demand_of_lockless,
        const std::unordered_set<String> & demand_unaware_lockless) TSA_REQUIRES(topic_partition_locks_mutex);

    void rollbackToCommittedOffsets();
    /// Callable while an exception is propagating, where a throw would terminate the server.
    void rollbackToCommittedOffsetsNoThrow() noexcept;

    void saveCommittedOffset(int64_t new_offset);
    void saveIntentSize(const KafkaConsumer2::TopicPartition & topic_partition, const std::optional<int64_t> & offset, uint64_t intent);
    /// Drops the intent of a batch that was abandoned before its insert started. Callable while an
    /// exception is propagating, where a throw would terminate the server.
    void discardIntentSizeNoThrow() noexcept;
    // To build and execute the transactions that save the commit and intent nodes
    void addSetOrCreateRequest(Coordination::Requests & ops, const std::filesystem::path & path, const String & data);
    void executeMultiInKeeper(Coordination::Requests ops);
    // Searches first in permanent_locks, then in tmp_locks.


    std::filesystem::path getTopicPartitionPath(const TopicPartition & topic_partition);
    std::filesystem::path getTopicPartitionLockPath(const TopicPartition & topic_partition);

    void appendToAssignedTopicPartitions(const TopicPartitionLocks & locks);
};
}
