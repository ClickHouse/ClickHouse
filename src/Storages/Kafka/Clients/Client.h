#pragma once

#include <Storages/Kafka/Clients/ClientConfig.h>
#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/Types.h>

#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

namespace DB::Kafka
{

class Cluster;

class PartitionProducer;
class PartitionReader;

namespace Net
{
class Transport;
}

struct BrokerMetadata
{
    Int32 node_id = -1;
    String host;
    Int32 port = 0;
    std::optional<String> rack;
};

struct PartitionMetadata
{
    Int32 partition = 0;
    Int32 leader_id = -1;
    Int32 leader_epoch = -1;
    VectorWithMemoryTracking<Int32> replicas;
    VectorWithMemoryTracking<Int32> isr;
};

struct TopicMetadata
{
    String name;
    TopicID topic_id;
    bool is_internal = false;
    VectorWithMemoryTracking<PartitionMetadata> partitions;
};

struct ClusterMetadata
{
    VectorWithMemoryTracking<BrokerMetadata> brokers;
    std::optional<String> cluster_id;
    Int32 controller_id = -1;
    VectorWithMemoryTracking<TopicMetadata> topics;
};

/// One stateless "give me messages from this topic-partition" call.
struct FetchSpec
{
    String topic;
    Int32 partition = 0;
    Int64 offset = 0;
    /// Broker-side long poll: how long the broker may hold the request while
    /// it waits for min_bytes to accumulate. Clamped to the call deadline.
    Int32 max_wait_ms = 500;
    Int32 min_bytes = 1;
    /// Per-partition byte cap for one response.
    Int32 max_bytes = 1 << 20;
    /// The replica to fetch from instead of the leader: the one that the leader named in
    /// `FetchResult::preferred_read_replica`. -1: the leader.
    Int32 read_replica = -1;
};

struct FetchResult
{
    /// Absolute offsets/timestamps; control batches and pre-offset records
    /// (batch compaction artifacts) are already filtered out.
    VectorWithMemoryTracking<Record> records;
    Int32 leader = -1;
    Int64 high_watermark = -1;
    Int64 log_start_offset = -1;
    /// Where the next fetch should continue. Advances past control batches
    /// and compacted gaps even when `records` is empty.
    Int64 next_offset = 0;
    /// The response ended in a partial batch (cut at max_bytes) that was
    /// discarded; the next fetch returns it whole.
    bool truncated_tail = false;
    /// Offsets below this are decided (committed or aborted); under
    /// read_committed consumption effectively ends here. -1 when unknown.
    Int64 last_stable_offset = -1;
    /// KIP-392: the leader sent no records and named the replica in the rack of the client that
    /// the fetches have to go to. -1 otherwise.
    Int32 preferred_read_replica = -1;
    /// The fetch went to `FetchSpec::read_replica`, and the replica could not serve it (it is
    /// behind, or it is not a replica anymore): the error code of the broker. It is not an
    /// exception, because the leader knows better, also whether the offset is really out of
    /// range: the next fetch has to go to the leader.
    Int16 read_replica_error = 0;
};

/// Synchronous Kafka client. Zero background threads: every operation runs on
/// the calling thread, bounded by a deadline. Thread-safe — operations check
/// out connections from small per-broker pools, so calls from different
/// threads proceed in parallel.
class Client
{
public:
    explicit Client(ClientConfig config);
    /// Test hook: the connections to the brokers are made by `transport_factory`.
    Client(ClientConfig config, std::function<std::unique_ptr<Net::Transport>()> transport_factory);
    ~Client();
    Client(const Client &) = delete;
    Client & operator=(const Client &) = delete;

    /// Topic metadata for the named topics (cheap: pooled connection + cache
    /// bounded by metadata_max_age). Empty list = brokers only.
    ClusterMetadata getMetadata(const std::vector<String> & topics, std::chrono::milliseconds timeout);

    /// Metadata with allow_auto_topic_creation=true, polled until the topic
    /// has partitions (broker-side creation is asynchronous).
    void ensureTopic(const String & topic, std::chrono::milliseconds timeout);

    /// Consume one batch from one topic-partition. No groups, no subscription,
    /// no rebalance — requirement 3.
    FetchResult fetch(const FetchSpec & spec, std::chrono::milliseconds timeout);

    /// Resolve earliest/latest/by-timestamp to a concrete offset.
    Int64 listOffset(const TopicPartition & tp, OffsetSpec spec, std::chrono::milliseconds timeout);

    /// Group-less offset commit (generation -1, empty member id): the group is
    /// a named storage slot, membership does not exist. ClickHouse owns the
    /// assignment.
    void commitOffsets(
        const String & group, const std::vector<TopicPartitionOffset> & offsets, std::chrono::milliseconds timeout);

    /// Committed offsets for the given partitions; offset -1 = nothing stored.
    std::vector<TopicPartitionOffset> fetchCommittedOffsets(
        const String & group, const std::vector<TopicPartition> & partitions, std::chrono::milliseconds timeout);

    struct ProduceSpec
    {
        String topic;
        Int32 partition = 0;
        /// Record offsets/deltas are assigned by the library; set key/value/
        /// headers/timestamp_ms only. timestamp_ms -1 = now.
        std::vector<Record> records;
        /// -1 = all ISR, 1 = leader only, 0 = fire-and-forget.
        Int16 acks = -1;
        Compression compression = Compression::None;
        /// -1 = the codec's default level.
        int compression_level = -1;
    };

    struct ProduceResult
    {
        /// Offset assigned to the first record (-1 with acks=0).
        Int64 base_offset = -1;
        Int64 log_append_time_ms = -1;
    };

    /// Synchronous produce of one batch to one partition.
    ProduceResult produce(const ProduceSpec & spec, std::chrono::milliseconds timeout);

    /// Interrupt every blocked call on any thread with ErrorKind::Wakeup.
    /// One-shot: calls started afterwards proceed normally.
    void wakeup();

    /// Thread-safe. Makes the calls that are blocked look at the flag of the `Net::InterruptionScope`
    /// of their thread at once: called after the flag is set. It interrupts nothing by itself.
    void notify() const;

private:
    friend class PartitionProducer;
    friend class PartitionReader;
    friend class TopicProducer;
    /// Internal: shared cluster state (metadata cache, pools, wakeup).
    Cluster & getCluster();

    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
