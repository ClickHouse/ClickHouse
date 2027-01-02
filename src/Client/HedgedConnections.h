#pragma once
#if defined(OS_LINUX) || defined(OS_DARWIN)

#include <atomic>
#include <deque>
#include <functional>
#include <limits>
#include <optional>

#include <Client/HedgedConnectionsFactory.h>
#include <Client/IConnections.h>
#include <Client/PacketReceiver.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


/** To receive data from multiple replicas (connections) from one shard asynchronously.
  * The principe of Hedged Connections is used to reduce tail latency:
  * if we don't receive data from replica and there is no progress in query execution
  * for a long time, we try to get new replica and send query to it,
  * without cancelling working with previous replica. This class
  * supports all functionality that MultipleConnections has.
  */
class HedgedConnections : public IConnections
{
public:
    using PacketReceiverPtr = std::unique_ptr<PacketReceiver>;
    struct ReplicaState
    {
        explicit ReplicaState(Connection * connection_) : connection(connection_), packet_receiver(std::make_unique<PacketReceiver>(connection_))
        {
        }

        Connection * connection = nullptr;
        PacketReceiverPtr packet_receiver;
        TimerDescriptor change_replica_timeout;
        bool is_change_replica_timeout_expired = false;
        bool sent_columns = false;
    };

    struct OffsetState
    {
        /// Replicas with the same offset.
        std::vector<ReplicaState> replicas;
        /// An amount of active replicas. When can_change_replica is false,
        /// active_connection_count is always <= 1 (because we stopped working with
        /// other replicas with the same offset)
        size_t active_connection_count = 0;
        bool can_change_replica = true;

        /// This flag is true exactly while this offset is in `offsets_queue`,
        /// waiting for a new replica. It's needed to process receive timeout
        /// (throw an exception when receive timeout expired and there is no
        /// new replica in process). Only an offset that can still change
        /// replica waits for one.
        bool next_replica_in_process = false;
    };

    /// We process events in epoll, so we need to determine replica by it's
    /// file descriptor. We store map fd -> replica location. To determine
    /// where replica is, we need a replica offset
    /// (the same as parallel_replica_offset), and index, which is needed because
    /// we can have many replicas with same offset (when receive_data_timeout has expired).
    struct ReplicaLocation
    {
        size_t offset;
        size_t index;
    };

    HedgedConnections(
        const ConnectionPoolWithFailoverPtr & pool_,
        ContextPtr context_,
        const ConnectionTimeouts & timeouts_,
        const ThrottlerPtr & throttler,
        PoolMode pool_mode,
        std::shared_ptr<QualifiedTableName> table_to_check_ = nullptr,
        AsyncCallback async_callback = {},
        GetPriorityForLoadBalancing::Func priority_func = {});

    void sendScalarsData(Scalars & data) override;

    void sendExternalTablesData(std::vector<ExternalTablesData> & data) override;

    void sendQuery(
        const ConnectionTimeouts & timeouts,
        const String & query,
        const String & query_id,
        UInt64 stage,
        ClientInfo & client_info,
        bool with_pending_data,
        const std::vector<String> & external_roles) override;

    void sendQueryPlan(const QueryPlan & query_plan) override;

    bool supportsQueryPlanSerializationVersion(UInt64 version) const override;

    UInt64 getServerRevisionOfLastPacket() const override { return server_revision_of_last_packet; }

    bool hasColumnsFromSenderOfLastPacket() const override { return columns_from_sender_of_last_packet; }

    void sendClusterFunctionReadTaskResponse(const ClusterFunctionReadTaskResponse &) override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "sendReadTaskResponse in not supported with HedgedConnections");
    }

    void sendMergeTreeReadTaskResponse(const ParallelReadResponse &) override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "sendMergeTreeReadTaskResponse in not supported with HedgedConnections");
    }

    void sendMergeTreeAllRangesAnnouncementResponse(const InitialAllRangesAnnouncementResponse &) override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "sendMergeTreeAllRangesAnnouncementResponse is not supported with HedgedConnections");
    }

    void sendDataflowStatistics(const ParallelReplicasDataflowStatistics &) override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "sendDataflowStatistics is not supported with HedgedConnections");
    }

    Packet receivePacket() override;

    Packet receivePacketUnlocked(AsyncCallback async_callback) override;

    UInt64 receivePacketTypeUnlocked(AsyncCallback async_callback) override;

    void disconnect() override;

    void sendCancel(bool no_wait) override;

    Packet drain() override;

    std::string dumpAddresses() const override;

    size_t size() const override { return offset_states.size(); }

    bool hasActiveConnections() const override { return active_connection_count > 0; }

    void setReplicaInfo(ReplicaInfo value) override { replica_info = value; }

    void setDistributedFanout(size_t total_connections) override { distributed_fanout = total_connections; }

    void setAsyncCallback(AsyncCallback async_callback) override;

private:
    /// If we don't receive data from replica and there is no progress in query
    /// execution for receive_data_timeout, we are trying to get new
    /// replica and send query to it. Beside sending query, there are some
    /// additional actions like sendScalarsData or sendExternalTablesData and we need
    /// to perform these actions in the same order on the new replica. So, we will
    /// save actions with replicas in pipeline to perform them on the new replicas.
    class Pipeline
    {
    public:
        void add(std::function<void(ReplicaState &)> send_function);

        void run(ReplicaState & replica);
    private:
        std::vector<std::function<void(ReplicaState &)>> pipeline;
    };

    Packet receivePacketFromReplica(const ReplicaLocation & replica_location);

    ReplicaLocation getReadyReplicaLocation(AsyncCallback async_callback = {});

    bool resumePacketReceiver(const ReplicaLocation & replica_location);

    void disableChangingReplica(const ReplicaLocation & replica_location);

    /// Stops the factory and retracts pending replica replacements: after the factory is
    /// stopped no replacement can arrive, so a pending flag would never be cleared.
    void stopChoosingReplicasAndRetractPending();

    /// Keeps the factory's descriptor in `epoll` exactly while some offset waits for a new replica.
    /// Must be called after every change of `offsets_queue`.
    void updateFactoryRegistration();

    void startNewReplica();

    void checkNewReplica();

    void processNewReplicaState(HedgedConnectionsFactory::State state, Connection * connection);

    void finishProcessReplica(ReplicaState & replica, bool disconnect);

    int getReadyFileDescriptor(AsyncCallback async_callback = {});

    HedgedConnectionsFactory hedged_connections_factory;

    /// All replicas in offset_states[offset] is responsible for process query
    /// with setting parallel_replica_offset = offset. In common situations
    /// replica_states[offset].replicas.size() = 1 (like in MultiplexedConnections).
    std::vector<OffsetState> offset_states;

    /// Map socket file descriptor to replica location (it's offset and index in OffsetState.replicas).
    std::unordered_map<int, ReplicaLocation> fd_to_replica_location;

    /// Map receive data timeout file descriptor to replica location.
    std::unordered_map<int, ReplicaLocation> timeout_fd_to_replica_location;

    /// A queue of offsets for new replicas. When we get RECEIVE_DATA_TIMEOUT from
    /// the replica, we push it's offset to this queue and start trying to get
    /// new replica. An offset leaves the queue when it gets a replica, when it
    /// commits to the replica it already has, or when no replica can arrive anymore.
    /// While the queue is not empty, the factory has connections in process.
    std::deque<size_t> offsets_queue;

    /// Whether the factory's descriptor is registered in `epoll`. Tracked here because nothing
    /// the factory counts tells it: its descriptor must be added and removed exactly once per
    /// transition, whatever happened to the connections it was establishing in between.
    bool factory_fd_registered = false;

    /// The current number of valid connections to the replicas of this shard.
    /// Atomic: `hasActiveConnections` reads it without `cancel_mutex` while `receivePacket` runs on another thread.
    std::atomic<size_t> active_connection_count = 0;

    /// We count offsets in which we can't change replica anymore,
    /// it's needed to cancel choosing new replicas when we
    /// disabled replica changing in all offsets.
    size_t offsets_with_disabled_changing_replica = 0;

    Pipeline pipeline_for_new_replicas;

    /// New replica may not support two-level aggregation due to version incompatibility.
    /// If we didn't disabled it, we need to skip this replica.
    bool disable_two_level_aggregation = false;

    /// Total number of remote connections across all shards in the distributed query.
    size_t distributed_fanout = 0;

    /// We will save replica with last received packet
    /// (except cases when packet type is EndOfStream or Exception)
    /// to resume it's packet receiver when new packet is needed.
    std::optional<ReplicaLocation> replica_with_last_received_packet;

    Packet last_received_packet;

    Epoll epoll{EpollNesting::HedgedConnections};
    ContextPtr context;
    const Settings & settings;
    ThrottlerPtr throttler;
    bool sent_query = false;
    bool cancelled = false;
    UInt64 server_revision_of_last_packet = std::numeric_limits<UInt64>::max();
    bool columns_from_sender_of_last_packet = false;

    ReplicaInfo replica_info;

    mutable std::mutex cancel_mutex;
};

}
#endif
