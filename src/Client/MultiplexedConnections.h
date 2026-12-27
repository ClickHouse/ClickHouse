#pragma once

#include <atomic>
#include <limits>
#include <mutex>
#include <Common/Throttler.h>
#include <Client/Connection.h>
#include <Client/ConnectionPoolWithFailover.h>
#include <IO/ConnectionTimeouts.h>
#include <Client/IConnections.h>

namespace DB
{

/** To retrieve data directly from multiple replicas (connections) from one shard
  * within a single thread. As a degenerate case, it can also work with one connection.
  * It is assumed that all functions except sendCancel are always executed in one thread.
  *
  * The interface is almost the same as Connection.
  */
class MultiplexedConnections final : public IConnections
{
public:
    /// Accepts ready connection.
    MultiplexedConnections(Connection & connection, ContextPtr context_, const ThrottlerPtr & throttler_);
    /// Accepts ready connection and keep it alive before drain
    MultiplexedConnections(std::shared_ptr<Connection> connection_, ContextPtr context_, const ThrottlerPtr & throttler_);

    /// Accepts a vector of connections to replicas of one shard already taken from pool.
    MultiplexedConnections(std::vector<IConnectionPool::Entry> && connections, ContextPtr context_, const ThrottlerPtr & throttler_);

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

    void sendClusterFunctionReadTaskResponse(const ClusterFunctionReadTaskResponse & response) override;
    void sendMergeTreeReadTaskResponse(const ParallelReadResponse & response) override;
    void sendMergeTreeAllRangesAnnouncementResponse(const InitialAllRangesAnnouncementResponse & response) override;
    void sendQueryCoordinationResponse(const QueryCoordinationResponse & response) override;
    void sendDataflowStatistics(const ParallelReplicasDataflowStatistics & statistics) override;

    Packet receivePacket() override;

    void disconnect() override;

    void sendCancel(bool no_wait) override;

    Packet drain() override;

    std::string dumpAddresses() const override;

    /// Without locking, because sendCancel() does not change this number.
    size_t size() const override { return replica_states.size(); }

    bool hasActiveConnections() const override { return active_connection_count > 0; }

    void setReplicaInfo(ReplicaInfo value) override { replica_info = value; }

    void setDistributedFanout(size_t total_connections) override { distributed_fanout = total_connections; }

    void setAsyncCallback(AsyncCallback async_callback) override;

private:
    Packet receivePacketUnlocked(AsyncCallback async_callback) override;

    UInt64 receivePacketTypeUnlocked(AsyncCallback async_callback) override;

    /// Internal version of `dumpAddresses` function without locking.
    std::string dumpAddressesUnlocked() const;

    /// Description of a single replica.
    struct ReplicaState
    {
        Connection * connection = nullptr;
        ConnectionPool::Entry pool_entry;
        /// The protocol revision of the replica, known once the query is sent to it.
        UInt64 server_revision = 0;
        bool sent_columns = false;
    };

    /// Get a replica where you can read the data.
    ReplicaState & getReplicaForReading();

    /// Mark the replica as invalid.
    void invalidateReplica(ReplicaState & replica_state);

    ContextPtr context;
    const Settings & settings;

    /// The current number of valid connections to the replicas of this shard.
    /// Atomic: `hasActiveConnections` reads it without `cancel_mutex` while `receivePacket` runs on another thread.
    std::atomic<size_t> active_connection_count = 0;

    std::vector<ReplicaState> replica_states;
    std::unordered_map<int, size_t> fd_to_replica_state_idx;

    /// Connection that received last block.
    Connection * current_connection = nullptr;
    /// Shared connection, may be empty. Used to keep object alive before draining.
    std::shared_ptr<Connection> connection_ptr;

    bool sent_query = false;
    bool cancelled = false;
    UInt64 server_revision_of_last_packet = std::numeric_limits<UInt64>::max();
    bool columns_from_sender_of_last_packet = false;

    /// std::nullopt if parallel reading from replicas is not used
    std::optional<ReplicaInfo> replica_info;

    /// Total number of remote connections across all shards in the distributed query.
    /// Used to scale interactive_delay to reduce progress/profile event traffic.
    size_t distributed_fanout = 0;

    /// A mutex for the sendCancel function to execute safely in separate thread.
    mutable std::mutex cancel_mutex;

    friend struct RemoteQueryExecutorRoutine;
};

}
