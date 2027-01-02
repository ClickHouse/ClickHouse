#pragma once

#include <Client/Connection.h>
#include <Storages/MergeTree/RequestResponse.h>

namespace DB
{
struct ClusterFunctionReadTaskResponse;

/// Base class for working with multiple replicas (connections)
/// from one shard within a single thread
class IConnections : boost::noncopyable
{
public:
    /// Send all scalars to replicas.
    virtual void sendScalarsData(Scalars & data) = 0;
    /// Send all content of external tables to replicas.
    virtual void sendExternalTablesData(std::vector<ExternalTablesData> & data) = 0;

    /// Send request to replicas.
    virtual void sendQuery(
        const ConnectionTimeouts & timeouts,
        const String & query,
        const String & query_id,
        UInt64 stage,
        ClientInfo & client_info,
        bool with_pending_data,
        const std::vector<String> & external_roles) = 0;

    virtual void sendQueryPlan(const QueryPlan & query_plan) = 0;

    /// All currently connected replicas must support this version before the caller sends a
    /// query-plan packet serialized at it.
    [[nodiscard]] virtual bool supportsQueryPlanSerializationVersion(UInt64 version) const = 0;

    /// The protocol revision of the replica that sent the last packet returned by `receivePacket`.
    /// Before the first packet, it is the maximum value.
    [[nodiscard]] virtual UInt64 getServerRevisionOfLastPacket() const = 0;

    /// Whether the replica that sent the last packet returned by `receivePacket` has sent a `Data` block
    /// with columns. Before the first packet, it is false.
    [[nodiscard]] virtual bool hasColumnsFromSenderOfLastPacket() const = 0;

    virtual void sendClusterFunctionReadTaskResponse(const ClusterFunctionReadTaskResponse &) = 0;
    virtual void sendMergeTreeReadTaskResponse(const ParallelReadResponse & response) = 0;
    virtual void sendMergeTreeAllRangesAnnouncementResponse(const InitialAllRangesAnnouncementResponse & response) = 0;
    virtual void sendDataflowStatistics(const ParallelReplicasDataflowStatistics & statistics) = 0;

    /// Get packet from any replica.
    virtual Packet receivePacket() = 0;

    /// Version of `receivePacket` function without locking.
    virtual Packet receivePacketUnlocked(AsyncCallback async_callback) = 0;

    virtual UInt64 receivePacketTypeUnlocked(AsyncCallback async_callback) = 0;

    /// Break all active connections.
    virtual void disconnect() = 0;

    /// Send a request to replicas to cancel the request. With `no_wait`, see `Connection::sendCancelNoWait`.
    virtual void sendCancel(bool no_wait) = 0;

    /** On each replica, read and skip all packets to EndOfStream or Exception.
      * Returns EndOfStream if no exception has been received. Otherwise
      * returns the last received packet of type Exception.
      */
    virtual Packet drain() = 0;

    /// Get the replica addresses as a string.
    [[nodiscard]] virtual std::string dumpAddresses() const = 0;

    struct ReplicaAddress
    {
        String host;
        UInt16 port;
    };

    /// Addresses (host, port) of the replicas to penalize in the failover pool after these connections
    /// failed with a network error, before the query is retried on another replica: the replicas whose
    /// connection failed (dropped by the implementation before the error was rethrown), or, if the error
    /// cannot be attributed to a particular replica, all replicas these connections are established to.
    /// The default is for implementations that do not support such retries.
    [[nodiscard]] virtual std::vector<ReplicaAddress> getFailedReplicaAddresses() const { return {}; }

    struct ReplicaInfo
    {
        size_t number_of_current_replica{0};
    };

    /// This is needed in max_parallel_replicas case.
    /// We create a RemoteQueryExecutor for each replica
    virtual void setReplicaInfo(ReplicaInfo value) = 0;

    /// Set the total number of remote connections across all shards in a distributed query.
    /// Used to scale `interactive_delay` by sqrt(fanout) to reduce progress/profile event traffic.
    virtual void setDistributedFanout(size_t /*total_connections*/) {}


    /// Returns the number of replicas.
    [[nodiscard]] virtual size_t size() const = 0;

    /// Check if there are any valid replicas.
    [[nodiscard]] virtual bool hasActiveConnections() const = 0;

    virtual ~IConnections() = default;

    virtual void setAsyncCallback(AsyncCallback) {}
};

}
