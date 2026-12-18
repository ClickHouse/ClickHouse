#pragma once

/// Cluster: bootstrap, cached metadata (topics -> partitions -> leader, topic
/// UUIDs, broker addresses), per-broker connection pools, coordinator cache.
/// Thread-safe; connections are checked out per operation so parallel calls
/// from different threads do not serialize on one socket.

#include <Storages/Kafka/Clients/BrokerConnection.h>
#include <Storages/Kafka/Clients/Client.h>
#include <Storages/Kafka/Clients/ClientConfig.h>
#include <Storages/Kafka/Clients/Net/Transport.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/types.h>

#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <vector>

namespace re2
{
class RE2;
}

namespace DB::Kafka
{

struct BrokerAddress
{
    /// A name or a literal address. An IPv6 literal is without the brackets: they belong to the `host:port` notation.
    String host;
    UInt16 port = 0;
};

struct LeaderRef
{
    Int32 node_id = -1;
    Int32 leader_epoch = -1;
    TopicID topic_id;
    BrokerAddress address;
};

using TransportFactory = std::function<std::unique_ptr<Net::Transport>()>;

class Cluster
{
public:
    /// `factory_` defaults to TCPTransport wired to the shared WakeupSource;
    /// tests inject ScriptedTransport factories.
    explicit Cluster(ClientConfig config_, TransportFactory factory_ = {});
    ~Cluster();

    void wakeup() { wakeup_source->wakeup(); }
    /// See `Net::WakeupSource::notify`.
    void notify() const { wakeup_source->notify(); }
    const Net::WakeupSource & getWakeupSource() const { return *wakeup_source; }
    const ClientConfig & getConfig() const { return config; }

    /// The name matches one of `ClientConfig::excluded_topics`: for this client the topic does not exist.
    bool isTopicExcluded(const String & topic) const;

    /// RAII connection checkout. Returns the connection to the pool on
    /// destruction when it is still healthy, drops it otherwise.
    class Lease
    {
    public:
        Lease(Cluster & cluster_, Int32 node_id_, std::unique_ptr<BrokerConnection> connection_, bool pooled_);
        ~Lease();
        Lease(Lease && other) noexcept;
        Lease & operator=(Lease &&) = delete;
        Lease(const Lease &) = delete;
        Lease & operator=(const Lease &) = delete;

        BrokerConnection & operator*() { return *connection; }
        BrokerConnection * operator->() { return connection.get(); }

        /// Whether the connection was opened to this address. The one who keeps a lease for a broker checks it
        /// when it learns the address of the broker again, see `acquire`.
        [[nodiscard]] bool isTo(const BrokerAddress & address) const;

    private:
        Cluster * cluster;
        Int32 node_id;
        std::unique_ptr<BrokerConnection> connection;
        bool pooled;
    };

    /// Connection to a specific broker, at the address that the metadata has for it now. The connections of
    /// a broker are kept by its id, and the metadata can give the id another address: the broker was started
    /// again under another name, or the address belongs to another broker now. A connection to the old address
    /// is not a connection to this broker anymore, and it is not given out.
    Lease acquire(Int32 node_id, const BrokerAddress & address, const Net::Deadline & deadline);
    /// Connection to any broker, used for metadata and coordinator lookups. The brokers of the metadata
    /// are asked in a circle. The addresses of the configuration are for a cluster whose brokers are not known
    /// yet, and for one whose known brokers do not give a connection anymore (`ClientConfig::rebootstrap`).
    /// A candidate has `ClientConfig::connect_timeout` for the setup of its connection, and the call goes on
    /// to the next one while it has time. The candidates that did not answer when they were asked last are
    /// asked after the others. `ErrorKind::Timeout` is thrown before the deadline when the candidates are over
    /// and one of them did not answer: a caller that has to go on until its deadline asks again.
    Lease acquireControl(const Net::Deadline & deadline);

    /// Fetch metadata for `topics` from any broker and merge it into the
    /// cache. With tolerate_topic_errors=false a non-zero topic error (except
    /// LEADER_NOT_AVAILABLE, which accompanies in-flight auto-creation) throws.
    void refreshMetadata(
        const std::vector<String> & topics_,
        bool allow_auto_create,
        bool tolerate_topic_errors,
        const Net::Deadline & deadline);

    /// Cached topic metadata; refreshes when missing or older than
    /// metadata_max_age. The returned snapshot is a copy (no locks held).
    Protocol::MetadataTopic topicMetadata(const String & topic, const Net::Deadline & deadline, bool force_refresh = false);

    /// Cache probe without any wire activity.
    std::optional<Protocol::MetadataTopic> cachedTopic(const String & topic) const;

    /// Leader routing for one partition, refreshing stale/unknown entries once.
    LeaderRef leaderFor(const TopicPartition & tp, const Net::Deadline & deadline);

    /// Drop the cached entry so the next use refreshes (stale-leader errors).
    void invalidateTopic(const String & topic);

    /// Connection to the group coordinator, resolving and caching it via
    /// FindCoordinator on first use.
    Lease acquireCoordinator(const String & group, const Net::Deadline & deadline);
    /// The same for a caller that has no deadline for it: a `poll` that joins the group, whose own time is
    /// not for a step that cannot be left in the middle. Each step has the time that the configuration
    /// gives it, from the moment when it starts: `ClientConfig::connect_timeout` for the connection to
    /// a broker that is asked about the coordinator, `ClientConfig::request_timeout` for the lookup (it is
    /// a request), `ClientConfig::connect_timeout` for the connection to the coordinator. With the time of
    /// one setup for all of them, a broker that answers the lookup later than that and in time for a request
    /// would fail the call every time. With the time of one request for all of them, the connection to
    /// the coordinator would have what the lookup has left of it, and a setting of the request time below
    /// the time that a setup takes would fail every setup.
    Lease acquireCoordinatorWithConfiguredTimeouts(const String & group);
    /// Drop the cached coordinator: it has answered that it is not the one (NOT_COORDINATOR /
    /// COORDINATOR_NOT_AVAILABLE), or it has not answered at all.
    void invalidateCoordinator(const String & group);

    struct BrokersSnapshot
    {
        VectorWithMemoryTracking<BrokerMetadata> brokers;
        std::optional<String> cluster_id;
        Int32 controller_id = -1;
    };
    BrokersSnapshot knownBrokers() const;
    /// The address of a broker that was learned last, if the broker is in the metadata that was read last.
    /// It is the address of that metadata, or of the lookup of a coordinator that was made after it.
    std::optional<BrokerAddress> brokerAddress(Int32 node_id) const;

    /// Deadline-aware retry backoff that honours wakeup().
    void backoff(std::chrono::milliseconds duration, const Net::Deadline & deadline) const;

    const LoggerPtr & getLogger() const { return log; }

private:
    struct CachedTopic
    {
        Protocol::MetadataTopic raw;
        std::chrono::steady_clock::time_point fetched_at;
    };

    struct Pool
    {
        std::vector<std::unique_ptr<BrokerConnection>> idle;
        size_t total = 0;
    };

    std::unique_ptr<BrokerConnection> makeConnection() const;
    void releaseConnection(Int32 node_id, std::unique_ptr<BrokerConnection> connection, bool pooled);
    /// As many as the brokers that the cluster has listed, see `brokers`.
    using ControlCandidates = VectorWithMemoryTracking<std::pair<Int32, BrokerAddress>>;
    ControlCandidates controlCandidates();
    /// Without a deadline, each step has the time of the configuration, see `acquireCoordinatorWithConfiguredTimeouts`.
    Lease acquireCoordinatorImpl(const String & group, const Net::Deadline * deadline);

    ClientConfig config;
    /// `ClientConfig::excluded_topics`, compiled.
    std::vector<std::shared_ptr<const re2::RE2>> excluded_topics;
    std::vector<BrokerAddress> bootstrap;
    std::shared_ptr<Net::WakeupSource> wakeup_source;
    TransportFactory factory;
    LoggerPtr log;

    mutable std::mutex cache_mutex;
    /// The topics and the brokers are as many as the brokers say.
    UnorderedMapWithMemoryTracking<String, CachedTopic> topics;
    std::unordered_map<String, std::pair<Int32, BrokerAddress>> coordinators;
    MapWithMemoryTracking<Int32, BrokerMetadata> brokers;
    std::optional<String> cluster_id;
    Int32 controller_id = -1;

    mutable std::mutex pools_mutex;
    std::map<Int32, Pool> pools;
    size_t control_round_robin = 0;
    /// The addresses (host and port) of the candidates of `acquireControl` that did not set up a connection in
    /// time when they were asked last, with the number of that attempt: a later attempt has a larger number.
    /// It is by address and not by broker: a broker that has another address now is another candidate.
    /// An address is forgotten when a connection to it is set up, by `acquireControl` or by anyone else.
    MapWithMemoryTracking<std::pair<String, UInt16>, UInt64> control_unanswered;
    UInt64 control_unanswered_attempts = 0;

    friend class Lease;
};

/// Parse "host:port" (port optional, default 9092). An IPv6 literal is in brackets, `[2001:db8::1]:9092`,
/// and the host of the result is without them.
BrokerAddress parseBrokerAddress(const String & entry);

}
