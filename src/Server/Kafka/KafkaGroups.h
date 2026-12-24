#pragma once

#include <Common/MapWithMemoryTracking.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Server/Kafka/KafkaTable.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>
#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>

#include <atomic>
#include <memory>
#include <mutex>

namespace DB
{
class Session;

/// Consumer groups with the classic protocol. Everything about them is here, the rest of the endpoint only passes requests on.
///
/// Each group has one coordinator among the servers. The members and their assignment are only in its memory: when it dies, another
/// server takes over and the members join again. Committed offsets are in Keeper, under the path of the table:
///
///     kafka_groups/servers/<broker id>                          ephemeral, who is there, with the UUID of the server
///     kafka_groups/groups/<group>                               since when it has no members; each takeover changes its version
///     kafka_groups/groups/<group>/owner                         ephemeral, the broker id of the coordinator
///     kafka_groups/groups/<group>/offsets/<topic>:<partition>   the offset, the leader epoch and the metadata of the client
///
/// A commit checks the version of the group in the same transaction, so a coordinator that was replaced cannot store anything.
/// A hash of the group and the available servers chooses the coordinator, so the groups are spread, and only those of a dead server move.
class KafkaGroups
{
public:
    static const VectorWithMemoryTracking<Kafka::Protocol::APIVersionRange> & supportedAPIs();

    /// There is a listener for each address of the server, and endpoints can give clients different addresses of the same servers. They
    /// share the groups. When the last one is gone, other servers can take over at once.
    struct Listener
    {
        const std::shared_ptr<KafkaGroups> groups;
        ~Listener() { groups->stop(); }
    };
    static std::shared_ptr<Listener> listen(ContextPtr global_context, const KafkaEndpoint & endpoint);

    KafkaGroups(ContextPtr global_context_, const KafkaEndpoint & endpoint_);
    ~KafkaGroups();

    /// Writes the body of the response. Members wait here for each other. The endpoint has the topics and
    /// the addresses for this client.
    void handle(
        Session & session, const KafkaEndpoint & endpoint, const Kafka::Protocol::RequestHeader & header,
        Kafka::Protocol::Reader & reader, Kafka::Protocol::Writer & writer);

private:
    struct Member;
    struct Group;
    struct Access;
    struct Call;
    using GroupPtr = std::shared_ptr<Group>;

    void stop();
    KafkaKeeper getKeeper() const;
    /// Which server should have the group, -1 if none is there.
    Int32 choose(const Strings & servers, const String & name) const;
    /// Finds the group and makes this server its coordinator if it should be. A group that does not exist is only created on request.
    Access acquire(const String & name, bool create);
    Int16 claim(Group & group, const KafkaKeeper & keeper, bool create) const;
    void release(Group & group, const KafkaKeeper & keeper) const;
    void remove(Group & group, const KafkaKeeper & keeper) const;
    /// Removes members that are silent, and completes a rebalance if nobody else has to join.
    void advance(Group & group, const KafkaKeeper & keeper) const;
    /// Every second.
    void maintain();
    void maintain(Group & group, const KafkaKeeper & keeper) const;

    template <typename Request>
    Int16 process(const Request & request, const Call & call, typename Request::Response & response);
    Int16 findCoordinator(const String & name, const KafkaEndpoint & endpoint, KafkaBrokerAddress & result) const;
    void listGroups(Int16 version, Kafka::Protocol::Writer & writer);
    void describeGroup(const String & name, Int16 version, Kafka::Protocol::Writer & writer);
    Int16 deleteGroup(const String & name);

    const ContextPtr global_context;
    /// Only what is the same in all of its endpoints is used, and that is the table, the broker id and the expiration.
    const KafkaEndpoint own;
    /// The Keeper session in which this server is registered. Without that it cannot be a coordinator.
    std::atomic<Int64> registered = 0;

    std::mutex mutex;
    /// Each one has its own mutex, which is taken after this one or without it.
    MapWithMemoryTracking<String, GroupPtr> groups;
    bool stopped = false;
    BackgroundSchedulePoolTaskHolder maintenance;
};
}
