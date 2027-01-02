/// `GroupConsumer` against brokers that live in memory: no sockets and no threads. Every
/// connection is a `ScriptedTransport`; the responses are not scripted in advance by their
/// position in the stream, but queued per API and written when the matching request arrives,
/// so that a test says what the brokers answer, not which connection carries what. A request
/// that finds no answer stays unanswered, like a `JoinGroup` during a rebalance or a `Fetch`
/// from an idle partition: `poll` then returns at once, because nothing can become readable.

#include <gtest/gtest.h>

#include <Storages/Kafka/Clients/GroupConsumer.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/ConsumerProtocol.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Fetch.h>
#include <Storages/Kafka/Clients/Protocol/Messages/FindCoordinator.h>
#include <Storages/Kafka/Clients/Protocol/Messages/GroupMembership.h>
#include <Storages/Kafka/Clients/Protocol/Messages/ListOffsets.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>
#include <Storages/Kafka/Clients/Protocol/Messages/OffsetCommit.h>
#include <Storages/Kafka/Clients/Protocol/Messages/OffsetFetch.h>
#include <Storages/Kafka/Clients/Protocol/Messages/SASL.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>

#include "MemoryPeak.h"
#include "ScriptedTransport.h"

#include "config.h"

#if USE_KAFKA
#    include <Storages/Kafka/KafkaConsumer1.h>
#    include <Common/logger_useful.h>
#endif

#include <fmt/format.h>

#include <algorithm>
#include <atomic>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <new>
#include <set>
#include <thread>
#include <utility>

using namespace DB::Kafka;
using namespace DB::Kafka::Protocol;
using namespace std::chrono_literals;
using DB::Kafka::Tests::ScriptedTransport;
using DB::MapWithMemoryTracking;
using DB::VectorWithMemoryTracking;

namespace
{

/// What the brokers advertise: the highest version of every API (the lowest one is 0).
struct BrokerVersions
{
    std::map<APIKey, Int16> max_versions;
    /// Brokers before Kafka 2.4 answer `APIVersions` v3 with `UNSUPPORTED_VERSION` in the v0 layout.
    Int16 api_versions_max = 3;
    /// A cluster whose `inter.broker.protocol.version` is below 2.8 has no ids of the topics, whatever
    /// versions its brokers speak.
    bool topic_ids = true;
};

/// Apache Kafka 3.7: some of the APIs are newer than what the client speaks.
BrokerVersions modernBrokers()
{
    BrokerVersions versions;
    versions.max_versions = {
        {APIKey::Fetch, 16},
        {APIKey::ListOffsets, 8},
        {APIKey::Metadata, 12},
        {APIKey::OffsetCommit, 9},
        {APIKey::OffsetFetch, 9},
        {APIKey::FindCoordinator, 4},
        {APIKey::JoinGroup, 9},
        {APIKey::Heartbeat, 4},
        {APIKey::LeaveGroup, 5},
        {APIKey::SyncGroup, 5},
    };
    return versions;
}

/// The same brokers with SASL.
BrokerVersions modernBrokersWithSASL()
{
    auto versions = modernBrokers();
    versions.max_versions[APIKey::SASLHandshake] = 1;
    versions.max_versions[APIKey::SASLAuthenticate] = 2;
    return versions;
}

/// Apache Kafka 2.2 (`cp-kafka:5.2.0`), the oldest broker of the integration tests:
/// nothing is flexible, there are no topic ids and no static membership.
BrokerVersions kafka22Brokers()
{
    BrokerVersions versions;
    versions.max_versions = {
        {APIKey::Fetch, 10},
        {APIKey::ListOffsets, 5},
        {APIKey::Metadata, 7},
        {APIKey::OffsetCommit, 6},
        {APIKey::OffsetFetch, 5},
        {APIKey::FindCoordinator, 2},
        {APIKey::JoinGroup, 4},
        {APIKey::Heartbeat, 2},
        {APIKey::LeaveGroup, 2},
        {APIKey::SyncGroup, 2},
    };
    versions.api_versions_max = 2;
    return versions;
}

/// The time of a request in the tests of a broker that does not answer. The answers of the other requests
/// of such a test have to come within it, also in a slow build on a busy machine: the transport of the
/// tests refuses a read whose deadline has passed, as a socket does.
constexpr auto short_request_timeout = 100ms;
/// Longer than `short_request_timeout` together with the 10 ms that the tests add to it (the wait of a
/// fetch, the time of a rebalance).
constexpr auto longer_than_a_request = 130ms;

TopicID topicID(const String & topic)
{
    TopicID id;
    for (size_t i = 0; i < id.data.size(); ++i)
        id.data[i] = static_cast<UInt8>(topic[i % topic.size()] + i);
    return id;
}

String recordsBlob(Int64 base_offset, const std::vector<String> & values)
{
    DB::VectorWithMemoryTracking<BatchRecord> records;
    for (size_t i = 0; i < values.size(); ++i)
    {
        BatchRecord record;
        record.offset_delta = static_cast<Int32>(i);
        record.value = RecordBytes(values[i]);
        records.push_back(std::move(record));
    }
    return encodeBatches({RecordBatch::make(base_offset, std::move(records))});
}

/// What a `Fetch` response says about one partition.
struct FetchedData
{
    TopicPartition partition;
    /// An encoded sequence of batches; empty when there is no data.
    String records;
    Int16 error_code = 0;
    Int64 high_watermark = -1;
    /// KIP-392: the replica that the leader tells the consumer to fetch from.
    Int32 preferred_read_replica = -1;
};

FetchedData fetched(const String & topic, Int32 partition, Int64 base_offset, const std::vector<String> & values)
{
    FetchedData data;
    data.partition = {topic, partition};
    data.records = recordsBlob(base_offset, values);
    data.high_watermark = base_offset + static_cast<Int64>(values.size());
    return data;
}

FetchedData fetchError(const String & topic, Int32 partition, Int16 error_code)
{
    FetchedData data;
    data.partition = {topic, partition};
    data.error_code = error_code;
    return data;
}

/// Forwards to a `ScriptedTransport` that outlives the connection, and shows every written
/// frame to the brokers.
class ObservedTransport final : public Net::Transport
{
public:
    ObservedTransport(std::shared_ptr<ScriptedTransport> impl_, std::function<void(std::string_view)> on_write_)
        : impl(std::move(impl_))
        , on_write(std::move(on_write_))
    {
    }

    ~ObservedTransport() override { impl->close(); }

    void connect(const String & host, UInt16 port, const Net::Deadline & deadline) override { impl->connect(host, port, deadline); }
    size_t readSome(char * data, size_t size, const Net::Deadline & deadline) override { return impl->readSome(data, size, deadline); }
    void writeAll(std::string_view data, const Net::Deadline & deadline) override
    {
        impl->writeAll(data, deadline);
        on_write(data);
    }
    bool readable() override { return impl->readable(); }
    void close() override { impl->close(); }
    bool isOpen() const override { return impl->isOpen(); }

private:
    std::shared_ptr<ScriptedTransport> impl;
    std::function<void(std::string_view)> on_write;
};

/// A cluster of two brokers, `broker-1` and `broker-2`, behind the bootstrap address.
class FakeBrokers
{
public:
    /// A request as the brokers saw it.
    template <typename Request>
    struct Sent
    {
        Request request;
        Int16 version = 0;
        /// The host of the connection it came through.
        String host;
        /// The number of that connection, in the order of opening.
        size_t connection = 0;
    };

    /// Topic -> the leader of every partition.
    std::map<String, std::vector<Int32>> topics = {{"t", {1}}};
    Int32 leader_epoch = 3;
    Int32 coordinator = 1;
    /// The brokers of the cluster: `broker-N` for every id.
    std::vector<Int32> broker_ids = {1, 2};
    /// The brokers that the metadata has at another host: the id -> the host.
    std::map<Int32, String> moved_brokers;
    /// The hosts that take a connection and answer nothing, the handshake included.
    std::set<String> silent_hosts;
    /// The hosts that close the connection after a response that they have cut (see `cutResponsesOf`).
    std::set<String> closing_hosts;
    /// The committed offsets of the group; `OffsetCommit` writes here.
    std::map<TopicPartition, Int64> committed;
    /// What `ListOffsets` answers; zero when there is no entry.
    std::map<TopicPartition, Int64> log_start_offsets;
    std::map<TopicPartition, Int64> log_end_offsets;
    /// The versions of the `APIVersions` requests of all connections, in the order of arrival.
    std::vector<Int16> handshakes;
    /// The lifetime of a SASL session that the brokers tell to a client that has authenticated (KIP-368).
    /// Zero: they tell none.
    Int64 session_lifetime_ms = 0;

    explicit FakeBrokers(BrokerVersions versions_)
        : versions(std::move(versions_))
    {
        registerAPI<MetadataRequest>();
        registerAPI<FindCoordinatorRequest>();
        registerAPI<JoinGroupRequest>();
        registerAPI<SyncGroupRequest>();
        registerAPI<HeartbeatRequest>();
        registerAPI<LeaveGroupRequest>();
        registerAPI<OffsetFetchRequest>();
        registerAPI<OffsetCommitRequest>();
        registerAPI<ListOffsetsRequest>();
        registerAPI<FetchRequest>();
        registerAPI<SASLHandshakeRequest>();
        registerAPI<SASLAuthenticateRequest>();

        /// What needs no script: the lookups, the offsets, and a group coordinator that is
        /// happy with everything. `JoinGroup`, `SyncGroup` and `Fetch` are answered only
        /// when a test says how.
        always<MetadataRequest>([this](const MetadataRequest & request) { return metadata(request); });
        always<FindCoordinatorRequest>([this](const FindCoordinatorRequest & request) { return findCoordinator(request); });
        always<OffsetFetchRequest>([this](const OffsetFetchRequest & request) { return offsetFetch(request); });
        always<OffsetCommitRequest>([this](const OffsetCommitRequest & request) { return offsetCommit(request, BrokerError::NONE); });
        always<ListOffsetsRequest>([this](const ListOffsetsRequest & request) { return listOffsets(request); });
        always<HeartbeatRequest>([](const HeartbeatRequest &) { return HeartbeatResponse{}; });
        always<LeaveGroupRequest>([](const LeaveGroupRequest &) { return LeaveGroupResponse{}; });
        /// The brokers take every mechanism and every credential.
        always<SASLHandshakeRequest>([](const SASLHandshakeRequest & request)
        {
            SASLHandshakeResponse response;
            response.mechanisms = {request.mechanism};
            return response;
        });
        always<SASLAuthenticateRequest>([this](const SASLAuthenticateRequest &)
        {
            SASLAuthenticateResponse response;
            response.session_lifetime_ms = session_lifetime_ms;
            return response;
        });
    }

    /// The connections are numbered in the order of opening.
    TransportFactory factory()
    {
        return [this]() -> std::unique_ptr<Net::Transport>
        {
            const size_t connection = transports.size();
            transports.push_back(std::make_shared<ScriptedTransport>());
            transports.back()->on_wait = [this]
            {
                if (const auto action = std::exchange(while_a_request_waits, {}))
                    action();
            };
            return std::make_unique<ObservedTransport>(
                transports.back(), [this, connection](std::string_view frame) { onRequest(connection, frame); });
        };
    }

    [[nodiscard]] size_t connectionCount() const { return transports.size(); }

    /// The hosts of the connections, in the order of opening.
    [[nodiscard]] std::vector<String> connectedHosts() const
    {
        std::vector<String> res;
        res.reserve(transports.size());
        for (const auto & transport : transports)
            res.push_back(transport->connected_host);
        return res;
    }

    /// The answer to one request of the API: to the oldest one that still waits, or to the next one.
    template <typename Request>
    void reply(const typename Request::Response & response)
    {
        replyWith<Request>([response](const Request &) { return response; });
    }

    /// The same, computed from the request.
    template <typename Request, typename Make>
    void replyWith(Make make)
    {
        const Int16 api_key = toWire(Request::api_key);
        queues[api_key].push_back(makeHandler<Request>(std::move(make)));
        deliver(api_key);
    }

    /// The answer to every request of the API that has no queued answer.
    template <typename Request, typename Make>
    void always(Make make)
    {
        const Int16 api_key = toWire(Request::api_key);
        defaults[api_key] = makeHandler<Request>(std::move(make));
        deliver(api_key);
    }

    /// From now on the requests of the API are answered only when a test says how.
    template <typename Request>
    void neverByDefault()
    {
        defaults.erase(toWire(Request::api_key));
    }

    /// What happens while a request waits for an answer that the brokers do not give: once, at the first
    /// read that finds none. It runs in the thread that waits: the brokers of the tests are for one thread.
    void whileARequestWaits(std::function<void()> action) { while_a_request_waits = std::move(action); }

    /// The host takes the requests of the API and never answers them. Unlike a host of `silent_hosts`,
    /// it answers the handshake and the requests of the other APIs.
    template <typename Request>
    void neverAnsweredBy(const String & host)
    {
        never_answered.emplace(host, toWire(Request::api_key));
    }

    /// The next response to a request of the API stops after this many bytes: the broker has sent a part
    /// of it, and the rest does not come.
    template <typename Request>
    void cutNextResponse(size_t bytes)
    {
        cut_next_response[toWire(Request::api_key)] = bytes;
    }

    /// The same for every response of the host to the requests of the API.
    template <typename Request>
    void cutResponsesOf(const String & host, size_t bytes)
    {
        cut_responses_of[{host, toWire(Request::api_key)}] = bytes;
    }

    /// How long the reads that found no data would have waited for a broker that does not answer: of all
    /// connections, in the order of their opening. Such a read of the tests fails at once.
    [[nodiscard]] std::vector<std::chrono::milliseconds> waits() const
    {
        std::vector<std::chrono::milliseconds> res;
        for (const auto & transport : transports)
            res.insert(res.end(), transport->waits.begin(), transport->waits.end());
        return res;
    }

    void replyFetch(std::vector<FetchedData> data, Int16 error_code = BrokerError::NONE)
    {
        /// The response refers to the record blobs that the closure owns.
        replyWith<FetchRequest>([items = std::move(data), error_code](const FetchRequest &)
        {
            FetchResponse response;
            response.error_code = error_code;
            std::map<String, FetchTopicResponse> by_topic;
            for (const auto & item : items)
            {
                auto & topic = by_topic[item.partition.topic];
                topic.name = item.partition.topic;
                topic.topic_id = topicID(item.partition.topic);
                FetchPartitionResponse partition;
                partition.partition_index = item.partition.partition;
                partition.error_code = item.error_code;
                partition.high_watermark = item.high_watermark;
                partition.last_stable_offset = item.high_watermark;
                partition.log_start_offset = 0;
                partition.preferred_read_replica = item.preferred_read_replica;
                if (!item.records.empty())
                    partition.records = item.records;
                topic.partitions.push_back(partition);
            }
            for (auto & [name, topic] : by_topic)
                response.responses.push_back(std::move(topic));
            return response;
        });
    }

    /// `OffsetCommit` answered with the error for every partition.
    void replyCommitError(Int16 error_code)
    {
        replyWith<OffsetCommitRequest>([this, error_code](const OffsetCommitRequest & request) { return offsetCommit(request, error_code); });
    }

    /// All requests of the API, in the order of arrival.
    template <typename Request>
    [[nodiscard]] std::vector<Sent<Request>> sent() const
    {
        std::vector<Sent<Request>> res;
        for (const auto & seen : requests)
        {
            if (seen.api_key != toWire(Request::api_key))
                continue;
            Reader r(seen.frame);
            const auto header = RequestHeader::decode(r, Request::flexible(seen.version));
            EXPECT_EQ(header.client_id, std::optional<String>{"ClickHouse"});
            Sent<Request> item;
            item.request = Request::decode(r, seen.version);
            EXPECT_TRUE(r.empty()) << "trailing bytes in a request of the API " << seen.api_key;
            item.version = seen.version;
            item.host = seen.host;
            item.connection = seen.connection;
            res.push_back(std::move(item));
        }
        return res;
    }

    template <typename Request>
    [[nodiscard]] size_t count() const
    {
        size_t res = 0;
        for (const auto & seen : requests)
            res += seen.api_key == toWire(Request::api_key);
        return res;
    }

    /// The number of requests of all APIs, the `APIVersions` requests aside. The requests of SASL count.
    [[nodiscard]] size_t requestCount() const { return requests.size(); }

    /// The numbers of the connections that the requests of all APIs came through, in the order of arrival
    /// and without the first `skip` of them.
    [[nodiscard]] std::vector<size_t> connectionsOfRequests(size_t skip) const
    {
        std::vector<size_t> res;
        for (size_t i = skip; i < requests.size(); ++i)
            res.push_back(requests[i].connection);
        return res;
    }

private:
    struct Seen
    {
        size_t connection = 0;
        String host;
        Int16 api_key = 0;
        Int16 version = 0;
        Int32 correlation_id = 0;
        /// The frame without the size prefix.
        String frame;
        bool answered = false;
    };

    struct API
    {
        bool (*flexible)(Int16) = nullptr;
        bool (*response_header_flexible)(Int16) = nullptr;
    };

    /// Takes the body of a request and its version, returns the body of the response.
    using Handler = std::function<String(std::string_view, Int16)>;

    template <typename Request>
    void registerAPI()
    {
        apis[toWire(Request::api_key)] = {&Request::flexible, &Request::responseHeaderFlexible};
    }

    template <typename Request, typename Make>
    static Handler makeHandler(Make make)
    {
        return [respond = std::move(make)](std::string_view body, Int16 version)
        {
            Reader r(body);
            const Request request = Request::decode(r, version);
            const typename Request::Response response = respond(request);
            Writer w;
            response.encode(w, version);
            return w.take();
        };
    }

    void script(size_t connection, Int32 correlation_id, bool flexible_header, const String & body, size_t cut_after = SIZE_MAX)
    {
        String frame = buildFrame([&](Writer & w)
        {
            ResponseHeader{correlation_id}.encode(w, flexible_header);
            w.writeRaw(body);
        });
        if (frame.size() > cut_after)
            frame.resize(cut_after);
        transports[connection]->script(std::move(frame));
    }

    void onRequest(size_t connection, std::string_view data)
    {
        /// The client writes one whole frame at a time: the size, the header, the body.
        if (data.size() < 12)
        {
            ADD_FAILURE() << "a write of " << data.size() << " bytes is not a request";
            return;
        }
        Seen seen;
        seen.connection = connection;
        seen.host = transports[connection]->connected_host;
        seen.frame = String(data.substr(4));
        Reader r(seen.frame);
        seen.api_key = r.readInt16();
        seen.version = r.readInt16();
        seen.correlation_id = r.readInt32();

        if (silent_hosts.contains(seen.host))
            return;
        if (seen.api_key == toWire(APIKey::APIVersions))
        {
            answerAPIVersions(seen);
            return;
        }
        if (!apis.contains(seen.api_key))
        {
            ADD_FAILURE() << "a request of the unexpected API " << seen.api_key;
            return;
        }
        if (never_answered.contains({seen.host, seen.api_key}))
            return;
        requests.push_back(std::move(seen));
        answer(requests.back());
    }

    void answerAPIVersions(const Seen & seen)
    {
        handshakes.push_back(seen.version);
        APIVersionsResponse response;
        Int16 layout = seen.version;
        if (seen.version > versions.api_versions_max)
        {
            response.error_code = BrokerError::UNSUPPORTED_VERSION;
            layout = 0;
        }
        else
        {
            response.api_keys.push_back({toWire(APIKey::APIVersions), 0, versions.api_versions_max});
            for (const auto & [api_key, max_version] : versions.max_versions)
                response.api_keys.push_back({toWire(api_key), 0, max_version});
        }
        Writer w;
        response.encode(w, layout);
        script(seen.connection, seen.correlation_id, false, w.take());
    }

    /// Returns false when there is nothing to answer with: the request keeps waiting.
    bool answer(Seen & seen)
    {
        Handler handler;
        auto & queue = queues[seen.api_key];
        if (!queue.empty())
        {
            handler = std::move(queue.front());
            queue.pop_front();
        }
        else if (const auto it = defaults.find(seen.api_key); it != defaults.end())
            handler = it->second;
        else
            return false;

        const auto & api = apis.at(seen.api_key);
        Reader r(seen.frame);
        RequestHeader::decode(r, api.flexible(seen.version));
        const String body = handler(std::string_view(seen.frame).substr(r.position()), seen.version);
        size_t cut_after = SIZE_MAX;
        if (const auto cut = cut_next_response.find(seen.api_key); cut != cut_next_response.end())
        {
            cut_after = cut->second;
            cut_next_response.erase(cut);
        }
        if (const auto cut = cut_responses_of.find({seen.host, seen.api_key}); cut != cut_responses_of.end())
            cut_after = cut->second;
        script(seen.connection, seen.correlation_id, api.response_header_flexible(seen.version), body, cut_after);
        if (cut_after != SIZE_MAX && closing_hosts.contains(seen.host))
            transports[seen.connection]->scriptEof();
        seen.answered = true;
        return true;
    }

    void deliver(Int16 api_key)
    {
        for (auto & seen : requests)
        {
            if (seen.api_key != api_key || seen.answered)
                continue;
            /// The client dropped the connection: nobody waits for this answer anymore.
            if (!transports[seen.connection]->isOpen())
            {
                seen.answered = true;
                continue;
            }
            if (!answer(seen))
                break;
        }
    }

    [[nodiscard]] MetadataResponse metadata(const MetadataRequest & request) const
    {
        MetadataResponse response;
        for (const Int32 node_id : broker_ids)
        {
            const auto moved = moved_brokers.find(node_id);
            response.brokers.push_back(
                {node_id, moved == moved_brokers.end() ? fmt::format("broker-{}", node_id) : moved->second, 9092, std::nullopt});
        }
        response.cluster_id = "cluster";
        response.controller_id = 1;
        if (!request.topics)
            return response;
        for (const auto & requested : *request.topics)
        {
            MetadataTopic topic;
            topic.name = requested.name;
            const auto it = topics.find(requested.name.value_or(""));
            if (it == topics.end())
            {
                topic.error_code = BrokerError::UNKNOWN_TOPIC_OR_PARTITION;
            }
            else
            {
                if (versions.topic_ids)
                    topic.topic_id = topicID(it->first);
                for (size_t i = 0; i < it->second.size(); ++i)
                {
                    MetadataPartition partition;
                    partition.partition_index = static_cast<Int32>(i);
                    partition.leader_id = it->second[i];
                    partition.leader_epoch = leader_epoch;
                    partition.replica_nodes = {it->second[i]};
                    partition.isr_nodes = {it->second[i]};
                    topic.partitions.push_back(std::move(partition));
                }
            }
            response.topics.push_back(std::move(topic));
        }
        return response;
    }

    [[nodiscard]] FindCoordinatorResponse findCoordinator(const FindCoordinatorRequest & request) const
    {
        FindCoordinatorResponse response;
        for (const auto & key : request.coordinator_keys)
        {
            Coordinator item;
            item.key = key;
            item.node_id = coordinator;
            item.host = fmt::format("broker-{}", coordinator);
            item.port = 9092;
            response.coordinators.push_back(std::move(item));
        }
        return response;
    }

    [[nodiscard]] OffsetFetchResponse offsetFetch(const OffsetFetchRequest & request) const
    {
        OffsetFetchResponse response;
        for (const auto & group : request.groups)
        {
            OffsetFetchGroupResponse group_response;
            group_response.group_id = group.group_id;
            if (group.topics)
            {
                for (const auto & topic : *group.topics)
                {
                    OffsetFetchTopicResponse topic_response;
                    topic_response.name = topic.name;
                    for (const Int32 index : topic.partition_indexes)
                    {
                        OffsetFetchPartitionResponse partition;
                        partition.partition_index = index;
                        const auto it = committed.find({topic.name, index});
                        partition.committed_offset = it == committed.end() ? -1 : it->second;
                        topic_response.partitions.push_back(std::move(partition));
                    }
                    group_response.topics.push_back(std::move(topic_response));
                }
            }
            response.groups.push_back(std::move(group_response));
        }
        return response;
    }

    OffsetCommitResponse offsetCommit(const OffsetCommitRequest & request, Int16 error_code)
    {
        OffsetCommitResponse response;
        for (const auto & topic : request.topics)
        {
            OffsetCommitTopicResponse topic_response;
            topic_response.name = topic.name;
            for (const auto & partition : topic.partitions)
            {
                topic_response.partitions.push_back({partition.partition_index, error_code});
                if (error_code == BrokerError::NONE)
                    committed[{topic.name, partition.partition_index}] = partition.committed_offset;
            }
            response.topics.push_back(std::move(topic_response));
        }
        return response;
    }

    [[nodiscard]] ListOffsetsResponse listOffsets(const ListOffsetsRequest & request) const
    {
        ListOffsetsResponse response;
        for (const auto & topic : request.topics)
        {
            ListOffsetsTopicResponse topic_response;
            topic_response.name = topic.name;
            for (const auto & partition : topic.partitions)
            {
                const auto & offsets = partition.timestamp == list_offsets_earliest ? log_start_offsets : log_end_offsets;
                const auto it = offsets.find({topic.name, partition.partition_index});
                ListOffsetsPartitionResponse partition_response;
                partition_response.partition_index = partition.partition_index;
                partition_response.offset = it == offsets.end() ? 0 : it->second;
                partition_response.leader_epoch = leader_epoch;
                topic_response.partitions.push_back(std::move(partition_response));
            }
            response.topics.push_back(std::move(topic_response));
        }
        return response;
    }

    const BrokerVersions versions;
    std::map<Int16, API> apis;
    std::vector<std::shared_ptr<ScriptedTransport>> transports;
    /// A deque: the references to the elements stay valid when a request arrives while another one is answered.
    std::deque<Seen> requests;
    std::map<Int16, std::deque<Handler>> queues;
    std::map<Int16, Handler> defaults;
    std::function<void()> while_a_request_waits;
    /// The host and the key of the API.
    std::set<std::pair<String, Int16>> never_answered;
    /// The key of the API -> the bytes of the response that are sent.
    std::map<Int16, size_t> cut_next_response;
    /// The host and the key of the API -> the bytes of every response that are sent.
    std::map<std::pair<String, Int16>, size_t> cut_responses_of;
};

GroupConsumerConfig consumerConfig()
{
    GroupConsumerConfig config;
    config.group_id = "g";
    config.topics = {"t"};
    config.auto_offset_reset = OffsetResetPolicy::Earliest;
    return config;
}

ClientConfig clientConfig()
{
    ClientConfig config;
    config.bootstrap_brokers = {"bootstrap:9092"};
    return config;
}

ClientConfig clientConfigWithSASL()
{
    auto config = clientConfig();
    config.security_protocol = SecurityProtocol::SASLPlaintext;
    config.sasl = SASLPlainConfig{.username = "user", .password = "secret", .authorization_id = ""};
    return config;
}

String formatPartitions(const std::vector<TopicPartition> & list)
{
    String res;
    for (const auto & tp : list)
        res += fmt::format(" {}[{}]", tp.topic, tp.partition);
    return res;
}

std::vector<String> describe(const std::vector<ConsumedRecord> & records)
{
    std::vector<String> res;
    res.reserve(records.size());
    for (const auto & item : records)
        res.push_back(fmt::format("{}[{}]@{}={}", *item.topic, item.partition, item.record.offset, item.record.value.value_or("<null>")));
    return res;
}

TopicPartitionOffset offsetOf(const String & topic, Int32 partition, Int64 offset)
{
    TopicPartitionOffset res;
    res.topic = topic;
    res.partition = partition;
    res.offset = offset;
    return res;
}

/// The positions of `getPositions` as "topic[partition]=offset".
std::vector<String> describePositions(const GroupConsumer & consumer)
{
    std::vector<String> res;
    for (const auto & position : consumer.getPositions())
        res.push_back(fmt::format("{}[{}]={}", position.topic, position.partition, position.offset));
    return res;
}

/// Lets an interval of one millisecond elapse.
void letAMillisecondPass()
{
    std::this_thread::sleep_for(5ms);
}

using Strings = std::vector<String>;
using Errors = std::vector<std::pair<ErrorKind, Int16>>;
/// Topic -> partitions, as in `ConsumerAssignment`.
using AssignedPartitions = MapWithMemoryTracking<String, VectorWithMemoryTracking<Int32>>;

/// The answers that make the consumer a follower in the generation, with this assignment.
void expectJoin(
    FakeBrokers & brokers, Int32 generation, AssignedPartitions assignment, const String & member_id = "member-1")
{
    JoinGroupResponse join;
    join.generation_id = generation;
    join.protocol_type = "consumer";
    join.protocol_name = "range";
    join.leader = "another-member";
    join.member_id = member_id;
    brokers.reply<JoinGroupRequest>(join);

    SyncGroupResponse sync;
    sync.protocol_type = "consumer";
    sync.protocol_name = "range";
    sync.assignment = ConsumerAssignment{std::move(assignment)}.encode();
    brokers.reply<SyncGroupRequest>(sync);
}

struct Rig
{
    FakeBrokers brokers;
    /// The rebalance callbacks in the order of the calls: "assigned t[0] t[1]", "revoked t[0] t[1]".
    Strings events;
    /// What `Callbacks::on_error` got: the kind and the code of the broker (zero for the other kinds).
    Errors errors;
    /// How many times `Callbacks::on_rebalance_failed` was called.
    size_t failed_rebalances = 0;
    /// Called from `Callbacks::on_revoked`.
    std::function<void()> on_revoked;
    GroupConsumer consumer;

    explicit Rig(
        GroupConsumerConfig config = consumerConfig(), BrokerVersions versions = modernBrokers(), ClientConfig client_config = clientConfig())
        : brokers(std::move(versions))
        , consumer(std::move(client_config), std::move(config), makeCallbacks(), brokers.factory())
    {
    }

    GroupConsumer::Callbacks makeCallbacks()
    {
        GroupConsumer::Callbacks callbacks;
        callbacks.on_assigned = [this](const std::vector<TopicPartition> & list) { events.push_back("assigned" + formatPartitions(list)); };
        callbacks.on_revoked = [this](const std::vector<TopicPartition> & list)
        {
            events.push_back("revoked" + formatPartitions(list));
            if (on_revoked)
                on_revoked();
        };
        callbacks.on_error = [this](const Exception & e) { errors.emplace_back(e.getKind(), e.getBrokerCode()); };
        callbacks.on_rebalance_failed = [this] { ++failed_rebalances; };
        return callbacks;
    }

    void expectJoin(Int32 generation, AssignedPartitions assignment, const String & member_id = "member-1")
    {
        ::expectJoin(brokers, generation, std::move(assignment), member_id);
    }

    /// Without a timeout: everything the brokers are going to say is already there.
    Strings poll(std::chrono::milliseconds timeout = 0ms, size_t max_records = 100) { return describe(consumer.poll(timeout, max_records)); }
};

/// Runs `f` and returns the kind and the broker code of the `Exception` it throws.
template <typename F>
std::optional<std::pair<ErrorKind, Int16>> thrownBy(F && f)
{
    try
    {
        f();
    }
    catch (const Exception & e)
    {
        return std::pair{e.getKind(), e.getBrokerCode()};
    }
    return std::nullopt;
}

std::optional<std::pair<ErrorKind, Int16>> brokerError(Int16 code)
{
    return std::pair{ErrorKind::Broker, code};
}

}

TEST(KafkaClientGroupConsumer, RejectsBadConfiguration)
{
    FakeBrokers brokers(modernBrokers());
    auto make = [&](GroupConsumerConfig config) { GroupConsumer consumer(clientConfig(), std::move(config), {}, brokers.factory()); };

    auto config = consumerConfig();
    config.topics.clear();
    EXPECT_EQ(thrownBy([&] { make(config); }), (std::optional{std::pair{ErrorKind::Config, Int16{0}}}));

    config = consumerConfig();
    config.assignment_strategies.clear();
    EXPECT_EQ(thrownBy([&] { make(config); }), (std::optional{std::pair{ErrorKind::Config, Int16{0}}}));

    config = consumerConfig();
    config.assignment_strategies = {"range", "cooperative-sticky"};
    EXPECT_EQ(thrownBy([&] { make(config); }), (std::optional{std::pair{ErrorKind::NotSupported, Int16{0}}}));

    config = consumerConfig();
    config.heartbeat_interval = config.session_timeout;
    EXPECT_EQ(thrownBy([&] { make(config); }), (std::optional{std::pair{ErrorKind::Config, Int16{0}}}));

    /// Nothing was sent anywhere, also not by the destructors.
    EXPECT_EQ(brokers.connectionCount(), 0);
}

TEST(KafkaClientGroupConsumer, JoinsAsTheLeaderAssignsAndFetches)
{
    Rig rig;
    rig.brokers.topics["t"] = {1, 1, 1, 1};
    rig.brokers.log_start_offsets[{"t", 0}] = 5;
    rig.brokers.log_start_offsets[{"t", 1}] = 7;

    /// KIP-394: the coordinator hands out the member id first and wants the request repeated with it.
    JoinGroupResponse member_id_required;
    member_id_required.error_code = BrokerError::MEMBER_ID_REQUIRED;
    member_id_required.member_id = "member-1";
    rig.brokers.reply<JoinGroupRequest>(member_id_required);
    /// Then it makes the consumer the leader of a group with one more member.
    rig.brokers.replyWith<JoinGroupRequest>([](const JoinGroupRequest & request)
    {
        JoinGroupResponse response;
        response.generation_id = 1;
        response.protocol_type = "consumer";
        response.protocol_name = request.protocols.at(0).name;
        response.leader = "member-1";
        response.member_id = "member-1";
        JoinGroupMember self;
        self.member_id = "member-1";
        self.metadata = request.protocols.at(0).metadata;
        JoinGroupMember other;
        other.member_id = "member-2";
        other.metadata = ConsumerSubscription{{"t"}}.encode();
        response.members = {other, self};
        return response;
    });
    /// It hands every member the assignment that the leader made for it.
    rig.brokers.replyWith<SyncGroupRequest>([](const SyncGroupRequest & request)
    {
        SyncGroupResponse response;
        response.protocol_type = "consumer";
        response.protocol_name = "range";
        for (const auto & assignment : request.assignments)
            if (assignment.member_id == request.member_id)
                response.assignment = assignment.assignment;
        return response;
    });
    rig.brokers.replyFetch({fetched("t", 0, 5, {"a", "b"}), fetched("t", 1, 7, {"c"})});

    EXPECT_EQ(rig.poll(), (Strings{"t[0]@5=a", "t[0]@6=b", "t[1]@7=c"}));
    EXPECT_EQ(rig.events, (Strings{"assigned t[0] t[1]"}));
    EXPECT_TRUE(rig.errors.empty());

    /// The bootstrap address for the lookups, the coordinator (which leads the partitions too) for the rest.
    EXPECT_EQ(rig.brokers.connectionCount(), 2);
    EXPECT_EQ(rig.brokers.handshakes, (std::vector<Int16>{3, 3}));

    const auto coordinator_lookups = rig.brokers.sent<FindCoordinatorRequest>();
    ASSERT_EQ(coordinator_lookups.size(), 1);
    EXPECT_EQ(coordinator_lookups[0].host, "bootstrap");
    EXPECT_EQ(coordinator_lookups[0].version, 4);
    EXPECT_EQ(coordinator_lookups[0].request.coordinator_keys, (VectorWithMemoryTracking<String>{"g"}));

    const auto joins = rig.brokers.sent<JoinGroupRequest>();
    ASSERT_EQ(joins.size(), 2);
    EXPECT_EQ(joins[0].host, "broker-1");
    EXPECT_EQ(joins[0].version, 9);
    EXPECT_EQ(joins[0].request.group_id, "g");
    EXPECT_EQ(joins[0].request.session_timeout_ms, 45'000);
    EXPECT_EQ(joins[0].request.rebalance_timeout_ms, 300'000);
    EXPECT_EQ(joins[0].request.member_id, "");
    EXPECT_EQ(joins[0].request.group_instance_id, std::nullopt);
    EXPECT_EQ(joins[0].request.protocol_type, "consumer");
    ASSERT_EQ(joins[0].request.protocols.size(), 2);
    EXPECT_EQ(joins[0].request.protocols[0].name, "range");
    EXPECT_EQ(joins[0].request.protocols[1].name, "roundrobin");
    EXPECT_EQ(ConsumerSubscription::decode(joins[0].request.protocols[0].metadata).topics, (VectorWithMemoryTracking<String>{"t"}));
    EXPECT_EQ(joins[0].request.protocols[1].metadata, joins[0].request.protocols[0].metadata);
    /// The same request again, with the member id.
    JoinGroupRequest expected_second = joins[0].request;
    expected_second.member_id = "member-1";
    EXPECT_EQ(joins[1].request, expected_second);
    EXPECT_EQ(joins[1].host, "broker-1");

    /// The leader looked up the partitions of the topics of all members...
    const auto metadata_requests = rig.brokers.sent<MetadataRequest>();
    ASSERT_EQ(metadata_requests.size(), 1);
    EXPECT_EQ(metadata_requests[0].version, 12);
    ASSERT_TRUE(metadata_requests[0].request.topics.has_value());
    ASSERT_EQ(metadata_requests[0].request.topics->size(), 1);
    EXPECT_EQ((*metadata_requests[0].request.topics)[0].name, std::optional<String>{"t"});
    EXPECT_FALSE(metadata_requests[0].request.allow_auto_topic_creation);

    /// ... and divided them by ranges between both members.
    const auto syncs = rig.brokers.sent<SyncGroupRequest>();
    ASSERT_EQ(syncs.size(), 1);
    EXPECT_EQ(syncs[0].version, 5);
    EXPECT_EQ(syncs[0].request.group_id, "g");
    EXPECT_EQ(syncs[0].request.generation_id, 1);
    EXPECT_EQ(syncs[0].request.member_id, "member-1");
    EXPECT_EQ(syncs[0].request.protocol_type, std::optional<String>{"consumer"});
    EXPECT_EQ(syncs[0].request.protocol_name, std::optional<String>{"range"});
    ASSERT_EQ(syncs[0].request.assignments.size(), 2);
    EXPECT_EQ(syncs[0].request.assignments[0].member_id, "member-1");
    EXPECT_EQ(
        ConsumerAssignment::decode(syncs[0].request.assignments[0].assignment).partitions,
        (AssignedPartitions{{"t", {0, 1}}}));
    EXPECT_EQ(syncs[0].request.assignments[1].member_id, "member-2");
    EXPECT_EQ(
        ConsumerAssignment::decode(syncs[0].request.assignments[1].assignment).partitions,
        (AssignedPartitions{{"t", {2, 3}}}));

    /// No committed offsets: the positions come from the start of the log, as configured.
    const auto offset_fetches = rig.brokers.sent<OffsetFetchRequest>();
    ASSERT_EQ(offset_fetches.size(), 1);
    EXPECT_EQ(offset_fetches[0].version, 8);
    ASSERT_EQ(offset_fetches[0].request.groups.size(), 1);
    EXPECT_EQ(offset_fetches[0].request.groups[0].group_id, "g");
    ASSERT_TRUE(offset_fetches[0].request.groups[0].topics.has_value());
    ASSERT_EQ(offset_fetches[0].request.groups[0].topics->size(), 1);
    EXPECT_EQ((*offset_fetches[0].request.groups[0].topics)[0].name, "t");
    EXPECT_EQ((*offset_fetches[0].request.groups[0].topics)[0].partition_indexes, (VectorWithMemoryTracking<Int32>{0, 1}));

    const auto list_offsets = rig.brokers.sent<ListOffsetsRequest>();
    ASSERT_EQ(list_offsets.size(), 2);
    for (size_t i = 0; i < 2; ++i)
    {
        EXPECT_EQ(list_offsets[i].version, 7);
        ASSERT_EQ(list_offsets[i].request.topics.size(), 1);
        ASSERT_EQ(list_offsets[i].request.topics[0].partitions.size(), 1);
        EXPECT_EQ(list_offsets[i].request.topics[0].partitions[0].partition_index, static_cast<Int32>(i));
        EXPECT_EQ(list_offsets[i].request.topics[0].partitions[0].timestamp, list_offsets_earliest);
    }

    /// One request to the broker for both partitions it leads.
    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 1);
    EXPECT_EQ(fetches[0].host, "broker-1");
    EXPECT_EQ(fetches[0].version, 13);
    EXPECT_EQ(fetches[0].request.replica_id, -1);
    EXPECT_EQ(fetches[0].request.max_wait_ms, 500);
    EXPECT_EQ(fetches[0].request.min_bytes, 1);
    EXPECT_EQ(fetches[0].request.max_bytes, 52'428'800);
    EXPECT_EQ(fetches[0].request.isolation_level, 1);
    EXPECT_EQ(fetches[0].request.rack_id, "");
    ASSERT_EQ(fetches[0].request.topics.size(), 1);
    EXPECT_EQ(fetches[0].request.topics[0].topic_id, topicID("t"));
    ASSERT_EQ(fetches[0].request.topics[0].partitions.size(), 2);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].partition, 0);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].fetch_offset, 5);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].current_leader_epoch, 3);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].partition_max_bytes, 1'048'576);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[1].partition, 1);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[1].fetch_offset, 7);

    EXPECT_EQ(rig.consumer.getMemberID(), "member-1");
    EXPECT_EQ(rig.consumer.getAssignment(), (std::vector<TopicPartition>{{"t", 0}, {"t", 1}}));
    EXPECT_EQ(describePositions(rig.consumer), (Strings{"t[0]=7", "t[1]=8"}));

    const auto statistics = rig.consumer.getStatistics();
    EXPECT_EQ(statistics.state, "stable");
    EXPECT_EQ(statistics.member_id, "member-1");
    EXPECT_EQ(statistics.generation_id, 1);
    EXPECT_EQ(statistics.assignment_strategy, "range");
    EXPECT_EQ(statistics.rebalances, 1);
    EXPECT_GE(statistics.rebalance_age_ms, 0);
    EXPECT_EQ(statistics.fetch_requests, 1);
    EXPECT_EQ(statistics.fetch_errors, 0);
    EXPECT_EQ(statistics.records_consumed, 3);
    EXPECT_EQ(statistics.bytes_consumed, 3);
    EXPECT_EQ(statistics.commits, 0);
    ASSERT_EQ(statistics.partitions.size(), 2);
    EXPECT_EQ(statistics.partitions[0].partition, (TopicPartition{"t", 0}));
    EXPECT_EQ(statistics.partitions[0].position, 7);
    EXPECT_EQ(statistics.partitions[0].fetch_offset, 7);
    EXPECT_EQ(statistics.partitions[0].committed_offset, -1);
    EXPECT_EQ(statistics.partitions[0].high_watermark, 7);
    EXPECT_EQ(statistics.partitions[0].leader, 1);
    EXPECT_EQ(statistics.partitions[0].records_consumed, 2);
    EXPECT_EQ(statistics.partitions[0].bytes_consumed, 2);
    EXPECT_EQ(statistics.partitions[0].records_buffered, 0);
    EXPECT_EQ(statistics.partitions[1].partition, (TopicPartition{"t", 1}));
    EXPECT_EQ(statistics.partitions[1].position, 8);
    EXPECT_EQ(statistics.partitions[1].high_watermark, 8);
    EXPECT_EQ(statistics.partitions[1].records_consumed, 1);
}

TEST(KafkaClientGroupConsumer, JoinsAsAFollowerAndContinuesFromTheCommittedOffset)
{
    Rig rig;
    rig.brokers.topics["t"] = {1, 1};
    rig.brokers.committed[{"t", 1}] = 42;
    rig.expectJoin(7, {{"t", {1}}});
    rig.brokers.replyFetch({fetched("t", 1, 42, {"x", "y"})});

    EXPECT_EQ(rig.poll(), (Strings{"t[1]@42=x", "t[1]@43=y"}));
    EXPECT_EQ(rig.events, (Strings{"assigned t[1]"}));
    EXPECT_TRUE(rig.errors.empty());

    /// A coordinator that does not ask for the member id first: one request is enough.
    const auto joins = rig.brokers.sent<JoinGroupRequest>();
    ASSERT_EQ(joins.size(), 1);
    EXPECT_EQ(joins[0].request.member_id, "");

    /// A follower does not assign anything and does not need the metadata for the join.
    const auto syncs = rig.brokers.sent<SyncGroupRequest>();
    ASSERT_EQ(syncs.size(), 1);
    EXPECT_EQ(syncs[0].request.generation_id, 7);
    EXPECT_EQ(syncs[0].request.member_id, "member-1");
    EXPECT_EQ(syncs[0].request.protocol_name, std::optional<String>{"range"});
    EXPECT_TRUE(syncs[0].request.assignments.empty());

    /// The committed offset is the position: nobody asks where the log starts or ends.
    EXPECT_EQ(rig.brokers.count<OffsetFetchRequest>(), 1);
    EXPECT_EQ(rig.brokers.count<ListOffsetsRequest>(), 0);
    /// The metadata was needed only to find the leader of the partition.
    EXPECT_EQ(rig.brokers.count<MetadataRequest>(), 1);

    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 1);
    ASSERT_EQ(fetches[0].request.topics.size(), 1);
    ASSERT_EQ(fetches[0].request.topics[0].partitions.size(), 1);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].partition, 1);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].fetch_offset, 42);

    const auto statistics = rig.consumer.getStatistics();
    EXPECT_EQ(statistics.generation_id, 7);
    ASSERT_EQ(statistics.partitions.size(), 1);
    EXPECT_EQ(statistics.partitions[0].committed_offset, 42);
    EXPECT_EQ(statistics.partitions[0].position, 44);
    EXPECT_EQ(describePositions(rig.consumer), (Strings{"t[1]=44"}));
}

TEST(KafkaClientGroupConsumer, StartsFromTheEndOfTheLogByDefault)
{
    auto config = consumerConfig();
    config.auto_offset_reset = GroupConsumerConfig{}.auto_offset_reset;
    ASSERT_EQ(config.auto_offset_reset, OffsetResetPolicy::Latest);

    Rig rig(config);
    rig.brokers.log_end_offsets[{"t", 0}] = 30;
    rig.expectJoin(1, {{"t", {0}}});

    /// The fetch stays unanswered: there is nothing after the end of the log yet.
    EXPECT_TRUE(rig.poll().empty());

    const auto list_offsets = rig.brokers.sent<ListOffsetsRequest>();
    ASSERT_EQ(list_offsets.size(), 1);
    EXPECT_EQ(list_offsets[0].request.topics[0].partitions[0].timestamp, list_offsets_latest);
    /// Under `read_committed` the end of the log is the last stable offset.
    EXPECT_EQ(list_offsets[0].request.isolation_level, 1);

    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 1);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].fetch_offset, 30);
    /// Nothing was returned yet, so there is no position.
    EXPECT_EQ(describePositions(rig.consumer), (Strings{"t[0]=-1"}));

    /// The data arrives later, as the answer to the same request.
    rig.brokers.replyFetch({fetched("t", 0, 30, {"late"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[0]@30=late"}));
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 1);
}

TEST(KafkaClientGroupConsumer, WithoutAValidOffsetAndWithThePolicyToFailThePartitionIsNotConsumed)
{
    auto config = consumerConfig();
    config.auto_offset_reset = OffsetResetPolicy::Error;
    Rig rig(config);
    rig.expectJoin(1, {{"t", {0}}});

    EXPECT_TRUE(rig.poll(10ms).empty());
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Broker, BrokerError::OFFSET_OUT_OF_RANGE}}));
    EXPECT_EQ(rig.brokers.count<ListOffsetsRequest>(), 0);
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 0);

    /// Reported once, not on every call.
    EXPECT_TRUE(rig.poll(10ms).empty());
    EXPECT_EQ(rig.errors.size(), 1);
    EXPECT_EQ(rig.brokers.count<OffsetFetchRequest>(), 1);

    /// Until somebody says where to read from.
    rig.consumer.seek(offsetOf("t", 0, 3));
    rig.brokers.replyFetch({fetched("t", 0, 3, {"a"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[0]@3=a"}));
    EXPECT_EQ(rig.errors.size(), 1);
}

TEST(KafkaClientGroupConsumer, AnEmptyAssignmentIsAnAssignment)
{
    Rig rig;
    rig.expectJoin(1, {});

    EXPECT_TRUE(rig.poll(10ms).empty());
    EXPECT_EQ(rig.events, (Strings{"assigned"}));
    EXPECT_TRUE(rig.consumer.getAssignment().empty());
    EXPECT_EQ(rig.consumer.getStatistics().state, "stable");
    EXPECT_EQ(rig.brokers.count<OffsetFetchRequest>(), 0);
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 0);

    rig.consumer.close(1s);
    EXPECT_EQ(rig.events, (Strings{"assigned", "revoked"}));
}

TEST(KafkaClientGroupConsumer, ReturnsBufferedRecordsInTurnsBetweenThePartitions)
{
    Rig rig;
    rig.brokers.topics["t"] = {1, 1};
    rig.expectJoin(1, {{"t", {0, 1}}});
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a", "b", "c"}), fetched("t", 1, 0, {"x", "y", "z"})});

    /// No more than asked for, and the next call goes on with the next partition.
    EXPECT_EQ(rig.poll(0ms, 2), (Strings{"t[0]@0=a", "t[0]@1=b"}));
    EXPECT_EQ(rig.poll(0ms, 2), (Strings{"t[1]@0=x", "t[1]@1=y"}));
    EXPECT_EQ(rig.consumer.getStatistics().partitions[0].records_buffered, 1);
    EXPECT_EQ(rig.poll(0ms, 2), (Strings{"t[0]@2=c", "t[1]@2=z"}));
    EXPECT_EQ(describePositions(rig.consumer), (Strings{"t[0]=3", "t[1]=3"}));
    /// All of that came from one response; the next request goes out when the buffers are empty.
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 1);

    EXPECT_TRUE(rig.consumer.poll(0ms, 0).empty());
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 1);

    EXPECT_TRUE(rig.poll().empty());
    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 2);
    ASSERT_EQ(fetches[1].request.topics[0].partitions.size(), 2);
    EXPECT_EQ(fetches[1].request.topics[0].partitions[0].fetch_offset, 3);
    EXPECT_EQ(fetches[1].request.topics[0].partitions[1].fetch_offset, 3);
}

TEST(KafkaClientGroupConsumer, AFetchStartsWithThePartitionAfterTheStartOfThePreviousOne)
{
    /// A broker fills the partitions in the order of the request until the size of the fetch is used up, and
    /// only the first partition with data gets a batch that is larger than the size for a partition.
    Rig rig;
    rig.brokers.topics["t"] = {1, 1, 1};
    rig.brokers.topics["u"] = {1, 1};
    rig.expectJoin(1, {{"t", {0, 1, 2}}, {"u", {0, 1}}});

    /// Five answers without data, and the sixth request stays without an answer.
    const std::vector<FetchedData> nothing{
        fetchError("t", 0, BrokerError::NONE),
        fetchError("t", 1, BrokerError::NONE),
        fetchError("t", 2, BrokerError::NONE),
        fetchError("u", 0, BrokerError::NONE),
        fetchError("u", 1, BrokerError::NONE)};
    for (size_t i = 0; i < 5; ++i)
        rig.brokers.replyFetch(nothing);
    for (size_t i = 0; i < 20; ++i)
        EXPECT_TRUE(rig.poll().empty());

    /// The entries of a request: a topic with its partitions.
    auto order = [](const FetchRequest & request)
    {
        String res;
        for (const auto & topic : request.topics)
        {
            const String name = !topic.name.empty() ? topic.name : (topic.topic_id == topicID("t") ? "t" : "u");
            String numbers;
            for (const auto & partition : topic.partitions)
                numbers += fmt::format("{}{}", numbers.empty() ? "" : ",", partition.partition);
            res += fmt::format("{}{}[{}]", res.empty() ? "" : " ", name, numbers);
        }
        return res;
    };
    /// Every partition is the first one in its turn. The partitions of a topic that the start divides are two
    /// entries of the request, as in librdkafka.
    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 6);
    EXPECT_EQ(order(fetches[0].request), "t[0,1,2] u[0,1]");
    EXPECT_EQ(order(fetches[1].request), "t[1,2] u[0,1] t[0]");
    EXPECT_EQ(order(fetches[2].request), "t[2] u[0,1] t[0,1]");
    EXPECT_EQ(order(fetches[3].request), "u[0,1] t[0,1,2]");
    EXPECT_EQ(order(fetches[4].request), "u[1] t[0,1,2] u[0]");
    EXPECT_EQ(order(fetches[5].request), "t[0,1,2] u[0,1]");
    EXPECT_TRUE(rig.errors.empty());
}

TEST(KafkaClientGroupConsumer, EveryPartitionIsReadWhenAResponseHasRoomForOnePartition)
{
    /// Two topics of two partitions on one broker, all of them with more data than a fetch takes: the broker
    /// returns a record of the first partition of a request, and nothing of the other ones.
    Rig rig;
    rig.brokers.topics["t"] = {1, 1};
    rig.brokers.topics["u"] = {1, 1};
    rig.expectJoin(1, {{"t", {0, 1}}, {"u", {0, 1}}});

    /// The response refers to the records that the closure owns.
    rig.brokers.always<FetchRequest>([records = std::make_shared<String>()](const FetchRequest & request)
    {
        FetchResponse response;
        bool has_room = true;
        for (const auto & asked_topic : request.topics)
        {
            auto & topic = response.responses.emplace_back();
            topic.name = asked_topic.name;
            topic.topic_id = asked_topic.topic_id;
            for (const auto & asked : asked_topic.partitions)
            {
                FetchPartitionResponse partition;
                partition.partition_index = asked.partition;
                partition.high_watermark = asked.fetch_offset + 100;
                partition.last_stable_offset = partition.high_watermark;
                partition.log_start_offset = 0;
                if (std::exchange(has_room, false))
                {
                    *records = recordsBlob(asked.fetch_offset, {"x"});
                    partition.records = *records;
                }
                topic.partitions.push_back(partition);
            }
        }
        return response;
    });

    Strings read;
    for (size_t i = 0; i < 100 && read.size() < 8; ++i)
    {
        const auto polled = rig.poll();
        read.insert(read.end(), polled.begin(), polled.end());
    }
    EXPECT_EQ(read, (Strings{
        "t[0]@0=x", "t[1]@0=x", "u[0]@0=x", "u[1]@0=x",
        "t[0]@1=x", "t[1]@1=x", "u[0]@1=x", "u[1]@1=x"}));
    EXPECT_TRUE(rig.errors.empty());
}

TEST(KafkaClientGroupConsumer, CommitIsSentAsAMemberOfTheGeneration)
{
    Rig rig;

    /// Not a member yet: nothing to commit as.
    EXPECT_EQ(thrownBy([&] { rig.consumer.commit({offsetOf("t", 0, 1)}, 1s); }), brokerError(BrokerError::REBALANCE_IN_PROGRESS));
    EXPECT_EQ(rig.brokers.requestCount(), 0);

    rig.brokers.committed[{"t", 0}] = 5;
    rig.expectJoin(3, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());

    auto offset = offsetOf("t", 0, 10);
    offset.leader_epoch = 3;
    offset.metadata = "meta";
    rig.consumer.commit({offset}, 1s);
    /// Nothing to do, nothing sent.
    rig.consumer.commit({}, 1s);

    const auto commits = rig.brokers.sent<OffsetCommitRequest>();
    ASSERT_EQ(commits.size(), 1);
    EXPECT_EQ(commits[0].host, "broker-1");
    EXPECT_EQ(commits[0].version, 9);
    EXPECT_EQ(commits[0].request.group_id, "g");
    EXPECT_EQ(commits[0].request.generation_id_or_member_epoch, 3);
    EXPECT_EQ(commits[0].request.member_id, "member-1");
    EXPECT_EQ(commits[0].request.group_instance_id, std::nullopt);
    ASSERT_EQ(commits[0].request.topics.size(), 1);
    EXPECT_EQ(commits[0].request.topics[0].name, "t");
    ASSERT_EQ(commits[0].request.topics[0].partitions.size(), 1);
    EXPECT_EQ(commits[0].request.topics[0].partitions[0].partition_index, 0);
    EXPECT_EQ(commits[0].request.topics[0].partitions[0].committed_offset, 10);
    EXPECT_EQ(commits[0].request.topics[0].partitions[0].committed_leader_epoch, 3);
    EXPECT_EQ(commits[0].request.topics[0].partitions[0].committed_metadata, std::optional<String>{"meta"});

    EXPECT_EQ(rig.brokers.committed.at({"t", 0}), 10);
    const auto statistics = rig.consumer.getStatistics();
    EXPECT_EQ(statistics.commits, 1);
    EXPECT_EQ(statistics.partitions[0].committed_offset, 10);

    const auto committed = rig.consumer.committed({{"t", 0}}, 1s);
    ASSERT_EQ(committed.size(), 1);
    EXPECT_EQ(committed[0].offset, 10);
    EXPECT_TRUE(rig.consumer.committed({}, 1s).empty());
}

TEST(KafkaClientGroupConsumer, CommitAnsweredWithALostMembershipThrowsAndTheNextPollRejoins)
{
    struct Case
    {
        Int16 code;
        /// What the next `JoinGroup` says about who the consumer is.
        String rejoins_as;
    };
    for (const auto & [code, rejoins_as] : {
             Case{BrokerError::REBALANCE_IN_PROGRESS, "member-1"},
             Case{BrokerError::ILLEGAL_GENERATION, "member-1"},
             Case{BrokerError::UNKNOWN_MEMBER_ID, ""},
         })
    {
        SCOPED_TRACE(code);
        Rig rig;
        rig.expectJoin(1, {{"t", {0}}});
        EXPECT_TRUE(rig.poll().empty());

        rig.brokers.replyCommitError(code);
        EXPECT_EQ(thrownBy([&] { rig.consumer.commit({offsetOf("t", 0, 10)}, 1s); }), brokerError(code));
        /// Not retried: another attempt cannot succeed.
        EXPECT_EQ(rig.brokers.count<OffsetCommitRequest>(), 1);
        EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));

        rig.expectJoin(2, {{"t", {0}}}, "member-2");
        EXPECT_TRUE(rig.poll().empty());
        EXPECT_EQ(rig.events, (Strings{"assigned t[0]", "revoked t[0]", "assigned t[0]"}));

        const auto joins = rig.brokers.sent<JoinGroupRequest>();
        ASSERT_EQ(joins.size(), 2);
        EXPECT_EQ(joins[1].request.member_id, rejoins_as);
        EXPECT_EQ(rig.consumer.getMemberID(), "member-2");
        EXPECT_EQ(rig.consumer.getStatistics().generation_id, 2);
        EXPECT_EQ(rig.consumer.getStatistics().rebalances, 2);
        /// The new generation starts over: the committed offset, a new fetch.
        EXPECT_EQ(rig.brokers.count<OffsetFetchRequest>(), 2);
        EXPECT_EQ(rig.brokers.count<FetchRequest>(), 2);
        EXPECT_TRUE(rig.errors.empty());
    }
}

TEST(KafkaClientGroupConsumer, CommitIsRetriedWhenTheCoordinatorMoved)
{
    Rig rig;
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 1);

    rig.brokers.replyCommitError(BrokerError::NOT_COORDINATOR);
    rig.consumer.commit({offsetOf("t", 0, 10)}, 10s);

    /// The second attempt asked again who the coordinator is.
    EXPECT_EQ(rig.brokers.count<OffsetCommitRequest>(), 2);
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 2);
    EXPECT_EQ(rig.brokers.committed.at({"t", 0}), 10);
    /// The membership is not affected.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));

    /// An error of another kind is not retried.
    rig.brokers.replyCommitError(BrokerError::GROUP_AUTHORIZATION_FAILED);
    EXPECT_EQ(
        thrownBy([&] { rig.consumer.commit({offsetOf("t", 0, 11)}, 10s); }), brokerError(BrokerError::GROUP_AUTHORIZATION_FAILED));
    EXPECT_EQ(rig.brokers.count<OffsetCommitRequest>(), 3);
    EXPECT_EQ(rig.consumer.getStatistics().commits, 1);
}

/// The coordinator takes the commit and says nothing. The commit fails when its time is over, and whoever
/// asks for the coordinator next looks it up again: its broker can be gone, with another one as the coordinator.
TEST(KafkaClientGroupConsumer, CommitThatTheCoordinatorDoesNotAnswerLooksTheCoordinatorUpAgain)
{
    Rig rig;
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 1);

    rig.brokers.neverByDefault<OffsetCommitRequest>();
    const std::optional timeout{std::pair{ErrorKind::Timeout, Int16{0}}};
    EXPECT_EQ(thrownBy([&] { rig.consumer.commit({offsetOf("t", 0, 10)}, 10s); }), timeout);
    EXPECT_EQ(rig.brokers.count<OffsetCommitRequest>(), 1);
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 1);

    EXPECT_EQ(thrownBy([&] { rig.consumer.commit({offsetOf("t", 0, 10)}, 10s); }), timeout);
    EXPECT_EQ(rig.brokers.count<OffsetCommitRequest>(), 2);
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 2);
}

/// Nobody gives the commit a connection in time, and the commit has time left: it goes on looking for
/// the coordinator. Whoever commits tries a few times in a row with no pause, and an attempt that ends
/// before its time makes them give up before theirs.
TEST(KafkaClientGroupConsumer, CommitGoesOnLookingForTheCoordinatorWhileItHasTime)
{
    /// No connection is kept: the commit needs a new one.
    auto client_config = clientConfig();
    client_config.max_connections_per_broker = 0;
    Rig rig(consumerConfig(), modernBrokers(), client_config);
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 1);

    /// The brokers do not answer until the commit has waited for one of them.
    rig.brokers.silent_hosts = {"bootstrap", "broker-1", "broker-2"};
    rig.brokers.whileARequestWaits([&] { rig.brokers.silent_hosts.clear(); });
    rig.consumer.commit({offsetOf("t", 0, 10)}, 10s);
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 2);
    EXPECT_EQ(rig.brokers.count<OffsetCommitRequest>(), 1);
}

/// The coordinator of the group is found with a request (`FindCoordinator`). A join waits for the answer
/// as long as for a request, and not as long as for the setup of a connection: with the shorter time,
/// a broker that answers the lookup later than that failed every join, and the next one asked it again
/// with the same time.
TEST(KafkaClientGroupConsumer, TheLookupOfTheCoordinatorForAJoinHasTheTimeOfARequest)
{
    auto client_config = clientConfig();
    client_config.request_timeout = 1h;
    ASSERT_LT(client_config.connect_timeout, 30min);
    Rig rig(consumerConfig(), modernBrokers(), client_config);

    /// The broker takes the lookup and has not answered it yet. The read of the test fails at once and
    /// tells how long it would have waited.
    rig.brokers.neverByDefault<FindCoordinatorRequest>();
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 1);
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, BrokerError::NONE}}));
    const auto waits = rig.brokers.waits();
    ASSERT_EQ(waits.size(), 1);
    EXPECT_GT(waits[0], 30min);
}

/// The setup of a connection that a join needs has the time of a setup, from the moment when it starts.
/// It is not the time of a request: a coordinator that drops the packets is not waited for as long as
/// an answer is. And it is not what the lookup has left of the time of a request: a lookup that was
/// answered late would leave the connection to the coordinator too little, and a request time that is set
/// below the time of a setup would fail every setup.
TEST(KafkaClientGroupConsumer, TheConnectionsOfAJoinHaveTheTimeOfASetup)
{
    for (const std::chrono::milliseconds request_timeout : {std::chrono::milliseconds{1h}, std::chrono::milliseconds{short_request_timeout}})
    {
        SCOPED_TRACE(fmt::format("the time of a request is {} ms", request_timeout.count()));
        auto client_config = clientConfig();
        client_config.request_timeout = request_timeout;
        Rig rig(consumerConfig(), modernBrokers(), client_config);

        /// The lookup is answered: the coordinator is the broker 2, which takes a connection and says
        /// nothing. The read of the test fails at once and tells how long it would have waited.
        rig.brokers.coordinator = 2;
        rig.brokers.silent_hosts = {"broker-2"};
        EXPECT_TRUE(rig.poll().empty());
        EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 1);
        EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, BrokerError::NONE}}));
        EXPECT_EQ(rig.brokers.connectedHosts().back(), "broker-2");
        const auto waits = rig.brokers.waits();
        ASSERT_FALSE(waits.empty());
        for (const auto wait : waits)
        {
            EXPECT_LE(wait, client_config.connect_timeout);
            EXPECT_GT(wait, client_config.connect_timeout / 2);
        }
    }
}

/// The coordinator does not answer the consumer that leaves the group. Whoever joins next looks
/// the coordinator up: its broker can be gone, and a connection to its address would be waited for first.
TEST(KafkaClientGroupConsumer, LeavingThatTheCoordinatorDoesNotAnswerLooksTheCoordinatorUpAgain)
{
    Rig rig;
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 1);

    rig.brokers.neverByDefault<LeaveGroupRequest>();
    rig.consumer.close(1s);
    EXPECT_EQ(rig.brokers.count<LeaveGroupRequest>(), 1);
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 1);

    rig.expectJoin(2, {{"t", {0}}}, "member-2");
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 2);
}

/// The broker answers the consumer that leaves that it is not the coordinator of the group anymore.
TEST(KafkaClientGroupConsumer, LeavingThatIsRefusedByABrokerThatIsNotTheCoordinatorLooksTheCoordinatorUpAgain)
{
    Rig rig;
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 1);

    LeaveGroupResponse not_the_coordinator;
    not_the_coordinator.error_code = BrokerError::NOT_COORDINATOR;
    rig.brokers.reply<LeaveGroupRequest>(not_the_coordinator);
    rig.consumer.close(1s);
    EXPECT_EQ(rig.brokers.count<LeaveGroupRequest>(), 1);
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 1);

    rig.expectJoin(2, {{"t", {0}}}, "member-2");
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 2);
}

TEST(KafkaClientGroupConsumer, HeartbeatIsNotSentBeforeItIsDue)
{
    /// Long enough for the slowest machine to get from the join to the check below.
    auto config = consumerConfig();
    config.session_timeout = 2h;
    config.heartbeat_interval = 1h;
    Rig rig(config);

    /// Not a member: nothing to keep alive.
    EXPECT_EQ(rig.consumer.heartbeat(), 1h);
    EXPECT_EQ(rig.brokers.connectionCount(), 0);

    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.sent<JoinGroupRequest>().at(0).request.session_timeout_ms, 7'200'000);

    /// The join counts as a heartbeat; the next one is due after the interval.
    const auto next = rig.consumer.heartbeat();
    EXPECT_GT(next, 0ms);
    EXPECT_LE(next, 1h + 1ms);
    EXPECT_EQ(rig.brokers.count<HeartbeatRequest>(), 0);
}

TEST(KafkaClientGroupConsumer, HeartbeatIsSentWhenItIsDue)
{
    auto config = consumerConfig();
    config.heartbeat_interval = 1ms;
    Rig rig(config);
    rig.expectJoin(4, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());

    letAMillisecondPass();
    EXPECT_EQ(rig.consumer.heartbeat(), 1ms);

    const auto heartbeats = rig.brokers.sent<HeartbeatRequest>();
    ASSERT_EQ(heartbeats.size(), 1);
    EXPECT_EQ(heartbeats[0].host, "broker-1");
    EXPECT_EQ(heartbeats[0].version, 4);
    EXPECT_EQ(heartbeats[0].request.group_id, "g");
    EXPECT_EQ(heartbeats[0].request.generation_id, 4);
    EXPECT_EQ(heartbeats[0].request.member_id, "member-1");
    EXPECT_EQ(heartbeats[0].request.group_instance_id, std::nullopt);

    /// The statistics are refreshed by the consuming thread.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.consumer.getStatistics().heartbeats, 1);
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
    EXPECT_TRUE(rig.errors.empty());
}

TEST(KafkaClientGroupConsumer, HeartbeatAnsweredWithARebalanceMakesTheNextPollRejoinAsTheSameMember)
{
    auto config = consumerConfig();
    config.heartbeat_interval = 1ms;
    Rig rig(config);
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());

    HeartbeatResponse rebalance;
    rebalance.error_code = BrokerError::REBALANCE_IN_PROGRESS;
    rig.brokers.reply<HeartbeatRequest>(rebalance);
    letAMillisecondPass();
    EXPECT_EQ(rig.consumer.heartbeat(), 1ms);
    /// Nothing happens on the thread of the heartbeat.
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
    EXPECT_EQ(rig.brokers.count<JoinGroupRequest>(), 1);

    /// The consumer is still a member of the old generation while the partitions are revoked,
    /// so the callback can commit what was processed.
    rig.on_revoked = [&] { rig.consumer.commit({offsetOf("t", 0, 17)}, 1s); };
    rig.expectJoin(2, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]", "revoked t[0]", "assigned t[0]"}));

    const auto commits = rig.brokers.sent<OffsetCommitRequest>();
    ASSERT_EQ(commits.size(), 1);
    EXPECT_EQ(commits[0].request.generation_id_or_member_epoch, 1);
    EXPECT_EQ(commits[0].request.member_id, "member-1");

    const auto joins = rig.brokers.sent<JoinGroupRequest>();
    ASSERT_EQ(joins.size(), 2);
    EXPECT_EQ(joins[1].request.member_id, "member-1");
    EXPECT_EQ(rig.consumer.getStatistics().generation_id, 2);

    /// The new generation continues from what the callback committed.
    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 2);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].fetch_offset, 0);
    EXPECT_EQ(fetches[1].request.topics[0].partitions[0].fetch_offset, 17);
    EXPECT_TRUE(rig.errors.empty());
}

TEST(KafkaClientGroupConsumer, HeartbeatAnsweredWithAnUnknownMemberMakesTheNextPollRejoinAsANewMember)
{
    auto config = consumerConfig();
    config.heartbeat_interval = 1ms;
    Rig rig(config);
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());

    HeartbeatResponse unknown_member;
    unknown_member.error_code = BrokerError::UNKNOWN_MEMBER_ID;
    rig.brokers.reply<HeartbeatRequest>(unknown_member);
    letAMillisecondPass();
    EXPECT_EQ(rig.consumer.heartbeat(), 1ms);

    rig.expectJoin(2, {{"t", {0}}}, "member-2");
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]", "revoked t[0]", "assigned t[0]"}));

    const auto joins = rig.brokers.sent<JoinGroupRequest>();
    ASSERT_EQ(joins.size(), 2);
    EXPECT_EQ(joins[1].request.member_id, "");
    EXPECT_EQ(rig.consumer.getMemberID(), "member-2");
}

TEST(KafkaClientGroupConsumer, HeartbeatToACoordinatorThatMovedLooksItUpAgain)
{
    auto config = consumerConfig();
    config.heartbeat_interval = 1ms;
    Rig rig(config);
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 1);

    HeartbeatResponse moved;
    moved.error_code = BrokerError::NOT_COORDINATOR;
    rig.brokers.reply<HeartbeatRequest>(moved);
    letAMillisecondPass();
    rig.consumer.heartbeat();
    /// Not an error to tell anybody about, and not a reason to leave the generation.
    EXPECT_TRUE(rig.errors.empty());

    /// The next one does not wait for the interval and asks who the coordinator is.
    rig.consumer.heartbeat();
    EXPECT_EQ(rig.brokers.count<HeartbeatRequest>(), 2);
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 2);

    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
    EXPECT_EQ(rig.brokers.count<JoinGroupRequest>(), 1);

    /// Any other error is reported.
    HeartbeatResponse denied;
    denied.error_code = BrokerError::GROUP_AUTHORIZATION_FAILED;
    rig.brokers.reply<HeartbeatRequest>(denied);
    letAMillisecondPass();
    rig.consumer.heartbeat();
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Broker, BrokerError::GROUP_AUTHORIZATION_FAILED}}));
}

TEST(KafkaClientGroupConsumer, AConsumerThatDoesNotPollLeavesTheGroup)
{
    auto config = consumerConfig();
    config.heartbeat_interval = 1ms;
    config.max_poll_interval = 1ms;
    Rig rig(config);
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.sent<JoinGroupRequest>().at(0).request.rebalance_timeout_ms, 1);

    letAMillisecondPass();
    rig.consumer.heartbeat();

    /// No heartbeat: the consumer says goodbye instead, so that the group does not wait for it.
    EXPECT_EQ(rig.brokers.count<HeartbeatRequest>(), 0);
    const auto leaves = rig.brokers.sent<LeaveGroupRequest>();
    ASSERT_EQ(leaves.size(), 1);
    EXPECT_EQ(leaves[0].request.group_id, "g");
    EXPECT_EQ(leaves[0].request.member_id, "member-1");
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, Int16{0}}}));
    /// The partitions are revoked by the consuming thread, when it comes back.
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));

    /// Not a member anymore.
    EXPECT_EQ(rig.consumer.heartbeat(), 1ms);
    EXPECT_EQ(rig.brokers.count<HeartbeatRequest>(), 0);
    EXPECT_EQ(rig.brokers.count<LeaveGroupRequest>(), 1);
    EXPECT_EQ(thrownBy([&] { rig.consumer.commit({offsetOf("t", 0, 1)}, 1s); }), brokerError(BrokerError::REBALANCE_IN_PROGRESS));

    rig.expectJoin(2, {{"t", {0}}}, "member-2");
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]", "revoked t[0]", "assigned t[0]"}));
    const auto joins = rig.brokers.sent<JoinGroupRequest>();
    ASSERT_EQ(joins.size(), 2);
    EXPECT_EQ(joins[1].request.member_id, "");
    EXPECT_EQ(rig.consumer.getMemberID(), "member-2");
}

TEST(KafkaClientGroupConsumer, CloseRevokesAndLeavesTheGroup)
{
    Rig rig;
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());

    rig.consumer.close(1s);
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]", "revoked t[0]"}));

    const auto leaves = rig.brokers.sent<LeaveGroupRequest>();
    ASSERT_EQ(leaves.size(), 1);
    EXPECT_EQ(leaves[0].host, "broker-1");
    EXPECT_EQ(leaves[0].version, 5);
    EXPECT_EQ(leaves[0].request.group_id, "g");
    EXPECT_EQ(leaves[0].request.member_id, "member-1");
    EXPECT_EQ(leaves[0].request.group_instance_id, std::nullopt);
    EXPECT_TRUE(leaves[0].request.reason.has_value());

    EXPECT_EQ(rig.consumer.getMemberID(), "");
    EXPECT_TRUE(rig.consumer.getAssignment().empty());
    const auto statistics = rig.consumer.getStatistics();
    EXPECT_EQ(statistics.state, "unjoined");
    EXPECT_EQ(statistics.generation_id, -1);

    /// Closing twice does nothing.
    rig.consumer.close(1s);
    EXPECT_EQ(rig.brokers.count<LeaveGroupRequest>(), 1);
    EXPECT_EQ(rig.events.size(), 2);

    /// `poll` joins again, as a new member.
    rig.expectJoin(2, {{"t", {0}}}, "member-2");
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]", "revoked t[0]", "assigned t[0]"}));
    EXPECT_EQ(rig.brokers.sent<JoinGroupRequest>().at(1).request.member_id, "");
}

TEST(KafkaClientGroupConsumer, CloseEndsAHeartbeatThatTheCoordinatorDoesNotAnswer)
{
    auto config = consumerConfig();
    config.heartbeat_interval = 1ms;
    Rig rig(config);
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());

    /// The coordinator takes the heartbeat and says nothing, and the consumer is closed while the heartbeat
    /// waits for the answer. In a server it is another thread that closes the consumer.
    rig.brokers.neverByDefault<HeartbeatRequest>();
    rig.brokers.whileARequestWaits([&] { rig.consumer.close(1s); });
    letAMillisecondPass();
    rig.consumer.heartbeat();

    /// The heartbeat did not wait for its answer until the timeout of the request: that would be an error
    /// of the consumer.
    EXPECT_TRUE(rig.errors.empty());
    EXPECT_EQ(rig.brokers.count<HeartbeatRequest>(), 1);
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]", "revoked t[0]"}));
    /// The request to leave went over another connection: the one of the heartbeat was busy.
    const auto leaves = rig.brokers.sent<LeaveGroupRequest>();
    ASSERT_EQ(leaves.size(), 1);
    EXPECT_EQ(leaves[0].request.member_id, "member-1");

    /// It is only for the membership that was closed. A heartbeat of the next one waits for its answer:
    /// when there is none, it is an error as before.
    rig.expectJoin(2, {{"t", {0}}}, "member-2");
    EXPECT_TRUE(rig.poll().empty());
    letAMillisecondPass();
    rig.consumer.heartbeat();
    EXPECT_EQ(rig.brokers.count<HeartbeatRequest>(), 2);
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, BrokerError::NONE}}));
}

TEST(KafkaClientGroupConsumer, CloseBeforeTheJoinIsAnsweredDoesNotLeave)
{
    Rig rig;
    /// The group is in a rebalance: `JoinGroup` stays unanswered.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.consumer.getStatistics().state, "joining");
    EXPECT_EQ(rig.brokers.count<JoinGroupRequest>(), 1);

    /// The same request is not sent again by the next call, it is still in flight.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<JoinGroupRequest>(), 1);

    rig.consumer.close(1s);
    EXPECT_TRUE(rig.events.empty());
    /// There is no member id to leave with.
    EXPECT_EQ(rig.brokers.count<LeaveGroupRequest>(), 0);
    EXPECT_EQ(rig.consumer.getStatistics().state, "unjoined");
}

TEST(KafkaClientGroupConsumer, AStaticMemberKeepsItsIdentityAndDoesNotLeave)
{
    auto config = consumerConfig();
    config.group_instance_id = "instance-1";
    config.heartbeat_interval = 1ms;
    Rig rig(config);
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());

    letAMillisecondPass();
    rig.consumer.heartbeat();
    rig.consumer.commit({offsetOf("t", 0, 1)}, 1s);
    rig.consumer.close(1s);

    EXPECT_EQ(rig.events, (Strings{"assigned t[0]", "revoked t[0]"}));
    EXPECT_EQ(rig.brokers.count<LeaveGroupRequest>(), 0);
    EXPECT_EQ(rig.consumer.getMemberID(), "member-1");

    /// Every request of the membership names the instance.
    const std::optional<String> instance{"instance-1"};
    EXPECT_EQ(rig.brokers.sent<JoinGroupRequest>().at(0).request.group_instance_id, instance);
    EXPECT_EQ(rig.brokers.sent<SyncGroupRequest>().at(0).request.group_instance_id, instance);
    EXPECT_EQ(rig.brokers.sent<HeartbeatRequest>().at(0).request.group_instance_id, instance);
    EXPECT_EQ(rig.brokers.sent<OffsetCommitRequest>().at(0).request.group_instance_id, instance);

    /// It comes back as the same member.
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());
    const auto joins = rig.brokers.sent<JoinGroupRequest>();
    ASSERT_EQ(joins.size(), 2);
    EXPECT_EQ(joins[1].request.member_id, "member-1");
    EXPECT_EQ(joins[1].request.group_instance_id, instance);
}

TEST(KafkaClientGroupConsumer, SeekDropsTheBufferedRecords)
{
    Rig rig;
    rig.expectJoin(1, {{"t", {0}}});
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a", "b", "c"})});

    EXPECT_EQ(rig.poll(0ms, 1), (Strings{"t[0]@0=a"}));
    EXPECT_EQ(describePositions(rig.consumer), (Strings{"t[0]=1"}));
    EXPECT_EQ(rig.consumer.getStatistics().partitions[0].records_buffered, 2);

    rig.consumer.seek(offsetOf("t", 0, 10));
    /// Partitions that are not assigned are ignored.
    rig.consumer.seek(offsetOf("t", 5, 10));
    rig.consumer.seek(offsetOf("another", 0, 10));
    EXPECT_EQ(describePositions(rig.consumer), (Strings{"t[0]=-1"}));
    EXPECT_EQ(rig.consumer.getStatistics().partitions[0].records_buffered, 0);
    EXPECT_EQ(rig.consumer.getStatistics().partitions[0].fetch_offset, 10);

    rig.brokers.replyFetch({fetched("t", 0, 10, {"k", "l"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[0]@10=k", "t[0]@11=l"}));

    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 2);
    EXPECT_EQ(fetches[1].request.topics[0].partitions[0].fetch_offset, 10);
    /// What was consumed before the seek still counts.
    EXPECT_EQ(rig.consumer.getStatistics().records_consumed, 3);
}

TEST(KafkaClientGroupConsumer, SeekDropsTheResponseToAFetchSentBeforeIt)
{
    Rig rig;
    rig.expectJoin(1, {{"t", {0}}});
    /// The fetch from the offset 0 is in flight.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 1);

    rig.consumer.seek(offsetOf("t", 0, 50));

    /// Its response arrives after the seek, then the broker answers the next request.
    rig.brokers.replyFetch({fetched("t", 0, 0, {"old-1", "old-2"})});
    rig.brokers.replyFetch({fetched("t", 0, 50, {"new"})});
    EXPECT_EQ(rig.poll(5s), (Strings{"t[0]@50=new"}));

    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 2);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].fetch_offset, 0);
    EXPECT_EQ(fetches[1].request.topics[0].partitions[0].fetch_offset, 50);
    EXPECT_EQ(describePositions(rig.consumer), (Strings{"t[0]=51"}));
    EXPECT_EQ(rig.consumer.getStatistics().records_consumed, 1);
}

TEST(KafkaClientGroupConsumer, SeekToCommittedAsksTheGroupAgain)
{
    Rig rig;
    rig.brokers.committed[{"t", 0}] = 5;
    rig.expectJoin(1, {{"t", {0}}});
    rig.brokers.replyFetch({fetched("t", 0, 5, {"a", "b"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[0]@5=a", "t[0]@6=b"}));

    rig.consumer.seekToCommitted({"t", 0});
    EXPECT_EQ(describePositions(rig.consumer), (Strings{"t[0]=-1"}));
    rig.brokers.replyFetch({fetched("t", 0, 5, {"a", "b"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[0]@5=a", "t[0]@6=b"}));

    EXPECT_EQ(rig.brokers.count<OffsetFetchRequest>(), 2);
    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 2);
    EXPECT_EQ(fetches[1].request.topics[0].partitions[0].fetch_offset, 5);
}

TEST(KafkaClientGroupConsumer, AnOffsetOutOfRangeIsResetAccordingToThePolicy)
{
    Rig rig;
    rig.brokers.committed[{"t", 0}] = 100;
    rig.brokers.log_start_offsets[{"t", 0}] = 7;
    rig.expectJoin(1, {{"t", {0}}});
    rig.brokers.replyFetch({fetchError("t", 0, BrokerError::OFFSET_OUT_OF_RANGE)});
    rig.brokers.replyFetch({fetched("t", 0, 7, {"a"})});

    EXPECT_EQ(rig.poll(5s), (Strings{"t[0]@7=a"}));

    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 2);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].fetch_offset, 100);
    EXPECT_EQ(fetches[1].request.topics[0].partitions[0].fetch_offset, 7);
    /// The committed offset is the one that is out of range: it is not asked for again.
    EXPECT_EQ(rig.brokers.count<OffsetFetchRequest>(), 1);
    const auto list_offsets = rig.brokers.sent<ListOffsetsRequest>();
    ASSERT_EQ(list_offsets.size(), 1);
    EXPECT_EQ(list_offsets[0].request.topics[0].partitions[0].timestamp, list_offsets_earliest);
    EXPECT_TRUE(rig.errors.empty());
}

TEST(KafkaClientGroupConsumer, AFetchFromABrokerThatIsNotTheLeaderAnymoreIsRepeatedWithTheNewLeader)
{
    Rig rig;
    rig.expectJoin(1, {{"t", {0}}});
    rig.brokers.replyFetch({fetchError("t", 0, BrokerError::NOT_LEADER_OR_FOLLOWER)});
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 1);
    EXPECT_EQ(rig.brokers.count<MetadataRequest>(), 1);

    /// The leadership moved. The consumer waits a little before it asks about that.
    rig.brokers.topics["t"] = {2};
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"})});
    EXPECT_EQ(rig.poll(10s), (Strings{"t[0]@0=a"}));

    EXPECT_EQ(rig.brokers.count<MetadataRequest>(), 2);
    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 2);
    EXPECT_EQ(fetches[0].host, "broker-1");
    EXPECT_EQ(fetches[1].host, "broker-2");
    EXPECT_EQ(fetches[1].request.topics[0].partitions[0].fetch_offset, 0);

    /// A change of the leader is the normal life of a cluster, not an error.
    EXPECT_TRUE(rig.errors.empty());
    const auto statistics = rig.consumer.getStatistics();
    EXPECT_EQ(statistics.fetch_errors, 0);
    EXPECT_EQ(statistics.partitions[0].leader, 2);
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
}

/// The metadata can give a broker another address under the same id: the broker was started again under another
/// name, or the address belongs to another broker now. What is at the old address answers, and it is not the leader.
TEST(KafkaClientGroupConsumer, AFetchGoesToTheAddressThatTheLeaderHasMovedTo)
{
    Rig rig;
    rig.expectJoin(1, {{"t", {0}}});
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[0]@0=a"}));

    rig.brokers.moved_brokers[1] = "broker-1-moved";
    rig.brokers.replyFetch({fetchError("t", 0, BrokerError::NOT_LEADER_OR_FOLLOWER)});
    EXPECT_TRUE(rig.poll().empty());

    /// The leader is the same broker, and the connection that the consumer has for it is to the old address.
    rig.brokers.replyFetch({fetched("t", 0, 1, {"b"})});
    EXPECT_EQ(rig.poll(10s), (Strings{"t[0]@1=b"}));

    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 3);
    EXPECT_EQ(fetches[0].host, "broker-1");
    EXPECT_EQ(fetches[1].host, "broker-1");
    EXPECT_EQ(fetches[2].host, "broker-1-moved");
    EXPECT_TRUE(rig.errors.empty());
    EXPECT_EQ(rig.consumer.getStatistics().partitions[0].leader, 1);
}

/// The leaders of the partitions of a broker are looked up at different times, and the address of the broker is
/// the one of the metadata that was read last.
TEST(KafkaClientGroupConsumer, AllThePartitionsOfABrokerThatHasMovedAreFetchedFromItsNewAddress)
{
    auto config = consumerConfig();
    /// The leader of a partition is looked up again in the poll that comes next.
    config.retry_backoff = 0ms;
    Rig rig(config);
    rig.brokers.topics["t"] = {1, 1};
    rig.expectJoin(1, {{"t", {0, 1}}});
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"}), fetched("t", 1, 0, {"x"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[0]@0=a", "t[1]@0=x"}));

    /// Only the partition 0 is refused, so only its leader is looked up again: the partition 1 keeps what it
    /// knows about the broker, the old address.
    rig.brokers.moved_brokers[1] = "broker-1-moved";
    rig.brokers.replyFetch({fetchError("t", 0, BrokerError::NOT_LEADER_OR_FOLLOWER), fetched("t", 1, 1, {"y"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[1]@1=y"}));

    rig.brokers.replyFetch({fetched("t", 0, 1, {"b"}), fetched("t", 1, 2, {"z"})});
    auto records = rig.poll(10s);
    std::sort(records.begin(), records.end());
    EXPECT_EQ(records, (Strings{"t[0]@1=b", "t[1]@2=z"}));

    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 3);
    EXPECT_EQ(fetches[1].host, "broker-1");
    EXPECT_EQ(fetches[2].host, "broker-1-moved");
    size_t asked = 0;
    for (const auto & topic : fetches[2].request.topics)
        asked += topic.partitions.size();
    EXPECT_EQ(asked, 2);
    EXPECT_TRUE(rig.errors.empty());
}

TEST(KafkaClientGroupConsumer, FetchesFromTheReplicaThatTheLeaderPrefers)
{
    auto config = consumerConfig();
    config.client_rack = "rack-2";
    Rig rig(config);
    rig.brokers.committed[{"t", 0}] = 5;
    rig.expectJoin(1, {{"t", {0}}});

    /// KIP-392: the leader sends no data, only the replica that is in the rack of the consumer.
    FetchedData redirect;
    redirect.partition = {"t", 0};
    redirect.high_watermark = 7;
    redirect.preferred_read_replica = 2;
    rig.brokers.replyFetch({redirect});
    rig.brokers.replyFetch({fetched("t", 0, 5, {"a", "b"})});

    EXPECT_EQ(rig.poll(5s), (Strings{"t[0]@5=a", "t[0]@6=b"}));

    auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 2);
    EXPECT_EQ(fetches[0].host, "broker-1");
    EXPECT_EQ(fetches[0].request.rack_id, "rack-2");
    EXPECT_EQ(fetches[1].host, "broker-2");
    EXPECT_EQ(fetches[1].request.rack_id, "rack-2");
    EXPECT_EQ(fetches[1].request.topics[0].partitions[0].fetch_offset, 5);
    /// The leader is still the leader.
    EXPECT_EQ(rig.consumer.getStatistics().partitions[0].leader, 1);

    /// The next fetch goes to the replica at once.
    EXPECT_TRUE(rig.poll().empty());
    fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 3);
    EXPECT_EQ(fetches[2].host, "broker-2");
    EXPECT_EQ(fetches[2].request.topics[0].partitions[0].fetch_offset, 7);

    /// A replica that is behind says that the offset is out of range. It is not: the consumer
    /// goes back to the leader with the same offset instead of resetting it.
    rig.brokers.replyFetch({fetchError("t", 0, BrokerError::OFFSET_OUT_OF_RANGE)});
    rig.brokers.replyFetch({fetched("t", 0, 7, {"c"})});
    EXPECT_EQ(rig.poll(10s), (Strings{"t[0]@7=c"}));

    fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 4);
    EXPECT_EQ(fetches[3].host, "broker-1");
    EXPECT_EQ(fetches[3].request.topics[0].partitions[0].fetch_offset, 7);
    EXPECT_EQ(rig.brokers.count<ListOffsetsRequest>(), 0);
    EXPECT_TRUE(rig.errors.empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
}

TEST(KafkaClientGroupConsumer, AFetchThatTheBrokerDoesNotAnswerIsGivenUpAndSentAgain)
{
    auto config = consumerConfig();
    config.fetch_max_wait = 10ms;
    auto client_config = clientConfig();
    client_config.request_timeout = short_request_timeout;
    Rig rig(config, modernBrokers(), client_config);
    rig.expectJoin(1, {{"t", {0}}});

    /// The broker takes the request and says nothing.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 1);
    const auto connections = rig.brokers.connectionCount();

    /// Every poll waits only for its own timeout. It is the request that gets late.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_TRUE(rig.errors.empty());
    std::this_thread::sleep_for(longer_than_a_request);

    /// The connection is closed, and the fetch is sent again over a new one, to the same position.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, BrokerError::NONE}}));
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"})});
    EXPECT_EQ(rig.poll(10s), (Strings{"t[0]@0=a"}));
    EXPECT_EQ(rig.errors.size(), 1);
    EXPECT_EQ(rig.brokers.connectionCount(), connections + 1);
    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 2);
    EXPECT_EQ(fetches[1].request.topics[0].partitions[0].fetch_offset, 0);
    EXPECT_EQ(rig.consumer.getStatistics().fetch_errors, 1);
    /// The consumer is still a member of the group with the same assignment.
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
}

TEST(KafkaClientGroupConsumer, AResponseToAFetchThatCameWhileNobodyPolledIsNotLate)
{
    auto config = consumerConfig();
    config.fetch_max_wait = 10ms;
    auto client_config = clientConfig();
    client_config.request_timeout = short_request_timeout;
    Rig rig(config, modernBrokers(), client_config);
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());

    /// The answer waits in the connection for longer than a request may take.
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"})});
    std::this_thread::sleep_for(longer_than_a_request);

    EXPECT_EQ(rig.poll(), (Strings{"t[0]@0=a"}));
    EXPECT_TRUE(rig.errors.empty());
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 1);
}

namespace
{

/// The connections that were opened to the brokers that do not answer.
size_t connectionsToSilentHosts(const FakeBrokers & brokers)
{
    size_t res = 0;
    for (const auto & host : brokers.connectedHosts())
        res += brokers.silent_hosts.contains(host);
    return res;
}

/// Five partitions of `t`, each with its own leader. The leaders of the first four take connections and
/// answer nothing, and the leader of the last one works. The bootstrap broker and the coordinator of
/// the group work too, and the offsets of the group are committed, so the leaders are needed only for
/// the fetches.
void makeTheLeadersSilent(Rig & rig)
{
    rig.brokers.broker_ids = {1, 2, 3, 4, 5, 6};
    rig.brokers.topics["t"] = {2, 3, 4, 5, 6};
    rig.brokers.silent_hosts = {"broker-2", "broker-3", "broker-4", "broker-5"};
    for (Int32 partition = 0; partition < 5; ++partition)
        rig.brokers.committed[{"t", partition}] = 0;
    rig.expectJoin(1, {{"t", {0, 1, 2, 3, 4}}});
}

/// The pause after a failure is what the tests of the failures would depend on the clock for: with a long
/// one nothing that has failed is tried again while the test runs, and without one it is tried at once.
GroupConsumerConfig consumerConfigWithRetryBackoff(std::chrono::milliseconds retry_backoff)
{
    auto config = consumerConfig();
    config.retry_backoff = retry_backoff;
    return config;
}

/// The answer to a fetch: one record for every partition of it, at the offset that the fetch asks for.
/// A response refers to the records, so the closure owns them.
auto oneRecordAtTheOffsetOfTheFetch()
{
    return [blobs = std::make_shared<std::deque<String>>()](const FetchRequest & request)
    {
        FetchResponse response;
        for (const auto & topic : request.topics)
        {
            FetchTopicResponse topic_response;
            topic_response.name = "t";
            topic_response.topic_id = topicID("t");
            for (const auto & partition : topic.partitions)
            {
                blobs->push_back(recordsBlob(partition.fetch_offset, {"a"}));
                FetchPartitionResponse partition_response;
                partition_response.partition_index = partition.partition;
                partition_response.high_watermark = partition.fetch_offset + 1;
                partition_response.last_stable_offset = partition.fetch_offset + 1;
                partition_response.log_start_offset = 0;
                partition_response.records = blobs->back();
                topic_response.partitions.push_back(partition_response);
            }
            response.responses.push_back(std::move(topic_response));
        }
        return response;
    };
}

/// Three partitions of `t`, each with its own leader: the brokers 2, 3 and 4. A leader answers every fetch
/// with one record, at the offset that the fetch asks for. The leaders of `stopping` send the first bytes of
/// every response and not the rest of it. The bootstrap broker and the coordinator of the group work, and
/// the offsets of the group are committed, so the leaders are needed only for the fetches.
void makeTheLeadersStopInTheMiddleOfAResponse(Rig & rig, const std::vector<Int32> & stopping)
{
    rig.brokers.broker_ids = {1, 2, 3, 4};
    rig.brokers.topics["t"] = {2, 3, 4};
    for (Int32 partition = 0; partition < 3; ++partition)
        rig.brokers.committed[{"t", partition}] = 0;
    for (const Int32 node_id : stopping)
        rig.brokers.cutResponsesOf<FetchRequest>(fmt::format("broker-{}", node_id), 10);

    rig.brokers.always<FetchRequest>(oneRecordAtTheOffsetOfTheFetch());
    rig.expectJoin(1, {{"t", {0, 1, 2}}});
}

}

TEST(KafkaClientGroupConsumer, APollWithoutTimeLeftStopsAtTheFirstBrokerThatDoesNotAnswer)
{
    Rig rig(consumerConfigWithRetryBackoff(1h));
    makeTheLeadersSilent(rig);

    /// The poll has no time to wait, and a connection to a leader that does not answer takes its whole
    /// timeout: after one of them the poll does not start another. With every leader in its turn, a poll
    /// would last as long as the timeouts of all of them together.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(connectionsToSilentHosts(rig.brokers), 1);
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, BrokerError::NONE}}));

    /// The next polls go on with the next leaders.
    for (size_t attempts = 2; attempts <= 4; ++attempts)
    {
        EXPECT_TRUE(rig.poll().empty());
        EXPECT_EQ(connectionsToSilentHosts(rig.brokers), attempts);
    }
    EXPECT_EQ(rig.consumer.getStatistics().fetch_errors, 4);

    /// And then with the leader that works.
    rig.brokers.replyFetch({fetched("t", 4, 0, {"a"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[4]@0=a"}));
    EXPECT_EQ(connectionsToSilentHosts(rig.brokers), 4);
    /// The consumer is still a member of the group with the same assignment.
    EXPECT_EQ(rig.events, (Strings{"assigned t[0] t[1] t[2] t[3] t[4]"}));
}

TEST(KafkaClientGroupConsumer, APollWithTimeLeftTriesEveryBrokerThatDoesNotAnswer)
{
    Rig rig;
    makeTheLeadersSilent(rig);

    /// The failures of the test take no time, so the time of the poll is not over after them: nothing is
    /// cut, and the same pass gets to the leader that works, which is the last one in the order. The poll
    /// ends with its record, so the test does not wait for the time of the poll.
    rig.brokers.replyFetch({fetched("t", 4, 0, {"a"})});
    EXPECT_EQ(rig.poll(60s), (Strings{"t[4]@0=a"}));
    EXPECT_EQ(connectionsToSilentHosts(rig.brokers), 4);
}

TEST(KafkaClientGroupConsumer, ABrokerAfterOneThatDoesNotAnswerIsConnectedInItsTurn)
{
    /// What has failed is tried again at once: the leader that does not answer is there in every poll.
    Rig rig(consumerConfigWithRetryBackoff(0ms));
    rig.brokers.broker_ids = {1, 2, 3};
    rig.brokers.topics["t"] = {2, 3};
    rig.brokers.silent_hosts = {"broker-2"};
    rig.brokers.committed[{"t", 0}] = 0;
    rig.brokers.committed[{"t", 1}] = 0;
    rig.expectJoin(1, {{"t", {0, 1}}});

    /// The first leader does not answer, and the poll has no time for the second one.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.connectedHosts().back(), "broker-2");
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 0);

    /// The next poll does not start with the first leader once more, which would leave the second one
    /// without a connection forever. It can take a few polls: the metadata is asked again after a failure,
    /// from a broker that the client chooses in turns, and the one that does not answer has its turn.
    rig.brokers.replyFetch({fetched("t", 1, 0, {"a"})});
    Strings records;
    for (size_t polls = 0; polls < 10 && records.empty(); ++polls)
        records = rig.poll();
    EXPECT_EQ(records, (Strings{"t[1]@0=a"}));
    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 1);
    EXPECT_EQ(fetches[0].host, "broker-3");
}

TEST(KafkaClientGroupConsumer, APartitionWhoseLeaderDoesNotAnswerAboutItsOffsetDoesNotStopTheOthers)
{
    /// Without a pause after a failure the partition whose leader does not answer is there in every poll,
    /// and the next poll must not start with it again. With a long pause it is not asked again while the
    /// test runs, and the pause must be of that partition only, not of all of them.
    for (const std::chrono::milliseconds retry_backoff : {std::chrono::milliseconds{0}, std::chrono::milliseconds{1h}})
    {
        SCOPED_TRACE(fmt::format("the pause after a failure is {} ms", retry_backoff.count()));
        Rig rig(consumerConfigWithRetryBackoff(retry_backoff));
        rig.brokers.broker_ids = {1, 2, 3};
        rig.brokers.topics["t"] = {2, 3};
        /// The group has no committed offsets, so every partition starts from what its leader says, and
        /// the leader of the first one takes the request and does not answer it.
        rig.brokers.neverAnsweredBy<ListOffsetsRequest>("broker-2");
        rig.expectJoin(1, {{"t", {0, 1}}});

        /// The poll has no time to wait: after the leader that does not answer it asks no other one.
        EXPECT_TRUE(rig.poll().empty());
        EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, BrokerError::NONE}}));
        EXPECT_EQ(rig.brokers.count<ListOffsetsRequest>(), 0);

        /// The next poll goes on with the next partition and reads it.
        rig.brokers.replyFetch({fetched("t", 1, 0, {"a"})});
        EXPECT_EQ(rig.poll(), (Strings{"t[1]@0=a"}));
        /// The requests that are not answered are not in the list.
        const auto list_offsets = rig.brokers.sent<ListOffsetsRequest>();
        ASSERT_EQ(list_offsets.size(), 1);
        EXPECT_EQ(list_offsets[0].host, "broker-3");
    }
}

TEST(KafkaClientGroupConsumer, AnOffsetThatALeaderDoesNotAnswerAboutDoesNotCutTheFetches)
{
    Rig rig;
    rig.brokers.broker_ids = {1, 2, 3};
    rig.brokers.topics["t"] = {2, 3};
    rig.brokers.neverAnsweredBy<ListOffsetsRequest>("broker-2");
    rig.brokers.committed[{"t", 1}] = 0;
    rig.expectJoin(1, {{"t", {0, 1}}});

    /// The poll has no time to wait, and the request for the offset of the first partition takes its whole
    /// timeout. The second partition has its offset, and the same poll fetches it: the fetches are not what
    /// the failure of the offsets cuts. It fails in every poll, so they would never be sent.
    rig.brokers.replyFetch({fetched("t", 1, 0, {"a"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[1]@0=a"}));
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, BrokerError::NONE}}));
}

TEST(KafkaClientGroupConsumer, AFailureThatIsAnAnswerDoesNotCutThePass)
{
    Rig rig;
    rig.brokers.broker_ids = {1, 2};
    /// The first partition has no leader: its replicas are down, which can last for hours.
    rig.brokers.topics["t"] = {-1, 2};
    rig.brokers.committed[{"t", 0}] = 0;
    rig.brokers.committed[{"t", 1}] = 0;
    rig.expectJoin(1, {{"t", {0, 1}}});

    /// The poll has no time to wait, and the lookup of the first partition fails. The brokers have answered
    /// it, so it took no time, and it is not what a pass is cut after: the second partition is read in
    /// the same poll. If every failure cut the pass, a poll without time would stop at the first partition
    /// every time, and the second one would never be read.
    rig.brokers.replyFetch({fetched("t", 1, 0, {"a"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[1]@0=a"}));
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Broker, BrokerError::LEADER_NOT_AVAILABLE}}));
}

TEST(KafkaClientGroupConsumer, APollWithoutTimeLeftWaitsForOneResponseThatStopsInTheMiddle)
{
    Rig rig(consumerConfigWithRetryBackoff(1h));
    makeTheLeadersStopInTheMiddleOfAResponse(rig, {2, 3});

    /// The responses of all the leaders have started to come. The poll has no time to wait, and the rest of
    /// a response that stops in the middle takes the whole timeout of a request: after one of them the poll
    /// waits for no other. With every such leader in its turn, a poll would last as long as the timeouts of
    /// all of them together.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, BrokerError::NONE}}));

    /// The next poll goes on with the next leader,
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.errors.size(), 2);

    /// and the one after it with the leader whose response has come whole.
    EXPECT_EQ(rig.poll(), (Strings{"t[2]@0=a"}));
    EXPECT_EQ(rig.errors.size(), 2);
    EXPECT_EQ(rig.consumer.getStatistics().fetch_errors, 2);
    /// The consumer is still a member of the group with the same assignment.
    EXPECT_EQ(rig.events, (Strings{"assigned t[0] t[1] t[2]"}));
}

TEST(KafkaClientGroupConsumer, APollWithTimeLeftWaitsForEveryResponseThatStopsInTheMiddle)
{
    Rig rig(consumerConfigWithRetryBackoff(1h));
    makeTheLeadersStopInTheMiddleOfAResponse(rig, {2, 3});

    /// The failures of the test take no time, so the time of the poll is not over after them: nothing is
    /// cut, and the same pass gets to the leader whose response has come whole, which is the last one in
    /// the order. The poll ends with its record, so the test does not wait for the time of the poll.
    EXPECT_EQ(rig.poll(60s), (Strings{"t[2]@0=a"}));
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, BrokerError::NONE}, {ErrorKind::Timeout, BrokerError::NONE}}));
}

TEST(KafkaClientGroupConsumer, APollWithoutTimeLeftReadsEveryResponseThatHasComeWhole)
{
    Rig rig(consumerConfigWithRetryBackoff(1h));
    makeTheLeadersStopInTheMiddleOfAResponse(rig, {});

    /// While the brokers answer nothing is cut, whatever the time of the poll is.
    EXPECT_EQ(rig.poll(), (Strings{"t[0]@0=a", "t[1]@0=a", "t[2]@0=a"}));
    EXPECT_TRUE(rig.errors.empty());
}

TEST(KafkaClientGroupConsumer, ALeaderAfterOnesWhoseResponsesStopInTheMiddleIsReadInItsTurn)
{
    /// Without a pause after a failure the leaders whose responses stop are fetched from again at once, and
    /// their next responses have started to come by the next poll. If a poll started with them every time,
    /// it would wait for the first of them again and again, and the leader after them, whose response has
    /// come whole, would never be read.
    Rig rig(consumerConfigWithRetryBackoff(0ms));
    makeTheLeadersStopInTheMiddleOfAResponse(rig, {2, 3});

    /// A poll for each of the two leaders, and then the turn of the third one.
    Strings records;
    for (size_t polls = 0; polls < 3 && records.empty(); ++polls)
    {
        records = rig.poll();
        letAMillisecondPass();
    }
    EXPECT_EQ(records, (Strings{"t[2]@0=a"}));
}

TEST(KafkaClientGroupConsumer, AResponseThatHasComeWholeIsReadBeforeTheOneOfALeaderThatStopped)
{
    /// Two partitions of `t` with the leaders 2 and 3. The broker 2 sends the first bytes of every response
    /// and not the rest of it. Without a pause after a failure it is fetched from again at once.
    Rig rig(consumerConfigWithRetryBackoff(0ms));
    rig.brokers.broker_ids = {1, 2, 3};
    rig.brokers.topics["t"] = {2, 3};
    rig.brokers.committed[{"t", 0}] = 0;
    rig.brokers.committed[{"t", 1}] = 0;
    rig.brokers.cutResponsesOf<FetchRequest>("broker-2", 10);
    rig.expectJoin(1, {{"t", {0, 1}}});

    /// The fetches are answered one by one, the one that has waited longer first. The first answer is
    /// the one of the broker 2: it stops in the middle, and the poll waits for the rest of it.
    rig.brokers.replyWith<FetchRequest>(oneRecordAtTheOffsetOfTheFetch());
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, BrokerError::NONE}}));
    letAMillisecondPass();

    /// The response of the broker 3 comes, and the next poll reads it. The broker 2 has not answered
    /// the fetch that was sent to it again.
    rig.brokers.replyWith<FetchRequest>(oneRecordAtTheOffsetOfTheFetch());
    EXPECT_EQ(rig.poll(), (Strings{"t[1]@0=a"}));
    EXPECT_EQ(rig.errors.size(), 1);

    /// Now the responses of both brokers have started to come. The response that was read last is the one
    /// of the broker 3. If it made the broker 2 the next one, the poll would wait for the response that
    /// stops in the middle and would not read the one that has come whole: the turn moves only after
    /// a response that did not come whole, and the broker 2 was the last such one.
    rig.brokers.replyWith<FetchRequest>(oneRecordAtTheOffsetOfTheFetch());
    rig.brokers.replyWith<FetchRequest>(oneRecordAtTheOffsetOfTheFetch());
    EXPECT_EQ(rig.poll(), (Strings{"t[1]@1=a"}));
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Timeout, BrokerError::NONE}, {ErrorKind::Timeout, BrokerError::NONE}}));
}

TEST(KafkaClientGroupConsumer, ALeaderThatClosesTheConnectionInTheMiddleOfAResponseDoesNotCutThePass)
{
    Rig rig(consumerConfigWithRetryBackoff(1h));
    makeTheLeadersStopInTheMiddleOfAResponse(rig, {2, 3});
    rig.brokers.closing_hosts = {"broker-2", "broker-3"};

    /// The poll has no time to wait, and two leaders have closed their connections in the middle of
    /// the responses. It is an answer: it takes no time, and it is not what a pass is cut after. The third
    /// leader is read in the same poll. If every failure cut the pass, a poll without time would get to it
    /// only after a poll for each of the others.
    EXPECT_EQ(rig.poll(), (Strings{"t[2]@0=a"}));
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Connection, BrokerError::NONE}, {ErrorKind::Connection, BrokerError::NONE}}));
}

TEST(KafkaClientGroupConsumer, APollInterruptedInTheMiddleOfAResponseDoesNotLeaveItsConnectionToTheNextOne)
{
    Rig rig;
    rig.brokers.committed[{"t", 0}] = 0;
    rig.expectJoin(1, {{"t", {0}}});

    /// The broker has sent a part of its response to the fetch, and the one who polls is interrupted while
    /// it waits for the rest: a query that reads from the table is cancelled.
    std::atomic<bool> interrupted{false};
    rig.brokers.cutNextResponse<FetchRequest>(10);
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"})});
    rig.brokers.whileARequestWaits([&] { interrupted = true; });
    {
        const Net::InterruptionScope scope(interrupted);
        EXPECT_EQ(thrownBy([&] { rig.poll(); }), (std::optional{std::pair{ErrorKind::Wakeup, Int16{0}}}));
    }
    interrupted = false;
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 1);

    /// The consumer is used again, by the next query. The connection with a half of a response is not: with
    /// its request left in flight, the polls would wait for a response that cannot be read anymore.
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[0]@0=a"}));
    EXPECT_TRUE(rig.errors.empty());
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 2);
}

TEST(KafkaClientGroupConsumer, AResponseThatDoesNotFitIntoTheMemoryLimitLeavesNoPartitionInFlight)
{
    Rig rig;
    rig.brokers.topics["t"] = {1, 1};
    rig.brokers.committed[{"t", 0}] = 0;
    rig.brokers.committed[{"t", 1}] = 0;
    rig.expectJoin(1, {{"t", {0, 1}}});

    /// One response for two partitions of a leader. The records of the first partition are many and small:
    /// a few megabytes of the response, and fifteen times as much in memory.
    constexpr size_t many = 300'000;
    const std::vector<FetchedData> response{fetched("t", 0, 0, std::vector<String>(many)), fetched("t", 1, 0, {"x"})};
    ASSERT_LT(response[0].records.size(), size_t{4} << 20);
    rig.brokers.replyFetch(response);
    rig.brokers.replyFetch(response);

    /// The one who polls has a limit of the memory that the response fits into, and the records of
    /// the first partition do not: the poll ends with the exception about the limit, which is not an error
    /// of a broker.
    EXPECT_TRUE(Tests::memoryLimitRefuses(16 << 20, [&] { rig.poll(); }));
    EXPECT_TRUE(rig.errors.empty());
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 1);

    /// The consumer is used again by a query that has the memory. The response was read and is gone, so both
    /// partitions are fetched again: the second one too, which the exception did not let the consumer look at.
    const auto records = rig.consumer.poll(0ms, many + 10);
    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 2);
    ASSERT_EQ(fetches[1].request.topics.size(), 1);
    ASSERT_EQ(fetches[1].request.topics[0].partitions.size(), 2);
    EXPECT_EQ(fetches[1].request.topics[0].partitions[0].fetch_offset, 0);
    EXPECT_EQ(fetches[1].request.topics[0].partitions[1].fetch_offset, 0);
    EXPECT_EQ(records.size(), many + 1);
    EXPECT_EQ(describePositions(rig.consumer), (Strings{fmt::format("t[0]={}", many), "t[1]=1"}));
    EXPECT_TRUE(rig.errors.empty());
}

TEST(KafkaClientGroupConsumer, AnAssignmentThatDoesNotFitIntoTheMemoryLimitIsNotTakenInPart)
{
    Rig rig(consumerConfigWithRetryBackoff(0ms));
    /// The assignment is many partitions: four bytes of the answer of the coordinator each, and many times
    /// as much in memory, where every partition has its state.
    constexpr Int32 many = 200'000;
    VectorWithMemoryTracking<Int32> all(many);
    for (size_t i = 0; i < all.size(); ++i)
        all[i] = static_cast<Int32>(i);
    rig.expectJoin(1, {{"t", all}});

    /// The one who polls has a limit of the memory that the answers fit into, and the partitions do not: the
    /// poll ends with the exception about the limit, which is not an error of a broker.
    EXPECT_TRUE(Tests::memoryLimitRefuses(16 << 20, [&] { rig.poll(); }));
    EXPECT_TRUE(rig.errors.empty());
    /// The consumer has none of the partitions, and it is not a member that has got its assignment: a member
    /// with a part of its partitions would read them, and nobody would read the rest until the next rebalance.
    EXPECT_TRUE(rig.consumer.getAssignment().empty());
    EXPECT_TRUE(rig.events.empty());
    EXPECT_EQ(rig.consumer.getStatistics().state, "unjoined");

    /// The next poll joins the group again as the same member, and takes what the group gives it then.
    rig.expectJoin(2, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
    const auto joins = rig.brokers.sent<JoinGroupRequest>();
    ASSERT_EQ(joins.size(), 2);
    EXPECT_EQ(joins[1].request.member_id, "member-1");
    EXPECT_TRUE(rig.errors.empty());
}

TEST(KafkaClientGroupConsumer, AnExceptionThatIsNotOfTheClientInTheMiddleOfAResponseDoesNotLeaveItsConnectionToTheNextPoll)
{
    Rig rig;
    rig.brokers.committed[{"t", 0}] = 0;
    rig.expectJoin(1, {{"t", {0}}});

    /// The broker has sent a part of its response, and what ends the read of the rest is not an error of
    /// the client: there is no memory for it.
    rig.brokers.cutNextResponse<FetchRequest>(10);
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"})});
    rig.brokers.whileARequestWaits([] { throw std::bad_alloc(); });
    EXPECT_THROW(rig.poll(), std::bad_alloc);
    EXPECT_TRUE(rig.errors.empty());
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 1);

    /// The connection with a half of a response is not used by the next poll, and its request is not waited
    /// for: the partition is fetched again.
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"})});
    EXPECT_EQ(rig.poll(), (Strings{"t[0]@0=a"}));
    EXPECT_TRUE(rig.errors.empty());
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 2);
}

namespace
{

/// The brokers tell the shortest lifetime of a SASL session, and the pause is longer: after it, the session
/// of every connection that was open before is over, however fast or slow the machine is.
constexpr Int64 shortest_session_lifetime_ms = 1;

void letTheSessionsExpire()
{
    std::this_thread::sleep_for(5ms);
}

/// What the brokers have seen up to a moment: the connections and the requests.
struct Moment
{
    size_t connections = 0;
    size_t requests = 0;

    explicit Moment(const FakeBrokers & brokers)
        : connections(brokers.connectionCount())
        , requests(brokers.requestCount())
    {
    }
};

/// Every request after the moment came through a connection that was opened after it.
void expectNoRequestThroughAConnectionOfBefore(const FakeBrokers & brokers, const Moment & moment)
{
    for (const size_t connection : brokers.connectionsOfRequests(moment.requests))
        EXPECT_GE(connection, moment.connections);
}

}

/// A broker closes a connection when a request arrives after the SASL session of the connection has expired
/// (KIP-368). The pool of the cluster does not give out such a connection, and a consumer keeps the
/// connections that it fetches through from one poll to another, without asking the pool: it reads for
/// longer than a session lasts. A fetch does not go to a connection whose session is over, it goes to another
/// one, whose session lasts. Otherwise the broker would close the connection, and the poll would fail once
/// in every lifetime of a session.
TEST(KafkaClientGroupConsumer, AFetchDoesNotGoToAConnectionWhoseSessionHasExpired)
{
    Rig rig(consumerConfig(), modernBrokersWithSASL(), clientConfigWithSASL());
    rig.brokers.session_lifetime_ms = shortest_session_lifetime_ms;

    rig.expectJoin(1, {{"t", {0}}});
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"})});
    EXPECT_EQ(rig.poll(), Strings{"t[0]@0=a"});

    letTheSessionsExpire();
    const Moment before(rig.brokers);
    const size_t fetches_before = rig.brokers.count<FetchRequest>();

    /// A fetch that was sent before the pause is answered through its connection: the broker answers what
    /// has arrived in time. Whether there is one depends on the consumer, so there are two rounds: the
    /// second one is answered to a fetch that was sent after the pause for sure.
    rig.brokers.replyFetch({fetched("t", 0, 1, {"b"})});
    EXPECT_EQ(rig.poll(), Strings{"t[0]@1=b"});
    rig.brokers.replyFetch({fetched("t", 0, 2, {"c"})});
    EXPECT_EQ(rig.poll(), Strings{"t[0]@2=c"});

    EXPECT_GT(rig.brokers.count<FetchRequest>(), fetches_before);
    expectNoRequestThroughAConnectionOfBefore(rig.brokers, before);
    EXPECT_TRUE(rig.errors.empty());
}

/// The same for the connection of a join. The coordinator answers the request to join when all the members
/// have joined, which takes as long as a rebalance, and the request for the assignment comes after that:
/// it goes to another connection when the session of the first one is over. The coordinator knows a member
/// by its id, not by its connection.
TEST(KafkaClientGroupConsumer, ARequestOfAJoinDoesNotGoToAConnectionWhoseSessionHasExpired)
{
    Rig rig(consumerConfig(), modernBrokersWithSASL(), clientConfigWithSASL());
    rig.brokers.session_lifetime_ms = shortest_session_lifetime_ms;

    /// The other members have not joined yet: the coordinator does not answer.
    EXPECT_TRUE(rig.poll().empty());
    ASSERT_EQ(rig.brokers.count<JoinGroupRequest>(), 1u);
    const size_t connection_of_the_join = rig.brokers.sent<JoinGroupRequest>().at(0).connection;

    letTheSessionsExpire();
    const Moment before(rig.brokers);

    /// The answer comes through the connection of the request: the broker answers what has arrived in time.
    rig.expectJoin(1, {{"t", {0}}});
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"})});
    EXPECT_EQ(rig.poll(), Strings{"t[0]@0=a"});

    ASSERT_EQ(rig.brokers.count<JoinGroupRequest>(), 1u);
    ASSERT_EQ(rig.brokers.count<SyncGroupRequest>(), 1u);
    EXPECT_NE(rig.brokers.sent<SyncGroupRequest>().at(0).connection, connection_of_the_join);
    expectNoRequestThroughAConnectionOfBefore(rig.brokers, before);
    EXPECT_EQ(rig.events, Strings{"assigned t[0]"});
    EXPECT_TRUE(rig.errors.empty());
    EXPECT_EQ(rig.failed_rebalances, 0u);
}

TEST(KafkaClientGroupConsumer, ASyncThatTheCoordinatorDoesNotAnswerIsGivenUpAndTheJoinIsRepeated)
{
    auto config = consumerConfig();
    config.max_poll_interval = 10ms;
    auto client_config = clientConfig();
    client_config.request_timeout = short_request_timeout;
    Rig rig(config, modernBrokers(), client_config);

    JoinGroupResponse join;
    join.generation_id = 1;
    join.protocol_name = "range";
    join.leader = "another-member";
    join.member_id = "member-1";
    rig.brokers.reply<JoinGroupRequest>(join);

    /// The coordinator takes the request for the assignment and says nothing.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.consumer.getStatistics().state, "syncing");
    EXPECT_EQ(rig.brokers.count<SyncGroupRequest>(), 1);
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_TRUE(rig.errors.empty());
    std::this_thread::sleep_for(longer_than_a_request);

    /// The join starts over, with a new connection to the coordinator.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Connection, BrokerError::NONE}}));
    EXPECT_EQ(rig.consumer.getStatistics().state, "unjoined");
    rig.expectJoin(2, {{"t", {0}}});
    EXPECT_TRUE(rig.poll(10s).empty());
    EXPECT_EQ(rig.errors.size(), 1);
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
    EXPECT_EQ(rig.brokers.count<JoinGroupRequest>(), 2);
    EXPECT_EQ(rig.consumer.getStatistics().generation_id, 2);
}

TEST(KafkaClientGroupConsumer, ExcludedTopicsAreNotInTheSubscription)
{
    auto config = consumerConfig();
    config.topics = {"secret", "t"};
    auto client_config = clientConfig();
    client_config.excluded_topics = {"^secret$"};
    Rig rig(config, modernBrokers(), client_config);
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll().empty());

    const auto joins = rig.brokers.sent<JoinGroupRequest>();
    ASSERT_EQ(joins.size(), 1);
    EXPECT_EQ(ConsumerSubscription::decode(joins[0].request.protocols.at(0).metadata).topics, (VectorWithMemoryTracking<String>{"t"}));
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
}

TEST(KafkaClientGroupConsumer, AConsumerOfExcludedTopicsOnlyIsRefused)
{
    auto config = consumerConfig();
    config.topics = {"secret"};
    auto client_config = clientConfig();
    client_config.excluded_topics = {"^secret$"};
    const auto thrown = thrownBy([&] { Rig rig(config, modernBrokers(), client_config); });
    ASSERT_TRUE(thrown.has_value());
    EXPECT_EQ(thrown->first, ErrorKind::Config);
}

TEST(KafkaClientGroupConsumer, TheLeaderDoesNotAssignExcludedTopics)
{
    auto client_config = clientConfig();
    client_config.excluded_topics = {"^secret$"};
    Rig rig(consumerConfig(), modernBrokers(), client_config);
    rig.brokers.topics["secret"] = {1};

    /// Another member, with another configuration, asks for the topic that is excluded here.
    rig.brokers.replyWith<JoinGroupRequest>([](const JoinGroupRequest & request)
    {
        JoinGroupResponse response;
        response.generation_id = 1;
        response.protocol_type = "consumer";
        response.protocol_name = request.protocols.at(0).name;
        response.leader = "member-1";
        response.member_id = "member-1";
        JoinGroupMember self;
        self.member_id = "member-1";
        self.metadata = request.protocols.at(0).metadata;
        JoinGroupMember other;
        other.member_id = "member-2";
        other.metadata = ConsumerSubscription{{"secret"}}.encode();
        response.members = {other, self};
        return response;
    });
    std::map<String, AssignedPartitions> assigned;
    rig.brokers.replyWith<SyncGroupRequest>([&](const SyncGroupRequest & request)
    {
        SyncGroupResponse response;
        response.protocol_type = "consumer";
        response.protocol_name = request.protocol_name;
        for (const auto & assignment : request.assignments)
        {
            assigned[assignment.member_id] = ConsumerAssignment::decode(assignment.assignment).partitions;
            if (assignment.member_id == request.member_id)
                response.assignment = assignment.assignment;
        }
        return response;
    });

    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
    EXPECT_EQ(assigned["member-1"], (AssignedPartitions{{"t", {0}}}));
    EXPECT_TRUE(assigned["member-2"].empty());
    /// The metadata of the excluded topic is not asked for.
    for (const auto & sent : rig.brokers.sent<MetadataRequest>())
        for (const auto & topic : *sent.request.topics)
            EXPECT_NE(topic.name, std::optional<String>{"secret"});
}

TEST(KafkaClientGroupConsumer, AFetchErrorOfAnotherKindIsReported)
{
    Rig rig;
    rig.expectJoin(1, {{"t", {0}}});
    rig.brokers.replyFetch({fetchError("t", 0, BrokerError::TOPIC_AUTHORIZATION_FAILED)});
    EXPECT_TRUE(rig.poll().empty());

    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Broker, BrokerError::TOPIC_AUTHORIZATION_FAILED}}));
    EXPECT_EQ(rig.consumer.getStatistics().fetch_errors, 1);
    /// Not repeated at once.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<FetchRequest>(), 1);
}

TEST(KafkaClientGroupConsumer, AJoinErrorThatRetryingCannotFixIsThrown)
{
    Rig rig;
    JoinGroupResponse denied;
    denied.error_code = BrokerError::GROUP_AUTHORIZATION_FAILED;
    rig.brokers.reply<JoinGroupRequest>(denied);

    EXPECT_EQ(thrownBy([&] { rig.poll(); }), brokerError(BrokerError::GROUP_AUTHORIZATION_FAILED));
    /// It went to the caller, not to the callback.
    EXPECT_TRUE(rig.errors.empty());
    EXPECT_TRUE(rig.events.empty());
    EXPECT_EQ(rig.consumer.getStatistics().state, "unjoined");
    EXPECT_EQ(rig.consumer.getMemberID(), "");
}

TEST(KafkaClientGroupConsumer, AJoinErrorThatGoesAwayIsReportedAndTheJoinIsRepeated)
{
    Rig rig;
    JoinGroupResponse not_available;
    not_available.error_code = BrokerError::COORDINATOR_NOT_AVAILABLE;
    rig.brokers.reply<JoinGroupRequest>(not_available);

    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.errors, (Errors{{ErrorKind::Broker, BrokerError::COORDINATOR_NOT_AVAILABLE}}));
    EXPECT_EQ(rig.failed_rebalances, 1);
    EXPECT_EQ(rig.consumer.getStatistics().state, "unjoined");
    EXPECT_EQ(rig.brokers.count<JoinGroupRequest>(), 1);

    /// Not at once.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<JoinGroupRequest>(), 1);

    /// After a pause, and with a new lookup of the coordinator.
    rig.expectJoin(1, {{"t", {0}}});
    EXPECT_TRUE(rig.poll(10s).empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
    EXPECT_EQ(rig.brokers.count<JoinGroupRequest>(), 2);
    EXPECT_EQ(rig.brokers.count<FindCoordinatorRequest>(), 2);
    EXPECT_EQ(rig.errors.size(), 1);
}

TEST(KafkaClientGroupConsumer, ARebalanceThatStartedDuringTheSyncIsJoinedAtOnce)
{
    Rig rig;
    JoinGroupResponse join;
    join.generation_id = 1;
    join.protocol_name = "range";
    join.leader = "another-member";
    join.member_id = "member-1";
    rig.brokers.reply<JoinGroupRequest>(join);
    SyncGroupResponse rebalance;
    rebalance.error_code = BrokerError::REBALANCE_IN_PROGRESS;
    rig.brokers.reply<SyncGroupRequest>(rebalance);
    rig.expectJoin(2, {{"t", {0}}});

    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));
    const auto joins = rig.brokers.sent<JoinGroupRequest>();
    ASSERT_EQ(joins.size(), 2);
    EXPECT_EQ(joins[1].request.member_id, "member-1");
    EXPECT_EQ(rig.brokers.sent<SyncGroupRequest>().at(1).request.generation_id, 2);
    EXPECT_EQ(rig.consumer.getStatistics().generation_id, 2);
    EXPECT_EQ(rig.consumer.getStatistics().rebalances, 1);
    /// It is the usual course of a rebalance, not an error.
    EXPECT_TRUE(rig.errors.empty());
    EXPECT_EQ(rig.failed_rebalances, 0);
}

TEST(KafkaClientGroupConsumer, TheLeaderStartsARebalanceWhenThePartitionsOfTheTopicsChange)
{
    auto client_config = clientConfig();
    /// The leader looks at the partitions again when its metadata is this old.
    client_config.metadata_max_age = 1ms;
    Rig rig(consumerConfig(), modernBrokers(), client_config);

    auto join_as_leader = [&](Int32 generation)
    {
        rig.brokers.replyWith<JoinGroupRequest>([generation](const JoinGroupRequest & request)
        {
            JoinGroupResponse response;
            response.generation_id = generation;
            response.protocol_name = "range";
            response.leader = "member-1";
            response.member_id = "member-1";
            JoinGroupMember self;
            self.member_id = "member-1";
            self.metadata = request.protocols.at(0).metadata;
            response.members = {self};
            return response;
        });
        rig.brokers.replyWith<SyncGroupRequest>([](const SyncGroupRequest & request)
        {
            SyncGroupResponse response;
            response.assignment = request.assignments.at(0).assignment;
            return response;
        });
    };

    join_as_leader(1);
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]"}));

    /// Nothing changed: no rebalance.
    letAMillisecondPass();
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.brokers.count<JoinGroupRequest>(), 1);

    /// Somebody added a partition to the topic.
    rig.brokers.topics["t"] = {1, 1};
    join_as_leader(2);
    letAMillisecondPass();
    /// Noticed by one call (the fetch in flight is not abandoned for that), acted upon by the next.
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_TRUE(rig.poll().empty());
    EXPECT_EQ(rig.events, (Strings{"assigned t[0]", "revoked t[0]", "assigned t[0] t[1]"}));
    const auto joins = rig.brokers.sent<JoinGroupRequest>();
    ASSERT_EQ(joins.size(), 2);
    EXPECT_EQ(joins[1].request.member_id, "member-1");
    EXPECT_TRUE(rig.errors.empty());
}

TEST(KafkaClientGroupConsumer, TopicsWithoutIdsAreFetchedByName)
{
    /// The brokers speak the versions of `Fetch` that tell a topic by its id, and the metadata has no ids:
    /// a cluster that is upgraded, with `inter.broker.protocol.version` still below 2.8.
    auto versions = modernBrokers();
    versions.topic_ids = false;
    Rig rig(consumerConfig(), versions);
    rig.brokers.topics["t"] = {1, 1};
    rig.expectJoin(1, {{"t", {0, 1}}});
    rig.brokers.replyFetch({fetched("t", 0, 0, {"a"}), fetched("t", 1, 0, {"b"})});

    EXPECT_EQ(rig.poll(), (Strings{"t[0]@0=a", "t[1]@0=b"}));
    EXPECT_TRUE(rig.errors.empty());

    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 1);
    EXPECT_EQ(fetches[0].version, 12);
    ASSERT_EQ(fetches[0].request.topics.size(), 1);
    EXPECT_EQ(fetches[0].request.topics[0].name, "t");
    EXPECT_TRUE(fetches[0].request.topics[0].topic_id.isZero());
    ASSERT_EQ(fetches[0].request.topics[0].partitions.size(), 2);
}

TEST(KafkaClientGroupConsumer, WorksWithKafka22)
{
    auto config = consumerConfig();
    config.heartbeat_interval = 1ms;
    /// Not on the wire for a broker this old.
    config.client_rack = "rack-1";
    Rig rig(config, kafka22Brokers());
    rig.brokers.topics["t"] = {1, 1};
    rig.brokers.log_start_offsets[{"t", 0}] = 5;

    JoinGroupResponse member_id_required;
    member_id_required.error_code = BrokerError::MEMBER_ID_REQUIRED;
    member_id_required.member_id = "member-1";
    rig.brokers.reply<JoinGroupRequest>(member_id_required);
    rig.brokers.replyWith<JoinGroupRequest>([](const JoinGroupRequest & request)
    {
        JoinGroupResponse response;
        response.generation_id = 1;
        response.protocol_name = request.protocols.at(0).name;
        response.leader = "member-1";
        response.member_id = "member-1";
        JoinGroupMember self;
        self.member_id = "member-1";
        self.metadata = request.protocols.at(0).metadata;
        response.members = {self};
        return response;
    });
    rig.brokers.replyWith<SyncGroupRequest>([](const SyncGroupRequest & request)
    {
        SyncGroupResponse response;
        response.assignment = request.assignments.at(0).assignment;
        return response;
    });
    rig.brokers.replyFetch({fetched("t", 0, 5, {"a"}), fetched("t", 1, 0, {"b"})});

    EXPECT_EQ(rig.poll(), (Strings{"t[0]@5=a", "t[1]@0=b"}));
    EXPECT_EQ(rig.events, (Strings{"assigned t[0] t[1]"}));

    rig.consumer.commit({offsetOf("t", 0, 6), offsetOf("t", 1, 1)}, 1s);
    letAMillisecondPass();
    rig.consumer.heartbeat();
    EXPECT_TRUE(rig.errors.empty());

    /// Every connection negotiates in two steps: `APIVersions` v3 is refused, v0 is answered.
    ASSERT_FALSE(rig.brokers.handshakes.empty());
    ASSERT_EQ(rig.brokers.handshakes.size(), rig.brokers.connectionCount() * 2);
    for (size_t i = 0; i < rig.brokers.handshakes.size(); ++i)
        EXPECT_EQ(rig.brokers.handshakes[i], i % 2 == 0 ? 3 : 0);

    /// The versions are the highest ones the broker has; none of them is flexible.
    EXPECT_EQ(rig.brokers.sent<FindCoordinatorRequest>().at(0).version, 2);
    EXPECT_EQ(rig.brokers.sent<MetadataRequest>().at(0).version, 7);
    EXPECT_EQ(rig.brokers.sent<OffsetFetchRequest>().at(0).version, 5);
    EXPECT_EQ(rig.brokers.sent<ListOffsetsRequest>().at(0).version, 5);

    const auto joins = rig.brokers.sent<JoinGroupRequest>();
    ASSERT_EQ(joins.size(), 2);
    EXPECT_EQ(joins[0].version, 4);
    EXPECT_EQ(joins[1].version, 4);
    EXPECT_EQ(joins[1].request.member_id, "member-1");
    EXPECT_EQ(joins[1].request.rebalance_timeout_ms, 300'000);

    const auto syncs = rig.brokers.sent<SyncGroupRequest>();
    ASSERT_EQ(syncs.size(), 1);
    EXPECT_EQ(syncs[0].version, 2);
    EXPECT_EQ(syncs[0].request.generation_id, 1);
    ASSERT_EQ(syncs[0].request.assignments.size(), 1);
    EXPECT_EQ(
        ConsumerAssignment::decode(syncs[0].request.assignments[0].assignment).partitions,
        (AssignedPartitions{{"t", {0, 1}}}));

    /// The topics are named, not identified; the rack of the client is not on the wire below v11.
    const auto fetches = rig.brokers.sent<FetchRequest>();
    ASSERT_EQ(fetches.size(), 1);
    EXPECT_EQ(fetches[0].version, 10);
    ASSERT_EQ(fetches[0].request.topics.size(), 1);
    EXPECT_EQ(fetches[0].request.topics[0].name, "t");
    EXPECT_TRUE(fetches[0].request.topics[0].topic_id.isZero());
    ASSERT_EQ(fetches[0].request.topics[0].partitions.size(), 2);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].fetch_offset, 5);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[0].current_leader_epoch, 3);
    EXPECT_EQ(fetches[0].request.topics[0].partitions[1].fetch_offset, 0);
    EXPECT_EQ(fetches[0].request.rack_id, "");

    const auto commits = rig.brokers.sent<OffsetCommitRequest>();
    ASSERT_EQ(commits.size(), 1);
    EXPECT_EQ(commits[0].version, 6);
    EXPECT_EQ(commits[0].request.generation_id_or_member_epoch, 1);
    EXPECT_EQ(commits[0].request.member_id, "member-1");
    EXPECT_EQ(commits[0].request.group_instance_id, std::nullopt);
    EXPECT_EQ(rig.brokers.committed.at({"t", 0}), 6);
    EXPECT_EQ(rig.brokers.committed.at({"t", 1}), 1);

    const auto heartbeats = rig.brokers.sent<HeartbeatRequest>();
    ASSERT_EQ(heartbeats.size(), 1);
    EXPECT_EQ(heartbeats[0].version, 2);
    EXPECT_EQ(heartbeats[0].request.generation_id, 1);
    EXPECT_EQ(heartbeats[0].request.member_id, "member-1");

    /// It leaves with the old request, which names a single member.
    rig.consumer.close(1s);
    const auto leaves = rig.brokers.sent<LeaveGroupRequest>();
    ASSERT_EQ(leaves.size(), 1);
    EXPECT_EQ(leaves[0].version, 2);
    EXPECT_EQ(leaves[0].request.group_id, "g");
    EXPECT_EQ(leaves[0].request.member_id, "member-1");
    EXPECT_EQ(rig.events, (Strings{"assigned t[0] t[1]", "revoked t[0] t[1]"}));
}

#if USE_KAFKA

/// The consumer of a table of the `Kafka` engine over the same brokers: what a poll is for the block that
/// the source of the table collects.
TEST(KafkaEngineConsumer, APollThatBringsOnlyAnErrorOfABrokerKeepsWhatTheBlockHasRead)
{
    FakeBrokers brokers(modernBrokers());
    brokers.broker_ids = {1, 2};
    /// The leader of the second partition takes connections and does not answer.
    brokers.topics["t"] = {1, 2};
    brokers.silent_hosts = {"broker-2"};
    brokers.committed[{"t", 0}] = 0;
    brokers.committed[{"t", 1}] = 0;
    expectJoin(brokers, 1, {{"t", {0, 1}}});
    brokers.replyFetch({fetched("t", 0, 0, {"a"})});

    auto silent_connections = [&]
    {
        const auto hosts = brokers.connectedHosts();
        return std::count(hosts.begin(), hosts.end(), "broker-2");
    };

    auto group_config = consumerConfig();
    /// Every poll tries the leader that does not answer again, and reports that it has failed.
    group_config.retry_backoff = 0ms;

    const std::atomic<bool> stopped{false};
    const std::atomic<bool> cancelled{false};
    DB::KafkaConsumer1 consumer(
        getLogger("KafkaEngineConsumerTest"),
        /* max_batch_size = */ 100,
        /* poll_timeout_ = */ 1,
        /* intermediate_commit_ = */ false,
        stopped,
        DB::Names{"t"});
    consumer.createConsumer(clientConfig(), std::move(group_config), 0ms, brokers.factory());
    consumer.subscribe(cancelled);

    /// The message of the first partition, which the source turns into a row of its block.
    ASSERT_TRUE(consumer.consume(cancelled));
    consumer.storeLastReadMessageOffset();
    const auto silent_connections_before = silent_connections();
    ASSERT_GE(silent_connections_before, 1);

    /// The next poll brings no messages, only the error of the leader of the second partition. It is a poll
    /// without messages and nothing else: the client tries that leader again by itself, and the error says
    /// nothing about the row that the block already has. If it made the polled data unusable, the source would
    /// reject the row, and its offset, which is stored, would be committed all the same: the message would be
    /// lost. With one broker of a cluster down it would happen to every block.
    EXPECT_FALSE(consumer.consume(cancelled));
    EXPECT_GT(silent_connections(), silent_connections_before);
    EXPECT_TRUE(consumer.isStalled());
    EXPECT_FALSE(consumer.polledDataUnusable());

    consumer.commit();
    EXPECT_EQ(brokers.committed.at({"t", 0}), 1);
}

#endif
