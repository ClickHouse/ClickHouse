#include <gtest/gtest.h>

#include <Storages/Kafka/Clients/Ops.h>
#include <Storages/Kafka/Clients/PartitionReader.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Fetch.h>
#include <Storages/Kafka/Clients/Protocol/Messages/FindCoordinator.h>
#include <Storages/Kafka/Clients/Protocol/Messages/ListOffsets.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Produce.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>

#include "ScriptedTransport.h"

#include <algorithm>
#include <deque>
#include <functional>
#include <memory>
#include <optional>

using namespace DB::Kafka;
using namespace DB::Kafka::Protocol;
using DB::Kafka::Tests::ScriptedTransport;
using DB::Kafka::Tests::SharedScriptedTransport;
using DB::VectorWithMemoryTracking;

namespace
{

const auto forever = Net::Deadline::never();

String frameResponse(Int32 correlation_id, bool flexible_header, const std::function<void(Writer &)> & body)
{
    return buildFrame([&](Writer & w)
    {
        ResponseHeader{correlation_id}.encode(w, flexible_header);
        body(w);
    });
}

String apiVersionsFrame()
{
    APIVersionsResponse response;
    response.api_keys = {
        {toWire(APIKey::APIVersions), 0, 4},
        {toWire(APIKey::Metadata), 0, 13},
        {toWire(APIKey::Fetch), 4, 17},
        {toWire(APIKey::ListOffsets), 0, 9},
        {toWire(APIKey::Produce), 3, 12},
        {toWire(APIKey::FindCoordinator), 0, 6},
        {toWire(APIKey::OffsetCommit), 2, 9},
        {toWire(APIKey::OffsetFetch), 1, 9},
    };
    return frameResponse(1, false, [&](Writer & w) { response.encode(w, 3); });
}

TopicID topicID()
{
    TopicID id;
    id.data[15] = 0xAB;
    return id;
}

MetadataResponse metadataResponse(Int32 leader_id, size_t partition_count = 1)
{
    MetadataResponse response;
    response.brokers = {{1, "host-one", 11111, std::nullopt}, {2, "host-two", 22222, std::nullopt}};
    response.cluster_id = "cid";
    response.controller_id = 1;
    MetadataTopic topic;
    topic.name = "t";
    topic.topic_id = topicID();
    for (size_t i = 0; i < partition_count; ++i)
    {
        MetadataPartition partition;
        partition.partition_index = static_cast<Int32>(i);
        partition.leader_id = leader_id;
        partition.leader_epoch = 5;
        partition.replica_nodes = {1, 2};
        partition.isr_nodes = {1, 2};
        topic.partitions.push_back(partition);
    }
    response.topics = {topic};
    return response;
}

String fetchFrame(
    Int32 correlation_id,
    Int16 partition_error,
    Int64 base_offset,
    const std::vector<String> & values,
    Int32 preferred_read_replica = -1)
{
    FetchResponse response;
    FetchPartitionResponse partition;
    partition.partition_index = 0;
    partition.error_code = partition_error;
    partition.preferred_read_replica = preferred_read_replica;
    partition.high_watermark = base_offset + static_cast<Int64>(values.size());
    partition.log_start_offset = 0;
    /// `records` is a view — the blob must outlive the encode below.
    String blob;
    if (partition_error == 0 && !values.empty())
    {
        DB::VectorWithMemoryTracking<BatchRecord> records;
        for (size_t i = 0; i < values.size(); ++i)
        {
            BatchRecord record;
            record.offset_delta = static_cast<Int32>(i);
            record.timestamp_delta = static_cast<Int64>(i);
            record.value = RecordBytes(values[i]);
            records.push_back(std::move(record));
        }
        auto batch = RecordBatch::make(base_offset, std::move(records));
        batch.first_timestamp = 1'000;
        batch.max_timestamp = 1'000 + static_cast<Int64>(values.size()) - 1;
        blob = encodeBatches({batch});
    }
    partition.records = blob;
    FetchTopicResponse topic;
    topic.topic_id = topicID();
    topic.partitions = {partition};
    response.responses = {topic};
    return frameResponse(correlation_id, true, [&](Writer & w) { response.encode(w, 13); });
}

/// The node 1 is the coordinator of the group `g`, at this host.
String coordinatorFrame(Int32 correlation_id, const String & host)
{
    FindCoordinatorResponse response;
    Coordinator coordinator;
    coordinator.key = "g";
    coordinator.node_id = 1;
    coordinator.host = host;
    coordinator.port = 11111;
    response.coordinators = {coordinator};
    return frameResponse(correlation_id, true, [&](Writer & w) { response.encode(w, 4); });
}

/// Builds a Cluster whose connections consume pre-scripted transports in
/// creation order.
struct Rig
{
    std::shared_ptr<std::deque<std::shared_ptr<ScriptedTransport>>> pending;
    std::vector<std::shared_ptr<ScriptedTransport>> transports;
    Cluster cluster;

    explicit Rig(std::vector<std::vector<String>> scripts, ClientConfig config = makeConfig())
        : pending(std::make_shared<std::deque<std::shared_ptr<ScriptedTransport>>>())
        , cluster(std::move(config), [this] { return next(); })
    {
        for (auto & frames : scripts)
        {
            auto transport = std::make_shared<ScriptedTransport>();
            for (auto & frame : frames)
                transport->script(std::move(frame));
            transports.push_back(transport);
            pending->push_back(std::move(transport));
        }
    }

    static ClientConfig makeConfig()
    {
        ClientConfig config;
        config.bootstrap_brokers = {"bootstrap:9092"};
        return config;
    }

    std::unique_ptr<Net::Transport> next() const
    {
        if (pending->empty())
            throw Exception(ErrorKind::Connection, "Test scripted no further connections");
        auto transport = std::move(pending->front());
        pending->pop_front();
        return std::make_unique<SharedScriptedTransport>(std::move(transport));
    }
};

/// The same for a `Client`, which is what a `PartitionReader` reads through.
struct ClientRig
{
    std::shared_ptr<std::deque<std::shared_ptr<ScriptedTransport>>> pending;
    std::vector<std::shared_ptr<ScriptedTransport>> transports;
    Client client;

    ClientRig(std::vector<std::vector<String>> scripts, ClientConfig config)
        : pending(std::make_shared<std::deque<std::shared_ptr<ScriptedTransport>>>())
        , client(std::move(config), [queue = pending]() -> std::unique_ptr<Net::Transport>
          {
              if (queue->empty())
                  throw Exception(ErrorKind::Connection, "Test scripted no further connections");
              auto transport = std::move(queue->front());
              queue->pop_front();
              return std::make_unique<SharedScriptedTransport>(std::move(transport));
          })
    {
        for (auto & frames : scripts)
        {
            auto transport = std::make_shared<ScriptedTransport>();
            for (auto & frame : frames)
                transport->script(std::move(frame));
            transports.push_back(transport);
            pending->push_back(std::move(transport));
        }
    }
};

/// The fetch requests that were written to a connection, after the handshake.
std::vector<FetchRequest> fetchRequests(const ScriptedTransport & transport)
{
    std::vector<FetchRequest> requests;
    const auto frames = transport.writtenFrames();
    for (size_t i = 1; i < frames.size(); ++i)
    {
        Reader r(frames[i]);
        const auto header = RequestHeader::decode(r, true);
        if (header.api_key == toWire(APIKey::Fetch))
            requests.push_back(FetchRequest::decode(r, header.api_version));
    }
    return requests;
}

}

TEST(KafkaClientCluster, ParseBrokerAddress)
{
    const auto a = parseBrokerAddress("broker.example:19092");
    EXPECT_EQ(a.host, "broker.example");
    EXPECT_EQ(a.port, 19092);
    const auto b = parseBrokerAddress("plain-host");
    EXPECT_EQ(b.host, "plain-host");
    EXPECT_EQ(b.port, 9092);
    EXPECT_THROW(parseBrokerAddress("host:not-a-port"), Exception);
    EXPECT_THROW(parseBrokerAddress(":123"), Exception);
}

TEST(KafkaClientCluster, TheHostOfAnIPv6LiteralIsWithoutTheBrackets)
{
    const auto with_port = parseBrokerAddress("[2001:db8::1]:9093");
    EXPECT_EQ(with_port.host, "2001:db8::1");
    EXPECT_EQ(with_port.port, 9093);
    const auto without_port = parseBrokerAddress("[::1]");
    EXPECT_EQ(without_port.host, "::1");
    EXPECT_EQ(without_port.port, 9092);

    for (const char * entry : {"[2001:db8::1", "[]", "[]:9093", "[::1]9093", "[::1]:", "[::1]:0", "[::1]:port"})
        EXPECT_THROW(parseBrokerAddress(entry), Exception) << entry;
}

TEST(KafkaClientCluster, ABootstrapBrokerGivenAsAnIPv6LiteralIsConnectedByTheAddressAlone)
{
    /// The transport gets the host that names the broker in TLS and in Kerberos, where the brackets do not belong.
    ClientConfig config;
    config.bootstrap_brokers = {"[2001:db8::1]:9093"};
    Rig rig(
        {
            {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        },
        config);

    const auto metadata = Ops::getMetadata(rig.cluster, {"t"}, forever);
    EXPECT_EQ(metadata.topics.size(), 1);
    EXPECT_EQ(rig.transports[0]->connected_host, "2001:db8::1");
    EXPECT_EQ(rig.transports[0]->connected_port, 9093);
}

TEST(KafkaClientCluster, TheLimitOfAResponseIsTheOneOfTheConfiguration)
{
    /// The answer to the handshake is larger than the limit of the configuration.
    ClientConfig config = Rig::makeConfig();
    config.receive_message_max_bytes = 16;
    Rig rig({{apiVersionsFrame()}}, config);
    try
    {
        Ops::getMetadata(rig.cluster, {"t"}, Net::Deadline::after(std::chrono::milliseconds{200}));
        FAIL() << "expected throw";
    }
    catch (const Exception & e)
    {
        EXPECT_TRUE(String(e.message()).contains("receive.message.max.bytes")) << e.message();
    }
}

TEST(KafkaClientCluster, FetchRoutesToThePartitionLeaderAndFlattensRecords)
{
    Rig rig({
        /// bootstrap control connection: handshake + metadata
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        /// leader node 1: handshake + fetch
        {apiVersionsFrame(), fetchFrame(2, 0, 5, {"a", "b"})},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 5;
    const auto result = Ops::fetch(rig.cluster, spec, forever);

    EXPECT_EQ(rig.transports[0]->connected_host, "bootstrap");
    EXPECT_EQ(rig.transports[1]->connected_host, "host-one");
    EXPECT_EQ(rig.transports[1]->connected_port, 11111);

    ASSERT_EQ(result.records.size(), 2);
    EXPECT_EQ(result.records[0].offset, 5);
    EXPECT_EQ(result.records[0].value, RecordBytes{"a"});
    EXPECT_EQ(result.records[0].timestamp_ms, 1'000);
    EXPECT_EQ(result.records[1].offset, 6);
    EXPECT_EQ(result.records[1].value, RecordBytes{"b"});
    EXPECT_EQ(result.next_offset, 7);
    EXPECT_EQ(result.high_watermark, 7);
    EXPECT_FALSE(result.truncated_tail);

    /// The wire request carried the topic id, the leader epoch and the offset.
    const auto frames = rig.transports[1]->writtenFrames();
    ASSERT_EQ(frames.size(), 2);
    Reader r(frames[1]);
    RequestHeader::decode(r, true);
    const auto request = FetchRequest::decode(r, 13);
    ASSERT_EQ(request.topics.size(), 1);
    EXPECT_EQ(request.topics[0].topic_id, topicID());
    EXPECT_EQ(request.topics[0].partitions[0].fetch_offset, 5);
    EXPECT_EQ(request.topics[0].partitions[0].current_leader_epoch, 5);
}

TEST(KafkaClientCluster, FetchRetriesThroughALeaderChange)
{
    Rig rig({
        /// bootstrap: handshake + metadata (leader = node 1)
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        /// node 1: handshake + NOT_LEADER error
        {apiVersionsFrame(), fetchFrame(2, BrokerError::NOT_LEADER_OR_FOLLOWER, 0, {})},
        /// node 2 (control rotation lands here): handshake + refreshed
        /// metadata (leader = node 2) + successful fetch on the pooled conn
        {apiVersionsFrame(),
         frameResponse(2, true, [](Writer & w) { metadataResponse(2).encode(w, 12); }),
         fetchFrame(3, 0, 0, {"x"})},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 0;
    const auto result = Ops::fetch(rig.cluster, spec, Net::Deadline::after(std::chrono::seconds{10}));
    ASSERT_EQ(result.records.size(), 1);
    EXPECT_EQ(result.records[0].value, RecordBytes{"x"});
    EXPECT_EQ(rig.transports[2]->connected_host, "host-two");
}

/// The metadata can give a broker another address under the same id: the broker was started again under another
/// name, or the address belongs to another broker now. What is at the old address answers, and it is not the
/// leader: the connection to it stays clean, and it is not the connection of the broker anymore.
TEST(KafkaClientCluster, AConnectionToTheOldAddressOfABrokerIsNotUsedForTheBroker)
{
    auto moved = metadataResponse(1);
    moved.brokers[0].host = "host-one-moved";

    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        /// The old address of the node 1.
        {apiVersionsFrame(), fetchFrame(2, BrokerError::NOT_LEADER_OR_FOLLOWER, 0, {})},
        /// The node 2 is asked for the metadata: the leader is the node 1 as before, at another address.
        {apiVersionsFrame(), frameResponse(2, true, [&](Writer & w) { moved.encode(w, 12); })},
        /// The new address of the node 1.
        {apiVersionsFrame(), fetchFrame(2, 0, 0, {"x"})},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 0;
    const auto result = Ops::fetch(rig.cluster, spec, Net::Deadline::after(std::chrono::seconds{10}));
    ASSERT_EQ(result.records.size(), 1);
    EXPECT_EQ(result.records[0].value, RecordBytes{"x"});
    EXPECT_EQ(rig.transports[1]->connected_host, "host-one");
    EXPECT_EQ(rig.transports[3]->connected_host, "host-one-moved");
    /// The old address was asked once.
    EXPECT_EQ(fetchRequests(*rig.transports[1]).size(), 1);
    EXPECT_FALSE(rig.transports[1]->isOpen());
}

/// All the brokers that the client knows can get other addresses at once. Nothing is at the old ones, and
/// the configured list of brokers is the only way to find the cluster again.
TEST(KafkaClientCluster, TheConfiguredBrokersAreAskedWhenTheKnownOnesRefuseTheConnection)
{
    auto moved = metadataResponse(1);
    moved.brokers = {{1, "host-one-moved", 11111, std::nullopt}};

    Rig rig({
        /// The configured broker: the metadata, and later the metadata of the cluster at its new address.
        {apiVersionsFrame(),
         frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); }),
         frameResponse(3, true, [&](Writer & w) { moved.encode(w, 12); })},
        /// The two known brokers.
        {},
        {},
    });
    rig.transports[1]->scriptEof();
    rig.transports[2]->scriptEof();

    rig.cluster.refreshMetadata({"t"}, false, false, forever);
    ASSERT_TRUE(rig.cluster.brokerAddress(1));
    EXPECT_EQ(rig.cluster.brokerAddress(1)->host, "host-one");

    rig.cluster.refreshMetadata({"t"}, false, false, forever);
    ASSERT_TRUE(rig.cluster.brokerAddress(1));
    EXPECT_EQ(rig.cluster.brokerAddress(1)->host, "host-one-moved");
    EXPECT_FALSE(rig.cluster.brokerAddress(2));

    /// Both known brokers were asked before the configured one.
    std::vector<String> asked{rig.transports[1]->connected_host, rig.transports[2]->connected_host};
    std::sort(asked.begin(), asked.end());
    EXPECT_EQ(asked, (std::vector<String>{"host-one", "host-two"}));
    EXPECT_TRUE(rig.pending->empty());
}

/// `metadata.recovery.strategy = none` of librdkafka: the configured list of brokers is only for the start.
TEST(KafkaClientCluster, TheConfiguredBrokersAreNotAskedAgainWhenTheConfigurationSaysSo)
{
    auto config = Rig::makeConfig();
    config.rebootstrap = false;
    Rig rig(
        {
            {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
            {},
            {},
        },
        config);
    rig.transports[1]->scriptEof();
    rig.transports[2]->scriptEof();

    rig.cluster.refreshMetadata({"t"}, false, false, forever);

    try
    {
        rig.cluster.refreshMetadata({"t"}, false, false, forever);
        FAIL() << "The metadata was read";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Connection);
    }
    /// The handshake and the first request for the metadata.
    EXPECT_EQ(rig.transports[0]->writtenFrames().size(), 2);
    EXPECT_TRUE(rig.pending->empty());
}

namespace
{

/// A configuration whose validator refuses the addresses in `refused_hosts` and records every address that it is asked about.
ClientConfig configWithValidator(std::shared_ptr<std::vector<String>> asked, std::vector<String> refused_hosts)
{
    auto config = Rig::makeConfig();
    config.connection_validator = [asked, refused = std::move(refused_hosts)](const String & host, UInt16 port)
    {
        asked->push_back(host + ":" + std::to_string(port));
        if (std::ranges::find(refused, host) != refused.end())
            throw Exception(ErrorKind::Config, "The address {}:{} is refused", host, port);
    };
    return config;
}

}

/// The leader of a partition is at an address that comes from a broker. The validator refuses it, and the fetch fails
/// before a connection is made to the address, so nothing is sent to it.
TEST(KafkaClientCluster, ALeaderAtARefusedAddressGetsNoConnection)
{
    auto asked = std::make_shared<std::vector<String>>();
    Rig rig(
        {
            {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
            /// What the leader would answer, if it were connected.
            {apiVersionsFrame(), fetchFrame(2, 0, 5, {"a"})},
        },
        configWithValidator(asked, {"host-one"}));

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 5;
    try
    {
        [[maybe_unused]] const auto result = Ops::fetch(rig.cluster, spec, forever);
        FAIL() << "The fetch went to the refused address";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Config);
    }

    EXPECT_EQ(rig.transports[0]->connected_host, "bootstrap");
    EXPECT_TRUE(rig.transports[1]->connected_host.empty());
    EXPECT_EQ(rig.pending->size(), 1);
    ASSERT_FALSE(asked->empty());
    EXPECT_EQ(asked->front(), "bootstrap:9092");
    EXPECT_NE(std::ranges::find(*asked, "host-one:11111"), asked->end());
}

/// The brokers of the metadata are at refused addresses. The metadata is asked from the configured broker again,
/// as when the brokers of the metadata do not answer, and no connection is made to the refused addresses.
TEST(KafkaClientCluster, TheMetadataIsNotAskedFromBrokersAtRefusedAddresses)
{
    auto asked = std::make_shared<std::vector<String>>();
    Rig rig(
        {
            {apiVersionsFrame(),
             frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); }),
             frameResponse(3, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
            /// What the brokers of the metadata would answer, if they were connected.
            {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
            {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        },
        configWithValidator(asked, {"host-one", "host-two"}));

    rig.cluster.refreshMetadata({"t"}, false, false, forever);
    rig.cluster.refreshMetadata({"t"}, false, false, forever);

    /// The handshake and both requests for the metadata went to the configured broker.
    EXPECT_EQ(rig.transports[0]->writtenFrames().size(), 3);
    EXPECT_TRUE(rig.transports[1]->connected_host.empty());
    EXPECT_TRUE(rig.transports[2]->connected_host.empty());
    EXPECT_EQ(rig.pending->size(), 2);
    EXPECT_NE(std::ranges::find(*asked, "host-one:11111"), asked->end());
    EXPECT_NE(std::ranges::find(*asked, "host-two:22222"), asked->end());
}

/// What is at the old address of a broker can drop the packets instead of refusing the connection. Such
/// a candidate has the time of one connection, and the call goes on to the next one.
TEST(KafkaClientCluster, ABrokerThatDoesNotAnswerDoesNotTakeTheTimeOfTheOtherCandidates)
{
    auto one_broker = metadataResponse(1);
    one_broker.brokers = {{1, "host-one", 11111, std::nullopt}};
    auto moved = one_broker;
    moved.brokers[0].host = "host-one-moved";

    Rig rig({
        /// The configured broker: the metadata, and later the metadata of the cluster at its new address.
        {apiVersionsFrame(),
         frameResponse(2, true, [&](Writer & w) { one_broker.encode(w, 12); }),
         frameResponse(3, true, [&](Writer & w) { moved.encode(w, 12); })},
        /// The known broker does not answer.
        {},
    });

    rig.cluster.refreshMetadata({"t"}, false, false, forever);
    rig.cluster.refreshMetadata({"t"}, false, false, forever);

    EXPECT_EQ(rig.transports[1]->connected_host, "host-one");
    /// It had the time of a connection, and not all the time of the call.
    ASSERT_EQ(rig.transports[1]->waits.size(), 1u);
    EXPECT_GT(rig.transports[1]->waits[0], std::chrono::milliseconds::zero());
    EXPECT_LE(rig.transports[1]->waits[0], Rig::makeConfig().connect_timeout);
    ASSERT_TRUE(rig.cluster.brokerAddress(1));
    EXPECT_EQ(rig.cluster.brokerAddress(1)->host, "host-one-moved");
    EXPECT_TRUE(rig.pending->empty());
}

/// A broker that did not answer is not asked first in its turn of the circle again: the next calls do not
/// wait for it while another broker answers.
TEST(KafkaClientCluster, ABrokerThatDidNotAnswerIsAskedAfterTheOthers)
{
    const auto metadata = [](Int32 correlation_id)
    {
        return frameResponse(correlation_id, true, [](Writer & w) { metadataResponse(1).encode(w, 12); });
    };

    Rig rig({
        {apiVersionsFrame(), metadata(2)},
        /// The broker that the second call starts with does not answer.
        {},
        /// The other one answers that call and the two calls after it.
        {apiVersionsFrame(), metadata(2), metadata(3), metadata(4)},
        /// Nobody asks the first one again: in a circle it would be the first broker of the fourth call.
        {},
    });

    for (size_t i = 0; i < 4; ++i)
        rig.cluster.refreshMetadata({"t"}, false, false, forever);

    EXPECT_NE(rig.transports[1]->connected_host, rig.transports[2]->connected_host);
    EXPECT_EQ(rig.transports[2]->writtenFrames().size(), 4u);
    EXPECT_EQ(rig.pending->size(), 1u);
}

/// An address of the configuration that is the address of a known broker is the same candidate: it is not
/// asked once more after the broker.
TEST(KafkaClientCluster, AConfiguredBrokerThatIsAKnownOneIsAskedOnce)
{
    auto one_broker = metadataResponse(1);
    one_broker.brokers = {{1, "bootstrap", 9092, std::nullopt}};

    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [&](Writer & w) { one_broker.encode(w, 12); })},
        /// The broker refuses the connection.
        {},
        {},
    });
    rig.transports[1]->scriptEof();

    rig.cluster.refreshMetadata({"t"}, false, false, forever);
    try
    {
        rig.cluster.refreshMetadata({"t"}, false, false, forever);
        FAIL() << "The metadata was read";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Connection);
    }
    EXPECT_EQ(rig.transports[1]->connected_host, "bootstrap");
    /// Neither the connection of the first metadata nor a new one.
    EXPECT_EQ(rig.transports[0]->writtenFrames().size(), 2u);
    EXPECT_EQ(rig.pending->size(), 1u);
}


namespace
{

/// A known broker and a configured one that do not answer, and the calls that have the time for one
/// candidate only: what `acquireControl` remembers from one call to another.
struct RigOfSilentCandidates : Rig
{
    explicit RigOfSilentCandidates(
        size_t silent_candidates,
        std::chrono::milliseconds time_of_a_call_ = std::chrono::milliseconds{150},
        std::chrono::milliseconds connect_timeout = makeConfig().connect_timeout)
        : Rig(scripts(silent_candidates), config(connect_timeout))
        , time_of_a_call(time_of_a_call_)
    {
        for (size_t i = 1; i < transports.size(); ++i)
            transports[i]->wait_for_silent_broker = true;
        cluster.refreshMetadata({"t"}, false, false, forever);
    }

    static std::vector<std::vector<String>> scripts(size_t silent_candidates)
    {
        auto one_broker = metadataResponse(1);
        one_broker.brokers = {{1, "host-one", 11111, std::nullopt}};

        std::vector<std::vector<String>> scripts;
        scripts.push_back({apiVersionsFrame(), frameResponse(2, true, [&](Writer & w) { one_broker.encode(w, 12); })});
        scripts.resize(1 + silent_candidates);
        return scripts;
    }

    /// No connection is kept: every candidate that is asked is the next connection of the test.
    static ClientConfig config(std::chrono::milliseconds connect_timeout)
    {
        auto config = makeConfig();
        config.max_connections_per_broker = 0;
        config.connect_timeout = connect_timeout;
        return config;
    }

    /// By default a call has the time for one candidate only.
    std::chrono::milliseconds time_of_a_call;

    void ask() { cluster.refreshMetadata({"t"}, false, false, Net::Deadline::after(time_of_a_call)); }

    /// Asks so many times, one call after another, and returns the hosts that were asked by all the calls
    /// of the test. Nothing when the test was stalled: a call whose time is over before its candidate is
    /// asked does not mark the candidate, and the order is another one.
    std::optional<std::vector<String>> askedHosts(size_t calls)
    {
        for (size_t i = 0; i < calls; ++i)
        {
            try
            {
                ask();
                ADD_FAILURE() << "The metadata was read";
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.getKind(), ErrorKind::Timeout);
            }
        }

        std::vector<String> hosts;
        for (size_t i = 1; i < transports.size() && !transports[i]->connected_host.empty(); ++i)
        {
            const auto & waits = transports[i]->waits;
            if (waits.empty() || waits.front() <= std::chrono::milliseconds::zero())
                return {};
            hosts.push_back(transports[i]->connected_host);
        }
        return hosts;
    }
};

}

/// When no candidate answers, each of them has its turn, also in the calls that have the time for one
/// candidate only: the configured broker is not left behind the known one, and the known one is asked again
/// after the configured one did not answer either.
TEST(KafkaClientCluster, TheCandidatesThatDoNotAnswerAreAskedInTurns)
{
    RigOfSilentCandidates rig(4);

    const auto hosts = rig.askedHosts(4);
    if (!hosts)
        GTEST_SKIP() << "The test was stalled";
    EXPECT_EQ(*hosts, (std::vector<String>{"host-one", "bootstrap", "host-one", "bootstrap"}));
    EXPECT_TRUE(rig.pending->empty());
}

/// Two callers that ask at the same time start with the same candidate, and both of them find that it does
/// not answer. It is one candidate that did not answer, and not two steps of a turn: the calls after that
/// start with the other candidate.
TEST(KafkaClientCluster, TwoCallersAtOnceDoNotMakeEachOtherSkipACandidate)
{
    RigOfSilentCandidates rig(4);

    /// The second caller asks while the first one waits for the broker.
    bool the_second_caller_timed_out = false;
    rig.transports[1]->on_wait = [&]
    {
        try
        {
            rig.ask();
        }
        catch (const Exception & e)
        {
            the_second_caller_timed_out = e.getKind() == ErrorKind::Timeout;
        }
    };

    const auto hosts = rig.askedHosts(3);
    EXPECT_TRUE(the_second_caller_timed_out);
    if (!hosts)
        GTEST_SKIP() << "The test was stalled";
    EXPECT_EQ(*hosts, (std::vector<String>{"host-one", "host-one", "bootstrap", "host-one"}));
    EXPECT_TRUE(rig.pending->empty());
}

/// The time of a call is a little longer than the time of a setup: the second candidate of a call gets what
/// the first one has left. It did not have its time, so it is not put after the first one for the next
/// call: it would get what is left again and again, and a broker that is slower than that would never be
/// connected.
TEST(KafkaClientCluster, ACandidateThatGotWhatWasLeftOfTheTimeIsAskedFirstByTheNextCall)
{
    RigOfSilentCandidates rig(6, std::chrono::milliseconds{300}, std::chrono::milliseconds{200});

    const auto hosts = rig.askedHosts(3);
    if (!hosts)
        GTEST_SKIP() << "The test was stalled";
    EXPECT_EQ(*hosts, (std::vector<String>{"host-one", "bootstrap", "bootstrap", "host-one", "host-one", "bootstrap"}));
    EXPECT_TRUE(rig.pending->empty());
}

/// A broker that did not answer a request for the metadata gives a connection to someone else later, to
/// a producer or to a reader. It answers again, and it has its turn of the circle again.
TEST(KafkaClientCluster, ABrokerThatGivesAConnectionAgainIsAskedInItsTurnAgain)
{
    auto one_broker = metadataResponse(1);
    one_broker.brokers = {{1, "host-one", 11111, std::nullopt}};
    const auto metadata = [&](Int32 correlation_id)
    {
        return frameResponse(correlation_id, true, [&](Writer & w) { one_broker.encode(w, 12); });
    };

    Rig rig({
        /// The configured broker answers the first call, and the second one after the known broker.
        {apiVersionsFrame(), metadata(2), metadata(3)},
        /// The known broker does not answer the second call.
        {},
        /// And it answers later: a connection for the data, through which the third call asks.
        {apiVersionsFrame(), metadata(2)},
    });

    rig.cluster.refreshMetadata({"t"}, false, false, forever);
    rig.cluster.refreshMetadata({"t"}, false, false, forever);
    EXPECT_EQ(rig.transports[1]->connected_host, "host-one");
    {
        auto lease = rig.cluster.acquire(1, BrokerAddress{"host-one", 11111}, forever);
    }
    rig.cluster.refreshMetadata({"t"}, false, false, forever);

    EXPECT_EQ(rig.transports[2]->connected_host, "host-one");
    EXPECT_EQ(rig.transports[2]->writtenFrames().size(), 2u);
    EXPECT_EQ(rig.transports[0]->writtenFrames().size(), 3u);
    EXPECT_TRUE(rig.pending->empty());
}

/// The circle is of the brokers that answer. With the one that does not answer in it, the broker after it
/// would be asked first twice as often as the others.
TEST(KafkaClientCluster, TheBrokersThatAnswerAreAskedInACircleWithoutTheOneThatDoesNot)
{
    auto three_brokers = metadataResponse(1);
    three_brokers.brokers.push_back({3, "host-three", 33333, std::nullopt});
    const auto metadata = [&](Int32 correlation_id)
    {
        return frameResponse(correlation_id, true, [&](Writer & w) { three_brokers.encode(w, 12); });
    };

    Rig rig({
        {apiVersionsFrame(), metadata(2)},
        /// The second call starts with the broker 2, which does not answer.
        {},
        /// The broker 3 answers that call, and the broker 1 the next one: three calls for each of the two.
        {apiVersionsFrame(), metadata(2), metadata(3), metadata(4)},
        {apiVersionsFrame(), metadata(2), metadata(3), metadata(4)},
    });

    for (size_t i = 0; i < 7; ++i)
        rig.cluster.refreshMetadata({"t"}, false, false, forever);

    EXPECT_EQ(rig.transports[1]->connected_host, "host-two");
    EXPECT_EQ(rig.transports[2]->connected_host, "host-three");
    EXPECT_EQ(rig.transports[3]->connected_host, "host-one");
    EXPECT_EQ(rig.transports[2]->writtenFrames().size(), 4u);
    EXPECT_EQ(rig.transports[3]->writtenFrames().size(), 4u);
    EXPECT_TRUE(rig.pending->empty());
}

/// A call that has waited for a candidate ends with a timeout, also when its time is not over and the last
/// candidate has refused the connection: whoever called has to know that the time was spent.
TEST(KafkaClientCluster, ACallThatHasWaitedForACandidateEndsWithATimeout)
{
    auto one_broker = metadataResponse(1);
    one_broker.brokers = {{1, "host-one", 11111, std::nullopt}};
    auto config = Rig::makeConfig();
    config.max_connections_per_broker = 0;

    Rig rig(
        {
            {apiVersionsFrame(), frameResponse(2, true, [&](Writer & w) { one_broker.encode(w, 12); })},
            /// The known broker does not answer.
            {},
            /// The configured one refuses the connection.
            {},
        },
        config);
    rig.transports[2]->scriptEof();

    rig.cluster.refreshMetadata({"t"}, false, false, forever);
    try
    {
        rig.cluster.refreshMetadata({"t"}, false, false, forever);
        FAIL() << "The metadata was read";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Timeout);
    }
    EXPECT_EQ(rig.transports[1]->connected_host, "host-one");
    EXPECT_EQ(rig.transports[2]->connected_host, "bootstrap");
    EXPECT_TRUE(rig.pending->empty());
}

/// A broker has one address at a time, the one that was learned last. The coordinator of a group was looked up
/// before the metadata gave its broker another address: the coordinator is asked at the new one. With the old
/// address for the coordinator and the new one for the rest, each of the two would take the connections of
/// the broker away from the other.
TEST(KafkaClientCluster, TheCoordinatorIsAskedAtTheAddressThatTheMetadataHasForItsBroker)
{
    auto moved = metadataResponse(1);
    moved.brokers[0].host = "host-one-moved";

    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        /// The node 2 is asked for the coordinator: it is the node 1.
        {apiVersionsFrame(), coordinatorFrame(2, "host-one")},
        /// The node 1 at its old address: the coordinator, and then it is asked for the metadata.
        {apiVersionsFrame(), frameResponse(2, true, [&](Writer & w) { moved.encode(w, 12); })},
        /// The node 1 at its new address.
        {apiVersionsFrame()},
    });

    rig.cluster.refreshMetadata({"t"}, false, false, forever);
    {
        auto lease = rig.cluster.acquireCoordinator("g", forever);
        EXPECT_EQ(lease->getHost(), "host-one");
    }
    rig.cluster.refreshMetadata({"t"}, false, false, forever);
    ASSERT_TRUE(rig.cluster.brokerAddress(1));
    ASSERT_EQ(rig.cluster.brokerAddress(1)->host, "host-one-moved");
    {
        auto lease = rig.cluster.acquireCoordinator("g", forever);
        EXPECT_EQ(lease->getHost(), "host-one-moved");
    }
    EXPECT_EQ(rig.transports[2]->connected_host, "host-one");
    EXPECT_FALSE(rig.transports[2]->isOpen());
    EXPECT_EQ(rig.transports[3]->connected_host, "host-one-moved");
    EXPECT_TRUE(rig.pending->empty());
}

/// And the other way around: the lookup of a coordinator is newer than the metadata, and it has another address
/// for the broker. The leaders of the partitions are asked at that address too.
TEST(KafkaClientCluster, TheAddressOfACoordinatorIsTheAddressOfItsBroker)
{
    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        {apiVersionsFrame(), coordinatorFrame(2, "host-one-moved")},
        {apiVersionsFrame()},
    });

    rig.cluster.refreshMetadata({"t"}, false, false, forever);
    EXPECT_EQ(rig.cluster.leaderFor({"t", 0}, forever).address.host, "host-one");
    {
        auto lease = rig.cluster.acquireCoordinator("g", forever);
        EXPECT_EQ(lease->getHost(), "host-one-moved");
    }
    ASSERT_TRUE(rig.cluster.brokerAddress(1));
    EXPECT_EQ(rig.cluster.brokerAddress(1)->host, "host-one-moved");
    EXPECT_EQ(rig.cluster.leaderFor({"t", 0}, forever).address.host, "host-one-moved");
    EXPECT_TRUE(rig.pending->empty());
}

/// A leader whose log directory has failed answers with a storage error until another replica
/// takes the leadership over.
TEST(KafkaClientCluster, FetchRetriesAfterAStorageErrorOfTheLeader)
{
    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        {apiVersionsFrame(), fetchFrame(2, BrokerError::KAFKA_STORAGE_ERROR, 0, {})},
        /// The metadata that is read again names the node 2 as the leader.
        {apiVersionsFrame(),
         frameResponse(2, true, [](Writer & w) { metadataResponse(2).encode(w, 12); }),
         fetchFrame(3, 0, 0, {"x"})},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 0;
    const auto result = Ops::fetch(rig.cluster, spec, Net::Deadline::after(std::chrono::seconds{10}));
    ASSERT_EQ(result.records.size(), 1);
    EXPECT_EQ(result.records[0].value, RecordBytes{"x"});
    EXPECT_EQ(rig.transports[2]->connected_host, "host-two");
}

TEST(KafkaClientCluster, MetadataIsCachedWithinMetadataMaxAge)
{
    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
    });

    const auto first = Ops::getMetadata(rig.cluster, {"t"}, forever);
    ASSERT_EQ(first.topics.size(), 1);
    EXPECT_EQ(first.topics[0].partitions.size(), 1);
    EXPECT_EQ(first.brokers.size(), 2);
    EXPECT_EQ(first.cluster_id, std::optional<String>{"cid"});

    /// Second call is served from cache — any wire request would hit the
    /// "no further connections" / "no more data" guards.
    const auto second = Ops::getMetadata(rig.cluster, {"t"}, forever);
    EXPECT_EQ(second.topics.size(), 1);
}

TEST(KafkaClientCluster, EnsureTopicPollsUntilPartitionsAppear)
{
    Rig rig({
        /// First refresh goes through the bootstrap address and returns an
        /// auto-created topic with zero partitions.
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1, 0).encode(w, 12); })},
        /// The broker list is known now, so the second refresh prefers a real
        /// broker connection (round-robin lands on node 2).
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1, 2).encode(w, 12); })},
    });

    Ops::ensureTopic(rig.cluster, "t", Net::Deadline::after(std::chrono::seconds{5}));
    EXPECT_EQ(rig.transports[1]->connected_host, "host-two");

    /// Both metadata requests asked for auto-creation.
    for (const auto & transport : rig.transports)
    {
        const auto frames = transport->writtenFrames();
        ASSERT_EQ(frames.size(), 2);
        Reader r(frames[1]);
        RequestHeader::decode(r, true);
        EXPECT_TRUE(MetadataRequest::decode(r, 12).allow_auto_topic_creation);
    }
}

TEST(KafkaClientCluster, ListOffsetResolvesOnTheLeader)
{
    ListOffsetsResponse response;
    response.topics = {{"t", {{0, 0, -1, 42, 5}}}};
    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        {apiVersionsFrame(), frameResponse(2, true, [&](Writer & w) { response.encode(w, 7); })},
    });

    const auto offset = Ops::listOffset(rig.cluster, {"t", 0}, OffsetSpec::latest(), forever);
    EXPECT_EQ(offset, 42);

    const auto frames = rig.transports[1]->writtenFrames();
    Reader r(frames[1]);
    RequestHeader::decode(r, true);
    const auto request = ListOffsetsRequest::decode(r, 7);
    EXPECT_EQ(request.topics[0].partitions[0].timestamp, -1);
}

TEST(KafkaClientCluster, FetchRoutesByTopicNameAgainstPre31Brokers)
{
    /// Kafka 2.4-era ranges: Metadata max 9 (no topic UUIDs), Fetch max 11
    /// (non-flexible, name-routed), Produce max 8.
    APIVersionsResponse old_broker;
    old_broker.api_keys = {
        {toWire(APIKey::APIVersions), 0, 3},
        {toWire(APIKey::Metadata), 0, 9},
        {toWire(APIKey::Fetch), 4, 11},
        {toWire(APIKey::ListOffsets), 0, 5},
        {toWire(APIKey::Produce), 3, 8},
    };
    const String old_api_versions = frameResponse(1, false, [&](Writer & w) { old_broker.encode(w, 3); });

    /// Metadata negotiates v9; the scripted response must match.
    auto md = metadataResponse(1);
    md.topics[0].topic_id = TopicID{}; // not on the wire below v10 anyway

    /// Fetch negotiates v11: name-routed, response header v0 (non-flexible).
    FetchResponse fetch_response;
    FetchPartitionResponse presp;
    presp.partition_index = 0;
    presp.error_code = 0;
    presp.high_watermark = 1;
    presp.log_start_offset = 0;
    BatchRecord record;
    record.value = RecordBytes{"old-broker"};
    const String blob = encodeBatches({RecordBatch::make(0, {record})}); // outlives the view
    presp.records = blob;
    FetchTopicResponse topic_response;
    topic_response.name = "t";
    topic_response.partitions = {presp};
    fetch_response.responses = {topic_response};

    Rig rig({
        {old_api_versions, frameResponse(2, true, [&](Writer & w) { md.encode(w, 9); })},
        {frameResponse(1, false, [&](Writer & w) { old_broker.encode(w, 3); }),
         frameResponse(2, false, [&](Writer & w) { fetch_response.encode(w, 11); })},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 0;
    const auto result = Ops::fetch(rig.cluster, spec, forever);
    ASSERT_EQ(result.records.size(), 1);
    EXPECT_EQ(result.records[0].value, RecordBytes{"old-broker"});

    /// The wire request is a v11 non-flexible Fetch addressed by name.
    const auto frames = rig.transports[1]->writtenFrames();
    ASSERT_EQ(frames.size(), 2);
    Reader r(frames[1]);
    const auto header = RequestHeader::decode(r, false);
    EXPECT_EQ(header.api_version, 11);
    const auto request = FetchRequest::decode(r, 11);
    ASSERT_EQ(request.topics.size(), 1);
    EXPECT_EQ(request.topics[0].name, "t");
    EXPECT_TRUE(request.topics[0].topic_id.isZero());
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientCluster, FetchRoutesByTopicNameWhenTheMetadataHasNoTopicId)
{
    /// The broker speaks `Fetch` v13, which tells a topic by its id, and the metadata has no id of the topic:
    /// a cluster that is upgraded, with `inter.broker.protocol.version` still below 2.8.
    auto md = metadataResponse(1);
    md.topics[0].topic_id = TopicID{};

    FetchResponse fetch_response;
    FetchPartitionResponse presp;
    presp.partition_index = 0;
    presp.error_code = 0;
    presp.high_watermark = 1;
    presp.log_start_offset = 0;
    BatchRecord record;
    record.value = RecordBytes{"by-name"};
    const String blob = encodeBatches({RecordBatch::make(0, {record})}); // outlives the view
    presp.records = blob;
    FetchTopicResponse topic_response;
    topic_response.name = "t";
    topic_response.partitions = {presp};
    fetch_response.responses = {topic_response};

    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [&](Writer & w) { md.encode(w, 12); })},
        {apiVersionsFrame(), frameResponse(2, true, [&](Writer & w) { fetch_response.encode(w, 12); })},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 0;
    const auto result = Ops::fetch(rig.cluster, spec, forever);
    ASSERT_EQ(result.records.size(), 1);
    EXPECT_EQ(result.records[0].value, RecordBytes{"by-name"});

    /// The request is of v12, the last version with the names.
    const auto frames = rig.transports[1]->writtenFrames();
    ASSERT_EQ(frames.size(), 2);
    Reader r(frames[1]);
    const auto header = RequestHeader::decode(r, true);
    EXPECT_EQ(header.api_version, 12);
    const auto request = FetchRequest::decode(r, 12);
    ASSERT_EQ(request.topics.size(), 1);
    EXPECT_EQ(request.topics[0].name, "t");
    EXPECT_TRUE(request.topics[0].topic_id.isZero());
    EXPECT_TRUE(r.empty());
}

TEST(KafkaClientCluster, ProduceEncodesOneBatchAndReturnsTheAssignedBaseOffset)
{
    ProduceResponse scripted;
    ProducePartitionResponse presp;
    presp.index = 0;
    presp.base_offset = 17;
    presp.log_append_time_ms = -1;
    scripted.responses = {{"t", {presp}}};

    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        {apiVersionsFrame(), frameResponse(2, true, [&](Writer & w) { scripted.encode(w, 9); })},
    });

    Client::ProduceSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    Record first;
    first.key = RecordBytes{"k"};
    first.value = RecordBytes{"v0"};
    first.timestamp_ms = 1'000;
    Record second;
    second.value = RecordBytes{"v1"};
    second.timestamp_ms = 1'250;
    second.headers = {{"h", RecordBytes{"x"}}};
    spec.records = {first, second};

    const auto result = Ops::produce(rig.cluster, spec, forever);
    EXPECT_EQ(result.base_offset, 17);

    /// The wire request holds one well-formed uncompressed batch.
    const auto frames = rig.transports[1]->writtenFrames();
    ASSERT_EQ(frames.size(), 2);
    Reader r(frames[1]);
    RequestHeader::decode(r, true);
    const auto request = ProduceRequest::decode(r, 9);
    EXPECT_EQ(request.acks, -1);
    ASSERT_EQ(request.topic_data.size(), 1);
    const auto decoded = decodeBatches(*request.topic_data[0].partition_data[0].records);
    ASSERT_EQ(decoded.batches.size(), 1);
    const auto & batch = decoded.batches[0];
    EXPECT_EQ(batch.first_timestamp, 1'000);
    EXPECT_EQ(batch.max_timestamp, 1'250);
    ASSERT_EQ(batch.records.size(), 2);
    EXPECT_EQ(batch.records[0].key, RecordBytes{"k"});
    EXPECT_EQ(batch.records[1].timestamp_delta, 250);
    EXPECT_EQ(batch.records[1].headers.size(), 1);
}

TEST(KafkaClientCluster, ProduceWithAcksZeroWritesTheFrameAndNeverReads)
{
    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        /// Leader transport scripted with NO responses beyond the handshake:
        /// any read attempt would throw "no more data".
        {apiVersionsFrame()},
    });

    Client::ProduceSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.acks = 0;
    Record record;
    record.value = RecordBytes{"fire-and-forget"};
    spec.records = {record};

    const auto result = Ops::produce(rig.cluster, spec, forever);
    EXPECT_EQ(result.base_offset, -1);
    EXPECT_EQ(rig.transports[1]->writtenFrames().size(), 2);
}

TEST(KafkaClientCluster, ProduceValidatesItsInput)
{
    Rig rig({});
    Client::ProduceSpec spec;
    spec.topic = "t";
    EXPECT_THROW(Ops::produce(rig.cluster, spec, forever), Exception); // no records
    Record record;
    record.value = RecordBytes{"v"};
    spec.records = {record};
    spec.acks = 2;
    EXPECT_THROW(Ops::produce(rig.cluster, spec, forever), Exception); // bad acks
}

TEST(KafkaClientCluster, ConnectionsArePooledAndReusedPerBroker)
{
    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        {apiVersionsFrame(), fetchFrame(2, 0, 0, {"a"}), fetchFrame(3, 0, 1, {"b"})},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 0;
    const auto first = Ops::fetch(rig.cluster, spec, forever);
    spec.offset = first.next_offset;
    const auto second = Ops::fetch(rig.cluster, spec, forever);
    EXPECT_EQ(second.records[0].offset, 1);
    /// Only two connections were ever created (bootstrap + leader).
    EXPECT_TRUE(rig.pending->empty());
}

TEST(KafkaClientCluster, MetadataLeaderAndCoordinatorResolveAgainstAKafka22Broker)
{
    /// Apache Kafka 2.2 (`cp-kafka:5.2.0`): APIVersions v3 is rejected in the
    /// v0 layout and retried as v0; Metadata v7 and FindCoordinator v2 are
    /// non-flexible (request header v1, response header v0), there are no
    /// topic ids, and the coordinator response does not echo the group.
    APIVersionsResponse rejection;
    rejection.error_code = BrokerError::UNSUPPORTED_VERSION;
    APIVersionsResponse kafka_2_2;
    kafka_2_2.api_keys = {
        {toWire(APIKey::Metadata), 0, 7},
        {toWire(APIKey::FindCoordinator), 0, 2},
        {toWire(APIKey::APIVersions), 0, 2},
    };
    const String rejection_frame = frameResponse(1, false, [&](Writer & w) { rejection.encode(w, 0); });
    const String versions_frame = frameResponse(2, false, [&](Writer & w) { kafka_2_2.encode(w, 0); });

    auto md = metadataResponse(2);
    md.topics[0].topic_id = TopicID{}; // not on the wire below v10

    FindCoordinatorResponse coordinator_response;
    Coordinator coordinator;
    coordinator.node_id = 1;
    coordinator.host = "host-one";
    coordinator.port = 11111;
    coordinator_response.coordinators = {coordinator};

    Rig rig({
        /// Bootstrap connection: handshake (two round trips), then Metadata.
        {rejection_frame, versions_frame, frameResponse(3, false, [&](Writer & w) { md.encode(w, 7); })},
        /// Control connection to a real broker (round-robin lands on node 2): FindCoordinator.
        {rejection_frame, versions_frame, frameResponse(3, false, [&](Writer & w) { coordinator_response.encode(w, 2); })},
        /// Connection to the coordinator (node 1).
        {rejection_frame, versions_frame},
    });

    const auto metadata = Ops::getMetadata(rig.cluster, {"t"}, forever);
    ASSERT_EQ(metadata.topics.size(), 1);
    EXPECT_EQ(metadata.brokers.size(), 2);
    EXPECT_TRUE(metadata.topics[0].topic_id.isZero());
    ASSERT_EQ(metadata.topics[0].partitions.size(), 1);
    EXPECT_EQ(metadata.topics[0].partitions[0].leader_id, 2);
    EXPECT_EQ(metadata.topics[0].partitions[0].leader_epoch, 5);

    /// The Metadata request went out as v7 with the non-flexible header.
    {
        const auto frames = rig.transports[0]->writtenFrames();
        ASSERT_EQ(frames.size(), 3);
        Reader r(frames[2]);
        const auto header = RequestHeader::decode(r, false);
        EXPECT_EQ(header.api_key, toWire(APIKey::Metadata));
        EXPECT_EQ(header.api_version, 7);
        const auto request = MetadataRequest::decode(r, 7);
        ASSERT_TRUE(request.topics.has_value());
        ASSERT_EQ(request.topics->size(), 1);
        EXPECT_EQ((*request.topics)[0].name, std::optional<String>{"t"});
        EXPECT_FALSE(request.allow_auto_topic_creation);
        EXPECT_TRUE(r.empty());
    }

    /// Leader routing works without topic ids.
    const auto leader = rig.cluster.leaderFor({"t", 0}, forever);
    EXPECT_EQ(leader.node_id, 2);
    EXPECT_EQ(leader.leader_epoch, 5);
    EXPECT_TRUE(leader.topic_id.isZero());
    EXPECT_EQ(leader.address.host, "host-two");
    EXPECT_EQ(leader.address.port, 22222);

    {
        auto lease = rig.cluster.acquireCoordinator("g", forever);
        EXPECT_EQ(lease->getHost(), "host-one");
        EXPECT_EQ(lease->getPort(), 11111);
    }
    EXPECT_TRUE(rig.pending->empty());

    /// The FindCoordinator request went out as v2: a classic string key and the key type.
    {
        const auto frames = rig.transports[1]->writtenFrames();
        ASSERT_EQ(frames.size(), 3);
        Reader r(frames[2]);
        const auto header = RequestHeader::decode(r, false);
        EXPECT_EQ(header.api_key, toWire(APIKey::FindCoordinator));
        EXPECT_EQ(header.api_version, 2);
        const auto request = FindCoordinatorRequest::decode(r, 2);
        EXPECT_EQ(request.coordinator_keys, (VectorWithMemoryTracking<String>{"g"}));
        EXPECT_EQ(request.key_type, coordinator_type_group);
        EXPECT_TRUE(r.empty());
    }

    /// The coordinator is cached: the second acquisition reuses the pooled connection.
    {
        auto lease = rig.cluster.acquireCoordinator("g", forever);
        EXPECT_EQ(lease->getHost(), "host-one");
    }
}

TEST(KafkaClientCluster, FetchSendsTheRackAndReportsThePreferredReadReplica)
{
    auto config = Rig::makeConfig();
    config.client_rack = "rack-2";
    Rig rig(
        {
            {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
            /// KIP-392: the leader sends no records, only the replica that is in the rack of the client.
            {apiVersionsFrame(), fetchFrame(2, 0, 0, {}, 2)},
        },
        config);

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 0;
    const auto result = Ops::fetch(rig.cluster, spec, forever);

    EXPECT_TRUE(result.records.empty());
    EXPECT_EQ(result.preferred_read_replica, 2);
    EXPECT_EQ(result.read_replica_error, BrokerError::NONE);
    EXPECT_EQ(result.next_offset, 0);

    const auto requests = fetchRequests(*rig.transports[1]);
    ASSERT_EQ(requests.size(), 1);
    EXPECT_EQ(requests[0].rack_id, "rack-2");
}

TEST(KafkaClientCluster, FetchWithoutARackSendsNoRack)
{
    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        {apiVersionsFrame(), fetchFrame(2, 0, 0, {"a"})},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 0;
    const auto result = Ops::fetch(rig.cluster, spec, forever);

    EXPECT_EQ(result.records.size(), 1);
    EXPECT_EQ(result.preferred_read_replica, -1);

    const auto requests = fetchRequests(*rig.transports[1]);
    ASSERT_EQ(requests.size(), 1);
    EXPECT_EQ(requests[0].rack_id, "");
}

TEST(KafkaClientCluster, FetchFromAReadReplicaThatCannotServeItIsNotAnException)
{
    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        /// The replica, node 2: it is behind. The fetch is not sent again, neither to it nor to the leader.
        {apiVersionsFrame(), fetchFrame(2, BrokerError::OFFSET_NOT_AVAILABLE, 0, {})},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 7;
    spec.read_replica = 2;
    const auto result = Ops::fetch(rig.cluster, spec, forever);

    EXPECT_EQ(rig.transports[1]->connected_host, "host-two");
    EXPECT_TRUE(result.records.empty());
    EXPECT_EQ(result.read_replica_error, BrokerError::OFFSET_NOT_AVAILABLE);
    EXPECT_EQ(result.next_offset, 7);
    EXPECT_TRUE(rig.pending->empty());
}

TEST(KafkaClientCluster, FetchFromAReadReplicaThatIsNotInTheMetadataThrows)
{
    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        /// The node 7 is not in the list of brokers, also after the metadata is requested again
        /// (from a broker of the cluster, on a new control connection).
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 0;
    spec.read_replica = 7;
    try
    {
        [[maybe_unused]] const auto result = Ops::fetch(rig.cluster, spec, forever);
        FAIL() << "the fetch from an unknown replica did not throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Broker) << e.message();
        EXPECT_EQ(e.getBrokerCode(), BrokerError::BROKER_NOT_AVAILABLE);
    }
    EXPECT_TRUE(rig.pending->empty());
}

TEST(KafkaClientCluster, PartitionReaderFollowsThePreferredReadReplica)
{
    auto config = Rig::makeConfig();
    config.client_rack = "rack-2";
    ClientRig rig(
        {
            {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
            /// The leader, node 1: it names the replica 2 and sends no records. Later it serves a fetch itself.
            {apiVersionsFrame(), fetchFrame(2, 0, 0, {}, 2), fetchFrame(3, 0, 2, {"c"})},
            /// The replica, node 2: two records, and then it is behind.
            {apiVersionsFrame(),
             fetchFrame(2, 0, 0, {"a", "b"}),
             fetchFrame(3, BrokerError::OFFSET_NOT_AVAILABLE, 0, {})},
        },
        config);

    PartitionReader reader(rig.client, {"t", 0}, 0);
    const std::chrono::milliseconds max_wait{100};

    /// One poll: the leader names the replica, and the records come from the replica.
    auto records = reader.poll(max_wait, 1);
    ASSERT_EQ(records.size(), 1);
    EXPECT_EQ(records[0].value, RecordBytes{"a"});
    EXPECT_EQ(reader.getStatistics().leader, 1);
    EXPECT_EQ(reader.getStatistics().records_buffered, 1);
    EXPECT_EQ(reader.getStatistics().position, 1);
    EXPECT_EQ(reader.getStatistics().fetch_offset, 2);
    records = reader.poll(max_wait);
    ASSERT_EQ(records.size(), 1);
    EXPECT_EQ(records[0].value, RecordBytes{"b"});
    EXPECT_EQ(reader.getStatistics().records_buffered, 0);
    EXPECT_EQ(reader.position(), 2);
    EXPECT_EQ(rig.transports[1]->connected_host, "host-one");
    EXPECT_EQ(rig.transports[2]->connected_host, "host-two");

    /// The next fetch goes to the replica at once. It cannot serve it, which is not an error of the poll.
    records = reader.poll(max_wait);
    EXPECT_TRUE(records.empty());
    EXPECT_EQ(reader.position(), 2);

    /// So the leader is asked again.
    records = reader.poll(max_wait);
    ASSERT_EQ(records.size(), 1);
    EXPECT_EQ(records[0].value, RecordBytes{"c"});
    EXPECT_EQ(reader.position(), 3);

    const auto to_leader = fetchRequests(*rig.transports[1]);
    const auto to_replica = fetchRequests(*rig.transports[2]);
    ASSERT_EQ(to_leader.size(), 2);
    ASSERT_EQ(to_replica.size(), 2);
    EXPECT_EQ(reader.fetchRequests(), to_leader.size() + to_replica.size());
    EXPECT_EQ(reader.fetchErrors(), 1);
    EXPECT_EQ(reader.getStatistics().records_consumed, 3);
    EXPECT_EQ(reader.getStatistics().bytes_consumed, 3);
    for (const auto & request : {to_leader[0], to_leader[1], to_replica[0], to_replica[1]})
    {
        EXPECT_EQ(request.rack_id, "rack-2");
        /// A consumer, not a broker that replicates the partition.
        EXPECT_EQ(request.replica_id, -1);
    }
    EXPECT_EQ(to_leader[0].topics[0].partitions[0].fetch_offset, 0);
    EXPECT_EQ(to_replica[0].topics[0].partitions[0].fetch_offset, 0);
    EXPECT_EQ(to_replica[1].topics[0].partitions[0].fetch_offset, 2);
    EXPECT_EQ(to_leader[1].topics[0].partitions[0].fetch_offset, 2);
}

TEST(KafkaClientCluster, FetchAsksTheBrokerToWaitForAsLongAsTheSpecSays)
{
    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        {apiVersionsFrame(), fetchFrame(2, 0, 0, {"a"}), fetchFrame(3, 0, 1, {"b"})},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 0;
    spec.max_wait_ms = 100;
    Ops::fetch(rig.cluster, spec, Net::Deadline::after(std::chrono::seconds{60}));

    /// The deadline of the call comes sooner than the wait that is asked for: the broker has to answer before it.
    /// The times are long, so that the lower bound holds on a machine of any speed.
    spec.offset = 1;
    spec.max_wait_ms = 7'200'000;
    Ops::fetch(rig.cluster, spec, Net::Deadline::after(std::chrono::hours{1}));

    const auto requests = fetchRequests(*rig.transports[1]);
    ASSERT_EQ(requests.size(), 2);
    EXPECT_EQ(requests[0].max_wait_ms, 100);
    EXPECT_LE(requests[1].max_wait_ms, 3'600'000 - 50);
    EXPECT_GT(requests[1].max_wait_ms, 3'000'000);
}

TEST(KafkaClientCluster, PartitionReaderFetchesWithItsFetchMaxWaitUntilRecordsArrive)
{
    ClientRig rig(
        {
            {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
            /// The leader has nothing for two fetches, which it answers when their wait is over.
            {apiVersionsFrame(), fetchFrame(2, 0, 0, {}), fetchFrame(3, 0, 0, {}), fetchFrame(4, 0, 0, {"a"})},
        },
        Rig::makeConfig());

    PartitionReader reader(rig.client, {"t", 0}, 0);
    reader.setFetchMaxWait(std::chrono::milliseconds{100});

    /// The poll is much longer than the wait of a fetch: it is not what the broker is asked to wait for.
    const auto records = reader.poll(std::chrono::seconds{60});
    ASSERT_EQ(records.size(), 1);
    EXPECT_EQ(records[0].value, RecordBytes{"a"});
    EXPECT_EQ(reader.position(), 1);

    const auto requests = fetchRequests(*rig.transports[1]);
    ASSERT_EQ(requests.size(), 3);
    for (const auto & request : requests)
        EXPECT_EQ(request.max_wait_ms, 100);
}

TEST(KafkaClientCluster, PartitionReaderDoesNotFetchAfterTheTimeOfThePoll)
{
    ClientRig rig(
        {
            {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
            {apiVersionsFrame(), fetchFrame(2, 0, 0, {})},
        },
        Rig::makeConfig());

    PartitionReader reader(rig.client, {"t", 0}, 0);

    /// The poll has no time to wait: one fetch, which the broker answers at once, and no more of them.
    EXPECT_TRUE(reader.poll(std::chrono::milliseconds{0}).empty());

    const auto requests = fetchRequests(*rig.transports[1]);
    ASSERT_EQ(requests.size(), 1);
    EXPECT_EQ(requests[0].max_wait_ms, 0);
}

TEST(KafkaClientCluster, PartitionReaderWithoutAFetchMaxWaitFetchesOncePerPoll)
{
    ClientRig rig(
        {
            {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
            /// The leader is not asked to wait, so it answers at once, also when it has nothing.
            {apiVersionsFrame(), fetchFrame(2, 0, 0, {}), fetchFrame(3, 0, 0, {"a"})},
        },
        Rig::makeConfig());

    PartitionReader reader(rig.client, {"t", 0}, 0);
    reader.setFetchMaxWait(std::chrono::milliseconds{0});

    /// The poll has a lot of time, and it is one fetch: with the fetches one right after another for
    /// the whole time of the poll, a partition without new records would be a busy loop.
    EXPECT_TRUE(reader.poll(std::chrono::seconds{60}).empty());
    EXPECT_EQ(fetchRequests(*rig.transports[1]).size(), 1);

    const auto records = reader.poll(std::chrono::seconds{60});
    ASSERT_EQ(records.size(), 1);
    EXPECT_EQ(records[0].value, RecordBytes{"a"});

    const auto requests = fetchRequests(*rig.transports[1]);
    ASSERT_EQ(requests.size(), 2);
    for (const auto & request : requests)
        EXPECT_EQ(request.max_wait_ms, 0);
}

TEST(KafkaClientCluster, ALeaderThatDoesNotAnswerInTimeIsLookedUpAgain)
{
    ListOffsetsResponse response;
    response.topics = {{"t", {{0, 0, -1, 42, 5}}}};
    Rig rig({
        {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        /// The node 1, which the metadata names as the leader, takes the request and does not answer it.
        {apiVersionsFrame()},
        /// The metadata that is read again names the node 2 as the leader, and that one answers.
        {apiVersionsFrame(),
         frameResponse(2, true, [](Writer & w) { metadataResponse(2).encode(w, 12); }),
         frameResponse(3, true, [&](Writer & w) { response.encode(w, 7); })},
    });

    std::optional<ErrorKind> failure;
    try
    {
        Ops::listOffset(rig.cluster, {"t", 0}, OffsetSpec::latest(), Net::Deadline::after(std::chrono::seconds{10}));
    }
    catch (const Exception & e)
    {
        failure = e.getKind();
    }
    EXPECT_EQ(failure, std::optional{ErrorKind::Timeout});
    EXPECT_EQ(rig.transports[1]->connected_host, "host-one");

    /// The call that failed does not go on, and the next one does not trust the metadata that led to a broker
    /// that does not answer: such a broker may be not the leader anymore. With the metadata from the cache,
    /// every call would go to it for as long as the metadata is not old, which is minutes.
    EXPECT_EQ(Ops::listOffset(rig.cluster, {"t", 0}, OffsetSpec::latest(), Net::Deadline::after(std::chrono::seconds{10})), 42);
    EXPECT_EQ(rig.transports[2]->connected_host, "host-two");
}

TEST(KafkaClientCluster, AnExcludedTopicIsUnknownAndIsNotAskedFromTheBrokers)
{
    auto config = Rig::makeConfig();
    config.excluded_topics = {"^secret", "internal$"};
    Rig rig(
        {
            {apiVersionsFrame(), frameResponse(2, true, [](Writer & w) { metadataResponse(1).encode(w, 12); })},
        },
        config);

    EXPECT_TRUE(rig.cluster.isTopicExcluded("secret-events"));
    EXPECT_TRUE(rig.cluster.isTopicExcluded("billing-internal"));
    EXPECT_FALSE(rig.cluster.isTopicExcluded("t"));
    /// An expression matches a part of the name unless it is anchored.
    EXPECT_FALSE(rig.cluster.isTopicExcluded("not-secret"));
    EXPECT_FALSE(rig.cluster.isTopicExcluded("internal-events"));

    /// No request: the test scripted one connection, and it is not opened.
    try
    {
        rig.cluster.topicMetadata("secret-events", forever);
        FAIL() << "the metadata of an excluded topic did not throw";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Broker);
        EXPECT_EQ(e.getBrokerCode(), BrokerError::UNKNOWN_TOPIC_OR_PARTITION);
    }
    EXPECT_EQ(rig.pending->size(), 1);

    /// With the other topics it is left out of the request.
    rig.cluster.refreshMetadata({"secret-events", "t"}, /* allow_auto_create = */ true, /* tolerate_topic_errors = */ true, forever);
    EXPECT_FALSE(rig.cluster.cachedTopic("secret-events").has_value());
    EXPECT_TRUE(rig.cluster.cachedTopic("t").has_value());

    const auto frames = rig.transports[0]->writtenFrames();
    ASSERT_EQ(frames.size(), 2);
    Reader r(frames[1]);
    const auto header = RequestHeader::decode(r, true);
    ASSERT_EQ(header.api_key, toWire(APIKey::Metadata));
    const auto request = MetadataRequest::decode(r, header.api_version);
    ASSERT_TRUE(request.topics.has_value());
    ASSERT_EQ(request.topics->size(), 1);
    EXPECT_EQ(request.topics->at(0).name, std::optional<String>{"t"});
}

TEST(KafkaClientCluster, AnInvalidExpressionForExcludedTopicsIsRefused)
{
    auto config = Rig::makeConfig();
    config.excluded_topics = {"("};
    try
    {
        Cluster cluster(config);
        FAIL() << "an invalid regular expression was accepted";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Config);
    }
}
