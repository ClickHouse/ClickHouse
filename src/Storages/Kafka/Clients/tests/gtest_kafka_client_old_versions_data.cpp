/// The data-plane and offset messages against old brokers: the non-flexible
/// versions that Kafka 0.11 - 2.3 speak (the x86 integration tests run Kafka 2.2:
/// Produce v7, Fetch v10, ListOffsets v5, OffsetCommit v6, OffsetFetch v5).
/// Byte-exact layouts are written by hand from the protocol message schemas.

#include <gtest/gtest.h>

#include <Storages/Kafka/Clients/Ops.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Fetch.h>
#include <Storages/Kafka/Clients/Protocol/Messages/FindCoordinator.h>
#include <Storages/Kafka/Clients/Protocol/Messages/ListOffsets.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>
#include <Storages/Kafka/Clients/Protocol/Messages/OffsetCommit.h>
#include <Storages/Kafka/Clients/Protocol/Messages/OffsetFetch.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Produce.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>

#include "ScriptedTransport.h"

#include <deque>
#include <functional>
#include <memory>

using namespace DB::Kafka;
using namespace DB::Kafka::Protocol;
using DB::Kafka::Tests::ScriptedTransport;
using DB::Kafka::Tests::SharedScriptedTransport;
using DB::VectorWithMemoryTracking;

namespace
{

const auto forever = Net::Deadline::never();

String bytes(std::initializer_list<UInt8> list)
{
    String out;
    for (UInt8 b : list)
        out.push_back(static_cast<char>(b));
    return out;
}

template <typename Message>
String encoded(const Message & message, Int16 version)
{
    Writer w;
    message.encode(w, version);
    return w.take();
}

template <typename Message>
Message decoded(const String & body, Int16 version)
{
    Reader r(body);
    Message message = Message::decode(r, version);
    EXPECT_TRUE(r.empty());
    return message;
}

/// Encode -> decode of a request and of a response without zero-copy fields.
template <typename Message>
Message roundTrip(const Message & message, Int16 version)
{
    return decoded<Message>(encoded(message, version), version);
}

String frameResponse(Int32 correlation_id, bool flexible_header, const std::function<void(Writer &)> & body)
{
    return buildFrame([&](Writer & w)
    {
        ResponseHeader{correlation_id}.encode(w, flexible_header);
        body(w);
    });
}

/// The data plane of Kafka 2.2. The metadata and coordinator lookups are not
/// the subject of these tests, so they are advertised at their newest versions.
String kafka22APIVersionsFrame(Int16 produce_max = 7)
{
    APIVersionsResponse response;
    response.api_keys = {
        {toWire(APIKey::APIVersions), 0, 3},
        {toWire(APIKey::Metadata), 0, 12},
        {toWire(APIKey::FindCoordinator), 0, 4},
        {toWire(APIKey::Produce), 0, produce_max},
        {toWire(APIKey::Fetch), 0, 10},
        {toWire(APIKey::ListOffsets), 0, 5},
        {toWire(APIKey::OffsetCommit), 0, 6},
        {toWire(APIKey::OffsetFetch), 0, 5},
    };
    return frameResponse(1, false, [&](Writer & w) { response.encode(w, 3); });
}

String metadataFrame(Int32 correlation_id)
{
    MetadataResponse response;
    response.brokers = {{1, "host-one", 11111, std::nullopt}};
    response.cluster_id = "cid";
    response.controller_id = 1;
    MetadataTopic topic;
    topic.name = "t";
    topic.topic_id.data[15] = 0xAB;
    MetadataPartition partition;
    partition.partition_index = 0;
    partition.leader_id = 1;
    partition.leader_epoch = 5;
    partition.replica_nodes = {1};
    partition.isr_nodes = {1};
    topic.partitions = {partition};
    response.topics = {topic};
    return frameResponse(correlation_id, true, [&](Writer & w) { response.encode(w, 12); });
}

String findCoordinatorFrame(Int32 correlation_id)
{
    FindCoordinatorResponse response;
    response.coordinators = {{"g", 1, "host-one", 11111, 0, std::nullopt}};
    return frameResponse(correlation_id, true, [&](Writer & w) { response.encode(w, 4); });
}

/// Builds a Cluster whose connections consume pre-scripted transports in creation order.
struct Rig
{
    std::shared_ptr<std::deque<std::shared_ptr<ScriptedTransport>>> pending;
    std::vector<std::shared_ptr<ScriptedTransport>> transports;
    Cluster cluster;

    explicit Rig(std::vector<std::vector<String>> scripts)
        : pending(std::make_shared<std::deque<std::shared_ptr<ScriptedTransport>>>())
        , cluster(makeConfig(), [this] { return next(); })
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

FetchRequest sampleFetchRequest()
{
    FetchRequest req;
    req.replica_id = -1;
    req.max_wait_ms = 500;
    req.min_bytes = 1;
    req.max_bytes = 1 << 20;
    req.isolation_level = 1;
    FetchPartition partition;
    partition.partition = 3;
    partition.current_leader_epoch = 2;
    partition.fetch_offset = 5;
    partition.partition_max_bytes = 1 << 16;
    FetchTopic topic;
    topic.name = "t";
    topic.partitions = {partition};
    req.topics = {topic};
    return req;
}

}

TEST(KafkaClientOldVersionsData, FetchRequestEncodesByteExactAtV4)
{
    EXPECT_EQ(
        encoded(sampleFetchRequest(), 4),
        bytes({
            0xFF, 0xFF, 0xFF, 0xFF,                          // replica_id -1
            0x00, 0x00, 0x01, 0xF4,                          // max_wait_ms 500
            0x00, 0x00, 0x00, 0x01,                          // min_bytes 1
            0x00, 0x10, 0x00, 0x00,                          // max_bytes 1 MiB
            0x01,                                            // isolation_level read_committed
            0x00, 0x00, 0x00, 0x01,                          // topics: 1
            0x00, 0x01, 't',                                 // name
            0x00, 0x00, 0x00, 0x01,                          // partitions: 1
            0x00, 0x00, 0x00, 0x03,                          // partition 3
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05,  // fetch_offset 5
            0x00, 0x01, 0x00, 0x00,                          // partition_max_bytes 64 KiB
        }));
}

TEST(KafkaClientOldVersionsData, FetchRequestEncodesByteExactAtV10)
{
    EXPECT_EQ(
        encoded(sampleFetchRequest(), 10),
        bytes({
            0xFF, 0xFF, 0xFF, 0xFF,                          // replica_id -1
            0x00, 0x00, 0x01, 0xF4,                          // max_wait_ms 500
            0x00, 0x00, 0x00, 0x01,                          // min_bytes 1
            0x00, 0x10, 0x00, 0x00,                          // max_bytes 1 MiB
            0x01,                                            // isolation_level read_committed
            0x00, 0x00, 0x00, 0x00,                          // session_id 0 (v7+)
            0xFF, 0xFF, 0xFF, 0xFF,                          // session_epoch -1 (v7+)
            0x00, 0x00, 0x00, 0x01,                          // topics: 1
            0x00, 0x01, 't',                                 // name
            0x00, 0x00, 0x00, 0x01,                          // partitions: 1
            0x00, 0x00, 0x00, 0x03,                          // partition 3
            0x00, 0x00, 0x00, 0x02,                          // current_leader_epoch 2 (v9+)
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05,  // fetch_offset 5
            0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,  // log_start_offset -1 (v5+)
            0x00, 0x01, 0x00, 0x00,                          // partition_max_bytes 64 KiB
            0x00, 0x00, 0x00, 0x00,                          // forgotten_topics_data: 0 (v7+); no rack_id below v11
        }));
}

TEST(KafkaClientOldVersionsData, FetchResponseDecodesByteExactAtV4)
{
    const String body = bytes({
        0x00, 0x00, 0x00, 0x00,                          // throttle_time_ms 0
        0x00, 0x00, 0x00, 0x01,                          // responses: 1
        0x00, 0x01, 't',                                 // name
        0x00, 0x00, 0x00, 0x01,                          // partitions: 1
        0x00, 0x00, 0x00, 0x03,                          // partition_index 3
        0x00, 0x00,                                      // error_code 0
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07,  // high_watermark 7
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06,  // last_stable_offset 6
        0xFF, 0xFF, 0xFF, 0xFF,                          // aborted_transactions: null
        0x00, 0x00, 0x00, 0x02, 'a', 'b',                // records
    });
    Reader r(body);
    const auto response = FetchResponse::decode(r, 4);
    EXPECT_TRUE(r.empty());
    EXPECT_EQ(response.error_code, 0);
    ASSERT_EQ(response.responses.size(), 1);
    EXPECT_EQ(response.responses[0].name, "t");
    ASSERT_EQ(response.responses[0].partitions.size(), 1);
    const auto & partition = response.responses[0].partitions[0];
    EXPECT_EQ(partition.partition_index, 3);
    EXPECT_EQ(partition.high_watermark, 7);
    EXPECT_EQ(partition.last_stable_offset, 6);
    EXPECT_EQ(partition.log_start_offset, -1); // not on the wire below v5
    EXPECT_FALSE(partition.aborted_transactions.has_value());
    EXPECT_EQ(partition.preferred_read_replica, -1); // not on the wire below v11
    EXPECT_EQ(partition.records, std::optional<std::string_view>{"ab"});
}

TEST(KafkaClientOldVersionsData, FetchResponseDecodesByteExactAtV10)
{
    const String body = bytes({
        0x00, 0x00, 0x00, 0x0A,                          // throttle_time_ms 10
        0x00, 0x00,                                      // error_code 0 (v7+)
        0x00, 0x00, 0x00, 0x2A,                          // session_id 42 (v7+)
        0x00, 0x00, 0x00, 0x01,                          // responses: 1
        0x00, 0x01, 't',                                 // name
        0x00, 0x00, 0x00, 0x01,                          // partitions: 1
        0x00, 0x00, 0x00, 0x03,                          // partition_index 3
        0x00, 0x00,                                      // error_code 0
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07,  // high_watermark 7
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06,  // last_stable_offset 6
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01,  // log_start_offset 1 (v5+)
        0x00, 0x00, 0x00, 0x01,                          // aborted_transactions: 1
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09,  // producer_id 9
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04,  // first_offset 4
        0xFF, 0xFF, 0xFF, 0xFF,                          // records: null; no preferred_read_replica below v11
    });
    Reader r(body);
    const auto response = FetchResponse::decode(r, 10);
    EXPECT_TRUE(r.empty());
    EXPECT_EQ(response.throttle_time_ms, 10);
    EXPECT_EQ(response.session_id, 42);
    ASSERT_EQ(response.responses.size(), 1);
    ASSERT_EQ(response.responses[0].partitions.size(), 1);
    const auto & partition = response.responses[0].partitions[0];
    EXPECT_EQ(partition.log_start_offset, 1);
    ASSERT_TRUE(partition.aborted_transactions.has_value());
    EXPECT_EQ(*partition.aborted_transactions, (VectorWithMemoryTracking<AbortedTransaction>{{9, 4}}));
    EXPECT_FALSE(partition.records.has_value());
}

/// Every version below the previously supported v11, with all the fields a version has.
TEST(KafkaClientOldVersionsData, FetchRoundTripsAtV4ToV10)
{
    const String blob = "fake-records-blob-bytes";
    for (Int16 version = 4; version <= 10; ++version)
    {
        FetchRequest req = sampleFetchRequest();
        if (version < 9)
            req.topics[0].partitions[0].current_leader_epoch = -1; // absent: the decode default
        if (version >= 5)
            req.topics[0].partitions[0].log_start_offset = 1;
        if (version >= 7)
        {
            req.session_id = 7;
            req.session_epoch = 3;
            req.forgotten_topics_data = {{TopicID{}, "old", {1, 2}}};
        }
        EXPECT_EQ(roundTrip(req, version), req) << "version " << version;

        FetchResponse resp;
        resp.throttle_time_ms = 5;
        if (version >= 7)
        {
            resp.error_code = BrokerError::NONE;
            resp.session_id = 7;
        }
        FetchPartitionResponse partition;
        partition.partition_index = 3;
        partition.high_watermark = 100;
        partition.last_stable_offset = 90;
        if (version >= 5)
            partition.log_start_offset = 10;
        partition.aborted_transactions = VectorWithMemoryTracking<AbortedTransaction>{{1, 50}};
        partition.records = blob;
        FetchTopicResponse topic;
        topic.name = "t";
        topic.partitions = {partition};
        resp.responses = {topic};
        /// The records are a view into the encoded body: compare while it is alive.
        const String body = encoded(resp, version);
        Reader r(body);
        EXPECT_EQ(FetchResponse::decode(r, version), resp) << "version " << version;
        EXPECT_TRUE(r.empty());
    }
}

TEST(KafkaClientOldVersionsData, ListOffsetsEncodesAndDecodesByteExactAtV1)
{
    ListOffsetsRequest req;
    req.replica_id = -1;
    req.isolation_level = 1; // not on the wire below v2
    req.topics = {{"t", {{2, 7, list_offsets_latest}}}}; // current_leader_epoch 7 is not on the wire below v4
    EXPECT_EQ(
        encoded(req, 1),
        bytes({
            0xFF, 0xFF, 0xFF, 0xFF,                          // replica_id -1
            0x00, 0x00, 0x00, 0x01,                          // topics: 1
            0x00, 0x01, 't',                                 // name
            0x00, 0x00, 0x00, 0x01,                          // partitions: 1
            0x00, 0x00, 0x00, 0x02,                          // partition_index 2
            0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,  // timestamp -1 (latest)
        }));

    const String body = bytes({
        0x00, 0x00, 0x00, 0x01,                          // topics: 1
        0x00, 0x01, 't',                                 // name
        0x00, 0x00, 0x00, 0x01,                          // partitions: 1
        0x00, 0x00, 0x00, 0x02,                          // partition_index 2
        0x00, 0x00,                                      // error_code 0
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,  // timestamp -1
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2A,  // offset 42
    });
    const auto response = decoded<ListOffsetsResponse>(body, 1);
    ASSERT_EQ(response.topics.size(), 1);
    ASSERT_EQ(response.topics[0].partitions.size(), 1);
    EXPECT_EQ(response.topics[0].partitions[0].partition_index, 2);
    EXPECT_EQ(response.topics[0].partitions[0].offset, 42);
    EXPECT_EQ(response.topics[0].partitions[0].leader_epoch, -1); // not on the wire below v4
}

TEST(KafkaClientOldVersionsData, ListOffsetsRoundTripsAtV1ToV4)
{
    for (Int16 version = 1; version <= 4; ++version)
    {
        ListOffsetsRequest req;
        req.isolation_level = version >= 2 ? 1 : 0;
        req.topics = {{"topic-a", {{0, version >= 4 ? 3 : -1, list_offsets_earliest}}}};
        EXPECT_EQ(roundTrip(req, version), req) << "version " << version;

        ListOffsetsResponse resp;
        resp.throttle_time_ms = version >= 2 ? 11 : 0;
        resp.topics = {{"topic-a", {{0, 0, 1'700'000'000'000, 42, version >= 4 ? 3 : -1}}}};
        EXPECT_EQ(roundTrip(resp, version), resp) << "version " << version;
    }
}

TEST(KafkaClientOldVersionsData, ProduceEncodesAndDecodesByteExactAtV3)
{
    const String blob = "xyz";
    ProduceRequest req;
    req.acks = -1;
    req.timeout_ms = 30'000;
    req.topic_data = {{"t", {{0, std::string_view{blob}}}}};
    EXPECT_EQ(
        encoded(req, 3),
        bytes({
            0xFF, 0xFF,                          // transactional_id: null
            0xFF, 0xFF,                          // acks -1
            0x00, 0x00, 0x75, 0x30,              // timeout_ms 30000
            0x00, 0x00, 0x00, 0x01,              // topic_data: 1
            0x00, 0x01, 't',                     // name
            0x00, 0x00, 0x00, 0x01,              // partition_data: 1
            0x00, 0x00, 0x00, 0x00,              // index 0
            0x00, 0x00, 0x00, 0x03, 'x', 'y', 'z',  // records
        }));

    const String body = bytes({
        0x00, 0x00, 0x00, 0x01,                          // responses: 1
        0x00, 0x01, 't',                                 // name
        0x00, 0x00, 0x00, 0x01,                          // partition_responses: 1
        0x00, 0x00, 0x00, 0x00,                          // index 0
        0x00, 0x00,                                      // error_code 0
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x64,  // base_offset 100
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,  // log_append_time_ms -1; no log_start_offset below v5
        0x00, 0x00, 0x00, 0x07,                          // throttle_time_ms 7
    });
    const auto response = decoded<ProduceResponse>(body, 3);
    EXPECT_EQ(response.throttle_time_ms, 7);
    ASSERT_EQ(response.responses.size(), 1);
    ASSERT_EQ(response.responses[0].partition_responses.size(), 1);
    const auto & partition = response.responses[0].partition_responses[0];
    EXPECT_EQ(partition.base_offset, 100);
    EXPECT_EQ(partition.log_append_time_ms, -1);
    EXPECT_EQ(partition.log_start_offset, -1);
    EXPECT_TRUE(partition.record_errors.empty());
    EXPECT_FALSE(partition.error_message.has_value());
}

TEST(KafkaClientOldVersionsData, ProduceRoundTripsAtV3ToV6)
{
    const String blob = "not-a-real-batch";
    for (Int16 version = 3; version <= 6; ++version)
    {
        ProduceRequest req;
        req.transactional_id = "txn";
        req.acks = 1;
        req.timeout_ms = 1'000;
        req.topic_data = {{"topic-a", {{4, std::string_view{blob}}}}};
        /// The records are a view into the encoded body: compare while it is alive.
        const String body = encoded(req, version);
        Reader r(body);
        EXPECT_EQ(ProduceRequest::decode(r, version), req) << "version " << version;
        EXPECT_TRUE(r.empty());

        ProduceResponse resp;
        ProducePartitionResponse partition;
        partition.index = 4;
        partition.base_offset = 100;
        partition.log_append_time_ms = 1'700'000'000'000;
        if (version >= 5)
            partition.log_start_offset = 3;
        resp.responses = {{"topic-a", {partition}}};
        resp.throttle_time_ms = 2;
        EXPECT_EQ(roundTrip(resp, version), resp) << "version " << version;
    }
}

TEST(KafkaClientOldVersionsData, OffsetCommitEncodesAndDecodesByteExactAtV2)
{
    OffsetCommitRequest req;
    req.group_id = "g";
    req.generation_id_or_member_epoch = 5;
    req.member_id = "m";
    req.group_instance_id = "static"; // not on the wire below v7
    req.topics = {{"t", {{0, 42, 9, std::nullopt}}}}; // committed_leader_epoch 9 is not on the wire below v6
    EXPECT_EQ(
        encoded(req, 2),
        bytes({
            0x00, 0x01, 'g',                                 // group_id
            0x00, 0x00, 0x00, 0x05,                          // generation_id 5
            0x00, 0x01, 'm',                                 // member_id
            0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,  // retention_time_ms -1 (v2-v4)
            0x00, 0x00, 0x00, 0x01,                          // topics: 1
            0x00, 0x01, 't',                                 // name
            0x00, 0x00, 0x00, 0x01,                          // partitions: 1
            0x00, 0x00, 0x00, 0x00,                          // partition_index 0
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2A,  // committed_offset 42
            0xFF, 0xFF,                                      // committed_metadata: null
        }));

    /// v2 has no throttle_time_ms.
    const String body = bytes({
        0x00, 0x00, 0x00, 0x01,  // topics: 1
        0x00, 0x01, 't',         // name
        0x00, 0x00, 0x00, 0x01,  // partitions: 1
        0x00, 0x00, 0x00, 0x00,  // partition_index 0
        0x00, 0x19,              // error_code 25 (UNKNOWN_MEMBER_ID)
    });
    const auto response = decoded<OffsetCommitResponse>(body, 2);
    ASSERT_EQ(response.topics.size(), 1);
    ASSERT_EQ(response.topics[0].partitions.size(), 1);
    EXPECT_EQ(response.topics[0].partitions[0].error_code, BrokerError::UNKNOWN_MEMBER_ID);
}

TEST(KafkaClientOldVersionsData, OffsetCommitRequestEncodesByteExactAtV6AndV7)
{
    OffsetCommitRequest req;
    req.group_id = "g";
    req.generation_id_or_member_epoch = 5;
    req.member_id = "m";
    req.group_instance_id = "s";
    req.topics = {{"t", {{0, 42, 3, std::optional<String>{"x"}}}}};

    const String tail = bytes({
        0x00, 0x00, 0x00, 0x01,                          // topics: 1
        0x00, 0x01, 't',                                 // name
        0x00, 0x00, 0x00, 0x01,                          // partitions: 1
        0x00, 0x00, 0x00, 0x00,                          // partition_index 0
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2A,  // committed_offset 42
        0x00, 0x00, 0x00, 0x03,                          // committed_leader_epoch 3 (v6+)
        0x00, 0x01, 'x',                                 // committed_metadata
    });
    const String head = bytes({
        0x00, 0x01, 'g',         // group_id
        0x00, 0x00, 0x00, 0x05,  // generation_id 5
        0x00, 0x01, 'm',         // member_id
    });
    /// v6 (Kafka 2.2): neither retention_time_ms nor group_instance_id.
    EXPECT_EQ(encoded(req, 6), head + tail);
    /// v7 adds the nullable group_instance_id.
    EXPECT_EQ(encoded(req, 7), head + bytes({0x00, 0x01, 's'}) + tail);
}

TEST(KafkaClientOldVersionsData, OffsetCommitRoundTripsAtV2ToV7)
{
    for (Int16 version = 2; version <= 7; ++version)
    {
        OffsetCommitRequest req;
        req.group_id = "group";
        req.generation_id_or_member_epoch = 12;
        req.member_id = "member-1";
        if (version >= 7)
            req.group_instance_id = "instance-1";
        if (version <= 4)
            req.retention_time_ms = 86'400'000;
        req.topics = {{"t", {{0, 42, version >= 6 ? 1 : -1, std::optional<String>{"meta"}}, {1, 43, -1, std::nullopt}}}};
        EXPECT_EQ(roundTrip(req, version), req) << "version " << version;

        OffsetCommitResponse resp;
        resp.throttle_time_ms = version >= 3 ? 4 : 0;
        resp.topics = {{"t", {{0, 0}, {1, BrokerError::REBALANCE_IN_PROGRESS}}}};
        EXPECT_EQ(roundTrip(resp, version), resp) << "version " << version;
    }
}

TEST(KafkaClientOldVersionsData, OffsetFetchEncodesAndDecodesByteExactAtV1)
{
    OffsetFetchRequest req;
    req.groups = {{"g", VectorWithMemoryTracking<OffsetFetchTopic>{{"t", {0, 1}}}}};
    req.require_stable = true; // not on the wire below v7
    EXPECT_EQ(
        encoded(req, 1),
        bytes({
            0x00, 0x01, 'g',         // group_id
            0x00, 0x00, 0x00, 0x01,  // topics: 1
            0x00, 0x01, 't',         // name
            0x00, 0x00, 0x00, 0x02,  // partition_indexes: 2
            0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x01,
        }));

    /// v1: no throttle_time_ms, no leader epoch, no group-level error code.
    const String body = bytes({
        0x00, 0x00, 0x00, 0x01,                          // topics: 1
        0x00, 0x01, 't',                                 // name
        0x00, 0x00, 0x00, 0x02,                          // partitions: 2
        0x00, 0x00, 0x00, 0x00,                          // partition_index 0
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2A,  // committed_offset 42
        0x00, 0x00,                                      // metadata: empty
        0x00, 0x00,                                      // error_code 0
        0x00, 0x00, 0x00, 0x01,                          // partition_index 1
        0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,  // committed_offset -1
        0xFF, 0xFF,                                      // metadata: null
        0x00, 0x10,                                      // error_code 16 (NOT_COORDINATOR)
    });
    const auto response = decoded<OffsetFetchResponse>(body, 1);
    ASSERT_EQ(response.groups.size(), 1);
    EXPECT_EQ(response.groups[0].error_code, BrokerError::NONE);
    ASSERT_EQ(response.groups[0].topics.size(), 1);
    const auto & partitions = response.groups[0].topics[0].partitions;
    ASSERT_EQ(partitions.size(), 2);
    EXPECT_EQ(partitions[0].committed_offset, 42);
    EXPECT_EQ(partitions[0].committed_leader_epoch, -1);
    EXPECT_EQ(partitions[0].metadata, std::optional<String>{""});
    EXPECT_EQ(partitions[1].committed_offset, -1);
    EXPECT_FALSE(partitions[1].metadata.has_value());
    EXPECT_EQ(partitions[1].error_code, BrokerError::NOT_COORDINATOR);
}

TEST(KafkaClientOldVersionsData, OffsetFetchResponseDecodesByteExactAtV5)
{
    const String body = bytes({
        0x00, 0x00, 0x00, 0x03,                          // throttle_time_ms 3 (v3+)
        0x00, 0x00, 0x00, 0x01,                          // topics: 1
        0x00, 0x01, 't',                                 // name
        0x00, 0x00, 0x00, 0x01,                          // partitions: 1
        0x00, 0x00, 0x00, 0x00,                          // partition_index 0
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2A,  // committed_offset 42
        0x00, 0x00, 0x00, 0x04,                          // committed_leader_epoch 4 (v5+)
        0x00, 0x01, 'm',                                 // metadata
        0x00, 0x00,                                      // error_code 0
        0x00, 0x0E,                                      // group-level error_code 14 (v2+)
    });
    const auto response = decoded<OffsetFetchResponse>(body, 5);
    EXPECT_EQ(response.throttle_time_ms, 3);
    ASSERT_EQ(response.groups.size(), 1);
    EXPECT_EQ(response.groups[0].error_code, BrokerError::COORDINATOR_LOAD_IN_PROGRESS);
    ASSERT_EQ(response.groups[0].topics.size(), 1);
    ASSERT_EQ(response.groups[0].topics[0].partitions.size(), 1);
    EXPECT_EQ(response.groups[0].topics[0].partitions[0].committed_leader_epoch, 4);
    EXPECT_EQ(response.groups[0].topics[0].partitions[0].metadata, std::optional<String>{"m"});
}

TEST(KafkaClientOldVersionsData, OffsetFetchRoundTripsAtV1ToV5)
{
    for (Int16 version = 1; version <= 5; ++version)
    {
        OffsetFetchRequest req;
        req.groups = {{"g", VectorWithMemoryTracking<OffsetFetchTopic>{{"t", {0, 1}}}}};
        EXPECT_EQ(roundTrip(req, version), req) << "version " << version;

        OffsetFetchResponse resp;
        resp.throttle_time_ms = version >= 3 ? 9 : 0;
        OffsetFetchGroupResponse group;
        group.topics = {{"t", {{0, 42, version >= 5 ? 2 : -1, std::optional<String>{"meta"}, 0}, {1, -1, -1, std::nullopt, 0}}}};
        group.error_code = version >= 2 ? BrokerError::NOT_COORDINATOR : BrokerError::NONE;
        resp.groups = {group};
        EXPECT_EQ(roundTrip(resp, version), resp) << "version " << version;
    }
}

/// "All topics of the group" is a null array, which exists from v2 on.
TEST(KafkaClientOldVersionsData, OffsetFetchNullTopicsNeedV2)
{
    OffsetFetchRequest all;
    all.groups = {{"g", std::nullopt}};
    EXPECT_EQ(roundTrip(all, 2), all);
    EXPECT_EQ(roundTrip(all, 5), all);
    Writer w;
    EXPECT_THROW(all.encode(w, 1), Exception);
}

TEST(KafkaClientOldVersionsData, VersionsBelowTheSupportedRangeAreRejected)
{
    Writer w;
    EXPECT_THROW(FetchRequest{}.encode(w, 3), Exception);
    EXPECT_THROW(ListOffsetsRequest{}.encode(w, 0), Exception);
    EXPECT_THROW(ProduceRequest{}.encode(w, 2), Exception);
    EXPECT_THROW(OffsetCommitRequest{}.encode(w, 1), Exception);
    EXPECT_THROW(OffsetFetchRequest{}.encode(w, 0), Exception);
}

/// Fetch, ListOffsets and Produce against a broker with the data plane of Kafka 2.2.
TEST(KafkaClientOldVersionsData, FetchListOffsetsAndProduceWorkAgainstKafka22)
{
    BatchRecord record;
    record.value = RecordBytes{"old-broker"};
    const String blob = encodeBatches({RecordBatch::make(5, {record})}); // outlives the view

    FetchResponse fetch_response;
    FetchPartitionResponse fetch_partition;
    fetch_partition.partition_index = 0;
    fetch_partition.high_watermark = 6;
    fetch_partition.last_stable_offset = 6;
    fetch_partition.log_start_offset = 0;
    fetch_partition.records = blob;
    FetchTopicResponse fetch_topic;
    fetch_topic.name = "t";
    fetch_topic.partitions = {fetch_partition};
    fetch_response.responses = {fetch_topic};

    ListOffsetsResponse list_response;
    list_response.topics = {{"t", {{0, 0, -1, 6, 5}}}};

    ProduceResponse produce_response;
    ProducePartitionResponse produce_partition;
    produce_partition.index = 0;
    produce_partition.base_offset = 6;
    produce_partition.log_start_offset = 0;
    produce_response.responses = {{"t", {produce_partition}}};

    Rig rig({
        /// bootstrap control connection: handshake + metadata
        {kafka22APIVersionsFrame(), metadataFrame(2)},
        /// the leader: handshake + Fetch v10 + ListOffsets v5 + Produce v7, all with the response header v0
        {kafka22APIVersionsFrame(),
         frameResponse(2, false, [&](Writer & w) { fetch_response.encode(w, 10); }),
         frameResponse(3, false, [&](Writer & w) { list_response.encode(w, 5); }),
         frameResponse(4, false, [&](Writer & w) { produce_response.encode(w, 7); })},
    });

    FetchSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.offset = 5;
    const auto fetched = Ops::fetch(rig.cluster, spec, forever);
    ASSERT_EQ(fetched.records.size(), 1);
    EXPECT_EQ(fetched.records[0].offset, 5);
    EXPECT_EQ(fetched.records[0].value, RecordBytes{"old-broker"});
    EXPECT_EQ(fetched.next_offset, 6);
    EXPECT_EQ(fetched.high_watermark, 6);

    EXPECT_EQ(Ops::listOffset(rig.cluster, {"t", 0}, OffsetSpec::latest(), forever), 6);

    Client::ProduceSpec produce_spec;
    produce_spec.topic = "t";
    produce_spec.partition = 0;
    Record produced;
    produced.value = RecordBytes{"v"};
    produce_spec.records = {produced};
    EXPECT_EQ(Ops::produce(rig.cluster, produce_spec, forever).base_offset, 6);

    const auto frames = rig.transports[1]->writtenFrames();
    ASSERT_EQ(frames.size(), 4);
    {
        /// Fetch v10: non-flexible, addressed by name, carries the leader epoch but no rack.
        Reader r(frames[1]);
        const auto header = RequestHeader::decode(r, false);
        EXPECT_EQ(header.api_key, toWire(APIKey::Fetch));
        EXPECT_EQ(header.api_version, 10);
        const auto request = FetchRequest::decode(r, 10);
        EXPECT_TRUE(r.empty());
        ASSERT_EQ(request.topics.size(), 1);
        EXPECT_EQ(request.topics[0].name, "t");
        EXPECT_TRUE(request.topics[0].topic_id.isZero());
        EXPECT_EQ(request.topics[0].partitions[0].fetch_offset, 5);
        EXPECT_EQ(request.topics[0].partitions[0].current_leader_epoch, 5);
        EXPECT_EQ(request.isolation_level, 1);
    }
    {
        Reader r(frames[2]);
        const auto header = RequestHeader::decode(r, false);
        EXPECT_EQ(header.api_key, toWire(APIKey::ListOffsets));
        EXPECT_EQ(header.api_version, 5);
        const auto request = ListOffsetsRequest::decode(r, 5);
        EXPECT_TRUE(r.empty());
        ASSERT_EQ(request.topics.size(), 1);
        EXPECT_EQ(request.topics[0].partitions[0].timestamp, list_offsets_latest);
    }
    {
        Reader r(frames[3]);
        const auto header = RequestHeader::decode(r, false);
        EXPECT_EQ(header.api_key, toWire(APIKey::Produce));
        EXPECT_EQ(header.api_version, 7);
        const auto request = ProduceRequest::decode(r, 7);
        EXPECT_TRUE(r.empty());
        ASSERT_EQ(request.topic_data.size(), 1);
        EXPECT_EQ(request.topic_data[0].name, "t");
        EXPECT_EQ(request.acks, -1);
    }
}

/// OffsetCommit and OffsetFetch against a broker with the offset plane of Kafka 2.2.
TEST(KafkaClientOldVersionsData, OffsetsWorkAgainstKafka22)
{
    OffsetCommitResponse commit_response;
    commit_response.topics = {{"t", {{0, 0}}}};

    OffsetFetchResponse fetch_response;
    OffsetFetchGroupResponse group;
    group.topics = {{"t", {{0, 42, 3, std::optional<String>{"m"}, 0}, {1, -1, -1, std::nullopt, 0}}}};
    fetch_response.groups = {group};

    Rig rig({
        /// bootstrap control connection: handshake + coordinator lookup
        {kafka22APIVersionsFrame(), findCoordinatorFrame(2)},
        /// the coordinator: handshake + OffsetCommit v6 + OffsetFetch v5, both with the response header v0
        {kafka22APIVersionsFrame(),
         frameResponse(2, false, [&](Writer & w) { commit_response.encode(w, 6); }),
         frameResponse(3, false, [&](Writer & w) { fetch_response.encode(w, 5); })},
    });

    TopicPartitionOffset offset;
    offset.topic = "t";
    offset.partition = 0;
    offset.offset = 42;
    offset.leader_epoch = 3;
    offset.metadata = "m";
    Ops::commitOffsets(rig.cluster, "g", {offset}, forever);

    const auto committed = Ops::fetchCommittedOffsets(rig.cluster, "g", {{"t", 0}, {"t", 1}}, forever);
    ASSERT_EQ(committed.size(), 2);
    EXPECT_EQ(committed[0].offset, 42);
    EXPECT_EQ(committed[0].leader_epoch, 3);
    EXPECT_EQ(committed[0].metadata, std::optional<String>{"m"});
    EXPECT_EQ(committed[1].offset, -1); // nothing committed

    const auto frames = rig.transports[1]->writtenFrames();
    ASSERT_EQ(frames.size(), 3);
    {
        Reader r(frames[1]);
        const auto header = RequestHeader::decode(r, false);
        EXPECT_EQ(header.api_key, toWire(APIKey::OffsetCommit));
        EXPECT_EQ(header.api_version, 6);
        const auto request = OffsetCommitRequest::decode(r, 6);
        EXPECT_TRUE(r.empty());
        EXPECT_EQ(request.group_id, "g");
        EXPECT_EQ(request.generation_id_or_member_epoch, -1);
        EXPECT_EQ(request.member_id, "");
        ASSERT_EQ(request.topics.size(), 1);
        EXPECT_EQ(request.topics[0].partitions[0].committed_offset, 42);
        EXPECT_EQ(request.topics[0].partitions[0].committed_leader_epoch, 3);
    }
    {
        Reader r(frames[2]);
        const auto header = RequestHeader::decode(r, false);
        EXPECT_EQ(header.api_key, toWire(APIKey::OffsetFetch));
        EXPECT_EQ(header.api_version, 5);
        const auto request = OffsetFetchRequest::decode(r, 5);
        EXPECT_TRUE(r.empty());
        ASSERT_EQ(request.groups.size(), 1);
        EXPECT_EQ(request.groups[0].group_id, "g");
        ASSERT_TRUE(request.groups[0].topics.has_value());
        EXPECT_EQ((*request.groups[0].topics)[0].partition_indexes, (VectorWithMemoryTracking<Int32>{0, 1}));
    }
}

/// Brokers accept zstd batches only from Produce v7 on: fail before sending, with a clear message.
TEST(KafkaClientOldVersionsData, ZstdIsRefusedWhenTheBrokerSpeaksProduceBelowV7)
{
    Rig rig({
        {kafka22APIVersionsFrame(6), metadataFrame(2)},
        {kafka22APIVersionsFrame(6)},
    });

    Client::ProduceSpec spec;
    spec.topic = "t";
    spec.partition = 0;
    spec.compression = Compression::Zstd;
    Record record;
    record.value = RecordBytes{"v"};
    spec.records = {record};
    try
    {
        Ops::produce(rig.cluster, spec, forever);
        FAIL() << "Expected an exception for zstd with Produce v6";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::NotSupported);
    }
    /// Nothing but the handshake went to the leader.
    EXPECT_EQ(rig.transports[1]->writtenFrames().size(), 1);
}
