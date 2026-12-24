#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>

#include "MemoryPeak.h"

#include <gtest/gtest.h>

#include <base/types.h>

#include <cstdint>

using namespace DB::Kafka::Protocol;
using DB::Kafka::TopicID;
using DB::VectorWithMemoryTracking;

namespace
{

TopicID topicIDFromLowByte(UInt8 low)
{
    TopicID id;
    id.data[15] = low;
    return id;
}

String bytes(std::initializer_list<UInt8> list)
{
    String out;
    for (UInt8 b : list)
        out.push_back(static_cast<char>(b));
    return out;
}

}

TEST(KafkaClientMetadata, MetadataRequestRoundTripsAtEverySupportedVersion)
{
    for (Int16 version = MetadataRequest::min_version; version <= MetadataRequest::max_version; ++version)
    {
        MetadataRequest req;
        req.topics = VectorWithMemoryTracking<MetadataRequestTopic>{{TopicID{}, std::optional<String>{"topic-a"}}};
        req.allow_auto_topic_creation = true;
        /// On the wire from v8 only.
        req.include_topic_authorized_operations = version >= 8;

        Writer w;
        req.encode(w, version);
        Reader r(w.view());
        const auto got = MetadataRequest::decode(r, version);
        EXPECT_EQ(got, req);
        EXPECT_TRUE(r.empty());
    }
}

TEST(KafkaClientMetadata, MetadataRequestWithNullTopicsMeansAllTopics)
{
    MetadataRequest req;
    req.topics = std::nullopt;

    for (Int16 version = MetadataRequest::min_version; version <= MetadataRequest::max_version; ++version)
    {
        Writer w;
        req.encode(w, version);
        Reader r(w.view());
        const auto got = MetadataRequest::decode(r, version);
        EXPECT_EQ(got.topics, std::nullopt);
        EXPECT_TRUE(r.empty());
    }
}

TEST(KafkaClientMetadata, MetadataRequestEncodesByteExactAtV4)
{
    /// The oldest supported version (Kafka 0.11): classic array and string,
    /// no authorized operations flags, no tagged fields.
    MetadataRequest req;
    req.topics = VectorWithMemoryTracking<MetadataRequestTopic>{{TopicID{}, std::optional<String>{"t1"}}};
    req.allow_auto_topic_creation = true;

    Writer w;
    req.encode(w, 4);
    EXPECT_EQ(
        w.view(),
        bytes({
            0x00, 0x00, 0x00, 0x01,  // topics: 1 element
            0x00, 0x02, 't', '1',    // name
            0x01,                    // allow_auto_topic_creation
        }));

    /// A null topic list (= all topics) is the -1 array length.
    MetadataRequest all;
    Writer w_all;
    all.encode(w_all, 4);
    EXPECT_EQ(w_all.view(), bytes({0xFF, 0xFF, 0xFF, 0xFF, 0x00}));
}

TEST(KafkaClientMetadata, MetadataRequestEncodesByteExactAtV8)
{
    /// The last non-flexible version: both authorized operations flags.
    MetadataRequest req;
    req.topics = VectorWithMemoryTracking<MetadataRequestTopic>{{TopicID{}, std::optional<String>{"t1"}}};
    req.include_topic_authorized_operations = true;

    Writer w;
    req.encode(w, 8);
    EXPECT_EQ(
        w.view(),
        bytes({
            0x00, 0x00, 0x00, 0x01,  // topics: 1 element
            0x00, 0x02, 't', '1',    // name
            0x00,                    // allow_auto_topic_creation
            0x00,                    // include_cluster_authorized_operations
            0x01,                    // include_topic_authorized_operations
        }));
}

TEST(KafkaClientMetadata, MetadataResponseDecodesByteExactAtV4)
{
    /// What a Kafka 0.11 broker sends: no offline replicas, no leader epoch.
    const String wire = bytes({
        0x00, 0x00, 0x00, 0x07,                    // throttle_time_ms
        0x00, 0x00, 0x00, 0x01,                    // brokers: 1 element
        0x00, 0x00, 0x00, 0x02,                    //   node_id 2
        0x00, 0x02, 'b', '2',                      //   host
        0x00, 0x00, 0x23, 0x84,                    //   port 9092
        0xFF, 0xFF,                                //   rack: null
        0x00, 0x03, 'c', 'i', 'd',                 // cluster_id
        0x00, 0x00, 0x00, 0x02,                    // controller_id
        0x00, 0x00, 0x00, 0x01,                    // topics: 1 element
        0x00, 0x00,                                //   error_code
        0x00, 0x02, 't', '1',                      //   name
        0x00,                                      //   is_internal
        0x00, 0x00, 0x00, 0x01,                    //   partitions: 1 element
        0x00, 0x00,                                //     error_code
        0x00, 0x00, 0x00, 0x03,                    //     partition_index
        0x00, 0x00, 0x00, 0x02,                    //     leader_id
        0x00, 0x00, 0x00, 0x02,                    //     replica_nodes: 2 elements
        0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x05,
        0x00, 0x00, 0x00, 0x01,                    //     isr_nodes: 1 element
        0x00, 0x00, 0x00, 0x02,
    });

    Reader r(wire);
    const auto got = MetadataResponse::decode(r, 4);
    EXPECT_TRUE(r.empty());

    EXPECT_EQ(got.throttle_time_ms, 7);
    ASSERT_EQ(got.brokers.size(), 1);
    EXPECT_EQ(got.brokers[0], (MetadataBroker{2, "b2", 9092, std::nullopt}));
    EXPECT_EQ(got.cluster_id, std::optional<String>{"cid"});
    EXPECT_EQ(got.controller_id, 2);
    ASSERT_EQ(got.topics.size(), 1);
    EXPECT_EQ(got.topics[0].name, std::optional<String>{"t1"});
    EXPECT_TRUE(got.topics[0].topic_id.isZero());
    ASSERT_EQ(got.topics[0].partitions.size(), 1);
    const auto & partition = got.topics[0].partitions[0];
    EXPECT_EQ(partition.partition_index, 3);
    EXPECT_EQ(partition.leader_id, 2);
    EXPECT_EQ(partition.leader_epoch, -1);
    EXPECT_EQ(partition.replica_nodes, (VectorWithMemoryTracking<Int32>{2, 5}));
    EXPECT_EQ(partition.isr_nodes, (VectorWithMemoryTracking<Int32>{2}));
    EXPECT_TRUE(partition.offline_replicas.empty());

    /// And the encoder produces the same bytes.
    Writer w;
    got.encode(w, 4);
    EXPECT_EQ(w.view(), wire);
}

/// The arrays of a response are not nullable. A response with a null one is refused, and is not read as a
/// cluster without brokers or a topic without partitions.
TEST(KafkaClientMetadata, MetadataResponseWithANullArrayIsRefused)
{
    const auto expect_refused = [](const String & wire, Int16 version)
    {
        Reader r(wire);
        try
        {
            MetadataResponse::decode(r, version);
            FAIL() << "expected throw";
        }
        catch (const DB::Kafka::Exception & e)
        {
            EXPECT_EQ(e.getKind(), DB::Kafka::ErrorKind::Protocol);
        }
    };

    /// v4, not flexible: the brokers are null.
    expect_refused(
        bytes({
            0x00, 0x00, 0x00, 0x00,                    // throttle_time_ms
            0xFF, 0xFF, 0xFF, 0xFF,                    // brokers: null
            0xFF, 0xFF,                                // cluster_id: null
            0x00, 0x00, 0x00, 0x02,                    // controller_id
            0x00, 0x00, 0x00, 0x00,                    // topics: 0 elements
        }),
        4);

    /// v4: the partitions of a topic are null.
    expect_refused(
        bytes({
            0x00, 0x00, 0x00, 0x00,                    // throttle_time_ms
            0x00, 0x00, 0x00, 0x00,                    // brokers: 0 elements
            0xFF, 0xFF,                                // cluster_id: null
            0x00, 0x00, 0x00, 0x02,                    // controller_id
            0x00, 0x00, 0x00, 0x01,                    // topics: 1 element
            0x00, 0x00,                                //   error_code
            0x00, 0x02, 't', '1',                      //   name
            0x00,                                      //   is_internal
            0xFF, 0xFF, 0xFF, 0xFF,                    //   partitions: null
        }),
        4);

    /// v9, flexible: the brokers are null.
    expect_refused(
        bytes({
            0x00, 0x00, 0x00, 0x00,                    // throttle_time_ms
            0x00,                                      // brokers: null
            0x00,                                      // cluster_id: null
            0x00, 0x00, 0x00, 0x02,                    // controller_id
            0x01,                                      // topics: 0 elements
            0x00, 0x00, 0x00, 0x00,                    // cluster_authorized_operations (v8 to v10)
            0x00,                                      // tagged fields
        }),
        9);
}

TEST(KafkaClientMetadata, MetadataResponseDecodesByteExactAtV7)
{
    /// What a Kafka 2.2 broker sends: leader epoch and offline replicas, but
    /// no authorized operations yet.
    const String wire = bytes({
        0x00, 0x00, 0x00, 0x00,                    // throttle_time_ms
        0x00, 0x00, 0x00, 0x01,                    // brokers: 1 element
        0x00, 0x00, 0x00, 0x01,                    //   node_id 1
        0x00, 0x02, 'b', '1',                      //   host
        0x00, 0x00, 0x23, 0x84,                    //   port 9092
        0x00, 0x01, 'r',                           //   rack
        0xFF, 0xFF,                                // cluster_id: null
        0x00, 0x00, 0x00, 0x01,                    // controller_id
        0x00, 0x00, 0x00, 0x01,                    // topics: 1 element
        0x00, 0x05,                                //   error_code: LEADER_NOT_AVAILABLE
        0x00, 0x01, 't',                           //   name
        0x01,                                      //   is_internal
        0x00, 0x00, 0x00, 0x01,                    //   partitions: 1 element
        0x00, 0x00,                                //     error_code
        0x00, 0x00, 0x00, 0x00,                    //     partition_index
        0x00, 0x00, 0x00, 0x01,                    //     leader_id
        0x00, 0x00, 0x00, 0x09,                    //     leader_epoch
        0x00, 0x00, 0x00, 0x01,                    //     replica_nodes: 1 element
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x00, 0x00, 0x01,                    //     isr_nodes: 1 element
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x00, 0x00, 0x01,                    //     offline_replicas: 1 element
        0x00, 0x00, 0x00, 0x04,
    });

    Reader r(wire);
    const auto got = MetadataResponse::decode(r, 7);
    EXPECT_TRUE(r.empty());

    ASSERT_EQ(got.brokers.size(), 1);
    EXPECT_EQ(got.brokers[0].rack, std::optional<String>{"r"});
    EXPECT_EQ(got.cluster_id, std::nullopt);
    ASSERT_EQ(got.topics.size(), 1);
    EXPECT_EQ(got.topics[0].error_code, 5);
    EXPECT_TRUE(got.topics[0].is_internal);
    ASSERT_EQ(got.topics[0].partitions.size(), 1);
    EXPECT_EQ(got.topics[0].partitions[0].leader_epoch, 9);
    EXPECT_EQ(got.topics[0].partitions[0].offline_replicas, (VectorWithMemoryTracking<Int32>{4}));

    Writer w;
    got.encode(w, 7);
    EXPECT_EQ(w.view(), wire);
}

TEST(KafkaClientMetadata, MetadataResponseRoundTripsAtEverySupportedVersion)
{
    for (Int16 version = MetadataRequest::min_version; version <= MetadataRequest::max_version; ++version)
    {
        MetadataResponse resp;
        resp.throttle_time_ms = 0;
        resp.brokers = {{1, "broker-1", 9092, std::optional<String>{"rack-a"}}};
        resp.cluster_id = "cluster-id";
        resp.controller_id = 1;

        MetadataPartition partition;
        partition.error_code = 0;
        partition.partition_index = 0;
        partition.leader_id = 1;
        partition.leader_epoch = 5;
        partition.replica_nodes = {1};
        partition.isr_nodes = {1};
        partition.offline_replicas = {7};

        MetadataTopic topic;
        topic.error_code = 0;
        topic.name = "topic-a";
        topic.topic_id = topicIDFromLowByte(1);
        topic.is_internal = false;
        topic.partitions = {partition};
        topic.topic_authorized_operations = INT32_MIN;
        resp.topics = {topic};

        const String frame = buildFrame([&](Writer & w)
        {
            ResponseHeader{11}.encode(w, MetadataRequest::responseHeaderFlexible(version));
            resp.encode(w, version);
        });

        /// Fields that are not on the wire in this version decode as "unknown":
        /// the topic UUID (v10+) as zero, the leader epoch (v7+) as -1, the
        /// offline replicas (v5+) as empty, the authorized operations (v8+)
        /// as the default of the struct.
        MetadataResponse expected = resp;
        if (version < 10)
            expected.topics[0].topic_id = TopicID{};
        if (version < 8)
            expected.topics[0].topic_authorized_operations = MetadataTopic{}.topic_authorized_operations;
        if (version < 7)
            expected.topics[0].partitions[0].leader_epoch = -1;
        if (version < 5)
            expected.topics[0].partitions[0].offline_replicas.clear();

        Reader r(frame);
        const auto size = r.readInt32();
        EXPECT_EQ(static_cast<size_t>(size), r.remaining());
        const auto header = ResponseHeader::decode(r, MetadataRequest::responseHeaderFlexible(version));
        EXPECT_EQ(header.correlation_id, 11);
        const auto got = MetadataResponse::decode(r, version);
        EXPECT_EQ(got, expected);
        EXPECT_TRUE(r.empty());
    }
}

TEST(KafkaClientMetadata, ADenseArrayOfAResponseIsRefusedByTheMemoryLimit)
{
    /// A broker takes eleven bytes in a response of version 9 and `sizeof(MetadataBroker)` bytes in memory, so
    /// a response that is within the limit of a frame can be several times as large when it is decoded. The
    /// arrays of the messages are containers with memory tracking: the limit of memory refuses them while
    /// they grow, where plain ones would be counted and not refused.
    constexpr size_t count = 100'000;
    MetadataResponse dense;
    dense.brokers.resize(count);
    Writer w;
    dense.encode(w, 9);
    const String bytes = w.take();

    constexpr Int64 limit = 4 << 20;
    ASSERT_LT(bytes.size(), static_cast<size_t>(limit) / 2);
    ASSERT_GT(count * sizeof(MetadataBroker), static_cast<size_t>(limit));

    const auto decode = [&]
    {
        Reader r(bytes);
        EXPECT_EQ(MetadataResponse::decode(r, 9).brokers.size(), count);
    };
    EXPECT_TRUE(DB::Kafka::Tests::memoryLimitRefuses(limit, decode));
    /// With room for them, the same bytes are the brokers.
    EXPECT_FALSE(DB::Kafka::Tests::memoryLimitRefuses(Int64{1} << 30, decode));
}

TEST(KafkaClientMetadata, MetadataCodecRejectsUnsupportedVersions)
{
    MetadataRequest req;
    Writer w;
    EXPECT_THROW(req.encode(w, 3), DB::Kafka::Exception);
    EXPECT_THROW(req.encode(w, 13), DB::Kafka::Exception);

    /// The header flavour follows the flexible boundary (v9).
    EXPECT_FALSE(MetadataRequest::flexible(8));
    EXPECT_FALSE(MetadataRequest::responseHeaderFlexible(8));
    EXPECT_TRUE(MetadataRequest::flexible(9));
    EXPECT_TRUE(MetadataRequest::responseHeaderFlexible(9));
}
