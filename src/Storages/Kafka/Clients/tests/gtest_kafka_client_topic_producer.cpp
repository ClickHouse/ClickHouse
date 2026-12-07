#include <gtest/gtest.h>

#include <Storages/Kafka/Clients/Cluster.h>
#include <Storages/Kafka/Clients/Partitioner.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Produce.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>
#include <Storages/Kafka/Clients/TopicProducer.h>

#include "ScriptedTransport.h"

#include <algorithm>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>

using namespace DB::Kafka;
using namespace DB::Kafka::Protocol;
using DB::Kafka::Tests::ScriptedTransport;
using DB::Kafka::Tests::SharedScriptedTransport;

namespace
{

const auto short_timeout = std::chrono::milliseconds{200};
/// For the calls that return as soon as they are done.
const auto long_timeout = std::chrono::seconds{30};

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
        {toWire(APIKey::Produce), 3, 12},
    };
    return frameResponse(1, false, [&](Writer & w) { response.encode(w, 3); });
}

/// Metadata for topic "t" with `partition_count` partitions, all led by node 1.
String metadataFrame(Int32 correlation_id, Int32 partition_count)
{
    MetadataResponse response;
    response.brokers = {{1, "leader-host", 11111, std::nullopt}};
    response.cluster_id = "cid";
    response.controller_id = 1;
    MetadataTopic topic;
    topic.name = "t";
    for (Int32 i = 0; i < partition_count; ++i)
    {
        MetadataPartition partition;
        partition.partition_index = i;
        partition.leader_id = 1;
        partition.leader_epoch = 1;
        topic.partitions.push_back(partition);
    }
    response.topics = {topic};
    return frameResponse(correlation_id, true, [&](Writer & w) { response.encode(w, 12); });
}

String produceAckFrame(Int32 correlation_id, Int32 partition, Int64 base_offset)
{
    ProduceResponse response;
    ProducePartitionResponse presp;
    presp.index = partition;
    presp.base_offset = base_offset;
    response.responses = {{"t", {presp}}};
    return frameResponse(correlation_id, true, [&](Writer & w) { response.encode(w, 9); });
}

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
            add(std::move(frames));
    }

    /// One more connection that the cluster can open.
    void add(std::vector<String> frames)
    {
        auto transport = std::make_shared<ScriptedTransport>();
        for (auto & frame : frames)
            transport->script(std::move(frame));
        transports.push_back(transport);
        pending->push_back(std::move(transport));
    }

    /// One more connection: the broker takes it and does not answer, and the client waits for it as long
    /// as it would wait for a socket.
    void addSilent()
    {
        add({});
        transports.back()->wait_for_silent_broker = true;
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

/// The single produce request a leader connection carried: its target
/// partition and the record values, in order.
struct SentProduce
{
    Int32 partition = 0;
    std::vector<String> values;
};

/// Decodes the produce request written on a leader transport; nullopt when
/// the transport never served one (never connected, or handshake only).
std::optional<SentProduce> decodeProduce(const ScriptedTransport & transport)
{
    const auto frames = transport.writtenFrames();
    if (frames.size() < 2)
        return std::nullopt;
    Reader r(frames[1]);
    RequestHeader::decode(r, true);
    const auto request = ProduceRequest::decode(r, 9);
    SentProduce sent;
    sent.partition = request.topic_data[0].partition_data[0].index;
    for (const auto & batch : decodeBatches(*request.topic_data[0].partition_data[0].records).batches)
        for (const auto & record : batch.records)
            sent.values.emplace_back(record.value ? std::string_view(*record.value) : std::string_view());
    return sent;
}

bool contains(const std::vector<String> & values, const String & value)
{
    return std::find(values.begin(), values.end(), value) != values.end();
}

std::vector<Record> makeUnkeyedRecords(size_t n)
{
    std::vector<Record> records(n);
    for (size_t i = 0; i < n; ++i)
    {
        records[i].value = RecordBytes("u" + std::to_string(i));
        records[i].timestamp_ms = 1'000 + static_cast<Int64>(i);
    }
    return records;
}

}

TEST(KafkaClientTopicProducer, KeyedRecordsRouteByMurmur2)
{
    constexpr Int32 partition_count = 3;

    /// Two records per key plus one empty-string key (an empty string is a
    /// key, not "unkeyed"). The expected partitions come from the same public
    /// functions the producer uses; these keys cover all three partitions.
    const std::vector<String> keys = {"k1", "k2", "k3"};
    std::map<Int32, size_t> expected_counts;
    for (const auto & key : keys)
        expected_counts[partitionForKey(key, partition_count)] += 2;
    expected_counts[partitionForKey("", partition_count)] += 1;
    ASSERT_EQ(expected_counts.size(), 3u);

    /// Control connection (metadata), then one leader connection per target
    /// partition — opened in ascending partition order, each acking its
    /// single produce request with a partition-tagged base offset.
    std::vector<std::vector<String>> scripts;
    scripts.push_back({apiVersionsFrame(), metadataFrame(2, partition_count)});
    for (const auto & [partition, count] : expected_counts)
        scripts.push_back({apiVersionsFrame(), produceAckFrame(2, partition, 100 + partition)});
    Rig rig(std::move(scripts));

    TopicProducer producer(rig.cluster, "t", {});
    std::vector<Record> records;
    for (const auto & key : keys)
        for (int i = 0; i < 2; ++i)
        {
            Record record;
            record.key = RecordBytes(key);
            record.value = RecordBytes(key + "-v" + std::to_string(i));
            record.timestamp_ms = 1'000;
            records.push_back(record);
        }
    Record empty_key;
    empty_key.key = RecordBytes{};
    empty_key.value = "empty-key";
    empty_key.timestamp_ms = 1'000;
    records.push_back(empty_key);

    producer.send(records, short_timeout);
    EXPECT_EQ(producer.inFlight(), 3u);

    const auto acks = producer.flush(short_timeout);
    ASSERT_EQ(acks.size(), 3u);
    std::map<Int32, size_t> acked_counts;
    for (const auto & ack : acks)
    {
        acked_counts[ack.partition] += ack.record_count;
        EXPECT_EQ(ack.base_offset, 100 + ack.partition);
    }
    EXPECT_EQ(acked_counts, expected_counts);
    EXPECT_EQ(producer.inFlight(), 0u);
}

TEST(KafkaClientTopicProducer, UnkeyedRecordsStickToOnePartition)
{
    constexpr Int32 partition_count = 3;

    /// The sticky partition is random, so its ack cannot be scripted up
    /// front: pre-script only the handshakes, decode the produce request
    /// after send() to learn the chosen partition, then script its ack.
    std::vector<std::vector<String>> scripts;
    scripts.push_back({apiVersionsFrame(), metadataFrame(2, partition_count)});
    for (Int32 i = 0; i < partition_count; ++i)
        scripts.push_back({apiVersionsFrame()});
    Rig rig(std::move(scripts));

    TopicProducer producer(rig.cluster, "t", {});
    const auto records = makeUnkeyedRecords(6);
    producer.send(records, short_timeout);
    EXPECT_EQ(producer.inFlight(), 1u);

    /// Exactly one leader connection carries exactly one produce request
    /// with all six records, to one in-range partition.
    std::vector<SentProduce> sent;
    std::vector<ScriptedTransport *> used;
    for (size_t i = 1; i < rig.transports.size(); ++i)
        if (const auto produce = decodeProduce(*rig.transports[i]))
        {
            sent.push_back(*produce);
            used.push_back(rig.transports[i].get());
        }
    ASSERT_EQ(sent.size(), 1u);
    EXPECT_GE(sent[0].partition, 0);
    EXPECT_LT(sent[0].partition, partition_count);
    EXPECT_EQ(sent[0].values.size(), records.size());
    EXPECT_EQ(used[0]->writtenFrames().size(), 2u); // APIVersions + one produce

    used[0]->script(produceAckFrame(2, sent[0].partition, 42));
    const auto acks = producer.flush(short_timeout);
    ASSERT_EQ(acks.size(), 1u);
    EXPECT_EQ(acks[0].partition, sent[0].partition);
    EXPECT_EQ(acks[0].record_count, records.size());
    EXPECT_EQ(acks[0].base_offset, 42);
}

TEST(KafkaClientTopicProducer, MixedKeysAndUnkeyed)
{
    constexpr Int32 partition_count = 3;
    const String key_a = "k1";
    const String key_b = "k2";
    const Int32 partition_a = partitionForKey(key_a, partition_count);
    const Int32 partition_b = partitionForKey(key_b, partition_count);
    ASSERT_NE(partition_a, partition_b);

    std::vector<std::vector<String>> scripts;
    scripts.push_back({apiVersionsFrame(), metadataFrame(2, partition_count)});
    for (Int32 i = 0; i < partition_count; ++i)
        scripts.push_back({apiVersionsFrame()});
    Rig rig(std::move(scripts));

    TopicProducer producer(rig.cluster, "t", {});
    std::vector<Record> records;
    Record keyed_a;
    keyed_a.key = RecordBytes(key_a);
    keyed_a.value = "va";
    keyed_a.timestamp_ms = 1'000;
    records.push_back(keyed_a);
    for (const auto & unkeyed : makeUnkeyedRecords(3))
        records.push_back(unkeyed);
    Record keyed_b;
    keyed_b.key = RecordBytes(key_b);
    keyed_b.value = "vb";
    keyed_b.timestamp_ms = 1'000;
    records.push_back(keyed_b);

    producer.send(records, short_timeout);

    /// Partition -> record values seen in produce requests on the wire.
    std::map<Int32, std::vector<String>> wire;
    std::map<Int32, ScriptedTransport *> transport_by_partition;
    for (size_t i = 1; i < rig.transports.size(); ++i)
        if (const auto produce = decodeProduce(*rig.transports[i]))
        {
            wire[produce->partition] = produce->values;
            transport_by_partition[produce->partition] = rig.transports[i].get();
        }

    /// Keyed records land on their murmur2 partitions...
    ASSERT_TRUE(wire.contains(partition_a));
    ASSERT_TRUE(wire.contains(partition_b));
    EXPECT_TRUE(contains(wire[partition_a], "va"));
    EXPECT_TRUE(contains(wire[partition_b], "vb"));

    /// ...and the unkeyed ones all sit on exactly one partition (it may
    /// coincide with a keyed one — the sticky pick is random).
    Int32 unkeyed_partition = -1;
    size_t unkeyed_seen = 0;
    for (const auto & [partition, values] : wire)
        for (const auto & value : values)
            if (value.starts_with("u"))
            {
                if (unkeyed_partition == -1)
                    unkeyed_partition = partition;
                EXPECT_EQ(partition, unkeyed_partition);
                ++unkeyed_seen;
            }
    ASSERT_NE(unkeyed_partition, -1);
    EXPECT_EQ(unkeyed_seen, 3u);

    /// Ack every produce request and check the tagged flush results.
    for (const auto & [partition, transport] : transport_by_partition)
        transport->script(produceAckFrame(2, partition, 200 + partition));
    const auto acks = producer.flush(short_timeout);
    ASSERT_EQ(acks.size(), wire.size());
    size_t total_records = 0;
    for (const auto & ack : acks)
    {
        EXPECT_EQ(ack.base_offset, 200 + ack.partition);
        EXPECT_EQ(ack.record_count, wire[ack.partition].size());
        total_records += ack.record_count;
    }
    EXPECT_EQ(total_records, records.size());
}

TEST(KafkaClientTopicProducer, ATopicWithoutPartitionsFailsAfterThePropagationTimeout)
{
    /// A topic that is being created has no partitions in the first answers of the brokers, so
    /// the records wait for them. With no time to wait, the first answer is the final one.
    Rig rig({
        {apiVersionsFrame(), metadataFrame(2, 0)},
    });

    TopicProducer producer(rig.cluster, "t", {.topic_propagation_timeout = std::chrono::milliseconds{0}});
    try
    {
        producer.send(makeUnkeyedRecords(3), long_timeout);
        FAIL() << "expected an error for a topic with no partitions";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Broker);
        EXPECT_EQ(e.getBrokerCode(), BrokerError::UNKNOWN_TOPIC_OR_PARTITION);
        EXPECT_NE(e.message().find("Cannot deliver 3 record(s): topic 't' does not exist"), String::npos) << e.message();
    }
    /// The records are given up.
    EXPECT_EQ(producer.queued(), 0u);
}

TEST(KafkaClientTopicProducer, RecordsWaitForTheBrokersThatAreNotReachable)
{
    /// Nothing is requested from the brokers before the first record.
    Rig rig(std::vector<std::vector<String>>{});
    TopicProducer producer(rig.cluster, "t", {.retry_backoff = std::chrono::milliseconds{1}});

    /// No broker is reachable: the producer takes the records and keeps asking.
    try
    {
        producer.send(makeUnkeyedRecords(2), std::chrono::milliseconds{1});
        FAIL() << "expected a timeout";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Timeout);
    }
    EXPECT_EQ(producer.queued(), 1u);
    EXPECT_EQ(producer.inFlight(), 0u);

    /// The brokers are back: the records that waited are routed and delivered.
    rig.add({apiVersionsFrame(), metadataFrame(2, 1)});
    rig.add({apiVersionsFrame(), produceAckFrame(2, 0, 7)});
    const auto acks = producer.flush(long_timeout);
    ASSERT_EQ(acks.size(), 1u);
    EXPECT_EQ(acks[0].partition, 0);
    EXPECT_EQ(acks[0].base_offset, 7);
    EXPECT_EQ(acks[0].record_count, 2u);
    EXPECT_EQ(producer.queued(), 0u);

    const auto sent = decodeProduce(*rig.transports[1]);
    ASSERT_TRUE(sent.has_value());
    EXPECT_EQ(sent->values, (std::vector<String>{"u0", "u1"}));
}

TEST(KafkaClientTopicProducer, TheDeliveryTimeoutIsFinalForTheRecordsThatWaitForTheBrokers)
{
    Rig rig(std::vector<std::vector<String>>{});
    TopicProducer producer(
        rig.cluster, "t", {.delivery_timeout = std::chrono::milliseconds{1}, .retry_backoff = std::chrono::milliseconds{1}});

    try
    {
        producer.send(makeUnkeyedRecords(2), long_timeout);
        FAIL() << "expected the final error of the delivery";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Connection);
        EXPECT_NE(e.message().find("Cannot deliver 2 record(s) to topic 't' in 1 ms"), String::npos) << e.message();
    }
    EXPECT_EQ(producer.queued(), 0u);
}

TEST(KafkaClientTopicProducer, ABrokerThatDoesNotAnswerIsNotWaitedForLongerThanTheRecordsCanWait)
{
    /// A broker that takes a connection and does not answer is waited for as long as the timeout of the step
    /// says: 30 seconds for a request, 10 seconds for a connection. The records are given up between the
    /// steps, so a step must end when they cannot wait any longer.
    const auto delivery_timeout = std::chrono::seconds{5};
    const TopicProducer::Options options{.delivery_timeout = delivery_timeout, .retry_backoff = std::chrono::milliseconds{1}};

    auto expect_timeout = [](TopicProducer & producer)
    {
        try
        {
            producer.send(makeUnkeyedRecords(1), std::chrono::milliseconds{1});
            FAIL() << "expected a timeout";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Timeout) << e.message();
        }
    };

    {
        /// The bootstrap broker does not answer the handshake: the records wait for the partitions of the topic.
        Rig rig(std::vector<std::vector<String>>{});
        rig.add({});
        TopicProducer producer(rig.cluster, "t", options);
        expect_timeout(producer);
        ASSERT_FALSE(rig.transports[0]->waits.empty());
        EXPECT_LE(rig.transports[0]->waits.front(), delivery_timeout);
        EXPECT_GT(rig.transports[0]->waits.front(), delivery_timeout / 2);
    }
    {
        /// The leader of the partition does not answer the handshake: the batch waits for the connection.
        Rig rig({
            {apiVersionsFrame(), metadataFrame(2, 1)},
        });
        rig.add({});
        TopicProducer producer(rig.cluster, "t", options);
        expect_timeout(producer);
        ASSERT_FALSE(rig.transports[1]->waits.empty());
        EXPECT_LE(rig.transports[1]->waits.front(), delivery_timeout);
        EXPECT_GT(rig.transports[1]->waits.front(), delivery_timeout / 2);
    }
    {
        /// Records without a limit of the delivery wait for the handshake as long as the setup of a connection
        /// may take: the request for the partitions has more time, and it is for the other brokers to ask.
        Rig rig(std::vector<std::vector<String>>{});
        rig.add({});
        TopicProducer producer(rig.cluster, "t", {.delivery_timeout = std::nullopt, .retry_backoff = std::chrono::milliseconds{1}});
        expect_timeout(producer);
        ASSERT_FALSE(rig.transports[0]->waits.empty());
        EXPECT_LE(rig.transports[0]->waits.front(), rig.cluster.getConfig().connect_timeout);
        EXPECT_GT(rig.transports[0]->waits.front(), rig.cluster.getConfig().connect_timeout / 2);
    }
}

TEST(KafkaClientTopicProducer, TheEndOfTheDeliveryTimeIsNotTheReasonOfTheFailure)
{
    /// The last attempt before the records are given up has only the time that is left to them: a millisecond,
    /// if the attempts went one after another. It ends by a timeout, which is not a failure of the brokers.
    /// The error of the delivery names what the attempts before it failed with, and after that the last
    /// attempt, if a broker was silent in it for long.
    const String refused = "Test scripted no further connections";
    const String silent = "Scripted transport has no more data";
    const auto delivery_timeout = std::chrono::milliseconds{300};
    const TopicProducer::Options options{.delivery_timeout = delivery_timeout, .retry_backoff = std::chrono::milliseconds{1}};

    /// A call without time makes one attempt.
    auto send_one_record = [](TopicProducer & producer) -> String
    {
        try
        {
            producer.send(makeUnkeyedRecords(1), std::chrono::milliseconds{0});
            ADD_FAILURE() << "expected an error";
        }
        catch (const Exception & e)
        {
            return e.message();
        }
        return {};
    };

    auto final_error = [](auto && call) -> String
    {
        try
        {
            call();
            ADD_FAILURE() << "expected the final error of the delivery";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Connection) << e.message();
            return e.message();
        }
        return {};
    };

    /// Whether the broker was silent for most of the time of the record. It was not, if the host stalled the test.
    auto was_silent_for_long = [&](const ScriptedTransport & transport)
    {
        return !transport.waits.empty() && transport.waits.front() >= delivery_timeout / 2;
    };

    auto expect_the_last_attempt = [&](const String & message)
    {
        const auto pos = message.find("; the last attempt did not finish in ");
        ASSERT_NE(pos, String::npos) << message;
        EXPECT_NE(message.find(silent, pos), String::npos) << message;
    };

    {
        /// No broker takes a connection, and the record waits for the partitions of the topic. Then a broker
        /// takes the connection and is silent until the record cannot wait any longer.
        Rig rig(std::vector<std::vector<String>>{});
        TopicProducer producer(rig.cluster, "t", options);
        send_one_record(producer);
        rig.addSilent();
        const auto message = final_error([&] { producer.flush(long_timeout); });
        EXPECT_NE(message.find("Cannot deliver 1 record(s) to topic 't' in 300 ms: " + refused), String::npos) << message;
        if (was_silent_for_long(*rig.transports[0]))
            expect_the_last_attempt(message);
    }
    {
        /// The same with the leader of the partition: the batch waits for the connection.
        Rig rig({
            {apiVersionsFrame(), metadataFrame(2, 1)},
        });
        TopicProducer producer(rig.cluster, "t", options);
        send_one_record(producer);
        rig.addSilent();
        const auto message = final_error([&] { producer.flush(long_timeout); });
        EXPECT_NE(message.find("Cannot deliver 1 record(s) in 1 batch(es) to t[0] in 300 ms: " + refused), String::npos) << message;
        if (was_silent_for_long(*rig.transports[1]))
            expect_the_last_attempt(message);
    }
    {
        /// The reason, and the pause after the last attempt, are about the records that waited: the ones that
        /// come after they were given up get neither.
        Rig rig(std::vector<std::vector<String>>{});
        TopicProducer producer(
            rig.cluster, "t", {.delivery_timeout = std::chrono::milliseconds{1}, .retry_backoff = std::chrono::seconds{10}});
        final_error([&] { producer.send(makeUnkeyedRecords(1), long_timeout); });
        rig.addSilent();
        /// Either the record is given up already, or the call is out of time after an attempt with the silent broker.
        const auto message = send_one_record(producer);
        EXPECT_FALSE(message.empty());
        EXPECT_EQ(message.find(refused), String::npos) << message;
        EXPECT_EQ(message.find("()"), String::npos) << message;
    }
}

TEST(KafkaClientTopicProducer, WithoutADeliveryTimeoutTheRecordsWaitForTheBrokers)
{
    /// No broker is reachable.
    Rig rig(std::vector<std::vector<String>>{});
    /// `message.timeout.ms = 0` of librdkafka: no limit.
    TopicProducer producer(rig.cluster, "t", {.delivery_timeout = std::nullopt, .retry_backoff = std::chrono::milliseconds{1}});

    for (size_t i = 0; i < 3; ++i)
    {
        try
        {
            if (i == 0)
                producer.send(makeUnkeyedRecords(2), std::chrono::milliseconds{10});
            else
                producer.pump(std::chrono::milliseconds{10});
            FAIL() << "expected a timeout";
        }
        catch (const Exception & e)
        {
            /// Only the time of the call is over: the records are not given up.
            EXPECT_EQ(e.getKind(), ErrorKind::Timeout) << e.message();
        }
        /// The records that wait for the partitions of the topic are counted as one batch.
        EXPECT_EQ(producer.queued(), 1u);
    }
}

TEST(KafkaClientTopicProducer, TheDefaultPartitionerOfLibrdkafkaRoutesByCRC32)
{
    constexpr Int32 partition_count = 3;
    const String key = "k1";
    const auto key_partition = static_cast<Int32>(crc32(key) % partition_count);

    std::vector<std::vector<String>> scripts;
    scripts.push_back({apiVersionsFrame(), metadataFrame(2, partition_count)});
    for (Int32 i = 0; i < partition_count; ++i)
        scripts.push_back({apiVersionsFrame()});
    Rig rig(std::move(scripts));

    TopicProducer producer(rig.cluster, "t", {.partitioner = PartitionerType::ConsistentRandom});

    /// A key, an empty key and no key: the last two go to the sticky partition together.
    std::vector<Record> records(3);
    records[0].key = RecordBytes(key);
    records[0].value = "keyed";
    records[1].key = RecordBytes{};
    records[1].value = "empty-key";
    records[2].value = "no-key";
    for (auto & record : records)
        record.timestamp_ms = 1'000;
    producer.send(records, short_timeout);

    std::map<Int32, std::vector<String>> wire;
    for (size_t i = 1; i < rig.transports.size(); ++i)
        if (const auto produce = decodeProduce(*rig.transports[i]))
            wire[produce->partition] = produce->values;

    ASSERT_TRUE(wire.contains(key_partition));
    EXPECT_TRUE(contains(wire[key_partition], "keyed"));

    Int32 sticky_partition = -1;
    for (const auto & [partition, values] : wire)
        if (contains(values, "empty-key"))
            sticky_partition = partition;
    ASSERT_NE(sticky_partition, -1);
    EXPECT_TRUE(contains(wire[sticky_partition], "no-key"));
}

TEST(KafkaClientTopicProducer, ATimeoutOfSendKeepsTheRecords)
{
    /// The partition has a window of one request, and its acknowledgement does not come: the
    /// second `send` cannot put its records on the wire in time. It still owns them.
    Rig rig({
        {apiVersionsFrame(), metadataFrame(2, 1)},
        {apiVersionsFrame()},
    });

    TopicProducer producer(rig.cluster, "t", {.max_in_flight = 1});
    producer.send(makeUnkeyedRecords(2), short_timeout);
    EXPECT_EQ(producer.inFlight(), 1u);

    try
    {
        producer.send(makeUnkeyedRecords(3), std::chrono::milliseconds{1});
        FAIL() << "expected a timeout";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Timeout);
    }
    EXPECT_EQ(producer.inFlight(), 1u);
    EXPECT_EQ(producer.queued(), 1u);

    /// The acknowledgement arrives: `pump` continues from where `send` stopped.
    rig.transports[1]->script(produceAckFrame(2, 0, 10));
    producer.pump(short_timeout);
    EXPECT_EQ(producer.queued(), 0u);
    EXPECT_EQ(producer.inFlight(), 1u);

    rig.transports[1]->script(produceAckFrame(3, 0, 12));
    const auto acks = producer.flush(short_timeout);
    ASSERT_EQ(acks.size(), 2u);
    EXPECT_EQ(acks[0].base_offset, 10);
    EXPECT_EQ(acks[0].record_count, 2u);
    EXPECT_EQ(acks[1].base_offset, 12);
    EXPECT_EQ(acks[1].record_count, 3u);
}

TEST(KafkaClientTopicProducer, ACallWithoutTimeMakesOneStepAndTheNextCallsGetToTheOtherPartitions)
{
    constexpr Int32 partition_count = 3;
    const std::vector<String> keys = {"k1", "k2", "k3"};
    std::set<Int32> partitions;
    for (const auto & key : keys)
        partitions.insert(partitionForKey(key, partition_count));
    ASSERT_EQ(partitions.size(), 3u);

    /// The connection for the metadata and one connection to the leader for every partition.
    Rig rig({
        {apiVersionsFrame(), metadataFrame(2, partition_count)},
        {apiVersionsFrame()},
        {apiVersionsFrame()},
        {apiVersionsFrame()},
    });

    TopicProducer producer(rig.cluster, "t", {});
    std::vector<Record> records;
    for (const auto & key : keys)
    {
        Record record;
        record.key = RecordBytes(key);
        record.value = RecordBytes(key + "-v");
        record.timestamp_ms = 1'000;
        records.push_back(record);
    }

    const auto no_time = std::chrono::milliseconds::zero();
    auto times_out = [&](auto && call)
    {
        try
        {
            call();
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Timeout);
            return true;
        }
        return false;
    };

    /// A step of a partition is to connect to its leader, which can take as long as the connection
    /// timeout. A call whose time is over makes one step, not one for every partition, so the
    /// caller gets the control back and can look whether its query is cancelled.
    EXPECT_TRUE(times_out([&] { producer.send(records, no_time); }));
    EXPECT_EQ(rig.pending->size(), 2u);
    /// The next calls start with the partitions that did not get their turn.
    EXPECT_TRUE(times_out([&] { producer.pump(no_time); }));
    EXPECT_EQ(rig.pending->size(), 1u);
    EXPECT_TRUE(times_out([&] { producer.pump(no_time); }));
    EXPECT_EQ(rig.pending->size(), 0u);
    EXPECT_EQ(producer.inFlight(), 0u);

    /// The same for sending: one partition in a call, every one in its turn.
    EXPECT_TRUE(times_out([&] { producer.pump(no_time); }));
    EXPECT_EQ(producer.inFlight(), 1u);
    EXPECT_TRUE(times_out([&] { producer.pump(no_time); }));
    EXPECT_EQ(producer.inFlight(), 2u);
    EXPECT_FALSE(times_out([&] { producer.pump(no_time); }));
    EXPECT_EQ(producer.inFlight(), 3u);
    EXPECT_EQ(producer.queued(), 0u);
}

namespace
{

/// The metadata is always too old with it, so every use of it asks the brokers.
ClientConfig configWithoutMetadataCache()
{
    auto config = Rig::makeConfig();
    config.metadata_max_age = std::chrono::milliseconds{0};
    return config;
}

/// A record whose key belongs to the last of three partitions.
Record recordForTheThirdPartition()
{
    for (size_t i = 0;; ++i)
    {
        const String key = "key" + std::to_string(i);
        if (partitionForKey(key, 3) == 2)
        {
            Record record;
            record.key = RecordBytes(key);
            record.value = RecordBytes("value of " + key);
            record.timestamp_ms = 1'000;
            return record;
        }
    }
}

}

TEST(KafkaClientTopicProducer, ThePartitionsThatAreAddedToTheTopicGetRecords)
{
    Rig rig(
        {
            /// The topic has one partition when the producer asks about it for the first time.
            {apiVersionsFrame(), metadataFrame(2, 1)},
            /// The connection of the first partition: the leader is looked up, and the record is written.
            {apiVersionsFrame(), metadataFrame(2, 1), produceAckFrame(3, 0, 100)},
            /// The producer asks about the partitions again, there are three of them now.
            /// The third partition takes the connection: its leader is looked up, and the record is written.
            {apiVersionsFrame(), metadataFrame(2, 3), metadataFrame(3, 3), produceAckFrame(4, 2, 200)},
        },
        configWithoutMetadataCache());

    TopicProducer producer(rig.cluster, "t", {});
    const auto record = recordForTheThirdPartition();

    producer.send({record}, short_timeout);
    auto acks = producer.flush(long_timeout);
    ASSERT_EQ(acks.size(), 1u);
    EXPECT_EQ(acks[0].partition, 0);
    EXPECT_EQ(acks[0].base_offset, 100);

    producer.send({record}, short_timeout);
    acks = producer.flush(long_timeout);
    ASSERT_EQ(acks.size(), 1u);
    EXPECT_EQ(acks[0].partition, 2);
    EXPECT_EQ(acks[0].base_offset, 200);
}

TEST(KafkaClientTopicProducer, RecordsDoNotDependOnTheBrokersTellingThePartitionsAgain)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2, 1)},
            /// No connection is left for the producer to ask about the partitions again,
            /// and the one of the partition takes the second record as well.
            {apiVersionsFrame(), metadataFrame(2, 1), produceAckFrame(3, 0, 100), produceAckFrame(4, 0, 101)},
        },
        configWithoutMetadataCache());

    TopicProducer producer(rig.cluster, "t", {});
    const auto record = recordForTheThirdPartition();

    producer.send({record}, short_timeout);
    auto acks = producer.flush(long_timeout);
    ASSERT_EQ(acks.size(), 1u);
    EXPECT_EQ(acks[0].base_offset, 100);

    producer.send({record}, short_timeout);
    acks = producer.flush(long_timeout);
    ASSERT_EQ(acks.size(), 1u);
    EXPECT_EQ(acks[0].partition, 0);
    EXPECT_EQ(acks[0].base_offset, 101);
}

TEST(KafkaClientTopicProducer, ABrokerThatDoesNotTellThePartitionsAgainIsWaitedForAsForAConnection)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2, 1)},
            {apiVersionsFrame(), metadataFrame(2, 1), produceAckFrame(3, 0, 100)},
            /// The broker that is asked about the partitions again takes the connection and is silent.
            {},
        },
        configWithoutMetadataCache());

    TopicProducer producer(rig.cluster, "t", {});
    producer.send({recordForTheThirdPartition()}, short_timeout);

    /// The record was on the wire before the broker was asked: APIVersions, Metadata and Produce.
    EXPECT_EQ(rig.transports[1]->writtenFrames().size(), 3u);
    /// The request is not what the record waits for, so it is not given the time of a request (30 seconds).
    ASSERT_EQ(rig.transports[2]->waits.size(), 1u);
    EXPECT_GT(rig.transports[2]->waits[0], std::chrono::milliseconds::zero());
    EXPECT_LE(rig.transports[2]->waits[0], Rig::makeConfig().connect_timeout);

    const auto acks = producer.flush(long_timeout);
    ASSERT_EQ(acks.size(), 1u);
    EXPECT_EQ(acks[0].base_offset, 100);
}

TEST(KafkaClientTopicProducer, AnExcludedTopicIsRefused)
{
    auto config = Rig::makeConfig();
    config.excluded_topics = {"^t$"};
    Cluster cluster(config, [] () -> std::unique_ptr<Net::Transport> { throw Exception(ErrorKind::Connection, "No connection is expected"); });
    try
    {
        TopicProducer producer(cluster, "t", {});
        FAIL() << "a producer for an excluded topic was created";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Config);
    }
}

TEST(KafkaClientTopicProducer, WithoutCollectingTheAcksNothingIsReturnedAboutTheDeliveredBatches)
{
    Rig rig({
        {apiVersionsFrame(), metadataFrame(2, 1)},
        {apiVersionsFrame(), produceAckFrame(2, 0, 0), produceAckFrame(3, 0, 6)},
    });

    TopicProducer::Options options;
    options.collect_acks = false;
    TopicProducer producer(rig.cluster, "t", options);
    producer.send(makeUnkeyedRecords(6), short_timeout);
    producer.send(makeUnkeyedRecords(6), short_timeout);
    /// The batches are delivered (the wait for them ends), and the producer has kept nothing about them.
    EXPECT_TRUE(producer.flush(short_timeout).empty());
    EXPECT_EQ(producer.inFlight(), 0u);
    EXPECT_TRUE(producer.poll().empty());
    EXPECT_EQ(rig.transports[1]->writtenFrames().size(), 3u); // APIVersions + 2 produce
}
