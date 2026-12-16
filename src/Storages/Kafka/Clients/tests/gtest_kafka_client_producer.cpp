#include <gtest/gtest.h>

#include <Storages/Kafka/Clients/Cluster.h>
#include <Storages/Kafka/Clients/PartitionProducer.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Compression.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>
#include <Storages/Kafka/Clients/Protocol/Messages/Produce.h>
#include <Storages/Kafka/Clients/Protocol/Messages/SASL.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>

#include "ScriptedTransport.h"

#include <pcg_random.hpp>

#include <deque>
#include <functional>
#include <memory>
#include <thread>

using namespace DB::Kafka;
using namespace DB::Kafka::Protocol;
using DB::Kafka::Tests::ScriptedTransport;
using DB::Kafka::Tests::SharedScriptedTransport;

namespace
{

const auto short_timeout = std::chrono::milliseconds{200};
/// For the cases where the producer has to wait before it sends a batch again.
const auto long_timeout = std::chrono::milliseconds{10'000};
/// The limit of a batch in the tests that wait until it is over. The calls before the wait have to fit
/// into it, also in a slow build on a busy machine.
const auto short_delivery_timeout = std::chrono::milliseconds{200};
const auto no_backoff = std::chrono::milliseconds{1};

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

String metadataFrame(Int32 correlation_id, const String & leader_host = "leader-host")
{
    MetadataResponse response;
    response.brokers = {{1, leader_host, 11111, std::nullopt}};
    response.cluster_id = "cid";
    response.controller_id = 1;
    MetadataTopic topic;
    topic.name = "t";
    MetadataPartition partition;
    partition.partition_index = 0;
    partition.leader_id = 1;
    partition.leader_epoch = 1;
    topic.partitions = {partition};
    response.topics = {topic};
    return frameResponse(correlation_id, true, [&](Writer & w) { response.encode(w, 12); });
}

String produceAckFrame(Int32 correlation_id, Int64 base_offset, Int16 error = 0)
{
    ProduceResponse response;
    ProducePartitionResponse partition;
    partition.index = 0;
    partition.error_code = error;
    partition.base_offset = base_offset;
    response.responses = {{"t", {partition}}};
    return frameResponse(correlation_id, true, [&](Writer & w) { response.encode(w, 9); });
}

/// What a broker with SASL answers to a new connection, and then `after`. The handshake takes the
/// correlation ids 1 to 3, so the first request after it has 4. The session of the connection lasts
/// `session_lifetime_ms` (KIP-368); zero: the broker tells no lifetime.
std::vector<String> connectionWithSASL(Int64 session_lifetime_ms, std::vector<String> after)
{
    APIVersionsResponse versions;
    versions.api_keys = {
        {toWire(APIKey::APIVersions), 0, 4},
        {toWire(APIKey::Metadata), 0, 13},
        {toWire(APIKey::Produce), 3, 12},
        {toWire(APIKey::SASLHandshake), 0, 1},
        {toWire(APIKey::SASLAuthenticate), 0, 1},
    };
    SASLHandshakeResponse handshake;
    handshake.mechanisms = {"PLAIN"};
    SASLAuthenticateResponse authenticate;
    authenticate.session_lifetime_ms = session_lifetime_ms;

    std::vector<String> frames = {
        frameResponse(1, false, [&](Writer & w) { versions.encode(w, 3); }),
        frameResponse(2, false, [&](Writer & w) { handshake.encode(w, 1); }),
        frameResponse(3, false, [&](Writer & w) { authenticate.encode(w, 1); }),
    };
    for (auto & frame : after)
        frames.push_back(std::move(frame));
    return frames;
}

struct Rig
{
    std::shared_ptr<std::deque<std::shared_ptr<ScriptedTransport>>> pending;
    std::vector<std::shared_ptr<ScriptedTransport>> transports;
    Cluster cluster;

    explicit Rig(std::vector<std::vector<String>> scripts, bool leader_readable = true, ClientConfig config = makeConfig())
        : pending(std::make_shared<std::deque<std::shared_ptr<ScriptedTransport>>>())
        , cluster(std::move(config), [this] { return next(); })
    {
        for (size_t i = 0; i < scripts.size(); ++i)
        {
            auto transport = std::make_shared<ScriptedTransport>();
            for (auto & frame : scripts[i])
                transport->script(std::move(frame));
            if (i > 0 && !leader_readable)
                transport->setReadableProbe(false);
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

    static ClientConfig makeConfigWithSASL()
    {
        auto config = makeConfig();
        config.security_protocol = SecurityProtocol::SASLPlaintext;
        config.sasl = SASLPlainConfig{.username = "user", .password = "secret", .authorization_id = ""};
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

std::vector<Record> makeRecords(size_t n, const String & prefix = "v")
{
    std::vector<Record> records(n);
    for (size_t i = 0; i < n; ++i)
    {
        records[i].value = RecordBytes(prefix + std::to_string(i));
        records[i].timestamp_ms = 1'000 + static_cast<Int64>(i);
    }
    return records;
}

}

TEST(KafkaClientProducer, ProducerPipelinesSendsWithoutWaitingForAcks)
{
    /// Leader transport reports not-readable: sends must NOT consume acks.
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame(), produceAckFrame(2, 0), produceAckFrame(3, 10), produceAckFrame(4, 20)},
        },
        /*leader_readable=*/false);

    PartitionProducer producer(rig.cluster, {"t", 0}, {.max_in_flight = 5});
    producer.send(makeRecords(10), short_timeout);
    producer.send(makeRecords(10), short_timeout);
    producer.send(makeRecords(10), short_timeout);
    EXPECT_EQ(producer.inFlight(), 3);

    /// Three produce frames are on the wire before any ack was read.
    const auto frames = rig.transports[1]->writtenFrames();
    ASSERT_EQ(frames.size(), 4); // APIVersions + 3 produce
    for (size_t i = 1; i < frames.size(); ++i)
    {
        Reader r(frames[i]);
        const auto header = RequestHeader::decode(r, true);
        EXPECT_EQ(header.api_key, toWire(APIKey::Produce));
        EXPECT_EQ(header.api_version, 9);
    }

    const auto acks = producer.flush(short_timeout);
    ASSERT_EQ(acks.size(), 3);
    EXPECT_EQ(acks[0].base_offset, 0);
    EXPECT_EQ(acks[1].base_offset, 10);
    EXPECT_EQ(acks[2].base_offset, 20);
    EXPECT_EQ(acks[2].record_count, 10);
    EXPECT_EQ(producer.inFlight(), 0);
}

/// A broker closes a connection when a request arrives after the SASL session of the connection has expired
/// (KIP-368). The pool of the cluster does not give out such a connection, and a producer keeps its
/// connection from one batch to another, without asking the pool: an `INSERT` lasts longer than a session.
/// A batch does not go to a connection whose session is over, it goes to another one, whose session lasts.
/// Otherwise the broker would close the connection, and the batch would be an attempt that failed: the
/// `INSERT` fails when the attempts are over.
TEST(KafkaClientProducer, ABatchDoesNotGoToAConnectionWhoseSessionHasExpired)
{
    /// The shortest lifetime, and a pause between the batches that is longer: the session of the connection
    /// of a batch is over when the next batch comes, however fast or slow the machine is.
    constexpr Int64 session_lifetime_ms = 1;
    constexpr auto pause = std::chrono::milliseconds{5};
    constexpr size_t batches = 3;

    /// Every connection to the leader acknowledges whatever number of the batches it gets: the first batch
    /// of a connection has the correlation id 4. There is one connection more than the batches: on a slow
    /// machine the session of the first connection can be over before the first batch.
    const auto leader = [&]
    {
        return connectionWithSASL(session_lifetime_ms, {produceAckFrame(4, 0), produceAckFrame(5, 0), produceAckFrame(6, 0)});
    };
    Rig rig(
        {connectionWithSASL(0, {metadataFrame(4)}), leader(), leader(), leader(), leader()},
        /*leader_readable=*/true,
        Rig::makeConfigWithSASL());

    PartitionProducer producer(rig.cluster, {"t", 0}, {});
    for (size_t i = 0; i < batches; ++i)
    {
        producer.send(makeRecords(1), short_timeout);
        producer.flush(short_timeout);
        EXPECT_EQ(producer.inFlight(), 0);
        std::this_thread::sleep_for(pause);
    }

    size_t sent_batches = 0;
    for (size_t connection = 1; connection < rig.transports.size(); ++connection)
    {
        size_t batches_of_connection = 0;
        for (const auto & frame : rig.transports[connection]->writtenFrames())
        {
            Reader r(frame);
            batches_of_connection += r.readInt16() == toWire(APIKey::Produce);
        }
        EXPECT_LE(batches_of_connection, 1u) << "the connection " << connection;
        sent_batches += batches_of_connection;
    }
    EXPECT_EQ(sent_batches, batches);
}

/// The same when the acknowledgement of a batch is on the way through the connection whose session is
/// over: the broker answers what has arrived in time, so the acknowledgement is read first, and only then
/// the connection is given up. The batch that waits for it is not sent again.
TEST(KafkaClientProducer, AnAcknowledgementIsReadBeforeAConnectionWhoseSessionHasExpiredIsGivenUp)
{
    constexpr Int64 session_lifetime_ms = 1;
    constexpr auto pause = std::chrono::milliseconds{5};

    /// The connections to the leader do not tell that they have something to read, so a batch is sent
    /// without reading the acknowledgement of the one before it. One connection more than the batches, as
    /// in the test above.
    const auto leader = [&](Int64 base_offset)
    {
        return connectionWithSASL(session_lifetime_ms, {produceAckFrame(4, base_offset), produceAckFrame(5, base_offset + 1)});
    };
    Rig rig(
        {connectionWithSASL(0, {metadataFrame(4)}), leader(100), leader(200), leader(300)},
        /*leader_readable=*/false,
        Rig::makeConfigWithSASL());

    PartitionProducer producer(rig.cluster, {"t", 0}, {.max_in_flight = 5});
    producer.send(makeRecords(1), short_timeout);
    EXPECT_EQ(producer.inFlight(), 1);
    std::this_thread::sleep_for(pause);

    /// The first batch is acknowledged, and the second one is on the way through another connection.
    producer.send(makeRecords(1), short_timeout);
    EXPECT_EQ(producer.inFlight(), 1);
    const auto first = producer.poll();
    ASSERT_EQ(first.size(), 1);
    const auto second = producer.flush(short_timeout);
    ASSERT_EQ(second.size(), 1);
    /// Each of them is the first batch of its connection, and the connections are not the same.
    EXPECT_EQ(first[0].base_offset % 100, 0);
    EXPECT_EQ(second[0].base_offset % 100, 0);
    EXPECT_GT(second[0].base_offset, first[0].base_offset);

    size_t sent_batches = 0;
    for (size_t connection = 1; connection < rig.transports.size(); ++connection)
    {
        size_t batches_of_connection = 0;
        for (const auto & frame : rig.transports[connection]->writtenFrames())
        {
            Reader r(frame);
            batches_of_connection += r.readInt16() == toWire(APIKey::Produce);
        }
        EXPECT_LE(batches_of_connection, 1u) << "the connection " << connection;
        sent_batches += batches_of_connection;
    }
    /// No batch was sent twice.
    EXPECT_EQ(sent_batches, 2u);
}

TEST(KafkaClientProducer, FullWindowBlocksAndADataLessWaitIsAResumableTimeout)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame(), produceAckFrame(2, 0)},
        },
        /*leader_readable=*/false);

    PartitionProducer producer(rig.cluster, {"t", 0}, {.max_in_flight = 1});
    producer.send(makeRecords(1), short_timeout);
    EXPECT_EQ(producer.inFlight(), 1);

    /// Window full; the single scripted ack unblocks the second send...
    producer.send(makeRecords(1), short_timeout);
    EXPECT_EQ(producer.inFlight(), 1);

    /// ...but no ack exists for it: flush times out WITHOUT killing the
    /// pipeline (no bytes of the next frame were consumed).
    EXPECT_THROW(producer.flush(short_timeout), Exception);
    EXPECT_EQ(producer.inFlight(), 1);

    /// poll() returns the first ack that was drained by the second send.
    const auto acks = producer.poll();
    ASSERT_EQ(acks.size(), 1);
    EXPECT_EQ(acks[0].base_offset, 0);
}

TEST(KafkaClientProducer, ABrokerErrorFailsItsBatchButKeepsThePipelineDrainable)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame(),
             produceAckFrame(2, 0),
             produceAckFrame(3, -1, BrokerError::MESSAGE_TOO_LARGE),
             produceAckFrame(4, 20),
             produceAckFrame(5, 30)},
        },
        /*leader_readable=*/false);

    PartitionProducer producer(rig.cluster, {"t", 0}, {.max_in_flight = 5});
    producer.send(makeRecords(10), short_timeout);
    producer.send(makeRecords(10), short_timeout);
    producer.send(makeRecords(10), short_timeout);

    try
    {
        producer.flush(short_timeout);
        FAIL() << "expected broker error";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Broker);
        EXPECT_EQ(e.getBrokerCode(), BrokerError::MESSAGE_TOO_LARGE);
    }
    /// Batch 3 is still in flight; the producer stays usable.
    EXPECT_EQ(producer.inFlight(), 1);
    producer.send(makeRecords(10), short_timeout);
    const auto acks = producer.flush(short_timeout);
    ASSERT_EQ(acks.size(), 3); // batches 1, 3 and 4
    EXPECT_EQ(acks[0].base_offset, 0);
    EXPECT_EQ(acks[1].base_offset, 20);
    EXPECT_EQ(acks[2].base_offset, 30);
}

TEST(KafkaClientProducer, AConnectionLossSendsTheOutstandingBatchesAgain)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame(), produceAckFrame(2, 0)}, // then EOF with 2 outstanding
            /// Reconnect: the metadata refresh opens this connection to the
            /// leader node first, the producer then reuses it from the pool.
            {apiVersionsFrame(), metadataFrame(2), produceAckFrame(3, 5), produceAckFrame(4, 10)},
        },
        /*leader_readable=*/false);
    rig.transports[1]->scriptEof();

    PartitionProducer producer(rig.cluster, {"t", 0}, {.max_in_flight = 5, .retry_backoff = no_backoff});
    producer.send(makeRecords(5), short_timeout);
    producer.send(makeRecords(5), short_timeout);
    producer.send(makeRecords(5), short_timeout);
    EXPECT_EQ(producer.inFlight(), 3);

    /// The caller does not see the lost connection: the two batches without an
    /// acknowledgement are written again on a new one.
    const auto acks = producer.flush(long_timeout);
    ASSERT_EQ(acks.size(), 3);
    EXPECT_EQ(acks[0].base_offset, 0);
    EXPECT_EQ(acks[1].base_offset, 5);
    EXPECT_EQ(acks[2].base_offset, 10);
    EXPECT_EQ(producer.inFlight(), 0);
    EXPECT_EQ(producer.queued(), 0);
    EXPECT_EQ(rig.transports[2]->writtenFrames().size(), 4); // APIVersions + Metadata + 2 produce
}

TEST(KafkaClientProducer, ARetriableBrokerErrorSendsTheBatchAgain)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            /// The leader moved: the producer asks for the metadata again and
            /// sends the same batch once more.
            {apiVersionsFrame(),
             produceAckFrame(2, -1, BrokerError::NOT_LEADER_OR_FOLLOWER),
             metadataFrame(3),
             produceAckFrame(4, 7)},
        },
        /*leader_readable=*/false);

    PartitionProducer producer(rig.cluster, {"t", 0}, {.retry_backoff = no_backoff});
    producer.send(makeRecords(5), short_timeout);
    const auto acks = producer.flush(long_timeout);
    ASSERT_EQ(acks.size(), 1);
    EXPECT_EQ(acks[0].base_offset, 7);
    EXPECT_EQ(acks[0].record_count, 5);
    EXPECT_EQ(producer.inFlight(), 0);
    EXPECT_EQ(producer.queued(), 0);

    /// Both produce requests carry the same records.
    const auto frames = rig.transports[1]->writtenFrames();
    ASSERT_EQ(frames.size(), 4); // APIVersions + produce + Metadata + produce
    String first_records;
    for (const size_t i : {size_t{1}, size_t{3}})
    {
        Reader r(frames[i]);
        const auto header = RequestHeader::decode(r, true);
        ASSERT_EQ(header.api_key, toWire(APIKey::Produce));
        const auto request = ProduceRequest::decode(r, 9);
        const auto & records = *request.topic_data[0].partition_data[0].records;
        if (i == 1)
            first_records = records;
        else
            EXPECT_EQ(records, first_records);
    }
}

/// The metadata can give a broker another address under the same id: the broker was started again under another
/// name, or the address belongs to another broker now. What is at the old address answers the metadata and refuses
/// the batch: the connection to it stays clean, and the batch has to go to the new address all the same.
TEST(KafkaClientProducer, ABatchGoesToTheAddressThatTheLeaderHasMovedTo)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame(),
             produceAckFrame(2, -1, BrokerError::NOT_LEADER_OR_FOLLOWER),
             metadataFrame(3, "leader-host-moved")},
            {apiVersionsFrame(), produceAckFrame(2, 7)},
        },
        /*leader_readable=*/false);

    PartitionProducer producer(rig.cluster, {"t", 0}, {.retry_backoff = no_backoff});
    producer.send(makeRecords(5), short_timeout);
    const auto acks = producer.flush(long_timeout);
    ASSERT_EQ(acks.size(), 1);
    EXPECT_EQ(acks[0].base_offset, 7);
    EXPECT_EQ(producer.inFlight(), 0);
    EXPECT_EQ(producer.queued(), 0);

    EXPECT_EQ(rig.transports[1]->connected_host, "leader-host");
    EXPECT_EQ(rig.transports[2]->connected_host, "leader-host-moved");
    /// The old address got the batch once.
    EXPECT_EQ(rig.transports[1]->writtenFrames().size(), 3); // APIVersions + produce + Metadata
    EXPECT_EQ(rig.transports[2]->writtenFrames().size(), 2); // APIVersions + produce
    EXPECT_FALSE(rig.transports[1]->isOpen());
}

/// The errors after which librdkafka sent a produce request again (`rd_kafka_handle_Produce_error`
/// and the default actions of `rd_kafka_err_action`).
TEST(KafkaClientProducer, TheBrokerErrorsThatDoNotLastSendTheBatchAgain)
{
    for (const Int16 code :
         {BrokerError::CORRUPT_MESSAGE,
          BrokerError::UNKNOWN_TOPIC_OR_PARTITION,
          BrokerError::LEADER_NOT_AVAILABLE,
          BrokerError::NOT_LEADER_OR_FOLLOWER,
          BrokerError::REQUEST_TIMED_OUT,
          BrokerError::BROKER_NOT_AVAILABLE,
          BrokerError::REPLICA_NOT_AVAILABLE,
          BrokerError::COORDINATOR_LOAD_IN_PROGRESS,
          BrokerError::COORDINATOR_NOT_AVAILABLE,
          BrokerError::NOT_COORDINATOR,
          BrokerError::NOT_ENOUGH_REPLICAS,
          BrokerError::NOT_ENOUGH_REPLICAS_AFTER_APPEND,
          BrokerError::KAFKA_STORAGE_ERROR})
    {
        SCOPED_TRACE(brokerErrorName(code));
        EXPECT_STRNE(brokerErrorName(code), "UNKNOWN");

        Rig rig(
            {
                {apiVersionsFrame(), metadataFrame(2)},
                /// The producer asks for the metadata again and sends the same batch once more.
                {apiVersionsFrame(), produceAckFrame(2, -1, code), metadataFrame(3), produceAckFrame(4, 7)},
            },
            /*leader_readable=*/false);

        PartitionProducer producer(rig.cluster, {"t", 0}, {.retry_backoff = no_backoff});
        producer.send(makeRecords(5), short_timeout);
        std::vector<PartitionProducer::Ack> acks;
        try
        {
            acks = producer.flush(long_timeout);
        }
        catch (const Exception & e)
        {
            ADD_FAILURE() << e.message();
            continue;
        }
        ASSERT_EQ(acks.size(), 1);
        EXPECT_EQ(acks[0].base_offset, 7);
        EXPECT_EQ(acks[0].record_count, 5);
        EXPECT_EQ(rig.transports[1]->writtenFrames().size(), 4); // APIVersions + produce + Metadata + produce
    }
}

TEST(KafkaClientProducer, AnErrorThatTheProducerGotOverIsNotAboutTheLaterBatches)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            /// The first batch is refused once and taken at the second attempt. The second batch is not answered.
            {apiVersionsFrame(),
             produceAckFrame(2, -1, BrokerError::NOT_LEADER_OR_FOLLOWER),
             metadataFrame(3),
             produceAckFrame(4, 7)},
        },
        /*leader_readable=*/false);

    PartitionProducer producer(rig.cluster, {"t", 0}, {.retry_backoff = no_backoff});
    producer.send(makeRecords(5), short_timeout);
    ASSERT_EQ(producer.flush(long_timeout).size(), 1);

    producer.send(makeRecords(5), short_timeout);
    EXPECT_EQ(producer.inFlight(), 1);
    try
    {
        producer.flush(short_timeout);
        FAIL() << "expected a timeout";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Timeout) << e.message();
        EXPECT_TRUE(String(e.message()).contains("0 batch(es) are not sent, 1 are not acknowledged")) << e.message();
        /// The broker has taken the batch that it refused: it is not what the second batch waits for.
        EXPECT_FALSE(String(e.message()).contains("NOT_LEADER_OR_FOLLOWER")) << e.message();
    }
}

TEST(KafkaClientProducer, TheReasonOfAFailedDelivery)
{
    using namespace std::chrono_literals;
    const Exception refused(ErrorKind::Connection, "refused");
    const Exception timeout(ErrorKind::Timeout, "timed out");

    /// An attempt that failed by itself is the reason.
    EXPECT_EQ(deliveryFailureReason("", refused, false, 1ms), "refused");
    EXPECT_EQ(deliveryFailureReason("before", refused, false, 1ms), "refused");
    EXPECT_EQ(deliveryFailureReason("refused", timeout, false, 10s), "timed out");

    /// An attempt that the producer stopped, because the records could not wait any longer, does not replace
    /// the reason of the attempts before it.
    EXPECT_EQ(deliveryFailureReason("refused", timeout, true, 0ms), "refused");
    EXPECT_EQ(deliveryFailureReason("refused", timeout, true, 99ms), "refused");
    /// It is added to the reason when a broker was silent in it for long,
    EXPECT_EQ(deliveryFailureReason("refused", timeout, true, 900ms), "refused; the last attempt did not finish in 900 ms: timed out");
    /// unless it is the same thing once more.
    EXPECT_EQ(deliveryFailureReason("timed out", timeout, true, 900ms), "timed out");
    /// It is the reason when there is no other one, with the time that it had.
    EXPECT_EQ(deliveryFailureReason("", timeout, true, 1ms), "the last attempt did not finish in 1 ms: timed out");
    EXPECT_EQ(deliveryFailureReason("", timeout, true, 900ms), "the last attempt did not finish in 900 ms: timed out");
}

TEST(KafkaClientProducer, MaxRetriesLimitsTheAttempts)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame()}, // then EOF with a batch outstanding
        },
        /*leader_readable=*/false);
    rig.transports[1]->scriptEof();

    PartitionProducer producer(rig.cluster, {"t", 0}, {.retry_backoff = no_backoff, .max_retries = 0});
    producer.send(makeRecords(5), short_timeout);
    EXPECT_EQ(producer.inFlight(), 1);

    try
    {
        producer.flush(long_timeout);
        FAIL() << "expected the final failure";
    }
    catch (const Exception & e)
    {
        /// The batch was on the wire once, and it must not be sent again.
        EXPECT_EQ(e.getKind(), ErrorKind::Connection);
        EXPECT_TRUE(String(e.message()).contains("Cannot deliver 5 record(s) in 1 batch(es) to t[0] in 1 attempt(s)")) << e.message();
    }
    EXPECT_EQ(producer.inFlight(), 0);
    EXPECT_EQ(producer.queued(), 0);
    EXPECT_EQ(rig.transports[1]->writtenFrames().size(), 2); // APIVersions + one produce
}

TEST(KafkaClientProducer, ATimeoutLosesNothingAndTheDeliveryTimeoutIsFinal)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame()}, // the acknowledgement never comes
        },
        /*leader_readable=*/false);

    const auto delivery_timeout = short_delivery_timeout;
    PartitionProducer producer(rig.cluster, {"t", 0}, {.delivery_timeout = delivery_timeout});
    producer.send(makeRecords(5), short_timeout);

    try
    {
        producer.flush(std::chrono::milliseconds{1});
        FAIL() << "expected a timeout";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Timeout);
    }
    /// The batch is still there, and the next call continues to wait for it.
    EXPECT_EQ(producer.inFlight(), 1);

    std::this_thread::sleep_for(delivery_timeout);
    try
    {
        producer.flush(short_timeout);
        FAIL() << "expected the delivery timeout";
    }
    catch (const Exception & e)
    {
        /// Not a timeout of the call: the records are given up.
        EXPECT_EQ(e.getKind(), ErrorKind::Connection);
        EXPECT_TRUE(String(e.message()).contains("Cannot deliver 5 record(s)"));
    }
    EXPECT_EQ(producer.inFlight(), 0);
    EXPECT_EQ(producer.queued(), 0);
}

TEST(KafkaClientProducer, WithoutADeliveryTimeoutABatchIsNotGivenUp)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame()}, // the acknowledgement never comes
        },
        /*leader_readable=*/false);

    /// `message.timeout.ms = 0` of librdkafka: no limit.
    PartitionProducer producer(rig.cluster, {"t", 0}, {.delivery_timeout = std::nullopt});
    producer.send(makeRecords(5), short_timeout);

    for (size_t i = 0; i < 3; ++i)
    {
        try
        {
            producer.flush(std::chrono::milliseconds{1});
            FAIL() << "expected a timeout";
        }
        catch (const Exception & e)
        {
            /// Only the time of the call is over.
            EXPECT_EQ(e.getKind(), ErrorKind::Timeout) << e.message();
        }
        EXPECT_EQ(producer.inFlight(), 1);
    }
}

TEST(KafkaClientProducer, ABatchWhoseAcknowledgementHasArrivedIsNotGivenUp)
{
    /// The producer is not called for longer than a batch can wait, and the acknowledgement of the batch has
    /// been in the connection all that time: an `INSERT` that writes to the partition rarely. The batch was
    /// delivered in time, and the next call finds that out before it looks at the age of the batches.
    Rig rig({
        {apiVersionsFrame(), metadataFrame(2)},
        {apiVersionsFrame(), produceAckFrame(2, 40)},
    });

    const auto delivery_timeout = short_delivery_timeout;
    PartitionProducer producer(rig.cluster, {"t", 0}, {.delivery_timeout = delivery_timeout});
    producer.send(makeRecords(5), short_timeout);
    ASSERT_EQ(producer.inFlight(), 1);

    std::this_thread::sleep_for(delivery_timeout + std::chrono::milliseconds{5});
    const auto acks = producer.flush(short_timeout);
    ASSERT_EQ(acks.size(), 1);
    EXPECT_EQ(acks[0].base_offset, 40);
    EXPECT_EQ(producer.inFlight(), 0);
}

TEST(KafkaClientProducer, PollReadsTheAcknowledgementOfABatchThatCannotWaitAnyLonger)
{
    /// `poll` does not wait, but an acknowledgement that has arrived is read in whole: the time that is left
    /// for the batch is not the time to read it.
    Rig rig({
        {apiVersionsFrame(), metadataFrame(2)},
        {apiVersionsFrame(), produceAckFrame(2, 40)},
    });

    const auto delivery_timeout = short_delivery_timeout;
    PartitionProducer producer(rig.cluster, {"t", 0}, {.delivery_timeout = delivery_timeout});
    producer.send(makeRecords(5), short_timeout);
    ASSERT_EQ(producer.inFlight(), 1);

    std::this_thread::sleep_for(delivery_timeout + std::chrono::milliseconds{5});
    const auto acks = producer.poll();
    ASSERT_EQ(acks.size(), 1);
    EXPECT_EQ(acks[0].base_offset, 40);
    EXPECT_EQ(producer.inFlight(), 0);
}

TEST(KafkaClientProducer, AnAcknowledgementIsNotWaitedForLongerThanTheBatchCanWait)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame()}, // the acknowledgement never comes
        },
        /*leader_readable=*/false);

    const auto delivery_timeout = std::chrono::seconds{5};
    PartitionProducer producer(rig.cluster, {"t", 0}, {.delivery_timeout = delivery_timeout});
    producer.send(makeRecords(5), short_timeout);
    ASSERT_EQ(producer.inFlight(), 1);

    /// The caller has more time than the batch.
    try
    {
        producer.flush(long_timeout);
        FAIL() << "expected a timeout";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Timeout) << e.message();
    }
    ASSERT_FALSE(rig.transports[1]->waits.empty());
    EXPECT_LE(rig.transports[1]->waits.back(), delivery_timeout);
    EXPECT_GT(rig.transports[1]->waits.back(), delivery_timeout / 2);
    EXPECT_EQ(producer.inFlight(), 1);
}

TEST(KafkaClientProducer, RecordsAreSplitIntoBatchesUnderMaxBatchBytes)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame(),
             produceAckFrame(2, 0),
             produceAckFrame(3, 2),
             produceAckFrame(4, 4),
             produceAckFrame(5, 6)},
        },
        /*leader_readable=*/false);

    /// 100-byte values -> ~107 B wire per record; with the 61 B batch header a
    /// 300-byte budget fits exactly two records per batch.
    std::vector<Record> records(8);
    for (size_t i = 0; i < records.size(); ++i)
    {
        records[i].value = RecordBytes(String(100, static_cast<char>('a' + i)));
        records[i].timestamp_ms = 1'000 + static_cast<Int64>(i);
    }
    PartitionProducer producer(rig.cluster, {"t", 0}, {.max_in_flight = 8, .max_batch_bytes = 300});
    producer.send(records, short_timeout);
    EXPECT_EQ(producer.inFlight(), 4);

    const auto frames = rig.transports[1]->writtenFrames();
    ASSERT_EQ(frames.size(), 5);
    size_t total_records = 0;
    for (size_t i = 1; i < frames.size(); ++i)
    {
        Reader r(frames[i]);
        RequestHeader::decode(r, true);
        const auto request = ProduceRequest::decode(r, 9);
        const auto decoded = decodeBatches(*request.topic_data[0].partition_data[0].records);
        ASSERT_EQ(decoded.batches.size(), 1);
        EXPECT_EQ(decoded.batches[0].base_offset, 0);
        total_records += decoded.batches[0].records.size();
        /// Timestamps survive the split as absolute values.
        EXPECT_GE(decoded.batches[0].first_timestamp, 1'000);
    }
    EXPECT_EQ(total_records, 8);

    const auto acks = producer.flush(short_timeout);
    ASSERT_EQ(acks.size(), 4);
    size_t acked_records = 0;
    for (const auto & ack : acks)
        acked_records += ack.record_count;
    EXPECT_EQ(acked_records, 8);
}

TEST(KafkaClientProducer, ABatchIsUnderMaxBatchBytesWithTheTimestampsOfItsRecords)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame(), produceAckFrame(2, 0), produceAckFrame(3, 100)},
        },
        /*leader_readable=*/false);

    /// Every other record is a minute older than the first one of its batch: the difference is three bytes
    /// on the wire, and a difference of zero is one byte. Sized without the differences, the first batch
    /// would get 111 records, which are 1106 bytes.
    constexpr size_t max_batch_bytes = 1'000;
    constexpr Int64 timestamp = 1'000'000;
    std::vector<Record> records(200);
    for (size_t i = 0; i < records.size(); ++i)
    {
        records[i].value = "x";
        records[i].timestamp_ms = timestamp - (i % 2 == 1 ? 60'000 : 0);
    }
    PartitionProducer producer(rig.cluster, {"t", 0}, {.max_in_flight = 8, .max_batch_bytes = max_batch_bytes});
    producer.send(records, short_timeout);

    const auto frames = rig.transports[1]->writtenFrames();
    ASSERT_EQ(frames.size(), 3);
    size_t total_records = 0;
    for (size_t i = 1; i < frames.size(); ++i)
    {
        Reader r(frames[i]);
        RequestHeader::decode(r, true);
        const auto request = ProduceRequest::decode(r, 9);
        const auto & blob = *request.topic_data[0].partition_data[0].records;
        EXPECT_LE(blob.size(), max_batch_bytes);
        /// And the limit is used: a batch is not cut much earlier than it has to be.
        EXPECT_GT(blob.size(), max_batch_bytes - 20);

        const auto decoded = decodeBatches(blob);
        ASSERT_EQ(decoded.batches.size(), 1);
        const auto & batch = decoded.batches[0];
        EXPECT_EQ(batch.first_timestamp, timestamp);
        EXPECT_EQ(batch.max_timestamp, timestamp);
        for (const auto & record : batch.records)
        {
            EXPECT_EQ(batch.first_timestamp + record.timestamp_delta, records[total_records].timestamp_ms);
            ++total_records;
        }
    }
    EXPECT_EQ(total_records, records.size());

    const auto acks = producer.flush(short_timeout);
    ASSERT_EQ(acks.size(), 2);
}

TEST(KafkaClientProducer, ABatchOfRecordsThatACodecMakesLargerIsUnderMaxBatchBytes)
{
    /// A record of bytes that no codec makes smaller (the seed is fixed, so they are the same in every
    /// run), of such a size that it is a batch of exactly the limit.
    constexpr size_t max_batch_bytes = 1'000;
    pcg64 rng(42);
    Record record;
    record.value = RecordBytes(String(930, '\0'));
    for (auto & byte : *record.value)
        byte = static_cast<char>(rng() & 0xFF);
    record.timestamp_ms = 1'000;
    {
        BatchRecord wire;
        wire.value = record.value;
        ASSERT_EQ(record_batch_header_size + recordWireSize(wire), max_batch_bytes);
    }

    std::vector<Compression> codecs{Compression::Gzip, Compression::Lz4, Compression::Zstd};
    if (compressionSupported(CompressionType::Snappy))
        codecs.push_back(Compression::Snappy);

    for (const auto codec : codecs)
    {
        SCOPED_TRACE(compressionTypeName(static_cast<CompressionType>(codec)));
        Rig rig(
            {
                {apiVersionsFrame(), metadataFrame(2)},
                {apiVersionsFrame(), produceAckFrame(2, 0), produceAckFrame(3, 1)},
            },
            /*leader_readable=*/false);

        PartitionProducer producer(
            rig.cluster, {"t", 0}, {.max_in_flight = 8, .max_batch_bytes = max_batch_bytes, .compression = codec});
        producer.send({record, record}, short_timeout);

        const auto frames = rig.transports[1]->writtenFrames();
        ASSERT_EQ(frames.size(), 3);
        for (size_t i = 1; i < frames.size(); ++i)
        {
            Reader r(frames[i]);
            RequestHeader::decode(r, true);
            const auto request = ProduceRequest::decode(r, 9);
            const auto & blob = *request.topic_data[0].partition_data[0].records;
            /// The limit is the one of the broker when the user says so, and the codec would add its
            /// framing on top of it: the broker would refuse the batch as too large.
            EXPECT_LE(blob.size(), max_batch_bytes);

            const auto decoded = decodeBatches(blob);
            ASSERT_EQ(decoded.batches.size(), 1);
            EXPECT_EQ(decoded.batches[0].compressionType(), CompressionType::None);
            ASSERT_EQ(decoded.batches[0].records.size(), 1);
            EXPECT_EQ(decoded.batches[0].records[0].value, record.value);
        }

        const auto acks = producer.flush(short_timeout);
        ASSERT_EQ(acks.size(), 2);
    }
}

TEST(KafkaClientProducer, AcksZeroTracksNothing)
{
    Rig rig(
        {
            {apiVersionsFrame(), metadataFrame(2)},
            {apiVersionsFrame()}, // no responses will ever come
        },
        /*leader_readable=*/false);

    PartitionProducer producer(rig.cluster, {"t", 0}, {.acks = 0});
    producer.send(makeRecords(10), short_timeout);
    EXPECT_EQ(producer.inFlight(), 0);
    EXPECT_TRUE(producer.flush(short_timeout).empty());
    EXPECT_EQ(rig.transports[1]->writtenFrames().size(), 2);
}

TEST(KafkaClientProducer, WithoutCollectingTheAcksNothingIsReturnedAboutTheDeliveredBatches)
{
    Rig rig({
        {apiVersionsFrame(), metadataFrame(2)},
        {apiVersionsFrame(), produceAckFrame(2, 0), produceAckFrame(3, 10), produceAckFrame(4, 20)},
    });

    PartitionProducer producer(rig.cluster, {"t", 0}, {.collect_acks = false});
    producer.send(makeRecords(10), short_timeout);
    producer.send(makeRecords(10), short_timeout);
    producer.send(makeRecords(10), short_timeout);
    /// The batches are delivered (the wait for them ends), and the producer has kept nothing about them.
    EXPECT_TRUE(producer.flush(short_timeout).empty());
    EXPECT_EQ(producer.inFlight(), 0);
    EXPECT_TRUE(producer.poll().empty());
    EXPECT_EQ(rig.transports[1]->writtenFrames().size(), 4); // APIVersions + 3 produce
}

TEST(KafkaClientProducer, ProducerOptionsAreValidated)
{
    Rig rig({});
    EXPECT_THROW(PartitionProducer(rig.cluster, {"t", 0}, {.acks = 2}), Exception);
    EXPECT_THROW(PartitionProducer(rig.cluster, {"t", 0}, {.max_in_flight = 0}), Exception);
}
