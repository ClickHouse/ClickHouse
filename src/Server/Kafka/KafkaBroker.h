#pragma once

#include <Common/StringWithMemoryTracking.h>
#include <Server/Kafka/KafkaGroups.h>
#include <Server/Kafka/KafkaMemory.h>
#include <Server/Kafka/KafkaLog.h>
#include <Server/Kafka/KafkaWriter.h>

#include <Storages/Kafka/Clients/Protocol/Messages/Produce.h>
#include <Storages/Kafka/Clients/Protocol/RequestHeader.h>

#include <boost/noncopyable.hpp>

#include <optional>

namespace DB
{
/// Remembers what a consumer reads, so that requests and responses only have the partitions that changed (KIP-227). A gateway can
/// follow 100000 partitions like that. It belongs to the connection: after a new one, clients begin a new session.
struct KafkaFetchSession
{
    struct Position
    {
        Int64 offset;
        Int32 max_bytes;
    };

    explicit KafkaFetchSession(KafkaLog & log, Int32 id_) : id(id_), waiter(log) { }

    const Int32 id;
    Int32 next_epoch = 1;
    KafkaLog::Waiter waiter;
    MapWithMemoryTracking<KafkaKey, Position> positions;
    /// These can have records. All others are at the end.
    SetWithMemoryTracking<KafkaKey> active;
    /// If a response is full, the next one goes on after it.
    KafkaKey last_key;
};

/// Also before a login.
String handleKafkaAPIVersions(std::string_view frame, const KafkaGroups * groups);

/// Serves the Kafka protocol for one connection.
struct KafkaBroker
{
    static constexpr size_t max_batch_bytes = 1 << 20;
    /// Of the records of a compressed batch.
    static constexpr size_t max_decompressed_batch_bytes = 16 << 20;
    static constexpr size_t max_batch_headers = 1 << 18;

    Session & session;
    const KafkaEndpoint & endpoint;
    String host;
    UInt16 port;
    KafkaLog & log;
    KafkaWriter & writer;
    /// Only if the clients know all servers.
    KafkaGroups * groups;
    KafkaMemory & request_memory;
    KafkaMemory & memory;
    /// Until the response is sent.
    std::optional<KafkaMemory::Lease> response_memory = {};
    std::unique_ptr<KafkaFetchSession> fetch_session = {};

    static bool isProduce(std::string_view frame);

    /// Everything except for `Produce`. A fetch waits here for new records, and a member of a group for the others.
    String handle(std::string_view frame);
};

/// Its batches are on their way to the table from the construction on. So a connection can have several of these at a time, and they
/// share inserts. The writer stores the batches of a connection in the order of the construction.
class KafkaProduce : boost::noncopyable
{
public:
    KafkaProduce(KafkaBroker & broker, StringWithMemoryTracking frame_, std::optional<KafkaMemory::Lease> memory_);

    /// Whether `finish` returns at once.
    bool isReady() const;
    /// Returns the response. An empty one is not sent.
    String finish();

private:
    struct Pending : boost::noncopyable
    {
        Pending(size_t topic_, size_t partition_) : topic(topic_), partition(partition_) { }
        /// Waits for the batch, because the writer refers to it. Also if the constructor of `KafkaProduce` throws.
        ~Pending();

        const size_t topic;
        const size_t partition;
        Kafka::Protocol::RecordBatch batch;
        /// Of the records, which can be much larger than the frame.
        std::optional<KafkaMemory::Lease> memory;
        std::future<KafkaWriter::Result> result;
    };

    /// The batches refer to it.
    const StringWithMemoryTracking frame;
    const std::optional<KafkaMemory::Lease> memory;
    Kafka::Protocol::RequestHeader header;
    Int16 acks;
    Kafka::Protocol::ProduceResponse response;
    /// The writer refers to them.
    DequeWithMemoryTracking<Pending> pending;
};
}
