#pragma once

#include <Parsers/StorageID.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>

namespace DB
{
class Session;

struct KafkaEndpoint
{
    String user;
    StorageID table;
    VectorWithMemoryTracking<String> topics;
    Int32 partitions;
};

struct KafkaBroker
{
    static constexpr size_t max_batch_bytes = 1 << 20;

    Session & session;
    const KafkaEndpoint & endpoint;
    String host;
    UInt16 port;

    void validateTable() const;

    /// An empty result suppresses the response. Set `wait_ms` for an empty fetch.
    String handle(std::string_view frame, Int32 & wait_ms);

    Int64 append(const String & topic, Int32 partition, const Kafka::Protocol::RecordBatch & batch);
    /// First and exclusive end offsets from the same safe snapshot.
    std::pair<Int64, Int64> offsets(const String & topic, Int32 partition);
    /// Encoded batches in `[begin, end)`.
    String fetch(const String & topic, Int32 partition, Int64 begin, Int64 end, size_t budget, bool allow_oversized);
};
}
