#pragma once

#include <Server/KafkaMemory.h>
#include <Server/KafkaLog.h>
#include <Server/KafkaWriter.h>

#include <optional>

namespace DB
{
/// Serves the Kafka protocol for one connection.
struct KafkaBroker
{
    static constexpr size_t max_batch_bytes = 1 << 20;

    Session & session;
    const KafkaEndpoint & endpoint;
    String host;
    UInt16 port;
    KafkaLog & log;
    KafkaWriter & writer;
    KafkaMemory & memory;
    /// Until the response is sent.
    std::optional<KafkaMemory::Lease> response_memory = {};

    /// An empty result suppresses the response. A fetch waits here for new records.
    String handle(std::string_view frame);
};
}
