#pragma once

#include <Common/StringWithMemoryTracking.h>
#include <Server/Kafka/KafkaMemory.h>

#include <functional>
#include <optional>

namespace Poco::Net
{
class SocketAddress;
}

namespace DB
{
class KafkaGroups;
class Session;

struct KafkaFrame
{
    StringWithMemoryTracking bytes;
    /// Not for small ones.
    std::optional<KafkaMemory::Lease> memory;
};

/// Authenticates the session of a new connection. A client that begins with SASL logs in as a user of ClickHouse, with the mechanism
/// `PLAIN`. Any other client is `default_user`, and its first request is returned, because nobody has answered it yet.
/// Returns nothing after a login, or if the client has left before the session was authenticated. Throws if there is no `default_user` for a client without a login, or if the login fails.
std::optional<KafkaFrame> logInToKafka(
    Session & session,
    const Poco::Net::SocketAddress & address,
    const std::optional<String> & default_user,
    const KafkaGroups * groups,
    const std::function<std::optional<KafkaFrame>(bool must_log_in)> & receive,
    const std::function<void(const String &)> & send);
}
