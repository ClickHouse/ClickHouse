#pragma once

#include <Common/StringWithMemoryTracking.h>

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

/// Authenticates the session of a new connection. A client that begins with SASL logs in as a user of ClickHouse, with the mechanism
/// `PLAIN`. Any other client is `default_user`, and its first request is returned, because nobody has answered it yet.
/// Returns nothing after a login. Throws if there is no `default_user` for a client without a login, or if the login fails.
std::optional<StringWithMemoryTracking> logInToKafka(
    Session & session,
    const Poco::Net::SocketAddress & address,
    const std::optional<String> & default_user,
    const KafkaGroups * groups,
    const std::function<StringWithMemoryTracking()> & receive,
    const std::function<void(const String &)> & send);
}
