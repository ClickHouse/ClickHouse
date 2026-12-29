#pragma once

#include <base/types.h>

#include <Poco/Timespan.h>

#include <chrono>
#include <limits>
#include <optional>
#include <memory>
#include <string_view>

namespace Poco::Net
{
class SocketAddress;
}

namespace DB
{
class Exception;
}

/// Transport of KDC messages: TCP only (RFC 4120, section 7.2.2), no UDP, no DNS SRV lookup.
namespace DB::Kerberos
{

class Config;

/// Whether `e` says that no KDC of the realm gave a reply (network failure, timeout, deadline, malformed framing).
/// An answer of a KDC, also an error, is never such an error.
bool isKDCUnreachableError(const Exception & e);

/// The time for one operation of `KDCClient` (an AS exchange with its retry, or a TGS exchange with its referral hops).
constexpr Int64 KDC_OPERATION_TIMEOUT_SECONDS = 30;

/// A deadline of `clock_gettime_ns` (monotonic) that never comes.
constexpr UInt64 NO_DEADLINE = std::numeric_limits<UInt64>::max();

struct KDCTransportSettings
{
    /// For each address of each KDC.
    Poco::Timespan connect_timeout{5, 0};
    /// For sending the request and receiving the whole reply from one KDC.
    Poco::Timespan exchange_timeout{10, 0};
    /// Longer replies are refused before they are allocated.
    size_t max_reply_size = 1 << 20;
    /// The time of one request over all KDCs of the realm. Unset is `Config::getRequestTimeout`, zero is no limit.
    std::optional<std::chrono::milliseconds> request_timeout;
    /// With a request timeout, an attempt that is not the last gets an equal share of the time left, at least this.
    std::chrono::milliseconds minimum_attempt_time{1000};
};

/// Sends one request to a KDC of a realm and returns the reply without the TCP length prefix. The reply is untrusted.
class IKDCTransport
{
public:
    virtual ~IKDCTransport() = default;
    virtual String exchange(std::string_view realm, std::string_view request) = 0;

    /// The same, but gives up at `deadline_ns` (`clock_gettime_ns`). The default ignores the deadline.
    virtual String exchangeBefore(std::string_view realm, std::string_view request, UInt64 /*deadline_ns*/)
    {
        return exchange(realm, request);
    }
};

/// Tries the `kdc` entries of the realm in the configured order, and each address of an entry in the resolver order.
/// The first reply ends the exchange, unless it is a `KRB-ERROR` with `KDC_ERR_SVC_UNAVAILABLE`. If all addresses fail
/// or the deadline passes, throws `NETWORK_ERROR` (`isKDCUnreachableError`).
/// `exchange` has a deadline of `KDC_OPERATION_TIMEOUT_SECONDS`, which the request timeout of the settings can shorten,
/// as `request_timeout` does in MIT krb5.
class KDCTCPTransport final : public IKDCTransport
{
public:
    explicit KDCTCPTransport(std::shared_ptr<const Config> config_, KDCTransportSettings settings_ = {});

    String exchange(std::string_view realm, std::string_view request) override;
    String exchangeBefore(std::string_view realm, std::string_view request, UInt64 deadline_ns) override;

private:
    std::shared_ptr<const Config> config;
    KDCTransportSettings settings;
};

/// One request and one reply over a new TCP connection. Throws `NetException` on network failures, timeouts and
/// malformed framing. The timeouts of `settings` end at `operation_deadline_ns` at the latest.
String exchangeWithKDC(
    const Poco::Net::SocketAddress & address,
    std::string_view request,
    const KDCTransportSettings & settings,
    UInt64 operation_deadline_ns = NO_DEADLINE);

}
