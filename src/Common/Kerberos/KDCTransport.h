#pragma once

#include <base/types.h>

#include <Poco/Timespan.h>

#include <memory>
#include <string_view>

namespace Poco::Net
{
class SocketAddress;
}

/// Transport of KDC messages: TCP only (RFC 4120, section 7.2.2), no UDP, no DNS SRV lookup.
namespace DB::Kerberos
{

class Config;

struct KDCTransportSettings
{
    /// For each address of each KDC.
    Poco::Timespan connect_timeout{5, 0};
    /// For sending the request and receiving the whole reply from one KDC.
    Poco::Timespan exchange_timeout{10, 0};
    /// Longer replies are refused before anything is allocated.
    size_t max_reply_size = 1 << 20;
};

/// Sends one request to a KDC of a realm and returns the reply, without the TCP length prefix.
/// The reply is untrusted bytes: it may be a `KRB-ERROR` or garbage.
class IKDCTransport
{
public:
    virtual ~IKDCTransport() = default;
    virtual String exchange(std::string_view realm, std::string_view request) = 0;
};

/// Tries the `kdc` entries of the realm in the configured order, and each resolved address of each entry in the order
/// of the resolver. The first reply ends the exchange. Network errors and malformed framing make it try the next
/// address; if all fail, throws `NETWORK_ERROR` naming every attempt. A realm without `kdc` entries is a `KERBEROS_ERROR`.
class KDCTCPTransport final : public IKDCTransport
{
public:
    explicit KDCTCPTransport(std::shared_ptr<const Config> config_, KDCTransportSettings settings_ = {});

    String exchange(std::string_view realm, std::string_view request) override;

private:
    std::shared_ptr<const Config> config;
    KDCTransportSettings settings;
};

/// One request and one reply over a new TCP connection. Throws `NetException` (`NETWORK_ERROR` or `SOCKET_TIMEOUT`)
/// for network failures, timeouts and malformed framing.
String exchangeWithKDC(const Poco::Net::SocketAddress & address, std::string_view request, const KDCTransportSettings & settings);

}
