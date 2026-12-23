#include <Common/Kerberos/KDCTransport.h>

#include <Common/DNSResolver.h>
#include <Common/Exception.h>
#include <Common/Kerberos/Config.h>
#include <Common/NetException.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>

#include <Poco/Net/NetException.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <sys/socket.h>

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
    extern const int NETWORK_ERROR;
    extern const int SOCKET_TIMEOUT;
}

namespace DB::Kerberos
{

namespace
{

/// The time left until `deadline_ns` of `clock_gettime_ns`, at least one millisecond so that Poco does not wait forever.
Poco::Timespan remainingTime(UInt64 deadline_ns, const Poco::Net::SocketAddress & address)
{
    UInt64 now_ns = clock_gettime_ns();
    if (now_ns >= deadline_ns)
        throw NetException(ErrorCodes::SOCKET_TIMEOUT, "Timeout exceeded while talking to the KDC {}", address.toString());
    UInt64 remaining_us = (deadline_ns - now_ns) / 1000;
    return Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(std::max<UInt64>(remaining_us, 1000)));
}

void sendAll(Poco::Net::StreamSocket & socket, std::string_view data, UInt64 deadline_ns, const Poco::Net::SocketAddress & address)
{
    size_t sent = 0;
    while (sent < data.size())
    {
        socket.setSendTimeout(remainingTime(deadline_ns, address));
        size_t chunk = std::min<size_t>(data.size() - sent, 1 << 20);
        int result = socket.sendBytes(data.data() + sent, static_cast<int>(chunk), MSG_NOSIGNAL);
        if (result <= 0)
            throw NetException(ErrorCodes::NETWORK_ERROR, "Cannot send the request to the KDC {}", address.toString());
        sent += static_cast<size_t>(result);
    }
}

void receiveAll(Poco::Net::StreamSocket & socket, char * buffer, size_t size, UInt64 deadline_ns, const Poco::Net::SocketAddress & address)
{
    size_t received = 0;
    while (received < size)
    {
        socket.setReceiveTimeout(remainingTime(deadline_ns, address));
        size_t chunk = std::min<size_t>(size - received, 1 << 20);
        int result = socket.receiveBytes(buffer + received, static_cast<int>(chunk));
        if (result <= 0)
            throw NetException(ErrorCodes::NETWORK_ERROR, "The KDC {} closed the connection before the end of the reply", address.toString());
        received += static_cast<size_t>(result);
    }
}

}

String exchangeWithKDC(const Poco::Net::SocketAddress & address, std::string_view request, const KDCTransportSettings & settings)
{
    if (request.size() > std::numeric_limits<Int32>::max())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Kerberos request of {} bytes is too long", request.size());

    try
    {
        Poco::Net::StreamSocket socket;
        socket.connect(address, settings.connect_timeout);
        socket.setNoDelay(true);
        UInt64 deadline_ns = clock_gettime_ns() + static_cast<UInt64>(std::max<Int64>(settings.exchange_timeout.totalMicroseconds(), 0)) * 1000;

        String framed;
        framed.reserve(4 + request.size());
        UInt32 length = static_cast<UInt32>(request.size());
        for (int shift = 24; shift >= 0; shift -= 8)
            framed.push_back(static_cast<char>((length >> shift) & 0xFF));
        framed.append(request);
        sendAll(socket, framed, deadline_ns, address);

        unsigned char prefix[4];
        receiveAll(socket, reinterpret_cast<char *>(prefix), sizeof(prefix), deadline_ns, address);
        UInt32 reply_length = (UInt32{prefix[0]} << 24) | (UInt32{prefix[1]} << 16) | (UInt32{prefix[2]} << 8) | UInt32{prefix[3]};
        /// The high bit is reserved for extensions (RFC 4120, section 7.2.2), which no KDC sends as a reply.
        if (reply_length & 0x80000000)
            throw NetException(ErrorCodes::NETWORK_ERROR, "The KDC {} sent a reply with the reserved high bit of the length set", address.toString());
        if (reply_length == 0)
            throw NetException(ErrorCodes::NETWORK_ERROR, "The KDC {} sent an empty reply", address.toString());
        if (reply_length > settings.max_reply_size)
            throw NetException(ErrorCodes::NETWORK_ERROR, "The KDC {} sent a reply of {} bytes, more than the limit of {} bytes",
                address.toString(), reply_length, settings.max_reply_size);

        String reply(reply_length, '\0');
        receiveAll(socket, reply.data(), reply.size(), deadline_ns, address);
        return reply;
    }
    catch (const Poco::TimeoutException &)
    {
        throw NetException(ErrorCodes::SOCKET_TIMEOUT, "Timeout exceeded while talking to the KDC {}", address.toString());
    }
    catch (const Poco::Net::NetException & e)
    {
        throw NetException(ErrorCodes::NETWORK_ERROR, "Cannot talk to the KDC {}: {}", address.toString(), e.displayText());
    }
}

KDCTCPTransport::KDCTCPTransport(std::shared_ptr<const Config> config_, KDCTransportSettings settings_)
    : config(std::move(config_)), settings(settings_)
{
}

String KDCTCPTransport::exchange(std::string_view realm, std::string_view request)
{
    auto kdcs = config->getKDCs(realm);
    if (kdcs.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "Cannot find KDC for realm \"{}\": there is no `kdc` entry for the realm in the `[realms]` section of `krb5.conf`"
            " (DNS lookup of KDCs is not supported)", realm);

    LoggerPtr log = getLogger("Kerberos");
    String errors;
    for (const auto & kdc : kdcs)
    {
        VectorWithMemoryTracking<Poco::Net::SocketAddress> addresses;
        try
        {
            auto resolved = DNSResolver::instance().resolveAddressList(kdc.host, kdc.port);
            addresses.assign(resolved.begin(), resolved.end());
        }
        catch (const NetException & e)
        {
            errors += fmt::format("; {}:{}: {}", kdc.host, kdc.port, e.message());
            continue;
        }

        for (const auto & address : addresses)
        {
            try
            {
                LOG_TRACE(log, "Sending a request of {} bytes to the KDC {} of realm {}", request.size(), address.toString(), realm);
                return exchangeWithKDC(address, request, settings);
            }
            catch (const NetException & e)
            {
                LOG_DEBUG(log, "KDC {} of realm {} failed: {}", address.toString(), realm, e.message());
                errors += fmt::format("; {}: {}", address.toString(), e.message());
            }
        }
    }
    throw NetException(ErrorCodes::NETWORK_ERROR, "Cannot contact any KDC for realm '{}'{}", realm, errors);
}

}
