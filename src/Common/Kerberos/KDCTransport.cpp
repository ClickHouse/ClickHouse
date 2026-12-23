#include <Common/Kerberos/KDCTransport.h>

#include <Common/DNSResolver.h>
#include <Common/Exception.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/Messages.h>
#include <Common/NetException.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>

#include <Poco/Exception.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <sys/socket.h>

/// macOS has no `MSG_NOSIGNAL`; Poco sets `SO_NOSIGPIPE` on its sockets there instead.
#if defined(MSG_NOSIGNAL)
constexpr int KDC_SEND_FLAGS = MSG_NOSIGNAL;
#else
constexpr int KDC_SEND_FLAGS = 0;
#endif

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

/// Poco may split one `sendBytes` into several sends, each waiting up to the remaining time, so the deadline can be
/// passed by a little. Requests are a few kilobytes and fit the socket buffer, so the send almost never waits.
void sendAll(Poco::Net::StreamSocket & socket, std::string_view data, UInt64 deadline_ns, const Poco::Net::SocketAddress & address)
{
    size_t sent = 0;
    while (sent < data.size())
    {
        socket.setSendTimeout(remainingTime(deadline_ns, address));
        size_t chunk = std::min<size_t>(data.size() - sent, 1 << 20);
        int result = socket.sendBytes(data.data() + sent, static_cast<int>(chunk), KDC_SEND_FLAGS);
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

UInt64 deadlineAfter(const Poco::Timespan & timeout)
{
    return clock_gettime_ns() + static_cast<UInt64>(std::max<Int64>(timeout.totalMicroseconds(), 0)) * 1000;
}

/// A `KRB-ERROR` with `KDC_ERR_SVC_UNAVAILABLE` is the answer of a KDC that cannot serve now; MIT tries the next one.
/// Other replies, also malformed ones, are for the caller to check.
bool isServiceUnavailableError(std::string_view reply)
{
    return peekMessageType(reply) == MessageType::KRB_ERROR && decodeKRBError(reply).error_code == ErrorCode::KDC_ERR_SVC_UNAVAILABLE;
}

}

String exchangeWithKDC(
    const Poco::Net::SocketAddress & address, std::string_view request, const KDCTransportSettings & settings, UInt64 operation_deadline_ns)
{
    if (request.size() > std::numeric_limits<Int32>::max())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Kerberos request of {} bytes is too long", request.size());

    try
    {
        Poco::Net::StreamSocket socket;
        Poco::Timespan connect_timeout = settings.connect_timeout;
        if (operation_deadline_ns != NO_DEADLINE)
            connect_timeout = std::min(connect_timeout, remainingTime(operation_deadline_ns, address));
        socket.connect(address, connect_timeout);
        socket.setNoDelay(true);
        UInt64 deadline_ns = std::min(deadlineAfter(settings.exchange_timeout), operation_deadline_ns);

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
    catch (const Poco::IOException & e)
    {
        /// Also the errors that are not `Poco::Net::NetException`, such as `EACCES` or `EMFILE` of `connect`: this address
        /// failed, the next one is tried.
        throw NetException(ErrorCodes::NETWORK_ERROR, "Cannot talk to the KDC {}: {}", address.toString(), e.displayText());
    }
}

KDCTCPTransport::KDCTCPTransport(std::shared_ptr<const Config> config_, KDCTransportSettings settings_)
    : config(std::move(config_)), settings(settings_)
{
}

String KDCTCPTransport::exchange(std::string_view realm, std::string_view request)
{
    return exchangeBefore(realm, request, deadlineAfter(Poco::Timespan(KDC_OPERATION_TIMEOUT_SECONDS, 0)));
}

String KDCTCPTransport::exchangeBefore(std::string_view realm, std::string_view request, UInt64 deadline_ns)
{
    /// As MIT `k5_sendto`: `request_timeout` bounds this one request over every KDC and address that is tried. It only
    /// shortens our limits, which are an upper bound also for a larger value.
    const Int64 request_timeout = config->getRequestTimeout();
    if (request_timeout > 0)
        deadline_ns = std::min(deadline_ns, deadlineAfter(Poco::Timespan(std::min(request_timeout, KDC_OPERATION_TIMEOUT_SECONDS), 0)));

    auto kdcs = config->getKDCs(realm);
    if (kdcs.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "Cannot find KDC for realm \"{}\": there is no `kdc` entry for the realm in the `[realms]` section of `krb5.conf`"
            " (DNS lookup of KDCs is not supported)", realm);

    LoggerPtr log = getLogger("Kerberos");
    String errors;
    auto deadline_passed = [&] { return clock_gettime_ns() >= deadline_ns; };
    for (size_t kdc_index = 0; kdc_index < kdcs.size(); ++kdc_index)
    {
        const auto & kdc = kdcs[kdc_index];
        if (deadline_passed())
            break;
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

        for (size_t address_index = 0; address_index < addresses.size(); ++address_index)
        {
            const auto & address = addresses[address_index];
            if (deadline_passed())
                break;
            /// MIT starts the next attempt a second after the previous one and waits for all of them until `request_timeout`.
            /// We try one after the other, so with `request_timeout` an attempt that is not the last gets an equal share
            /// of the time left, at least a second: a KDC that does not answer leaves time for the next ones.
            UInt64 attempt_deadline_ns = deadline_ns;
            const size_t attempts_left = (addresses.size() - address_index) + (kdcs.size() - kdc_index - 1);
            if (request_timeout > 0 && attempts_left > 1)
            {
                const UInt64 now_ns = clock_gettime_ns();
                const UInt64 left_ns = deadline_ns > now_ns ? deadline_ns - now_ns : 0;
                attempt_deadline_ns = std::min(deadline_ns, now_ns + std::max<UInt64>(left_ns / attempts_left, 1'000'000'000));
            }
            try
            {
                LOG_TRACE(log, "Sending a request of {} bytes to the KDC {} of realm {}", request.size(), address.toString(), realm);
                String reply = exchangeWithKDC(address, request, settings, attempt_deadline_ns);
                if (!isServiceUnavailableError(reply))
                    return reply;
                LOG_DEBUG(log, "KDC {} of realm {} is unavailable, trying the next one", address.toString(), realm);
                errors += fmt::format("; {}: the KDC answered that the service is unavailable", address.toString());
            }
            catch (const NetException & e)
            {
                LOG_DEBUG(log, "KDC {} of realm {} failed: {}", address.toString(), realm, e.message());
                errors += fmt::format("; {}: {}", address.toString(), e.message());
            }
        }
    }
    /// One code for every way of not getting a reply, see `isKDCUnreachableError`.
    if (deadline_passed())
        throw NetException(ErrorCodes::NETWORK_ERROR, "Cannot contact any KDC for realm '{}': timeout exceeded while talking to the KDCs{}",
            realm, errors);
    throw NetException(ErrorCodes::NETWORK_ERROR, "Cannot contact any KDC for realm '{}'{}", realm, errors);
}

bool isKDCUnreachableError(const Exception & e)
{
    return e.code() == ErrorCodes::NETWORK_ERROR;
}

}
