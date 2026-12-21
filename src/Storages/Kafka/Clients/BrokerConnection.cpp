#include <Storages/Kafka/Clients/BrokerConnection.h>

#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/Messages/APIVersions.h>
#include <Storages/Kafka/Clients/Protocol/Messages/SASL.h>
#include <Storages/Kafka/Clients/SASLAuthentication.h>

#include <Common/config_version.h>
#include <Common/logger_useful.h>

#include <algorithm>

namespace DB::Kafka
{

namespace
{

/// The size of a frame from its prefix of four bytes: an `INT32` of the protocol, which is decoded by the
/// reader of the protocol (it assembles the bytes as an unsigned value). A negative size and a size above
/// the limit of the connection are refused. The limit is a guard against garbage in the prefix (the client
/// talks to a TLS listener, for example), and it is as large as the configuration says, because a response
/// to a fetch is as large as the client asked for.
size_t decodeFrameSize(const char * prefix, Int32 limit)
{
    const Int32 size = Protocol::Reader(std::string_view(prefix, 4)).readInt32();
    if (size < 0)
        throw Exception(ErrorKind::Protocol, "Invalid frame size {} — not a Kafka PLAINTEXT listener?", size);
    if (size > limit)
        throw Exception(
            ErrorKind::Protocol,
            "Invalid frame size {} (a response has at most {} bytes, the Kafka property `receive.message.max.bytes`):"
            " the property is too low for the messages of the topic, or this is not a Kafka PLAINTEXT listener",
            size, limit);
    return static_cast<size_t>(size);
}

}

BrokerConnection::BrokerConnection(std::unique_ptr<Net::Transport> transport_, ConnectionOptions options_)
    : transport(std::move(transport_))
    , options(std::move(options_))
{
}

void BrokerConnection::open(const String & host_, UInt16 port_, const Net::Deadline & deadline)
{
    host = host_;
    port = port_;
    poisoned = false;
    next_correlation_id = 1;
    broker_versions.clear();
    transport->connect(host_, port_, deadline);
    handshakeAPIVersions(deadline);
    if (options.sasl)
        authenticateSASL(*options.sasl, deadline);
    transport->confirmPeer();
    LOG_DEBUG(options.log, "Connection {}:{}: opened ({} APIs advertised)", host, port, broker_versions.size());
}

void BrokerConnection::close()
{
    transport->close();
}

Int16 BrokerConnection::negotiateVersion(Protocol::APIKey api, Int16 min_version, Int16 max_version) const
{
    const auto it = broker_versions.find(Protocol::toWire(api));
    if (it == broker_versions.end())
        throw Exception(ErrorKind::NotSupported, "Broker does not advertise {} at all", Protocol::apiKeyName(api));
    const auto [broker_min, broker_max] = it->second;
    const Int16 version = std::min(max_version, broker_max);
    if (version < min_version || version < broker_min)
        throw Exception(
            ErrorKind::NotSupported,
            "No common version for {}: we support [v{}, v{}], broker supports [v{}, v{}]",
            Protocol::apiKeyName(api),
            min_version,
            max_version,
            broker_min,
            broker_max);
    return version;
}

std::string_view BrokerConnection::exchangeFrame(std::string_view frame, Int32 correlation_id, const Net::Deadline & deadline)
{
    if (!transport->isOpen())
        throw Exception(ErrorKind::Connection, "Connection is not open");
    if (poisoned)
        throw Exception(ErrorKind::Connection, "Connection is poisoned by an earlier failure");
    poisoned = true;
    transport->writeAll(frame, deadline);
    const std::string_view payload = recvFrame(deadline);
    /// Peek the correlation id without consuming the payload.
    Protocol::Reader peek(payload);
    const Int32 got = peek.readInt32();
    if (got != correlation_id)
        throw Exception(ErrorKind::Protocol, "Correlation id mismatch: expected {}, got {}", correlation_id, got);
    poisoned = false;
    return payload;
}

std::string_view BrokerConnection::recvFrame(const Net::Deadline & deadline)
{
    char size_buf[4];
    readExact(size_buf, 4, deadline);
    const size_t size = decodeFrameSize(size_buf, options.receive_message_max_bytes);
    readFrameBody(size, deadline);
    return {recv_buffer.data(), size};
}

std::string_view BrokerConnection::recvFrameResumable(const Net::Deadline & deadline)
{
    char size_buf[4];
    size_t got = 0;
    while (got < 4)
    {
        try
        {
            got += transport->readSome(size_buf + got, 4 - got, deadline);
        }
        catch (const Exception & e)
        {
            /// Nothing consumed yet: the frame boundary is intact, the caller
            /// may retry the receive later.
            if (got == 0 && (e.getKind() == ErrorKind::Timeout || e.getKind() == ErrorKind::Wakeup))
                poisoned = false;
            throw;
        }
    }
    const size_t size = decodeFrameSize(size_buf, options.receive_message_max_bytes);
    readFrameBody(size, deadline);
    return {recv_buffer.data(), size};
}

void BrokerConnection::readFrameBody(size_t size, const Net::Deadline & deadline)
{
    /// The declared size does not size the buffer by itself. Four bytes from anything that listens on the
    /// port pass for a size (the alert that a TLS listener answers a plaintext client with reads as
    /// 336 MiB), and the buffer of that size would be allocated and zeroed before a byte of the frame
    /// arrives. So the buffer grows as the bytes arrive: above its initial size, it is never more than
    /// twice as large as what has been received. It is kept between the frames, so the zero-fill happens
    /// once per growth, not once per frame.
    ///
    /// The growth is what the limit of the memory of the one who reads refuses when the frame does not
    /// fit. The rest of the frame stays unread then: the connection was marked as poisoned before the
    /// frame was awaited and stays so, it is not used again.
    static constexpr size_t initial_size = 64 * 1024;

    size_t got = 0;
    while (got < size)
    {
        if (got == recv_buffer.size())
        {
            try
            {
                recv_buffer.resize(std::min(size, std::max(recv_buffer.size() * 2, initial_size)));
            }
            catch (DB::Exception & e)
            {
                /// Not an error of the client. Without the context, nothing in the error would say that
                /// it is about what a broker has answered.
                e.addMessage("while reading a response of {} bytes from the broker {}:{}", size, host, port);
                throw;
            }
        }
        got += transport->readSome(recv_buffer.data() + got, std::min(size, recv_buffer.size()) - got, deadline);
    }
}

void BrokerConnection::readExact(char * data, size_t size, const Net::Deadline & deadline)
{
    size_t got = 0;
    while (got < size)
        got += transport->readSome(data + got, size - got, deadline);
}

void BrokerConnection::handshakeAPIVersions(const Net::Deadline & deadline)
{
    Protocol::APIVersionsRequest request;
    request.client_software_name = VERSION_NAME;
    request.client_software_version = VERSION_DESCRIBE;

    /// One `APIVersions` round trip at a pinned version (the negotiation map
    /// does not exist yet). Returns the response body, a view into the
    /// receive buffer that is valid until the next round trip.
    auto exchange = [&](Int16 version) -> std::string_view
    {
        const std::string_view payload = roundTrip(
            Protocol::toWire(Protocol::APIKey::APIVersions),
            version,
            Protocol::APIVersionsRequest::flexible(version),
            [&](Protocol::Writer & w) { request.encode(w, version); },
            deadline);
        Protocol::Reader r(payload);
        Protocol::ResponseHeader::decode(r, Protocol::APIVersionsRequest::responseHeaderFlexible(version));
        return payload.substr(r.position());
    };

    /// Start with the newest version we speak: every broker since Kafka 2.4 knows it.
    Int16 version = Protocol::APIVersionsRequest::max_version;
    std::string_view body = exchange(version);

    if (Protocol::APIVersionsResponse::peekErrorCode(body) == BrokerError::UNSUPPORTED_VERSION)
    {
        /// An older broker. It answers a request of an unknown version in the
        /// v0 layout and keeps the connection open; since Kafka 2.4 the answer
        /// lists the range the broker supports for this API, before that the
        /// list is empty (v0 is supported by everything that has the API).
        Protocol::Reader r(body);
        const auto rejection = Protocol::APIVersionsResponse::decodeUnsupportedVersion(r);

        Int16 fallback = Protocol::APIVersionsRequest::min_version;
        for (const auto & range : rejection.api_keys)
        {
            if (range.api_key != Protocol::toWire(Protocol::APIKey::APIVersions))
                continue;
            fallback = std::min(Protocol::APIVersionsRequest::max_version, range.max_version);
            if (fallback < range.min_version || fallback < Protocol::APIVersionsRequest::min_version)
                throw Exception(
                    ErrorKind::NotSupported,
                    "No common version for {}: we support [v{}, v{}], broker {}:{} supports [v{}, v{}]",
                    Protocol::apiKeyName(Protocol::APIKey::APIVersions),
                    Protocol::APIVersionsRequest::min_version,
                    Protocol::APIVersionsRequest::max_version,
                    host,
                    port,
                    range.min_version,
                    range.max_version);
        }
        /// A broker that rejects a version it lists as supported: the oldest
        /// version is the only safe guess left.
        if (fallback >= version)
            fallback = Protocol::APIVersionsRequest::min_version;

        LOG_DEBUG(
            options.log,
            "Connection {}:{}: the broker does not support APIVersions v{}, falling back to v{}",
            host,
            port,
            version,
            fallback);

        const Int16 rejected_version = version;
        version = fallback;
        body = exchange(version);
        if (Protocol::APIVersionsResponse::peekErrorCode(body) == BrokerError::UNSUPPORTED_VERSION)
            throw Exception(
                ErrorKind::NotSupported,
                "Broker {}:{} rejected both APIVersions v{} and v{}: cannot negotiate the protocol versions with it",
                host,
                port,
                rejected_version,
                version);
    }

    Protocol::Reader r(body);
    const auto response = Protocol::APIVersionsResponse::decode(r, version);
    if (response.error_code != BrokerError::NONE)
        throw Exception(BrokerCode{response.error_code}, "APIVersions failed");

    for (const auto & range : response.api_keys)
        broker_versions[range.api_key] = {range.min_version, range.max_version};
}

void BrokerConnection::authenticateSASL(const SASLConfig & sasl, const Net::Deadline & deadline)
{
    const auto mechanism = createSASLMechanism(sasl, host);

    /// The SASL tokens travel in `SASLAuthenticate` requests, which a broker
    /// accepts only after a `SASLHandshake` v1 (Kafka 1.0). After a v0
    /// handshake (Kafka 0.10 - 0.11) it expects raw size-prefixed tokens
    /// instead; that framing is not implemented, so say it clearly.
    {
        const auto handshake_range = broker_versions.find(Protocol::toWire(Protocol::APIKey::SASLHandshake));
        const bool handshake_too_old
            = handshake_range != broker_versions.end() && handshake_range->second.second < Protocol::SASLHandshakeRequest::min_version;
        const bool no_authenticate = handshake_range != broker_versions.end()
            && !broker_versions.contains(Protocol::toWire(Protocol::APIKey::SASLAuthenticate));
        if (handshake_too_old || no_authenticate)
            throw Exception(
                ErrorKind::NotSupported,
                "Broker {}:{} supports {} only up to v{}{}: it is older than Apache Kafka 1.0, "
                "while SASL authentication requires Apache Kafka 1.0 or newer",
                host,
                port,
                Protocol::apiKeyName(Protocol::APIKey::SASLHandshake),
                handshake_range->second.second,
                no_authenticate ? fmt::format(" and has no {}", Protocol::apiKeyName(Protocol::APIKey::SASLAuthenticate)) : String{});
    }

    {
        Protocol::SASLHandshakeRequest handshake;
        handshake.mechanism = mechanism->name();
        const auto response = call(handshake, deadline);
        if (response.error_code != BrokerError::NONE)
        {
            String mechanisms;
            for (const auto & m : response.mechanisms)
                mechanisms += (mechanisms.empty() ? "" : ", ") + m;
            throw Exception(
                BrokerCode{response.error_code},
                "SASL handshake rejected {}; broker offers: [{}]",
                mechanism->name(),
                mechanisms);
        }
    }

    std::optional<Bytes> to_send = mechanism->firstMessage();
    Int64 session_lifetime_ms = 0;
    while (to_send)
    {
        Protocol::SASLAuthenticateRequest authenticate;
        authenticate.auth_bytes = std::move(*to_send);
        const auto response = call(authenticate, deadline);
        if (response.error_code != BrokerError::NONE)
            throw Exception(
                BrokerCode{response.error_code},
                "SASL/{} authentication failed{}",
                mechanism->name(),
                response.error_message ? ": " + *response.error_message : String{});
        session_lifetime_ms = response.session_lifetime_ms;
        to_send = mechanism->nextMessage(response.auth_bytes);
    }

    /// KIP-368: the broker kills the connection when the advertised session
    /// lifetime elapses without re-authentication. Mark the connection as
    /// expiring a little earlier; the pool then recycles it (a fresh
    /// connection re-authenticates) instead of re-authenticating in place.
    if (session_lifetime_ms > 0)
    {
        const auto margin = std::min<Int64>(session_lifetime_ms / 10, 10'000);
        /// The lifetime is a number of the broker that nothing limits, and the clock counts nanoseconds in
        /// 64 bits. A session that lasts beyond the last moment of the clock expires at that moment: the
        /// deadline must not overflow into the past, which would make the connection expiring at once.
        const auto now = std::chrono::steady_clock::now();
        const auto max_lifetime = std::chrono::floor<std::chrono::milliseconds>(std::chrono::steady_clock::time_point::max() - now);
        auth_session_deadline = now + std::min(std::chrono::milliseconds(session_lifetime_ms - margin), max_lifetime);
    }

    LOG_DEBUG(options.log, "Connection {}:{}: authenticated via SASL/{}", host, port, mechanism->name());
}

}
