#include <SocketIO.h>

#if USE_SILK

#include <Common/Silk/FiberStreamSocketImpl.h>

#include <Common/Exception.h>

#include <Poco/Net/IPAddress.h>
#include <Poco/Timespan.h>

#include <silk/fibers/fiber.h>

#include <algorithm>
#include <cerrno>
#include <sys/socket.h>

#include <Common/Silk/SecureFiberStreamSocketImpl.h>
#include <Poco/Net/Context.h>
#include <Poco/Net/SecureStreamSocket.h>
#include <Poco/Net/SecureStreamSocketImpl.h>
#include <openssl/ssl.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int NETWORK_ERROR;
    extern const int SOCKET_TIMEOUT;
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int CANNOT_SCHEDULE_TASK;
}
}

namespace DB::Proxy
{

static Poco::Timespan ms(UInt64 milliseconds)
{
    return Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(milliseconds) * 1000);
}

/// Zero means no timeout, as for the socket timeouts. A zero `Poco::Timespan` passed to `connect` would instead
/// be a deadline that has already passed, so connect without a timeout then.
static void connectWithTimeout(Poco::Net::StreamSocket & socket, const Poco::Net::SocketAddress & address, UInt64 timeout_ms)
{
    if (timeout_ms)
        socket.connect(address, ms(timeout_ms));
    else
        socket.connect(address);
}

Poco::Net::SocketAddress resolveAddress(const String & host, UInt16 port)
{
    Poco::Net::IPAddress ip;
    if (Poco::Net::IPAddress::tryParse(host, ip))
        return Poco::Net::SocketAddress(ip, port);

    /// Name resolution is a blocking `getaddrinfo` call: leave the cooperative scheduler for its
    /// duration, so a slow resolver blocks only this fiber's borrowed thread, not other connections.
    silk::FiberScheduler::ThreadModeScope thread_mode;
    return Poco::Net::SocketAddress(host, port);
}

HandshakeDeadline::HandshakeDeadline(int fd_, UInt64 timeout_ms_)
    : fd(fd_)
    , timeout_ms(timeout_ms_)
{
    if (silk::FiberScheduler::run(watch, WatchdogTask{this}, &finished) != 0)
        throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Cannot start a fiber for the handshake deadline");
}

int HandshakeDeadline::watch(WatchdogTask * task) noexcept
{
    HandshakeDeadline & self = *task->self;
    silk::FiberEvent::Future future;
    self.disarmed.wait(&future);
    if (silk::FiberFuture::waitWithTimeout(&future, self.timeout_ms * 1'000'000) == ETIMEDOUT)
    {
        future.cancel();
        /// Not disarmed in the meantime: end the handshake. The descriptor stays open until the owner closes it.
        if (future.wait() == ECANCELED)
            ::shutdown(self.fd, SHUT_RDWR);
    }
    return 0;
}

void HandshakeDeadline::disarm() noexcept
{
    if (joined)
        return;
    disarmed.set();
    [[maybe_unused]] int r = finished.wait();
    joined = true;
}

void FiberSocket::armHandshakeDeadline(UInt64 timeout_ms)
{
    /// Zero means no timeout, as for the socket timeouts.
    if (timeout_ms)
    {
        handshake_deadline = std::make_unique<HandshakeDeadline>(adopted_fd >= 0 ? adopted_fd : fd(), timeout_ms);
        handshake_deadline_at = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    }
}

void FiberSocket::armHandshakeDeadlineOf(const FiberSocket & other)
{
    if (!other.handshake_deadline)
        return;
    const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(other.handshake_deadline_at - std::chrono::steady_clock::now());
    /// Zero would mean no deadline at all.
    armHandshakeDeadline(std::max<Int64>(remaining.count(), 1));
}

/// Take ownership of an accepted descriptor: from now on the returned socket closes it. If the socket
/// cannot be allocated, nothing owns the descriptor yet, so it is closed here.
static Poco::AutoPtr<Silk::FiberStreamSocketImpl> ownAcceptedDescriptor(int fd)
{
    try
    {
        return Poco::AutoPtr<Silk::FiberStreamSocketImpl>(new Silk::FiberStreamSocketImpl(fd));
    }
    catch (...)
    {
        [[maybe_unused]] int err = ::close(fd);
        throw;
    }
}

FiberSocket FiberSocket::adopt(int fd)
{
    /// Owned first, so that a failure of any allocation below closes it.
    Poco::AutoPtr<Silk::FiberStreamSocketImpl> plain = ownAcceptedDescriptor(fd);
    FiberSocket result;
    result.adopted_fd = fd;
    result.socket = Poco::Net::StreamSocket(plain.duplicate());
    /// Disable Nagle's algorithm: the proxy relays small protocol packets, and without this a
    /// request/response round-trip stalls for tens of milliseconds on Nagle/delayed-ACK.
    result.socket.setNoDelay(true);
    return result;
}

FiberSocket FiberSocket::connect(const Poco::Net::SocketAddress & address, UInt64 timeout_ms)
{
    FiberSocket result;
    result.socket = Poco::Net::StreamSocket(new Silk::FiberStreamSocketImpl);
    connectWithTimeout(result.socket, address, timeout_ms);
    result.socket.setNoDelay(true);
    return result;
}

FiberSocket FiberSocket::connectTLS(
    const Poco::Net::SocketAddress & address, UInt64 timeout_ms,
    Poco::Net::Context::Ptr context, const String & sni)
{
    FiberSocket result;
    auto * impl = new Silk::SecureFiberStreamSocketImpl(context);
    result.socket = Poco::Net::StreamSocket(impl);
    if (!sni.empty())
        impl->setPeerHostName(sni);
    /// The relaxed certificate verification skips a local peer. Tell it from the address already resolved,
    /// or it resolves the name again with a blocking DNS lookup inside the fiber.
    impl->setPeerIsLocalHost(address.host().isLoopback());
    connectWithTimeout(result.socket, address, timeout_ms);
    result.socket.setNoDelay(true);
    result.is_plaintext = false;
    return result;
}

String FiberSocket::tlsServerName()
{
    if (is_plaintext)
        return {};
    auto * impl = dynamic_cast<Poco::Net::SecureStreamSocketImpl *>(socket.impl());
    if (!impl || !impl->ssl())
        return {};
    const char * name = SSL_get_servername(impl->ssl(), TLSEXT_NAMETYPE_host_name);
    return name ? String(name) : String();
}

FiberSocket FiberSocket::adoptTLS(int fd, Poco::Net::Context::Ptr context)
{
    /// Owned first, so that a failure of any allocation below closes it.
    Poco::AutoPtr<Silk::FiberStreamSocketImpl> plain = ownAcceptedDescriptor(fd);
    FiberSocket result;
    result.adopted_fd = fd;
    result.socket = Poco::Net::StreamSocket(
        new Silk::SecureFiberStreamSocketImpl(Poco::AutoPtr<Poco::Net::StreamSocketImpl>(plain.duplicate()), context));
    result.socket.setNoDelay(true);
    result.is_plaintext = false;
    return result;
}

void FiberSocket::startServerTLS(Poco::Net::Context::Ptr context)
{
    chassert(is_plaintext && adopted_fd >= 0);
    auto * plain = dynamic_cast<Silk::FiberStreamSocketImpl *>(socket.impl());
    chassert(plain);
    /// The TLS socket shares the plaintext one, which keeps owning the descriptor: it stays the same,
    /// so the handshake deadline and the registration of the connection remain valid.
    Poco::AutoPtr<Poco::Net::StreamSocketImpl> shared(plain, /*shared=*/ true);
    socket = Poco::Net::StreamSocket(new Silk::SecureFiberStreamSocketImpl(shared, context));
    is_plaintext = false;
    completeTLSHandshake();
}

void FiberSocket::completeTLSHandshake()
{
    if (is_plaintext)
        return;
    auto * impl = dynamic_cast<Poco::Net::SecureStreamSocketImpl *>(socket.impl());
    chassert(impl);
    if (!impl->ssl() || SSL_is_init_finished(impl->ssl()))
        return;

    int rc = 0;
    try
    {
        rc = impl->completeHandshake();
    }
    catch (const Poco::TimeoutException &)
    {
        throw Exception(ErrorCodes::SOCKET_TIMEOUT, "Timeout during the TLS handshake");
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::NETWORK_ERROR, "TLS handshake failed: {}", e.displayText());
    }
    if (rc <= 0)
        throw Exception(ErrorCodes::NETWORK_ERROR, "Connection closed during the TLS handshake");

    /// Unlike the handshake run implicitly by the first read or write, `completeHandshake` does not verify
    /// the peer certificate (`extendedVerification`), and a later read cannot do it, as the handshake is over.
    try
    {
        impl->verifyPeerCertificate();
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::NETWORK_ERROR, "TLS peer certificate verification failed: {}", e.displayText());
    }
}

int FiberSocket::receive(char * buffer, int length)
{
    try
    {
        return socket.receiveBytes(buffer, length);
    }
    catch (const Poco::TimeoutException &)
    {
        throw Exception(ErrorCodes::SOCKET_TIMEOUT, "Timeout while reading from socket");
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::NETWORK_ERROR, "Cannot read from socket: {}", e.displayText());
    }
}

void FiberSocket::sendAll(const char * buffer, size_t length)
{
    size_t sent = 0;
    while (sent < length)
    {
        int n = 0;
        try
        {
            n = socket.sendBytes(buffer + sent, static_cast<int>(length - sent));
        }
        catch (const Poco::TimeoutException &)
        {
            throw Exception(ErrorCodes::SOCKET_TIMEOUT, "Timeout while writing to socket");
        }
        catch (const Poco::Exception & e)
        {
            throw Exception(ErrorCodes::NETWORK_ERROR, "Cannot write to socket: {}", e.displayText());
        }
        if (n <= 0)
            throw Exception(ErrorCodes::NETWORK_ERROR, "Connection closed while writing to socket");
        sent += n;
    }
}

void FiberSocket::setTimeouts(UInt64 receive_ms, UInt64 send_ms)
{
    socket.setReceiveTimeout(ms(receive_ms));
    socket.setSendTimeout(ms(send_ms));
}

void FiberSocket::enableFullDuplex()
{
    if (is_plaintext)
        return;
    auto * impl = dynamic_cast<Poco::Net::SecureStreamSocketImpl *>(socket.impl());
    chassert(impl);
    impl->setIndependentReadWrite(true);
}

void FiberSocket::close()
{
    disarmHandshakeDeadline();
    try
    {
        if (socket.impl()->initialized())
            socket.close();
    }
    catch (...)  // NOLINT(bugprone-empty-catch)
    {
        /// Closing a broken connection may throw; there is nothing to do about it.
    }
}

bool RecordingReader::ensure(size_t n)
{
    while (buffer.size() - pos < n)
    {
        char chunk[4096];
        int got = socket.receive(chunk, sizeof(chunk));
        if (got <= 0)
            return false;
        buffer.append(chunk, got);
    }
    return true;
}

UInt8 RecordingReader::readByte()
{
    if (!ensure(1))
        throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Unexpected end of stream while parsing a packet");
    UInt8 byte = static_cast<UInt8>(buffer[pos]);
    ++pos;
    return byte;
}

UInt8 RecordingReader::peekByte()
{
    if (!ensure(1))
        throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Unexpected end of stream while parsing a packet");
    return static_cast<UInt8>(buffer[pos]);
}

void RecordingReader::readInto(char * dst, size_t n)
{
    if (!ensure(n))
        throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Unexpected end of stream while parsing a packet");
    memcpy(dst, buffer.data() + pos, n);
    pos += n;
}

void RecordingReader::skip(size_t n)
{
    if (!ensure(n))
        throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Unexpected end of stream while parsing a packet");
    pos += n;
}

template <typename T> T RecordingReader::readLE()
{
    T value = 0;
    for (size_t i = 0; i < sizeof(T); ++i)
        value |= static_cast<T>(readByte()) << (8 * i);
    return value;
}

template <typename T> T RecordingReader::readBE()
{
    T value = 0;
    for (size_t i = 0; i < sizeof(T); ++i)
        value = static_cast<T>(value << 8) | readByte();
    return value;
}

template UInt16 RecordingReader::readLE<UInt16>();
template UInt32 RecordingReader::readLE<UInt32>();
template UInt32 RecordingReader::readBE<UInt32>();

UInt64 RecordingReader::readVarUInt()
{
    UInt64 value = 0;
    for (size_t i = 0; i < 10; ++i)
    {
        UInt8 byte = readByte();
        value |= static_cast<UInt64>(byte & 0x7F) << (7 * i);
        if (!(byte & 0x80))
            return value;
    }
    throw Exception(ErrorCodes::NETWORK_ERROR, "Malformed variable-length integer");
}

String RecordingReader::readVarString()
{
    UInt64 length = readVarUInt();
    if (length > 64 * 1024)
        throw Exception(ErrorCodes::NETWORK_ERROR, "String in handshake is too long: {}", length);
    return readFixed(length);
}

String RecordingReader::readNullTerminated()
{
    String result;
    while (true)
    {
        UInt8 byte = readByte();
        if (byte == 0)
            break;
        result += static_cast<char>(byte);
        if (result.size() > 64 * 1024)
            throw Exception(ErrorCodes::NETWORK_ERROR, "String in handshake is too long");
    }
    return result;
}

String RecordingReader::readFixed(size_t n)
{
    if (!ensure(n))
        throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Unexpected end of stream while parsing a packet");
    String result = buffer.substr(pos, n);
    pos += n;
    return result;
}

bool RecordingReader::readLine(String & line, size_t max_length)
{
    line.clear();
    while (true)
    {
        if (buffer.size() - pos == 0 && !ensure(1))
            return !line.empty();

        char c = buffer[pos];
        ++pos;
        if (c == '\n')
        {
            if (!line.empty() && line.back() == '\r')
                line.pop_back();
            return true;
        }
        line += c;
        if (line.size() > max_length)
            throw Exception(ErrorCodes::NETWORK_ERROR, "Line is too long: exceeds {} bytes", max_length);
    }
}

}

#endif
