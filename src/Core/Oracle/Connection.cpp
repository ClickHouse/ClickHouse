#include <Core/Oracle/Connection.h>

#include <Core/Oracle/Authentication.h>
#include <Core/Oracle/DataTypes.h>
#include <Core/Oracle/Values.h>
#include <Core/Oracle/WireFormat.h>

#include <Common/DNSResolver.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/config_version.h>
#include <Common/Stopwatch.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadHelpers.h>
#include <IO/SocketPeerClosed.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/getFQDNOrHostName.h>
#include <base/unaligned.h>

#include <Poco/Net/NetException.h>
#include <Poco/Net/StreamSocketImpl.h>
#include <Poco/String.h>

#include <fmt/ranges.h>

#if USE_SSL
#include <Common/OpenSSLHelpers.h>
#include <Poco/Net/DistrustedCertificates.h>
#include <Poco/Net/SecureStreamSocket.h>
#include <Poco/Net/SecureStreamSocketImpl.h>
#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#endif

#if defined(OS_WINDOWS)
/// Declares `WSAPOLLFD`, the `POLL*` flags and `WSAPoll`. There is no <poll.h>.
#include <Poco/UnWindows.h>
#include <winsock2.h>
#else
#include <fcntl.h>
#include <poll.h>
#endif
#include <unistd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ALL_CONNECTION_TRIES_FAILED;
    extern const int AUTHENTICATION_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_POLL;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NETWORK_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int OPENSSL_ERROR;
    extern const int ORACLE_ERROR;
    extern const int QUERY_WAS_CANCELLED;
    extern const int SOCKET_TIMEOUT;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
}

namespace Oracle
{

namespace
{

constexpr size_t DATA_FLAGS_SIZE = 2;

/// The name under which the client introduces itself.
constexpr std::string_view DRIVER_NAME = "ClickHouse";
constexpr std::string_view CLIENT_OS_USER = "clickhouse";

/// Limits for the values that come from the server.
constexpr size_t MAX_NAME_SIZE = 64 * 1024;
constexpr size_t MAX_MESSAGE_SIZE = 1024 * 1024;

/// The server decides how many warnings it sends and how long its messages are.
constexpr size_t MAX_LOGGED_WARNINGS_PER_RESPONSE = 3;
constexpr size_t MAX_SHOWN_MESSAGE_SIZE = 4096;

/// The limit of the DNS.
constexpr size_t MAX_HOST_NAME_SIZE = 255;
constexpr size_t MAX_VALUE_SIZE = MAX_LONG_LENGTH;

/// A value of a type other than `LONG` and `LONG RAW` has at most 32767 bytes in the character set of the database,
/// and its conversion to UTF-8 by the server makes it at most a few times longer. The sizes in the description
/// of a column are not used as a limit: they are in the units of the database, before the conversion.
constexpr size_t MAX_SHORT_VALUE_SIZE = 4 * 32767;
constexpr size_t MAX_COLUMNS = 16384;
constexpr size_t MAX_SESSION_PARAMETERS = 1024;
constexpr size_t MAX_REDIRECTS = 5;
constexpr size_t MAX_RESENDS = 5;

/// The packets that carry no data of a response are few. A server that sends them endlessly must not keep the client busy.
constexpr size_t MAX_CONSECUTIVE_SERVICE_PACKETS = 1000;

/// The character sets of the server in which a character takes more bytes than in UTF-8; the server
/// uses the ratio to decide which bind variables are "long".
UInt8 getStringExpansionRatio(UInt16 charset)
{
    switch (charset)
    {
        case 872: case 860: case 861: case 863:
            return 4;
        case 830: case 833: case 835: case 837: case 842: case 871: case 853: case 864:
            return 3;
        case 829: case 832: case 838: case 840: case 845: case 846: case 850: case 852: case 862: case 865: case 866:
        case 867: case 868: case 992:
            return 2;
        default:
            return 1;
    }
}

String readName(ReadBuffer & in)
{
    StringWithMemoryTracking value;
    readBytesWithUB4Length(in, value, MAX_NAME_SIZE);
    return String(value.data(), value.size());
}

/// Finds the value of `(KEY=value)` in a connect descriptor, ignoring the case of the key.
std::optional<String> findDescriptorValue(std::string_view descriptor, std::string_view key)
{
    for (size_t pos = 0; pos + key.size() + 2 <= descriptor.size(); ++pos)
    {
        if (descriptor[pos] != '(')
            continue;
        const std::string_view rest = descriptor.substr(pos + 1);
        if (rest.size() <= key.size() || rest[key.size()] != '=')
            continue;
        bool matches = true;
        for (size_t i = 0; i < key.size() && matches; ++i)
            matches = toUpperIfAlphaASCII(rest[i]) == key[i];
        if (!matches)
            continue;
        const size_t end = rest.find(')', key.size() + 1);
        if (end == std::string_view::npos)
            return {};
        return String(rest.substr(key.size() + 1, end - key.size() - 1));
    }
    return {};
}

/// Special characters are not allowed in the parts of a connect descriptor: there is no way to escape them.
void checkDescriptorValue(std::string_view value, std::string_view what)
{
    for (char c : value)
        if (c == '(' || c == ')' || c == '=' || c == '\0' || isControlASCII(c))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The {} of an Oracle server must not contain parentheses, '=' or control characters", what);
}

/// The name is resolved, compared with the certificate of the server and written to the log,
/// and it may come from a redirect.
void checkHostName(std::string_view host)
{
    if (host.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The host name of an Oracle server must not be empty");
    if (host.size() > MAX_HOST_NAME_SIZE)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The host name of an Oracle server is too long: {} bytes", host.size());
    checkDescriptorValue(host, "host name");
}

/// A text from the server for a log or for the message of an exception.
String truncateForMessage(std::string_view text)
{
    if (text.size() <= MAX_SHOWN_MESSAGE_SIZE)
        return String(text);

    /// Do not cut a character of UTF-8 in the middle.
    size_t size = MAX_SHOWN_MESSAGE_SIZE;
    while (size > 0 && (static_cast<UInt8>(text[size]) & 0xC0) == 0x80)
        --size;
    return fmt::format("{}... ({} bytes in total)", text.substr(0, size), text.size());
}

}


String getTypeName(UInt8 type)
{
    switch (type)
    {
        case TypeNum::VARCHAR: return "VARCHAR2";
        case TypeNum::NUMBER: return "NUMBER";
        case TypeNum::BINARY_INTEGER: return "BINARY_INTEGER";
        case TypeNum::LONG: return "LONG";
        case TypeNum::ROWID: return "ROWID";
        case TypeNum::DATE: return "DATE";
        case TypeNum::RAW: return "RAW";
        case TypeNum::LONG_RAW: return "LONG RAW";
        case TypeNum::CHAR: return "CHAR";
        case TypeNum::BINARY_FLOAT: return "BINARY_FLOAT";
        case TypeNum::BINARY_DOUBLE: return "BINARY_DOUBLE";
        case TypeNum::CURSOR: return "REF CURSOR";
        case TypeNum::OBJECT: return "OBJECT (an object type, a collection or XMLTYPE)";
        case TypeNum::CLOB: return "CLOB";
        case TypeNum::BLOB: return "BLOB";
        case TypeNum::BFILE: return "BFILE";
        case TypeNum::JSON: return "JSON";
        case TypeNum::VECTOR: return "VECTOR";
        case TypeNum::TIMESTAMP: return "TIMESTAMP";
        case TypeNum::TIMESTAMP_TZ: return "TIMESTAMP WITH TIME ZONE";
        case TypeNum::INTERVAL_YM: return "INTERVAL YEAR TO MONTH";
        case TypeNum::INTERVAL_DS: return "INTERVAL DAY TO SECOND";
        case TypeNum::UROWID: return "UROWID";
        case TypeNum::TIMESTAMP_LTZ: return "TIMESTAMP WITH LOCAL TIME ZONE";
        case TypeNum::BOOLEAN: return "BOOLEAN";
        default: return fmt::format("type {}", static_cast<UInt32>(type));
    }
}


#if USE_SSL
namespace
{

/** OpenSSL calls it for every certificate of the chain, with `ok` set if it has found no errors.
  *
  * The callback that Poco installs asks the handler of invalid certificates of the server configuration
  * (`openSSL.client.invalidCertificateHandler`) about a certificate that has failed the verification, and with
  * a handler that accepts everything the setting `verify_certificate` would mean nothing. This one takes the result
  * of OpenSSL as it is and adds the check of the list of distrusted certificates, which Poco does in its callback.
  */
int verifyCertificate(int ok, X509_STORE_CTX * store)
{
    if (X509 * certificate = X509_STORE_CTX_get_current_cert(store))
    {
        const int distrusted = Poco::Net::checkDistrustedCertificate(certificate);
        if (distrusted != X509_V_OK)
        {
            X509_STORE_CTX_set_error(store, distrusted);
            ok = 0;
        }
    }
    return ok;
}

}
#endif

void prepareTLSContext(ConnectionSettings & settings)
{
    if (!settings.secure)
        return;

#if USE_SSL
    /// The strict mode has no exemption from the check of the host name for the servers on the loopback interface.
    Poco::Net::Context::Params params;
    params.verificationMode = settings.verify_certificate ? Poco::Net::Context::VERIFY_STRICT : Poco::Net::Context::VERIFY_NONE;
    params.loadDefaultCAs = settings.verify_certificate && settings.ca_certificates_pem.empty();
    Poco::Net::Context::Ptr context = new Poco::Net::Context(Poco::Net::Context::CLIENT_USE, params);

    /// The host name in the certificate is checked only when the certificate is verified at all.
    context->enableExtendedCertificateVerification(settings.verify_certificate);

    if (settings.verify_certificate)
        SSL_CTX_set_verify(context->sslContext(), SSL_VERIFY_PEER, verifyCertificate);

    if (settings.verify_certificate && !settings.ca_certificates_pem.empty())
    {
        BIO_ptr bio(BIO_new_mem_buf(settings.ca_certificates_pem.data(), static_cast<int>(settings.ca_certificates_pem.size())), &BIO_free);
        if (!bio)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot read the certificates: {}", getOpenSSLErrors());

        X509_STORE * store = SSL_CTX_get_cert_store(context->sslContext());
        size_t num_certificates = 0;
        while (X509 * certificate = PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr))
        {
            const int added = X509_STORE_add_cert(store, certificate);
            X509_free(certificate);
            if (added != 1)
                throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot add a certificate of an authority: {}", getOpenSSLErrors());
            ++num_certificates;
        }
        /// The end of the input is reported as an error, like any other reason to stop.
        ERR_clear_error();
        if (num_certificates == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "No certificates in the PEM format are found in the value of `ssl_ca_pem`");
    }

    settings.tls_context = context;
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "TLS connections to Oracle are disabled, because ClickHouse was built without SSL support");
#endif
}


Transport::Transport(const ConnectionSettings & settings_, LoggerPtr log_)
    : settings(settings_), log(std::move(log_))
{
}

Transport::Transport(const ConnectionSettings & settings_, LoggerPtr log_, std::unique_ptr<ReadBuffer> in_, std::unique_ptr<WriteBuffer> out_)
    : settings(settings_), log(std::move(log_)), in(std::move(in_)), out(std::move(out_)), is_attached(true)
{
    if (settings.secure)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A connection to Oracle without a socket cannot use TLS");
}

Transport::~Transport()
{
    /// Nothing is buffered between the packets, so there is nothing to flush.
    if (out)
        out->cancel();
}

void Transport::createBuffers()
{
    if (out)
        out->cancel();
    in = std::make_unique<ReadBufferFromPocoSocket>(*socket);
    socket_in = assert_cast<ReadBufferFromPocoSocket *>(in.get());
    out = std::make_unique<WriteBufferFromPocoSocket>(*socket);

    /// The reads that wait inside the TLS layer are limited by the timeouts of the socket.
    if (deadline)
        socket_in->setHandshakeTimeout(getMillisecondsUntilDeadline());
}

void Transport::setSessionEstablished()
{
    session_established = true;
    setSocketTimeouts();
}

void Transport::setDeadline(Poco::Timespan timeout, std::string_view what)
{
    deadline.emplace(Deadline{.timeout = timeout, .watch = Stopwatch(), .what = what});
    if (socket_in)
        socket_in->setHandshakeTimeout(getMillisecondsUntilDeadline());
}

void Transport::clearDeadline()
{
    deadline.reset();
    if (socket_in)
        socket_in->clearHandshakeTimeout();
    setSocketTimeouts();
}

UInt64 Transport::getMillisecondsUntilDeadline() const
{
    const Int64 remaining = deadline->timeout.totalMilliseconds() - static_cast<Int64>(deadline->watch.elapsedMilliseconds());
    if (remaining > 0)
        return static_cast<UInt64>(remaining);

    /// The query is cancelled anyway, and the connection is not used again.
    if (cancel_sent)
        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
            "The query on the Oracle server {} was cancelled, and the server did not confirm it in {} seconds",
            peer_description, deadline->timeout.totalSeconds());

    throw Exception(ErrorCodes::SOCKET_TIMEOUT,
        "Timeout exceeded: the Oracle server {} did not complete {} in {} seconds",
        peer_description, deadline->what, deadline->timeout.totalSeconds());
}

void Transport::setSocketTimeouts()
{
    if (!socket)
        return;

    Poco::Timespan timeout = session_established ? settings.read_write_timeout : settings.connect_timeout;
    if (deadline)
        timeout = std::min(timeout, Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(getMillisecondsUntilDeadline()) * 1000));
    socket->setReceiveTimeout(timeout);
    socket->setSendTimeout(timeout);
}

void Transport::connect(const String & host, UInt16 port)
{
    if (settings.check_address)
        settings.check_address(host, port);

    if (is_attached)
    {
        accepted = false;
        sdu = SDU_INITIAL;
        current_host = host;
        peer_description = fmt::format("{}:{}", host, port);
        return;
    }

    if (out)
        out->cancel();
    out.reset();
    socket_in = nullptr;
    in.reset();
    socket.reset();
    secure = false;
    accepted = false;
    sdu = SDU_INITIAL;

    VectorWithMemoryTracking<String> errors;
    std::vector<Poco::Net::SocketAddress> addresses = DNSResolver::instance().resolveAddressList(host, port); /// STYLE_CHECK_ALLOW_STD_CONTAINERS: the type returned by `DNSResolver`
    /// Until a connection is made, the messages name what was asked for.
    peer_description = fmt::format("{}:{}", host, port);

    for (size_t i = 0; i < addresses.size(); ++i)
    {
        const auto & address = addresses[i];

        /// The connection as a whole has one time budget. What is left of it is divided between the addresses
        /// that are not tried yet, so that every one of them is tried.
        Poco::Timespan attempt_timeout = settings.connect_timeout;
        if (deadline)
        {
            const UInt64 milliseconds = std::max<UInt64>(1, getMillisecondsUntilDeadline() / (addresses.size() - i));
            attempt_timeout = std::min(attempt_timeout, Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(milliseconds) * 1000));
        }

        try
        {
            auto new_socket = std::make_unique<Poco::Net::StreamSocket>();
            new_socket->connect(address, attempt_timeout);
            socket = std::move(new_socket);
            peer_description = fmt::format("{} ({})", host, address.toString());
            break;
        }
        catch (const Poco::Exception & e)
        {
            errors.push_back(fmt::format("{}: {}", address.toString(), e.displayText()));
        }
    }

    if (!socket)
        throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED,
            "Cannot connect to the Oracle server {}:{}: {}", host, port, fmt::join(errors, "; "));

    current_host = host;
    socket->setNoDelay(true);

    /// The TLS handshake is limited by the timeouts of the socket, which are what is left until the deadline.
    setSocketTimeouts();

    if (settings.secure)
        startTLS();

    createBuffers();
}

void Transport::startTLS()
{
#if USE_SSL
    if (!settings.tls_context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The TLS context of a connection to Oracle is not prepared");

    try
    {
        /// The handshake is performed here, and it is limited as a whole by the timeouts of the socket.
        auto secure_socket = Poco::Net::SecureStreamSocket::attach(*socket, current_host, settings.tls_context);
        socket = std::make_unique<Poco::Net::SecureStreamSocket>(secure_socket);
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::NETWORK_ERROR,
            "Cannot establish a TLS connection to the Oracle server {}: {}", peer_description, e.displayText());
    }
    secure = true;
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "TLS connections to Oracle are disabled, because ClickHouse was built without SSL support");
#endif
}

void Transport::renegotiateTLS()
{
#if USE_SSL && defined(OS_WINDOWS)
    /// The new TLS session needs a copy of the descriptor of the socket (see below),
    /// and the way to copy a socket on Windows is not implemented here.
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "The Oracle server {} asked for a TLS handshake on an established connection, which is not supported on Windows",
        peer_description);
#elif USE_SSL
    if (!secure)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "The Oracle server {} asked for a TLS handshake on a connection without TLS", peer_description);

    /// The process that the connection is handed over to starts a new TLS session on the same TCP connection.
    /// The old session is dropped without a notification: the listener that owned it is not listening anymore.
    /// The descriptor is duplicated, because the TLS socket closes its descriptor when it is destroyed.
    auto * old_impl = dynamic_cast<Poco::Net::SecureStreamSocketImpl *>(socket->impl());
    if (!old_impl)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of a TLS socket");

    const int new_fd = ::fcntl(old_impl->sockfd(), F_DUPFD_CLOEXEC, 0);
    if (new_fd < 0)
        throw ErrnoException(ErrorCodes::NETWORK_ERROR, "Cannot duplicate a socket");

    std::unique_ptr<Poco::Net::StreamSocket> plain_socket;
    try
    {
        plain_socket = std::make_unique<Poco::Net::StreamSocket>(new Poco::Net::StreamSocketImpl(new_fd));
    }
    catch (...)
    {
        [[maybe_unused]] int err = ::close(new_fd);
        throw;
    }

    if (SSL * ssl = old_impl->ssl())
        SSL_set_shutdown(ssl, SSL_SENT_SHUTDOWN | SSL_RECEIVED_SHUTDOWN);

    if (out)
        out->cancel();
    out.reset();
    socket_in = nullptr;
    in.reset();
    socket = std::move(plain_socket);
    secure = false;

    socket->setNoDelay(true);
    setSocketTimeouts();
    startTLS();
    createBuffers();
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "TLS connections to Oracle are disabled, because ClickHouse was built without SSL support");
#endif
}

void Transport::setAccepted(UInt32 sdu_)
{
    accepted = true;
    sdu = std::clamp(sdu_, SDU_MIN, SDU_MAX);
}

void Transport::sendPacket(UInt8 type, UInt8 flags, std::string_view payload)
{
    const size_t size = PACKET_HEADER_SIZE + payload.size();
    char header[PACKET_HEADER_SIZE] = {};
    if (accepted)
    {
        unalignedStoreBigEndian<UInt32>(header, static_cast<UInt32>(size));
    }
    else
    {
        if (size > std::numeric_limits<UInt16>::max())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Too large packet for an Oracle server before the connection is accepted");
        unalignedStoreBigEndian<UInt16>(header, static_cast<UInt16>(size));
    }
    header[4] = static_cast<char>(type);
    header[5] = static_cast<char>(flags);

    try
    {
        out->write(header, sizeof(header));
        out->write(payload.data(), payload.size());
        out->next();
    }
    catch (const Exception & e)
    {
        /// A timeout of the socket at the deadline: tell what the server did not complete.
        if (e.code() == ErrorCodes::SOCKET_TIMEOUT && deadline)
            UNUSED(getMillisecondsUntilDeadline());
        throw;
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::NETWORK_ERROR, "Cannot send data to the Oracle server {}: {}", peer_description, e.displayText());
    }
}

void Transport::sendMarker(UInt8 marker_type)
{
    const char payload[] = {1, 0, static_cast<char>(marker_type)};
    sendPacket(PacketType::MARKER, 0, std::string_view(payload, sizeof(payload)));
}

void Transport::requestCancel()
{
    if (cancel_requested.exchange(true))
        return;

    /// The request is made by a thread that must not throw. If the waiting thread cannot be woken up,
    /// it notices the request when its wait ends.
    try
    {
        wakeup.notify();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot wake up the thread that waits for a response of the Oracle server");
    }
}

void Transport::waitForData()
{
    /// Without a socket, all the data is in the buffer already.
    if (is_attached)
        return;

    const Poco::Timespan timeout = session_established ? settings.read_write_timeout : settings.connect_timeout;
    Stopwatch watch;

    while (true)
    {
        const bool can_cancel = session_established && !cancel_sent;
        if (can_cancel && cancel_requested.load(std::memory_order_relaxed))
        {
            /// The server answers with a marker packet, then with an error after the reset.
            cancel_sent = true;
            LOG_DEBUG(log, "Interrupting the current call of the Oracle server {}", peer_description);
            sendMarker(MarkerType::INTERRUPT);

            /// A server that does not confirm the interruption soon is not waited for: the connection is closed instead.
            setDeadline(settings.connect_timeout, "the interruption of a call");
            continue;
        }

        /// The deadline is checked first: if both have passed, it tells what the server did not complete.
        Int64 remaining_ms = timeout.totalMilliseconds() - static_cast<Int64>(watch.elapsedMilliseconds());
        if (deadline)
            remaining_ms = std::min(remaining_ms, static_cast<Int64>(getMillisecondsUntilDeadline()));
        if (remaining_ms <= 0)
            throw Exception(ErrorCodes::SOCKET_TIMEOUT,
                "Timeout exceeded while waiting for a response of the Oracle server {} ({} seconds)",
                peer_description, timeout.totalSeconds());

#if USE_SSL
        /// Decrypted data may wait inside the TLS layer, where `poll` does not see it.
        if (secure && socket->available() > 0)
            return;
#endif

        const int timeout_ms = static_cast<int>(std::min<Int64>(remaining_ms, std::numeric_limits<int>::max()));

#if defined(OS_WINDOWS)
        /// On Windows a `WakeupFd` is a loopback socket pair (see `WakeupFd.h`), so both are sockets and `WSAPoll`
        /// can wait on them together. The `int` it hands out is `Socket::toDescriptor` of the handle, undone here.
        WSAPOLLFD fds[] = {
            {.fd = socket->impl()->sockfd(), .events = POLLIN, .revents = 0},
            {.fd = static_cast<SOCKET>(static_cast<unsigned int>(wakeup.fd())), .events = POLLIN, .revents = 0},
        };

        const int res = WSAPoll(fds, can_cancel ? 2 : 1, timeout_ms);
        if (res == SOCKET_ERROR)
            throw Exception(ErrorCodes::CANNOT_POLL,
                "Cannot poll the socket of the Oracle server {} (WSAPoll), error code: {}", peer_description, WSAGetLastError());
#else
        pollfd fds[] = {
            {.fd = socket->impl()->sockfd(), .events = POLLIN, .revents = 0},
            {.fd = wakeup.fd(), .events = POLLIN, .revents = 0},
        };

        /// The count is not kept in a variable: its type, `nfds_t`, has 32 bits on macOS and FreeBSD and 64 bits on Linux.
        const int res = ::poll(fds, can_cancel ? 2 : 1, timeout_ms);
        if (res < 0)
        {
            if (errno == EINTR)
                continue;
            throw ErrnoException(ErrorCodes::CANNOT_POLL, "Cannot poll the socket of the Oracle server {}", peer_description);
        }
#endif

        /// Data, an error or the end of the stream: the read reports which one.
        if (res > 0 && fds[0].revents)
            return;
    }
}

void Transport::readExact(char * to, size_t size)
{
    try
    {
        while (size)
        {
            if (!in->available())
            {
                waitForData();
                if (in->eof())
                    throw Exception(ErrorCodes::NETWORK_ERROR, "The Oracle server {} closed the connection", peer_description);
            }
            const size_t piece = std::min<size_t>(size, in->available());
            memcpy(to, in->position(), piece);
            in->position() += piece;
            to += piece;
            size -= piece;
        }
    }
    catch (const Exception & e)
    {
        /// The buffer of the socket watches the same deadline, and a read inside the TLS layer may wait until it:
        /// tell what the server did not complete, the same as when the deadline passes during a wait here.
        if (e.code() == ErrorCodes::SOCKET_TIMEOUT && deadline)
            UNUSED(getMillisecondsUntilDeadline());

        /// A timeout or a cancellation keeps its code.
        throw;
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::NETWORK_ERROR, "Cannot receive data from the Oracle server {}: {}", peer_description, e.displayText());
    }
}

Transport::Packet Transport::receivePacket()
{
    for (size_t num_control_packets = 0;; ++num_control_packets)
    {
        if (num_control_packets > MAX_CONSECUTIVE_SERVICE_PACKETS)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "Too many control packets in a row from the Oracle server {}", peer_description);

        char header[PACKET_HEADER_SIZE];
        readExact(header, sizeof(header));

        const size_t size = accepted ? unalignedLoadBigEndian<UInt32>(header) : unalignedLoadBigEndian<UInt16>(header);
        if (size < PACKET_HEADER_SIZE || size > PACKET_HEADER_SIZE + SDU_MAX)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "Invalid size of a packet from the Oracle server {}: {}", peer_description, size);

        Packet packet;
        packet.type = static_cast<UInt8>(header[4]);
        packet.flags = static_cast<UInt8>(header[5]);

        packet_payload.resize(size - PACKET_HEADER_SIZE);
        readExact(packet_payload.data(), packet_payload.size());
        packet.payload = packet_payload;

        if (packet.type != PacketType::CONTROL)
            return packet;

        /// A control packet is not a part of a response.
        if (packet.payload.size() >= 2 && unalignedLoadBigEndian<UInt16>(packet.payload.data()) == ControlType::INBAND_NOTIFICATION
            && packet.payload.size() >= 10)
        {
            const UInt32 error = unalignedLoadBigEndian<UInt32>(packet.payload.data() + 6);
            if (error != 0 && error != ORA_INBAND_MESSAGE && error != ORA_SESSION_SHUTDOWN)
                throw Exception(ErrorCodes::NETWORK_ERROR,
                    "The Oracle server {} is closing the session: ORA-{:05}", peer_description, error);
        }
    }
}

bool Transport::isIdle() const
{
    if (!socket || !in || in->available())
        return false;
    return getSocketState(*socket) == SocketState::Idle;
}


PacketReadBuffer::PacketReadBuffer(Transport & transport_)
    : ReadBuffer(nullptr, 0), transport(transport_)
{
}

void PacketReadBuffer::reset()
{
    working_buffer.resize(0);
    pos = working_buffer.begin();
    interrupted = false;
}

void PacketReadBuffer::skipMarkersBeforeNextPacket()
{
    skip_markers = true;
}

bool PacketReadBuffer::nextImpl()
{
    if (interrupted)
        return false;

    for (size_t num_skipped_packets = 0;; ++num_skipped_packets)
    {
        if (num_skipped_packets > MAX_CONSECUTIVE_SERVICE_PACKETS)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "Too many packets without data in a row from the Oracle server {}", transport.getPeerDescription());

        const auto packet = transport.receivePacket();

        if (packet.type == PacketType::MARKER)
        {
            if (skip_markers)
                continue;
            last_marker_type = packet.payload.size() >= 3 ? static_cast<UInt8>(packet.payload[2]) : 0;
            interrupted = true;
            return false;
        }
        skip_markers = false;

        if (packet.type != PacketType::DATA || packet.payload.size() < DATA_FLAGS_SIZE)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "Unexpected packet of type {} from the Oracle server {}", static_cast<UInt32>(packet.type), transport.getPeerDescription());

        if (unalignedLoadBigEndian<UInt16>(packet.payload.data()) & DataFlags::END_OF_FILE)
            throw Exception(ErrorCodes::NETWORK_ERROR, "The Oracle server {} closed the session", transport.getPeerDescription());

        if (packet.payload.size() == DATA_FLAGS_SIZE)
            continue;

        /// The payload is owned by the transport, and it is not modified through this buffer.
        char * begin = const_cast<char *>(packet.payload.data()) + DATA_FLAGS_SIZE;
        working_buffer = Buffer(begin, begin + packet.payload.size() - DATA_FLAGS_SIZE);
        return true;
    }
}


PacketWriteBuffer::PacketWriteBuffer(Transport & transport_)
    : WriteBuffer(nullptr, 0), transport(transport_)
{
    reset();
}

void PacketWriteBuffer::reset()
{
    /// The first bytes of the payload are the data flags, which are always zero in a request.
    memory.assign(transport.getSDU() - PACKET_HEADER_SIZE, '\0');
    set(memory.data() + DATA_FLAGS_SIZE, memory.size() - DATA_FLAGS_SIZE);
}

void PacketWriteBuffer::nextImpl()
{
    if (offset())
        transport.sendPacket(PacketType::DATA, 0, std::string_view(memory.data(), DATA_FLAGS_SIZE + offset()));
}

void PacketWriteBuffer::finishRequest()
{
    next();
}


/// What to do in a call of the `EXECUTE` function.
struct Connection::CallOptions
{
    std::string_view sql;
    UInt16 cursor_id = 0;
    bool is_query = false;
    bool describe_only = false;

    /// Tell the types in which the columns of the open query are to be sent.
    const ColumnInfos * defines = nullptr;

    std::span<const BindColumn> binds;
    UInt32 num_rows = 1;
};


/// Reads the messages of a response.
class Connection::ResponseParser
{
public:
    explicit ResponseParser(Connection & connection_) : connection(connection_), in(connection_.in) {}

    /// The session parameters that the server returns during authentication.
    struct SessionParameter
    {
        String name;
        String value;
        UInt32 flags = 0;
    };

    bool expect_protocol = false;
    bool expect_data_types = false;
    VectorWithMemoryTracking<SessionParameter> * session_parameters = nullptr;
    ColumnInfos * described_columns = nullptr;
    const ColumnInfos * fetch_columns = nullptr;
    IRowReceiver * receiver = nullptr;

    /// The number of rows that a fetch has asked for, and the number of rows that it has got.
    UInt64 max_rows = 0;
    UInt64 num_rows = 0;

    /// The response has to end with the result of the call, which is an error message, also on success.
    /// A response that ends with a status only is not taken for a success.
    bool expect_call_result = false;
    bool has_error_message = false;

    ServerError error;
    bool interrupted = false;

    void readMessages()
    {
        while (true)
        {
            const UInt8 message_type = readUInt8(in);
            switch (message_type)
            {
                case MessageType::PROTOCOL:
                    if (!expect_protocol)
                        throwUnexpected(message_type);
                    readProtocolInfo();
                    return;
                case MessageType::DATA_TYPES:
                    if (!expect_data_types)
                        throwUnexpected(message_type);
                    readDataTypes();
                    return;
                case MessageType::SERVER_ERROR:
                    readError();
                    return;
                case MessageType::STATUS:
                    readCallStatus();
                    readUB2(in); /// The sequence number.
                    return;
                case MessageType::END_OF_RESPONSE:
                    return;
                case MessageType::PARAMETER:
                    if (session_parameters)
                        readSessionParameters();
                    else
                        readReturnParameters();
                    break;
                case MessageType::DESCRIBE_INFO:
                    if (!described_columns)
                        throwUnexpected(message_type);
                    skipBytesWithLength(in);
                    readDescribeInfo();
                    break;
                case MessageType::ROW_HEADER:
                    readRowHeader();
                    break;
                case MessageType::BIT_VECTOR:
                    readBitVector();
                    break;
                case MessageType::ROW_DATA:
                    if (!fetch_columns || !receiver)
                        throwUnexpected(message_type);
                    readRow();
                    break;
                case MessageType::WARNING:
                    readWarning();
                    break;
                case MessageType::SERVER_SIDE_PIGGYBACK:
                    readServerSidePiggyback();
                    break;
                case MessageType::TOKEN:
                    readUB8(in);
                    break;
                default:
                    throwUnexpected(message_type);
            }
        }
    }

private:
    [[noreturn]] void throwUnexpected(UInt8 message_type) const
    {
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Unexpected message of type {} in a response of the Oracle server {}",
            static_cast<UInt32>(message_type), connection.transport.getPeerDescription());
    }

    void readProtocolInfo()
    {
        readUInt8(in); /// The version of the protocol of the server.
        readUInt8(in);

        /// The banner of the server, terminated with zero.
        size_t banner_size = 0;
        while (readUInt8(in) != 0)
        {
            ++banner_size;
            if (banner_size > MAX_NAME_SIZE)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too long banner of the Oracle server");
        }

        connection.server_charset = readUInt16LE(in);
        readUInt8(in); /// The flags of the server.

        const UInt16 num_elements = readUInt16LE(in);
        skipBytes(in, static_cast<size_t>(num_elements) * 5);

        /// The description of the representation of the data on the server; it has the national character set inside.
        const UInt16 fdo_size = readUInt16BE(in);
        String fdo(fdo_size, '\0');
        in.readStrict(fdo.data(), fdo.size());
        if (fdo.size() < 7)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too short data representation description of the Oracle server");
        const size_t offset = 6 + static_cast<UInt8>(fdo[5]) + static_cast<UInt8>(fdo[6]);
        if (fdo.size() < offset + 5)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too short data representation description of the Oracle server");
        connection.server_national_charset = unalignedLoadBigEndian<UInt16>(fdo.data() + offset + 3);
        connection.string_expansion_ratio = getStringExpansionRatio(connection.server_charset);

        StringWithMemoryTracking server_compile_capabilities;
        if (readBytes(in, server_compile_capabilities, MAX_NAME_SIZE) && server_compile_capabilities.size() > CompileCap::FIELD_VERSION)
        {
            const UInt8 server_field_version = static_cast<UInt8>(server_compile_capabilities[CompileCap::FIELD_VERSION]);
            if (server_field_version < connection.field_version)
            {
                connection.field_version = server_field_version;
                connection.compile_capabilities[CompileCap::FIELD_VERSION] = server_field_version;
            }
        }

        StringWithMemoryTracking server_runtime_capabilities;
        connection.max_string_size = 4000;
        if (readBytes(in, server_runtime_capabilities, MAX_NAME_SIZE) && server_runtime_capabilities.size() > RuntimeCap::TTC
            && (static_cast<UInt8>(server_runtime_capabilities[RuntimeCap::TTC]) & RuntimeCap::TTC_32K))
            connection.max_string_size = 32767;
    }

    void readDataTypes()
    {
        /// The server tells the representations it has chosen. The client has asked for the only ones it supports.
        for (size_t i = 0; ; ++i)
        {
            if (i > 65536)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many data types in a response of the Oracle server");
            if (readUInt16BE(in) == 0)
                break;
            if (readUInt16BE(in) != 0)
                skipBytes(in, 4);
        }
    }

    void readSessionParameters()
    {
        const UInt16 num_parameters = readUB2(in);
        if (num_parameters > MAX_SESSION_PARAMETERS)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too many session parameters in a response of the Oracle server");
        for (size_t i = 0; i < num_parameters; ++i)
        {
            SessionParameter parameter;
            parameter.name = readName(in);
            parameter.value = readName(in);
            parameter.flags = readUB4(in);
            session_parameters->push_back(std::move(parameter));
        }
    }

    void readKeywordValuePairs(UInt16 num_pairs)
    {
        for (size_t i = 0; i < num_pairs; ++i)
        {
            if (readUB2(in) != 0)
                skipBytesWithLength(in);
            if (readUB2(in) != 0)
                skipBytesWithLength(in);
            readUB2(in); /// The keyword.
        }
    }

    void readReturnParameters()
    {
        const UInt16 num_values = readUB2(in);
        for (size_t i = 0; i < num_values; ++i)
            readUB4(in);
        skipBytes(in, readUB2(in));
        readKeywordValuePairs(readUB2(in));
        skipBytes(in, readUB2(in)); /// The registration of a continuous query notification.
    }

    void readColumnInfo(ColumnInfo & column)
    {
        const UInt8 version = connection.field_version;

        column.type = readUInt8(in);
        column.fetch_type = column.type;
        readUInt8(in); /// Flags.
        column.precision = static_cast<Int8>(readUInt8(in));
        column.scale = static_cast<Int8>(readUInt8(in));
        column.buffer_size = readUB4(in);
        readUB4(in); /// The maximum number of the elements of an array.
        readUB8(in); /// The continuation flags.
        skipBytesWithUB4Length(in); /// The identifier of the object type.
        readUB2(in); /// The version.
        readUB2(in); /// The character set.
        column.charset_form = readUInt8(in);
        column.max_size = readUB4(in);
        if (column.type == TypeNum::RAW)
            column.max_size = column.buffer_size;
        if (version >= FieldVersion::V12_2)
            readUB4(in);
        column.nullable = readUInt8(in) != 0;
        readUInt8(in); /// The length of the name in the old protocol.
        column.name = readName(in);
        skipBytesWithUB4Length(in); /// The schema of the object type.
        skipBytesWithUB4Length(in); /// The name of the object type.
        readUB2(in); /// The position of the column.
        const UInt32 flags = readUB4(in);
        column.is_json = (flags & 0x00000100) != 0;

        if (version >= FieldVersion::V23_1)
        {
            skipBytesWithUB4Length(in); /// The schema of the domain.
            skipBytesWithUB4Length(in); /// The name of the domain.
        }
        if (version >= FieldVersion::V23_1_EXT_3)
        {
            if (readUB4(in) > 0)
            {
                readUInt8(in);
                const UInt32 num_annotations = readUB4(in);
                if (num_annotations > 65536)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Too many annotations of a column in a response of the Oracle server");
                readUInt8(in);
                for (size_t i = 0; i < num_annotations; ++i)
                {
                    skipBytesWithUB4Length(in);
                    skipBytesWithUB4Length(in);
                    readUB4(in);
                }
                readUB4(in);
            }
        }
        if (version >= FieldVersion::V23_4)
        {
            readUB4(in); /// The number of the dimensions of a vector.
            readUInt8(in);
            readUInt8(in);
        }
    }

    void readDescribeInfo()
    {
        readUB4(in); /// The maximum size of a row.
        const UInt32 num_columns = readUB4(in);
        if (num_columns > MAX_COLUMNS)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too many columns in a response of the Oracle server: {}", num_columns);
        if (num_columns > 0)
            readUInt8(in);

        described_columns->clear();
        described_columns->reserve(num_columns);
        for (size_t i = 0; i < num_columns; ++i)
            readColumnInfo(described_columns->emplace_back());

        skipBytesWithUB4Length(in); /// The current date.
        readUB4(in);
        readUB4(in);
        readUB4(in);
        readUB4(in);
        skipBytesWithUB4Length(in);
    }

    void readRowHeader()
    {
        readUInt8(in); /// Flags.
        readUB2(in); /// The number of requests.
        readUB4(in); /// The number of the iteration.
        readUB4(in); /// The number of iterations.
        readUB2(in); /// The length of the buffer.
        const UInt32 bit_vector_size = readUB4(in);
        if (bit_vector_size > 0)
        {
            readUInt8(in); /// The same length again.
            readBitVectorBytes(bit_vector_size);
        }
        skipBytesWithUB4Length(in);
    }

    void readBitVector()
    {
        if (!fetch_columns)
            throwUnexpected(MessageType::BIT_VECTOR);
        readUB2(in); /// The number of the columns sent.
        readBitVectorBytes((fetch_columns->size() + 7) / 8);
    }

    void readBitVectorBytes(size_t size)
    {
        if (!fetch_columns || size > (MAX_COLUMNS + 7) / 8)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected bit vector in a response of the Oracle server");
        connection.bit_vector.resize(size);
        in.readStrict(reinterpret_cast<char *>(connection.bit_vector.data()), size);
        connection.has_bit_vector = true;
    }

    /// The bits of the vector tell which values are sent; the rest are the same as in the previous row.
    [[nodiscard]] bool isRepeatedValue(size_t column) const
    {
        if (!connection.has_bit_vector)
            return false;
        const size_t byte = column / 8;
        return byte >= connection.bit_vector.size() || (connection.bit_vector[byte] & (1 << (column % 8))) == 0;
    }

    /// Reads a value as a whole. Returns false if it is `NULL`.
    bool readValue(std::string_view & value, size_t max_size)
    {
        /// The common case: the value is short and the packet contains it completely.
        if (in.available() >= 1)
        {
            const UInt8 length = static_cast<UInt8>(*in.position());
            if (length != 0 && length <= LENGTH_MAX_SHORT && in.available() >= static_cast<size_t>(length) + 1)
            {
                value = std::string_view(in.position() + 1, length);
                in.position() += static_cast<size_t>(length) + 1;
                return true;
            }
        }

        value_buffer.clear();
        if (!readBytes(in, value_buffer, max_size))
            return false;
        value = value_buffer;
        return true;
    }

    void readRow()
    {
        /// Otherwise the server decides how long a call lasts and how large a block is.
        if (num_rows >= max_rows)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "The Oracle server {} sent more rows than requested ({})", connection.transport.getPeerDescription(), max_rows);
        ++num_rows;

        std::string_view value;
        for (size_t i = 0; i < fetch_columns->size(); ++i)
        {
            const ColumnInfo & column = (*fetch_columns)[i];

            if (isRepeatedValue(i))
            {
                receiver->onRepeatedValue(i);
                continue;
            }

            const UInt8 type = column.fetch_type;
            const bool is_long = type == TypeNum::LONG || type == TypeNum::LONG_RAW;

            if (column.buffer_size == 0 && !is_long && type != TypeNum::UROWID)
            {
                /// The server knows from the description that the column has only `NULL` values, and sends nothing.
                receiver->onNull(i);
            }
            else if (type == TypeNum::ROWID)
            {
                /// The first byte only tells whether there is a value. It is not the size of what follows:
                /// Oracle 23 sends 14 there for every value, and then five integers of variable size, each with its
                /// own length, which is validated. They take from 5 to 17 bytes (11 to 13 for the rows of small tables),
                /// so there is nothing to compare this byte with.
                const UInt8 length = readUInt8(in);
                if (length == 0 || length == LENGTH_NULL_INDICATOR)
                {
                    receiver->onNull(i);
                }
                else
                {
                    const UInt32 object_id = readUB4(in);
                    const UInt16 file_number = readUB2(in);
                    readUInt8(in);
                    const UInt32 block_number = readUB4(in);
                    const UInt16 row_number = readUB2(in);
                    const String text = formatRowID(object_id, file_number, block_number, row_number);
                    receiver->onValue(i, text);
                }
            }
            else if (type == TypeNum::UROWID)
            {
                value_buffer.clear();
                if (!readBytes(in, value_buffer, MAX_SHORT_VALUE_SIZE))
                {
                    receiver->onNull(i);
                }
                else
                {
                    value_buffer.clear();
                    if (!readBytes(in, value_buffer, MAX_SHORT_VALUE_SIZE))
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Empty UROWID in a response of the Oracle server");
                    const String text = formatUniversalRowID(value_buffer);
                    receiver->onValue(i, text);
                }
            }
            else
            {
                /// Only a long value may be as large as the server likes.
                if (readValue(value, is_long ? MAX_VALUE_SIZE : MAX_SHORT_VALUE_SIZE))
                    receiver->onValue(i, value);
                else
                    receiver->onNull(i);

                if (is_long)
                {
                    readSB4(in); /// The indicator of `NULL`.
                    readUB4(in); /// The return code.
                }
            }
        }

        connection.has_bit_vector = false;
        receiver->onRowEnd();
    }

    void readWarning()
    {
        const UInt16 code = readUB2(in);
        const UInt16 size = readUB2(in);
        readUB2(in); /// Flags.
        if (code != 0 && size > 0)
        {
            StringWithMemoryTracking message;
            readBytes(in, message, MAX_MESSAGE_SIZE);
            if (num_logged_warnings < MAX_LOGGED_WARNINGS_PER_RESPONSE)
            {
                ++num_logged_warnings;
                LOG_DEBUG(connection.log, "Warning from the Oracle server: {}",
                    truncateForMessage(trimWhitespace(std::string_view(message))));
            }
        }
    }

    void readServerSidePiggyback()
    {
        const UInt8 opcode = readUInt8(in);
        switch (opcode)
        {
            case ServerPiggyback::LTXID:
                skipBytesWithUB4Length(in);
                break;
            case ServerPiggyback::QUERY_CACHE_INVALIDATION:
            case ServerPiggyback::TRACE_EVENT:
                break;
            case ServerPiggyback::OS_PID_MTS:
                readUB2(in);
                skipBytesWithLength(in);
                break;
            case ServerPiggyback::SYNC:
            {
                readUB2(in); /// The number of the data types.
                readUInt8(in);
                const UInt16 num_pairs = readUB2(in);
                readUInt8(in);
                readKeywordValuePairs(num_pairs);
                readUB4(in); /// Flags.
                break;
            }
            case ServerPiggyback::EXT_SYNC:
                readUB2(in);
                readUInt8(in);
                break;
            case ServerPiggyback::AC_REPLAY_CONTEXT:
                readUB2(in);
                readUInt8(in);
                readUB4(in);
                readUB4(in);
                readUInt8(in);
                skipBytesWithUB4Length(in);
                break;
            case ServerPiggyback::SESS_RET:
            {
                readUB2(in);
                readUInt8(in);
                const UInt16 num_pairs = readUB2(in);
                if (num_pairs > 0)
                {
                    readUInt8(in);
                    readKeywordValuePairs(num_pairs);
                }
                readUB4(in); /// The flags of the session.
                readUB4(in); /// The identifier of the session.
                readUB2(in); /// The serial number of the session.
                break;
            }
            case ServerPiggyback::SESS_SIGNATURE:
                readUB2(in);
                readUInt8(in);
                readUB8(in);
                readUB8(in);
                readUB8(in);
                break;
            default:
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "Unexpected piggyback message with opcode {} in a response of the Oracle server", static_cast<UInt32>(opcode));
        }
    }

    void readCallStatus()
    {
        connection.transaction_in_progress = (readUB4(in) & CALL_STATUS_TRANSACTION_IN_PROGRESS) != 0;
    }

    void readError()
    {
        has_error_message = true;
        readCallStatus();
        readUB2(in); /// The sequence number.
        readUB4(in); /// The number of the current row.
        readUB2(in); /// The error number.
        readUB2(in);
        readUB2(in);
        error.cursor_id = readUB2(in);
        error.position = readSB2(in);
        readUInt8(in); /// The type of the statement.
        readUInt8(in); /// Is the error fatal.
        readUInt8(in); /// Flags.
        readUInt8(in); /// The options of the cursor.
        readUInt8(in);
        readUInt8(in); /// Flags.

        /// The identifier of the last row.
        readUB4(in);
        readUB2(in);
        readUInt8(in);
        readUB4(in);
        readUB2(in);

        readUB4(in); /// The error of the operating system.
        readUInt8(in); /// The number of the statement.
        readUInt8(in); /// The number of the call.
        readUB2(in);
        readUB4(in); /// The number of successful iterations.
        skipBytesWithUB4Length(in);

        /// The errors of the rows of an array execution. They are not asked for, so the arrays are empty.
        const UInt16 num_batch_errors = readUB2(in);
        if (num_batch_errors > 0)
        {
            const UInt8 first_byte = readUInt8(in);
            for (size_t i = 0; i < num_batch_errors; ++i)
            {
                if (first_byte == LENGTH_LONG_INDICATOR)
                    readUB4(in);
                readUB2(in);
            }
            if (first_byte == LENGTH_LONG_INDICATOR)
                skipBytes(in, 1);
        }

        const UInt32 num_batch_offsets = readUB4(in);
        if (num_batch_offsets > 65535)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too many row errors in a response of the Oracle server");
        if (num_batch_offsets > 0)
        {
            const UInt8 first_byte = readUInt8(in);
            for (size_t i = 0; i < num_batch_offsets; ++i)
            {
                if (first_byte == LENGTH_LONG_INDICATOR)
                    readUB4(in);
                readUB4(in);
            }
            if (first_byte == LENGTH_LONG_INDICATOR)
                skipBytes(in, 1);
        }

        const UInt16 num_batch_messages = readUB2(in);
        if (num_batch_messages > 0)
        {
            skipBytes(in, 1);
            for (size_t i = 0; i < num_batch_messages; ++i)
            {
                readUB2(in);
                skipBytesWithLength(in);
                skipBytes(in, 2);
            }
        }

        error.code = readUB4(in);
        error.row_count = readUB8(in);

        if (connection.field_version >= FieldVersion::V20_1)
        {
            readUB4(in); /// The type of the statement.
            readUB4(in); /// The checksum of the server.
        }

        if (error.code != 0)
        {
            StringWithMemoryTracking message;
            readBytes(in, message, MAX_MESSAGE_SIZE);
            error.message = String(trimWhitespace(std::string_view(message)));
        }
    }

    Connection & connection;
    PacketReadBuffer & in;
    StringWithMemoryTracking value_buffer;
    size_t num_logged_warnings = 0;
};


Connection::Connection(const ConnectionSettings & settings_)
    : settings(settings_)
    , log(getLogger("OracleConnection"))
    , transport(settings, log)
    , in(transport)
    , out(transport)
{
    initialize();

    try
    {
        /// Everything until the session is established has to fit into the timeout of the connection: the attempts
        /// to connect to all the addresses of the host, the TLS handshake, the negotiation and the authentication,
        /// and the same again after every redirect. A timeout of the socket alone limits only the silence of the server.
        transport.setDeadline(settings.connect_timeout, "the login");
        connect();
        negotiateProtocol();
        negotiateDataTypes();
        authenticate();
        transport.setSessionEstablished();
        initializeSession();
        transport.clearDeadline();
    }
    catch (...)
    {
        out.cancel();
        throw;
    }
}

Connection::Connection(const ConnectionSettings & settings_, std::unique_ptr<ReadBuffer> server_in, std::unique_ptr<WriteBuffer> server_out)
    : settings(settings_)
    , log(getLogger("OracleConnection"))
    , transport(settings, log, std::move(server_in), std::move(server_out))
    , in(transport)
    , out(transport)
{
    initialize();

    try
    {
        connect();
        negotiateProtocol();
        negotiateDataTypes();
        transport.setSessionEstablished();
    }
    catch (...)
    {
        out.cancel();
        throw;
    }
}

void Connection::initialize()
{
    checkHostName(settings.host);
    checkDescriptorValue(settings.service_name, "service name");
    if (settings.service_name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The service name of an Oracle server must not be empty");
    if (settings.user.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The user name for an Oracle server must not be empty");

    /// The capabilities are the ones of the thin drivers published by Oracle, without the optional
    /// features that are not implemented here (pipelining, session-less transactions, vectors, renegotiation).
    compile_capabilities[CompileCap::SQL_VERSION] = 6;
    compile_capabilities[CompileCap::LOGON_TYPES] = 0xEA;
    compile_capabilities[CompileCap::FEATURE_BACKPORT] = 0x18;
    compile_capabilities[CompileCap::FIELD_VERSION] = field_version;
    compile_capabilities[CompileCap::SERVER_DEFINE_CONV] = 1;
    compile_capabilities[CompileCap::DEQUEUE_WITH_SELECTOR] = 1;
    compile_capabilities[CompileCap::TTC1] = 0x29;
    compile_capabilities[CompileCap::OCI1] = 0x90;
    compile_capabilities[CompileCap::TDS_VERSION] = 3;
    compile_capabilities[CompileCap::RPC_VERSION] = 7;
    compile_capabilities[CompileCap::RPC_SIG] = 3;
    compile_capabilities[CompileCap::DBF_VERSION] = 1;
    compile_capabilities[CompileCap::LOB] = 0xCF;
    compile_capabilities[CompileCap::TTC2] = 0x04;
    compile_capabilities[CompileCap::UB2_DTY] = 1;
    compile_capabilities[CompileCap::CLIENT_FN] = 12;
    compile_capabilities[CompileCap::TTC3] = 0xB8;
    compile_capabilities[CompileCap::SESS_SIGNATURE_VERSION] = FieldVersion::V12_2;
    compile_capabilities[CompileCap::TTC4] = 0x04;
    compile_capabilities[CompileCap::LOB2] = 0x05;

    runtime_capabilities[RuntimeCap::COMPAT] = RuntimeCap::COMPAT_81;
    runtime_capabilities[RuntimeCap::TTC] = RuntimeCap::TTC_ZERO_COPY | RuntimeCap::TTC_32K;
}

Connection::~Connection()
{
    out.cancel();
}

void Connection::sendConnectPacket(const String & connect_data, UInt8 packet_flags)
{
    if (connect_data.size() > std::numeric_limits<UInt16>::max() - 256)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too long connect descriptor for an Oracle server");

    const UInt8 nsi_flags = NSI_SUPPORT_SECURITY_RENEGOTIATION | NSI_DISABLE_NA;

    WriteBufferFromOwnString packet;
    writeUInt16BE(packet, TNS_VERSION_DESIRED);
    writeUInt16BE(packet, TNS_VERSION_MINIMUM);
    writeUInt16BE(packet, SERVICE_OPTIONS_DONT_CARE);
    writeUInt16BE(packet, static_cast<UInt16>(SDU_REQUESTED));
    writeUInt16BE(packet, static_cast<UInt16>(SDU_REQUESTED));
    writeUInt16BE(packet, PROTOCOL_CHARACTERISTICS);
    writeUInt16BE(packet, 0); /// The line turnaround.
    writeUInt16BE(packet, 1); /// The byte order.
    writeUInt16BE(packet, static_cast<UInt16>(connect_data.size()));
    writeUInt16BE(packet, 74); /// The offset of the connect data from the start of the packet.
    writeUInt32BE(packet, 0); /// The maximum size of the connect data that can be received.
    writeUInt8(packet, nsi_flags);
    writeUInt8(packet, nsi_flags);
    writeUInt64BE(packet, 0);
    writeUInt64BE(packet, 0);
    writeUInt64BE(packet, 0);
    writeUInt32BE(packet, SDU_REQUESTED);
    writeUInt32BE(packet, SDU_REQUESTED);
    writeUInt32BE(packet, 0); /// Flags.
    writeUInt32BE(packet, 0); /// Flags.

    /// Long connect data is sent in a separate packet.
    if (connect_data.size() <= MAX_CONNECT_DATA_IN_CONNECT_PACKET)
    {
        packet.write(connect_data.data(), connect_data.size());
        transport.sendPacket(PacketType::CONNECT, packet_flags, packet.str());
    }
    else
    {
        transport.sendPacket(PacketType::CONNECT, packet_flags, packet.str());
        String data_packet(DATA_FLAGS_SIZE, '\0');
        data_packet += connect_data;
        transport.sendPacket(PacketType::DATA, 0, data_packet);
    }
}

void Connection::connect()
{
    const auto build_connect_data = [&](const String & host, UInt16 port)
    {
        return fmt::format(
            "(DESCRIPTION=(ADDRESS=(PROTOCOL={})(HOST={})(PORT={}))(CONNECT_DATA=(SERVICE_NAME={})(CID=(PROGRAM={})(HOST={})(USER={}))))",
            settings.secure ? "tcps" : "tcp", host, port, settings.service_name, DRIVER_NAME, getFQDNOrHostName(), CLIENT_OS_USER);
    };

    String host = settings.host;
    UInt16 port = settings.port;
    String connect_data = build_connect_data(host, port);
    UInt8 packet_flags = 0;
    size_t num_redirects = 0;
    size_t num_resends = 0;

    transport.connect(host, port);

    while (true)
    {
        sendConnectPacket(connect_data, packet_flags);
        const auto packet = transport.receivePacket();

        if (packet.type == PacketType::ACCEPT)
        {
            if (packet.payload.size() < 28)
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "Too short accept packet from the Oracle server");

            protocol_version = unalignedLoadBigEndian<UInt16>(packet.payload.data());
            if (protocol_version < TNS_VERSION_MIN_ACCEPTED)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "The Oracle server {} uses the version {} of the Oracle Net protocol, which is not supported. "
                    "Oracle Database 12.1 or newer is required", transport.getPeerDescription(), protocol_version);

            const UInt8 flags = static_cast<UInt8>(packet.payload[14]);
            if (flags & NSI_NA_REQUIRED)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "The Oracle server {} requires Native Network Encryption or Data Integrity, which is not supported. "
                    "Use TLS (the `secure` setting with a TCPS listener) instead", transport.getPeerDescription());

            transport.setAccepted(unalignedLoadBigEndian<UInt32>(packet.payload.data() + 24));
            out.reset();
            return;
        }

        if (packet.type == PacketType::REFUSE)
        {
            String message;
            if (packet.payload.size() >= 4)
            {
                const size_t size = std::min<size_t>(unalignedLoadBigEndian<UInt16>(packet.payload.data() + 2), packet.payload.size() - 4);
                message = String(packet.payload.substr(4, size));
            }

            UInt32 code = 0;
            if (auto value = findDescriptorValue(message, "ERR"))
                tryParse(code, *value);

            if (code == ORA_INVALID_SERVICE_NAME)
                throw Exception(ErrorCodes::NETWORK_ERROR,
                    "The service `{}` is not registered with the listener of the Oracle server {} (ORA-12514)",
                    settings.service_name, transport.getPeerDescription());
            if (code != 0)
                throw Exception(ErrorCodes::NETWORK_ERROR,
                    "The listener of the Oracle server {} refused the connection with the error ORA-{:05}",
                    transport.getPeerDescription(), code);
            throw Exception(ErrorCodes::NETWORK_ERROR,
                "The listener of the Oracle server {} refused the connection", transport.getPeerDescription());
        }

        if (packet.type == PacketType::REDIRECT)
        {
            ++num_redirects;
            if (num_redirects > MAX_REDIRECTS)
                throw Exception(ErrorCodes::NETWORK_ERROR, "Too many redirects from the Oracle server {}", transport.getPeerDescription());
            if (packet.payload.size() < 2)
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "Too short redirect packet from the Oracle server");

            /// The address to connect to and the new connect data, separated by a zero byte, are either in the same packet
            /// or in the next one.
            const size_t redirect_size = unalignedLoadBigEndian<UInt16>(packet.payload.data());
            String redirect_data;
            if (packet.payload.size() > 2)
            {
                redirect_data = String(packet.payload.substr(2, redirect_size));
            }
            else
            {
                const auto data_packet = transport.receivePacket();
                if (data_packet.type != PacketType::DATA || data_packet.payload.size() < DATA_FLAGS_SIZE)
                    throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "Unexpected packet after a redirect packet from the Oracle server");
                redirect_data = String(data_packet.payload.substr(DATA_FLAGS_SIZE, redirect_size));
            }

            const size_t separator = redirect_data.find('\0');
            const String address = redirect_data.substr(0, separator);

            const auto redirect_host = findDescriptorValue(address, "HOST");
            const auto redirect_port = findDescriptorValue(address, "PORT");
            UInt16 new_port = 0;
            if (!redirect_host || redirect_host->empty() || !redirect_port || !tryParse(new_port, *redirect_port) || new_port == 0)
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "Cannot find the address in a redirect from the Oracle server {}", transport.getPeerDescription());

            if (auto protocol = findDescriptorValue(address, "PROTOCOL"))
            {
                const bool redirect_secure = Poco::toLower(*protocol) == "tcps";
                if (redirect_secure != settings.secure)
                    throw Exception(ErrorCodes::NETWORK_ERROR,
                        "The Oracle server {} redirects to an address with the protocol `{}`, which differs from the protocol of the connection",
                        transport.getPeerDescription(), *protocol);
            }

            host = *redirect_host;
            port = new_port;
            checkHostName(host);
            connect_data = separator == String::npos ? build_connect_data(host, port) : redirect_data.substr(separator + 1);
            packet_flags = PacketFlags::REDIRECT;

            LOG_DEBUG(log, "The Oracle server {} redirects to {}:{}", transport.getPeerDescription(), host, port);
            transport.connect(host, port);
            continue;
        }

        if (packet.type == PacketType::RESEND)
        {
            ++num_resends;
            if (num_resends > MAX_RESENDS)
                throw Exception(ErrorCodes::NETWORK_ERROR,
                    "Too many requests to repeat the connect packet from the Oracle server {}", transport.getPeerDescription());
            if (packet.flags & PacketFlags::TLS_RENEGOTIATE)
                transport.renegotiateTLS();
            continue;
        }

        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Unexpected packet of type {} from the Oracle server {} in response to a connect packet",
            static_cast<UInt32>(packet.type), transport.getPeerDescription());
    }
}

void Connection::negotiateProtocol()
{
    writeUInt8(out, MessageType::PROTOCOL);
    writeUInt8(out, 6); /// The version of the protocol: 8.1 and newer.
    writeUInt8(out, 0);
    out.write(DRIVER_NAME.data(), DRIVER_NAME.size());
    writeUInt8(out, 0);
    out.finishRequest();

    ResponseParser parser(*this);
    parser.expect_protocol = true;
    receiveResponse(parser);
    if (parser.error.code)
        throwServerError(parser.error, "while negotiating the protocol");
}

void Connection::negotiateDataTypes()
{
    writeUInt8(out, MessageType::DATA_TYPES);
    writeUInt16LE(out, CHARSET_AL32UTF8);
    writeUInt16LE(out, CHARSET_AL32UTF8);
    writeUInt8(out, ENCODING_MULTI_BYTE | ENCODING_CONV_LENGTH);
    writeBytesWithLength(out, std::string_view(reinterpret_cast<const char *>(compile_capabilities), sizeof(compile_capabilities)));
    writeBytesWithLength(out, std::string_view(reinterpret_cast<const char *>(runtime_capabilities), sizeof(runtime_capabilities)));
    for (const auto & data_type : getNegotiatedDataTypes())
    {
        writeUInt16BE(out, data_type.data_type);
        writeUInt16BE(out, data_type.converted_data_type);
        writeUInt16BE(out, data_type.representation);
        writeUInt16BE(out, 0);
    }
    writeUInt16BE(out, 0);
    out.finishRequest();

    ResponseParser parser(*this);
    parser.expect_data_types = true;
    receiveResponse(parser);
    if (parser.error.code)
        throwServerError(parser.error, "while negotiating the data types");
}

void Connection::writeFunctionHeader(UInt8 function_code)
{
    const auto write_header = [&](UInt8 message_type, UInt8 code)
    {
        writeUInt8(out, message_type);
        writeUInt8(out, code);
        ++sequence_number;
        if (sequence_number == 0)
            sequence_number = 1;
        writeUInt8(out, sequence_number);
        if (field_version >= FieldVersion::V23_1_EXT_1)
            writeUB8(out, 0); /// The token of a pipeline.
    };

    /// The cursors of the finished statements are closed along with the next call.
    if (!cursors_to_close.empty())
    {
        write_header(MessageType::PIGGYBACK, FunctionCode::CLOSE_CURSORS);
        writeUInt8(out, 1);
        writeUB4(out, static_cast<UInt32>(cursors_to_close.size()));
        for (UInt16 cursor_id : cursors_to_close)
            writeUB4(out, cursor_id);
        cursors_to_close.clear();
    }

    write_header(MessageType::FUNCTION, function_code);
}

void Connection::authenticate()
{
#if USE_SSL
    const auto write_parameter = [&](std::string_view name, std::string_view value, UInt32 flags = 0)
    {
        writeBytesWithTwoLengths(out, name);
        writeBytesWithTwoLengths(out, value);
        writeUB4(out, flags);
    };

    const auto write_request = [&](UInt8 function_code, UInt32 mode, UInt32 num_parameters)
    {
        writeFunctionHeader(function_code);
        writeUInt8(out, 1);
        writeUB4(out, static_cast<UInt32>(settings.user.size()));
        writeUB4(out, mode);
        writeUInt8(out, 1);
        writeUB4(out, num_parameters);
        writeUInt8(out, 1);
        writeUInt8(out, 1);
        writeBytesWithLength(out, settings.user);
    };

    const auto throw_if_failed = [&](const ServerError & error)
    {
        if (!error.code)
            return;
        if (error.code == ORA_INVALID_CREDENTIALS || error.code == ORA_ACCOUNT_LOCKED || error.code == ORA_PASSWORD_EXPIRED)
            throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
                "Authentication of the user `{}` on the Oracle server {} failed: {}", settings.user, transport.getPeerDescription(), error.message);
        throwServerError(error, "while authenticating");
    };

    /// The first phase: the client introduces itself, the server sends the parameters of the password verifier.
    write_request(FunctionCode::AUTH_PHASE_ONE, AUTH_MODE_LOGON, 5);
    write_parameter("AUTH_TERMINAL", "unknown");
    write_parameter("AUTH_PROGRAM_NM", DRIVER_NAME);
    write_parameter("AUTH_MACHINE", getFQDNOrHostName());
    write_parameter("AUTH_PID", toString(getpid()));
    write_parameter("AUTH_SID", CLIENT_OS_USER);
    out.finishRequest();

    VectorWithMemoryTracking<ResponseParser::SessionParameter> parameters;
    {
        ResponseParser parser(*this);
        parser.session_parameters = &parameters;
        receiveResponse(parser);
        throw_if_failed(parser.error);
    }

    const auto find_parameter = [&](std::string_view name) -> const ResponseParser::SessionParameter *
    {
        for (const auto & parameter : parameters)
            if (parameter.name == name)
                return &parameter;
        return nullptr;
    };

    const auto get_parameter = [&](std::string_view name) -> const ResponseParser::SessionParameter &
    {
        if (const auto * parameter = find_parameter(name))
            return *parameter;
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "The Oracle server {} did not send the parameter `{}` during authentication", transport.getPeerDescription(), name);
    };

    AuthenticationChallenge challenge;
    {
        const auto & verifier = get_parameter("AUTH_VFR_DATA");
        challenge.verifier_type = verifier.flags;
        challenge.verifier_data = decodeHex(verifier.value);
        challenge.server_session_key = decodeHex(get_parameter("AUTH_SESSKEY").value);
        if (challenge.verifier_type == VERIFIER_TYPE_12C
            && !tryParse(challenge.verifier_iterations, get_parameter("AUTH_PBKDF2_VGEN_COUNT").value))
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "Invalid parameters of key derivation from the Oracle server {}", transport.getPeerDescription());

        /// The parameters of the derivation of the session key do not depend on the verifier: a server that derives
        /// the session key sends them for a user with the 11g verifier as well, and an old server does not send them.
        if (const auto * salt = find_parameter("AUTH_PBKDF2_CSK_SALT"))
        {
            challenge.session_key_derivation_salt = decodeHex(salt->value);
            if (!tryParse(challenge.session_key_derivation_iterations, get_parameter("AUTH_PBKDF2_SDER_COUNT").value))
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "Invalid parameters of key derivation from the Oracle server {}", transport.getPeerDescription());
        }
    }

    const AuthenticationResponse response = computeAuthenticationResponse(challenge, settings.password);
    const bool has_speedy_key = !response.speedy_key.empty();

    /// The second phase: the proof that the client knows the password, and the properties of the session.
    /// The time zone of the session is UTC, so that the values with a local time zone do not depend on the server.
    /// The statement is sent with the terminating zero byte.
    static constexpr char alter_session[] = "ALTER SESSION SET TIME_ZONE='+00:00'";

    write_request(FunctionCode::AUTH_PHASE_TWO, AUTH_MODE_LOGON | AUTH_MODE_WITH_PASSWORD, has_speedy_key ? 7 : 6);
    write_parameter("AUTH_SESSKEY", response.client_session_key, 1);
    if (has_speedy_key)
        write_parameter("AUTH_PBKDF2_SPEEDY_KEY", response.speedy_key);
    write_parameter("AUTH_PASSWORD", response.encrypted_password);
    write_parameter("SESSION_CLIENT_CHARSET", toString(CHARSET_AL32UTF8));
    write_parameter("SESSION_CLIENT_DRIVER_NAME", DRIVER_NAME);
    write_parameter("SESSION_CLIENT_VERSION", toString((VERSION_MAJOR << 24) | ((VERSION_MINOR & 0xF) << 20) | ((VERSION_PATCH & 0xFF) << 12)));
    write_parameter("AUTH_ALTER_SESSION", std::string_view(alter_session, sizeof(alter_session)), 1);
    out.finishRequest();

    parameters.clear();
    {
        ResponseParser parser(*this);
        parser.session_parameters = &parameters;
        receiveResponse(parser);
        throw_if_failed(parser.error);
    }

    /// The server proves that it knows the verifier of the password, and not just accepts anyone.
    const auto * server_response = find_parameter("AUTH_SVR_RESPONSE");
    if (!server_response || !verifyServerResponse(response.session_key, decodeHex(server_response->value)))
        throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
            "The Oracle server {} failed to prove that it knows the password of the user `{}`", transport.getPeerDescription(), settings.user);

    if (const auto * version = find_parameter("AUTH_VERSION_NO"))
    {
        UInt32 number = 0;
        if (tryParse(number, version->value))
        {
            if (field_version >= FieldVersion::V18_1_EXT_1)
                server_version = fmt::format("{}.{}.{}.{}.{}",
                    (number >> 24) & 0xFF, (number >> 16) & 0xFF, (number >> 12) & 0x0F, (number >> 4) & 0xFF, number & 0x0F);
            else
                server_version = fmt::format("{}.{}.{}.{}.{}",
                    (number >> 24) & 0xFF, (number >> 20) & 0x0F, (number >> 12) & 0x0F, (number >> 8) & 0x0F, number & 0x0F);
        }
    }

    LOG_TRACE(log, "Connected to the Oracle server {} version {} as `{}`", transport.getPeerDescription(), server_version, settings.user);
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "Connections to Oracle are disabled, because ClickHouse was built without SSL support, which the authentication needs");
#endif
}

void Connection::initializeSession()
{
    /// The date and number literals of the queries generated by ClickHouse are in these formats, and strings
    /// are compared as bytes. The statement is executed after the logon triggers of the database, which may
    /// change the settings of the session as well.
    execute(
        "ALTER SESSION SET"
        " NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'"
        " NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF'"
        " NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM'"
        " NLS_NUMERIC_CHARACTERS = '.,'"
        " NLS_COMP = BINARY"
        " NLS_SORT = BINARY"
        " TIME_ZONE = '+00:00'");
}

void Connection::receiveResponse(ResponseParser & parser)
{
    const auto check_call_result = [&]
    {
        if (parser.expect_call_result && !parser.has_error_message)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "The Oracle server {} ended a response without the result of the call", transport.getPeerDescription());
    };

    in.reset();
    try
    {
        parser.readMessages();
        check_call_result();
        return;
    }
    catch (const Exception &)
    {
        /// An interrupted response looks like one that ends in the middle of a message.
        if (!in.isInterrupted())
            throw;
    }

    /// The server has stopped the call in the middle. After the reset it tells why.
    resetAfterMarker();
    parser.interrupted = true;
    try
    {
        parser.readMessages();
    }
    catch (const Exception &)
    {
        if (!in.isInterrupted())
            throw;
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Unexpected marker packet from the Oracle server {} after a reset", transport.getPeerDescription());
    }
    check_call_result();
    if (!parser.error.code)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "The Oracle server {} interrupted a call without an error", transport.getPeerDescription());
}

void Connection::resetAfterMarker()
{
    transport.sendMarker(MarkerType::RESET);

    /// Everything up to the reset marker of the server is the rest of the interrupted response.
    /// It is limited in time as a whole, not only by the timeout of every packet.
    UInt8 marker_type = in.getLastMarkerType();
    in.reset();
    Stopwatch watch;
    while (marker_type != MarkerType::RESET)
    {
        if (static_cast<Int64>(watch.elapsedMilliseconds()) > settings.read_write_timeout.totalMilliseconds())
            throw Exception(ErrorCodes::SOCKET_TIMEOUT,
                "Timeout exceeded while waiting for the Oracle server {} to reset an interrupted call", transport.getPeerDescription());

        const auto packet = transport.receivePacket();
        if (packet.type == PacketType::MARKER && packet.payload.size() >= 3)
            marker_type = static_cast<UInt8>(packet.payload[2]);
    }

    /// The server may send several markers. The data packet that follows them starts with the error message.
    in.skipMarkersBeforeNextPacket();
}

void Connection::throwServerError(const ServerError & error, std::string_view context) const
{
    if (error.code == ORA_USER_REQUESTED_CANCEL && transport.isCancelRequested())
        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "The query on the Oracle server {} was cancelled", transport.getPeerDescription());

    throw Exception(ErrorCodes::ORACLE_ERROR, "Oracle server {} returned an error {}: {}",
        transport.getPeerDescription(), context,
        error.message.empty() ? fmt::format("ORA-{:05}", error.code) : truncateForMessage(error.message));
}

void Connection::closeCursorLater(UInt16 cursor_id)
{
    if (cursor_id)
        cursors_to_close.push_back(cursor_id);
}

void Connection::writeColumnMetadata(UInt8 type, UInt8 charset_form, UInt32 buffer_size)
{
    writeUInt8(out, type);
    writeUInt8(out, BIND_USE_INDICATORS);
    writeUInt8(out, 0); /// The precision and the scale are always zero.
    writeUInt8(out, 0);
    writeUB4(out, buffer_size);
    writeUB4(out, 0); /// The maximum number of the elements of an array.
    writeUB8(out, 0); /// The continuation flags.
    writeUB4(out, 0); /// The identifier of the object type.
    writeUB2(out, 0); /// The version.
    writeUB2(out, charset_form ? CHARSET_AL32UTF8 : 0);
    writeUInt8(out, charset_form);
    writeUB4(out, 0); /// The size of the prefetch of a large object.
    if (field_version >= FieldVersion::V12_2)
        writeUB4(out, 0);
}

bool Connection::isLongBind(const BindColumn & bind) const
{
    /// The server writes such values at the end of a row, and it decides by the same formula.
    if (bind.type == TypeNum::VARCHAR || bind.type == TypeNum::CHAR)
        return static_cast<UInt64>(bind.buffer_size) * string_expansion_ratio > max_string_size;
    return bind.buffer_size > max_string_size;
}

void Connection::writeBindRow(std::span<const BindColumn> binds, size_t row)
{
    const auto write_value = [&](const BindColumn & bind)
    {
        if (bind.nulls[row])
        {
            writeUInt8(out, 0);
            return;
        }
        const size_t begin = row ? bind.offsets[row - 1] : 0;
        writeBytesWithLength(out, std::string_view(bind.data).substr(begin, bind.offsets[row] - begin));
    };

    bool has_long = false;
    for (const auto & bind : binds)
    {
        if (isLongBind(bind))
            has_long = true;
        else
            write_value(bind);
    }

    if (has_long)
        for (const auto & bind : binds)
            if (isLongBind(bind))
                write_value(bind);
}

void Connection::writeExecute(const CallOptions & options)
{
    const bool parse = options.cursor_id == 0;
    const bool define = options.defines != nullptr;
    const UInt32 num_binds = static_cast<UInt32>(options.binds.size());

    UInt32 flags = 0;
    UInt32 execute_flags = 0;
    if (parse)
        flags |= ExecuteOption::PARSE;
    if (define)
    {
        flags |= ExecuteOption::DEFINE;
    }
    else if (options.describe_only)
    {
        flags |= ExecuteOption::DESCRIBE;
    }
    else
    {
        flags |= ExecuteOption::EXECUTE;
        execute_flags |= EXECUTE_FLAG_IMPLICIT_RESULTSET;
    }
    if (!options.describe_only)
        flags |= ExecuteOption::NOT_PLSQL;
    if (num_binds)
        flags |= ExecuteOption::BIND;

    writeFunctionHeader(FunctionCode::EXECUTE);
    writeUB4(out, flags);
    writeUB4(out, options.cursor_id);
    writeUInt8(out, parse ? 1 : 0);
    writeUB4(out, parse ? static_cast<UInt32>(options.sql.size()) : 0);
    writeUInt8(out, 1);
    writeUB4(out, 13); /// The size of the array of the numeric parameters below.
    writeUInt8(out, 0);
    writeUInt8(out, 0);
    writeUB4(out, 0); /// The size of the prefetch buffer.
    /// The number of rows to prefetch. The rows of a query are read with a separate call.
    writeUB4(out, options.is_query && !options.describe_only ? 0 : 1);
    writeUB4(out, MAX_LONG_LENGTH);
    writeUInt8(out, num_binds ? 1 : 0);
    writeUB4(out, num_binds);
    writeUInt8(out, 0);
    writeUInt8(out, 0);
    writeUInt8(out, 0);
    writeUInt8(out, 0);
    writeUInt8(out, 0);
    writeUInt8(out, define ? 1 : 0);
    writeUB4(out, define ? static_cast<UInt32>(options.defines->size()) : 0);
    writeUB4(out, 0); /// The registration of a continuous query notification.
    writeUInt8(out, 0);
    writeUInt8(out, 1);
    writeUInt8(out, 0);
    writeUB4(out, 0);
    writeUInt8(out, 0);
    writeUB4(out, 0);
    writeUB4(out, 0);
    writeUInt8(out, 0); /// The counts of the rows affected by every iteration are not needed.
    writeUB4(out, 0);
    writeUInt8(out, 0);
    if (field_version >= FieldVersion::V12_2)
    {
        writeUInt8(out, 0);
        writeUB4(out, 0);
        writeUInt8(out, 0);
        writeUB4(out, 0);
        writeUInt8(out, 0);
        if (field_version >= FieldVersion::V12_2_EXT1)
        {
            writeUInt8(out, 0);
            writeUB4(out, 0);
        }
    }

    if (parse)
        writeBytesWithLength(out, options.sql);

    /// The array of the numeric parameters.
    writeUB4(out, parse ? 1 : 0);
    if (options.is_query)
        writeUB4(out, 0);
    else
        writeUB4(out, options.num_rows);
    writeUB4(out, 0);
    writeUB4(out, 0);
    writeUB4(out, 0);
    writeUB4(out, 0);
    writeUB4(out, 0);
    writeUB4(out, options.is_query ? 1 : 0);
    writeUB4(out, 0);
    writeUB4(out, execute_flags);
    writeUB4(out, 0);
    writeUB4(out, 0);
    writeUB4(out, 0);

    if (define)
    {
        for (const auto & column : *options.defines)
        {
            /// Row identifiers are declared as strings, like the reference clients do.
            if (column.fetch_type == TypeNum::ROWID || column.fetch_type == TypeNum::UROWID)
                writeColumnMetadata(TypeNum::VARCHAR, column.charset_form, MAX_UROWID_LENGTH);
            else if (column.fetch_type == TypeNum::LONG || column.fetch_type == TypeNum::LONG_RAW)
                writeColumnMetadata(column.fetch_type, column.charset_form, MAX_LONG_LENGTH);
            else
                writeColumnMetadata(column.fetch_type, column.charset_form, column.buffer_size);
        }
    }
    else if (num_binds)
    {
        for (const auto & bind : options.binds)
            writeColumnMetadata(bind.type, bind.charset_form, bind.buffer_size);
        for (size_t row = 0; row < options.num_rows; ++row)
        {
            writeUInt8(out, MessageType::ROW_DATA);
            writeBindRow(options.binds, row);
        }
    }

    out.finishRequest();
}

namespace
{

/// Marks the connection as not reusable unless the call has got its whole response.
struct CallGuard
{
    bool & broken;
    bool completed = false;

    explicit CallGuard(bool & broken_) : broken(broken_) {}
    ~CallGuard()
    {
        if (!completed)
            broken = true;
    }
};

}

ColumnInfos Connection::describe(const String & query)
{
    CallGuard guard(broken);
    if (open_cursor)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Another query is open on the connection to Oracle");

    /// A description is requested while a query is planned, where nobody can interrupt it: limit it as a whole,
    /// and with the short timeout, because Oracle only parses the query. If it fails in the middle, the connection
    /// is not used again.
    transport.setDeadline(std::min(settings.connect_timeout, settings.read_write_timeout), "the description of a query");

    CallOptions options;
    options.sql = query;
    options.is_query = true;
    options.describe_only = true;
    writeExecute(options);

    ColumnInfos columns;
    ResponseParser parser(*this);
    parser.described_columns = &columns;
    parser.expect_call_result = true;
    receiveResponse(parser);
    guard.completed = !parser.interrupted;
    transport.clearDeadline();

    closeCursorLater(parser.error.cursor_id);
    if (parser.error.code)
        throwServerError(parser.error, "while describing a query");
    if (columns.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The query for Oracle returns no columns, only SELECT queries are supported: {}", query);
    return columns;
}

ColumnInfos Connection::executeQuery(const String & query)
{
    CallGuard guard(broken);
    if (open_cursor)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Another query is open on the connection to Oracle");

    ColumnInfos columns;
    UInt16 cursor_id = 0;
    {
        CallOptions options;
        options.sql = query;
        options.is_query = true;
        writeExecute(options);

        ResponseParser parser(*this);
        parser.described_columns = &columns;
        parser.expect_call_result = true;
        receiveResponse(parser);
        guard.completed = !parser.interrupted;

        cursor_id = parser.error.cursor_id;
        if (parser.error.code)
        {
            closeCursorLater(cursor_id);
            throwServerError(parser.error, "while executing a query");
        }
    }

    if (columns.empty() || !cursor_id)
    {
        closeCursorLater(cursor_id);
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The query for Oracle returns no columns, only SELECT queries are supported: {}", query);
    }

    /// Large objects are fetched in place as long values instead of locators, which would need a call for every value.
    bool need_define = false;
    for (auto & column : columns)
    {
        if (column.type == TypeNum::CLOB)
            column.fetch_type = TypeNum::LONG;
        else if (column.type == TypeNum::BLOB)
            column.fetch_type = TypeNum::LONG_RAW;
        else
            continue;
        if (column.fetch_type == TypeNum::LONG && column.charset_form == 0)
            column.charset_form = CHARSET_FORM_IMPLICIT;
        need_define = true;
    }

    if (need_define)
    {
        guard.completed = false;

        CallOptions options;
        options.cursor_id = cursor_id;
        options.is_query = true;
        options.defines = &columns;
        writeExecute(options);

        ResponseParser parser(*this);
        parser.expect_call_result = true;
        receiveResponse(parser);
        guard.completed = !parser.interrupted;

        if (parser.error.code)
        {
            closeCursorLater(cursor_id);
            throwServerError(parser.error, "while executing a query");
        }
    }

    open_cursor = cursor_id;
    open_columns = columns;
    has_bit_vector = false;
    return columns;
}

bool Connection::fetch(IRowReceiver & receiver, UInt32 max_rows)
{
    if (!open_cursor)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No query is open on the connection to Oracle");

    CallGuard guard(broken);

    /// A bit vector describes a row of the same response.
    has_bit_vector = false;

    writeFunctionHeader(FunctionCode::FETCH);
    writeUB4(out, *open_cursor);
    writeUB4(out, max_rows);
    out.finishRequest();

    ResponseParser parser(*this);
    parser.fetch_columns = &open_columns;
    parser.receiver = &receiver;
    parser.max_rows = max_rows;
    parser.expect_call_result = true;
    receiveResponse(parser);
    guard.completed = !parser.interrupted;

    if (parser.error.code == 0)
    {
        /// Otherwise the server could keep the reader in a loop of calls that return nothing.
        if (parser.num_rows == 0)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "The Oracle server {} returned neither rows nor the end of the result", transport.getPeerDescription());
        return true;
    }

    closeCursorLater(*open_cursor);
    open_cursor.reset();
    open_columns.clear();

    if (parser.error.code != ORA_NO_DATA_FOUND)
        throwServerError(parser.error, "while fetching the rows");
    return false;
}

void Connection::closeQuery()
{
    if (open_cursor)
    {
        closeCursorLater(*open_cursor);
        open_cursor.reset();
        open_columns.clear();
    }
}

void Connection::execute(const String & statement)
{
    executeBatch(statement, {}, 1);
}

UInt64 Connection::executeBatch(const String & statement, std::span<const BindColumn> binds, UInt32 num_rows)
{
    CallGuard guard(broken);
    if (open_cursor)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Another query is open on the connection to Oracle");

    for (const auto & bind : binds)
        if (bind.offsets.size() != num_rows || bind.nulls.size() != num_rows)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected number of values of a bind variable for Oracle");

    CallOptions options;
    options.sql = statement;
    options.binds = binds;
    options.num_rows = num_rows;
    writeExecute(options);

    ResponseParser parser(*this);
    parser.expect_call_result = true;
    receiveResponse(parser);
    guard.completed = !parser.interrupted;

    closeCursorLater(parser.error.cursor_id);
    if (parser.error.code)
        throwServerError(parser.error, "while executing a statement");
    return parser.error.row_count;
}

void Connection::simpleCall(UInt8 function_code)
{
    CallGuard guard(broken);

    writeFunctionHeader(function_code);
    out.finishRequest();

    ResponseParser parser(*this);
    receiveResponse(parser);
    guard.completed = !parser.interrupted;

    if (parser.error.code)
        throwServerError(parser.error, "while finishing a transaction");
}

void Connection::commit()
{
    simpleCall(FunctionCode::COMMIT);
}

void Connection::cancel()
{
    transport.requestCancel();
}

bool Connection::isReusable() const
{
    /// The bytes that the server has sent after the end of a response are not a part of the next one.
    /// The transport looks at the socket and at the TLS layer, and the rest of the last packet is here.
    return !broken && !open_cursor && !transaction_in_progress && !transport.isCancelRequested()
        && in.available() == 0 && transport.isIdle();
}

}

}
