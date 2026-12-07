#include <mysqlxx/Transport.h>
#include <mysqlxx/Protocol.h>

#include <Common/CurrentThread.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadStatus.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <base/errnoToString.h>
#include <base/scope_guard.h>

#include <fmt/format.h>

#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstddef>
#include <cstring>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>


namespace mysqlxx
{

namespace
{

/// How often a cancellable wait looks at the cancellation of the query.
constexpr int64_t cancellation_check_period_ms = 200;

/// How much is encrypted at once: the size of a TLS record.
constexpr size_t tls_chunk_size = 16384;

/// The size of the buffer between the socket and the TLS engine.
constexpr size_t tls_buffer_size = 65536;

#if defined(MSG_NOSIGNAL)
constexpr int send_flags = MSG_NOSIGNAL;
#else
constexpr int send_flags = 0;
#endif

std::string getTLSErrors()
{
    std::string res;
    while (const unsigned long error = ERR_get_error()) /// NOLINT(google-runtime-int)
    {
        char buf[256];
        ERR_error_string_n(error, buf, sizeof(buf));
        if (!res.empty())
            res += "; ";
        res += buf;
    }
    return res;
}

[[noreturn]] void throwTLSError(const std::string & message)
{
    throw TransportError(fmt::format("TLS/SSL error: {}", message), CR_SSL_CONNECTION_ERROR, 0);
}

[[noreturn]] void throwTLSError(const char * what)
{
    const std::string errors = getTLSErrors();
    throwTLSError(errors.empty() ? std::string(what) : fmt::format("{}: {}", what, errors));
}

bool isIPAddress(const std::string & host)
{
    in_addr v4{};
    in6_addr v6{};
    return inet_pton(AF_INET, host.c_str(), &v4) == 1 || inet_pton(AF_INET6, host.c_str(), &v6) == 1;
}

/// A credential is given either as its contents or as a path to a file on the server.
std::string loadCredential(const std::string & path, const std::string & pem)
{
    if (!pem.empty() || path.empty())
        return pem;

    try
    {
        std::string res;
        DB::ReadBufferFromFile in(path);
        DB::readStringUntilEOF(res, in);
        return res;
    }
    catch (const std::exception & e)
    {
        throwTLSError(fmt::format("cannot read the file '{}': {}", path, e.what()));
    }
}

using BIOPtr = std::unique_ptr<BIO, decltype(&BIO_free)>;
using X509Ptr = std::unique_ptr<X509, decltype(&X509_free)>;
using PKeyPtr = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;

BIOPtr makeMemoryBIO(const std::string & data)
{
    BIOPtr bio(BIO_new_mem_buf(data.data(), static_cast<int>(data.size())), BIO_free);
    if (!bio)
        throwTLSError("cannot allocate a memory buffer");
    return bio;
}

/// Returns the next certificate of a PEM file, or null at its end.
/// `with_trust_settings` also accepts a certificate with trust settings (`TRUSTED CERTIFICATE`).
X509Ptr readNextCertificate(BIO * bio, bool with_trust_settings = false)
{
    X509Ptr certificate(
        with_trust_settings ? PEM_read_bio_X509_AUX(bio, nullptr, nullptr, nullptr) : PEM_read_bio_X509(bio, nullptr, nullptr, nullptr),
        X509_free);
    if (!certificate)
    {
        /// The end of the file is reported as an error too.
        const unsigned long error = ERR_peek_last_error(); /// NOLINT(google-runtime-int)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wused-but-marked-unused"
        if (ERR_GET_LIB(error) == ERR_LIB_PEM && ERR_GET_REASON(error) == PEM_R_NO_START_LINE)
            ERR_clear_error();
#pragma clang diagnostic pop
    }
    return certificate;
}

/// Hands the passphrase to OpenSSL. Without one the key cannot be decrypted, and nobody is asked on a terminal.
int passphraseCallback(char * buf, int size, int /*rwflag*/, void * userdata)
{
    const auto * passphrase = static_cast<const std::string *>(userdata);
    if (!passphrase || passphrase->empty() || size <= 0 || passphrase->size() > static_cast<size_t>(size))
        return -1;
    memcpy(buf, passphrase->data(), passphrase->size());
    return static_cast<int>(passphrase->size());
}

/// Takes what `SSL_CTX_load_verify_locations` takes from a file: certificates, also the ones with trust settings
/// (`TRUSTED CERTIFICATE`), and certificate revocation lists.
void loadCertificateAuthorities(SSL_CTX * context, const std::string & pem)
{
    X509_STORE * store = SSL_CTX_get_cert_store(context);
    BIOPtr bio = makeMemoryBIO(pem);

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wused-but-marked-unused"
    STACK_OF(X509_INFO) * items = PEM_X509_INFO_read_bio(bio.get(), nullptr, nullptr, nullptr);
    if (!items)
        throwTLSError("cannot read the certificate authority");
    SCOPE_EXIT(sk_X509_INFO_pop_free(items, X509_INFO_free));

    size_t count = 0;
    for (int i = 0; i < sk_X509_INFO_num(items); ++i)
    {
        const X509_INFO * item = sk_X509_INFO_value(items, i);
        if (item->x509)
        {
            if (X509_STORE_add_cert(store, item->x509) != 1)
                throwTLSError("cannot use the certificate authority");
            ++count;
        }
        if (item->crl)
        {
            if (X509_STORE_add_crl(store, item->crl) != 1)
                throwTLSError("cannot use the certificate revocation list");
            ++count;
        }
    }
#pragma clang diagnostic pop

    /// A file which was configured and has nothing in it must not turn the verification off.
    if (!count)
        throwTLSError("cannot read the certificate authority");
}

void loadClientCertificate(SSL_CTX * context, const std::string & pem)
{
    BIOPtr bio = makeMemoryBIO(pem);

    X509Ptr certificate = readNextCertificate(bio.get(), /* with_trust_settings = */ true);
    if (!certificate || SSL_CTX_use_certificate(context, certificate.get()) != 1)
        throwTLSError("cannot read the client certificate");

    /// The rest of the file is the chain of the certificate.
    while (X509Ptr intermediate = readNextCertificate(bio.get()))
    {
        if (SSL_CTX_add_extra_chain_cert(context, intermediate.get()) != 1)
            throwTLSError("cannot use the chain of the client certificate");
        /// The context owns it now.
        [[maybe_unused]] X509 * owned_by_context = intermediate.release();
    }
}

void loadClientKey(SSL_CTX * context, const std::string & pem, const std::string & passphrase)
{
    BIOPtr bio = makeMemoryBIO(pem);
    PKeyPtr key(
        PEM_read_bio_PrivateKey(bio.get(), nullptr, passphraseCallback, const_cast<std::string *>(&passphrase)), EVP_PKEY_free);
    if (!key || SSL_CTX_use_PrivateKey(context, key.get()) != 1)
        throwTLSError("cannot read the client key");
}

}


struct Transport::TLS
{
    SSL_CTX * context = nullptr;
    SSL * ssl = nullptr;
    /// Both are owned by `ssl`. The engine reads the records of the server from `input`
    /// and puts the records for the server into `output`.
    BIO * input = nullptr;
    BIO * output = nullptr;

    /// What is on its way between the socket and the engine.
    DB::VectorWithMemoryTracking<char> buffer = DB::VectorWithMemoryTracking<char>(tls_buffer_size);

    ~TLS()
    {
        if (ssl)
            SSL_free(ssl);
        if (context)
            SSL_CTX_free(context);
    }
};


Transport::Transport() = default;

Transport::~Transport()
{
    close();
}

void Transport::close() noexcept
{
    tls.reset();
    if (fd != -1)
    {
        [[maybe_unused]] int err = ::close(fd);
        fd = -1;
    }
    is_unix_socket = false;
}

bool Transport::wait(bool for_read) const
{
    pollfd poll_fd{};
    poll_fd.fd = fd;
    poll_fd.events = for_read ? POLLIN : POLLOUT;

    const bool bounded = timeout_ms > 0;
    const UInt64 start_ns = bounded ? clock_gettime_ns(CLOCK_MONOTONIC) : 0;
    int64_t remaining_ms = timeout_ms;

    while (true)
    {
        int64_t poll_timeout_ms = bounded ? remaining_ms : -1;
        if (cancellable)
            poll_timeout_ms = bounded ? std::min(remaining_ms, cancellation_check_period_ms) : cancellation_check_period_ms;

        const int rc = poll(&poll_fd, 1, static_cast<int>(std::min<int64_t>(poll_timeout_ms, INT_MAX)));
        if (rc > 0)
            return true;
        if (rc < 0 && errno != EINTR)
            return false;

        if (isCancelled())
        {
            errno = ECANCELED;
            return false;
        }

        /// The time is counted from the start: a wait which is interrupted again and again (by the query profiler,
        /// for example) must not last longer than the timeout.
        if (bounded)
        {
            const int64_t elapsed_ms = static_cast<int64_t>((clock_gettime_ns(CLOCK_MONOTONIC) - start_ns) / 1'000'000);
            remaining_ms = timeout_ms - elapsed_ms;
            if (remaining_ms <= 0)
            {
                errno = ETIMEDOUT;
                return false;
            }
        }
    }
}

bool Transport::hasPendingInput() const
{
    if (fd == -1)
        return true;

    pollfd poll_fd{};
    poll_fd.fd = fd;
    poll_fd.events = POLLIN | POLLPRI;

    const int rc = poll(&poll_fd, 1, 0);
    return rc > 0 && (poll_fd.revents & (POLLIN | POLLPRI));
}

bool Transport::isCancelled() const
{
    return cancellable && DB::CurrentThread::isInitialized() && DB::CurrentThread::get().isQueryCanceled();
}

void Transport::waitForLocalConnection(const void * address, unsigned address_size)
{
    const bool bounded = timeout_ms > 0;
    const UInt64 start_ns = clock_gettime_ns(CLOCK_MONOTONIC);

    /// The socket is still in the blocking mode: `connect` waits for a place in the queue of the listener
    /// for as long as the timeout of sending allows, and that is the period of the checks below.
    timeval period{};
    period.tv_usec = cancellation_check_period_ms * 1000;
    if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &period, sizeof(period)) == -1)
        throw TransportError("cannot set up a socket", CR_IPSOCK_ERROR, errno);

    while (::connect(fd, static_cast<const sockaddr *>(address), address_size) == -1)
    {
        if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK)
            throw TransportError("cannot connect", CR_CONNECTION_ERROR, errno);
        if (isCancelled())
            throw TransportError("cannot connect", CR_CONNECTION_ERROR, ECANCELED);
        if (bounded && static_cast<int64_t>((clock_gettime_ns(CLOCK_MONOTONIC) - start_ns) / 1'000'000) >= timeout_ms)
            throw TransportError("cannot connect", CR_CONNECTION_ERROR, ETIMEDOUT);
    }

    const timeval no_timeout{};
    const int flags = fcntl(fd, F_GETFL, 0);
    if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &no_timeout, sizeof(no_timeout)) == -1
        || flags == -1
        || fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1)
        throw TransportError("cannot set up a socket", CR_IPSOCK_ERROR, errno);
}

void Transport::connectSocket(int family, int type, int protocol, const void * address, unsigned address_size)
{
    fd = ::socket(family, type, protocol);
    if (fd == -1)
        throw TransportError("cannot create a socket", CR_IPSOCK_ERROR, errno);

    try
    {
        if (fcntl(fd, F_SETFD, FD_CLOEXEC) == -1)
            throw TransportError("cannot set up a socket", CR_IPSOCK_ERROR, errno);

#if defined(SO_NOSIGPIPE)
        /// Where `MSG_NOSIGNAL` does not exist, this is what makes a write to a closed connection an error instead of a signal.
        const int enable = 1;
        (void)setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &enable, sizeof(enable));
#endif

        /// A non-blocking `connect` to a Unix socket does not go on in the background like the one of TCP:
        /// it fails at once if the queue of the listener is full. So it is done in the blocking mode.
        if (family == AF_UNIX)
        {
            waitForLocalConnection(address, address_size);
            return;
        }

        const int flags = fcntl(fd, F_GETFL, 0);
        if (flags == -1 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1)
            throw TransportError("cannot set up a socket", CR_IPSOCK_ERROR, errno);

        int rc = ::connect(fd, static_cast<const sockaddr *>(address), address_size);

        /// An interrupted `connect` goes on in the background, like a non-blocking one.
        if (rc == -1 && (errno == EINPROGRESS || errno == EINTR))
        {
            if (!wait(/* for_read = */ false))
                throw TransportError("cannot connect", CR_CONNECTION_ERROR, errno);

            int error = 0;
            socklen_t error_size = sizeof(error);
            if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &error_size) == -1)
                error = errno;
            if (error)
                throw TransportError("cannot connect", CR_CONNECTION_ERROR, error);
            rc = 0;
        }

        if (rc == -1)
            throw TransportError("cannot connect", CR_CONNECTION_ERROR, errno);
    }
    catch (...)
    {
        close();
        throw;
    }
}

void Transport::connectTCP(const std::string & host, uint16_t port)
{
    close();

    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;

    addrinfo * addresses = nullptr;
    const int resolve_error = getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &addresses);
    if (resolve_error != 0)
        throw ConnectionFailed(fmt::format("Unknown server host '{}' ({})", host, resolve_error), CR_UNKNOWN_HOST);
    SCOPE_EXIT(freeaddrinfo(addresses));

    /// The host can have several addresses: connect to the first one which accepts the connection.
    int last_error = 0;
    bool socket_created = false;
    for (const addrinfo * address = addresses; address; address = address->ai_next)
    {
        try
        {
            connectSocket(address->ai_family, address->ai_socktype, address->ai_protocol, address->ai_addr, address->ai_addrlen);
        }
        catch (const TransportError & e)
        {
            last_error = e.system_error;
            socket_created |= e.code() != CR_IPSOCK_ERROR;
            /// The query is cancelled: the other addresses are not tried.
            if (e.system_error == ECANCELED)
                break;
            continue;
        }

        const int enable = 1;
        /// Commands are written as a whole, so there is nothing to wait for before sending.
        (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &enable, sizeof(enable));
        (void)setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &enable, sizeof(enable));
        return;
    }

    if (!socket_created)
        throw ConnectionFailed(fmt::format("Can't create TCP/IP socket ({})", last_error), CR_IPSOCK_ERROR);
    throw ConnectionFailed(fmt::format("Can't connect to server on '{}' ({})", host, last_error), CR_CONNECTION_ERROR);
}

void Transport::connectUnixSocket(const std::string & path)
{
    close();

    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    unsigned address_size = sizeof(address);

    int error = 0;
    if (path.empty())
    {
        error = ENOENT;
    }
    else if (path.size() >= sizeof(address.sun_path))
    {
        error = ENAMETOOLONG;
    }
    else
    {
        memcpy(address.sun_path, path.data(), path.size());

#if defined(OS_LINUX)
        /// A name which starts with `@` is in the abstract namespace of Linux (the one MariaDB listens on with
        /// the socket activation of systemd): the address starts with a zero byte, and its size is the size of the name.
        if (path[0] == '@')
        {
            address.sun_path[0] = '\0';
            address_size = static_cast<unsigned>(offsetof(sockaddr_un, sun_path) + path.size());
        }
#endif

        try
        {
            connectSocket(AF_UNIX, SOCK_STREAM, 0, &address, address_size);
            is_unix_socket = true;
            return;
        }
        catch (const TransportError & e)
        {
            error = e.system_error;
        }
    }

    throw ConnectionFailed(fmt::format("Can't connect to local server through socket '{}' ({})", path, error), CR_CONNECTION_ERROR);
}

size_t Transport::readFromSocket(char * to, size_t max_size)
{
    while (true)
    {
        const ssize_t res = ::recv(fd, to, max_size, 0);
        if (res > 0)
            return static_cast<size_t>(res);
        if (res == 0)
            throw TransportError("the server closed the connection", CR_SERVER_LOST, 0);
        if (errno == EINTR)
            continue;
        if (errno != EAGAIN && errno != EWOULDBLOCK)
            throw TransportError(fmt::format("cannot read from the socket: {}", errnoToString()), CR_SERVER_LOST, errno);
        if (!wait(/* for_read = */ true))
            throw TransportError(
                errno == ETIMEDOUT ? "timeout while reading from the socket" : fmt::format("cannot wait for the socket: {}", errnoToString()),
                CR_SERVER_LOST, errno);
    }
}

void Transport::writeToSocket(const char * from, size_t size)
{
    while (size)
    {
        const ssize_t res = ::send(fd, from, size, send_flags);
        if (res > 0)
        {
            from += res;
            size -= static_cast<size_t>(res);
            continue;
        }
        if (res < 0 && errno == EINTR)
            continue;
        if (res < 0 && errno != EAGAIN && errno != EWOULDBLOCK)
            throw TransportError(fmt::format("cannot write to the socket: {}", errnoToString()), CR_SERVER_GONE_ERROR, errno);
        if (!wait(/* for_read = */ false))
            throw TransportError(
                errno == ETIMEDOUT ? "timeout while writing to the socket" : fmt::format("cannot wait for the socket: {}", errnoToString()),
                CR_SERVER_GONE_ERROR, errno);
    }
}

void Transport::flushTLSOutput()
{
    while (BIO_ctrl_pending(tls->output) > 0)
    {
        const int size = BIO_read(tls->output, tls->buffer.data(), static_cast<int>(tls->buffer.size()));
        if (size <= 0)
            break;
        writeToSocket(tls->buffer.data(), static_cast<size_t>(size));
    }
}

void Transport::fillTLSInput()
{
    const size_t size = readFromSocket(tls->buffer.data(), tls->buffer.size());
    if (BIO_write(tls->input, tls->buffer.data(), static_cast<int>(size)) != static_cast<int>(size))
        throwTLSError("cannot buffer the data of the server");
}

template <typename Operation>
int Transport::runTLSOperation(Operation && operation, const char * what)
{
    while (true)
    {
        ERR_clear_error();
        const int res = operation();
        const int error = res > 0 ? SSL_ERROR_NONE : SSL_get_error(tls->ssl, res);

        if (res > 0 || error == SSL_ERROR_WANT_READ || error == SSL_ERROR_WANT_WRITE)
        {
            /// The engine has produced records for the server: a part of the handshake, or the data.
            flushTLSOutput();
            if (res > 0)
                return res;
            if (error == SSL_ERROR_WANT_READ)
                fillTLSInput();
            continue;
        }

        if (error == SSL_ERROR_ZERO_RETURN)
            throw TransportError("the server closed the TLS session", CR_SERVER_LOST, 0);

        /// A failed verification of the certificate has a reason which is more useful than the alert it ends with.
        if (SSL_get_verify_mode(tls->ssl) != SSL_VERIFY_NONE)
        {
            const long verify_result = SSL_get_verify_result(tls->ssl); /// NOLINT(google-runtime-int)
            if (verify_result != X509_V_OK)
                throwTLSError(std::string(X509_verify_cert_error_string(verify_result)));
        }
        throwTLSError(what);
    }
}

void Transport::startTLS(const SSLParams & params, const std::string & host, bool verify_host)
{
    /// Whether a credential is required is decided by what is configured, not by what its file contains:
    /// a file which is empty at the moment (while it is being replaced, for example) is an error,
    /// not a reason to connect without the verification of the server or without the certificate of the client.
    const bool verify = !params.ca_path.empty() || !params.ca_pem.empty();
    const bool has_certificate = !params.cert_path.empty() || !params.cert_pem.empty();
    const bool has_key = !params.key_path.empty() || !params.key_pem.empty();

    const std::string ca = loadCredential(params.ca_path, params.ca_pem);
    std::string certificate = loadCredential(params.cert_path, params.cert_pem);
    std::string key = loadCredential(params.key_path, params.key_pem);

    /// A certificate and its key can be stored in one file, which is then given as either of the two.
    if (!has_certificate)
        certificate = key;
    if (!has_key)
        key = certificate;

    auto new_tls = std::make_unique<TLS>();

    ERR_clear_error();
    new_tls->context = SSL_CTX_new(TLS_client_method());
    if (!new_tls->context)
        throwTLSError("cannot create a context");

    SSL_CTX_set_options(new_tls->context, SSL_OP_ALL | SSL_OP_NO_SSLv2 | SSL_OP_NO_SSLv3 | SSL_OP_NO_TLSv1);

    if (verify)
        loadCertificateAuthorities(new_tls->context, ca);
    if (has_certificate || has_key)
    {
        loadClientCertificate(new_tls->context, certificate);
        loadClientKey(new_tls->context, key, params.key_passphrase);
        if (SSL_CTX_check_private_key(new_tls->context) != 1)
            throwTLSError("the client key does not match the client certificate");
    }

    SSL_CTX_set_verify(new_tls->context, verify ? SSL_VERIFY_PEER : SSL_VERIFY_NONE, nullptr);

    new_tls->ssl = SSL_new(new_tls->context);
    if (!new_tls->ssl)
        throwTLSError("cannot create a session");

    new_tls->input = BIO_new(BIO_s_mem());
    new_tls->output = BIO_new(BIO_s_mem());
    if (!new_tls->input || !new_tls->output)
    {
        BIO_free(new_tls->input);
        BIO_free(new_tls->output);
        throwTLSError("cannot allocate the buffers");
    }
    /// An empty input buffer means "no data yet", not the end of the stream.
    BIO_set_mem_eof_return(new_tls->input, -1);
    BIO_set_mem_eof_return(new_tls->output, -1);
    SSL_set_bio(new_tls->ssl, new_tls->input, new_tls->output);

    if (!host.empty() && !isIPAddress(host) && SSL_set_tlsext_host_name(new_tls->ssl, host.c_str()) != 1)
        throwTLSError("cannot set the server name");

    tls = std::move(new_tls);
    try
    {
        runTLSOperation([&] { return SSL_connect(tls->ssl); }, "handshake failed");

        if (verify && verify_host)
        {
            X509Ptr peer(SSL_get_peer_certificate(tls->ssl), X509_free);
            if (!peer)
                throwTLSError(std::string("Unable to get server certificate"));
            if (X509_check_host(peer.get(), host.data(), host.size(), 0, nullptr) != 1
                && X509_check_ip_asc(peer.get(), host.c_str(), 0) != 1)
                throwTLSError(std::string("Hostname verification failed"));
        }
    }
    catch (...)
    {
        /// The session is of no use, and neither is the socket: the server is in the middle of a handshake.
        close();
        throw;
    }
}

size_t Transport::read(char * to, size_t max_size)
{
    if (fd == -1)
        throw TransportError("not connected", CR_SERVER_GONE_ERROR, 0);

    if (!tls)
        return readFromSocket(to, max_size);

    const int size = static_cast<int>(std::min<size_t>(max_size, INT_MAX));
    return static_cast<size_t>(runTLSOperation([&] { return SSL_read(tls->ssl, to, size); }, "cannot read"));
}

void Transport::write(const char * from, size_t size)
{
    if (fd == -1)
        throw TransportError("not connected", CR_SERVER_GONE_ERROR, 0);

    if (!tls)
    {
        writeToSocket(from, size);
        return;
    }

    /// The encrypted records wait in memory until they are sent, so the data is encrypted in bounded portions.
    while (size)
    {
        const int portion = static_cast<int>(std::min(size, tls_chunk_size));
        const int written = runTLSOperation([&] { return SSL_write(tls->ssl, from, portion); }, "cannot write");
        from += written;
        size -= static_cast<size_t>(written);
    }
}

}
