#include <Storages/Kafka/Clients/Net/TLSTransport.h>

#include "config.h"

#if USE_SSL

#include <Poco/Exception.h>
#include <Poco/Net/IPAddress.h>
#include <Poco/Net/Utility.h>
#include <Poco/Timespan.h>

#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <limits>
#include <memory>
#include <string_view>
#include <tuple>

#include <poll.h>

namespace DB::Kafka::Net
{

namespace
{

/// pem_password_cb handing OpenSSL the configured key passphrase while the
/// private key file is loaded. Fails closed (-1) when no passphrase is bound.
int keyPasswordCallback(char * buf, int size, int /*rwflag*/, void * userdata)
{
    if (userdata == nullptr || size <= 0)
        return -1;
    const auto & password = *static_cast<const String *>(userdata);
    const size_t length = std::min(password.size(), static_cast<size_t>(size));
    std::memcpy(buf, password.data(), length);
    return static_cast<int>(length);
}

/// The name of the peer in TLS: the server name that the client sends (SNI), and what the certificate is checked against.
struct PeerName
{
    String name;
    /// A literal address is not sent as the server name, and it is matched against the addresses of the certificate.
    bool is_address = false;
};

/// The host of a connection is what a user or a broker wrote, and what the resolver takes. TLS wants less of it:
/// - The brackets of an IPv6 literal (`[2001:db8::1]`) separate the address from a port. They are not a part of it,
///   and `[2001:db8::1]` is neither a name nor an address of a certificate.
/// - The zone of a scoped address (`fe80::1%eth0`) names an interface of this host. A certificate cannot have it.
/// - The dot at the end of a fully qualified name (`broker.example.com.`) is not in the names of a certificate.
/// The server name of RFC 6066 is "without a trailing dot", and "literal IPv4 and IPv6 addresses are not permitted" in it.
/// It matters in practice: the TLS of Java, which a broker of Apache Kafka uses, ends the handshake with the alert
/// `illegal_parameter` if the server name is an IPv6 literal, with the brackets or without, or ends with the dot.
PeerName peerNameOf(const String & host)
{
    std::string_view name = host;
    if (name.size() >= 2 && name.starts_with('[') && name.ends_with(']'))
        name = name.substr(1, name.size() - 2);

    /// A host name has no colons, so this is an IPv6 literal.
    if (name.contains(':'))
        name = name.substr(0, name.find('%'));

    /// The same test as in the resolver, which connects to such a host without a lookup.
    Poco::Net::IPAddress address;
    if (Poco::Net::IPAddress::tryParse(String(name), address))
        return {String(name), true};

    if (name.size() > 1 && name.ends_with('.'))
        name.remove_suffix(1);
    return {String(name), false};
}

struct BIODeleter
{
    void operator()(BIO * bio) const { BIO_free(bio); }
};
struct X509Deleter
{
    void operator()(X509 * certificate) const { X509_free(certificate); }
};
struct PrivateKeyDeleter
{
    void operator()(EVP_PKEY * key) const { EVP_PKEY_free(key); }
};

std::unique_ptr<BIO, BIODeleter> memoryBIO(const String & text)
{
    std::unique_ptr<BIO, BIODeleter> bio(BIO_new_mem_buf(text.data(), static_cast<int>(text.size())));
    if (!bio)
        throw Exception(ErrorKind::Config, "Cannot allocate a buffer for a PEM text: {}", Poco::Net::Utility::getLastError());
    return bio;
}

/// Reading the certificates of a PEM text one by one ends with an error. It is the end of the
/// text if the error is "no start line"; anything else is a broken certificate.
void checkEndOfPEM(const char * what)
{
    const auto error = ERR_peek_last_error();
    /// The error is unwrapped manually: OpenSSL declares `ERR_GET_LIB` and `ERR_GET_REASON`
    /// with `ossl_unused`, and the compiler complains when they are used.
    const bool is_end_of_text = (error & ERR_SYSTEM_FLAG) == 0 && ((error >> ERR_LIB_OFFSET) & ERR_LIB_MASK) == ERR_LIB_PEM
        && (error & ERR_REASON_MASK) == PEM_R_NO_START_LINE;
    if (is_end_of_text)
    {
        ERR_clear_error();
        return;
    }
    throw Exception(ErrorKind::Config, "Cannot parse {}: {}", what, Poco::Net::Utility::getLastError());
}

/// Adds the certificates of a PEM text to the trusted ones.
void addTrustedCertificates(SSL_CTX * ssl_context, const String & pem)
{
    const auto bio = memoryBIO(pem);
    X509_STORE * store = SSL_CTX_get_cert_store(ssl_context);
    size_t count = 0;
    while (true)
    {
        const std::unique_ptr<X509, X509Deleter> certificate(PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr));
        if (!certificate)
            break;
        if (X509_STORE_add_cert(store, certificate.get()) != 1)
            throw Exception(ErrorKind::Config, "Cannot add a trusted TLS CA certificate: {}", Poco::Net::Utility::getLastError());
        ++count;
    }
    checkEndOfPEM("the PEM text of the trusted TLS CA certificates");
    if (count == 0)
        throw Exception(ErrorKind::Config, "The PEM text of the trusted TLS CA certificates has no certificates");
}

/// Loads the client certificate and its private key, each from a file or from a PEM text, the key
/// possibly protected with a passphrase.
/// This cannot go through Context::Params: Poco reads only files and routes key passphrases to the
/// process-global SSLManager event machinery, and this Poco fork has neither
/// Poco::Crypto::EVPPKey nor Context::usePrivateKey/useCertificate, so the
/// OpenSSL API is used directly on the context.
void loadClientCertificate(Poco::Net::Context & context, const TLSConfig & tls_config)
{
    SSL_CTX * ssl_context = context.sslContext();

    /// The certificate goes first so that OpenSSL checks the key against it
    /// when the key is set (X509_R_KEY_VALUES_MISMATCH).
    if (!tls_config.certificate_location.empty())
    {
        if (SSL_CTX_use_certificate_chain_file(ssl_context, tls_config.certificate_location.c_str()) != 1)
            throw Exception(
                ErrorKind::Config,
                "Cannot load TLS certificate from '{}': {}",
                tls_config.certificate_location,
                Poco::Net::Utility::getLastError());
    }
    else if (!tls_config.certificate_pem.empty())
    {
        const auto bio = memoryBIO(tls_config.certificate_pem);
        const std::unique_ptr<X509, X509Deleter> certificate(PEM_read_bio_X509_AUX(bio.get(), nullptr, nullptr, nullptr));
        if (!certificate || SSL_CTX_use_certificate(ssl_context, certificate.get()) != 1)
            throw Exception(ErrorKind::Config, "Cannot load TLS certificate from a PEM text: {}", Poco::Net::Utility::getLastError());

        /// The certificates after the first one are its chain.
        SSL_CTX_clear_chain_certs(ssl_context);
        while (true)
        {
            std::unique_ptr<X509, X509Deleter> intermediate(PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr));
            if (!intermediate)
                break;
            if (SSL_CTX_add0_chain_cert(ssl_context, intermediate.get()) != 1)
                throw Exception(
                    ErrorKind::Config,
                    "Cannot load the chain of the TLS certificate from a PEM text: {}",
                    Poco::Net::Utility::getLastError());
            /// The context owns it now.
            std::ignore = intermediate.release();
        }
        checkEndOfPEM("the chain of the TLS certificate");
    }

    if (!tls_config.key_location.empty())
    {
        String password = tls_config.key_password;
        SSL_CTX_set_default_passwd_cb(ssl_context, keyPasswordCallback);
        SSL_CTX_set_default_passwd_cb_userdata(ssl_context, password.empty() ? nullptr : &password);
        const int loaded = SSL_CTX_use_PrivateKey_file(ssl_context, tls_config.key_location.c_str(), SSL_FILETYPE_PEM);
        /// The callback must not outlive `password` (the userdata points into this
        /// frame); with a null userdata it fails closed if ever invoked again.
        SSL_CTX_set_default_passwd_cb_userdata(ssl_context, nullptr);
        if (loaded != 1)
            throw Exception(
                ErrorKind::Config,
                "Cannot load TLS private key from '{}': {}",
                tls_config.key_location,
                Poco::Net::Utility::getLastError());
    }
    else if (!tls_config.key_pem.empty())
    {
        const auto bio = memoryBIO(tls_config.key_pem);
        String password = tls_config.key_password;
        const std::unique_ptr<EVP_PKEY, PrivateKeyDeleter> key(
            PEM_read_bio_PrivateKey(bio.get(), nullptr, keyPasswordCallback, password.empty() ? nullptr : &password));
        if (!key || SSL_CTX_use_PrivateKey(ssl_context, key.get()) != 1)
            throw Exception(ErrorKind::Config, "Cannot load TLS private key from a PEM text: {}", Poco::Net::Utility::getLastError());
    }
}

}

TLSTransport::TLSTransport(std::shared_ptr<const WakeupSource> wakeup, TLSConfig tls_config_, std::shared_ptr<AddressRotation> rotation)
    : TCPTransport(std::move(wakeup), std::move(rotation))
    , tls_config(std::move(tls_config_))
{
}

Poco::Net::Context::Ptr TLSTransport::makeContext() const
{
    if (!tls_config.certificate_location.empty() && !tls_config.certificate_pem.empty())
        throw Exception(ErrorKind::Config, "TLS certificate is set both as a file and as a PEM text");
    if (!tls_config.key_location.empty() && !tls_config.key_pem.empty())
        throw Exception(ErrorKind::Config, "TLS private key is set both as a file and as a PEM text");

    Poco::Net::Context::Params params;
    params.caLocation = tls_config.ca_location;
    /// Trust the system store only when no explicit CA bundle is configured.
    params.loadDefaultCAs = tls_config.ca_location.empty() && tls_config.ca_pem.empty();
    params.verificationMode = tls_config.verify ? Poco::Net::Context::VERIFY_STRICT : Poco::Net::Context::VERIFY_NONE;

    const bool key_needs_passphrase = !tls_config.key_password.empty();
    if (key_needs_passphrase && tls_config.key_location.empty() && tls_config.key_pem.empty())
        throw Exception(ErrorKind::Config, "TLS key password is set, but there is no private key");
    /// Poco loads only files without a passphrase.
    const bool load_directly = key_needs_passphrase || !tls_config.certificate_pem.empty() || !tls_config.key_pem.empty();
    if (!load_directly)
    {
        params.certificateFile = tls_config.certificate_location;
        params.privateKeyFile = tls_config.key_location;
    }

    Poco::Net::Context::Ptr context;
    try
    {
        context = new Poco::Net::Context(Poco::Net::Context::CLIENT_USE, params);
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorKind::Config, "Cannot create TLS context: {}", e.displayText());
    }

    /// Host-name verification on top of the chain verification (used by the
    /// explicit verifyPeerCertificate call after the handshake).
    context->enableExtendedCertificateVerification(tls_config.verify && tls_config.verify_hostname);

    if (!tls_config.ca_pem.empty())
        addTrustedCertificates(context->sslContext(), tls_config.ca_pem);

    if (load_directly)
        loadClientCertificate(*context, tls_config);

    return context;
}

void TLSTransport::connect(const String & host, UInt16 port, const Deadline & deadline)
{
    /// Plain TCP first: deadline and wakeup are observed there, and the
    /// socket ends up non-blocking.
    TCPTransport::connect(host, port, deadline);

    try
    {
        Poco::Net::Context::Ptr context = makeContext();

        /// Attaching to a non-blocking socket defers the handshake instead of
        /// performing it inline (the Connection::adoptSocket pattern). The
        /// name given here is what Poco sends as the server name (SNI), so a
        /// literal address is not given.
        const PeerName peer = peerNameOf(host);
        secure_socket = peer.is_address
            ? Poco::Net::SecureStreamSocket::attach(socket, context)
            : Poco::Net::SecureStreamSocket::attach(socket, peer.name, context);

        /// The socket timeouts are Poco's handshake budget only when it drives
        /// the polling itself, i.e. on a blocking socket
        /// (SecureSocketImpl::getMaxTimeoutOrLimit, where 0 means "no limit" —
        /// hence the 1 ms floor). On this non-blocking socket they are a
        /// safety net; the waiting happens in waitReady below.
        static constexpr std::chrono::milliseconds max_handshake_budget{std::numeric_limits<int>::max()};
        const auto budget = std::max(std::chrono::milliseconds{1}, deadline.remainingClamped(max_handshake_budget));
        const Poco::Timespan handshake_timeout{budget.count() * 1000};
        secure_socket->setReceiveTimeout(handshake_timeout);
        secure_socket->setSendTimeout(handshake_timeout);

        /// NOTE: Poco would drive its own polling (blind to wakeup(), bounded
        /// only by the socket timeouts — the DNS-resolution trade-off) on a
        /// blocking socket. This socket is non-blocking, so completeHandshake
        /// yields the WANT_READ/WANT_WRITE sentinels instead, and the waiting
        /// happens in waitReady, which observes both the connect deadline and
        /// wakeup().
        for (;;)
        {
            int rc = 0;
            try
            {
                rc = secure_socket->completeHandshake();
            }
            catch (const Poco::TimeoutException &)
            {
                throw Exception(ErrorKind::Timeout, "TLS handshake with {}:{} timed out", host, port);
            }
            catch (const Poco::Exception & e)
            {
                throw Exception(ErrorKind::Connection, "TLS handshake with {}:{} failed: {}", host, port, e.displayText());
            }

            if (rc == 1)
                break;

            if (rc == Poco::Net::SecureStreamSocket::ERR_SSL_WANT_READ)
                waitReady(POLLIN, deadline, "TLS handshake");
            else if (rc == Poco::Net::SecureStreamSocket::ERR_SSL_WANT_WRITE)
                waitReady(POLLOUT, deadline, "TLS handshake");
            else if (rc == 0)
                throw Exception(ErrorKind::Connection, "TLS handshake with {}:{} failed: connection closed by broker", host, port);
            else
                throw Exception(ErrorKind::Connection, "Unexpected TLS handshake return {} from {}:{}", rc, host, port);
        }

        /// On a non-blocking socket completeHandshake skips the post-connect
        /// peer checks (SecureStreamSocket.h), so the host-name verification
        /// runs explicitly; the certificate chain itself was already verified
        /// during the handshake (VERIFY_STRICT). Poco matches the name against
        /// the names of the certificate and, if it is an address, against its
        /// addresses.
        if (tls_config.verify && tls_config.verify_hostname)
        {
            try
            {
                secure_socket->verifyPeerCertificate(peer.name);
            }
            catch (const Poco::Exception & e)
            {
                throw Exception(
                    ErrorKind::Connection, "TLS certificate verification for {}:{} failed: {}", host, port, e.displayText());
            }
        }

        secure_socket->setReceiveTimeout(Poco::Timespan(0));
        secure_socket->setSendTimeout(Poco::Timespan(0));
    }
    catch (...)
    {
        close();
        throw;
    }
}

size_t TLSTransport::readSome(char * data, size_t size, const Deadline & deadline)
{
    if (!secure_socket)
        throw Exception(ErrorKind::Connection, "TLS transport is not connected");

    const int to_read = static_cast<int>(std::min<size_t>(size, std::numeric_limits<int>::max()));
    for (;;)
    {
        int n = 0;
        try
        {
            n = secure_socket->receiveBytes(data, to_read);
        }
        catch (const Poco::TimeoutException &)
        {
            throw Exception(ErrorKind::Timeout, "Read timed out");
        }
        catch (const Poco::Exception & e)
        {
            /// The fatal-SSL path (bad record, unexpected reset, ...) throws.
            throw Exception(ErrorKind::Connection, "TLS read failed: {}", e.displayText());
        }

        if (n > 0)
            return static_cast<size_t>(n);
        if (n == 0)
            throw Exception(ErrorKind::Connection, "Connection closed by broker (TLS shutdown)");
        if (n == Poco::Net::SecureStreamSocket::ERR_SSL_WANT_READ)
            waitReady(POLLIN, deadline, "Read");
        else if (n == Poco::Net::SecureStreamSocket::ERR_SSL_WANT_WRITE)
            waitReady(POLLOUT, deadline, "Read");
        else
            throw Exception(ErrorKind::Connection, "Unexpected TLS read return {}", n);
    }
}

void TLSTransport::writeAll(std::string_view data, const Deadline & deadline)
{
    if (!secure_socket)
        throw Exception(ErrorKind::Connection, "TLS transport is not connected");

    size_t written = 0;
    while (written < data.size())
    {
        const int to_send = static_cast<int>(std::min<size_t>(data.size() - written, std::numeric_limits<int>::max()));
        int n = 0;
        try
        {
            n = secure_socket->sendBytes(data.data() + written, to_send);
        }
        catch (const Poco::TimeoutException &)
        {
            throw Exception(ErrorKind::Timeout, "Write timed out");
        }
        catch (const Poco::Exception & e)
        {
            throw Exception(ErrorKind::Connection, "TLS write failed: {}", e.displayText());
        }

        if (n > 0)
        {
            written += static_cast<size_t>(n);
            continue;
        }

        /// A renegotiation can invert the directions: a write may need the
        /// socket readable and vice versa.
        if (n == Poco::Net::SecureStreamSocket::ERR_SSL_WANT_READ)
            waitReady(POLLIN, deadline, "Write");
        else if (n == Poco::Net::SecureStreamSocket::ERR_SSL_WANT_WRITE || n == 0)
            waitReady(POLLOUT, deadline, "Write");
        else
            throw Exception(ErrorKind::Connection, "Unexpected TLS write return {}", n);
    }
}

bool TLSTransport::readable()
{
    /// Data already decrypted and buffered inside OpenSSL does not show on
    /// the raw fd: available() is SSL_pending (SecureSocketImpl::available),
    /// so both the SSL buffer and the socket have to be probed.
    return secure_socket.has_value() && (secure_socket->impl()->available() > 0 || TCPTransport::readable());
}

void TLSTransport::close()
{
    if (secure_socket)
    {
        try
        {
            secure_socket->close();
        }
        catch (...) /// NOLINT(bugprone-empty-catch)
        {
            /// Ok: a failing TLS shutdown on a dead peer must not throw from
            /// `close`; the socket is torn down below regardless.
        }
        secure_socket.reset();
    }
    TCPTransport::close();
}

bool TLSTransport::isOpen() const
{
    return secure_socket.has_value() ? secure_socket->impl()->initialized() : TCPTransport::isOpen();
}

}

#endif
