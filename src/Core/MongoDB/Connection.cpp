#include <Core/MongoDB/Connection.h>

#include <Core/MongoDB/Authentication.h>

#include <Common/DNSResolver.h>
#include <Common/Exception.h>
#include <Common/NetException.h>
#include <Common/Stopwatch.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/config_version.h>
#include <Common/logger_useful.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <IO/WriteBufferFromStringWithMemoryTracking.h>
#include <IO/WriteHelpers.h>
#include <base/unaligned.h>

#include "config.h"

#if USE_SSL
#    include <Common/OpenSSLHelpers.h>
#    include <Poco/Net/Context.h>
#    include <Poco/Net/DistrustedCertificates.h>
#    include <Poco/Net/IPAddress.h>
#    include <Poco/Net/SecureStreamSocket.h>
#    include <Poco/Net/SecureStreamSocketImpl.h>
#    include <base/scope_guard.h>
#    include <openssl/ocsp.h>
#    include <openssl/ssl.h>
#    include <openssl/x509v3.h>
#endif

#include <zstd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int MONGODB_ERROR;
    extern const int NETWORK_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SOCKET_TIMEOUT;
    extern const int SUPPORT_IS_DISABLED;
#if USE_SSL
    extern const int OPENSSL_ERROR;
#endif
}

}

namespace DB::MongoDB
{

#if USE_SSL
struct TLSContext
{
    Poco::Net::Context::Ptr context;
};
#else
struct TLSContext
{
};
#endif

namespace
{

/// The operation codes of the wire protocol.
constexpr Int32 op_reply = 1;
constexpr Int32 op_query = 2004;
constexpr Int32 op_compressed = 2012;
constexpr Int32 op_msg = 2013;

constexpr UInt8 compressor_id_noop = 0;
constexpr UInt8 compressor_id_zstd = 3;

/// `OP_MSG` exists since MongoDB 3.6.
constexpr Int32 min_supported_wire_version = 6;

constexpr size_t message_header_size = 16;

/// Whatever the server advertises, a message is not allowed to be larger.
constexpr Int32 max_allowed_message_size = 1 << 30;

/// A command document is allowed to exceed the limit for a document by this much.
constexpr size_t command_size_allowance = 16 * 1024;

/// A replica set has up to 50 members. A server that names more is not followed.
constexpr size_t max_replica_set_members = 100;

/// The bound for the time of the last write of a replica set member, in milliseconds since the epoch in both
/// directions. It is far beyond any real date, and lets the dates be subtracted without an overflow.
constexpr Int64 max_last_write_date = 1LL << 60;

/// The size of the buffers of a connection. Replies are read into their own memory, so the buffers do not
/// have to be large, and the search for a server keeps a connection to every member of a replica set
/// until it has chosen one.
constexpr size_t socket_buffer_size = 64 * 1024;

/// The flags of `OP_MSG`. The lower 16 bits are required: a message with an unknown one must be refused.
constexpr UInt32 msg_flag_checksum_present = 1 << 0;
constexpr UInt32 msg_flag_more_to_come = 1 << 1;
constexpr UInt32 msg_required_flags = 0xFFFF;

/// The reply to the handshake has a few short names: of the replica set, of its members and their tags,
/// of compressors and of authentication mechanisms. A longer list or name is refused before it is copied.
constexpr size_t max_handshake_list_size = 100;
constexpr size_t max_handshake_string_size = 1024;

/// How much of what a server says gets into the text of an exception.
constexpr size_t max_server_message_size = 4096;

/// The flag of `OP_QUERY` that lets a secondary answer.
constexpr Int32 query_flag_secondary_ok = 1 << 2;

/// The flag of `OP_REPLY` that marks a failed query.
constexpr Int32 reply_flag_query_failure = 1 << 1;

/// The commands that carry credentials are never compressed.
bool isCompressibleCommand(std::string_view name)
{
    static constexpr std::string_view uncompressible[] = {
        "hello", "isMaster", "ismaster", "saslStart", "saslContinue", "getnonce", "authenticate",
        "createUser", "updateUser", "copydbSaslStart", "copydbgetnonce", "copydb",
    };
    return std::find(std::begin(uncompressible), std::end(uncompressible), name) == std::end(uncompressible);
}

std::string_view getCommandName(const BSON::DocumentView & command)
{
    auto first = command.begin();
    if (first == command.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A MongoDB command must not be an empty document");
    return first->name();
}

/// Identifies ClickHouse to the server, so that its operators can tell ClickHouse apart from other clients
/// in the logs, in the output of `currentOp` and in monitoring tools. See
/// https://github.com/mongodb/specifications/blob/master/source/mongodb-handshake/handshake.md
BSON::Document makeClientMetadata(const String & app_name)
{
#if defined(OS_LINUX)
    static constexpr std::string_view os_type = "Linux";
#elif defined(OS_DARWIN)
    static constexpr std::string_view os_type = "Darwin";
#elif defined(OS_FREEBSD)
    static constexpr std::string_view os_type = "FreeBSD";
#else
    static constexpr std::string_view os_type = "unknown";
#endif

#if defined(__x86_64__)
    static constexpr std::string_view architecture = "x86_64";
#elif defined(__aarch64__)
    static constexpr std::string_view architecture = "aarch64";
#elif defined(__powerpc64__)
    static constexpr std::string_view architecture = "ppc64le";
#elif defined(__s390x__)
    static constexpr std::string_view architecture = "s390x";
#elif defined(__riscv)
    static constexpr std::string_view architecture = "riscv64";
#elif defined(__loongarch64)
    static constexpr std::string_view architecture = "loongarch64";
#else
    static constexpr std::string_view architecture = "unknown";
#endif

    BSON::DocumentBuilder metadata;
    if (!app_name.empty())
        metadata.addDocument("application", BSON::DocumentBuilder().addString("name", app_name).build());
    metadata.addDocument("driver", BSON::DocumentBuilder().addString("name", "ClickHouse").addString("version", VERSION_STRING).build());
    metadata.addDocument("os", BSON::DocumentBuilder().addString("type", os_type).addString("architecture", architecture).build());
    return metadata.build();
}

Int32 getInt32(const BSON::Element & element)
{
    const Int64 value = element.getNumberAsInt64();
    if (value < std::numeric_limits<Int32>::min() || value > std::numeric_limits<Int32>::max())
        throw Exception(ErrorCodes::MONGODB_ERROR, "The value {} of the field '{}' in a reply of a MongoDB server is out of range", value, element.name());
    return static_cast<Int32>(value);
}

/// A name from the reply to the handshake.
std::string_view getShortString(const BSON::Element & element, std::string_view what)
{
    const std::string_view value = element.getString();
    if (value.size() > max_handshake_string_size)
        throw Exception(
            ErrorCodes::MONGODB_ERROR, "The handshake has {} of {} bytes, which is longer than {} bytes",
            what, value.size(), max_handshake_string_size);
    return value;
}

/// A list of names from the reply to the handshake.
Strings getShortStrings(const BSON::Element & element, std::string_view what)
{
    Strings res;
    if (element.type() != BSONType::ARRAY)
        return res;
    for (const auto & item : element.getArray())
    {
        if (item.type() != BSONType::STRING)
            continue;
        if (res.size() >= max_handshake_list_size)
            throw Exception(ErrorCodes::MONGODB_ERROR, "The handshake lists more than {} {}s", max_handshake_list_size, what);
        res.emplace_back(getShortString(item, what));
    }
    return res;
}

#if USE_SSL
/// Why the last verification of a certificate in this thread has failed, for the message of the exception:
/// OpenSSL only lets a callback say that the handshake has to fail.
thread_local String certificate_failure;

/// OpenSSL calls it for every certificate of the chain, with `ok` set if it has found no errors.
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

    if (!ok && certificate_failure.empty())
        certificate_failure = X509_verify_cert_error_string(X509_STORE_CTX_get_error(store));
    return ok;
}

/// For `tlsAllowInvalidCertificates` without `tlsAllowInvalidHostnames`: whatever is wrong with the chain
/// of certificates is let through, except that the certificate is issued for another host.
int verifyOnlyHost(int ok, X509_STORE_CTX * store)
{
    if (ok)
        return 1;

    const int error = X509_STORE_CTX_get_error(store);
    if (error == X509_V_ERR_HOSTNAME_MISMATCH || error == X509_V_ERR_IP_ADDRESS_MISMATCH)
    {
        if (certificate_failure.empty())
            certificate_failure = X509_verify_cert_error_string(error);
        return 0;
    }

    X509_STORE_CTX_set_error(store, X509_V_OK);
    return 1;
}

/// The accessors of the typed stacks of OpenSSL are macros over helpers that are marked as unused.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wused-but-marked-unused"

/// Whether the certificate requires the server to send its revocation status with the handshake
/// (the "must staple" extension, RFC 7633: the TLS feature `status_request`).
bool requiresStapledStatus(X509 * certificate)
{
    static constexpr Int64 status_request = 5;

    auto * features = static_cast<TLS_FEATURE *>(X509_get_ext_d2i(certificate, NID_tlsfeature, nullptr, nullptr));
    if (!features)
        return false;
    SCOPE_EXIT({ TLS_FEATURE_free(features); });

    for (int i = 0; i < sk_ASN1_INTEGER_num(features); ++i)
        if (ASN1_INTEGER_get(sk_ASN1_INTEGER_value(features, i)) == status_request)
            return true;
    return false;
}

/// OpenSSL calls it when the chain of certificates of the server is verified, with the revocation status
/// of its certificate (an OCSP response), if the server has sent ("stapled") one. A status that says that
/// the certificate is revoked, or a status that cannot be trusted, fails the handshake, as it did with
/// the official driver. Unlike that driver, the responder of the certificate authority is not asked
/// when the server sends no status, and a status is trusted only if the issuer of the certificate
/// or its delegated responder has signed it.
/// Returns 1 to go on and 0 to fail the handshake.
int verifyCertificateStatus(SSL * ssl, void * /*argument*/)
{
    /// How far the clock of the responder can be off.
    static constexpr Int64 max_clock_skew_seconds = 300;

    /// A status that does not tell when the next one is issued would never expire, and it could be shown
    /// for as long as one likes after the certificate is revoked. Such a status is accepted for a week:
    /// this is how long the statuses of the public certificate authorities are valid.
    static constexpr Int64 max_age_without_next_update_seconds = 7 * 24 * 3600;

    auto fail = [](std::string_view reason)
    {
        certificate_failure = reason;
        return 0;
    };

    X509 * certificate = SSL_get0_peer_certificate(ssl);
    if (!certificate)
        return fail("the server has not sent a certificate");

    const unsigned char * response_data = nullptr;
    const auto response_size = SSL_get_tlsext_status_ocsp_resp(ssl, &response_data);
    if (!response_data || response_size <= 0)
    {
        if (requiresStapledStatus(certificate))
            return fail("the certificate requires the server to send its revocation status, and the server has not sent it");
        return 1;
    }

    OCSP_RESPONSE * response = d2i_OCSP_RESPONSE(nullptr, &response_data, response_size);
    if (!response)
        return fail("the revocation status of the certificate cannot be parsed");
    SCOPE_EXIT({ OCSP_RESPONSE_free(response); });

    if (OCSP_response_status(response) != OCSP_RESPONSE_STATUS_SUCCESSFUL)
        return fail("the responder has failed to tell the revocation status of the certificate");

    OCSP_BASICRESP * basic_response = OCSP_response_get1_basic(response);
    if (!basic_response)
        return fail("the revocation status of the certificate cannot be parsed");
    SCOPE_EXIT({ OCSP_BASICRESP_free(basic_response); });

    /// The chain is verified by this time, with the certificate of the server first.
    STACK_OF(X509) * chain = SSL_get0_verified_chain(ssl);
    if (!chain || sk_X509_num(chain) == 0)
        return fail("the chain of certificates of the server is not verified");

    /// The certificates above the one of the server help to find the signer of the status and to build its
    /// chain, but they give no trust by themselves: the signer has to be the authority that has issued
    /// the certificate of the server, or a responder that this authority has delegated to, and this is what
    /// `OCSP_basic_verify` checks without `OCSP_TRUSTOTHER`. The certificate of the server is not among
    /// the helpers, and it cannot vouch for itself: otherwise whoever has the key of a revoked certificate
    /// could sign a status that says that it is good.
    STACK_OF(X509) * issuers = sk_X509_dup(chain);
    if (!issuers)
        return fail("cannot copy the chain of certificates of the server");
    SCOPE_EXIT({ sk_X509_free(issuers); });
    sk_X509_delete(issuers, 0);

    X509_STORE * store = SSL_CTX_get_cert_store(SSL_get_SSL_CTX(ssl));
    if (OCSP_basic_verify(basic_response, issuers, store, 0) != 1)
        return fail("the revocation status of the certificate is not signed by its issuer or by a responder of the issuer");

    X509 * issuer = nullptr;
    for (int i = 0; i < sk_X509_num(chain); ++i)
    {
        X509 * candidate = sk_X509_value(chain, i);
        if (X509_check_issued(candidate, certificate) == X509_V_OK)
        {
            issuer = candidate;
            break;
        }
    }
    if (!issuer)
        return fail("the issuer of the certificate is not in the chain of certificates of the server");

    /// The identifier is a key for the lookup in the response, hence SHA-1, as RFC 5019 prescribes.
    OCSP_CERTID * certificate_id = OCSP_cert_to_id(nullptr, certificate, issuer);
    if (!certificate_id)
        return fail("cannot identify the certificate for the lookup of its revocation status");
    SCOPE_EXIT({ OCSP_CERTID_free(certificate_id); });

    int status = V_OCSP_CERTSTATUS_UNKNOWN;
    int reason = 0;
    ASN1_GENERALIZEDTIME * revocation_time = nullptr;
    ASN1_GENERALIZEDTIME * this_update = nullptr;
    ASN1_GENERALIZEDTIME * next_update = nullptr;
    if (OCSP_resp_find_status(basic_response, certificate_id, &status, &reason, &revocation_time, &this_update, &next_update) != 1)
        return fail("the revocation status that the server has sent is about another certificate");

    if (OCSP_check_validity(
            this_update, next_update, max_clock_skew_seconds, next_update ? -1 : max_age_without_next_update_seconds) != 1)
        return fail("the revocation status of the certificate is outdated");

    if (status == V_OCSP_CERTSTATUS_REVOKED)
        return fail("the certificate is revoked");

    /// A responder that does not know the certificate says nothing against it.
    return 1;
}

#pragma clang diagnostic pop

/// Whether the certificate is issued for the host. An IP address has to be among the IP addresses of
/// the certificate, and a name has to be among its names: an address is not accepted as a name, so that
/// a certificate with the name `127.0.0.1` says nothing about the server at this address.
/// A wildcard has to be a whole label of the name.
bool isCertificateForHost(X509 * certificate, const String & host)
{
    Poco::Net::IPAddress address;
    if (Poco::Net::IPAddress::tryParse(host, address))
        return X509_check_ip_asc(certificate, host.c_str(), 0) == 1;

    return X509_check_host(certificate, host.data(), host.size(), X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS, nullptr) == 1;
}

/// Makes OpenSSL check, with the same rules, that the certificate is issued for the host, as a part of
/// the verification of the certificate. A server with a certificate for another host is then refused
/// in the middle of the handshake, before the certificate of the client is sent to it.
bool expectCertificateForHost(SSL * ssl, const String & host)
{
    Poco::Net::IPAddress address;
    if (Poco::Net::IPAddress::tryParse(host, address))
        return X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl), host.c_str()) == 1;

    SSL_set_hostflags(ssl, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
    return SSL_set1_host(ssl, host.c_str()) == 1;
}
#endif

void writeHeader(WriteBuffer & out, size_t message_size, Int32 request_id, Int32 operation)
{
    writeBinaryLittleEndian(static_cast<Int32>(message_size), out);
    writeBinaryLittleEndian(request_id, out);
    /// The identifier of the request that this message responds to: none.
    writeBinaryLittleEndian(Int32(0), out);
    writeBinaryLittleEndian(operation, out);
}

}


std::string_view toString(ServerType type)
{
    switch (type)
    {
        case ServerType::Standalone:
            return "standalone";
        case ServerType::Mongos:
            return "mongos";
        case ServerType::RSPrimary:
            return "primary";
        case ServerType::RSSecondary:
            return "secondary";
        case ServerType::RSArbiter:
            return "arbiter";
        case ServerType::RSOther:
            return "replica set member that does not serve queries";
        case ServerType::RSGhost:
            return "member of a replica set that is not initiated";
        case ServerType::LoadBalancer:
            return "load balancer";
    }
}


std::shared_ptr<TLSContext> makeTLSContext(const URI & uri)
{
    if (!uri.tls)
        return nullptr;

#if USE_SSL
    Poco::Net::Context::Params params;
    params.verificationMode = uri.tls_allow_invalid_certificates ? Poco::Net::Context::VERIFY_NONE : Poco::Net::Context::VERIFY_STRICT;
    params.caLocation = uri.tls_ca_file;
    /// Without a given file, the certificates of the server are checked against the certificate authorities of the system.
    params.loadDefaultCAs = uri.tls_ca_file.empty();

    auto res = std::make_shared<TLSContext>();
    res->context = new Poco::Net::Context(Poco::Net::Context::CLIENT_USE, params);
    /// The host name is checked by the connection itself (see `Connection::connect`): the context would
    /// skip this check when it does not verify the chain of certificates, while `tlsAllowInvalidCertificates`
    /// and `tlsAllowInvalidHostnames` are independent.
    res->context->enableExtendedCertificateVerification(false);

    /// The context asks the certificate handler of the server configuration (`openSSL.client.invalidCertificateHandler`)
    /// whether to accept a certificate that failed the verification. For MongoDB only the options of the
    /// connection string decide that, as it was with the official driver.
    if (!uri.tls_allow_invalid_certificates)
    {
        SSL_CTX * ssl_context = res->context->sslContext();
        SSL_CTX_set_verify(ssl_context, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, verifyCertificate);

        /// Ask the server for the revocation status of its certificate and check what it sends.
        if (!uri.tls_disable_certificate_revocation_check)
        {
            if (SSL_CTX_set_tlsext_status_type(ssl_context, TLSEXT_STATUSTYPE_ocsp) != 1)
                throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot ask MongoDB servers for the revocation status of their certificates: {}", getOpenSSLErrors());

            /// The macro of OpenSSL passes the callback through a pointer to a function of another type.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wcast-function-type-strict"
            SSL_CTX_set_tlsext_status_cb(ssl_context, verifyCertificateStatus);
#pragma clang diagnostic pop
        }
    }
    else if (!uri.tls_allow_invalid_hostnames)
    {
        /// The verification is on, so that a certificate for another host fails the handshake,
        /// and its callback accepts every chain of certificates.
        SSL_CTX_set_verify(res->context->sslContext(), SSL_VERIFY_PEER, verifyOnlyHost);
    }

    if (!uri.tls_certificate_key_file.empty())
    {
        /// One file in the PEM format with the certificate of the client and its private key.
        SSL_CTX * ssl_context = res->context->sslContext();
        const char * path = uri.tls_certificate_key_file.c_str();

        if (SSL_CTX_use_certificate_chain_file(ssl_context, path) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot load the client certificate for MongoDB from the file {}: {}", path, getOpenSSLErrors());

        String key_password = uri.tls_certificate_key_file_password;
        SSL_CTX_set_default_passwd_cb_userdata(ssl_context, &key_password);
        SSL_CTX_set_default_passwd_cb(ssl_context, [](char * buffer, int size, int /*rwflag*/, void * userdata) -> int
        {
            const auto & password = *static_cast<const String *>(userdata);
            if (size < 0 || password.size() > static_cast<size_t>(size))
                return 0;
            memcpy(buffer, password.data(), password.size());
            return static_cast<int>(password.size());
        });
        const int key_loaded = SSL_CTX_use_PrivateKey_file(ssl_context, path, SSL_FILETYPE_PEM);
        SSL_CTX_set_default_passwd_cb(ssl_context, nullptr);
        SSL_CTX_set_default_passwd_cb_userdata(ssl_context, nullptr);

        if (key_loaded != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot load the private key for MongoDB from the file {}: {}", path, getOpenSSLErrors());
        if (SSL_CTX_check_private_key(ssl_context) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "The private key in the file {} does not match the certificate: {}", path, getOpenSSLErrors());
    }

    return res;
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "TLS connections to MongoDB are disabled, because ClickHouse was built without SSL support");
#endif
}


Connection::Connection(const HostAndPort & address_, const URI & uri_, std::shared_ptr<TLSContext> tls_context_)
    : address(address_)
    , uri(uri_)
    , tls_context(std::move(tls_context_))
    , log(getLogger("MongoDBConnection"))
{
    description.address = address;
    connect();
    try
    {
        handshake();
    }
    catch (...)
    {
        out->cancel();
        throw;
    }
}

Connection::~Connection()
{
    /// Nothing is buffered between commands, so there is nothing to flush.
    if (out)
        out->cancel();
}

void Connection::connect()
{
    if (address.isUnixSocket())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Connections to MongoDB through Unix domain sockets are not supported");

    const Poco::Timespan connect_timeout(static_cast<Poco::Timespan::TimeDiff>(uri.connect_timeout_ms) * 1000);

    auto make_socket = [&]() -> std::unique_ptr<Poco::Net::StreamSocket>
    {
#if USE_SSL
        if (tls_context)
        {
            auto secure_socket = std::make_unique<Poco::Net::SecureStreamSocket>(tls_context->context);
            secure_socket->setPeerHostName(address.host);
            /// The handshake is made below, when it is bounded by a timeout.
            secure_socket->setLazyHandshake(true);
            return secure_socket;
        }
#endif
        return std::make_unique<Poco::Net::StreamSocket>();
    };

    /// A host name can resolve to several addresses, and not all of them have to be reachable.
    const auto socket_addresses = DNSResolver::instance().resolveAddressList(address.host, address.port);
    String errors;
    for (const auto & socket_address : socket_addresses)
    {
        auto new_socket = make_socket();
        try
        {
            new_socket->connect(socket_address, connect_timeout);
        }
        catch (const Poco::Exception & e)
        {
            /// The text usually ends with the address, which is shown only if the host name does not tell it.
            String text = e.displayText();
            const String resolved_address = socket_address.toString();
            if (text.ends_with(": " + resolved_address))
                text.resize(text.size() - resolved_address.size() - 2);
            if (resolved_address != address.toString())
                text += fmt::format(" ({})", resolved_address);

            if (!errors.empty())
                errors += "; ";
            errors += text;
            continue;
        }
        socket = std::move(new_socket);
        break;
    }

    if (!socket)
        throw NetException(ErrorCodes::NETWORK_ERROR, "Cannot connect to MongoDB server {}: {}", address.toString(), errors);

    /// The handshake belongs to connecting, so it has the same timeout.
    setSocketTimeout(uri.connect_timeout_ms);
    socket->setNoDelay(true);

#if USE_SSL
    if (tls_context)
    {
        auto & secure_socket = static_cast<Poco::Net::SecureStreamSocket &>(*socket);

        if (!uri.tls_allow_invalid_hostnames)
        {
            SSL * ssl = static_cast<Poco::Net::SecureStreamSocketImpl *>(secure_socket.impl())->ssl();
            if (!ssl || !expectCertificateForHost(ssl, address.host))
                throw Exception(
                    ErrorCodes::OPENSSL_ERROR, "Cannot set the host that the certificate of MongoDB server {} has to be issued for: {}",
                    address.toString(), getOpenSSLErrors());
        }

        try
        {
            certificate_failure.clear();
            secure_socket.completeHandshake();
        }
        catch (const Poco::TimeoutException &)
        {
            throw NetException(ErrorCodes::SOCKET_TIMEOUT, "Timeout of the TLS handshake with MongoDB server {}", address.toString());
        }
        catch (const Poco::Exception & e)
        {
            throw NetException(
                ErrorCodes::NETWORK_ERROR, "The TLS handshake with MongoDB server {} has failed: {}{}", address.toString(), e.displayText(),
                certificate_failure.empty() ? "" : " (" + certificate_failure + ")");
        }

        /// The same check once more, on the certificate that the handshake has ended up with: nothing is
        /// sent to a server whose certificate is issued for another host, whether the chain is verified or not.
        if (!uri.tls_allow_invalid_hostnames)
        {
            X509 * certificate = secure_socket.peerCertificate();
            SCOPE_EXIT({ X509_free(certificate); });
            if (!certificate || !isCertificateForHost(certificate, address.host))
                throw NetException(
                    ErrorCodes::NETWORK_ERROR, "The certificate of MongoDB server {} is not issued for the host {}",
                    address.toString(), address.host);
        }
    }
#endif

    in = std::make_unique<ReadBufferFromPocoSocket>(*socket, socket_buffer_size);
    out = std::make_unique<WriteBufferFromPocoSocket>(*socket, socket_buffer_size);
}

BSON::DocumentBuilder Connection::makeHelloCommand(bool legacy) const
{
    BSON::DocumentBuilder command;
    command.addInt32(legacy ? "isMaster" : "hello", 1);
    command.addBool("helloOk", true);
    command.addDocument("client", makeClientMetadata(uri.app_name));

    BSON::ArrayBuilder compression;
    for (const auto & name : uri.compressors)
        compression.addString(name);
    command.addArray("compression", compression.build());

    if (uri.load_balanced)
        command.addBool("loadBalanced", true);

    /// Without a given mechanism, ask which ones the user has, to choose the strongest.
    if (uri.username && uri.auth_mechanism.empty())
        command.addString("saslSupportedMechs", uri.getAuthSource() + "." + *uri.username);

    return command;
}

void Connection::handshake()
{
    Stopwatch watch;

    const Int32 request_id = nextRequestId();

    /// For compatibility with old servers, the first message is the legacy `hello` in the legacy `OP_QUERY`,
    /// which every server understands. A load balancer is known to understand the modern form.
    if (uri.load_balanced)
        sendMessage("admin", makeHelloCommand(/* legacy= */ false).build(), request_id, /* compress= */ false);
    else
        sendLegacyQuery(makeHelloCommand(/* legacy= */ true).build(), request_id);

    const BSON::Document reply = receiveReply(request_id);

    description.round_trip_time = std::chrono::microseconds(watch.elapsedMicroseconds());
    description.update_time = std::chrono::steady_clock::now();

    const auto ok = reply.find("ok");
    if (!ok || !ok->isTrue())
    {
        String message = "no details";
        if (const auto errmsg = reply.find("errmsg"); errmsg && errmsg->type() == BSONType::STRING)
            message = shortenMessage(errmsg->getString());
        else if (const auto err = reply.find("$err"); err && err->type() == BSONType::STRING)
            message = shortenMessage(err->getString());
        throw Exception(ErrorCodes::MONGODB_ERROR, "MongoDB server {} refused the handshake: {}", address.toString(), message);
    }

    try
    {
        parseHello(reply);
    }
    catch (Exception & e)
    {
        e.addMessage("while reading the handshake of MongoDB server {}", address.toString());
        throw;
    }

    if (description.max_wire_version < min_supported_wire_version)
        throw Exception(
            ErrorCodes::MONGODB_ERROR,
            "MongoDB server {} reports wire version {}, but ClickHouse requires at least {} (MongoDB 3.6)",
            address.toString(), description.max_wire_version, min_supported_wire_version);

    /// The rest of the conversation has the timeout for operations.
    setSocketTimeout(uri.socket_timeout_ms);

    LOG_TRACE(
        log, "Connected to MongoDB server {} ({}{}), wire version {}, handshake took {} ms",
        address.toString(), toString(description.type),
        description.set_name.empty() ? "" : " of the replica set " + description.set_name,
        description.max_wire_version, description.round_trip_time.count() / 1000);
}

void Connection::parseHello(const BSON::Document & reply)
{
    bool is_writable_primary = false;
    bool is_secondary = false;
    bool is_arbiter = false;
    bool is_hidden = false;
    bool is_replica_set = false;
    bool is_mongos = false;
    bool has_service_id = false;
    Strings server_compressors;

    auto add_hosts = [&](const BSON::Element & element)
    {
        if (element.type() != BSONType::ARRAY)
            return;

        for (const auto & host : element.getArray())
        {
            if (host.type() != BSONType::STRING)
                continue;

            auto parsed = HostAndPort::parse(getShortString(host, "a host name"));
            if (std::find(description.hosts.begin(), description.hosts.end(), parsed) != description.hosts.end())
                continue;

            if (description.hosts.size() >= max_replica_set_members)
                throw Exception(
                    ErrorCodes::MONGODB_ERROR, "MongoDB server {} names more than {} members of its replica set",
                    address.toString(), max_replica_set_members);
            description.hosts.push_back(std::move(parsed));
        }
    };

    for (const auto & element : reply)
    {
        const std::string_view name = element.name();

        if (name == "isWritablePrimary" || name == "ismaster")
            is_writable_primary = element.isTrue();
        else if (name == "secondary")
            is_secondary = element.isTrue();
        else if (name == "arbiterOnly")
            is_arbiter = element.isTrue();
        else if (name == "hidden")
            is_hidden = element.isTrue();
        else if (name == "isreplicaset")
            is_replica_set = element.isTrue();
        else if (name == "msg")
            is_mongos = element.type() == BSONType::STRING && element.getString() == "isdbgrid";
        else if (name == "serviceId")
            has_service_id = true;
        else if (name == "setName" && element.type() == BSONType::STRING)
            description.set_name = getShortString(element, "a name of a replica set");
        else if (name == "setVersion" && element.isNumber())
            description.set_version = element.getNumberAsInt64();
        else if (name == "electionId" && element.type() == BSONType::OBJECT_ID)
            description.election_id = element.getObjectId();
        else if (name == "logicalSessionTimeoutMinutes")
            description.has_sessions = element.isNumber();
        else if (name == "hosts" || name == "passives")
            add_hosts(element);
        else if (name == "primary" && element.type() == BSONType::STRING)
            description.primary = HostAndPort::parse(getShortString(element, "a host name"));
        else if (name == "me" && element.type() == BSONType::STRING)
            description.me = HostAndPort::parse(getShortString(element, "a host name"));
        else if (name == "tags" && element.type() == BSONType::DOCUMENT)
        {
            for (const auto & tag : element.getDocument())
            {
                if (tag.type() != BSONType::STRING)
                    continue;
                if (description.tags.size() >= max_handshake_list_size)
                    throw Exception(ErrorCodes::MONGODB_ERROR, "The handshake lists more than {} tags", max_handshake_list_size);
                if (tag.name().size() > max_handshake_string_size)
                    throw Exception(
                        ErrorCodes::MONGODB_ERROR, "The handshake has a name of a tag of {} bytes, which is longer than {} bytes",
                        tag.name().size(), max_handshake_string_size);
                description.tags.emplace_back(tag.name(), getShortString(tag, "a value of a tag"));
            }
        }
        else if (name == "lastWrite" && element.type() == BSONType::DOCUMENT)
        {
            if (const auto date = element.getDocument().find("lastWriteDate"); date && date->type() == BSONType::DATETIME)
                description.last_write_date = std::clamp(date->getDateTime(), -max_last_write_date, max_last_write_date);
        }
        else if (name == "minWireVersion")
            description.min_wire_version = getInt32(element);
        else if (name == "maxWireVersion")
            description.max_wire_version = getInt32(element);
        else if (name == "maxBsonObjectSize")
            description.max_bson_object_size = getInt32(element);
        else if (name == "maxMessageSizeBytes")
            description.max_message_size = getInt32(element);
        else if (name == "maxWriteBatchSize")
            description.max_write_batch_size = getInt32(element);
        else if (name == "compression")
            server_compressors = getShortStrings(element, "compressor");
        else if (name == "saslSupportedMechs")
            description.sasl_supported_mechanisms = getShortStrings(element, "authentication mechanism");
    }

    if (description.max_bson_object_size <= 0 || description.max_message_size <= 0 || description.max_write_batch_size <= 0)
        throw Exception(ErrorCodes::MONGODB_ERROR, "MongoDB server {} reports invalid size limits", address.toString());
    description.max_message_size = std::min(description.max_message_size, max_allowed_message_size);

    if (uri.load_balanced)
    {
        if (!has_service_id)
            throw Exception(
                ErrorCodes::MONGODB_ERROR,
                "The connection string asks for the load balancing mode, but MongoDB server {} does not support this mode",
                address.toString());
        description.type = ServerType::LoadBalancer;
    }
    else if (is_mongos)
        description.type = ServerType::Mongos;
    else if (!description.set_name.empty())
    {
        if (is_hidden)
            description.type = ServerType::RSOther;
        else if (is_writable_primary)
            description.type = ServerType::RSPrimary;
        else if (is_secondary)
            description.type = ServerType::RSSecondary;
        else if (is_arbiter)
            description.type = ServerType::RSArbiter;
        else
            description.type = ServerType::RSOther;
    }
    else if (is_replica_set)
        description.type = ServerType::RSGhost;
    else
        description.type = ServerType::Standalone;

    /// The first compressor of the connection string that the server has too.
    for (const auto & name : uri.compressors)
    {
        if (std::find(server_compressors.begin(), server_compressors.end(), name) != server_compressors.end())
        {
            compressor = name;
            break;
        }
    }
}

Int32 Connection::nextRequestId()
{
    /// The identifiers only have to differ between a request and the next one.
    last_request_id = last_request_id == std::numeric_limits<Int32>::max() ? 1 : last_request_id + 1;
    return last_request_id;
}

void Connection::authenticate()
{
    if (!uri.hasCredentials())
        return;

    /// An arbiter has no data and no users.
    if (description.type == ServerType::RSArbiter)
        return;

    MongoDB::authenticate(*this, uri);
}

BSON::Document Connection::runCommand(std::string_view database, const BSON::DocumentView & command, bool check_ok)
{
    if (broken)
        throw Exception(ErrorCodes::MONGODB_ERROR, "The connection to MongoDB server {} cannot be used after a failure", address.toString());

    const std::string_view command_name = getCommandName(command);

    /// What is wrong with the command itself does not affect the connection.
    checkCommand(database, command);

    BSON::Document reply;
    try
    {
        const Int32 request_id = nextRequestId();
        sendMessage(database, command, request_id, !compressor.empty() && isCompressibleCommand(command_name));
        reply = receiveReply(request_id);
    }
    catch (...)
    {
        /// The exchange stopped in the middle, so the next reply would not belong to the next command.
        broken = true;
        throw;
    }

    if (check_ok)
        checkReply(reply, command_name);
    return reply;
}

void Connection::checkReply(const BSON::Document & reply, std::string_view command_name) const
{
    const auto ok = reply.find("ok");
    if (ok && ok->isTrue())
        return;

    String message = "no details";
    if (const auto errmsg = reply.find("errmsg"); errmsg && errmsg->type() == BSONType::STRING)
        message = shortenMessage(errmsg->getString());

    String code;
    if (const auto code_name = reply.find("codeName"); code_name && code_name->type() == BSONType::STRING)
        code = shortenMessage(code_name->getString());
    if (const auto code_number = reply.find("code"); code_number && code_number->isNumber())
    {
        /// The number is only shown, so it is taken as it is, even if it is not an integer.
        const String number = code_number->type() == BSONType::DOUBLE
            ? fmt::format("{}", code_number->getDouble())
            : fmt::format("{}", code_number->getNumberAsInt64());
        code = code.empty() ? number : fmt::format("{}, {}", number, code);
    }

    throw Exception(
        ErrorCodes::MONGODB_ERROR,
        "MongoDB server {} failed to run the command '{}': {}{}",
        address.toString(), command_name, message, code.empty() ? "" : " (code " + code + ")");
}

String Connection::shortenMessage(std::string_view text)
{
    if (text.size() <= max_server_message_size)
        return String(text);

    /// Do not cut a character of UTF-8 in the middle.
    size_t size = max_server_message_size;
    while (size > 0 && (static_cast<UInt8>(text[size]) & 0xC0) == 0x80)
        --size;
    return fmt::format("{}... ({} bytes in total)", text.substr(0, size), text.size());
}

void Connection::setSocketTimeout(Int32 timeout_ms_)
{
    timeout_ms = timeout_ms_;
    const Poco::Timespan timeout(static_cast<Poco::Timespan::TimeDiff>(timeout_ms) * 1000);
    socket->setReceiveTimeout(timeout);
    socket->setSendTimeout(timeout);
}

void Connection::readWithDeadline(char * to, size_t size, const Stopwatch & watch)
{
    /// The timeout of the socket bounds every read, so a server that sends a little at a time could keep
    /// the client waiting forever. The timeout is for the whole of what is being read, as in the official
    /// driver: a read from the socket waits only for the time that is left.
    bool is_timeout_changed = false;

    size_t pos = 0;
    while (pos < size)
    {
        if (!in->hasPendingData())
        {
            const Int64 remaining_ms = timeout_ms - static_cast<Int64>(watch.elapsedMilliseconds());
            if (remaining_ms <= 0)
                throw NetException(
                    ErrorCodes::SOCKET_TIMEOUT, "Timeout: MongoDB server {} has not sent its reply in {} ms", address.toString(), timeout_ms);

            if (remaining_ms < timeout_ms)
            {
                socket->setReceiveTimeout(Poco::Timespan(remaining_ms * 1000));
                is_timeout_changed = true;
            }

            if (in->eof())
                throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot read all data. Bytes read: {}. Bytes expected: {}.", pos, size);
        }

        const size_t bytes = std::min(in->available(), size - pos);
        memcpy(to + pos, in->position(), bytes);
        in->position() += bytes;
        pos += bytes;
    }

    if (is_timeout_changed)
        socket->setReceiveTimeout(Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(timeout_ms) * 1000));
}

void Connection::checkCommand(std::string_view database, const BSON::DocumentView & command) const
{
    if (database.empty() || database.contains('\0'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of a MongoDB database must be non-empty and must not contain zero bytes");

    if (command.data().size() + database.size() > static_cast<size_t>(description.max_bson_object_size) + command_size_allowance)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The MongoDB command '{}' is too large: {} bytes, the server accepts at most {} bytes",
            getCommandName(command), command.data().size(), description.max_bson_object_size);
}

void Connection::sendMessage(std::string_view database, const BSON::DocumentView & command, Int32 request_id, bool compress)
{
    const std::string_view command_bytes = command.data();

    /// The body of the message is the command with one more element, the database: `{..., "$db": "<database>"}`.
    static constexpr std::string_view database_key = "$db";
    const size_t database_element_size = 1 + database_key.size() + 1 + 4 + database.size() + 1;
    const size_t body_size = command_bytes.size() + database_element_size;

    /// The flags, the kind of the section, and the only section: the body.
    const size_t payload_size = 4 + 1 + body_size;

    auto write_payload = [&](WriteBuffer & buf)
    {
        writeBinaryLittleEndian(UInt32(0), buf);
        writeChar(0, buf);

        writeBinaryLittleEndian(static_cast<Int32>(body_size), buf);
        /// The elements of the command, without its length and terminator.
        buf.write(command_bytes.data() + 4, command_bytes.size() - 5);
        writeChar(static_cast<char>(BSONType::STRING), buf);
        buf.write(database_key.data(), database_key.size());
        writeChar(0, buf);
        writeBinaryLittleEndian(static_cast<Int32>(database.size() + 1), buf);
        buf.write(database.data(), database.size());
        writeChar(0, buf);
        writeChar(0, buf);
    };

    if (!compress)
    {
        writeHeader(*out, message_header_size + payload_size, request_id, op_msg);
        write_payload(*out);
    }
    else
    {
        /// A command can be as large as the server accepts, so the copies of it that the compression needs
        /// are allocated under the memory limit of the query, as the buffers of a reply are.
        StringWithMemoryTracking payload;
        {
            WriteBufferFromStringWithMemoryTracking buf(payload);
            write_payload(buf);
            buf.finalize();
        }

        StringWithMemoryTracking compressed(ZSTD_compressBound(payload.size()), '\0');
        const size_t compressed_size = ZSTD_compress(compressed.data(), compressed.size(), payload.data(), payload.size(), ZSTD_CLEVEL_DEFAULT);
        if (ZSTD_isError(compressed_size))
            throw Exception(ErrorCodes::MONGODB_ERROR, "Cannot compress a message for MongoDB: {}", ZSTD_getErrorName(compressed_size));

        /// The original operation, the size before compression, the compressor.
        writeHeader(*out, message_header_size + 4 + 4 + 1 + compressed_size, request_id, op_compressed);
        writeBinaryLittleEndian(op_msg, *out);
        writeBinaryLittleEndian(static_cast<Int32>(payload.size()), *out);
        writeChar(static_cast<char>(compressor_id_zstd), *out);
        out->write(compressed.data(), compressed_size);
    }

    out->next();
}

void Connection::sendLegacyQuery(const BSON::DocumentView & command, Int32 request_id)
{
    static constexpr std::string_view collection = "admin.$cmd";
    const std::string_view command_bytes = command.data();

    /// The flags, the collection, how many documents to skip and to return, the query.
    writeHeader(*out, message_header_size + 4 + collection.size() + 1 + 4 + 4 + command_bytes.size(), request_id, op_query);
    writeBinaryLittleEndian(query_flag_secondary_ok, *out);
    out->write(collection.data(), collection.size());
    writeChar(0, *out);
    writeBinaryLittleEndian(Int32(0), *out);
    writeBinaryLittleEndian(Int32(-1), *out);
    out->write(command_bytes.data(), command_bytes.size());
    out->next();
}

BSON::Document Connection::receiveReply(Int32 request_id)
{
    auto throw_malformed = [&] [[noreturn]] (std::string_view reason)
    {
        throw Exception(ErrorCodes::MONGODB_ERROR, "Invalid reply of MongoDB server {}: {}", address.toString(), reason);
    };

    /// The timeout is for the beginning of the reply, which the server can take long to prepare,
    /// and then once more for the rest of it.
    Stopwatch watch;
    char header[message_header_size];
    readWithDeadline(header, sizeof(header), watch);

    const Int32 message_size = unalignedLoadLittleEndian<Int32>(header);
    const Int32 response_to = unalignedLoadLittleEndian<Int32>(header + 8);
    const Int32 operation = unalignedLoadLittleEndian<Int32>(header + 12);

    if (message_size < static_cast<Int32>(message_header_size) || message_size > description.max_message_size)
        throw_malformed(fmt::format("the message size {} is out of bounds", message_size));
    if (response_to != request_id)
        throw_malformed(fmt::format("the message responds to the request {} instead of {}", response_to, request_id));

    /// The size is what the server has announced, up to the limit that it has advertised itself.
    /// The buffer is allocated with the allocator that refuses to exceed the memory limit of the query.
    StringWithMemoryTracking payload(static_cast<size_t>(message_size) - message_header_size, '\0');
    watch.restart();
    readWithDeadline(payload.data(), payload.size(), watch);

    return decodeReply(std::move(payload), operation, description.max_message_size, address);
}

BSON::Document decodeReply(StringWithMemoryTracking && payload, Int32 operation, Int32 max_message_size, const HostAndPort & address)
{
    auto throw_malformed = [&] [[noreturn]] (std::string_view reason)
    {
        throw Exception(ErrorCodes::MONGODB_ERROR, "Invalid reply of MongoDB server {}: {}", address.toString(), reason);
    };

    if (operation == op_compressed)
    {
        /// The original operation, the size before compression, the compressor.
        if (payload.size() < 4 + 4 + 1)
            throw_malformed("a compressed message is truncated");

        operation = unalignedLoadLittleEndian<Int32>(payload.data());
        const Int32 uncompressed_size = unalignedLoadLittleEndian<Int32>(payload.data() + 4);
        const UInt8 compressor_id = static_cast<UInt8>(payload[8]);
        const std::string_view compressed = std::string_view(payload).substr(9);

        if (uncompressed_size < 0 || uncompressed_size > max_message_size)
            throw_malformed(fmt::format("the size {} of a message before compression is out of bounds", uncompressed_size));

        StringWithMemoryTracking uncompressed(static_cast<size_t>(uncompressed_size), '\0');
        if (compressor_id == compressor_id_noop)
        {
            if (compressed.size() != uncompressed.size())
                throw_malformed("the size of an uncompressed message is wrong");
            memcpy(uncompressed.data(), compressed.data(), compressed.size());
        }
        else if (compressor_id == compressor_id_zstd)
        {
            const size_t res = ZSTD_decompress(uncompressed.data(), uncompressed.size(), compressed.data(), compressed.size());
            if (ZSTD_isError(res))
                throw_malformed(fmt::format("cannot decompress a message: {}", ZSTD_getErrorName(res)));
            if (res != uncompressed.size())
                throw_malformed("the size of a message after decompression is wrong");
        }
        else
            throw_malformed(fmt::format("a message is compressed with the unsupported compressor {}", static_cast<UInt32>(compressor_id)));

        payload = std::move(uncompressed);
    }

    if (operation == op_msg)
    {
        if (payload.size() < 4)
            throw_malformed("a message is truncated");

        const UInt32 flags = unalignedLoadLittleEndian<UInt32>(payload.data());
        if (flags & msg_flag_more_to_come)
            throw_malformed("the server streams replies, which was not requested");
        if (flags & msg_required_flags & ~(msg_flag_checksum_present | msg_flag_more_to_come))
            throw_malformed(fmt::format("the message has unknown required flags: {:#x}", flags));

        /// The sections are followed by an optional checksum.
        size_t end = payload.size();
        if (flags & msg_flag_checksum_present)
        {
            if (end < 4 + 4)
                throw_malformed("a message is truncated");
            end -= 4;
        }

        std::optional<std::pair<size_t, size_t>> body;
        size_t pos = 4;
        while (pos < end)
        {
            const UInt8 kind = static_cast<UInt8>(payload[pos]);
            ++pos;
            if (end - pos < 4)
                throw_malformed("a section of a message is truncated");

            const Int32 section_size = unalignedLoadLittleEndian<Int32>(payload.data() + pos);
            if (section_size < 4 || static_cast<size_t>(section_size) > end - pos)
                throw_malformed(fmt::format("a section of a message has invalid size {}", section_size));

            if (kind == 0)
            {
                if (body)
                    throw_malformed("a message has more than one body");
                body.emplace(pos, static_cast<size_t>(section_size));
            }
            else if (kind != 1)
            {
                /// A sequence of documents (kind 1) carries nothing that the replies to the commands of this client need.
                throw_malformed(fmt::format("a message has a section of unknown kind {}", static_cast<UInt32>(kind)));
            }

            pos += static_cast<size_t>(section_size);
        }

        if (!body)
            throw_malformed("a message has no body");

        try
        {
            return BSON::Document(std::move(payload), body->first, body->second);
        }
        catch (const Exception & e)
        {
            throw_malformed(e.message());
        }
    }

    if (operation == op_reply)
    {
        /// The flags, the cursor, the position in the cursor, the number of documents.
        static constexpr size_t reply_header_size = 4 + 8 + 4 + 4;
        if (payload.size() < reply_header_size)
            throw_malformed("a legacy reply is truncated");

        const Int32 flags = unalignedLoadLittleEndian<Int32>(payload.data());
        const Int32 number_returned = unalignedLoadLittleEndian<Int32>(payload.data() + 16);
        if (number_returned != 1)
            throw_malformed(fmt::format("a legacy reply has {} documents instead of one", number_returned));

        BSON::Document document;
        try
        {
            const size_t document_size = payload.size() - reply_header_size;
            document = BSON::Document(std::move(payload), reply_header_size, document_size);
        }
        catch (const Exception & e)
        {
            throw_malformed(e.message());
        }

        if ((flags & reply_flag_query_failure) && !document.find("$err") && !document.find("errmsg"))
            throw_malformed("a legacy reply reports a failure without a message");
        return document;
    }

    throw_malformed(fmt::format("unknown operation {}", operation));
}

}
