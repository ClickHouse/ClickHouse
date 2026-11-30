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
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/unaligned.h>

#include "config.h"

#if USE_SSL
#    include <Common/OpenSSLHelpers.h>
#    include <Poco/Net/Context.h>
#    include <Poco/Net/DistrustedCertificates.h>
#    include <Poco/Net/SecureStreamSocket.h>
#    include <openssl/ssl.h>
#endif

#include <zstd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int MONGODB_ERROR;
    extern const int NETWORK_ERROR;
    extern const int NOT_IMPLEMENTED;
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

/// The flags of `OP_MSG`.
constexpr UInt32 msg_flag_checksum_present = 1 << 0;
constexpr UInt32 msg_flag_more_to_come = 1 << 1;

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

Strings getStrings(const BSON::Element & element)
{
    Strings res;
    if (element.type() != BSONType::ARRAY)
        return res;
    for (const auto & item : element.getArray())
        if (item.type() == BSONType::STRING)
            res.emplace_back(item.getString());
    return res;
}

#if USE_SSL
/// OpenSSL calls it for every certificate of the chain, with `ok` set if it has found no errors.
int verifyCertificate(int ok, X509_STORE_CTX * store)
{
    if (X509 * certificate = X509_STORE_CTX_get_current_cert(store))
    {
        const int distrusted = Poco::Net::checkDistrustedCertificate(certificate);
        if (distrusted != X509_V_OK)
        {
            X509_STORE_CTX_set_error(store, distrusted);
            return 0;
        }
    }
    return ok;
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
    /// Checks that the certificate is issued for the host name.
    res->context->enableExtendedCertificateVerification(!uri.tls_allow_invalid_certificates && !uri.tls_allow_invalid_hostnames);

    /// The context asks the certificate handler of the server configuration (`openSSL.client.invalidCertificateHandler`)
    /// whether to accept a certificate that failed the verification. For MongoDB only the options of the
    /// connection string decide that, as it was with the official driver.
    if (!uri.tls_allow_invalid_certificates)
        SSL_CTX_set_verify(res->context->sslContext(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, verifyCertificate);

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
            /// The handshake is postponed until the first write, which is bounded by a timeout.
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
    socket->setReceiveTimeout(connect_timeout);
    socket->setSendTimeout(connect_timeout);
    socket->setNoDelay(true);

    in = std::make_unique<ReadBufferFromPocoSocket>(*socket);
    out = std::make_unique<WriteBufferFromPocoSocket>(*socket);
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
            message = errmsg->getString();
        else if (const auto err = reply.find("$err"); err && err->type() == BSONType::STRING)
            message = err->getString();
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
        for (const auto & host : getStrings(element))
        {
            auto parsed = HostAndPort::parse(host);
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
            description.set_name = element.getString();
        else if (name == "hosts" || name == "passives")
            add_hosts(element);
        else if (name == "primary" && element.type() == BSONType::STRING)
            description.primary = HostAndPort::parse(element.getString());
        else if (name == "me" && element.type() == BSONType::STRING)
            description.me = HostAndPort::parse(element.getString());
        else if (name == "tags" && element.type() == BSONType::DOCUMENT)
        {
            for (const auto & tag : element.getDocument())
                if (tag.type() == BSONType::STRING)
                    description.tags.emplace_back(tag.name(), tag.getString());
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
            server_compressors = getStrings(element);
        else if (name == "saslSupportedMechs")
            description.sasl_supported_mechanisms = getStrings(element);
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
        message = errmsg->getString();

    String code;
    if (const auto code_name = reply.find("codeName"); code_name && code_name->type() == BSONType::STRING)
        code = code_name->getString();
    if (const auto code_number = reply.find("code"); code_number && code_number->isNumber())
        code = code.empty() ? fmt::format("{}", code_number->getNumberAsInt64()) : fmt::format("{}, {}", code_number->getNumberAsInt64(), code);

    throw Exception(
        ErrorCodes::MONGODB_ERROR,
        "MongoDB server {} failed to run the command '{}': {}{}",
        address.toString(), command_name, message, code.empty() ? "" : " (code " + code + ")");
}

void Connection::setSocketTimeout(Int32 timeout_ms)
{
    const Poco::Timespan timeout(static_cast<Poco::Timespan::TimeDiff>(timeout_ms) * 1000);
    socket->setReceiveTimeout(timeout);
    socket->setSendTimeout(timeout);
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
        String payload;
        {
            WriteBufferFromString buf(payload);
            write_payload(buf);
        }

        String compressed(ZSTD_compressBound(payload.size()), '\0');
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

    char header[message_header_size];
    in->readStrict(header, sizeof(header));

    const Int32 message_size = unalignedLoadLittleEndian<Int32>(header);
    const Int32 response_to = unalignedLoadLittleEndian<Int32>(header + 8);
    Int32 operation = unalignedLoadLittleEndian<Int32>(header + 12);

    if (message_size < static_cast<Int32>(message_header_size) || message_size > description.max_message_size)
        throw_malformed(fmt::format("the message size {} is out of bounds", message_size));
    if (response_to != request_id)
        throw_malformed(fmt::format("the message responds to the request {} instead of {}", response_to, request_id));

    /// The size is what the server has announced, up to the limit that it has advertised itself.
    /// The buffer is allocated with the allocator that refuses to exceed the memory limit of the query.
    StringWithMemoryTracking payload(static_cast<size_t>(message_size) - message_header_size, '\0');
    in->readStrict(payload.data(), payload.size());

    if (operation == op_compressed)
    {
        /// The original operation, the size before compression, the compressor.
        if (payload.size() < 4 + 4 + 1)
            throw_malformed("a compressed message is truncated");

        operation = unalignedLoadLittleEndian<Int32>(payload.data());
        const Int32 uncompressed_size = unalignedLoadLittleEndian<Int32>(payload.data() + 4);
        const UInt8 compressor_id = static_cast<UInt8>(payload[8]);
        const std::string_view compressed = std::string_view(payload).substr(9);

        if (uncompressed_size < 0 || uncompressed_size > description.max_message_size)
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
