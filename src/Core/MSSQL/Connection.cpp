#include <Core/MSSQL/Connection.h>

#include <Common/DNSResolver.h>
#include <Common/DateLUT.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/NetException.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Common/config_version.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/getFQDNOrHostName.h>
#include <base/unaligned.h>

#include <Poco/Net/IPAddress.h>
#include <Poco/Net/NetException.h>

#if USE_SSL
#    include <Poco/Net/Context.h>
#    include <Poco/Net/DistrustedCertificates.h>
#    include <Poco/Net/SSLManager.h>
#    include <openssl/err.h>
#    include <openssl/ssl.h>
#    include <openssl/x509v3.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int MSSQL_ERROR;
    extern const int NETWORK_ERROR;
    extern const int OPENSSL_ERROR;
    extern const int QUERY_WAS_CANCELLED;
    extern const int SOCKET_TIMEOUT;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
}

namespace MSSQL
{

namespace
{

/// The size of packets that is asked for at login. The server answers with the size it has chosen.
constexpr UInt32 REQUESTED_PACKET_SIZE = 8000;

/// The limit of the lengths of the names in the login request.
constexpr size_t MAX_LOGIN_NAME_LENGTH = 128;

constexpr size_t LOGIN_FIXED_PART_SIZE = 94;

constexpr UInt8 FEATURE_UTF8_SUPPORT = 0x0A;
constexpr UInt8 FEATURE_TERMINATOR = 0xFF;

/// The server decides how many messages it sends and how long they are: only so many of them go to the log.
constexpr size_t MAX_LOGGED_SERVER_MESSAGES = 100;
constexpr size_t MAX_LOGGED_SERVER_MESSAGE_SIZE = 1000;

/// SQL Server itself keeps idle connections, but what is between us and it (a load balancer, the gateway of Azure SQL)
/// drops them silently after a few minutes, so that the next request would wait for a timeout.
constexpr UInt64 MAX_IDLE_SECONDS = 60;

/// A name of a host is at most 253 characters.
constexpr size_t MAX_HOST_NAME_SIZE = 255;

/// The size of the longest prefix of a UTF-8 string that is at most `max_units` units of UTF-16
/// and does not end inside a character. The fields of the login request are limited in these units.
size_t getPrefixSizeInUTF16Units(std::string_view text, size_t max_units)
{
    size_t units = 0;
    size_t pos = 0;
    while (pos < text.size())
    {
        const UInt8 byte = static_cast<UInt8>(text[pos]);
        const size_t length = byte < 0x80 ? 1 : (byte < 0xE0 ? 2 : (byte < 0xF0 ? 3 : 4));
        /// A character outside of the Basic Multilingual Plane is a pair of units.
        const size_t character_units = length == 4 ? 2 : 1;
        if (units + character_units > max_units)
            break;
        units += character_units;
        pos += length;
    }
    return std::min(pos, text.size());
}

String truncateForLog(const String & text)
{
    if (text.size() <= MAX_LOGGED_SERVER_MESSAGE_SIZE)
        return text;

    /// Not in the middle of a character.
    size_t size = MAX_LOGGED_SERVER_MESSAGE_SIZE;
    while (size > 0 && (static_cast<UInt8>(text[size]) & 0xC0) == 0x80)
        --size;

    return text.substr(0, size) + "...";
}

void writePacketHeader(char * header, PacketType type, UInt8 status, size_t packet_size, UInt8 packet_id)
{
    header[0] = static_cast<char>(type);
    header[1] = static_cast<char>(status);
    unalignedStoreBigEndian<UInt16>(header + 2, static_cast<UInt16>(packet_size));
    /// The server process identifier: not known to the client.
    header[4] = 0;
    header[5] = 0;
    header[6] = static_cast<char>(packet_id);
    /// The window: not used.
    header[7] = 0;
}

#if USE_SSL
String getOpenSSLErrors()
{
    String res;
    while (unsigned long error = ERR_get_error()) // NOLINT(google-runtime-int)
    {
        char buf[256];
        ERR_error_string_n(error, buf, sizeof(buf));
        if (!res.empty())
            res += "; ";
        res += buf;
    }
    return res.empty() ? "unknown error" : res;
}

/// OpenSSL calls it for every certificate of the chain, with `ok` set if it has found no errors.
/// The result of OpenSSL is taken as it is, and not given to the handler of invalid certificates of the server
/// configuration, as the callback of Poco does; the check of the list of distrusted certificates of that callback is kept.
int verifyCallback(int ok, X509_STORE_CTX * store)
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

int trustingVerifyCallback(int, X509_STORE_CTX *)
{
    return 1;
}
#endif

/// Reads the values of the rows that nobody needs.
struct RowSkipper
{
    VectorWithMemoryTracking<std::unique_ptr<ValueReader>> readers;
    MutableColumns scratch;

    void reset(const ColumnsInfo & columns)
    {
        readers.clear();
        scratch.clear();
        for (const auto & column : columns)
        {
            readers.push_back(std::make_unique<ValueReader>(column.type, column.name, DateLUT::instance("UTC")));
            scratch.push_back(getNaturalDataType(column.type, column.name)->createColumn());
        }
    }

    void skip(Connection & connection)
    {
        for (size_t i = 0; i < readers.size(); ++i)
        {
            if (!connection.isNullInRow(i))
                readers[i]->read(connection.getIn(), *scratch[i]);

            if (scratch[i]->size() >= 1024)
                scratch[i] = scratch[i]->cloneEmpty();
        }
    }

    /// Reads a row that is needed: every column gets a value, the default one in place of a `NULL`.
    void keep(Connection & connection)
    {
        for (size_t i = 0; i < readers.size(); ++i)
            if (connection.isNullInRow(i) || !readers[i]->read(connection.getIn(), *scratch[i]))
                scratch[i]->insertDefault();
    }
};

/// An expression of Transact-SQL of the type `nvarchar(max)` whose value is the text.
/// The text is a string constant, inside which a quote is doubled and a line break is a line break.
/// Two things are written with `NCHAR` between two constants. One is a line break right after a backslash: SQL Server
/// takes a backslash before a line break inside a string constant for a continuation of the constant on the next line,
/// and removes both of them. The other one is a zero character.
/// So the expression has a few operands, whatever number of lines the text has: SQL Server refuses a long chain
/// of concatenations (the error 8631, with about three thousand operands).
String toTransactSQLStringExpression(std::string_view text)
{
    String res = "CAST(N'' AS nvarchar(max))";
    bool inside_constant = false;

    for (size_t i = 0; i < text.size(); ++i)
    {
        const char c = text[i];
        const bool is_line_break_after_backslash = (c == '\n' || c == '\r') && i > 0 && text[i - 1] == '\\';

        if (is_line_break_after_backslash || c == '\0')
        {
            if (inside_constant)
                res += '\'';
            inside_constant = false;
            res += fmt::format(" + NCHAR({})", static_cast<UInt32>(static_cast<UInt8>(c)));
            continue;
        }

        if (!inside_constant)
            res += " + N'";
        inside_constant = true;

        if (c == '\'')
            res += "''";
        else
            res += c;
    }

    if (inside_constant)
        res += '\'';
    return res;
}

}


/// The stream of the payloads of the packets of one message from the server.
class Connection::MessageReadBuffer final : public ReadBuffer
{
public:
    explicit MessageReadBuffer(Connection & connection_)
        : ReadBuffer(nullptr, 0)
        , connection(connection_)
        , decrypted(DBMS_DEFAULT_BUFFER_SIZE)
    {
    }

    void startMessage()
    {
        packet_remaining = 0;
        is_last_packet = false;
        BufferBase::set(nullptr, 0, 0);
    }

    /// Reads a packet as a whole: for the messages before the login, which are not streams of tokens.
    String readPacket(bool & is_last)
    {
        readHeader();
        String payload;
        payload.resize(packet_remaining);
        readStrictRaw(payload.data(), payload.size());
        packet_remaining = 0;
        is_last = is_last_packet;
        return payload;
    }

private:
    bool nextImpl() override
    {
        while (packet_remaining == 0)
        {
            if (is_last_packet)
                return false;
            readHeader();
        }

        if (connection.encryption_is_on)
        {
            const size_t size = connection.readEncrypted(decrypted.data(), std::min(packet_remaining, decrypted.size()));
            working_buffer = Buffer(decrypted.data(), decrypted.data() + size);
            packet_remaining -= size;
        }
        else
        {
            /// The data is used right from the buffer of the socket.
            auto & raw_in = *connection.socket_in;
            if (raw_in.eof())
                throwConnectionClosed();

            const size_t size = std::min(packet_remaining, raw_in.available());
            working_buffer = Buffer(raw_in.position(), raw_in.position() + size);
            raw_in.position() += size;
            packet_remaining -= size;
        }

        return true;
    }

    void readHeader()
    {
        char header[PACKET_HEADER_SIZE];
        readStrictRaw(header, sizeof(header));

        const size_t size = unalignedLoadBigEndian<UInt16>(header + 2);
        if (size < PACKET_HEADER_SIZE)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "SQL Server sent a packet with the invalid size {}", size);

        packet_remaining = size - PACKET_HEADER_SIZE;
        is_last_packet = (static_cast<UInt8>(header[1]) & PacketStatus::END_OF_MESSAGE) != 0;
    }

    void readStrictRaw(char * to, size_t size)
    {
        while (size)
        {
            size_t part = 0;
            if (connection.encryption_is_on)
            {
                part = connection.readEncrypted(to, size);
            }
            else
            {
                auto & raw_in = *connection.socket_in;
                if (raw_in.eof())
                    throwConnectionClosed();
                part = std::min(size, raw_in.available());
                memcpy(to, raw_in.position(), part);
                raw_in.position() += part;
            }
            to += part;
            size -= part;
        }
    }

    [[noreturn]] void throwConnectionClosed() const
    {
        throw NetException(ErrorCodes::NETWORK_ERROR, "SQL Server at {} closed the connection", connection.getDescription());
    }

    Connection & connection;
    Memory<> decrypted;
    size_t packet_remaining = 0;
    bool is_last_packet = false;
};


/// Splits a message to the server into packets.
class Connection::MessageWriteBuffer final : public WriteBuffer
{
public:
    MessageWriteBuffer(Connection & connection_, size_t packet_size_)
        : WriteBuffer(nullptr, 0)
        , connection(connection_)
        , memory(packet_size_)
    {
        set(memory.data() + PACKET_HEADER_SIZE, memory.size() - PACKET_HEADER_SIZE);
    }

    void startMessage(PacketType type_)
    {
        type = type_;
        packet_id = 1;
        pos = working_buffer.begin();
    }

    void finishMessage()
    {
        sendPacket(PacketStatus::END_OF_MESSAGE);
        pos = working_buffer.begin();
        connection.transportFlush();
    }

private:
    void nextImpl() override
    {
        sendPacket(PacketStatus::NORMAL);
    }

    void sendPacket(UInt8 status)
    {
        const size_t size = PACKET_HEADER_SIZE + offset();
        writePacketHeader(memory.data(), type, status, size, packet_id);
        ++packet_id;
        connection.transportWrite(memory.data(), size);
    }

    Connection & connection;
    Memory<> memory;
    PacketType type = PacketType::SQLBatch;
    UInt8 packet_id = 1;
};


Connection::Connection(ConnectionParameters parameters_, HostChecker host_checker_)
    : parameters(std::move(parameters_))
    , host_checker(std::move(host_checker_))
    , log(getLogger("MSSQLConnection"))
{
    auto is_too_long = [](const String & value) { return getPrefixSizeInUTF16Units(value, MAX_LOGIN_NAME_LENGTH) < value.size(); };

    if (is_too_long(parameters.user) || is_too_long(parameters.password) || is_too_long(parameters.database))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The user name, the password and the database name for SQL Server cannot be longer than {} characters", MAX_LOGIN_NAME_LENGTH);
}

Connection::~Connection()
{
    disconnect();
}

String Connection::getDescription() const
{
    return fmt::format("{}:{}", parameters.host, parameters.port);
}

void Connection::checkState(State expected, const char * action) const
{
    if (state != expected)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot {} in the connection to SQL Server at {}: its state is {}", action, getDescription(), static_cast<int>(state));
}

void Connection::connect()
{
    if (state != State::Disconnected)
        return;

    String host = parameters.host;
    UInt16 port = parameters.port;

    const Stopwatch watch;

    for (size_t redirects = 0;; ++redirects)
    {
        /// An empty name would switch off the check of the name in the certificate of the server.
        if (host.empty() || host.contains('\0'))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of the host of SQL Server is empty or contains a zero byte");

        if (host_checker)
            host_checker(host, port);

        try
        {
            connectTo(host, port, watch);
        }
        catch (...)
        {
            disconnect();
            throw;
        }

        if (!routing)
            break;

        /// Azure SQL answers a login at its gateway with the address of the node to connect to.
        Routing target = *routing;
        disconnect();

        if (redirects >= 1)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "SQL Server at {} redirected the connection more than once, the last time to {}:{}", getDescription(), target.host, target.port);

        LOG_DEBUG(log, "SQL Server at {} redirected the connection to {}:{}", getDescription(), target.host, target.port);
        host = target.host;
        port = target.port;
    }
}

void Connection::connectTo(const String & host, UInt16 port, const Stopwatch & watch)
{
    {
        std::lock_guard lock(socket_mutex);
        if (cancelled)
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "The connection to SQL Server at {} was cancelled", getDescription());
    }

    /// What is left of the time for the whole connection: the addresses and a redirect share it.
    auto get_remaining_time = [&]
    {
        const Poco::Timespan::TimeDiff remaining
            = parameters.connect_timeout.totalMicroseconds() - static_cast<Poco::Timespan::TimeDiff>(watch.elapsedMicroseconds());
        if (remaining <= 0)
            throw NetException(ErrorCodes::SOCKET_TIMEOUT,
                "Timeout exceeded while connecting to SQL Server at {}:{} ({} seconds)", host, port, parameters.connect_timeout.totalSeconds());
        return Poco::Timespan(remaining);
    };

    const auto addresses = DNSResolver::instance().resolveAddressList(host, port);

    auto throw_if_cancelled = [&]
    {
        std::lock_guard lock(socket_mutex);
        if (cancelled)
            throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "The connection to SQL Server at {} was cancelled", getDescription());
    };

    for (size_t i = 0; i < addresses.size(); ++i)
    {
        const Poco::Timespan timeout = get_remaining_time();

        /// The socket is made known before it is connected, so that `cancel` interrupts the connecting too.
        Poco::Net::StreamSocket new_socket(addresses[i].family());
        {
            std::lock_guard lock(socket_mutex);
            if (cancelled)
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "The connection to SQL Server at {} was cancelled", getDescription());
            socket = new_socket;
            socket_is_open = true;
        }

        try
        {
            new_socket.connect(addresses[i], timeout);
            break;
        }
        catch (const Poco::Exception & e)
        {
            throw_if_cancelled();
            if (i + 1 == addresses.size())
                throw NetException(ErrorCodes::NETWORK_ERROR,
                    "Cannot connect to SQL Server at {}:{} ({}): {}", host, port, addresses[i].toString(), e.displayText());
        }
    }

    throw_if_cancelled();

    socket.setNoDelay(true);
    socket.setKeepAlive(true);
    socket.setReceiveTimeout(parameters.connect_timeout);
    socket.setSendTimeout(parameters.connect_timeout);

    socket_in = std::make_unique<ReadBufferFromPocoSocket>(socket);
    socket_in_with_timeout = assert_cast<ReadBufferFromPocoSocket *>(socket_in.get());
    socket_out = std::make_unique<WriteBufferFromPocoSocket>(socket);

    /// The whole login has to fit into what is left of the timeout of the connection, also if the server
    /// keeps sending something: a timeout of the socket alone limits only the silence.
    socket_in_with_timeout->setHandshakeTimeout(std::max<size_t>(1, static_cast<size_t>(get_remaining_time().totalMilliseconds())));

    in = std::make_unique<MessageReadBuffer>(*this);
    out = std::make_unique<MessageWriteBuffer>(*this, packet_size);

    sendPreLogin();
    const UInt8 server_encryption = receivePreLogin();

    if (server_encryption == PreLoginEncryption::NOT_SUPPORTED)
        throw Exception(ErrorCodes::NETWORK_ERROR,
            "SQL Server at {}:{} does not support encryption, and the login is not sent without it", host, port);

    const bool encrypt_everything = server_encryption == PreLoginEncryption::ON || server_encryption == PreLoginEncryption::REQUIRED;
    if (!encrypt_everything && server_encryption != PreLoginEncryption::OFF)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "SQL Server at {}:{} sent an unknown encryption option {}", host, port, static_cast<UInt32>(server_encryption));

    if (!encrypt_everything && parameters.encryption == EncryptionMode::Mandatory)
        throw Exception(ErrorCodes::NETWORK_ERROR,
            "SQL Server at {}:{} did not agree to encrypt the connection", host, port);

    startTLS(host);
    sendLogin(host);

    /// Without the encryption of everything, only the login request goes through TLS.
    if (!encrypt_everything)
        encryption_is_on = false;

    receiveLoginResponse();

    /// What comes outside of the encrypted channel can be forged by anyone in the path of the network,
    /// and the login would then be sent to the address that they name.
    if (routing && !encrypt_everything)
        throw Exception(ErrorCodes::NETWORK_ERROR,
            "SQL Server at {}:{} redirected the connection to another address. A redirect is followed only "
            "if the whole connection is encrypted, and this server agreed to encrypt only the login "
            "(the setting `encrypt` is 'optional')", host, port);

    if (!routing)
    {
        socket_in_with_timeout->clearHandshakeTimeout();
        socket.setReceiveTimeout(parameters.read_write_timeout);
        socket.setSendTimeout(parameters.read_write_timeout);
        LOG_TRACE(log, "Connected to SQL Server at {}:{}, {}, packet size {}",
            host, port, encrypt_everything ? "encrypted" : "only the login is encrypted", packet_size);
    }
}

void Connection::closeSocket()
{
    std::lock_guard lock(socket_mutex);
    if (socket_is_open)
    {
        socket.close();
        socket_is_open = false;
    }
}

void Connection::disconnect()
{
    if (out)
    {
        out->cancel();
        out.reset();
    }
    in.reset();

    if (socket_out)
    {
        socket_out->cancel();
        socket_out.reset();
    }
    socket_in_with_timeout = nullptr;
    socket_in.reset();

#if USE_SSL
    if (ssl)
    {
        /// Frees the memory buffers of the session too.
        SSL_free(ssl);
        ssl = nullptr;
        tls_read_bio = nullptr;
        tls_write_bio = nullptr;
    }
#endif

    closeSocket();

    state = State::Disconnected;
    encryption_is_on = false;
    packet_size = INITIAL_PACKET_SIZE;
    transaction_descriptor = 0;
    login_acknowledged = false;
    routing.reset();
    database_collation = {};
    columns.clear();
    pending_error.reset();
}

void Connection::ensureConnected()
{
    if (isUsable() && getIdleSeconds() < MAX_IDLE_SECONDS)
        return;

    disconnect();
    connect();
}

void Connection::resetCancellation()
{
    {
        std::lock_guard lock(socket_mutex);
        if (!cancelled)
            return;
    }

    disconnect();

    std::lock_guard lock(socket_mutex);
    cancelled = false;
}

void Connection::cancel()
{
    std::lock_guard lock(socket_mutex);
    cancelled = true;
    if (socket_is_open)
    {
        try
        {
            socket.shutdown();
        }
        catch (const Poco::Exception &) // NOLINT(bugprone-empty-catch)
        {
            /// The socket is not connected anymore: there is nothing to interrupt.
        }
    }
}

void Connection::attachForFuzzing(std::unique_ptr<ReadBuffer> server_in, std::unique_ptr<WriteBuffer> server_out)
{
    disconnect();
    socket_in = std::move(server_in);
    socket_out = std::move(server_out);
    in = std::make_unique<MessageReadBuffer>(*this);
    out = std::make_unique<MessageWriteBuffer>(*this, packet_size);
    state = State::Idle;
}

void Connection::receiveLoginForFuzzing()
{
    checkState(State::Idle, "receive the answer to a login");
    receivePreLogin();
    receiveLoginResponse();
}

bool Connection::isUsable()
{
    if (state != State::Idle)
        return false;

#if USE_SSL
    /// What the server sent after the end of the last response and what is already inside the TLS session.
    if (ssl && (SSL_has_pending(ssl) || BIO_ctrl_pending(tls_read_bio) > 0))
        return false;
#endif

    std::lock_guard lock(socket_mutex);
    if (cancelled || !socket_is_open)
        return false;

    /// An idle connection has nothing to read: readable means that the server has closed it.
    return socket_in->available() == 0 && !socket.poll(Poco::Timespan(0), Poco::Net::Socket::SELECT_READ | Poco::Net::Socket::SELECT_ERROR);
}

void Connection::sendPreLogin()
{
    /// A list of options (identifier, offset, length), then their values.
    constexpr size_t num_options = 5;
    constexpr size_t values_offset = num_options * 5 + 1;

    WriteBufferFromOwnString payload;

    auto write_option = [&](UInt8 option, size_t offset, size_t length)
    {
        writeBinaryLittleEndian(option, payload);
        writeBinaryBigEndian(static_cast<UInt16>(offset), payload);
        writeBinaryBigEndian(static_cast<UInt16>(length), payload);
    };

    write_option(PreLoginOption::VERSION, values_offset, 6);
    write_option(PreLoginOption::ENCRYPTION, values_offset + 6, 1);
    write_option(PreLoginOption::INSTANCE, values_offset + 7, 1);
    write_option(PreLoginOption::THREAD_ID, values_offset + 8, 4);
    write_option(PreLoginOption::MARS, values_offset + 12, 1);
    writeBinaryLittleEndian(PreLoginOption::TERMINATOR, payload);

    /// The version of the client: major, minor, build, sub-build.
    writeBinaryLittleEndian(static_cast<UInt8>(VERSION_MAJOR), payload);
    writeBinaryLittleEndian(static_cast<UInt8>(VERSION_MINOR), payload);
    writeBinaryBigEndian(static_cast<UInt16>(0), payload);
    writeBinaryBigEndian(static_cast<UInt16>(0), payload);

    writeBinaryLittleEndian(
        parameters.encryption == EncryptionMode::Mandatory ? PreLoginEncryption::ON : PreLoginEncryption::OFF, payload);

    /// The name of the instance, empty: the connection is made by the port.
    writeBinaryLittleEndian(static_cast<UInt8>(0), payload);
    /// The identifier of the thread of the client.
    writeBinaryLittleEndian(static_cast<UInt32>(0), payload);
    /// Multiple active result sets are not used.
    writeBinaryLittleEndian(static_cast<UInt8>(0), payload);

    out->startMessage(PacketType::PreLogin);
    out->write(payload.str().data(), payload.str().size());
    out->finishMessage();
}

UInt8 Connection::receivePreLogin()
{
    bool is_last = false;
    String payload;
    while (!is_last)
    {
        payload += in->readPacket(is_last);
        if (payload.size() > MAX_PACKET_SIZE)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "SQL Server at {} sent a too long answer before the login", getDescription());
    }

    for (size_t pos = 0; pos < payload.size(); pos += 5)
    {
        const UInt8 option = static_cast<UInt8>(payload[pos]);
        if (option == PreLoginOption::TERMINATOR)
            break;

        if (pos + 5 > payload.size())
            break;

        const size_t offset = unalignedLoadBigEndian<UInt16>(payload.data() + pos + 1);
        const size_t length = unalignedLoadBigEndian<UInt16>(payload.data() + pos + 3);

        if (option == PreLoginOption::ENCRYPTION)
        {
            if (length != 1 || offset >= payload.size())
                break;
            return static_cast<UInt8>(payload[offset]);
        }
    }

    throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
        "SQL Server at {} did not tell whether it supports encryption. Is it really SQL Server?", getDescription());
}

void Connection::startTLS(const String & host)
{
#if USE_SSL
    SSL_CTX * context = Poco::Net::SSLManager::instance().defaultClientContext()->sslContext();

    ssl = SSL_new(context);
    if (!ssl)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot create a TLS session: {}", getOpenSSLErrors());

    tls_read_bio = BIO_new(BIO_s_mem());
    tls_write_bio = BIO_new(BIO_s_mem());
    if (!tls_read_bio || !tls_write_bio)
    {
        BIO_free(tls_read_bio);
        BIO_free(tls_write_bio);
        tls_read_bio = nullptr;
        tls_write_bio = nullptr;
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot create a buffer for a TLS session: {}", getOpenSSLErrors());
    }

    /// The session owns the buffers from now on.
    SSL_set_bio(ssl, tls_read_bio, tls_write_bio);
    SSL_set_connect_state(ssl);

    /// With this version of the protocol, the handshake is carried inside packets of the protocol,
    /// and SQL Server supports TLS 1.3 only in the other mode ("strict" encryption of TDS 8.0).
    SSL_set_max_proto_version(ssl, TLS1_2_VERSION);

    Poco::Net::IPAddress ip_address;
    const bool host_is_ip_address = Poco::Net::IPAddress::tryParse(host, ip_address);
    if (!host_is_ip_address)
        SSL_set_tlsext_host_name(ssl, host.c_str());

    if (parameters.trust_server_certificate)
    {
        SSL_set_verify(ssl, SSL_VERIFY_NONE, trustingVerifyCallback);
    }
    else
    {
        /// The trusted certificate authorities are those of the client side of the server (`openSSL.client`).
        /// The verification does not depend on the handler of invalid certificates that is configured there.
        SSL_set_verify(ssl, SSL_VERIFY_PEER, verifyCallback);

        const int res = host_is_ip_address
            ? X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl), host.c_str())
            : SSL_set1_host(ssl, host.c_str());
        if (res != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot set the host name {} for the verification of a certificate: {}", host, getOpenSSLErrors());
    }

    ERR_clear_error();

    while (true)
    {
        const int res = SSL_do_handshake(ssl);
        const int error = res == 1 ? SSL_ERROR_NONE : SSL_get_error(ssl, res);

        /// The messages of the handshake go inside packets of the type "pre-login".
        char * data = nullptr;
        const long pending = BIO_get_mem_data(tls_write_bio, &data); // NOLINT(google-runtime-int)
        if (pending > 0)
        {
            out->startMessage(PacketType::PreLogin);
            out->write(data, static_cast<size_t>(pending));
            out->finishMessage();
            BIO_reset(tls_write_bio);
        }

        if (error == SSL_ERROR_NONE)
            break;

        if (error == SSL_ERROR_WANT_READ)
        {
            bool is_last = false;
            const String payload = in->readPacket(is_last);
            if (!payload.empty() && BIO_write(tls_read_bio, payload.data(), static_cast<int>(payload.size())) != static_cast<int>(payload.size()))
                throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot pass data to a TLS session: {}", getOpenSSLErrors());
            continue;
        }

        const long verify_result = SSL_get_verify_result(ssl); // NOLINT(google-runtime-int)
        if (verify_result != X509_V_OK)
            throw Exception(ErrorCodes::OPENSSL_ERROR,
                "Cannot verify the certificate of SQL Server at {}: {}. If the server has a certificate "
                "that is not issued by a trusted certificate authority, either add the authority to the trusted ones "
                "(`openSSL.client` in the configuration of ClickHouse), or use the setting `trust_server_certificate`",
                getDescription(), X509_verify_cert_error_string(verify_result));

        throw Exception(ErrorCodes::OPENSSL_ERROR, "TLS handshake with SQL Server at {} failed: {}", getDescription(), getOpenSSLErrors());
    }

    encryption_is_on = true;
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "Cannot connect to SQL Server at {}: the login requires TLS, and ClickHouse is built without it", host);
#endif
}

size_t Connection::readEncrypted(char * to, size_t size)
{
#if USE_SSL
    while (true)
    {
        ERR_clear_error();
        const int res = SSL_read(ssl, to, static_cast<int>(std::min<size_t>(size, std::numeric_limits<int>::max())));
        if (res > 0)
            return static_cast<size_t>(res);

        const int error = SSL_get_error(ssl, res);
        if (error == SSL_ERROR_WANT_READ)
        {
            /// The session may have something to say, e.g. an alert.
            flushEncryptedOutput();
            socket_out->next();

            if (socket_in->eof())
                throw NetException(ErrorCodes::NETWORK_ERROR, "SQL Server at {} closed the connection", getDescription());

            const int available = static_cast<int>(socket_in->available());
            const int written = BIO_write(tls_read_bio, socket_in->position(), available);
            if (written <= 0)
                throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot pass data to a TLS session: {}", getOpenSSLErrors());
            socket_in->position() += written;
            continue;
        }

        if (error == SSL_ERROR_ZERO_RETURN)
            throw NetException(ErrorCodes::NETWORK_ERROR, "SQL Server at {} closed the TLS session", getDescription());

        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot read from the TLS session with SQL Server at {}: {}", getDescription(), getOpenSSLErrors());
    }
#else
    UNUSED(to, size);
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "ClickHouse is built without TLS");
#endif
}

void Connection::flushEncryptedOutput()
{
#if USE_SSL
    char * data = nullptr;
    const long pending = BIO_get_mem_data(tls_write_bio, &data); // NOLINT(google-runtime-int)
    if (pending > 0)
    {
        socket_out->write(data, static_cast<size_t>(pending));
        BIO_reset(tls_write_bio);
    }
#endif
}

void Connection::transportWrite(const char * data, size_t size)
{
    if (!encryption_is_on)
    {
        socket_out->write(data, size);
        return;
    }

#if USE_SSL
    while (size)
    {
        ERR_clear_error();
        const int res = SSL_write(ssl, data, static_cast<int>(std::min<size_t>(size, std::numeric_limits<int>::max())));
        if (res <= 0)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot write to the TLS session with SQL Server at {}: {}", getDescription(), getOpenSSLErrors());

        data += res;
        size -= static_cast<size_t>(res);
        flushEncryptedOutput();
    }
#endif
}

void Connection::transportFlush()
{
    socket_out->next();
}

void Connection::sendLogin(const String & host)
{
    PaddedPODArray<char> data;
    WriteBufferFromOwnString offsets;

    auto add_string = [&](std::string_view value, bool scramble = false)
    {
        const size_t begin = data.size();
        appendUTF8AsUTF16(value, data, /* throw_on_invalid= */ true);

        /// The password is not encrypted by this: the login request is sent over TLS.
        if (scramble)
            for (size_t i = begin; i < data.size(); ++i)
                data[i] = static_cast<char>((((static_cast<UInt8>(data[i]) << 4) | (static_cast<UInt8>(data[i]) >> 4)) & 0xFF) ^ 0xA5);

        writeBinaryLittleEndian(static_cast<UInt16>(LOGIN_FIXED_PART_SIZE + begin), offsets);
        writeBinaryLittleEndian(static_cast<UInt16>((data.size() - begin) / 2), offsets);
    };

    auto add_empty = [&]
    {
        writeBinaryLittleEndian(static_cast<UInt16>(LOGIN_FIXED_PART_SIZE + data.size()), offsets);
        writeBinaryLittleEndian(static_cast<UInt16>(0), offsets);
    };

    /// These two are for information only: a name that is too long is cut.
    String client_host_name = getFQDNOrHostName();
    client_host_name.resize(getPrefixSizeInUTF16Units(client_host_name, MAX_LOGIN_NAME_LENGTH));

    String server_name = host;
    server_name.resize(getPrefixSizeInUTF16Units(server_name, MAX_LOGIN_NAME_LENGTH));

    add_string(client_host_name);
    add_string(parameters.user);
    add_string(parameters.password, /* scramble= */ true);
    add_string("ClickHouse");   /// The name of the application.
    add_string(server_name);

    /// The extension: an offset to the list of features, which is at the end of the request.
    const size_t extension_offset = data.size();
    writeBinaryLittleEndian(static_cast<UInt16>(LOGIN_FIXED_PART_SIZE + extension_offset), offsets);
    writeBinaryLittleEndian(static_cast<UInt16>(4), offsets);
    data.resize(data.size() + 4);

    add_string("ClickHouse");   /// The name of the client library.
    add_empty();                /// The language: the default of the login.
    add_string(parameters.database);

    /// The identifier of the client, by tradition its MAC address: not sent.
    offsets.write("\0\0\0\0\0\0", 6);

    add_empty();    /// Integrated authentication is not used.
    add_empty();    /// No database file to attach.
    add_empty();    /// No change of the password.
    writeBinaryLittleEndian(static_cast<UInt32>(0), offsets);

    const size_t features_offset = LOGIN_FIXED_PART_SIZE + data.size();
    unalignedStoreLittleEndian<UInt32>(data.data() + extension_offset, static_cast<UInt32>(features_offset));

    /// The client understands the UTF-8 collations of SQL Server 2019.
    data.push_back(static_cast<char>(FEATURE_UTF8_SUPPORT));
    const size_t feature_size_offset = data.size();
    data.resize(data.size() + 4);
    unalignedStoreLittleEndian<UInt32>(data.data() + feature_size_offset, 1);
    data.push_back(static_cast<char>(1));
    data.push_back(static_cast<char>(FEATURE_TERMINATOR));

    out->startMessage(PacketType::Login7);

    writeBinaryLittleEndian(static_cast<UInt32>(LOGIN_FIXED_PART_SIZE + data.size()), *out);
    writeBinaryLittleEndian(TDS_VERSION_7_4, *out);
    writeBinaryLittleEndian(REQUESTED_PACKET_SIZE, *out);
    /// The version of the client program, the identifier of its process and of the connection.
    writeBinaryLittleEndian(static_cast<UInt32>(VERSION_MAJOR), *out);
    writeBinaryLittleEndian(static_cast<UInt32>(0), *out);
    writeBinaryLittleEndian(static_cast<UInt32>(0), *out);

    /// Report the changes of the database and of the language; the database has to exist.
    writeBinaryLittleEndian(static_cast<UInt8>(0xE0), *out);
    /// The language has to exist; set the session options the way the ODBC driver does: ANSI defaults are on
    /// (so identifiers are quoted with double quotes) and the size of large values is not limited.
    writeBinaryLittleEndian(static_cast<UInt8>(0x03), *out);
    /// The default type of SQL.
    writeBinaryLittleEndian(static_cast<UInt8>(0x00), *out);
    /// The server may send collations that the client does not know; the request has the list of features.
    writeBinaryLittleEndian(static_cast<UInt8>(0x18), *out);
    /// The time zone and the locale of the client: not used by the server.
    writeBinaryLittleEndian(static_cast<UInt32>(0), *out);
    writeBinaryLittleEndian(static_cast<UInt32>(0), *out);

    const String & offsets_data = offsets.str();
    if (36 + offsets_data.size() != LOGIN_FIXED_PART_SIZE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of the fixed part of the login request: {}", 36 + offsets_data.size());

    out->write(offsets_data.data(), offsets_data.size());
    out->write(data.data(), data.size());
    out->finishMessage();
}

void Connection::receiveLoginResponse()
{
    state = State::Response;
    in->startMessage();
    pending_error.reset();
    logged_server_messages = 0;

    while (true)
    {
        const Event event = readEvent();
        if (event == Event::Done)
            break;

        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "SQL Server at {} sent a result set in the answer to the login", getDescription());
    }

    if (!login_acknowledged && !routing)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "SQL Server at {} did not acknowledge the login", getDescription());
}

void Connection::beginRequest(PacketType type)
{
    /// If sending fails in the middle, the connection is not usable anymore.
    state = State::Response;
    pending_error.reset();
    columns.clear();
    last_row_count = 0;
    logged_server_messages = 0;
    out->startMessage(type);
}

void Connection::endRequest()
{
    out->finishMessage();
    state = State::Response;
    in->startMessage();
}

void Connection::sendQuery(const String & query)
{
    checkState(State::Idle, "send a query");
    beginRequest(PacketType::SQLBatch);

    /// The headers of the request: the only one is the descriptor of the current transaction.
    writeBinaryLittleEndian(static_cast<UInt32>(22), *out);
    writeBinaryLittleEndian(static_cast<UInt32>(18), *out);
    writeBinaryLittleEndian(static_cast<UInt16>(2), *out);
    writeBinaryLittleEndian(transaction_descriptor, *out);
    writeBinaryLittleEndian(static_cast<UInt32>(1), *out);

    writeUTF16String(query, *out);
    endRequest();
}

ReadBuffer & Connection::getIn()
{
    return *in;
}

Connection::Event Connection::readEvent()
{
    checkState(State::Response, "read a response");

    try
    {
        while (true)
        {
            /// The end of the message is the end of the response.
            if (in->eof())
            {
                state = State::Idle;
                idle_watch.restart();

                if (pending_error)
                {
                    ServerError error = std::move(*pending_error);
                    pending_error.reset();
                    throwServerError(error);
                }
                return Event::Done;
            }

            UInt8 token = 0;
            readBinaryLittleEndian(token, *in);

            switch (token)
            {
                case Token::COLMETADATA:
                    readColumnMetadata();
                    if (!columns.empty())
                        return Event::Metadata;
                    break;

                case Token::ROW:
                case Token::NBC_ROW:
                    /// The caller reads a row by the last description of the columns that it got,
                    /// and it does not get an empty one.
                    if (columns.empty())
                        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                            "SQL Server at {} sent a row without a description of its columns", getDescription());

                    row_has_null_bitmap = token == Token::NBC_ROW;
                    if (row_has_null_bitmap)
                        in->readStrict(reinterpret_cast<char *>(null_bitmap.data()), null_bitmap.size());
                    return Event::Row;

                case Token::DONE:
                case Token::DONE_PROC:
                case Token::DONE_IN_PROC:
                    readDone(token);
                    break;

                case Token::ERROR:
                    readServerMessage(/* is_error= */ true);
                    break;
                case Token::INFO:
                    readServerMessage(/* is_error= */ false);
                    break;

                case Token::ENV_CHANGE:
                    readEnvironmentChange();
                    break;

                case Token::LOGIN_ACK:
                {
                    UInt16 size = 0;
                    readBinaryLittleEndian(size, *in);
                    in->ignore(size);
                    login_acknowledged = true;
                    break;
                }

                case Token::FEATURE_EXT_ACK:
                {
                    while (true)
                    {
                        UInt8 feature = 0;
                        readBinaryLittleEndian(feature, *in);
                        if (feature == FEATURE_TERMINATOR)
                            break;

                        UInt32 size = 0;
                        readBinaryLittleEndian(size, *in);
                        in->ignore(size);
                    }
                    break;
                }

                case Token::ORDER:
                case Token::TABNAME:
                case Token::COLINFO:
                case Token::SSPI:
                {
                    UInt16 size = 0;
                    readBinaryLittleEndian(size, *in);
                    in->ignore(size);
                    break;
                }

                case Token::SESSION_STATE:
                case Token::FED_AUTH_INFO:
                {
                    UInt32 size = 0;
                    readBinaryLittleEndian(size, *in);
                    in->ignore(size);
                    break;
                }

                case Token::RETURN_STATUS:
                    in->ignore(4);
                    break;

                default:
                    throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                        "SQL Server at {} sent the token 0x{:02X}, which is not supported", getDescription(), static_cast<UInt32>(token));
            }
        }
    }
    catch (Exception & e)
    {
        /// An error of high severity is followed by the loss of the connection: tell what it was.
        if (pending_error && e.code() != ErrorCodes::MSSQL_ERROR)
            e.addMessage("(after SQL Server reported the error {}: {})", pending_error->number, pending_error->message);
        throw;
    }
}

void Connection::readColumnMetadata()
{
    UInt16 count = 0;
    readBinaryLittleEndian(count, *in);

    /// A marker of "no metadata".
    if (count == 0xFFFF)
        count = 0;

    if (count > MAX_COLUMNS)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "SQL Server at {} sent a result set with {} columns", getDescription(), count);

    columns.resize(count);
    for (auto & column : columns)
    {
        column.read(*in);
        LOG_TEST(log, "Column {}: {}, flags 0x{:04X}, user type {}, collation 0x{:08X} with the sort order {}",
            column.name, column.type.getName(), column.flags, column.user_type,
            column.type.collation.info, static_cast<UInt32>(column.type.collation.sort_id));
    }

    null_bitmap.resize((static_cast<size_t>(count) + 7) / 8);
}

void Connection::readDone(UInt8)
{
    UInt16 status = 0;
    UInt16 current_command = 0;
    UInt64 row_count = 0;
    readBinaryLittleEndian(status, *in);
    readBinaryLittleEndian(current_command, *in);
    readBinaryLittleEndian(row_count, *in);

    if (status & DoneStatus::COUNT)
        last_row_count = row_count;

    /// A statement may fail without a message about the reason.
    if ((status & (DoneStatus::ERROR | DoneStatus::SERVER_ERROR)) && !pending_error)
    {
        ServerError error;
        error.message = "The statement failed, and SQL Server sent no message about the reason";
        pending_error = std::move(error);
    }
}

void Connection::readServerMessage(bool is_error)
{
    UInt16 size = 0;
    readBinaryLittleEndian(size, *in);

    String body;
    body.resize(size);
    in->readStrict(body.data(), body.size());

    ReadBufferFromMemory buf(body.data(), body.size());

    ServerError error;
    readBinaryLittleEndian(error.number, buf);
    readBinaryLittleEndian(error.state, buf);
    readBinaryLittleEndian(error.severity, buf);

    UInt16 message_length = 0;
    readBinaryLittleEndian(message_length, buf);
    error.message = readUTF16String(buf, message_length);

    UInt8 name_length = 0;
    readBinaryLittleEndian(name_length, buf);
    buf.ignore(static_cast<size_t>(name_length) * 2);

    readBinaryLittleEndian(name_length, buf);
    error.procedure = readUTF16String(buf, name_length);

    readBinaryLittleEndian(error.line, buf);

    /// The first error is the cause, the following ones are usually its consequences.
    if (is_error && !pending_error)
    {
        pending_error = std::move(error);
        return;
    }

    if (logged_server_messages >= MAX_LOGGED_SERVER_MESSAGES)
        return;

    if (is_error)
        LOG_DEBUG(log, "One more error from SQL Server at {}: {}: {}", getDescription(), error.number, truncateForLog(error.message));
    else
        LOG_TRACE(log, "Message from SQL Server at {}: {}: {}", getDescription(), error.number, truncateForLog(error.message));

    ++logged_server_messages;
    if (logged_server_messages == MAX_LOGGED_SERVER_MESSAGES)
        LOG_DEBUG(log, "The following messages of this response of SQL Server at {} are not logged", getDescription());
}

void Connection::throwServerError(const ServerError & error) const
{
    String location;
    if (!error.procedure.empty())
        location = fmt::format(", procedure {}, line {}", error.procedure, error.line);

    throw Exception(ErrorCodes::MSSQL_ERROR, "SQL Server at {} reported the error {} (severity {}, state {}{}): {}",
        getDescription(), error.number, static_cast<UInt32>(error.severity), static_cast<UInt32>(error.state), location, error.message);
}

void Connection::readEnvironmentChange()
{
    UInt16 size = 0;
    readBinaryLittleEndian(size, *in);

    String body;
    body.resize(size);
    in->readStrict(body.data(), body.size());

    if (body.empty())
        return;

    ReadBufferFromMemory buf(body.data(), body.size());

    UInt8 type = 0;
    readBinaryLittleEndian(type, buf);

    switch (type)
    {
        case EnvChange::PACKET_SIZE:
        {
            UInt8 length = 0;
            readBinaryLittleEndian(length, buf);
            const String value = readUTF16String(buf, length);

            UInt64 new_packet_size = 0;
            if (!tryParse(new_packet_size, value) || new_packet_size < MIN_PACKET_SIZE || new_packet_size > MAX_PACKET_SIZE)
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "SQL Server at {} set the invalid packet size {}", getDescription(), value);

            /// Nothing is being sent while a response is read, so the buffer can be replaced.
            if (new_packet_size != packet_size)
            {
                packet_size = new_packet_size;
                out->cancel();
                out = std::make_unique<MessageWriteBuffer>(*this, packet_size);
            }
            break;
        }
        case EnvChange::COLLATION:
        {
            UInt8 length = 0;
            readBinaryLittleEndian(length, buf);
            if (length == 5)
            {
                readBinaryLittleEndian(database_collation.info, buf);
                readBinaryLittleEndian(database_collation.sort_id, buf);
            }
            break;
        }
        case EnvChange::BEGIN_TRANSACTION:
        {
            UInt8 length = 0;
            readBinaryLittleEndian(length, buf);
            if (length != sizeof(transaction_descriptor))
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "SQL Server at {} sent a transaction descriptor of the size {}", getDescription(), static_cast<UInt32>(length));
            readBinaryLittleEndian(transaction_descriptor, buf);
            break;
        }
        case EnvChange::COMMIT_TRANSACTION:
        case EnvChange::ROLLBACK_TRANSACTION:
        case EnvChange::TRANSACTION_ENDED:
            transaction_descriptor = 0;
            break;
        case EnvChange::ROUTING:
        {
            UInt16 value_size = 0;
            UInt8 protocol = 0;
            UInt16 port = 0;
            UInt16 name_length = 0;
            readBinaryLittleEndian(value_size, buf);
            readBinaryLittleEndian(protocol, buf);
            readBinaryLittleEndian(port, buf);
            readBinaryLittleEndian(name_length, buf);
            String name = readUTF16String(buf, name_length);

            /// The only protocol is TCP.
            if (protocol != 0 || port == 0 || name.empty() || name.size() > MAX_HOST_NAME_SIZE || name.contains('\0'))
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "SQL Server at {} sent an invalid redirect", getDescription());

            routing = Routing{.host = std::move(name), .port = port};
            break;
        }
        default:
            break;
    }
}

void Connection::discardResponse()
{
    RowSkipper skipper;
    while (true)
    {
        const Event event = readEvent();
        if (event == Event::Done)
            break;
        if (event == Event::Metadata)
            skipper.reset(columns);
        else
            skipper.skip(*this);
    }
}

void Connection::execute(const String & query)
{
    sendQuery(query);
    discardResponse();
}

ColumnsInfo Connection::describe(const String & query, MutableColumns * first_result)
{
    checkState(State::Idle, "send a query");

    /// A timeout of the socket limits only the silence of the server, and here nobody can interrupt
    /// a server that keeps sending something: limit the whole exchange.
    if (socket_in_with_timeout)
        socket_in_with_timeout->setHandshakeTimeout(static_cast<size_t>(parameters.read_write_timeout.totalMilliseconds()));

    ColumnsInfo res;
    size_t num_result_sets = 0;
    size_t num_rows_of_first_result = 0;

    try
    {
        sendQuery(query);

        RowSkipper skipper;
        while (true)
        {
            const Event event = readEvent();
            if (event == Event::Done)
                break;

            if (event == Event::Metadata)
            {
                /// The rows of the first result set are taken before the next one replaces them.
                if (first_result && num_result_sets == 1)
                    *first_result = std::move(skipper.scratch);

                ++num_result_sets;
                if (num_result_sets == 1)
                    res = columns;
                skipper.reset(columns);
            }
            else if (first_result && num_result_sets == 1)
            {
                /// A result set that describes something has a row for a column, and a result set has a limited number of columns.
                ++num_rows_of_first_result;
                if (num_rows_of_first_result > MAX_COLUMNS)
                    throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                        "SQL Server at {} sent more than {} rows of a description", getDescription(), MAX_COLUMNS);
                skipper.keep(*this);
            }
            else
                skipper.skip(*this);
        }

        if (first_result && num_result_sets == 1)
            *first_result = std::move(skipper.scratch);
    }
    catch (...)
    {
        /// After an error that the server reported, the connection is ready for the next request.
        if (state == State::Idle && socket_in_with_timeout)
            socket_in_with_timeout->clearHandshakeTimeout();
        throw;
    }

    if (socket_in_with_timeout)
        socket_in_with_timeout->clearHandshakeTimeout();
    return res;
}

ColumnsInfo Connection::describeQuery(const String & query)
{
    /// The text of the query is the value of a variable, so that nothing of it is taken for a part of this batch.
    const String batch = "DECLARE @tsql nvarchar(max) = " + toTransactSQLStringExpression(query) + ";\n"
        "EXEC sp_describe_first_result_set @tsql = @tsql;";

    MutableColumns rows;
    const ColumnsInfo description = describe(batch, &rows);

    auto get_column = [&](std::string_view name)
    {
        for (size_t i = 0; i < description.size() && i < rows.size(); ++i)
            if (description[i].name == name)
                return std::cref(*rows[i]);

        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "SQL Server at {} described the result of a query without the column {}", getDescription(), name);
    };

    const IColumn & names = get_column("name");
    const IColumn & nullability = get_column("is_nullable");
    const IColumn & type_ids = get_column("tds_type_id");
    const IColumn & lengths = get_column("tds_length");
    const IColumn & precisions = get_column("precision");
    const IColumn & scales = get_column("scale");
    const IColumn & collation_ids = get_column("tds_collation_id");
    const IColumn & collation_sort_ids = get_column("tds_collation_sort_id");

    if (!typeid_cast<const ColumnString *>(&names))
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "SQL Server at {} described the result of a query with names that are not strings", getDescription());

    ColumnsInfo res;
    res.reserve(names.size());

    for (size_t row = 0; row < names.size(); ++row)
    {
        ColumnInfo column;
        column.name = names.getDataAt(row);
        column.flags = nullability.getInt(row) ? ColumnFlags::NULLABLE : 0;

        Collation collation;
        collation.info = static_cast<UInt32>(collation_ids.getInt(row));
        collation.sort_id = static_cast<UInt8>(collation_sort_ids.getInt(row));

        column.type = TypeInfo::fromDescription(
            type_ids.getInt(row), lengths.getInt(row), precisions.getInt(row), scales.getInt(row), collation);

        res.push_back(std::move(column));
    }

    return res;
}

void Connection::startBulkLoad(const String & insert_bulk_statement, const ColumnsInfo & bulk_columns)
{
    execute(insert_bulk_statement);

    beginRequest(PacketType::BulkLoad);
    state = State::BulkLoad;

    writeBinaryLittleEndian(Token::COLMETADATA, *out);
    writeBinaryLittleEndian(static_cast<UInt16>(bulk_columns.size()), *out);

    for (const auto & column : bulk_columns)
    {
        /// The user type.
        writeBinaryLittleEndian(static_cast<UInt32>(0), *out);
        writeBinaryLittleEndian(column.flags, *out);
        column.type.write(*out);

        PaddedPODArray<char> name;
        appendUTF8AsUTF16(column.name, name, /* throw_on_invalid= */ true);
        if (name.size() / 2 > 255)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of the column {} is too long for SQL Server", backQuote(column.name));

        writeBinaryLittleEndian(static_cast<UInt8>(name.size() / 2), *out);
        out->write(name.data(), name.size());
    }
}

WriteBuffer & Connection::getBulkOut()
{
    checkState(State::BulkLoad, "send rows");
    return *out;
}

UInt64 Connection::finishBulkLoad()
{
    checkState(State::BulkLoad, "finish a bulk load");

    writeBinaryLittleEndian(Token::DONE, *out);
    writeBinaryLittleEndian(static_cast<UInt16>(0), *out);
    writeBinaryLittleEndian(static_cast<UInt16>(0), *out);
    writeBinaryLittleEndian(static_cast<UInt64>(0), *out);

    endRequest();
    discardResponse();
    return last_row_count;
}

}

}
