#include <mysqlxx/Connection.h>

#include <mysqlxx/Authentication.h>
#include <mysqlxx/PacketChannel.h>
#include <mysqlxx/PacketReader.h>
#include <mysqlxx/Protocol.h>
#include <mysqlxx/Transport.h>

#include <Common/config_version.h>
#include <base/scope_guard.h>

#include <fmt/format.h>

#include <algorithm>
#include <cctype>
#include <optional>
#include <ranges>
#include <unistd.h>


namespace mysqlxx
{

namespace
{

/// An error which the server has answered with, unlike an error of the client itself, such as a lost connection.
/// It is shown under the name of `Exception`: the class only lets the client tell the two kinds apart.
struct ErrorFromServer : public Exception
{
    ErrorFromServer(const std::string & msg, int code) : Exception(msg, code) {}

    [[nodiscard]] ErrorFromServer * clone() const override { return new ErrorFromServer(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)
};

std::string toUpper(std::string value)
{
    std::ranges::transform(value, value.begin(), [](unsigned char c) { return std::toupper(c); });
    return value;
}

/// The largest packet the client agrees to read before the server has authenticated it:
/// the handshake and the messages of the authentication are short.
constexpr size_t max_packet_size_while_connecting = 1024 * 1024;

/// The largest number of columns of a result set the client agrees to read.
/// MySQL and MariaDB limit a table to 4096 columns, a result set can be somewhat wider.
constexpr uint64_t max_fields = 65535;

const char * ifNotNull(const char * s)
{
    return s ? s : "";
}

void writeInteger(std::string & out, uint64_t value, size_t size)
{
    for (size_t i = 0; i < size; ++i)
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xFF));
}

void writeLengthEncodedInteger(std::string & out, uint64_t value)
{
    if (value < 0xFB)
    {
        writeInteger(out, value, 1);
    }
    else if (value <= 0xFFFF)
    {
        out.push_back(static_cast<char>(0xFC));
        writeInteger(out, value, 2);
    }
    else if (value <= 0xFFFFFF)
    {
        out.push_back(static_cast<char>(0xFD));
        writeInteger(out, value, 3);
    }
    else
    {
        out.push_back(static_cast<char>(0xFE));
        writeInteger(out, value, 8);
    }
}

void writeLengthEncodedString(std::string & out, std::string_view value)
{
    writeLengthEncodedInteger(out, value.size());
    out += value;
}

void writeNullTerminatedString(std::string & out, std::string_view value)
{
    out += value;
    out.push_back('\0');
}

uint8_t marker(std::string_view packet)
{
    if (packet.empty())
        PacketReader::throwMalformed();
    return static_cast<uint8_t>(packet[0]);
}

/// The end of the columns or of the rows of a result set. A row can start with the same byte:
/// then it is a string of at least 2^24 bytes, so the packet is much longer.
bool isEndOfData(std::string_view packet)
{
    return marker(packet) == PacketMarker::END_OF_DATA && packet.size() < 9;
}

/// The scramble is followed by a zero byte, which is not a part of it.
std::string toScramble(std::string_view data)
{
    return std::string(data.substr(0, std::min(data.size(), Authentication::SCRAMBLE_LENGTH)));
}

/// The server certificate is not checked against the name of a server on the same machine,
/// like in the client libraries of MySQL and MariaDB.
bool isLocalAddress(const std::string & host)
{
    return host == "127.0.0.1" || host == "::1";
}

/// What the client tells the server about itself. It is shown in `performance_schema.session_connect_attrs`.
std::string makeConnectionAttributes(const std::string & server)
{
    std::string attributes;
    auto add = [&](std::string_view name, std::string_view value)
    {
        writeLengthEncodedString(attributes, name);
        writeLengthEncodedString(attributes, value);
    };

    add("_client_name", "ClickHouse");
    add("_client_version", VERSION_STRING);
    add("_pid", std::to_string(getpid()));
    add("_server_host", server);

    std::string res;
    writeLengthEncodedString(res, attributes);
    return res;
}

}


Connection::Connection()
    : transport(std::make_unique<Transport>())
    , channel(std::make_unique<PacketChannel>(*transport))
{
}

Connection::Connection(
    const char * db,
    const char * server,
    const char * user,
    const char * password,
    unsigned port,
    const char * socket,
    const SSLParams & ssl_params,
    unsigned timeout,
    unsigned rw_timeout,
    bool opt_reconnect,
    bool enable_compression)
    : Connection()
{
    connect(db, server, user, password, port, socket, ssl_params, timeout, rw_timeout, opt_reconnect, enable_compression);
}

Connection::~Connection()
{
    disconnect();
}

void Connection::connect(
    const char * db,
    const char * server,
    const char * user,
    const char * password,
    unsigned port,
    const char * socket,
    const SSLParams & ssl_params,
    unsigned timeout,
    unsigned rw_timeout,
    bool /* opt_reconnect */,
    bool enable_compression)
{
    if (is_connected)
        disconnect();

    parameters.db = ifNotNull(db);
    parameters.server = ifNotNull(server);
    parameters.user = ifNotNull(user);
    parameters.password = ifNotNull(password);
    parameters.port = port;
    parameters.socket = ifNotNull(socket);
    parameters.ssl_params = ssl_params;
    parameters.connect_timeout = timeout;
    parameters.rw_timeout = rw_timeout;
    parameters.enable_compression = enable_compression;

    /// The key can also come in one PEM together with the certificate, given as `ssl_cert` / `ssl_cert_pem`.
    if (!ssl_params.key_passphrase.empty() && ssl_params.key_path.empty() && ssl_params.key_pem.empty()
        && ssl_params.cert_path.empty() && ssl_params.cert_pem.empty())
        throw ConnectionFailed("ssl_key_passphrase is set but no client key was given", 0);

    transport->setCancellable(true);
    SCOPE_EXIT(transport->setCancellable(false));

    try
    {
        establish();
    }
    catch (const Exception & e)
    {
<<<<<<< HEAD
        unsigned protocol = MYSQL_PROTOCOL_TCP;
        if (mysql_options(driver.get(), MYSQL_OPT_PROTOCOL, &protocol))
            throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));
    }

    /// ClickHouse writes string literals for MySQL with backslash escapes (dictionary lookups, the pushdown of the `MySQL`
    /// engine and table function). With `NO_BACKSLASH_ESCAPES` a backslash is a plain character, so a value could end its
    /// literal and be read as SQL. The init command turns the mode off in every session: the driver runs it on connect and
    /// again when it reconnects by itself, also if the first session did not have the mode. It changes nothing when the mode
    /// is off. If it fails, connecting fails. The `@@` form is what the MySQL interface of ClickHouse accepts and ignores.
    static constexpr auto disable_no_backslash_escapes
        = "SET @@SESSION.sql_mode = TRIM(BOTH ',' FROM REPLACE(CONCAT(',', @@SESSION.sql_mode, ','), ',NO_BACKSLASH_ESCAPES,', ','))";
    if (mysql_options(driver.get(), MYSQL_INIT_COMMAND, disable_no_backslash_escapes))
        throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));

    {
        ScopedCancellationAwareIoWait io_wait_guard(driver.get());

        if (!mysql_real_connect(driver.get(), server, user, password, db, port, ifNotEmpty(socket), driver->client_flag))
            throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));

        /// Sets UTF-8 as default encoding. See https://mariadb.com/kb/en/mysql_set_character_set/
        if (mysql_set_character_set(driver.get(), "utf8mb4"))
            throw ConnectionFailed(errorMessage(driver.get()), mysql_errno(driver.get()));
=======
        abandon();
        throw ConnectionFailed(describeError(e.message()), e.code());
>>>>>>> upstream
    }

    /// The server reports the mode in every response.
    if (driver->server_status & SERVER_STATUS_NO_BACKSLASH_ESCAPES)
        throw ConnectionFailed("Cannot turn off NO_BACKSLASH_ESCAPES in sql_mode of the MySQL session", 0);

    is_connected = true;
}

bool Connection::connected() const
{
    return is_connected;
}

void Connection::disconnect()
{
    if (!is_connected)
        return;

    /// Tell the server that the client is leaving, so that it does not count the connection as aborted.
    if (transport->isOpen() && state == State::Ready)
    {
        try
        {
            channel->startCommand();
            const char command = static_cast<char>(Command::Quit);
            channel->writePacket({&command, 1});
            channel->flush();
        }
        catch (...) /// NOLINT(bugprone-empty-catch) Ok: the connection is closed anyway.
        {
        }
    }

    abandon();
    server_status = 0;
    is_connected = false;
}

void Connection::abandon() noexcept
{
    transport->close();
    state = State::Ready;
    /// Whether a transaction was open is remembered: `ping` tells it to the caller, who would otherwise connect anew
    /// and go on with the rest of the transaction outside of it.
    server_status &= ServerStatus::IN_TRANS;
}

std::string Connection::describeError(const std::string & message, const std::string & query) const
{
    return fmt::format(
        "{}{} ({}:{})", message, query.empty() ? "" : " while executing query: '" + query + "'", parameters.server, parameters.port);
}

std::string_view Connection::readPacketWhileConnecting(const char * stage)
{
    try
    {
        return channel->readPacket();
    }
    catch (const TransportError & e)
    {
        if (e.code() == CR_SSL_CONNECTION_ERROR)
            throw;
        throw Exception(
            fmt::format("Lost connection to server at '{}', system error: {} ({})", stage, e.system_error, e.message()), CR_SERVER_LOST);
    }
}

void Connection::throwServerError(std::string_view packet)
{
    PacketReader reader(packet);
    reader.skip(1);
    const int code = reader.readUInt16();
    /// The SQLSTATE is absent in the errors which the server sends before the handshake.
    if (!reader.empty() && reader.peek() == '#')
        reader.skip(std::min<size_t>(reader.available(), 6));
    throw ErrorFromServer(std::string(reader.readRest()), code);
}

void Connection::readOK(std::string_view packet)
{
    PacketReader reader(packet);
    reader.skip(1);
    reader.readLengthEncodedInteger(); /// The number of affected rows.
    insert_id = reader.readLengthEncodedInteger();
    server_status = reader.readUInt16();
}

void Connection::readEndOfData(std::string_view packet)
{
    PacketReader reader(packet);
    reader.skip(1);
    /// Servers older than 4.1 send the marker alone.
    if (reader.available() >= 4)
    {
        reader.skip(2); /// The number of warnings.
        server_status = reader.readUInt16();
    }
}

std::string Connection::makeAuthenticationResponse(std::string_view method, std::string_view scramble) const
{
    if (method == Authentication::CACHING_SHA2_PASSWORD)
        return Authentication::scrambleCachingSHA2Password(parameters.password, scramble);

    if (method == Authentication::SHA256_PASSWORD)
    {
        /// The password itself is sent over an encrypted connection.
        if (transport->isEncrypted())
            return parameters.password + '\0';
        if (parameters.password.empty())
            return {};
        /// Otherwise it is encrypted with the public key of the server: ask for it.
        return std::string(1, '\x01');
    }

    return Authentication::scrambleNativePassword(parameters.password, scramble);
}

void Connection::authenticate(std::string method, std::string scramble)
{
    static constexpr auto stage = "reading authorization packet";

    /// `caching_sha2_password` sends the password itself if nobody can read it on the way.
    const bool is_secure = transport->isEncrypted() || transport->isUnixSocket();

    while (true)
    {
        std::string_view packet = readPacketWhileConnecting(stage);

        switch (marker(packet))
        {
            case PacketMarker::ERROR:
                throwServerError(packet);

            case PacketMarker::OK:
                readOK(packet);
                return;

            case PacketMarker::END_OF_DATA:
            {
                /// The account uses another authentication method than the one the handshake was answered with.
                if (packet.size() == 1)
                    throw Exception(
                        "Authentication plugin 'mysql_old_password' is not supported", CR_AUTH_PLUGIN_CANNOT_LOAD);

                PacketReader reader(packet);
                reader.skip(1);
                method = reader.readNullTerminatedString();
                scramble = toScramble(reader.readRest());

                if (!Authentication::isSupported(method))
                    throw Exception(
                        fmt::format("Authentication plugin '{}' is not supported", method), CR_AUTH_PLUGIN_CANNOT_LOAD);

                channel->writePacket(makeAuthenticationResponse(method, scramble));
                channel->flush();
                break;
            }

            case PacketMarker::AUTH_MORE_DATA:
            {
                const std::string_view data = packet.substr(1);

                if (method == Authentication::CACHING_SHA2_PASSWORD)
                {
                    /// The server has the password in its cache and has checked the scramble against it.
                    if (data == std::string_view("\x03", 1))
                        break;

                    /// It does not, so it needs the password itself.
                    if (data != std::string_view("\x04", 1))
                        throw Exception("Error in server handshake", CR_SERVER_HANDSHAKE_ERR);

                    if (is_secure)
                    {
                        channel->writePacket(parameters.password, std::string_view("\0", 1));
                    }
                    else
                    {
                        channel->writePacket(std::string_view("\x02", 1));
                        channel->flush();

                        packet = readPacketWhileConnecting(stage);
                        if (marker(packet) == PacketMarker::ERROR)
                            throwServerError(packet);
                        if (marker(packet) != PacketMarker::AUTH_MORE_DATA)
                            throw Exception("Couldn't read RSA public key from server", CR_AUTH_PLUGIN_ERR);

                        channel->writePacket(Authentication::encryptPassword(parameters.password, scramble, packet.substr(1)));
                    }
                    channel->flush();
                }
                else if (method == Authentication::SHA256_PASSWORD)
                {
                    /// The public key which was asked for.
                    channel->writePacket(Authentication::encryptPassword(parameters.password, scramble, data));
                    channel->flush();
                }
                else
                    throw Exception("Error in server handshake", CR_SERVER_HANDSHAKE_ERR);
                break;
            }

            default:
                throw Exception("Error in server handshake", CR_SERVER_HANDSHAKE_ERR);
        }
    }
}

void Connection::establish()
{
    abandon();
    channel->resetState();
    fields.clear();
    insert_id = 0;

    if (parameters.port > 65535)
        throw Exception(fmt::format("Invalid port {}", parameters.port), CR_CONNECTION_ERROR);

    /// Until the server has accepted the client, the timeout of the connection applies to every wait,
    /// and nothing it sends needs much memory.
    transport->setTimeout(parameters.connect_timeout);
    channel->setMaxPacketSize(max_packet_size_while_connecting);

    const std::string host = parameters.server.empty() ? "localhost" : parameters.server;

    /// Like in the client libraries of MySQL and MariaDB, the socket is for a server on the same machine.
    const bool use_socket = !parameters.socket.empty() && host == "localhost";
    if (use_socket)
        transport->connectUnixSocket(parameters.socket);
    else
        transport->connectTCP(host, static_cast<uint16_t>(parameters.port));

    /// The server starts with a handshake packet, or with an error if it does not accept the client at all.
    std::string_view packet = readPacketWhileConnecting("handshake: reading initial communication packet");
    if (marker(packet) == PacketMarker::ERROR)
        throwServerError(packet);

    PacketReader reader(packet);
    const uint8_t protocol_version = reader.readUInt8();
    if (protocol_version != 10)
        throw Exception(
            fmt::format("Protocol mismatch. Server Version = {} Client Version = 10", protocol_version), CR_VERSION_ERROR);

    reader.readNullTerminatedString(); /// The version of the server.
    connection_id = reader.readUInt32();
    std::string scramble(reader.readBytes(8));
    reader.skip(1);
    uint32_t server_capabilities = reader.readUInt16();

    std::string method(Authentication::NATIVE_PASSWORD);
    if (!reader.empty())
    {
        reader.skip(1); /// The character set of the server.
        server_status = reader.readUInt16();
        server_capabilities |= static_cast<uint32_t>(reader.readUInt16()) << 16;
        const uint8_t scramble_length = reader.readUInt8();
        reader.skip(10);

        if (server_capabilities & Capability::SECURE_CONNECTION)
        {
            const size_t rest_length = std::max<size_t>(13, scramble_length > 8 ? scramble_length - 8 : 0);
            scramble += reader.readBytes(std::min(rest_length, reader.available()));
        }
        if (server_capabilities & Capability::PLUGIN_AUTH)
            method = reader.readNullTerminatedString();
    }
    scramble = toScramble(scramble);

    if (!(server_capabilities & Capability::PROTOCOL_41) || !(server_capabilities & Capability::SECURE_CONNECTION))
        throw Exception("The server is too old: it does not support the protocol of MySQL 4.1", CR_VERSION_ERROR);

    uint32_t capabilities = Capability::LONG_PASSWORD
        | Capability::LONG_FLAG
        | Capability::PROTOCOL_41
        | Capability::TRANSACTIONS
        | Capability::SECURE_CONNECTION
        | Capability::MULTI_RESULTS
        | Capability::PLUGIN_AUTH
        | Capability::PLUGIN_AUTH_LENENC_CLIENT_DATA
        | Capability::CONNECT_ATTRS
        | Capability::SSL;
    if (!parameters.db.empty())
        capabilities |= Capability::CONNECT_WITH_DB;
    if (parameters.enable_compression)
        capabilities |= Capability::COMPRESS;
    capabilities &= server_capabilities;

    /// The connection is encrypted whenever the server can do that. If the client was given a certificate
    /// authority or a certificate of its own, a server which cannot is not the one it was meant to talk to.
    if (!(capabilities & Capability::SSL) && !parameters.ssl_params.empty())
        throw Exception("TLS/SSL error: SSL is required, but the server does not support it", CR_SSL_CONNECTION_ERROR);

    std::string response;
    writeInteger(response, capabilities, 4);
    writeInteger(response, PacketChannel::MAX_ALLOWED_PACKET, 4);
    writeInteger(response, HANDSHAKE_COLLATION_UTF8MB4, 1);
    response.append(23, '\0');

    if (capabilities & Capability::SSL)
    {
        /// The beginning of the response, sent in the clear, asks the server to switch to TLS.
        channel->writePacket(response);
        try
        {
            channel->flush();
        }
        catch (const TransportError & e)
        {
            throw Exception(
                fmt::format(
                    "Lost connection to server at 'sending connection information to server', system error: {} ({})",
                    e.system_error, e.message()),
                CR_SERVER_LOST);
        }

        transport->startTLS(parameters.ssl_params, use_socket ? "" : host, !use_socket && !isLocalAddress(host));
    }

    /// The method the server has suggested may be unknown to the client. The server then asks to switch
    /// to the method of the account, whatever the answer is.
    if (!Authentication::isSupported(method))
        method = Authentication::NATIVE_PASSWORD;

    writeNullTerminatedString(response, parameters.user);

    const std::string authentication_response = makeAuthenticationResponse(method, scramble);
    if (capabilities & Capability::PLUGIN_AUTH_LENENC_CLIENT_DATA)
    {
        writeLengthEncodedString(response, authentication_response);
    }
    else
    {
        writeInteger(response, authentication_response.size(), 1);
        response += authentication_response;
    }

    if (capabilities & Capability::CONNECT_WITH_DB)
        writeNullTerminatedString(response, parameters.db);
    if (capabilities & Capability::PLUGIN_AUTH)
        writeNullTerminatedString(response, method);
    if (capabilities & Capability::CONNECT_ATTRS)
        response += makeConnectionAttributes(host);

    channel->writePacket(response);
    try
    {
        channel->flush();
    }
    catch (const TransportError & e)
    {
        if (e.code() == CR_SSL_CONNECTION_ERROR)
            throw;
        throw Exception(
            fmt::format(
                "Lost connection to server at 'sending authentication information', system error: {} ({})", e.system_error, e.message()),
            CR_SERVER_LOST);
    }

    authenticate(std::move(method), std::move(scramble));

    if (capabilities & Capability::COMPRESS)
        channel->enableCompression();

    /// The server has accepted the client: from now on a wait is as long as a query can be, and so is a packet.
    transport->setTimeout(parameters.rw_timeout);
    channel->setMaxPacketSize(PacketChannel::MAX_ALLOWED_PACKET);

    /// Some servers (proxies, mostly) do not take the database in the handshake.
    if (!parameters.db.empty() && !(capabilities & Capability::CONNECT_WITH_DB))
    {
        sendCommand(static_cast<uint8_t>(Command::InitDB), parameters.db);
        readOK(readResponse());
        state = State::Ready;
    }

    /// The names and the values of the columns are in UTF-8, whatever the defaults of the server are.
    sendQuery("SET NAMES utf8mb4");
    skipResult();

    disableNoBackslashEscapes();
}

std::optional<std::string> Connection::querySingleValue(std::string_view query)
{
    try
    {
        sendQuery(query);
    }
    catch (const ErrorFromServer &)
    {
        return {};
    }

    if (!hasResult())
        return {};

    /// The rows are read one by one, so a large answer is not kept in memory. What is left of it is of no interest.
    SCOPE_EXIT(skipResult());

    if (fields.size() != 1)
        return {};

    DB::VectorWithMemoryTracking<const char *> values;
    DB::VectorWithMemoryTracking<size_t> lengths;
    try
    {
        if (!fetchRow(values, lengths))
            return {};

        std::string value = values[0] ? std::string(values[0], lengths[0]) : std::string();
        if (fetchRow(values, lengths))
            return {};
        return value;
    }
    catch (const ErrorFromServer &)
    {
        return {};
    }
}

void Connection::disableNoBackslashEscapes()
{
    static constexpr std::string_view no_backslash_escapes = "NO_BACKSLASH_ESCAPES";
    const std::string error_message = "Cannot turn off NO_BACKSLASH_ESCAPES in sql_mode of the MySQL session";
    const auto reports_no_backslash_escapes = [&] { return (server_status & ServerStatus::NO_BACKSLASH_ESCAPES) != 0; };

    std::optional<std::string> mode = querySingleValue("SELECT @@sql_mode");
    if (!mode)
    {
        if (reports_no_backslash_escapes())
            throw Exception(error_message + ": cannot read sql_mode");
        return;
    }

    mode = toUpper(*mode);
    if (!mode->contains(no_backslash_escapes) && !reports_no_backslash_escapes())
        return;

    /// Only names of modes can be written into the literal as they are.
    if (!std::ranges::all_of(*mode, [](unsigned char c) { return std::isalnum(c) || c == '_' || c == ','; }))
        throw Exception(error_message + ": unexpected sql_mode '" + *mode + "'");

    std::string new_mode;
    for (auto name : *mode | std::views::split(','))
    {
        std::string_view name_view(name.begin(), name.end());
        if (name_view.empty() || name_view == no_backslash_escapes)
            continue;
        if (!new_mode.empty())
            new_mode += ',';
        new_mode += name_view;
    }

    try
    {
        sendQuery("SET sql_mode = '" + new_mode + "'");
        skipResult();
    }
    catch (const Exception & e)
    {
        throw Exception(error_message + ": " + e.message(), e.code());
    }

    std::optional<std::string> new_session_mode = querySingleValue("SELECT @@sql_mode");
    if (!new_session_mode || toUpper(*new_session_mode).contains(no_backslash_escapes) || reports_no_backslash_escapes())
        throw Exception(error_message);
}

void Connection::sendCommand(uint8_t command, std::string_view argument)
{
    /// The connection is not opened again by itself: the caller would get a session which it has not prepared,
    /// in the middle of a transaction, for example. A lost connection is opened again with `connect`,
    /// by `Pool` when the ping before its use fails.
    if (!transport->isOpen())
        throw Exception("Server has gone away", CR_SERVER_GONE_ERROR);

    if (state != State::Ready)
        throw Exception("Commands out of sync; you can't run this command now", CR_COMMANDS_OUT_OF_SYNC);

    const char command_byte = static_cast<char>(command);
    try
    {
        channel->startCommand();
        channel->writePacket({&command_byte, 1}, argument);
        channel->flush();
    }
    catch (const TransportError &)
    {
        abandon();
        throw Exception("Server has gone away", CR_SERVER_GONE_ERROR);
    }
    catch (...)
    {
        /// A part of the command could have been sent.
        abandon();
        throw;
    }

    state = State::ReadingResponse;
}

std::string_view Connection::readResponse()
{
    std::string_view packet;
    try
    {
        packet = channel->readPacket();
    }
    catch (const TransportError & e)
    {
        abandon();
        if (e.code() == CR_SSL_CONNECTION_ERROR)
            throw;
        throw Exception(fmt::format("Lost connection to server during query ({})", e.message()), CR_SERVER_LOST);
    }
    catch (...)
    {
        abandon();
        throw;
    }

    if (marker(packet) == PacketMarker::ERROR)
    {
        /// The error ends the response.
        state = State::Ready;
        server_status &= ~ServerStatus::MORE_RESULTS_EXISTS;
        throwServerError(packet);
    }

    return packet;
}

void Connection::readQueryResponse()
{
    fields.clear();

    try
    {
        std::string_view packet = readResponse();

        if (marker(packet) == PacketMarker::OK)
        {
            readOK(packet);
            state = State::Ready;
            return;
        }

        /// `LOAD DATA LOCAL INFILE`: the server asks for the contents of a file of the client. ClickHouse never sends
        /// such a query, and it does not tell the server that it can answer such a request.
        if (marker(packet) == PacketMarker::LOCAL_INFILE)
            throw Exception("The server has requested a local file, which is not supported", CR_NOT_IMPLEMENTED);

        PacketReader header(packet);
        const uint64_t num_fields = header.readLengthEncodedInteger();
        if (!num_fields || num_fields > max_fields)
            PacketReader::throwMalformed();

        fields.reserve(num_fields);
        for (uint64_t i = 0; i < num_fields; ++i)
        {
            PacketReader reader(readResponse());
            reader.readLengthEncodedString(); /// The catalog: always "def".
            reader.readLengthEncodedString(); /// The database.
            reader.readLengthEncodedString(); /// The alias of the table.
            reader.readLengthEncodedString(); /// The table.

            Field & field = fields.emplace_back();
            field.name = reader.readLengthEncodedString();
            reader.readLengthEncodedString(); /// The name of the column in the table.
            reader.readLengthEncodedInteger(); /// The length of the fields below.
            field.charset = reader.readUInt16();
            field.length = reader.readUInt32();
            field.type = static_cast<FieldType>(reader.readUInt8());
            field.flags = reader.readUInt16();
            field.decimals = reader.readUInt8();
        }

        packet = readResponse();
        if (!isEndOfData(packet))
            PacketReader::throwMalformed();
    }
    catch (...)
    {
        /// An error which the server has sent ends the response and leaves the connection usable.
        /// After anything else the rest of the response is unknown.
        if (state == State::ReadingResponse)
            abandon();
        throw;
    }

    state = State::ReadingRows;
}

void Connection::sendQuery(std::string_view query)
{
    sendCommand(static_cast<uint8_t>(Command::Query), query);
    readQueryResponse();

    /// A statement without a result set can be followed by more results as well: `CALL` of a procedure, for example.
    if (state == State::Ready)
        skipMoreResults();
}

bool Connection::fetchRow(DB::VectorWithMemoryTracking<const char *> & values, DB::VectorWithMemoryTracking<size_t> & lengths)
{
    if (state != State::ReadingRows)
        return false;

    const std::string_view packet = readResponse();

    if (isEndOfData(packet))
    {
        readEndOfData(packet);
        state = State::Ready;
        skipMoreResults();
        return false;
    }

    const size_t num_fields = fields.size();
    values.resize(num_fields);
    lengths.resize(num_fields);

    try
    {
        PacketReader reader(packet);
        for (size_t i = 0; i < num_fields; ++i)
        {
            const auto value = reader.readNullableLengthEncodedString();
            values[i] = value ? value->data() : nullptr;
            lengths[i] = value ? value->size() : 0;
        }
    }
    catch (...)
    {
        abandon();
        throw;
    }

    return true;
}

void Connection::skipMoreResults()
{
    while (state == State::Ready && (server_status & ServerStatus::MORE_RESULTS_EXISTS))
    {
        server_status &= ~ServerStatus::MORE_RESULTS_EXISTS;
        state = State::ReadingResponse;
        readQueryResponse();

        while (state == State::ReadingRows)
        {
            const std::string_view packet = readResponse();
            if (isEndOfData(packet))
            {
                readEndOfData(packet);
                state = State::Ready;
            }
        }
    }
}

void Connection::skipResult() noexcept
{
    try
    {
        while (state == State::ReadingRows)
        {
            const std::string_view packet = readResponse();
            if (isEndOfData(packet))
            {
                readEndOfData(packet);
                state = State::Ready;
            }
        }
        skipMoreResults();
    }
    catch (...)
    {
        /// Ok: the result is being dropped, so its errors are of no interest. An error which the server has sent
        /// ends the result as well. After anything else the stream cannot be trusted.
        if (state != State::Ready)
            abandon();
    }
}

bool Connection::ping()
{
    if (!is_connected)
        return false;

    /// A ping can wait for the network like a connect.
    transport->setCancellable(true);
    SCOPE_EXIT(transport->setCancellable(false));

    const bool in_transaction = (server_status & ServerStatus::IN_TRANS) != 0;

    try
    {
        sendCommand(static_cast<uint8_t>(Command::Ping), {});
        readOK(readResponse());
        state = State::Ready;
        return true;
    }
    catch (const Exception & e)
    {
        /// An error of the server has ended the response. Otherwise it will not come.
        if (state == State::ReadingResponse)
            abandon();

        /// The caller answers a failed ping by connecting anew. The rest of the transaction would then run
        /// in another session, outside of the transaction, every statement committed by itself.
        if (in_transaction)
        {
            abandon();
            server_status = 0;
            throw ConnectionLost(
                describeError("The connection was lost in the middle of a transaction: " + e.message()), CR_SERVER_GONE_ERROR);
        }

        return false;
    }
}

Query Connection::query(const std::string & str)
{
    return Query(this, str);
}

}
