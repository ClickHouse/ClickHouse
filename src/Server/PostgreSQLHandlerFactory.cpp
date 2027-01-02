#include <Server/PostgreSQLHandlerFactory.h>
#include <memory>
#include <Server/PostgreSQLHandler.h>
#include <Core/PostgreSQLProtocol.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/WriteBufferFromFile.h>
#include <Interpreters/Context.h>
#include <Common/Hex.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/StringUtils.h>
#include <base/pathToString.h>
#include <Poco/Util/LayeredConfiguration.h>

#include <algorithm>
#include <filesystem>

#include <openssl/rand.h>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int OPENSSL_ERROR;
}

namespace
{

/// One factory exists per listener, while the connection ID has to be unique across the server:
/// it is what a `CancelRequest` from an unrelated connection resolves to, and it is the query ID
/// of every statement of its connection.
std::atomic<Int32> last_connection_id = 0;

/// The secret of the PostgreSQL mock salts. Like a real user's salt, it must survive restarts and be the same on every
/// server that shares the users: a salt that changes would tell a name without a user from a user.
String loadMockSaltSecret(IServer & server)
{
    static constexpr size_t min_configured_size = 32;
    static constexpr size_t generated_size = 32;

    String secret = server.config().getString("postgresql_mock_salt_secret", "");
    if (!secret.empty())
    {
        if (secret.size() < min_configured_size)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                "The value of `postgresql_mock_salt_secret` must be at least {} characters long, for example the output of `openssl rand -hex 32`",
                min_configured_size);
        return secret;
    }

    const auto file = fs::path(server.context()->getPath()) / "postgresql_mock_salt_secret";
    if (fs::exists(file))
    {
        try
        {
            ReadBufferFromFile in(pathToGenericString(file));
            secret.resize(generated_size * 2 + 2);
            secret.resize(in.read(secret.data(), secret.size()));
        }
        catch (...)
        {
            tryLogCurrentException("PostgreSQLHandlerFactory", fmt::format("Cannot read {}", file.string()));
            secret.clear();
        }

        if (!secret.empty() && secret.back() == '\n')
            secret.pop_back();

        /// Never replace an existing file: a new secret would change the mock salts while the salts of the users stay.
        if (secret.size() != generated_size * 2 || !std::ranges::all_of(secret, isHexDigit))
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "The file {} must contain the secret of the PostgreSQL protocol as {} hexadecimal characters. "
                "Restore it, or delete it to generate a new secret",
                file.string(), generated_size * 2);
        return secret;
    }

    uint8_t key[generated_size];
    if (RAND_bytes(key, sizeof(key)) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "RAND_bytes failed: {}", getOpenSSLErrors());

    secret.resize(sizeof(key) * 2);
    char * pos = secret.data();
    for (uint8_t byte : key)
    {
        writeHexByteUppercase(byte, pos);
        pos += 2;
    }

    const auto tmp_file = fs::path(file.string() + ".tmp");
    fs::remove(tmp_file);
    {
        WriteBufferFromFile out(pathToGenericString(tmp_file), DBMS_DEFAULT_BUFFER_SIZE, -1, {}, 0600);
        out.write(secret.data(), secret.size());
        out.sync();
        out.finalize();
    }
    fs::rename(tmp_file, file);
    return secret;
}

}

PostgreSQLHandlerFactory::PostgreSQLHandlerFactory(
    IServer & server_,
    bool secure_required_,
    const std::string & conf_name_,
    const ProfileEvents::Event & read_event_,
    const ProfileEvents::Event & write_event_,
    std::optional<String> default_session_user_)
    : server(server_)
    , log(getLogger("PostgreSQLHandlerFactory"))
    , read_event(read_event_)
    , write_event(write_event_)
    , conf_name(conf_name_)
    , secure_required(secure_required_)
    , default_session_user(std::move(default_session_user_))
{
    /// A config reload can recreate only some of the listeners, and all of them must send the same salt for a name.
    static const String mock_salt_secret = loadMockSaltSecret(server);

    auth_methods =
    {
        std::make_shared<PostgreSQLProtocol::PGAuthentication::NoPasswordAuth>(),
        std::make_shared<PostgreSQLProtocol::PGAuthentication::ScrambleSHA256Auth>(mock_salt_secret),
    };
}

Poco::Net::TCPServerConnection * PostgreSQLHandlerFactory::createConnectionImpl(const Poco::Net::StreamSocket & socket, TCPServer & tcp_server)
{
    return createHandler(socket, tcp_server, {});
}

Poco::Net::TCPServerConnection * PostgreSQLHandlerFactory::createConnectionImpl(const Poco::Net::StreamSocket & socket, TCPServer & tcp_server, TCPProtocolStackData & stack_data)
{
    return createHandler(socket, tcp_server, stack_data.forwarded_for);
}

Poco::Net::TCPServerConnection * PostgreSQLHandlerFactory::createHandler(const Poco::Net::StreamSocket & socket, TCPServer & tcp_server, const String & forwarded_for)
{
    Int32 connection_id = last_connection_id++;
    LOG_TRACE(log, "PostgreSQL connection. Id: {}. Address: {}", connection_id, socket.peerAddress().toString());

    return new PostgreSQLHandler(socket, conf_name, server, tcp_server, secure_required, connection_id, default_session_user, forwarded_for, auth_methods, read_event, write_event);
}

}
