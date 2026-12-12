#include <Storages/NATS/NATSConnection.h>

#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

#include <cstdlib>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

NATSClient::TLSSettings getTLSSettings(const NATSConfiguration & configuration)
{
    NATSClient::TLSSettings tls;
    tls.secure = configuration.secure;
    tls.ca_file = configuration.ca_file;
    tls.client_cert_file = configuration.client_cert_file;
    tls.client_key_file = configuration.client_key_file;

    /// Use `CLICKHOUSE_NATS_TLS_SECURE=0` to skip the verification of the server certificate.
    const char * value = std::getenv("CLICKHOUSE_NATS_TLS_SECURE"); // NOLINT(concurrency-mt-unsafe) // this is safe on Linux glibc/Musl, but potentially not safe on other platforms
    tls.verify_server = !(value && std::string_view(value) == "0");
    return tls;
}

}

NATSClient::ConnectionSettings NATSConfiguration::getConnectionSettings() const
{
    NATSClient::ConnectionSettings settings;

    /// `nats_url` is one address, validated and rebuilt by `StorageNATS`, so it is not split here: a password may contain a
    /// comma. `nats_server_list` is a comma-separated list (split by `StorageNATS`, as before), so a comma in the
    /// credentials of one of its addresses is written percent-encoded (`%2C`), which `ServerAddress::parse` decodes.
    if (!url.empty())
    {
        settings.servers.push_back(NATSClient::ServerAddress::parse(url));
    }
    else
    {
        for (const auto & server : servers)
            if (!server.empty())
                settings.servers.push_back(NATSClient::ServerAddress::parse(server));
    }
    if (settings.servers.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No NATS server is specified: set `nats_url` or `nats_server_list`");

    if (!username.empty() && !password.empty())
    {
        settings.authentication.user = username;
        settings.authentication.password = password;
    }
    settings.authentication.token = token;
    if (!credentials.empty())
    {
        settings.authentication.credentials = credentials;
    }
    else if (!credential_file.empty())
    {
        ReadBufferFromFile file(credential_file);
        String content;
        readStringUntilEOF(content, file);
        settings.authentication.credentials = SecretString(content);
    }

    settings.tls = getTLSSettings(*this);
    return settings;
}

void validateNATSCertificates(const NATSConfiguration & configuration)
{
    NATSClient::validateTLSSettings(getTLSSettings(configuration));
}

NATSConnection::NATSConnection(const NATSConfiguration & configuration_, LoggerPtr log_)
    : configuration(configuration_)
    , log(std::move(log_))
{
}

NATSConnection::~NATSConnection()
{
    disconnect();
}

String NATSConnection::connectionInfoForLog() const
{
    if (!configuration.url.empty())
        return "url: [hidden]";
    return "cluster: [hidden]";
}

String NATSConnection::lastErrorForLog() const
{
    if (connection && !connection->getError().empty())
        return connection->getError();
    return last_error.empty() ? "none" : last_error;
}

bool NATSConnection::isConnected()
{
    if (!connection)
        return false;
    if (connection->isUsable())
        return true;
    last_error = connection->getError();
    return false;
}

void NATSConnection::connect()
{
    disconnect();
    try
    {
        auto settings = configuration.getConnectionSettings();
        for (const auto & server : discovered_servers)
        {
            auto configured = std::find_if(
                settings.servers.begin(), settings.servers.end(),
                [&](const auto & other) { return other.host == server.host && other.port == server.port; });
            if (configured == settings.servers.end())
            {
                settings.servers.push_back(server);
                continue;
            }
            /// A server discovered through a connection that uses TLS uses it too, also if it is configured without:
            /// a failover must not downgrade the connection to plain text.
            configured->tls = configured->tls || server.tls;
            /// And the credentials it inherited, if the configured address has none of its own.
            if (configured->user.empty() && configured->token.empty())
            {
                configured->user = server.user;
                configured->password = server.password;
                configured->token = server.token;
            }
        }
        connection = std::make_unique<NATSClient::Connection>(settings, log);
        last_error.clear();
    }
    catch (...)
    {
        last_error = getCurrentExceptionMessage(false);
        throw;
    }
}

void NATSConnection::disconnect()
{
    if (!connection)
        return;
    if (!connection->getError().empty())
        last_error = connection->getError();
    rememberDiscoveredServers();
    connection->close();
    connection.reset();
}

void NATSConnection::rememberDiscoveredServers()
{
    const auto & advertised = connection->getDiscoveredServers();
    /// The servers that the last connection advertised replace the earlier ones: a server that left the cluster is not
    /// tried anymore. Without the check, the advertised servers are not used at all.
    if (advertised.empty() || !configuration.check_discovered_server)
    {
        discovered_servers.clear();
        return;
    }

    std::vector<NATSClient::ServerAddress> allowed;
    for (auto server : advertised)
    {
        const String host_and_port = server.host.contains(':')
            ? fmt::format("[{}]:{}", server.host, server.port)
            : fmt::format("{}:{}", server.host, server.port);
        try
        {
            const auto canonical = NATSClient::ServerAddress::parse(configuration.check_discovered_server(host_and_port));
            server.host = canonical.host;
            server.port = canonical.port;
        }
        catch (...) /// Ok: a server that is not allowed is not used, which is logged.
        {
            LOG_WARNING(log, "Not using NATS server {} advertised by the cluster: {}", host_and_port, getCurrentExceptionMessage(false));
            continue;
        }
        allowed.push_back(std::move(server));
    }
    discovered_servers = std::move(allowed);
}

DequeWithMemoryTracking<NATSClient::Message> NATSConnection::takeReceived()
{
    if (!connection)
        return {};
    return connection->takeReceived();
}

NATSClient::Connection & NATSConnection::get()
{
    if (!connection)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no connection to NATS");
    return *connection;
}

void NATSStreamConnection::keepAlive()
{
    std::unique_lock lock(use_mutex, std::try_to_lock);
    if (!lock.owns_lock() || hasFailed())
        return;

    try
    {
        get().processIncoming();
    }
    catch (...)
    {
        /// The connection keeps the error, and the read reports it once it uses the connection again.
        tryLogCurrentException("NATSStreamConnection", "Failed to keep the connection of a streaming read from NATS alive", LogsLevel::debug);
    }
}

}
