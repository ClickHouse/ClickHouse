#pragma once

#include <Common/Logger.h>
#include <Common/SecretString.h>
#include <Storages/NATS/NATSClient.h>
#include <base/types.h>

#include <functional>
#include <memory>
#include <mutex>

namespace DB
{

struct NATSConfiguration
{
    String url;
    std::vector<String> servers;

    String username;
    SecretString password;
    SecretString token;
    String credential_file;
    SecretString credentials;
    String ca_file;
    String client_cert_file;
    String client_key_file;

    UInt64 max_connect_tries{};
    int reconnect_wait{};

    bool secure{};

    /// Checks an address (`host:port`) of a server that the cluster advertised, and returns it in the canonical form.
    /// Throws if it is not allowed. Without it, the advertised servers are not used.
    std::function<String(const String &)> check_discovered_server;

    /// The settings of the client. A credentials file is read here, so it is read again on every connect.
    [[nodiscard]] NATSClient::ConnectionSettings getConnectionSettings() const;
};

/// Loads the TLS material, which reports a file that cannot be read or parsed without opening a connection.
void validateNATSCertificates(const NATSConfiguration & configuration);

/// A connection to NATS, which `connect` establishes again once it is lost.
/// Not thread-safe: a connection is used by one thread at a time.
class NATSConnection
{
public:
    NATSConnection(const NATSConfiguration & configuration_, LoggerPtr log_);
    ~NATSConnection();

    /// Whether there is a connection, nothing has failed and the server has not closed it. Reads what is already there.
    bool isConnected();

    /// Whether there is no connection or something has failed already. Does not touch the socket.
    [[nodiscard]] bool hasFailed() const { return !connection || !connection->getError().empty(); }

    /// Connects, closing the previous connection first. Throws `CANNOT_CONNECT_NATS`.
    void connect();

    void disconnect();

    /// The current connection. Requires a successful `connect` before.
    NATSClient::Connection & get();

    /// The messages that the connection has received but not returned yet, also after it failed.
    DequeWithMemoryTracking<NATSClient::Message> takeReceived();

    [[nodiscard]] int getReconnectWait() const { return configuration.reconnect_wait; }
    [[nodiscard]] UInt64 getMaxConnectTries() const { return configuration.max_connect_tries; }

    /// The addresses can contain credentials, so they are not shown.
    [[nodiscard]] String connectionInfoForLog() const;

    /// Why the connection was lost or could not be established, e.g. `Authorization Violation`.
    [[nodiscard]] String lastErrorForLog() const;

private:
    /// Keeps the servers that the cluster advertised to the current connection, if they are allowed.
    void rememberDiscoveredServers();

    const NATSConfiguration configuration;
    LoggerPtr log;
    std::unique_ptr<NATSClient::Connection> connection;
    String last_error;
    /// The other servers of the cluster, which `connect` tries after the configured ones: when the configured servers are
    /// down, the cluster is still reachable through them, as with the previous client.
    std::vector<NATSClient::ServerAddress> discovered_servers;
};

using NATSConnectionPtr = std::shared_ptr<NATSConnection>;

/// The connection of a streaming read (`NATSStreamSource`). The table services it in the background with `keepAlive`
/// while the read does not use it (e.g. the downstream is slow, so the read is not asked for the next block for a while):
/// the client answers `PING` of the server only inside its calls, and the server closes a connection after unanswered `PING`s.
class NATSStreamConnection : public NATSConnection
{
public:
    using NATSConnection::NATSConnection;

    /// Held while the read uses the connection.
    std::mutex use_mutex;

    /// Does not wait: a connection that is in use, not connected yet, or failed already is skipped.
    void keepAlive();
};

using NATSStreamConnectionPtr = std::shared_ptr<NATSStreamConnection>;

}
