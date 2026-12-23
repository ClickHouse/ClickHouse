#pragma once

#include <Storages/ObjectStorage/HDFS/Client/ClientConfig.h>
#include <Storages/ObjectStorage/HDFS/Client/Protocol.h>
#include <Common/Exception.h>
#include <Common/Logger.h>

#include <Poco/Net/IPAddress.h>

#include <functional>
#include <memory>
#include <mutex>


namespace DB
{
class ReadBuffer;
}

namespace DB::HDFS
{

/// An error that an HDFS server returned: the Java class of the exception and its message.
class RemoteException : public Exception
{
public:
    RemoteException(const String & class_name_, const String & server_message, const String & context);

    const String & getClassName() const { return class_name; }
    /// Compares the class name without the package, for example `is("StandbyException")`.
    [[nodiscard]] bool is(std::string_view simple_name) const;

    RemoteException * clone() const override { return new RemoteException(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

private:
    const char * name() const noexcept override { return "DB::HDFS::RemoteException"; }
    const char * className() const noexcept override { return "DB::HDFS::RemoteException"; }

    String class_name;
};

/// The server cannot be reached, or the connection broke in the middle of a call,
/// so the result of the call is unknown. Another namenode of a nameservice may be tried.
class ConnectionException : public Exception
{
public:
    explicit ConnectionException(const String & message);

    ConnectionException * clone() const override { return new ConnectionException(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

private:
    const char * name() const noexcept override { return "DB::HDFS::ConnectionException"; }
    const char * className() const noexcept override { return "DB::HDFS::ConnectionException"; }
};

/// A response of Hadoop IPC: `RpcResponseHeaderProto` of `RpcHeader.proto` and the serialized response of the method.
struct RPCResponse
{
    Int32 call_id = 0;
    bool error = false;
    bool fatal = false;
    String exception_class;
    String error_message;
    String body;
};

/// Reads the frame of a response: its size (4 bytes, big endian) and the frame itself, of at most 128 MiB.
/// `server_address` is for the error messages.
String readRPCResponseFrame(ReadBuffer & in, const String & server_address);
/// Parses a frame that `readRPCResponseFrame` returned. Throws `INCORRECT_DATA` if it is malformed.
RPCResponse parseRPCResponseFrame(std::string_view frame);

/// How the client authenticates to the servers.
struct Credentials
{
    /// The effective user: the user from the URI or of the process with the simple authentication,
    /// or the Kerberos principal.
    String user;
    bool use_kerberos = false;
    /// The Kerberos principal of the client, or empty for the default one of the ticket cache.
    String kerberos_principal;
    String kerberos_ticket_cache_path;
    /// Whether `kerberos_ticket_cache_path` is the keytab login cache of `kerberos_principal`, which `createHDFSClient`
    /// set. A path from the configuration never names such a cache.
    bool kerberos_ticket_cache_is_login = false;
    /// Obtains a new Kerberos ticket, after the server refused the current one. Can be empty.
    std::function<void()> refresh_kerberos_ticket;
};

/// The ids of the calls are unique in the process: the namenode keeps the results of the calls that are not idempotent
/// by the id of the client and the id of the call (the retry cache), and returns the result for a retry with the same ids
/// instead of executing the call again.
Int32 nextRPCCallId();

/// Returns the full name of the principal of the credentials in the Kerberos ticket cache, for example `user@REALM`.
/// `principal` can be empty for the default credentials of the cache.
String getKerberosPrincipalFromCache(const String & principal, const String & ticket_cache_path, bool is_login_cache = false);

/// A client of Hadoop IPC to one server for one protocol, for example `ClientNamenodeProtocol` of a namenode.
/// https://cwiki.apache.org/confluence/display/HADOOP2/HadoopRpc
///
/// A call is synchronous and takes a connection for its duration: an idle one from the pool or a new one,
/// so the calls of different threads go in parallel. A connection is returned to the pool only after
/// a call that completed, successfully or with an error of the server. Thread-safe.
///
/// The authentication is either simple (the user name is sent) or SASL: `GSSAPI` with Kerberos, or
/// `DIGEST-MD5` with a token, for `ClientDatanodeProtocol` with a block access token.
/// Only the `auth` quality of protection is supported: the connections are neither signed nor encrypted.
class RPCClient
{
public:
    RPCClient(
        String host_,
        UInt16 port_,
        String protocol_,
        Credentials credentials_,
        std::shared_ptr<const ClientSettings> settings_,
        std::optional<Token> token_ = {},
        size_t connect_attempts_ = 0);
    ~RPCClient();

    /// Calls a method and returns its serialized response.
    /// Throws `RemoteException` if the server returned an error, and `ConnectionException` if it cannot be reached
    /// or the connection broke. A broken call of an `idempotent` method is repeated once on a new connection.
    /// The retries of a call have the same `call_id` (a new one by default) and increasing `retry_count`.
    String call(const String & method, std::string_view request, bool idempotent, std::optional<Int32> call_id = {}, Int32 retry_count = 0);

    const String & getHost() const { return host; }
    UInt16 getPort() const { return port; }
    [[nodiscard]] String getAddress() const;

    /// Called after a connection becomes idle, so its owner can close it later with `closeIdleConnections`.
    /// Set before the first call.
    void setOnIdleConnection(std::function<void()> callback) { on_idle_connection = std::move(callback); }
    /// Closes the connections that were not used for `rpc.client.max.idle`. Returns whether idle connections remain.
    bool closeIdleConnections();
    /// The configured Kerberos principal of the server at `server_address`.
    [[nodiscard]] String getExpectedServerPrincipal(const Poco::Net::IPAddress & server_address) const;

private:
    class Connection;
    using ConnectionPtr = std::unique_ptr<Connection>;

    ConnectionPtr acquire();
    ConnectionPtr connect();
    void release(ConnectionPtr connection);

    const String host;
    const UInt16 port;
    const String protocol;
    const Credentials credentials;
    const std::shared_ptr<const ClientSettings> settings;
    const std::optional<Token> token;
    /// `rpc.client.connect.retry` by default.
    const size_t connect_attempts;
    LoggerPtr log;

    std::mutex mutex;
    VectorWithMemoryTracking<ConnectionPtr> idle_connections;
    std::function<void()> on_idle_connection;
};

using RPCClientPtr = std::shared_ptr<RPCClient>;

}
