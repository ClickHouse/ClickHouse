#pragma once

#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Core/PostgreSQLProtocol.h>
#include <Poco/Net/TCPServerConnection.h>
#include <Server/IServer.h>

#include <Poco/Net/SSLManager.h>
#include <Poco/Net/SecureStreamSocket.h>

namespace CurrentMetrics
{
    extern const Metric PostgreSQLConnection;
}

namespace DB
{
class ReadBufferFromPocoSocket;
class Session;
class TCPServer;

/** PostgreSQL wire protocol implementation.
 * For more info see https://www.postgresql.org/docs/current/protocol.html
 */
class PostgreSQLHandler : public Poco::Net::TCPServerConnection
{
public:
    PostgreSQLHandler(
        const Poco::Net::StreamSocket & socket_,
        const String & prefix_,
        IServer & server_,
        TCPServer & tcp_server_,
        bool secure_required_,
        Int32 connection_id_,
        std::optional<String> default_session_user_,
        const String & forwarded_for_,
        VectorWithMemoryTracking<std::shared_ptr<PostgreSQLProtocol::PGAuthentication::AuthenticationMethod>> & auth_methods_,
        const ProfileEvents::Event & read_event_ = ProfileEvents::end(),
        const ProfileEvents::Event & write_event_ = ProfileEvents::end());

    void run() final;

private:
    LoggerPtr log = getLogger("PostgreSQLHandler");

    std::shared_ptr<Poco::Net::SecureStreamSocket> ss;

    Poco::Net::Context::Params params;
    Poco::Net::Context::Usage usage;
    int disabled_protocols = 0;
    bool extended_verification = false;
    bool prefer_server_ciphers = false;
    const Poco::Util::LayeredConfiguration & config;
    String prefix;

    IServer & server;
    TCPServer & tcp_server;
    std::unique_ptr<Session> session;
    bool secure_required = false;
    Int32 connection_id = 0;
    UInt32 secret_key = 0;
    /// The public random component of the current statement's query ID.
    UInt32 query_id_token = 0;

    /// Emit one `ReadyForQuery` at the next protocol boundary.
    bool need_ready_for_query = false;

    /// If set, overrides the `default_session_user` server setting for this listener.
    std::optional<String> default_session_user;

    /// The client address from the PROXY protocol header, if the endpoint is behind a `proxy1` layer.
    String forwarded_for;

    /// Discard extended-query messages through the next `Sync`.
    bool ignore_until_sync = false;

    /// True between the first Parse/Bind/Describe/Execute/Close of an extended-query
    /// cycle and the `Sync`, or the simple `Query`, that ends it. Outside such a cycle
    /// no `Sync` is coming.
    bool in_extended_query_cycle = false;

    std::shared_ptr<ReadBufferFromPocoSocket> in;
    std::shared_ptr<WriteBuffer> out;
    std::shared_ptr<PostgreSQLProtocol::Messaging::MessageTransport> message_transport;

    ProfileEvents::Event read_event;
    ProfileEvents::Event write_event;

    PostgreSQLProtocol::PGAuthentication::AuthenticationManager authentication_manager;
    PostgreSQLProtocol::PostgresPreparedStatements::PreparedStatemetsManager prepared_statements_manager;

    CurrentMetrics::Increment metric_increment{CurrentMetrics::PostgreSQLConnection};

    void changeIO(Poco::Net::StreamSocket & socket);

    bool startup();

    /// The address to authenticate the client with: the forwarded one under `auth_use_forwarded_address`, as in `TCPHandler`.
    Poco::Net::SocketAddress getClientAddress();

    void establishSecureConnection(Int32 & payload_size, Int32 & info);

    void makeSecureConnectionSSL();

    /// The socket the client currently talks through: the TLS wrapper after the TLS upgrade, the plain socket
    /// otherwise. A liveness check must use it to recognize a TLS `close_notify` as a disconnect.
    Poco::Net::StreamSocket & activeSocket();

    void sendParameterStatusData(PostgreSQLProtocol::Messaging::StartupMessage & start_up_message);

    void cancelRequest();

    /// The query id the current statement runs under, which a cancel request resolves to.
    [[nodiscard]] String currentQueryId() const;
    static String queryIdFor(Int32 connection_id_, UInt32 query_id_token_);

    /// Give the statement that is about to run its own query id, and point cancellation at it.
    void assignStatementQueryId(ContextMutablePtr query_context);

    std::unique_ptr<PostgreSQLProtocol::Messaging::StartupMessage> receiveStartupMessage(int payload_size);

    void processQuery();

    bool processPrepareStatement(const String & query);
    bool processExecute(const String & query, ContextMutablePtr query_context);
    bool processDeallocate(const String & query);
    /// Handles the commands that change only the state of this connection and are not ClickHouse SQL.
    bool processSessionCommand(const String & query);
    enum class CopyQueryResult : uint8_t
    {
        NotCopy,
        Success,
        ErrorHandled,
    };
    CopyQueryResult processCopyQuery(const String & query);
    bool copy_protocol_error = false;

    /// After an error has been reported in the middle of `COPY ... FROM STDIN`, consumes and discards
    /// the copy-subprotocol frames the client keeps sending until it terminates the copy with
    /// `CopyDone` or `CopyFail`, as PostgreSQL does, so that the connection stays usable.
    /// `pending_frame_bytes` is the unread remainder of the frame the copy was abandoned in, if any: it
    /// is payload and is skipped before the next message header is looked for.
    void discardRemainingCopyInFrames(size_t pending_frame_bytes);

    void processParseQuery();
    void processDescribeQuery();
    void processBindQuery();
    void processExecuteQuery();
    void processCloseQuery();
    void processSyncQuery();

    /// Reports a failed statement to the client with `ErrorResponse`. Must be called from within a
    /// `catch` block: a failed write to the client (for example, it went away in the middle of the
    /// result) cancels `out`, and nothing can be written into a canceled buffer any more. There is
    /// nobody to deliver `ErrorResponse` to in that case, so the exception being handled is
    /// rethrown to tear the connection down instead.
    void sendErrorResponseOrRethrow(const Exception & e);

    void recoverFromRejectedMessage();

    UInt64 executeQueryWithTracking(
        String && sql_query,
        ContextMutablePtr query_context,
        PostgreSQLProtocol::Messaging::CommandComplete::Command command);

    /// Transaction-control statements (BEGIN [READ ONLY], START TRANSACTION, COMMIT, ROLLBACK, ...) that
    /// ClickHouse does not implement but that libpq/pqxx clients send around every statement. They are
    /// acknowledged without execution so that such clients (including ClickHouse's own `postgresql` table
    /// function/engine pointed at another ClickHouse instance) can talk to the PostgreSQL wire protocol.
    static bool isTransactionControlQuery(const String & query);
    static Int32 parseNumberColumns(const std::vector<char> & output);

    /// Lazily creates the emulated `pg_catalog` views on the first statement of the connection, then, before
    /// any statement that may read them, assigns stable OIDs to databases and tables that appeared since
    /// (see `refreshCatalogOids`).
    void prepareSystemTables(ContextMutablePtr query_context, const String & query);
    void initializeSystemTables(ContextMutablePtr query_context);
    void refreshCatalogOids(ContextMutablePtr query_context);
    bool should_init_system_tables = true;
};

}
