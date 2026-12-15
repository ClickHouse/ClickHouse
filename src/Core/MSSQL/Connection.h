#pragma once

#include <Core/MSSQL/Types.h>

#include <Common/Logger.h>
#include <Common/Stopwatch.h>

#include <Poco/Net/StreamSocket.h>
#include <Poco/Timespan.h>

#include <functional>
#include <memory>
#include <mutex>
#include <optional>

#include "config.h"

#if USE_SSL
using SSL = struct ssl_st;
using BIO = struct bio_st;
#endif

namespace DB
{

class ReadBuffer;
class WriteBuffer;
class ReadBufferFromPocoSocket;

namespace MSSQL
{

enum class EncryptionMode : UInt8
{
    /// Only the login is encrypted, unless the server requires encryption of everything.
    Optional,
    /// Everything is encrypted; fails if the server does not support encryption.
    Mandatory,
};

struct ConnectionParameters
{
    String host;
    UInt16 port = 1433;
    String database;
    String user;
    String password;

    EncryptionMode encryption = EncryptionMode::Mandatory;
    /// Do not verify the certificate of the server.
    bool trust_server_certificate = false;

    Poco::Timespan connect_timeout{10, 0};
    Poco::Timespan read_write_timeout{300, 0};
};

/// Throws if connecting to the address is not allowed. Called for the configured address
/// and for the address that the server redirects to.
using HostChecker = std::function<void(const String & host, UInt16 port)>;

/** A connection to Microsoft SQL Server or Azure SQL over the Tabular Data Stream protocol, version 7.4.
  *
  * The connection processes one request at a time: a request is sent as a whole message,
  * and its response is a stream of tokens that has to be read to the end before the next request.
  * It is used by one thread at a time, except for `cancel`.
  */
class Connection
{
public:
    Connection(ConnectionParameters parameters_, HostChecker host_checker_);
    ~Connection();

    Connection(const Connection &) = delete;
    Connection & operator=(const Connection &) = delete;

    /// Connects and logs in, unless it is already connected. Follows a redirect of the server (Azure SQL) once.
    /// All of it has to fit into `connect_timeout`: the attempts for every address of the host, the login, the redirect.
    void connect();
    void disconnect();

    /// Connects, unless the connection is ready for a request and was used not long ago. It is separate from taking
    /// the connection out of a pool, so that its user can make it reachable for `cancel` first: connecting may take long.
    void ensureConnected();

    /// For the next user of a connection from a pool: forgets the interruption by `cancel` that was for the previous
    /// user, and closes the connection that it has broken.
    void resetCancellation();

    /// Whether the connection is ready for the next request:
    /// the previous response was read to the end, and the server has not closed the connection in the meantime.
    [[nodiscard]] bool isUsable();

    /// The time when the connection became idle, to drop the connections that the server may have forgotten.
    [[nodiscard]] UInt64 getIdleSeconds() const { return static_cast<UInt64>(idle_watch.elapsedSeconds()); }

    /// Sends a batch of Transact-SQL statements. The response has to be read with `readEvent` until `Event::Done`.
    void sendQuery(const String & query);

    enum class Event : UInt8
    {
        Metadata,   /// A result set begins: `getColumns` describes it.
        Row,        /// A row: its values have to be read with `isNullInRow` and `getIn`.
        Done,       /// The end of the response.
    };

    /// Reads the response up to the next result set, row, or its end.
    /// An error reported by the server is thrown as `MSSQL_ERROR` after the rest of the response is read,
    /// so the connection remains usable.
    Event readEvent();

    [[nodiscard]] const ColumnsInfo & getColumns() const { return columns; }

    /// The default collation of the database of the connection.
    [[nodiscard]] const Collation & getDatabaseCollation() const { return database_collation; }

    /// For a row in the format with a bitmap of `NULL` values: whether the value of the column is omitted.
    [[nodiscard]] bool isNullInRow(size_t column_index) const
    {
        return row_has_null_bitmap && (null_bitmap[column_index / 8] & (1 << (column_index % 8)));
    }

    /// The stream of the response, positioned at the values of the current row.
    ReadBuffer & getIn();

    /// Runs a batch and discards its results.
    void execute(const String & query);

    /// Runs a batch and returns the description of its first result set. The rows are discarded, or, if `first_result`
    /// is given, the rows of the first result set are put there, into columns of the data types that correspond
    /// to the SQL Server types, with a default value in place of a `NULL`.
    /// It is called where a query cannot be cancelled yet, so the whole exchange has to fit into `read_write_timeout`.
    ColumnsInfo describe(const String & query, MutableColumns * first_result = nullptr);

    /// The description of the first result set of a batch of Transact-SQL statements, which is not run for that:
    /// SQL Server finds it with the procedure `sp_describe_first_result_set`. The batch is described as it is,
    /// so it may be anything that returns a result set: a `SELECT` with a common table expression, with `ORDER BY`
    /// or with hints, or a call of a stored procedure.
    ColumnsInfo describeQuery(const String & query);

    /// Runs the `INSERT BULK` statement and begins the stream of rows described by `bulk_columns`.
    /// A row is written into `getBulkOut` as the `ROW` token followed by the values.
    void startBulkLoad(const String & insert_bulk_statement, const ColumnsInfo & bulk_columns);
    WriteBuffer & getBulkOut();
    /// Ends the stream of rows and returns the number of rows that the server has inserted.
    UInt64 finishBulkLoad();

    /// Interrupts the current operation, also the connecting, by closing the connection. Can be called from another thread.
    void cancel();

    /// For fuzzing: the connection reads the bytes from the server from `server_in` and writes the bytes to the server
    /// into `server_out`, without a socket and without encryption, as if the login was done.
    void attachForFuzzing(std::unique_ptr<ReadBuffer> server_in, std::unique_ptr<WriteBuffer> server_out);

    /// For fuzzing: reads the answer to the pre-login request and the answer to the login, as `connect` does.
    void receiveLoginForFuzzing();

    [[nodiscard]] const ConnectionParameters & getParameters() const { return parameters; }
    [[nodiscard]] String getDescription() const;

private:
    class MessageReadBuffer;
    class MessageWriteBuffer;
    friend class MessageReadBuffer;
    friend class MessageWriteBuffer;

    enum class State : UInt8
    {
        Disconnected,
        Idle,
        Response,   /// A response is being read.
        BulkLoad,   /// Rows of a bulk load are being sent.
    };

    struct ServerError
    {
        Int32 number = 0;
        UInt8 state = 0;
        UInt8 severity = 0;
        String message;
        String procedure;
        Int32 line = 0;
    };

    struct Routing
    {
        String host;
        UInt16 port = 0;
    };

    /// `watch` counts the time of the whole `connect`, which `connect_timeout` limits.
    void connectTo(const String & host, UInt16 port, const Stopwatch & watch);
    void sendPreLogin();
    UInt8 receivePreLogin();
    void startTLS(const String & host);
    void sendLogin(const String & host);
    void receiveLoginResponse();

    /// Writes bytes to the server, encrypting them if encryption is on.
    void transportWrite(const char * data, size_t size);
    void transportFlush();
    /// Reads some bytes of a TLS session.
    size_t readEncrypted(char * to, size_t size);
    void flushEncryptedOutput();

    void beginRequest(PacketType type);
    void endRequest();

    void readColumnMetadata();
    void readEnvironmentChange();
    void readServerMessage(bool is_error);
    void readDone(UInt8 token);
    [[noreturn]] void throwServerError(const ServerError & error) const;
    void discardResponse();

    void closeSocket();
    void checkState(State expected, const char * action) const;

    ConnectionParameters parameters;
    HostChecker host_checker;
    LoggerPtr log;

    /// Guards the socket against `cancel` from another thread.
    std::mutex socket_mutex;
    Poco::Net::StreamSocket socket;
    bool socket_is_open = false;
    bool cancelled = false;

    /// The bytes as they go over the network. They are the buffers of the socket, except in a connection for fuzzing.
    std::unique_ptr<ReadBuffer> socket_in;
    std::unique_ptr<WriteBuffer> socket_out;
    /// `socket_in` if it is the buffer of the socket: it limits the time of a whole exchange.
    ReadBufferFromPocoSocket * socket_in_with_timeout = nullptr;

#if USE_SSL
    SSL * ssl = nullptr;
    BIO * tls_read_bio = nullptr;
    BIO * tls_write_bio = nullptr;
#endif
    bool encryption_is_on = false;

    std::unique_ptr<MessageReadBuffer> in;
    std::unique_ptr<MessageWriteBuffer> out;

    State state = State::Disconnected;
    size_t packet_size = INITIAL_PACKET_SIZE;
    UInt64 transaction_descriptor = 0;
    bool login_acknowledged = false;
    std::optional<Routing> routing;
    Collation database_collation;

    ColumnsInfo columns;
    PaddedPODArray<UInt8> null_bitmap;
    bool row_has_null_bitmap = false;

    std::optional<ServerError> pending_error;
    UInt64 last_row_count = 0;
    /// The number of the messages of the server in the current response that went to the log.
    size_t logged_server_messages = 0;

    Stopwatch idle_watch;
};

using ConnectionPtr = std::shared_ptr<Connection>;

}

}
