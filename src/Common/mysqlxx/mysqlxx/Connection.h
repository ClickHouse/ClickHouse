#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <boost/noncopyable.hpp>

#include <Common/VectorWithMemoryTracking.h>

#include <mysqlxx/Exception.h>
#include <mysqlxx/Query.h>
#include <mysqlxx/SSLParams.h>
#include <mysqlxx/Types.h>

/// NOLINTBEGIN(modernize-macro-to-enum)
#define MYSQLXX_DEFAULT_TIMEOUT 60
#define MYSQLXX_DEFAULT_RW_TIMEOUT 1800
/// NOLINTEND(modernize-macro-to-enum)
/// Ignored: the connection is never opened again by itself, because the caller would get a session which it has
/// not prepared. A lost connection is opened again with `connect` by `Pool`.
#define MYSQLXX_DEFAULT_MYSQL_OPT_RECONNECT true


namespace mysqlxx
{

class PacketChannel;
class PacketReader;
class Transport;


/** A connection to a MySQL server: an implementation of the client side of the MySQL protocol.
  *
  * It connects over TCP or a Unix domain socket, encrypts the connection with TLS when the server supports it,
  * authenticates with `mysql_native_password`, `caching_sha2_password` or `sha256_password`, optionally
  * compresses the traffic with zlib, and runs queries with the text protocol, reading the result row by row.
  *
  * Usage:
  *        mysqlxx::Connection connection("Test", "127.0.0.1", "root", "qwerty", 3306);
  *        mysqlxx::UseQueryResult result = connection.query("SELECT 1").use();
  *
  * Or using a socket (it is used only if the server is `localhost` or empty):
  *        mysqlxx::Connection connection("Test", "localhost", "root", "qwerty", 0, "/path/to/socket/file.sock");
  *
  * A connection is used by one thread at a time.
  */
class Connection final : private boost::noncopyable
{
public:
    /// For delayed initialisation
    Connection();

    Connection(
        const char * db,
        const char * server,
        const char * user = nullptr,
        const char * password = nullptr,
        unsigned port = 0,
        const char * socket = "",
        const SSLParams & ssl_params = {},
        unsigned timeout = MYSQLXX_DEFAULT_TIMEOUT,
        unsigned rw_timeout = MYSQLXX_DEFAULT_RW_TIMEOUT,
        bool opt_reconnect = MYSQLXX_DEFAULT_MYSQL_OPT_RECONNECT,
        bool enable_compression = false);

    ~Connection();

    /// Provides delayed initialization or reconnection with other settings.
    /// Throws `ConnectionFailed`. While it runs, the cancellation of the query of the current thread ends the attempt.
    void connect(
        const char * db,
        const char * server,
        const char * user,
        const char * password,
        unsigned port,
        const char * socket,
        const SSLParams & ssl_params = {},
        unsigned timeout = MYSQLXX_DEFAULT_TIMEOUT,
        unsigned rw_timeout = MYSQLXX_DEFAULT_RW_TIMEOUT,
        bool opt_reconnect = MYSQLXX_DEFAULT_MYSQL_OPT_RECONNECT,
        bool enable_compression = false);

    /// If MySQL connection was established.
    [[nodiscard]] bool connected() const;

    /// Disconnect from MySQL.
    void disconnect();

    /// Checks that the connection is alive. Does not reconnect: a lost connection is opened again with `connect`.
    /// Throws `ConnectionLost` if the connection was lost while a transaction was open: the caller must not
    /// go on with the transaction in a new session.
    bool ping();

    /// Creates query. It can be set with query string or later.
    Query query(const std::string & str);

    /// The identifier of the connection on the server, the one that `KILL QUERY` takes.
    [[nodiscard]] uint64_t getConnectionID() const { return connection_id; }

    /// The status flags (`SERVER_STATUS_*`) of the session, as the server reported them last.
    [[nodiscard]] uint16_t getServerStatus() const { return server_status; }

    /// The value of the `AUTO_INCREMENT` column of the last `INSERT`.
    [[nodiscard]] uint64_t getInsertID() const { return insert_id; }

    /// Appends to a message of an error the query it belongs to and the address of the server.
    [[nodiscard]] std::string describeError(const std::string & message, const std::string & query = "") const;

    /// The rest is for `Query` and `UseQueryResult`.

    /// Sends the query and reads the beginning of its result. Throws `Exception` with the error number
    /// of the server or of the client.
    void sendQuery(std::string_view query);

    /// Whether the last query has returned a result set which is not read to its end yet.
    [[nodiscard]] bool hasResult() const { return state == State::ReadingRows; }

    /// The columns of the result set of the last query.
    [[nodiscard]] const DB::VectorWithMemoryTracking<Field> & getFields() const { return fields; }

    /// Reads the next row of the result set. A value is a pointer into the memory of the connection, which is valid
    /// until its next method is called, or null. Returns false if there are no more rows.
    bool fetchRow(DB::VectorWithMemoryTracking<const char *> & values, DB::VectorWithMemoryTracking<size_t> & lengths);

    /// Skips the rows which were not read, so that the connection can run the next query.
    void skipResult() noexcept;

    /** Low-level access to the protocol, for commands which are not queries, such as `COM_REGISTER_SLAVE` and
      * `COM_BINLOG_DUMP_GTID` of the replication protocol.
      *
      * `sendCommand` sends a command packet and does not read the response.
      * `readPacket` reads the next packet of the response and returns its payload, which stays valid until the next
      * operation on the connection. A payload which was split into several packets (16 MiB and more) is returned as a whole.
      * An error packet from the server and a network error are thrown as exceptions (`ConnectionLost` for the latter).
      * The caller knows how many packets the response has: after any packet the connection accepts the next command,
      * so the caller must read the response to its end before it sends another command or a query.
      *
      * The waits of `readPacket` are interrupted when the query of the current thread is cancelled
      * (see `ThreadStatus::isQueryCanceled`), so that a thread which waits for the next event of a stream can be stopped.
      */
    void sendCommand(uint8_t command, std::string_view argument);
    std::string_view readPacket();

    /// Makes all waits of this connection interruptible in the same way, including the ones inside queries.
    /// Without it only connecting, `ping` and `readPacket` are.
    void setInterruptible();

private:
    enum class State : uint8_t
    {
        /// Between commands.
        Ready,
        /// A command is sent and its response is not read yet.
        ReadingResponse,
        /// The rows of a result set are being read.
        ReadingRows,
    };

    struct Parameters
    {
        std::string db;
        std::string server;
        std::string user;
        std::string password;
        unsigned port = 0;
        std::string socket;
        SSLParams ssl_params;
        unsigned connect_timeout = MYSQLXX_DEFAULT_TIMEOUT;
        unsigned rw_timeout = MYSQLXX_DEFAULT_RW_TIMEOUT;
        bool enable_compression = false;
    };

    /// Opens the connection with `parameters`: connects, authenticates, sets the character set and checks `sql_mode`.
    void establish();
    void authenticate(std::string method, std::string scramble);
    [[nodiscard]] std::string makeAuthenticationResponse(std::string_view method, std::string_view scramble) const;

    /// The value of the result of `query` with one row and one column, or nothing if the server has answered with
    /// an error or with something else. An error of the client, like a lost connection, is thrown.
    std::optional<std::string> querySingleValue(std::string_view query);

    /// Generated queries escape string literals with backslashes, so the session must not use `NO_BACKSLASH_ESCAPES`:
    /// with it, a quote escaped as `\'` ends the literal, and the rest of the value is read as SQL. This runs on every
    /// connection, because the mode of a new session can differ from the previous one.
    ///
    /// The mode is read and written back as a plain literal, without an expression, to support servers which speak the
    /// MySQL protocol but are not MySQL, like StarRocks, Doris and Manticore: they reject `SET` with an expression, and
    /// some MySQL-like servers have no system variables at all. Such a server is accepted only if its session does not
    /// use `NO_BACKSLASH_ESCAPES`, as far as the session tells.
    void disableNoBackslashEscapes();

    /// Reads a packet of the opening of a connection. `stage` is what the error says if the connection is lost.
    std::string_view readPacketWhileConnecting(const char * stage);
    /// Reads a packet of a response to a command. Throws if it is an error packet or if the connection is lost.
    std::string_view readResponse();
    void readQueryResponse();
    void readOK(std::string_view packet);
    void readEndOfData(std::string_view packet);
    /// Reads and throws away the results which follow the one that has just ended, if there are any.
    void skipMoreResults();
    [[noreturn]] void throwServerError(std::string_view packet);
    /// The connection cannot be used anymore: the stream is in an unknown state.
    void abandon() noexcept;

    Parameters parameters;

    std::unique_ptr<Transport> transport;
    std::unique_ptr<PacketChannel> channel;

    /// True after a successful `connect` and until `disconnect`, even if the server has closed the connection since.
    bool is_connected = false;
    State state = State::Ready;

    uint64_t connection_id = 0;
    uint16_t server_status = 0;
    uint64_t insert_id = 0;
    DB::VectorWithMemoryTracking<Field> fields;
    /// See `setInterruptible`.
    bool is_interruptible = false;
};


}
