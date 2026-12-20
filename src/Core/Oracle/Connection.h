#pragma once

#include "config.h"

#include <Core/Oracle/Protocol.h>
#include <Common/Logger_fwd.h>
#include <Common/WakeupFd.h>
#include <Common/Stopwatch.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <base/types.h>

#include <Poco/Net/StreamSocket.h>
#include <Poco/Timespan.h>

#if USE_SSL
#include <Poco/Net/Context.h>
#endif

#include <boost/noncopyable.hpp>

#include <atomic>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

namespace DB
{

class ReadBufferFromPocoSocket;

/** A client of the Oracle Database: the Oracle Net protocol (TNS transport and TTC presentation layer)
  * over TCP or TLS, without the Oracle client libraries.
  *
  * Supported: Oracle Database 12.1 and newer, password authentication with the 11g and 12c verifiers,
  * queries with array fetch, statements with array binds, cancellation of a running call.
  * Not supported: Native Network Encryption and Data Integrity, Kerberos and other external authentication,
  * wallets, object types, PL/SQL.
  */
namespace Oracle
{

struct ConnectionSettings
{
    String host;
    UInt16 port = DEFAULT_PORT;
    String service_name;
    String user;
    String password;

    /// TLS (the `TCPS` protocol of Oracle Net).
    bool secure = false;
    bool verify_certificate = true;
    /// Certificates of the authorities in the PEM format to verify the server with, instead of the system ones.
    String ca_certificates_pem;
#if USE_SSL
    /// Created from the settings above by `prepareTLSContext`, to be shared by the connections of a pool.
    Poco::Net::Context::Ptr tls_context;
#endif

    Poco::Timespan connect_timeout{10, 0};
    Poco::Timespan read_write_timeout{300, 0};

    /// Called with the address of every server the client is going to connect to: the configured one
    /// and the ones the listener redirects to. Throws if the address is not allowed.
    std::function<void(const String & host, UInt16 port)> check_address;
};

/// The description of a column of a query result.
struct ColumnInfo
{
    String name;

    /// The type of the column (`TypeNum`), and the type its values are sent in. They differ for
    /// the large object types, which the client asks to send as `LONG` or `LONG RAW` values.
    UInt8 type = 0;
    UInt8 fetch_type = 0;

    UInt8 charset_form = 0;
    Int8 precision = 0;
    Int8 scale = 0;
    UInt32 buffer_size = 0;
    UInt32 max_size = 0;
    bool nullable = true;
    bool is_json = false;
};

using ColumnInfos = VectorWithMemoryTracking<ColumnInfo>;

/// Creates the TLS context of the settings if they ask for TLS. Throws if ClickHouse is built without TLS support.
void prepareTLSContext(ConnectionSettings & settings);

/// The name of a type for messages.
String getTypeName(UInt8 type);

/// Receives the rows of a result, value by value.
class IRowReceiver
{
public:
    virtual ~IRowReceiver() = default;

    /// A value in the encoding of the wire protocol (see `Values.h`). It is valid only during the call.
    virtual void onValue(size_t column, std::string_view value) = 0;
    virtual void onNull(size_t column) = 0;

    /// The value is the same as in the previous row of the result (which may have been received in a previous call of `fetch`).
    virtual void onRepeatedValue(size_t column) = 0;

    virtual void onRowEnd() = 0;
};

/// The values of a bind variable for all the rows of an array execution.
struct BindColumn
{
    UInt8 type = 0;
    UInt8 charset_form = 0;

    /// The maximum size of a value in bytes.
    UInt32 buffer_size = 0;

    /// The values in the encoding of the wire protocol, one after another; `offsets[i]` is the end of the value `i`.
    /// A `NULL` is an empty value.
    StringWithMemoryTracking data;
    VectorWithMemoryTracking<UInt64> offsets;
    VectorWithMemoryTracking<UInt8> nulls;
};


/// Sends and receives the packets of the transport layer.
class Transport : private boost::noncopyable
{
public:
    struct Packet
    {
        UInt8 type = 0;
        UInt8 flags = 0;
        std::string_view payload;
    };

    Transport(const ConnectionSettings & settings_, LoggerPtr log_);

    /// For fuzzing: the bytes from the server are read from `in_`, and the bytes to the server are written to `out_`,
    /// without a socket. `connect` only checks the address, and the packets of the next server come from the same stream.
    Transport(const ConnectionSettings & settings_, LoggerPtr log_, std::unique_ptr<ReadBuffer> in_, std::unique_ptr<WriteBuffer> out_);

    ~Transport();

    /// Opens a connection to the address, closing the current one if any.
    void connect(const String & host, UInt16 port);

    /// Performs the TLS handshake again on the same TCP connection: the listener has handed
    /// the connection over to another process.
    void renegotiateTLS();

    /// The server has accepted the connection: the packets have a 4-byte length from now on.
    void setAccepted(UInt32 sdu_);
    [[nodiscard]] UInt32 getSDU() const { return sdu; }
    [[nodiscard]] bool isSecure() const { return secure; }

    void sendPacket(UInt8 type, UInt8 flags, std::string_view payload);
    void sendMarker(UInt8 marker_type);

    /// Receives the next packet, except the control packets, which are processed here.
    /// The payload is valid until the next call.
    Packet receivePacket();

    /// Asks to interrupt the current call of the server. Can be called from another thread.
    /// The request is sent by the thread that waits for the response.
    void requestCancel();
    [[nodiscard]] bool isCancelRequested() const { return cancel_requested.load(std::memory_order_relaxed); }

    /// Whether the session is established: a cancel request is not sent before that.
    void setSessionEstablished();

    /// The timeouts of the socket limit only the silence of the server. A deadline limits a whole exchange,
    /// also if the server keeps sending something. It is in effect until it is cleared.
    /// The description of the exchange is a string literal.
    void setDeadline(Poco::Timespan timeout, std::string_view what);
    void clearDeadline();

    /// Whether the connection is alive and has no unread data.
    [[nodiscard]] bool isIdle() const;

    [[nodiscard]] const String & getPeerDescription() const { return peer_description; }

private:
    void startTLS();
    void createBuffers();
    void setSocketTimeouts();
    void waitForData();

    /// Throws if the deadline has passed.
    [[nodiscard]] UInt64 getMillisecondsUntilDeadline() const;

    struct Deadline
    {
        Poco::Timespan timeout;
        Stopwatch watch;
        std::string_view what;
    };
    void readExact(char * to, size_t size);

    const ConnectionSettings & settings;
    LoggerPtr log;

    String current_host;
    String peer_description;
    std::unique_ptr<Poco::Net::StreamSocket> socket;
    std::unique_ptr<ReadBuffer> in;
    std::unique_ptr<WriteBuffer> out;
    /// `in` if it is the buffer of the socket: it watches the deadline inside the TLS layer.
    ReadBufferFromPocoSocket * socket_in = nullptr;
    /// The buffers are given to the constructor, and there is no socket.
    bool is_attached = false;
    bool secure = false;

    bool accepted = false;
    UInt32 sdu = SDU_INITIAL;
    bool session_established = false;
    std::optional<Deadline> deadline;

    StringWithMemoryTracking packet_payload;

    /// Wakes up the thread waiting for a response when a cancel is requested.
    WakeupFd wakeup;
    std::atomic<bool> cancel_requested{false};
    bool cancel_sent = false;
};


/** Reads the payload of the `DATA` packets of a response as a continuous stream.
  *
  * The server may interrupt a response with a marker packet: when a call fails after a part of its result
  * is sent, or when the client asks to cancel the call. The rest of the response is discarded then, and
  * the server sends an error message after a reset. The buffer reports such an interruption as the end
  * of the data, so that the reader of the response stops wherever it is.
  */
class PacketReadBuffer : public ReadBuffer
{
public:
    explicit PacketReadBuffer(Transport & transport_);

    /// Forgets the rest of the current packet and the interruption.
    void reset();

    [[nodiscard]] bool isInterrupted() const { return interrupted; }

    /// The type of the marker packet that has interrupted the response.
    [[nodiscard]] UInt8 getLastMarkerType() const { return last_marker_type; }

    /// After a reset the server may repeat the markers before it continues with the data.
    void skipMarkersBeforeNextPacket();

private:
    bool nextImpl() override;

    Transport & transport;
    bool interrupted = false;
    UInt8 last_marker_type = 0;
    bool skip_markers = false;
};


/// Writes a request as a sequence of `DATA` packets of at most the size of the session data unit.
class PacketWriteBuffer : public WriteBuffer
{
public:
    explicit PacketWriteBuffer(Transport & transport_);

    /// Sends the rest of the request.
    void finishRequest();

    /// Discards a request that was not sent completely.
    void reset();

private:
    void nextImpl() override;
    void sendPacket();

    Transport & transport;
    StringWithMemoryTracking memory;
};


class Connection : private boost::noncopyable
{
public:
    /// Connects and authenticates.
    explicit Connection(const ConnectionSettings & settings_);

    /// For fuzzing: the connection reads the bytes from the server from `server_in` and writes the bytes to the server
    /// into `server_out`, without a socket and without TLS. It follows the redirects in the same stream and negotiates
    /// the protocol and the data types, but it does not authenticate, because the server has to prove that it knows
    /// the password: the session begins right after the negotiation.
    Connection(const ConnectionSettings & settings_, std::unique_ptr<ReadBuffer> server_in, std::unique_ptr<WriteBuffer> server_out);

    ~Connection();

    /// Describes the result of a query without executing it.
    ColumnInfos describe(const String & query);

    /// Executes a query and returns the description of its result. The rows are then read with `fetch`.
    /// Only one query can be open at a time.
    ColumnInfos executeQuery(const String & query);

    /// Reads up to `max_rows` rows. Returns false if there are no more rows; the query is closed then.
    bool fetch(IRowReceiver & receiver, UInt32 max_rows);

    /// Closes the open query, if any, without reading the rest of its rows.
    void closeQuery();

    /// Executes a statement that returns no rows.
    void execute(const String & statement);

    /// Executes a statement once for every row of the bind variables. Returns the number of affected rows.
    UInt64 executeBatch(const String & statement, std::span<const BindColumn> binds, UInt32 num_rows);

    void commit();

    /// Asks the server to interrupt the current call. Can be called from another thread. The interrupted call
    /// throws `QUERY_WAS_CANCELLED`, and the connection is not reusable after that.
    void cancel();

    /// Whether the connection can be used for another query: it is alive, no call has failed in the middle,
    /// no query is open and no transaction is in progress.
    [[nodiscard]] bool isReusable() const;

    /// Makes the connection not reusable. The server rolls back the transaction when the connection is closed.
    void invalidate() { broken = true; }

    [[nodiscard]] const String & getServerVersion() const { return server_version; }
    [[nodiscard]] UInt32 getMaxStringSize() const { return max_string_size; }
    [[nodiscard]] UInt16 getNationalCharset() const { return server_national_charset; }
    [[nodiscard]] bool supportsBoolean() const { return field_version >= FieldVersion::V23_1; }

private:
    struct ServerError
    {
        UInt32 code = 0;
        UInt16 cursor_id = 0;
        Int32 position = 0;
        UInt64 row_count = 0;
        String message;
    };

    struct CallOptions;
    class ResponseParser;

    /// Checks the settings and sets the capabilities that the client announces.
    void initialize();
    void connect();
    void sendConnectPacket(const String & connect_data, UInt8 packet_flags);
    void negotiateProtocol();
    void negotiateDataTypes();
    void authenticate();
    void initializeSession();

    void writeFunctionHeader(UInt8 function_code);
    void writeExecute(const CallOptions & options);
    void writeColumnMetadata(UInt8 type, UInt8 charset_form, UInt32 buffer_size);
    void writeBindRow(std::span<const BindColumn> binds, size_t row);
    void simpleCall(UInt8 function_code);

    /// Receives the response to a request. `parser` is called for the messages specific to the request.
    void receiveResponse(ResponseParser & parser);
    void resetAfterMarker();
    [[noreturn]] void throwServerError(const ServerError & error, std::string_view context) const;

    void closeCursorLater(UInt16 cursor_id);
    [[nodiscard]] bool isLongBind(const BindColumn & bind) const;

    ConnectionSettings settings;
    LoggerPtr log;

    Transport transport;
    PacketReadBuffer in;
    PacketWriteBuffer out;

    /// Capabilities negotiated with the server.
    UInt16 protocol_version = 0;
    UInt8 field_version = FieldVersion::MAX;
    UInt8 compile_capabilities[CompileCap::SIZE] = {};
    UInt8 runtime_capabilities[RuntimeCap::SIZE] = {};
    UInt16 server_charset = 0;
    UInt16 server_national_charset = 0;
    UInt8 string_expansion_ratio = 1;
    UInt32 max_string_size = 4000;
    String server_version;

    UInt8 sequence_number = 0;

    /// The state of the open query.
    std::optional<UInt16> open_cursor;
    ColumnInfos open_columns;
    VectorWithMemoryTracking<UInt8> bit_vector;
    bool has_bit_vector = false;

    /// Cursors to close with the next request.
    VectorWithMemoryTracking<UInt16> cursors_to_close;

    /// A call has failed in the middle: the state of the session is unknown.
    bool broken = false;

    /// The server tells it at the end of every call.
    bool transaction_in_progress = false;
};

using ConnectionPtr = std::unique_ptr<Connection>;

}

}
