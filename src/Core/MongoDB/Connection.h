#pragma once

#include <Core/MongoDB/BSON.h>
#include <Core/MongoDB/URI.h>

#include <Common/Logger.h>
#include <Common/Stopwatch.h>

#include <Poco/Net/StreamSocket.h>
#include <Poco/Timespan.h>

#include <chrono>
#include <memory>
#include <optional>

namespace DB
{
class ReadBuffer;
class WriteBuffer;
}

namespace DB::MongoDB
{

enum class ServerType : UInt8
{
    Standalone,
    Mongos,
    RSPrimary,
    RSSecondary,
    RSArbiter,
    /// A hidden member, or a member that is starting up or recovering.
    RSOther,
    /// A member of a replica set that is not initiated yet.
    RSGhost,
    LoadBalancer,
};

std::string_view toString(ServerType type);

/// What a server tells about itself in the reply to the `hello` command.
struct ServerDescription
{
    HostAndPort address;
    ServerType type = ServerType::Standalone;

    Int32 min_wire_version = 0;
    Int32 max_wire_version = 0;

    Int32 max_bson_object_size = 16 * 1024 * 1024;
    Int32 max_message_size = 48000000;
    Int32 max_write_batch_size = 100000;

    /// For members of a replica set.
    String set_name;
    /// The members that hold data, including the passive ones.
    std::vector<HostAndPort> hosts;
    std::optional<HostAndPort> primary;
    /// How the member is named in the configuration of the replica set. It can differ from the address that was used to reach it.
    std::optional<HostAndPort> me;
    TagSet tags;
    /// The time of the last write on this member, in milliseconds since the epoch.
    std::optional<Int64> last_write_date;
    /// For a primary: the version of the configuration of the replica set and the identifier of the election
    /// that the member has won. They tell the primary from a former primary, which does not know for a while
    /// that another member was elected.
    std::optional<Int64> set_version;
    std::optional<BSON::ObjectId> election_id;

    /// Whether the server has logical sessions, see `Client`.
    bool has_sessions = false;

    /// The mechanisms of the user that was asked about in the handshake.
    Strings sasl_supported_mechanisms;

    /// How long the handshake took, and when it finished.
    std::chrono::microseconds round_trip_time{};
    std::chrono::steady_clock::time_point update_time;

    [[nodiscard]] bool isDataBearingReplicaSetMember() const { return type == ServerType::RSPrimary || type == ServerType::RSSecondary; }
};

/// The TLS settings of a connection string, prepared once for all connections that are made with it.
struct TLSContext;

/// Returns null if the connection string does not ask for TLS.
/// Throws `SUPPORT_IS_DISABLED` if it does and ClickHouse is built without SSL.
std::shared_ptr<TLSContext> makeTLSContext(const URI & uri);

/// The reply in a message that a server has sent, after the header of 16 bytes: `payload` is the rest of the message,
/// `operation` is the operation code from the header. Decompresses `OP_COMPRESSED` (to at most `max_message_size` bytes),
/// and takes the body of `OP_MSG` or the only document of the legacy `OP_REPLY`.
/// Throws `MONGODB_ERROR` with `address` in the message if the reply is malformed.
BSON::Document decodeReply(StringWithMemoryTracking && payload, Int32 operation, Int32 max_message_size, const HostAndPort & address);

/** A connection to one MongoDB server, with the wire protocol of MongoDB 3.6 and newer (`OP_MSG`):
  * https://www.mongodb.com/docs/manual/reference/mongodb-wire-protocol/
  *
  * The connection is synchronous, one command at a time. It is not thread-safe.
  * Everything that the server sends is checked: sizes are bounded, documents are validated before use.
  */
class Connection
{
public:
    /// Connects and makes the handshake, without authentication.
    /// The timeout of the connection string for connecting bounds every step.
    Connection(const HostAndPort & address_, const URI & uri_, std::shared_ptr<TLSContext> tls_context_);
    ~Connection();

    Connection(const Connection &) = delete;
    Connection & operator=(const Connection &) = delete;

    [[nodiscard]] const ServerDescription & getDescription() const { return description; }

    /// Authenticates with the credentials of the connection string. Does nothing if it has none.
    void authenticate();

    /// Runs a command on the database and returns the reply.
    /// Throws `MONGODB_ERROR` if the server reports that the command has failed, unless `check_ok` is false:
    /// then the reply with the description of the failure is returned.
    BSON::Document runCommand(std::string_view database, const BSON::DocumentView & command, bool check_ok = true);

    /// Throws `MONGODB_ERROR` with the details from the reply, if it reports a failure.
    void checkReply(const BSON::Document & reply, std::string_view command_name) const;

    /// The timeout for the next commands, in milliseconds.
    void setSocketTimeout(Int32 timeout_ms);

    /// False after a network or protocol failure: the stream is out of sync, and the connection cannot be used.
    [[nodiscard]] bool isUsable() const { return !broken; }

    /// What a server says gets into the text of an exception in a limited amount.
    [[nodiscard]] static String shortenMessage(std::string_view text);

private:
    void connect();
    void handshake();
    void parseHello(const BSON::Document & reply);

    [[nodiscard]] BSON::DocumentBuilder makeHelloCommand(bool legacy) const;
    Int32 nextRequestId();

    /// Throws `BAD_ARGUMENTS` if the command cannot be sent as it is.
    void checkCommand(std::string_view database, const BSON::DocumentView & command) const;
    void sendMessage(std::string_view database, const BSON::DocumentView & command, Int32 request_id, bool compress);
    void sendLegacyQuery(const BSON::DocumentView & command, Int32 request_id);
    BSON::Document receiveReply(Int32 request_id);
    /// Reads from the server until `watch` shows that the timeout has passed.
    void readWithDeadline(char * to, size_t size, const Stopwatch & watch);

    HostAndPort address;
    const URI & uri;
    std::shared_ptr<TLSContext> tls_context;
    ServerDescription description;

    /// The compressor that both sides support, if any.
    String compressor;

    std::unique_ptr<Poco::Net::StreamSocket> socket;
    /// The timeout of the socket: of connecting during the handshake, of the commands after it.
    Int32 timeout_ms = 0;
    std::unique_ptr<ReadBuffer> in;
    std::unique_ptr<WriteBuffer> out;

    Int32 last_request_id = 0;
    /// After a failure in the middle of an exchange, the stream is out of sync and cannot be used.
    bool broken = false;

    LoggerPtr log;
};

}
