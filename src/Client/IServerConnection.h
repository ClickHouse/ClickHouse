#pragma once

#include <Common/Throttler.h>
#include <Core/Names.h>
#include <Core/Types.h>
#include <Core/QueryProcessingStage.h>
#include <Core/Block.h>
#include <Core/Protocol.h>
#include <Common/StringWithMemoryTracking.h>

#include <QueryPipeline/ProfileInfo.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <IO/ConnectionTimeouts.h>
#include <IO/Progress.h>

#include <Storages/MergeTree/RequestResponse.h>

#include <boost/noncopyable.hpp>

#include <optional>
#include <vector>
#include <memory>
#include <string>

namespace DB
{

class ClientInfo;
struct FormatSettings;

/// Packet that could be received from server.
struct Packet
{
    UInt64 type = Protocol::Server::MAX; // default value has to be invalid

    Block block;
    std::unique_ptr<Exception> exception;
    String columns_description;
    Progress progress;
    ProfileInfo profile_info;

    /// The part of parallel replicas protocol
    std::optional<InitialAllRangesAnnouncement> announcement;
    std::optional<ParallelReadRequest> request;

    std::string server_timezone;

    /// `ResultFormat`: the output format the result is encoded in, and its MIME type.
    String result_format;
    String result_content_type;
    /// `FormattedData`: a part of the result in the output format.
    StringWithMemoryTracking formatted_data;
};


/// Struct which represents data we are going to send for external table.
struct ExternalTableData
{
    /// Pipe of data form table;
    std::unique_ptr<QueryPipelineBuilder> pipe;
    std::string table_name;
    std::function<std::unique_ptr<QueryPipelineBuilder>()> creating_pipe_callback;
    /// Flag if need to stop reading.
    std::atomic_bool is_cancelled = false;
};

using ExternalTableDataPtr = std::unique_ptr<ExternalTableData>;
using ExternalTablesData = std::vector<ExternalTableDataPtr>;

class QueryPlan;

class IServerConnection : boost::noncopyable
{
public:
    virtual ~IServerConnection() = default;

    enum class Type : uint8_t
    {
        SERVER,
        LOCAL
    };

    [[nodiscard]] virtual Type getConnectionType() const = 0;

    virtual void setDefaultDatabase(const String & database) = 0;

    virtual void getServerVersion(
            const ConnectionTimeouts & timeouts, String & name,
            UInt64 & version_major, UInt64 & version_minor,
            UInt64 & version_patch, UInt64 & revision) = 0;

    virtual UInt64 getServerRevision(const ConnectionTimeouts & timeouts) = 0;

    virtual const String & getServerTimezone(const ConnectionTimeouts & timeouts) = 0;
    virtual const String & getServerDisplayName(const ConnectionTimeouts & timeouts) = 0;

    virtual const String & getDescription(bool with_extra = false) const = 0;  /// NOLINT

    [[nodiscard]] virtual std::vector<std::pair<String, String>> getPasswordComplexityRules() const = 0;

    /// If last flag is true, you need to call sendExternalTablesData after.
    virtual void sendQuery(
        const ConnectionTimeouts & timeouts,
        const String & query,
        const NameToNameMap & query_parameters,
        const String & query_id_,
        UInt64 stage,
        /// With `Formatted`, the result comes in `ResultFormat` and `FormattedData` packets instead of `Data` packets.
        /// Throws if the server does not support it.
        Protocol::DataEncoding data_encoding,
        /// With `Formatted`: the values that the client resolved for the settings whose automatic value depends on whether
        /// the output is a terminal. The server uses them only in place of an automatic value, to encode the result.
        /// They are not settings of the query. Must be null with `Native`.
        const Settings * terminal_output_settings,
        const Settings * settings,
        const ClientInfo * client_info,
        bool with_pending_data,
        const std::vector<String> & external_roles,
        std::function<void(const Progress &)> process_progress_callback) = 0;

    virtual void sendQueryPlan(const QueryPlan & query_plan) = 0;

    virtual void sendCancel() = 0;

    /// Send block of data; if name is specified, server will write it to external (temporary) table of that name.
    virtual void sendData(const Block & block, const String & name, bool scalar) = 0;

    /// Send the next part of the data of the query encoded in its input format, after the server has asked for it with
    /// `FormattedDataRequest` (`Protocol::DataEncoding::Formatted`). The parts need not be aligned to rows; empty parts are skipped.
    virtual void sendFormattedData(std::string_view data) = 0;
    /// Send the end of the data of the query, after its last part.
    virtual void sendEndOfFormattedData() = 0;

    /// Whether the client needs to read and send the data for the INSERT.
    /// False if the server will read the data through other means (in particular if clickhouse-local added input reading step directly into the query pipeline).
    [[nodiscard]] virtual bool isSendDataNeeded() const { return true; }

    /// Send all contents of external (temporary) tables.
    virtual void sendExternalTablesData(ExternalTablesData & data) = 0;

    /// Send all scalars.
    virtual void sendScalarsData(Scalars & data) = 0;

    virtual void sendMergeTreeReadTaskResponse(const ParallelReadResponse & response) = 0;

    virtual void sendMergeTreeAllRangesAnnouncementResponse(const InitialAllRangesAnnouncementResponse & response) = 0;

    /// Sent after the query, before the external tables. Skipped if the server does not support it.
    virtual void sendDataflowStatistics(const ParallelReplicasDataflowStatistics & statistics) = 0;

    /// Check, if has data to read.
    virtual bool poll(size_t timeout_microseconds) = 0;

    /// Check, if has data in read buffer.
    [[nodiscard]] virtual bool hasReadPendingData() const = 0;

    /// Checks if there is input data in connection and reads packet ID.
    virtual std::optional<UInt64> checkPacket(size_t timeout_microseconds) = 0;

    /// Receive packet from server.
    virtual Packet receivePacket() = 0;
    virtual UInt64 receivePacketType() = 0;

    /// If not connected yet - then connect. If cannot connect - throw an exception.
    /// Does not ping an already-established connection: a connection that the server has closed
    /// while it was idle in the pool is detected and recovered when the query is sent.
    virtual void forceConnected(const ConnectionTimeouts & timeouts) = 0;

    [[nodiscard]] virtual bool isConnected() const = 0;

    /// Check if connection is still active with ping request. The round trip also synchronizes the
    /// client with the server: after it returns, everything the server has already sent (including
    /// a close) has been observed. Use it to recover from a protocol desynchronization.
    virtual bool checkConnected(const ConnectionTimeouts & /*timeouts*/) = 0;

    /// The same, but without a round trip. It only reports a failure that is already visible on the
    /// socket, so it must not be used to recover from a desynchronization - only to skip a
    /// connection that is known to be unusable before sending the next request.
    virtual bool checkConnectedWithoutRoundTrip() = 0;

    /** Disconnect.
      * This may be used, if connection is left in unsynchronised state
      *  (when someone continues to wait for something) after an exception.
      */
    virtual void disconnect() = 0;

    /// How many times this object has established a connection to the server. Every connection is a
    /// new session, and it can be on another server (several addresses, a load balancer). `sendQuery`
    /// establishes the connection again by itself when it was closed, or when the access token is
    /// about to expire and has to be renewed, so whoever needs the session to stay the same one
    /// compares this number. A connection that is never established again (`LocalConnection`)
    /// reports zero.
    [[nodiscard]] virtual UInt64 getNumberOfEstablishedConnections() const { return 0; }

    /// Whether `sendQuery` may establish the connection again by itself; it may by default. When it
    /// may not, `sendQuery` throws instead of connecting, so that a query which was checked against
    /// the current session is not sent to another one. The connection is left closed then, and its
    /// owner connects again the way it does after any other loss of the connection.
    virtual void setReconnectInSendQueryAllowed(bool /*allowed*/) {}

    /// What `sendQuery` does before it sends a query: renew an access token that is about to expire
    /// and connect if not connected. A caller uses it to get a possible reconnect over with, and to
    /// notice it with `getNumberOfEstablishedConnections`, before the checks that depend on the
    /// session.
    virtual void reconnectIfNeeded(const ConnectionTimeouts & /*timeouts*/) {}

    /// The settings that `sendQuery` sends whatever their values are, until other ones are set.
    /// A connection to a server does not send back a setting whose value is the one the server
    /// reported in the handshake, because the client only mirrors it. But the session can hold
    /// another value by the time of the query (a `SET profile` changes it on the server without
    /// telling the client), and then leaving the setting out lets the value of the session apply.
    /// So a caller that relies on a value being in force for its query names the setting here.
    virtual void setSettingsAlwaysSent(NameSet /*names*/) {}

    /// Set throttler of network traffic. One throttler could be used for multiple connections to limit total traffic.
    virtual void setThrottler(const ThrottlerPtr & throttler_) = 0;

    virtual void setFormatSettings(const FormatSettings &) {}

    /// Set a callback to check for query cancellation (e.g. Ctrl+C).
    /// Used by LocalConnection to enable cancellation during query analysis.
    virtual void setCancelCallback(std::function<bool()>) {}

    /// The client created an output (format and buffers) for the result of the current query.
    virtual void onQueryOutputCreated() {}

    /// The client has released that output.
    virtual void onQueryOutputReleased() {}
};

using ServerConnectionPtr = std::unique_ptr<IServerConnection>;

}
