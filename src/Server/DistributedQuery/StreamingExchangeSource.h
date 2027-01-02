#pragma once

#include <memory>
#include <Common/Epoll.h>
#include <Common/Stopwatch.h>
#include <optional>
#include <Common/Logger.h>
#include <Common/WakeupFd.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <Processors/ISource.h>
#include <Columns/ColumnString.h>
#include <Core/DistributedExecutionFormats.h>
#include <Server/DistributedQuery/StreamingExchangeProtocol.h>
#include <Poco/Net/StreamSocket.h>
#include <IO/ReadBufferFromMemory.h>

namespace DB
{

class DistributedQueryCancellation;
using DistributedQueryCancellationPtr = std::shared_ptr<DistributedQueryCancellation>;

/// Reads one exchange stream from the producer task's `StreamingExchangeSink` over TCP. On the
/// initiator it reads the query result and shares the query's cancellation state: a lost producer is
/// recorded there and reported by the source driving the plan (see `tryGenerate`). On a worker the
/// state is null and a lost peer is a plain `EXCHANGE_PEER_DISCONNECTED` failure of the task.
///
/// `advisory`: the consumer can do without the data (a runtime filter). A producer lost after the
/// handshake ends the stream early. A failed connect or handshake still throws.
///
/// With `output_is_serialized` the source does not deserialize: it hands every packet on as one row
/// of a `String` column, for the `StreamingExchangeDeserializingTransform` on every stream behind
/// it, and only reads the end-of-stream marker itself.
///
/// A packet that states a body larger than `max_packet_body_bytes` is rejected. The body is allocated
/// as its bytes arrive, so a large stated size alone does not allocate memory.
///
/// Its rows are not counted as read: the producer task reports the rows it read.
class StreamingExchangeSource final : public ISource
{
public:
    explicit StreamingExchangeSource(
        SharedHeader header_,
        String query_id_,
        String stream_name_,
        String host_,
        UInt16 port_,
        DistributedQueryCancellationPtr cancellation_,
        const DistributedExecutionFormatsVersion & formats_,
        String auth_token_ = {},
        bool output_is_serialized_ = false,
        bool advisory_ = false,
        UInt64 max_packet_body_bytes_ = StreamingExchangeProtocol::DEFAULT_MAX_DATA_PACKET_BODY_BYTES)
        : ISource(output_is_serialized_ ? StreamingExchangeProtocol::packetStreamHeader() : header_, /*enable_auto_progress=*/ false)
        , output_is_serialized(output_is_serialized_)
        , advisory(advisory_)
        , formats(formats_)
        , max_packet_body_bytes(max_packet_body_bytes_)
        , host(std::move(host_))
        , port(port_)
        , query_id(std::move(query_id_))
        , stream_name(std::move(stream_name_))
        , auth_token(std::move(auth_token_))
        , cancellation(std::move(cancellation_))
    {
#if defined(OS_LINUX) || defined(OS_DARWIN)
        wait_events_epoll.add(output_update_wakeup.fd());
#endif
    }

    String getName() const override { return "StreamingExchangeSource(" + stream_name + ")"; }

    /// The producer task may feed this stream from a shuffle, which pushes to all of its buckets: this
    /// stream does not end while a stream of another bucket is not read.
    bool requiresAllOutputsPushable() const override { return true; }

    Status prepare() override;
    int schedule() override;
#if defined(OS_LINUX) || defined(OS_DARWIN)
    std::tuple<int, uint32_t, Int64> scheduleForEvent() override;
#endif
    void onUpdatePorts() override;

private:
    /// Wakes a handshake waiting in `waitForSocket`.
    void onCancel() noexcept override;

    void onStart();
    /// Handshake steps under one deadline (`HELLO_TIMEOUT_SECONDS` of `handshake_watch`); false if cancelled first.
    bool connect(const Stopwatch & handshake_watch);
    bool sendHello(const Stopwatch & handshake_watch);
    bool receiveHello(const Stopwatch & handshake_watch);
    /// Waits for `events` on the socket; false once cancelled, `Poco::TimeoutException` naming `what` past the deadline.
    bool waitForSocket(Int16 events, const Stopwatch & handshake_watch, std::string_view what);
    /// This source is cancelled, or on the initiator the query is, e.g. by a failure recorded elsewhere.
    bool isQueryCancelled() const;

    /// Read as many bytes as we can from the socket without blocking and update position accordingly.
    void readFromSocket(char * buffer, size_t buffer_size, size_t & position);

    /// Continue reading packet header until it is fully read. Then we know the full size and can start reading the body.
    void tryReadHeader();
    /// Continue reading packet body until it is fully read.
    void tryReadBody();

    /// `readChunk`, except that a lost peer may end the stream instead of throwing (see the class comment).
    std::optional<Chunk> tryGenerate() override;

    /// Read available data from the socket and deserialize a chunk when enough data was read.
    std::optional<Chunk> readChunk();

    /// Tell the sender that no more data is needed from it. Throws `EXCHANGE_PEER_DISCONNECTED` if the
    /// sender is gone.
    void sendNoMoreDataNeeded();

    const bool output_is_serialized;
    const bool advisory;
    /// The revision of the blocks it reads and the protocol version it speaks (see `DistributedExecutionFormatsVersion`).
    const DistributedExecutionFormatsVersion formats;
    const UInt64 max_packet_body_bytes;
    const String host;
    const UInt16 port;
    const String query_id;
    const String stream_name;
    /// Auth token presented to the sink in SourceHello (empty when unauthenticated).
    const String auth_token;
    /// The query's shared cancellation state on the initiator; null on a worker (see the class comment).
    const DistributedQueryCancellationPtr cancellation;

    bool finished_reading = false;  /// All data has been read from socket.
    bool output_finished = false;   /// Output port is finished, do not need to receive more data.
    bool was_on_start_called = false;
    bool handshake_completed = false;

    enum PacketReceiveState
    {
        ReceivingHeader,
        ReceivingBody,
    } packet_receive_state = ReceivingHeader;

    StreamingExchangeProtocol::PacketHeader current_packet_header{};
    size_t current_packet_header_bytes_filled = 0;

    /// The whole packet being received: the header, then the body. Kept as column bytes so that a

    /// packet handed on as a row is not copied.

    ColumnString::Chars current_packet_body;
    size_t current_packet_body_bytes_filled = 0;
    /// The size of the whole packet being received: the header and the body.
    size_t current_packet_bytes = 0;
    /// The first allocation for a packet body; the buffer doubles as more bytes arrive.
    static constexpr size_t INITIAL_RECEIVE_BUFFER_BYTES = 1024 * 1024;

    std::unique_ptr<Poco::Net::StreamSocket> socket;
    std::unique_ptr<ReadBufferFromMemory> packet_in;    /// One full packet
    /// The types of the packets that this source has read, when it gives rows.
    NativeReaderTypeCache type_cache;
    size_t rows_read = 0;
    size_t bytes_read = 0;
    /// Runs from a read that found no bytes until bytes arrive.
    std::optional<Stopwatch> receive_wait;

#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// Combines the socket and the output-update wakeup into one fd that the executor polls
    /// while the source waits in `Async`.
    Epoll wait_events_epoll{EpollNesting::Leaf};
#endif
    /// Written by `onUpdatePorts` (possibly from another thread) to wake the waiting source
    /// when its output port is updated - in particular closed by a satisfied `LIMIT`
    /// downstream; drained in `tryGenerate`. Also written by `onCancel` and drained by `waitForSocket`.
    WakeupFd output_update_wakeup;

    LoggerPtr log = getLogger("StreamingExchangeSource");
};

}
