#include <Common/Socket.h>
#include <memory>
#include <Server/DistributedQuery/StreamingExchangeSource.h>
#include <Server/DistributedQuery/StreamingExchangeProtocol.h>
#include <Core/ProtocolDefines.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Poco/Net/NetException.h>
#include <Common/DNSResolver.h>
#include <Common/NameResolutionFilter.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <Common/PODArray.h>
#include <Common/ErrnoException.h>
#include <cstring>
#if defined(OS_WINDOWS)
/// Declares `WSAPOLLFD`, the `POLL*` flags and `WSAPoll`. There is no <poll.h>.
#include <Poco/UnWindows.h>
#include <winsock2.h>
#else
#include <poll.h>
#endif
#include <base/scope_guard.h>
#include <base/types.h>

namespace ProfileEvents
{
    extern const Event StreamingExchangeReceiveBytes;
    extern const Event StreamingExchangePacketsReceived;
    extern const Event StreamingExchangeReceiveWaitMicroseconds;
    extern const Event StreamingExchangeEarlyCloses;
    extern const Event RuntimeFilterReceivesAbandoned;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNEXPECTED_PACKET_FROM_CLIENT;
    extern const int PROTOCOL_VERSION_MISMATCH;
    extern const int EXCHANGE_PEER_DISCONNECTED;
    extern const int CANNOT_POLL;
}

void StreamingExchangeSource::onStart()
{
    const Stopwatch handshake_watch;
    if (!connect(handshake_watch) || !sendHello(handshake_watch) || !receiveHello(handshake_watch))
        return;

    /// `sendNoMoreDataNeeded` sends blocking, under this timeout.
    socket->setSendTimeout(Poco::Timespan(StreamingExchangeProtocol::HELLO_TIMEOUT_SECONDS, 0));
    /// Initialize packet receive state
    packet_receive_state = ReceivingHeader;
    current_packet_header_bytes_filled = 0;

#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// Register the socket so the waiting source wakes on incoming data or peer close.
    wait_events_epoll.add(socket->sockfd());
#endif
    handshake_completed = true;
}

bool StreamingExchangeSource::connect(const Stopwatch & handshake_watch)
{
    LOG_TRACE(log, "Connecting to {}:{} for query id {} exchange stream {}", host, port, query_id, stream_name);
    socket = std::make_unique<Poco::Net::StreamSocket>();
    /// The host is a node of the cluster that executes the distributed plan.
    NameResolutionFilter::InternalScope internal_scope;
    Poco::Net::SocketAddress address = DNSResolver::instance().resolveAddress(host, port);
    /// Apply a connect timeout so a blackholed or filtered peer cannot stall the worker
    /// thread for the default kernel connect timeout (minutes) and ignore cancellation.
    socket->connectNB(address);
    if (!waitForSocket(POLLOUT, handshake_watch, "connect"))
        return false;
    if (int err = socket->impl()->socketError())
        Poco::Net::SocketImpl::error(err);
    StreamingExchangeProtocol::applySocketBufferSizes(*socket);
    return true;
}

bool StreamingExchangeSource::sendHello(const Stopwatch & handshake_watch)
{
    WriteBufferFromOwnString body;
    StreamingExchangeProtocol::SourceHelloBody source_hello{
        .source_version = formats.exchangeProtocolVersion(),
        .query_id = query_id,
        .stream_name = stream_name,
        .auth_token = auth_token,
    };
    source_hello.write(body);
    body.finalize();
    const std::string & body_str = body.str();

    StreamingExchangeProtocol::PacketHeader header{
        .packet_type = StreamingExchangeProtocol::PacketType::SourceHello,
        .bytes_size = body_str.size(),
    };

    String packet(reinterpret_cast<const char *>(&header), sizeof(header));
    packet += body_str;

    size_t position = 0;
    while (position < packet.size())
    {
        if (!waitForSocket(POLLOUT, handshake_watch, "sending SourceHello"))
            return false;
        int sent = 0;
        try
        {
            sent = socket->sendBytes(packet.data() + position, static_cast<int>(std::min<size_t>(packet.size() - position, INT_MAX)));
        }
        catch (const Poco::Exception &)
        {
            StreamingExchangeProtocol::rethrowSocketException(*socket, "send SourceHello for " + stream_name);
        }
        /// A negative result means that the send would block.
        if (sent > 0)
            position += sent;
    }
    return true;
}

bool StreamingExchangeSource::receiveHello(const Stopwatch & handshake_watch)
{
    auto receive = [&](char * buffer, size_t size)
    {
        size_t position = 0;
        while (true)
        {
            readFromSocket(buffer, size, position);
            if (position == size)
                return true;
            if (!waitForSocket(POLLIN, handshake_watch, "waiting for SinkHello"))
                return false;
        }
    };

    StreamingExchangeProtocol::PacketHeader header{};
    if (!receive(reinterpret_cast<char *>(&header), sizeof(header)))
        return false;

    if (header.packet_type != StreamingExchangeProtocol::PacketType::SinkHello)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
            "Unexpected packet type 0x{:x} (expected SinkHello 0x{:x}) for exchange stream {}",
            header.packet_type, static_cast<UInt64>(StreamingExchangeProtocol::PacketType::SinkHello), stream_name);

    if (header.bytes_size > StreamingExchangeProtocol::MAX_HELLO_BODY_BYTES)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
            "SinkHello body size {} exceeds the limit {} for exchange stream {}",
            header.bytes_size, StreamingExchangeProtocol::MAX_HELLO_BODY_BYTES, stream_name);

    if (header.bytes_size < sizeof(UInt64))
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
            "SinkHello body size {} is too small to contain the protocol version for exchange stream {}",
            header.bytes_size, stream_name);

    PODArray<char> body_buffer(header.bytes_size);
    if (!receive(body_buffer.data(), body_buffer.size()))
        return false;

    ReadBufferFromMemory body_in(body_buffer.data(), body_buffer.size());
    StreamingExchangeProtocol::SinkHelloBody sink_hello;
    sink_hello.read(body_in);

    /// The sink answers in the version this source sent, or rejects it.
    if (sink_hello.sink_version != formats.exchangeProtocolVersion())
        throw Exception(ErrorCodes::PROTOCOL_VERSION_MISMATCH,
            "Streaming exchange protocol version mismatch for stream {}: this node speaks version {}, sink at {}:{} speaks version {}",
            stream_name, formats.exchangeProtocolVersion(),
            host, port, sink_hello.sink_version);
    return true;
}

bool StreamingExchangeSource::waitForSocket(Int16 events, const Stopwatch & handshake_watch, std::string_view what)
{
    const Int64 timeout_ms = StreamingExchangeProtocol::HELLO_TIMEOUT_SECONDS * 1000;
    while (true)
    {
        if (isQueryCancelled())
            return false;
        const Int64 remaining_ms = timeout_ms - static_cast<Int64>(handshake_watch.elapsedMilliseconds());
        if (remaining_ms <= 0)
            throw Poco::TimeoutException(
                fmt::format("{} timed out after {} s on exchange stream {}", what, StreamingExchangeProtocol::HELLO_TIMEOUT_SECONDS, stream_name),
                fmt::format("{}:{}", host, port));

#if defined(OS_WINDOWS)
        /// On Windows a `WakeupFd` is a loopback socket pair (see `WakeupFd.h`), so all three are
        /// sockets and `WSAPoll` can wait on them together. The `int` it hands out is
        /// `Socket::toDescriptor` of the handle, undone here. `WSAPoll` has no documented
        /// counterpart of `poll` skipping a negative fd, so the cancellation entry is not passed
        /// at all when there is no query state.
        const auto to_socket = [](int fd) { return static_cast<SOCKET>(static_cast<unsigned int>(fd)); };
        WSAPOLLFD fds[] = {
            {.fd = socket->sockfd(), .events = events, .revents = 0},
            {.fd = to_socket(output_update_wakeup.fd()), .events = POLLIN, .revents = 0},
            {.fd = cancellation ? to_socket(cancellation->getCancelledFd()) : INVALID_SOCKET, .events = POLLIN, .revents = 0},
        };
        const ULONG fds_count = cancellation ? 3 : 2;
        if (WSAPoll(fds, fds_count, static_cast<INT>(remaining_ms)) == SOCKET_ERROR)
            throw Exception(ErrorCodes::CANNOT_POLL, "Cannot poll the socket of exchange stream {} (WSAPoll), error code: {}",
                stream_name, WSAGetLastError());
#else
        pollfd fds[] = {
            {.fd = socket->sockfd(), .events = events, .revents = 0},
            {.fd = output_update_wakeup.fd(), .events = POLLIN, .revents = 0},
            /// `poll` skips a negative fd: a worker has no query state.
            {.fd = cancellation ? cancellation->getCancelledFd() : -1, .events = POLLIN, .revents = 0},
        };
        if (::poll(fds, std::size(fds), static_cast<int>(remaining_ms)) < 0)
        {
            if (errno == EINTR)
                continue;
            throw ErrnoException(ErrorCodes::CANNOT_POLL, "Cannot poll the socket of exchange stream {}", stream_name);
        }
#endif
        if (fds[1].revents)
            output_update_wakeup.drain();
        /// A cancel wins over a socket that became ready at the same time.
        if (fds[0].revents && !isQueryCancelled())
            return true;
    }
}

bool StreamingExchangeSource::isQueryCancelled() const
{
    return isCancelled() || (cancellation && cancellation->isCancelled());
}

void StreamingExchangeSource::onCancel() noexcept
{
    try
    {
        output_update_wakeup.notify();
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}

IProcessor::Status StreamingExchangeSource::prepare()
{
    LOG_TEST(log, "Prepare exchange source {}", stream_name);

    if (finished_reading)
    {
        output.finish();
        return Status::Finished;
    }

    /// Check can output.
    if (output.isFinished())
    {
        output_finished = true;
        /// Return Status::Ready because we still need to send NoMoreDataNeeded packet to sink before closing the socket to let it know that this is not a disconnect.
        return Status::Ready;
    }

    if (!output.canPush())
        return Status::PortFull;

    if (has_input)
    {
        output.pushData(std::move(current_chunk));
        has_input = false;
        return Status::PortFull;
    }

    /// TODO: handle cancelled state?


    if (!was_on_start_called)
        return Status::Ready;

    if (packet_in)
        return Status::Ready;

    return Status::Async;
}

int StreamingExchangeSource::schedule()
{
    const int fd = Socket(socket->sockfd()).toDescriptor();
    LOG_TEST(log, "Schedule exchange stream {}, fd: {}", stream_name, fd);

    return fd;
}

#if defined(OS_LINUX) || defined(OS_DARWIN)
std::tuple<int, uint32_t, Int64> StreamingExchangeSource::scheduleForEvent()
{
    LOG_TEST(log, "Schedule exchange stream {}, fd: {}", stream_name, socket->sockfd());
    /// `wait_events_epoll` becomes readable on socket data and on the output-update wakeup, so
    /// a source whose peer sends nothing still notices that its output port was closed and
    /// sends `NoMoreDataNeeded` upstream.
    /// No timeout: socket events and port updates each wake the source explicitly; a timeout
    /// would only hide a missed wakeup as a delay instead of a visible hang.
    return {wait_events_epoll.getFileDescriptor(), EPOLLIN | EPOLLERR, -1};
}
#endif

void StreamingExchangeSource::onUpdatePorts()
{
    /// Called by the executor on every port update while the source is not idle, possibly from
    /// another thread. An extra wake is harmless: `tryGenerate` drains it and `prepare`
    /// re-checks everything.
    output_update_wakeup.notify();
}

void StreamingExchangeSource::sendNoMoreDataNeeded()
{
    /// Sent blocking, under the handshake's send timeout: the source sends nothing else, so the send
    /// buffer is empty and the packet never waits.
    socket->setBlocking(true);
    SCOPE_EXIT(socket->setBlocking(false));
    const UInt64 packet = StreamingExchangeProtocol::PacketType::NoMoreDataNeeded;
    StreamingExchangeProtocol::sendAll(
        *socket, reinterpret_cast<const char *>(&packet), sizeof(packet), "NoMoreDataNeeded for " + stream_name);
    /// Counted only when the sender got the packet: a sender that is already gone was not stopped early.
    ProfileEvents::increment(ProfileEvents::StreamingExchangeEarlyCloses);
}

void StreamingExchangeSource::readFromSocket(char * buffer, size_t buffer_size, size_t & position)
{
    while (position < buffer_size)
    {
        ssize_t received = StreamingExchangeProtocol::tryReceive(*socket, buffer + position, buffer_size - position, stream_name);
        if (received < 0)
            throw Exception(ErrorCodes::EXCHANGE_PEER_DISCONNECTED, "Failed to receive {} from {}, peer closed connection",
                stream_name, StreamingExchangeProtocol::describePeer(*socket));
        if (received == 0)
        {
            /// Socket is not ready for reading, wait for epoll event.
            if (!receive_wait)
                receive_wait.emplace();
            break;
        }
        if (receive_wait)
        {
            ProfileEvents::increment(ProfileEvents::StreamingExchangeReceiveWaitMicroseconds, receive_wait->elapsedMicroseconds());
            receive_wait.reset();
        }

        LOG_TEST(log, "Received {} bytes from exchange stream {}, fd: {}", received, stream_name, socket->sockfd());

        position += received;
        bytes_read += received;
    }
}

void StreamingExchangeSource::tryReadHeader()
{
    /// Read remaining size to header buffer
    const size_t header_bytes_before = current_packet_header_bytes_filled;
    readFromSocket(reinterpret_cast<char*>(&current_packet_header) , sizeof(current_packet_header), current_packet_header_bytes_filled);
    ProfileEvents::increment(ProfileEvents::StreamingExchangeReceiveBytes, current_packet_header_bytes_filled - header_bytes_before);
    if (current_packet_header_bytes_filled == sizeof(current_packet_header))
    {
        if (current_packet_header.packet_type != StreamingExchangeProtocol::PacketType::Data)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT, "Unexpected packet type {}", current_packet_header.packet_type);

        if (current_packet_header.bytes_size > max_packet_body_bytes)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
                "Data packet body size {} exceeds limit {} on exchange stream {}",
                current_packet_header.bytes_size, max_packet_body_bytes, stream_name);

        current_packet_bytes = sizeof(current_packet_header) + current_packet_header.bytes_size;
        current_packet_body.resize_exact(std::min(current_packet_bytes, sizeof(current_packet_header) + INITIAL_RECEIVE_BUFFER_BYTES));
        memcpy(current_packet_body.data(), &current_packet_header, sizeof(current_packet_header));
        current_packet_body_bytes_filled = sizeof(current_packet_header);
        packet_receive_state = ReceivingBody;

        LOG_TEST(log, "Expecting packet with {} bytes from exchange stream {}, fd: {}", current_packet_header.bytes_size, stream_name, socket->sockfd());
    }
}

void StreamingExchangeSource::tryReadBody()
{
    /// Read remaining size of the packet
    const size_t body_bytes_before = current_packet_body_bytes_filled;
    while (true)
    {
        readFromSocket(reinterpret_cast<char *>(current_packet_body.data()), current_packet_body.size(), current_packet_body_bytes_filled);
        /// The socket has no more bytes now, or the packet is complete.
        if (current_packet_body_bytes_filled < current_packet_body.size() || current_packet_body.size() == current_packet_bytes)
            break;
        current_packet_body.resize_exact(std::min(current_packet_bytes, 2 * current_packet_body.size()));
    }
    ProfileEvents::increment(ProfileEvents::StreamingExchangeReceiveBytes, current_packet_body_bytes_filled - body_bytes_before);
    if (current_packet_body_bytes_filled == current_packet_bytes)
    {
        packet_receive_state = ReceivingHeader;
        current_packet_header_bytes_filled = 0;
        packet_in = std::make_unique<ReadBufferFromMemory>(
            reinterpret_cast<const char *>(current_packet_body.data()) + sizeof(current_packet_header),
            current_packet_body.size() - sizeof(current_packet_header));
        ProfileEvents::increment(ProfileEvents::StreamingExchangePacketsReceived);
    }
}

std::optional<Chunk> StreamingExchangeSource::tryGenerate()
{
    /// Drain the wakeup pipe; otherwise it would stay readable and wake the source again at once.
    output_update_wakeup.drain();

    try
    {
        return readChunk();
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::EXCHANGE_PEER_DISCONNECTED)
            throw;

        if (advisory && handshake_completed)
        {
            LOG_DEBUG(log, "Exchange stream {} lost its peer, ending it early: {}", stream_name, e.message());
            ProfileEvents::increment(ProfileEvents::RuntimeFilterReceivesAbandoned);
            finished_reading = true;
            return std::nullopt;
        }

        if (!cancellation)
            throw;

        /// The producer went away, most likely because the query is failing elsewhere. The driving
        /// source learns why from the task statuses and reports it after the teardown, so record the
        /// lost peer and end this stream instead of racing that report; the pipeline cannot finish
        /// before the driving source. Once it is done nobody else reports: throw the record here.
        const bool reported_by_driving_source = cancellation->recordCurrentException();
        if (!reported_by_driving_source && !cancellation->isCancelledByPipeline())
        {
            cancellation->rethrowIfFailed();
            throw;
        }
        LOG_TRACE(log, "Exchange stream {} lost its peer, leaving the report to the query: {}", stream_name, e.message());
        finished_reading = true;
        return std::nullopt;
    }
}

std::optional<Chunk> StreamingExchangeSource::readChunk()
{
    if (!was_on_start_called)
    {
        was_on_start_called = true;
        /// A cancelled handshake ends the stream without an error, a lost peer included.
        try
        {
            onStart();
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::EXCHANGE_PEER_DISCONNECTED || !isCancelled())
                throw;
        }
        if (isQueryCancelled())
        {
            /// The driving source reports a failure recorded elsewhere, unless it is done (see `tryGenerate`).
            if (cancellation && !isCancelled() && !cancellation->isCancelledByPipeline() && cancellation->isExecutionFinished())
                cancellation->rethrowIfFailed();
            LOG_TRACE(log, "Exchange stream {} was cancelled during the handshake", stream_name);
            finished_reading = true;
            return {};
        }
        return Chunk(); /// Empty chunk means we need to be called again
    }

    if (output_finished)
    {
        LOG_TRACE(log, "NoMoreDataNeeded from exchange stream {}, total rows: {}, bytes: {}", stream_name, rows_read, bytes_read);

        /// Best effort: nothing more is needed from the peer, so a peer that is gone is no failure
        /// here; it notices the closed socket by itself. Any other error is this source's own.
        try
        {
            sendNoMoreDataNeeded();
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::EXCHANGE_PEER_DISCONNECTED)
                throw;
            LOG_TRACE(log, "Could not tell exchange stream {} that no more data is needed, the peer is gone: {}",
                stream_name, e.message());
        }
        finished_reading = true;
        return {};
    }

    LOG_TEST(log, "Reading from exchange stream {}", stream_name);

    if (packet_receive_state == ReceivingHeader)
        tryReadHeader();

    if (packet_receive_state == ReceivingBody)
        tryReadBody();

    /// If a whole packet has been read, we can parse it.
    if (!packet_in)
        return Chunk(); /// Empty chunk means that we currently heve no data but we have not finished yet.

    std::optional<Chunk> result;
    if (output_is_serialized)
    {
        /// Hand the whole packet on as one row for the deserializers behind this source. Only the
        /// end-of-stream marker is read here, because it ends this stream.
        const auto prefix = StreamingExchangeProtocol::readDataPacketPrefix(packet_in->position(), packet_in->available(), stream_name, formats);
        rows_read += prefix.num_rows;
        if (prefix.end_of_stream)
        {
            finished_reading = true;
            result = Chunk();
        }
        else
        {
            auto column = ColumnString::create();
            column->getChars().swap(current_packet_body);
            column->getOffsets().push_back(column->getChars().size());
            result = Chunk(Columns{std::move(column)}, 1);
        }
    }
    else
    {
        auto packet = StreamingExchangeProtocol::readDataPacketBody(*packet_in, output.getHeader(), stream_name, formats, &type_cache);
        rows_read += packet.chunk.getNumRows();
        if (packet.end_of_stream)
            finished_reading = true;
        result = std::move(packet.chunk);
    }

    if (finished_reading)
        LOG_TRACE(log, "Finished reading from exchange stream {}, total rows: {}, bytes: {}", stream_name, rows_read, bytes_read);

    packet_in.reset();
    packet_receive_state = ReceivingHeader;
    /// Keep the buffer of a small packet for the next one, but not the memory of a large packet.
    if (current_packet_body.capacity() > sizeof(current_packet_header) + INITIAL_RECEIVE_BUFFER_BYTES)
        ColumnString::Chars().swap(current_packet_body);
    current_packet_body.clear();
    current_packet_body_bytes_filled = 0;
    current_packet_bytes = 0;

    return result;
}

}
