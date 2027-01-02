#if defined(OS_LINUX) || defined(OS_DARWIN) || defined(OS_SUNOS)

#include <QueryPipeline/RemoteQueryExecutorReadContext.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <base/defines.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/NetException.h>
#include <Client/IConnections.h>
#include <Common/AsyncTaskExecutor.h>

#include <cerrno>
#include <fcntl.h>
#include <unistd.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_FROM_SOCKET;
    extern const int CANNOT_OPEN_FILE;
    extern const int SOCKET_TIMEOUT;
}

RemoteQueryExecutorReadContext::RemoteQueryExecutorReadContext(
    RemoteQueryExecutor & executor_,
    bool suspend_when_query_sent_,
    bool read_packet_type_separately_,
    OpenTelemetry::TracingContextOnThread fragment_trace_context_)
    : AsyncTaskExecutor(std::make_unique<Task>(*this), "RemoteQueryExecutorReadContext", std::move(fragment_trace_context_))
    , executor(executor_)
    , suspend_when_query_sent(suspend_when_query_sent_)
    , read_packet_type_separately(read_packet_type_separately_)
{
#if defined(OS_LINUX) || defined(OS_SUNOS)
    if (-1 == pipe2(pipe_fd, O_NONBLOCK))
        throw ErrnoException(ErrorCodes::CANNOT_OPEN_FILE, "Cannot create pipe");
#else
    /// macOS has no pipe2; create the pipe and set O_NONBLOCK on both ends.
    if (-1 == pipe(pipe_fd))
        throw ErrnoException(ErrorCodes::CANNOT_OPEN_FILE, "Cannot create pipe");
    for (int pipe_end_fd : pipe_fd)
    {
        int flags = fcntl(pipe_end_fd, F_GETFL, 0);
        if (-1 == flags || -1 == fcntl(pipe_end_fd, F_SETFL, flags | O_NONBLOCK))
            throw ErrnoException(ErrorCodes::CANNOT_OPEN_FILE, "Cannot make pipe non-blocking");
    }
#endif

    epoll.add(pipe_fd[0]);
    epoll.add(timer.getDescriptor());
}

bool RemoteQueryExecutorReadContext::read()
{
    resume();
    return !isInProgress();
}

bool RemoteQueryExecutorReadContext::checkBeforeTaskResume()
{
    return !is_in_progress.load(std::memory_order_relaxed) || checkTimeout();
}

void RemoteQueryExecutorReadContext::Task::run(AsyncCallback async_callback, SuspendCallback suspend_callback) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    read_context.executor.sendQueryUnlocked(ClientInfo::QueryKind::SECONDARY_QUERY, async_callback);
    read_context.is_query_sent = true;

    if (read_context.suspend_when_query_sent)
        suspend_callback();

    if (read_context.executor.needToSkipUnavailableShard())
        return;

    while (true)
    {
        read_context.has_read_packet_part = PacketPart::None;

        if (read_context.read_packet_type_separately)
        {
            read_context.packet.type = read_context.executor.getConnections().receivePacketTypeUnlocked(async_callback);
            read_context.has_read_packet_part = PacketPart::Type;
            suspend_callback();
        }
        read_context.packet = read_context.executor.getConnections().receivePacketUnlocked(async_callback);
        read_context.has_read_packet_part = PacketPart::Body;
        suspend_callback();
    }
}

void RemoteQueryExecutorReadContext::processAsyncEvent(
    int fd, Poco::Timespan socket_timeout, AsyncEventTimeoutType type, const std::string & description, uint32_t events)
{
    connection_fd = fd;
    epoll.add(connection_fd, events);
    timeout = socket_timeout;
    timer.setRelative(socket_timeout);
    timeout_type = type;
    connection_fd_description = description;
    is_in_progress.store(true);
}

void RemoteQueryExecutorReadContext::clearAsyncEvent()
{
    epoll.remove(connection_fd);
    timer.reset();
    is_in_progress.store(false);
}

bool RemoteQueryExecutorReadContext::checkTimeout(bool blocking)
{
    /// Wait for epoll will not block if it was polled externally.
    epoll_event events[3];
    events[0].data.fd = events[1].data.fd = events[2].data.fd = -1;

    size_t num_events = epoll.getManyReady(3, events, blocking ? -1 : 0);

    bool is_socket_ready = false;
    bool is_timer_ready = false;

    for (size_t i = 0; i < num_events; ++i)
    {
        if (events[i].data.fd == connection_fd)
            is_socket_ready = true;
        if (events[i].data.fd == timer.getDescriptor())
            is_timer_ready = true;
        if (events[i].data.fd == pipe_fd[0])
            is_pipe_alarmed = true;
    }

    if (is_pipe_alarmed)
        return false;

    /// Timer readiness is only meaningful together with socket readiness observed in the
    /// SAME wake: if both are ready the packet is delivered and no timeout happened, so
    /// the observation must not be remembered as connection state.
    if (is_timer_ready && !is_socket_ready)
    {
        /// A timeout is declared for this connection; cancelBefore relies on this to skip
        /// waiting for a pending packet that can no longer arrive within the timeout.
        is_timeout_declared = true;
        /// Socket timeout. Drain it in case of error, or it may be hide by timeout exception.
        timer.drain();
        const String exception_message = getSocketTimeoutExceededMessageByTimeoutType(timeout_type, timeout, connection_fd_description);
        throw NetException(ErrorCodes::SOCKET_TIMEOUT, exception_message);
    }

    return true;
}

void RemoteQueryExecutorReadContext::cancelBefore()
{
    /// One should not try to wait for the current packet here in case of
    /// timeout because this will exceed the timeout.
    /// Anyway if the timeout is exceeded, then the connection will be shutdown
    /// (disconnected), so it will not left in an unsynchronised state.
    bool send_cancel = false;
    if (!is_timeout_declared)
    {
        /// If query wasn't sent, just complete sending it.
        if (!is_query_sent)
            suspend_when_query_sent = true;

        /// Wait for current pending packet, to avoid leaving connection in unsynchronised state.
        /// Unless the caller told us not to, because the connection will be disconnected rather than
        /// reused. The query is still sent in full, so that `Cancel` never lands in the middle of it.
        while (is_in_progress.load(std::memory_order_relaxed) && !(is_query_sent && skip_drain_on_cancel.load(std::memory_order_relaxed)))
        {
            checkTimeout(/* blocking= */ true);
            resumeUnlocked();
        }

        /// The wait was skipped: destroying the coroutine mid-packet disconnects the connection, so send `Cancel` here.
        send_cancel = is_in_progress.load(std::memory_order_relaxed) && !cancel_sent;
    }

    /// Send something to pipe to cancel executor waiting.
    uint64_t buf = 0;
    while (-1 == write(pipe_fd[1], &buf, sizeof(buf)))
    {
        if (errno == EAGAIN)
            break;

        if (errno != EINTR)
            throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_SOCKET, "Cannot write to pipe");
    }

    /// After the wakeup, which a failed write must not skip.
    if (send_cancel)
    {
        cancel_sent = true;
        executor.getConnections().sendCancel(/* no_wait= */ true);
    }
}

RemoteQueryExecutorReadContext::~RemoteQueryExecutorReadContext()
{
    /// connection_fd is closed by Poco::Net::Socket or Epoll
    if (pipe_fd[0] != -1)
    {
        [[maybe_unused]] int err = close(pipe_fd[0]);
        chassert(!err || errno == EINTR);
    }
    if (pipe_fd[1] != -1)
    {
        [[maybe_unused]] int err = close(pipe_fd[1]);
        chassert(!err || errno == EINTR);
    }
}

UInt64 RemoteQueryExecutorReadContext::getPacketType() const
{
    chassert(hasReadTillPacketType());
    return packet.type;
}

Packet RemoteQueryExecutorReadContext::getPacket()
{
    chassert(hasReadPacket());

    Packet p{std::move(packet)};
    has_read_packet_part = PacketPart::None;
    return p;
}

}
#endif
