#pragma once

#if defined(OS_LINUX) || defined(OS_DARWIN) || defined(OS_SUNOS)

#include <atomic>
#include <Common/StackfulCoroutine.h>
#include <Common/TimerDescriptor.h>
#include <Common/Epoll.h>
#include <Common/AsyncTaskExecutor.h>
#include <Client/Connection.h>
#include <Client/IConnections.h>
#include <Poco/Timespan.h>

namespace Poco::Net
{
class Socket;
}

/// Grants the unit test access to checkTimeout/cancelBefore and to the receive-timeout state,
/// which are otherwise internal. Keep in sync with the struct name in
/// src/QueryPipeline/tests/gtest_remote_read_context_timeout_latch.cpp.
struct RemoteReadContextTestAccess;

namespace DB
{

class MultiplexedConnections;
class RemoteQueryExecutor;

class RemoteQueryExecutorReadContext : public AsyncTaskExecutor
{
public:
    /// fragment_trace_context_: the tracing context of the executor's fragment span, which the fiber
    /// runs inside (the executor owns and finishes that span; empty when the query is not traced).
    explicit RemoteQueryExecutorReadContext(
        RemoteQueryExecutor & executor_,
        bool suspend_when_query_sent_,
        bool read_packet_type_separately_,
        OpenTelemetry::TracingContextOnThread fragment_trace_context_);

    ~RemoteQueryExecutorReadContext() override;

    /// returns true if packet or packet has been read
    /// packet type is read separately if read_packet_type_separately is true
    bool read();

    bool isInProgress() const { return is_in_progress.load(std::memory_order_relaxed); }

    /// Cancel without waiting for the packet that is already in flight, once the query is sent.
    /// Only valid when the connection will be disconnected rather than returned to the pool, since
    /// it leaves the socket part-way through a packet.
    void skipDrainOnCancel() { skip_drain_on_cancel.store(true, std::memory_order_relaxed); }

    bool isCancelled() const { return AsyncTaskExecutor::isCancelled() || is_pipe_alarmed; }

    bool isQuerySent() const { return is_query_sent;  }

    bool isCancelSent() const { return cancel_sent; }

    int getFileDescriptor() const { return epoll.getFileDescriptor(); }

    Packet getPacket();

    UInt64 getPacketType() const;

    bool hasReadTillPacketType() const { return has_read_packet_part == PacketPart::Type; }

    bool hasReadPacket() const { return has_read_packet_part == PacketPart::Body; }

    bool readPacketTypeSeparately() const { return read_packet_type_separately; }

private:
    bool checkTimeout(bool blocking = false);

    bool checkBeforeTaskResume() override;
    void afterTaskResume() override {}

    void processAsyncEvent(int fd, Poco::Timespan socket_timeout, AsyncEventTimeoutType type, const std::string & description, uint32_t events) override;
    void clearAsyncEvent() override;

    void cancelBefore() override;

    struct Task : public AsyncTask
    {
        explicit Task(RemoteQueryExecutorReadContext & read_context_) : read_context(read_context_) {}

        RemoteQueryExecutorReadContext & read_context;

        void run(AsyncCallback async_callback, SuspendCallback suspend_callback) override;
    };

    /// true if no data has been received on the latest attempt to read
    std::atomic_bool is_in_progress = false;
    std::atomic_bool skip_drain_on_cancel = false;

    enum class PacketPart : uint8_t
    {
        None = 0,
        Type = 1,
        Body = 2
    };
    /// depending on read_packet_type_separately, possible value transitions are
    /// None -> Type -> Body -> None
    /// None -> Body -> None
    std::atomic<PacketPart> has_read_packet_part = PacketPart::None;
    Packet packet;

    RemoteQueryExecutor & executor;

    /// Here we have three descriptors we are going to wait:
    /// * connection_fd is a descriptor of connection. It may be changed in case of reading from several replicas.
    /// * timer is a timerfd descriptor to manually check socket timeout
    /// * pipe_fd is a pipe we use to cancel query and socket polling by executor.
    /// We put those descriptors into our own epoll which is used by external executor.
    TimerDescriptor timer;
    Poco::Timespan timeout;
    AsyncEventTimeoutType timeout_type{};
    /// Whether a receive timeout was DECLARED (timer fd ready while the socket was not),
    /// not merely whether the timer fd was ever observed ready.
    std::atomic_bool is_timeout_declared = false;
    int connection_fd = -1;
    int pipe_fd[2] = { -1, -1 };
    std::atomic_bool is_pipe_alarmed = false;

    Epoll epoll{EpollNesting::AsyncReadContext};

    std::string connection_fd_description;
    bool suspend_when_query_sent = false;
    bool is_query_sent = false;
    bool cancel_sent = false;
    const bool read_packet_type_separately = false;

    friend struct ::RemoteReadContextTestAccess;
};

}

#else

namespace DB
{
class RemoteQueryExecutorReadContext
{
public:
    void cancel() {}
    void setTimer() {}
    void skipDrainOnCancel() {}
    bool isCancelSent() const { return false; }
};

}
#endif
