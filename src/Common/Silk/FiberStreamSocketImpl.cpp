#include <Common/Silk/FiberStreamSocketImpl.h>

#if USE_SILK

#include <Common/Exception.h>
#include <Common/FailPoint.h>

#include <base/MemorySanitizer.h>

#include <Poco/Exception.h>
#include <Poco/Net/NetException.h>
#include <Poco/Net/StreamSocket.h>
#include <Poco/Timestamp.h>

#include <silk/fibers/fiber.h>
#include <silk/fibers/future.h>

#include <cerrno>

#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char silk_fiber_socket_send_timeout_expires_after_write[];
}
}

namespace Silk
{

void throwIoError(int code, const char * operation)
{
    if (code == ECONNRESET || code == ECONNABORTED || code == ETIMEDOUT)
        Poco::Net::SocketImpl::error(code);
    else
        Poco::Net::SocketImpl::error(code, operation);
}

FiberStreamSocketImpl::FiberStreamSocketImpl(int sockfd)
    : Poco::Net::StreamSocketImpl(sockfd)
{
}

void FiberStreamSocketImpl::connect(const Poco::Net::SocketAddress & address)
{
    connect(address, Poco::Timespan(-1));
}

void FiberStreamSocketImpl::connect(const Poco::Net::SocketAddress & address, const Poco::Timespan & timeout)
{
    if (sockfd() == POCO_INVALID_SOCKET)
        init(address.af());

    silk::FiberScheduler::IoFuture future;
    silk::FiberScheduler::connect(sockfd(), address.addr(), address.length(), &future);

    int r = 0;
    const Poco::Timestamp::TimeDiff timeout_us = timeout.totalMicroseconds();
    if (timeout_us >= 0)
    {
        r = silk::FiberFuture::waitWithTimeout(&future, static_cast<uint64_t>(timeout_us) * 1000);
        if (r == ETIMEDOUT)
        {
            future.cancel();
            (void)future.wait();
        }
    }
    else
    {
        r = future.wait();
    }

    if (r)
        error(r, address.toString());
}

bool FiberStreamSocketImpl::pollImpl(Poco::Timespan & timeout, int mode)
{
    uint32_t events = 0;
    if (mode & SELECT_READ)
        events |= POLLIN;
    if (mode & SELECT_WRITE)
        events |= POLLOUT;
    if (mode & SELECT_ERROR)
        events |= POLLERR;

    uint64_t triggered = 0;
    silk::FiberScheduler::IoFuture poll_future;
    silk::FiberScheduler::poll(sockfd(), events, &triggered, &poll_future);

    const Poco::Timestamp started;
    int r = 0;
    const Poco::Timestamp::TimeDiff timeout_us = timeout.totalMicroseconds();
    if (timeout_us >= 0)
    {
        r = silk::FiberFuture::waitWithTimeout(&poll_future, static_cast<uint64_t>(timeout_us) * 1000);
        if (r == ETIMEDOUT)
        {
            poll_future.cancel();
            (void)poll_future.wait();
            timeout = 0;
            return false;
        }
    }
    else
    {
        r = poll_future.wait();
    }

    const Poco::Timespan elapsed = Poco::Timestamp() - started;
    timeout = (elapsed < timeout) ? (timeout - elapsed) : Poco::Timespan(0);

    if (r)
        throwIoError(r, "poll");

    return triggered != 0;
}

int FiberStreamSocketImpl::waitForSendOrReceive(Poco::Timespan & timeout, int mode)
{
    if ((mode & (SELECT_READ | SELECT_WRITE)) == 0)
        throw DB::Exception(
            DB::ErrorCodes::LOGICAL_ERROR, "Silk::FiberStreamSocketImpl::waitForSendOrReceive needs SELECT_READ, SELECT_WRITE or both");

    /// A fiber poll can complete after a zero timeout even when the socket is ready.
    const Poco::Timestamp::TimeDiff timeout_us = timeout.totalMicroseconds();
    if (timeout_us == 0)
        return StreamSocketImpl::waitForSendOrReceive(timeout, mode);
    if (sockfd() == POCO_INVALID_SOCKET)
        throw Poco::Net::InvalidSocketException();

    uint32_t events = 0;
    if (mode & SELECT_READ)
        events |= POLLIN;
    if (mode & SELECT_WRITE)
        events |= POLLOUT;

    uint64_t triggered = 0;
    silk::FiberScheduler::IoFuture poll_future;
    silk::FiberScheduler::poll(sockfd(), events, &triggered, &poll_future);

    const Poco::Timestamp started;
    int r = 0;
    if (timeout_us > 0)
    {
        r = silk::FiberFuture::waitWithTimeout(&poll_future, static_cast<uint64_t>(timeout_us) * 1000);
        if (r == ETIMEDOUT)
        {
            poll_future.cancel();
            /// The poll can complete between the timeout and the cancel: then its events count.
            r = poll_future.wait();
            if (r != 0 || triggered == 0)
            {
                timeout = 0;
                return 0;
            }
        }
        const Poco::Timespan elapsed = Poco::Timestamp() - started;
        timeout = (elapsed < timeout) ? (timeout - elapsed) : Poco::Timespan(0);
    }
    else
    {
        r = poll_future.wait();
    }
    if (r)
        error(r, "poll");

    if (triggered & POLLNVAL)
        throw Poco::Net::InvalidSocketException();
    int ready = 0;
    if (triggered & (POLLERR | POLLHUP))
        ready = mode & (SELECT_READ | SELECT_WRITE);
    if (triggered & POLLIN)
        ready |= SELECT_READ;
    if (triggered & POLLOUT)
        ready |= SELECT_WRITE;
    return ready;
}

int FiberStreamSocketImpl::sendBytes(const void * buffer, int length, int flags)
{
    if (flags != 0)
        throw DB::Exception(
            DB::ErrorCodes::LOGICAL_ERROR,
            "Silk::FiberStreamSocketImpl::sendBytes: non-zero flags ({}) not supported",
            flags);

    chassert(getBlocking());

    int total = 0;
    const char * ptr = static_cast<const char *>(buffer);
    Poco::Timespan remaining = getSendTimeout();
    const bool has_timeout = remaining.totalMicroseconds() > 0;

    while (total < length)
    {
        /// Checked before the next write is submitted: a write in flight completes into `future`, `bytes_written`
        /// and `iov` of this iteration, so it must not be abandoned by a throw.
        if (has_timeout && remaining.totalMicroseconds() <= 0)
            throw Poco::TimeoutException("Send timed out", peerAddress().toString());

        throttleSend(static_cast<size_t>(length - total), getBlocking());

        uint64_t bytes_written = 0;
        silk::FiberScheduler::IoFuture future;
        iovec iov{const_cast<char *>(ptr), static_cast<size_t>(length - total)};
        silk::FiberScheduler::write(sockfd(), &iov, 1, 0, &bytes_written, &future);

        int r = 0;
        if (has_timeout)
        {
            const Poco::Timestamp started;
            r = silk::FiberFuture::waitWithTimeout(
                &future,
                static_cast<uint64_t>(remaining.totalMicroseconds()) * 1000);
            if (r == ETIMEDOUT)
            {
                future.cancel();
                r = future.wait();
                if (r == ECANCELED)
                    throw Poco::TimeoutException("Send timed out", peerAddress().toString());
            }

            const Poco::Timespan elapsed = Poco::Timestamp() - started;
            remaining = (elapsed < remaining) ? (remaining - elapsed) : Poco::Timespan(0);

            /// As if the fiber resumed after the send timeout, which is not deterministic otherwise.
            /// Tests only: the pause blocks the scheduler thread.
            fiu_do_on(DB::FailPoints::silk_fiber_socket_send_timeout_expires_after_write,
            {
                remaining = Poco::Timespan(0);
                DB::FailPointInjection::pauseFailPoint(DB::FailPoints::silk_fiber_socket_send_timeout_expires_after_write);
            });
        }
        else
        {
            r = future.wait();
        }

        if (r)
            throwIoError(r, "send");

        useSendThrottlerBudget(static_cast<int>(bytes_written));

        total += static_cast<int>(bytes_written);
        ptr += bytes_written;
    }
    return total;
}

int FiberStreamSocketImpl::receiveBytes(void * buffer, int length, int flags)
{
    if (flags != 0)
        throw DB::Exception(
            DB::ErrorCodes::LOGICAL_ERROR,
            "Silk::FiberStreamSocketImpl::receiveBytes: non-zero flags ({}) not supported",
            flags);

    throttleRecv(static_cast<size_t>(length), getBlocking());

    uint64_t bytes_read = 0;
    silk::FiberScheduler::IoFuture future;
    iovec iov{buffer, static_cast<size_t>(length)};
    silk::FiberScheduler::read(sockfd(), &iov, 1, 0, &bytes_read, &future);

    Poco::Timespan timeout = getReceiveTimeout();
    int r = 0;
    if (timeout.totalMicroseconds() > 0)
    {
        r = silk::FiberFuture::waitWithTimeout(
            &future,
            static_cast<uint64_t>(timeout.totalMicroseconds()) * 1000);
        if (r == ETIMEDOUT)
        {
            future.cancel();
            r = future.wait();
            if (r == ECANCELED)
                throw Poco::TimeoutException("Receive timed out", peerAddress().toString());
        }
    }
    else
    {
        r = future.wait();
    }

    if (r)
        throwIoError(r, "recv");

    /// The bytes land in the buffer through an io_uring completion, which MemorySanitizer does not
    /// intercept the way it does the plain read/recv syscalls, so it still considers them
    /// uninitialized. Unpoison them explicitly, as the TLS path in `SecureFiberStreamSocketImpl`
    /// already does.
    /// TODO(mstetsyuk): should be done at Silk level.
    __msan_unpoison(buffer, bytes_read);

    useRecvThrottlerBudget(static_cast<int>(bytes_read));

    return static_cast<int>(bytes_read);
}

void FiberStreamSocketImpl::setBlocking(bool flag)
{
    if (!flag)
        throw DB::Exception(
            DB::ErrorCodes::LOGICAL_ERROR,
            "Non-blocking mode is not supported for Silk fibers aware sockets.");

    Poco::Net::StreamSocketImpl::setBlocking(flag);
}

}

#endif
