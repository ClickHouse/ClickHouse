#pragma once

#include <tuple>

#include <Common/AsyncCallback.h>
#include <Common/NetException.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Poco/Net/Socket.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int SOCKET_TIMEOUT;
}

/// While a send to the socket or a receive from it would block, the CPU lease of the current thread is parked.
/// `buffers` are the owners of the async callback of the socket: a `Connection`, or the socket buffers themselves.
/// No other thread may use the socket meanwhile, because the buffers switch it to the non-blocking mode.
template <typename... Buffers>
class ParkCPUOnBlockedSocket
{
public:
    explicit ParkCPUOnBlockedSocket(const Poco::Net::Socket * socket, Buffers &... buffers_)
        : buffers(buffers_...)
    {
        if (!getCurrentCPUSlot() || !socket || !socket->impl()->supportsExternalPolling())
            return;

        is_set = true;
        setAsyncCallback([socket](int, Poco::Timespan timeout, AsyncEventTimeoutType, const std::string & description, uint32_t events)
        {
            CPULeaseParkGuard cpu_park;
            const bool is_send = events & AsyncEvent::WRITE;
            /// Zero is no timeout for a socket and an immediate return for `poll`.
            const auto poll_timeout = timeout.totalMicroseconds() > 0 ? timeout : Poco::Timespan(-1);
            if (!socket->impl()->poll(poll_timeout, is_send ? Poco::Net::Socket::SELECT_WRITE : Poco::Net::Socket::SELECT_READ))
                throw NetException(ErrorCodes::SOCKET_TIMEOUT, "Timeout exceeded while {} {} ({} ms)",
                    is_send ? "writing to" : "reading from", description, timeout.totalMilliseconds());
        });
    }

    ~ParkCPUOnBlockedSocket()
    {
        if (is_set)
            setAsyncCallback({});
    }

    ParkCPUOnBlockedSocket(const ParkCPUOnBlockedSocket &) = delete;
    ParkCPUOnBlockedSocket & operator=(const ParkCPUOnBlockedSocket &) = delete;

private:
    void setAsyncCallback(const AsyncCallback & async_callback)
    {
        std::apply([&](Buffers &... buffer) { (buffer.setAsyncCallback(async_callback), ...); }, buffers);
    }

    std::tuple<Buffers &...> buffers;
    bool is_set = false;
};

template <typename... Buffers>
ParkCPUOnBlockedSocket(const Poco::Net::Socket *, Buffers &...) -> ParkCPUOnBlockedSocket<Buffers...>;

}
