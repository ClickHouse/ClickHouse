#include <Storages/Kafka/Clients/Net/TCPTransport.h>

#include <Common/DNSResolver.h>
#include <base/errnoToString.h>

#include <Poco/Exception.h>
#include <Poco/Net/SocketAddress.h>

#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>

/// macOS has no MSG_NOSIGNAL; Poco's initSocket sets SO_NOSIGPIPE there instead.
#if !defined(MSG_NOSIGNAL)
#define MSG_NOSIGNAL 0
#endif

namespace DB::Kafka::Net
{

namespace
{

/// Upper bound of one poll slice: bounds wakeup-race latency and keeps
/// deadline checks responsive without burning CPU.
constexpr std::chrono::milliseconds poll_slice{100};

[[noreturn]] void throwErrno(const String & what)
{
    throw Exception(ErrorKind::Connection, "{}: {}", what, errnoToString());
}

}

size_t AddressRotation::getStart(const String & endpoint, size_t count) const
{
    std::lock_guard lock(mutex);
    const auto it = starts.find(endpoint);
    /// The count of the addresses can change between the attempts: the name is resolved again.
    return it == starts.end() ? 0 : it->second % count;
}

void AddressRotation::setStart(const String & endpoint, size_t index)
{
    std::lock_guard lock(mutex);
    starts[endpoint] = index;
}

TCPTransport::TCPTransport(std::shared_ptr<const WakeupSource> wakeup, std::shared_ptr<AddressRotation> rotation)
    : wakeup_source(std::move(wakeup))
    , address_rotation(std::move(rotation))
{
    /// The default-constructed StreamSocket holds an uninitialized (closed)
    /// impl; the real socket is created by connect().
}

void TCPTransport::close()
{
    socket.close();
}

void TCPTransport::waitReady(short events, const Deadline & deadline, const char * op) /// NOLINT(google-runtime-int)
{
    const UInt64 start_generation = wakeup_source ? wakeup_source->getGeneration() : 0;
    for (;;)
    {
        if (wakeup_source && wakeup_source->getGeneration() != start_generation)
        {
            wakeup_source->drain();
            throw Exception(ErrorKind::Wakeup, "{} interrupted by wakeup()", op);
        }
        InterruptionScope::throwIfRequested(op);
        if (deadline.expired())
            throw Exception(ErrorKind::Timeout, "{} timed out", op);

        pollfd fds[2];
        fds[0] = {sockFd(), events, 0};
        nfds_t nfds = 1;
        if (wakeup_source)
        {
            fds[1] = {wakeup_source->getFd(), POLLIN, 0};
            nfds = 2;
        }

        const auto slice = deadline.remainingClamped(poll_slice);
        const int rc = ::poll(fds, nfds, static_cast<int>(slice.count()));
        if (rc < 0)
        {
            if (errno == EINTR)
                continue;
            throwErrno(fmt::format("{}: poll() failed", op));
        }
        if (rc == 0)
            continue; /// slice elapsed; loop re-checks deadline + wakeup
        if (wakeup_source && nfds == 2 && (fds[1].revents & POLLIN) != 0)
        {
            wakeup_source->drain();
            /// Generation check at loop top decides whether this wakeup is
            /// for us or a stale leftover.
            continue;
        }
        if ((fds[0].revents & (POLLERR | POLLHUP | POLLNVAL)) != 0 && (fds[0].revents & events) == 0)
            throw Exception(ErrorKind::Connection, "{}: connection reset by peer", op);
        if ((fds[0].revents & events) != 0)
            return;
    }
}

std::vector<Poco::Net::SocketAddress> TCPTransport::resolve(const String & host, UInt16 port)
{
    return DB::DNSResolver::instance().resolveAddressList(host, port);
}

void TCPTransport::connect(const String & host, UInt16 port, const Deadline & deadline)
{
    close();

    /// The name is resolved by `DNSResolver`, as everywhere in the server. An address, and a name that is
    /// in its cache (the cache is refreshed in the background), are answered at once. A name that is not
    /// there is a call of the system resolver, which neither the deadline nor a wakeup interrupts: with
    /// a name server that does not answer it takes as long as the resolver is configured to wait
    /// (`timeout` in `resolv.conf`, 5 seconds by default). A resolution within a deadline has to run in
    /// another thread, and it belongs to `DNSResolver`, for every client that connects by a name:
    /// https://github.com/ClickHouse/ClickHouse/issues/137322
    ///
    /// What is done here is that one operation waits for one resolution at most: no resolution is started
    /// after the deadline (the caller goes through the brokers of its list, and every one of them would
    /// wait for the resolver again), and a wakeup that comes during the resolution is not lost.
    const UInt64 start_generation = wakeup_source ? wakeup_source->getGeneration() : 0;
    InterruptionScope::throwIfRequested("Connect");
    if (deadline.expired())
        throw Exception(ErrorKind::Timeout, "Connect to {}:{} timed out before the resolution of the name", host, port);

    std::vector<Poco::Net::SocketAddress> addresses;
    std::optional<String> resolution_error;
    try
    {
        addresses = resolve(host, port);
    }
    catch (const Poco::Exception & e)
    {
        resolution_error = e.displayText();
    }

    /// `waitReady` looks only at the wakeups that come after it has started.
    if (wakeup_source && wakeup_source->getGeneration() != start_generation)
    {
        wakeup_source->drain();
        throw Exception(ErrorKind::Wakeup, "Connect interrupted by wakeup()");
    }
    if (resolution_error)
        throw Exception(ErrorKind::Connection, "Cannot resolve {}:{}: {}", host, port, *resolution_error);

    connectToAny(addresses, fmt::format("{}:{}", host, port), deadline);
}

void TCPTransport::connectToAny(
    const std::vector<Poco::Net::SocketAddress> & addresses, const String & endpoint, const Deadline & deadline)
{
    close();
    connected_address.reset();

    const size_t count = addresses.size();
    const bool rotate = address_rotation && count > 1;
    const size_t start = rotate ? address_rotation->getStart(endpoint, count) : 0;

    String last_error = "no addresses";
    for (size_t attempt = 0; attempt < count; ++attempt)
    {
        const size_t index = (start + attempt) % count;
        const auto & address = addresses[index];
        /// The address can take the rest of the time without an answer, and it can accept the connection
        /// and not answer after that. So the next attempt starts with the next address, until the peer
        /// proves to be a working broker (`confirmPeer`).
        if (rotate)
            address_rotation->setStart(endpoint, (index + 1) % count);

        /// A fresh socket per attempt: a failed non-blocking connect leaves the
        /// old one unusable. Poco creates it non-blocking in connectNB() and has
        /// already set SO_NOSIGPIPE where that is the mechanism (macOS/FreeBSD).
        socket = Poco::Net::StreamSocket();
        try
        {
            socket.connectNB(address);
            socket.setNoDelay(true);
        }
        catch (const Poco::Exception & e)
        {
            last_error = e.displayText();
            socket.close();
            continue;
        }
        ::fcntl(sockFd(), F_SETFD, FD_CLOEXEC);

        try
        {
            waitReady(POLLOUT, deadline, "Connect");
        }
        catch (...)
        {
            close();
            throw;
        }
        const int so_error = socket.impl()->socketError();
        if (so_error == 0)
        {
            if (rotate)
                connected_address = ConnectedAddress{endpoint, index};
            return;
        }
        last_error = fmt::format("connect(): {}", errnoToString(so_error));
        close();
    }
    throw Exception(ErrorKind::Connection, "Cannot connect to {}: {}", endpoint, last_error);
}

void TCPTransport::confirmPeer()
{
    if (address_rotation && connected_address)
        address_rotation->setStart(connected_address->endpoint, connected_address->index);
}

bool TCPTransport::readable()
{
    if (!isOpen())
        return false;
    pollfd pfd{sockFd(), POLLIN, 0};
    return ::poll(&pfd, 1, 0) > 0 && (pfd.revents & (POLLIN | POLLERR | POLLHUP)) != 0;
}

size_t TCPTransport::readSome(char * data, size_t size, const Deadline & deadline)
{
    /// Raw recv with an explicit EINTR retry instead of Poco's receiveBytes:
    /// on a non-blocking socket Poco throws on EINTR, and profiler signals
    /// would turn that into spurious connection failures.
    for (;;)
    {
        waitReady(POLLIN, deadline, "Read");
        const ssize_t n = ::recv(sockFd(), data, size, 0);
        if (n > 0)
            return static_cast<size_t>(n);
        if (n == 0)
            throw Exception(ErrorKind::Connection, "Connection closed by broker");
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
            continue;
        throwErrno("Socket recv() failed");
    }
}

void TCPTransport::writeAll(std::string_view data, const Deadline & deadline)
{
    size_t written = 0;
    while (written < data.size())
    {
        waitReady(POLLOUT, deadline, "Write");
        const ssize_t n = ::send(sockFd(), data.data() + written, data.size() - written, MSG_NOSIGNAL);
        if (n > 0)
        {
            written += static_cast<size_t>(n);
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR))
            continue;
        throwErrno("Socket send() failed");
    }
}

}
