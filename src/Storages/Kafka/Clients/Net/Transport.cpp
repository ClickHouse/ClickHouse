#include <Storages/Kafka/Clients/Net/Transport.h>

#include <base/defines.h>
#include <base/errnoToString.h>

#include <fcntl.h>
#include <poll.h>
#include <unistd.h>

namespace DB::Kafka::Net
{

namespace
{

/// The innermost scope of the thread.
thread_local const InterruptionScope * current_interruption_scope = nullptr;

}

InterruptionScope::InterruptionScope(const std::atomic<bool> & flag_)
    : flag(flag_)
    , outer(current_interruption_scope)
{
    current_interruption_scope = this;
}

InterruptionScope::~InterruptionScope()
{
    current_interruption_scope = outer;
}

bool InterruptionScope::isRequested()
{
    for (const auto * scope = current_interruption_scope; scope; scope = scope->outer)
        if (scope->flag.load())
            return true;
    return false;
}

void InterruptionScope::throwIfRequested(std::string_view operation)
{
    if (isRequested())
        throw Exception(ErrorKind::Wakeup, "{} interrupted: the caller is being stopped", operation);
}

WakeupSource::WakeupSource()
{
    int fds[2];
#ifndef OS_DARWIN
    if (::pipe2(fds, O_CLOEXEC | O_NONBLOCK) != 0)
        throw Exception(ErrorKind::Connection, "Cannot create pipe: {}", errnoToString());
#else
    if (::pipe(fds) != 0)
        throw Exception(ErrorKind::Connection, "Cannot create pipe: {}", errnoToString());
    for (int fd : fds)
    {
        ::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL) | O_NONBLOCK);
        ::fcntl(fd, F_SETFD, FD_CLOEXEC);
    }
#endif
    read_fd = fds[0];
    write_fd = fds[1];
}

WakeupSource::~WakeupSource()
{
    if (read_fd >= 0)
    {
        [[maybe_unused]] int err = ::close(read_fd);
        chassert(!err);
    }
    if (write_fd >= 0)
    {
        [[maybe_unused]] int err = ::close(write_fd);
        chassert(!err);
    }
}

void WakeupSource::wakeup()
{
    generation.fetch_add(1);
    const char byte = 1;
    /// Non-blocking write; a full pipe already guarantees pending wakeups.
    [[maybe_unused]] ssize_t rc = ::write(write_fd, &byte, 1);
}

void WakeupSource::notify() const
{
    const char byte = 1;
    /// The same write as in `wakeup`, without a new generation: the waits wake up, see that nothing
    /// was meant for them, and continue, except for the ones whose `InterruptionScope` has its flag set.
    [[maybe_unused]] ssize_t rc = ::write(write_fd, &byte, 1);
}

void WakeupSource::drain() const
{
    char buf[64];
    while (::read(read_fd, buf, sizeof(buf)) > 0)
    {
    }
}

bool waitAnyReadable(const std::vector<Transport *> & transports, const Deadline & deadline, const WakeupSource * wakeup)
{
    /// The same slicing as in `TCPTransport::waitReady`: bounds the latency of a lost wakeup race.
    static constexpr std::chrono::milliseconds poll_slice{100};

    const UInt64 start_generation = wakeup ? wakeup->getGeneration() : 0;
    std::vector<pollfd> fds;
    for (;;)
    {
        /// Covers the data that is already buffered above the socket (TLS) too.
        for (auto * transport : transports)
            if (transport->readable())
                return true;

        if (wakeup && wakeup->getGeneration() != start_generation)
        {
            wakeup->drain();
            throw Exception(ErrorKind::Wakeup, "Waiting for a response was interrupted by wakeup()");
        }
        InterruptionScope::throwIfRequested("Waiting for a response");
        if (deadline.expired())
            return false;

        fds.clear();
        for (auto * transport : transports)
        {
            const int fd = transport->getPollFD();
            if (fd >= 0)
                fds.push_back({fd, POLLIN, 0});
        }
        /// Nothing can become readable: transports without a descriptor are not going to change.
        if (fds.empty())
            return false;
        if (wakeup)
            fds.push_back({wakeup->getFd(), POLLIN, 0});

        const auto slice = deadline.remainingClamped(poll_slice);
        /// The count is the number of the brokers that are waited for, plus one. `nfds_t` is 32-bit on macOS.
        const int rc = ::poll(fds.data(), static_cast<nfds_t>(fds.size()), static_cast<int>(slice.count()));
        if (rc < 0 && errno != EINTR)
            throw Exception(ErrorKind::Connection, "poll() failed: {}", errnoToString());
        if (rc > 0 && wakeup && (fds.back().revents & POLLIN) != 0)
            wakeup->drain();
    }
}

}
