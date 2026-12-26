#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingProcessor.h>
#include <Processors/Executors/Runtime/V2/Pipeline/PollRequest.h>

#include <Common/Epoll.h>
#include <Common/TimerDescriptor.h>
#include <Common/WakeupFd.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Mutex.h>

#include <memory>
#include <span>

namespace DB
{

namespace Runtime::V2
{

#if defined(OS_LINUX) || defined(OS_DARWIN)

/// Processors that wait for an event; returns them once the event has happened.
class AsyncRequests
{
    class Deadlines;

    bool add(const PollRequest & request);
    void unregister(ExecutingProcessor * processor);
    void updateTimer();
    size_t collectExpired(std::span<ExecutingProcessor *> out);
    size_t collectFired(std::span<const epoll_event> events, std::span<ExecutingProcessor *> out);

public:
    AsyncRequests();
    ~AsyncRequests();

    void pushMany(std::span<const PollRequest> requests);
    size_t tryPopFired(std::span<ExecutingProcessor *> out);
    size_t popFired(std::span<ExecutingProcessor *> out);
    void wakeup();
    [[nodiscard]] size_t size() const;

private:
    Wyrd::Mutex mutex;
    Epoll epoll;
    UnorderedMapWithMemoryTracking<ExecutingProcessor *, int> fds;
    Wyrd::Atomic<size_t> count = 0;
    Wyrd::Atomic<bool> is_polled = false;

    std::unique_ptr<Deadlines> deadlines;
    TimerDescriptor timer_signal;
    WakeupFd wakeup_signal;
};

#else

class AsyncRequests
{
public:
    void pushMany(std::span<const PollRequest> requests);
    size_t tryPopFired(std::span<ExecutingProcessor *>) { return 0; }
    size_t popFired(std::span<ExecutingProcessor *>) { return 0; }
    void wakeup() {}
    [[nodiscard]] size_t size() const { return 0; }
};

#endif

}

}
