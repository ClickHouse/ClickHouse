#include <Processors/Executors/Runtime/V2/Engine/Queues/AsyncWaitQueue.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Invariants.h>

#include <algorithm>
#include <chrono>
#include <mutex>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace Runtime::V2
{

#if defined(OS_LINUX) || defined(OS_DARWIN)

namespace
{

constexpr size_t max_events = 16;

}

class AsyncWaitQueue::Deadlines
{
    using Clock = std::chrono::steady_clock;
    using Queue = MultiMapWithMemoryTracking<Clock::time_point, ExecutingProcessor *>;

public:
    void arm(ExecutingProcessor * processor, int64_t timeout_ms)
    {
        drop(processor);
        index[processor] = queue.emplace(Clock::now() + std::chrono::milliseconds(timeout_ms), processor);
    }

    void drop(ExecutingProcessor * processor)
    {
        if (auto it = index.find(processor); it != index.end())
        {
            queue.erase(it->second);
            index.erase(it);
        }
    }

    [[nodiscard]] std::optional<Clock::time_point> next() const
    {
        if (queue.empty())
            return std::nullopt;

        return queue.begin()->first;
    }

    ExecutingProcessor * popExpired()
    {
        if (queue.empty())
            return nullptr;

        auto it = queue.begin();
        auto [deadline, processor] = *it;

        if (deadline > Clock::now())
            return nullptr;

        queue.erase(it);
        index.erase(processor);
        return processor;
    }

private:
    Queue queue;
    UnorderedMapWithMemoryTracking<ExecutingProcessor *, Queue::iterator> index;
};

void AsyncWaitQueue::unregister(ExecutingProcessor * processor)
{
    auto it = fds.find(processor);
    if (it == fds.end())
        Wyrd::abort("Processor {} is not registered in the wait queue", processor->processor->getUniqID());

    epoll.remove(it->second);
    fds.erase(it);
    deadlines->drop(processor);
}

void AsyncWaitQueue::updateTimer()
{
    auto next = deadlines->next();
    if (!next)
    {
        timer_signal.reset();
        return;
    }

    auto us_until_deadline = std::chrono::duration_cast<std::chrono::microseconds>(*next - std::chrono::steady_clock::now()).count();
    timer_signal.setRelative(std::max<int64_t>(1, us_until_deadline));
}

size_t AsyncWaitQueue::collectExpired(std::span<ExecutingProcessor *> out)
{
    size_t fired = 0;
    while (fired < out.size())
    {
        ExecutingProcessor * expired = deadlines->popExpired();
        if (!expired)
            break;

        unregister(expired);
        expired->status.store(ExecutingProcessor::Status::AsyncReady);
        out[fired++] = expired;
    }

    updateTimer();
    return fired;
}

size_t AsyncWaitQueue::collectFired(std::span<const epoll_event> events, std::span<ExecutingProcessor *> out)
{
    if (events.empty())
        return 0;

    std::lock_guard lock(mutex);

    size_t fired = 0;
    bool timer_fired = false;
    for (const auto & event : events)
    {
        void * ptr = event.data.ptr;

        if (ptr == &wakeup_signal)
            continue;

        if (ptr == &timer_signal)
        {
            timer_signal.drain();
            timer_fired = true;
            continue;
        }

        auto * processor = static_cast<ExecutingProcessor *>(ptr);
        unregister(processor);
        processor->status.store(ExecutingProcessor::Status::AsyncReady);
        out[fired] = processor;
        ++fired;
    }

    if (timer_fired)
        fired += collectExpired(out.subspan(fired));

    count.fetch_sub(fired);
    return fired;
}

AsyncWaitQueue::AsyncWaitQueue()
    : epoll(EpollNesting::PipelinePoller)
    , deadlines(std::make_unique<Deadlines>())
{
    epoll.add(wakeup_signal.fd(), &wakeup_signal);
    epoll.add(timer_signal.getDescriptor(), &timer_signal);
    Wyrd::setName(mutex, "async_wait.mutex");
    Wyrd::setName(count, "async_wait.count");
    Wyrd::setName(is_polled, "async_wait.is_polled");
}

AsyncWaitQueue::~AsyncWaitQueue() = default;

bool AsyncWaitQueue::add(const PollRequest & request)
{
    if (!fds.emplace(request.processor, request.fd).second)
        Wyrd::abort("Processor {} is already registered in the wait queue", request.processor->processor->getUniqID());

    epoll.add(request.fd, request.processor, request.events);

    const bool has_timeout = request.timeout_ms >= 0;
    if (has_timeout)
        deadlines->arm(request.processor, request.timeout_ms);

    return has_timeout;
}

void AsyncWaitQueue::pushMany(std::span<const PollRequest> requests)
{
    if (requests.empty())
        return;

    std::lock_guard lock(mutex);

    bool armed = false;
    for (const auto & request : requests)
        armed |= add(request);

    count.fetch_add(requests.size());

    if (armed)
        updateTimer();
}

size_t AsyncWaitQueue::tryPopFired(std::span<ExecutingProcessor *> out)
{
    if (is_polled.load() || is_polled.exchange(true))
        return 0;

    size_t fired = 0;
    if (count.load() > 0)
    {
        epoll_event events[max_events]{};
        const size_t num_events = epoll.getManyReady(static_cast<int>(std::min(max_events, out.size())), events, 0);
        fired = collectFired(std::span(events).first(num_events), out);
    }

    is_polled.store(false);
    return fired;
}

size_t AsyncWaitQueue::popFired(std::span<ExecutingProcessor *> out)
{
    if (is_polled.load() || is_polled.exchange(true))
        return 0;

    size_t fired = 0;
    if (count.load() > 0)
    {
        epoll_event events[max_events]{};
        const size_t num_events = epoll.getManyReady(static_cast<int>(std::min(max_events, out.size())), events, -1);
        wakeup_signal.drain();
        fired = collectFired(std::span(events).first(num_events), out);
    }

    is_polled.store(false);
    return fired;
}

void AsyncWaitQueue::wakeup()
{
    wakeup_signal.notify();
}

size_t AsyncWaitQueue::size() const
{
    return count.load();
}

#else

void AsyncWaitQueue::pushMany(std::span<const PollRequest> requests)
{
    if (!requests.empty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Async processors are not supported on this platform");
}

#endif

}

}
