#include <IO/HTTPRequestThrottler.h>
#include <Common/FiberLocal.h>
#include <Common/Stopwatch.h>

#include <algorithm>

namespace DB
{

namespace
{

/// Per fiber: a request that yields in the SDK retry sleep must keep its weight when it resumes on another thread.
constinit FiberLocal<size_t, FiberLocalSlot::HTTP_REQUEST_WEIGHT, size_t{1}> current_http_request_weight;

}

HTTPRequestWeightScope::HTTPRequestWeightScope(size_t weight)
    : previous_weight(current_http_request_weight)
{
    current_http_request_weight = std::max<size_t>(weight, 1);
}

HTTPRequestWeightScope::~HTTPRequestWeightScope()
{
    current_http_request_weight = previous_weight;
}

size_t HTTPRequestWeightScope::getCurrentWeight()
{
    return current_http_request_weight;
}

void HTTPRequestThrottler::throttleImpl(
        const ThrottlerPtr & throttler,
        ProfileEvents::Event blocked_event,
        ProfileEvents::Event disk_amount_event,
        ProfileEvents::Event disk_blocked_event,
        ProfileEvents::Event disk_sleep_event,
        size_t weight) const
{
    if (throttler)
    {
        Stopwatch sleep_watch;
        bool blocked = throttler->throttle(weight); // Throttles and updates non Disk* profile events internally
        if (blocked && blocked_event != ProfileEvents::end())
            ProfileEvents::increment(blocked_event); // This is both for non-disk and disk
        if (disk_amount_event != ProfileEvents::end())
            ProfileEvents::increment(disk_amount_event, weight);
        if (blocked && disk_blocked_event != ProfileEvents::end())
            ProfileEvents::increment(disk_blocked_event); // This is only for disk
        if (blocked && disk_sleep_event != ProfileEvents::end())
            ProfileEvents::increment(disk_sleep_event, sleep_watch.elapsedMicroseconds());
    }
}

}
