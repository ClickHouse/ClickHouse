#include <Common/MonotonicClock.h>

#include <base/defines.h>

namespace DB
{

MonotonicClock::MonotonicClock(std::chrono::system_clock::time_point start_time)
    : last_time(start_time)
{
    chassert(last_time.is_lock_free());
}

std::chrono::system_clock::time_point MonotonicClock::now() const
{
    const auto system_time = std::chrono::system_clock::now();

    auto last = last_time.load();
    while (last < system_time)
    {
        if (last_time.compare_exchange_weak(last, system_time))
            return system_time;
    }

    return last;
}

}
