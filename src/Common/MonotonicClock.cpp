#include <Common/MonotonicClock.h>

namespace DB
{

MonotonicClock::MonotonicClock(std::chrono::system_clock::time_point start_time_)
    : start_time(start_time_)
    , steady_start_time(std::chrono::steady_clock::now())
{
}

std::chrono::system_clock::time_point MonotonicClock::now() const
{
    const auto elapsed = std::chrono::steady_clock::now() - steady_start_time;
    return start_time + std::chrono::duration_cast<std::chrono::system_clock::duration>(elapsed);
}

}
