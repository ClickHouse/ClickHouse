#pragma once

#include <atomic>
#include <chrono>

namespace DB
{

/// The system clock that never goes back: when the system time is set back, it stands still until the system time catches up.
class MonotonicClock
{
public:
    explicit MonotonicClock(std::chrono::system_clock::time_point start_time = std::chrono::system_clock::now());

    [[nodiscard]] std::chrono::system_clock::time_point now() const;

private:
    mutable std::atomic<std::chrono::system_clock::time_point> last_time;
};

}
