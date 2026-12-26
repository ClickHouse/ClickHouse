#pragma once

#include <chrono>

namespace DB
{

/// A clock that starts at the given time and then runs by a monotonic clock, so it never goes back.
class MonotonicClock
{
public:
    explicit MonotonicClock(std::chrono::system_clock::time_point start_time_);

    [[nodiscard]] std::chrono::system_clock::time_point now() const;

private:
    const std::chrono::system_clock::time_point start_time;
    const std::chrono::steady_clock::time_point steady_start_time;
};

}
