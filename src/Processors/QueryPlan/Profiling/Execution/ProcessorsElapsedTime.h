#pragma once

#include <Common/VectorWithMemoryTracking.h>

#include <base/types.h>

namespace DB
{

struct ProcessorsElapsedTime
{
    static constexpr size_t max_times_of_first_processors = 1024;

    UInt64 num_processors = 0;
    UInt64 sum_ns = 0;
    UInt64 min_ns = 0;
    UInt64 max_ns = 0;
    VectorWithMemoryTracking<UInt64> times_of_first_processors_ns;
};

[[nodiscard]] UInt64 getMedianElapsedTime(const ProcessorsElapsedTime & time);

}
