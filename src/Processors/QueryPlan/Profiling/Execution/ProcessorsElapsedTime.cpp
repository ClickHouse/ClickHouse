#include <Processors/QueryPlan/Profiling/Execution/ProcessorsElapsedTime.h>

#include <algorithm>

namespace DB
{

UInt64 getMedianElapsedTime(const ProcessorsElapsedTime & time)
{
    auto sorted_times = time.sampled_times_ns;
    if (sorted_times.empty())
        return 0;

    std::sort(sorted_times.begin(), sorted_times.end());

    const size_t count = sorted_times.size();
    const UInt64 middle = sorted_times[count / 2];
    if (count % 2 == 1)
        return middle;

    return (sorted_times[count / 2 - 1] + middle) / 2;
}

}
