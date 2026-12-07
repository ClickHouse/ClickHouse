#include <Processors/QueryPlan/Profiling/Execution/ProcessorsElapsedTime.h>

#include <algorithm>
#include <numeric>

namespace DB
{

namespace
{

UInt64 elapsedTimeAt(const VectorWithMemoryTracking<UInt64> & sorted_times, UInt64 num_others, UInt64 mean_of_others, UInt64 index)
{
    const UInt64 num_below = std::lower_bound(sorted_times.begin(), sorted_times.end(), mean_of_others) - sorted_times.begin();
    if (index < num_below)
        return sorted_times[index];

    if (index < num_below + num_others)
        return mean_of_others;

    return sorted_times[index - num_others];
}

}

UInt64 getMedianElapsedTime(const ProcessorsElapsedTime & time)
{
    const UInt64 count = time.num_processors;
    if (count == 0)
        return 0;

    auto sorted_times = time.times_of_first_processors_ns;
    std::sort(sorted_times.begin(), sorted_times.end());

    const UInt64 num_others = count - sorted_times.size();
    const UInt64 sum_of_first = std::accumulate(sorted_times.begin(), sorted_times.end(), UInt64(0));
    const UInt64 mean_of_others = num_others == 0 ? 0 : (time.sum_ns - sum_of_first) / num_others;

    const UInt64 middle = elapsedTimeAt(sorted_times, num_others, mean_of_others, count / 2);
    if (count % 2 == 1)
        return middle;

    return (elapsedTimeAt(sorted_times, num_others, mean_of_others, count / 2 - 1) + middle) / 2;
}

}
