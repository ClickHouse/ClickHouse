#include <Processors/QueryPlan/Profiling/Time/TimeIntervals.h>
#include <Common/VectorWithMemoryTracking.h>
#include <functional>
#include <queue>
#include <algorithm>

namespace DB
{

TimeIntervals collapseSortedIntervals(TimeIntervals sorted)
{
    size_t write = 0;
    for (size_t read = 0; read < sorted.size(); ++read)
    {
        if (write > 0 && sorted[read].start <= sorted[write - 1].end)
            sorted[write - 1].end = std::max(sorted[write - 1].end, sorted[read].end);
        else
        {
            sorted[write] = sorted[read];
            ++write;
        }
    }
    sorted.resize(write);
    return sorted;
}

TimeIntervals mergeSortedIntervals(const VectorWithMemoryTracking<TimeIntervals> & sorted_sequences)
{
    /// Cursor into one input sequence: which sequence, and the next unread position in it.
    struct Cursor
    {
        size_t sequence;
        size_t position;
    };

    size_t total = 0;
    for (const auto & sequence : sorted_sequences)
        total += sequence.size();

    /// Min-heap over the current head of each non-empty sequence, ordered by interval start.
    const auto later_start = [&](const Cursor & lhs, const Cursor & rhs)
    {
        return sorted_sequences[lhs.sequence][lhs.position].start
             > sorted_sequences[rhs.sequence][rhs.position].start;
    };

    VectorWithMemoryTracking<Cursor> initial;

    for (size_t i = 0; i < sorted_sequences.size(); ++i)
        if (!sorted_sequences[i].empty())
        initial.push_back({i, 0});

    std::priority_queue<Cursor, VectorWithMemoryTracking<Cursor>, decltype(later_start)> heads(later_start, std::move(initial));


    TimeIntervals merged;
    merged.reserve(total);
    while (!heads.empty())
    {
        Cursor current = heads.top();
        heads.pop();
        merged.push_back(sorted_sequences[current.sequence][current.position]);

        ++current.position;
        if (current.position < sorted_sequences[current.sequence].size())
            heads.push(current);
    }

    return merged;
}

TimeIntervals uniteSortedIntervals(const VectorWithMemoryTracking<TimeIntervals> & sorted_sequences)
{
    return collapseSortedIntervals(mergeSortedIntervals(sorted_sequences));
}

UInt64 totalIntervalsLength(const TimeIntervals & intervals)
{
    UInt64 total_length_ns = 0;
    for (const auto & interval : intervals)
        total_length_ns += interval.end - interval.start;
    return total_length_ns;
}

}
