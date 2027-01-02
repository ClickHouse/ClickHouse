#include <Dictionaries/RangeDictionaryIndex.h>
#include <base/extended_types.h>
#include <base/sort.h>
#include <base/types.h>

namespace DB
{

template <typename T>
void RangeDictionaryIndex<T>::build(RangeHashedDictionaryLookupStrategy strategy)
{
    resumptions.clear();
    lookup_strategy = strategy;
    const auto valid_end = std::partition(ranges.begin(), ranges.end(), [](const auto & entry)
    {
        return entry.interval.left <= entry.interval.right;
    });
    candidate_count = static_cast<size_t>(valid_end - ranges.begin());
    if (candidate_count < 2)
        return;

    ::sort(ranges.begin(), valid_end, [](const auto & lhs, const auto & rhs) { return lhs.interval < rhs.interval; });
    if (strategy == RangeHashedDictionaryLookupStrategy::min)
        collectMinCandidates();
    else
        buildResumptions();

    const auto candidates = std::span(ranges).first(candidate_count);
    has_continuous_coverage = std::adjacent_find(candidates.begin(), candidates.end(), [](const auto & lhs, const auto & rhs)
    {
        return lhs.interval.right < rhs.interval.left;
    }) == candidates.end();
}

template <typename T>
void RangeDictionaryIndex<T>::collectMinCandidates()
{
    size_t kept = 1;
    for (size_t i = 1; i < candidate_count; ++i)
    {
        if (ranges[i].interval.right <= ranges[kept - 1].interval.right)
            continue;
        if (i != kept)
            std::swap(ranges[i], ranges[kept]);
        ++kept;
    }
    candidate_count = kept;
}

template <typename T>
void RangeDictionaryIndex<T>::buildResumptions()
{
    const auto candidates = std::span(ranges).first(candidate_count);
    if (std::ranges::is_sorted(candidates, {}, [](const auto & entry) { return entry.interval.right; }))
        return;

    VectorWithMemoryTracking<size_t> active;
    auto expireLatest = [&]
    {
        const T right = ranges[active.back()].interval.right;
        active.pop_back();
        if (!active.empty() && (resumptions.empty() || resumptions.back().range_index != active.back()))
            resumptions.push_back({right, active.back()});
    };

    for (size_t i = 0; i < candidate_count; ++i)
    {
        const auto & interval = ranges[i].interval;
        while (!active.empty() && ranges[active.back()].interval.right < interval.left)
            expireLatest();
        while (!active.empty() && ranges[active.back()].interval.right <= interval.right)
            active.pop_back();
        active.push_back(i);
    }
    while (!active.empty())
        expireLatest();
}

template void RangeDictionaryIndex<Int32>::build(RangeHashedDictionaryLookupStrategy);
template void RangeDictionaryIndex<Int64>::build(RangeHashedDictionaryLookupStrategy);
template void RangeDictionaryIndex<Int128>::build(RangeHashedDictionaryLookupStrategy);
template void RangeDictionaryIndex<Int256>::build(RangeHashedDictionaryLookupStrategy);
template void RangeDictionaryIndex<Float32>::build(RangeHashedDictionaryLookupStrategy);
template void RangeDictionaryIndex<Float64>::build(RangeHashedDictionaryLookupStrategy);

}
