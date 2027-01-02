#pragma once

#include <Common/IntervalTree.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <optional>
#include <span>

namespace DB
{

enum class RangeHashedDictionaryLookupStrategy : uint8_t
{
    min,
    max
};

template <typename T>
class RangeDictionaryIndex
{
public:
    using IntervalStorageType = T;

    void emplace(Interval<T> interval, size_t value_index)
    {
        ranges.push_back({interval, value_index});
    }

    void build(RangeHashedDictionaryLookupStrategy strategy);

    [[nodiscard]] bool has(T point) const
    {
        if (!candidate_count || !(ranges.front().interval.left <= point))
            return false;
        if (point <= ranges.front().interval.right)
            return true;
        if (has_continuous_coverage && point <= ranges[candidate_count - 1].interval.right)
            return true;

        const auto candidates = std::span(ranges).first(candidate_count);
        if (lookup_strategy == RangeHashedDictionaryLookupStrategy::min)
            return findMin(candidates, point).has_value();
        return findResumed(point).has_value() || findLatest(candidates, point).has_value();
    }

    [[nodiscard]] std::optional<size_t> find(T point) const
    {
        if (!candidate_count || !(ranges.front().interval.left <= point))
            return std::nullopt;

        const auto candidates = std::span(ranges).first(candidate_count);
        if (lookup_strategy == RangeHashedDictionaryLookupStrategy::min)
            return findMin(candidates, point);
        if (const auto latest = findLatest(candidates, point))
            return latest;
        return findResumed(point);
    }

    [[nodiscard]] size_t getSizeInBytes() const
    {
        return ranges.capacity() * sizeof(Entry) + resumptions.capacity() * sizeof(Resumption);
    }

    [[nodiscard]] auto begin() const { return ranges.begin(); }
    [[nodiscard]] auto end() const { return ranges.end(); }

private:
    struct Entry
    {
        Interval<T> interval;
        size_t value_index;
    };

    struct Resumption
    {
        T expired_right;
        size_t range_index;
    };

    VectorWithMemoryTracking<Entry> ranges;
    VectorWithMemoryTracking<Resumption> resumptions;
    size_t candidate_count = 0;
    bool has_continuous_coverage = false;
    RangeHashedDictionaryLookupStrategy lookup_strategy = RangeHashedDictionaryLookupStrategy::min;

    void collectMinCandidates();

    static std::optional<size_t> findMin(std::span<const Entry> candidates, T point)
    {
        if (point <= candidates.front().interval.right)
            return candidates.front().value_index;

        const auto it = std::ranges::lower_bound(candidates, point, {}, [](const auto & entry) { return entry.interval.right; });
        if (it != candidates.end() && it->interval.left <= point)
            return it->value_index;
        return std::nullopt;
    }

    void buildResumptions();

    static std::optional<size_t> findLatest(std::span<const Entry> candidates, T point)
    {
        if (candidates.back().interval.contains(point))
            return candidates.back().value_index;

        const auto next = std::ranges::upper_bound(candidates, point, {}, [](const auto & entry) { return entry.interval.left; });
        const auto & latest = *std::prev(next);
        if (point <= latest.interval.right)
            return latest.value_index;
        return std::nullopt;
    }

    std::optional<size_t> findResumed(T point) const
    {
        const auto it = std::ranges::lower_bound(resumptions, point, {}, &Resumption::expired_right);
        if (it != resumptions.begin())
        {
            const auto & resumed = ranges[std::prev(it)->range_index];
            if (point <= resumed.interval.right)
                return resumed.value_index;
        }
        return std::nullopt;
    }
};

}
