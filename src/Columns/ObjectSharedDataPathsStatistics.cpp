#include <Columns/ObjectSharedDataPathsStatistics.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <limits>
#include <tuple>

namespace DB
{

namespace
{

using PathCount = std::pair<size_t, std::string_view>;

void keepMostFrequent(VectorWithMemoryTracking<PathCount> & paths, size_t max_paths)
{
    if (paths.size() <= max_paths)
        return;

    /// More frequent first; for equal counts the smaller name first, so that the result does not depend on the order.
    const auto compare = [](const PathCount & left, const PathCount & right)
    {
        return std::tuple(right.first, left.second) < std::tuple(left.first, right.second);
    };
    std::nth_element(paths.begin(), paths.begin() + max_paths, paths.end(), compare);
    paths.resize(max_paths);
}

ColumnObject::Statistics::SharedDataPathsStatistics toStatistics(const VectorWithMemoryTracking<PathCount> & paths)
{
    ColumnObject::Statistics::SharedDataPathsStatistics result;
    result.reserve(paths.size());
    for (const auto & [count, path] : paths)
        result.emplace(path, count);
    return result;
}

}

ObjectSharedDataPathsCounter::ObjectSharedDataPathsCounter(size_t max_paths_)
    : max_paths(max_paths_)
    , capacity(max_paths_ <= std::numeric_limits<size_t>::max() / CAPACITY_FACTOR ? max_paths_ * CAPACITY_FACTOR : std::numeric_limits<size_t>::max())
{
}

void ObjectSharedDataPathsCounter::add(std::string_view path)
{
    if (approximate_counts)
    {
        approximate_counts->insert(path);
        return;
    }

    if (auto it = exact_counts.find(path); it != exact_counts.end())
    {
        ++it->second;
        return;
    }

    if (exact_counts.size() == capacity)
    {
        switchToApproximateCounting();
        approximate_counts->insert(path);
        return;
    }

    exact_counts.emplace(path, 1);
}

void ObjectSharedDataPathsCounter::switchToApproximateCounting()
{
    auto counts = std::make_unique<SpaceSaving<std::string_view, StringViewHash>>(capacity);
    for (const auto & [path, count] : exact_counts)
        counts->insert(path, count);
    approximate_counts = std::move(counts);
    exact_counts = {};
}

ColumnObject::Statistics::SharedDataPathsStatistics ObjectSharedDataPathsCounter::getMostFrequentPaths() &&
{
    VectorWithMemoryTracking<PathCount> paths;
    if (approximate_counts)
    {
        /// The keys point into the arena of `approximate_counts`, which outlives `paths`.
        const auto & counters = approximate_counts->getCounters();
        paths.reserve(counters.size());
        /// The count of a path that entered the full counter includes the error inherited from the evicted paths,
        /// so only the count without the error is a guaranteed number of values.
        for (const auto & counter : counters)
            paths.emplace_back(counter.countMinusError(), counter.key);
    }
    else
    {
        if (exact_counts.size() <= max_paths)
            return std::move(exact_counts);

        paths.reserve(exact_counts.size());
        for (const auto & [path, count] : exact_counts)
            paths.emplace_back(count, path);
    }

    keepMostFrequent(paths, max_paths);
    return toStatistics(paths);
}

void keepMostFrequentSharedDataPaths(ColumnObject::Statistics::SharedDataPathsStatistics & paths_statistics, size_t max_paths)
{
    if (paths_statistics.size() <= max_paths)
        return;

    VectorWithMemoryTracking<PathCount> paths;
    paths.reserve(paths_statistics.size());
    for (const auto & [path, count] : paths_statistics)
        paths.emplace_back(count, path);

    keepMostFrequent(paths, max_paths);
    paths_statistics = toStatistics(paths);
}

}
