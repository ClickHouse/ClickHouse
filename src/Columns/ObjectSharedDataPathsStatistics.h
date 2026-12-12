#pragma once

#include <Columns/ColumnObject.h>
#include <Common/SpaceSaving.h>
#include <base/StringViewHash.h>

#include <memory>

namespace DB
{

/// Counts the paths of the shared data of an Object column and keeps the most frequent ones. The counts are exact
/// while the number of distinct paths fits in the capacity; beyond it the most frequent paths are kept with
/// approximate counts, in bounded memory.
class ObjectSharedDataPathsCounter
{
public:
    explicit ObjectSharedDataPathsCounter(size_t max_paths_);

    void add(std::string_view path);

    /// The `max_paths` most frequent paths with their counts, ties broken by the path name.
    [[nodiscard]] ColumnObject::Statistics::SharedDataPathsStatistics getMostFrequentPaths() const;

private:
    /// A capacity above the number of kept paths makes their counts precise, as in `topK`.
    static constexpr size_t CAPACITY_FACTOR = 3;

    void switchToApproximateCounting();

    const size_t max_paths;
    const size_t capacity;
    /// Exact counts until more than `capacity` distinct paths are seen.
    ColumnObject::Statistics::SharedDataPathsStatistics exact_counts;
    /// Created on overflow of `exact_counts`, which it replaces.
    std::unique_ptr<SpaceSaving<std::string_view, StringViewHash>> approximate_counts;
};

/// Keeps the `max_paths` most frequent paths of `paths_statistics`, ties broken by the path name.
void keepMostFrequentSharedDataPaths(ColumnObject::Statistics::SharedDataPathsStatistics & paths_statistics, size_t max_paths);

}
