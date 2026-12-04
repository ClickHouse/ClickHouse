#pragma once

#include <Core/Field.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Storages/MergeTree/MergeTreeReadRangesRefiner.h>
#include <Storages/MergeTree/RangesInDataPart.h>

#include <optional>

namespace DB
{

class IDataType;
using DataTypePtr = std::shared_ptr<const IDataType>;

class ITopKThresholdTracker;
using TopKThresholdTrackerPtr = std::shared_ptr<ITopKThresholdTracker>;

struct MergeTreeIndexBuildContext;
using MergeTreeIndexBuildContextPtr = std::shared_ptr<MergeTreeIndexBuildContext>;

/// The best value of the top-K column in the parts of a read, from the column statistics of each part:
/// the minimum for `ORDER BY ... ASC`, the maximum for `DESC`.
struct TopKPartBounds
{
    TopKPartBounds(
        String column_name_,
        DataTypePtr column_type_,
        TopKThresholdTrackerPtr threshold_tracker_,
        std::optional<std::pair<UInt64, String>> query_condition_cache_condition_,
        const RangesInDataParts & parts);

    /// Nullopt if the statistics of the part do not bound the column. Reads them from disk only if `load` is set.
    [[nodiscard]] std::optional<Field> getBound(const IMergeTreeDataPart & part, bool load) const;

    /// Puts the parts without a known bound first, as they may hold any value, then the parts with the best bound.
    void sortParts(RangesInDataParts & parts) const;

    const String column_name;
    const DataTypePtr column_type;
    const TopKThresholdTrackerPtr threshold_tracker;
    const int direction;

    /// The PREWHERE condition of the read in the query condition cache, if it holds the `__topKFilter` that drops all rows of a skipped part.
    const std::optional<std::pair<UInt64, String>> query_condition_cache_condition;

    /// The bounds from the statistics that were in memory at planning, keyed by `part_index_in_query`.
    UnorderedMapWithMemoryTracking<size_t, Field> bounds;
};

using TopKPartBoundsPtr = std::shared_ptr<const TopKPartBounds>;

/// Drops the ranges of a part whose bound lies beyond the running top-K threshold, as all rows of the part do.
/// Then it applies the inner refiner, if any, to what is left.
class TopKPartBoundsReadRangesRefiner : public IMergeTreeReadRangesRefiner
{
public:
    TopKPartBoundsReadRangesRefiner(
        TopKPartBoundsPtr part_bounds_, MergeTreeIndexBuildContextPtr index_build_context_, MergeTreeReadRangesRefinerPtr inner_);

    [[nodiscard]] MarkRanges refine(const MergeTreeReadTaskInfo & info, MarkRanges ranges) const override;

private:
    const TopKPartBoundsPtr part_bounds;
    const MergeTreeIndexBuildContextPtr index_build_context;
    const MergeTreeReadRangesRefinerPtr inner;
};

}
