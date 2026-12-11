#pragma once

#include <Core/Field.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Storages/MergeTree/MergeTreeReadRangesRefiner.h>
#include <Storages/MergeTree/RangesInDataPart.h>

#include <mutex>
#include <optional>

namespace DB
{

class IDataType;
using DataTypePtr = std::shared_ptr<const IDataType>;

class IMergeTreeDataPartInfoForReader;
using MergeTreeDataPartInfoForReaderPtr = std::shared_ptr<IMergeTreeDataPartInfoForReader>;

class ITopKThresholdTracker;
using TopKThresholdTrackerPtr = std::shared_ptr<ITopKThresholdTracker>;

struct MergeTreeIndexBuildContext;
using MergeTreeIndexBuildContextPtr = std::shared_ptr<MergeTreeIndexBuildContext>;

/// The best value of the top-K column in the parts of a read, from the partition min/max index or the column statistics of each part:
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

    /// The bound from the min/max index of the part, if the partition key is computed from the column. That index
    /// holds the exact minimum and maximum and is loaded with the part, so it needs no statistics and reads nothing.
    [[nodiscard]] std::optional<Field> getBoundFromMinMaxIndex(const IMergeTreeDataPart & part) const;

    /// Puts the parts without a known bound first, as they may hold any value, then the parts with the best bound.
    void sortParts(RangesInDataParts & parts) const;

    const String column_name;
    const DataTypePtr column_type;
    const TopKThresholdTrackerPtr threshold_tracker;
    const int direction;

    /// The PREWHERE condition of the read in the query condition cache, if it holds the `__topKFilter` that drops all rows of a skipped part.
    const std::optional<std::pair<UInt64, String>> query_condition_cache_condition;

    /// The position of the column in the min/max index of the parts, if the partition key is computed from it.
    std::optional<size_t> minmax_index_position;

    /// The bounds that needed nothing read from disk at planning, keyed by `part_index_in_query`.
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

    /// Records the ranges it let through whose bound lies beyond the final threshold, as if they had been dropped.
    ~TopKPartBoundsReadRangesRefiner() override;

    [[nodiscard]] MarkRanges refine(const MergeTreeReadTaskInfo & info, MarkRanges ranges) const override;

private:
    /// Writes the ranges to the query condition cache under the PREWHERE condition of the read.
    void recordInQueryConditionCache(const MergeTreeDataPartInfoForReaderPtr & data_part_info, const MarkRanges & ranges) const;

    const TopKPartBoundsPtr part_bounds;
    const MergeTreeIndexBuildContextPtr index_build_context;
    const MergeTreeReadRangesRefinerPtr inner;

    struct ReadRanges
    {
        MergeTreeDataPartInfoForReaderPtr data_part_info;
        Field bound;
        MarkRanges ranges;
    };

    /// The ranges let through for parts with a bound, while the threshold did not yet pass it.
    mutable std::mutex read_ranges_mutex;
    mutable VectorWithMemoryTracking<ReadRanges> read_ranges;
};

}
