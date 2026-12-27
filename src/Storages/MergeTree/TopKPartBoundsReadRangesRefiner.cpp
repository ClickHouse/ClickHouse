#include <Storages/MergeTree/TopKPartBoundsReadRangesRefiner.h>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Context.h>
#include <DataTypes/IDataType.h>
#include <Processors/TopKThresholdTracker.h>
#include <Core/SettingsEnums.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreePartMinMaxIndex.h>
#include <Storages/MergeTree/MergeTreeIndexReadResultPool.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/MergeTree/MergeTreeSelectProcessor.h>

#include <algorithm>

namespace ProfileEvents
{
    extern const Event TopKGranulesSkippedByStatistics;
}

namespace DB
{

TopKPartBounds::TopKPartBounds(
    String column_name_,
    DataTypePtr column_type_,
    TopKThresholdTrackerPtr threshold_tracker_,
    std::optional<std::pair<UInt64, String>> query_condition_cache_condition_,
    const RangesInDataParts & parts)
    : column_name(std::move(column_name_))
    , column_type(std::move(column_type_))
    , threshold_tracker(std::move(threshold_tracker_))
    , direction(threshold_tracker->getDirection())
    , query_condition_cache_condition(std::move(query_condition_cache_condition_))
{
    if (!parts.empty())
    {
        const auto & part = *parts.front().data_part;
        size_t position = 0;
        for (const auto & [name, type] : MergeTreeData::getMinMaxColumns(
                 *part.getMetadataSnapshot(), part.storage.getSettings(), MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY))
        {
            if (name == column_name && type->equals(*column_type))
                minmax_index_position = position;
            ++position;
        }
    }

    for (const auto & part : parts)
        if (auto bound = getBound(*part.data_part, /*load=*/ false))
            bounds.emplace(part.part_index_in_query, std::move(*bound));
}

std::optional<Field> TopKPartBounds::getBound(const IMergeTreeDataPart & part, bool load) const
{
    /// A projection part has columns of its own.
    if (part.isProjectionPart())
        return {};

    /// A part that stores the column with another type is converted on read, so its statistics do not describe what the query sees.
    auto column = part.tryGetColumn(column_name);
    if (!column || !column->type->equals(*column_type))
        return {};

    if (auto bound = getBoundFromMinMaxIndex(part))
        return bound;

    std::optional<Estimates> estimates = load ? part.getEstimates({column_name}) : part.tryGetEstimatesFromMemory({column_name});
    if (!estimates)
        return {};

    auto it = estimates->find(column_name);
    if (it == estimates->end() || !it->second.min_max_covers_all_values)
        return {};

    const auto & bound = direction > 0 ? it->second.estimated_min : it->second.estimated_max;
    if (!bound || bound->getType() != column_type->getDefault().getType())
        return {};
    return bound;
}

std::optional<Field> TopKPartBounds::getBoundFromMinMaxIndex(const IMergeTreeDataPart & part) const
{
    if (!minmax_index_position)
        return {};

    auto minmax_index = part.getMinMaxIndex();
    if (!minmax_index || !minmax_index->initialized || *minmax_index_position >= minmax_index->hyperrectangle.size())
        return {};

    const auto & range = minmax_index->hyperrectangle[*minmax_index_position];
    const Field & bound = direction > 0 ? range.left : range.right;
    if (bound.getType() != column_type->getDefault().getType())
        return {};
    return bound;
}

void TopKPartBounds::sortParts(RangesInDataParts & parts) const
{
    auto get_bound = [this](const RangesInDataPart & part) -> const Field *
    {
        auto it = bounds.find(part.part_index_in_query);
        return it == bounds.end() ? nullptr : &it->second;
    };

    std::stable_sort(parts.begin(), parts.end(), [&](const RangesInDataPart & lhs, const RangesInDataPart & rhs)
    {
        const Field * lhs_bound = get_bound(lhs);
        const Field * rhs_bound = get_bound(rhs);
        if (!lhs_bound || !rhs_bound)
            return !lhs_bound && rhs_bound;
        return direction > 0 ? *lhs_bound < *rhs_bound : *rhs_bound < *lhs_bound;
    });
}

TopKPartBoundsReadRangesRefiner::TopKPartBoundsReadRangesRefiner(
    TopKPartBoundsPtr part_bounds_, MergeTreeIndexBuildContextPtr index_build_context_, MergeTreeReadRangesRefinerPtr inner_)
    : part_bounds(std::move(part_bounds_))
    , index_build_context(std::move(index_build_context_))
    , inner(std::move(inner_))
{
    chassert(part_bounds);
}

TopKPartBoundsReadRangesRefiner::~TopKPartBoundsReadRangesRefiner()
{
    /// The threshold only tightens, so a part whose bound lies beyond it at the end has no row of the result, like a dropped part.
    try
    {
        const auto & threshold_tracker = *part_bounds->threshold_tracker;
        if (!threshold_tracker.isSet())
            return;

        for (const auto & read : read_ranges)
            if (!threshold_tracker.isValueInsideThreshold(read.bound))
                recordInQueryConditionCache(read.data_part_info, read.ranges);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void TopKPartBoundsReadRangesRefiner::recordInQueryConditionCache(
    const MergeTreeDataPartInfoForReaderPtr & data_part_info, const MarkRanges & ranges) const
{
    auto data_part = data_part_info->getDataPart();
    auto query_condition_cache = Context::getGlobalContextInstance()->getQueryConditionCache();
    if (!part_bounds->query_condition_cache_condition || !data_part || !query_condition_cache)
        return;

    const auto & index_granularity = data_part_info->getIndexGranularity();
    query_condition_cache->write(
        data_part->storage.getStorageID().uuid,
        data_part_info->getPartName(),
        part_bounds->query_condition_cache_condition->first,
        part_bounds->query_condition_cache_condition->second,
        ranges,
        index_granularity.getMarksCount(),
        index_granularity.hasFinalMark());
}

MarkRanges TopKPartBoundsReadRangesRefiner::refine(const MergeTreeReadTaskInfo & info, MarkRanges ranges) const
{
    /// A part whose statistics were not in memory at planning loads them here, which also lets the next reads order it.
    std::optional<Field> bound;
    if (auto it = part_bounds->bounds.find(info.part_index_in_query); it != part_bounds->bounds.end())
        bound = it->second;
    else if (auto data_part = info.data_part_info->getDataPart())
        bound = part_bounds->getBound(*data_part, /*load=*/ true);

    const auto & threshold_tracker = *part_bounds->threshold_tracker;
    if (bound && threshold_tracker.isSet() && !threshold_tracker.isValueInsideThreshold(*bound))
    {
        const size_t dropped_marks = ranges.getNumberOfMarks();
        ProfileEvents::increment(ProfileEvents::TopKGranulesSkippedByStatistics, dropped_marks);

        /// Recorded as a read would record them, so that the next read with the same plan does not plan the part at all.
        if (dropped_marks != 0)
            recordInQueryConditionCache(info.data_part_info, ranges);

        /// Dropped marks never reach `MergeTreeIndexBuildContext::getPreparedIndexReadResult`, which releases the part's index read result.
        if (index_build_context && dropped_marks != 0)
        {
            auto & remaining_marks = index_build_context->part_remaining_marks.at(info.part_index_in_query).value;
            if (remaining_marks.fetch_sub(dropped_marks, std::memory_order_acq_rel) == dropped_marks)
                index_build_context->index_reader_pool->clear(info.part_index_in_query);
        }
        return {};
    }

    /// A part let through before the threshold passed its bound is recorded when the read ends, see the destructor.
    if (bound && part_bounds->query_condition_cache_condition && !ranges.empty())
    {
        std::lock_guard lock(read_ranges_mutex);
        read_ranges.push_back({info.data_part_info, std::move(*bound), ranges});
    }

    if (inner && !ranges.empty())
        return inner->refine(info, std::move(ranges));
    return ranges;
}

}
