#include <Storages/MergeTree/Compaction/MergeSelectors/TTLMergeSelector.h>

#include <base/arithmeticOverflow.h>

namespace DB
{

static bool canIncludeToRange(size_t part_size, size_t part_rows, time_t part_ttl, time_t current_time, size_t usable_memory, size_t usable_rows)
{
    return (0 < part_ttl && part_ttl <= current_time) && usable_memory >= part_size && usable_rows >= part_rows;
}

class ITTLMergeSelector::MergeRangesConstructor
{
    std::optional<PartsRange> buildRange(const CenterPosition & center_position, const MergeConstraint & constraint)
    {
        const auto & [range, center, _] = center_position;
        if (center->size > constraint.max_size_bytes)
            return std::nullopt;

        if (center->rows > constraint.max_size_rows)
            return std::nullopt;

        if (disjoint_set.isCovered(range, center))
            return std::nullopt;

        size_t usable_memory = constraint.max_size_bytes - center->size;
        size_t usable_rows = constraint.max_size_rows - center->rows;
        size_t usable_parts = merge_selector.max_parts_to_merge_at_once ? merge_selector.max_parts_to_merge_at_once - 1 : std::numeric_limits<size_t>::max();
        PartsIterator left = merge_selector.findLeftRangeBorder(center_position, usable_memory, usable_rows, usable_parts, disjoint_set);
        PartsIterator right = merge_selector.findRightRangeBorder(center_position, usable_memory, usable_rows, usable_parts, disjoint_set);

        if (range_filter && !range_filter({left, right}))
            return std::nullopt;

        if (!disjoint_set.addRangeIfPossible(range, left, right))
            return std::nullopt;

        return PartsRange(left, right);
    }

public:
    explicit MergeRangesConstructor(
        const ITTLMergeSelector & merge_selector_,
        const PartsRanges & parts_ranges,
        const RangeFilter & range_filter_)
        : merge_selector(merge_selector_)
        , range_filter(range_filter_)
        , disjoint_set(parts_ranges)
        , centers(merge_selector.findCenters(parts_ranges))
    {
    }

    std::optional<PartsRange> buildMergeRange(const MergeConstraint & constraint)
    {
        constexpr static auto range_compare = [](const CenterPosition & lhs, const CenterPosition & rhs)
        {
            return lhs.ttl > rhs.ttl;
        };

        if (!is_heap_constructed)
        {
            std::make_heap(centers.begin(), centers.end(), range_compare);
            is_heap_constructed = true;
        }

        while (!centers.empty())
        {
            std::pop_heap(centers.begin(), centers.end(), range_compare);
            const auto center = std::move(centers.back());
            centers.pop_back();

            if (auto range = buildRange(center, constraint))
                return range;
        }

        return std::nullopt;
    }

private:
    const ITTLMergeSelector & merge_selector;
    const RangeFilter & range_filter;

    DisjointPartsRangesSet disjoint_set;
    std::vector<CenterPosition> centers;
    bool is_heap_constructed = false;
};

bool ITTLMergeSelector::needToPostponePartition(const std::string & partition_id) const
{
    /// The parts collector calculates the statistics from the same parts as the ranges.
    const auto stats = partitions_stats.find(partition_id);
    chassert(stats != partitions_stats.end());
    if (stats == partitions_stats.end())
        return false;

    const time_t applied_at = getTTLAppliedAt(stats->second);
    if (!applied_at)
        return false;

    /// The timeout is a setting, so the sum may overflow; it does only for a timeout that never ends.
    Int64 due_time = 0;
    if (common::addOverflow(static_cast<Int64>(applied_at), merge_timeout, due_time))
        return true;

    return due_time > current_time;
}

std::vector<ITTLMergeSelector::CenterPosition> ITTLMergeSelector::findCenters(const PartsRanges & parts_ranges) const
{
    chassert(!parts_ranges.empty());
    std::vector<CenterPosition> centers;

    for (auto range = parts_ranges.begin(); range != parts_ranges.end(); ++range)
    {
        chassert(!range->empty());
        const auto & range_partition = range->front().info.getPartitionId();

        if (needToPostponePartition(range_partition))
            continue;

        for (auto part = range->begin(); part != range->end(); ++part)
        {
            if (!canConsiderPart(*part))
                continue;

            time_t ttl = getTTLForPart(*part);
            if (!ttl || ttl > current_time)
                continue;

            centers.emplace_back(range, part, ttl);
        }
    }

    return centers;
}

PartsIterator ITTLMergeSelector::findLeftRangeBorder(
    const CenterPosition & center_position,
    size_t & usable_memory,
    size_t & usable_rows,
    size_t & usable_parts,
    DisjointPartsRangesSet & disjoint_set) const
{
    PartsIterator left = center_position.center;

    while (left != center_position.range->begin())
    {
        if (!usable_parts)
            break;

        auto next_to_check = std::prev(left);
        if (!canConsiderPart(*next_to_check))
            break;

        if (disjoint_set.isCovered(center_position.range, next_to_check))
            break;

        auto ttl = getTTLForPart(*next_to_check);
        if (!canIncludeToRange(next_to_check->size, next_to_check->rows, ttl, current_time, usable_memory, usable_rows))
            break;

        usable_memory -= next_to_check->size;
        usable_rows -= next_to_check->rows;
        usable_parts -= 1;
        left = next_to_check;
    }

    return left;
}

PartsIterator ITTLMergeSelector::findRightRangeBorder(
    const CenterPosition & center_position,
    size_t & usable_memory,
    size_t & usable_rows,
    size_t & usable_parts,
    DisjointPartsRangesSet & disjoint_set) const
{
    PartsIterator right = std::next(center_position.center);

    while (right != center_position.range->end())
    {
        if (!usable_parts)
            break;

        if (!canConsiderPart(*right))
            break;

        if (disjoint_set.isCovered(center_position.range, right))
            break;

        auto ttl = getTTLForPart(*right);
        if (!canIncludeToRange(right->size, right->rows, ttl, current_time, usable_memory, usable_rows))
            break;

        usable_memory -= right->size;
        usable_rows -= right->rows;
        usable_parts -= 1;
        right = std::next(right);
    }

    return right;
}

ITTLMergeSelector::ITTLMergeSelector(
    const PartitionsStatistics & partitions_stats_,
    Int64 merge_timeout_,
    time_t current_time_,
    size_t max_parts_to_merge_at_once_)
    : partitions_stats(partitions_stats_)
    , merge_timeout(merge_timeout_)
    , current_time(current_time_)
    , max_parts_to_merge_at_once(max_parts_to_merge_at_once_)
{
}

PartsRanges ITTLMergeSelector::select(
    const PartsRanges & parts_ranges,
    const MergeConstraints & merge_constraints,
    const RangeFilter & range_filter) const
{
    MergeRangesConstructor constructor(*this, parts_ranges, range_filter);

    PartsRanges result;
    for (const auto & constraint : merge_constraints)
    {
        if (auto range = constructor.buildMergeRange(constraint))
            result.push_back(std::move(range.value()));
        else
            break;
    }

    return result;
}

TTLPartDropMergeSelector::TTLPartDropMergeSelector(
    const PartitionsStatistics & partitions_stats_, time_t current_time_, size_t max_parts_to_drop_at_once_)
    : ITTLMergeSelector(partitions_stats_, /*merge_timeout_=*/0, current_time_, max_parts_to_drop_at_once_)
{
}

time_t TTLPartDropMergeSelector::getTTLForPart(const PartProperties & part) const
{
    return part.general_ttl_info->part_max_ttl;
}

bool TTLPartDropMergeSelector::canConsiderPart(const PartProperties & part) const
{
    if (!part.general_ttl_info.has_value())
        return false;

    return part.general_ttl_info->has_any_non_finished_ttls;
}

time_t TTLPartDropMergeSelector::getTTLAppliedAt(const PartitionStatistics &) const
{
    return 0;
}

TTLRowDeleteMergeSelector::TTLRowDeleteMergeSelector(const PartitionsStatistics & partitions_stats_, Int64 merge_timeout_, time_t current_time_)
    : ITTLMergeSelector(partitions_stats_, merge_timeout_, current_time_)
{
}

time_t TTLRowDeleteMergeSelector::getTTLForPart(const PartProperties & part) const
{
    const time_t row_delete_ttl = part.general_ttl_info->row_delete_min_ttl;
    const time_t column_ttl = part.general_ttl_info->column_min_ttl;

    /// Zero is for no such TTL. A TTL before 1970 is negative, so the maximum cannot pick the present one.
    if (!row_delete_ttl)
        return column_ttl;

    if (!column_ttl)
        return row_delete_ttl;

    return std::min(row_delete_ttl, column_ttl);
}

bool TTLRowDeleteMergeSelector::canConsiderPart(const PartProperties & part) const
{
    if (part.is_in_volume_where_merges_avoid)
        return false;

    if (!part.general_ttl_info.has_value())
        return false;

    return part.general_ttl_info->has_any_non_finished_row_delete_ttls;
}

time_t TTLRowDeleteMergeSelector::getTTLAppliedAt(const PartitionStatistics & partition_stats) const
{
    return partition_stats.delete_ttl_applied_at;
}

TTLGroupByRowsMergeSelector::TTLGroupByRowsMergeSelector(const PartitionsStatistics & partitions_stats_, Int64 merge_timeout_, time_t current_time_)
    : ITTLMergeSelector(partitions_stats_, merge_timeout_, current_time_)
{
}

time_t TTLGroupByRowsMergeSelector::getTTLForPart(const PartProperties & part) const
{
    return part.general_ttl_info->group_by_min_ttl;
}

bool TTLGroupByRowsMergeSelector::canConsiderPart(const PartProperties & part) const
{
    if (part.is_in_volume_where_merges_avoid)
        return false;

    if (!part.general_ttl_info.has_value())
        return false;

    return part.general_ttl_info->has_any_non_finished_group_by_ttls;
}

time_t TTLGroupByRowsMergeSelector::getTTLAppliedAt(const PartitionStatistics & partition_stats) const
{
    return partition_stats.group_by_ttl_applied_at;
}

TTLGroupByPartsMergeSelector::TTLGroupByPartsMergeSelector(const PartitionsStatistics & partitions_stats_, Int64 merge_timeout_, time_t current_time_)
    : ITTLMergeSelector(partitions_stats_, merge_timeout_, current_time_)
{
}

time_t TTLGroupByPartsMergeSelector::getTTLForPart(const PartProperties & part) const
{
    return part.general_ttl_info->group_by_min_of_max_ttl;
}

bool TTLGroupByPartsMergeSelector::canConsiderPart(const PartProperties & part) const
{
    if (part.is_in_volume_where_merges_avoid)
        return false;

    if (!part.general_ttl_info.has_value())
        return false;

    return part.general_ttl_info->has_any_non_finished_group_by_ttls;
}

time_t TTLGroupByPartsMergeSelector::getTTLAppliedAt(const PartitionStatistics & partition_stats) const
{
    return partition_stats.group_by_ttl_applied_at;
}

TTLColumnDeleteMergeSelector::TTLColumnDeleteMergeSelector(const PartitionsStatistics & partitions_stats_, Int64 merge_timeout_, time_t current_time_)
    : ITTLMergeSelector(partitions_stats_, merge_timeout_, current_time_)
{
}

time_t TTLColumnDeleteMergeSelector::getTTLForPart(const PartProperties & part) const
{
    return part.general_ttl_info->column_min_ttl;
}

bool TTLColumnDeleteMergeSelector::canConsiderPart(const PartProperties & part) const
{
    if (part.is_in_volume_where_merges_avoid)
        return false;

    if (!part.general_ttl_info.has_value())
        return false;

    return part.general_ttl_info->has_any_non_finished_column_ttls;
}

time_t TTLColumnDeleteMergeSelector::getTTLAppliedAt(const PartitionStatistics & partition_stats) const
{
    return partition_stats.delete_ttl_applied_at;
}

TTLRecompressMergeSelector::TTLRecompressMergeSelector(const PartitionsStatistics & partitions_stats_, Int64 merge_timeout_, time_t current_time_)
    : ITTLMergeSelector(partitions_stats_, merge_timeout_, current_time_)
{
}

time_t TTLRecompressMergeSelector::getTTLForPart(const PartProperties & part) const
{
    return part.recompression_ttl_info->next_recompress_ttl;
}

bool TTLRecompressMergeSelector::canConsiderPart(const PartProperties & part) const
{
    if (part.is_in_volume_where_merges_avoid)
        return false;

    if (!part.recompression_ttl_info.has_value())
        return false;

    /// Allow part recompression only if it will change codec. Otherwise there will be no difference in bytes size.
    return part.recompression_ttl_info->will_change_codec;
}

time_t TTLRecompressMergeSelector::getTTLAppliedAt(const PartitionStatistics & partition_stats) const
{
    return partition_stats.recompression_ttl_applied_at;
}

/// `TTLClearIndex` merges don't wait for `merge_with_ttl_timeout`, like `TTLDrop` merges, because the new part has
/// no expired index files left.
TTLIndexClearMergeSelector::TTLIndexClearMergeSelector(const PartitionsStatistics & partitions_stats_, time_t current_time_)
    : ITTLMergeSelector(partitions_stats_, /*merge_timeout_=*/0, current_time_, /*max_parts_to_merge_at_once_=*/1)
{
}

time_t TTLIndexClearMergeSelector::getTTLForPart(const PartProperties & part) const
{
    return part.next_index_clear_ttl;
}

bool TTLIndexClearMergeSelector::canConsiderPart(const PartProperties & part) const
{
    /// `TTLClearIndex` merges hardlink the part's files, so neither the part size nor a volume that avoids
    /// merges matters.
    return part.can_clear_indexes;
}

time_t TTLIndexClearMergeSelector::getTTLAppliedAt(const PartitionStatistics &) const
{
    return 0;
}

}
