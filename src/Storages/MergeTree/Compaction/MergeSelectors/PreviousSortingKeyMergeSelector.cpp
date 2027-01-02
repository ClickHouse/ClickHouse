#include <Storages/MergeTree/Compaction/MergeSelectors/PreviousSortingKeyMergeSelector.h>

namespace DB
{

PreviousSortingKeyMergeSelector::PreviousSortingKeyMergeSelector(UInt32 sorting_key_version_)
    : sorting_key_version(sorting_key_version_)
{
}

PartsRanges PreviousSortingKeyMergeSelector::select(
    const PartsRanges & parts_ranges,
    const MergeConstraints & merge_constraints,
    const RangeFilter & range_filter) const
{
    if (merge_constraints.empty())
        return {};

    /// The largest merge that is allowed now. It gets smaller as the pool of background merges gets busy.
    const auto & constraint = merge_constraints.front();

    const PartProperties * chosen_part = nullptr;
    for (const auto & range : parts_ranges)
    {
        for (size_t i = 0; i < range.size(); ++i)
        {
            const auto & part = range[i];

            /// A greater version is of a part from a replica that has already applied an ALTER which this replica has not.
            if (part.info.isPatch() || part.sorting_key_version >= sorting_key_version)
                continue;

            /// The parts of a volume with `prefer_not_to_merge` are not rewritten for this.
            if (part.is_in_volume_where_merges_avoid)
                continue;

            if (part.size > constraint.max_size_bytes || part.rows > constraint.max_size_rows)
                continue;

            if (range_filter && !range_filter(PartsRangeView(range).subspan(i, 1)))
                continue;

            if (!chosen_part || part.size < chosen_part->size)
                chosen_part = &part;
        }
    }

    if (!chosen_part)
        return {};

    PartsRanges res;
    res.push_back(PartsRange{*chosen_part});
    return res;
}

}
