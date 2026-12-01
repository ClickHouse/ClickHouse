#pragma once

#include <Storages/MergeTree/Compaction/MergeSelectors/IMergeSelector.h>

namespace DB
{

/** A data part that was written before the sorting key of the table was changed by ALTER keeps the previous sorting key
  * (see `StorageInMemoryMetadata::previous_sorting_keys`) until a merge writes its rows with the current one.
  * Such parts are merged with others by the usual selectors. This one chooses a single part with a previous
  * sorting key, the smallest one, to be merged alone: it is used when there is nothing else to merge,
  * so the data of the table gets the current sorting key over time.
  */
class PreviousSortingKeyMergeSelector : public IMergeSelector
{
public:
    /// `sorting_key_version_` is the version of the sorting key of the table.
    explicit PreviousSortingKeyMergeSelector(UInt32 sorting_key_version_);

    [[nodiscard]] PartsRanges select(
        const PartsRanges & parts_ranges,
        const MergeConstraints & merge_constraints,
        const RangeFilter & range_filter) const override;

private:
    const UInt32 sorting_key_version;
};

}
