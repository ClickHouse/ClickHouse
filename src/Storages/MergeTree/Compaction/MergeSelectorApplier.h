#pragma once

#include <Storages/MergeTree/Compaction/MergeSelectors/TTLMergeSelector.h>
#include <Storages/MergeTree/Compaction/MergePredicates/IMergePredicate.h>
#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/MergeTree/Compaction/PartitionStatistics.h>
#include <Storages/MergeTree/MergeType.h>
#include <Storages/StorageInMemoryMetadata.h>

namespace DB
{

struct MergeTreeSettings;
using MergeTreeSettingsPtr = std::shared_ptr<const MergeTreeSettings>;

struct MergeSelectorChoice
{
    PartsRange range;
    PartsRange range_patches;
    MergeType merge_type{};
    MergeCoverage merge_coverage = MergeCoverage::PartitionSegment;
};
using MergeSelectorChoices = std::vector<MergeSelectorChoice>;

class MergeSelectorApplier
{
public:
    const std::vector<MergeConstraint> merge_constraints;
    const bool merge_with_ttl_allowed = false;
    const bool aggressive = false;
    const IMergeSelector::RangeFilter range_filter = nullptr;
    const StorageID storage_id;
    /// If nothing else is chosen, a part with a previous sorting key can be merged alone to get the current one
    /// (see `StorageInMemoryMetadata::previous_sorting_keys`). A storage does not allow it while it has mutations to do:
    /// there is always such a merge to choose until all these parts are rewritten, and merges are chosen before mutations.
    const bool merge_parts_with_previous_sorting_key_allowed = true;

    MergeSelectorApplier(
        std::vector<MergeConstraint> && merge_constraints_,
        bool merge_with_ttl_allowed_,
        bool aggressive_,
        IMergeSelector::RangeFilter range_filter_,
        StorageID storage_id_,
        bool merge_parts_with_previous_sorting_key_allowed_ = true);

    MergeSelectorChoices chooseMergesFrom(
        const PartsRanges & ranges,
        const PartitionsStatistics & partitions_stats,
        const IMergePredicate & predicate,
        const StorageMetadataPtr & metadata_snapshot,
        const MergeTreeSettingsPtr & merge_tree_settings,
        const PartitionIdToTTLs & next_delete_times,
        const PartitionIdToTTLs & next_recompress_times,
        bool can_use_ttl_merges,
        time_t current_time) const;
};

}
