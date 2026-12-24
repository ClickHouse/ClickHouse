#include <Storages/MergeTree/Compaction/MergeSelectorApplier.h>
#include <Storages/MergeTree/Compaction/MergePredicates/IMergePredicate.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/IMergeSelector.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/ManualMergeSelector.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/PreviousSortingKeyMergeSelector.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/SimpleMergeSelector.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/TTLMergeSelector.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/TrivialMergeSelector.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/MergeType.h>

#include <Common/logger_useful.h>
#include <Core/MergeSelectorAlgorithm.h>

#include <limits>

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_bytes_to_merge_at_max_space_in_pool;
    extern const MergeTreeSettingsUInt64 max_parts_to_merge_at_once;
    extern const MergeTreeSettingsInt64 merge_with_recompression_ttl_timeout;
    extern const MergeTreeSettingsInt64 merge_with_ttl_timeout;
    extern const MergeTreeSettingsUInt64 merge_selector_blurry_base_scale_factor;
    extern const MergeTreeSettingsUInt64 merge_selector_window_size;
    extern const MergeTreeSettingsBool merge_parts_with_previous_sorting_key;
    extern const MergeTreeSettingsBool min_age_to_force_merge_on_partition_only;
    extern const MergeTreeSettingsUInt64 min_age_to_force_merge_seconds;
    extern const MergeTreeSettingsUInt64 min_partition_age_to_force_merge_seconds;
    extern const MergeTreeSettingsBool ttl_only_drop_parts;
    extern const MergeTreeSettingsBool ttl_group_by_only_fully_expired_parts;
    extern const MergeTreeSettingsUInt64 parts_to_throw_insert;
    extern const MergeTreeSettingsMergeSelectorAlgorithm merge_selector_algorithm;
    extern const MergeTreeSettingsBool merge_selector_enable_heuristic_to_remove_small_parts_at_right;
    extern const MergeTreeSettingsUInt64 merge_selector_min_age_to_disable_right_tail_heuristic;
    extern const MergeTreeSettingsBool merge_selector_enable_heuristic_to_lower_max_parts_to_merge_at_once;
    extern const MergeTreeSettingsUInt64 merge_selector_heuristic_to_lower_max_parts_to_merge_at_once_exponent;
    extern const MergeTreeSettingsFloat merge_selector_base;
    extern const MergeTreeSettingsUInt64 min_parts_to_merge_at_once;
    extern const MergeTreeSettingsBool apply_patches_on_merge;
    extern const MergeTreeSettingsUInt64 merge_selector_small_parts_threshold;
    extern const MergeTreeSettingsUInt64 merge_selector_small_parts_min_count;
    extern const MergeTreeSettingsUInt64 merge_selector_small_parts_max_age;
}

namespace
{

struct ChooseContext
{
    const PartsRanges & ranges;
    const PartitionsStatistics & partitions_stats;
    const IMergePredicate & predicate;
    const IMergeSelector::RangeFilter & range_filter;
    const StorageID & storage_id;
    const MergeConstraints & merge_constraints;
    const StorageInMemoryMetadata & metadata_snapshot;
    const MergeTreeSettings & merge_tree_settings;
    const time_t current_time;
    const bool aggressive;
    const bool merge_parts_with_previous_sorting_key_allowed;
};

MergeSelectorChoices pack(const ChooseContext & ctx, PartsRanges && ranges, MergeType type)
{
    auto create_choice = [&](PartsRange && parts, MergeType merge_type)
    {
        const bool apply_patch_parts = ctx.merge_tree_settings[MergeTreeSetting::apply_patches_on_merge];
        PartsRange patch_parts = apply_patch_parts ? ctx.predicate.getPatchesToApplyOnMerge(parts) : PartsRange{};
        return MergeSelectorChoice{std::move(parts), std::move(patch_parts), merge_type, MergeCoverage::PartitionSegment};
    };

    MergeSelectorChoices choices;
    choices.reserve(ranges.size());

    for (auto & range : ranges)
        choices.push_back(create_choice(std::move(range), type));

    return choices;
}

MergeSelectorChoices tryChooseTTLMerge(const ChooseContext & ctx)
{
    /// Drop parts - 1 priority
    if (!ctx.merge_constraints.empty())
    {
        /// The size of the completely expired part of TTL drop is not affected by the merge pressure and the size of the storage space.
        std::vector<MergeConstraint> ttl_constraints(ctx.merge_constraints.size(), {std::numeric_limits<size_t>::max(), std::numeric_limits<size_t>::max()});
        TTLPartDropMergeSelector drop_ttl_selector(ctx.partitions_stats, ctx.current_time, ctx.merge_tree_settings[MergeTreeSetting::max_parts_to_merge_at_once]);

        if (auto merge_ranges = drop_ttl_selector.select(ctx.ranges, ttl_constraints, ctx.range_filter); !merge_ranges.empty())
            return pack(ctx, std::move(merge_ranges), MergeType::TTLDrop);
    }

    /// Delete rows - 2 priority
    if (!ctx.merge_constraints.empty() && !ctx.merge_tree_settings[MergeTreeSetting::ttl_only_drop_parts])
    {
        TTLRowDeleteMergeSelector delete_ttl_selector(
            ctx.partitions_stats, ctx.merge_tree_settings[MergeTreeSetting::merge_with_ttl_timeout], ctx.current_time);

        if (auto merge_ranges = delete_ttl_selector.select(ctx.ranges, ctx.merge_constraints, ctx.range_filter); !merge_ranges.empty())
            return pack(ctx, std::move(merge_ranges), MergeType::TTLDelete);
    }

    /// Delete columns - 3 priority
    ///
    /// `ttl_only_drop_parts` trades the merges that delete expired rows for dropping whole parts once
    /// every row in them has expired. A column TTL has no such alternative - the only way to clear an
    /// expired column is to rewrite the part - so this selector runs regardless of that setting.
    if (!ctx.merge_constraints.empty() && ctx.metadata_snapshot.hasAnyColumnTTL())
    {
        TTLColumnDeleteMergeSelector delete_ttl_selector(
            ctx.partitions_stats, ctx.merge_tree_settings[MergeTreeSetting::merge_with_ttl_timeout], ctx.current_time);

        if (auto merge_ranges = delete_ttl_selector.select(ctx.ranges, ctx.merge_constraints, ctx.range_filter); !merge_ranges.empty())
            return pack(ctx, std::move(merge_ranges), MergeType::TTLDelete);
    }

    /// Aggregate rows - 4 priority
    ///
    /// It goes after the merges deleting rows and columns: such a merge leaves no expired row or column in its part, while
    /// a part partly expired for a `GROUP BY` rule stays eligible after its merge. Taken first, it could win every time
    /// and postpone the deletion in the other parts until the rule expires for all its rows.
    ///
    /// `ttl_group_by_only_fully_expired_parts` is for the `GROUP BY` TTLs what `ttl_only_drop_parts` is for the TTLs
    /// deleting rows: a part is taken only when all its rows have expired for a `GROUP BY` TTL, not as soon as one has.
    /// Such a part is taken regardless of `ttl_only_drop_parts`, as the drop selector needs every TTL of the table
    /// to have expired.
    /// A partition is postponed by its last `GROUP BY` merge, not by the last merge deleting rows, and vice versa.
    if (!ctx.merge_constraints.empty() && ctx.metadata_snapshot.hasAnyGroupByTTL())
    {
        if (ctx.merge_tree_settings[MergeTreeSetting::ttl_group_by_only_fully_expired_parts])
        {
            TTLGroupByPartsMergeSelector group_by_ttl_selector(
                ctx.partitions_stats, ctx.merge_tree_settings[MergeTreeSetting::merge_with_ttl_timeout], ctx.current_time);

            if (auto merge_ranges = group_by_ttl_selector.select(ctx.ranges, ctx.merge_constraints, ctx.range_filter); !merge_ranges.empty())
                return pack(ctx, std::move(merge_ranges), MergeType::TTLGroupBy);
        }
        else if (!ctx.merge_tree_settings[MergeTreeSetting::ttl_only_drop_parts])
        {
            TTLGroupByRowsMergeSelector group_by_ttl_selector(
                ctx.partitions_stats, ctx.merge_tree_settings[MergeTreeSetting::merge_with_ttl_timeout], ctx.current_time);

            if (auto merge_ranges = group_by_ttl_selector.select(ctx.ranges, ctx.merge_constraints, ctx.range_filter); !merge_ranges.empty())
                return pack(ctx, std::move(merge_ranges), MergeType::TTLGroupBy);
        }
    }

    /// Recompression - 5 priority
    if (!ctx.merge_constraints.empty() && ctx.metadata_snapshot.hasAnyRecompressionTTL())
    {
        TTLRecompressMergeSelector recompress_ttl_selector(
            ctx.partitions_stats, ctx.merge_tree_settings[MergeTreeSetting::merge_with_recompression_ttl_timeout], ctx.current_time);

        if (auto merge_ranges = recompress_ttl_selector.select(ctx.ranges, ctx.merge_constraints, ctx.range_filter); !merge_ranges.empty())
            return pack(ctx, std::move(merge_ranges), MergeType::TTLRecompress);
    }

    return {};
}

SimpleMergeSelector::Settings fillSimpleSettings(const ChooseContext & ctx)
{
    SimpleMergeSelector::Settings simple_merge_settings;

    simple_merge_settings.window_size = ctx.merge_tree_settings[MergeTreeSetting::merge_selector_window_size];
    simple_merge_settings.max_parts_to_merge_at_once = ctx.merge_tree_settings[MergeTreeSetting::max_parts_to_merge_at_once];
    simple_merge_settings.enable_heuristic_to_remove_small_parts_at_right = ctx.merge_tree_settings[MergeTreeSetting::merge_selector_enable_heuristic_to_remove_small_parts_at_right];
    simple_merge_settings.merge_selector_min_age_to_disable_right_tail_heuristic
        = ctx.merge_tree_settings[MergeTreeSetting::merge_selector_min_age_to_disable_right_tail_heuristic];
    simple_merge_settings.base = static_cast<double>(ctx.merge_tree_settings[MergeTreeSetting::merge_selector_base]);
    simple_merge_settings.min_parts_to_merge_at_once = ctx.merge_tree_settings[MergeTreeSetting::min_parts_to_merge_at_once];

    simple_merge_settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = ctx.merge_tree_settings[MergeTreeSetting::merge_selector_enable_heuristic_to_lower_max_parts_to_merge_at_once];
    simple_merge_settings.heuristic_to_lower_max_parts_to_merge_at_once_exponent = ctx.merge_tree_settings[MergeTreeSetting::merge_selector_heuristic_to_lower_max_parts_to_merge_at_once_exponent];
    simple_merge_settings.parts_to_throw_insert = ctx.merge_tree_settings[MergeTreeSetting::parts_to_throw_insert];
    simple_merge_settings.partitions_stats = &ctx.partitions_stats;

    simple_merge_settings.small_parts_threshold = ctx.merge_tree_settings[MergeTreeSetting::merge_selector_small_parts_threshold];
    simple_merge_settings.small_parts_min_count = ctx.merge_tree_settings[MergeTreeSetting::merge_selector_small_parts_min_count];
    simple_merge_settings.small_parts_max_age = ctx.merge_tree_settings[MergeTreeSetting::merge_selector_small_parts_max_age];

    if (!ctx.merge_tree_settings[MergeTreeSetting::min_age_to_force_merge_on_partition_only])
        simple_merge_settings.min_age_to_force_merge = ctx.merge_tree_settings[MergeTreeSetting::min_age_to_force_merge_seconds];

    simple_merge_settings.min_partition_age_to_force_merge = ctx.merge_tree_settings[MergeTreeSetting::min_partition_age_to_force_merge_seconds];

    if (ctx.aggressive)
    {
        simple_merge_settings.base = 1;
        /// Aggressive selection (`OPTIMIZE` without `FINAL`) is an explicit user request that ignores
        /// part novelty, so the background anti-churn gate for fresh small parts must not apply to it.
        simple_merge_settings.small_parts_min_count = 0;
    }

    return simple_merge_settings;
}

SimpleMergeSelector::Settings fillSimpleStochasticSettings(const ChooseContext & ctx)
{
    auto simple_merge_settings = fillSimpleSettings(ctx);

    simple_merge_settings.parts_to_throw_insert = ctx.merge_tree_settings[MergeTreeSetting::parts_to_throw_insert];
    simple_merge_settings.blurry_base_scale_factor = ctx.merge_tree_settings[MergeTreeSetting::merge_selector_blurry_base_scale_factor];
    simple_merge_settings.use_blurry_base = simple_merge_settings.blurry_base_scale_factor != 0;
    simple_merge_settings.enable_stochastic_sliding = true;

    return simple_merge_settings;
}

MergeSelectorChoices tryChooseRegularMerge(const ChooseContext & ctx)
{
    const auto algorithm = ctx.merge_tree_settings[MergeTreeSetting::merge_selector_algorithm];

    MergeSelectorPtr selector;
    switch (algorithm.value)
    {
        case MergeSelectorAlgorithm::SIMPLE:
            selector = std::make_shared<SimpleMergeSelector>(fillSimpleSettings(ctx));
            break;
        case MergeSelectorAlgorithm::STOCHASTIC_SIMPLE:
            selector = std::make_shared<SimpleMergeSelector>(fillSimpleStochasticSettings(ctx));
            break;
        case MergeSelectorAlgorithm::TRIVIAL:
            selector = std::make_shared<TrivialMergeSelector>();
            break;
        case MergeSelectorAlgorithm::MANUAL:
            selector = std::make_shared<ManualMergeSelector>(ctx.storage_id);
            break;
    }

    chassert(selector != nullptr);
    auto merge_ranges = selector->select(ctx.ranges, ctx.merge_constraints, ctx.range_filter);
    return pack(ctx, std::move(merge_ranges), MergeType::Regular);
}

/// The last priority: a part with a previous sorting key is merged alone to get the current one.
MergeSelectorChoices tryChooseMergeOfPartWithPreviousSortingKey(const ChooseContext & ctx)
{
    if (!ctx.metadata_snapshot.hasPreviousSortingKeys()
        || !ctx.merge_parts_with_previous_sorting_key_allowed
        || !ctx.merge_tree_settings[MergeTreeSetting::merge_parts_with_previous_sorting_key])
        return {};

    PreviousSortingKeyMergeSelector selector(ctx.metadata_snapshot.getSortingKeyVersion());
    auto merge_ranges = selector.select(ctx.ranges, ctx.merge_constraints, ctx.range_filter);
    return pack(ctx, std::move(merge_ranges), MergeType::Regular);
}

}

MergeSelectorApplier::MergeSelectorApplier(
    std::vector<MergeConstraint> && merge_constraints_,
    bool merge_with_ttl_allowed_,
    bool aggressive_,
    IMergeSelector::RangeFilter range_filter_,
    StorageID storage_id_,
    bool merge_parts_with_previous_sorting_key_allowed_)
    : merge_constraints(std::move(merge_constraints_))
    , merge_with_ttl_allowed(merge_with_ttl_allowed_)
    , aggressive(aggressive_)
    , range_filter(std::move(range_filter_))
    , storage_id(std::move(storage_id_))
    , merge_parts_with_previous_sorting_key_allowed(merge_parts_with_previous_sorting_key_allowed_)
{
    chassert(!merge_constraints.empty(), "At least one merge constraint should be passed");

    chassert(std::ranges::is_sorted(
        merge_constraints,
        [](const auto & lhs, const auto & rhs) { return lhs.max_size_bytes > rhs.max_size_bytes; }),
        "Merge constraints must be sorted in desc order");
}

MergeSelectorChoices MergeSelectorApplier::chooseMergesFrom(
    const PartsRanges & ranges,
    const PartitionsStatistics & partitions_stats,
    const IMergePredicate & predicate,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettingsPtr & merge_tree_settings,
    bool can_use_ttl_merges,
    time_t current_time) const
{
    ChooseContext ctx{
        .ranges = ranges,
        .partitions_stats = partitions_stats,
        .predicate = predicate,
        .range_filter = range_filter,
        .storage_id = storage_id,
        .merge_constraints = merge_constraints,
        .metadata_snapshot = *metadata_snapshot,
        .merge_tree_settings = *merge_tree_settings,
        .current_time = current_time,
        .aggressive = aggressive,
        .merge_parts_with_previous_sorting_key_allowed = merge_parts_with_previous_sorting_key_allowed,
    };

    if (metadata_snapshot->hasAnyTTL() && merge_with_ttl_allowed && can_use_ttl_merges)
        if (auto choices = tryChooseTTLMerge(ctx); !choices.empty())
            return choices;

    if (auto choices = tryChooseRegularMerge(ctx); !choices.empty())
        return choices;

    return tryChooseMergeOfPartWithPreviousSortingKey(ctx);
}

}
