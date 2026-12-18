#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/getEffectiveMaxThreads.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool query_plan_merge_filters;
    extern const SettingsBool allow_preliminary_distinct_abandoning;
    extern const SettingsBool optimize_uniq_exact_radix_partitioning;
    extern const SettingsUInt64 aggregation_memory_efficient_merge_threads;
    extern const SettingsUInt64 min_outstreams_per_resize_after_split;
    extern const SettingsUInt64 max_streams_for_union_step;
    extern const SettingsFloat max_streams_for_union_step_to_max_threads_ratio;
    extern const SettingsUInt64 group_by_two_level_threshold;
    extern const SettingsUInt64 group_by_two_level_threshold_bytes;
    extern const SettingsFloat min_hit_rate_to_use_consecutive_keys_optimization;
    extern const SettingsBool enable_software_prefetch_in_aggregation;
    extern const SettingsBool enable_parallel_single_level_merge;
    extern const SettingsBool enable_parallel_single_level_merge_by_index;
    extern const SettingsBool enable_packed_string_keys_in_aggregation;
    extern const SettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
    extern const SettingsBool enable_adaptive_aggregator;
    extern const SettingsUInt64 adaptive_aggregator_freeze_threshold;
    extern const SettingsUInt64 adaptive_aggregator_freeze_threshold_bytes;
    extern const SettingsBool adaptive_aggregator_disable_thaw;
    extern const SettingsBool use_aggregation_memory_tracker;
    extern const SettingsNonZeroUInt64 max_block_size;
}

BuildQueryPipelineSettings::BuildQueryPipelineSettings(ContextPtr from)
{
    const auto & settings = from->getSettingsRef();

    actions_settings = ExpressionActionsSettings(settings, CompileExpressions::yes);
    process_list_element = from->getProcessListElement();
    temp_data_on_disk = from->getTempDataOnDisk();
    progress_callback = from->getProgressCallback();

    max_threads = getEffectiveMaxThreads(*from);
    aggregation_memory_efficient_merge_threads = from->getSettingsRef()[Setting::aggregation_memory_efficient_merge_threads];
    min_outstreams_per_resize_after_split = from->getSettingsRef()[Setting::min_outstreams_per_resize_after_split];
    max_streams_for_union_step = from->getSettingsRef()[Setting::max_streams_for_union_step];
    max_streams_for_union_step_to_max_threads_ratio = static_cast<double>(from->getSettingsRef()[Setting::max_streams_for_union_step_to_max_threads_ratio]);
    max_block_size = settings[Setting::max_block_size];
    allow_preliminary_distinct_abandoning = settings[Setting::allow_preliminary_distinct_abandoning];
    optimize_uniq_exact_radix_partitioning = settings[Setting::optimize_uniq_exact_radix_partitioning];

    distinct_aggregation_settings =
    {
        .group_by_two_level_threshold = settings[Setting::group_by_two_level_threshold],
        .group_by_two_level_threshold_bytes = settings[Setting::group_by_two_level_threshold_bytes],
        .min_hit_rate_to_use_consecutive_keys_optimization = settings[Setting::min_hit_rate_to_use_consecutive_keys_optimization],
        .enable_prefetch = settings[Setting::enable_software_prefetch_in_aggregation],
        .enable_parallel_single_level_merge = settings[Setting::enable_parallel_single_level_merge],
        .enable_parallel_single_level_merge_by_index = settings[Setting::enable_parallel_single_level_merge_by_index],
        .enable_packed_string_keys = settings[Setting::enable_packed_string_keys_in_aggregation],
        .enable_fixed_and_packed_string_keys = settings[Setting::enable_fixed_and_packed_string_keys_in_aggregation],
        .enable_adaptive_aggregator = settings[Setting::enable_adaptive_aggregator],
        .adaptive_aggregator_freeze_threshold = settings[Setting::adaptive_aggregator_freeze_threshold],
        .adaptive_aggregator_freeze_threshold_bytes = settings[Setting::adaptive_aggregator_freeze_threshold_bytes],
        .adaptive_aggregator_disable_thaw = settings[Setting::adaptive_aggregator_disable_thaw],
        .use_aggregation_memory_tracker = settings[Setting::use_aggregation_memory_tracker],
    };

    /// Setting query_plan_merge_filters is enabled by default.
    /// But it can brake short-circuit without splitting filter step into smaller steps.
    /// So, enable and disable this optimizations together.
    enable_multiple_filters_transforms_for_and_chain = settings[Setting::query_plan_merge_filters];

    block_marshalling_callback = from->getBlockMarshallingCallback();

    query_condition_cache_sink = from->getQueryConditionCacheSink();
}

bool BuildQueryPipelineSettings::isSchedulerSpillingEnabled() const
{
    return process_list_element && temp_data_on_disk && process_list_element->getMemoryReservation();
}

}
