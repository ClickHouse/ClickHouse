#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Common/Exception.h>
#include <Core/Settings.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/getEffectiveMaxThreads.h>
#include <Processors/ChunkBuffer.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace Setting
{
    extern const SettingsBool query_plan_merge_filters;
    extern const SettingsBool allow_preliminary_distinct_abandoning;
    extern const SettingsBool optimize_uniq_exact_radix_partitioning;
    extern const SettingsUInt64 aggregation_memory_efficient_merge_threads;
    extern const SettingsUInt64 min_outstreams_per_resize_after_split;
    extern const SettingsUInt64 max_streams_for_union_step;
    extern const SettingsFloat max_streams_for_union_step_to_max_threads_ratio;
    extern const SettingsNonZeroUInt64 max_block_size;
}

void throwMissingDistributedPlanTaskLookup()
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "The query plan has a step that only a task of a distributed query plan can execute");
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

    /// Setting query_plan_merge_filters is enabled by default.
    /// But it can brake short-circuit without splitting filter step into smaller steps.
    /// So, enable and disable this optimizations together.
    enable_multiple_filters_transforms_for_and_chain = settings[Setting::query_plan_merge_filters];

    block_marshalling_callback = from->getBlockMarshallingCallback();

    query_result_previews = QueryResultPreviewsSettings::fromSettings(settings);
    /// Previews are initiator-only: the initiator drops every `PreviewData` packet of a remote query
    /// (see `RemoteQueryExecutor::processPacket`), so a shard would snapshot and serialize its
    /// intermediate state for nothing. The initiator already resets the preview settings of the
    /// forwarded query (`ClusterProxy::stripInitiatorOnlySettings`), but the inter-server `Settings`
    /// packet carries only *changed* settings, so a shard-side profile default of
    /// `query_result_previews = 1` would still turn them back on. Close that hole here, where the
    /// effective settings of the query are known.
    if (from->getClientInfo().query_kind != ClientInfo::QueryKind::INITIAL_QUERY)
        query_result_previews.enabled = false;

    query_condition_cache_sink = from->getQueryConditionCacheSink();
    common_buffer_lookup = std::make_shared<CommonBufferLookup>();
}

bool BuildQueryPipelineSettings::isSchedulerSpillingEnabled() const
{
    return process_list_element && temp_data_on_disk && process_list_element->getMemoryReservation();
}

}
