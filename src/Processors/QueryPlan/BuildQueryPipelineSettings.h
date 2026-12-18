#pragma once

#include <Core/Block.h>
#include <IO/Progress.h>
#include <Interpreters/ExpressionActionsSettings.h>

#include <cstddef>


namespace DB
{

struct Settings;
class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;
class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;
struct ITemporaryFileLookup;
using TemporaryFileLookupPtr = std::shared_ptr<ITemporaryFileLookup>;
using BlockMarshallingCallback = std::function<Block(const Block & block)>;
struct IParameterLookup;
using ParameterLookupPtr = std::shared_ptr<IParameterLookup>;
struct IExchangeLookup;
using ExchangeLookupPtr = std::shared_ptr<IExchangeLookup>;
class IQueryConditionCacheSink;
using QueryConditionCacheSinkPtr = std::shared_ptr<IQueryConditionCacheSink>;

struct BuildQueryPipelineSettings
{
    explicit BuildQueryPipelineSettings(ContextPtr from);

    bool enable_multiple_filters_transforms_for_and_chain;
    bool allow_preliminary_distinct_abandoning;
    bool optimize_uniq_exact_radix_partitioning;

    ExpressionActionsSettings actions_settings;
    QueryStatusPtr process_list_element;
    TemporaryDataOnDiskScopePtr temp_data_on_disk;
    ProgressCallback progress_callback;
    TemporaryFileLookupPtr temporary_file_lookup;
    BlockMarshallingCallback block_marshalling_callback;
    ParameterLookupPtr parameter_lookup;
    ExchangeLookupPtr exchange_lookup;
    QueryConditionCacheSinkPtr query_condition_cache_sink; /// Set on stateless workers (a delta).


    size_t max_threads;
    size_t aggregation_memory_efficient_merge_threads;
    size_t min_outstreams_per_resize_after_split;
    size_t max_streams_for_union_step;
    double max_streams_for_union_step_to_max_threads_ratio;
    size_t max_block_size;

    struct DistinctAggregationSettings
    {
        size_t group_by_two_level_threshold = 0;
        size_t group_by_two_level_threshold_bytes = 0;
        float min_hit_rate_to_use_consecutive_keys_optimization = 0;
        bool enable_prefetch = false;
        bool enable_parallel_single_level_merge = false;
        bool enable_parallel_single_level_merge_by_index = false;
        bool enable_packed_string_keys = false;
        bool enable_fixed_and_packed_string_keys = false;
        bool enable_adaptive_aggregator = false;
        UInt64 adaptive_aggregator_freeze_threshold = 0;
        UInt64 adaptive_aggregator_freeze_threshold_bytes = 0;
        bool adaptive_aggregator_disable_thaw = false;
        bool use_aggregation_memory_tracker = false;
    } distinct_aggregation_settings;

    const ExpressionActionsSettings & getActionsSettings() const { return actions_settings; }

    /// Whether a memory scheduler can ask the processors of the query to spill: the query runs under a workload
    /// memory reservation, and it has temporary storage.
    [[nodiscard]] bool isSchedulerSpillingEnabled() const;
};

}
