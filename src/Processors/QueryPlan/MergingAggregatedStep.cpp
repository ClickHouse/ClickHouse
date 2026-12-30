#include <Core/QueryPlanProtocolDefines.h>
#include <Interpreters/Context.h>
#include <Processors/Merges/FinishAggregatingInOrderTransform.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BoundActions.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Transforms/AggregatingTransform.h>
#include <Processors/Transforms/MemoryBoundMerging.h>
#include <Processors/Transforms/MergingAggregatedMemoryEfficientTransform.h>
#include <Processors/Transforms/MergingAggregatedTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/JSONBuilder.h>
#include <Core/Settings.h>

#include <algorithm>

namespace DB
{

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsUInt64 aggregation_in_order_max_block_bytes;
    extern const QueryPlanSerializationSettingsBool collect_hash_table_stats_during_aggregation;
    extern const QueryPlanSerializationSettingsNonZeroUInt64 max_block_size;
    extern const QueryPlanSerializationSettingsUInt64 max_entries_for_hash_table_stats;
    extern const QueryPlanSerializationSettingsUInt64 max_size_to_preallocate_for_aggregation;
    extern const QueryPlanSerializationSettingsFloat min_hit_rate_to_use_consecutive_keys_optimization;
    extern const QueryPlanSerializationSettingsBool distributed_aggregation_memory_efficient;
    extern const QueryPlanSerializationSettingsBool serialize_string_in_memory_with_zero_byte;
    extern const QueryPlanSerializationSettingsBool enable_packed_string_keys_in_aggregation;
    extern const QueryPlanSerializationSettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
}

namespace Setting
{
    extern const SettingsMaxThreads max_threads;
    extern const SettingsUInt64 aggregation_memory_efficient_merge_threads;
    extern const SettingsBool enable_memory_bound_merging_of_aggregation_results;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
}

static ITransformingStep::Traits getTraits(bool should_produce_results_in_order_of_bucket_number)
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = should_produce_results_in_order_of_bucket_number,
            .preserves_number_of_streams = false,
            .preserves_sorting = false,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

MergingAggregatedStep::MergingAggregatedStep(
    AggregationDescription description_,
    AggregationSettings aggregation_settings_,
    bool memory_efficient_aggregation_,
    size_t memory_efficient_merge_threads_,
    bool should_produce_results_in_order_of_bucket_number_,
    size_t memory_bound_merging_max_block_bytes_,
    bool memory_bound_merging_of_aggregation_results_enabled_,
    AggregationHints hints_)
    : ITransformingStep(
          description_.input_header,
          /*output_header=*/nullptr, /// Made from the description below.
          getTraits(should_produce_results_in_order_of_bucket_number_))
    , description(std::move(description_))
    , aggregation_settings(std::move(aggregation_settings_))
    , hints(std::move(hints_))
    , memory_efficient_aggregation(memory_efficient_aggregation_)
    , memory_efficient_merge_threads(memory_efficient_merge_threads_)
    , memory_bound_merging_max_block_bytes(memory_bound_merging_max_block_bytes_)
    , should_produce_results_in_order_of_bucket_number(should_produce_results_in_order_of_bucket_number_)
    , memory_bound_merging_of_aggregation_results_enabled(memory_bound_merging_of_aggregation_results_enabled_)
{
    if (!description.only_merge)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The input of MergingAggregatedStep must have the states of the aggregates");

    /// The parallel-replicas and distributed rewrites build this step from an
    /// `AggregatingStep`, which may carry the top-K threshold merge set by the first optimization
    /// pass. The merging transforms go through `Aggregator::mergeBlocks` and never reach
    /// `Aggregator::mergeAndConvertOneBucketToChunk`, so it would be a silent no-op here. Drop it,
    /// so that the plan does not claim an optimization the pipeline does not perform.
    hints.threshold_top_k.reset();

    /// The bucket-local top-K selection runs in
    /// `Aggregator::convertOneBucketToChunk`, which the ordinary merging path reaches, but
    /// `MergingAggregatedMemoryEfficientTransform` converts through `Aggregator::mergeBlocks` and
    /// never selects the best groups. Drop it there for the same reason.
    if (memory_efficient_aggregation)
        hints.bucket_top_k = {};

    /// The ordinary merging path (`MergingAggregatedTransform` -> `Aggregator::convertToChunks`) does
    /// not count the merged groups of each bucket before pruning them, unlike
    /// `ConvertingAggregatedToChunksWithMergingSource`. With a `throw` group limit, pruning there could
    /// return rows instead of throwing on the true merged group count. Drop it in that case.
    if (aggregation_settings.max_rows_to_group_by != 0 && aggregation_settings.group_by_overflow_mode == OverflowMode::THROW)
        hints.bucket_top_k = {};

    output_header = makeOutputHeader();
}

std::unique_ptr<MergingAggregatedStep> MergingAggregatedStep::makeForPartialStates(
    const AggregatingStep & aggregating_step,
    SharedHeader input_header,
    bool memory_efficient_aggregation,
    bool should_produce_results_in_order_of_bucket_number,
    bool memory_bound_merging_of_aggregation_results_enabled)
{
    AggregationDescription states_description = aggregating_step.getDescription();
    states_description.rebindToStates(std::move(input_header));
    /// The partial aggregation has already made the keys nullable.
    states_description.group_by_use_nulls = false;

    return std::make_unique<MergingAggregatedStep>(
        std::move(states_description),
        aggregating_step.getSettings(),
        memory_efficient_aggregation,
        aggregating_step.getTemporaryDataMergeThreads(),
        should_produce_results_in_order_of_bucket_number,
        aggregating_step.getMaxBlockSizeForAggregationInOrder(),
        memory_bound_merging_of_aggregation_results_enabled,
        aggregating_step.getHints().forAnotherInput());
}

void MergingAggregatedStep::applyOrder(const SortDescription & group_by_sort_description)
{
    key_order = description.bindKeyOrder(group_by_sort_description);

    /// The memory-bound merging path (`FinishAggregatingInOrderTransform`, `MergingAggregatedBucketTransform`)
    /// converts through `Aggregator::mergeBlocks` and never reaches `Aggregator::convertOneBucketToChunk`,
    /// so the bucket-local Top-K conversions would be a silent no-op there. Drop them, like the constructor does
    /// for the memory-efficient merging.
    if (memoryBoundMergingWillBeUsed())
        hints.bucket_top_k = {};
}

void MergingAggregatedStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    checkHeaderLayout(pipeline.getHeader(), *input_headers.front(), "the pipeline before MergingAggregatedStep");

    /// The parameters of this execution: the values below are not a part of the plan.
    Aggregator::Params params = makeAggregatorParams();
    const GroupingSetsParamsList grouping_sets_params = getGroupingSetsParamsList();
    const bool final = description.final;

    /// Update values from settings if plan was deserialized.
    /// An optimizer rewrite can build this step from the params of a deserialized `AggregatingStep`,
    /// which carries the "resolve locally later" sentinel 0 for both thread counts.
    if (params.settings.max_threads == 0)
        params.settings.max_threads = settings.max_threads;
    const size_t max_threads = params.settings.max_threads;

    /// Read only under `memory_efficient_aggregation`, which `applyParallelReplicas` hardcodes off
    /// and `makeDistributed` forwards from the setting.
    size_t num_merge_threads = memory_efficient_merge_threads;
    if (num_merge_threads == 0)
        num_merge_threads = settings.aggregation_memory_efficient_merge_threads;
    if (num_merge_threads == 0)
        num_merge_threads = max_threads;

    /// Forget about current totals and extremes. They will be calculated again after the merge if needed.
    pipeline.dropTotalsAndExtremes();

    if (memoryBoundMergingWillBeUsed())
    {
        if (input_headers.front()->has("__grouping_set") || !grouping_sets_params.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                 "Memory bound merging of aggregated results is not supported for grouping sets.");

        auto transform_params = std::make_shared<AggregatingTransformParams>(pipeline.getSharedHeader(), std::move(params), final);
        auto transform = std::make_shared<FinishAggregatingInOrderTransform>(
            pipeline.getSharedHeader(),
            pipeline.getNumStreams(),
            transform_params,
            key_order,
            aggregation_settings.max_block_size,
            memory_bound_merging_max_block_bytes);

        pipeline.addTransform(std::move(transform));

        /// Do merge of aggregated data in parallel.
        pipeline.resize(max_threads);

        const auto required_sort_description = should_produce_results_in_order_of_bucket_number
            ? key_order
            : PositionalSortDescription{};

        pipeline.addSimpleTransform(
            [&](const SharedHeader &)
            {
                return std::make_shared<MergingAggregatedBucketTransform>(
                    transform_params, should_produce_results_in_order_of_bucket_number, required_sort_description);
            });

        if (should_produce_results_in_order_of_bucket_number)
        {
            pipeline.addTransform(
                std::make_shared<SortingAggregatedForMemoryBoundMergingTransform>(pipeline.getHeader(), pipeline.getNumStreams()));
        }

        return;
    }

    if (!memory_efficient_aggregation)
    {
        /// We union several sources into one, paralleling the work.
        pipeline.resize(1);

        /// Now merge the aggregated blocks
        auto transform = std::make_shared<MergingAggregatedTransform>(pipeline.getSharedHeader(), params, final, grouping_sets_params,
        should_produce_results_in_order_of_bucket_number ? 1 : max_threads);
        pipeline.addTransform(std::move(transform));
    }
    else
    {
        if (input_headers.front()->has("__grouping_set") || !grouping_sets_params.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                 "Memory efficient merging of aggregated results is not supported for grouping sets.");

        auto transform_params = std::make_shared<AggregatingTransformParams>(pipeline.getSharedHeader(), std::move(params), final);
        pipeline.addMergingAggregatedMemoryEfficientTransform(transform_params, num_merge_threads, should_produce_results_in_order_of_bucket_number);
    }

    pipeline.resize(should_produce_results_in_order_of_bucket_number ? 1 : max_threads);
}

void MergingAggregatedStep::describeActions(FormatSettings & settings) const
{
    makeAggregatorParams().explain(settings);

    /// The memory-efficient mode merges bucket by bucket via `GroupingAggregatedTransform`
    /// instead of collecting everything into one hash table; make the planned mode visible.
    if (memory_efficient_aggregation)
        settings.out << settings.detail_prefix << "Mode: memory-efficient\n";

    if (!key_order.empty())
    {
        const String & prefix = settings.detail_prefix;
        settings.out << prefix << "Order: ";
        dumpSortDescription(getGroupBySortDescription(), settings);
        settings.out << '\n';
    }
}

void MergingAggregatedStep::describeActions(JSONBuilder::JSONMap & map) const
{
    makeAggregatorParams().explain(map);
    if (memory_efficient_aggregation)
        map.add("Mode", "memory-efficient");
    if (!key_order.empty())
        map.add("Order", dumpSortDescription(getGroupBySortDescription()));
}

void MergingAggregatedStep::updateOutputHeader()
{
    description.rebind(input_headers.front());
    output_header = makeOutputHeader();
}

SharedHeader MergingAggregatedStep::makeOutputHeader() const
{
    /// As in the constructor of `MergingAggregatedTransform`.
    const auto & in_header = *input_headers.front();
    return std::make_shared<const Block>(MergingAggregatedTransform::appendGroupingIfNeeded(
        in_header, makeAggregatorParams().getHeader(in_header, description.final)));
}

QueryPlanStepPtr MergingAggregatedStep::clone() const
{
    return cloneImpl(memory_efficient_aggregation);
}

QueryPlanStepPtr MergingAggregatedStep::cloneWithoutMemoryEfficientAggregation() const
{
    return cloneImpl(false);
}

std::unique_ptr<MergingAggregatedStep> MergingAggregatedStep::cloneImpl(bool memory_efficient_aggregation_) const
{
    auto step = std::make_unique<MergingAggregatedStep>(*this);
    /// The caller describes the copy itself, and the statistics are collected for one step of the plan.
    step->step_description = {};
    step->dataflow_cache_updater = nullptr;
    step->memory_efficient_aggregation = memory_efficient_aggregation_;
    return step;
}

bool MergingAggregatedStep::memoryBoundMergingWillBeUsed() const
{
    return memory_bound_merging_of_aggregation_results_enabled && !key_order.empty();
}

SortDescription MergingAggregatedStep::getSortDescription() const
{
    if (memoryBoundMergingWillBeUsed() && should_produce_results_in_order_of_bucket_number)
        return getGroupBySortDescription();

    return IQueryPlanStep::getSortDescription();
}

void MergingAggregatedStep::serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const
{
    settings[QueryPlanSerializationSetting::max_block_size] = aggregation_settings.max_block_size;
    settings[QueryPlanSerializationSetting::aggregation_in_order_max_block_bytes] = memory_bound_merging_max_block_bytes;
    settings[QueryPlanSerializationSetting::min_hit_rate_to_use_consecutive_keys_optimization] = aggregation_settings.min_hit_rate_to_use_consecutive_keys_optimization;
    settings[QueryPlanSerializationSetting::collect_hash_table_stats_during_aggregation] = aggregation_settings.stats_collecting_params.isCollectionAndUseEnabled();
    settings[QueryPlanSerializationSetting::max_entries_for_hash_table_stats] = aggregation_settings.stats_collecting_params.max_entries_for_hash_table_stats;
    settings[QueryPlanSerializationSetting::max_size_to_preallocate_for_aggregation] = aggregation_settings.stats_collecting_params.max_size_to_preallocate;
    settings[QueryPlanSerializationSetting::distributed_aggregation_memory_efficient] = memory_efficient_aggregation;
    /// From this version the step carries the hash version and the choice of the methods in its bytes (see
    /// `serializeAggregationMethods`), and the settings below are not needed.
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION)
        return;

    /// Always `false`, for every peer: see `AggregatingStep::serializeSettings`.
    settings[QueryPlanSerializationSetting::serialize_string_in_memory_with_zero_byte] = false;

    /// Every supported peer knows the name, so it receives the value whenever the legacy method is requested.
    if (!description.methods.enable_packed_string_keys)
        settings[QueryPlanSerializationSetting::enable_packed_string_keys_in_aggregation] = false;

    /// The same for `enable_fixed_and_packed_string_keys_in_aggregation`, whose plan default `false` is the
    /// method of a peer that predates it (see `AggregatingStep::serializeSettings`).
    if (description.methods.enable_fixed_and_packed_string_keys
        && aggregationCanUseFixedAndPackedStringKeys(*input_headers.front(), getKeyNames(), getGroupingSetsParamsList()))
        settings[QueryPlanSerializationSetting::enable_fixed_and_packed_string_keys_in_aggregation] = true;

    /// A peer below this version has `AggregationHashVersion::Initial`. The `Aggregating` steps of the same plan produce
    /// single-level blocks for the keys where the hash versions differ (see `AggregatingStep::serializeSettings`), and
    /// the peer splits them into buckets itself.
}

void MergingAggregatedStep::serialize(Serialization & ctx) const
{
    UInt8 flags = 0;
    if (description.final)
        flags |= 1;
    if (description.overflow_row)
        flags |= 2;
    if (!description.grouping_sets.empty())
        flags |= 4;
    if (aggregation_settings.stats_collecting_params.isCollectionAndUseEnabled())
        flags |= 8;
    if (should_produce_results_in_order_of_bucket_number)
        flags |= 16;
    if (memory_bound_merging_of_aggregation_results_enabled)
        flags |= 32;

    writeIntBinary(flags, ctx.out);

    writeVarUInt(description.keys.size(), ctx.out);
    for (const auto & key : getKeyNames())
        ctx.writeColumnName(key);

    if (!description.grouping_sets.empty())
    {
        const auto grouping_sets_params = getGroupingSetsParamsList();
        writeVarUInt(grouping_sets_params.size(), ctx.out);
        for (const auto & grouping_set : grouping_sets_params)
        {
            /// Only used keys are needed.
            writeVarUInt(grouping_set.used_keys.size(), ctx.out);
            for (const auto & used_key : grouping_set.used_keys)
                ctx.writeColumnName(used_key);
        }
    }

    serializeAggregateDescriptions(getAggregateDescriptions(), ctx.out, ctx.data_type_encoding_version, ctx.for_cache_key, ctx.input_header);

    serializeSortDescription(getGroupBySortDescription(), ctx.out, ctx.version, ctx.for_cache_key, ctx.input_header);

    if (aggregation_settings.stats_collecting_params.isCollectionAndUseEnabled())
        writeIntBinary(aggregation_settings.stats_collecting_params.key, ctx.out);

    if (ctx.step_version >= 1)
        serializeAggregationMethods(description.methods, ctx.out);
}

/// With grouping sets, `MergingAggregatedTransform` removes `__grouping_set` from the input and, for every set,
/// moves its keys to the front (see `makeReorderingActions`) and drops the other keys. Check the layout it merges.
static void checkMergedAggregatesLayout(
    const Names & keys, const GroupingSetsParamsList & grouping_sets_params, const AggregateDescriptions & aggregates, const Block & header)
{
    if (grouping_sets_params.empty())
    {
        /// `appendGroupingIfNeeded` would copy a `__grouping_set` column of the input into the output header,
        /// but the merge without grouping sets does not produce it.
        if (header.has("__grouping_set"))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The input of a deserialized `MergingAggregated` step without grouping sets has a `__grouping_set` column");
        checkDeserializedMergedAggregatesLayout(keys, aggregates, header.getColumnsWithTypeAndName());
        return;
    }

    /// The transform splits the rows by the values of `__grouping_set` read as `ColumnUInt64`, and the output header
    /// takes its type from the input.
    size_t num_grouping_set_columns = 0;
    for (const auto & column : header)
    {
        if (column.name != "__grouping_set")
            continue;
        ++num_grouping_set_columns;
        if (column.type->getTypeId() != TypeIndex::UInt64)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The `__grouping_set` column in the input of a deserialized `MergingAggregated` step has type {} instead of UInt64",
                column.type->getName());
    }
    if (num_grouping_set_columns != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The input of a deserialized `MergingAggregated` step with grouping sets has {} `__grouping_set` columns instead of one",
            num_grouping_set_columns);

    /// The per-set layouts below skip the keys of a set after its used keys, but the output header and the
    /// reconstruction of the missing keys (`makeCreatingMissingKeysForGroupingSetDAG`) take every key from the
    /// original input by name, i.e. from its first occurrence. So every key must occur at most once there.
    NameSet seen_keys;
    const NameSet all_keys(keys.begin(), keys.end());
    for (const auto & column : header)
        if (all_keys.contains(column.name) && !seen_keys.insert(column.name).second)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Key {} occurs more than once in the input of a deserialized `MergingAggregated` step with grouping sets",
                column.name);

    for (const auto & grouping_set : grouping_sets_params)
    {
        NameSet keys_of_set(grouping_set.used_keys.begin(), grouping_set.used_keys.end());
        keys_of_set.insert(grouping_set.missing_keys.begin(), grouping_set.missing_keys.end());

        ColumnsWithTypeAndName layout;
        for (const auto & key : grouping_set.used_keys)
        {
            const auto * column = header.findByName(key);
            if (!column || key == "__grouping_set")
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Key {} of a grouping set is not in the input of a deserialized `MergingAggregated` step", key);
            layout.push_back(*column);
        }
        for (const auto & column : header)
            if (column.name != "__grouping_set" && !keys_of_set.contains(column.name))
                layout.push_back(column);

        checkDeserializedMergedAggregatesLayout(grouping_set.used_keys, aggregates, layout);
    }
}

QueryPlanStepPtr MergingAggregatedStep::deserialize(Deserialization & ctx)
{
    if (ctx.input_headers.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "MergingAggregatedStep must have one input stream");

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);

    const bool final = bool(flags & 1);
    const bool overflow_row = bool(flags & 2);
    const bool has_grouping_sets = bool(flags & 4);
    const bool has_stats_key = bool(flags & 8);
    const bool should_produce_results_in_order_of_bucket_number = bool(flags & 16);
    const bool memory_bound_merging_of_aggregation_results_enabled = bool(flags & 32);

    UInt64 num_keys = 0;
    readVarUInt(num_keys, ctx.in);
    Names keys;
    for (size_t key_num = 0; key_num < num_keys; ++key_num)
        readStringBinary(keys.emplace_back(), ctx.in);

    GroupingSetsParamsList grouping_sets_params;
    if (has_grouping_sets)
    {
        UInt64 num_groups = 0;
        readVarUInt(num_groups, ctx.in);
        for (size_t group_num = 0; group_num < num_groups; ++group_num)
        {
            auto & grouping_set = grouping_sets_params.emplace_back();
            UInt64 num_used_keys = 0;
            readVarUInt(num_used_keys, ctx.in);
            NameSet used_keys_set;
            for (size_t key_num = 0; key_num < num_used_keys; ++key_num)
            {
                auto & used_key = grouping_set.used_keys.emplace_back();
                readStringBinary(used_key, ctx.in);
                used_keys_set.insert(used_key);
            }
            for (const auto & used_key : grouping_set.used_keys)
                if (!std::ranges::contains(keys, used_key))
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "Column {} of a grouping set in a serialized query plan is not a key of the aggregation", used_key);
            if (num_keys > num_used_keys)
                grouping_set.missing_keys.reserve(num_keys - num_used_keys);
            for (const auto & key : keys)
                if (!used_keys_set.contains(key))
                    grouping_set.missing_keys.push_back(key);
        }
    }

    AggregateDescriptions aggregates;
    deserializeAggregateDescriptions(aggregates, ctx.in, ctx.max_type_complexity);
    checkMergedAggregatesLayout(keys, grouping_sets_params, aggregates, *ctx.input_headers.front());

    SortDescription group_by_sort_description;
    deserializeSortDescription(group_by_sort_description, ctx.in, ctx.max_type_complexity);

    for (const auto & column : group_by_sort_description)
        if (!std::ranges::contains(keys, column.column_name))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The `GROUP BY` sort description of a deserialized `MergingAggregated` step refers to {}, which is not a key",
                column.column_name);

    /// The memory-bound merge is used with a non-empty sort description, and it does not support grouping sets.
    if (memory_bound_merging_of_aggregation_results_enabled && !group_by_sort_description.empty() && !grouping_sets_params.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The memory-bound merging of aggregated results with grouping sets in a serialized query plan");

    UInt64 stats_key = 0;
    if (has_stats_key)
        readIntBinary(stats_key, ctx.in);

    /// The methods and the hash version, from the bytes of the step (version 1 and above) or else from the settings,
    /// as in `AggregatingStep::deserialize`.
    const bool has_hash_version = ctx.step_version >= 1;
    const AggregationMethods methods
        = has_hash_version ? deserializeAggregationMethods(ctx.in) : aggregationMethodsFromSettings(ctx.settings);

    StatsCollectingParams stats_collecting_params(
        stats_key,
        ctx.settings[QueryPlanSerializationSetting::collect_hash_table_stats_during_aggregation],
        ctx.settings[QueryPlanSerializationSetting::max_entries_for_hash_table_stats],
        ctx.settings[QueryPlanSerializationSetting::max_size_to_preallocate_for_aggregation]);

    /// The planners never enable the memory-efficient merge with grouping sets, and it does not support them.
    const bool memory_efficient_aggregation = ctx.settings[QueryPlanSerializationSetting::distributed_aggregation_memory_efficient];
    if (memory_efficient_aggregation && !grouping_sets_params.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The memory-efficient merging of aggregated results with grouping sets in a serialized query plan");

    /// A plan with `serialize_string_in_memory_with_zero_byte` on comes from an initiator that serializes the `String`
    /// values inside the keys with a zero byte at the end, which this server does not do anymore. The servers that
    /// follow the plan send two-level buckets numbered by the hash of such a key, while this server would split the
    /// single-level blocks into buckets by the hash of a key without the byte (see `serializeSettings`), and return a
    /// group once per numbering. Unlike `AggregatingStep`, this step cannot avoid the buckets of its input.
    if (!has_hash_version && ctx.settings[QueryPlanSerializationSetting::serialize_string_in_memory_with_zero_byte]
        && aggregationCanUseSerializedKeys(*ctx.input_headers.front(), keys, grouping_sets_params))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The query plan requires merging of aggregated data whose keys with `String` values are serialized with a zero byte "
            "at the end (`serialize_string_in_memory_with_zero_byte = 1`), which this server does not support. "
            "The plan comes from a server of an older version. Set `serialize_string_in_memory_with_zero_byte = 0` "
            "on the servers of the older version until all servers of the cluster are updated");

    const auto & settings = ctx.context->getSettingsRef();

    AggregationDescription description(
        ctx.input_headers.front(),
        keys,
        aggregates,
        grouping_sets_params,
        {.final = final, .only_merge = true, .overflow_row = overflow_row},
        methods);

    AggregationSettings aggregation_settings{
        .max_block_size = ctx.settings[QueryPlanSerializationSetting::max_block_size],
        .min_hit_rate_to_use_consecutive_keys_optimization
        = ctx.settings[QueryPlanSerializationSetting::min_hit_rate_to_use_consecutive_keys_optimization],
        .max_threads = settings[Setting::max_threads],
    };

    auto merging_aggregated_step = std::make_unique<MergingAggregatedStep>(
        std::move(description),
        std::move(aggregation_settings),
        memory_efficient_aggregation,
        settings[Setting::aggregation_memory_efficient_merge_threads],
        should_produce_results_in_order_of_bucket_number,
        ctx.settings[QueryPlanSerializationSetting::aggregation_in_order_max_block_bytes],
        memory_bound_merging_of_aggregation_results_enabled);

    merging_aggregated_step->applyOrder(group_by_sort_description);

    return merging_aggregated_step;
}

void registerMergingAggregatedStep(QueryPlanStepRegistry & registry);
void registerMergingAggregatedStep(QueryPlanStepRegistry & registry)
{
    /// Version 1 carries the aggregation hash version and the choice of the methods (`serializeAggregationMethods`).
    registry.registerStep(
        "MergingAggregated",
        MergingAggregatedStep::deserialize,
        {{0, 0}, {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION}});
}

}
