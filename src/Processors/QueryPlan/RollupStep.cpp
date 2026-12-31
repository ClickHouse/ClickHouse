#include <Core/QueryPlanProtocolDefines.h>
#include <Core/Settings.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/AggregateDescription.h>
#include <Interpreters/Context.h>
#include <Processors/Port.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BoundActions.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/RollupStep.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Transforms/RollupTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

namespace DB
{

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsBool enable_packed_string_keys_in_aggregation;
    extern const QueryPlanSerializationSettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
    extern const QueryPlanSerializationSettingsNonZeroUInt64 max_block_size;
    extern const QueryPlanSerializationSettingsFloat min_hit_rate_to_use_consecutive_keys_optimization;
    extern const QueryPlanSerializationSettingsBool serialize_string_in_memory_with_zero_byte;
}

namespace Setting
{
    extern const SettingsMaxThreads max_threads;
}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int SUPPORT_IS_DISABLED;
}

constexpr UInt64 DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ROLLUP_STEP = 9;

static ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = true,
            .preserves_number_of_streams = false,
            .preserves_sorting = false,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

RollupStep::RollupStep(AggregationDescription description_, AggregationSettings aggregation_settings_, bool input_keys_are_unique_)
    : ITransformingStep(description_.input_header, /*output_header=*/nullptr, getTraits()) /// The output header is made from the description below.
    , description(std::move(description_))
    , aggregation_settings(std::move(aggregation_settings_))
    , input_keys_are_unique(input_keys_are_unique_)
{
    /// The adaptive aggregation still runs in the `AggregatingStep` before this step, which aggregates the
    /// rows. This step only merges the resulting states into the `ROLLUP` levels (see
    /// `GroupByModifierTransform::merge`), and its aggregates have states and no arguments, which the adaptive
    /// setup in the `Aggregator` constructor needs. So the switch is off for this step's own aggregator only.
    aggregation_settings.enable_adaptive_aggregator = false;
    output_header = makeOutputHeader();
}

ProcessorPtr addGroupingSetForTotals(SharedHeader header, size_t keys_size, bool use_nulls, const BuildQueryPipelineSettings & settings, UInt64 grouping_set_number);

void RollupStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    checkHeaderLayout(pipeline.getHeader(), *input_headers.front(), "the pipeline before RollupStep");

    const size_t keys_size = description.keys.size();

    pipeline.resize(1);

    pipeline.addSimpleTransform([&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
    {
        if (stream_type == QueryPipelineBuilder::StreamType::Totals)
            return addGroupingSetForTotals(header, keys_size, description.group_by_use_nulls, settings, keys_size);

        auto transform_params = std::make_shared<AggregatingTransformParams>(
            header, makeAggregatorParams(description, aggregation_settings, /*hints=*/ {}), true);
        return std::make_shared<RollupTransform>(header, std::move(transform_params), description.group_by_use_nulls, input_keys_are_unique);
    });
}

void RollupStep::updateOutputHeader()
{
    description.rebind(input_headers.front());
    output_header = makeOutputHeader();
}

SharedHeader RollupStep::makeOutputHeader() const
{
    return std::make_shared<const Block>(
        generateOutputHeader(description.getAggregatedHeader(), description.keys.size(), description.group_by_use_nulls));
}

QueryPlanStepPtr RollupStep::clone() const
{
    return std::make_unique<RollupStep>(*this);
}

void RollupStep::serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const
{
    /// Only the parameters the transform's block merge reads; the reader rebuilds
    /// `AggregationSettings` from them, like `MergingAggregatedStep` does.
    settings[QueryPlanSerializationSetting::max_block_size] = aggregation_settings.max_block_size;
    settings[QueryPlanSerializationSetting::min_hit_rate_to_use_consecutive_keys_optimization] = aggregation_settings.min_hit_rate_to_use_consecutive_keys_optimization;
    /// Always `false`, for every peer: see `AggregatingStep::serializeSettings`.
    settings[QueryPlanSerializationSetting::serialize_string_in_memory_with_zero_byte] = false;
    /// Every version that can read a `Rollup` step also knows this setting name (see the gate in
    /// `serialize`), so unlike `AggregatingStep` no old-peer narrowing applies.
    settings[QueryPlanSerializationSetting::enable_packed_string_keys_in_aggregation] = description.methods.enable_packed_string_keys;
    /// A later name. The plan default `false` is the serialized method, so the name goes on the wire only when the
    /// setting is on and the keys can take the method.
    if (description.methods.enable_fixed_and_packed_string_keys
        && version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FIXED_AND_PACKED_STRING_KEYS_SETTING
        && aggregationCanUseFixedAndPackedStringKeys(*input_headers.front(), description.getKeyNames(), {}))
        settings[QueryPlanSerializationSetting::enable_fixed_and_packed_string_keys_in_aggregation] = true;
}

void RollupStep::serialize(Serialization & ctx) const
{
    /// A "Rollup" step is only registered under `QueryPlanStepRegistry` since query-plan serialization
    /// version 8; an older peer does not know the step name and would throw on it. Throw here rather
    /// than send bytes the other side cannot read.
    if (ctx.version < DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ROLLUP_STEP)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Serializing a RollupStep requires query plan serialization version >= {}; "
            "the receiving server is too old for it", DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ROLLUP_STEP);

    UInt8 flags = 0;
    if (description.final)
        flags |= 1;
    if (description.overflow_row)
        flags |= 2;
    if (description.group_by_use_nulls)
        flags |= 4;
    writeIntBinary(flags, ctx.out);

    writeVarUInt(description.keys.size(), ctx.out);
    for (const auto & key : description.getKeyNames())
        ctx.writeColumnName(key);

    /// The planner builds the rollup aggregates without argument names (the transform only merges
    /// states, so the argument columns do not exist in its input), which the generic
    /// `serializeAggregateDescriptions` rejects.
    serializeAggregateDescriptionsWithoutArguments(description.getAggregateDescriptions(), ctx.out, ctx.data_type_encoding_version, ctx.for_cache_key, ctx.input_header);
}

QueryPlanStepPtr RollupStep::deserialize(Deserialization & ctx)
{
    /// Mirrors the guard in `serialize`: a "Rollup" step never legitimately arrives from a stream
    /// written below this version, since a peer that old cannot have written one.
    if (ctx.version < DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ROLLUP_STEP)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Deserializing a RollupStep requires query plan serialization version >= {}, "
            "but the plan was written with version {}",
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ROLLUP_STEP, ctx.version);

    if (ctx.input_headers.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "RollupStep must have one input stream");

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);
    const bool final = bool(flags & 1);
    const bool overflow_row = bool(flags & 2);
    const bool use_nulls = bool(flags & 4);

    UInt64 num_keys = 0;
    readVarUInt(num_keys, ctx.in);
    Names keys;
    for (size_t key_num = 0; key_num < num_keys; ++key_num)
        readStringBinary(keys.emplace_back(), ctx.in);

    AggregateDescriptions aggregates;
    deserializeAggregateDescriptionsWithoutArguments(aggregates, ctx.in, ctx.max_type_complexity);
    checkDeserializedGroupByModifierInput(keys, aggregates, final, *ctx.input_headers.front());

    const auto & query_settings = ctx.context->getSettingsRef();

    /// The step does not give two-level buckets to another process, so its own aggregation can use the latest hash
    /// version (see `AggregationHashVersion`).
    const AggregationMethods methods{
        .hash_version = AggregationHashVersion::Latest,
        .enable_packed_string_keys = ctx.settings[QueryPlanSerializationSetting::enable_packed_string_keys_in_aggregation],
        .enable_fixed_and_packed_string_keys
        = ctx.settings[QueryPlanSerializationSetting::enable_fixed_and_packed_string_keys_in_aggregation],
    };

    AggregationDescription description(
        ctx.input_headers.front(),
        keys,
        aggregates,
        /*grouping_sets_=*/{},
        {.final = final, .only_merge = true, .overflow_row = overflow_row, .group_by_use_nulls = use_nulls},
        methods);

    AggregationSettings settings{
        .max_block_size = ctx.settings[QueryPlanSerializationSetting::max_block_size],
        .min_hit_rate_to_use_consecutive_keys_optimization
        = ctx.settings[QueryPlanSerializationSetting::min_hit_rate_to_use_consecutive_keys_optimization],
        .max_threads = query_settings[Setting::max_threads],
    };

    return std::make_unique<RollupStep>(std::move(description), std::move(settings));
}

void registerRollupStep(QueryPlanStepRegistry & registry);
void registerRollupStep(QueryPlanStepRegistry & registry)
{
    registry.registerStep("Rollup", RollupStep::deserialize);
}

}
