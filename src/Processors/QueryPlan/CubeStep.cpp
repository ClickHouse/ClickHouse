#include <Processors/QueryPlan/CubeStep.h>

#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Core/ProtocolDefines.h>
#include <Core/Settings.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/AggregateDescription.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Transforms/CubeTransform.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

namespace DB
{

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsBool enable_packed_string_keys_in_aggregation;
    extern const QueryPlanSerializationSettingsBool enable_fixed_and_packed_string_keys_in_aggregation;
    extern const QueryPlanSerializationSettingsBool empty_result_for_aggregation_by_empty_set;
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

constexpr UInt64 DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_CUBE_STEP = 9;
/// First query-plan serialization version whose Cube step carries its removable constant
/// GROUP BY keys (flag bit 8 and the payload after the aggregate descriptions).
constexpr UInt64 DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_GROUP_BY_MODIFIER_CONSTANT_KEYS = 22;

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

CubeStep::CubeStep(
    const SharedHeader & input_header_,
    Aggregator::Params params_,
    bool final_,
    bool use_nulls_,
    std::unordered_map<String, Field> constant_key_values_, // STYLE_CHECK_ALLOW_STD_CONTAINERS
    size_t removed_constant_keys_,
    bool synthesize_constant_levels_)
    : ITransformingStep(input_header_, std::make_shared<const Block>(generateOutputHeader(params_.getHeader(*input_header_, final_), params_.keys, use_nulls_)), getTraits())
    , keys_size(params_.keys_size)
    , params(std::move(params_))
    , final(final_)
    , use_nulls(use_nulls_)
    , constant_key_values(std::move(constant_key_values_))
    , removed_constant_keys(removed_constant_keys_)
    , synthesize_constant_levels(synthesize_constant_levels_)
{
    /// The adaptive aggregation still runs in the `AggregatingStep` before this step, which aggregates the
    /// rows. This step only merges the resulting states into the `CUBE` levels (see
    /// `GroupByModifierTransform::merge`), and its aggregates carry no argument names, which the adaptive
    /// setup in the `Aggregator` constructor needs. So the switch is off for this step's own aggregator only.
    params.enable_adaptive_aggregator = false;
}

ProcessorPtr addGroupingSetForTotals(SharedHeader header, const Names & keys, bool use_nulls, const BuildQueryPipelineSettings & settings, UInt64 grouping_set_number);

ProcessorPtr addGroupingSetForTotals(SharedHeader header, const Names & keys, bool use_nulls, const BuildQueryPipelineSettings & settings, UInt64 grouping_set_number)
{
    ActionsDAG dag(header->getColumnsWithTypeAndName());
    auto & outputs = dag.getOutputs();

    if (use_nulls)
    {
        auto to_nullable = FunctionFactory::instance().get("toNullable", nullptr);
        for (const auto & key : keys)
        {
            const auto * node = dag.getOutputs()[header->getPositionByName(key)];
            if (removeLowCardinality(node->result_type)->canBeInsideNullable())
            {
                dag.addOrReplaceInOutputs(dag.addFunction(to_nullable, { node }, node->result_name));
            }
        }
    }

    ColumnConst::Ptr grouping_col = ColumnConst::create(ColumnUInt64::create(1, grouping_set_number), 0);
    const auto * grouping_node = &dag.addColumn(
        std::move(grouping_col), make_intrusive<DataTypeUInt64>(), "__grouping_set");

    grouping_node = &dag.materializeNode(*grouping_node);
    outputs.insert(outputs.begin(), grouping_node);

    auto expression = std::make_shared<ExpressionActions>(std::move(dag), settings.getActionsSettings());
    return std::make_shared<ExpressionTransform>(header, expression);
}

void CubeStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    pipeline.resize(1);

    pipeline.addSimpleTransform([&](SharedHeader header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
    {
        if (stream_type == QueryPipelineBuilder::StreamType::Totals)
            return addGroupingSetForTotals(header, params.keys, use_nulls, settings, (UInt64(1) << keys_size) - 1);

        auto transform_params = std::make_shared<AggregatingTransformParams>(header, std::move(params), final);
        return std::make_shared<CubeTransform>(header, std::move(transform_params), use_nulls, constant_key_values, removed_constant_keys, synthesize_constant_levels);
    });
}

const Aggregator::Params & CubeStep::getParams() const
{
    return params;
}

QueryPlanStepPtr CubeStep::clone() const
{
    return std::make_unique<CubeStep>(*this);
}

void CubeStep::updateOutputHeader()
{
    output_header = std::make_shared<const Block>(generateOutputHeader(params.getHeader(*input_headers.front(), final), params.keys, use_nulls));
}

void CubeStep::serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const
{
    /// Only the parameters the transform's block merge reads; the reader rebuilds merge-only
    /// `Aggregator::Params` from them, like `MergingAggregatedStep` does.
    settings[QueryPlanSerializationSetting::max_block_size] = params.max_block_size;
    settings[QueryPlanSerializationSetting::min_hit_rate_to_use_consecutive_keys_optimization] = params.min_hit_rate_to_use_consecutive_keys_optimization;
    /// Always `false`, for every peer: see `AggregatingStep::serializeSettings`.
    settings[QueryPlanSerializationSetting::serialize_string_in_memory_with_zero_byte] = false;
    /// Every version that can read a `Cube` step also knows this setting name (see the gate in
    /// `serialize`), so unlike `AggregatingStep` no old-peer narrowing applies.
    settings[QueryPlanSerializationSetting::enable_packed_string_keys_in_aggregation] = params.enable_packed_string_keys;
    settings[QueryPlanSerializationSetting::empty_result_for_aggregation_by_empty_set] = params.empty_result_for_aggregation_by_empty_set;
    /// A later name: a peer that knows it merges with the method of the aggregation that feeds this
    /// step. A peer below the setting's version uses the serialized method for both (see
    /// `AggregatingStep::serializeSettings`). The plan default `false` is that method too, so the name goes
    /// on the wire only when the setting is on and the keys can take the method: a peer at the setting's
    /// version that predates the name throws on it, because the setting is `IMPORTANT`.
    if (params.enable_fixed_and_packed_string_keys
        && version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FIXED_AND_PACKED_STRING_KEYS_SETTING
        && aggregationCanUseFixedAndPackedStringKeys(*input_headers.front(), params.keys, {}))
        settings[QueryPlanSerializationSetting::enable_fixed_and_packed_string_keys_in_aggregation] = true;
}

void CubeStep::serialize(Serialization & ctx) const
{
    /// A "Cube" step is only registered under `QueryPlanStepRegistry` since query-plan serialization
    /// version 8; an older peer does not know the step name and would throw on it. Throw here rather
    /// than send bytes the other side cannot read.
    if (ctx.version < DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_CUBE_STEP)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Serializing a CubeStep requires query plan serialization version >= {}; "
            "the receiving server is too old for it", DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_CUBE_STEP);

    UInt8 flags = 0;
    if (final)
        flags |= 1;
    if (params.overflow_row)
        flags |= 2;
    if (use_nulls)
        flags |= 4;
    /// The removable constant GROUP BY keys ride flag bit 8. Step version 1 (registered below)
    /// carries the payload: a peer that does not list version 1 refuses the step up front and
    /// never mistakes the payload for the next step's name.
    const bool has_constant_key_values = !constant_key_values.empty() && ctx.step_version >= 1;
    if (has_constant_key_values)
        flags |= 8;
    writeIntBinary(flags, ctx.out);

    writeVarUInt(params.keys.size(), ctx.out);
    for (const auto & key : params.keys)
        ctx.writeColumnName(key);

    /// The planner builds the cube aggregates without argument names (the transform only merges
    /// states, so the argument columns do not exist in its input), which the generic
    /// `serializeAggregateDescriptions` rejects.
    serializeAggregateDescriptionsWithoutArguments(params.aggregates, ctx.out, ctx.data_type_encoding_version, ctx.for_cache_key, ctx.input_header);

    if (has_constant_key_values)
    {
        /// In `params.keys` order, so the stream does not depend on the hash map layout.
        std::vector<UInt64> key_indexes; // STYLE_CHECK_ALLOW_STD_CONTAINERS
        for (size_t i = 0; i < params.keys.size(); ++i)
            if (constant_key_values.contains(params.keys[i]))
                key_indexes.push_back(i);

        writeVarUInt(key_indexes.size(), ctx.out);
        const Block & input_header = *input_headers.front();
        DB::FormatSettings format_settings;
        for (const auto key_index : key_indexes)
        {
            writeVarUInt(key_index, ctx.out);
            const auto & value = constant_key_values.at(params.keys[key_index]);
            const UInt8 has_value = !value.isNull();
            writeIntBinary(has_value, ctx.out);
            if (has_value)
            {
                /// Through a one-row column: some serializations (Variant, AggregateFunction) do
                /// not implement the Field overload of serializeBinary.
                const auto & type = input_header.getByName(params.keys[key_index]).type;
                auto serialization = type->getDefaultSerialization();
                auto column = type->createColumn();
                column->insert(value);
                serialization->serializeBinary(*column, 0, ctx.out, format_settings);
            }
        }
    }
}

QueryPlanStepPtr CubeStep::deserialize(Deserialization & ctx)
{
    /// Mirrors the guard in `serialize`: a "Cube" step never legitimately arrives from a stream
    /// written below this version, since a peer that old cannot have written one.
    if (ctx.version < DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_CUBE_STEP)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Deserializing a CubeStep requires query plan serialization version >= {}, "
            "but the plan was written with version {}",
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_CUBE_STEP, ctx.version);

    if (ctx.input_headers.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "CubeStep must have one input stream");

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);
    const bool final = bool(flags & 1);
    const bool overflow_row = bool(flags & 2);
    const bool use_nulls = bool(flags & 4);
    const bool has_constant_key_values = bool(flags & 8);

    UInt64 num_keys = 0;
    readVarUInt(num_keys, ctx.in);
    Names keys(num_keys);
    for (auto & key : keys)
        readStringBinary(key, ctx.in);

    AggregateDescriptions aggregates;
    deserializeAggregateDescriptionsWithoutArguments(aggregates, ctx.in, ctx.max_type_complexity);
    checkDeserializedGroupByModifierInput(keys, aggregates, final, *ctx.input_headers.front());

    std::unordered_map<String, Field> constant_key_values; // STYLE_CHECK_ALLOW_STD_CONTAINERS
    if (has_constant_key_values)
    {
        if (ctx.step_version < 1)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "CubeStep carries constant GROUP BY keys, but the step was written with version {}", ctx.step_version);

        UInt64 num_constant_keys = 0;
        readVarUInt(num_constant_keys, ctx.in);
        if (num_constant_keys > keys.size())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "CubeStep declares {} constant keys for {} GROUP BY keys", num_constant_keys, keys.size());

        const Block & input_header = *ctx.input_headers.front();
        DB::FormatSettings format_settings;
        for (UInt64 i = 0; i < num_constant_keys; ++i)
        {
            UInt64 key_index = 0;
            readVarUInt(key_index, ctx.in);
            if (key_index >= keys.size())
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "CubeStep declares a constant key index {} out of {} GROUP BY keys", key_index, keys.size());

            UInt8 has_value = 0;
            readIntBinary(has_value, ctx.in);
            Field value;
            if (has_value)
            {
                const auto & type = input_header.getByName(keys[key_index]).type;
                auto serialization = type->getDefaultSerialization();
                auto column = type->createColumn();
                serialization->deserializeBinary(*column, ctx.in, format_settings);
                value = (*column)[0];
            }
            constant_key_values.emplace(keys[key_index], std::move(value));
        }
    }

    const auto & query_settings = ctx.context->getSettingsRef();

    Aggregator::Params params(
        keys,
        aggregates,
        overflow_row,
        query_settings[Setting::max_threads],
        ctx.settings[QueryPlanSerializationSetting::max_block_size],
        ctx.settings[QueryPlanSerializationSetting::min_hit_rate_to_use_consecutive_keys_optimization],
        ctx.settings[QueryPlanSerializationSetting::enable_packed_string_keys_in_aggregation],
        ctx.settings[QueryPlanSerializationSetting::enable_fixed_and_packed_string_keys_in_aggregation]);

    /// The transform's `group_by_use_nulls` path builds an `Aggregator` over a finalized header;
    /// with `only_merge` set, the aggregate state types would be read from that header's finalized
    /// columns and the non-final output would be built over the wrong column type. The writer's
    /// planner-built params carry `only_merge = false` as well.
    params.only_merge = false;
    params.empty_result_for_aggregation_by_empty_set
        = ctx.settings[QueryPlanSerializationSetting::empty_result_for_aggregation_by_empty_set];

    return std::make_unique<CubeStep>(
        ctx.input_headers.front(), std::move(params), final, use_nulls, std::move(constant_key_values));
}

void registerCubeStep(QueryPlanStepRegistry & registry);
void registerCubeStep(QueryPlanStepRegistry & registry)
{
    /// Step version 1 carries the constant GROUP BY keys payload (flag bit 8); a reader without
    /// version 1 in its table refuses the step instead of misparsing the payload.
    registry.registerStep("Cube", CubeStep::deserialize,
        {{0, 0}, {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_GROUP_BY_MODIFIER_CONSTANT_KEYS}});
}

}
