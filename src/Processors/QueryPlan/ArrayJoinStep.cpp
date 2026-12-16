#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/SetSerialization.h>
#include <DataTypes/DataTypeArray.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/array/emptyArrayToSingle.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Transforms/ArrayJoinTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Interpreters/ArrayJoinAction.h>
#include <Interpreters/ExpressionActions.h>
#include <IO/Operators.h>
#include <Core/ProtocolDefines.h>
#include <IO/ReadHelpers.h>
#include <Common/JSONBuilder.h>
#include <Common/VectorWithMemoryTracking.h>
namespace DB
{

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
}

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsNonZeroUInt64 max_block_size;
}

static ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = false,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

ArrayJoinStep::ArrayJoinStep(const SharedHeader & input_header_, ArrayJoin array_join_, bool is_unaligned_, size_t max_block_size_, bool enable_lazy_columns_replication_)
    : ITransformingStep(
        input_header_,
        std::make_shared<const Block>(ArrayJoinTransform::transformHeader(*input_header_, array_join_.columns, array_join_.is_left && array_join_.array_join_use_nulls)),
        getTraits())
    , array_join(std::move(array_join_))
    , is_unaligned(is_unaligned_)
    , max_block_size(max_block_size_)
    , enable_lazy_columns_replication(enable_lazy_columns_replication_)
{
    /// `array_join_use_nulls` changes semantics only for `LEFT ARRAY JOIN`; both construction paths pass
    /// the raw setting. Normalize it here so that everything downstream - the output header, the
    /// transform and, most importantly, the serialized flag and its version gate - sees the flag set
    /// only when the new `NULL` semantics are actually in effect.
    array_join.array_join_use_nulls = array_join.is_left && array_join.array_join_use_nulls;
}

void ArrayJoinStep::updateOutputHeader()
{
    output_header = std::make_shared<const Block>(ArrayJoinTransform::transformHeader(*input_headers.front(), array_join.columns, array_join.is_left && array_join.array_join_use_nulls));
}

std::optional<ActionsDAG> ArrayJoinStep::toActionsDAG() const
{
    /// `array_join_use_nulls` makes the joined elements `Nullable`, which `arrayJoin(emptyArrayToSingle(arr))` does
    /// not represent: index analysis would treat `x IS NULL` as constant false and skip the empty-array rows.
    if (is_unaligned || array_join.array_join_use_nulls)
        return {};

    ActionsDAG dag(getInputHeaders().front()->getNamesAndTypesList());
    for (const auto & name : array_join.columns)
    {
        const auto * array = &dag.findInOutputs(name);
        if (array_join.is_left)
        {
            if (!isArray(array->result_type))
                return {};
            array = &dag.addFunction(std::make_shared<FunctionToOverloadResolverAdaptor>(FunctionEmptyArrayToSingle::createImpl()), {array}, {});
        }
        /// the alias keeps the column name, the index still sees arrayJoin(col)
        dag.addOrReplaceInOutputs(dag.addAlias(dag.addArrayJoin(*array, {}), name));
    }
    return dag;
}

NameSet ArrayJoinStep::getReadColumns() const
{
    NameSet names(array_join.columns.begin(), array_join.columns.end());
    if (element_filter)
        for (const auto & name : element_filter->getRequiredColumnsNames())
            names.insert(name);
    return names;
}

bool ArrayJoinStep::canRemoveUnusedColumns() const
{
    /// The step finds the columns it reads by name.
    const auto & header = *input_headers.front();
    return std::ranges::all_of(getReadColumns(), [&](const String & name)
    {
        return std::ranges::count_if(header, [&](const auto & column) { return column.name == name; }) == 1;
    });
}

IQueryPlanStep::UnneededInputPositions ArrayJoinStep::getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const
{
    auto unneeded = unneeded_output_positions;
    for (const auto & name : getReadColumns())
        std::erase(unneeded, input_headers.front()->getPositionByName(name));
    return {std::move(unneeded)};
}

IQueryPlanStep::RemoveUnusedColumnsResult
ArrayJoinStep::removeUnusedColumns(const VectorWithMemoryTracking<size_t> & /*unneeded_output_positions*/, const VectorWithMemoryTracking<PrunedInput> & inputs)
{
    const auto & pruned = inputs.at(0);

    RemoveUnusedColumnsResult result;
    result.dropped_output_positions = pruned.dropped_positions;
    result.step_changed = !blocksHaveEqualStructure(*input_headers.front(), *pruned.header);

    if (result.step_changed)
        updateInputHeader(pruned.header, 0);

    return result;
}

void ArrayJoinStep::setElementFilter(ActionsDAG filter_dag, String filter_column_name, bool remove_filter_column)
{
    element_filter = std::move(filter_dag);
    element_filter_column_name = std::move(filter_column_name);
    remove_element_filter_column = remove_filter_column;
}

void ArrayJoinStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    auto array_join_actions = std::make_shared<ArrayJoinAction>(array_join.columns, array_join.is_left, is_unaligned, max_block_size, enable_lazy_columns_replication, array_join.array_join_use_nulls);
    if (element_filter)
    {
        array_join_actions->element_filter = std::make_shared<ExpressionActions>(element_filter->clone(), settings.getActionsSettings());
        array_join_actions->element_filter_column_name = element_filter_column_name;
    }
    /// A standalone FilterStep is a pass-through on the totals stream, so the fused filter must be too -
    /// run the totals stream through an action without the element filter.
    auto totals_actions = element_filter
        ? std::make_shared<ArrayJoinAction>(array_join.columns, array_join.is_left, is_unaligned, max_block_size, enable_lazy_columns_replication, array_join.array_join_use_nulls)
        : array_join_actions;
    pipeline.addSimpleTransform([&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type)
    {
        bool on_totals = stream_type == QueryPipelineBuilder::StreamType::Totals;
        return std::make_shared<ArrayJoinTransform>(header, on_totals ? totals_actions : array_join_actions, on_totals);
    });
}

void ArrayJoinStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;
    bool first = true;

    settings.out << prefix << (array_join.is_left ? "LEFT " : "") << "ARRAY JOIN ";
    for (const auto & column : array_join.columns)
    {
        if (!first)
            settings.out << ", ";
        first = false;


        settings.out << (settings.pretty ? QueryPlanFormat::formatColumnPretty(column, settings.pretty_names) : column);
    }
    settings.out << '\n';

    if (element_filter)
    {
        settings.out << prefix << "Element filter column: " << element_filter_column_name;
        if (remove_element_filter_column)
            settings.out << " (removed)";
        settings.out << '\n';
        if (!settings.compact)
        {
            auto expression = std::make_shared<ExpressionActions>(element_filter->clone());
            expression->describeActions(settings.out, prefix);
        }
    }
}

void ArrayJoinStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Left", array_join.is_left);

    auto columns_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & column : array_join.columns)
        columns_array->add(column);

    map.add("Columns", std::move(columns_array));

    if (element_filter)
    {
        map.add("Element Filter Column", element_filter_column_name);
        map.add("Removes Element Filter", remove_element_filter_column);
        auto expression = std::make_shared<ExpressionActions>(element_filter->clone());
        map.add("Element Filter Expression", expression->toTree());
    }
}

void ArrayJoinStep::serializeSettings(QueryPlanSerializationSettings & settings, UInt64 /*version*/) const
{
    settings[QueryPlanSerializationSetting::max_block_size] = max_block_size;
}

void ArrayJoinStep::serialize(Serialization & ctx) const
{
    /// The filter is serialized locally (e.g. calculateHashTableCacheKeys) and in plan fragments of plan-based
    /// parallel replicas, which go only to replicas at `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_PARALLEL_REPLICAS`
    /// or later, which can read it. Fusion bails for distributed and serialized plans, so an older worker never receives it
    const bool serialize_filter = element_filter.has_value();

    UInt8 flags = 0;
    if (array_join.is_left)
        flags |= 1;
    if (is_unaligned)
        flags |= 2;
    /// Carried here rather than through serializeSettings: a step's settings object only ever holds
    /// the names that same step writes, and readers that predate this bit ignore it and keep doing
    /// eager replication, which is the correct fallback for a performance-only flag.
    if (enable_lazy_columns_replication)
        flags |= 4;
    if (serialize_filter)
        flags |= 8;
    if (serialize_filter && remove_element_filter_column)
        flags |= 16;
    if (array_join.array_join_use_nulls)
        flags |= 32;

    /// The `array_join_use_nulls` flag exists only since version 1 of this step (written from global
    /// version DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ARRAY_JOIN_USE_NULLS). An older peer would
    /// ignore the bit and pad `LEFT ARRAY JOIN` with defaults instead of `NULL`s on its fragment, silently
    /// changing the result; throw a clear error rather than let it run with different semantics
    /// (the deserialize side checks the same).
    if (array_join.array_join_use_nulls && ctx.step_version < 1)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "ARRAY JOIN with array_join_use_nulls requires query plan serialization version >= {}; "
            "all nodes must run a version that supports it",
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ARRAY_JOIN_USE_NULLS);

    writeIntBinary(flags, ctx.out);

    writeVarUInt(array_join.columns.size(), ctx.out);
    for (const auto & column : array_join.columns)
    {
        /// An array-joined column is named by the plan that built it (`__table1.arr` inside a shipped
        /// fragment, `__table2.arr` outside it), so a cache key takes its position in the input header
        /// instead - the same column sits in the same place in every build.
        if (ctx.for_cache_key)
        {
            const auto & header = *getInputHeaders().front();
            writeVarUInt(header.has(column) ? header.getPositionByName(column) : header.columns(), ctx.out);
        }
        else
            writeStringBinary(column, ctx.out);
    }

    if (serialize_filter)
    {
        if (ctx.for_cache_key)
            writeIntBinary(
                element_filter->getOutputIdentity(
                    element_filter_column_name, ctx.input_header, ctx.registry.for_autopr_plan_matching, ctx.registry.folded_constants),
                ctx.out);
        else
            writeStringBinary(element_filter_column_name, ctx.out);
        element_filter->serialize(ctx.out, ctx.registry, ctx.input_header);
    }
}

QueryPlanStepPtr ArrayJoinStep::clone() const
{
    return std::make_unique<ArrayJoinStep>(*this);
}

QueryPlanStepPtr ArrayJoinStep::deserialize(Deserialization & ctx)
{
    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);

    bool is_left = bool(flags & 1);
    bool is_unaligned = bool(flags & 2);
    bool enable_lazy_columns_replication = bool(flags & 4);
    bool has_element_filter = bool(flags & 8);
    bool remove_element_filter_column = bool(flags & 16);
    bool array_join_use_nulls = bool(flags & 32);

    /// A writer of step version 0 never sets this bit (its serializer fails closed); fail closed at the
    /// version boundary here as well instead of executing with mismatched semantics.
    if (array_join_use_nulls && ctx.step_version < 1)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "ARRAY JOIN with array_join_use_nulls requires query plan serialization version >= {}; "
            "all nodes must run a version that supports it",
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ARRAY_JOIN_USE_NULLS);

    UInt64 num_columns = 0;
    readVarUInt(num_columns, ctx.in);

    ArrayJoin array_join;
    array_join.is_left = is_left;
    array_join.array_join_use_nulls = array_join_use_nulls;
    array_join.columns.resize(num_columns);

    for (auto & column : array_join.columns)
        readStringBinary(column, ctx.in);

    auto step = std::make_unique<ArrayJoinStep>(
        ctx.input_headers.front(),
        std::move(array_join),
        is_unaligned,
        ctx.settings[QueryPlanSerializationSetting::max_block_size],
        enable_lazy_columns_replication);

    if (has_element_filter)
    {
        String filter_column_name;
        readStringBinary(filter_column_name, ctx.in);
        ActionsDAG filter_dag = ActionsDAG::deserialize(ctx.in, ctx.registry, ctx.context, ctx.max_type_complexity);
        step->setElementFilter(std::move(filter_dag), std::move(filter_column_name), remove_element_filter_column);
    }

    return step;
}

void registerArrayJoinStep(QueryPlanStepRegistry & registry);
void registerArrayJoinStep(QueryPlanStepRegistry & registry)
{
    /// Version 1 adds the `array_join_use_nulls` flag (bit 32).
    const QueryPlanStepRegistry::StepVersions versions{{0, 0}, {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ARRAY_JOIN_USE_NULLS}};
    registry.registerStep("ArrayJoin", ArrayJoinStep::deserialize, versions);
}

}
