#include <Processors/QueryPlan/Optimizations/RelationStatistics.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <algorithm>
#include <limits>

#include <DataTypes/DataTypeLowCardinality.h>
#include <Functions/IFunction.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Storages/MergeTree/KeyCondition.h>

namespace DB::QueryPlanOptimizations
{

ColumnStats makeGroupingKeyStats(const ColumnStats & input, const RelationStats & input_relation)
{
    ColumnStats result = input;
    result.null_fraction.reset();
    if (input_relation.estimated_rows && result.num_distinct_values > *input_relation.estimated_rows)
    {
        result.num_distinct_values = *input_relation.estimated_rows;
        if (!input_relation.exactRows())
            result.ndv_provenance.add(EstimatedRowCountClamp);
    }
    return result;
}

void keepOnlyEnclosingValueRange(ColumnStats & stats)
{
    if (stats.valueRange(ValueRangeGuarantee::Superset))
        return;
    stats.min_value.reset();
    stats.max_value.reset();
}

void keepOnlyEnclosingValueRanges(UnorderedMapWithMemoryTracking<String, ColumnStats> & column_stats)
{
    for (auto & [_, stats] : column_stats)
        keepOnlyEnclosingValueRange(stats);
}

void updateJoinKeyDistinctCounts(
    ColumnStats & left_stats,
    ColumnStats & right_stats,
    JoinKind kind,
    JoinStrictness strictness)
{
    bool update_left = false;
    bool update_right = false;
    if (strictness == JoinStrictness::Semi)
    {
        /// Only the output side is filtered to matching keys; the other side is not in the output.
        update_left = kind == JoinKind::Left;
        update_right = kind == JoinKind::Right;
    }
    else if (strictness != JoinStrictness::Anti)
    {
        /// An outer join preserves the named side, so only the non-preserved side can lose key values.
        update_left = kind == JoinKind::Inner || kind == JoinKind::Right
            || kind == JoinKind::Cross || kind == JoinKind::Comma;
        update_right = kind == JoinKind::Inner || kind == JoinKind::Left
            || kind == JoinKind::Cross || kind == JoinKind::Comma;
    }

    const UInt64 minimum = std::min(left_stats.num_distinct_values, right_stats.num_distinct_values);
    if (update_left)
        left_stats.num_distinct_values = minimum;
    if (update_right)
        right_stats.num_distinct_values = minimum;
}

/// Skip wrappers which preserve every value, including those around a computed column.
static const ActionsDAG::Node & skipValuePreservingActions(const ActionsDAG::Node & expression)
{
    const auto * node = &expression;
    while (node->children.size() == 1)
    {
        const auto hop = describeActionsDAGLineageHop(*node);
        if (!hop || hop->kind == ActionsDAGLineageKind::DistinctValuesBound)
            break;
        node = node->children.front();
    }
    return *node;
}

static std::optional<Int128> getMonotonicOutputSpan(const ActionsDAG::Node & node, const ColumnStats & stats)
{
    const auto & function = node.function_base;
    if (node.children.size() != 1 || !function->hasInformationAboutMonotonicity() || !function->isSuitableForConstantFolding())
        return {};

    const auto & input_type = node.children.front()->result_type;
    const WhichDataType source(removeLowCardinalityAndNullable(input_type));
    const WhichDataType result(removeLowCardinalityAndNullable(node.result_type));
    if (input_type->lowCardinality() || !(source.isNativeInteger() || source.isDateOrDate32OrDateTimeOrDateTime64())
        || !(result.isNativeInteger() || result.isDateOrDate32() || result.isDateTime()))
        return {};

    const auto range = stats.valueRange(ValueRangeGuarantee::Superset);
    if (!range || range->min.isNull() || range->max.isNull() || range->min > range->max)
        return {};

    /// Require monotonicity over the entire range, including gaps between parts.
    const auto bounds = KeyCondition::applyMonotonicFunctionsChainToRange(Range(range->min, true, range->max, true), {function}, 0, input_type);
    if (!bounds || !isInt64OrUInt64FieldType(bounds->left.getType()) || bounds->left.getType() != bounds->right.getType()
        || bounds->left > bounds->right)
        return {};

    /// The inclusive span can be 2^64, even when both endpoints fit in `Int64`.
    return bounds->left.getType() == Field::Types::UInt64
        ? Int128(bounds->right.safeGet<UInt64>()) - bounds->left.safeGet<UInt64>() + 1
        : Int128(bounds->right.safeGet<Int64>()) - bounds->left.safeGet<Int64>() + 1;
}

std::optional<UInt64> estimateExpressionDistinctValues(
    const ActionsDAG::Node & expression,
    const UnorderedMapWithMemoryTracking<String, ColumnStats> & inputs,
    const ColumnStats * input_stats)
{
    if (inputs.empty())
        return {};

    const auto & node = skipValuePreservingActions(expression);
    const auto & function = node.function_base;
    if (node.type != ActionsDAG::ActionType::FUNCTION || !function || node.children.empty() || !function->isDeterministic())
        return {};

    const auto & argument = *node.children.front();
    const auto & input = skipValuePreservingActions(argument);
    if (input.type != ActionsDAG::ActionType::INPUT)
        return {};

    /// Projections have already resolved the input through `traceActionsDAGLineage`.
    if (!input_stats)
    {
        const auto it = inputs.find(input.result_name);
        if (it == inputs.end())
            return {};
        input_stats = &it->second;
    }

    const UInt64 input_ndv = input_stats->num_distinct_values;
    if (!input_ndv)
        return {};

    /// A function mapping NULL to a value could add another distinct key.
    if (isNullableOrLowCardinalityNullable(argument.result_type) && (!node.function || !node.function->isNullPropagating(node.result_type)))
        return {};

    if (const auto divisor = getUnsignedModuloDivisor(node))
        return std::min(input_ndv, *divisor);
    if (const auto span = getMonotonicOutputSpan(node, *input_stats))
        return static_cast<UInt64>(std::min<Int128>(input_ndv, *span));
    return {};
}

void remapColumnStats(UnorderedMapWithMemoryTracking<String, ColumnStats> & mapped, const ActionsDAG & actions)
{
    /// Column statistics are usually absent; do not pay for a full lineage walk of the
    /// `ActionsDAG` when there is nothing to remap.
    if (mapped.empty())
        return;

    UnorderedMapWithMemoryTracking<String, ColumnStats> original;
    original.swap(mapped);

    const auto lineage = traceActionsDAGLineage(actions);
    const auto & inputs = actions.getInputs();
    const auto & outputs = actions.getOutputs();
    for (const auto & output_lineage : lineage)
    {
        if (!output_lineage.input)
            continue;

        const auto stats_it = original.find(inputs[output_lineage.input->input_position]->result_name);
        if (stats_it == original.end())
            continue;

        ColumnStats stats = stats_it->second;
        /// Add the offset, guarding against overflow when the source NDV is near the maximum.
        if (stats.num_distinct_values <= std::numeric_limits<UInt64>::max() - output_lineage.input->ndv_delta)
            stats.num_distinct_values += output_lineage.input->ndv_delta;
        if (output_lineage.input->kind == ActionsDAGLineageKind::DistinctValuesBound)
        {
            if (const auto ndv = estimateExpressionDistinctValues(*outputs[output_lineage.output_position], original, &stats_it->second))
                stats.num_distinct_values = *ndv;

            /// The measured range does not describe the values of a function that may change them (e.g. `negate(k)`),
            /// and `NDVBoundExpression` keeps no value-range guarantee, so this clears the range. The NULL fraction
            /// stays with its provenance: a `CAST` can turn NULL rows into values, which the provenance records.
            stats.addTransformation(NDVBoundExpression);
            keepOnlyEnclosingValueRange(stats);
        }
        /// A hop that changes the type (e.g. `toString(k)`) changes the value bytes, so drop the
        /// width to unknown.
        if (!output_lineage.input->preserves_width)
            stats.avg_bytes = 0;
        mapped[outputs[output_lineage.output_position]->result_name] = stats;
    }
}

UInt64 toUInt64Saturating(Float64 estimate)
{
    if (!(estimate > 0))
        return 0;
    if (estimate >= static_cast<Float64>(std::numeric_limits<UInt64>::max()))
        return std::numeric_limits<UInt64>::max();
    return static_cast<UInt64>(estimate);
}

}
