#include <AggregateFunctions/IAggregateFunction.h>
#include <Interpreters/AdaptiveAggregation/TopK/BucketTopK.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>

namespace DB::QueryPlanOptimizations
{

namespace
{

/// Traces an output column of a pass-through expression to the input column it forwards:
/// aliases are unwrapped, anything computed disqualifies.
const String * traceThroughExpression(const ExpressionStep & expression, const String & name)
{
    const auto * node = expression.getExpression().tryFindInOutputs(name);
    if (!node)
        return nullptr;
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();
    if (node->type != ActionsDAG::ActionType::INPUT)
        return nullptr;
    return &node->result_name;
}

/// Whether the threshold merge may rank groups by values of this type. The `Subadditive` bound
/// does arithmetic on the values, so they must be `UInt64` (which is what both `count` and
/// `uniqExact` return). The extremum bounds only compare values, but the comparison of the
/// peeked values (`IColumn::compareAt`) must order them exactly like the merge of the states
/// does, which excludes floating point (the merge ignores NaNs, and which NaN order matches it
/// depends on the direction) and types whose single-value state falls back to `Field` ordering
/// with quirks (nothing nullable can appear: the plan only sees non-nullable results here).
/// `String` and `FixedString` are also excluded: the merge peeks every cell's partial value
/// into a column up front, and for them that is an extra full copy of the ordering payload
/// before anything is pruned - a memory regression the fixed-width scalars do not have.
bool isThresholdTopKValueType(MergedValueBound bound, const DataTypePtr & type)
{
    WhichDataType which(type);
    if (bound == MergedValueBound::Subadditive)
        return which.isUInt64();
    return which.isInt() || which.isUInt() || which.isDate() || which.isDate32() || which.isDateTime() || which.isDateTime64()
        || which.isDecimal() || which.isEnum();
}

}

size_t tryPushBucketTopKIntoAggregation(QueryPlan::Node * parent_node, QueryPlan::Nodes &, const Optimization::ExtraSettings & /*settings*/)
{
    /// Looks for a `Limit` over a `Sorting` by one aggregate, with only pass-through expressions
    /// between the sort and a final aggregation. The threshold merge needs a merged-value bound.
    /// `BucketTopK::forAggregate` decides how to compare groups in the final conversion. A `HAVING`,
    /// `WITH TOTALS`, `LIMIT BY` or window step breaks the adjacency.
    const auto * limit = typeid_cast<LimitStep *>(parent_node->step.get());
    if (!limit || parent_node->children.size() != 1)
        return 0;

    /// The per-bucket selection permanently drops the other groups, so it cannot serve
    /// `LIMIT WITH TIES` (the output size is not known in advance) or an exact
    /// `rows_before_limit_at_least` (`alwaysReadTillEnd`): the counter runs downstream of the
    /// conversion and would report the kept rows instead of the full group count.
    if (limit->withTies() || limit->alwaysReadTillEnd())
        return 0;

    QueryPlan::Node * sorting_node = parent_node->children.front();
    const auto * sorting = typeid_cast<SortingStep *>(sorting_node->step.get());
    if (!sorting || sorting_node->children.size() != 1)
        return 0;

    const size_t n = sorting->getLimit();
    if (n == 0 || n > BucketTopK::max_limit)
        return 0;

    const auto & description = sorting->getSortDescription();
    if (description.size() != 1 || description.front().with_fill)
        return 0;

    String column = description.front().column_name;
    const bool ascending = description.front().direction > 0;

    QueryPlan::Node * node = sorting_node->children.front();
    while (const auto * expression = typeid_cast<ExpressionStep *>(node->step.get()))
    {
        /// An `arrayJoin` between the aggregation and the sort changes row multiplicity per group,
        /// and over an empty array it produces no row at all. The best n groups of a bucket are then
        /// no longer a superset of the rows the limit needs, and the groups pruned inside the bucket
        /// can be precisely the ones that would have survived. The sibling gates in
        /// `optimizeGroupByTopK` and in the planner reject the same shape.
        if (expression->getExpression().hasArrayJoin())
            return 0;

        const String * traced = traceThroughExpression(*expression, column);
        if (!traced || node->children.size() != 1)
            return 0;
        column = *traced;
        node = node->children.front();
    }

    auto * aggregating = typeid_cast<AggregatingStep *>(node->step.get());
    if (!aggregating)
        return 0;

    const auto & params = aggregating->getParams();
    /// An in-order aggregation has no two-level conversion to run the selection in.
    if (!aggregating->isFinal() || aggregating->inOrder() || aggregating->isGroupingSets() || params.overflow_row
        || params.keys_size == 0)
        return 0;

    /// `Nullable` keys take both optimizations. A method of several keys stores the NULL flags in its keys.
    /// The method of one key keeps the NULL key in a slot of its own, which both optimizations rank like a
    /// cell (see `Aggregator::convertOneBucketToChunkTopKImpl` and
    /// `Aggregator::mergeAndConvertOneBucketToChunkThresholdTopKImpl`). `LowCardinality` keys get the
    /// selection only: the threshold merge below does not serve them.
    const auto & header = node->step->getOutputHeader();
    bool has_low_cardinality_key = false;
    for (const auto & key : params.keys)
        if (typeid_cast<const DataTypeLowCardinality *>(header->getByName(key).type.get()))
            has_low_cardinality_key = true;

    for (size_t i = 0; i < params.aggregates.size(); ++i)
    {
        const auto & aggregate = params.aggregates[i];
        if (aggregate.column_name != column)
            continue;

        /// The top-K threshold merge (see `Aggregator::Params::threshold_top_k`) serves any
        /// aggregate with a declared merged-value bound; at run time it yields to the lone
        /// count's conversion-stage selection below (a plain scan there beats the value-peeking
        /// walk) and stands down in a few other cases (single-level tables, dataflow statistics
        /// collection).
        /// The in-order aggregation never runs the threshold merge (see `AggregatingStep::applyOrder`,
        /// which also drops it when the order is applied after this pass).
        if (!description.front().collator && !aggregating->inOrder() && !has_low_cardinality_key)
        {
            const auto bound = aggregate.function->getMergedValueBound();
            /// The `Subadditive` bound serves only the descending order. It is one-sided (see
            /// `MergedValueBound`): it bounds the merged value from above, which is what the
            /// descending threshold needs. The ascending order would instead need the lower
            /// half, which the wrapping `UInt64` accumulators of `count` and `sum` cannot
            /// promise - and it would not pay off anyway: its threshold (the smallest head)
            /// stays at the level of the typical partial value, which for near-uniform data
            /// never rises above the candidates, so the merge would degenerate into visiting
            /// every group. The extremum bounds are exact, but they converge only in the direction
            /// of the extremum itself: `max` descending and `min` ascending, where the merged value
            /// of a group equals its best partial value, so the walk stops right after the
            /// candidate heap fills. In the opposite direction (`max` ascending, `min` descending)
            /// the merged value of a group is its worst partial value, which can sit far behind
            /// the partial values the walk pops, so the threshold stays open across several tables
            /// and the walk degenerates into visiting most of the groups.
            const bool bound_serves_direction = (bound == MergedValueBound::Maximum && !ascending)
                || (bound == MergedValueBound::Minimum && ascending) || (bound == MergedValueBound::Subadditive && !ascending);
            if (bound_serves_direction && isThresholdTopKValueType(bound, aggregate.function->getResultType()))
            {
                aggregating->enableThresholdTopK(
                    Aggregator::Params::ThresholdTopKParams{
                        .k = n, .ascending = ascending, .aggregate_index = i, .bound = bound});
            }
        }

        /// A bucket can use either optimization. For a lone count a plain scan beats the threshold
        /// merge. With other aggregates, the threshold merge goes first because it can skip merging
        /// their states. If it declines, for example when groups span many per-thread tables,
        /// selection still trims the conversion.
        ///
        /// `AggregatingStep::serialize` does not write the selection. A distributed task, shard or
        /// replica optimizes the plan it receives and derives the selection itself.
        aggregating->enableBucketTopK(BucketTopK::forAggregate(n, i, aggregate, description.front()));
        return 0;
    }

    return 0;
}

}
