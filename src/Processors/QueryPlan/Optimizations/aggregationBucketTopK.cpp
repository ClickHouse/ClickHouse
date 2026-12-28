#include <AggregateFunctions/AggregateFunctionCount.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>

#include <algorithm>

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

bool isNarrowIntegerType(const DataTypePtr & type)
{
    const WhichDataType which(type);
    return (which.isNativeInt() || which.isNativeUInt()) && type->getSizeOfValueInMemory() <= 4;
}

/// The positive-sum rank of `function` (see `Aggregator::Params::bucket_top_k_positive_sum`): a `sum` of an integer of up
/// to 32 bits, a `countIf` of a `UInt8` condition, or a `sumIf` of both, where an argument can be `Nullable`. A row of
/// such an integer adds at most 2^32 to the sum, which keeps the bins of the rows below their counters' limit. A NULL
/// result, of a group whose values are all NULL, ranks last only with `NULLS LAST` (`nulls_last`).
Aggregator::Params::BucketTopKPositiveSum positiveSumRankOf(const IAggregateFunction & function, bool nulls_last)
{
    using PositiveSum = Aggregator::Params::BucketTopKPositiveSum;
    const auto & arguments = function.getArgumentTypes();
    if (std::ranges::any_of(arguments, [](const DataTypePtr & type) { return canContainNull(*type) && !type->isNullable(); }))
        return PositiveSum::None;
    if (function.getResultType()->isNullable() && !nulls_last)
        return PositiveSum::None;

    const String name = function.getName();
    const bool count_if = name == "countIf";
    if (name != "sum" && !count_if && name != "sumIf")
        return PositiveSum::None;
    /// The `Null` combinator of a `Nullable` argument wraps the function, and the `If` combinator the `sum` or `count`.
    auto nested = function.getNestedFunction();
    if (nested && nested->getName() == name)
        nested = nested->getNestedFunction();
    if (name == "sum")
        return arguments.size() == 1 && !nested && isNarrowIntegerType(removeNullable(arguments.front())) ? PositiveSum::Sum
                                                                                                           : PositiveSum::None;
    if (!nested || nested->getNestedFunction() || nested->getName() != (count_if ? "count" : "sum")
        || arguments.size() != (count_if ? 1 : 2) || !WhichDataType(removeNullable(arguments.back())).isUInt8())
        return PositiveSum::None;
    if (count_if)
        return PositiveSum::CountIf;
    return isNarrowIntegerType(removeNullable(arguments.front())) ? PositiveSum::SumIf : PositiveSum::None;
}

}

size_t tryPushBucketTopKIntoAggregation(QueryPlan::Node * parent_node, QueryPlan::Nodes &, const Optimization::ExtraSettings & /*settings*/)
{
    /// The shape: Limit over Sorting (with a pushed-down limit) over zero or more pass-through
    /// expressions over a final aggregation, and the first sort column is one of the aggregation's
    /// outputs. More sort columns after it only order the groups that tie by the first one, which
    /// the selection by a count in the descending order serves by keeping the ties (see below); the other
    /// optimizations need the first column to be the only one. Serves two optimizations: the top-K threshold merge, for any
    /// aggregate with a declared merged-value bound, and the bucket-local Top-K conversion, for
    /// the output of the aggregation's lone `count`, `uniqExact` or `uniqExactIf`, of a `max` descending or `min` ascending,
    /// or of a `sum`, `countIf` or `sumIf` descending. `HAVING`,
    /// `WITH TOTALS`, `LIMIT BY` and windows sit between the aggregation and the sorting as their
    /// own steps and break the adjacency.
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
    if (n == 0 || n > Aggregator::Params::max_bucket_top_k)
        return 0;

    const auto & description = sorting->getSortDescription();
    if (description.empty() || std::ranges::any_of(description, [](const auto & sort_column) { return sort_column.with_fill; }))
        return 0;

    /// With more sort columns, the limit takes the groups that tie by the first one in the order of the rest.
    /// A group can be in the result only if its value of the first column is not worse than the n-th best one,
    /// whatever the rest are, so the selection stays exact if it keeps every group that ties at its boundary
    /// instead of any n best groups. Only the selection by a `count` in the descending order does that
    /// (see `Aggregator::Params::bucket_top_k_keeps_ties`).
    const bool keeps_ties = description.size() > 1;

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
        if (!keeps_ties && !description.front().collator && !aggregating->inOrder() && !has_low_cardinality_key)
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

        /// The conversion-stage selection ranks by a count it reads without converting the group: any
        /// lone `count` - `count()`, and `count(x)` in both of its forms (the plain one for a non-nullable
        /// argument, `AggregateFunctionCountNotNullUnary` for a nullable one) - or the exact distinct
        /// count `uniqExact` finalizes from its set, also as `uniqExactIf` over the rows its condition
        /// admits (the analyzer makes it of `uniqExact(if(...))`). No parameters: a parametric `count` is
        /// another function. The adaptive aggregation also bounds these counts by the rows of a group to
        /// skip groups (see `AdaptiveTopKPruning`), which an approximate `uniq` estimate could exceed,
        /// and so could a combinator that takes several values from a row, like `-Array`.
        const auto & function = *aggregate.function;
        const String name = function.getName();
        const bool lone_count = name == "count" && aggregate.parameters.empty();
        const bool distinct_count = (name == "uniqExact" || name == "uniqExactIf") && aggregate.parameters.empty()
            && WhichDataType(function.getResultType()).isUInt64();
        /// Of the selections, only the one by a `count` keeps the ties. The one by `uniqExact` destroys the states of
        /// the losers while it scans, so it could not give a bucket up when most of its groups tie.
        /// And only in the descending order. The smallest count is usually shared by a large part of the groups,
        /// so in the ascending order the buckets would be given up, with nothing in return for what the aggregation
        /// does to prune by the count.
        /// And only by the `count` that `Aggregator` ranks by its count state, not by its finalized result: the
        /// selection by the finalized result destroys the states of the losers as well. `count` of a `Nullable`
        /// argument is `AggregateFunctionCountNotNullUnary`, which is ranked by its finalized result.
        if (keeps_ties && (!lone_count || ascending || !typeid_cast<const AggregateFunctionCount *>(&function)))
            return 0;

        if (!lone_count && !distinct_count)
        {
            /// Ranked by the order-preserving key of its value (see `Aggregator::Params::bucket_top_k_extremum`). Floating
            /// point is excluded: the order of NaN depends on the direction.
            /// A `Nullable` argument is wrapped in the `Null` combinator, and its NULL result ranks last only with `NULLS LAST`.
            if ((name == "max" && !ascending) || (name == "min" && ascending))
            {
                const auto & arguments = function.getArgumentTypes();
                const auto nested = function.getNestedFunction();
                const bool plain = arguments.size() == 1 && !canContainNull(*arguments.front()) && !nested;
                const bool nullable = arguments.size() == 1 && arguments.front()->isNullable() && nested
                    && nested->getName() == name && !nested->getNestedFunction() && function.getResultType()->isNullable()
                    && description.front().nulls_direction == description.front().direction;
                if (aggregate.parameters.empty() && (plain || nullable)
                    && isRowSelectionOrderingType(removeNullable(function.getResultType())->getTypeId())
                    && !description.front().collator)
                {
                    aggregating->enableBucketTopK(
                        n,
                        /*ascending=*/false,
                        i,
                        name == "max" ? Aggregator::Params::BucketTopKExtremum::Max : Aggregator::Params::BucketTopKExtremum::Min);
                    return 0;
                }
            }

            /// A `sum`, `countIf` or `sumIf` descending is ranked by the order-preserving key of its value too.
            if (!ascending && aggregate.parameters.empty() && !description.front().collator)
            {
                const auto & sort_column = description.front();
                const bool nulls_last = sort_column.nulls_direction == sort_column.direction;
                if (const auto positive_sum = positiveSumRankOf(function, nulls_last);
                    positive_sum != Aggregator::Params::BucketTopKPositiveSum::None)
                {
                    aggregating->enableBucketTopK(n, /*ascending=*/false, i, Aggregator::Params::BucketTopKExtremum::None, positive_sum);
                    /// A bucket converted without the threshold of the adaptive merge is selected by the result.
                    aggregating->enableResultBucketTopK(n, sort_column.direction, sort_column.nulls_direction, i);
                    return 0;
                }
            }

            /// Any other rank with an ordered result is selected by that result, compared like the sort without its
            /// collation.
            const auto & sort_column = description.front();
            if (sort_column.collator || !function.getResultType()->isComparable())
                return 0;

            aggregating->enableResultBucketTopK(n, sort_column.direction, sort_column.nulls_direction, i);
            return 0;
        }

        /// The conversion-stage selection by the count (`bucket_top_k`) is enabled alongside the
        /// threshold merge; at run time they are mutually exclusive per bucket. For the lone count
        /// the selection wins outright: a plain scan of the merged bucket beats the value-peeking
        /// walk. When other aggregates ride along, the threshold merge is tried first - it also
        /// skips merging the losers' other states - and when it declines (e.g. the groups are
        /// split across the per-thread tables), the bucket is merged as usual and the selection
        /// still trims its conversion.
        ///
        /// `AggregatingStep::serialize` does not write the selection. A task of a distributed plan, a shard or a replica
        /// optimizes the plan that it receives, and so derives the selection itself, like the threshold merge above.
        aggregating->enableBucketTopK(
            n, ascending, i, Aggregator::Params::BucketTopKExtremum::None, Aggregator::Params::BucketTopKPositiveSum::None, keeps_ties);
        return 0;
    }

    return 0;
}

}
