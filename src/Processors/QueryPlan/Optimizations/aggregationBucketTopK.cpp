#include <algorithm>
#include <limits>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/hasNullable.h>
#include <Functions/IFunction.h>
#include <Interpreters/AdaptiveAggregation/TopK/BucketTopK.h>
#include <Interpreters/convertFieldToType.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/aggregationTopK.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Common/typeid_cast.h>

namespace DB::QueryPlanOptimizations
{

namespace
{

/// If a group passes `HAVING`, every group ahead of it or tied with it must pass too. Only then
/// can the merge use its top-K bounds before applying the filter. Keep the filter in the plan
/// because some buckets convert without selection.
std::optional<BucketTopK::HavingBound> topKHavingBound(
    const FilterStep & filter, const ActionsDAG::Node & rank, const SortColumnDescription & sort)
{
    const auto & dag = filter.getExpression();
    if (sort.collator || dag.hasArrayJoin() || isSensitiveToEvaluationCount(dag))
        return {};

    const auto * predicate = dag.findInOutputs(filter.getFilterColumnName()).getWithoutAlias();
    if (predicate->type != ActionsDAG::ActionType::FUNCTION || predicate->children.size() != 2)
        return {};

    /// Put the operand that sorts first on the left, so `r > 2` and `2 < r` match the same descending sort.
    const auto & name = predicate->function_base->getName();
    const auto * lhs = predicate->children[0]->getWithoutAlias();
    const auto * rhs = predicate->children[1]->getWithoutAlias();
    if (name == "greater" || name == "greaterOrEquals")
        std::swap(lhs, rhs);
    else if (name != "less" && name != "lessOrEquals")
        return {};
    if (sort.direction < 0)
        std::swap(lhs, rhs);
    if (lhs != &rank || rhs->type != ActionsDAG::ActionType::COLUMN)
        return {};

    /// Comparisons reject NULLs and NaNs. Neither may sort ahead of a passing value. A comparison
    /// of nested or runtime types need not order their elements the same way as the sort.
    const auto type = removeLowCardinalityAndNullable(rank.result_type);
    if (sort.nulls_direction != sort.direction && (canContainNull(*rank.result_type) || isFloat(type)))
        return {};
    if (!type->isComparable() || hasRuntimeTypedType(type) || hasTypeThatCanContainNulls(type)
        || (!isFloat(type) && hasTypeThatCanContainFloat(type)))
        return {};

    /// The comparison must preserve the order of the result type. A nullable operand has no declared
    /// comparison domain, but its non-NULL values still compare in numeric order. In `sum(price) > 0`
    /// only the integer constant is rescaled. Rescaling a decimal rank itself could overflow.
    const auto bound_type = removeLowCardinalityAndNullable(rhs->result_type);
    const bool numeric = (isInteger(type) || isFloat(type)) && (isInteger(bound_type) || isFloat(bound_type));
    if (!type->equals(*bound_type) && !numeric && !(isDecimal(type) && isInteger(bound_type))
        && !predicate->function_base->getComparisonOrderDomain().isValid())
        return {};

    const auto value = tryConvertFieldToType(rhs->column->getField(), *type, bound_type.get(), {}, /*strict=*/true);
    if (value.isNull() || value.isNaN())
        return {};

    /// Even a strict conversion can leave a string wider than the target `FixedString` column.
    auto column = rank.result_type->createColumn();
    if (!column->tryInsert(value))
        return {};

    return BucketTopK::HavingBound{std::move(column), name == "less" || name == "greater"};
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

std::optional<AggregationTopK> findAggregationTopK(QueryPlan::Node & limit_node)
{
    /// A limit over a sort whose first key is an aggregate. Expressions must pass that key
    /// through unchanged. A filter may restrict it to a leading range of the sort order.
    const auto * limit = typeid_cast<LimitStep *>(limit_node.step.get());
    if (!limit || limit_node.children.size() != 1)
        return {};

    /// The per-bucket selection permanently drops the other groups, so it cannot serve
    /// `LIMIT WITH TIES` (the output size is not known in advance) or an exact
    /// `rows_before_limit_at_least` (`alwaysReadTillEnd`): the counter runs downstream of the
    /// conversion and would report the kept rows instead of the full group count.
    if (limit->withTies() || limit->alwaysReadTillEnd())
        return {};

    QueryPlan::Node * sorting_node = limit_node.children.front();
    const auto * sorting = typeid_cast<SortingStep *>(sorting_node->step.get());
    if (!sorting || sorting_node->children.size() != 1)
        return {};

    const size_t n = sorting->getLimit();
    if (n == 0 || n > BucketTopK::max_limit)
        return {};

    const auto & description = sorting->getSortDescription();
    if (description.empty() || std::ranges::any_of(description, &SortColumnDescription::with_fill))
        return {};

    /// Only the leading aggregate sets the cutoff. The final sort resolves ties using all
    /// remaining expressions, including those that depend on other aggregate results.
    SortDescription traced;
    traced.push_back(description.front());
    constexpr size_t unlimited = std::numeric_limits<size_t>::max();
    QueryPlan::Node * node = sorting_node->children.front();
    if (!peelPassThroughExpressions(node, traced, unlimited))
        return {};

    std::optional<BucketTopK::HavingBound> having;
    if (const auto * filter = typeid_cast<const FilterStep *>(node->step.get()))
    {
        auto & sort = traced.front();
        const auto * output = filter->getExpression().tryFindInOutputs(sort.column_name);
        if (!output || node->children.size() != 1)
            return {};
        const auto * input = output->getWithoutAlias();
        if (input->type != ActionsDAG::ActionType::INPUT)
            return {};
        having = topKHavingBound(*filter, *input, sort);
        if (!having)
            return {};
        sort.column_name = input->result_name;
        node = node->children.front();
        if (!peelPassThroughExpressions(node, traced, unlimited))
            return {};
    }

    auto * aggregating = typeid_cast<AggregatingStep *>(node->step.get());
    if (!aggregating)
        return {};

    const auto & aggregation = aggregating->getDescription();
    /// An in-order aggregation has no two-level conversion to run the selection in.
    if (!aggregating->isFinal() || aggregating->inOrder() || aggregating->isGroupingSets() || aggregation.overflow_row
        || aggregation.keys.empty())
        return {};

    for (size_t i = 0; i < aggregation.aggregates.size(); ++i)
        if (aggregation.aggregates[i].column_name == traced.front().column_name)
            return AggregationTopK{*node, *aggregating, *sorting, i, std::move(having)};
    return {};
}

size_t tryPushBucketTopKIntoAggregation(QueryPlan::Node * parent_node, QueryPlan::Nodes &, const Optimization::ExtraSettings & /*settings*/)
{
    auto top_k = findAggregationTopK(*parent_node);
    if (!top_k)
        return 0;

    auto & aggregating = top_k->aggregating;
    const auto & aggregation = aggregating.getDescription();
    const auto & description = top_k->sorting.getSortDescription();
    const size_t n = top_k->sorting.getLimit();
    const bool ascending = description.front().direction > 0;
    const auto ties = description.size() == 1 ? BucketTopK::Ties::KeepAny : BucketTopK::Ties::KeepAll;

    /// `Nullable` keys take both optimizations. A method of several keys stores the NULL flags in its keys.
    /// The method of one key keeps the NULL key in a slot of its own, which both optimizations rank like a
    /// cell (see `Aggregator::convertOneBucketToChunkTopKImpl` and
    /// `Aggregator::mergeAndConvertOneBucketToChunkThresholdTopKImpl`). `LowCardinality` keys get the
    /// selection only: the threshold merge below does not serve them.
    const auto & header = aggregating.getOutputHeader();
    bool has_low_cardinality_key = false;
    for (const auto & key : aggregation.getKeyNames())
        if (typeid_cast<const DataTypeLowCardinality *>(header->getByName(key).type.get()))
            has_low_cardinality_key = true;

    const auto aggregates = aggregation.getAggregateDescriptions();
    const size_t i = top_k->rank_index;
    const auto & aggregate = aggregates[i];

    /// The top-K threshold merge (see `Aggregator::Params::threshold_top_k`) serves any
    /// aggregate with a declared merged-value bound; at run time it yields to the lone
    /// count's conversion-stage selection below (a plain scan there beats the value-peeking
    /// walk) and stands down in a few other cases (single-level tables, dataflow statistics
    /// collection).
    /// The in-order aggregation never runs the threshold merge (see `AggregatingStep::applyOrder`,
    /// which also drops it when the order is applied after this pass).
    if (!description.front().collator && !aggregating.inOrder() && !has_low_cardinality_key)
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
        /// of a group equals its best partial value, so the walk stops once it has the
        /// best groups and any required ties. In the opposite direction (`max` ascending, `min` descending)
        /// the merged value of a group is its worst partial value, which can sit far behind
        /// the partial values the walk pops, so the threshold stays open across several tables
        /// and the walk degenerates into visiting most of the groups.
        const bool bound_serves_direction = (bound == MergedValueBound::Maximum && !ascending)
            || (bound == MergedValueBound::Minimum && ascending) || (bound == MergedValueBound::Subadditive && !ascending);
        if (bound_serves_direction && isThresholdTopKValueType(bound, aggregate.function->getResultType()))
        {
            aggregating.enableThresholdTopK(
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
    aggregating.enableBucketTopK(BucketTopK::forAggregate(n, i, aggregate, description.front(), std::move(top_k->having), ties));
    return 0;
}

}
