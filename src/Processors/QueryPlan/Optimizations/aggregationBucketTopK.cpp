#include <algorithm>
#include <limits>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/hasNullable.h>
#include <Functions/IFunction.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/convertFieldToType.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Common/typeid_cast.h>

namespace DB::QueryPlanOptimizations
{

namespace
{

/// If a group passes `HAVING`, every group ahead of it or tied with it must pass too. Only then
/// can the merge use its top-K bounds before applying the filter. Keep the filter in the plan
/// because some buckets convert without selection.
std::optional<Aggregator::Params::TopKHaving> topKHavingBound(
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
    auto * lhs = predicate->children[0]->getWithoutAlias();
    auto * rhs = predicate->children[1]->getWithoutAlias();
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

    return Aggregator::Params::TopKHaving{std::move(column), name == "less" || name == "greater"};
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
    /// A limit over a sort by one aggregate, with only pass-through expressions and an optional
    /// range on that aggregate between the sort and the final aggregation.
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
    if (description.size() != 1 || description.front().with_fill)
        return 0;

    const bool ascending = description.front().direction > 0;
    auto traced = description;
    constexpr size_t unlimited = std::numeric_limits<size_t>::max();
    QueryPlan::Node * node = sorting_node->children.front();
    if (!peelPassThroughExpressions(node, traced, unlimited))
        return 0;

    std::optional<Aggregator::Params::TopKHaving> having;
    if (const auto * filter = typeid_cast<const FilterStep *>(node->step.get()))
    {
        auto & sort = traced.front();
        const auto * output = filter->getExpression().tryFindInOutputs(sort.column_name);
        if (!output || node->children.size() != 1)
            return 0;
        const auto * input = output->getWithoutAlias();
        if (input->type != ActionsDAG::ActionType::INPUT)
            return 0;
        having = topKHavingBound(*filter, *input, sort);
        if (!having)
            return 0;
        sort.column_name = input->result_name;
        node = node->children.front();
        if (!peelPassThroughExpressions(node, traced, unlimited))
            return 0;
    }

    auto * aggregating = typeid_cast<AggregatingStep *>(node->step.get());
    if (!aggregating)
        return 0;

    const auto & params = aggregating->getParams();
    /// An in-order aggregation has no two-level conversion to run the selection in.
    if (!aggregating->isFinal() || aggregating->inOrder() || aggregating->isGroupingSets() || params.overflow_row
        || params.keys_size == 0)
        return 0;

    /// A group limit must see all groups, including those rejected by `HAVING`.
    if (having && params.max_rows_to_group_by)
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
        if (aggregate.column_name != traced.front().column_name)
            continue;

        aggregating->setTopKHaving(std::move(having));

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
        aggregating->enableBucketTopK(n, ascending, i);
        return 0;
    }

    return 0;
}

}
