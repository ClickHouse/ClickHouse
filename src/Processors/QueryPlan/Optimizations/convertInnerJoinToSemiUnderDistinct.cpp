#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Core/Joins.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/JoinUtils.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>

#include <string_view>

namespace DB::QueryPlanOptimizations
{

namespace
{

bool isDuplicateInsensitiveAggregateFunction(const IAggregateFunction & function)
{
    static constexpr std::string_view names[]
        = {"min", "max", "any", "anyLast", "uniq", "uniqExact", "uniqCombined", "uniqCombined64", "uniqHLL12", "uniqTheta",
           "groupBitAnd", "groupBitOr"};

    const String name = function.getName();
    if (name.ends_with("Distinct"))
        return true;
    for (const auto & allowed : names)
        if (name == allowed)
            return true;
    return false;
}

bool isDuplicateInsensitiveAggregation(const AggregatingStep & aggregating)
{
    const auto & params = aggregating.getParams();
    if (params.only_merge)
        return false;
    for (const auto & aggregate : params.aggregates)
        if (!aggregate.function || !isDuplicateInsensitiveAggregateFunction(*aggregate.function))
            return false;
    return true;
}

bool isUnderDuplicateInsensitiveStep(const Stack & stack)
{
    for (size_t i = stack.size() - 1; i-- > 0;)
    {
        const IQueryPlanStep * step = stack[i].node->step.get();

        if (typeid_cast<const DistinctStep *>(step))
            return true;

        if (const auto * aggregating = typeid_cast<const AggregatingStep *>(step))
            return isDuplicateInsensitiveAggregation(*aggregating);

        if (const auto * expression = typeid_cast<const ExpressionStep *>(step))
        {
            if (isSensitiveToEvaluationCount(expression->getExpression()))
                return false;
            continue;
        }

        if (const auto * filter = typeid_cast<const FilterStep *>(step))
        {
            if (isSensitiveToEvaluationCount(filter->getExpression()))
                return false;
            continue;
        }

        return false;
    }
    return false;
}

bool hasOnlyEquiKeys(const JoinOperator & join_operator)
{
    if (join_operator.expression.empty() || !join_operator.residual_filter.empty())
        return false;

    for (const auto & predicate : join_operator.expression)
    {
        auto [op, lhs, rhs] = predicate.asBinaryPredicate();
        if (op != JoinConditionOperator::Equals)
            return false;
        if (!((lhs.fromLeft() && rhs.fromRight()) || (lhs.fromRight() && rhs.fromLeft())))
            return false;
    }
    return true;
}

}

bool tryConvertInnerJoinToSemiUnderDistinct(const Stack & stack)
{
    if (stack.size() < 2)
        return false;

    QueryPlan::Node & join_node = *stack.back().node;
    auto * join = typeid_cast<JoinStepLogical *>(join_node.step.get());
    if (!join || join_node.children.size() != 2)
        return false;

    auto & join_operator = join->getJoinOperator();
    if (!isInner(join_operator.kind) || join_operator.strictness != JoinStrictness::All
        || join_operator.set_operation != JoinSetOperation::None)
        return false;

    if (join->hasCorrelatedExpressions() || join->getActionsDAG().hasArrayJoin())
        return false;

    if (join->getPlannedAlgorithm() || join->getPlannedMergeOrder() || join->inputsSortedByKey())
        return false;

    if (!hasOnlyEquiKeys(join_operator))
        return false;

    if (isPreparedJoinStorage(*join_node.children.back())
        || canProduceTotals(*join_node.children.front()) || canProduceTotals(*join_node.children.back()))
        return false;

    bool reads_left = false;
    bool reads_right = false;
    for (const auto & output : join->getOutputActions())
    {
        const auto & sources = output.getSourceRelations();
        reads_left |= sources.test(JoinStepLogical::getInputIndex(JoinTableSide::Left));
        reads_right |= sources.test(JoinStepLogical::getInputIndex(JoinTableSide::Right));
    }
    if (reads_left && reads_right)
        return false;

    const JoinKind new_kind = reads_left ? JoinKind::Left : JoinKind::Right;
    if (!JoinCommon::canBeExecutedByEnabledAlgorithm(join->getJoinSettings(), new_kind, JoinStrictness::Semi))
        return false;

    if (!isUnderDuplicateInsensitiveStep(stack))
        return false;

    LOG_DEBUG(getLogger("QueryPlanConvertInnerJoinToSemiUnderDistinct"), "Converting INNER JOIN to {} SEMI JOIN", toString(new_kind));
    join_operator.kind = new_kind;
    join_operator.strictness = JoinStrictness::Semi;
    join->setRightHashTableCacheKey(0);
    join->setJoinOutputCacheKey(0);
    return true;
}

}
