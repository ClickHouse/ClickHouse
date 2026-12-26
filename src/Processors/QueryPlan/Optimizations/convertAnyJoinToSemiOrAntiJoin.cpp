#include <memory>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Common/logger_useful.h>
#include <Common/Logger.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Joins.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/JoinUtils.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>

namespace DB::QueryPlanOptimizations
{

/// This function is exposed for testing purposes
FilterResult filterResultForMatchedRows(ActionsDAG pre_actions_dag, const ActionsDAG & filter_dag, const String & filter_column_name)
{
    /// If either DAG contains IN subquery sets that are not yet built we cannot evaluate the filter result
    if (dagContainsNonReadySet(filter_dag) || dagContainsNonReadySet(pre_actions_dag))
        return FilterResult::UNKNOWN;

    /// Bail out for functions that are not deterministic in the scope of a single query for the
    /// same reason as in `filterResultForNotMatchedRows`: a single plan-time evaluation of `rand`,
    /// `nowInBlock`, `rowNumberInAllBlocks`, `blockNumber`, etc. cannot stand in for the runtime
    /// per-row behaviour, and acting on it would silently change the result of the JOIN. Functions
    /// like `now` / `today` / `currentUser` ARE deterministic within a single query and do NOT
    /// trip the guard.
    if (dagContainsNonDeterministicFunction(filter_dag) || dagContainsNonDeterministicFunction(pre_actions_dag))
        return FilterResult::UNKNOWN;

    /// Pre-join constants reach the filter as full columns after the join, so a function reading representation cannot be probed.
    if (const auto * filter = filter_dag.tryFindInOutputs(filter_column_name);
        filter && !ActionsDAG::getInputsReadByRepresentation(*filter).empty())
        return FilterResult::UNKNOWN;

    auto combined_dag = ActionsDAG::merge(std::move(pre_actions_dag), filter_dag.clone());
    ActionsDAG::IntermediateExecutionResult combined_dag_input;

    const auto * filter_node = combined_dag.tryFindInOutputs(filter_column_name);
    if (!filter_node)
        return FilterResult::UNKNOWN;

    /// For the same reason `assumeNotNull` over a pre-join constant returns at runtime the value computed
    /// under the null map, which the constant fold below never computes, so only conjuncts free of it decide.
    ActionsDAG::NodeRawConstPtrs targets = {filter_node};
    if (nodeReadsUnspecifiedValueUnderNull(filter_node))
    {
        targets = ActionsDAG::extractConjunctionAtoms(filter_node);
        std::erase_if(targets, nodeReadsUnspecifiedValueUnderNull);
        if (targets.empty())
            return FilterResult::UNKNOWN;
    }

    ColumnsWithTypeAndName filter_output;
    try
    {
        filter_output = ActionsDAG::evaluatePartialResult(
            combined_dag_input,
            targets,
            /*input_rows_count=*/1,
            { .skip_materialize = true });
    }
    catch (const Exception &)
    {
        /// If we cannot evaluate the filter expression, return UNKNOWN
        return FilterResult::UNKNOWN;
    }

    if (targets.front() == filter_node)
        return getFilterResult(filter_output[0]);

    /// A conjunct that is FALSE on its own makes the whole filter FALSE.
    for (const auto & conjunct : filter_output)
        if (getFilterResult(conjunct) == FilterResult::FALSE)
            return FilterResult::FALSE;
    return FilterResult::UNKNOWN;
}

namespace
{

/// Check if filter has a form like "column" or "NOT column", where column is an input
bool isSimpleFilter(const ActionsDAG::Node * filter_node, bool must_negate)
{
    /// Skip aliases
    while (filter_node->type == ActionsDAG::ActionType::ALIAS)
        filter_node = filter_node->children.front();

    switch (filter_node->type)
    {
        case ActionsDAG::ActionType::FUNCTION:
        {
            if (must_negate && filter_node->function_base && filter_node->function_base->getName() == "not")
                return isSimpleFilter(filter_node->children.front(), false);
            return false;
        }
        case ActionsDAG::ActionType::INPUT:
            return !must_negate;
        default:
            return false;
    }
}

QueryPlanStepPtr convertToExpressionStep(FilterStep * filter_node)
{
    auto dag = std::move(filter_node->getExpression());
    if (filter_node->removesFilterColumn())
        dag.removeFromOutputs(filter_node->getFilterColumnName());
    auto new_expression_step = std::make_unique<ExpressionStep>(filter_node->getInputHeaders().front(), std::move(dag));
    new_expression_step->setStepDescription(*filter_node);
    return new_expression_step;
}

enum class JoinSide
{
    Left,
    Right
};

template <JoinSide join_side_to_check>
ActionsDAG getPreFilterActionsDAG(QueryPlan::Node * join_node, JoinStepLogical * join)
{
    if (auto * expression_before_join_step = typeid_cast<ExpressionStep *>(join_node->children[join_side_to_check == JoinSide::Left ? 0 : 1]->step.get()))
    {
        ActionsDAG result_dag;
        if constexpr (join_side_to_check == JoinSide::Right)
        {
            result_dag = ActionsDAG(join->getInputHeaders().front()->getColumnsWithTypeAndName());
            result_dag.unite(expression_before_join_step->getExpression().clone());
        }
        else
        {
            result_dag = expression_before_join_step->getExpression().clone();
            result_dag.unite(ActionsDAG(join->getInputHeaders().back()->getColumnsWithTypeAndName()));
        }
        result_dag.mergeInplace(join->getActionsDAG().clone());
        return result_dag;
    }

    return join->getActionsDAG().clone();
};

}

size_t tryConvertAnyJoinToSemiOrAntiJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & /*nodes*/, const Optimization::ExtraSettings & /*settings*/)
{
    auto & parent = parent_node->step;
    auto * filter = typeid_cast<FilterStep *>(parent.get());
    if (!filter)
        return 0;

    QueryPlan::Node * child_node = parent_node->children.front();
    auto & child = child_node->step;
    auto * join = typeid_cast<JoinStepLogical *>(child.get());
    if (!join || child_node->children.size() != 2)
        return 0;

    /// The Join engine requires its declared join kind and strictness to remain unchanged. A prepared
    /// key-value storage can fill a missing key with the type default on a direct lookup but with the
    /// column default when read as an ordinary stream, and which applies is decided after this pass.
    auto isPreparedJoinStorage = [](auto & step)
    {
        auto * lookup_step = typeid_cast<JoinStepLogicalLookup *>(step.get());
        return lookup_step && static_cast<bool>(lookup_step->getPreparedJoinStorage());
    };
    if (isPreparedJoinStorage(child_node->children.back()->step))
        return 0;

    auto & join_operator = join->getJoinOperator();
    if (join_operator.strictness != JoinStrictness::Any)
        return 0;

    if (!isLeftOrRight(join_operator.kind))
        return 0;

    /// Both conversions below are only worth doing if the join can still be executed afterwards.
    const auto & join_settings = join->getJoinSettings();
    /// SEMI JOIN can pick the first match even when ANY JOIN must return the last one.
    const bool semi_can_be_executed = !join_settings.join_any_take_last_row
        && JoinCommon::canBeExecutedByEnabledAlgorithm(join_settings, join_operator.kind, JoinStrictness::Semi);
    const bool anti_can_be_executed
        = JoinCommon::canBeExecutedByEnabledAlgorithm(join_settings, join_operator.kind, JoinStrictness::Anti);

    if (!semi_can_be_executed && !anti_can_be_executed)
        return 0;

    const auto & filter_dag = filter->getExpression();

    /// Not-built sets keep the join ANY: not every join algorithm can run SEMI.
    if (dagContainsNonReadySet(filter_dag))
        return 0;

    const auto & filter_column_name = filter->getFilterColumnName();
    const auto & left_stream_input_header = join->getInputHeaders().front();
    const auto & right_stream_input_header = join->getInputHeaders().back();

    switch (join_operator.kind)
    {
        case JoinKind::Left:
        {
            auto result_for_not_matched_rows = filterResultForNotMatchedRows(
                filter_dag, filter_column_name, *right_stream_input_header, /*allow_unknown_function_arguments=*/false, child_node->children.back());
            auto result_for_matched_rows = filterResultForMatchedRows(getPreFilterActionsDAG<JoinSide::Right>(child_node, join), filter_dag, filter_column_name);

            if (result_for_not_matched_rows == FilterResult::FALSE && semi_can_be_executed)
            {
                LOG_DEBUG(getLogger("QueryPlanConvertAnyJoinToSemiOrAntiJoin"), "Converting ANY JOIN to SEMI JOIN");
                join_operator.strictness = JoinStrictness::Semi;
                if (result_for_matched_rows == FilterResult::TRUE && isSimpleFilter(filter_dag.tryFindInOutputs(filter_column_name), false))
                {
                    /// Remove filter after SEMI JOIN because it's a constant expression that always evaluates to TRUE for matched rows
                    LOG_DEBUG(getLogger("QueryPlanConvertAnyJoinToSemiOrAntiJoin"), "Removing filter '{}' after SEMI JOIN because it's always TRUE for matched rows", filter_column_name);
                    parent_node->step = convertToExpressionStep(filter);
                }
                return 2;
            }
            if (result_for_matched_rows == FilterResult::FALSE && anti_can_be_executed)
            {
                LOG_DEBUG(getLogger("QueryPlanConvertAnyJoinToSemiOrAntiJoin"), "Converting ANY JOIN to ANTI JOIN");
                join_operator.strictness = JoinStrictness::Anti;
                if (result_for_not_matched_rows == FilterResult::TRUE && isSimpleFilter(filter_dag.tryFindInOutputs(filter_column_name), true))
                {
                    /// Remove filter after ANTI JOIN because it's a constant expression that always evaluates to TRUE for not matched rows
                    LOG_DEBUG(getLogger("QueryPlanConvertAnyJoinToSemiOrAntiJoin"), "Removing filter '{}' after ANTI JOIN because it's always TRUE for not matched rows", filter_column_name);
                    parent_node->step = convertToExpressionStep(filter);
                }
                return 2;
            }
            return 0;
        }
        case JoinKind::Right:
        {
            auto result_for_not_matched_rows = filterResultForNotMatchedRows(
                filter_dag, filter_column_name, *left_stream_input_header, /*allow_unknown_function_arguments=*/false, child_node->children.front());
            auto result_for_matched_rows = filterResultForMatchedRows(getPreFilterActionsDAG<JoinSide::Left>(child_node, join), filter_dag, filter_column_name);

            if (result_for_not_matched_rows == FilterResult::FALSE && semi_can_be_executed)
            {
                LOG_DEBUG(getLogger("QueryPlanConvertAnyJoinToSemiOrAntiJoin"), "Converting ANY JOIN to SEMI JOIN");
                join_operator.strictness = JoinStrictness::Semi;
                if (result_for_matched_rows == FilterResult::TRUE && isSimpleFilter(filter_dag.tryFindInOutputs(filter_column_name), false))
                {
                    /// Remove filter after SEMI JOIN because it's a constant expression that always evaluates to TRUE for matched rows
                    LOG_DEBUG(getLogger("QueryPlanConvertAnyJoinToSemiOrAntiJoin"), "Removing filter '{}' after SEMI JOIN because it's always TRUE for matched rows", filter_column_name);
                    parent_node->step = convertToExpressionStep(filter);
                }
                return 2;
            }
            if (result_for_matched_rows == FilterResult::FALSE && anti_can_be_executed)
            {
                LOG_DEBUG(getLogger("QueryPlanConvertAnyJoinToSemiOrAntiJoin"), "Converting ANY JOIN to ANTI JOIN");
                join_operator.strictness = JoinStrictness::Anti;
                if (result_for_not_matched_rows == FilterResult::TRUE && isSimpleFilter(filter_dag.tryFindInOutputs(filter_column_name), true))
                {
                    /// Remove filter after ANTI JOIN because it's a constant expression that always evaluates to TRUE for not matched rows
                    LOG_DEBUG(getLogger("QueryPlanConvertAnyJoinToSemiOrAntiJoin"), "Removing filter '{}' after ANTI JOIN because it's always TRUE for not matched rows", filter_column_name);
                    parent_node->step = convertToExpressionStep(filter);
                }
                return 2;
            }
            return 0;
        }
        default:
            return 0;
    }
}

}
