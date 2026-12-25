#include <Columns/ColumnConst.h>
#include <Columns/ColumnArray.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ArrayJoinAction.h>

namespace DB::QueryPlanOptimizations
{

static bool canLiftWholeProjection(const ArrayJoinStep & step, const ActionsDAG & dag)
{
    if (step.getElementFilter() || step.getColumns().size() != 1)
        return false;

    /// Every source row produces at least one result, so evaluating the projection
    /// before the join cannot introduce an exception on a discarded row.
    const auto & name = step.getColumns().front();
    const auto & input = step.getInputHeaders().front()->getByName(name);
    const auto * constant = input.column ? typeid_cast<const ColumnConst *>(input.column.get()) : nullptr;
    const auto * array = constant ? typeid_cast<const ColumnArray *>(&constant->getDataColumn()) : nullptr;
    if (!array || array->getData().empty() || dag.hasArrayJoin() || dag.hasStatefulFunctions() || dagContainsNonDeterministicFunction(dag))
        return false;

    /// A joined element must not guard a throwing branch. Move the entire
    /// independent projection, preserving short-circuit dependencies.
    for (const auto & node : dag.getNodes())
        for (const auto * child : node.children)
            if (child->type == ActionsDAG::ActionType::INPUT && child->result_name == name)
                return false;
    return true;
}

size_t tryLiftUpArrayJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    if (parent_node->children.size() != 1)
        return 0;

    QueryPlan::Node * child_node = parent_node->children.front();

    auto & parent = parent_node->step;
    auto & child = child_node->step;
    auto * expression_step = typeid_cast<ExpressionStep *>(parent.get());
    auto * filter_step = typeid_cast<FilterStep *>(parent.get());
    auto * array_join_step = typeid_cast<ArrayJoinStep *>(child.get());

    if (!(expression_step || filter_step) || !array_join_step)
        return 0;

    /// The fused filter reads these too, so treat them like the joined columns.
    Names pinned_columns = array_join_step->getColumns();
    if (const auto & element_filter = array_join_step->getElementFilter())
        for (const auto & name : element_filter->getRequiredColumnsNames())
            pinned_columns.push_back(name);
    const auto & expression = expression_step ? expression_step->getExpression()
                                              : filter_step->getExpression();

    auto split_actions = [&]
    {
        if (!expression_step || !canLiftWholeProjection(*array_join_step, expression))
            return expression.splitActionsBeforeArrayJoin(pinned_columns);

        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> split_nodes;
        for (const auto & node : expression.getNodes())
            if (node.type != ActionsDAG::ActionType::INPUT || node.result_name != pinned_columns.front())
                split_nodes.insert(&node);
        return expression.split(std::move(split_nodes), /*create_split_nodes_mapping=*/ false, /*avoid_duplicate_inputs=*/ true);
    }();

    /// No actions can be moved before ARRAY JOIN.
    if (split_actions.first.trivial())
        return 0;

    /// Add new expression step before ARRAY JOIN.
    /// Expression/Filter -> ArrayJoin -> Something
    auto & node = nodes.emplace_back();
    node.children.swap(child_node->children);
    child_node->children.emplace_back(&node);
    /// Expression/Filter -> ArrayJoin -> node -> Something

    node.step = std::make_unique<ExpressionStep>(node.children.at(0)->step->getOutputHeader(),
                                                 std::move(split_actions.first));
    node.step->setStepDescription(*parent);
    array_join_step->updateInputHeader(node.step->getOutputHeader());

    QueryPlanStepPtr new_step;
    if (expression_step)
        new_step = std::make_unique<ExpressionStep>(array_join_step->getOutputHeader(), std::move(split_actions.second));
    else
    {
        auto new_filter_step = std::make_unique<FilterStep>(array_join_step->getOutputHeader(), std::move(split_actions.second),
                                                            filter_step->getFilterColumnName(), filter_step->removesFilterColumn());
        new_filter_step->setOptimizeConstantColumnsAfterFilter(filter_step->getOptimizeConstantColumnsAfterFilter());
        new_step = std::move(new_filter_step);
    }

    new_step->setStepDescription(fmt::format("{} [split]", parent->getStepDescription()), settings.max_step_description_length);
    parent = std::move(new_step);
    return 3;
}

}
