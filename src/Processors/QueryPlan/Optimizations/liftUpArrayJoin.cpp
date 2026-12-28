#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ArrayJoinAction.h>

namespace DB::QueryPlanOptimizations
{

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

    auto split_actions = expression.splitActionsBeforeArrayJoin(pinned_columns);

    /// No actions can be moved before ARRAY JOIN.
    if (split_actions.first.trivial())
        return 0;

    /// ARRAY JOIN returns the columns of its input in their order, so the part below it reads the columns that
    /// the whole expression read, and the part above it reads what the part below returns.
    const auto & array_join_input_header = *array_join_step->getInputHeaders().front();
    const auto & array_join_output_header = *array_join_step->getOutputHeader();
    if (!std::ranges::equal(array_join_input_header, array_join_output_header, {}, &ColumnWithTypeAndName::name, &ColumnWithTypeAndName::name))
        return 0;

    const auto & bound_expression = expression_step ? expression_step->getBoundExpression() : filter_step->getBoundExpression();
    auto parts = tryBindSplit(bound_expression, array_join_input_header, std::move(split_actions));
    if (!parts)
        return 0;

    /// Add new expression step before ARRAY JOIN.
    /// Expression/Filter -> ArrayJoin -> Something
    auto & node = nodes.emplace_back();
    node.children.swap(child_node->children);
    child_node->children.emplace_back(&node);
    /// Expression/Filter -> ArrayJoin -> node -> Something

    node.step = std::make_unique<ExpressionStep>(node.children.at(0)->step->getOutputHeader(),
                                                 std::move(parts->first));
    node.step->setStepDescription(*parent);
    array_join_step->updateInputHeader(node.step->getOutputHeader());

    QueryPlanStepPtr new_step;
    if (expression_step)
        new_step = std::make_unique<ExpressionStep>(array_join_step->getOutputHeader(), std::move(parts->second));
    else
    {
        /// The outputs of the part above are the outputs of the whole expression.
        auto new_filter_step = std::make_unique<FilterStep>(array_join_step->getOutputHeader(), std::move(parts->second),
                                                            filter_step->getFilterOutput(), filter_step->removesFilterColumn());
        new_filter_step->setOptimizeConstantColumnsAfterFilter(filter_step->getOptimizeConstantColumnsAfterFilter());
        if (filter_step->isRowLevelFilterAfterRead())
            new_filter_step->markAsRowLevelFilterAfterRead();
        new_step = std::move(new_filter_step);
    }

    new_step->setStepDescription(fmt::format("{} [split]", parent->getStepDescription()), settings.max_step_description_length);
    parent = std::move(new_step);
    return 3;
}

}
