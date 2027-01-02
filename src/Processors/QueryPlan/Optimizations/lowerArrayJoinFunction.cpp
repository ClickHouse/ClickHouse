#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ArrayJoin.h>
#include <Functions/IFunction.h>
#include <Common/typeid_cast.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB::QueryPlanOptimizations
{

/// arrayJoin(emptyArrayToSingle(x)) is LEFT ARRAY JOIN x, make `before` return x for the join
static bool unpadArrayJoinArgument(ActionsDAG & before, const String & name)
{
    for (auto & output : before.getOutputs())
    {
        if (output->result_name != name)
            continue;
        const auto * padded = output;
        while (padded->type == ActionsDAG::ActionType::ALIAS)
            padded = padded->children.front();
        if (padded->type != ActionsDAG::ActionType::FUNCTION || padded->function_base->getName() != "emptyArrayToSingle")
            return false;
        const auto * array = padded->children.front();
        if (!array->result_type->equals(*padded->result_type))
            return false;
        output = &before.addAlias(*array, name);
        before.removeUnusedActions(/*allow_remove_inputs=*/false);
        return true;
    }
    return false;
}

/// Peels one join per call
size_t tryLowerArrayJoinFunction(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    if (parent_node->children.size() != 1)
        return 0;

    auto & parent = parent_node->step;
    auto * expression_step = typeid_cast<ExpressionStep *>(parent.get());
    auto * filter_step = typeid_cast<FilterStep *>(parent.get());
    if (!expression_step && !filter_step)
        return 0;

    const auto & dag = expression_step ? expression_step->getExpression() : filter_step->getExpression();
    if (!dag.hasArrayJoin())
        return 0;

    auto extracted = dag.extractFirstArrayJoin();
    if (!extracted)
        return 0;

    auto * child_node = parent_node->children.front();
    bool is_left = unpadArrayJoinArgument(extracted->before, extracted->array_join_column_name);

    /// ARRAY JOIN returns the columns of its input in their order, so `after` reads what `before` returns.
    const auto & bound_expression = expression_step ? expression_step->getBoundExpression() : filter_step->getBoundExpression();
    auto parts = tryBindSplit(
        bound_expression,
        *parent->getInputHeaders().front(),
        ActionsDAG::SplitResult{
            std::move(extracted->before), std::move(extracted->after), {},
            std::move(extracted->before_input_origins), std::move(extracted->after_input_origins)});
    if (!parts)
        return 0;

    /// Expression/Filter(after) -> ArrayJoin -> Expression(before) -> child
    auto & before_node = nodes.emplace_back();
    before_node.children.push_back(child_node);
    before_node.step = std::make_unique<ExpressionStep>(child_node->step->getOutputHeader(), std::move(parts->first));
    before_node.step->setStepDescription("Before ARRAY JOIN");

    auto & array_join_node = nodes.emplace_back();
    array_join_node.children.push_back(&before_node);
    array_join_node.step = std::make_unique<ArrayJoinStep>(
        before_node.step->getOutputHeader(),
        ArrayJoin{Names{extracted->array_join_column_name}, is_left},
        /*is_unaligned=*/false,
        settings.max_block_size,
        settings.enable_lazy_columns_replication);
    array_join_node.step->setStepDescription("ARRAY JOIN");

    const auto & array_join_output = array_join_node.step->getOutputHeader();
    QueryPlanStepPtr after_step;
    if (filter_step)
    {
        /// The outputs of `after` are the outputs of the whole expression.
        auto after_filter_step = std::make_unique<FilterStep>(
            array_join_output, std::move(parts->second), filter_step->getFilterOutput(), filter_step->removesFilterColumn());
        after_filter_step->setOptimizeConstantColumnsAfterFilter(filter_step->getOptimizeConstantColumnsAfterFilter());
        if (filter_step->isRowLevelFilterAfterRead())
            after_filter_step->markAsRowLevelFilterAfterRead();
        after_step = std::move(after_filter_step);
    }
    else
        after_step = std::make_unique<ExpressionStep>(array_join_output, std::move(parts->second));
    after_step->setStepDescription(*parent);

    parent = std::move(after_step);
    parent_node->children = {&array_join_node};
    return 3;
}

void lowerArrayJoinFunctions(QueryPlan::Node & root, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    if (!settings.lower_array_join_function)
        return;

    VectorWithMemoryTracking<QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();
        /// the rest of the actions can have another `arrayJoin`, independent joins are a cross product
        if (tryLowerArrayJoinFunction(node, nodes, settings))
            stack.push_back(node);
        else
            stack.insert(stack.end(), node->children.begin(), node->children.end());
    }
}

}
