#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>

namespace DB::QueryPlanOptimizations
{

static size_t trySplitJoin(QueryPlan::Node * node, QueryPlan::Nodes & nodes)
{
    auto * join_step = typeid_cast<JoinStepLogical *>(node->step.get());
    if (!join_step || node->children.size() != 2 || typeid_cast<JoinStepLogicalLookup *>(node->children.back()->step.get()))
        return 0;

    const auto & lhs_header = node->children.front()->step->getOutputHeader();
    const auto & rhs_header = node->children.back()->step->getOutputHeader();

    size_t num_new_nodes = 0;
    for (auto [idx, side]: {std::make_pair(0, JoinTableSide::Left), std::make_pair(1, JoinTableSide::Right)})
    {
        auto & child_node = *node->children.at(idx);
        const auto & header = side == JoinTableSide::Left ? lhs_header : rhs_header;
        auto filter_dag = join_step->getFilterActions(side, lhs_header, rhs_header);
        if (!filter_dag)
            continue;
        /// Copy the name: the FilterStep constructor may fold and prune the node it belongs to
        const String filter_column_name = filter_dag->dag.getOutputs()[filter_dag->filter_pos]->result_name;
        QueryPlanStepPtr step = std::make_unique<FilterStep>(header, std::move(filter_dag->dag), filter_column_name, filter_dag->remove_filter);
        step->setStepDescription("Join filter");

        auto * new_node = &nodes.emplace_back(std::move(child_node));
        child_node = QueryPlan::Node{std::move(step), {new_node}};
        num_new_nodes = std::max<size_t>(num_new_nodes, 2);
    }
    return num_new_nodes;
}

/// Split FilterStep into chain `FilterStep -> ExpressionStep`, where FilterStep contains minimal number of nodes.
size_t trySplitFilter(QueryPlan::Node * node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    if (size_t join_split = trySplitJoin(node, nodes))
        return join_split;

    auto * filter_step = typeid_cast<FilterStep *>(node->step.get());
    if (!filter_step)
        return 0;

    /// Do not split if there are function like runningDifference.
    if (filter_step->getExpression().hasStatefulFunctions())
        return 0;

    return splitFilterFromOtherOutputs(node, nodes, settings);
}

size_t splitFilterFromOtherOutputs(QueryPlan::Node * node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    auto * filter_step = assert_cast<FilterStep *>(node->step.get());
    const auto & expr = filter_step->getExpression();
    const std::string & filter_column_name = filter_step->getFilterColumnName();

    const auto * filter_dag_node = &filter_step->getFilterNode();

    /// `tryPushDownVolumeReducingFunction` moves these functions below the filter so that the wide
    /// argument column is not copied by the filter. Keeping them in the filter part here prevents
    /// the two optimizations from moving the same nodes in opposite directions forever.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> volume_reducing_functions;
    if (settings.push_down_volume_reducing_functions)
        volume_reducing_functions = collectVolumeReducingFunctionsToKeepBelow(expr, {filter_dag_node}, /*is_filter=*/ true);

    auto split = expr.splitActionsForFilter(filter_column_name, std::move(volume_reducing_functions));

    if (split.second.trivial())
        return 0;

    /// The filter node may have been renamed by the split to avoid clashing with an input of the same name.
    const auto * split_filter_node = split.split_nodes_mapping.at(filter_dag_node);
    const auto & first_outputs = split.first.getOutputs();
    const size_t split_filter_output = std::ranges::find(first_outputs, split_filter_node) - first_outputs.begin();

    /// The execution finds the filter column by its name, so it must be the first output of its name.
    const auto first_output_of_name = std::ranges::find(first_outputs, split_filter_node->result_name, &ActionsDAG::Node::result_name);
    if (*first_output_of_name != split_filter_node)
        return 0;

    /// A renamed filter column reaches the second half as an input under the new name, with an alias back to the old
    /// one, and removeUnusedResult removes the alias together with the input.
    bool remove_filter = false;
    if (filter_step->removesFilterColumn())
        remove_filter = split.second.removeUnusedResult(filter_column_name);

    std::optional<size_t> removed_first_output;
    if (remove_filter)
    {
        /// The second half has no input for the filter column any more.
        removed_first_output = split_filter_output;
        std::erase_if(split.second_input_origins, [&](const auto & origin) { return origin.is_first_output && origin.index == split_filter_output; });
    }

    auto parts = tryBindSplit(filter_step->getBoundExpression(), *filter_step->getInputHeaders().front(), std::move(split), removed_first_output);
    if (!parts)
        return 0;

    auto description = filter_step->getStepDescription();

    auto & filter_node = nodes.emplace_back();
    node->children.swap(filter_node.children);
    node->children.push_back(&filter_node);

    auto new_filter_step = std::make_unique<FilterStep>(
            filter_node.children.at(0)->step->getOutputHeader(),
            std::move(parts->first),
            split_filter_output,
            remove_filter);
    new_filter_step->setOptimizeConstantColumnsAfterFilter(filter_step->getOptimizeConstantColumnsAfterFilter());
    filter_node.step = std::move(new_filter_step);

    auto expression_step = std::make_unique<ExpressionStep>(filter_node.step->getOutputHeader(), std::move(parts->second));

    if (settings.max_step_description_length)
        filter_node.step->setStepDescription(fmt::format("({})[split]", description), settings.max_step_description_length);

    expression_step->setStepDescription(*filter_step);
    node->step = std::move(expression_step);

    return 2;
}

}
