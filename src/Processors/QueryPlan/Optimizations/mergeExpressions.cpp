#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Interpreters/ActionsDAG.h>
#include <Columns/ColumnConst.h>
#include <Columns/FilterDescription.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>

namespace DB::QueryPlanOptimizations
{

/// A merged step's description names the two steps it absorbed. Steps that never had one of their own
/// would render as `( + )`, which tells a reader less than the empty description it replaced, so keep it
/// empty in that case.
static String mergeStepDescriptions(std::string_view parent, std::string_view child)
{
    if (parent.empty() && child.empty())
        return {};
    return fmt::format("({} + {})", parent, child);
}

size_t tryMergeExpressions(QueryPlan::Node * parent_node, QueryPlan::Nodes &, const Optimization::ExtraSettings & settings)
{
    if (parent_node->children.size() != 1)
        return false;

    QueryPlan::Node * child_node = parent_node->children.front();

    auto & parent = parent_node->step;
    auto & child = child_node->step;

    auto * parent_expr = typeid_cast<ExpressionStep *>(parent.get());
    auto * parent_filter = typeid_cast<FilterStep *>(parent.get());
    auto * child_expr = typeid_cast<ExpressionStep *>(child.get());

    if (parent_expr && child_expr)
    {
        const auto & child_actions = child_expr->getExpression();
        const auto & parent_actions = parent_expr->getExpression();

        /// We cannot combine actions with arrayJoin and stateful function because we not always can reorder them.
        /// Example: select rowNumberInBlock() from (select arrayJoin([1, 2]))
        /// Such a query will return two zeroes if we combine actions together.
        /// A function that is merely non-deterministic within the query (`rand64`, `generateUUIDv4`,
        /// ...) has the same problem for the same reason: merged into the child DAG it is computed
        /// once per source row and the value is then replicated across the rows the `arrayJoin`
        /// expands, instead of being drawn once per output row.
        if (child_actions.hasArrayJoin()
            && (parent_actions.hasStatefulFunctions() || dagContainsNonDeterministicFunction(parent_actions)))
            return 0;

        const auto input_header = child_expr->getInputHeaders().front();
        if (!canMergeBoundActions(child_expr->getBoundExpression(), *input_header, parent_expr->getBoundExpression()))
            return 0;

        /// The merged step returns what the parent returned, unless the plan below the parent was rebuilt or its header is stale.
        /// Only the DAGs before the merge show the latter: the merge can remove the nodes that make a header stale.
        const bool reuse_parent_header = parent_expr->getInputHeaders().front() == child_expr->getOutputHeader()
            && !ExpressionStep::headerCanChange(child_actions) && !ExpressionStep::headerCanChange(parent_actions)
            && !child_actions.hasNodesToFold() && !parent_actions.hasNodesToFold();
        auto parent_output_header = parent_expr->getOutputHeader();

        auto merged = mergeBoundActions(child_expr->takeExpression(), *input_header, parent_expr->takeExpression());
        /// Some actions could become unused. Do not drop inputs to preserve the header.
        merged.dag.removeUnusedActions(false);

        auto expr = reuse_parent_header
            ? std::make_unique<ExpressionStep>(input_header, std::move(merged), std::move(parent_output_header))
            : std::make_unique<ExpressionStep>(input_header, std::move(merged));
        expr->setStepDescription(mergeStepDescriptions(parent_expr->getStepDescription(), child_expr->getStepDescription()), settings.max_step_description_length);

        parent_node->step = std::move(expr);
        parent_node->children.swap(child_node->children);
        return 1;
    }
    if (parent_filter && child_expr)
    {
        const auto & child_actions = child_expr->getExpression();
        const auto & parent_actions = parent_filter->getExpression();

        /// Same as for the expression step above: a stateful or non-deterministic filter must not be
        /// computed before the `arrayJoin` replicates the rows it applies to.
        if (child_actions.hasArrayJoin()
            && (parent_actions.hasStatefulFunctions() || dagContainsNonDeterministicFunction(parent_actions)))
            return 0;

        const auto input_header = child_expr->getInputHeaders().front();
        if (!canMergeBoundActions(child_expr->getBoundExpression(), *input_header, parent_filter->getBoundExpression()))
            return 0;

        /// The outputs of the parent are the first outputs of the merged expression.
        const size_t filter_output = parent_filter->getFilterOutput();
        auto merged = mergeBoundActions(child_expr->takeExpression(), *input_header, parent_filter->takeExpression());
        /// Some actions could become unused. Do not drop inputs to preserve the header.
        merged.dag.removeUnusedActions(false);
        /// merge can drag materialize wrappers from a UNION child into the filter (#78166); folding through
        /// them is left to the `FilterStep` constructor below, which does it after `deduplicateSubtrees` -
        /// a fold before dedup could have its masked-secret constant replaced by an equal plain one
        merged.dag.deduplicateSubtrees();

        auto filter = std::make_unique<FilterStep>(
            input_header,
            std::move(merged),
            filter_output,
            parent_filter->removesFilterColumn());
        filter->setOptimizeConstantColumnsAfterFilter(parent_filter->getOptimizeConstantColumnsAfterFilter());
        filter->setStepDescription(mergeStepDescriptions(parent_filter->getStepDescription(), child_expr->getStepDescription()), settings.max_step_description_length);
        if (parent_filter->isRowLevelFilterAfterRead())
            filter->markAsRowLevelFilterAfterRead();

        parent_node->step = std::move(filter);
        parent_node->children.swap(child_node->children);
        return 1;
    }

    return 0;
}

static bool isOverReadWithRowLevelFilterAfterIt(const QueryPlan::Node & node)
{
    const auto * current = &node;
    while (true)
    {
        const auto * filter = typeid_cast<const FilterStep *>(current->step.get());
        if (filter && filter->isRowLevelFilterAfterRead())
            return true;

        if (current->children.size() != 1 || !(filter || typeid_cast<const ExpressionStep *>(current->step.get())))
            break;

        current = current->children.front();
    }

    const auto * source = dynamic_cast<const SourceStepWithFilter *>(current->step.get());
    return source && source->getQueryInfo().row_level_filter_after_read;
}

static bool computesOnlyMovableResults(const ActionsDAG & dag, const ActionsDAG::Node & filter_node)
{
    return std::ranges::all_of(dag.getOutputs(),
        [&](const ActionsDAG::Node * output) { return output == &filter_node || canBeMovedToTheFrontOfAndChain(output); });
}

size_t tryMergeFilters(QueryPlan::Node * parent_node, QueryPlan::Nodes &, const Optimization::ExtraSettings & settings)
{
    if (parent_node->children.size() != 1)
        return false;

    QueryPlan::Node * child_node = parent_node->children.front();

    auto & parent = parent_node->step;
    auto & child = child_node->step;

    auto * parent_filter = typeid_cast<FilterStep *>(parent.get());
    auto * child_filter = typeid_cast<FilterStep *>(child.get());

    if (parent_filter && child_filter)
    {
        /// A block-dependent function of the parent filter (a stateful one, `blockSize`, `isConstant`) must see only the rows
        /// that passed the child filter. A filter with a block-dependent function is not split, so the parent's expressions
        /// would run on the rows the child filter removes.
        if (child_filter->getExpression().hasArrayJoin() || child_filter->getExpression().hasBlockDependentFunctions()
            || parent_filter->getExpression().hasBlockDependentFunctions())
            return 0;

        /// The merged filter is not always split back into its AND chain, so the upper filter could be evaluated on the rows
        /// the lower one rejects. Keep apart the filters that can tell how many times and on which rows they are evaluated.
        /// Only a filter with a join runtime filter is merged into such a lower filter: above it, it would not reach PREWHERE.
        if (isSensitiveToEvaluationCount(parent_filter->getExpression())
            || (isSensitiveToEvaluationCount(child_filter->getExpression()) && findApplyFilterCalls(parent_filter->getExpression()).empty()))
            return 0;

        if (child_filter->isRowLevelFilterAfterRead() && parent_filter->isRowLevelFilterAfterRead())
            return 0;

        /// Over a late row-level filter, merge only what is safe on the rows it rejects.
        if (isOverReadWithRowLevelFilterAfterIt(*child_node))
        {
            const auto & upper_filter_node = parent_filter->getFilterNode();
            const auto & lower_filter_node = child_filter->getFilterNode();
            if (!canAndChainAtomsBeMovedToTheFront(&upper_filter_node)
                || !computesOnlyMovableResults(parent_filter->getExpression(), upper_filter_node)
                || (hasTrivialAndChainAtom(&lower_filter_node) && !canAndChainAtomsBeMovedToTheFront(&lower_filter_node)))
                return 0;
        }

        const auto input_header = child_filter->getInputHeaders().front();
        std::optional<size_t> removed_child_output;
        if (child_filter->removesFilterColumn())
            removed_child_output = child_filter->getFilterOutput();

        if (!canMergeBoundActions(child_filter->getBoundExpression(), *input_header, parent_filter->getBoundExpression(), removed_child_output))
            return 0;

        const auto * child_filter_node = &child_filter->getFilterNode();
        auto child_actions = child_filter->takeExpression();
        if (removed_child_output)
            child_actions.dag.getOutputs().erase(child_actions.dag.getOutputs().begin() + *removed_child_output);

        /// The outputs of the parent are the first outputs of the merged expression.
        const size_t parent_filter_output = parent_filter->getFilterOutput();
        auto merged = mergeBoundActions(std::move(child_actions), *input_header, parent_filter->takeExpression());

        auto & outputs = merged.dag.getOutputs();
        const auto * parent_filter_node = outputs[parent_filter_output];
        if (parent_filter->removesFilterColumn())
            outputs.erase(outputs.begin() + parent_filter_output);

        FunctionOverloadResolverPtr func_builder_and = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
        const auto & condition = merged.dag.addFunction(func_builder_and, {child_filter_node, parent_filter_node}, {});
        outputs.insert(outputs.begin(), &condition);

        merged.dag.deduplicateSubtrees();

        auto filter = std::make_unique<FilterStep>(input_header, std::move(merged), /*filter_output_=*/ 0, /*remove_filter_column_=*/ true);
        filter->setOptimizeConstantColumnsAfterFilter(FilterStep::combineOptimizeConstantColumnsAfterFilter(
            parent_filter->getOptimizeConstantColumnsAfterFilter(), child_filter->getOptimizeConstantColumnsAfterFilter()));
        filter->setStepDescription(mergeStepDescriptions(parent_filter->getStepDescription(), child_filter->getStepDescription()), settings.max_step_description_length);
        if (child_filter->isRowLevelFilterAfterRead() || parent_filter->isRowLevelFilterAfterRead())
            filter->markAsRowLevelFilterAfterRead();

        parent_node->step = std::move(filter);
        parent_node->children.swap(child_node->children);
        return 1;
    }

    return 0;
}

/// an always-true `FilterStep` stays above a join and splits the join graph
size_t tryReplaceAlwaysTrueFilter(QueryPlan::Node * node, QueryPlan::Nodes &, const Optimization::ExtraSettings &)
{
    auto * filter = typeid_cast<FilterStep *>(node->step.get());
    if (!filter || !filter->removesFilterColumn())
        return 0;

    const auto & filter_node = filter->getFilterNode();
    if (filter_node.type != ActionsDAG::ActionType::COLUMN || !ConstantFilterDescription(*filter_node.column).always_true)
        return 0;

    auto actions = filter->takeExpressionWithoutFilter();
    actions.dag.removeUnusedActions(false, false);
    auto expression = std::make_unique<ExpressionStep>(filter->getInputHeaders().front(), std::move(actions));
    expression->setStepDescription(*filter);
    node->step = std::move(expression);
    return 1;
}

}
