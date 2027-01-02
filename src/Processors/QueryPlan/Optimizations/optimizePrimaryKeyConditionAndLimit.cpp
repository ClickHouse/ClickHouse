#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ListWithMemoryTracking.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/ObjectFilterStep.h>

#include <list>

namespace DB::QueryPlanOptimizations
{

FiltersAndLimitOfSource collectFiltersAndLimitOfSource(const Stack & stack, size_t max_expanded_ast_elements)
{
    FiltersAndLimitOfSource result;
    const auto & frame = stack.back();

    const auto * source_step_with_filter = dynamic_cast<const SourceStepWithFilterBase *>(frame.node->step.get());
    if (!source_step_with_filter)
        return result;

    /// Collect ExpressionStep DAGs encountered while walking up the plan.
    /// When a filter references columns produced by expressions (e.g., ALIAS
    /// columns computed in "Compute alias columns" step, or renamed in
    /// "Change column names to column identifiers" step), we compose the
    /// filter through these expression DAGs so that column references are
    /// resolved to physical columns. This is essential for correct index
    /// analysis when plan optimizations like mergeExpressions have not
    /// merged these steps into the filter.
    VectorWithMemoryTracking<const ActionsDAG *> expression_dags;
    /// A list, `expression_dags` keeps pointers into it.
    ListWithMemoryTracking<ActionsDAG> array_join_dags;

    /// Resolve the filter's columns down to the source through the steps below it.
    auto compose = [&](ActionsDAG filter_dag)
    {
        for (auto it = expression_dags.rbegin(); it != expression_dags.rend(); ++it)
            filter_dag = ActionsDAG::merge((*it)->clone(), std::move(filter_dag));
        return filter_dag;
    };

    /// Index analysis walks the condition once per path.
    /// A filter that is not added ends the walk, like a step it cannot see through: the source takes its filters as complete.
    auto add_composed_filter = [&](ActionsDAG filter_dag, const String & column_name)
    {
        auto composed = compose(std::move(filter_dag));
        const auto * node = composed.tryFindInOutputs(column_name);
        if (max_expanded_ast_elements && node && getExpandedTreeSize(*node, max_expanded_ast_elements) > max_expanded_ast_elements)
            return false;
        result.filters.emplace_back(std::move(composed), column_name);
        return true;
    };

    const auto & storage_prewhere_info = source_step_with_filter->getPrewhereInfo();
    const auto & storage_row_level_filter = source_step_with_filter->getRowLevelFilter();

    /// The index must not skip the rows that a stateful function sees before a filter or in the filter's own expression.
    bool has_stateful_below = hasRowDependentFilters(*source_step_with_filter);
    if (storage_row_level_filter && !has_stateful_below)
        result.filters.emplace_back(storage_row_level_filter->actions.clone(), storage_row_level_filter->column_name);
    if (storage_prewhere_info)
    {
        if (!has_stateful_below)
            result.filters.emplace_back(storage_prewhere_info->prewhere_actions.clone(), storage_prewhere_info->prewhere_column_name);
        /// Prewhere and filters may also compute columns that the steps above refer to.
        expression_dags.push_back(&storage_prewhere_info->prewhere_actions);
    }

    for (auto iter = stack.rbegin() + 1; iter != stack.rend(); ++iter)
    {
        if (auto * filter_step = typeid_cast<FilterStep *>(iter->node->step.get()))
        {
            if (has_stateful_below || hasRowDependentFunctions(filter_step->getExpression()))
                break;
            if (!add_composed_filter(filter_step->getExpression().clone(), filter_step->getFilterColumnName()))
                break;
            expression_dags.push_back(&filter_step->getExpression());
        }
        else if (auto * limit_step = typeid_cast<LimitStep *>(iter->node->step.get()))
        {
            /// A LIMIT above an ARRAY JOIN says nothing about the source row count.
            if (array_join_dags.empty())
            {
                result.limit = limit_step->getLimitWithOffset();

                /// `LIMIT 0` takes no row unless it reads till end, for totals or `exact_rows_before_limit`.
                result.no_rows_needed = limit_step->getLimitWithOffset() == 0 && !limit_step->alwaysReadTillEnd();
            }
            break;
        }
        else if (auto * expression_step = typeid_cast<ExpressionStep *>(iter->node->step.get()))
        {
            /// `arrayJoin` in an `ExpressionStep` above the source changes row cardinality.
            /// Propagating the outer `LIMIT` past such a step is unsound: the source would
            /// be told to generate at most N rows, and `arrayJoin` would then expand only
            /// those (possibly producing fewer than N output rows when arrays are empty,
            /// or wrong rows when arrays expand). Composing filters through `arrayJoin`
            /// expressions is unsound for the same reason. Stop walking here and skip both
            /// filter composition and limit propagation. See issue #82279 and the sibling
            /// guards in `liftUpFunctions`, `optimizeLazyMaterialization`, `optimizeTopK`,
            /// `topKThroughJoin`, and `pushLimitByIntoSort`.
            if (expression_step->getExpression().hasArrayJoin())
                break;
            has_stateful_below = has_stateful_below || hasRowDependentFunctions(expression_step->getExpression());
            expression_dags.push_back(&expression_step->getExpression());
            continue;
        }
        else if (auto * array_join_step = typeid_cast<ArrayJoinStep *>(iter->node->step.get()))
        {
            auto dag = array_join_step->toActionsDAG();
            if (!dag)
                break;
            expression_dags.push_back(&array_join_dags.emplace_back(std::move(*dag)));

            /// The fused element filter is just a filter right above the join.
            if (const auto & element_filter = array_join_step->getElementFilter())
            {
                if (has_stateful_below || hasRowDependentFunctions(*element_filter))
                    break;
                if (!add_composed_filter(element_filter->clone(), array_join_step->getElementFilterColumnName()))
                    break;
            }
        }
        else if (auto * object_filter_step = typeid_cast<ObjectFilterStep *>(iter->node->step.get()))
        {
            /// Not composed, so above an ARRAY JOIN its names would mean the elements.
            if (!array_join_dags.empty() || has_stateful_below || hasRowDependentFunctions(object_filter_step->getExpression()))
                break;
            result.filters.emplace_back(object_filter_step->getExpression().clone(), object_filter_step->getFilterColumnName());
        }
        else
        {
            break;
        }
    }

    return result;
}

void optimizePrimaryKeyConditionAndLimit(const Stack & stack, const QueryPlanOptimizationSettings & optimization_settings)
{
    auto * source_step_with_filter = dynamic_cast<SourceStepWithFilterBase *>(stack.back().node->step.get());
    if (!source_step_with_filter)
        return;

    auto collected = collectFiltersAndLimitOfSource(stack, optimization_settings.max_expanded_ast_elements);
    for (auto & filter : collected.filters)
        source_step_with_filter->addFilter(std::move(filter.dag), filter.column_name);
    if (collected.limit)
        source_step_with_filter->setLimit(*collected.limit);
    /// A plan built for distributed execution keeps the ranges: its reads are chosen and split into tasks by them.
    if (collected.no_rows_needed && !optimization_settings.make_distributed_plan)
        if (auto * read_from_merge_tree = typeid_cast<ReadFromMergeTree *>(source_step_with_filter))
            read_from_merge_tree->setNoRowsNeeded();

    source_step_with_filter->applyFilters();
}

}
