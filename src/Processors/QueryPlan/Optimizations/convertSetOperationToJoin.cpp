#include <Columns/ColumnConst.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/ExtremesStep.h>
#include <Processors/QueryPlan/IntersectOrExceptStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsEstimator.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/SetOperationJoin.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool extremes;
    extern const SettingsBoolAuto rewrite_intersect_except_all_to_join;
}

namespace QueryPlanOptimizations
{

namespace
{

/// Tuned on Xeon 8488C, EPYC 9R45 and Graviton4.
constexpr size_t MIN_THREADS_FOR_JOIN = 6;
constexpr UInt64 MIN_DISTINCT_ROWS_FOR_JOIN_AT_4_THREADS = 400'000;
constexpr UInt64 MIN_DISTINCT_ROWS_FOR_JOIN_AT_2_THREADS = 600'000;

bool hasEnoughThreadsForJoin(size_t threads, UInt64 right_arm_distinct_rows)
{
    return threads >= MIN_THREADS_FOR_JOIN
        || (threads >= 4 && right_arm_distinct_rows >= MIN_DISTINCT_ROWS_FOR_JOIN_AT_4_THREADS)
        || (threads >= 2 && right_arm_distinct_rows >= MIN_DISTINCT_ROWS_FOR_JOIN_AT_2_THREADS);
}

/// Whether to run the set operation as a join, by the distinct rows of the right arm. The set-operation step counts the
/// rows of the right arm and looks up the rows of the left arm on one thread, and the join does both on all threads. With
/// few distinct rows in the right arm, the counts of the step stay in the CPU cache, so the join needs more threads to be
/// faster. Without statistics, the join, which was faster in most large cases, is used from 2 threads.
bool shouldRunAsJoin(QueryPlan::Node & node, size_t threads, const QueryPlanOptimizationSettings & optimization_settings)
{
    if (threads < 2)
        return false;

    auto & right_arm = *node.children[1];
    const auto stats = estimateReadRowsCount(right_arm, {.find_single_node_read = &optimization_settings.find_single_node_read});

    /// The distinct rows: the largest number of distinct values in one of the columns, but not more than the rows.
    std::optional<UInt64> distinct_rows;
    for (const auto & column : *right_arm.step->getOutputHeader())
    {
        const auto it = stats.column_stats.find(column.name);
        if (it == stats.column_stats.end())
            continue;

        const auto & provenance = it->second.ndv_provenance;
        const bool is_measured
            = provenance.origin == ColumnStatsOrigin::MeasuredStatistics || provenance.origin == ColumnStatsOrigin::SyntheticOverride;
        if (is_measured && !provenance.has(Unmodeled))
            distinct_rows = std::max(distinct_rows.value_or(0), it->second.num_distinct_values);
    }

    if (!distinct_rows)
        return true;
    if (stats.estimated_rows)
        distinct_rows = std::min(*distinct_rows, *stats.estimated_rows);
    return hasEnoughThreadsForJoin(threads, *distinct_rows);
}

}

/// Executes `INTERSECT ALL` or `EXCEPT ALL` of the two arms as a join. The join counts the right rows of each key, and
/// every left row uses up one of them.
bool tryConvertSetOperationToJoin(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings)
{
    const auto * set_operation_step = typeid_cast<const IntersectOrExceptStep *>(node.step.get());
    if (!set_operation_step || !set_operation_step->getJoinRewriteContext() || node.children.size() != 2)
        return false;

    const auto set_operation = set_operation_step->getOperator();
    if (set_operation != IntersectOrExceptStep::Operator::INTERSECT_ALL && set_operation != IntersectOrExceptStep::Operator::EXCEPT_ALL)
        return false;

    const auto context = set_operation_step->getJoinRewriteContext();
    const auto & settings = context->getSettingsRef();
    const auto & mode = settings[Setting::rewrite_intersect_except_all_to_join];
    if (!mode.is_auto && !mode.base)
        return false;

    /// The join does not pass on the totals of the arms.
    const auto output_header = set_operation_step->getOutputHeader();
    if (output_header->columns() == 0 || std::ranges::any_of(node.children, [](QueryPlan::Node * arm) { return canProduceTotals(*arm); }))
        return false;

    if (mode.is_auto && !shouldRunAsJoin(node, set_operation_step->getMaxThreads(), optimization_settings))
        return false;

    for (size_t arm = 0; arm < 2; ++arm)
    {
        auto * child = node.children[arm];
        const auto & arm_header = child->step->getOutputHeader();
        node.children[arm] = &nodes.emplace_back(
            QueryPlan::Node{std::make_unique<ExpressionStep>(arm_header, makeSetOperationArmRenaming(*arm_header, arm)), {child}});
    }

    auto join_step = makeSetOperationJoin(
        set_operation == IntersectOrExceptStep::Operator::INTERSECT_ALL ? JoinSetOperation::IntersectAll : JoinSetOperation::ExceptAll,
        node.children[0]->step->getOutputHeader(),
        node.children[1]->step->getOutputHeader(),
        context);
    auto * join = &nodes.emplace_back(QueryPlan::Node{std::move(join_step), node.children});

    /// Back to the header of the set-operation step. A column that is the same constant in every arm stays that constant.
    const auto & join_header = join->step->getOutputHeader();
    ActionsDAG dag(join_header->getColumnsWithTypeAndName());
    ActionsDAG::NodeRawConstPtrs outputs;
    outputs.reserve(output_header->columns());
    for (size_t i = 0; i < output_header->columns(); ++i)
    {
        const auto & column = output_header->getByPosition(i);
        if (const auto * column_const = typeid_cast<const ColumnConst *>(column.column.get()))
            outputs.push_back(&dag.addColumn(column_const->getPtr(), column.type, column.name));
        else
            outputs.push_back(&dag.addAlias(*dag.getInputs()[i], column.name));
    }
    dag.getOutputs() = std::move(outputs);

    node.step = std::make_unique<ExpressionStep>(join_header, std::move(dag));
    node.children = {join};

    /// The set-operation step combines the extremes of the arms, and the join drops them, so they are computed on the result.
    if (settings[Setting::extremes])
    {
        auto * renaming = &nodes.emplace_back(QueryPlan::Node{std::move(node.step), std::move(node.children)});
        node.step = std::make_unique<ExtremesStep>(renaming->step->getOutputHeader());
        node.children = {renaming};
    }
    return true;
}

}

}
