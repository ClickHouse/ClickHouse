#include <Processors/QueryPlan/Profiling/Capture/CapturedPlan.h>

#include <Common/SensitiveDataMasker.h>
#include <Common/maskURIPassword.h>
#include <Common/typeid_cast.h>

#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/BlockNestedLoopJoinStep.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/PlanStepIndex.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/Profiling/Analysis/AnalyzePlanStats.h>
#include <base/types.h>

namespace DB
{

namespace
{

/// Applies `query_masking_rules` to one captured string, the way the `query` column of the same
/// `system.query_log` row is masked.
void maskSensitiveData(String & text, const SensitiveDataMasker * masker)
{
    if (masker)
        masker->wipeSensitiveData(text);
    maskCredentialsInText(text);
}

/// Only a `ReadFromMergeTree` analyses indexes, and the analysis is data it already holds. The
/// logged plan keeps what each index selected, and not the text describing it: its description,
/// its condition, which holds the constants of the query, and its keys.
PlanIndexStats stepIndexes(const IQueryPlanStep & step, const SensitiveDataMasker * masker)
{
    const auto * read_from_merge_tree = typeid_cast<const ReadFromMergeTree *>(&step);
    if (!read_from_merge_tree)
        return {};

    PlanIndexStats indexes = read_from_merge_tree->getIndexStats();
    for (auto & index : indexes)
    {
        maskSensitiveData(index.name, masker);
        index.part_name.clear();
        index.description.clear();
        index.condition.clear();
        index.used_keys.clear();

        /// The type of `query_plan` has no field for what each replica analysed.
        index.distributed.clear();
    }

    return indexes;
}

/// See `stepIndexes`: the same data, from the same step. A query served from a projection says so
/// here, as `EXPLAIN` does.
PlanProjectionStats stepProjections(const IQueryPlanStep & step, const SensitiveDataMasker * masker)
{
    const auto * read_from_merge_tree = typeid_cast<const ReadFromMergeTree *>(&step);
    if (!read_from_merge_tree)
        return {};

    PlanProjectionStats projections = read_from_merge_tree->getProjectionStats();
    for (auto & projection : projections)
    {
        maskSensitiveData(projection.name, masker);
        projection.description.clear();
        projection.condition.clear();
    }

    return projections;
}

/// What the pipeline measured for this step. Absent when there was no pipeline to measure -- a
/// query that failed before finishing is captured without statistics.
std::optional<AnalyzedStepData> stepStatistics(
    const IQueryPlanStep & step, const AnalyzeStepsStats * steps_to_stats)
{
    if (!steps_to_stats)
        return {};

    return steps_to_stats->analyzeStep(&step);
}

CapturedStepKind stepKind(const IQueryPlanStep & step)
{
    if (typeid_cast<const JoinStep *>(&step) || typeid_cast<const FilledJoinStep *>(&step)
        || typeid_cast<const BlockNestedLoopJoinStep *>(&step))
        return CapturedStepKind::Join;

    if (typeid_cast<const AggregatingStep *>(&step) || typeid_cast<const AggregatingProjectionStep *>(&step)
        || typeid_cast<const MergingAggregatedStep *>(&step))
        return CapturedStepKind::Aggregation;

    return CapturedStepKind::Other;
}

/// `children` are those of the walk: the inputs of the step come first.
CapturedJoin captureJoin(const IQueryPlanStep & step, const VectorWithMemoryTracking<UInt64> & children)
{
    CapturedJoin captured;

    const auto input = [&](size_t i) { return i < step.getInputHeaders().size() && i < children.size() ? children[i] : PlanStepIndex::NONE; };

    /// The join probes with its first input and builds from its second, unless the step swapped them.
    bool swapped = false;
    if (const auto * join_step = typeid_cast<const JoinStep *>(&step))
    {
        const auto & table_join = join_step->getJoin()->getTableJoin();
        captured.kind = toString(table_join.kind());
        captured.strictness = toString(table_join.strictness());
        swapped = join_step->areInputsSwapped();
    }
    else if (const auto * filled_join_step = typeid_cast<const FilledJoinStep *>(&step))
    {
        const auto & table_join = filled_join_step->getJoin()->getTableJoin();
        captured.kind = toString(table_join.kind());
        captured.strictness = toString(table_join.strictness());
    }
    else if (const auto * block_nested_loop_join_step = typeid_cast<const BlockNestedLoopJoinStep *>(&step))
    {
        captured.kind = toString(block_nested_loop_join_step->getKind());
        captured.strictness = toString(block_nested_loop_join_step->getStrictness());
    }

    captured.probe_child = input(swapped ? 1 : 0);
    captured.build_child = input(swapped ? 0 : 1);
    return captured;
}

/// Everything the logged plan needs about one step, read while the step and its pipeline are alive.
/// `children` is left empty: only the walk knows the shape.
CapturedStep captureStep(
    const IQueryPlanStep & step,
    const AnalyzeStepsStats * steps_to_stats,
    const SensitiveDataMasker * masker)
{
    CapturedStep captured;

    captured.id = step.getStepIndex();
    captured.type = step.getName();
    captured.kind = stepKind(step);
    captured.indexes = stepIndexes(step, masker);
    captured.projections = stepProjections(step, masker);
    captured.statistics = stepStatistics(step, steps_to_stats);

    return captured;
}

}

CapturedPlan CapturedPlan::capture(const PlanWalk & walk, const AnalyzeStepsStats * steps_to_stats)
{
    CapturedPlan result;
    if (!walk.plan)
        return result;

    result.root_id = walk.root_id;

    /// Ids and step types are not masked: they hold no literal of the query, and a broad rule
    /// rewriting an id would break the links between nodes.
    const auto masker = SensitiveDataMasker::getInstance();

    result.nodes.reserve(walk.steps.size());
    for (const auto & visited : walk.steps)
    {
        auto captured = captureStep(*visited.step, steps_to_stats, masker.get());
        captured.children = visited.children;
        if (captured.kind == CapturedStepKind::Join)
            captured.join = captureJoin(*visited.step, captured.children);
        result.nodes.push_back(std::move(captured));
    }

    if (steps_to_stats)
    {
        result.execution_time_ns = steps_to_stats->getExecutionTimeNs();
        result.max_threads = steps_to_stats->getMaxThreads();
    }

    return result;
}

}
