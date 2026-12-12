#include <Processors/QueryPlan/Profiling/Capture/CapturedPlan.h>

#include <Common/SensitiveDataMasker.h>
#include <Common/maskURIPassword.h>
#include <Common/typeid_cast.h>

#include <Processors/QueryPlan/IQueryPlanStep.h>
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

        /// The logged plan does not say which replica analysed what: the type of `query_plan` has no field for it.
        for (auto & replica : index.distributed)
            replica.address.clear();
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
