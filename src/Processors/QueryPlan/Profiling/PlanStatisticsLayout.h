#pragma once

#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>

#include <optional>
#include <span>
#include <string_view>

namespace DB
{

/** Where each part of a step's statistics lives under `Statistics` in `system.query_log.query_plan`,
  * whose type (`QueryPlanLogColumn::getType`) spells the layout out.
  *
  * The statistics are grouped by the kind of step they belong to. What every step reports, and
  * the bytes it spilled, sit directly under `Statistics`; the rest sit under one tuple per kind (`Join`,
  * `Aggregate`, ...), which is all zeros on a step of another kind. The stages of a step are named
  * fields of its kind too, so that `Statistics.Join.Probe.WallClockTimeNs` reads one stage directly.
  *
  * The plan is written into the column through these tables and `planToASCII` reads it back through
  * the same ones, so that the two cannot disagree on where something is.
  */
namespace PlanStatisticsKind
{
    /// Directly under `Statistics`.
    constexpr std::string_view common;
    constexpr std::string_view join = "Join";
    constexpr std::string_view aggregate = "Aggregate";
    constexpr std::string_view sort = "Sort";
    constexpr std::string_view runtime_filter = "RuntimeFilter";
    constexpr std::string_view lazy_final = "LazyFinal";
}

struct GroupPlacement
{
    MetricGroupKey group = MetricGroupKey::IO;
    std::string_view kind;
    /// The field of the kind that holds the group, or a field of that field, as `InputColumns.Left`.
    /// Empty when the metrics of the group are fields of the kind itself, as those of `RuntimeFilter` are.
    std::string_view field;
    /// Set for a group that holds a single metric: the value of that metric is the field itself,
    /// rather than a tuple of one field.
    std::optional<MetricKey> single_value;
};

struct StagePlacement
{
    /// The name of the stage, as `IQueryPlanStep::getStepGroupName` returns it.
    std::string_view name;
    std::string_view kind;
    std::string_view field;
};

/// Every group a step can report, in the order `EXPLAIN ANALYZE` prints them.
std::span<const GroupPlacement> groupPlacements();
const GroupPlacement & placementOf(MetricGroupKey group);

/// The placement of a group of a join step, given `AnalyzedStepData::join_sides_swapped`. A join reports
/// its sides by the children of its step (`Left`, `Right`, `InputLeft`, `InputRight`), while the column
/// holds them by their role, `Join.Probe` and `Join.Build`: the groups of the two sides trade places when
/// the inputs of the join were swapped.
const GroupPlacement & joinSidePlacement(MetricGroupKey group, bool swapped);

/// Every stage name a step can report. A stage is a field of its kind, as a group is, and a group
/// placed in the same field as a stage -- the sort time of a join's build, when it could not be
/// attached to its stage -- shares the tuple with it.
std::span<const StagePlacement> stagePlacements();
/// Throws for a name no step reports, which the type of the column has no field for.
const StagePlacement & placementOfStage(std::string_view name);

/// The name of a metric as a field of the column. Not the display name `toString` returns, such as
/// `input rows`: a name holding a space has to be quoted in a query.
std::string_view fieldName(MetricKey key);

/// The metric a field of a group is, for formatting it. Null for a field that is not a metric.
std::optional<MetricKey> metricOfField(std::string_view field);

}
