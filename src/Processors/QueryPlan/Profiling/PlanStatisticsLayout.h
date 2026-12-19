#pragma once

#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>

#include <optional>
#include <span>
#include <string_view>

namespace DB
{

/** Where each part of a step's statistics lives in the document of
  * `system.query_log.query_plan`, whose layout `FlatJSONPlanRenderer::getLayout` spells out.
  *
  * A step is an element of `Nodes`, `Joins` or `Aggregations`, by its kind (`CapturedStepKind`). What every
  * step reports is the one element of its `Statistics`, and its stages are the elements of its
  * `Stages`, named by a `StageName`; a join has its stages as the fields of its row of the same names,
  * `Main`, `Build` and `Probe`, and an aggregation as `Main`, `Partial` and `Final`. What only a join reports are fields of its row in `Joins`, and
  * what only an aggregation reports, of its row in `Aggregations`. A runtime filter is a row of its own
  * in `RuntimeFilters`, keyed by the `NodeId` of the step that built it.
  *
  * Values a reader can compute from the stored ones, such as the share of the query's time a step
  * took, are not stored (`isDerivedMetric`).
  *
  * The plan is written into the column through these tables and `planToString` reads it back through
  * the same ones, so that the two cannot disagree on where something is.
  */
namespace PlanStatisticsTarget
{
    /// The element of `Statistics` of the step.
    constexpr std::string_view common;
    /// The row of the step in `Joins`.
    constexpr std::string_view join = "Joins";
    /// The row of the step in `Aggregations`.
    constexpr std::string_view aggregation = "Aggregations";
    /// The row of the step in `RuntimeFilters`.
    constexpr std::string_view runtime_filter = "RuntimeFilters";
}

struct GroupPlacement
{
    MetricGroupKey group = MetricGroupKey::IO;
    /// One of `PlanStatisticsTarget`.
    std::string_view target;
    /// The field of the target that holds the group, or a field of that field, as `Build.InputColumns`.
    /// Empty when the metrics of the group are fields of the target itself, as those of `RuntimeFilter` are.
    std::string_view field;
    /// Set for a group that holds a single metric: the value of that metric is the field itself,
    /// rather than a tuple of one field.
    std::optional<MetricKey> single_value;
};

struct StagePlacement
{
    /// The name of the stage, as `IQueryPlanStep::getStepGroupName` returns it.
    std::string_view name;
    /// Its value of the `StageName` enum of `Stages.Name`.
    std::string_view value;
};

/// Every group a step can report, in the order `EXPLAIN ANALYZE` prints them.
std::span<const GroupPlacement> groupPlacements();
const GroupPlacement & placementOf(MetricGroupKey group);

/// The placement of a group of a join step, given `AnalyzedStepData::join_sides_swapped`. A join reports
/// its sides by the children of its step (`Left`, `Right`, `InputLeft`, `InputRight`), while the column
/// holds them by their role, `Probe` and `Build`: the groups of the two sides trade places when the
/// inputs of the join were swapped.
const GroupPlacement & joinSidePlacement(MetricGroupKey group, bool swapped);

/// Every stage name a step can report, in the order of their values of `StageName`.
std::span<const StagePlacement> stagePlacements();
/// Throws for a name no step reports, which `StageName` has no value for.
const StagePlacement & placementOfStage(std::string_view name);
/// The side of a join that a stage of it belongs to, `Build` or `Probe`: what the join reported about
/// the stage, such as the time it spent sorting in it, goes to that side. Empty for any other stage.
std::string_view joinSideOfStage(std::string_view name);
/// The field of a row of `Aggregations` that a stage of an aggregation goes to: `Main` for a step
/// without named stages, `Partial` and `Final` for those of an `AggregatingStep`. Empty for any other stage.
std::string_view aggregationFieldOfStage(std::string_view name);

/// Whether the metric is one a reader can compute from the stored values, and so is not stored: a
/// share of time, a rate or a q-error, and the output rows of a join, which its `IO` has.
bool isDerivedMetric(MetricGroupKey group, MetricKey key);

/// The name of a metric as a field of the column. Not the display name `toString` returns, such as
/// `input rows`: a name holding a space has to be quoted in a query.
std::string_view fieldName(MetricKey key);

/// The metric a field of a group is, for formatting it. Null for a field that is not a metric.
std::optional<MetricKey> metricOfField(std::string_view field);

/// The `Enum` types of the column, as type names. Each is built from the C++ enum its values come from.
String stageNameEnumType();
String indexTypeEnumType();
/// For the `FilterType`, `Reason` and `ReplacedFilterType` metrics of a runtime filter.
String runtimeFilterEnumType(MetricKey key);

/// A metric of a runtime filter, as the column stores it (`ExactSet`), from how the step reports it
/// (`exact set`), and back. `ReplacedFilterType` and `Reason` store `None` when the step reported nothing.
String runtimeFilterValueToColumn(MetricKey key, std::string_view reported);
String runtimeFilterValueFromColumn(MetricKey key, std::string_view stored);

}
