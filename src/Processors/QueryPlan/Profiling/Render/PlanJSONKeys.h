#pragma once

#include <string_view>

/// Names of the fields of `system.query_log.query_plan`, shared by the code that writes it
/// (`FlatJSONPlanRenderer`) and the code that reads it (`planToString`), so that a field cannot be renamed on
/// one side only. The fields of the statistics come from `PlanStatisticsLayout.h`. The keys of
/// `EXPLAIN json = 1` for indexes and projections (`indexStatsToJSON`, `projectionStatsToJSON`) are here too.
namespace DB::PlanJSONKeys
{

/// The plan.
constexpr const char * version = "Version";
constexpr const char * root = "Root";
constexpr const char * execution_time_ns = "ExecutionTimeNs";
constexpr const char * max_threads = "MaxThreads";
constexpr const char * nodes = "Nodes";

/// How the query's execution time divides, when the work intervals were collected.
constexpr const char * execution_time_breakdown = "ExecutionTimeBreakdown";
constexpr const char * in_steps_ns = "InStepsNs";
constexpr const char * outside_steps_ns = "OutsideStepsNs";
constexpr const char * idle_ns = "IdleNs";

/// Which costly statistics the query collected, so that a reader can tell a metric that was not
/// collected from one that is missing.
constexpr const char * collected = "Collected";
constexpr const char * collected_time = "Time";
constexpr const char * collected_join_matches = "JoinMatches";

/// A node: one step of the plan.
constexpr const char * node_type = "NodeType";
constexpr const char * node_id = "NodeId";
constexpr const char * statistics = "Statistics";
constexpr const char * indexes = "Indexes";
constexpr const char * projections = "Projections";
constexpr const char * children = "Children";

/// A join, a row of `Joins`, besides its statistics.
constexpr const char * join_kind = "Kind";
constexpr const char * join_strictness = "Strictness";
constexpr const char * join_algorithm = "Algorithm";
constexpr const char * build = "Build";
constexpr const char * probe = "Probe";
constexpr const char * build_child = "Build.Child";
constexpr const char * probe_child = "Probe.Child";
constexpr const char * child = "Child";
/// A side of a join besides its metrics.
constexpr const char * input_columns = "InputColumns";

/// A stage of a step, an element of its `Stages`.
constexpr const char * stages = "Stages";
/// The stage of a step without named stages, the field of a join that holds it.
constexpr std::string_view main_stage = "Main";
constexpr const char * group_id = "GroupId";
constexpr const char * wall_clock_time_ns = "WallClockTimeNs";
constexpr const char * processors = "Processors";
constexpr const char * processor_time_ns = "ProcessorTimeNs";

/// The `Time` and `Concurrency` groups, which hold a value for the step and one for its branch.
constexpr const char * step_time_ns = "StepTimeNs";
constexpr const char * step_time_share = "StepTimeShare";
constexpr const char * branch_time_ns = "BranchTimeNs";
constexpr const char * branch_time_share = "BranchTimeShare";
constexpr const char * step = "Step";
constexpr const char * branch = "Branch";

/// A metric that is a fraction, such as a concurrency.
constexpr const char * numerator = "Numerator";
constexpr const char * denominator = "Denominator";

/// An index or a projection of a read in `system.query_log.query_plan`, as a row of `Indexes` or
/// `Projections`, besides `type` and `name`.
constexpr const char * index_initial_parts = "InitialParts";
constexpr const char * index_selected_parts = "SelectedParts"; /// also of a projection
constexpr const char * index_initial_granules = "InitialGranules";
constexpr const char * index_selected_granules = "SelectedGranules";
constexpr const char * projection_selected_marks = "SelectedMarks";
constexpr const char * projection_selected_ranges = "SelectedRanges";
constexpr const char * projection_selected_rows = "SelectedRows";
constexpr const char * projection_filtered_parts = "FilteredParts";

/// An index of a read, in `EXPLAIN json = 1`.
constexpr const char * type = "Type";
constexpr const char * name = "Name"; /// also of a projection
constexpr const char * description = "Description"; /// `EXPLAIN` only, also of a projection
constexpr const char * keys = "Keys"; /// `EXPLAIN` only
constexpr const char * condition = "Condition"; /// `EXPLAIN` only, also of a projection
constexpr const char * search_algorithm = "Search Algorithm";
constexpr const char * initial_parts = "Initial Parts";
constexpr const char * selected_parts = "Selected Parts";
constexpr const char * initial_granules = "Initial Granules";
constexpr const char * selected_granules = "Selected Granules";

/// What each replica contributed to a distributed index analysis, in `EXPLAIN json = 1`.
constexpr const char * distributed = "Distributed";
constexpr const char * address = "Address"; /// `EXPLAIN` only
constexpr const char * parts_send = "Parts send";
constexpr const char * parts_received = "Parts received";
constexpr const char * granules_send = "Granules send";
constexpr const char * granules_received = "Granules received";

/// A projection of a read in `EXPLAIN json = 1`, besides `name`, `description`, `condition`, `search_algorithm` and
/// `selected_parts`.
constexpr const char * selected_marks = "Selected Marks";
constexpr const char * selected_ranges = "Selected Ranges";
constexpr const char * selected_rows = "Selected Rows";
constexpr const char * filtered_parts = "Filtered Parts";

}
