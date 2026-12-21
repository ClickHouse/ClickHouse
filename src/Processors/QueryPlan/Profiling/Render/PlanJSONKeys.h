#pragma once

/// Keys of the plan document stored in `system.query_log.query_plan`, shared by the code that writes
/// it (`FlatJSONPlanRenderer`, `indexStatsToJSON`, `projectionStatsToJSON`) and the code that reads
/// it (`planToString`), so that a key cannot be renamed on one side only. The keys of metric groups and
/// metrics come from `jsonKey`. The index and projection keys are also those of `EXPLAIN json = 1`.
namespace DB::PlanJSONKeys
{

/// The document.
constexpr const char * version = "Version";
constexpr const char * root = "Root";
/// The hash of the shape of the plan, see `hashQueryPlanShape`.
constexpr const char * shape_hash = "ShapeHash";
constexpr const char * execution_time_ns = "ExecutionTimeNs";
constexpr const char * max_threads = "MaxThreads";
constexpr const char * output = "Output";
constexpr const char * nodes = "Nodes";
constexpr const char * error = "Error";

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
constexpr const char * description = "Description"; /// also of an index and of a projection
constexpr const char * details = "Details";
constexpr const char * statistics = "Statistics";
constexpr const char * indexes = "Indexes";
constexpr const char * projections = "Projections";
constexpr const char * children = "Children";

/// The stages of a step, under `Statistics`.
constexpr const char * stages = "Stages";
constexpr const char * name = "Name"; /// also of an index and of a projection
constexpr const char * group_id = "GroupId";
constexpr const char * wall_clock_time_ns = "WallClockTimeNs";
constexpr const char * processors = "Processors";
constexpr const char * metrics = "Metrics";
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

/// An index of a read.
constexpr const char * type = "Type";
constexpr const char * keys = "Keys";
constexpr const char * condition = "Condition";
constexpr const char * search_algorithm = "Search Algorithm";
constexpr const char * initial_parts = "Initial Parts";
constexpr const char * selected_parts = "Selected Parts";
constexpr const char * initial_granules = "Initial Granules";
constexpr const char * selected_granules = "Selected Granules";

/// What each replica contributed to a distributed index analysis.
constexpr const char * distributed = "Distributed";
constexpr const char * address = "Address";
constexpr const char * parts_send = "Parts send";
constexpr const char * parts_received = "Parts received";
constexpr const char * granules_send = "Granules send";
constexpr const char * granules_received = "Granules received";

/// A projection of a read, besides `name`, `description`, `condition`, `search_algorithm` and
/// `selected_parts`.
constexpr const char * selected_marks = "Selected Marks";
constexpr const char * selected_ranges = "Selected Ranges";
constexpr const char * selected_rows = "Selected Rows";
constexpr const char * filtered_parts = "Filtered Parts";

}
