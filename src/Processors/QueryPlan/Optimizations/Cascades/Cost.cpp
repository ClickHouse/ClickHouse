#include <Processors/QueryPlan/Optimizations/Cascades/Cost.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Memo.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Group.h>
#include <Processors/QueryPlan/Optimizations/Cascades/GroupExpression.h>
#include <Processors/QueryPlan/Optimizations/Cascades/ImplementationStrategy.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Statistics.h>
#include <Processors/QueryPlan/Optimizations/Cascades/StatisticsDerivation.h>
#include <Common/logger_useful.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <Processors/QueryPlan/BroadcastExchangeStep.h>
#include <Processors/QueryPlan/CommonBufferExchangeStep.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/GatherExchangeStep.h>
#include <Processors/QueryPlan/ScatterExchangeStep.h>
#include <Processors/QueryPlan/ShuffleExchangeStep.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <base/types.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Object.h>
#include <Poco/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

CostConfig parseCostConfig(const String & json_str)
{
    CostConfig config;

    /// Rewrap any JSON parse / type error as a clear BAD_ARGUMENTS so an invalid override fails with a
    /// readable message instead of a leaked Poco exception.
    try
    {
        Poco::JSON::Parser parser;
        auto object = parser.parse(json_str).extract<Poco::JSON::Object::Ptr>();
        if (!object)
            throw Poco::Exception("value is not a JSON object");

        auto read = [&](const char * name, Float64 & value)
        {
            if (object->has(name))
                value = object->getValue<Float64>(name);
        };
        read("work_weight", config.work_weight);
        /// `cpu_weight` is accepted as a legacy alias for `work_weight`.
        if (!object->has("work_weight"))
            read("cpu_weight", config.work_weight);
        read("network_weight", config.network_weight);
        read("sequential_weight", config.sequential_weight);
        read("exchange_fixed_overhead", config.exchange_fixed_overhead);
        read("expression_cost_per_row", config.expression_cost_per_row);
        read("hash_table_build_factor", config.hash_table_build_factor);
        read("unknown_leaf_cost", config.unknown_leaf_cost);
        read("funnel_sequential_cost_per_row", config.funnel_sequential_cost_per_row);
        read("merge_sequential_cost_per_row", config.merge_sequential_cost_per_row);
        read("row_cost", config.row_cost);
        read("task_start_overhead", config.task_start_overhead);
        read("filter_column_read_weight", config.filter_column_read_weight);
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid Cascades cost config '{}': {}", json_str, e.displayText());
    }

    /// All values must be finite and non-negative. Zero is allowed (it lets a test ignore a
    /// dimension, e.g. `{"network_weight":0}`). A negative value is rejected: it would make
    /// more work look cheaper and can produce negative costs, and then a plan could cost less
    /// than a part of it.
    auto require = [&](Float64 value, const char * name)
    {
        if (!std::isfinite(value) || value < 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cascades cost config: '{}' must be a finite non-negative number, got {}", name, value);
    };
    require(config.work_weight, "work_weight");
    require(config.network_weight, "network_weight");
    require(config.sequential_weight, "sequential_weight");
    require(config.exchange_fixed_overhead, "exchange_fixed_overhead");
    require(config.expression_cost_per_row, "expression_cost_per_row");
    require(config.hash_table_build_factor, "hash_table_build_factor");
    require(config.unknown_leaf_cost, "unknown_leaf_cost");
    require(config.funnel_sequential_cost_per_row, "funnel_sequential_cost_per_row");
    require(config.merge_sequential_cost_per_row, "merge_sequential_cost_per_row");
    require(config.row_cost, "row_cost");
    require(config.task_start_overhead, "task_start_overhead");
    require(config.filter_column_read_weight, "filter_column_read_weight");
    return config;
}

String CostConfig::dump() const
{
    Poco::JSON::Object obj;
    obj.set("work_weight", work_weight);
    obj.set("network_weight", network_weight);
    obj.set("sequential_weight", sequential_weight);
    obj.set("exchange_fixed_overhead", exchange_fixed_overhead);
    obj.set("expression_cost_per_row", expression_cost_per_row);
    obj.set("hash_table_build_factor", hash_table_build_factor);
    obj.set("unknown_leaf_cost", unknown_leaf_cost);
    obj.set("funnel_sequential_cost_per_row", funnel_sequential_cost_per_row);
    obj.set("merge_sequential_cost_per_row", merge_sequential_cost_per_row);
    obj.set("row_cost", row_cost);
    obj.set("task_start_overhead", task_start_overhead);
    obj.set("filter_column_read_weight", filter_column_read_weight);
    return obj.stringify();
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// Reads the statistics of the given input, throwing if the input group had none derived.
static const ExpressionStatistics & inputStats(const CostInputs & inputs, size_t input_index)
{
    if (input_index >= inputs.input_stats.size() || !inputs.input_stats[input_index])
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "CostEstimator: statistics not derived for input #{} of step '{}'",
            input_index, inputs.step ? inputs.step->getName() : "<none>");
    return *inputs.input_stats[input_index];
}

/// Hash join: left probe + right build + output. The build side is materialized fully per node
/// for a broadcast join and 1/N per node otherwise. Network is modeled by the exchange steps.
static Cost hashJoinCost(const CostInputs & inputs, bool is_broadcast)
{
    const auto & left_stats = inputStats(inputs, 0);
    const auto & right_stats = inputStats(inputs, 1);

    Cost cost;
    cost.work = inputs.config.row_cost * (left_stats.estimated_row_count + inputs.output_stats.estimated_row_count) / inputs.parallelism;

    /// The build side is materialized fully on every node for a broadcast join (the nodes build
    /// concurrently) and 1/N per node otherwise. The build is work, not a sequential phase:
    /// `parallel_hash` shards the hash table across threads within a node.
    const Float64 build_rows_per_node = is_broadcast
        ? right_stats.estimated_row_count
        : right_stats.estimated_row_count / inputs.parallelism;
    /// Hash table materialization: memory allocation + cache pressure.
    cost.work += inputs.config.row_cost * inputs.config.hash_table_build_factor * build_rows_per_node
        + build_rows_per_node * right_stats.estimated_bytes_per_row;
    return cost;
}

/// One node reads the whole table.
static Cost fullReadCost(const CostInputs & inputs)
{
    /// Price the scan volume, not the output volume: a filter the primary key cannot prune
    /// leaves the whole granule selection to scan, and without this a replicated read of such
    /// a table would look orders of magnitude cheaper than the scan it does.
    /// The columns that only the filter reads are not in the output; they count with their own weight.
    const Float64 filter_bytes = inputs.config.filter_column_read_weight * inputs.output_stats.physical_filter_read_bytes;
    if (inputs.output_stats.physical_read_bytes > 0)
        return Cost{.work = inputs.output_stats.physical_read_bytes + filter_bytes};
    return Cost{.work = inputs.output_stats.estimated_row_count * inputs.output_stats.estimated_bytes_per_row + filter_bytes};
}

/// The count of the distinct values that an aggregation without keys puts into the hash sets of its
/// `uniqExact` states, and the bytes of these values that the width of its output rows does not have. Each
/// thread fills a set with the values, and the sets are then merged into one. A non-final aggregation emits
/// the states, so the width of its rows has the bytes; a final one emits the counts.
/// A single `uniqExact` in a final aggregation takes much less time for a value, so it has none here. With
/// radix partitioning it builds a small set for each bucket and merges nothing. In the order of its argument,
/// equal values are adjacent, and it needs no set. Radix partitioning is a setting of the pipeline that is on
/// by default, and the cost model takes it as on.
static std::pair<Float64, Float64> distinctValuesInHashSets(const CostInputs & inputs)
{
    const auto * aggregating_step = typeid_cast<const AggregatingStep *>(inputs.step);
    if (!aggregating_step || aggregating_step->isGroupingSets() || aggregating_step->canUseRadixUniqExact())
        return {0, 0};
    /// The input has states and not the arguments, and the merge inserts the values of these states.
    if (aggregating_step->getDescription().only_merge)
        return {estimateDistinctValuesInStates(*aggregating_step->getInputHeaders().front(), inputStats(inputs, 0)), 0};
    auto [values, bytes] = estimateDistinctValuesOfStates(*aggregating_step, inputStats(inputs, 0));
    return {values, aggregating_step->getFinal() ? bytes : 0};
}

/// Hash table build + probe + output materialization, divided when each node handles 1/N.
/// The distinct values of the `uniqExact` states are entries of hash tables as the output rows are.
static Cost aggregationCost(const CostInputs & inputs, Float64 divide_by)
{
    const auto [distinct_state_values, distinct_state_bytes] = distinctValuesInHashSets(inputs);
    const Float64 bytes_per_group = inputs.output_stats.estimated_bytes_per_row;
    Float64 written_groups = inputs.output_stats.estimated_row_count;
    if (const auto * aggregating_step = typeid_cast<const AggregatingStep *>(inputs.step))
        written_groups = divide_by * aggregating_step->estimateWrittenGroups(written_groups / divide_by, bytes_per_group);
    Cost cost;
    cost.work = (inputs.config.row_cost * inputs.output_stats.estimated_row_count
                 + written_groups * bytes_per_group
                 + inputs.config.row_cost * distinct_state_values + distinct_state_bytes
                 + inputs.config.row_cost * inputStats(inputs, 0).estimated_row_count) / divide_by;
    return cost;
}

/// A `DISTINCT` inserts every input row into a hash set and stores every distinct row. The final one
/// deduplicates a single stream on each node (`DistinctStep` merges the streams into one), so its inserts are
/// also sequential there; a preliminary one deduplicates all streams in parallel.
static Cost distinctCost(const CostInputs & inputs, bool is_final)
{
    const Float64 input_rows = inputs.input_physical_rows.value_or(inputStats(inputs, 0).estimated_row_count);
    Cost cost;
    cost.work = (inputs.config.row_cost * input_rows + inputs.output_stats.estimated_row_count * inputs.output_stats.estimated_bytes_per_row)
        / inputs.parallelism;
    if (is_final)
        cost.sequential = inputs.config.merge_sequential_cost_per_row * input_rows / inputs.parallelism;
    return cost;
}

Cost LocalJoinStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    return hashJoinCost(inputs, /*is_broadcast=*/false);
}

Cost BroadcastJoinStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    return hashJoinCost(inputs, /*is_broadcast=*/true);
}

Cost ShuffleJoinStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    return hashJoinCost(inputs, /*is_broadcast=*/false);
}

Cost LocalAggregationStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    return aggregationCost(inputs, 1.0);
}

Cost ShuffleAggregationStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    return aggregationCost(inputs, inputs.parallelism);
}

Cost PartialAggregationStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    return aggregationCost(inputs, inputs.parallelism);
}

Cost LocalDistinctStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    return distinctCost(inputs, /*is_final=*/true);
}

Cost ShuffleDistinctStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    return distinctCost(inputs, /*is_final=*/true);
}

Cost ParallelReadStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    /// Each of N nodes reads 1/N.
    Cost cost = fullReadCost(inputs);
    cost.work /= inputs.node_count;
    return cost;
}

Cost PartitionedReadStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    /// The node with the largest bucket finishes last, and `parallelism` includes that.
    Cost cost = fullReadCost(inputs);
    cost.work /= inputs.parallelism;
    /// With equal buckets the cost would be equal to the cost of `ParallelRead`, and the order of the rules would
    /// select one of them. A plan that does not use the layout must take `ParallelRead`, which balances the
    /// nodes by marks, so this read costs a little more.
    cost.work *= 1.0 + 1e-6;
    return cost;
}

Cost ReplicatedReadStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    /// Shared storage: every node reads the full table from S3. No network.
    return fullReadCost(inputs);
}

/// Per-row window work, 1/N per node when the data is split across N nodes. A window
/// emits one output row per input row and writes every row with the columns it appends.
static Cost windowCost(const CostInputs & inputs)
{
    Cost cost;
    cost.work = inputs.output_stats.estimated_row_count
        * (inputs.config.row_cost + inputs.output_stats.estimated_bytes_per_row) / inputs.parallelism;
    return cost;
}

Cost WindowStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    return windowCost(inputs);
}

/// The merge inserts each distinct value of the `uniqExact` states of its input into its own states, so a
/// value has the price of an input row.
static Cost mergingAggregatedCost(const CostInputs & inputs)
{
    const auto & input_statistics = inputStats(inputs, 0);
    const Float64 values_in_states = estimateDistinctValuesInStates(*inputs.step->getInputHeaders().front(), input_statistics);
    Cost cost;
    cost.work = (inputs.config.row_cost * inputs.output_stats.estimated_row_count
        + inputs.output_stats.estimated_row_count * inputs.output_stats.estimated_bytes_per_row
        + inputs.config.row_cost * (input_statistics.estimated_row_count + values_in_states))
        / inputs.parallelism;
    /// Sequential ~ output groups (hash table size). Penalizes gather-to-one-node
    /// merge for large outputs; bucket-level merge within a node is parallel.
    cost.sequential = inputs.output_stats.estimated_row_count / inputs.parallelism;
    return cost;
}

/// The fixed cost of an exchange: its own part and the start of one task for each node of its larger side.
static Float64 exchangeFixedCost(const CostInputs & inputs)
{
    Float64 task_count = std::max(1.0, inputs.node_count);
    if (inputs.first_input_properties)
        task_count = std::max(task_count, Float64(inputs.first_input_properties->distribution.node_count));
    return inputs.config.exchange_fixed_overhead + inputs.config.task_start_overhead * task_count;
}

static Cost broadcastExchangeCost(const CostInputs & inputs)
{
    Cost cost;
    /// The network term is wall-clock per node, like the work term (which is divided by
    /// parallelism): every receiving node ingests the full payload, all of them concurrently,
    /// and the senders each ship their share of the copies in parallel. So one full payload
    /// is the per-node bound. A shuffle moves 1/N per node, so a broadcast still costs N times
    /// a shuffle of the same data.
    cost.network += inputs.output_stats.estimated_row_count * inputs.output_stats.estimated_bytes_per_row;
    cost.sequential += exchangeFixedCost(inputs);
    return cost;
}

static Cost exchangeCost(const CostInputs & inputs, const IQueryPlanStep & step)
{
    /// A sorted gather over a partial top-N transfers min(input_rows, L * node_count) rows,
    /// not the group's trimmed L; the caller resolves that override from the memo.
    const Float64 rows = inputs.input_physical_rows.value_or(inputs.output_stats.estimated_row_count);
    Cost cost;
    /// The network term is wall-clock per node, like the work term. A shuffle (N->N) moves
    /// 1/N of the data per node, all nodes concurrently; without the division one node
    /// scanning the whole table is priced the same as the cluster shuffling it, and the
    /// optimizer keeps big scans on a single node. If only some nodes get rows, each of them gets a larger part.
    /// The row width has the distinct values in `uniqExact` states. The exchange sends and reads such a state
    /// value by value, so a value has the price of a row in the funnel below.
    Float64 network_bytes = rows * inputs.output_stats.estimated_bytes_per_row;
    if (dynamic_cast<const ShuffleExchangeStep *>(&step))
        network_bytes /= inputs.parallelism;
    cost.network += network_bytes;
    cost.sequential += exchangeFixedCost(inputs);
    /// Gather (N->1) and Scatter (1->N) funnel every row through a single node that
    /// sends or receives them sequentially, so their transfer stays undivided and each row
    /// pays the funnel cost. Without it a gather of a large input looks as cheap as a
    /// shuffle, so the optimizer distributes work (e.g. a sort) that should stay local.
    /// A sorted gather under a limit funnels only the consumed rows: the receiver pulls
    /// merged rows until the limit is satisfied and cancels the senders. The network term
    /// above keeps the shipped rows - the senders push eagerly until the cancel arrives.
    if (dynamic_cast<const GatherExchangeStep *>(&step) || dynamic_cast<const ScatterExchangeStep *>(&step))
    {
        Float64 funnel_rows = rows;
        if (const auto * sorted_gather = dynamic_cast<const GatherExchangeStep *>(&step);
            sorted_gather && sorted_gather->getMaintainSortDescription())
            funnel_rows = std::min(funnel_rows, inputs.output_stats.estimated_row_count);
        const Float64 values_in_states = estimateDistinctValuesInStates(*step.getOutputHeader(), inputs.output_stats);
        cost.sequential += inputs.config.funnel_sequential_cost_per_row * (funnel_rows + values_in_states);
    }
    if (const auto * gather = dynamic_cast<const GatherExchangeStep *>(&step);
        gather && gather->getMaintainSortDescription())
    {
        /// The receiver of a sorted gather merges the sorted bucket streams into one
        /// (`GatherReceiveStep`): a serial per-row merge on one node, like a full sort's
        /// final phase; without this charge a sorted gather would cost the same as an
        /// unordered one. The merge advances only while the consumer pulls, so a limit
        /// above stops it at the trimmed output rows - the group statistics, not the
        /// shipped `rows`.
        if (gather->getSourceBucketCount() > 1)
            cost.sequential += inputs.config.merge_sequential_cost_per_row * inputs.output_stats.estimated_row_count;
        /// The sender also merges when its node has several streams (`GatherSendStep`);
        /// a single-stream source ships as is. The senders merge concurrently, so each
        /// one sees its node's share of the rows.
        if (inputs.first_input_properties
            && inputs.first_input_properties->stream_layout != StreamLayout::Single)
            cost.sequential += inputs.config.merge_sequential_cost_per_row * rows
                / std::max(1.0, Float64(inputs.first_input_properties->distribution.node_count));
    }
    return cost;
}

static Cost sortCost(const CostInputs & inputs, const SortingStep & sorting_step)
{
    Float64 rows = inputs.output_stats.estimated_row_count;
    /// A bounded (top-N) sort scans all of its input rows, keeping only the best L; the group
    /// stats are already trimmed to L, so read the input cardinality from the input.
    if (sorting_step.getLimit() > 0)
        rows = inputStats(inputs, 0).estimated_row_count;
    /// A top-N keeps a heap of at most L rows (n * log L); a full sort is n * log n.
    const Float64 sorted_rows = sorting_step.getLimit() > 0
        ? std::min(rows, Float64(sorting_step.getLimit()))
        : rows;
    Cost cost;
    cost.work += inputs.config.row_cost * rows * std::max(1.0, std::log2(sorted_rows)) / inputs.parallelism;
    /// N-way merge is single-threaded and sees only the rows the sort emits. A partitioned
    /// sort keeps its per-partition streams instead of merging them into one, so it pays no
    /// merge.
    if (!sorting_step.hasPartitions())
        cost.sequential += inputs.config.merge_sequential_cost_per_row * inputs.output_stats.estimated_row_count / inputs.parallelism;
    return cost;
}

/// The writer of the result of a common subplan sends the whole result to a `Persisted` exchange, split among the
/// nodes of its input, and its parent reads the whole result back, split among the output nodes. The reader receives
/// the whole result too, split among its tasks. The subplan below the writer is priced once, because the reader is a leaf.
Cost TemporaryFilesCommonBufferStrategy::estimateOperatorCost(const CostInputs & inputs) const
{
    const Float64 bytes = inputs.output_stats.estimated_row_count * inputs.output_stats.estimated_bytes_per_row;
    const Float64 read_nodes = std::max(1.0, Float64(inputs.node_count));
    Cost cost;
    cost.network += bytes / read_nodes;
    cost.sequential += inputs.config.exchange_fixed_overhead;
    if (typeid_cast<const CommonBufferExchangeStep *>(inputs.step))
    {
        const Float64 write_nodes = inputs.first_input_properties ? Float64(inputs.first_input_properties->distribution.node_count) : 1.0;
        cost.network += bytes / std::max(1.0, write_nodes);
        cost.sequential += inputs.config.exchange_fixed_overhead;
    }
    return cost;
}

/// Steps with a physical strategy price themselves; the rest are matched here - exchanges by
/// `dynamic_cast` (they form a hierarchy under `LogicalExchangeStep`), other steps by
/// `typeid_cast` (exact types).
Cost estimateOperatorCost(const CostInputs & inputs, const IImplementationStrategy * strategy)
{
    const IQueryPlanStep * step = inputs.step;

    if (typeid_cast<const JoinStepLogical *>(step))
    {
        if (const auto * join_strategy = dynamic_cast<const IJoinStrategy *>(strategy))
            return join_strategy->estimateOperatorCost(inputs);
        /// A logical join not yet given a physical strategy: price as a non-broadcast hash join.
        return hashJoinCost(inputs, /*is_broadcast=*/false);
    }

    if (typeid_cast<const ReadFromMergeTree *>(step))
    {
        if (const auto * read_strategy = dynamic_cast<const IReadStrategy *>(strategy))
            return read_strategy->estimateOperatorCost(inputs);
        /// Single-node local read.
        return fullReadCost(inputs);
    }

    if (typeid_cast<const FilterStep *>(step) || typeid_cast<const ExpressionStep *>(step))
        return Cost{.work = inputs.config.expression_cost_per_row * inputStats(inputs, 0).estimated_row_count / inputs.parallelism};

    if (typeid_cast<const AggregatingStep *>(step))
    {
        if (const auto * aggregation_strategy = dynamic_cast<const IAggregationStrategy *>(strategy))
            return aggregation_strategy->estimateOperatorCost(inputs);
        /// An aggregation without a strategy (e.g. from `DefaultImplementation`): price as Local.
        return aggregationCost(inputs, 1.0);
    }

    if (const auto * distinct_step = typeid_cast<const DistinctStep *>(step))
    {
        if (const auto * distinct_strategy = dynamic_cast<const IDistinctStrategy *>(strategy))
            return distinct_strategy->estimateOperatorCost(inputs);
        return distinctCost(inputs, /*is_final=*/!distinct_step->isPreliminary());
    }

    if (typeid_cast<const MergingAggregatedStep *>(step))
        return mergingAggregatedCost(inputs);

    if (typeid_cast<const WindowStep *>(step))
    {
        if (const auto * window_strategy = dynamic_cast<const IWindowStrategy *>(strategy))
            return window_strategy->estimateOperatorCost(inputs);
        return windowCost(inputs);
    }

    if (const auto * common_buffer_strategy = dynamic_cast<const ICommonBufferStrategy *>(strategy))
        return common_buffer_strategy->estimateOperatorCost(inputs);

    if (dynamic_cast<const BroadcastExchangeStep *>(step))
        return broadcastExchangeCost(inputs);

    if (dynamic_cast<const LogicalExchangeStep *>(step))
        return exchangeCost(inputs, *step);

    if (const auto * sorting_step = typeid_cast<const SortingStep *>(step))
        return sortCost(inputs, *sorting_step);

    if (inputs.input_stats.empty())
        return Cost{.work = inputs.config.unknown_leaf_cost};

    /// Non-leaf steps without a specific model (e.g. `LimitStep`, `BuildRuntimeFilterStep`) get zero
    /// local cost: they are cheap per row and identical across the alternatives being compared.
    return {};
}

/// The count of the value combinations that the rows of an input can have in the distribution columns: at most the
/// product of the counts of the columns. Infinity if the count of a column is not known.
static Float64 maxValueCombinations(const DistributionColumns & distribution_columns, const ExpressionStatistics & input_statistics)
{
    Float64 value_combinations = 1;
    for (const auto & equivalent_columns : distribution_columns)
    {
        Float64 distinct_values = std::numeric_limits<Float64>::infinity();
        for (const auto & column : equivalent_columns)
        {
            auto column_statistics = input_statistics.column_statistics.find(column);
            if (column_statistics != input_statistics.column_statistics.end() && column_statistics->second.num_distinct_values > 0)
                distinct_values = std::min(distinct_values, static_cast<Float64>(column_statistics->second.num_distinct_values));
        }
        value_combinations *= distinct_values;
    }
    return value_combinations;
}

/// The count of the nodes that can get input rows. Rows with equal values in the distribution columns are on one
/// node, so columns with a few values use only a few nodes. The inputs of a join can have different values, and the
/// input with the most values decides. The output does not count: a selective join reads rows with many values and
/// emits only a few of them, and an outer join does not name the keys of both inputs in its output distribution.
static Float64 estimateNodesWithRows(const GroupExpression & expression, const CostInputs & inputs)
{
    std::optional<Float64> value_combinations;
    for (size_t i = 0; i < expression.inputs.size(); ++i)
    {
        const auto & input_distribution = expression.inputs[i].required_properties.distribution;
        /// Each node gets all rows of a replicated input, so the other input decides which nodes have work.
        if (input_distribution.is_replicated)
            continue;

        /// The input of a shuffle has no distribution columns yet: the shuffle distributes the rows by its own.
        const auto & distribution_columns
            = input_distribution.columns.empty() ? expression.properties.distribution.columns : input_distribution.columns;
        if (distribution_columns.empty() || !inputs.input_stats[i])
            return inputs.node_count;
        value_combinations = std::max(value_combinations.value_or(1), maxValueCombinations(distribution_columns, *inputs.input_stats[i]));
    }
    return std::min(inputs.node_count, value_combinations.value_or(inputs.node_count));
}

/// See `GroupExpression::largest_node_share`. Inputs of a join that are divided by one partition function have
/// their buckets on the same nodes. The largest buckets of the inputs can be on different nodes, so the average
/// weighted by rows is an upper bound, and it is exact when they are on one node.
static std::optional<Float64> estimateLargestNodeShare(
    const GroupExpression & expression, const CostInputs & inputs, const VectorWithMemoryTracking<ExpressionWithCost> & selected_inputs)
{
    if (typeid_cast<const PartitionedReadStrategy *>(expression.strategy.get()))
    {
        const auto * read_step = typeid_cast<const ReadFromMergeTree *>(inputs.step);
        const Float64 share = read_step ? read_step->getLargestDistributedReadBucketShare() : 0;
        return share > 0 ? std::optional(share) : std::nullopt;
    }

    /// An exchange divides the rows again.
    if (dynamic_cast<const LogicalExchangeStep *>(inputs.step))
        return std::nullopt;

    bool has_uneven_input = false;
    Float64 total_rows = 0;
    Float64 largest_node_rows = 0;
    Float64 largest_share = 0;
    for (size_t i = 0; i < selected_inputs.size(); ++i)
    {
        const auto & input = selected_inputs[i].expression;
        /// Each node has all rows of a replicated input, so it does not change which node has the most work.
        if (!input || input->properties.distribution.is_replicated)
            continue;
        const Float64 share = input->largest_node_share.value_or(1.0 / inputs.node_count);
        const Float64 rows = inputs.input_stats[i] ? inputs.input_stats[i]->estimated_row_count : 0;
        has_uneven_input |= input->largest_node_share.has_value();
        total_rows += rows;
        largest_node_rows += rows * share;
        largest_share = std::max(largest_share, share);
    }
    if (!has_uneven_input)
        return std::nullopt;
    return total_rows > 0 ? largest_node_rows / total_rows : largest_share;
}

String Cost::dump(const CostConfig & config) const
{
    return fmt::format("work={} network={} sequential={} total={}", work, network, sequential, total(config));
}

ExpressionCost CostEstimator::estimateCost(GroupExpressionPtr expression)
{
    auto group = memo.getGroup(expression->group_id);

    /// Statistics must be derived before `estimateCost` is called.
    if (!group->statistics.has_value())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "CostEstimator: statistics not derived for group #{} (expression '{}') before estimateCost.\n"
            "Group state:\n{}",
            expression->group_id, expression->getDescription(), group->dump(memo.getContext().cost_config));

    const Float64 distribution_node_count = static_cast<Float64>(std::max<size_t>(expression->properties.distribution.node_count, 1));
    /// Select the best implementation of each input first: the subtree cost accumulates over
    /// them, and an exchange prices its transfer on the selected child's physical output rows.
    VectorWithMemoryTracking<ExpressionWithCost> selected_inputs;
    selected_inputs.reserve(expression->inputs.size());
    bool has_unsatisfiable_input = false;
    for (const auto & input : expression->inputs)
    {
        auto best = memo.getGroup(input.group_id)->getBestImplementation(input.required_properties, memo.getContext().cost_config);
        if (!best.expression)
            has_unsatisfiable_input = true;
        selected_inputs.push_back(std::move(best));
    }

    /// A selected input whose physical output differs from its group's logical statistics overrides the
    /// rows an exchange moves and a final `DISTINCT` inserts. An exchange emits the rows it moves, so it
    /// records them for its parent.
    const auto * step = expression->getQueryPlanStep();
    const bool is_exchange = dynamic_cast<const LogicalExchangeStep *>(step) != nullptr;
    const auto * final_distinct = typeid_cast<const DistinctStep *>(step);
    if (final_distinct && final_distinct->isPreliminary())
        final_distinct = nullptr;
    std::optional<Float64> input_physical_rows;
    if ((is_exchange || final_distinct) && !selected_inputs.empty() && selected_inputs[0].expression)
        input_physical_rows = selected_inputs[0].expression->physical_output_rows;
    if (is_exchange)
        expression->physical_output_rows = input_physical_rows;

    CostInputs inputs{
        .step = step,
        .output_stats = *group->statistics,
        .input_stats = {},
        .node_count = distribution_node_count,
        .input_physical_rows = input_physical_rows,
        .first_input_properties = selected_inputs.empty() || !selected_inputs[0].expression
            ? nullptr
            : &selected_inputs[0].expression->properties,
        .config = memo.getContext().cost_config,
    };
    inputs.input_stats.reserve(expression->inputs.size());
    for (const auto & input : expression->inputs)
    {
        auto input_group = memo.getGroup(input.group_id);
        inputs.input_stats.push_back(input_group->statistics ? &*input_group->statistics : nullptr);
    }

    /// Partitioned = 1/N per node with rows; replicated = full work per node.
    if (!expression->properties.distribution.is_replicated)
        inputs.parallelism = estimateNodesWithRows(*expression, inputs);

    /// The node with the most rows finishes last.
    expression->largest_node_share = estimateLargestNodeShare(*expression, inputs, selected_inputs);
    if (expression->largest_node_share && !expression->properties.distribution.is_replicated)
        inputs.parallelism = std::min(inputs.parallelism, 1.0 / *expression->largest_node_share);

    /// A partial top-N emits at most L rows on each of its nodes, while the group statistics are
    /// trimmed to the final L. Record the physical output for parents; the input statistics are
    /// available here because costing runs after derivation.
    {
        const auto * sorting_step = typeid_cast<const SortingStep *>(expression->getQueryPlanStep());
        if (sorting_step && sorting_step->isPartialTopN() && !inputs.input_stats.empty() && inputs.input_stats[0])
            expression->physical_output_rows = std::min(
                inputs.input_stats[0]->estimated_row_count,
                Float64(sorting_step->getLimit()) * distribution_node_count);
    }

    /// A preliminary `DISTINCT` on several nodes emits a value once on every node that has it, unless its input
    /// is split by some of the `DISTINCT` columns, which brings equal rows to one node. The group statistics
    /// count each value once, so record the rows the exchange above moves.
    {
        const auto * distinct_step = typeid_cast<const DistinctStep *>(expression->getQueryPlanStep());
        if (distinct_step && distinct_step->isPreliminary() && !inputs.input_stats.empty() && inputs.input_stats[0])
        {
            const auto & distribution = expression->properties.distribution;
            const auto column_names = distinct_step->getColumnNames();
            const NameSet distinct_columns(column_names.begin(), column_names.end());
            const bool split_by_distinct_columns = !distribution.columns.empty()
                && std::ranges::all_of(distribution.columns, [&](const NameSet & equivalent_columns)
                    {
                        return std::ranges::any_of(equivalent_columns, [&](const String & name) { return distinct_columns.contains(name); });
                    });
            const Float64 copies_per_value = distribution.is_replicated || split_by_distinct_columns ? 1.0 : distribution_node_count;
            expression->physical_output_rows = std::min(
                inputs.input_stats[0]->estimated_row_count,
                inputs.output_stats.estimated_row_count * copies_per_value);
        }
    }

    ExpressionCost total_cost;
    total_cost.cost = estimateOperatorCost(inputs, expression->strategy.get());
    total_cost.subtree_cost = total_cost.cost;

    /// An input with no implementation for its required properties means no plan can be
    /// built from this expression at all.
    if (has_unsatisfiable_input)
    {
        total_cost.subtree_cost = Cost::infinity();
        total_cost.buildable = false;
        LOG_TEST(log, "Cost of '{}': unbuildable, an input has no implementation for its required properties",
            expression->getName());
        return total_cost;
    }
    for (const auto & selected : selected_inputs)
        total_cost.subtree_cost += selected.cost.subtree_cost;

    LOG_TEST(log, "Cost of '{}': local {}; subtree {}",
        expression->getName(),
        total_cost.cost.dump(memo.getContext().cost_config),
        total_cost.subtree_cost.dump(memo.getContext().cost_config));
    return total_cost;
}


}
