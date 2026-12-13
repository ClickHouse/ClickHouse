#pragma once

#include <Processors/QueryPlan/Optimizations/Cascades/Statistics.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Logger.h>
#include <base/types.h>
#include <cmath>
#include <limits>
#include <memory>
#include <optional>
#include <vector>

namespace DB
{

/// Weights for combining cost components into a single scalar:
///   total = work * work_weight + network * network_weight + sequential * sequential_weight
///
/// Cost approximates wall-clock time on the bottleneck node.  Parallelism factor:
///   partitioned data (`is_replicated = false`): each node processes 1/N -- divide by N
///   replicated data  (`is_replicated = true`):  each node processes all -- no division
///
/// Three dimensions:
///   - `work`: rows or bytes processed, divided by parallelism (covers both CPU and I/O).
///     NOTE: the unit is operator-dependent - scan and materialization terms are in bytes
///     while probe/sort terms count rows - so `work_weight` compares mixed units and
///     cross-operator `work` ratios are approximate. TODO: normalize the units.
///   - `network`: bytes transferred over the network between nodes
///   - `sequential`: single-threaded phases (hash table builds, merge cursors) that
///     cannot be parallelized within a node.  Its weight relative to `work_weight`
///     approximates the number of parallel threads per node (only loosely, given the
///     mixed `work` units above).
///
/// Broadcast vs shuffle differentiation:
///   - work: broadcast builds the full hash table on every node
///     (`right_rows * hash_table_build_factor`), shuffle builds 1/N of it per node
///   - network:    both modeled by their respective Exchange children
///
/// Configurable at query time via `SET param__internal_cascades_cost_config = '<json>'`.
struct CostConfig
{
    Float64 work_weight = 1.0;            /// Parallelizable work (scans, expression eval, I/O).
    Float64 network_weight = 1.0;         /// Per-byte network transfer.
    /// Single-threaded phases (gather/scatter funnels, merge cursors). The weight is the
    /// per-node thread count: work parallelizes across the threads of a node while a serial
    /// phase holds one thread, so one serial row costs about `threads` work rows (Brent's law:
    /// wall-clock ~ work / threads + serial path).
    Float64 sequential_weight = 32.0;
    /// Fixed per-exchange latency (connection setup, metadata), in sequential rows. The
    /// weighted value (~1e5 work units) keeps a plan over a small input local: distribution
    /// cannot pay for its setup there.
    Float64 exchange_fixed_overhead = 3000.0;

    /// Per-operator constants of the model. The defaults are the model; overrides are for experiments.
    Float64 expression_cost_per_row = 0.1;   /// Expressions do little work per row.
    /// A filter step evaluates its condition and copies the rows that pass, so it can cost more than an
    /// expression. The default is the cost of an expression.
    Float64 filter_cost_per_row = 0.1;
    Float64 hash_table_build_factor = 2.0;   /// A hash table insert costs about two probes.
    /// Source steps the model knows nothing about. Large enough to dominate typical plans, so
    /// an unknown leaf is avoided when a modeled alternative exists, but finite, so a plan that
    /// has to contain one can still be built.
    Float64 unknown_leaf_cost = 100500;
    Float64 funnel_sequential_cost_per_row = 1.0; /// Gather/scatter push every row through one stream endpoint.
    Float64 merge_sequential_cost_per_row = 1.0;  /// N-way merge of sorted streams advances one cursor at a time.
    /// The cost of the work on one row in a hash table or a sort, in the units of one scanned byte. Scans and
    /// materialization are counted in bytes and these operators in rows; this factor makes the two comparable.
    /// It also applies to the sequential terms, which are row counts. Expressions and filters are vectorized and
    /// much cheaper for each row, so they keep their own `expression_cost_per_row`.
    Float64 row_cost = 1.0;
    /// The cost of the start of one task, in sequential rows. An exchange pays it for each task of its larger
    /// side, so a plan for more nodes has a larger fixed cost.
    Float64 task_start_overhead = 0.0;
    /// The weight of the bytes of the columns that a read scans only for its filter (`PREWHERE`), relative to
    /// the bytes of its output columns. With 0, the cost of a read has only the output columns.
    Float64 filter_column_read_weight = 0.0;
    /// The cost of an aggregation for each byte of its input rows, in the units of one scanned byte. With 0, an
    /// aggregation is priced by rows: `row_cost` for each input row and for each group.
    Float64 aggregation_input_byte_cost = 0.0;
    /// The cost of each byte of the groups that an aggregation emits.
    Float64 aggregation_output_byte_cost = 1.0;
    /// A shuffle and a scatter split the rows by the hash of the key before they send them. The cost of this
    /// split for each byte, in the units of one scanned byte. It is work of the sender, not network, so a
    /// shuffle can cost more for each byte than a gather or a broadcast.
    Float64 scatter_cost_per_byte = 0.0;

    [[nodiscard]] String dump() const;
};

CostConfig parseCostConfig(const String & json_str);

struct Cost
{
    Float64 work = 0;       /// Rows/bytes processed, divided by parallelism.
    Float64 network = 0;    /// Bytes transferred over network.
    Float64 sequential = 0; /// Single-threaded phases (hash builds, merges).

    [[nodiscard]] Float64 total(const CostConfig & config) const
    {
        /// If any component is infinite the plan is impossible; return infinity directly. Multiplying
        /// first would let a zero weight turn `inf * 0` into NaN, and a NaN cost compares as neither
        /// better nor worse, so an impossible plan could be picked as best.
        if (!std::isfinite(work) || !std::isfinite(network) || !std::isfinite(sequential))
            return std::numeric_limits<Float64>::infinity();

        return work * config.work_weight
             + network * config.network_weight
             + sequential * config.sequential_weight * config.row_cost;
    }

    static Cost infinity()
    {
        return Cost{
            .work = std::numeric_limits<Float64>::infinity(),
            .network = std::numeric_limits<Float64>::infinity(),
            .sequential = std::numeric_limits<Float64>::infinity(),
        };
    }

    Cost & operator+=(const Cost & other)
    {
        work += other.work;
        network += other.network;
        sequential += other.sequential;
        return *this;
    }

    [[nodiscard]] String dump(const CostConfig & config) const;
};

struct ExpressionCost
{
    Cost cost;          /// Cost of this expression only
    Cost subtree_cost;  /// Total cost of the whole subtree (this expression and all its children)
    /// False when some input has no implementation for its required properties: no plan can be
    /// built from this expression, so it must never be recorded as a group's best.
    bool buildable = true;
};


class Memo;
class GroupExpression;
using GroupExpressionPtr = std::shared_ptr<GroupExpression>;
using GroupExpressions = VectorWithMemoryTracking<GroupExpressionPtr>;

using GroupId = size_t;

class IQueryPlanStep;
struct IImplementationStrategy;

struct ExpressionProperties;

/// Everything the local (single-operator) cost functions may read. Deliberately holds no memo
/// access, so operator costing stays a pure function of statistics and configuration.
struct CostInputs
{
    /// The plan step; used by the type dispatcher, ignored by the strategy cost functions.
    const IQueryPlanStep * step = nullptr;
    const ExpressionStatistics & output_stats;
    /// Per-input statistics, aligned with the expression inputs; an entry is null when the
    /// input group has no derived statistics.
    VectorWithMemoryTracking<const ExpressionStatistics *> input_stats;
    /// Partitioned = node_count per node; replicated = 1 (each node does the full work).
    Float64 parallelism = 1.0;
    /// Node count of the expression's own distribution property.
    Float64 node_count = 1.0;
    /// Rows the selected input emits when they differ from its group statistics: a partial top-N emits up
    /// to L rows per node, a preliminary `DISTINCT` a value once per node. Resolved by the caller from the
    /// selected input for an exchange, which moves these rows, and for a final `DISTINCT`, which inserts them.
    std::optional<Float64> input_physical_rows;
    /// Properties of the first input's selected implementation, null when none is resolved.
    /// A sorted gather reads the stream layout from it: a sender with several streams per
    /// node merges them before shipping, which costs like a sort's final merge.
    const ExpressionProperties * first_input_properties = nullptr;
    const CostConfig & config;
};

/// Local cost of one operator: dispatches to the strategy's cost function when the expression
/// has one, otherwise prices the step by its type. Pure; no memo access.
Cost estimateOperatorCost(const CostInputs & inputs, const IImplementationStrategy * strategy);

class CostEstimator
{
public:
    explicit CostEstimator(Memo & memo_)
        : memo(memo_)
    {}

    /// Local operator cost plus the subtree cost accumulated from the inputs' best
    /// implementations (infinity when an input is unsatisfiable).
    ExpressionCost estimateCost(GroupExpressionPtr expression);

private:
    Memo & memo;
    LoggerPtr log = getLogger("CostEstimator");
};

}
