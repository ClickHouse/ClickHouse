#pragma once

#include <concepts>
#include <functional>
#include <vector>
#include <Core/Joins.h>
#include <Core/Names.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinOperator.h>
#include <Processors/QueryPlan/Optimizations/RelationStatistics.h>
#include <base/types.h>
#include <Common/EquivalenceClasses.h>
#include <Common/logger_useful.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

struct DPJoinEntry;
using DPJoinEntryPtr = std::shared_ptr<DPJoinEntry>;

enum class JoinMethod : UInt8
{
    None,
    Hash,
    Merge,
};

template <std::unsigned_integral T>
inline String toBinaryString(T value)
{
    return toString(BitSet::fromUInt(value));
}

struct DPJoinEntry
{
    BitSet relations;

    DPJoinEntryPtr left;
    DPJoinEntryPtr right;

    double cost = 0.0;
    /// NDV-based selectivity of the join predicates, see `SelectivityEstimate::reported_value`; reported by `EXPLAIN` as `estimated (NDV)`.
    double selectivity = 0.0;
    std::optional<UInt64> estimated_rows = {};
    UnorderedMapWithMemoryTracking<String, ColumnStats> column_stats = {};
    bool selectivity_assumes_unique_key = false;

    /// For join nodes
    JoinOperator join_operator;
    JoinMethod join_method = JoinMethod::None;
    /// For a merge join: the column its result is sorted by (the key of its left input), and whether it is sharded.
    String merge_order_column;
    bool sharded = false;

    /// For leaf nodes
    int relation_id = -1;

    /// Constructor for a leaf node (base relation)
    DPJoinEntry(size_t id, std::optional<UInt64> rows, UnorderedMapWithMemoryTracking<String, ColumnStats> column_stats_ = {});

    /// Constructor for a join node
    DPJoinEntry(DPJoinEntryPtr lhs,
                DPJoinEntryPtr rhs,
                double cost_,
                double selectivity_,
                std::optional<UInt64> cardinality_,
                JoinOperator join_operator_,
                JoinMethod join_method_ = JoinMethod::Hash);

    bool isLeaf() const;

    String dump() const;
};

/// One binary join operator captured verbatim from the original (pre-flattening) join tree.
/// Used only by the optional conflict detector for DPsub (CD-A or CD-C; see conflictDetector.h).
///   - `left` / `right`: the relation sets of the operator's two input subtrees;
///   - `nel`: the relations referenced by the operator's ON clause;
///   - `kind`: the operator's join kind.
/// Relation ids are in the final (global) QueryGraph numbering.
struct ConflictJoinOp
{
    BitSet left;
    BitSet right;
    BitSet nel;
    /// Relations on whose attributes the ON predicate rejects nulls; a subset of `nel`. Enables the
    /// null-rejection-dependent reorderability entries. See `ConflictOpMask::nr_rels`.
    BitSet nr_rels;
    JoinKind kind = JoinKind::Inner;
    /// Strictness distinguishes plain joins (All) from semi/anti joins, which the detectors model as
    /// distinct operator types with their own reorderability (assoc / l-asscom / r-asscom) rules.
    JoinStrictness strictness = JoinStrictness::All;
};

struct QueryGraph
{
    VectorWithMemoryTracking<RelationStats> relation_stats;

    VectorWithMemoryTracking<JoinActionRef> edges;

    /// For each of `edges`, the index in `conflict_ops` of the join step whose ON clause it comes
    /// from. An inner join's ON clause is split into conjuncts placed on their own, and a conjunct
    /// placed on its own still has to obey the conflict rules of its join step.
    VectorWithMemoryTracking<size_t> edge_conflict_ops;

    /// Operators of the original join tree, in tree (not enumeration) order. Populated during
    /// `buildQueryGraph` and consumed by the conflict detector (CD-A/CD-C) when it is enabled; empty
    /// otherwise. See `ConflictJoinOp`.
    VectorWithMemoryTracking<ConflictJoinOp> conflict_ops;

    /// When not `NONE`, DPsub builds its reordering constraints from the selected conflict detector
    /// (see conflictDetector.h) over `conflict_ops` instead of the per-relation `join_kinds`
    /// restrictions. Set from settings in `optimizeJoinOrder`; affects only the DPsub algorithm.
    JoinOrderConflictDetector conflict_detector = JoinOrderConflictDetector::NONE;

    /// Whether a semi/anti join actually joined this set of tables. `conflict_ops` lists every join
    /// of the original query whatever the settings, so it cannot answer this on its own.
    bool semi_anti_flattened = false;

    /// `query_plan_join_swap_table`: empty when the planner may pick the build side itself, set when
    /// the query or `chooseJoinOrder` pins it. Only when it is empty may a join's inputs be put round the cheaper way.
    std::optional<bool> join_swap_table;

    /// The strictness `chooseJoinOrder` stamps onto every join of this graph (unless a conflict
    /// detector reordered a semi/anti join, which keeps its own). DP entries are built as `All`
    /// whatever it is, so an `ANY`/`SEMI`/`ANTI` graph is only recognisable from here.
    JoinStrictness join_strictness = JoinStrictness::All;

    /// Restriction for a null-supplying relation of an outer join.
    /// Maps (relation id) -> (set of relations referenced by the outer join's ON clause, join kind).
    /// The relation may be joined (as a singleton side) only against a set that contains all
    /// relations its ON clause depends on; the remaining relations may be joined outside.
    UnorderedMapWithMemoryTracking<size_t, std::pair<BitSet, JoinKind>> join_kinds;

    /// Predicates from the ON clause of an outer join, mapped to the null-supplying side of that
    /// join (both sides for `FULL`). Such a predicate must be applied in the ON clause of the join
    /// step that joins this side: it affects matching, not filtering (rows of the preserved side
    /// are kept even when the predicate doesn't hold). The side is a single relation unless the
    /// graph was built for the conflict detector (see `requires_conflict_detector`).
    /// All other predicates are filters: they may be applied at any step where all their source
    /// relations are available, but they must not be merged into an outer join's ON clause -
    /// they go to the post-join `residual_filter` instead.
    UnorderedMapWithMemoryTracking<JoinActionRef, BitSet> outer_join_conditions;

    /// Relations on the null-supplying side of an outer join that `join_kinds` cannot hold, because
    /// that side has more than one relation. They are kept out of column equivalences like the
    /// relations in `join_kinds`.
    BitSet null_supplying_subtree_relations;

    /// Set when the graph holds a join that only DPsub with a conflict detector can reorder: a
    /// semi/anti join, an outer join whose null-supplying side has more than one relation, or a
    /// `FULL` join among more than two relations. `join_kinds` does not describe such a graph, so no
    /// other algorithm may plan it, and DPsub must not turn it down.
    bool requires_conflict_detector = false;

    /// The two input subtrees of every cross product of the original tree (`CROSS JOIN`, a comma join,
    /// or an inner join without any condition). A cross product joins on nothing, so it adds no edge,
    /// and a graph that only cross products hold together would otherwise fall apart. Each one links
    /// its two sides instead, as a join with selectivity 1: the reordered join it ends up as still has
    /// no condition, so it stays `Cross`.
    VectorWithMemoryTracking<std::pair<BitSet, BitSet>> cross_product_links;

    /// Column equivalence classes derived from equi-join edges (e.g., A.x = B.x AND B.x = C.x
    /// implies A.x, B.x, C.x are all equivalent). Used by the join order optimizer to detect
    /// transitive connectivity between relations without synthesizing extra edges.
    /// Stored as alias-resolved JoinActionRef-s pointing to INPUT nodes.
    EquivalenceClasses<JoinActionRef> column_equivalences;

    /// Relations read through a prepared join storage (`Join` engine, key-value storage), which is
    /// looked up by a fixed key.
    BitSet prepared_storage_relations;

    /// Whether an output column of a relation holds one value in every row.
    std::function<bool(size_t relation, const String & column_name)> is_constant_column;

    /// DPsub chooses between hash and sort-merge joins by the sort order of their inputs; set from the graph's join settings.
    bool use_interesting_orders = false;
    /// The order of a sort-merge join result is used by the sort of a later join (`optimize_sorting_by_input_stream_properties`).
    bool reuse_join_output_order = false;
    /// A hash join's runtime filter prunes the granules of the probe side by its primary key (`enable_join_runtime_filters_index_analysis`).
    bool runtime_filter_prunes_probe = false;
    /// A sort-merge join of inputs read in order by their primary key runs sharded by key ranges (`query_plan_join_shard_by_pk_ranges`).
    bool shard_merge_by_pk_ranges = false;

    /// How a relation can be read in order: the longest sequence of its `candidates`, and how many of its leading columns
    /// are the leading primary key columns themselves, which a sharded merge splits by (`optimizeJoinByShards`).
    struct ReadInOrder
    {
        Names prefix;
        size_t primary_key_prefix = 0;
        bool from_join = false;
    };
    /// Per relation. Called by DPsub only when it uses interesting orders, since it probes the storage order of every input.
    std::function<VectorWithMemoryTracking<ReadInOrder>(const VectorWithMemoryTracking<NameSet> & candidates)> find_read_in_order_prefixes;

    /// Whether `columns` of a relation include all the columns of the sorting key of the table it reads.
    std::function<bool(size_t relation, const NameSet & columns)> covers_sorting_key;

    /// Whether `edge` is a condition of a join with `ALL` strictness (see `join_strictness` and `edge_conflict_ops`).
    bool isConditionOfAllJoin(const JoinActionRef & edge) const;

    /// Whether a column of one relation holds one value in every row (`is_constant_column`).
    bool isConstantColumn(const JoinActionRef & column) const;
    /// How many sides of the equality `edge` are such columns. With one, the equality is no join key: a row of the other
    /// side matches every row or none, so it gives no column equivalence.
    size_t constantSides(const JoinActionRef & edge) const;

    /// Build equivalence classes from existing edges. Call after all edges are populated.
    void buildColumnEquivalences();

    /// Check if two relation sets are transitively connected through column equivalences
    /// (i.e., there exists at least one equivalence class with members in both sets).
    bool areTransitivelyConnected(const BitSet & left, const BitSet & right) const;
};

struct QueryPlanOptimizationSettings;

DPJoinEntryPtr optimizeJoinOrder(QueryGraph query_graph, const QueryPlanOptimizationSettings & optimization_settings);

}
