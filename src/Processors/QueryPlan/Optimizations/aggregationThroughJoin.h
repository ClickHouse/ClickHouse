#pragma once

#include <Core/Joins.h>
#include <Core/Names.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/Optimizations/projectionsCommon.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <expected>

namespace DB
{

class AggregatingStep;

}

namespace DB::QueryPlanOptimizations
{

/// Whether the rows of the input `side` of a join can be replaced by groups of them: one row for all the rows that
/// have the same values of the columns the join reads, with the states of aggregate functions over the rows of the
/// group, which an aggregation above the join merges.
///
/// The side must never be extended with default values by the join: such a row would get an empty state, which
/// contributes nothing where the original plan counts a row. So the kind is `INNER`, or the one that keeps all the
/// rows of the side (`LEFT` for the left side, `RIGHT` for the right one); `FULL`, `CROSS`, comma and `PASTE` joins
/// never qualify.
///
/// Per strictness:
/// - `ALL`: a row of the side is emitted once for every matching row of the other side (or once with default values
///   of the other side, for an outer kind). The number depends only on the columns the join condition reads, which
///   are equal within a group, so the rows of a group are multiplied the same number of times, as its state is, and
///   merging the copies of the state gives what aggregating the copies of the rows gives.
/// - `ANY`, `SEMI`, `ANTI`: only when the strictness filters the side itself (the kind is the one of the side). A row
///   of the side is then emitted at most once, kept or dropped by a predicate on the columns of the join condition.
///   `INNER ANY` emits at most one row per join key, so of a group of `m` rows it emits one row, but the whole state
///   of the group. `RIGHT ANY` for the left side (the keys of the right side are deduplicated) is excluded for the
///   same reason, and `ASOF` chooses the closest match for every row.
bool canPassGroupedRowsThroughJoin(JoinKind kind, JoinStrictness strictness, JoinTableSide side);

/// The steps between an aggregation and one of the tables read under the joins below it, analyzed so that the rows of
/// the table can be replaced by groups of them: by the rows of an aggregate projection, whose states of aggregate
/// functions go through the joins up to the aggregation, which only merges them.
///
///   Aggregating                                Aggregating (merges the states)
///     Expression                                 Expression
///       Join                           =>          Join
///         ReadFromMergeTree (fact)                   ReadFromMergeTree (a projection of fact: keys and states)
///         ReadFromMergeTree (dim)                    ReadFromMergeTree (dim)
///
/// A row of the replacement stands for the rows of the table with the same values of the group keys. The rewrite is
/// correct when everything between the read and the aggregation reads the table only through the group keys:
/// - the joins keep, drop or multiply the rows of a group together (see `canPassGroupedRowsThroughJoin`);
/// - the filters and the `GROUP BY` keys have one value for all the rows of a group;
/// - the arguments of the aggregate functions are computed from the columns of the table alone, so the states can be
///   computed before the joins.
///
/// The group keys are found by the analysis: the columns of the table that the steps above it read, and the
/// expressions that the steps above the joins compute from the columns of the table alone and that the replacement
/// stores (`StoredKeys`), which are read below the joins in place of being computed above them. So for a projection
/// by `toDate(time)`, `GROUP BY toDate(fact.time)` asks for the key `toDate(time)`, not for `time`.
///
/// Nothing else is moved below the joins, where it would be computed for the rows that the joins remove as well, and
/// could throw for them: `intDiv(10, fact.k)` for the rows with `k = 0` that an `ANTI JOIN` removes. A stored
/// expression was computed for every row when the projection was written, and reading it computes nothing.
///
/// In general, the rewrite must not compute an expression for a row that the original plan does not compute it for,
/// unless the expression cannot throw. This is also why a table with several filters applied one after another
/// (`PREWHERE` and `WHERE`) is replaced only if the filters after the first one cannot throw.
class AggregationThroughJoin
{
public:
    /// A step on the way from the aggregation to the table: an expression, a filter, or a join with the input the way
    /// goes through.
    struct PathStep
    {
        QueryPlan::Node * node = nullptr;
        size_t child = 0;
    };

    struct Path
    {
        /// From the child of the aggregation down to the lowest join.
        VectorWithMemoryTracking<PathStep> steps;
        /// The input of the lowest join: the read with the expressions and filters above it.
        QueryPlan::Node * source = nullptr;
        QueryPlan::Node * reading = nullptr;
    };

    /// The ways from the aggregation to the tables under joins that may be replaced by groups of rows.
    static VectorWithMemoryTracking<Path> findPaths(QueryPlan::Node & aggregation_node);

    AggregationThroughJoin(const AggregatingStep & aggregating_, Path path_);

    AggregationThroughJoin(const AggregationThroughJoin &) = delete;
    AggregationThroughJoin & operator=(const AggregationThroughJoin &) = delete;

    /// Follows the columns of the table through the steps up to the aggregation. Returns why the table cannot be
    /// replaced, if it cannot. Does not change the plan.
    std::expected<void, String> trace();

    /// What follows is for a traced path.

    /// The expressions and filters of the source merged into one DAG over the columns of the table (the table DAG),
    /// extended with what the steps above compute from the columns of the table alone: after `findGroupKeys`, with
    /// the group keys and the arguments of the aggregate functions.
    [[nodiscard]] QueryDAG & getQuery() { return query; }

    /// The nodes of the table DAG whose values the replacement stores, so that it returns them without computing.
    using StoredKeys = UnorderedSetWithMemoryTracking<const ActionsDAG::Node *>;

    /// Finds the group keys for a replacement that stores `stored_keys`. To be called once. Returns why the table
    /// cannot be replaced, if it cannot. Does not change the plan.
    std::expected<void, String> findGroupKeys(const StoredKeys & stored_keys);

    /// What follows is for a path with the group keys.

    /// The group keys, which the replacement returns under these names, in this order, followed by the states of the
    /// aggregate functions under the names of the aggregates.
    [[nodiscard]] const Names & getGroupKeys() const { return group_keys; }

    /// The nodes of the DAG of `getQuery` by name: the group keys and the arguments of the aggregate functions.
    using Index = UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *>;
    [[nodiscard]] Index getIndex() const;

    /// The header the replacement must have, up to the types of the states: the group keys with their types, then the
    /// columns of `states_header`.
    [[nodiscard]] Block getExpectedHeader(const Block & states_header) const;

    /// The DAG over the header of the source that computes the group keys and the arguments of the aggregate
    /// functions, for an aggregation by the group keys of the rows that are not replaced.
    [[nodiscard]] ActionsDAG getActionsBeforeAggregationByGroupKeys() const;

    /// Whether a function of that DAG may throw. It is computed below the joins, for the rows that the joins remove
    /// as well, while the steps above the joins compute the same for the rows that remain.
    [[nodiscard]] bool mayThrowBeforeAggregationByGroupKeys() const;

    /// Rewrites the steps up to the aggregation for a replacement of the source with this header: the group keys,
    /// then the states. The plan is not changed: the rewritten steps are kept until `apply`. Returns why the steps
    /// cannot be rewritten, if they cannot.
    std::expected<void, String> prepare(const SharedHeader & replacement_header);

    /// Puts `replacement`, which has the header given to `prepare`, in place of the source, and the rewritten steps
    /// in place of the steps up to the aggregation, which is switched to merging the states.
    void apply(QueryPlan::Node & aggregation_node, QueryPlan::Node & replacement, QueryPlan::Nodes & nodes);

private:
    using TableNodes = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *>;
    using NamedTableNodes = UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *>;

    /// A node of the DAG of a step whose value is computed from the columns of the table and constants alone.
    struct Traced
    {
        /// The node of the table DAG with the same value, or nullptr if the node reads something else.
        const ActionsDAG::Node * node = nullptr;
        /// False for an expression of constants.
        bool reads_table = false;
    };

    /// What is known about a step of the path.
    struct StepInfo
    {
        /// For an expression or a filter: its DAG with every column of the output header as an output.
        std::optional<ActionsDAG> dag;
        /// The node of `dag` for every position of the output header.
        ActionsDAG::NodeRawConstPtrs header_nodes;
        const ActionsDAG::Node * filter_node = nullptr;
        /// The visited nodes of `dag`.
        UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, Traced> traced;

        /// The columns of the output header that have the value of a node of the table DAG.
        NamedTableNodes output_table_nodes;

        /// The positions of the output header that the step above needs.
        VectorWithMemoryTracking<bool> needed;
        /// The nodes of `dag` that are replaced by a group key read below the joins: the index of the key.
        UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> moved_nodes;
    };

    /// A group key that is not a column of the source: an expression of a step above a join that the replacement stores.
    struct MovedKey
    {
        String name;
        /// The node of the table DAG, under `name`.
        const ActionsDAG::Node * node = nullptr;
        /// The index of the step that reads it. The steps below it pass it through.
        size_t reader = 0;
    };

    /// The header of a rebuilt step or of the replacement: the columns that remain of the former header, in the former
    /// order, then whatever the step added itself, then the last `added` columns - the moved keys and the states.
    struct Rebuilt
    {
        SharedHeader header;
        VectorWithMemoryTracking<size_t> dropped_positions;
        size_t added = 0;
    };

    void traceSource();
    std::expected<void, String> traceStep(size_t index, const NamedTableNodes & input_table_nodes);
    Traced traceNode(StepInfo & info, const ActionsDAG::Node * node, const NamedTableNodes & input_table_nodes);
    /// The positions of the input header that the step needs, given the ones needed of it.
    std::expected<VectorWithMemoryTracking<bool>, String> findNeededInputs(size_t index, const StoredKeys & stored_keys);
    size_t addMovedKey(const ActionsDAG::Node * table_node, size_t reader);

    Rebuilt rebuildExpression(size_t index, const Rebuilt & child);
    Rebuilt rebuildJoin(size_t index, const Rebuilt & child);

    const AggregatingStep & aggregating;
    Path path;

    QueryDAG query;
    /// The columns of the header of the source that have a node in the table DAG.
    NamedTableNodes source_table_nodes;
    /// The names of the columns of the steps, which the added columns must differ from.
    NameSet used_names;
    size_t next_moved_key_number = 0;

    VectorWithMemoryTracking<StepInfo> infos;
    VectorWithMemoryTracking<MovedKey> moved_keys;
    VectorWithMemoryTracking<bool> source_needed;

    /// The needed columns of the source, then the moved keys.
    Names group_keys;
    ActionsDAG::NodeRawConstPtrs group_key_nodes;
    /// The nodes of the table DAG for the arguments of the aggregate functions.
    NamedTableNodes argument_nodes;

    /// The steps of the path rewritten by `prepare`, and the step that puts the keys of the aggregation and the
    /// states in the order it reads them, if they are not.
    VectorWithMemoryTracking<QueryPlanStepPtr> new_steps;
    QueryPlanStepPtr projection_step;
};

}
