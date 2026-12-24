#pragma once

#include <Core/Names.h>
#include <base/types.h>

#include <Common/VectorWithMemoryTracking.h>

#include <optional>

namespace DB
{

/// A query plan that a client writes as a JSON document:
///
/// {"version": 1, "result": "j", "nodes": [
///   {"id": "o", "op": "read", "table": "db.orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10"},
///   {"id": "c", "op": "read", "table": "db.customers", "columns": ["c_id", "c_region"]},
///   {"id": "j", "op": "join", "inputs": ["o", "c"], "kind": "inner", "on": "o_cust = c_id"}]}
///
/// Each node is one operator with an id and the ids of its inputs. The node `result` gives the rows of the plan.
/// Expressions are SQL texts over the column names of the inputs. An `exchange` node says that the
/// rows move between the nodes of a cluster, so a document with exchanges describes a distributed plan.
///
/// A node can be an input of more than one node. Its rows are then made one time, and each of those nodes gets all
/// of them. The plan must have a join with these nodes below its two inputs: only a join reads the saved rows after
/// all of them are saved. The node must be the right input of that join, with only `project` nodes between them, so
/// that nothing stops before all rows are saved.
///
/// The right side of an `IN` can be the rows of another plan of the document. The node with the `IN` names the root
/// node of that plan in its field `sets`, and its condition has the id of that node in the place of a subquery:
///
///   {"id": "big", "op": "aggregate", ...},
///   {"id": "o", "op": "read", "table": "db.orders", "columns": ["o_id"], "filter": "o_id IN big", "sets": ["big"]}
///
/// A `project` node can have such an `IN` in its columns:
///
///   {"id": "p", "op": "project", "input": "o", "columns": ["o_id", "o_id IN big AS is_big"], "sets": ["big"]}
///
/// More than one node can name one set. Its rows are then made one time. These nodes must be in one plan: all in the
/// plan of the result, or all in the plan of one other set.
///
/// A `read`, `filter` or `project` node can use one value that another plan of the document makes, as a query uses a
/// scalar subquery. The node names the root node of that plan in its field `scalars`, and its expressions have the id
/// of that node as the name of the value:
///
///   {"id": "avg_total", "op": "aggregate", ...},
///   {"id": "o", "op": "read", "table": "db.orders", "columns": ["o_id"], "filter": "o_total > 2 * avg_total",
///    "scalars": ["avg_total"]}
///
/// The plan of a scalar returns one column. It runs before the node is planned: one row gives the value, no rows give
/// `NULL`, and more rows are an error. It is a plan of its own, with its own exchanges, sets and scalars. A node that
/// is in two such plans runs in each of them, and a runtime filter is made and applied in one plan.
///
/// A join can make a runtime filter from the key values of one input, and a `read` or `filter` node below its other
/// input then drops the rows whose key is not among these values, before they come to the join:
///
///   {"id": "o", "op": "read", "table": "db.orders", "columns": ["o_cust", "o_total"],
///    "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
///   {"id": "c", "op": "read", "table": "db.customers", "columns": ["c_id"], "filter": "c_region = 'EU'"},
///   {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id",
///    "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}
///
/// The document names both places. The server does not move a filter: it only checks that the rows which the filter
/// drops in that place cannot be in the result, see `checkPlanDocumentRuntimeFilters`.
///
/// The filter of an anti join has `"excludes": true` where the join makes it. A `left anti` join returns the rows of
/// its left input that have no match, so the filter drops the rows of the left input whose key is among the values of
/// the right input. For a `right anti` join the inputs change places. A row with `NULL` in the key has no match, so
/// where the key column can have `NULL` the node that applies the filter says `"keeps_null": true`:
///
///   {"id": "o", "op": "read", "table": "db.orders", "columns": ["o_cust", "o_total"],
///    "apply_runtime_filters": [{"id": "rf", "key": "o_cust", "keeps_null": true}]},
///   {"id": "j", "op": "join", "inputs": ["o", "c"], "kind": "left", "strictness": "anti", "on": "o_cust = c_id",
///    "build_runtime_filters": [{"id": "rf", "key": "c_id", "excludes": true}]}
///
/// A `window` node adds one column for each function. It does not sort: the rows of its input must come sorted by
/// the partition keys and then by the order elements, with all rows of a partition in one stream. A `sort` node
/// below gives that. With `partition_by` the `sort` node gives each thread all rows of some groups of these columns,
/// which are the first columns of `by`, and sorts the rows of each thread on its own. With `"for_window": true` the
/// sort is the sort of a window in a query: the server then reads a table in the order of the sort only by the
/// columns of the table. With `"fan_out": true` the `window` node gives its rows to all threads in turn, so they
/// leave the node without an order.
///
///   {"id": "s", "op": "sort", "input": "r", "by": ["city ASC", "day ASC"], "partition_by": ["city"], "for_window": true},
///   {"id": "w", "op": "window", "input": "s", "partition_by": ["city"], "order_by": ["day ASC"],
///    "frame": "ROWS BETWEEN 6 PRECEDING AND CURRENT ROW", "functions": ["avg(total) AS week_avg"]}
///
/// A `fill` node is the `WITH FILL` of `ORDER BY`: it adds rows between the rows of its input. `by` has the elements
/// of `ORDER BY` with their `WITH FILL` clauses. The node does not sort: the rows of its input must come in the order
/// of `by` in one stream.
///
///   {"id": "f", "op": "fill", "input": "s", "by": ["day ASC WITH FILL STEP 2"]}
///
/// The server finds the order of the rows of each node with the rules that it has for the plan of a query. It
/// refuses a document when these rules do not show the order that a `window` node, a `fill` node or a `limit` node
/// with `with_ties` needs.
///
/// An `aggregate` node with `"grouping": "rollup"` or `"grouping": "cube"` also returns the rows of the subtotals, as
/// `GROUP BY ... WITH ROLLUP` and `WITH CUBE` do. Its field `aggregates` can then have calls of `grouping` over its keys.
///
/// An `aggregate` node with `grouping_sets` groups the rows one time for each set of keys, as `GROUP BY GROUPING SETS`
/// does. Each set names some of the keys of the node, and `keys` has the keys in the order of their first use in the sets:
///
///   {"id": "a", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city", "day"], ["day"], []],
///    "aggregates": ["sum(total) AS total", "grouping(city, day) AS level"]}
///
/// A row of a subtotal or of a grouping set does not group by some of the keys. Such a key has the default value of
/// its type in that row, or `NULL` when the node has `"use_nulls": true`. The setting `group_by_use_nulls` has no
/// effect on a document.
///
/// A `union` node returns the rows of all its inputs. The inputs have the same number of columns, a column of the
/// result is the columns of the inputs in the same position, and it has the name that the first input gives it.
///
/// An `intersect` node and an `except` node have two inputs, with the columns as for a `union` node. As `INTERSECT ALL`
/// and `EXCEPT ALL`, they count the equal rows: a row that the first input has 3 times and the second input has 1 time
/// is 1 time in the result of `intersect` and 2 times in the result of `except`. With `"distinct": true` they are
/// `INTERSECT DISTINCT` and `EXCEPT DISTINCT`: the result has no equal rows.
///
/// A `distinct` node removes the equal rows of its input, by all columns. With `"phase": "partial"` it only removes a
/// part of them, in each stream of rows on its own, so that less rows come to a sort, a union or an exchange above it.
/// A `distinct` node above removes the rest. With `"phase": "final"` the node is only the step that removes
/// all equal rows; without a phase the server also adds the partial step below it. With `"keeps_order": true` the rows
/// leave the node in the order of its input.
///
/// A `read` node with `"final": true` reads the table as `FROM table FINAL` does. With `"sample": "1/10"` it reads
/// a part of the rows as `FROM table SAMPLE 1/10` does, and `"sample_offset": "1/2"` is the `OFFSET` of that clause.
///
/// A `limit_by` node is `LIMIT ... BY`: for each value of the columns in `by` it skips the first `offset` rows of its
/// input and returns the next `limit` rows. `sorted_by` gives the order that the rows of its input have. The node
/// then returns its rows in this order also when it saves rows on disk; without the order such a node can return
/// other rows of a group. In a plan for one node the server finds the order of a `sort` node below by itself.
/// When the server finds an order for the rows of the input, `sorted_by` must start with that order.
///
///   {"id": "l", "op": "limit_by", "input": "s", "by": ["city"], "limit": 2, "sorted_by": ["score DESC"]}
///
/// A `limit` node with `"with_ties": true` is `LIMIT ... WITH TIES`: after its last row it also returns the next rows
/// of its input that are equal to that row in the columns of `sorted_by`. The rows of its input must come in the
/// order of `sorted_by` in one stream. A `sort` node below then only keeps the rows that the limit can return.
///
///   {"id": "l", "op": "limit", "input": "s", "limit": 3, "with_ties": true, "sorted_by": ["score DESC"]}
///
/// An `array_join` node is `ARRAY JOIN`: it returns one row for each element of the arrays in `columns`, and these
/// columns then have the elements. The other columns repeat their values. With `"left": true` a row with empty arrays
/// gives one row with default values, as `LEFT ARRAY JOIN` does.
///
///   {"id": "a", "op": "array_join", "input": "r", "columns": ["tags"]}
///
/// A `limit` node has a `limit`, an `offset`, or both. With only an `offset` it returns all rows after the first ones.
struct PlanDocument
{
    enum class NodeKind : uint8_t
    {
        Read,
        Filter,
        Project,
        Join,
        Aggregate,
        Sort,
        Limit,
        LimitBy,
        ArrayJoin,
        Distinct,
        Window,
        Fill,
        Union,
        Intersect,
        Except,
        Exchange,
    };

    /// How the nodes of a cluster read a table. `Single`: one node reads all rows. `Parallel`: every node reads a
    /// part of the rows. `Replicated`: every node reads all rows.
    enum class ReadMode : uint8_t
    {
        Single,
        Parallel,
        Replicated,
    };

    /// An aggregation or a sort with a limit in two phases. A `Partial` aggregate node makes aggregation states and its
    /// `Final` node merges them. A `Partial` sort node keeps the first rows of each node of the cluster and its `Final`
    /// node merges them in the sort order. Such a `Final` node has its `Partial` node below it, with only exchanges
    /// between them. The phases of a `distinct` node are two steps that do not need each other, see above.
    enum class Phase : uint8_t
    {
        Single,
        Partial,
        Final,
    };

    enum class ExchangeKind : uint8_t
    {
        Gather,     /// From all nodes to one node.
        Shuffle,    /// From all nodes to all nodes, by the hash of the keys.
        Broadcast,  /// From one node, all rows to every node.
        Scatter,    /// From one node to all nodes: by the hash of the keys, or round-robin without keys.
    };

    /// One end of a runtime filter: the id of the filter and the name of the column with its key values.
    struct RuntimeFilterUse
    {
        String id;
        String key;
        /// In `build_runtime_filters`: the filter drops the rows whose key value is among the values of `key`.
        bool excludes = false;
        /// In `apply_runtime_filters`: the filter passes a row that has `NULL` in `key`.
        bool keeps_null = false;
    };
    using RuntimeFilterUses = VectorWithMemoryTracking<RuntimeFilterUse>;

    struct Node
    {
        String id;
        NodeKind kind = NodeKind::Read;
        /// Positions in `nodes`. One input, two for `join`, `intersect` and `except`, two or more for `union`, none
        /// for `read`.
        VectorWithMemoryTracking<size_t> inputs;
        /// `read`, `filter` and `project`: positions in `nodes` of the root nodes of the plans whose rows are the
        /// right side of an `IN` in the condition, or in the columns of a `project` node.
        VectorWithMemoryTracking<size_t> sets;
        /// `read`, `filter` and `project`: the ids of the root nodes of the plans whose one value the expressions of
        /// the node use by that id. Such a plan is not a part of the plan of the node, so the node has only its id.
        Names scalars;

        /// `read`
        String table;
        ReadMode read_mode = ReadMode::Single;
        /// `read`: the rows of the table as `FINAL` gives them.
        bool is_final = false;
        /// `read`: the ratio and the offset of `SAMPLE`, as `1/10` or `0.1`. Empty: the read takes all rows.
        String sample;
        String sample_offset;

        /// `read`: names of the table columns. `project`: expressions with optional aliases. `array_join`: names of
        /// the columns with the arrays.
        Names columns;
        /// `array_join`: a row with empty arrays gives one row.
        bool is_left = false;
        /// `read`: optional condition. `filter`: the condition, optional when the node applies runtime filters.
        /// `join`: the `ON` expression.
        String condition;

        /// `join`: the runtime filters that the join makes. `key` is a column of one of its inputs.
        RuntimeFilterUses build_runtime_filters;
        /// `read` and `filter`: the runtime filters that drop rows of the node. `key` is a column of the node.
        RuntimeFilterUses apply_runtime_filters;

        /// `join`
        String join_kind;
        String join_strictness;
        String join_algorithm;

        /// `aggregate`: expressions of the keys. `exchange`: names of the key columns. `window`: names of the columns
        /// of `PARTITION BY`. `limit_by`: names of the columns of `BY`. `sort`: names of the columns by which the node
        /// gives the rows to the threads.
        Names keys;
        /// `aggregate`: aggregate function calls with optional aliases. `window`: the calls of the window functions,
        /// without `OVER`, with aliases.
        Names aggregates;
        /// `aggregate`, `sort` and `distinct`
        Phase phase = Phase::Single;
        /// `aggregate`: `rollup` or `cube` when the node also returns the rows of the subtotals. Empty in other nodes.
        String grouping;
        /// `aggregate`: the sets of keys of `GROUPING SETS`. Each element is the text of one of `keys`.
        VectorWithMemoryTracking<Names> grouping_sets;
        /// `aggregate` with `grouping` or `grouping_sets`: a key that a row does not group by is `NULL` in that row.
        bool use_nulls = false;
        /// `distinct`: the rows leave the node in the order of its input.
        bool keeps_order = false;
        /// `sort`: the sort is for a `window` node above.
        bool for_window = false;
        /// `window`: the node gives its rows to all threads in turn.
        bool fan_out = false;
        /// `intersect` and `except`: the result has no equal rows.
        bool is_distinct = false;

        /// `sort`: the elements of `ORDER BY`. `fill`: the elements of `ORDER BY` with their `WITH FILL` clauses.
        /// `window`: the elements of `ORDER BY` of the window. A gather `exchange`:
        /// the order that the rows of each node of the cluster have and that the exchange keeps, when it has one.
        /// `limit_by`: the order of the rows of its input, which the node keeps. `limit` with `with_ties`: the order of
        /// the rows of its input.
        Names sort_by;
        /// `window`: the frame as in SQL, such as `ROWS BETWEEN 1 PRECEDING AND CURRENT ROW`. Empty for the default frame.
        String frame;
        /// `sort` and `limit`: the number of rows that the node returns, after it skips the first `offset` rows. A
        /// `sort` node with them is the sort and the limit of `ORDER BY ... LIMIT ... OFFSET ...`. `limit_by`: the
        /// same for the rows of each value of its columns.
        std::optional<UInt64> limit;
        UInt64 offset = 0;
        /// `limit`: after its last row the node also returns the rows that are equal to it in the columns of `sort_by`.
        bool with_ties = false;

        ExchangeKind exchange_kind = ExchangeKind::Gather;
    };

    VectorWithMemoryTracking<Node> nodes;
    size_t result = 0;

    [[nodiscard]] bool hasExchange() const;
    [[nodiscard]] bool hasRuntimeFilters() const;

    /// The plan with the root node `root_id` as a document of its own: the nodes that give rows to the root node as
    /// inputs or as sets, in the order of this document. The plans of the scalars that these nodes name are not in it.
    [[nodiscard]] PlanDocument planOf(const String & root_id) const;

    /// Parses the document and checks its structure: known fields only, unique ids, existing inputs, sets and scalars, no
    /// cycles, that each node except `result` is used, and that each runtime filter is made one time and applied.
    /// Expressions are checked later, when the plan is built.
    static PlanDocument parse(const String & json);

    /// The text that `parse` reads: one node on each line.
    [[nodiscard]] String toJSON() const;
};

}
