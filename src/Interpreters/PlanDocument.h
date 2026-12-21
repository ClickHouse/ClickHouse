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
/// of them.
///
/// The right side of an `IN` can be the rows of another plan of the document. The node with the `IN` names the root
/// node of that plan in its field `sets`, and its condition has the id of that node in the place of a subquery:
///
///   {"id": "big", "op": "aggregate", ...},
///   {"id": "o", "op": "read", "table": "db.orders", "columns": ["o_id"], "filter": "o_id IN big", "sets": ["big"]}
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
        Distinct,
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

    /// An aggregation, a sort with a limit or a `DISTINCT` in two phases. A `Partial` aggregate node makes aggregation
    /// states and its `Final` node merges them. A `Partial` sort node keeps the first rows of each node of the cluster
    /// and its `Final` node merges them in the sort order. A `Partial` distinct node removes a part of the equal rows
    /// where its input is, so that less rows move, and its `Final` node removes the rest. A `Final` node has its
    /// `Partial` node below it, with only exchanges between them.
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
    };
    using RuntimeFilterUses = VectorWithMemoryTracking<RuntimeFilterUse>;

    struct Node
    {
        String id;
        NodeKind kind = NodeKind::Read;
        /// Positions in `nodes`. One input, two for `join`, none for `read`.
        VectorWithMemoryTracking<size_t> inputs;
        /// `read` and `filter`: positions in `nodes` of the root nodes of the plans whose rows are the right side of
        /// an `IN` in the condition.
        VectorWithMemoryTracking<size_t> sets;

        /// `read`
        String table;
        ReadMode read_mode = ReadMode::Single;

        /// `read`: names of the table columns. `project`: expressions with optional aliases.
        Names columns;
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

        /// `aggregate`: expressions of the keys. `exchange`: names of the key columns.
        Names keys;
        /// `aggregate`: aggregate function calls with optional aliases.
        Names aggregates;
        /// `aggregate`, `sort` and `distinct`
        Phase phase = Phase::Single;

        /// `sort`: the elements of `ORDER BY`.
        Names sort_by;
        /// `sort` and `limit`
        std::optional<UInt64> limit;
        UInt64 offset = 0;

        ExchangeKind exchange_kind = ExchangeKind::Gather;
    };

    VectorWithMemoryTracking<Node> nodes;
    size_t result = 0;

    [[nodiscard]] bool hasExchange() const;
    [[nodiscard]] bool hasRuntimeFilters() const;

    /// Parses the document and checks its structure: known fields only, unique ids, existing inputs and sets, no
    /// cycles, that each node except `result` is used, and that each runtime filter is made one time and applied.
    /// Expressions are checked later, when the plan is built.
    static PlanDocument parse(const String & json);

    /// The text that `parse` reads: one node on each line.
    [[nodiscard]] String toJSON() const;
};

}
