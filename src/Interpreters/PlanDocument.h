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
        /// `read`: optional condition. `filter`: the condition. `join`: the `ON` expression.
        String condition;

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

    /// Parses the document and checks its structure: known fields only, unique ids, existing inputs and sets, no
    /// cycles, and that each node except `result` is used. Expressions are checked later, when the plan is built.
    static PlanDocument parse(const String & json);

    /// The text that `parse` reads: one node on each line.
    [[nodiscard]] String toJSON() const;
};

}
