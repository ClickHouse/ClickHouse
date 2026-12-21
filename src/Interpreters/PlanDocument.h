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
/// Each node is one operator with an id and the ids of its inputs. The nodes form a tree with the node `result`
/// at the root. Expressions are SQL texts over the column names of the inputs. An `exchange` node says that the
/// rows move between the nodes of a cluster, so a document with exchanges describes a distributed plan.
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
    /// node merges them in the sort order. A `Final` node has its `Partial` node below it, with only exchanges between
    /// them.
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
        /// `aggregate` and `sort`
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

    /// Parses the document and checks its structure: known fields only, unique ids, existing inputs, and that the
    /// nodes form one tree. Expressions are checked later, when the plan is built.
    static PlanDocument parse(const String & json);

    /// The text that `parse` reads: one node on each line.
    [[nodiscard]] String toJSON() const;
};

}
