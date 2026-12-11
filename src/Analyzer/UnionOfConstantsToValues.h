#pragma once

#include <optional>

#include <Analyzer/IQueryTreeNode.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

/// What a query that replaces a chain of `UNION` of queries with constants consists of.
struct ValuesFromUnionOfConstants
{
    /// The columns of the table function with the names of the columns of the chain as aliases.
    QueryTreeNodePtr projection;
    /// The `values` table function with all the rows of the chain.
    QueryTreeNodePtr table_function;
};

/** A long chain of `UNION ALL` or `UNION DISTINCT` of queries that select nothing but literals:
  *
  *     SELECT 1 AS id, 'a' AS name UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, NULL UNION ALL ...
  *
  * is built as a single query that reads the same rows from the `values` table function:
  *
  *     SELECT c1 AS id, c2 AS name FROM values('c1 UInt8, c2 Nullable(String)', (1, 'a'), (2, 'b'), (3, NULL), ...)
  *
  * with `DISTINCT` for `UNION DISTINCT`. Chains of thousands of such queries are written by code generators
  * and by tools that export a table as SQL. Otherwise every query of a chain becomes a query node with a context
  * of its own, is analyzed and planned as a separate query, and is a separate source in the pipeline.
  * It takes much more time and memory than reading the same rows from a table function, and a chain of about
  * five thousand queries does not run at all: it exceeds `query_plan_max_optimizations_to_apply`.
  *
  * The result is what the chain gives: the names of the columns are the names in the first query, the type of a column
  * is the common type of its values in all queries, and every value is converted to it by the same cast as before `UNION`.
  * Only the order of the rows differs: it was arbitrary, and now it is the order of the queries in the chain.
  *
  * A query with no `FROM` reads one row of `system.one`. The limits on reading (`max_rows_to_read` and the like)
  * do not apply to it, it counts as one row of one byte in the progress of reading, and a query that reads nothing else
  * is exempt from quotas. The table function is marked to be planned the same way,
  * see `TableFunctionNode::isUnionOfConstants`.
  *
  * A chain is left as it is where the single query would not do the same, for example, if the aliases of the outer
  * queries are visible in it (`enable_scopes_for_with_statement` is disabled), or if the rows of `system.one`
  * are filtered by a row policy.
  *
  * `selects` are the queries of the chain, `context` is the context of the chain with its `SETTINGS` applied.
  * Returns nothing if the chain is not of this kind, or is shorter than `optimize_min_union_of_constants_chain_length`:
  * then it has to be built as a `UNION` node, as usual.
  */
std::optional<ValuesFromUnionOfConstants> tryBuildValuesFromUnionOfConstants(const ASTs & selects, const ContextPtr & context);

}
