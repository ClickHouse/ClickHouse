#pragma once

#include <optional>

#include <Analyzer/IQueryTreeNode.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/SelectUnionMode.h>

namespace DB
{

class UnionNode;

/// What the query that replaces the queries of a chain of `UNION` of queries with constants consists of.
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
  * is built as a `UNION` of a single query that reads the same rows from the `values` table function:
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
  * The order of the rows is arbitrary, as it was: the rows are read in several streams, as the queries of the chain were
  * (see `StorageValues::read`), so what is done with every row next is done in parallel as before.
  *
  * The chain stays a `UNION` in the query tree, so that everything that is done for a `UNION` and not for a query
  * is done as before: the alias that `PASTE JOIN` requires, the checks of the step of `UNION`, the optimizations
  * that look at a subquery but not at a `UNION`.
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
  * `list_of_selects` is the list of the queries of the chain, `context` is the context of the chain with its `SETTINGS` applied.
  * Returns nothing if the chain is not of this kind, or is shorter than `optimize_min_union_of_constants_chain_length`:
  * then its queries have to be built one by one, as usual.
  */
std::optional<ValuesFromUnionOfConstants> tryBuildValuesFromUnionOfConstants(const ASTPtr & list_of_selects, const ContextPtr & context);

/// What a chain that was replaced is in the text of a query: its queries, as a list for `ASTSelectWithUnionQuery`, and its mode.
struct UnionOfConstantsFromValues
{
    ASTPtr list_of_selects;
    SelectUnionMode union_mode = SelectUnionMode::UNION_ALL;
};

/** The reverse of `tryBuildValuesFromUnionOfConstants`, for the text of a query (see `UnionNode::toASTImpl`).
  *
  * A query tree is written as a query and built from it again for `view(...)` and for a query that is sent
  * to another server. A `UNION` of one query has no text of its own, and written as that query it would be
  * a subquery where a `UNION` was, which is not the same (see above). So a `UNION` whose only query is what
  * `tryBuildValuesFromUnionOfConstants` has built is written as the chain it was built from:
  *
  *     SELECT 1 AS id, 'a' AS name UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, NULL UNION ALL ...
  *
  * with the columns that the query has now (the unused ones can be removed from it), under the names that they have now,
  * and with the `SETTINGS` clause of the query after the last query of the chain, where it was. The literals are
  * the literals of the chain, also for a column of the same constants, so that the chain is of literals again.
  *
  * Returns nothing for every other `UNION`, also if the query is not such a list of columns anymore:
  * then it is written as it is, and the table function in it as the chain in a subquery,
  * see `TableFunctionNode::getUnionOfConstantsAsSubquery`.
  */
std::optional<UnionOfConstantsFromValues> tryConvertValuesToUnionOfConstants(const UnionNode & union_node, const ConvertToASTOptions & options);

}
