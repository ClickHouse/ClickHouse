#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Evaluates several JSON functions on the same document with a single parsing.
  *
  * Every call of `JSONExtractString(json, 'a')`, `JSONExtractInt(json, 'b')` and the like parses `json`, so a query that
  * extracts N values from a document parses it N times for every row. The calls on the same column of the same query
  * are replaced with the elements of the tuple returned by the internal function `__JSONFused`, which parses the
  * document once and evaluates all of the calls on it with the code of the functions themselves, so the results are the same.
  *
  * Replaces:
  * `JSONExtractString(json, 'a'), JSONExtractInt(json, 'b', 'c'), JSONHas(json, 'd')` with
  * `tupleElement(__JSONFused(json, 'JSONExtractString', 1, 'a', 'JSONExtractInt', 2, 'b', 'c', 'JSONHas', 1, 'd'), 1)`,
  * `tupleElement(__JSONFused(...), 2)`, `tupleElement(__JSONFused(...), 3)`.
  *
  * Only the calls in the projection, `GROUP BY`, `HAVING`, `ORDER BY` and `LIMIT BY` are replaced. A call is left as it
  * is, with the same calls elsewhere, where fusing it would change the rows that it is evaluated for, or what the query
  * is matched with:
  * - in the conditions of `WHERE`, `PREWHERE` and `QUALIFY`, in the join, in `LIMIT AFTER` and `LIMIT UNTIL`, and in
  *   the other expressions that are not replaced: the conditions are evaluated on all the rows, and the other expressions
  *   only on the rows that pass them, so a call that is fused with the calls of a condition would be evaluated on all of
  *   them too. A call of a condition is evaluated once, and the other expressions that have the same call use its column,
  *   so a fused call would be evaluated again. The conditions are also what the indexes are matched against. The same
  *   holds if another expression shares the node of the call, as the expression of an alias of `WITH` does;
  * - in the arguments of a function with the short-circuit evaluation, as `if` and `and`, which evaluates an argument only
  *   for the rows that need it, and in window functions and windows;
  * - in a lambda.
  *
  * The expressions of a query are evaluated for different rows: the keys of `GROUP BY` and the arguments of the aggregate
  * functions for all the rows before the aggregation, `HAVING` for all the groups, `ORDER BY` and `LIMIT BY` for the groups
  * that remain, and the projection only for the groups that remain after the sorting and `LIMIT`. The calls of every stage
  * are fused with each other, and a call that is in several stages is in the earliest of them:
  * `SELECT JSONExtractInt(json, 'a'), JSONExtractInt(json, 'b') ORDER BY JSONExtractInt(json, 'c') LIMIT 1`
  * evaluates `a` and `b` for one row, and `c` for all of them.
  *
  * Not more than a few calls are fused into one `__JSONFused`: every element of its result has all of its calls in
  * the expression, so the planning of a query would be quadratic in their number.
  *
  * Nothing is rewritten for the queries that can be sent to other servers, as the other servers can run versions that
  * do not know `__JSONFused`, for the columns of the tables that have projections, or a sorting or partition key that calls
  * the functions, which are matched by the expressions of the query, for the queries with `INTERPOLATE`, which refers to
  * the nodes of the expressions, and for the queries with `ROLLUP`, `CUBE`, `GROUPING SETS` or `WITH TOTALS` and
  * `group_by_use_nulls`, where the expressions that are equal to a key are made `Nullable`, so that they are not equal to
  * the key. The planner matches the projections and the keys through the subqueries (and the views that are inlined), so
  * the columns that are read from such a table through them are left as they are as well, and so are the columns of
  * the views and of the storages that read other tables (`Merge`, `Buffer`, `Alias`, materialized views), whose tables are
  * not looked into.
  *
  * The result of `__JSONFused` for a constant document is a constant, so that the planner evaluates it once.
  */
class FuseJSONFunctionsPass final : public IQueryTreePass
{
public:
    String getName() override { return "FuseJSONFunctionsPass"; }

    String getDescription() override { return "Evaluates several JSON functions on the same document with a single parsing"; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
