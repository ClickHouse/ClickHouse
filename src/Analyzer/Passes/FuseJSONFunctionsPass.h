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
  * A call is left as it is where fusing it would change the rows that it is evaluated for, or what the query is matched with:
  * - in the conditions of `WHERE`, `PREWHERE` and `QUALIFY`, and in the join: they are evaluated on all the rows, and the
  *   other expressions only on the rows that pass them, so a call that is fused with the calls of the condition would be
  *   evaluated on all of them too. A call of a condition is evaluated once, and the other expressions that have the same
  *   call use its column, so a fused call would be evaluated again. The conditions are also what the indexes are
  *   matched against. The same call stays as it is in the other expressions, also when they share its node with the
  *   condition, as the expression of an alias of `WITH` does;
  * - in the arguments of a function with the short-circuit evaluation, as `if` and `and`, which evaluates an argument only
  *   for the rows that need it, and in window functions and windows;
  * - in a lambda.
  *
  * In a query without aggregation, the projection is evaluated for the rows that remain after the sorting, `LIMIT` and
  * `LIMIT BY`, so the calls of the projection are fused with each other, and the calls of the other expressions with each
  * other: `SELECT JSONExtractInt(json, 'a'), JSONExtractInt(json, 'b') ORDER BY JSONExtractInt(json, 'c') LIMIT 1`
  * evaluates `a` and `b` for one row, and `c` for all of them.
  *
  * Nothing is rewritten for the queries that can be sent to other servers, as the other servers can run versions that
  * do not know `__JSONFused`, for the columns of the tables that have projections or a sorting key that calls the functions,
  * which are matched by the expressions of the query, and for the queries with `INTERPOLATE`, which refers to the nodes
  * of the expressions.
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
