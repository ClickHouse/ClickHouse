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
  * The conditions of `WHERE` and `PREWHERE` are not rewritten: they are evaluated on all the rows, and the other
  * expressions only on the rows that pass them, so a call that is fused with the calls of the condition would be
  * evaluated on all of them too. The conditions are also what the indexes are matched against.
  * Nothing is rewritten for the queries that can be sent to other servers, as the other servers can run versions that
  * do not know `__JSONFused`, and for the tables that have projections, which are matched by the expressions of the query.
  */
class FuseJSONFunctionsPass final : public IQueryTreePass
{
public:
    String getName() override { return "FuseJSONFunctionsPass"; }

    String getDescription() override { return "Evaluates several JSON functions on the same document with a single parsing"; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
