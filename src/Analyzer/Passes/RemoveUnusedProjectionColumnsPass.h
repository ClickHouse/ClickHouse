#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Remove unused projection columns in subqueries.
  *
  * Example: SELECT a FROM (SELECT a, b FROM test_table);
  * Result: SELECT a FROM (SELECT a FROM test_table);
  *
  * `header_must_not_change` is for a query whose header is already known to the one who reads its result:
  * a query on a shard, the plan of a local replica, a query to a table of `Merge`. Such a query is made from
  * a query tree that all the passes have processed, and this pass runs on it once more (see `QueryTreePassManager::runOnlyResolve`).
  * It can find a column to remove: a pass that ran after this one could remove the only use of a column,
  * for example with an argument of `if` that has a constant condition.
  *
  * The name of a set that is built from a subquery has the hash of the subquery (see `PlannerContext::createSetKey`),
  * and it is a part of the name of every expression that uses the set. So a column that is removed inside a subquery of `IN`
  * changes the names of the columns of the query that has this `IN`, and the reader does not find them.
  * Therefore, with `header_must_not_change`, the subqueries of `IN` in the expressions of the outermost query stay
  * in the query tree as they are, and the removal is deferred (see `QueryNode::isRemovalOfUnusedColumnsDeferred`):
  * the columns are removed from a copy of the subquery when it is planned (see `removeDeferred`).
  * So the names are the ones that the reader knows, and the subquery that runs has no unused columns.
  * The names in the subqueries of `FROM` are not seen from outside, and these subqueries are processed as usual.
  */
class RemoveUnusedProjectionColumnsPass final : public IQueryTreePass
{
public:
    explicit RemoveUnusedProjectionColumnsPass(bool header_must_not_change_ = false)
        : header_must_not_change(header_must_not_change_)
    {
    }

    String getName() override { return "RemoveUnusedProjectionColumnsPass"; }

    String getDescription() override { return "Remove unused projection columns in subqueries."; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;

    /** Returns the query to plan instead of `query_or_union_node`.
      * It is a copy without the unused projection columns of the subqueries, if their removal was deferred,
      * and the node itself otherwise.
      */
    static QueryTreeNodePtr removeDeferred(const QueryTreeNodePtr & query_or_union_node, ContextPtr context);

private:
    const bool header_must_not_change;
};

}
