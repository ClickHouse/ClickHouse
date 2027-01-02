#pragma once

#include <Interpreters/Context_fwd.h>

#include <memory>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace DB
{

class ColumnNode;
class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;

/// Validate PREWHERE, WHERE, HAVING in query node
void validateFilters(const QueryTreeNodePtr & query_node);

struct AggregatesValidationParams
{
    bool group_by_use_nulls = false;
};

/** Validate aggregates in query node.
  *
  * 1. Check that there are no aggregate functions and GROUPING function in JOIN TREE, WHERE, PREWHERE, in another aggregate functions.
  * 2. Check that there are no window functions in JOIN TREE, WHERE, PREWHERE, HAVING, WINDOW, inside another aggregate function,
  * inside window function arguments, inside window function window definition.
  * 3. Check that there are no columns that are not specified in GROUP BY keys in HAVING, ORDER BY, PROJECTION.
  * 4. Check that there are no GROUPING functions that have arguments that are not specified in GROUP BY keys in HAVING, ORDER BY,
  * PROJECTION.
  * 5. Throws exception if there is GROUPING SETS or ROLLUP or CUBE or WITH TOTALS without aggregation.
  */
void validateAggregates(const QueryTreeNodePtr & query_node, AggregatesValidationParams params);

/// Returns a column that the node reads and that belongs to a lambda or to `INTERPOLATE` around the node, or nullptr.
const ColumnNode * findColumnOfOuterExpression(const QueryTreeNodePtr & node);

/// Aggregate and window functions are calculated before the expression around them, so they cannot read its columns.
/// Query tree passes can remove such a read, so validate after them.
void validateAggregateAndWindowFunctionArguments(const std::vector<QueryTreeNodePtr> & function_nodes);

/** Assert that there are no function nodes with specified function name in node children.
  * Do not visit subqueries.
  */
void assertNoFunctionNodes(const QueryTreeNodePtr & node,
    std::string_view function_name,
    int exception_code,
    std::string_view exception_function_name,
    std::string_view exception_place_message);

/// throws on arrayJoin that the step runs itself: outside aggregate and window functions and outside the ready columns
void assertNoArrayJoinOutside(const QueryTreeNodePtr & node,
    const std::vector<QueryTreeNodePtr> & ready_columns,
    int exception_code,
    std::string_view exception_place_message);

/** Calculate tree size: the number of nodes, counting the source expression of a constant as its subtree.
  * This is the size that `max_expanded_ast_elements` limits.
  * Additionally for each node in tree, update node to tree size map.
  */
size_t calculateTreeSize(const QueryTreeNodePtr & node, std::unordered_map<QueryTreeNodePtr, size_t> & node_to_tree_size);

/** Validate tree size. If size of tree is greater than max size throws exception.
  * Additionally for each node in tree, update node to tree size map.
  */
void validateTreeSize(const QueryTreeNodePtr & node,
    size_t max_size,
    std::unordered_map<QueryTreeNodePtr, size_t> & node_to_tree_size);

/** Validate the number of nodes that a traversal of the tree visits. If it is greater than max size throws exception.
  * Unlike validateTreeSize, it does not count the source expressions of constants: a traversal does not visit them.
  */
void validateTreeTraversalSize(const QueryTreeNodePtr & node, size_t max_size);

/// The same, but adds the visited nodes to `traversal_size`, so the limit applies to the sum over several trees.
void validateTreeTraversalSize(const QueryTreeNodePtr & node, size_t max_size, size_t & traversal_size);

void validateSubqueryDepth(const QueryTreeNodePtr & node, size_t initial_subquery_depth, size_t max_subquery_depth);

/**
  * Validate that correlated subqueries do not present in the context of distributed query.
  */
void validateCorrelatedSubqueries(const QueryTreeNodePtr & node, const ContextPtr & context);

/**
  * Validate that if correlated subquery appears in the FROM clause then it uses columns from outer query.
  */
void validateFromClause(const QueryTreeNodePtr & node);

/** Compare node with group by key node.
  * Such comparison does not take into account aliases, but checks types and column sources.
  */
bool compareGroupByKeys(const QueryTreeNodePtr & node, const QueryTreeNodePtr & group_by_key_node);

}
