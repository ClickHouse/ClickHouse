#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Replace `tupleElement` of the function `tuple` with the element, so that the other elements are not calculated
  * and the optimizations that need the element itself apply.
  *
  * Example: SELECT tupleElement((a, toString(b)), 1) FROM test_table;
  * Result: SELECT a FROM test_table;
  *
  * Only for a constant positive index, and only if every other element is made of columns, constants
  * and deterministic functions: an element with `arrayJoin`, `throwIf` or an aggregate function is calculated
  * for more than its value.
  *
  * The index can be a constant expression, which chooses an expression by something known during query analysis.
  * Unlike `if`, it does not convert the expressions to a common type:
  *
  * Example: SELECT tupleElement((x, toString(x)), if(toTypeName(x) = 'String', 1, 2)) FROM test_table;
  * Result: SELECT x FROM test_table; -- if `x` is a `String`
  */
class TupleElementOfTuplePass final : public IQueryTreePass
{
public:
    String getName() override { return "TupleElementOfTuple"; }

    String getDescription() override { return "Replace tupleElement(tuple(a, b, ...), index) with the element."; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
