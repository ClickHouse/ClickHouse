#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Rewrite `arrayExists` over a constant array of patterns, with a lambda that is a single `LIKE`, `ILIKE`,
  * `NOT LIKE` or `NOT ILIKE`, to an `OR` chain with constant patterns, which are faster to match.
  *
  * Example: SELECT arrayExists(_a -> (s ILIKE _a), ['%a%', '%b%']);
  * Result: SELECT s ILIKE '%a%' OR s ILIKE '%b%';
  *
  */
class RewriteArrayExistsLikeToOrPass final : public IQueryTreePass
{
public:
    String getName() override { return "RewriteArrayExistsLikeToOr"; }

    String getDescription() override { return "Rewrite arrayExists(lambda with [NOT] [I]LIKE, constant array) to an OR chain of [NOT] [I]LIKE with constant patterns"; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
