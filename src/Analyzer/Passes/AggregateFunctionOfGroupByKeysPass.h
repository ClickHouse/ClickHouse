#pragma once

#include <unordered_set>

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Eliminates min/max/any/anyLast aggregators of GROUP BY keys in SELECT section.
  *
  * Example: SELECT max(column) FROM table GROUP BY column;
  * Result: SELECT column FROM table GROUP BY column;
  */
class AggregateFunctionOfGroupByKeysPass final : public IQueryTreePass
{
public:
    /// The contexts of the queries where a function is replaced with a key that can have another value.
    using Queries = std::shared_ptr<std::unordered_set<ContextPtr>>;

    explicit AggregateFunctionOfGroupByKeysPass(Queries queries_with_changed_result_)
        : queries_with_changed_result(std::move(queries_with_changed_result_))
    {
    }

    String getName() override { return "AggregateFunctionOfGroupByKeys"; }

    String getDescription() override
    {
        return "Eliminates min/max/any/anyLast aggregators of GROUP BY keys in SELECT section.";
    }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;

private:
    Queries queries_with_changed_result;
};

}

