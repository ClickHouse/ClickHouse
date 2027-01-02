#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Rewrite _shard_num column into shardNum() function.
  *
  * Example: SELECT _shard_num FROM distributed_table;
  * Result: SELECT shardNum() FROM distributed_table;
  *
  * shardNum() is the number of the shard that runs the query, so only the table that the query is sent for is rewritten.
  * The subquery that reads another table of a JOIN needs its own run of this pass.
  */
class ShardNumColumnToFunctionPass final : public IQueryTreePass
{
public:
    String getName() override { return "ShardNumColumnToFunctionPass"; }

    String getDescription() override { return "Rewrite _shard_num column into shardNum() function"; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;

};

}
