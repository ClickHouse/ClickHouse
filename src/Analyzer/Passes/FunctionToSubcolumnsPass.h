#pragma once

#include <Analyzer/IQueryTreePass.h>
#include <Core/Names.h>

#include <optional>

namespace DB
{

class ColumnNode;
class FunctionNode;
class TableNode;
struct StorageInMemoryMetadata;

struct ShardMapKeyRewrite
{
    QueryTreeNodePtr physical;
    const ColumnNode * logical_column = nullptr;
    String logical_leaf_name;
    String root_column_name;
};

/// Returns true if `table` is a MergeTree shard table with bucketed `Map` serialization eligible for planner-level `key_<k>` substitution.
bool isShardBucketedMapReadEligible(const TableNode & table);

/// Physical storage columns of `metadata` that may contain `Map` data and are not referenced by keys, skip indexes, or active projections.
NameSet getShardBucketedMapEligibleColumns(
    const StorageInMemoryMetadata & metadata, bool use_projections, bool has_aggregation);

/// Resolves `arrayElement(m, const_key)` on an eligible physical `Map` column (or subcolumn) of `table_node` to its `m.key_<k>` subcolumn.
std::optional<ShardMapKeyRewrite> tryBuildShardMapKeyExpression(
    const FunctionNode & function, const TableExpressionNodePtr & table_node, const NameSet & eligible_columns);

/** Transform functions to subcolumns. Enabled using setting optimize_functions_to_subcolumns.
  * It can help to reduce amount of read data.
  *
  * Example: SELECT tupleElement(column, subcolumn) FROM test_table;
  * Result: SELECT column.subcolumn FROM test_table;
  *
  * Example: SELECT length(array_column) FROM test_table;
  * Result: SELECT array_column.size0 FROM test_table;
  *
  * Example: SELECT nullable_column IS NULL FROM test_table;
  * Result: SELECT nullable_column.null != 0 FROM test_table;
  */
class FunctionToSubcolumnsPass final : public IQueryTreePass
{
public:
    String getName() override { return "FunctionToSubcolumns"; }

    String getDescription() override { return "Rewrite function to subcolumns, for example tupleElement(column, subcolumn) into column.subcolumn"; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;

};

}
