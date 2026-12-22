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

/// A shard may replace physical reads without changing the logical query or Distributed header.
bool isShardNormalizedMapReadEligible(const TableNode & table);
NameSet getShardNormalizedMapEligibleColumns(
    const StorageInMemoryMetadata & metadata, bool optimize_use_projections = true, bool has_aggregation = true);

struct ShardMapKeyRewrite
{
    QueryTreeNodePtr physical; /// The `key_<key>` or `exists_<key>` read.
    const ColumnNode * logical_column = nullptr; /// Retained for column identity and access checks.
    String root_column_name; /// Physical storage root, possibly a Tuple.
    String logical_leaf_name; /// Flattened path to the Map, without the key suffix.
};

std::optional<ShardMapKeyRewrite> tryBuildShardMapKeyExpression(
    const FunctionNode & function, const TableExpressionNodePtr & table, const NameSet & eligible_columns);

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
