#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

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
    FunctionToSubcolumnsPass() = default;

    /// With only_filter_clauses, rewrites are applied only inside WHERE and PREWHERE, so the
    /// block header cannot change (needed for queries executed on shards of distributed queries).
    /// Also gated by `optimize_functions_to_subcolumns_on_shards`.
    explicit FunctionToSubcolumnsPass(bool only_filter_clauses_) : only_filter_clauses(only_filter_clauses_) {}

    String getName() override { return "FunctionToSubcolumns"; }

    String getDescription() override { return "Rewrite function to subcolumns, for example tupleElement(column, subcolumn) into column.subcolumn"; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;

private:
    const bool only_filter_clauses = false;
};

/// `arr.size0 != 0` for an Array or Map column that can be read by its sizes alone, else nullptr.
QueryTreeNodePtr tryBuildNotEmptyFromArraySizes(const QueryTreeNodePtr & column_node, const ContextPtr & context);

}
