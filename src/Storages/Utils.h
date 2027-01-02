#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Common/CurrentMetrics.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/Names.h>
#include <DataTypes/IDataType_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/IStorage_fwd.h>


namespace DB
{
    std::vector<CurrentMetrics::Metric> getAttachedCountersForStorage(const StoragePtr & storage);

    /// Name -> (type in the table a source reads, type declared by the storage reading it).
    using DriftedColumnTypes = UnorderedMapWithMemoryTracking<String, std::pair<DataTypePtr, DataTypePtr>>;

    /// The columns of `source_columns` of `source_kinds`, only `names` when given, whose type differs from the physical
    /// column of `declared_columns` beyond `LowCardinality`.
    DriftedColumnTypes getDriftedColumns(
        const ColumnsDescription & source_columns,
        const ColumnsDescription & declared_columns,
        const Names * names,
        GetColumnsOptions::Kind source_kinds = GetColumnsOptions::AllPhysical);

    /// Casts each reference to a column of `table_expression` named in `types` from its source type to its declared type,
    /// except the number comparisons of WHERE and PREWHERE that no other clause shares. Subqueries are other scopes.
    /// A reference made Nullable by `join_use_nulls` is cast to the Nullable declared type. A reference to a `JOIN ... USING`
    /// key that takes a value from such a column, on either side, is cast to the type of the key.
    void castDriftedColumns(
        QueryTreeNodePtr & query_tree,
        const TableExpressionNodePtr & table_expression,
        const DriftedColumnTypes & types,
        const ColumnsDescription & declared_columns,
        const ContextPtr & context);
}
