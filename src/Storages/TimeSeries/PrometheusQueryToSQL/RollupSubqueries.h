#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/Names.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>

namespace DB::PrometheusQueryToSQL
{

/// Read a standalone rollup through `prometheusQueryRange` using its regular result columns.
ASTPtr buildRollupQuery(const String & query, const PrometheusQueryTree & tree, const PrometheusQueryEvaluationSettings & settings);

/// Reuse rollups on the same evaluation grid within one converted query.
class RollupSubqueries
{
public:
    explicit RollupSubqueries(Int128 cutoff_) : cutoff(cutoff_) {}

    std::optional<SQLQueryPiece> tryRead(const Node * node, ConverterContext & context);

private:
    const Int128 cutoff;
    UnorderedMapWithMemoryTracking<String, size_t> subquery_indices;
};

/// Reconstruct the virtual grid from samples when the range query bypasses the cache.
ASTPtr projectRollupGrid(ASTPtr query, const Names & columns, const PrometheusQueryEvaluationSettings & settings);

}
