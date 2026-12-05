#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>

#include <Common/Exception.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


namespace DB::PrometheusQueryToSQL
{

String getPromQLText(const SQLQueryPiece & query_piece, const ConverterContext & context)
{
    chassert(query_piece.node);
    return query_piece.node->toString(*context.promql_tree);
}

[[noreturn]] void throwUnexpectedStoreMethod(const SQLQueryPiece & query_piece, const ConverterContext & context)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Expression '{}' (type {}) has unexpected store method {}",
                    getPromQLText(query_piece, context), query_piece.type, query_piece.store_method);
}

const ShardSelector * getShardSelector(const SQLQueryPiece & query_piece)
{
    const auto & shard_selector = query_piece.shard_selector;
    if (!shard_selector || !query_piece.select_query || (shard_selector->select_query != query_piece.select_query))
        return nullptr;
    return shard_selector.get();
}

const ShardGrids * getShardGrids(const SQLQueryPiece & query_piece)
{
    const auto & shard_grids = query_piece.shard_grids;
    if (!shard_grids || !query_piece.select_query || (shard_grids->select_query != query_piece.select_query))
        return nullptr;
    return shard_grids.get();
}

}
