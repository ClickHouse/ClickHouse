#include <Storages/TimeSeries/PrometheusQueryToSQL/toVectorGrid.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Prometheus/stepsInTimeSeriesRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


namespace DB::PrometheusQueryToSQL
{

SQLQueryPiece toVectorGrid(SQLQueryPiece && query_piece, ConverterContext & context)
{
    chassert(!(query_piece.metric_name_dropped && query_piece.single_metric_name));

    if (query_piece.type != ResultType::INSTANT_VECTOR)
    {
        /// toVectorGrid() can only be called for an instant vector.
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "toVectorGrid: Expression {} has unexpected type {}, expected: {}",
                        getPromQLText(query_piece, context), query_piece.type, ResultType::INSTANT_VECTOR);
    }

    switch (query_piece.store_method)
    {
        case StoreMethod::EMPTY:
        {
            /// An empty piece has no time grid of its own, and the range of its node can differ from the grid its consumer
            /// works on: for the root of a step-invariant subtree it's the first step only. So the callers handle an empty
            /// piece before converting.
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "toVectorGrid: Cannot convert expression {} to {} because it's empty and has no time grid",
                            getPromQLText(query_piece, context), StoreMethod::VECTOR_GRID);
        }

        case StoreMethod::CONST_SCALAR:
        case StoreMethod::SINGLE_SCALAR:
        {
            /// For const scalar:
            /// SELECT CAST(0, 'UInt64') AS group, arrayResize([], <count_of_time_steps>, <scalar_value>) AS values
            ///
            /// For single scalar:
            /// SELECT CAST(0, 'UInt64') AS group, arrayResize([], <count_of_time_steps>, value) AS values FROM <subquery>
            SelectQueryBuilder builder;

            builder.select_list.push_back(timeSeriesNoTagsGroupToAST());
            builder.select_list.back()->setAlias(ColumnNames::Group);

            ASTPtr value = (query_piece.store_method == StoreMethod::CONST_SCALAR)
                ? timeSeriesScalarToAST(query_piece.scalar_value)
                : make_intrusive<ASTIdentifier>(ColumnNames::Value);

            builder.select_list.push_back(makeASTFunction(
                "arrayResize",
                make_intrusive<ASTLiteral>(Array{}),
                make_intrusive<ASTLiteral>(stepsInTimeSeriesRange(query_piece.start_time, query_piece.end_time, query_piece.step)),
                std::move(value)));

            builder.select_list.back()->setAlias(ColumnNames::Values);

            if (query_piece.select_query)
            {
                context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(query_piece.select_query), SQLSubqueryType::TABLE});
                builder.from_table = context.subqueries.back().name;
            }

            query_piece.select_query = builder.getSelectQuery();
            query_piece.store_method = StoreMethod::VECTOR_GRID;
            query_piece.scalar_value = {};
            chassert(!query_piece.single_metric_name);
            query_piece.metric_name_dropped = true;
            query_piece.single_metric_name = false;

            return std::move(query_piece);
        }

        case StoreMethod::SCALAR_GRID:
        {
            /// SELECT CAST(0, 'UInt64') AS group, values
            /// FROM <scalar_grid>
            SelectQueryBuilder builder;

            builder.select_list.push_back(timeSeriesNoTagsGroupToAST());
            builder.select_list.back()->setAlias(ColumnNames::Group);

            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));

            context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(query_piece.select_query), SQLSubqueryType::TABLE});
            builder.from_table = context.subqueries.back().name;

            query_piece.select_query = builder.getSelectQuery();
            query_piece.store_method = StoreMethod::VECTOR_GRID;
            chassert(!query_piece.single_metric_name);
            query_piece.metric_name_dropped = true;
            query_piece.single_metric_name = false;

            return std::move(query_piece);
        }

        case StoreMethod::VECTOR_GRID:
        {
            return std::move(query_piece);
        }

        case StoreMethod::CONST_STRING:
        case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
        case StoreMethod::SAMPLES:
        case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// toVectorGrid() can only be called with store method CONST_SCALAR or SCALAR_GRID or VECTOR_GRID. A grid with histograms
            /// isn't expected: the converter routes it only into the functions over histograms (see selectorRequestsHistograms).
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "toVectorGrid: Cannot convert expression {} to {} because of its store method {}",
                            getPromQLText(query_piece, context), StoreMethod::VECTOR_GRID, query_piece.store_method);
        }
    }

    UNREACHABLE();
}

}
