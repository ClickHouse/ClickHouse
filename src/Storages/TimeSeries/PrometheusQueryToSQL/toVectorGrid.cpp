#include <Storages/TimeSeries/PrometheusQueryToSQL/toVectorGrid.h>

#include <Parsers/ASTAsterisk.h>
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
            /// SELECT * FROM null('group UInt64, values Array(Nullable(Float64))')
            SelectQueryBuilder builder;
            builder.select_list.push_back(make_intrusive<ASTAsterisk>());

            String structure = fmt::format("{} UInt64, {} Array(Nullable(Float64))", ColumnNames::Group, ColumnNames::Values);

            builder.from_table_function = makeASTFunction("null", make_intrusive<ASTLiteral>(std::move(structure)));

            query_piece.select_query = builder.getSelectQuery();
            query_piece.store_method = StoreMethod::VECTOR_GRID;
            chassert(!query_piece.single_metric_name);
            query_piece.metric_name_dropped = true;
            query_piece.single_metric_name = false;

            /// An empty piece has no time grid of its own, so it takes the evaluation range of its node.
            const auto & node_range = context.node_range_getter.get(query_piece.node);
            if (!node_range.empty())
            {
                query_piece.start_time = node_range.start_time;
                query_piece.end_time = node_range.end_time;
                query_piece.step = node_range.step;
            }

            return std::move(query_piece);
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
        case StoreMethod::SAMPLES:
        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// toVectorGrid() can only be called with store method CONST_SCALAR or SCALAR_GRID or VECTOR_GRID.
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "toVectorGrid: Cannot convert expression {} to {} because of its store method {}",
                            getPromQLText(query_piece, context), StoreMethod::VECTOR_GRID, query_piece.store_method);
        }
    }

    UNREACHABLE();
}

}
