#include <Storages/TimeSeries/PrometheusQueryToSQL/fromFunctionTime.h>

#include <Core/DecimalFunctions.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>


namespace DB::PrometheusQueryToSQL
{

SQLQueryPiece fromEvaluationTime(const PrometheusQueryTree::Node * node, ConverterContext & context)
{
    auto node_range = context.node_range_getter.getEvaluationRange(node);
    if (node_range.empty())
        return SQLQueryPiece{node, ResultType::SCALAR, StoreMethod::EMPTY};

    if (node_range.start_time == node_range.end_time)
    {
        /// Single evaluation time, so we use StoreMethod::CONST_SCALAR.
        SQLQueryPiece res{node, ResultType::SCALAR, StoreMethod::CONST_SCALAR};
        res.start_time = node_range.start_time;
        res.end_time = node_range.end_time;
        res.step = node_range.step;
        res.scalar_value = DecimalUtils::convertTo<Float64>(node_range.start_time, context.result_timestamp_scale);
        return res;
    }
    else
    {
        /// Range of evaluation times (e.g. "time()[10m:1m]"), so we use StoreMethod::SCALAR_GRID.
        SQLQueryPiece res{node, ResultType::SCALAR, StoreMethod::SCALAR_GRID};
        res.start_time = node_range.start_time;
        res.end_time = node_range.end_time;
        res.step = node_range.step;

        SelectQueryBuilder builder;

        builder.select_list.push_back(setAlias(
            makeASTFunction(
                "CAST",
                makeASTFunction(
                    "timeSeriesRange",
                    timeSeriesTimestampToAST(node_range.start_time, context.result_timestamp_type),
                    timeSeriesTimestampToAST(node_range.end_time, context.result_timestamp_type),
                    timeSeriesDurationToAST(node_range.step, context.result_timestamp_type)),
                make_intrusive<ASTLiteral>("Array(Float64)")),
            ColumnNames::Values));
        res.select_query = builder.getSelectQuery();

        return res;
    }
}


SQLQueryPiece fromFunctionTime(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    chassert(isFunctionTime(function_node->function_name));

    checkNumberOfArguments(function_node, arguments, 0);

    return fromEvaluationTime(function_node, context);
}

}
