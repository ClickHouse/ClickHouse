#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionScalar.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/stepsInTimeSeriesRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>


namespace DB::PrometheusQueryToSQL
{

SQLQueryPiece applyFunctionScalar(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    const auto & function_name = function_node->function_name;
    chassert(isFunctionScalar(function_name));

    checkNumberOfArguments(function_node, arguments, 1);
    checkArgumentType(function_node, arguments, 0, ResultType::INSTANT_VECTOR, context);
    auto & argument = arguments[0];

    auto res = argument;
    res.node = function_node;
    res.type = ResultType::SCALAR;
    res.metric_name_count = MetricNameCount::ZERO;

    switch (argument.store_method)
    {
        case StoreMethod::EMPTY:
        {
            /// PromQL: scalar() returns NaN if its argument is an empty vector, so an argument which is known
            /// to be empty at this point (e.g. scalar(clamp(v, 1, -1))) makes the result a NaN constant.
            /// (If the evaluation range is empty then there is nothing to evaluate and the result stays empty.)
            auto node_range = context.node_range_getter.getEvaluationRange(function_node);
            if (node_range.empty())
                return res;

            res.store_method = StoreMethod::CONST_SCALAR;
            res.scalar_value = std::numeric_limits<Float64>::quiet_NaN();
            res.start_time = node_range.start_time;
            res.end_time = node_range.end_time;
            res.step = node_range.step;
            return res;
        }

        case StoreMethod::CONST_SCALAR:
        case StoreMethod::SINGLE_SCALAR:
        case StoreMethod::SCALAR_GRID:
        {
            /// These store methods are already compatible with scalars, so we do nothing here.
            return res;
        }

        case StoreMethod::VECTOR_GRID:
        {
            /// If the argument contains time series we have to do some aggregation.
            SelectQueryBuilder builder;

            if (argument.start_time == argument.end_time)
            {
                /// SELECT if(count(values[1]) = 1, assumeNotNull(any(values[1])), NaN) AS value
                /// FROM <vector_grid>
                builder.select_list.push_back(setAlias(
                    makeASTFunction(
                        "if",
                        makeASTFunction(
                            "equals",
                            makeASTFunction(
                                "count",
                                makeASTFunction(
                                    "arrayElement", make_intrusive<ASTIdentifier>(ColumnNames::Values), make_intrusive<ASTLiteral>(1u))),
                            make_intrusive<ASTLiteral>(1)),
                        makeASTFunction(
                            "assumeNotNull",
                            makeASTFunction(
                                "any",
                                makeASTFunction(
                                    "arrayElement", make_intrusive<ASTIdentifier>(ColumnNames::Values), make_intrusive<ASTLiteral>(1u)))),
                        timeSeriesScalarToAST(std::numeric_limits<Float64>::quiet_NaN())),
                    ColumnNames::Value));
                res.store_method = StoreMethod::SINGLE_SCALAR;
            }
            else
            {
                /// SELECT arrayResize(arrayMap(x, y -> if(x = 1, assumeNotNull(y), NaN), countForEach(values), anyForEach(values)),
                ///                    <count_of_time_steps>, NaN) AS values
                /// FROM <vector_grid>
                ///
                /// arrayResize() here handles the case when <vector_grid> contains no rows at all:
                /// the aggregate functions then return empty arrays, and the result must be NaN at each time step.
                builder.select_list.push_back(setAlias(
                    makeASTFunction(
                        "arrayResize",
                        makeASTFunction(
                            "arrayMap",
                            makeASTFunction(
                                "lambda",
                                makeASTFunction("tuple", make_intrusive<ASTIdentifier>("x"), make_intrusive<ASTIdentifier>("y")),
                                makeASTFunction(
                                    "if",
                                    makeASTFunction("equals", make_intrusive<ASTIdentifier>("x"), make_intrusive<ASTLiteral>(1)),
                                    makeASTFunction("assumeNotNull", make_intrusive<ASTIdentifier>("y")),
                                    timeSeriesScalarToAST(std::numeric_limits<Float64>::quiet_NaN()))),
                            makeASTFunction("countForEach", make_intrusive<ASTIdentifier>(ColumnNames::Values)),
                            makeASTFunction("anyForEach", make_intrusive<ASTIdentifier>(ColumnNames::Values))),
                        make_intrusive<ASTLiteral>(stepsInTimeSeriesRange(argument.start_time, argument.end_time, argument.step)),
                        timeSeriesScalarToAST(std::numeric_limits<Float64>::quiet_NaN())),
                    ColumnNames::Values));
                res.store_method = StoreMethod::SCALAR_GRID;
            }

            context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(argument.select_query), SQLSubqueryType::TABLE});
            builder.from_table = context.subqueries.back().name;
            res.select_query = builder.getSelectQuery();

            return res;
        }

        case StoreMethod::CONST_STRING:
        case StoreMethod::SAMPLES:
        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// Can't get in here because these store methods are incompatible with the allowed argument types
            /// (see the checks at the beginning of `applyFunctionScalar`).
            throwUnexpectedStoreMethod(argument, context);
        }
    }

    UNREACHABLE();
}

}
