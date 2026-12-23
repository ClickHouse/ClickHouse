#include <Storages/TimeSeries/PrometheusQueryToSQL/repeatExpressionResult.h>

#include <Common/Exception.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/stepsInTimeSeriesRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::PrometheusQueryToSQL
{
ASTPtr repeatFirstGridValue(ASTPtr && grid_values, size_t result_grid_size)
{
    return makeASTFunction(
        "arrayResize",
        make_intrusive<ASTLiteral>(Array{}),
        make_intrusive<ASTLiteral>(result_grid_size),
        makeASTFunction("arrayElement", std::move(grid_values), make_intrusive<ASTLiteral>(1u)));
}


SQLQueryPiece repeatExpressionResult(SQLQueryPiece && expression, const NodeEvaluationRange & repeat_range, ConverterContext & context)
{
    if (expression.type == ResultType::RANGE_VECTOR)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Range vector can't be step invariant. Node: {}", expression.node->getTypeAndName());

    if (repeat_range.empty())
        return SQLQueryPiece{expression.node, expression.node->result_type, StoreMethod::EMPTY};

    /// An empty result has no time grid, so there is nothing to repeat.
    if (expression.store_method == StoreMethod::EMPTY)
        return std::move(expression);

    /// The range getter gives the root of a step-invariant subtree only the first step of its repeat range.
    if (expression.start_time != expression.end_time)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Expression {} is expected to be calculated at a fixed evaluation time",
                        getPromQLText(expression, context));
    }

    switch (expression.store_method)
    {
        case StoreMethod::CONST_SCALAR:
        case StoreMethod::SINGLE_SCALAR:
        {
            /// A single value already stands for every step of its range, so only the range changes.
            expression.start_time = repeat_range.start_time;
            expression.end_time = repeat_range.end_time;
            expression.step = repeat_range.step;
            return std::move(expression);
        }

        case StoreMethod::SCALAR_GRID:
        case StoreMethod::VECTOR_GRID:
        {
            /// For scalar grid:
            /// SELECT arrayResize([], <count_of_time_steps>, values[1]) AS values
            /// FROM <scalar_grid>
            ///
            /// For vector grid:
            /// SELECT group,
            ///        arrayResize([], <count_of_time_steps>, values[1]) AS values
            /// FROM <vector_grid>
            SelectQueryBuilder builder;

            if (expression.store_method == StoreMethod::VECTOR_GRID)
                builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

            const size_t repeat_grid_size = stepsInTimeSeriesRange(repeat_range.start_time, repeat_range.end_time, repeat_range.step);

            auto new_values = repeatFirstGridValue(make_intrusive<ASTIdentifier>(ColumnNames::Values), repeat_grid_size);

            new_values->setAlias(ColumnNames::Values);
            builder.select_list.push_back(std::move(new_values));

            auto & subqueries = context.subqueries;
            subqueries.emplace_back(subqueries.size(), std::move(expression.select_query), SQLSubqueryType::TABLE);
            builder.from_table = subqueries.back().name;

            expression.select_query = builder.getSelectQuery();

            expression.start_time = repeat_range.start_time;
            expression.end_time = repeat_range.end_time;
            expression.step = repeat_range.step;
            return std::move(expression);
        }

        case StoreMethod::EMPTY:
        case StoreMethod::CONST_STRING:
        case StoreMethod::SAMPLES:
        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// Can't get in here: an empty result is returned above, a string literal is never repeated, and the other two are
            /// used only for range vectors, rejected above.
            throwUnexpectedStoreMethod(expression, context);
        }
    }

    UNREACHABLE();
}
}
