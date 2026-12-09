#include <Storages/TimeSeries/PrometheusQueryToSQL/repeatExpressionResult.h>

#include <Common/Exception.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Prometheus/stepsInTimeSeriesRange.h>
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
    /// `arrayFlatten(arrayMap(x -> arrayWithConstant(<result_grid_size>, x), arraySlice(<grid_values>, 1, 1)))`
    /// `grid_values` must appear once: the arguments of an aggregate function call define aliases (see
    /// getGridAggregateFunctionSampleArguments), and the analyzer can reject an alias defined by several copies of the call with
    /// MULTIPLE_EXPRESSIONS_FOR_ALIAS. `arrayFlatten` preserves empty slices and reuses the elements created by `arrayWithConstant`.
    /// Grid elements are numbers or tuples, possibly nullable, so only the array added by `arrayMap` is flattened.
    return makeASTFunction(
        "arrayFlatten",
        makeASTFunction(
            "arrayMap",
            makeASTFunction(
                "lambda",
                makeASTFunction("tuple", make_intrusive<ASTIdentifier>("x")),
                makeASTFunction("arrayWithConstant", make_intrusive<ASTLiteral>(result_grid_size), make_intrusive<ASTIdentifier>("x"))),
            makeASTFunction("arraySlice", std::move(grid_values), make_intrusive<ASTLiteral>(1u), make_intrusive<ASTLiteral>(1u))));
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
        case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
        {
            /// For scalar grid:
            /// SELECT <values[1] repeated <count_of_time_steps> times> AS values
            /// FROM <scalar_grid>
            ///
            /// For vector grid:
            /// SELECT group,
            ///        <values[1] repeated <count_of_time_steps> times> AS values
            /// FROM <vector_grid>
            ///
            /// For vector grid with histograms:
            /// SELECT group,
            ///        <values[1] repeated <count_of_time_steps> times> AS values,
            ///        <histograms[1] repeated <count_of_time_steps> times> AS histograms
            /// FROM <vector_grid_with_histograms>
            SelectQueryBuilder builder;

            if (expression.store_method != StoreMethod::SCALAR_GRID)
                builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

            const size_t repeat_grid_size = stepsInTimeSeriesRange(repeat_range.start_time, repeat_range.end_time, repeat_range.step);

            auto new_values = repeatFirstGridValue(make_intrusive<ASTIdentifier>(ColumnNames::Values), repeat_grid_size);

            new_values->setAlias(ColumnNames::Values);
            builder.select_list.push_back(std::move(new_values));

            if (expression.store_method == StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS)
            {
                auto new_histograms = repeatFirstGridValue(make_intrusive<ASTIdentifier>(ColumnNames::Histograms), repeat_grid_size);

                new_histograms->setAlias(ColumnNames::Histograms);
                builder.select_list.push_back(std::move(new_histograms));
            }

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
        case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// Can't get in here: an empty result is returned above, a string literal is never repeated, and the others are used
            /// only for range vectors, rejected above.
            throwUnexpectedStoreMethod(expression, context);
        }
    }

    UNREACHABLE();
}
}
