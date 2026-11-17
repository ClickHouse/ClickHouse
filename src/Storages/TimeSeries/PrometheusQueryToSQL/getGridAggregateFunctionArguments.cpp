#include <Storages/TimeSeries/PrometheusQueryToSQL/getGridAggregateFunctionArguments.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Prometheus/stepsInTimeSeriesRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>
#include <base/defines.h>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


namespace DB::PrometheusQueryToSQL
{

ASTs getGridAggregateFunctionSampleArguments(const SQLQueryPiece & range_vector, ConverterContext & context)
{
    chassert(range_vector.type == ResultType::RANGE_VECTOR);

    ASTPtr timestamps;
    ASTPtr values;

    switch (range_vector.store_method)
    {
        case StoreMethod::CONST_SCALAR:
        case StoreMethod::SINGLE_SCALAR:
        {
            /// values: arrayResize([], <count_of_time_steps>, <scalar_value>)
            /// where <scalar_value> is a literal or the `value` column of the single-row subquery.
            ASTPtr value = (range_vector.store_method == StoreMethod::CONST_SCALAR)
                ? timeSeriesScalarToAST(range_vector.scalar_value)
                : make_intrusive<ASTIdentifier>(ColumnNames::Value);

            values = makeASTFunction(
                "arrayResize",
                make_intrusive<ASTLiteral>(Array{}),
                make_intrusive<ASTLiteral>(stepsInTimeSeriesRange(range_vector.start_time, range_vector.end_time, range_vector.step)),
                std::move(value));

            break;
        }

        case StoreMethod::SCALAR_GRID:
        {
            /// values: the `values` column of the scalar grid
            values = make_intrusive<ASTIdentifier>(ColumnNames::Values);
            break;
        }

        case StoreMethod::VECTOR_GRID:
        {
            /// timestamps: (timeSeriesFromGrid(<start_time>, <end_time>, <step>, values) AS samples).1
            /// values:     samples.2
            ASTPtr samples = makeASTFunction(
                "timeSeriesFromGrid",
                timeSeriesTimestampToAST(range_vector.start_time, context.result_timestamp_type),
                timeSeriesTimestampToAST(range_vector.end_time, context.result_timestamp_type),
                timeSeriesDurationToAST(range_vector.step, context.result_timestamp_type),
                make_intrusive<ASTIdentifier>(ColumnNames::Values));
            samples->setAlias(ColumnNames::Samples);
            timestamps = makeASTFunction("tupleElement", std::move(samples), make_intrusive<ASTLiteral>(1));
            values = makeASTFunction(
                "tupleElement", make_intrusive<ASTIdentifier>(ColumnNames::Samples), make_intrusive<ASTLiteral>(2));

            break;
        }

        case StoreMethod::SAMPLES:
        {
            /// The single argument: the `samples` column, an array of tuples (timestamp, value).
            return {make_intrusive<ASTIdentifier>(ColumnNames::Samples)};
        }

        case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
        {
            /// Two arguments: the `samples` column and the `histograms` column, the stored histogram tuples (see StoreMethod).
            return {make_intrusive<ASTIdentifier>(ColumnNames::Samples), make_intrusive<ASTIdentifier>(ColumnNames::Histograms)};
        }

        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// timestamps: the `timestamp` column
            /// values:     the `value` column
            timestamps = make_intrusive<ASTIdentifier>(ColumnNames::Timestamp);
            values = make_intrusive<ASTIdentifier>(ColumnNames::Value);
            break;
        }

        case StoreMethod::EMPTY:
        {
            /// The callers must handle an empty range vector themselves.
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "getGridAggregateFunctionSampleArguments: Expression {} is empty",
                            getPromQLText(range_vector, context));
        }

        case StoreMethod::CONST_STRING:
        case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
        {
            /// Can't get in here: the store method CONST_STRING is incompatible with a range vector, and a grid with histograms is
            /// consumed by the functions over histograms and by finalizeSQL() only, never by a subquery (see selectorRequestsHistograms).
            throwUnexpectedStoreMethod(range_vector, context);
        }
    }

    if (!timestamps)
    {
        /// The values of a scalar are aligned to the grid, so their timestamps are the grid itself:
        /// timestamps: timeSeriesRange(<start_time>, <end_time>, <step>)
        timestamps = makeASTFunction(
            "timeSeriesRange",
            timeSeriesTimestampToAST(range_vector.start_time, context.result_timestamp_type),
            timeSeriesTimestampToAST(range_vector.end_time, context.result_timestamp_type),
            timeSeriesDurationToAST(range_vector.step, context.result_timestamp_type));
    }

    return {std::move(timestamps), std::move(values)};
}


GridAggregateFunctionScalarArgument getGridAggregateFunctionScalarArgument(SQLQueryPiece && scalar, ConverterContext & context)
{
    GridAggregateFunctionScalarArgument scalar_argument;
    switch (scalar.store_method)
    {
        case StoreMethod::CONST_SCALAR:
        {
            /// Keep the literal at Float64: casting it to a Float32 scalar type would round e.g. 1.00000003 to 1.0
            /// and hide a value that is just out of the accepted range.
            scalar_argument.ast = make_intrusive<ASTLiteral>(scalar.scalar_value);
            break;
        }

        case StoreMethod::SINGLE_SCALAR:
        {
            /// A scalar subquery is nullable, but it always has exactly one row here.
            context.subqueries.emplace_back(context.subqueries.size(), std::move(scalar.select_query), SQLSubqueryType::SCALAR);
            scalar_argument.ast = makeASTFunction("assumeNotNull", make_intrusive<ASTIdentifier>(context.subqueries.back().name));
            break;
        }

        case StoreMethod::SCALAR_GRID:
        {
            /// A scalar grid is one row with one Array column, so it is a scalar subquery too.
            scalar_argument.is_constant = false;
            context.subqueries.emplace_back(context.subqueries.size(), std::move(scalar.select_query), SQLSubqueryType::SCALAR);
            scalar_argument.ast = make_intrusive<ASTIdentifier>(context.subqueries.back().name);
            break;
        }

        case StoreMethod::EMPTY:
        {
            /// `ast` stays nullptr: the result of the function that takes this scalar is empty too.
            break;
        }

        case StoreMethod::CONST_STRING:
        case StoreMethod::VECTOR_GRID:
        case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
        case StoreMethod::SAMPLES:
        case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// Can't get in here because these store methods are incompatible with a scalar (the caller checks the argument type).
            throwUnexpectedStoreMethod(scalar, context);
        }
    }
    return scalar_argument;
}

}
