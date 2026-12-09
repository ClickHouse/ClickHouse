#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

struct ConverterContext;

/// The arguments of a `timeSeries*ToGrid` aggregate function, built from the arguments of a PromQL range function.

/// Converts a range vector to the sample arguments, referring to the columns of the range vector's subquery:
/// the expressions for the timestamps and the values (as single values or as arrays),
/// the single expression for the samples as an array of tuples (timestamp, value) for StoreMethod::SAMPLES,
/// or the expressions for the samples and the histograms for StoreMethod::SAMPLES_WITH_HISTOGRAMS.
/// The range vector must not be empty.
ASTs getGridAggregateFunctionSampleArguments(const SQLQueryPiece & range_vector, ConverterContext & context);

/// A scalar argument, which comes after the sample arguments: one value for the whole grid or one value per grid point.
struct GridAggregateFunctionScalarArgument
{
    /// nullptr if the scalar is statically empty.
    ASTPtr ast;

    /// Whether the scalar is the same at every grid point: then `ast` is a number, otherwise an array with one value
    /// per grid point.
    bool is_constant = true;
};

/// Converts a scalar to a scalar argument. A scalar that is not a constant is registered in `context` as a scalar
/// subquery, which takes the query of `scalar`.
GridAggregateFunctionScalarArgument getGridAggregateFunctionScalarArgument(SQLQueryPiece && scalar, ConverterContext & context);

}
