#pragma once

#include <Core/Field.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>


namespace DB::PrometheusQueryToSQL
{
struct ConverterContext;

/// Represents how data is stored in a SQLQueryPiece.
enum class StoreMethod
{
    /// No data.
    /// Can be used with any types.
    EMPTY,

    /// A const scalar value stored in `SQLQueryPiece::scalar_value`.
    /// CONST_SCALAR is produced by a float literal or a constant expression in a prometheus query.
    /// Can be used with types ResultType::SCALAR, ResultType::INSTANT_VECTOR, ResultType::RANGE_VECTOR.
    CONST_SCALAR,

    /// A const string value stored in `SQLQueryPiece::string_value`.
    /// CONST_STRING is produced by a string literal in a prometheus query.
    /// Can be used only with type ResultType::STRING.
    CONST_STRING,

    /// A single scalar is stored in one row and one column named `value` (Float64).
    /// Can be used with types ResultType::SCALAR, ResultType::INSTANT_VECTOR, ResultType::RANGE_VECTOR.
    SINGLE_SCALAR,

    /// Data are stored in one row and one column named `values` (Array(Float64)).
    /// The values are aligned to the time grid, and there is a value at every point of the grid (NaN is a value too).
    /// A grid with missing values must be stored as VECTOR_GRID, SCALAR_GRID is never nullable.
    /// SCALAR_GRID is produced by functions returning a scalar, for example scalar().
    /// Can be used with types ResultType::SCALAR, ResultType::INSTANT_VECTOR, ResultType::RANGE_VECTOR.
    SCALAR_GRID,

    /// Data are stored in two columns:
    /// - `group` (UInt64),
    /// - `values` (Array(Nullable(Float64))).
    /// Values of each row are aligned to the time grid. Each value of `group` can appear only once in the output.
    /// VECTOR_GRID is produced by functions like last_over_time() or rate() in a prometheus query.
    /// Can be used with types ResultType::INSTANT_VECTOR, ResultType::RANGE_VECTOR.
    VECTOR_GRID,

    /// A VECTOR_GRID (`group`, `values`) with a third column `histograms` (Array(Nullable(Tuple(is_float Bool, ...)))): per grid
    /// point a float histogram (see TimeSeriesHistogramsColumns::getHistogramGridType), or NULL. One kind at most is present per grid
    /// point. The aggregate function writes a winning stale histogram as NULL, as a stale float value becomes NULL (see
    /// fromSelector.cpp). An empty array means its kind is present at no grid point and stays empty under `offset` and `@`; a non-empty
    /// one has one element per grid point, for `histograms` at least one of them not NULL (`values` of a range function can have NULLs
    /// only). The generated SQL tests the emptiness of `histograms`, counts the samples per step (see
    /// getOneArgumentAggregationTransform) and reads the elements of the histograms (see applyNativeHistogramFunction), or passes them on
    /// as they are (see finalizeSQL.cpp).
    /// Produced by an instant selector, by a range function with the histogram form (`rate` and others, see
    /// isFunctionOverRangeWithHistograms) and by `sum` and `avg`, when the consumers handle histograms (see
    /// selectorRequestsHistograms); consumed by `histogram_count`, `histogram_sum` and `histogram_avg`, by `histogram_quantile` and
    /// `histogram_fraction`, by the aggregation operators and by finalizeSQL() at the root.
    /// Can be used with ResultType::INSTANT_VECTOR, and with RANGE_VECTOR at the root.
    VECTOR_GRID_WITH_HISTOGRAMS,

    /// The two store methods below hold the samples read from the TimeSeries table by a selector, not aligned to the time grid.
    /// The layout follows the samples table of the TimeSeries table (see fromRangeSelector()).
    /// The samples keep the types they have in the table because raw data can be big: the aggregate functions accept
    /// any of these types, and the result is converted to `ConverterContext::result_timestamp_type` and Float64 later.
    /// A `group` can appear in multiple rows: the aggregate functions consuming the samples merge the rows of a group.
    /// Both can be used only with type ResultType::RANGE_VECTOR.

    /// Data are stored in two columns:
    /// - `group` (UInt64),
    /// - `samples` (Array(Tuple(timestamp, value)): the samples of a time series sorted by timestamp, where `timestamp` has
    ///   the type of the timestamps in the TimeSeries table and `value` has the type of the values in the table (Float64 or Float32)).
    /// A row usually holds one time bucket of the samples table.
    /// SAMPLES is produced by selectors over a table storing buckets of samples.
    SAMPLES,

    /// SAMPLES with the native histogram samples of the same rows in a third column:
    /// - `histograms` (Array(Tuple(timestamp, is_float, ..., custom_values)): the histogram samples of the time series sorted by timestamp,
    ///   the tuples of the `histograms` column of the TimeSeries table (see TimeSeriesHistogramsColumns), `timestamp` of the same type
    ///   as in `samples`).
    /// SAMPLES_WITH_HISTOGRAMS is produced by selectors over a table storing native histograms (a table of a version not before
    /// TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS) when the consumers of the selector handle histograms (see
    /// selectorRequestsHistograms): `last_over_time` of an instant selector or a range function with the histogram form, producing
    /// VECTOR_GRID_WITH_HISTOGRAMS, or finalizeSQL() at the root of a range selector.
    /// Both histogram store methods are transitional: they mark the pieces carrying histograms while only some consumers handle
    /// them and while reading the `histograms` column of a float-only series isn't free. Once neither holds, every selector of
    /// such a table returns both columns, VECTOR_GRID carries them, and these two values go away.
    SAMPLES_WITH_HISTOGRAMS,

    /// Data are stored in three columns, one sample per row:
    /// - `group` (UInt64),
    /// - `timestamp` and `value` (the same types as the elements of `samples` in SAMPLES).
    /// TIMESTAMP_AND_VALUE is produced by selectors over a table storing one sample per row
    /// (a table of a version before TimeSeriesVersion::MIN_WITH_BUCKETED_SAMPLES).
    TIMESTAMP_AND_VALUE,
};


/// How many distinct metric names, i.e. values of the tag `__name__`, the series of an `SQLQueryPiece` have.
enum class MetricNameCount
{
    /// The series have no metric name: an operator or a function dropped it, or the piece is a scalar.
    ZERO,

    /// Every series has the same metric name, so dropping it cannot make two series equal:
    /// `dropMetricName` then skips the check for duplicate series.
    ONE,

    /// The series can have different metric names.
    UNKNOWN,
};

/// Represents a part of a prometheus query prepared to execute as an SQL query.
/// To execute a prometheus query we build such SQLQueryPieces for the nodes
/// of the corresponding PrometheusQueryTree, we get an SQLQueryPiece for the root node,
/// and then we convert it to SQL by calling the function finalizeSQL().
struct SQLQueryPiece
{
    SQLQueryPiece(const Node * node_, ResultType type_, StoreMethod store_method_)
        : node(node_), type(type_), store_method(store_method_)
    {
        switch (store_method_)
        {
            case StoreMethod::EMPTY:
            case StoreMethod::CONST_SCALAR:
            case StoreMethod::CONST_STRING:
            case StoreMethod::SINGLE_SCALAR:
            case StoreMethod::SCALAR_GRID:
                metric_name_count = MetricNameCount::ZERO;
                break;
            case StoreMethod::SAMPLES:
            case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
            case StoreMethod::TIMESTAMP_AND_VALUE:
            case StoreMethod::VECTOR_GRID:
            case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
                metric_name_count = MetricNameCount::UNKNOWN;
                break;
        }
    }

    const Node * node = nullptr;
    ResultType type = ResultType::SCALAR;
    StoreMethod store_method = StoreMethod::EMPTY;

    /// How many distinct metric names `__name__` the series have.
    MetricNameCount metric_name_count = MetricNameCount::UNKNOWN;

    /// `start_time`, `end_time`, `step` are used only if `store_method` is one of
    /// [CONST_SCALAR, CONST_STRING, SCALAR_GRID, VECTOR_GRID, VECTOR_GRID_WITH_HISTOGRAMS].
    /// They use the scale `ConverterContext::result_timestamp_scale`.
    /// If `store_method` is CONST_STRING then `start_time` is always equal to `end_time`.
    /// If `store_method` is SAMPLES, SAMPLES_WITH_HISTOGRAMS or TIMESTAMP_AND_VALUE then these fields are not used.
    TimestampType start_time = {};
    TimestampType end_time = {};
    DurationType step = {};

    /// `scalar_value` is used only if `store_method` is CONST_SCALAR.
    ScalarType scalar_value = {};

    /// `string_value` is used only if `store_method` is CONST_STRING.
    String string_value;

    /// `select_query` is used only if `store_method` is one of [SINGLE_SCALAR, SCALAR_GRID, VECTOR_GRID, VECTOR_GRID_WITH_HISTOGRAMS,
    /// SAMPLES, SAMPLES_WITH_HISTOGRAMS, TIMESTAMP_AND_VALUE].
    /// If `store_method` is SINGLE_SCALAR then the SELECT query outputs one column `value` (Float64) with a single row.
    /// If `store_method` is SCALAR_GRID then the SELECT query outputs one column `values` (Array(Float64)) with a single row.
    /// If `store_method` is VECTOR_GRID then the SELECT query outputs two columns `group` (UInt64), `values` (Array(Nullable(Float64)));
    /// VECTOR_GRID_WITH_HISTOGRAMS adds the column `histograms`.
    /// If `store_method` is SAMPLES then the SELECT query outputs two columns `group` (UInt64), `samples`; SAMPLES_WITH_HISTOGRAMS adds `histograms`.
    /// If `store_method` is TIMESTAMP_AND_VALUE then the SELECT query outputs three columns `group` (UInt64), `timestamp`, `value`
    /// (see the comments for these store methods for the types of the columns).
    /// If `store_method` is CONST_SCALAR or CONST_STRING then the SELECT query is not used.
    ASTPtr select_query;
};

String getPromQLText(const SQLQueryPiece & query_piece, const ConverterContext & context);

/// Called when the store method can't be handled because it's incompatible with the type of `query_piece`.
[[noreturn]] void throwUnexpectedStoreMethod(const SQLQueryPiece & query_piece, const ConverterContext & context);

}
