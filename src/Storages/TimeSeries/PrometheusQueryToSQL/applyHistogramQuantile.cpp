#include <Storages/TimeSeries/PrometheusQueryToSQL/applyHistogramQuantile.h>

#include <Common/Exception.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Prometheus/stepsInTimeSeriesRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/dropMetricName.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/toVectorGrid.h>

#include <cmath>
#include <functional>
#include <limits>


namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}


namespace DB::PrometheusQueryToSQL
{

namespace
{
    /// What `histogram_quantile` or `histogram_fraction` with its scalar arguments computes from the histograms of an instant vector:
    /// a value per histogram and grid point.
    struct HistogramFunction
    {
        /// The values of the classic histogram of a group per grid point, NULL where none of its rows has a value: an aggregate over
        /// the rows of the group, each a bucket whose upper bound `bucket_upper_bound` gives (see makeBucketUpperBound) and whose grid
        /// is in the column `values`.
        std::function<ASTPtr(ASTPtr bucket_upper_bound, const String & values)> make_classic_values;

        /// The values of the native histograms of a row per grid point, NULL where it has none, from its column `histograms`.
        std::function<ASTPtr()> make_native_values;

        /// The name of the column with the result of `make_native_values`.
        const char * native_values_column;
    };

    /// toFloat64OrNull(timeSeriesExtractTag(group, 'le')): the upper bound of the bucket of a classic histogram which the series of a row
    /// is, NULL if the series has no `le` tag or it doesn't parse.
    ASTPtr makeBucketUpperBound()
    {
        return makeASTFunction("toFloat64OrNull",
            makeASTFunction("timeSeriesExtractTag", make_intrusive<ASTIdentifier>(ColumnNames::Group), make_intrusive<ASTLiteral>("le")));
    }

    /// arrayResize(CAST([] AS Array(Float64)), length(<values>), ifNull(<bucket_upper_bound>, nan)): the upper bound of the bucket of a
    /// row once per grid point, the argument of a `-ForEach` aggregate next to the column `values`.
    ASTPtr makeBucketUpperBoundPerStep(ASTPtr bucket_upper_bound, const String & values)
    {
        /// Series without a parsable `le` are excluded by the callers, so the NaN fallback here is just a safety net: the aggregates
        /// ignore a bucket whose `le` is NaN.
        return makeASTFunction(
            "arrayResize",
            makeASTFunction("CAST",
                make_intrusive<ASTLiteral>(Array{}),
                make_intrusive<ASTLiteral>("Array(Float64)")),
            makeASTFunction("length", make_intrusive<ASTIdentifier>(values)),
            makeASTFunction("ifNull",
                std::move(bucket_upper_bound), make_intrusive<ASTLiteral>(std::numeric_limits<Float64>::quiet_NaN())));
    }

    /// The quantile `phi` of the classic histogram of a group per grid point (see HistogramFunction::make_classic_values).
    ASTPtr makeClassicQuantile(Float64 phi, ASTPtr bucket_upper_bound, const String & values)
    {
        /// PromQL `histogram_quantile` has constant out-of-range semantics:
        ///   phi < 0  -> -Inf for every time step
        ///   phi > 1  -> +Inf for every time step
        ///   phi NaN  -> NaN for every time step
        /// These short-circuits happen before looking at the histogram, so instead of calling quantilePrometheusHistogramForEach we emit
        /// a constant-valued array aligned to the time grid (preserving NULL at positions where no input existed).
        if (std::isnan(phi) || phi < 0.0 || phi > 1.0)
        {
            Float64 out_of_range_value = std::numeric_limits<Float64>::quiet_NaN();
            if (phi < 0.0)
                out_of_range_value = -std::numeric_limits<Float64>::infinity();
            else if (phi > 1.0)
                out_of_range_value = std::numeric_limits<Float64>::infinity();

            /// arrayMap(x -> if(isNotNull(x), <constant>, NULL), anyForEach(values))
            /// anyForEach produces one array per group aligned to the time grid, with NULL at positions where no input series had data.
            /// arrayMap then replaces every non-NULL position with the constant and keeps NULLs as-is.
            auto any_values = makeASTFunction("anyForEach", make_intrusive<ASTIdentifier>(values));

            return makeASTFunction(
                "arrayMap",
                makeASTFunction(
                    "lambda",
                    makeASTFunction("tuple", make_intrusive<ASTIdentifier>("x")),
                    makeASTFunction("if",
                        makeASTFunction("isNotNull", make_intrusive<ASTIdentifier>("x")),
                        make_intrusive<ASTLiteral>(out_of_range_value),
                        make_intrusive<ASTLiteral>(Field{} /* NULL */))),
                std::move(any_values));
        }

        /// quantilePrometheusHistogramForEach(phi)(le_array, values)
        ///
        /// le_array is constructed for each row as an array of the same length as values, filled with the extracted `le` tag value.
        auto quantile = makeASTFunction("quantilePrometheusHistogramForEach",
            makeBucketUpperBoundPerStep(std::move(bucket_upper_bound), values),
            make_intrusive<ASTIdentifier>(values));

        return addParametersToAggregateFunction(std::move(quantile), make_intrusive<ASTLiteral>(phi));
    }

    /// The values of `function` for the classic histograms of an instant vector without native histograms (StoreMethod::VECTOR_GRID),
    /// one row per classic histogram.
    ASTPtr makeValuesOfClassicHistograms(const HistogramFunction & function, const String & vector_grid)
    {
        /// SELECT timeSeriesRemoveTag(group, 'le') AS new_group,
        ///        <classic values>, e.g. quantilePrometheusHistogramForEach(phi)(
        ///            arrayResize(CAST([] AS Array(Float64)), length(values),
        ///                ifNull(toFloat64OrNull(timeSeriesExtractTag(group, 'le')), nan)),
        ///            values) AS values
        /// FROM <vector_grid>
        /// WHERE isNotNull(toFloat64OrNull(timeSeriesExtractTag(group, 'le')))
        /// GROUP BY new_group
        ///
        /// The group keeps `__name__`, so that a query selecting multiple `*_bucket` metrics with the same other labels (for example
        /// `{__name__=~"a_bucket|b_bucket"}` or `a_bucket or b_bucket`) keeps each histogram's value separate. `__name__` is dropped
        /// afterwards through `dropMetricName`, which preserves PromQL's "function output has no metric name" semantics while still
        /// enforcing the no-duplicate-labelset rule via timeSeriesThrowDuplicateSeriesIf.
        SelectQueryBuilder builder;

        builder.select_list.push_back(makeASTFunction(
            "timeSeriesRemoveTag", make_intrusive<ASTIdentifier>(ColumnNames::Group), make_intrusive<ASTLiteral>("le")));
        builder.select_list.back()->setAlias(ColumnNames::NewGroup);

        builder.select_list.push_back(function.make_classic_values(makeBucketUpperBound(), ColumnNames::Values));
        builder.select_list.back()->setAlias(ColumnNames::Values);

        builder.from_table = vector_grid;

        /// Prometheus silently drops input series whose `le` label is missing or cannot be parsed as a float, so for example a pure
        /// non-histogram input produces an empty result. This filter applies before the out-of-range phi short-circuit of the
        /// quantile: even for an out-of-range phi only series with a parsable `le` produce output.
        builder.where = makeASTFunction("isNotNull", makeBucketUpperBound());

        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        return builder.getSelectQuery();
    }

    /// The values of `function` for the classic and the native histograms of an instant vector with native histograms
    /// (StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS) on a grid of `num_steps` points, one row per classic histogram or series with native
    /// histograms.
    ASTPtr makeValuesOfClassicAndNativeHistograms(
        const HistogramFunction & function, const String & vector_grid, size_t num_steps, ConverterContext & context)
    {
        /// The `le` bound and the native values of a row, then a row per kind of its histograms: its float samples with a parsable `le`
        /// are a bucket of the classic histogram of the group without `le`, its native histograms belong to the group itself, `le`
        /// included. The native values are computed before the rows are expanded and grouped, which then carry floats, not histograms.
        /// A row gets the grid of its kind and an empty array for the other; a kind without samples has an empty array (see
        /// StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS).
        /// SELECT toFloat64OrNull(timeSeriesExtractTag(group, 'le')) AS bucket_upper_bound,
        ///        <native values>, e.g. timeSeriesHistogramQuantile(phi, histograms) AS native_quantiles,
        ///        tupleElement(arrayJoin(arrayConcat(
        ///            if(isNotNull(bucket_upper_bound) AND notEmpty(values), [(timeSeriesRemoveTag(group, 'le'), values, [])], []),
        ///            if(notEmpty(native_quantiles), [(group, [], native_quantiles)], []))) AS group_and_values, 1) AS new_group,
        ///        tupleElement(group_and_values, 2) AS classic_values,
        ///        tupleElement(group_and_values, 3) AS native_values
        /// FROM <vector_grid>
        ASTPtr groups_query;
        {
            SelectQueryBuilder builder;

            builder.select_list.push_back(makeBucketUpperBound());
            builder.select_list.back()->setAlias(ColumnNames::BucketUpperBound);

            builder.select_list.push_back(function.make_native_values());
            builder.select_list.back()->setAlias(function.native_values_column);

            const auto group_with_values = [](ASTPtr group, ASTPtr classic_values, ASTPtr native_values)
            {
                return makeASTFunction("array",
                    makeASTFunction("tuple", std::move(group), std::move(classic_values), std::move(native_values)));
            };
            const auto no_values = []
            {
                return makeASTFunction("CAST", make_intrusive<ASTLiteral>(Array{}), make_intrusive<ASTLiteral>("Array(Nullable(Float64))"));
            };

            auto group_without_le = makeASTFunction(
                "timeSeriesRemoveTag", make_intrusive<ASTIdentifier>(ColumnNames::Group), make_intrusive<ASTLiteral>("le"));
            auto classic_group = makeASTFunction("if",
                makeASTFunction("and",
                    makeASTFunction("isNotNull", make_intrusive<ASTIdentifier>(ColumnNames::BucketUpperBound)),
                    makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::Values))),
                group_with_values(std::move(group_without_le), make_intrusive<ASTIdentifier>(ColumnNames::Values), no_values()),
                make_intrusive<ASTLiteral>(Array{}));

            auto native_group = makeASTFunction("if",
                makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(function.native_values_column)),
                group_with_values(make_intrusive<ASTIdentifier>(ColumnNames::Group), no_values(),
                    make_intrusive<ASTIdentifier>(function.native_values_column)),
                make_intrusive<ASTLiteral>(Array{}));

            auto array_join = makeASTFunction("arrayJoin",
                makeASTFunction("arrayConcat", std::move(classic_group), std::move(native_group)));
            array_join->setAlias(ColumnNames::GroupAndValues);

            builder.select_list.push_back(makeASTFunction("tupleElement", std::move(array_join), make_intrusive<ASTLiteral>(1u)));
            builder.select_list.back()->setAlias(ColumnNames::NewGroup);

            builder.select_list.push_back(makeASTFunction(
                "tupleElement", make_intrusive<ASTIdentifier>(ColumnNames::GroupAndValues), make_intrusive<ASTLiteral>(2u)));
            builder.select_list.back()->setAlias(ColumnNames::ClassicValues);

            builder.select_list.push_back(makeASTFunction(
                "tupleElement", make_intrusive<ASTIdentifier>(ColumnNames::GroupAndValues), make_intrusive<ASTLiteral>(3u)));
            builder.select_list.back()->setAlias(ColumnNames::NativeValues);

            builder.from_table = vector_grid;

            groups_query = builder.getSelectQuery();
        }

        /// Then the values of the classic histograms, and both kinds per group; the empty array of the other kind in a row adds nothing
        /// to an aggregate. Prometheus evaluates neither a classic nor a native histogram of one group at a step with both, which gets
        /// NULL. The aggregate of a group without rows of a kind is an empty array, which `arrayResize` turns into NULLs.
        /// SELECT new_group,
        ///        arrayMap((c, h) -> if(isNull(c), h, if(isNull(h), c, NULL)),
        ///                 arrayResize(<classic values of classic_values>, <steps>),
        ///                 arrayResize(anyForEach(native_values), <steps>)) AS values
        /// FROM <groups_query>
        /// GROUP BY new_group
        SelectQueryBuilder builder;

        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        const auto resize_to_grid = [num_steps](ASTPtr values)
        {
            return makeASTFunction("arrayResize", std::move(values), make_intrusive<ASTLiteral>(num_steps));
        };

        auto classic_values = resize_to_grid(
            function.make_classic_values(make_intrusive<ASTIdentifier>(ColumnNames::BucketUpperBound), ColumnNames::ClassicValues));
        auto native_values = resize_to_grid(makeASTFunction("anyForEach", make_intrusive<ASTIdentifier>(ColumnNames::NativeValues)));

        builder.select_list.push_back(makeASTFunction("arrayMap",
            makeASTLambda({"c", "h"},
                makeASTFunction("if",
                    makeASTFunction("isNull", make_intrusive<ASTIdentifier>("c")),
                    make_intrusive<ASTIdentifier>("h"),
                    makeASTFunction("if",
                        makeASTFunction("isNull", make_intrusive<ASTIdentifier>("h")),
                        make_intrusive<ASTIdentifier>("c"),
                        make_intrusive<ASTLiteral>(Field{} /* NULL */)))),
            std::move(classic_values),
            std::move(native_values)));
        builder.select_list.back()->setAlias(ColumnNames::Values);

        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(groups_query), SQLSubqueryType::TABLE});
        builder.from_table = context.subqueries.back().name;

        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        return builder.getSelectQuery();
    }

    /// The fraction of the observations between `lower` and `upper` of the classic histogram of a group per grid point (see
    /// HistogramFunction::make_classic_values).
    ASTPtr makeClassicFraction(Float64 lower, Float64 upper, ASTPtr bucket_upper_bound, const String & values)
    {
        /// timeSeriesClassicHistogramFractionForEach(lower, upper)(le_array, values), le_array as for the quantile.
        auto fraction = makeASTFunction("timeSeriesClassicHistogramFractionForEach",
            makeBucketUpperBoundPerStep(std::move(bucket_upper_bound), values),
            make_intrusive<ASTIdentifier>(values));

        return addParametersToAggregateFunction(
            std::move(fraction), make_intrusive<ASTLiteral>(lower), make_intrusive<ASTLiteral>(upper));
    }

    /// Applies `function` to `expression`, the instant vector argument of `function_node`.
    SQLQueryPiece applyHistogramFunction(
        const PrometheusQueryTree::Function * function_node,
        SQLQueryPiece && expression,
        const HistogramFunction & function,
        ConverterContext & context)
    {
        /// An empty argument has no time grid for the conversion below, and the result is empty for it anyway.
        if (expression.store_method == StoreMethod::EMPTY)
            return SQLQueryPiece{function_node, function_node->result_type, StoreMethod::EMPTY};

        /// The argument has native histograms if it comes with them (see selectorRequestsHistograms); toVectorGrid takes only the other
        /// store methods.
        const bool with_histograms = (expression.store_method == StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS);
        if (!with_histograms)
            expression = toVectorGrid(std::move(expression), context);

        /// Step 1: the values of the function, one row per histogram, whose group keeps `__name__`.
        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(expression.select_query), SQLSubqueryType::TABLE});
        const String vector_grid = context.subqueries.back().name;
        const size_t num_steps = stepsInTimeSeriesRange(expression.start_time, expression.end_time, expression.step);
        ASTPtr aggregation_query = with_histograms ? makeValuesOfClassicAndNativeHistograms(function, vector_grid, num_steps, context)
                                                   : makeValuesOfClassicHistograms(function, vector_grid);

        /// Step 2: Rename new_group -> group.
        ASTPtr column_renaming_query;
        {
            SelectQueryBuilder builder;

            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));
            builder.select_list.back()->setAlias(ColumnNames::Group);

            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));

            context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(aggregation_query), SQLSubqueryType::TABLE});
            builder.from_table = context.subqueries.back().name;

            column_renaming_query = builder.getSelectQuery();
        }

        SQLQueryPiece res{function_node, function_node->result_type, StoreMethod::VECTOR_GRID};
        res.select_query = std::move(column_renaming_query);
        res.start_time = expression.start_time;
        res.end_time = expression.end_time;
        res.step = expression.step;
        res.metric_name_count = expression.metric_name_count;

        /// Drop `__name__` from the result (matching PromQL: function outputs have no
        /// metric name). `dropMetricName` also enforces uniqueness via
        /// `timeSeriesThrowDuplicateSeriesIf`, which is the right behavior if removing
        /// `__name__` would produce two output series with identical labels.
        return dropMetricName(std::move(res), context);
    }
}


bool isHistogramQuantile(std::string_view function_name)
{
    return function_name == "histogram_quantile";
}

SQLQueryPiece applyHistogramQuantile(
    const PrometheusQueryTree::Function * function_node,
    std::vector<SQLQueryPiece> && arguments,
    ConverterContext & context)
{
    checkNumberOfArguments(function_node, arguments, 2);
    checkArgumentType(function_node, arguments, 0, ResultType::SCALAR, context);
    checkArgumentType(function_node, arguments, 1, ResultType::INSTANT_VECTOR, context);

    const auto & phi_arg = arguments[0];

    if (phi_arg.store_method != StoreMethod::CONST_SCALAR)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "{} currently requires a constant phi parameter", function_node->getTypeAndName());
    }

    const Float64 phi = phi_arg.scalar_value;

    const HistogramFunction quantile{
        .make_classic_values = [phi](ASTPtr bucket_upper_bound, const String & values)
        {
            return makeClassicQuantile(phi, std::move(bucket_upper_bound), values);
        },
        .make_native_values = [phi]
        {
            return makeASTFunction(
                "timeSeriesHistogramQuantile", make_intrusive<ASTLiteral>(phi), make_intrusive<ASTIdentifier>(ColumnNames::Histograms));
        },
        .native_values_column = ColumnNames::NativeQuantiles,
    };

    return applyHistogramFunction(function_node, std::move(arguments[1]), quantile, context);
}


bool isHistogramFraction(std::string_view function_name)
{
    return function_name == "histogram_fraction";
}

SQLQueryPiece applyHistogramFraction(
    const PrometheusQueryTree::Function * function_node,
    std::vector<SQLQueryPiece> && arguments,
    ConverterContext & context)
{
    checkNumberOfArguments(function_node, arguments, 3);
    checkArgumentType(function_node, arguments, 0, ResultType::SCALAR, context);
    checkArgumentType(function_node, arguments, 1, ResultType::SCALAR, context);
    checkArgumentType(function_node, arguments, 2, ResultType::INSTANT_VECTOR, context);

    const auto & lower_arg = arguments[0];
    const auto & upper_arg = arguments[1];

    if ((lower_arg.store_method != StoreMethod::CONST_SCALAR) || (upper_arg.store_method != StoreMethod::CONST_SCALAR))
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "{} currently requires constant lower and upper parameters", function_node->getTypeAndName());
    }

    const Float64 lower = lower_arg.scalar_value;
    const Float64 upper = upper_arg.scalar_value;

    const HistogramFunction fraction{
        .make_classic_values = [lower, upper](ASTPtr bucket_upper_bound, const String & values)
        {
            return makeClassicFraction(lower, upper, std::move(bucket_upper_bound), values);
        },
        .make_native_values = [lower, upper]
        {
            return makeASTFunction(
                "timeSeriesHistogramFraction",
                make_intrusive<ASTLiteral>(lower),
                make_intrusive<ASTLiteral>(upper),
                make_intrusive<ASTIdentifier>(ColumnNames::Histograms));
        },
        .native_values_column = ColumnNames::NativeFractions,
    };

    return applyHistogramFunction(function_node, std::move(arguments[2]), fraction, context);
}

}
