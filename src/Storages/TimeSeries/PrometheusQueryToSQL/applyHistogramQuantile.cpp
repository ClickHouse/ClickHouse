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
#include <limits>


namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}


namespace DB::PrometheusQueryToSQL
{

namespace
{
    /// toFloat64OrNull(timeSeriesExtractTag(group, 'le')): the upper bound of the bucket of a classic histogram which the series of a row
    /// is, NULL if the series has no `le` tag or it doesn't parse.
    ASTPtr makeBucketUpperBound()
    {
        return makeASTFunction("toFloat64OrNull",
            makeASTFunction("timeSeriesExtractTag", make_intrusive<ASTIdentifier>(ColumnNames::Group), make_intrusive<ASTLiteral>("le")));
    }

    /// The quantile `phi` of the classic histogram of a group per grid point, NULL where none of its rows has a value: an aggregate over
    /// the rows of the group, each a bucket whose upper bound `bucket_upper_bound` gives (see makeBucketUpperBound) and whose grid is in
    /// the column `values`.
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
        /// Series without a parsable `le` are excluded by the callers, so the NaN fallback here is just a safety net —
        /// `quantilePrometheusHistogramForEach` treats NaN `le` as "ignore this bucket".
        auto le_array_expr = makeASTFunction(
            "arrayResize",
            makeASTFunction("CAST",
                make_intrusive<ASTLiteral>(Array{}),
                make_intrusive<ASTLiteral>("Array(Float64)")),
            makeASTFunction("length", make_intrusive<ASTIdentifier>(values)),
            makeASTFunction("ifNull",
                std::move(bucket_upper_bound), make_intrusive<ASTLiteral>(std::numeric_limits<Float64>::quiet_NaN())));

        auto quantile = makeASTFunction("quantilePrometheusHistogramForEach",
            std::move(le_array_expr),
            make_intrusive<ASTIdentifier>(values));

        return addParametersToAggregateFunction(std::move(quantile), make_intrusive<ASTLiteral>(phi));
    }

    /// The quantiles of the classic histograms of an instant vector without native histograms (StoreMethod::VECTOR_GRID), one row per
    /// classic histogram.
    ASTPtr makeQuantilesOfClassicHistograms(Float64 phi, const String & vector_grid)
    {
        /// SELECT timeSeriesRemoveTag(group, 'le') AS new_group,
        ///        quantilePrometheusHistogramForEach(phi)(
        ///            arrayResize(CAST([] AS Array(Float64)), length(values),
        ///                ifNull(toFloat64OrNull(timeSeriesExtractTag(group, 'le')), nan)),
        ///            values) AS values
        /// FROM <vector_grid>
        /// WHERE isNotNull(toFloat64OrNull(timeSeriesExtractTag(group, 'le')))
        /// GROUP BY new_group
        ///
        /// The group keeps `__name__`, so that a query selecting multiple `*_bucket` metrics with the same other labels (for example
        /// `{__name__=~"a_bucket|b_bucket"}` or `a_bucket or b_bucket`) keeps each histogram's quantile separate. `__name__` is dropped
        /// afterwards through `dropMetricName`, which preserves PromQL's "function output has no metric name" semantics while still
        /// enforcing the no-duplicate-labelset rule via timeSeriesThrowDuplicateSeriesIf.
        SelectQueryBuilder builder;

        builder.select_list.push_back(makeASTFunction(
            "timeSeriesRemoveTag", make_intrusive<ASTIdentifier>(ColumnNames::Group), make_intrusive<ASTLiteral>("le")));
        builder.select_list.back()->setAlias(ColumnNames::NewGroup);

        builder.select_list.push_back(makeClassicQuantile(phi, makeBucketUpperBound(), ColumnNames::Values));
        builder.select_list.back()->setAlias(ColumnNames::Values);

        builder.from_table = vector_grid;

        /// Prometheus silently drops input series whose `le` label is missing or cannot be parsed as a float, so for example a pure
        /// non-histogram input produces an empty result. This filter applies before the out-of-range phi short-circuit above: even
        /// for an out-of-range phi only series with a parsable `le` produce output.
        builder.where = makeASTFunction("isNotNull", makeBucketUpperBound());

        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        return builder.getSelectQuery();
    }

    /// The quantiles of the classic and the native histograms of an instant vector with native histograms
    /// (StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS) on a grid of `num_steps` points, one row per classic histogram or series with native
    /// histograms.
    ASTPtr makeQuantilesOfClassicAndNativeHistograms(Float64 phi, const String & vector_grid, size_t num_steps, ConverterContext & context)
    {
        /// The `le` bound and the native quantiles of a row, then a row per kind of its histograms: its float samples with a parsable `le`
        /// are a bucket of the classic histogram of the group without `le`, its native histograms belong to the group itself, `le`
        /// included. The native quantiles are computed before the rows are expanded and grouped, which then carry floats, not histograms.
        /// A row gets the grid of its kind and an empty array for the other; a kind without samples has an empty array (see
        /// StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS).
        /// SELECT toFloat64OrNull(timeSeriesExtractTag(group, 'le')) AS bucket_upper_bound,
        ///        timeSeriesHistogramQuantile(phi, histograms) AS native_quantiles,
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

            builder.select_list.push_back(makeASTFunction(
                "timeSeriesHistogramQuantile", make_intrusive<ASTLiteral>(phi), make_intrusive<ASTIdentifier>(ColumnNames::Histograms)));
            builder.select_list.back()->setAlias(ColumnNames::NativeQuantiles);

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
                makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::NativeQuantiles)),
                group_with_values(make_intrusive<ASTIdentifier>(ColumnNames::Group), no_values(),
                    make_intrusive<ASTIdentifier>(ColumnNames::NativeQuantiles)),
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

        /// Then the quantiles of the classic histograms, and both kinds per group; the empty array of the other kind in a row adds nothing
        /// to an aggregate. Prometheus evaluates neither a classic nor a native histogram of one group at a step with both, which gets
        /// NULL. The aggregate of a group without rows of a kind is an empty array, which `arrayResize` turns into NULLs.
        /// SELECT new_group,
        ///        arrayMap((c, h) -> if(isNull(c), h, if(isNull(h), c, NULL)),
        ///                 arrayResize(quantilePrometheusHistogramForEach(phi)(..., classic_values), <steps>),
        ///                 arrayResize(anyForEach(native_values), <steps>)) AS values
        /// FROM <groups_query>
        /// GROUP BY new_group
        SelectQueryBuilder builder;

        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        const auto resize_to_grid = [num_steps](ASTPtr values)
        {
            return makeASTFunction("arrayResize", std::move(values), make_intrusive<ASTLiteral>(num_steps));
        };

        auto classic_quantiles = resize_to_grid(
            makeClassicQuantile(phi, make_intrusive<ASTIdentifier>(ColumnNames::BucketUpperBound), ColumnNames::ClassicValues));
        auto native_quantiles = resize_to_grid(makeASTFunction("anyForEach", make_intrusive<ASTIdentifier>(ColumnNames::NativeValues)));

        builder.select_list.push_back(makeASTFunction("arrayMap",
            makeASTLambda({"c", "h"},
                makeASTFunction("if",
                    makeASTFunction("isNull", make_intrusive<ASTIdentifier>("c")),
                    make_intrusive<ASTIdentifier>("h"),
                    makeASTFunction("if",
                        makeASTFunction("isNull", make_intrusive<ASTIdentifier>("h")),
                        make_intrusive<ASTIdentifier>("c"),
                        make_intrusive<ASTLiteral>(Field{} /* NULL */)))),
            std::move(classic_quantiles),
            std::move(native_quantiles)));
        builder.select_list.back()->setAlias(ColumnNames::Values);

        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(groups_query), SQLSubqueryType::TABLE});
        builder.from_table = context.subqueries.back().name;

        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        return builder.getSelectQuery();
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

    auto & phi_arg = arguments[0];
    auto & expression = arguments[1];

    if (phi_arg.store_method != StoreMethod::CONST_SCALAR)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "{} currently requires a constant phi parameter", function_node->getTypeAndName());
    }

    /// An empty argument has no time grid for the conversion below, and the result is empty for it anyway.
    if (expression.store_method == StoreMethod::EMPTY)
        return SQLQueryPiece{function_node, function_node->result_type, StoreMethod::EMPTY};

    /// The argument has native histograms if it comes with them (see selectorRequestsHistograms); toVectorGrid takes only the other
    /// store methods.
    const bool with_histograms = (expression.store_method == StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS);
    if (!with_histograms)
        expression = toVectorGrid(std::move(expression), context);

    const Float64 phi = phi_arg.scalar_value;

    /// Step 1: the quantiles, one row per histogram, whose group keeps `__name__`.
    context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(expression.select_query), SQLSubqueryType::TABLE});
    const String vector_grid = context.subqueries.back().name;
    const size_t num_steps = stepsInTimeSeriesRange(expression.start_time, expression.end_time, expression.step);
    ASTPtr aggregation_query = with_histograms ? makeQuantilesOfClassicAndNativeHistograms(phi, vector_grid, num_steps, context)
                                               : makeQuantilesOfClassicHistograms(phi, vector_grid);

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
