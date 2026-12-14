#include <Storages/TimeSeries/PrometheusQueryToSQL/fromSelector.h>

#include <Core/TimeSeries/PrometheusStaleMarker.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionOverRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFusedAggregationBinaryOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyHistogramQuantile.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyNativeHistogramFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOneArgumentAggregationOperator.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>
#include <base/defines.h>

#include <algorithm>


namespace DB::PrometheusQueryToSQL
{

namespace
{
    ASTPtr isStaleMarker(ASTPtr value)
    {
        return makeASTFunction(
            "equals",
            makeASTFunction("reinterpretAsUInt64", std::move(value)),
            make_intrusive<ASTLiteral>(PROMETHEUS_STALE_MARKER_BITS));
    }

    bool consumersHandleHistograms(const Node * node, const ConverterContext & context);

    /// Whether the aggregation operator `aggregation` and its consumers up to the root handle the native histograms of its argument.
    bool aggregationHandlesHistograms(const PrometheusQueryTree::AggregationOperator * aggregation, const ConverterContext & context)
    {
        switch (getHistogramsInAggregation(aggregation->operator_name))
        {
            /// The aggregated histograms go to the consumers of the operator.
            case HistogramsInAggregation::Aggregated:
                return consumersHandleHistograms(aggregation, context);
            /// The counts are floats.
            case HistogramsInAggregation::Counted:
                return true;
            /// The operator skips the histograms anyway.
            case HistogramsInAggregation::Skipped:
                return false;
        }
        UNREACHABLE();
    }

    /// Whether the consumers of `node` up to the root handle native histogram samples. An `offset` or `@` modifier belongs to the
    /// expression it modifies.
    bool consumersHandleHistograms(const Node * node, const ConverterContext & context)
    {
        const Node * expression = node;
        while (expression->parent && (expression->parent->node_type == NodeType::Offset))
            expression = expression->parent;

        const Node * consumer = expression->parent;
        /// The root returns the histograms in the result (see finalizeSQL.cpp).
        if (!consumer)
            return true;

        if (consumer->node_type == NodeType::Function)
        {
            const auto * function = static_cast<const PrometheusQueryTree::Function *>(consumer);
            const std::string_view function_name = function->function_name;
            /// A function over histograms gives floats, which any consumer handles.
            if (isNativeHistogramFunction(function_name))
                return true;
            /// So does `histogram_quantile`, whose first argument is the level, a scalar.
            if (isHistogramQuantile(function_name))
                return (function->getArguments().size() == 2) && (function->getArguments()[1] == expression);
            /// And `histogram_fraction`, whose first two arguments are the bounds, scalars.
            if (isHistogramFraction(function_name))
                return (function->getArguments().size() == 3) && (function->getArguments()[2] == expression);
            /// A range function with the histogram form passes the histograms it computes on to its own consumers.
            return isFunctionOverRangeWithHistograms(function_name) && consumersHandleHistograms(consumer, context);
        }

        if (consumer->node_type == NodeType::AggregationOperator)
        {
            const auto * aggregation = static_cast<const PrometheusQueryTree::AggregationOperator *>(consumer);
            /// The argument of a fused pair of aggregations is converted once, below the left one, for both (see
            /// applyFusedAggregationBinaryOperator), so it has the histograms if either of them handles them.
            const Node * parent = aggregation->parent;
            if (parent && (parent->node_type == NodeType::BinaryOperator))
            {
                const auto * pair = static_cast<const PrometheusQueryTree::BinaryOperator *>(parent);
                if (canFuseAggregationBinaryOperator(pair, context))
                    return aggregationHandlesHistograms(static_cast<const PrometheusQueryTree::AggregationOperator *>(pair->getLeftArgument()), context)
                        || aggregationHandlesHistograms(static_cast<const PrometheusQueryTree::AggregationOperator *>(pair->getRightArgument()), context);
            }
            return aggregationHandlesHistograms(aggregation, context);
        }

        return false;
    }

    /// Whether the selector `node` reads the native histogram samples of its series next to the float samples
    /// (StoreMethod::SAMPLES_WITH_HISTOGRAMS, then StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS for an instant selector). It does when the
    /// table stores histograms and every consumer on the path from it to the root handles them (see `consumersHandleHistograms`), so that
    /// the histograms are read only where they are evaluated and any other query keeps the plan of a float-only table. The consumer of an
    /// instant selector is its implicit `last_over_time` (see `fromSelector`) and the consumers of that. The other functions evaluate
    /// the float samples only.
    bool selectorRequestsHistograms(const Node * node, const ConverterContext & context)
    {
        const bool is_selector = (node->node_type == NodeType::InstantSelector) || (node->node_type == NodeType::RangeSelector);
        return context.table_has_histograms && is_selector && consumersHandleHistograms(node, context);
    }

    SQLQueryPiece fromRangeSelector(const PrometheusQueryTree::InstantSelector * instant_selector_node,
                                    const Node * node,
                                    bool filter_stale_markers,
                                    ConverterContext & context)
    {
        auto node_range = context.node_range_getter.getEvaluationRange(node);
        if (node_range.empty())
            return SQLQueryPiece{node, ResultType::RANGE_VECTOR, StoreMethod::EMPTY};

        /// The argument `return_columns` of the table function chooses the returned columns. The store method follows the layout of
        /// the samples table, so that the samples are returned as they are stored, without a conversion: the column `samples`
        /// with the samples of one time bucket for a table storing buckets of samples, the columns `timestamp` and `value`
        /// for a table of an earlier version storing one sample per row.
        const bool table_has_bucketed_samples = (context.time_series_version >= TimeSeriesVersion::MIN_WITH_BUCKETED_SAMPLES);
        const bool request_histograms = selectorRequestsHistograms(node, context);
        chassert(!request_histograms || table_has_bucketed_samples);
        const StoreMethod store_method = request_histograms ? StoreMethod::SAMPLES_WITH_HISTOGRAMS
            : table_has_bucketed_samples ? StoreMethod::SAMPLES : StoreMethod::TIMESTAMP_AND_VALUE;
        SQLQueryPiece res{node, ResultType::RANGE_VECTOR, store_method};
        /// A matcher `__name__="m"` with a non-empty name selects the series of one metric.
        const bool single_metric_name = std::ranges::any_of(
            instant_selector_node->matchers,
            [](const PrometheusQueryTree::Matcher & matcher)
            {
                return (matcher.label_name == kMetricName) && (matcher.matcher_type == PrometheusQueryTree::MatcherType::EQ)
                    && !matcher.label_value.empty();
            });
        res.metric_name_count = single_metric_name ? MetricNameCount::ONE : MetricNameCount::UNKNOWN;

        /// SELECT timeSeriesIdToGroup(id) AS group, samples
        /// FROM timeSeriesSelector(<database>, <time_series_table>, <selector>, <min_time>, <max_time>, 'samples')
        /// or
        /// SELECT timeSeriesIdToGroup(id) AS group, timestamp, value
        /// FROM timeSeriesSelector(<database>, <time_series_table>, <selector>, <min_time>, <max_time>, 'timestamp_and_value')
        ///
        /// The PromQL functions evaluate the float samples only, unless the consumers of the selector handle native histograms
        /// (see selectorRequestsHistograms): then a table storing them (version MIN_WITH_NATIVE_HISTOGRAMS or later) is read with
        /// 'samples_and_histograms'. Otherwise it is read with 'samples' too: the table function doesn't read its histograms. For a
        /// range of at least a bucket it also returns the rows with only histogram samples, with empty `samples`: they add no
        /// samples, and `finalizeSQL` drops the series left without any.
        SelectQueryBuilder builder;

        builder.select_list.push_back(makeASTFunction("timeSeriesIdToGroup", make_intrusive<ASTIdentifier>(ColumnNames::ID)));
        builder.select_list.back()->setAlias(ColumnNames::Group);

        /// The samples keep the types they have in the table (see StoreMethod).
        /// Prometheus range selectors omit the dedicated stale-NaN payload while preserving ordinary NaN samples as data.
        if (table_has_bucketed_samples)
        {
            ASTPtr samples = make_intrusive<ASTIdentifier>(ColumnNames::Samples);

            /// arrayFilter(sample -> NOT <sample.2 is a stale marker>, samples) AS samples
            if (filter_stale_markers)
            {
                const String iterator_name = "sample";
                samples = makeASTFunction(
                    "arrayFilter",
                    makeASTFunction(
                        "lambda",
                        makeASTFunction("tuple", make_intrusive<ASTIdentifier>(iterator_name)),
                        makeASTFunction("not", isStaleMarker(makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>(iterator_name), make_intrusive<ASTLiteral>(UInt64{2}))))),
                    std::move(samples));
                samples->setAlias(ColumnNames::Samples);
            }

            builder.select_list.push_back(std::move(samples));

            if (request_histograms)
            {
                ASTPtr histograms = make_intrusive<ASTIdentifier>(ColumnNames::Histograms);

                /// arrayFilter(histogram -> NOT <histogram.sum is a stale marker>, histograms) AS histograms
                /// A stale histogram carries the stale marker in `sum` (see TimeSeriesHistogramsColumns).
                if (filter_stale_markers)
                {
                    const String iterator_name = "histogram";
                    histograms = makeASTFunction(
                        "arrayFilter",
                        makeASTFunction(
                            "lambda",
                            makeASTFunction("tuple", make_intrusive<ASTIdentifier>(iterator_name)),
                            makeASTFunction("not", isStaleMarker(makeASTFunction(
                                "tupleElement",
                                make_intrusive<ASTIdentifier>(iterator_name),
                                make_intrusive<ASTLiteral>(String{TimeSeriesHistogramsColumns::getName(TimeSeriesHistogramsColumn::Sum)}))))),
                        std::move(histograms));
                    histograms->setAlias(ColumnNames::Histograms);
                }

                builder.select_list.push_back(std::move(histograms));
            }
        }
        else
        {
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Timestamp));
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Value));

            /// WHERE NOT <value is a stale marker>
            if (filter_stale_markers)
                builder.where = makeASTFunction("not", isStaleMarker(make_intrusive<ASTIdentifier>(ColumnNames::Value)));
        }

        /// The range is (start_time - window, end_time] at the result scale. The table function converts the bounds to the scale
        /// of the table itself, rounding them towards the inside of the range.
        TimestampType min_time = node_range.start_time - node_range.window + 1;
        TimestampType max_time = node_range.end_time;

        builder.from_table_function = makeASTFunction(
            "timeSeriesSelector",
            make_intrusive<ASTLiteral>(context.time_series_storage_id.getDatabaseName()),
            make_intrusive<ASTLiteral>(context.time_series_storage_id.getTableName()),
            make_intrusive<ASTLiteral>(instant_selector_node->toString(*context.promql_tree)),
            timeSeriesTimestampToAST(min_time, context.result_timestamp_type),
            timeSeriesTimestampToAST(max_time, context.result_timestamp_type),
            make_intrusive<ASTLiteral>(String{request_histograms ? "samples_and_histograms"
                : (table_has_bucketed_samples ? "samples" : "timestamp_and_value")}));

        res.select_query = builder.getSelectQuery();
        return res;
    }

    SQLQueryPiece replaceStaleMarkersWithNulls(SQLQueryPiece && vector_grid, ConverterContext & context)
    {
        const bool with_histograms = (vector_grid.store_method == StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS);
        if ((vector_grid.store_method != StoreMethod::VECTOR_GRID) && !with_histograms)
            return std::move(vector_grid);

        /// Instant selectors must let last_over_time observe the stale marker first.
        /// Once it is selected as the newest sample, turn it into absence before
        /// aggregations, vector matching, scalar(), absent(), or finalization see it.
        /// A stale histogram was already turned into absence by `timeSeriesLastToGrid(samples, histograms)` (see
        /// AggregateFunctionTimeseriesLastToGrid), so `histograms` passes through unchanged.
        SelectQueryBuilder builder;
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

        const String iterator_name = "x";
        ASTPtr is_stale_marker = makeASTFunction(
            "and",
            makeASTFunction("isNotNull", make_intrusive<ASTIdentifier>(iterator_name)),
            isStaleMarker(
                makeASTFunction(
                    "assumeNotNull",
                    make_intrusive<ASTIdentifier>(iterator_name))));

        ASTPtr value = makeASTFunction(
            "if",
            std::move(is_stale_marker),
            make_intrusive<ASTLiteral>(Field{}),
            make_intrusive<ASTIdentifier>(iterator_name));

        auto values = makeASTFunction(
            "arrayMap",
            makeASTFunction(
                "lambda",
                makeASTFunction("tuple", make_intrusive<ASTIdentifier>(iterator_name)),
                std::move(value)),
            make_intrusive<ASTIdentifier>(ColumnNames::Values));
        values->setAlias(ColumnNames::Values);
        builder.select_list.push_back(std::move(values));

        if (with_histograms)
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Histograms));

        context.subqueries.emplace_back(
            context.subqueries.size(),
            std::move(vector_grid.select_query),
            SQLSubqueryType::TABLE);
        builder.from_table = context.subqueries.back().name;

        /// A vector-grid row whose every step is NULL (and, with histograms, has no histogram) represents no series at all.
        /// Drop it here so downstream operators which validate uniqueness by row count
        /// don't mistake a stale series for a duplicate.
        context.subqueries.emplace_back(
            context.subqueries.size(),
            builder.getSelectQuery(),
            SQLSubqueryType::TABLE);

        SelectQueryBuilder filter_builder;
        filter_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
        filter_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));
        if (with_histograms)
            filter_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Histograms));
        filter_builder.from_table = context.subqueries.back().name;

        const String filter_iterator_name = "x";
        filter_builder.where = makeASTFunction(
            "arrayExists",
            makeASTFunction(
                "lambda",
                makeASTFunction("tuple", make_intrusive<ASTIdentifier>(filter_iterator_name)),
                makeASTFunction("isNotNull", make_intrusive<ASTIdentifier>(filter_iterator_name))),
            make_intrusive<ASTIdentifier>(ColumnNames::Values));

        if (with_histograms)
        {
            /// WHERE arrayExists(x -> isNotNull(x), values) OR notEmpty(histograms)
            /// An empty `histograms` array means no histogram at any grid point, a non-empty one has a histogram at some grid point
            /// (see StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS); a float-only series whose values are all stale has `histograms = []`.
            filter_builder.where = makeASTFunction(
                "or",
                std::move(filter_builder.where),
                makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::Histograms)));
        }

        vector_grid.select_query = filter_builder.getSelectQuery();
        return std::move(vector_grid);
    }
}


SQLQueryPiece fromSelector(const PrometheusQueryTree::InstantSelector * instant_selector_node, ConverterContext & context)
{
    auto range_selector = fromRangeSelector(
        instant_selector_node, instant_selector_node, /* filter_stale_markers = */ false, context);
    auto vector_grid = applyFunctionOverRange(
        instant_selector_node, "last_over_time", {std::move(range_selector)}, context);
    return replaceStaleMarkersWithNulls(std::move(vector_grid), context);
}


SQLQueryPiece fromSelectorSampleTimestamps(const PrometheusQueryTree::InstantSelector * instant_selector_node, ConverterContext & context)
{
    auto range_selector = fromRangeSelector(
        instant_selector_node, instant_selector_node, /* filter_stale_markers = */ false, context);

    /// Replaces the value of every sample with its timestamp. Stale markers are kept so that last_over_time() can still
    /// select them and they are turned into absence below, exactly as for a plain instant selector.
    /// `timestamp` isn't a function over histograms (see selectorRequestsHistograms), so the histograms aren't requested.
    /// The new query reads the query of the range selector as a subquery.
    switch (range_selector.store_method)
    {
        case StoreMethod::SAMPLES:
        {
            /// SELECT group,
            ///        arrayMap(sample -> (sample.1, if(<sample.2 is a stale marker>, CAST(sample.2, 'Float64'), CAST(sample.1, 'Float64'))), samples) AS samples
            /// FROM <range_selector>
            context.subqueries.emplace_back(context.subqueries.size(), std::move(range_selector.select_query), SQLSubqueryType::TABLE);

            SelectQueryBuilder builder;
            builder.from_table = context.subqueries.back().name;
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

            const String iterator_name = "sample";
            auto sample_timestamp = [&] { return makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>(iterator_name), make_intrusive<ASTLiteral>(UInt64{1})); };
            auto sample_value = [&] { return makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>(iterator_name), make_intrusive<ASTLiteral>(UInt64{2})); };

            ASTPtr new_value = makeASTFunction(
                "if",
                isStaleMarker(sample_value()),
                makeASTFunction("CAST", sample_value(), make_intrusive<ASTLiteral>("Float64")),
                makeASTFunction("CAST", sample_timestamp(), make_intrusive<ASTLiteral>("Float64")));

            auto samples = makeASTFunction(
                "arrayMap",
                makeASTFunction(
                    "lambda",
                    makeASTFunction("tuple", make_intrusive<ASTIdentifier>(iterator_name)),
                    makeASTFunction("tuple", sample_timestamp(), std::move(new_value))),
                make_intrusive<ASTIdentifier>(ColumnNames::Samples));
            samples->setAlias(ColumnNames::Samples);
            builder.select_list.push_back(std::move(samples));

            range_selector.select_query = builder.getSelectQuery();
            break;
        }

        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// SELECT group, timestamp,
            ///        if(<value is a stale marker>, CAST(value, 'Float64'), CAST(timestamp, 'Float64')) AS value
            /// FROM <range_selector>
            context.subqueries.emplace_back(context.subqueries.size(), std::move(range_selector.select_query), SQLSubqueryType::TABLE);

            SelectQueryBuilder builder;
            builder.from_table = context.subqueries.back().name;
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Timestamp));

            ASTPtr value = makeASTFunction(
                "if",
                isStaleMarker(make_intrusive<ASTIdentifier>(ColumnNames::Value)),
                makeASTFunction("CAST", make_intrusive<ASTIdentifier>(ColumnNames::Value), make_intrusive<ASTLiteral>("Float64")),
                makeASTFunction("CAST", make_intrusive<ASTIdentifier>(ColumnNames::Timestamp), make_intrusive<ASTLiteral>("Float64")));
            value->setAlias(ColumnNames::Value);
            builder.select_list.push_back(std::move(value));

            range_selector.select_query = builder.getSelectQuery();
            break;
        }

        case StoreMethod::EMPTY:
        {
            /// No samples, nothing to replace.
            break;
        }

        case StoreMethod::CONST_SCALAR:
        case StoreMethod::CONST_STRING:
        case StoreMethod::SINGLE_SCALAR:
        case StoreMethod::SCALAR_GRID:
        case StoreMethod::VECTOR_GRID:
        case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
        case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
        {
            /// Can't get in here because `fromRangeSelector` without `request_histograms` returns only EMPTY, SAMPLES or TIMESTAMP_AND_VALUE.
            throwUnexpectedStoreMethod(range_selector, context);
        }
    }

    auto vector_grid = applyFunctionOverRange(
        instant_selector_node, "last_over_time", {std::move(range_selector)}, context);
    return replaceStaleMarkersWithNulls(std::move(vector_grid), context);
}


SQLQueryPiece fromSelector(const PrometheusQueryTree::RangeSelector * range_selector_node, ConverterContext & context)
{
    /// The histograms are requested when the range selector is the whole query or the argument of a range function evaluating them
    /// (see selectorRequestsHistograms).
    return fromRangeSelector(
        range_selector_node->getInstantSelector(), range_selector_node, /* filter_stale_markers = */ true, context);
}

}
