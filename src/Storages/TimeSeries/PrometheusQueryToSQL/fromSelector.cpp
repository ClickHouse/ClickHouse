#include <Storages/TimeSeries/PrometheusQueryToSQL/fromSelector.h>

#include <DataTypes/TimeSeries/PrometheusStaleMarker.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionOverRange.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>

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

    SQLQueryPiece fromRangeSelector(std::string_view instant_selector_text,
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
        SQLQueryPiece res{node, ResultType::RANGE_VECTOR, table_has_bucketed_samples ? StoreMethod::SAMPLES : StoreMethod::TIMESTAMP_AND_VALUE};
        /// A matcher `__name__="m"` with a non-empty name selects the series of one metric.
        const bool single_metric_name = std::ranges::any_of(
            (node->node_type == PrometheusQueryTree::NodeType::InstantSelector ? typeid_cast<const PrometheusQueryTree::InstantSelector *>(node)
                                                           : typeid_cast<const PrometheusQueryTree::RangeSelector *>(node)->getInstantSelector())
                ->matchers,
            [](const PrometheusQueryTree::Matcher & matcher)
            {
                return (matcher.label_name == kMetricName) && (matcher.matcher_type == PrometheusQueryTree::MatcherType::EQ)
                    && !matcher.label_value.empty();
            });
        res.metric_name_count = single_metric_name ? MetricNameCount::ONE : MetricNameCount::UNKNOWN;

        /// SELECT timeSeriesIdToGroup(id) AS group, samples
        /// FROM timeSeriesSelector(<database>, <time_series_table>, <selector>, min_time = <min_time>, max_time = <max_time>,
        ///                         return_columns = 'samples', store_tags_in_context = true)
        /// or
        /// SELECT timeSeriesIdToGroup(id) AS group, timestamp, value
        /// FROM timeSeriesSelector(<database>, <time_series_table>, <selector>, min_time = <min_time>, max_time = <max_time>,
        ///                         return_columns = 'timestamp_and_value', store_tags_in_context = true)
        ///
        /// The PromQL functions evaluate the float samples only, so a table storing native histogram samples (version
        /// MIN_WITH_NATIVE_HISTOGRAMS or later) is read with 'samples' too: the table function doesn't read its histograms. For a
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
        /// of the table itself, rounding them towards the inside of the range. The query reads the tags of the time series with
        /// `timeSeriesIdToGroup`, so the selector registers them (`store_tags_in_context = true`).
        TimestampType min_time = node_range.start_time - node_range.window + 1;
        TimestampType max_time = node_range.end_time;

        builder.from_table_function = makeASTFunction(
            "timeSeriesSelector",
            make_intrusive<ASTLiteral>(context.time_series_storage_id.getDatabaseName()),
            make_intrusive<ASTLiteral>(context.time_series_storage_id.getTableName()),
            make_intrusive<ASTLiteral>(String{instant_selector_text}),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("min_time"), timeSeriesTimestampToAST(min_time, context.result_timestamp_type)),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("max_time"), timeSeriesTimestampToAST(max_time, context.result_timestamp_type)),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("return_columns"), make_intrusive<ASTLiteral>(String{table_has_bucketed_samples ? "samples" : "timestamp_and_value"})),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("store_tags_in_context"), make_intrusive<ASTLiteral>(Field{true})));

        res.select_query = builder.getSelectQuery();
        return res;
    }

    /// Returns the text of a selector, restricted to metric names without a counter suffix if it's `context.non_counter_selector`.
    String getSelectorText(const PrometheusQueryTree::InstantSelector * selector, const Node * node, const ConverterContext & context)
    {
        if (node != context.non_counter_selector)
            return selector->toString(*context.promql_tree);

        PrometheusQueryTree::InstantSelector restricted = *selector;
        restricted.matchers.push_back({kMetricName, ".*(_total|_sum|_count|_bucket)", PrometheusQueryTree::MatcherType::NRE});
        return restricted.toString(*context.promql_tree);
    }

    SQLQueryPiece replaceStaleMarkersWithNulls(SQLQueryPiece && vector_grid, ConverterContext & context)
    {
        if (vector_grid.store_method != StoreMethod::VECTOR_GRID)
            return std::move(vector_grid);

        /// Instant selectors must let last_over_time observe the stale marker first.
        /// Once it is selected as the newest sample, turn it into absence before
        /// aggregations, vector matching, scalar(), absent(), or finalization see it.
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

        context.subqueries.emplace_back(
            context.subqueries.size(),
            std::move(vector_grid.select_query),
            SQLSubqueryType::TABLE);
        builder.from_table = context.subqueries.back().name;

        /// A vector-grid row whose every step is NULL represents no series at all.
        /// Drop it here so downstream operators which validate uniqueness by row count
        /// don't mistake a stale series for a duplicate.
        context.subqueries.emplace_back(
            context.subqueries.size(),
            builder.getSelectQuery(),
            SQLSubqueryType::TABLE);

        SelectQueryBuilder filter_builder;
        filter_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
        filter_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));
        filter_builder.from_table = context.subqueries.back().name;

        const String filter_iterator_name = "x";
        filter_builder.where = makeASTFunction(
            "arrayExists",
            makeASTFunction(
                "lambda",
                makeASTFunction("tuple", make_intrusive<ASTIdentifier>(filter_iterator_name)),
                makeASTFunction("isNotNull", make_intrusive<ASTIdentifier>(filter_iterator_name))),
            make_intrusive<ASTIdentifier>(ColumnNames::Values));

        vector_grid.select_query = filter_builder.getSelectQuery();
        return std::move(vector_grid);
    }
}


SQLQueryPiece fromSelector(const PrometheusQueryTree::InstantSelector * instant_selector_node, ConverterContext & context)
{
    auto instant_selector_text = getSelectorText(instant_selector_node, instant_selector_node, context);
    auto range_selector = fromRangeSelector(
        instant_selector_text, instant_selector_node, /* filter_stale_markers = */ false, context);
    auto vector_grid = applyFunctionOverRange(
        instant_selector_node, "last_over_time", {std::move(range_selector)}, context);
    return replaceStaleMarkersWithNulls(std::move(vector_grid), context);
}


SQLQueryPiece fromSelectorSampleTimestamps(const PrometheusQueryTree::InstantSelector * instant_selector_node, ConverterContext & context)
{
    auto instant_selector_text = getSelectorText(instant_selector_node, instant_selector_node, context);
    auto range_selector = fromRangeSelector(
        instant_selector_text, instant_selector_node, /* filter_stale_markers = */ false, context);

    /// Replaces the value of every sample with its timestamp. Stale markers are kept so that last_over_time() can still
    /// select them and they are turned into absence below, exactly as for a plain instant selector.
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
        {
            /// Can't get in here because fromRangeSelector() returns only EMPTY, SAMPLES or TIMESTAMP_AND_VALUE.
            throwUnexpectedStoreMethod(range_selector, context);
        }
    }

    auto vector_grid = applyFunctionOverRange(
        instant_selector_node, "last_over_time", {std::move(range_selector)}, context);
    return replaceStaleMarkersWithNulls(std::move(vector_grid), context);
}


SQLQueryPiece fromSelector(const PrometheusQueryTree::RangeSelector * range_selector_node, ConverterContext & context)
{
    auto instant_selector_text = getSelectorText(range_selector_node->getInstantSelector(), range_selector_node, context);
    return fromRangeSelector(
        instant_selector_text, range_selector_node, /* filter_stale_markers = */ true, context);
}

}
