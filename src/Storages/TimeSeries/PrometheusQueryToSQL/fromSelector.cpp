#include <Storages/TimeSeries/PrometheusQueryToSQL/fromSelector.h>
#include <IO/WriteHelpers.h>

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
                                    ConverterContext & context,
                                    std::optional<std::pair<TimestampType, TimestampType>> time_bounds = {},
                                    ASTPtr series_filter = nullptr,
                                    ASTPtr selector_argument = nullptr)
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
        const auto * instant_selector_for_matchers
            = node->node_type == PrometheusQueryTree::NodeType::InstantSelector
                ? typeid_cast<const PrometheusQueryTree::InstantSelector *>(node)
                : node->node_type == PrometheusQueryTree::NodeType::RangeSelector
                    ? typeid_cast<const PrometheusQueryTree::RangeSelector *>(node)->getInstantSelector()
                    : nullptr;
        const bool single_metric_name = instant_selector_for_matchers && std::ranges::any_of(
            instant_selector_for_matchers->matchers,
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
        bool no_samples_in_bounds = false;
        if (time_bounds)
        {
            min_time = std::max(min_time, time_bounds->first);
            max_time = std::min(max_time, time_bounds->second);
            /// No sample is within the bounds: read nothing, but don't return EMPTY, which would drop the series of info().
            no_samples_in_bounds = (min_time > max_time);
            if (no_samples_in_bounds)
                min_time = max_time;
        }

        builder.from_table_function = makeASTFunction(
            "timeSeriesSelector",
            make_intrusive<ASTLiteral>(context.time_series_storage_id.getDatabaseName()),
            make_intrusive<ASTLiteral>(context.time_series_storage_id.getTableName()),
            selector_argument ? std::move(selector_argument) : make_intrusive<ASTLiteral>(String{instant_selector_text}),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("min_time"), timeSeriesTimestampToAST(min_time, context.result_timestamp_type)),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("max_time"), timeSeriesTimestampToAST(max_time, context.result_timestamp_type)),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("return_columns"), make_intrusive<ASTLiteral>(String{table_has_bucketed_samples ? "samples" : "timestamp_and_value"})),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("store_tags_in_context"), make_intrusive<ASTLiteral>(Field{true})));

        if (no_samples_in_bounds)
            builder.where = make_intrusive<ASTLiteral>(UInt64{0});

        /// The filter is applied to the series (the column `group`) before their samples are processed.
        if (series_filter)
            builder.where = builder.where ? makeASTFunction("and", std::move(builder.where), std::move(series_filter)) : std::move(series_filter);

        res.select_query = builder.getSelectQuery();
        return res;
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
    auto range_selector = fromRangeSelector(
        instant_selector_node->toString(*context.promql_tree), instant_selector_node, /* filter_stale_markers = */ false, context);
    auto vector_grid = applyFunctionOverRange(
        instant_selector_node, "last_over_time", {std::move(range_selector)}, context);
    return replaceStaleMarkersWithNulls(std::move(vector_grid), context);
}


SQLQueryPiece fromSelectorSampleTimestamps(const PrometheusQueryTree::InstantSelector * instant_selector_node, ConverterContext & context)
{
    return fromSelectorSampleTimestamps(
        instant_selector_node, instant_selector_node->toString(*context.promql_tree), {}, nullptr, nullptr, SampleTimestampKind::SECONDS, context);
}


SQLQueryPiece fromSelectorSampleTimestamps(
    const Node * node,
    const String & instant_selector_text,
    std::optional<std::pair<TimestampType, TimestampType>> time_bounds,
    ASTPtr series_filter,
    ASTPtr selector_argument,
    SampleTimestampKind timestamp_kind,
    ConverterContext & context)
{
    auto range_selector = fromRangeSelector(
        instant_selector_text, node, /* filter_stale_markers = */ false, context, time_bounds, std::move(series_filter),
        std::move(selector_argument));

    const auto node_range = context.node_range_getter.getEvaluationRange(node);
    auto sample_timestamp_value = [&](ASTPtr timestamp) -> ASTPtr
    {
        if (timestamp_kind == SampleTimestampKind::SECONDS)
            return makeASTFunction("CAST", std::move(timestamp), make_intrusive<ASTLiteral>("Float64"));
        const TimestampType range_start = node_range.start_time - node_range.window + 1;
        /// The start of the range can be before the first timestamp of an unsigned type, so it is not cast to the type of the table.
        auto ticks_per_second = makeASTFunction(
            "reinterpretAsInt64",
            makeASTFunction("CAST", make_intrusive<ASTLiteral>(1u), makeASTFunction("toTypeName", timestamp->clone())));
        /// In Int128: a timestamp minus the start of a long DateTime64(9) range can be more than Int64 holds.
        auto range_start_ticks = makeASTFunction(
            "toInt128",
            makeASTFunction(
                "multiply",
                makeASTFunction(
                    "toDecimal128",
                    make_intrusive<ASTLiteral>(toString(range_start, context.result_timestamp_scale)),
                    make_intrusive<ASTLiteral>(context.result_timestamp_scale)),
                std::move(ticks_per_second)));
        ASTPtr ticks = makeASTFunction(
            "minus", makeASTFunction("toInt128", makeASTFunction("reinterpretAsInt64", std::move(timestamp))), std::move(range_start_ticks));
        constexpr UInt64 low_part_size = 1ULL << 26;
        if (timestamp_kind == SampleTimestampKind::TICKS_HIGH)
            ticks = makeASTFunction("intDiv", std::move(ticks), make_intrusive<ASTLiteral>(low_part_size));
        else if (timestamp_kind == SampleTimestampKind::TICKS_LOW)
            ticks = makeASTFunction("modulo", std::move(ticks), make_intrusive<ASTLiteral>(low_part_size));
        return makeASTFunction("CAST", std::move(ticks), make_intrusive<ASTLiteral>("Float64"));
    };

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
                sample_timestamp_value(sample_timestamp()));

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
                sample_timestamp_value(make_intrusive<ASTIdentifier>(ColumnNames::Timestamp)));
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
        node, "last_over_time", {std::move(range_selector)}, context);
    return replaceStaleMarkersWithNulls(std::move(vector_grid), context);
}


SQLQueryPiece fromSelector(const PrometheusQueryTree::RangeSelector * range_selector_node, ConverterContext & context)
{
    return fromRangeSelector(
        range_selector_node->getInstantSelector()->toString(*context.promql_tree), range_selector_node, /* filter_stale_markers = */ true, context);
}

}
