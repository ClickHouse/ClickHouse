#include <Storages/TimeSeries/PrometheusQueryToSQL/fromSelector.h>

#include <DataTypes/TimeSeries/PrometheusStaleMarker.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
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

    /// arrayMap(x -> if(isNotNull(x) AND <x is a stale marker>, NULL, x), <values>)
    ASTPtr staleMarkersToNulls(ASTPtr values)
    {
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

        return makeASTFunction(
            "arrayMap",
            makeASTFunction(
                "lambda",
                makeASTFunction("tuple", make_intrusive<ASTIdentifier>(iterator_name)),
                std::move(value)),
            std::move(values));
    }

    /// arrayExists(x -> isNotNull(x), <values>)
    ASTPtr hasValues(ASTPtr values)
    {
        const String iterator_name = "x";
        return makeASTFunction(
            "arrayExists",
            makeASTFunction(
                "lambda",
                makeASTFunction("tuple", make_intrusive<ASTIdentifier>(iterator_name)),
                makeASTFunction("isNotNull", make_intrusive<ASTIdentifier>(iterator_name))),
            std::move(values));
    }

    bool readsOneMetric(const PrometheusQueryTree::InstantSelector * instant_selector_node)
    {
        return std::ranges::any_of(instant_selector_node->matchers, [](const PrometheusQueryTree::Matcher & matcher)
        {
            return matcher.label_name == kMetricName && matcher.matcher_type == PrometheusQueryTree::MatcherType::EQ;
        });
    }

    /// The query run on each shard: SELECT <select_list> FROM timeSeriesSelector(...) [WHERE ...] [GROUP BY <group_by>]
    ASTPtr makeShardQuery(const ShardSelector & shard_selector, ASTs && select_list, ASTs && group_by, const ConverterContext & context)
    {
        SelectQueryBuilder shard_builder;
        shard_builder.select_list = std::move(select_list);
        shard_builder.group_by = std::move(group_by);

        const auto & remote_storage_id = context.distributed->remote_time_series_storage_id;
        auto selector_function = makeASTFunction("timeSeriesSelector");
        /// An empty database name means each shard uses its own default database. Then the table is passed as
        /// an identifier, because a string argument is split at a dot into a database and a table.
        if (remote_storage_id.hasDatabase())
        {
            selector_function->arguments->children.push_back(make_intrusive<ASTLiteral>(remote_storage_id.database_name));
            selector_function->arguments->children.push_back(make_intrusive<ASTLiteral>(remote_storage_id.getTableName()));
        }
        else
        {
            selector_function->arguments->children.push_back(make_intrusive<ASTIdentifier>(remote_storage_id.getTableName()));
        }
        selector_function->arguments->children.push_back(make_intrusive<ASTLiteral>(shard_selector.instant_selector_text));
        /// Upstream allows at most 3 positional args (database, table, selector); the rest are named-only.
        selector_function->arguments->children.push_back(makeASTFunction("equals", make_intrusive<ASTIdentifier>("min_time"), timeSeriesTimestampToAST(shard_selector.min_time, context.result_timestamp_type)));
        selector_function->arguments->children.push_back(makeASTFunction("equals", make_intrusive<ASTIdentifier>("max_time"), timeSeriesTimestampToAST(shard_selector.max_time, context.result_timestamp_type)));
        /// One sample per row, whatever a shard's table stores. An older shard refuses this value, instead of skipping the source policy.
        selector_function->arguments->children.push_back(makeASTFunction("equals", make_intrusive<ASTIdentifier>("return_columns"), make_intrusive<ASTLiteral>(String{"timestamp_and_value_checked"})));
        /// Shard queries select tags; upstream gates the tags collector on store_tags_in_context (opt-in), so enable it.
        selector_function->arguments->children.push_back(makeASTFunction("equals", make_intrusive<ASTIdentifier>("store_tags_in_context"), make_intrusive<ASTLiteral>(Field{true})));
        shard_builder.from_table_function = std::move(selector_function);

        /// Filtered on each shard, as on the local path, see fromRangeSelector().
        if (shard_selector.filter_stale_markers)
            shard_builder.where = makeASTFunction("not", isStaleMarker(make_intrusive<ASTIdentifier>(ColumnNames::Value)));

        return shard_builder.getSelectQuery();
    }

    /// Selects on each shard and evaluates centrally, so every shard only sends raw samples.
    ASTPtr fromRangeSelectorOnCluster(const ShardSelector & shard_selector, const ConverterContext & context)
    {
        /// Per shard: SELECT timeSeriesIdToTags(id) AS tags, timestamp, value FROM timeSeriesSelector(...)
        ASTs select_list;
        select_list.push_back(makeASTFunction("timeSeriesIdToTags", make_intrusive<ASTIdentifier>(ColumnNames::ID)));
        select_list.back()->setAlias(ColumnNames::Tags);
        select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Timestamp));
        select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Value));

        return collectFromShards(
            makeShardQuery(shard_selector, std::move(select_list), {}, context), {ColumnNames::Timestamp, ColumnNames::Value}, context);
    }

    SQLQueryPiece fromRangeSelector(const PrometheusQueryTree::InstantSelector * instant_selector_node,
                                    const Node * node,
                                    bool filter_stale_markers,
                                    ConverterContext & context)
    {
        auto instant_selector_text = instant_selector_node->toString(*context.promql_tree);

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
            instant_selector_node->matchers,
            [](const PrometheusQueryTree::Matcher & matcher)
            {
                return (matcher.label_name == kMetricName) && (matcher.matcher_type == PrometheusQueryTree::MatcherType::EQ)
                    && !matcher.label_value.empty();
            });
        res.metric_name_count = single_metric_name ? MetricNameCount::ONE : MetricNameCount::UNKNOWN;

        /// The range is (start_time - window, end_time] at the result scale. The table function converts the bounds to the scale
        /// of the table itself, rounding them towards the inside of the range.
        TimestampType min_time = node_range.start_time - node_range.window + 1;
        TimestampType max_time = node_range.end_time;

        /// The shards return one sample per row, whatever their tables store.
        if (context.distributed)
        {
            auto shard_selector = std::make_shared<ShardSelector>(ShardSelector{
                instant_selector_text, min_time, max_time, filter_stale_markers, readsOneMetric(instant_selector_node), /* select_query = */ nullptr});
            shard_selector->select_query = fromRangeSelectorOnCluster(*shard_selector, context);
            res.store_method = StoreMethod::TIMESTAMP_AND_VALUE;
            res.select_query = shard_selector->select_query;
            res.shard_selector = std::move(shard_selector);
            return res;
        }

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


        builder.from_table_function = makeASTFunction(
            "timeSeriesSelector",
            make_intrusive<ASTLiteral>(context.time_series_storage_id.getDatabaseName()),
            make_intrusive<ASTLiteral>(context.time_series_storage_id.getTableName()),
            make_intrusive<ASTLiteral>(instant_selector_node->toString(*context.promql_tree)),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("min_time"), timeSeriesTimestampToAST(min_time, context.result_timestamp_type)),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("max_time"), timeSeriesTimestampToAST(max_time, context.result_timestamp_type)),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("return_columns"), make_intrusive<ASTLiteral>(String{table_has_bucketed_samples ? "samples" : "timestamp_and_value"})),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("store_tags_in_context"), make_intrusive<ASTLiteral>(Field{true})));

        res.select_query = builder.getSelectQuery();
        return res;
    }

    SQLQueryPiece replaceStaleMarkersWithNulls(SQLQueryPiece && vector_grid, ConverterContext & context)
    {
        if (vector_grid.store_method != StoreMethod::VECTOR_GRID)
            return std::move(vector_grid);

        /// The grids of the shards are replaced on the shards.
        if (const auto * shard_grids = getShardGrids(vector_grid))
        {
            auto new_shard_grids = std::make_shared<ShardGrids>(*shard_grids);
            new_shard_grids->stale_markers_replaced = true;
            new_shard_grids->select_query = selectGridsOnShards(*new_shard_grids, context);
            vector_grid.select_query = new_shard_grids->select_query;
            vector_grid.shard_grids = std::move(new_shard_grids);
            return std::move(vector_grid);
        }

        /// Instant selectors must let last_over_time observe the stale marker first.
        /// Once it is selected as the newest sample, turn it into absence before
        /// aggregations, vector matching, scalar(), absent(), or finalization see it.
        SelectQueryBuilder builder;
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
        builder.select_list.push_back(staleMarkersToNulls(make_intrusive<ASTIdentifier>(ColumnNames::Values)));
        builder.select_list.back()->setAlias(ColumnNames::Values);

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
        filter_builder.where = hasValues(make_intrusive<ASTIdentifier>(ColumnNames::Values));

        vector_grid.select_query = filter_builder.getSelectQuery();
        return std::move(vector_grid);
    }
}


ASTPtr collectFromShards(ASTPtr shard_query, const Strings & columns, const ConverterContext & context)
{
    /// SELECT tags, <columns> FROM cluster(<cluster>, view(<shard query>))
    SelectQueryBuilder cluster_builder;

    cluster_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Tags));
    for (const auto & column : columns)
        cluster_builder.select_list.push_back(make_intrusive<ASTIdentifier>(column));

    /// Set on cluster() so that the settings of the caller still override them.
    auto cluster_settings = make_intrusive<ASTSetQuery>();
    cluster_settings->is_standalone = false;
    cluster_settings->changes.emplace_back("skip_unavailable_shards", context.distributed->skip_unavailable_shards);
    cluster_settings->changes.emplace_back("skip_unavailable_shards_mode", context.distributed->skip_unavailable_shards_mode);

    cluster_builder.from_table_function = makeASTFunction(
        "cluster",
        make_intrusive<ASTLiteral>(context.distributed->cluster_name),
        makeASTFunction("view", std::move(shard_query)),
        std::move(cluster_settings));

    /// Group numbers are node-local, so view() keeps this part on the initiator instead of the shards.
    SelectQueryBuilder builder;

    builder.select_list.push_back(makeASTFunction("timeSeriesTagsToGroup", make_intrusive<ASTIdentifier>(ColumnNames::Tags)));
    builder.select_list.back()->setAlias(ColumnNames::Group);

    for (const auto & column : columns)
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(column));

    builder.from_table_function = makeASTFunction("view", cluster_builder.getSelectQuery());

    return builder.getSelectQuery();
}


ASTPtr makeShardGridsQuery(const ShardGrids & shard_grids, const ConverterContext & context)
{
    /// SELECT <group> AS group, <values> AS values FROM timeSeriesSelector(...) GROUP BY group
    /// where <group> is timeSeriesIdToGroup(id), or timeSeriesRemoveTag(timeSeriesIdToGroup(id), '__name__') if the metric name is dropped.
    ASTPtr group = makeASTFunction("timeSeriesIdToGroup", make_intrusive<ASTIdentifier>(ColumnNames::ID));
    if (shard_grids.metric_name_dropped)
        group = makeASTFunction("timeSeriesRemoveTag", std::move(group), make_intrusive<ASTLiteral>(kMetricName));

    ASTs select_list;
    select_list.push_back(std::move(group));
    select_list.back()->setAlias(ColumnNames::Group);
    select_list.push_back(shard_grids.values->clone());
    select_list.back()->setAlias(ColumnNames::Values);

    ASTs group_by;
    group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

    auto query = makeShardQuery(*shard_grids.selector, std::move(select_list), std::move(group_by), context);
    if (!shard_grids.stale_markers_replaced)
        return query;

    /// SELECT group, values FROM view(SELECT group, <stale markers to NULLs> AS values FROM view(<query>)) WHERE <has values>
    SelectQueryBuilder replacing_builder;
    replacing_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
    replacing_builder.select_list.push_back(staleMarkersToNulls(make_intrusive<ASTIdentifier>(ColumnNames::Values)));
    replacing_builder.select_list.back()->setAlias(ColumnNames::Values);
    replacing_builder.from_table_function = makeASTFunction("view", std::move(query));

    SelectQueryBuilder filter_builder;
    filter_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
    filter_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));
    filter_builder.from_table_function = makeASTFunction("view", replacing_builder.getSelectQuery());
    filter_builder.where = hasValues(make_intrusive<ASTIdentifier>(ColumnNames::Values));
    return filter_builder.getSelectQuery();
}


ASTPtr selectGridsOnShards(const ShardGrids & shard_grids, const ConverterContext & context)
{
    /// Per shard: SELECT timeSeriesGroupToTags(group) AS tags, values FROM view(<shard grids query>)
    SelectQueryBuilder shard_builder;
    shard_builder.select_list.push_back(makeASTFunction("timeSeriesGroupToTags", make_intrusive<ASTIdentifier>(ColumnNames::Group)));
    shard_builder.select_list.back()->setAlias(ColumnNames::Tags);
    shard_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));
    shard_builder.from_table_function = makeASTFunction("view", makeShardGridsQuery(shard_grids, context));

    return collectFromShards(shard_builder.getSelectQuery(), {ColumnNames::Values}, context);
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
    return fromRangeSelector(
        range_selector_node->getInstantSelector(), range_selector_node, /* filter_stale_markers = */ true, context);
}

}
