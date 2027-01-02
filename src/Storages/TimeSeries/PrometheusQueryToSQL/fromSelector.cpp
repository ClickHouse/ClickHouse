#include <Storages/TimeSeries/PrometheusQueryToSQL/fromSelector.h>

#include <Core/DecimalFunctions.h>
#include <Core/TimeSeries/TimeSeriesTimestampLimits.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/TimeSeries/PrometheusStaleMarker.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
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

    /// Converts a timestamp from `from_scale` to `to_scale`, rounding down when the target is coarser.
    /// The caller widens the converted range by one unit on both sides, so every timestamp that converts
    /// into the original range is covered, including for negative values, whose conversion truncates towards zero.
    DateTime64 convertTimestampToScale(DateTime64 timestamp, UInt32 from_scale, UInt32 to_scale)
    {
        if (from_scale == to_scale)
            return timestamp;
        if (to_scale > from_scale)
            return DateTime64{timestamp.value * DecimalUtils::scaleMultiplier<Int64>(to_scale - from_scale)};
        const Int64 divisor = DecimalUtils::scaleMultiplier<Int64>(from_scale - to_scale);
        Int64 quotient = timestamp.value / divisor;
        if (timestamp.value % divisor != 0 && timestamp.value < 0)
            --quotient;
        return DateTime64{quotient};
    }

    /// Reads the samples on a shard in the types of the Distributed table. `series_function` gets `id` and names the column
    /// identifying the series: `timeSeriesIdToTags` for `tags`, `timeSeriesIdToGroup` for `group`.
    /// The range is wider than requested, see makeSamplesFilter().
    ASTPtr selectSamplesOnShard(
        const ShardSelector & shard_selector, const char * series_function, const char * series_column, const ConverterContext & context)
    {
        /// SELECT <series_function>(id) AS <series_column>, timestamp, value FROM timeSeriesSelector(...)
        SelectQueryBuilder shard_builder;

        shard_builder.select_list.push_back(makeASTFunction(series_function, make_intrusive<ASTIdentifier>(ColumnNames::ID)));
        shard_builder.select_list.back()->setAlias(series_column);

        shard_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Timestamp));
        shard_builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Value));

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
        /// The shards return samples in their own precision, which the `CAST` below converts to the `Distributed` type.
        /// Give the selector bounds in that type, widened by one unit on both sides, so a sample finer than the bound
        /// that converts into the range is not dropped before the conversion: the conversion truncates towards zero,
        /// so the preimage of a bound extends below it for negative values and above it for positive ones.
        const auto & timestamp_type = context.distributed->timestamp_type;
        const UInt32 distributed_scale = tryGetDecimalScale(*timestamp_type).value_or(0);
        DateTime64 distributed_min_time = convertTimestampToScale(shard_selector.min_time, context.result_timestamp_scale, distributed_scale);
        DateTime64 distributed_max_time = convertTimestampToScale(shard_selector.max_time, context.result_timestamp_scale, distributed_scale);
        /// Clip both bounds to what the `Distributed` type can hold, so an unsigned type does not wrap a bound outside its range.
        const DateTime64 min_representable = timeSeriesMinRepresentableTime(timestamp_type);
        const DateTime64 max_representable = timeSeriesMaxRepresentableTime(timestamp_type);
        distributed_min_time.value = std::clamp(distributed_min_time.value, min_representable.value, max_representable.value);
        distributed_max_time.value = std::clamp(distributed_max_time.value, min_representable.value, max_representable.value);
        /// A bound at the limit of that type is left out: a saturating conversion moves the samples beyond the limit onto it.
        if (distributed_min_time.value > min_representable.value)
        {
            --distributed_min_time.value;
            selector_function->arguments->children.push_back(makeASTFunction(
                "equals", make_intrusive<ASTIdentifier>("min_time"), timeSeriesTimestampToAST(distributed_min_time, timestamp_type)));
        }
        if (distributed_max_time.value < max_representable.value)
        {
            ++distributed_max_time.value;
            selector_function->arguments->children.push_back(makeASTFunction(
                "equals", make_intrusive<ASTIdentifier>("max_time"), timeSeriesTimestampToAST(distributed_max_time, timestamp_type)));
        }
        /// One sample per row, whatever a shard's table stores. An older shard refuses this value, instead of skipping the source policy.
        selector_function->arguments->children.push_back(makeASTFunction(
            "equals", make_intrusive<ASTIdentifier>("return_columns"), make_intrusive<ASTLiteral>(String{"id_timestamp_value_checked"})));
        /// Each shard needs the tags for `series_function`.
        selector_function->arguments->children.push_back(makeASTFunction(
            "equals", make_intrusive<ASTIdentifier>("store_tags_in_context"), make_intrusive<ASTLiteral>(Field{true})));
        shard_builder.from_table_function = std::move(selector_function);

        /// SELECT <series_column>, CAST(timestamp, <type>) AS timestamp, CAST(value, <type>) AS value FROM view(<the query above>)
        /// cluster() takes its structure from the shard that answers first and converts the samples of the others to it:
        /// so every shard returns the types of the Distributed table, which a SELECT from the table converts to as well.
        SelectQueryBuilder typed_builder;

        typed_builder.select_list.push_back(make_intrusive<ASTIdentifier>(series_column));

        typed_builder.select_list.push_back(makeASTFunction("CAST", make_intrusive<ASTIdentifier>(ColumnNames::Timestamp),
                                                            make_intrusive<ASTLiteral>(timestamp_type->getName())));
        typed_builder.select_list.back()->setAlias(ColumnNames::Timestamp);

        typed_builder.select_list.push_back(makeASTFunction("CAST", make_intrusive<ASTIdentifier>(ColumnNames::Value),
                                                            make_intrusive<ASTLiteral>(context.distributed->value_type->getName())));
        typed_builder.select_list.back()->setAlias(ColumnNames::Value);

        typed_builder.from_table_function = makeASTFunction("view", shard_builder.getSelectQuery());

        /// Match the saturating conversion of a plain Distributed read (createInternalCast): under `ignore`
        /// a wrapped timestamp would pass the cast but be dropped by the sample filter.
        auto settings = make_intrusive<ASTSetQuery>();
        settings->is_standalone = false;
        settings->changes.push_back(SettingChange("date_time_overflow_behavior", Field{String{"saturate"}}));
        typed_builder.settings = std::move(settings);

        return typed_builder.getSelectQuery();
    }

    /// The filter for the samples of selectSamplesOnShard().
    ASTPtr makeSamplesFilter(const ShardSelector & shard_selector, const ConverterContext & context)
    {
        /// Only the shard read needs the wider bounds. Restore the exact window after the cast to the `Distributed` type
        /// because a raw range selector returns every sample it receives.
        ASTPtr filter = makeASTFunction(
            "and",
            makeASTFunction(
                "greaterOrEquals",
                make_intrusive<ASTIdentifier>(ColumnNames::Timestamp),
                timeSeriesTimestampToAST(shard_selector.min_time, context.result_timestamp_type)),
            makeASTFunction(
                "lessOrEquals",
                make_intrusive<ASTIdentifier>(ColumnNames::Timestamp),
                timeSeriesTimestampToAST(shard_selector.max_time, context.result_timestamp_type)));

        /// Stale markers are recognized after the cast too, in the declared type: one that does not survive the
        /// conversion is ordinary data there, kept as the local path keeps it, see fromRangeSelector().
        if (shard_selector.filter_stale_markers)
            filter = makeASTFunction(
                "and", std::move(filter),
                makeASTFunction("not", isStaleMarker(make_intrusive<ASTIdentifier>(ColumnNames::Value))));

        return filter;
    }

    /// Collects the rows of `shard_query`, which identify series by `tags`, and replaces the tags with groups.
    ASTPtr collectFromShards(ASTPtr shard_query, const Strings & columns, ASTPtr where, const ConverterContext & context)
    {
        /// SELECT tags, <columns> FROM cluster(<cluster>, view(<shard query>)) [WHERE <where>]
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

        cluster_builder.where = std::move(where);

        /// Group numbers are node-local, so view() keeps this part on the initiator instead of the shards.
        SelectQueryBuilder builder;

        builder.select_list.push_back(makeASTFunction("timeSeriesTagsToGroup", make_intrusive<ASTIdentifier>(ColumnNames::Tags)));
        builder.select_list.back()->setAlias(ColumnNames::Group);

        for (const auto & column : columns)
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(column));

        builder.from_table_function = makeASTFunction("view", cluster_builder.getSelectQuery());

        return builder.getSelectQuery();
    }

    /// Selects on each shard and evaluates centrally, so every shard only sends raw samples.
    ASTPtr fromRangeSelectorOnCluster(const ShardSelector & shard_selector, const ConverterContext & context)
    {
        return collectFromShards(
            selectSamplesOnShard(shard_selector, "timeSeriesIdToTags", ColumnNames::Tags, context),
            {ColumnNames::Timestamp, ColumnNames::Value},
            makeSamplesFilter(shard_selector, context),
            context);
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
            auto shard_selector = std::make_shared<ShardSelector>(
                ShardSelector{String{instant_selector_node->toString(*context.promql_tree)}, min_time, max_time, filter_stale_markers, /* select_query = */ nullptr});
            shard_selector->select_query = fromRangeSelectorOnCluster(*shard_selector, context);
            res.store_method = StoreMethod::TIMESTAMP_AND_VALUE;
            res.select_query = shard_selector->select_query;
            res.shard_selector = std::move(shard_selector);
            return res;
        }

        /// SELECT timeSeriesIdToGroup(id) AS group, samples
        /// FROM timeSeriesSelector(<database>, <time_series_table>, <selector>, min_time = <min_time>, max_time = <max_time>,
        ///                         return_columns = 'id_samples', store_tags_in_context = true)
        /// or
        /// SELECT timeSeriesIdToGroup(id) AS group, timestamp, value
        /// FROM timeSeriesSelector(<database>, <time_series_table>, <selector>, min_time = <min_time>, max_time = <max_time>,
        ///                         return_columns = 'id_timestamp_value', store_tags_in_context = true)
        ///
        /// The PromQL functions evaluate the float samples only, so a table storing native histogram samples (version
        /// MIN_WITH_NATIVE_HISTOGRAMS or later) is read with 'id_samples' too: the table function doesn't read its histograms. For a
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

            /// timeSeriesRemoveStaleMarkers(samples) AS samples
            if (filter_stale_markers)
            {
                samples = makeASTFunction("timeSeriesRemoveStaleMarkers", std::move(samples));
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

        /// The selector registers the tags for `timeSeriesIdToGroup`.
        builder.from_table_function = makeASTFunction(
            "timeSeriesSelector",
            make_intrusive<ASTLiteral>(context.time_series_storage_id.getDatabaseName()),
            make_intrusive<ASTLiteral>(context.time_series_storage_id.getTableName()),
            make_intrusive<ASTLiteral>(instant_selector_node->toString(*context.promql_tree)),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("min_time"), timeSeriesTimestampToAST(min_time, context.result_timestamp_type)),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("max_time"), timeSeriesTimestampToAST(max_time, context.result_timestamp_type)),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("return_columns"), make_intrusive<ASTLiteral>(String{table_has_bucketed_samples ? "id_samples" : "id_timestamp_value"})),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("store_tags_in_context"), make_intrusive<ASTLiteral>(Field{true})));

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


ASTPtr selectGridsOnShards(const ShardSelector & shard_selector, ASTPtr values, const ConverterContext & context)
{
    /// Per shard: SELECT timeSeriesGroupToTags(group) AS tags, <values> AS values
    ///            FROM view(<samples of the shard>) WHERE <samples filter> GROUP BY group
    SelectQueryBuilder shard_builder;

    shard_builder.select_list.push_back(makeASTFunction("timeSeriesGroupToTags", make_intrusive<ASTIdentifier>(ColumnNames::Group)));
    shard_builder.select_list.back()->setAlias(ColumnNames::Tags);
    shard_builder.select_list.push_back(std::move(values));
    shard_builder.select_list.back()->setAlias(ColumnNames::Values);

    shard_builder.from_table_function
        = makeASTFunction("view", selectSamplesOnShard(shard_selector, "timeSeriesIdToGroup", ColumnNames::Group, context));
    shard_builder.where = makeSamplesFilter(shard_selector, context);
    shard_builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

    return collectFromShards(shard_builder.getSelectQuery(), {ColumnNames::Values}, /* where = */ nullptr, context);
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
