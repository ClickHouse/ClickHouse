#include <Storages/TimeSeries/PrometheusRemoteReadProtocol.h>

#if USE_PROMETHEUS_PROTOBUFS

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Common/logger_useful.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Parsers/StorageID.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/joinSeriesTags.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/timeSeriesTimestampToMilliseconds.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/addPrometheusHistogramsToTimeSeries.h>
#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
}

namespace
{
    /// Converts label matchers to an instant selector format in PromQL,
    /// i.e. for example the function can return "{__name__='up'}"
    PrometheusQueryTree labelMatchersToPromQL(const google::protobuf::RepeatedPtrField<prometheus::LabelMatcher> & label_matchers)
    {
        auto instant_selector = std::make_unique<PrometheusQueryTree::InstantSelector>();
        auto & res_matchers = instant_selector->matchers;

        for (const auto & label_matcher : label_matchers)
        {
            const auto & label_name = label_matcher.name();
            const auto & label_value = label_matcher.value();
            auto type = label_matcher.type();

            PrometheusQueryTree::Matcher res_matcher;
            res_matcher.label_name = label_name;
            res_matcher.label_value = label_value;

            if (type == prometheus::LabelMatcher::EQ)
                res_matcher.matcher_type = PrometheusQueryTree::MatcherType::EQ;
            else if (type == prometheus::LabelMatcher::NEQ)
                res_matcher.matcher_type = PrometheusQueryTree::MatcherType::NE;
            else if (type == prometheus::LabelMatcher::RE)
                res_matcher.matcher_type = PrometheusQueryTree::MatcherType::RE;
            else if (type == prometheus::LabelMatcher::NRE)
                res_matcher.matcher_type = PrometheusQueryTree::MatcherType::NRE;
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown label matcher type: {}", type);

            res_matchers.emplace_back(std::move(res_matcher));
        }

        /// RemoteRead matchers are not PromQL text, and the protocol permits matcher sets
        /// such as job=~".*" that match an empty label value. TimeSeries rows always have
        /// a non-empty metric name, so preserve that invariant when the matchers are later
        /// serialized to PromQL and reparsed by timeSeriesSelector.
        res_matchers.emplace_back(PrometheusQueryTree::Matcher{
            .label_name = "__name__",
            .label_value = "",
            .matcher_type = PrometheusQueryTree::MatcherType::NE});

        return PrometheusQueryTree{std::move(instant_selector)};
    }

    /// The function builds a SELECT query for reading time series:
    /// WITH series AS
    /// (
    ///     SELECT id, tags
    ///     FROM timeSeriesSelector(time_series_storage_id, "label_matchers", min_time = ..., max_time = ..., return_columns = 'id_tags')
    /// ),
    /// samples_by_id AS
    /// (
    ///     SELECT id, timeSeriesGroupArray(samples) AS samples [, timeSeriesGroupArray(histograms) AS histograms]
    ///     FROM timeSeriesSelector(time_series_storage_id, "label_matchers", min_time = ..., max_time = ..., return_columns = 'id_samples')
    ///     GROUP BY id
    /// ),
    /// samples_with_tags AS (SELECT series.tags AS tags, ... FROM samples_by_id INNER JOIN series ON samples_by_id.id = series.id)
    /// SELECT tags, timeSeriesGroupArray(samples) AS samples [, timeSeriesGroupArray(histograms) AS histograms]
    /// FROM samples_with_tags
    /// GROUP BY tags
    /// The last aggregation merges different identifiers with the same tags, a response must not repeat a set of labels.
    /// The table function returns the columns `timestamp` and `value` instead of `samples` for a table storing one sample per row
    /// (see `TimeSeriesSettings::hasBucketedSamples`), then the samples are merged with timeSeriesGroupArray(timestamp, value).
    /// For a table storing histogram samples (`table_has_histograms`, see `TimeSeriesSettings::hasHistogramsInSamples`) the table
    /// function is called with 'id_samples_histograms' and returns the column `histograms` too, merged with
    /// timeSeriesGroupArray(histograms).
    ASTPtr buildSelectQueryForReadingTimeSeries(
        const StorageID & time_series_storage_id,
        bool table_has_bucketed_samples,
        bool table_has_histograms,
        const google::protobuf::RepeatedPtrField<prometheus::LabelMatcher> & label_matchers,
        Int64 min_time_ms,
        Int64 max_time_ms)
    {
        using PrometheusQueryToSQL::SelectQueryBuilder;
        using PrometheusQueryToSQL::SQLSubqueryType;

        const String selector = labelMatchersToPromQL(label_matchers).toString();

        auto make_selector = [&](const char * return_columns)
        {
            return makeASTFunction(
                "timeSeriesSelector",
                make_intrusive<ASTLiteral>(time_series_storage_id.getDatabaseName()),
                make_intrusive<ASTLiteral>(time_series_storage_id.getTableName()),
                make_intrusive<ASTLiteral>(selector),
                makeASTFunction("equals", make_intrusive<ASTIdentifier>("min_time"), make_intrusive<ASTLiteral>(DecimalField<Decimal64>{min_time_ms, 3})),
                makeASTFunction("equals", make_intrusive<ASTIdentifier>("max_time"), make_intrusive<ASTLiteral>(DecimalField<Decimal64>{max_time_ms, 3})),
                makeASTFunction("equals", make_intrusive<ASTIdentifier>("return_columns"), make_intrusive<ASTLiteral>(String{return_columns})));
        };

        PrometheusQueryToSQL::SQLSubqueries subqueries;

        SelectQueryBuilder series_builder;
        series_builder.select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
        series_builder.select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags));
        series_builder.from_table_function = make_selector("id_tags");
        subqueries.emplace_back(subqueries.size(), series_builder.getSelectQuery(), SQLSubqueryType::TABLE);
        const String series = subqueries.back().name;

        SelectQueryBuilder samples_builder;
        Strings columns;
        auto add_merged_column = [&](const char * column, ASTPtr aggregate_function)
        {
            aggregate_function->setAlias(column);
            samples_builder.select_list.push_back(std::move(aggregate_function));
            columns.push_back(column);
        };

        samples_builder.select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
        if (table_has_bucketed_samples)
            add_merged_column(
                TimeSeriesColumnNames::Samples,
                makeASTFunction("timeSeriesGroupArray", make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Samples)));
        else
            add_merged_column(
                TimeSeriesColumnNames::Samples,
                makeASTFunction(
                    "timeSeriesGroupArray",
                    make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Timestamp),
                    make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Value)));
        if (table_has_histograms)
            add_merged_column(
                TimeSeriesColumnNames::Histograms,
                makeASTFunction("timeSeriesGroupArray", make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Histograms)));
        samples_builder.from_table_function = make_selector(
            table_has_histograms ? "id_samples_histograms" : (table_has_bucketed_samples ? "id_samples" : "id_timestamp_value"));
        samples_builder.group_by.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));

        auto samples_with_tags = PrometheusQueryToSQL::joinSeriesTags(samples_builder.getSelectQuery(), series, columns, subqueries);
        subqueries.emplace_back(subqueries.size(), std::move(samples_with_tags), SQLSubqueryType::TABLE);

        SelectQueryBuilder builder;
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags));
        for (const auto & column : columns)
        {
            builder.select_list.push_back(makeASTFunction("timeSeriesGroupArray", make_intrusive<ASTIdentifier>(column)));
            builder.select_list.back()->setAlias(column);
        }
        builder.from_table = subqueries.back().name;
        builder.group_by.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags));
        builder.with = std::move(subqueries);
        return builder.getSelectQuery();
    }

    /// Converts a block generated by the SELECT query for converting time series to the protobuf format.
    void convertBlockToProtobuf(
        Block && block,
        google::protobuf::RepeatedPtrField<prometheus::TimeSeries> & out_time_series)
    {
        size_t num_rows = block.rows();
        if (!num_rows)
            return;

        /// The first column contains tags.
        /// These tags are already sorted lexicographically.
        /// The type of the first column is Map(String, String).
        const auto & tags_column = checkAndGetColumn<ColumnMap>(*block.getByName(TimeSeriesColumnNames::Tags).column);
        const auto & tags_offsets = tags_column.getNestedColumn().getOffsets();
        const auto & tags_names = tags_column.getNestedData().getColumn(0);
        const auto & tags_values = tags_column.getNestedData().getColumn(1);

        /// The second column contains tuples (timestamp, value).
        /// These tuples are already sorted by timestamp.
        /// The type of the second column is Array(Tuple(timestamp_data_type, value_data_type)).
        const auto & time_series_column = checkAndGetColumn<ColumnArray>(*block.getByName(TimeSeriesColumnNames::Samples).column);
        const auto & time_series_offsets = time_series_column.getOffsets();
        const auto & timestamp_value_tuples = checkAndGetColumn<ColumnTuple>(time_series_column.getData());
        const auto & timestamps = timestamp_value_tuples.getColumn(0);
        const auto & values = timestamp_value_tuples.getColumn(1);

        auto timestamp_data_type
            = typeid_cast<const DataTypeTuple &>(
                  *typeid_cast<const DataTypeArray &>(*block.getByName(TimeSeriesColumnNames::Samples).type).getNestedType())
                  .getElement(0);

        UInt32 timestamp_scale = tryGetDecimalScale(*timestamp_data_type).value_or(0);

        /// The column with the histogram samples is present for a TimeSeries table storing them (see buildSelectQueryForReadingTimeSeries).
        const auto * histograms_column = block.findByName(TimeSeriesColumnNames::Histograms);

        for (size_t i = 0; i != num_rows; ++i)
        {
            auto & new_time_series = *out_time_series.Add();

            size_t tags_start_offset = tags_offsets[static_cast<ssize_t>(i) - 1];
            size_t tags_end_offset = tags_offsets[i];

            for (size_t j = tags_start_offset; j != tags_end_offset; ++j)
            {
                auto & new_label = *new_time_series.add_labels();
                new_label.set_name(tags_names.getDataAt(j));
                new_label.set_value(tags_values.getDataAt(j));
            }

            size_t time_series_start_offset = time_series_offsets[static_cast<ssize_t>(i) - 1];
            size_t time_series_end_offset = time_series_offsets[i];

            for (size_t j = time_series_start_offset; j != time_series_end_offset; ++j)
            {
                Int64 timestamp = timestamps.getInt(j);
                Float64 value = values.getFloat64(j);
                const Int64 timestamp_ms = timeSeriesTimestampToMilliseconds(timestamp, timestamp_scale);
                auto & new_sample = *new_time_series.add_samples();
                new_sample.set_timestamp(timestamp_ms);
                new_sample.set_value(value);
            }

            /// The histogram samples are added after the float samples of the row: a float sample beats a histogram sample at the same timestamp.
            if (histograms_column)
                addPrometheusHistogramsToTimeSeries(*histograms_column->column, i, timestamp_scale, new_time_series);
        }
    }
}


PrometheusRemoteReadProtocol::PrometheusRemoteReadProtocol(ConstStoragePtr time_series_storage_, const ContextPtr & context_)
    : WithContext{context_}
    , time_series_storage(storagePtrToTimeSeries(time_series_storage_))
    , log(getLogger("PrometheusRemoteReadProtocol"))
{
}

PrometheusRemoteReadProtocol::~PrometheusRemoteReadProtocol() = default;

void PrometheusRemoteReadProtocol::readTimeSeries(google::protobuf::RepeatedPtrField<prometheus::TimeSeries> & out_time_series,
                                                  Int64 start_timestamp_ms,
                                                  Int64 end_timestamp_ms,
                                                  const google::protobuf::RepeatedPtrField<prometheus::LabelMatcher> & label_matcher,
                                                  const prometheus::ReadHints &)
{
    out_time_series.Clear();

    auto time_series_storage_id = time_series_storage->getStorageID();

    ASTPtr select_query = buildSelectQueryForReadingTimeSeries(
        time_series_storage_id,
        time_series_storage->getStorageSettings()->hasBucketedSamples(),
        time_series_storage->getStorageSettings()->hasHistogramsInSamples(),
        label_matcher,
        start_timestamp_ms,
        end_timestamp_ms);

    LOG_TRACE(log, "{}: Executing query {}",
              time_series_storage_id.getNameForLogs(), select_query->formatForLogging());

    auto context = getContext();
    InterpreterSelectQueryAnalyzer interpreter(select_query, context, SelectQueryOptions{});
    BlockIO io = interpreter.execute();
    PullingPipelineExecutor executor(io.pipeline);

    Block block;
    while (executor.pull(block))
    {
        LOG_TRACE(log, "{}: Pulled block with {} columns and {} rows",
                  time_series_storage_id.getNameForLogs(), block.columns(), block.rows());

        if (!block.empty())
            convertBlockToProtobuf(std::move(block), out_time_series);
    }

    LOG_TRACE(log, "{}: {} time series read",
              time_series_storage_id.getNameForLogs(), out_time_series.size());
}

}

#endif
