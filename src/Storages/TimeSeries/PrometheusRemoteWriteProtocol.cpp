#include <Storages/TimeSeries/PrometheusRemoteWriteProtocol.h>

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Common/saturatedDuration.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <IO/Progress.h>
#include <Interpreters/AsynchronousInsertQueue.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <Storages/TimeSeries/timeSeriesTimestampToMilliseconds.h>
#include <Storages/TimeSeries/makePrometheusHistogramsBlock.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>

#include <chrono>
#include <exception>
#include <optional>


namespace ProfileEvents
{
    extern const Event PrometheusRemoteWriteDroppedExemplars;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool async_insert;
    extern const SettingsSeconds wait_for_async_insert_timeout;
}

namespace ErrorCodes
{
    extern const int ASYNC_INSERT_FLUSH_TIMEOUT;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TIME_SERIES_TAGS;
    extern const int LOGICAL_ERROR;
}

namespace
{

std::string_view metricTypeToString(prometheus::MetricMetadata::MetricType metric_type)
{
    using namespace std::literals;
    switch (metric_type)
    {
        case prometheus::MetricMetadata::UNKNOWN: return "unknown"sv;
        case prometheus::MetricMetadata::COUNTER: return "counter"sv;
        case prometheus::MetricMetadata::GAUGE: return "gauge"sv;
        case prometheus::MetricMetadata::HISTOGRAM: return "histogram"sv;
        case prometheus::MetricMetadata::GAUGEHISTOGRAM: return "gaugehistogram"sv;
        case prometheus::MetricMetadata::SUMMARY: return "summary"sv;
        case prometheus::MetricMetadata::INFO: return "info"sv;
        case prometheus::MetricMetadata::STATESET: return "stateset"sv;
        default: break;
    }
    return "";
}

/// Builds the outer columns `metric_name`, `tags` and the samples of a TimeSeries table from the time series of a request
/// selected for writing, added one by one: one row per time series, then the rows of the metadata (see `finish`).
class TimeSeriesBlockBuilder
{
public:
    TimeSeriesBlockBuilder(const StorageInMemoryMetadata & metadata, const String & samples_column_name_)
        : samples_column_name(samples_column_name_)
    {
        metric_name_type = metadata.columns.get(TimeSeriesColumnNames::MetricName).type;
        metric_name_column = metric_name_type->createColumn();

        tags_type = typeid_cast<boost::intrusive_ptr<const DataTypeMap>>(metadata.columns.get(TimeSeriesColumnNames::Tags).type);
        if (!tags_type)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have a Map type", TimeSeriesColumnNames::Tags);
        tags_names = tags_type->getKeyType()->createColumn();
        tags_values = tags_type->getValueType()->createColumn();

        time_series_type = typeid_cast<boost::intrusive_ptr<const DataTypeArray>>(metadata.columns.get(samples_column_name).type);
        if (!time_series_type)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have an Array type", samples_column_name);
        auto [timestamp_type, value_type] = splitTimeSeriesType(time_series_type);
        timestamps = timestamp_type->createColumn();
        values = value_type->createColumn();
    }

    /// The number of time series added.
    [[nodiscard]] size_t size() const { return metric_name_column->size(); }

    void add(const prometheus::TimeSeries & element)
    {
        std::string_view metric_name;
        bool has_metric_name = false;
        for (const auto & label : element.labels())
        {
            if (!has_metric_name && label.name() == TimeSeriesTagNames::MetricName && !label.value().empty())
            {
                metric_name = label.value();
                has_metric_name = true;
            }
            else
            {
                tags_names->insertData(label.name().data(), label.name().size());
                tags_values->insertData(label.value().data(), label.value().size());
            }
        }
        if (metric_name.empty())
            throw Exception(
                ErrorCodes::ILLEGAL_TIME_SERIES_TAGS,
                "Metric name is missing: a time series has no `{}` label with a non-empty value",
                TimeSeriesTagNames::MetricName);
        metric_name_column->insertData(metric_name.data(), metric_name.size());
        tags_offsets->insert(tags_names->size());

        for (const auto & sample : element.samples())
        {
            insertMillisecondsAsTimeSeriesTimestamp(sample.timestamp(), *timestamps);
            values->insert(sample.value());
        }
        time_series_offsets->insert(timestamps->size());
    }

    /// Returns the columns with `num_metadata_rows` rows without a time series after the added ones.
    Block finish(size_t num_metadata_rows)
    {
        metric_name_column->insertManyDefaults(num_metadata_rows);
        for (size_t i = 0; i != num_metadata_rows; ++i)
        {
            tags_offsets->insert(tags_names->size());
            time_series_offsets->insert(timestamps->size());
        }

        Columns tags_tuple_columns;
        tags_tuple_columns.push_back(std::move(tags_names));
        tags_tuple_columns.push_back(std::move(tags_values));
        auto tags_column = ColumnMap::create(
            ColumnArray::create(ColumnTuple::create(std::move(tags_tuple_columns)), std::move(tags_offsets)));

        Columns time_series_tuple_columns;
        time_series_tuple_columns.push_back(std::move(timestamps));
        time_series_tuple_columns.push_back(std::move(values));
        auto time_series_column = ColumnArray::create(
            ColumnTuple::create(std::move(time_series_tuple_columns)), std::move(time_series_offsets));

        Block block;
        block.insert(ColumnWithTypeAndName{std::move(metric_name_column), metric_name_type, TimeSeriesColumnNames::MetricName});
        block.insert(ColumnWithTypeAndName{std::move(tags_column), tags_type, TimeSeriesColumnNames::Tags});
        block.insert(ColumnWithTypeAndName{std::move(time_series_column), time_series_type, samples_column_name});
        return block;
    }

private:
    const String samples_column_name;
    DataTypePtr metric_name_type;
    MutableColumnPtr metric_name_column;
    boost::intrusive_ptr<const DataTypeMap> tags_type;
    MutableColumnPtr tags_names;
    MutableColumnPtr tags_values;
    ColumnArray::ColumnOffsets::MutablePtr tags_offsets = ColumnArray::ColumnOffsets::create();
    boost::intrusive_ptr<const DataTypeArray> time_series_type;
    MutableColumnPtr timestamps;
    MutableColumnPtr values;
    ColumnArray::ColumnOffsets::MutablePtr time_series_offsets = ColumnArray::ColumnOffsets::create();
};

Block makeMetricsMetadataBlock(
    const google::protobuf::RepeatedPtrField<prometheus::MetricMetadata> & metrics_metadata,
    size_t num_time_series_rows,
    const StorageInMemoryMetadata & metadata)
{
    const size_t num_rows = num_time_series_rows + metrics_metadata.size();

    const auto metric_family_type = metadata.columns.get(TimeSeriesColumnNames::MetricFamily).type;
    const auto type_type = metadata.columns.get(TimeSeriesColumnNames::Type).type;
    const auto unit_type = metadata.columns.get(TimeSeriesColumnNames::Unit).type;
    const auto help_type = metadata.columns.get(TimeSeriesColumnNames::Help).type;
    auto metric_family_column = metric_family_type->createColumn();
    auto type_column = type_type->createColumn();
    auto unit_column = unit_type->createColumn();
    auto help_column = help_type->createColumn();
    metric_family_column->reserve(num_rows);
    type_column->reserve(num_rows);
    unit_column->reserve(num_rows);
    help_column->reserve(num_rows);

    metric_family_column->insertManyDefaults(num_time_series_rows);
    type_column->insertManyDefaults(num_time_series_rows);
    unit_column->insertManyDefaults(num_time_series_rows);
    help_column->insertManyDefaults(num_time_series_rows);

    for (const auto & element : metrics_metadata)
    {
        const auto metric_type = metricTypeToString(element.type());
        metric_family_column->insertData(element.metric_family_name().data(), element.metric_family_name().size());
        type_column->insertData(metric_type.data(), metric_type.size());
        unit_column->insertData(element.unit().data(), element.unit().size());
        help_column->insertData(element.help().data(), element.help().size());
    }

    Block block;
    block.insert(ColumnWithTypeAndName{std::move(metric_family_column), metric_family_type, TimeSeriesColumnNames::MetricFamily});
    block.insert(ColumnWithTypeAndName{std::move(type_column), type_type, TimeSeriesColumnNames::Type});
    block.insert(ColumnWithTypeAndName{std::move(unit_column), unit_type, TimeSeriesColumnNames::Unit});
    block.insert(ColumnWithTypeAndName{std::move(help_column), help_type, TimeSeriesColumnNames::Help});
    return block;
}

void appendBlock(Block & block, Block block_to_append)
{
    for (auto & column : block_to_append)
        block.insert(std::move(column));
}

/// Whether a time series of a request to write gets a row: whether it has a sample the table stores. A series without one would
/// get a row of the "tags" table only - a phantom series discoverable through `timeSeriesTags` and the labels API with
/// nothing to read. That is a series with histograms only when the table stores no histograms (a version before
/// `TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS`, see `dropPrometheusHistograms`), or a series sent without any sample.
bool isTimeSeriesToWrite(const prometheus::TimeSeries & element, bool store_histograms)
{
    return element.samples_size() || (store_histograms && element.histograms_size());
}

/// Calls `on_accepted` once the block is stored; for an async insert that is when its flush succeeds.
void insertBlock(Block block, StorageTimeSeries & storage, const ContextMutablePtr & context, std::function<void()> on_accepted)
{
    if (!block.rows())
    {
        on_accepted();
        return;
    }

    auto insert_query = make_intrusive<ASTInsertQuery>();
    insert_query->table_id = storage.getStorageID();
    insert_query->format = "Native";

    auto columns_ast = make_intrusive<ASTExpressionList>();
    for (const auto & name : block.getNames())
        columns_ast->children.emplace_back(make_intrusive<ASTIdentifier>(name));
    insert_query->columns = columns_ast;

    auto * queue = context->tryGetAsynchronousInsertQueue();
    const bool async_insert = queue && context->getSettingsRef()[Setting::async_insert];

    /// The `INSERT` text is generated by the server, so it is parsed as ClickHouse SQL without parser limits,
    /// regardless of the `dialect` and the parser limits a request may set through URL parameters.
    auto [ast, io] = executeQuery(
        insert_query->formatWithSecretsOneLine(), context, QueryFlags{.parse_server_owned_query_without_limits = true});
    try
    {
        if (async_insert)
        {
            auto result = queue->pushQueryWithBlock(ast, std::move(block), context, /*queued_data_tracker=*/ nullptr, std::move(on_accepted));
            if (result.status != AsynchronousInsertQueue::PushResult::OK)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected result of pushing a block to the asynchronous insert queue");

            io.resetPipeline(/*cancel=*/ true);

            /// `ASYNC_INSERT_FLUSH_TIMEOUT` is returned to the client as HTTP 503: the remote-write protocol
            /// treats 4xx statuses (other than 429) as permanent failures and drops the data without a retry,
            /// while the data here is still in the queue and its fate is unknown, so the status must be retryable.
            const auto timeout = saturatedMilliseconds(context->getSettingsRef()[Setting::wait_for_async_insert_timeout].totalMilliseconds());
            if (result.future.wait_for(timeout) == std::future_status::timeout)
                throw Exception(ErrorCodes::ASYNC_INSERT_FLUSH_TIMEOUT, "Wait for asynchronous insert timeout ({} ms) exceeded", timeout.count());

            const auto progress = result.future.get();
            if (auto process_list_element = context->getProcessListElement())
            {
                process_list_element->updateProgressIn(Progress(ReadProgress(progress.rows, progress.bytes)));
                process_list_element->updateProgressOut(Progress(WriteProgress(progress.rows, progress.bytes)));
            }
        }
        else
        {
            PushingPipelineExecutor executor(io.pipeline);
            executor.start();
            executor.push(std::move(block));
            executor.finish();
            on_accepted();
        }
    }
    catch (...)
    {
        io.onException();
        throw;
    }

    finishExecutedQuery(io, {});
}

}


/// The block to write being built from the elements of a request.
struct PrometheusRemoteWriteProtocol::Request
{
    Request(const StorageTimeSeries & storage, const ContextPtr & context)
        : metadata(storage.getInMemoryMetadataPtr(context, false))
        , store_histograms(storage.getStorageSettings()->hasHistogramsInSamples())
        , time_series(*metadata, TimeSeriesColumnNames::getOuterSamples(storage.getVersion()))
    {
        if (store_histograms)
            histograms.emplace(*metadata);
    }

    Block makeBlock()
    {
        const size_t num_time_series_rows = time_series.size();
        const size_t num_metadata_rows = metrics_metadata.size();
        Block block;
        if (num_time_series_rows)
            appendBlock(block, time_series.finish(num_metadata_rows));
        if (num_metadata_rows)
            appendBlock(block, makeMetricsMetadataBlock(metrics_metadata, num_time_series_rows, *metadata));
        if (histograms)
            appendBlock(block, histograms->finish(num_metadata_rows));
        return block;
    }

    const StorageMetadataHandle metadata;
    const bool store_histograms;
    TimeSeriesBlockBuilder time_series;
    std::optional<PrometheusHistogramsBlockBuilder> histograms;
    google::protobuf::RepeatedPtrField<prometheus::MetricMetadata> metrics_metadata;

    size_t num_time_series = 0;
    size_t num_histograms = 0;
    size_t num_exemplars = 0;

    /// The first error in the time series. `write` throws it, so that a body which fails to parse after it still gets
    /// `Cannot parse WriteRequest`, as when the whole request was parsed before writing.
    std::exception_ptr error;
};


PrometheusRemoteWriteProtocol::PrometheusRemoteWriteProtocol(
    StoragePtr time_series_storage_, const ContextMutablePtr & context_)
    : WithMutableContext(context_)
    , time_series_storage(storagePtrToTimeSeries(time_series_storage_))
    , log(getLogger("PrometheusRemoteWriteProtocol"))
{
    checkTimeSeriesVersionIsWritable(*time_series_storage);
    request = std::make_unique<Request>(*time_series_storage, getContext());
}

PrometheusRemoteWriteProtocol::~PrometheusRemoteWriteProtocol() = default;


void PrometheusRemoteWriteProtocol::addTimeSeries(const prometheus::TimeSeries & time_series)
{
    ++request->num_time_series;
    request->num_histograms += time_series.histograms_size();

    /// Exemplars are dropped from every series of the request: Prometheus sends each one in a series of its own without samples,
    /// which is not among the selected ones.
    request->num_exemplars += time_series.exemplars_size();

    if (request->error || !isTimeSeriesToWrite(time_series, request->store_histograms))
        return;
    try
    {
        request->time_series.add(time_series);
        if (request->histograms)
            request->histograms->add(time_series);
    }
    catch (...)
    {
        request->error = std::current_exception();
    }
}

void PrometheusRemoteWriteProtocol::addMetricMetadata(const prometheus::MetricMetadata & metric_metadata)
{
    *request->metrics_metadata.Add() = metric_metadata;
}


void PrometheusRemoteWriteProtocol::write()
{
    const auto storage_id = time_series_storage->getStorageID();
    const size_t num_time_series = request->num_time_series;
    const size_t num_metrics_metadata = request->metrics_metadata.size();
    const size_t num_exemplars = request->num_exemplars;
    LOG_TRACE(
        log,
        "{}: Writing {} time series and {} metrics metadata",
        storage_id.getNameForLogs(),
        num_time_series,
        num_metrics_metadata);

    if (!request->store_histograms)
        dropPrometheusHistograms(request->num_histograms, *time_series_storage);
    if (request->error)
        std::rethrow_exception(request->error);

    insertBlock(request->makeBlock(), *time_series_storage, getContext(), [num_exemplars]
    {
        if (num_exemplars)
            ProfileEvents::increment(ProfileEvents::PrometheusRemoteWriteDroppedExemplars, num_exemplars);
    });

    LOG_TRACE(
        log,
        "{}: {} time series and {} metrics metadata written, {} exemplars dropped",
        storage_id.getNameForLogs(),
        num_time_series,
        num_metrics_metadata,
        num_exemplars);
}

}

#endif
