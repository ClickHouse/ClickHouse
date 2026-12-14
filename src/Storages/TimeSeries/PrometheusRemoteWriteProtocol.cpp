#include <Storages/TimeSeries/PrometheusRemoteWriteProtocol.h>

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>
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
#include <prompb/io/prometheus/write/v2/types.pb.h>

#include <chrono>
#include <span>
#include <vector>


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
    extern const int BAD_ARGUMENTS;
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

std::string_view metricTypeToString(io::prometheus::write::v2::Metadata::MetricType metric_type)
{
    return metricTypeToString(static_cast<prometheus::MetricMetadata::MetricType>(metric_type));
}

template <typename TimeSeriesProto, typename ForEachLabel>
Block makeTimeSeriesBlock(
    std::span<const TimeSeriesProto * const> time_series,
    size_t num_metadata_rows,
    const StorageInMemoryMetadata & metadata,
    const String & samples_column_name,
    ForEachLabel && for_each_label,
    int missing_metric_name_error_code = ErrorCodes::ILLEGAL_TIME_SERIES_TAGS)
{
    const size_t num_rows = time_series.size() + num_metadata_rows;

    const auto metric_name_type = metadata.columns.get(TimeSeriesColumnNames::MetricName).type;
    auto metric_name_column = metric_name_type->createColumn();
    metric_name_column->reserve(num_rows);

    const auto tags_type = typeid_cast<boost::intrusive_ptr<const DataTypeMap>>(metadata.columns.get(TimeSeriesColumnNames::Tags).type);
    if (!tags_type)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have a Map type", TimeSeriesColumnNames::Tags);
    auto tags_names = tags_type->getKeyType()->createColumn();
    auto tags_values = tags_type->getValueType()->createColumn();
    auto tags_offsets = ColumnArray::ColumnOffsets::create();
    tags_offsets->reserve(num_rows);

    const auto time_series_type
        = typeid_cast<boost::intrusive_ptr<const DataTypeArray>>(metadata.columns.get(samples_column_name).type);
    if (!time_series_type)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have an Array type", samples_column_name);
    auto [timestamp_type, value_type] = splitTimeSeriesType(time_series_type);
    auto timestamps = timestamp_type->createColumn();
    auto values = value_type->createColumn();
    auto time_series_offsets = ColumnArray::ColumnOffsets::create();
    time_series_offsets->reserve(num_rows);

    for (const auto * element : time_series)
    {
        std::string_view metric_name;
        bool has_metric_name = false;
        for_each_label(*element, [&](std::string_view name, std::string_view value)
        {
            if (!has_metric_name && name == TimeSeriesTagNames::MetricName && !value.empty())
            {
                metric_name = value;
                has_metric_name = true;
            }
            else
            {
                tags_names->insertData(name.data(), name.size());
                tags_values->insertData(value.data(), value.size());
            }
        });
        if (metric_name.empty())
            throw Exception(
                missing_metric_name_error_code,
                "Metric name is missing: a time series has no `{}` label with a non-empty value",
                TimeSeriesTagNames::MetricName);
        metric_name_column->insertData(metric_name.data(), metric_name.size());
        tags_offsets->insert(tags_names->size());

        for (const auto & sample : element->samples())
        {
            insertMillisecondsAsTimeSeriesTimestamp(sample.timestamp(), *timestamps);
            values->insert(sample.value());
        }
        time_series_offsets->insert(timestamps->size());
    }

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

Block makeTimeSeriesBlock(
    std::span<const prometheus::TimeSeries * const> time_series,
    size_t num_metadata_rows,
    const StorageInMemoryMetadata & metadata,
    const String & samples_column_name)
{
    return makeTimeSeriesBlock(
        time_series,
        num_metadata_rows,
        metadata,
        samples_column_name,
        [](const prometheus::TimeSeries & element, const auto & add_label)
        {
            for (const auto & label : element.labels())
                add_label(label.name(), label.value());
        });
}

template <typename MetadataRange>
Block makeMetricsMetadataBlock(
    const MetadataRange & metrics_metadata,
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

Block makeBlock(
    std::span<const prometheus::TimeSeries * const> time_series,
    const google::protobuf::RepeatedPtrField<prometheus::MetricMetadata> & metrics_metadata,
    const StorageInMemoryMetadata & metadata,
    const String & samples_column_name)
{
    Block block;
    if (!time_series.empty())
    {
        appendBlock(
            block,
            makeTimeSeriesBlock(time_series, metrics_metadata.size(), metadata, samples_column_name));
    }
    if (!metrics_metadata.empty())
    {
        appendBlock(
            block,
            makeMetricsMetadataBlock(metrics_metadata, time_series.size(), metadata));
    }
    return block;
}

/// The time series of a request to write, one row each: those with a sample the table stores. A series without one would
/// get a row of the "tags" table only - a phantom series discoverable through `timeSeriesTags` and the labels API with
/// nothing to read. That is a series with histograms only when the table stores no histograms (a version before
/// `TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS`, see `dropPrometheusHistograms`), or a series sent without any sample.
std::vector<const prometheus::TimeSeries *> selectTimeSeriesToWrite(
    const google::protobuf::RepeatedPtrField<prometheus::TimeSeries> & time_series, bool store_histograms)
{
    std::vector<const prometheus::TimeSeries *> selected;
    selected.reserve(time_series.size());
    for (const auto & element : time_series)
    {
        if (element.samples_size() || (store_histograms && element.histograms_size()))
            selected.push_back(&element);
    }
    return selected;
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

struct V2MetricsMetadata
{
    std::string_view metric_family_name_value;
    io::prometheus::write::v2::Metadata::MetricType type_value;
    std::string_view unit_value;
    std::string_view help_value;

    [[nodiscard]] std::string_view metric_family_name() const { return metric_family_name_value; }
    [[nodiscard]] io::prometheus::write::v2::Metadata::MetricType type() const { return type_value; }
    [[nodiscard]] std::string_view unit() const { return unit_value; }
    [[nodiscard]] std::string_view help() const { return help_value; }
};

}


PrometheusRemoteWriteProtocol::PrometheusRemoteWriteProtocol(
    StoragePtr time_series_storage_, const ContextMutablePtr & context_)
    : WithMutableContext(context_)
    , time_series_storage(storagePtrToTimeSeries(time_series_storage_))
    , log(getLogger("PrometheusRemoteWriteProtocol"))
{
    checkTimeSeriesVersionIsWritable(*time_series_storage);
}

PrometheusRemoteWriteProtocol::~PrometheusRemoteWriteProtocol() = default;


void PrometheusRemoteWriteProtocol::write(
    const google::protobuf::RepeatedPtrField<prometheus::TimeSeries> & time_series,
    const google::protobuf::RepeatedPtrField<prometheus::MetricMetadata> & metrics_metadata)
{
    const auto storage_id = time_series_storage->getStorageID();
    LOG_TRACE(
        log,
        "{}: Writing {} time series and {} metrics metadata",
        storage_id.getNameForLogs(),
        time_series.size(),
        metrics_metadata.size());

    auto metadata = time_series_storage->getInMemoryMetadataPtr(getContext(), false);
    const auto version = time_series_storage->getVersion();
    const auto * samples_column_name = TimeSeriesColumnNames::getOuterSamples(version);
    const bool store_histograms = time_series_storage->getStorageSettings()->hasHistogramsInSamples();
    if (!store_histograms)
        dropPrometheusHistograms(time_series, *time_series_storage);

    const auto selected_time_series = selectTimeSeriesToWrite(time_series, store_histograms);
    auto block = makeBlock(selected_time_series, metrics_metadata, *metadata, samples_column_name);
    if (store_histograms)
        appendBlock(block, makePrometheusHistogramsBlock(selected_time_series, metrics_metadata.size(), *metadata));

    /// Exemplars are dropped from every series of the request: Prometheus sends each one in a series of its own without samples,
    /// which is not among the selected ones.
    size_t num_exemplars = 0;
    for (const auto & element : time_series)
        num_exemplars += element.exemplars_size();

    insertBlock(std::move(block), *time_series_storage, getContext(), [num_exemplars]
    {
        if (num_exemplars)
            ProfileEvents::increment(ProfileEvents::PrometheusRemoteWriteDroppedExemplars, num_exemplars);
    });

    LOG_TRACE(
        log,
        "{}: {} time series and {} metrics metadata written, {} exemplars dropped",
        storage_id.getNameForLogs(),
        time_series.size(),
        metrics_metadata.size(),
        num_exemplars);
}

PrometheusRemoteWriteProtocol::WrittenCounts PrometheusRemoteWriteProtocol::write(const io::prometheus::write::v2::Request & request)
{
    const auto & symbols = request.symbols();
    const auto lookup = [&](UInt32 ref) -> const std::string &
    {
        if (ref >= static_cast<UInt32>(symbols.size()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid Prometheus remote write v2 symbol reference {}", ref);
        return symbols[static_cast<int>(ref)];
    };

    const bool store_histograms = time_series_storage->getStorageSettings()->hasHistogramsInSamples();
    WrittenCounts written;
    VectorWithMemoryTracking<const io::prometheus::write::v2::TimeSeries *> selected_time_series;
    selected_time_series.reserve(request.timeseries_size());
    VectorWithMemoryTracking<V2MetricsMetadata> metrics_metadata;

    for (const auto & element : request.timeseries())
    {
        if (element.exemplars_size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 exemplars are not supported");
        if (element.samples().empty() && element.histograms().empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 time series must contain samples or histograms");
        if (!element.samples().empty() && !element.histograms().empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 time series cannot contain both samples and histograms");
        if (element.labels_refs_size() % 2 != 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 labels_refs size must be even");

        std::string_view metric_name;
        for (int i = 0; i < element.labels_refs_size(); i += 2)
        {
            const auto & name = lookup(element.labels_refs(i));
            const auto & value = lookup(element.labels_refs(i + 1));
            if (metric_name.empty() && name == TimeSeriesTagNames::MetricName && !value.empty())
                metric_name = value;
        }
        if (metric_name.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Metric name is missing: a time series has no `{}` label with a non-empty value",
                TimeSeriesTagNames::MetricName);

        for (const auto & sample : element.samples())
        {
            if (sample.start_timestamp())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 sample start timestamps are not supported");
            ++written.samples;
        }
        for (const auto & histogram : element.histograms())
        {
            if (histogram.start_timestamp())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 histogram start timestamps are not supported");
            if (store_histograms)
                ++written.histograms;
            else
                ++written.dropped_histograms;
        }

        const bool is_selected = element.samples_size() || (store_histograms && element.histograms_size());
        if (is_selected)
            selected_time_series.push_back(&element);

        if (element.has_metadata())
        {
            const auto & element_metadata = element.metadata();
            const auto & unit = lookup(element_metadata.unit_ref());
            const auto & help = lookup(element_metadata.help_ref());
            if (is_selected)
                metrics_metadata.emplace_back(metric_name, element_metadata.type(), unit, help);
        }
    }

    const auto storage_id = time_series_storage->getStorageID();
    LOG_TRACE(
        log,
        "{}: Writing {} time series and {} metrics metadata",
        storage_id.getNameForLogs(),
        selected_time_series.size(),
        metrics_metadata.size());

    auto metadata = time_series_storage->getInMemoryMetadataPtr(getContext(), false);
    const auto * samples_column_name = TimeSeriesColumnNames::getOuterSamples(time_series_storage->getVersion());

    Block block;
    if (!selected_time_series.empty())
    {
        appendBlock(
            block,
            makeTimeSeriesBlock(
                std::span<const io::prometheus::write::v2::TimeSeries * const>(selected_time_series),
                metrics_metadata.size(),
                *metadata,
                samples_column_name,
                [&](const io::prometheus::write::v2::TimeSeries & element, const auto & add_label)
                {
                    for (int i = 0; i < element.labels_refs_size(); i += 2)
                        add_label(lookup(element.labels_refs(i)), lookup(element.labels_refs(i + 1)));
                },
                ErrorCodes::BAD_ARGUMENTS));
    }
    if (!metrics_metadata.empty())
        appendBlock(block, makeMetricsMetadataBlock(metrics_metadata, selected_time_series.size(), *metadata));
    if (store_histograms)
        appendBlock(block, makePrometheusHistogramsBlock(selected_time_series, metrics_metadata.size(), *metadata));
    else
        dropPrometheusHistograms(request.timeseries(), *time_series_storage);

    insertBlock(std::move(block), *time_series_storage, getContext(), [] {});

    LOG_TRACE(
        log,
        "{}: {} time series and {} metrics metadata written",
        storage_id.getNameForLogs(),
        selected_time_series.size(),
        metrics_metadata.size());
    return written;
}

}

#endif
