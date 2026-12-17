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

/// The metric types of remote-write 2.0 have the same values as the ones of remote-write 1.0.
std::string_view metricTypeToString(io::prometheus::write::v2::Metadata::MetricType metric_type)
{
    return metricTypeToString(static_cast<prometheus::MetricMetadata::MetricType>(metric_type));
}

/// The time series of a request selected for writing (see `hasSamplesToWrite`).
template <typename TimeSeriesProto>
using SelectedTimeSeries = VectorWithMemoryTracking<const TimeSeriesProto *>;

/// The labels of the time series of a remote-write 1.0 request: each time series has the names and the values of its labels.
struct LabelsV1
{
    /// Calls `func(name, value)` for each label of a time series.
    template <typename Func>
    void forEachLabel(const prometheus::TimeSeries & time_series, Func && func) const
    {
        for (const auto & label : time_series.labels())
            func(std::string_view{label.name()}, std::string_view{label.value()});
    }
};

/// The labels of the time series of a remote-write 2.0 request: the request has its strings once, as symbols,
/// and `labels_refs` of a time series are the indexes of the name and the value of each label among the symbols.
class LabelsV2
{
public:
    explicit LabelsV2(const io::prometheus::write::v2::Request & request) : symbols(request.symbols()) { }

    /// Returns a symbol by a reference to it.
    std::string_view getSymbol(UInt32 ref) const
    {
        if (ref >= static_cast<UInt32>(symbols.size()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid Prometheus remote write v2 symbol reference {}", ref);
        return symbols[static_cast<int>(ref)];
    }

    /// Calls `func(name, value)` for each label of a time series. The number of `labels_refs` must be even.
    template <typename Func>
    void forEachLabel(const io::prometheus::write::v2::TimeSeries & time_series, Func && func) const
    {
        for (int i = 0; i < time_series.labels_refs_size(); i += 2)
            func(getSymbol(time_series.labels_refs(i)), getSymbol(time_series.labels_refs(i + 1)));
    }

private:
    const google::protobuf::RepeatedPtrField<std::string> & symbols;
};

template <typename TimeSeriesProto, typename Labels>
Block makeTimeSeriesBlock(
    const SelectedTimeSeries<TimeSeriesProto> & time_series,
    const Labels & labels,
    size_t num_metadata_rows,
    const StorageInMemoryMetadata & metadata,
    const String & samples_column_name)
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
        labels.forEachLabel(*element, [&](std::string_view name, std::string_view value)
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
                ErrorCodes::ILLEGAL_TIME_SERIES_TAGS,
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

/// The metadata of a metric family as a request of either version of the protocol tells it.
struct MetricsMetadataRow
{
    std::string_view metric_family_name;
    std::string_view type;
    std::string_view unit;
    std::string_view help;
};

Block makeMetricsMetadataBlock(
    std::span<const MetricsMetadataRow> metrics_metadata,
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
        metric_family_column->insertData(element.metric_family_name.data(), element.metric_family_name.size());
        type_column->insertData(element.type.data(), element.type.size());
        unit_column->insertData(element.unit.data(), element.unit.size());
        help_column->insertData(element.help.data(), element.help.size());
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

/// Makes the block to insert from the time series of a request selected for writing and from its metrics metadata:
/// a row per time series, then a row per metric family.
template <typename TimeSeriesProto, typename Labels>
Block makeBlock(
    const SelectedTimeSeries<TimeSeriesProto> & time_series,
    const Labels & labels,
    std::span<const MetricsMetadataRow> metrics_metadata,
    const StorageInMemoryMetadata & metadata,
    const String & samples_column_name,
    bool store_histograms)
{
    Block block;
    if (!time_series.empty())
        appendBlock(block, makeTimeSeriesBlock(time_series, labels, metrics_metadata.size(), metadata, samples_column_name));
    if (!metrics_metadata.empty())
        appendBlock(block, makeMetricsMetadataBlock(metrics_metadata, time_series.size(), metadata));
    if (store_histograms)
        appendBlock(block, makePrometheusHistogramsBlock(time_series, metrics_metadata.size(), metadata));
    return block;
}

/// Whether a time series of a request gets a row: whether it has a sample the table stores. A series without one would
/// get a row of the "tags" table only - a phantom series discoverable through `timeSeriesTags` and the labels API with
/// nothing to read. That is a series with histograms only when the table stores no histograms (a version before
/// `TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS`, see `dropPrometheusHistograms`), or a series sent without any sample.
template <typename TimeSeriesProto>
bool hasSamplesToWrite(const TimeSeriesProto & time_series, bool store_histograms)
{
    return time_series.samples_size() || (store_histograms && time_series.histograms_size());
}

/// The time series of a remote-write 1.0 request to write, one row each.
SelectedTimeSeries<prometheus::TimeSeries> selectTimeSeriesToWrite(
    const google::protobuf::RepeatedPtrField<prometheus::TimeSeries> & time_series, bool store_histograms)
{
    SelectedTimeSeries<prometheus::TimeSeries> selected;
    selected.reserve(time_series.size());
    for (const auto & element : time_series)
    {
        if (hasSamplesToWrite(element, store_histograms))
            selected.push_back(&element);
    }
    return selected;
}

/// The metrics metadata of a remote-write 1.0 request.
VectorWithMemoryTracking<MetricsMetadataRow> getMetricsMetadata(
    const google::protobuf::RepeatedPtrField<prometheus::MetricMetadata> & metrics_metadata)
{
    VectorWithMemoryTracking<MetricsMetadataRow> rows;
    rows.reserve(metrics_metadata.size());
    for (const auto & element : metrics_metadata)
        rows.emplace_back(element.metric_family_name(), metricTypeToString(element.type()), element.unit(), element.help());
    return rows;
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

/// Checks a time series of a remote-write 2.0 request and returns its metric name: the value of its first label `__name__`
/// with a non-empty value. Throws `BAD_ARGUMENTS`, which a sender doesn't retry, if the time series is invalid
/// or has something a `TimeSeries` table doesn't store: exemplars, start timestamps.
std::string_view checkTimeSeries(const io::prometheus::write::v2::TimeSeries & time_series, const LabelsV2 & labels)
{
    if (time_series.exemplars_size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 exemplars are not supported");
    if (time_series.samples().empty() && time_series.histograms().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 time series must contain samples or histograms");
    if (!time_series.samples().empty() && !time_series.histograms().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 time series cannot contain both samples and histograms");
    if (time_series.labels_refs_size() % 2 != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 labels_refs size must be even");

    std::string_view metric_name;
    labels.forEachLabel(time_series, [&](std::string_view name, std::string_view value)
    {
        if (metric_name.empty() && (name == TimeSeriesTagNames::MetricName))
            metric_name = value;
    });
    if (metric_name.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Metric name is missing: a time series has no `{}` label with a non-empty value",
            TimeSeriesTagNames::MetricName);

    for (const auto & sample : time_series.samples())
    {
        if (sample.start_timestamp())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 sample start timestamps are not supported");
    }
    for (const auto & histogram : time_series.histograms())
    {
        if (histogram.start_timestamp())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Prometheus remote write v2 histogram start timestamps are not supported");
    }

    return metric_name;
}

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
    {
        size_t num_histograms = 0;
        for (const auto & element : time_series)
            num_histograms += element.histograms_size();
        dropPrometheusHistograms(num_histograms, *time_series_storage);
    }

    const auto selected_time_series = selectTimeSeriesToWrite(time_series, store_histograms);
    auto block = makeBlock(
        selected_time_series, LabelsV1{}, getMetricsMetadata(metrics_metadata), *metadata, samples_column_name, store_histograms);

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
    const LabelsV2 labels{request};
    const bool store_histograms = time_series_storage->getStorageSettings()->hasHistogramsInSamples();

    /// The whole request is checked before anything is written, so an invalid time series leaves no partial data behind.
    WrittenCounts written;
    SelectedTimeSeries<io::prometheus::write::v2::TimeSeries> selected_time_series;
    selected_time_series.reserve(request.timeseries_size());
    VectorWithMemoryTracking<MetricsMetadataRow> metrics_metadata;

    for (const auto & element : request.timeseries())
    {
        const std::string_view metric_name = checkTimeSeries(element, labels);

        written.samples += element.samples_size();
        if (store_histograms)
            written.histograms += element.histograms_size();
        else
            written.dropped_histograms += element.histograms_size();

        const bool is_selected = hasSamplesToWrite(element, store_histograms);
        if (is_selected)
            selected_time_series.push_back(&element);

        /// A time series carries the metadata of its metric, which is written with the time series only.
        if (element.has_metadata())
        {
            const auto & element_metadata = element.metadata();
            const std::string_view unit = labels.getSymbol(element_metadata.unit_ref());
            const std::string_view help = labels.getSymbol(element_metadata.help_ref());
            if (is_selected)
                metrics_metadata.emplace_back(metric_name, metricTypeToString(element_metadata.type()), unit, help);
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
    auto block = makeBlock(selected_time_series, labels, metrics_metadata, *metadata, samples_column_name, store_histograms);
    if (!store_histograms)
        dropPrometheusHistograms(written.dropped_histograms, *time_series_storage);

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
