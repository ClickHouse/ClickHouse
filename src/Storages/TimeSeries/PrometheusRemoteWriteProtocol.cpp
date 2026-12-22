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
#include <Storages/TimeSeries/TimeSeriesMetricFamilyName.h>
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

std::string_view metricTypeToString(io::prometheus::write::v2::Metadata::MetricType metric_type)
{
    using namespace std::literals;
    using Metadata = io::prometheus::write::v2::Metadata;
    switch (metric_type)
    {
        case Metadata::METRIC_TYPE_UNSPECIFIED: return "unknown"sv;
        case Metadata::METRIC_TYPE_COUNTER: return "counter"sv;
        case Metadata::METRIC_TYPE_GAUGE: return "gauge"sv;
        case Metadata::METRIC_TYPE_HISTOGRAM: return "histogram"sv;
        case Metadata::METRIC_TYPE_GAUGEHISTOGRAM: return "gaugehistogram"sv;
        case Metadata::METRIC_TYPE_SUMMARY: return "summary"sv;
        case Metadata::METRIC_TYPE_INFO: return "info"sv;
        case Metadata::METRIC_TYPE_STATESET: return "stateset"sv;
        default: break;
    }
    return "";
}

template <typename TimeSeriesProto>
using SelectedTimeSeries = VectorWithMemoryTracking<const TimeSeriesProto *>;

/// The labels of a remote-write 1.0 time series.
struct LabelsV1
{
    using TimeSeries = prometheus::TimeSeries;

    template <typename Func>
    void forEachLabel(const TimeSeries & time_series, Func && func) const
    {
        for (const auto & label : time_series.labels())
            func(std::string_view{label.name()}, std::string_view{label.value()});
    }
};

/// The strings of a remote-write 2.0 request. Its time series refer to them by index.
class SymbolsV2
{
public:
    explicit SymbolsV2(const io::prometheus::write::v2::Request & request) : symbols(request.symbols())
    {
        /// An unset reference is 0, so the first symbol must be empty.
        if (!symbols.empty() && !symbols[0].empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The symbols of a remote-write 2.0 request must start with an empty string");
    }

    [[nodiscard]] std::string_view operator[](UInt32 ref) const
    {
        if (ref >= static_cast<UInt32>(symbols.size()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A remote-write 2.0 request refers to the symbol {}, and it has {} symbols", ref, symbols.size());
        return symbols[static_cast<int>(ref)];
    }

private:
    const google::protobuf::RepeatedPtrField<std::string> & symbols;
};

/// The labels of a remote-write 2.0 time series. Its `labels_refs` are pairs of references to the symbols of the request.
struct LabelsV2
{
    using TimeSeries = io::prometheus::write::v2::TimeSeries;

    const SymbolsV2 & symbols;

    template <typename Func>
    void forEachLabel(const TimeSeries & time_series, Func && func) const
    {
        const auto & refs = time_series.labels_refs();
        if (refs.size() % 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A time series of a remote-write 2.0 request has an odd number of `labels_refs`: {}", refs.size());
        for (int i = 0; i < refs.size(); i += 2)
            func(symbols[refs[i]], symbols[refs[i + 1]]);
    }

    /// Checks the references of a time series which is not written.
    void check(const TimeSeries & time_series) const
    {
        forEachLabel(time_series, [](std::string_view, std::string_view) {});
    }
};

bool isMetricName(std::string_view label_name, std::string_view label_value)
{
    return (label_name == TimeSeriesTagNames::MetricName) && !label_value.empty();
}

[[noreturn]] void throwMetricNameIsMissing()
{
    throw Exception(
        ErrorCodes::ILLEGAL_TIME_SERIES_TAGS,
        "Metric name is missing: a time series has no `{}` label with a non-empty value",
        TimeSeriesTagNames::MetricName);
}

template <typename Labels>
Block makeTimeSeriesBlock(
    const SelectedTimeSeries<typename Labels::TimeSeries> & time_series,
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
            if (!has_metric_name && isMetricName(name, value))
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
        if (!has_metric_name)
            throwMetricNameIsMissing();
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

/// Nothing is written if this throws.
template <typename Labels>
Block makeBlock(
    const SelectedTimeSeries<typename Labels::TimeSeries> & time_series,
    const Labels & labels,
    std::span<const MetricsMetadataRow> metrics_metadata,
    const StorageTimeSeries & storage,
    const ContextPtr & context)
{
    auto metadata = storage.getInMemoryMetadataPtr(context, false);
    const auto * samples_column_name = TimeSeriesColumnNames::getOuterSamples(storage.getVersion());

    Block block;
    if (!time_series.empty())
        appendBlock(block, makeTimeSeriesBlock(time_series, labels, metrics_metadata.size(), *metadata, samples_column_name));
    if (!metrics_metadata.empty())
        appendBlock(block, makeMetricsMetadataBlock(metrics_metadata, time_series.size(), *metadata));
    if (storage.getStorageSettings()->hasHistogramsInSamples())
        appendBlock(block, makePrometheusHistogramsBlock(time_series, metrics_metadata.size(), *metadata));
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

VectorWithMemoryTracking<MetricsMetadataRow> getMetricsMetadata(
    const google::protobuf::RepeatedPtrField<prometheus::MetricMetadata> & metrics_metadata)
{
    VectorWithMemoryTracking<MetricsMetadataRow> rows;
    rows.reserve(metrics_metadata.size());
    for (const auto & element : metrics_metadata)
    {
        rows.push_back({
            .metric_family_name = element.metric_family_name(),
            .type = metricTypeToString(element.type()),
            .unit = element.unit(),
            .help = element.help()});
    }
    return rows;
}

/// Prometheus puts an empty metadata into every time series by default.
/// A row made from it would replace the real metadata of the family.
void addMetricsMetadata(
    const io::prometheus::write::v2::TimeSeries & time_series,
    const LabelsV2 & labels,
    VectorWithMemoryTracking<MetricsMetadataRow> & metrics_metadata)
{
    if (!time_series.has_metadata())
        return;

    const auto & time_series_metadata = time_series.metadata();
    const std::string_view unit = labels.symbols[time_series_metadata.unit_ref()];
    const std::string_view help = labels.symbols[time_series_metadata.help_ref()];
    if ((time_series_metadata.type() == io::prometheus::write::v2::Metadata::METRIC_TYPE_UNSPECIFIED) && unit.empty() && help.empty())
        return;

    /// The request doesn't name the family, and only the samples tell whether a histogram is a native one.
    /// So a time series without samples names no family.
    if (!time_series.samples_size() && !time_series.histograms_size())
        return;

    std::string_view metric_name;
    bool has_quantile = false;
    labels.forEachLabel(time_series, [&](std::string_view name, std::string_view value)
    {
        if (metric_name.empty() && isMetricName(name, value))
            metric_name = value;
        else if (name == "quantile")
            has_quantile = true;
    });
    if (metric_name.empty())
        throwMetricNameIsMissing();

    /// A native histogram and a quantile of a summary are named like their family,
    /// the other time series of a histogram or of a summary have a suffix.
    const bool is_summary = time_series_metadata.type() == io::prometheus::write::v2::Metadata::METRIC_TYPE_SUMMARY;
    const bool named_like_family = time_series.histograms_size() || (is_summary && has_quantile);
    const std::string_view type = metricTypeToString(time_series_metadata.type());
    metrics_metadata.push_back({
        .metric_family_name = named_like_family ? metric_name : removeTimeSeriesMetricFamilySuffix(metric_name, type),
        .type = type,
        .unit = unit,
        .help = help});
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
    const bool store_histograms = time_series_storage->getStorageSettings()->hasHistogramsInSamples();

    /// Exemplars are dropped from every series of the request: Prometheus sends each one in a series of its own without samples,
    /// which is not among the selected ones.
    size_t num_dropped_histograms = 0;
    size_t num_exemplars = 0;
    for (const auto & element : time_series)
    {
        if (!store_histograms)
            num_dropped_histograms += element.histograms_size();
        num_exemplars += element.exemplars_size();
    }

    const auto selected_time_series = selectTimeSeriesToWrite(time_series, store_histograms);
    const auto metadata_rows = getMetricsMetadata(metrics_metadata);
    auto block = makeBlock(selected_time_series, LabelsV1{}, metadata_rows, *time_series_storage, getContext());
    insert(std::move(block), selected_time_series.size(), metadata_rows.size(), num_dropped_histograms, num_exemplars);
}

PrometheusRemoteWriteProtocol::WrittenCounts
PrometheusRemoteWriteProtocol::write(const io::prometheus::write::v2::Request & request, bool & insert_started)
{
    const SymbolsV2 symbols{request};
    const LabelsV2 labels{symbols};
    const bool store_histograms = time_series_storage->getStorageSettings()->hasHistogramsInSamples();

    WrittenCounts written;
    SelectedTimeSeries<io::prometheus::write::v2::TimeSeries> selected_time_series;
    selected_time_series.reserve(request.timeseries_size());
    VectorWithMemoryTracking<MetricsMetadataRow> metrics_metadata;

    /// Start timestamps and exemplars are not stored, as with remote-write 1.0.
    for (const auto & element : request.timeseries())
    {
        written.samples += element.samples_size();
        if (store_histograms)
            written.histograms += element.histograms_size();
        else
            written.dropped_histograms += element.histograms_size();
        written.dropped_exemplars += element.exemplars_size();

        if (hasSamplesToWrite(element, store_histograms))
            selected_time_series.push_back(&element);
        else
            labels.check(element);

        addMetricsMetadata(element, labels, metrics_metadata);
    }

    auto block = makeBlock(selected_time_series, labels, metrics_metadata, *time_series_storage, getContext());

    insert_started = true;
    insert(
        std::move(block), selected_time_series.size(), metrics_metadata.size(), written.dropped_histograms, written.dropped_exemplars);

    return written;
}

void PrometheusRemoteWriteProtocol::insert(
    Block block, size_t num_time_series, size_t num_metrics_metadata, size_t num_dropped_histograms, size_t num_dropped_exemplars)
{
    const auto storage_id = time_series_storage->getStorageID();
    LOG_TRACE(
        log,
        "{}: Writing {} time series and {} metrics metadata",
        storage_id.getNameForLogs(),
        num_time_series,
        num_metrics_metadata);

    dropPrometheusHistograms(num_dropped_histograms, *time_series_storage);

    insertBlock(std::move(block), *time_series_storage, getContext(), [num_dropped_exemplars]
    {
        if (num_dropped_exemplars)
            ProfileEvents::increment(ProfileEvents::PrometheusRemoteWriteDroppedExemplars, num_dropped_exemplars);
    });

    LOG_TRACE(
        log,
        "{}: {} time series and {} metrics metadata written, {} exemplars dropped",
        storage_id.getNameForLogs(),
        num_time_series,
        num_metrics_metadata,
        num_dropped_exemplars);
}

}

#endif
