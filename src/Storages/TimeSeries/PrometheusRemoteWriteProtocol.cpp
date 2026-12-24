#include <Storages/TimeSeries/PrometheusRemoteWriteProtocol.h>

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/ProfileEvents.h>
#include <Common/StringWithMemoryTracking.h>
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

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/wire_format_lite.h>
#include <prompb/remote.pb.h>

#include <algorithm>
#include <chrono>
#include <exception>
#include <limits>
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
    extern const int INCORRECT_DATA;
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

[[noreturn]] NO_INLINE void throwMetricNameIsMissing()
{
    throw Exception(
        ErrorCodes::ILLEGAL_TIME_SERIES_TAGS,
        "Metric name is missing: a time series has no `{}` label with a non-empty value",
        TimeSeriesTagNames::MetricName);
}

/// Builds the outer columns `metric_name`, `tags` and the samples of a TimeSeries table as a request is read: one row per
/// time series which has something to store (see `finishRow`), then the rows of the metadata (see `finish`).
class TimeSeriesBlockBuilder
{
public:
    TimeSeriesBlockBuilder(const StorageInMemoryMetadata & metadata, const String & samples_column_name_)
        : samples_column_name(samples_column_name_)
    {
        /// The outer columns have these types in every table, see `generateOuterColumns`.
        metric_name_type = metadata.columns.get(TimeSeriesColumnNames::MetricName).type;
        if (!isString(metric_name_type))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have the String type", TimeSeriesColumnNames::MetricName);

        tags_type = typeid_cast<boost::intrusive_ptr<const DataTypeMap>>(metadata.columns.get(TimeSeriesColumnNames::Tags).type);
        if (!tags_type || !isString(tags_type->getKeyType()) || !isString(tags_type->getValueType()))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have the Map(String, String) type", TimeSeriesColumnNames::Tags);

        time_series_type = typeid_cast<boost::intrusive_ptr<const DataTypeArray>>(metadata.columns.get(samples_column_name).type);
        if (!time_series_type)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column `{}` must have an Array type", samples_column_name);
        auto [timestamp_type, value_type] = splitTimeSeriesType(time_series_type);
        timestamps = timestamp_type->createColumn();
        if (auto * datetime64 = typeid_cast<ColumnDecimal<DateTime64> *>(timestamps.get()); datetime64 && datetime64->getScale() == 3)
            millisecond_timestamps = datetime64;
        values = value_type->createColumn();
        float64_values = typeid_cast<ColumnFloat64 *>(values.get());
    }

    /// The number of rows of time series.
    [[nodiscard]] size_t size() const { return tags_offsets->size(); }

    /// Adds a label of the time series being read.
    void ALWAYS_INLINE addLabel(std::string_view name, std::string_view value)
    {
        if (!has_metric_name && name == TimeSeriesTagNames::MetricName && !value.empty())
        {
            metric_names->insertData(value.data(), value.size());
            has_metric_name = true;
        }
        else
        {
            tags_names->insertData(name.data(), name.size());
            tags_values->insertData(value.data(), value.size());
        }
    }

    /// Adds a sample of the time series being read.
    void ALWAYS_INLINE addSample(Int64 timestamp_ms, Float64 value)
    {
        if (millisecond_timestamps)
            millisecond_timestamps->getData().push_back(DateTime64{timestamp_ms});
        else
            insertMillisecondsAsTimeSeriesTimestamp(timestamp_ms, *timestamps);
        if (float64_values)
            float64_values->getData().push_back(value);
        else
            values->insert(value);
    }

    /// Ends the time series being read and returns whether it got a row: whether it has a sample the table stores, a float
    /// one or a histogram (`has_histograms`). A series without one would get a row of the "tags" table only - a phantom series
    /// discoverable through `timeSeriesTags` and the labels API with nothing to read - so its labels are removed. That is
    /// a series sent without any sample, or with histograms only when the table stores none (see `dropPrometheusHistograms`).
    [[nodiscard]] bool finishRow(bool has_histograms)
    {
        const auto & offsets = time_series_offsets->getData();
        if (!has_histograms && timestamps->size() == (offsets.empty() ? 0 : offsets.back()))
        {
            discardRow();
            return false;
        }

        if (!has_metric_name)
            throwMetricNameIsMissing();
        has_metric_name = false;
        tags_offsets->getData().push_back(tags_names->size());
        time_series_offsets->getData().push_back(timestamps->size());
        return true;
    }

    /// Returns the columns with `num_metadata_rows` rows without a time series after the added ones.
    Block finish(size_t num_metadata_rows)
    {
        const size_t num_rows = size() + num_metadata_rows;
        metric_names->insertManyDefaults(num_metadata_rows);
        tags_offsets->getData().resize_fill(num_rows, tags_names->size());
        time_series_offsets->getData().resize_fill(num_rows, timestamps->size());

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
        block.insert(ColumnWithTypeAndName{std::move(metric_names), metric_name_type, TimeSeriesColumnNames::MetricName});
        block.insert(ColumnWithTypeAndName{std::move(tags_column), tags_type, TimeSeriesColumnNames::Tags});
        block.insert(ColumnWithTypeAndName{std::move(time_series_column), time_series_type, samples_column_name});
        return block;
    }

private:
    /// Removes the labels of the time series being read, which has no samples.
    void discardRow()
    {
        if (has_metric_name)
            metric_names->popBack(1);
        has_metric_name = false;
        const auto & offsets = tags_offsets->getData();
        if (const size_t num_tags = tags_names->size() - (offsets.empty() ? 0 : offsets.back()))
        {
            tags_names->popBack(num_tags);
            tags_values->popBack(num_tags);
        }
    }

    const String samples_column_name;
    DataTypePtr metric_name_type;
    ColumnString::MutablePtr metric_names = ColumnString::create();
    boost::intrusive_ptr<const DataTypeMap> tags_type;
    ColumnString::MutablePtr tags_names = ColumnString::create();
    ColumnString::MutablePtr tags_values = ColumnString::create();
    ColumnArray::ColumnOffsets::MutablePtr tags_offsets = ColumnArray::ColumnOffsets::create();
    boost::intrusive_ptr<const DataTypeArray> time_series_type;
    MutableColumnPtr timestamps;
    /// `timestamps` if they are `DateTime64(3)`, which stores the milliseconds of a sample as they are sent.
    ColumnDecimal<DateTime64> * millisecond_timestamps = nullptr;
    MutableColumnPtr values;
    /// `values` if the values are `Float64`.
    ColumnFloat64 * float64_values = nullptr;
    ColumnArray::ColumnOffsets::MutablePtr time_series_offsets = ColumnArray::ColumnOffsets::create();

    /// Whether the time series being read has its metric name in `metric_names`.
    bool has_metric_name = false;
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

using google::protobuf::io::CodedInputStream;
using google::protobuf::internal::WireFormatLite;

constexpr UInt32 makeLengthDelimitedTag(int field_number)
{
    return WireFormatLite::MakeTag(field_number, WireFormatLite::WIRETYPE_LENGTH_DELIMITED);
}

/// Reads an element of a repeated message field with `read_fields`, which reads the fields up to the end of the element,
/// as the generated parser does.
template <typename ReadFields>
bool readElement(CodedInputStream & input, ReadFields && read_fields)
{
    int length = 0;
    if (!input.ReadVarintSizeAsInt(&length))
        return false;
    /// Reading the fields also stops at the end of the body, and at the end of the enclosing element if this one claims
    /// to be longer (`PushLimit` keeps the outer limit then), so the element must end exactly at its own end.
    const Int64 end = static_cast<Int64>(input.CurrentPosition()) + length;
    const auto [limit, recursion_budget] = input.IncrementRecursionDepthAndPushLimit(length);
    if (recursion_budget < 0 || !read_fields() || input.CurrentPosition() != end)
        return false;
    /// False if the element ended on a zero tag.
    return input.DecrementRecursionDepthAndPopLimit(limit);
}

/// Parses an element of a repeated message field into `message`.
bool parseElement(CodedInputStream & input, google::protobuf::MessageLite & message)
{
    message.Clear();
    return readElement(input, [&] { return message.MergePartialFromCodedStream(&input); });
}

/// Reads a string field of a message held in memory as a view of its bytes.
bool readStringField(CodedInputStream & input, std::string_view & value)
{
    int length = 0;
    if (!input.ReadVarintSizeAsInt(&length))
        return false;
    const void * data = nullptr;
    int size = 0;
    input.GetDirectBufferPointerInline(&data, &size);
    if (length > size)
        return false;
    value = {static_cast<const char *>(data), static_cast<size_t>(length)};
    if (!input.Skip(length))
        return false;
    return true;
}

/// Reads an element of the field `labels` of a time series. `name` and `value` point into the buffer of `input`,
/// or into `buffer` if the element doesn't fit in the buffer, and stay valid until `input` is read further.
bool readLabel(CodedInputStream & input, StringWithMemoryTracking & buffer, std::string_view & name, std::string_view & value)
{
    int length = 0;
    if (!input.ReadVarintSizeAsInt(&length))
        return false;
    const void * data = nullptr;
    int size = 0;
    std::string_view element;
    /// `Skip` within the buffer doesn't read further, so `element` stays valid.
    if (input.GetDirectBufferPointer(&data, &size) && size >= length && input.Skip(length))
        element = {static_cast<const char *>(data), static_cast<size_t>(length)};
    else
    {
        /// Copied as it arrives: `ReadString` would reserve the length the sender declares.
        buffer.clear();
        while (static_cast<int>(buffer.size()) < length)
        {
            if (!input.GetDirectBufferPointer(&data, &size))
                return false;
            const int count = std::min(size, length - static_cast<int>(buffer.size()));
            buffer.append(static_cast<const char *>(data), count);
            if (!input.Skip(count))
                return false;
        }
        element = buffer;
    }

    CodedInputStream label_input{reinterpret_cast<const uint8_t *>(element.data()), length};
    name = {};
    value = {};
    while (const UInt32 tag = label_input.ReadTag())
    {
        if (tag == makeLengthDelimitedTag(prometheus::Label::kNameFieldNumber))
        {
            if (!readStringField(label_input, name))
                return false;
        }
        else if (tag == makeLengthDelimitedTag(prometheus::Label::kValueFieldNumber))
        {
            if (!readStringField(label_input, value))
                return false;
        }
        else if (!WireFormatLite::SkipField(&label_input, tag))
            return false;
    }
    return label_input.ConsumedEntireMessage();
}

/// Reads an element of the field `samples` of a time series.
bool readSample(CodedInputStream & input, Int64 & timestamp_ms, Float64 & value)
{
    timestamp_ms = 0;
    value = 0;
    return readElement(input, [&]
    {
        constexpr UInt32 value_tag = WireFormatLite::MakeTag(prometheus::Sample::kValueFieldNumber, WireFormatLite::WIRETYPE_FIXED64);
        constexpr UInt32 timestamp_tag
            = WireFormatLite::MakeTag(prometheus::Sample::kTimestampFieldNumber, WireFormatLite::WIRETYPE_VARINT);
        while (const UInt32 tag = input.ReadTag())
        {
            if (tag == value_tag)
            {
                if (!WireFormatLite::ReadPrimitive<double, WireFormatLite::TYPE_DOUBLE>(&input, &value))
                    return false;
            }
            else if (tag == timestamp_tag)
            {
                if (!WireFormatLite::ReadPrimitive<int64_t, WireFormatLite::TYPE_INT64>(&input, &timestamp_ms))
                    return false;
            }
            else if (!WireFormatLite::SkipField(&input, tag))
                return false;
        }
        return true;
    });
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

    /// Reads an element of the field `timeseries`: its labels and samples go straight into the columns.
    bool readTimeSeries(CodedInputStream & input)
    {
        ++num_time_series;
        series_histograms.Clear();
        const bool parsed = readElement(input, [&]
        {
            while (const UInt32 tag = input.ReadTag())
            {
                if (tag == makeLengthDelimitedTag(prometheus::TimeSeries::kLabelsFieldNumber))
                {
                    std::string_view name;
                    std::string_view value;
                    if (!readLabel(input, label_buffer, name, value))
                        return false;
                    tryAdd([&]() ALWAYS_INLINE { time_series.addLabel(name, value); });
                }
                else if (tag == makeLengthDelimitedTag(prometheus::TimeSeries::kSamplesFieldNumber))
                {
                    Int64 timestamp_ms = 0;
                    Float64 value = 0;
                    if (!readSample(input, timestamp_ms, value))
                        return false;
                    tryAdd([&]() ALWAYS_INLINE { time_series.addSample(timestamp_ms, value); });
                }
                else if (tag == makeLengthDelimitedTag(prometheus::TimeSeries::kExemplarsFieldNumber))
                {
                    /// Parsed only to fail where the generated parser would, then dropped: Prometheus sends each exemplar
                    /// in a series of its own without samples, which gets no row (see `finishRow`).
                    if (!parseElement(input, exemplar))
                        return false;
                    ++num_exemplars;
                }
                else if (tag == makeLengthDelimitedTag(prometheus::TimeSeries::kHistogramsFieldNumber))
                {
                    if (!parseElement(input, *series_histograms.Add()))
                        return false;
                }
                else if (!WireFormatLite::SkipField(&input, tag))
                    return false;
            }
            return true;
        });
        if (!parsed)
            return false;

        num_histograms += series_histograms.size();
        tryAdd([&]
        {
            if (time_series.finishRow(store_histograms && !series_histograms.empty()) && histograms)
                histograms->add(series_histograms);
        });
        return true;
    }

    /// Adds to the block unless an earlier time series was invalid; keeps the error of an invalid one for `write`.
    template <typename Add>
    void ALWAYS_INLINE tryAdd(Add && add)
    {
        if (error)
            return;
        try
        {
            add();
        }
        catch (const Exception & e)
        {
            /// Any other error, such as a memory limit, ends the reading at once.
            if (e.code() != ErrorCodes::ILLEGAL_TIME_SERIES_TAGS && e.code() != ErrorCodes::INCORRECT_DATA)
                throw;
            error = std::current_exception();
        }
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

    /// Reused for each time series.
    StringWithMemoryTracking label_buffer;
    prometheus::Exemplar exemplar;
    google::protobuf::RepeatedPtrField<prometheus::Histogram> series_histograms;

    size_t num_time_series = 0;
    size_t num_histograms = 0;
    size_t num_exemplars = 0;

    /// The error of the first invalid time series. `write` throws it, so that a body which fails to parse after it still gets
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


bool PrometheusRemoteWriteProtocol::parse(google::protobuf::io::ZeroCopyInputStream & body)
{
    CodedInputStream input{&body};
    while (const UInt32 tag = input.ReadTag())
    {
        if (tag == makeLengthDelimitedTag(prometheus::WriteRequest::kTimeseriesFieldNumber))
        {
            if (!request->readTimeSeries(input))
                return false;
        }
        else if (tag == makeLengthDelimitedTag(prometheus::WriteRequest::kMetadataFieldNumber))
        {
            if (!parseElement(input, *request->metrics_metadata.Add()))
                return false;
        }
        /// Other fields are skipped as unknown ones, `SkipField` fails on field number 0 and an end-group tag.
        else if (!WireFormatLite::SkipField(&input, tag))
            return false;
    }
    /// `ReadTag` also returns 0 on a zero tag and a malformed one, which aren't the end of the body,
    /// and at 2 GiB, where `CodedInputStream` stops as if the body ended: the generated parser rejects a body that long.
    return input.ConsumedEntireMessage() && input.CurrentPosition() < std::numeric_limits<int>::max();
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

    auto block = request->makeBlock();
    /// The insert can wait for long, and it needs nothing else of the request.
    request.reset();

    insertBlock(std::move(block), *time_series_storage, getContext(), [num_exemplars]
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
