#include <Storages/TimeSeries/PrometheusRemoteWriteProtocol.h>

#include "config.h"
#if USE_PROMETHEUS_PROTOBUFS

#include <Access/Common/AccessFlags.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Common/FailPoint.h>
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
#include <Storages/IStorage.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <Storages/TimeSeries/timeSeriesTimestampToMilliseconds.h>
#include <Storages/TimeSeries/makePrometheusHistogramsBlock.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Storages/TimeSeries/resolvePrometheusQueryTarget.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>

#include <algorithm>
#include <chrono>
#include <span>
#include <vector>


namespace ProfileEvents
{
    extern const Event PrometheusRemoteWriteDroppedExemplars;
    extern const Event PrometheusRemoteWriteDroppedHistograms;
    extern const Event PrometheusRemoteWriteHistograms;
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
    extern const int ACCESS_DENIED;
    extern const int ALL_CONNECTION_TRIES_FAILED;
    extern const int ASYNC_INSERT_FLUSH_TIMEOUT;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TIME_SERIES_TAGS;
    extern const int INCOMPATIBLE_SCHEMA;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_TABLE;
}

namespace FailPoints
{
    extern const char prometheus_remote_write_before_insert[];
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

Block makeTimeSeriesBlock(
    std::span<const prometheus::TimeSeries * const> time_series,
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
        for (const auto & label : element->labels())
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

/// The type a TimeSeries table's outer columns are generated with (`generateOuterColumns`), or empty for the
/// samples column, whose type varies per table and which the shard-target check holds every shard to.
std::string_view timeSeriesOuterColumnType(const String & column_name)
{
    if (column_name == TimeSeriesColumnNames::Tags)
        return "Map(String, String)";
    if ((column_name == TimeSeriesColumnNames::MetricName) || (column_name == TimeSeriesColumnNames::MetricFamily)
        || (column_name == TimeSeriesColumnNames::Type) || (column_name == TimeSeriesColumnNames::Unit)
        || (column_name == TimeSeriesColumnNames::Help))
        return "String";
    return {};
}

/// The blocks below are filled with the types the table declares, and a Distributed table declares its own: a column
/// retyped away from the outer schema would carry the reinterpreted bytes of a label or a metadata field to a shard.
void checkTableDeclaresOuterColumnTypes(
    const StorageInMemoryMetadata & metadata, const StorageID & storage_id, const Names & columns_to_write)
{
    for (const auto & column_name : columns_to_write)
    {
        const auto expected_type = timeSeriesOuterColumnType(column_name);
        if (expected_type.empty())
            continue;
        const auto * declared = metadata.columns.tryGet(column_name);
        if (!declared)
            throw Exception(
                ErrorCodes::INCOMPATIBLE_SCHEMA,
                "Table {} does not declare column `{}`, which remote write fills as {}: a Distributed table taking "
                "remote write must declare the outer columns of a TimeSeries table",
                storage_id.getNameForLogs(),
                column_name,
                expected_type);
        const auto & declared_type = declared->type;
        if (declared_type->getName() != expected_type)
            throw Exception(
                ErrorCodes::INCOMPATIBLE_SCHEMA,
                "Table {} declares column `{}` as {} while remote write fills it as {}: a Distributed table taking "
                "remote write must declare the outer columns of a TimeSeries table",
                storage_id.getNameForLogs(),
                column_name,
                declared_type->getName(),
                expected_type);
    }

    /// A Distributed table also sends the default of each column the write leaves out, converted on the shard.
    /// The caller may hold no grant on such a column, so the refusal does not name it.
    for (const auto * column_name :
         {TimeSeriesColumnNames::MetricName, TimeSeriesColumnNames::Tags, TimeSeriesColumnNames::MetricFamily,
          TimeSeriesColumnNames::Type, TimeSeriesColumnNames::Unit, TimeSeriesColumnNames::Help})
    {
        const auto * declared = metadata.columns.tryGet(column_name);
        if (declared && declared->type->getName() != timeSeriesOuterColumnType(column_name))
            throw Exception(
                ErrorCodes::INCOMPATIBLE_SCHEMA,
                "Table {} declares an outer column of a TimeSeries table with another type: a Distributed table taking "
                "remote write must declare the outer columns of a TimeSeries table",
                storage_id.getNameForLogs());
    }
}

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

/// The columns `makeBlock` and `makePrometheusHistogramsBlock` name. Known without refusing anything, so the grant
/// they imply can be checked before anything that would describe the target table.
Names columnsToWrite(
    std::span<const prometheus::TimeSeries * const> time_series,
    const google::protobuf::RepeatedPtrField<prometheus::MetricMetadata> & metrics_metadata,
    const String & samples_column_name,
    bool store_histograms)
{
    Names names;
    if (!time_series.empty())
        names.insert(names.end(), {TimeSeriesColumnNames::MetricName, TimeSeriesColumnNames::Tags, samples_column_name});
    if (!metrics_metadata.empty())
        names.insert(
            names.end(),
            {TimeSeriesColumnNames::MetricFamily,
             TimeSeriesColumnNames::Type,
             TimeSeriesColumnNames::Unit,
             TimeSeriesColumnNames::Help});
    if (store_histograms && std::ranges::any_of(time_series, [](const auto * element) { return element->histograms_size() > 0; }))
        names.emplace_back(TimeSeriesColumnNames::Histograms);
    return names;
}

/// Delivered to the shards by the INSERT itself: a batch queued on the initiator, by the sink or the async
/// insert queue, would be flushed after the shard-target check, into whatever answers to the name by then.
void forceDeliveryToShards(
    const StorageInMemoryMetadata & metadata, const char * samples_column, bool writes_samples, const ContextMutablePtr & context)
{
    context->setSetting("distributed_foreground_insert", true);
    context->setSetting("async_insert", false);
    /// Either makes a shard's sink commit its part inside consume(), leaving the rows of a shard that
    /// took its half of the batch behind once a later shard refuses its own.
    context->setSetting("input_format_max_block_wait_ms", Field(UInt64(0)));
    context->setSetting("wait_for_part_commit_in_dependent_materialized_views", false);
    /// So does a cut of the batch into pieces by strict block limits, here or in a shard's own inner insert.
    context->setSetting("use_strict_insert_block_limits", false);
    /// A shard the sink skipped is a silent drop under a 204: fail the write closed, as the check does.
    context->setSetting("skip_unavailable_shards", false);
    /// A shard that is this server itself is always written in-process, as the shard-target check assumes.
    context->setSetting("prefer_localhost_replica", true);
    /// Each shard's insert refuses the table it resolves unless it is still a TimeSeries table of this type: the
    /// check on the initiator runs first, so a table swapped in under the name after it is not taken.
    context->setSetting("insert_expected_table_engine", String("TimeSeries"));
    /// A metadata-only write sends no samples, so it expects nothing of that column.
    if (!writes_samples)
        return;
    /// Named as the wrapper declares it, which is the name the sink sends and the probe holds every shard to.
    const auto & samples_type = metadata.columns.get(samples_column).type;
    context->setSetting("insert_expected_column_types", Field{Map{Tuple{String(samples_column), samples_type->getName()}}});
}

/// A Distributed table passes no native histograms to its shards, so they are dropped as for a table storing none.
void dropPrometheusHistogramsOverDistributed(
    const google::protobuf::RepeatedPtrField<prometheus::TimeSeries> & time_series, const StorageID & storage_id, const LoggerPtr & log)
{
    size_t num_histograms = 0;
    for (const auto & element : time_series)
        num_histograms += element.histograms_size();
    if (!num_histograms)
        return;
    ProfileEvents::increment(ProfileEvents::PrometheusRemoteWriteHistograms, num_histograms);
    ProfileEvents::increment(ProfileEvents::PrometheusRemoteWriteDroppedHistograms, num_histograms);
    LOG_WARNING(
        LogFrequencyLimiter(log, 60),
        "{}: Dropped {} native histogram samples: remote write stores them only in a TimeSeries table written directly, "
        "a Distributed table passes none to its shards",
        storage_id.getNameForLogs(),
        num_histograms);
}

/// Calls `on_accepted` once the block is stored; for an async insert that is when its flush succeeds.
void insertBlock(Block block, const IStorage & storage, const ContextMutablePtr & context, std::function<void()> on_accepted)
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
            /// The table may have been altered since the block was built, and the pipeline does not check types.
            const auto header_columns = executor.getHeader().getNamesAndTypesList();
            const auto block_columns = block.getNamesAndTypesList();
            if (header_columns != block_columns)
                throw Exception(
                    ErrorCodes::INCOMPATIBLE_SCHEMA,
                    "Table {} changed its columns during the remote write, retry it: the write has {}, the table now takes {}",
                    storage.getStorageID().getNameForLogs(),
                    block_columns.toString(),
                    header_columns.toString());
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
    , time_series_storage(std::move(time_series_storage_))
    , log(getLogger("PrometheusRemoteWriteProtocol"))
{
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

    /// Nothing to write, so no grant to ask for, no target to classify and no shard to ask about.
    if (time_series.empty() && metrics_metadata.empty())
        return;

    auto metadata = time_series_storage->getInMemoryMetadataPtr(getContext(), false);
    /// A Distributed wrapper has no version of its own, so the column it declares names it.
    const auto * samples_column_name
        = TimeSeriesColumnNames::getOuterSamples(outerSamplesVersion(*time_series_storage, *metadata));
    /// Only a TimeSeries table written directly stores native histograms.
    const auto * local_time_series_storage = typeid_cast<const StorageTimeSeries *>(time_series_storage.get());
    const bool store_histograms = local_time_series_storage && local_time_series_storage->getStorageSettings()->hasHistogramsInSamples();
    const auto selected_time_series = selectTimeSeriesToWrite(time_series, store_histograms);
    const auto columns_to_write = columnsToWrite(selected_time_series, metrics_metadata, samples_column_name, store_histograms);

    /// Exemplars are dropped from every series of the request: Prometheus sends each one in a series of its own without samples,
    /// which is not among the selected ones.
    size_t num_exemplars = 0;
    for (const auto & element : time_series)
        num_exemplars += element.exemplars_size();

    auto drop_histograms = [&]
    {
        if (store_histograms)
            return;
        if (local_time_series_storage)
            dropPrometheusHistograms(time_series, *local_time_series_storage);
        else
            dropPrometheusHistogramsOverDistributed(time_series, storage_id, log);
    };

    /// Nothing is selected to write, so no INSERT runs: no grant to ask for, no target to classify, no shard to ask about.
    if (columns_to_write.empty())
    {
        drop_histograms();
        if (num_exemplars)
            ProfileEvents::increment(ProfileEvents::PrometheusRemoteWriteDroppedExemplars, num_exemplars);
        return;
    }

    /// The grant the INSERT below makes, asked for before anything that classifies the target: a caller
    /// without it is told it lacks the grant, and never which engine, version or columns the table has.
    getContext()->checkAccess(AccessType::INSERT, storage_id, columns_to_write);

    const auto distributed_target = resolvePrometheusQueryTarget(*time_series_storage);
    /// A shard-local table's version is checked by its own write on the shard.
    if (!distributed_target)
        checkTimeSeriesVersionIsWritable(*storagePtrToTimeSeries(time_series_storage));
    drop_histograms();

    /// Refused before the shards are asked anything. A TimeSeries table's outer columns are generated rather
    /// than declared, so this holds only a Distributed wrapper to anything.
    checkTableDeclaresOuterColumnTypes(*metadata, storage_id, columns_to_write);

    auto block = makeBlock(selected_time_series, metrics_metadata, *metadata, samples_column_name);
    if (store_histograms)
        appendBlock(block, makePrometheusHistogramsBlock(selected_time_series, metrics_metadata.size(), *metadata));
    chassert(block.getNames() == columns_to_write);

    /// The sink would accept shard targets no prometheus read surface can answer from, and a caller's
    /// own shard choice; checked here, not on construction, with no request body read in between.
    if (distributed_target)
    {
        forceDeliveryToShards(*metadata, samples_column_name, !selected_time_series.empty(), getContext());
        checkPrometheusQueryDistributedWrite(*time_series_storage, *distributed_target, getContext(), block);
    }

    FailPointInjection::pauseFailPoint(FailPoints::prometheus_remote_write_before_insert);
    try
    {
        insertBlock(std::move(block), *time_series_storage, getContext(), [num_exemplars]
        {
            if (num_exemplars)
                ProfileEvents::increment(ProfileEvents::PrometheusRemoteWriteDroppedExemplars, num_exemplars);
        });
    }
    catch (const Exception & e)
    {
        /// A shard-local table gone since the check, or a shard denying the insert, is as transient as an unreachable
        /// shard, but `UNKNOWN_TABLE` is a 404 and `ACCESS_DENIED` a 403, which Prometheus drops instead of resending.
        /// A shard written in-process denies as the caller: transient only if the grant the check saw is gone since.
        const bool shard_denied = distributed_target && e.code() == ErrorCodes::ACCESS_DENIED
            && (e.isRemoteException() || !isLocalShardInsertGranted(*time_series_storage, *distributed_target, getContext()));
        if (!distributed_target || (e.code() != ErrorCodes::UNKNOWN_TABLE && e.code() != ErrorCodes::UNKNOWN_DATABASE && !shard_denied))
            throw;
        throw Exception(
            ErrorCodes::ALL_CONNECTION_TRIES_FAILED,
            /// The cause goes last: a remote exception carries its stack trace after a newline, and
            /// anything appended after it is cut off with the trace.
            "Remote write over table {} is refused while a shard has no target, retry once it has one: {}",
            storage_id.getNameForLogs(),
            e.message());
    }

    LOG_TRACE(
        log,
        "{}: {} time series and {} metrics metadata written, {} exemplars dropped",
        storage_id.getNameForLogs(),
        time_series.size(),
        metrics_metadata.size(),
        num_exemplars);
}

}

#endif
