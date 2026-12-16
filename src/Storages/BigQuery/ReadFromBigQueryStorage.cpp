#include <Storages/BigQuery/ReadFromBigQueryStorage.h>

#if USE_BIGQUERY_STORAGE_API

#include <Core/Settings.h>
#include <Formats/FormatSettings.h>
#include <IO/Operators.h>
#include <IO/ReadBuffer.h>
#include <Interpreters/Context.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Formats/Impl/ArrowIPC/ArrowIPCBlockInputFormat.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/Sources/NullSource.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/BigQuery/BigQueryArrowConversions.h>
#include <Storages/BigQuery/BigQueryRowRestriction.h>
#include <Storages/BigQuery/BigQueryStorageReadClient.h>
#include <Common/JSONBuilder.h>
#include <Common/formatReadable.h>

#include <atomic>
#include <mutex>

namespace DB
{

namespace Setting
{
    extern const SettingsBool bigquery_storage_read_api_filter_push_down;
    extern const SettingsBool parallelize_output_from_storages;
}

namespace
{

/// What the sources of one query share: the session, and which of its streams are not read yet.
struct BigQueryStorageReadState
{
    std::shared_ptr<const BigQueryStorageReadClient> client;
    BigQueryReadSession session;
    String row_restriction;
    /// The fields of the columns of the header of the sources, in its order.
    BigQueryFields fields;
    /// The columns as the Arrow reader is asked for them (see `bigQueryArrowReadType`).
    SharedHeader read_header;
    /// The positions of the columns that are converted after the Arrow reader.
    std::vector<size_t> columns_to_convert;
    LoggerPtr log;

    /// Every source takes the next stream that nobody reads, so the streams, which the server makes about
    /// the same size, are spread over the threads of the query as they become free.
    std::atomic<size_t> next_stream = 0;
    std::atomic<size_t> finished_streams = 0;
    std::atomic<size_t> rows_read = 0;
};

/// The values do not depend on the format settings of the query: they are what BigQuery sent.
FormatSettings arrowReadSettings()
{
    FormatSettings settings;
    settings.arrow.allow_missing_columns = false;
    settings.arrow.case_insensitive_column_matching = false;
    /// A GEOGRAPHY comes as WKT text without the metadata of GeoParquet.
    settings.parquet.allow_geoparquet_parser = false;
    /// A NULL of a column that is not `Nullable` is an error: the types follow the modes of the fields.
    /// The exception is a NULLABLE record declared as a `Tuple` without `Nullable`: its NULL is a record
    /// of defaults, as on the `tabledata.list` path (with this setting off, the reader does that).
    settings.null_as_default = false;
    settings.schema_inference_allow_nullable_tuple_type = false;
    settings.date_time_overflow_behavior = FormatSettings::DateTimeOverflowBehavior::Throw;
    return settings;
}

/// A stream of a read session as an Arrow IPC stream: the schema of the session, which is not repeated in
/// the streams, followed by the record batches of the stream. Both come as encapsulated IPC messages.
class BigQueryArrowStreamReadBuffer final : public ReadBuffer
{
public:
    BigQueryArrowStreamReadBuffer(const String & schema_, BigQueryStorageReadClient::Stream & stream_)
        : ReadBuffer(nullptr, 0)
        , schema(schema_)
        , stream(stream_)
    {
    }

private:
    bool nextImpl() override
    {
        if (!schema_is_read)
        {
            schema_is_read = true;
            /// The session outlives the buffer, and the reader does not write into what it reads.
            working_buffer = Buffer(const_cast<char *>(schema.data()), const_cast<char *>(schema.data()) + schema.size());
            return true;
        }

        do
        {
            if (!stream.read(record_batch))
                return false;
        } while (record_batch.empty());

        working_buffer = Buffer(record_batch.data(), record_batch.data() + record_batch.size());
        return true;
    }

    const String & schema;
    BigQueryStorageReadClient::Stream & stream;
    bool schema_is_read = false;
    String record_batch;
};

class BigQueryStorageReadSource final : public ISource
{
public:
    BigQueryStorageReadSource(SharedHeader header, std::shared_ptr<BigQueryStorageReadState> state_, size_t max_block_size_)
        : ISource(std::move(header))
        , state(std::move(state_))
        , max_block_size(max_block_size_)
    {
    }

    ~BigQueryStorageReadSource() override
    {
        closeStream();
    }

    String getName() const override { return "BigQueryStorageRead"; }

protected:
    Chunk generate() override
    {
        while (!isStopped())
        {
            if (!reading && !openNextStream())
                return {};

            Chunk chunk;
            if (!reading->executor->pull(chunk))
            {
                closeStream();
                /// A cancelled stream ends as if it had no more rows.
                if (!isStopped())
                    onStreamFinished();
                continue;
            }

            if (!chunk.hasRows())
                continue;

            state->rows_read.fetch_add(chunk.getNumRows(), std::memory_order_relaxed);

            if (!state->columns_to_convert.empty())
            {
                const auto & header = getPort().getHeader();
                const size_t rows = chunk.getNumRows();
                auto columns = chunk.detachColumns();
                for (size_t position : state->columns_to_convert)
                    columns[position] = convertBigQueryArrowColumn(columns[position], state->fields[position], header.getByPosition(position).type);
                chunk.setColumns(std::move(columns), rows);
            }

            return chunk;
        }

        return {};
    }

    void onCancel() noexcept override
    {
        cancelStream();
    }

    /// The query may need no more rows (a `LIMIT`) while this source waits for the next record batch, which
    /// takes long when the condition sent to BigQuery is selective. Without this, the source would notice it
    /// only when the stream returns rows or ends, that is, after BigQuery has scanned its whole share.
    /// It is called by another thread while `generate` runs.
    void onUpdatePorts() override
    {
        if (!getPort().isFinished())
            return;
        output_is_finished.store(true, std::memory_order_release);
        cancelStream();
    }

private:
    /// No more rows are needed: the query is cancelled, or nobody reads the output.
    [[nodiscard]] bool isStopped() const { return isCancelled() || output_is_finished.load(std::memory_order_acquire); }

    void cancelStream() noexcept
    {
        std::lock_guard lock(stream_mutex);
        if (stream)
            stream->cancel();
    }

    /// A stream being read, and what decodes it. The members are destroyed in the reverse order: each of them
    /// reads from the one before it.
    struct Reading
    {
        std::unique_ptr<BigQueryArrowStreamReadBuffer> buffer;
        QueryPipeline pipeline;
        std::unique_ptr<PullingPipelineExecutor> executor;
    };

    bool openNextStream()
    {
        const size_t index = state->next_stream.fetch_add(1, std::memory_order_relaxed);
        if (index >= state->session.streams.size())
            return false;

        auto new_stream = state->client->readStream(state->session.streams[index]);
        {
            std::lock_guard lock(stream_mutex);
            stream = std::move(new_stream);
        }
        /// `onCancel` or `onUpdatePorts` that came before the stream was published found nothing to cancel.
        if (isStopped())
            stream->cancel();

        auto new_reading = std::make_unique<Reading>();
        new_reading->buffer = std::make_unique<BigQueryArrowStreamReadBuffer>(state->session.arrow_schema, *stream);
        auto format = std::make_shared<ArrowIPCBlockInputFormat>(
            *new_reading->buffer, state->read_header, /* stream_ = */ true, max_block_size, arrowReadSettings());
        new_reading->pipeline = QueryPipeline(Pipe(std::move(format)));
        new_reading->executor = std::make_unique<PullingPipelineExecutor>(new_reading->pipeline);
        reading = std::move(new_reading);
        return true;
    }

    void closeStream()
    {
        reading.reset();

        std::unique_ptr<BigQueryStorageReadClient::Stream> closed_stream;
        {
            std::lock_guard lock(stream_mutex);
            closed_stream = std::move(stream);
        }
    }

    void onStreamFinished()
    {
        const size_t finished = state->finished_streams.fetch_add(1, std::memory_order_relaxed) + 1;
        if (finished != state->session.streams.size())
            return;

        /// The estimate of a session describes the data it scans, not the rows that satisfy the condition, so
        /// a condition that no row satisfies (a timestamp compared for equality with a value that has no
        /// fraction of a second is the usual one) looks like a successful read of an empty table.
        if (!state->row_restriction.empty() && state->rows_read.load(std::memory_order_relaxed) == 0
            && state->session.estimated_total_bytes_scanned > 0)
            LOG_INFO(
                state->log,
                "The BigQuery read session {} returned no rows for the row restriction ({}), although it was estimated to scan {}",
                state->session.name,
                state->row_restriction,
                formatReadableSizeWithBinarySuffix(static_cast<double>(state->session.estimated_total_bytes_scanned)));
    }

    const std::shared_ptr<BigQueryStorageReadState> state;
    const size_t max_block_size;

    std::atomic<bool> output_is_finished = false;

    /// The stream is replaced only by the thread that reads it; the mutex is for `onCancel` and `onUpdatePorts`.
    std::mutex stream_mutex;
    std::unique_ptr<BigQueryStorageReadClient::Stream> stream;
    std::unique_ptr<Reading> reading;
};

}

ReadFromBigQueryStorage::ReadFromBigQueryStorage(
    const Names & column_names_,
    const SelectQueryInfo & query_info_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    SharedHeader output_header_,
    BigQueryConfiguration configuration_,
    std::shared_ptr<BigQueryTokenProvider> token_provider_,
    BigQueryFields fields_,
    size_t max_block_size_,
    size_t num_streams_,
    LoggerPtr log_)
    : SourceStepWithFilter(std::move(output_header_), column_names_, query_info_, storage_snapshot_, context_)
    , configuration(std::move(configuration_))
    , token_provider(std::move(token_provider_))
    , fields(std::move(fields_))
    , max_block_size(max_block_size_)
    , num_streams(std::max<size_t>(num_streams_, 1))
    , log(std::move(log_))
{
}

String ReadFromBigQueryStorage::getRowRestriction() const
{
    if (!filter_actions_dag || !context->getSettingsRef()[Setting::bigquery_storage_read_api_filter_push_down])
        return {};
    return buildBigQueryRowRestriction(*filter_actions_dag, fields, context);
}

void ReadFromBigQueryStorage::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & build_settings)
{
    const auto & header = *getOutputHeader();
    const String table_name = fmt::format("`{}.{}.{}`", configuration.project, configuration.dataset, configuration.table);

    auto state = std::make_shared<BigQueryStorageReadState>();
    state->log = log;
    state->fields = fields;
    state->row_restriction = getRowRestriction();

    Names selected_fields;
    selected_fields.reserve(fields.size());
    ColumnsWithTypeAndName read_columns;
    read_columns.reserve(fields.size());
    for (size_t i = 0; i < fields.size(); ++i)
    {
        const auto & column = header.getByPosition(i);
        selected_fields.push_back(fields[i].name);
        read_columns.emplace_back(bigQueryArrowReadType(fields[i], column.type), column.name);
        if (bigQueryFieldNeedsArrowConversion(fields[i], column.type))
            state->columns_to_convert.push_back(i);
    }
    state->read_header = std::make_shared<const Block>(std::move(read_columns));

    auto client = std::make_shared<BigQueryStorageReadClient>(configuration, context, token_provider);
    state->session = client->createReadSession(selected_fields, state->row_restriction, num_streams);
    state->client = std::move(client);

    /// The session reads the table as it is now, and the columns were checked against the schema the query was
    /// analyzed with. The record batches name their columns, so, unlike on the `tabledata.list` path, columns
    /// cannot be mixed up; what is left to check is that the types are still the ones the columns map.
    checkBigQueryArrowSchema(state->session.arrow_schema, fields, table_name);

    LOG_DEBUG(
        log,
        "Created the BigQuery read session {} for {}: {} streams ({} requested), about {} rows, {} estimated to be scanned, "
        "{} columns, row restriction: {}",
        state->session.name,
        table_name,
        state->session.streams.size(),
        num_streams,
        state->session.estimated_row_count,
        formatReadableSizeWithBinarySuffix(static_cast<double>(state->session.estimated_total_bytes_scanned)),
        selected_fields.size(),
        state->row_restriction.empty() ? "none" : state->row_restriction);

    Pipe pipe;
    if (state->session.streams.empty())
    {
        /// An empty table, or one where the server sees in advance that no row satisfies the row restriction.
        pipe = Pipe(std::make_shared<NullSource>(getOutputHeader()));
    }
    else
    {
        /// The server decides how many streams there are: not more than requested, and often fewer.
        const size_t num_sources = std::min(num_streams, state->session.streams.size());
        Pipes pipes;
        pipes.reserve(num_sources);
        for (size_t i = 0; i < num_sources; ++i)
        {
            auto source = std::make_shared<BigQueryStorageReadSource>(getOutputHeader(), state, max_block_size);
            source->setStorageLimits(query_info.storage_limits);
            if (i == 0 && state->session.estimated_row_count > 0)
                source->addTotalRowsApprox(static_cast<size_t>(state->session.estimated_row_count));
            pipes.emplace_back(std::move(source));
        }
        pipe = Pipe::unitePipes(std::move(pipes));

        /// The streams are fewer than the threads of the query: let the rest of the query use all of them.
        const size_t resize_to = std::min(num_streams, build_settings.max_threads);
        if (context->getSettingsRef()[Setting::parallelize_output_from_storages] && pipe.numOutputPorts() < resize_to)
            pipe.resize(resize_to);
    }

    for (const auto & processor : pipe.getProcessors())
        processors.emplace_back(processor);

    pipeline.init(std::move(pipe));
}

void ReadFromBigQueryStorage::describeActions(FormatSettings & format_settings) const
{
    SourceStepWithFilter::describeActions(format_settings);

    const std::string & prefix = format_settings.detail_prefix;
    format_settings.out << prefix << "Table: " << configuration.project << '.' << configuration.dataset << '.' << configuration.table << '\n';
    format_settings.out << prefix << "Selected fields: ";
    for (size_t i = 0; i < fields.size(); ++i)
        format_settings.out << (i ? ", " : "") << fields[i].name;
    format_settings.out << '\n';
    if (String row_restriction = getRowRestriction(); !row_restriction.empty())
        format_settings.out << prefix << "Row restriction: " << row_restriction << '\n';
}

void ReadFromBigQueryStorage::describeActions(JSONBuilder::JSONMap & map) const
{
    SourceStepWithFilter::describeActions(map);

    map.add("Table", fmt::format("{}.{}.{}", configuration.project, configuration.dataset, configuration.table));
    auto selected_fields = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & field : fields)
        selected_fields->add(field.name);
    map.add("Selected fields", std::move(selected_fields));
    if (String row_restriction = getRowRestriction(); !row_restriction.empty())
        map.add("Row restriction", row_restriction);
}

}

#endif
