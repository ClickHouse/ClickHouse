#include <Processors/Formats/Impl/ParquetBlockOutputFormat.h>

#if USE_PARQUET

#include <Common/CurrentThread.h>
#include <Common/assert_cast.h>
#include <Common/setThreadName.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/IColumn.h>
#include <Formats/FormatFactory.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteBufferFromVector.h>
#include <Processors/Port.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

using namespace Parquet;

static size_t allocatedBytesOfFullColumn(const IColumn & column)
{
    if (const auto * sparse = typeid_cast<const ColumnSparse *>(&column))
    {
        /// Value 0 is the default one, which fills the rows without an offset.
        const auto & values = sparse->getValuesColumn();
        return values.allocatedBytes() + sparse->getNumberOfDefaultRows() * values.byteSizeAt(0);
    }
    if (const auto * tuple = typeid_cast<const ColumnTuple *>(&column))
    {
        size_t res = 0;
        for (const auto & element : tuple->getColumns())
            res += allocatedBytesOfFullColumn(*element);
        return res;
    }
    return column.allocatedBytes();
}

/// Keeps sparse columns (shrunk) while they are smaller than full ones, and converts the other special columns, whose compact size does not tell the full one.
static void prepareChunkForStaging(Chunk & chunk)
{
    size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    for (auto & column : columns)
    {
        column = column->convertToFullColumnIfDetached()->convertToFullColumnIfReplicated();
        const auto * sparse = typeid_cast<const ColumnSparse *>(column.get());
        if (sparse && sparse->allocatedBytes() > 2 * sparse->byteSize())
        {
            auto mutable_column = IColumn::mutate(std::move(column));
            auto & mutable_sparse = assert_cast<ColumnSparse &>(*mutable_column);
            mutable_sparse.getValuesColumn().shrinkToFit();
            mutable_sparse.getOffsetsColumn().shrinkToFit();
            column = std::move(mutable_column);
        }
        if (column->allocatedBytes() > allocatedBytesOfFullColumn(*column))
            column = recursiveRemoveSparse(column);
    }
    chunk.setColumns(std::move(columns), num_rows);
}

ParquetBlockOutputFormat::ParquetBlockOutputFormat(WriteBuffer & out_, SharedHeader header_, const FormatSettings & format_settings_, FormatFilterInfoPtr format_filter_info_)
    : IOutputFormat(header_, out_), format_settings{format_settings_}, format_filter_info(format_filter_info_)
{
    if (format_settings.parquet.parallel_encoding && format_settings.max_threads > 1)
    {
        getParquetEncoderThreadPool().initializeWithDefaultSettingsIfNotInitialized();
        pool = &getParquetEncoderThreadPool().get();
    }

    using C = FormatSettings::ParquetCompression;
    switch (format_settings.parquet.output_compression_method)
    {
        case C::NONE: options.compression = CompressionMethod::None; break;
        case C::SNAPPY: options.compression = CompressionMethod::Snappy; break;
        case C::ZSTD: options.compression = CompressionMethod::Zstd; break;
        case C::LZ4: options.compression = CompressionMethod::Lz4; break;
        case C::GZIP: options.compression = CompressionMethod::Gzip; break;
        case C::BROTLI: options.compression = CompressionMethod::Brotli; break;
    }
    options.compression_level = static_cast<int>(format_settings.parquet.output_compression_level);
    options.output_string_as_string = format_settings.parquet.output_string_as_string;
    options.output_fixed_string_as_fixed_byte_array = format_settings.parquet.output_fixed_string_as_fixed_byte_array;
    options.output_wide_integer_as_decimal = format_settings.parquet.output_wide_integer_as_decimal;
    options.output_datetime_as_uint32 = format_settings.parquet.output_datetime_as_uint32;
    options.output_date_as_uint16 = format_settings.parquet.output_date_as_uint16;
    options.output_enum_as_byte_array = format_settings.parquet.output_enum_as_byte_array;
    options.variant_settings = Parquet::VariantSettings(format_settings);
    options.data_page_size = format_settings.parquet.data_page_size;
    options.data_page_row_limit = format_settings.parquet.data_page_row_limit;
    options.write_batch_size = format_settings.parquet.write_batch_size;
    options.write_page_index = format_settings.parquet.write_page_index;
    options.write_bloom_filter = format_settings.parquet.write_bloom_filter;
    options.write_checksums = format_settings.parquet.write_checksums;
    options.use_alp_encoding = format_settings.parquet.use_alp_encoding;
    options.use_data_page_v2 = format_settings.parquet.use_data_page_v2;
    options.bloom_filter_bits_per_value = format_settings.parquet.bloom_filter_bits_per_value;
    options.bloom_filter_flush_threshold_bytes = format_settings.parquet.bloom_filter_flush_threshold_bytes;
    options.write_geometadata = format_settings.parquet.write_geometadata;
    options.write_geometry_logical_type = format_settings.parquet.write_geometry_logical_type;
    options.write_file_logical_type = format_settings.parquet.write_file_logical_type;
    options.max_dictionary_size = format_settings.parquet.max_dictionary_size;
    options.use_dictionary_encoding = options.max_dictionary_size > 0;

    if (format_filter_info_ && format_filter_info_->column_mapper)
    {
        options.output_decimal_minimal_physical_type = format_filter_info_->column_mapper->isIcebergSchema();

        /// The mapper outlives this format (and the encoder threads) via format_filter_info.
        /// It has to be consulted identically here and on the data paths below: the reader takes its
        /// max definition level from the schema, while the writer takes the level bit width from the
        /// state the data path builds, so the two would desynchronize.
        iceberg_optionality.mapper = format_filter_info_->column_mapper.get();
        /// `convertSchema` reads an empty encoding map as "every field id is missing", not "no field ids".
        const auto & column_encoding = format_filter_info_->column_mapper->getStorageColumnEncoding();
        schema = convertSchema(
            *header_,
            options,
            column_encoding.empty() ? std::nullopt : std::optional(column_encoding),
            iceberg_optionality);
    }
    else
        schema = convertSchema(*header_, options, std::nullopt, iceberg_optionality);
}

ParquetBlockOutputFormat::~ParquetBlockOutputFormat()
{
    if (pool)
        stopThreads();
}

void ParquetBlockOutputFormat::stopThreads()
{
    is_stopped = true;
    std::unique_lock lock(mutex);
    condvar.wait(lock, [this] { return threads_running == 0; });
}

void ParquetBlockOutputFormat::consume(Chunk chunk)
{
    /// Poll background tasks.
    if (pool)
    {
        std::unique_lock lock(mutex);
        while (true)
        {
            /// If some row groups are ready to be written to the file, write them.
            reapCompletedRowGroups(lock);

            if (background_exception)
                std::rethrow_exception(background_exception);

            if (is_stopped)
                return;

            /// If there's too much work in flight, wait for some of it to complete.
            if (row_groups.size() < 2)
                break;
            /// Compare by division: the settings can be huge, and multiplying them would overflow.
            if (bytes_in_flight / 4 <= format_settings.parquet.row_group_bytes &&
                task_queue.size() / 4 <= format_settings.max_threads)
                break;

            CurrentThread::checkIfNotCancelled();
            condvar.wait(lock);
        }
    }

    /// Do something like SquashingTransform to produce big enough row groups.
    /// Because the real SquashingTransform is only used for INSERT, not for SELECT ... INTO OUTFILE.
    /// The latter doesn't even have a pipeline where a transform could be inserted, so it's more
    /// convenient to do the squashing here. It's also parallelized here.
    if (chunk.getNumRows() != 0)
    {
        prepareChunkForStaging(chunk);
        staging_rows += chunk.getNumRows();
        for (const auto & column : chunk.getColumns())
            staging_bytes += allocatedBytesOfFullColumn(*column);
        staging_chunks.push_back(std::move(chunk));
    }

    const size_t target_rows = std::max(static_cast<UInt64>(1), format_settings.parquet.row_group_rows);

    if (staging_rows < target_rows &&
        staging_bytes < format_settings.parquet.row_group_bytes)
        return;

    /// In the rare case that more than `row_group_rows` rows arrived in one chunk, split the
    /// staging chunk into multiple row groups.
    if (staging_rows / 2 >= target_rows)
    {
        /// Increase row group size slightly (by < 2x) to avoid a small row group at the end.
        size_t num_row_groups = std::max(static_cast<size_t>(1), staging_rows / target_rows);
        size_t row_group_size = (staging_rows - 1) / num_row_groups + 1; // round up

        /// `Chunk::append` needs one representation per column.
        for (auto & staged : staging_chunks)
            convertToFullIfSparse(staged);

        Chunk concatenated = std::move(staging_chunks[0]);
        for (size_t i = 1; i < staging_chunks.size(); ++i)
            concatenated.append(staging_chunks[i]);
        staging_chunks.clear();

        for (size_t offset = 0; offset < staging_rows; offset += row_group_size)
        {
            /// A sink does not call onCancel() while it writes, so `is_stopped` alone misses a killed query.
            CurrentThread::checkIfNotCancelled();

            size_t count = std::min(row_group_size, staging_rows - offset);
            MutableColumns columns = concatenated.cloneEmptyColumns();
            for (size_t i = 0; i < columns.size(); ++i)
                columns[i]->insertRangeFrom(*concatenated.getColumns()[i], offset, count);

            Chunks piece;
            piece.emplace_back(std::move(columns), count);
            piece.back().setChunkInfos(concatenated.getChunkInfos());

            writeRowGroup(std::move(piece));
        }
    }
    else
    {
        writeRowGroup(std::move(staging_chunks));
    }

    staging_chunks.clear();
    staging_rows = 0;
    staging_bytes = 0;
}

void ParquetBlockOutputFormat::finalizeImpl()
{
    if (!staging_chunks.empty())
        writeRowGroup(std::move(staging_chunks));

    if (pool)
    {
        std::unique_lock lock(mutex);

        /// Wait for background work to complete.
        while (true)
        {
            reapCompletedRowGroups(lock);

            if (background_exception)
                std::rethrow_exception(background_exception);

            if (is_stopped)
                return;

            if (row_groups.empty())
                break;

            CurrentThread::checkIfNotCancelled();
            condvar.wait(lock);
        }
    }

    if (file_state.offset == 0)
    {
        base_offset = out.count();
        writeFileHeader(file_state, out);
    }
    Block header = materializeBlock(getPort(PortKind::Main).getHeader());
    collectColumnSizesOnDisk(header);
    writeFileFooter(file_state, schema, options, out, header);
    chassert(out.count() - base_offset == file_state.offset);
}

static size_t countSchemaLeaves(const SchemaElements & schema, size_t & index)
{
    if (index >= schema.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Parquet schema of {} elements is truncated", schema.size());

    const auto & element = schema[index];
    ++index;

    if (!element.__isset.num_children || element.num_children == 0)
        return 1;

    size_t leaves = 0;
    for (Int32 i = 0; i < element.num_children; ++i)
        leaves += countSchemaLeaves(schema, index);
    return leaves;
}

void ParquetBlockOutputFormat::collectColumnSizesOnDisk(const Block & header)
{
    VectorWithMemoryTracking<size_t> leaves_per_column;
    leaves_per_column.reserve(header.columns());
    size_t schema_index = 1;
    size_t num_leaves = 0;
    for (size_t i = 0; i < header.columns(); ++i)
    {
        leaves_per_column.push_back(countSchemaLeaves(schema, schema_index));
        num_leaves += leaves_per_column.back();
    }

    column_sizes_on_disk.clear();
    row_group_offsets.clear();
    for (const auto & row_group : file_state.completed_row_groups)
    {
        if (row_group.row_group.__isset.file_offset && row_group.row_group.file_offset > 0)
            row_group_offsets.push_back(static_cast<UInt64>(row_group.row_group.file_offset));
        const auto & column_chunks = row_group.row_group.columns;
        if (column_chunks.size() != num_leaves)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Parquet row group has {} column chunks while the schema has {} leaf columns",
                column_chunks.size(),
                num_leaves);

        size_t leaf_index = 0;
        for (size_t i = 0; i < header.columns(); ++i)
        {
            size_t column_size = 0;
            for (size_t j = 0; j < leaves_per_column[i]; ++j, ++leaf_index)
                column_size += static_cast<size_t>(column_chunks[leaf_index].meta_data.total_compressed_size);
            column_sizes_on_disk[header.getByPosition(i).name] += column_size;
        }
    }
}

void ParquetBlockOutputFormat::resetFormatterImpl()
{
    if (pool)
    {
        stopThreads();
        is_stopped = false;
    }

    background_exception = nullptr;
    threads_running = 0;
    task_queue.clear();
    row_groups.clear();
    file_state = {};
    column_sizes_on_disk.clear();
    row_group_offsets.clear();
    staging_chunks.clear();
    staging_rows = 0;
    staging_bytes = 0;
}

void ParquetBlockOutputFormat::onCancel() noexcept
{
    is_stopped = true;
}

void ParquetBlockOutputFormat::writeRowGroup(Chunks chunks)
{
    if (pool)
    {
        writeRowGroupInParallel(std::move(chunks));
    }
    else
    {
        Chunk concatenated;
        for (auto & chunk : chunks)
        {
            convertToFullIfSparse(chunk);
            if (concatenated.empty())
            {
                concatenated.swap(chunk);
            }
            else
            {
                concatenated.append(chunk);
                chunk.clear(); // free chunk's buffers so memory is released earlier
            }
        }
        writeRowGroupInOneThread(std::move(concatenated));
    }
}

void ParquetBlockOutputFormat::writeRowGroupInOneThread(Chunk chunk)
{
    if (chunk.getNumRows() == 0)
        return;

    const Block & header = getPort(PortKind::Main).getHeader();
    Parquet::ColumnChunkWriteStates columns_to_write;
    chassert(header.columns() == chunk.getNumColumns());
    for (size_t i = 0; i < header.columns(); ++i)
        prepareColumnForWrite(
            chunk.getColumns()[i], header.getByPosition(i).type, header.getByPosition(i).name,
            options, &columns_to_write, /*out_schema*/ nullptr, /*column_field_ids*/ std::nullopt, iceberg_optionality);

    if (file_state.offset == 0)
    {
        base_offset = out.count();
        writeFileHeader(file_state, out);
    }
    for (auto & s : columns_to_write)
    {
        writeColumnChunkBody(s, options, format_settings, out);
        finalizeColumnChunkAndWriteFooter(std::move(s), file_state, out);
    }

    finalizeRowGroup(file_state, chunk.getNumRows(), options, out);
}

void ParquetBlockOutputFormat::writeRowGroupInParallel(Chunks chunks)
{
    std::unique_lock lock(mutex);

    const Block & header = getPort(PortKind::Main).getHeader();

    RowGroupState & r = row_groups.emplace_back();
    r.column_chunks.resize(header.columns());
    r.tasks_in_flight = r.column_chunks.size();

    VectorWithMemoryTracking<Columns> columnses;
    for (auto & chunk : chunks)
    {
        chassert(header.columns() == chunk.getNumColumns());
        r.num_rows += chunk.getNumRows();
        columnses.push_back(chunk.detachColumns());
    }

    for (size_t i = 0; i < header.columns(); ++i)
    {
        Task & t = task_queue.emplace_back(&r, i, this);
        t.column_type = header.getByPosition(i).type;
        t.column_name = header.getByPosition(i).name;

        /// Defer concatenating the columns to the threads.
        size_t bytes = 0;
        for (size_t j = 0; j < chunks.size(); ++j)
        {
            auto & col = columnses[j][i];
            bytes += allocatedBytesOfFullColumn(*col);
            t.column_pieces.push_back(std::move(col));
        }
        t.mem.set(bytes);
    }

    startMoreThreadsIfNeeded(lock);
}

void ParquetBlockOutputFormat::reapCompletedRowGroups(std::unique_lock<std::mutex> & lock)
{
    while (!row_groups.empty() && row_groups.front().tasks_in_flight == 0 && !is_stopped)
    {
        CurrentThread::checkIfNotCancelled();

        RowGroupState & r = row_groups.front();

        /// Write to the file.

        lock.unlock();

        if (file_state.offset == 0)
        {
            base_offset = out.count();
            writeFileHeader(file_state, out);
        }

        for (auto & cols : r.column_chunks)
        {
            for (ColumnChunk & col : cols)
            {
                out.write(col.serialized.data(), col.serialized.size());
                finalizeColumnChunkAndWriteFooter(std::move(col.state), file_state, out);
            }
        }

        finalizeRowGroup(file_state, r.num_rows, options, out);

        lock.lock();

        row_groups.pop_front();
    }
}

void ParquetBlockOutputFormat::startMoreThreadsIfNeeded(const std::unique_lock<std::mutex> &)
{
    /// Speculate that all current are already working on tasks.
    size_t to_add = std::min(task_queue.size(), format_settings.max_threads - threads_running);
    for (size_t i = 0; i < to_add; ++i)
    {
        auto job = [this, thread_group = CurrentThread::getGroup()]() mutable
        {
            try
            {
                threadFunction(thread_group);
            }
            catch (...)
            {
                std::lock_guard lock(mutex);
                thread_group.reset();
                background_exception = std::current_exception();
                condvar.notify_all();
                --threads_running;
            }
        };

        if (threads_running == 0)
        {
            /// First thread. We need it to succeed; otherwise we may get stuck.
            pool->scheduleOrThrowOnError(job);
            ++threads_running;
        }
        else
        {
            /// More threads. This may be called from inside the thread pool, so avoid waiting;
            /// otherwise it may deadlock.
            if (!pool->trySchedule(job))
                break;
            ++threads_running;
        }
    }
}

void ParquetBlockOutputFormat::threadFunction(ThreadGroupPtr & thread_group)
{
    std::optional<ThreadGroupSwitcher> switcher;
    switcher.emplace(thread_group, ThreadName::PARQUET_ENCODER);

    std::unique_lock lock(mutex);

    while (true)
    {
        if (task_queue.empty() || is_stopped)
        {
            /// The check and the decrement need to be in the same critical section, to make sure
            /// we never get stuck with tasks but no threads.
            /// Leave the query's thread group before stopThreads() can see the decrement.
            switcher.reset();
            thread_group.reset();
            --threads_running;
            if (threads_running == 0)
                condvar.notify_all();
            return;
        }

        auto task = std::move(task_queue.front());
        task_queue.pop_front();

        if (task.column_type)
        {
            lock.unlock();

            ColumnPtr first = std::move(task.column_pieces[0]);
            first = recursiveRemoveSparse(first);
            IColumn::MutablePtr concatenated = IColumn::mutate(std::move(first));
            for (size_t i = 1; i < task.column_pieces.size(); ++i)
            {
                ColumnPtr c = std::move(task.column_pieces[i]);
                c = recursiveRemoveSparse(c);
                concatenated->insertRangeFrom(*c, 0, c->size());
            }
            task.column_pieces.clear();

            VectorWithMemoryTracking<ColumnChunkWriteState> subcolumns;
            prepareColumnForWrite(
                std::move(concatenated), task.column_type, task.column_name, options, &subcolumns,
                /*out_schema*/ nullptr, /*column_field_ids*/ std::nullopt, iceberg_optionality);

            lock.lock();

            for (size_t i = 0; i < subcolumns.size(); ++i)
            {
                task.row_group->column_chunks[task.column_idx].emplace_back(this);
                task.row_group->tasks_in_flight += 1;

                /// Encode a prepared column before preparing more: each one holds its full data until encoded.
                auto & t = task_queue.emplace_front(task.row_group, task.column_idx, this);
                t.subcolumn_idx = i;
                t.state = std::move(subcolumns[i]);
                t.mem.set(t.state.allocatedBytes());
            }

            startMoreThreadsIfNeeded(lock);
        }
        else
        {
            lock.unlock();

            PODArray<char> serialized;
            {
                auto buf = WriteBufferFromVector<PODArray<char>>(serialized);
                writeColumnChunkBody(task.state, options, format_settings, buf);
            }

            lock.lock();

            auto & c = task.row_group->column_chunks[task.column_idx][task.subcolumn_idx];
            c.state = std::move(task.state);
            c.serialized = std::move(serialized);
            c.mem.set(c.serialized.size() + c.state.allocatedBytes());
        }

        --task.row_group->tasks_in_flight;

        condvar.notify_all();
    }
}

void registerOutputFormatParquet(FormatFactory & factory);
void registerOutputFormatParquet(FormatFactory & factory)
{
    factory.registerOutputFormat(
        "Parquet",
        [](WriteBuffer & buf,
           const Block & sample,
           const FormatSettings & format_settings,
           FormatFilterInfoPtr format_filter_info)
        {
            return std::make_shared<ParquetBlockOutputFormat>(buf, std::make_shared<const Block>(sample), format_settings, format_filter_info);
        });
    factory.markFormatHasNoAppendSupport("Parquet");
    factory.markOutputFormatNotTTYFriendly("Parquet");
    factory.setContentType("Parquet", "application/octet-stream");
    /// `.pq` is a common extension for Parquet files besides `.parquet`.
    factory.registerFileExtension("pq", "Parquet");
}

}

#else

namespace DB
{
class FormatFactory;
void registerOutputFormatParquet(FormatFactory &);
void registerOutputFormatParquet(FormatFactory &)
{
}
}

#endif
