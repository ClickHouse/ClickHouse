#include <Processors/Formats/Impl/Vortex/VortexBlockInputFormat.h>

#if USE_VORTEX

#include <Core/Settings.h>
#include <DataTypes/TypeTree.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Formats/FormatFactory.h>
#include <Formats/SchemaInferenceUtils.h>
#include <IO/CompressedReadBufferWrapper.h>
#include <IO/ReadBuffer.h>
#include <IO/SharedThreadPools.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/Impl/ArrowIPC/ArrowCData.h>
#include <Processors/Formats/Impl/ArrowIPC/ArrowIPCBlockInputFormat.h>
#include <Processors/Formats/Impl/ArrowIPC/ArrowIPCSchemaReader.h>
#include <Processors/Formats/Impl/ArrowIPC/RecordBatchDecoder.h>
#include <Processors/Formats/Impl/ArrowIPC/SchemaConverter.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/FilterDescription.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Processors/Formats/Impl/Vortex/VortexColumnExporter.h>
#include <Processors/Formats/Impl/Vortex/VortexFFIHelpers.h>
#include <Processors/Formats/Impl/Vortex/VortexMetadataCache.h>
#include <Processors/Formats/Impl/Vortex/VortexScanPlanner.h>
#include <Processors/Port.h>
#include <Processors/TopKThresholdTracker.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/ExpressionActions.h>
#include <base/scope_guard.h>
#include <base/unit.h>
#include <Common/CurrentThread.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/assert_cast.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>


#include <algorithm>
#include <chrono>
#include <functional>
#include <iterator>
#include <limits>
#include <ranges>
#include <shared_mutex>

#include <vortex_ffi.h>

namespace ProfileEvents
{
extern const Event VortexScanSplits;
extern const Event VortexPrewhereStepRows;
extern const Event VortexScanEmptySplits;
extern const Event VortexPrunedFiles;
extern const Event VortexPrunedSplits;
extern const Event VortexDecodeMicroseconds;
extern const Event VortexConvertMicroseconds;
extern const Event VortexReadWaitMicroseconds;
extern const Event VortexReadMinMaxFromStatistics;
extern const Event VortexScanSkippedBuckets;
}

namespace DB
{

namespace Setting
{
extern const SettingsBool use_vortex_metadata_cache;
}

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

using namespace Vortex;

/// `read` waits on a condition variable, but also wakes up this often to check that the scan is
/// still making progress. Finding it idle this many times in a row means it never will again.
static constexpr auto PROGRESS_CHECK_PERIOD = std::chrono::seconds(1);
static constexpr size_t IDLE_CHECKS_BEFORE_STUCK = 3;

/// `ChunkInfoRowNumbers` stores the row numbers of a chunk as an offset and a filter over every row
/// from there to the last one, selected or not, so it costs a byte per row of the file it spans.
/// Rows further apart than this go to different chunks: a selective read must not allocate memory
/// in proportion to the gaps between the rows it keeps. A run of consecutive rows needs no filter,
/// so it is never cut.
static constexpr size_t MAX_ROW_NUMBERS_FILTER_SIZE = 1_MiB;

/// How many of the first `size` of the sorted, unique `row_numbers` can share one chunk.
static size_t rowNumbersPieceLength(const UInt64 * row_numbers, size_t size)
{
    if (size == 0)
        return 0;
    size_t length = 1;
    while (length < size)
    {
        const UInt64 span = row_numbers[length] - row_numbers[0] + 1;
        if (span > MAX_ROW_NUMBERS_FILTER_SIZE && span != length + 1)
            break;
        ++length;
    }
    return length;
}

static std::shared_ptr<ChunkInfoRowNumbers> makeRowNumbers(const UInt64 * row_numbers, size_t size)
{
    if (size == 0)
        return std::make_shared<ChunkInfoRowNumbers>(0);

    const UInt64 first = row_numbers[0];
    const UInt64 last = row_numbers[size - 1];
    if (last - first + 1 == size)
        return std::make_shared<ChunkInfoRowNumbers>(first);

    chassert(last - first + 1 <= MAX_ROW_NUMBERS_FILTER_SIZE);
    auto info = std::make_shared<ChunkInfoRowNumbers>(first, IColumnFilter(last - first + 1, 0));
    for (size_t i = 0; i < size; ++i)
        (*info->applied_filter)[row_numbers[i] - first] = 1;
    return info;
}

/// The C entry points the library calls. An exception escaping one of them would unwind into Rust,
/// so everything they reach is `noexcept`.

extern "C" void vortexFFINotifyCallback(void * context, FFI_VortexTaskQueue queue);
extern "C" void vortexFFINotifyCallback(void * context, FFI_VortexTaskQueue queue)
{
    static_cast<VortexBlockInputFormat *>(context)->onNotify(queue);
}

extern "C" int32_t vortexFFIChunkCallback(void * context, FFI_VortexSplit * split, uint64_t split_index, uint64_t row_begin, uint64_t row_end);
extern "C" int32_t vortexFFIChunkCallback(void * context, FFI_VortexSplit * split, uint64_t split_index, uint64_t row_begin, uint64_t row_end)
{
    return static_cast<VortexBlockInputFormat *>(context)->onChunk(split, split_index, row_begin, row_end);
}

extern "C" void vortexFFIUsageCallback(void * context, FFI_VortexScanUsage usage);
extern "C" void vortexFFIUsageCallback(void *, FFI_VortexScanUsage usage)
{
    ProfileEvents::increment(ProfileEvents::VortexPrunedFiles, usage.pruned_files);
    ProfileEvents::increment(ProfileEvents::VortexScanEmptySplits, usage.empty_splits);
    ProfileEvents::increment(ProfileEvents::VortexPrunedSplits, usage.pruned_splits);
}

extern "C" void vortexFFIFinishCallback(void * context, const char * error);
extern "C" void vortexFFIFinishCallback(void * context, const char * error)
{
    static_cast<VortexBlockInputFormat *>(context)->onScanFinish(error);
}

VortexBlockInputFormat::VortexBlockInputFormat(
    ReadBuffer & in_,
    SharedHeader header_,
    const FormatSettings & format_settings_,
    FormatParserSharedResourcesPtr parser_shared_resources_,
    FormatFilterInfoPtr format_filter_info_,
    bool is_remote_fs_)
    : IInputFormat(header_, &in_)
    , block_missing_values(getPort().getHeader().columns())
    , format_settings(format_settings_)
    , parser_shared_resources(std::move(parser_shared_resources_))
    , format_filter_info(std::move(format_filter_info_))
    , is_remote_fs(is_remote_fs_)
{
}

VortexBlockInputFormat::~VortexBlockInputFormat()
{
    closeReader();
}

bool VortexBlockInputFormat::hasSeparateIORunner() const
{
    /// Without a parsing pool `read` runs every task inline, the reads included. The download pool
    /// may still exist, set up by a `Parquet` reader that initialized the shared resources first,
    /// but reads scheduled on it would be invisible to `read`, which would then take a read still
    /// in flight for a stuck scan.
    return parser_shared_resources && !parser_shared_resources->io_runner.isDisabled()
        && parser_shared_resources->parsing_runner.getMode() == ThreadPoolCallbackRunnerFast::Mode::ThreadPool;
}

ThreadPoolCallbackRunnerFast & VortexBlockInputFormat::runnerFor(FFI_VortexTaskQueue queue) const
{
    chassert(parser_shared_resources);
    if (queue == FFI_VortexTaskQueue::IO && hasSeparateIORunner())
        return parser_shared_resources->io_runner;
    return parser_shared_resources->parsing_runner;
}

FFI_VortexTaskQueue VortexBlockInputFormat::driverQueueFor(FFI_VortexTaskQueue queue) const
{
    return hasSeparateIORunner() ? queue : FFI_VortexTaskQueue::CPU;
}

size_t VortexBlockInputFormat::maxDrivers(FFI_VortexTaskQueue queue) const
{
    if (!parser_shared_resources)
        return 0;
    queue = driverQueueFor(queue);
    const auto & runner = runnerFor(queue);
    if (runner.getMode() != ThreadPoolCallbackRunnerFast::Mode::ThreadPool)
        return 0;
    /// Files read in parallel divide the pool between them, and the share grows back as they
    /// finish, so this is recomputed rather than cached.
    size_t threads = queue == FFI_VortexTaskQueue::IO ? parser_shared_resources->getIOThreadsPerReader()
                                                      : parser_shared_resources->getParsingThreadsPerReader();
    return std::max<size_t>(threads, 1);
}

void VortexBlockInputFormat::onNotify(FFI_VortexTaskQueue queue) noexcept
{
    if (closing.load(std::memory_order_acquire) || is_stopped)
        return;

    queue = driverQueueFor(queue);
    const size_t max_drivers = maxDrivers(queue);
    if (max_drivers == 0)
        return; /// There is no thread pool; `read` runs the tasks itself.

    /// The task was queued before this call, and a driver decrements the counter before it takes
    /// its last look at the queue. Both are sequentially consistent, so at least one of the two
    /// sides sees the other: either this call sees the driver leave, or the driver sees the task.
    size_t running = running_drivers[static_cast<size_t>(queue)].load(std::memory_order_seq_cst);
    while (running < max_drivers)
    {
        if (!running_drivers[static_cast<size_t>(queue)].compare_exchange_weak(running, running + 1, std::memory_order_relaxed))
            continue;

        try
        {
            runnerFor(queue)([this, queue, shutdown = tasks_shutdown]
            {
                /// After a long wait in the pool the reader may already have been destroyed, so
                /// `this` is not touched until the shutdown is ruled out. The lock is held for the
                /// whole run, which is what `stopTasks` waits for.
                std::shared_lock shutdown_lock(*shutdown, std::try_to_lock);
                if (!shutdown_lock.owns_lock())
                {
                    /// `running_drivers` is left alone: nothing reads it after the shutdown.
                    return;
                }
                driveQueue(queue);
            });
        }
        catch (...)
        {
            /// A task the runner refused to accept will never run, so undo the increment.
            running_drivers[static_cast<size_t>(queue)].fetch_sub(1, std::memory_order_relaxed);
            /// Stopping the scan here would notify this reader back on this same thread, and a
            /// second refusal would then lock `scan_mutex` recursively. `read` rethrows anyway.
            setBackgroundException(std::current_exception(), /* cancel_scan */ false);
        }
        return;
    }
}

static int64_t runDecodeTasks(const FFI_VortexRuntime * runtime, uint32_t max_tasks, char ** error)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::VortexDecodeMicroseconds);
    return vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::CPU, max_tasks, error);
}

void VortexBlockInputFormat::driveQueue(FFI_VortexTaskQueue queue) noexcept
{
    /// With one shared pool the CPU drivers run the reads as well; otherwise a file that got no
    /// I/O drivers of its own would wait for bytes nobody is fetching.
    const bool drive_io = queue == FFI_VortexTaskQueue::IO || !hasSeparateIORunner();
    const bool drive_cpu = queue == FFI_VortexTaskQueue::CPU;

    /// A driver that runs both queues has to alternate between them: draining the decoding queue
    /// first would leave the next splits waiting for reads that nobody has started.
    while (true)
    {
        char * error = nullptr;
        int64_t tasks = 0;
        if (drive_cpu)
            tasks = runDecodeTasks(runtime, /* max_tasks */ 16, &error);
        if (tasks >= 0 && drive_io)
        {
            int64_t io_tasks = vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::IO, /* max_tasks */ 16, &error);
            tasks = io_tasks < 0 ? io_tasks : tasks + io_tasks;
        }
        if (tasks < 0)
        {
            setBackgroundException(makeVortexException(takeVortexError(error), read_context->getException()));
            break;
        }
        if (tasks == 0)
            break;
    }

    /// The other side of the handshake in `onNotify`: a task queued between the last run and this
    /// line is picked up either by the check below or by its own notification. Relaxing either side
    /// lets both read stale values, which does happen on AArch64.
    running_drivers[static_cast<size_t>(queue)].fetch_sub(1, std::memory_order_seq_cst);

    if ((drive_cpu && vortex_ffi_runtime_pending(runtime, FFI_VortexTaskQueue::CPU) > 0)
        || (drive_io && vortex_ffi_runtime_pending(runtime, FFI_VortexTaskQueue::IO) > 0))
        onNotify(queue);

    /// `read` watches the same counter to tell a scan that is working from one that is stuck, so it
    /// has to be woken when a driver leaves. The mutex is taken first, or the wake-up could fall
    /// into the gap between its check and its wait.
    {
        std::lock_guard lock(delivery_mutex);
    }
    delivery_cv.notify_all();
}

void VortexBlockInputFormat::exportBlock(const FFI_VortexColumnView & view, DeliveredSplit & split)
{
    const size_t num_rows = view.rows;
    /// A chunk with no rows and no columns would end the read.
    if (num_rows == 0)
        return;
    auto decoded = exportVortexColumns(view, *scan_schema, format_settings, requested_types);

    ColumnPtr row_index;
    if (row_index_column)
    {
        row_index = decoded.front().column;
        decoded.erase(decoded.begin());
    }

    const Block & chunk_header = filter_steps.empty() ? getPort().getHeader() : read_header;
    auto add_piece = [&](ArrowIPC::RecordBatchDecoder::DecodedColumns & piece_columns, size_t length, ColumnPtr row_numbers)
    {
        DeliveredPiece piece;
        piece.missing_values = BlockMissingValues(chunk_header.columns());
        BlockMissingValues * missing_values_ptr = format_settings.defaults_for_omitted_fields ? &piece.missing_values : nullptr;
        piece.chunk = ArrowIPC::buildChunk(
            chunk_header, piece_columns, length, format_settings, /* allow_missing_columns */ true, geo_columns, missing_values_ptr,
            requested_types, visibility_only_structs);
        piece.row_numbers = std::move(row_numbers);
        if (filter_steps.empty() || applyFilterSteps(piece))
            split.pieces.push_back(std::move(piece));
    };

    /// One piece unless the row numbers are too far apart to share a chunk.
    const UInt64 * row_numbers = row_index ? assert_cast<const ColumnUInt64 &>(*row_index).getData().data() : nullptr;
    size_t length = row_numbers ? rowNumbersPieceLength(row_numbers, num_rows) : num_rows;

    /// The usual single piece takes the columns as they are. Several pieces each take a cut.
    if (length == num_rows)
    {
        add_piece(decoded, num_rows, row_index);
        return;
    }

    /// Only the row numbers split a block, so they are present here.
    for (size_t begin = 0; begin < num_rows; begin += length)
    {
        if (begin)
            length = rowNumbersPieceLength(row_numbers + begin, num_rows - begin);
        auto piece_columns = decoded;
        for (auto & column : piece_columns)
            column.column = column.column->cut(begin, length);
        add_piece(piece_columns, length, row_index->cut(begin, length));
    }
}

bool VortexBlockInputFormat::applyFilterSteps(DeliveredPiece & piece) const
{
    const size_t num_rows = piece.chunk.getNumRows();
    Block block = read_header.cloneWithColumns(piece.chunk.detachColumns());
    /// The rows of the piece that are left, empty while all are.
    IColumn::Filter kept;
    size_t rows = num_rows;
    for (size_t step_index = 0; step_index < filter_steps.size(); ++step_index)
    {
        const auto & step = filter_steps[step_index];
        Block step_block;
        for (const auto & name : step.actions->getRequiredColumns())
            step_block.insert(block.getByName(name));
        step.actions->execute(step_block, rows);
        for (const auto & column : step_block)
            if (auto position = block.findPositionByName(column.name))
                block.getByPosition(*position).column = column.column;
        if (!step.filter)
            continue;

        ProfileEvents::increment(ProfileEvents::VortexPrewhereStepRows, rows);
        const ColumnPtr mask_column = FilterDescription::preprocessFilterColumn(step_block.getByName(step.column_name).column);
        const auto & mask = assert_cast<const ColumnUInt8 &>(*mask_column).getData();
        const size_t passed = countBytesInFilter(mask);
        if (passed == 0)
            return false;
        if (passed == rows)
            continue;
        /// A column that nothing reads any more is not filtered.
        const auto & read_after = columns_read_after_step[step_index];
        for (size_t position = 0; position < block.columns(); ++position)
        {
            auto & column = block.getByPosition(position);
            if (read_after[position])
                column.column = column.column->filter(mask, passed);
            else
                column.column = column.type->createColumnConstWithDefaultValue(passed);
        }
        if (kept.empty())
            kept.assign(mask.begin(), mask.end());
        else
        {
            for (size_t row = 0, step_row = 0; row < num_rows; ++row)
            {
                if (kept[row])
                {
                    kept[row] = mask[step_row];
                    ++step_row;
                }
            }
        }
        rows = passed;
    }

    const Block & header = getPort().getHeader();
    BlockMissingValues missing_values(header.columns());
    for (size_t i = 0; i < header.columns(); ++i)
    {
        if (!piece.missing_values.hasDefaultBits(i))
            continue;
        const auto & bits = piece.missing_values.getDefaultsBitmask(i);
        for (size_t row = 0, kept_row = 0; row < num_rows; ++row)
        {
            if (!kept.empty() && !kept[row])
                continue;
            if (row < bits.size() && bits[row])
                missing_values.setBit(i, kept_row);
            ++kept_row;
        }
    }
    piece.missing_values = std::move(missing_values);
    if (piece.row_numbers && !kept.empty())
        piece.row_numbers = piece.row_numbers->filter(kept, rows);

    /// The header is the start of `read_header`.
    Columns columns;
    columns.reserve(header.columns());
    for (size_t i = 0; i < header.columns(); ++i)
        columns.push_back(block.getByPosition(i).column);
    piece.chunk = Chunk(std::move(columns), rows);
    return true;
}

void VortexBlockInputFormat::recordRowsOfBuckets(UInt64 row_begin, UInt64 row_end, const DeliveredSplit & split)
{
    if (row_begin >= row_end || row_end > num_buckets * VortexFileBucketInfo::rows_per_bucket)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Vortex scan delivered a split of the rows [{}, {}) of a file with {} buckets",
            row_begin, row_end, num_buckets);

    /// Found before the lock, so that the threads that convert the splits do not wait for each other.
    ColumnPtr best_value;
    const ITopKThresholdTracker * tracker = top_k_best_value_column ? format_filter_info->top_k_filter->threshold_tracker.get() : nullptr;
    for (const auto & piece : split.pieces)
    {
        if (!tracker || piece.chunk.getNumRows() == 0)
            continue;
        const ColumnPtr column = piece.chunk.getColumns()[*top_k_best_value_column]->convertToFullColumnIfConst();
        const size_t row = tracker->findBestRow(*column);
        if (!best_value || tracker->compareRows(*column, row, *best_value, 0) < 0)
            best_value = column->cut(row, 1);
    }

    /// The rows of a split can be in more than one bucket: each of them gets the split, which only makes it look closer to
    /// the condition and to the threshold than it is.
    std::lock_guard lock(buckets_mutex);
    for (UInt64 bucket = row_begin / VortexFileBucketInfo::rows_per_bucket; bucket * VortexFileBucketInfo::rows_per_bucket < row_end; ++bucket)
    {
        matched_buckets[bucket] = 1;
        if (best_value)
        {
            auto & current = top_k_best_values[bucket];
            if (!current || tracker->compareRows(*best_value, 0, *current, 0) < 0)
                current = best_value;
        }
    }
}

int32_t VortexBlockInputFormat::onChunk(FFI_VortexSplit * source, UInt64 split_index, UInt64 row_begin, UInt64 row_end) noexcept
{
    try
    {
        DeliveredSplit split;
        if (source)
        {
            ProfileEvents::increment(ProfileEvents::VortexScanSplits);

            Stopwatch convert_watch;
            SCOPE_EXIT({ ProfileEvents::increment(ProfileEvents::VortexConvertMicroseconds, convert_watch.elapsedMicroseconds()); });

            /// All blocks are converted here, on the thread that decoded the split, so that the
            /// conversion runs in parallel. `read` only hands out the finished pieces.
            split.holds_permit = true;
            bool last = false;
            const size_t max_rows = one_block_per_split ? std::numeric_limits<size_t>::max() : format_settings.vortex.max_block_size;
            while (!last)
                exportBlock(vortex_ffi_split_next(source, max_rows, &last), split);

            if (scan_has_buckets && std::ranges::any_of(split.pieces, [](const auto & piece) { return piece.chunk.getNumRows() > 0; }))
                recordRowsOfBuckets(row_begin, row_end, split);
        }

        {
            std::lock_guard lock(delivery_mutex);
            if (!delivered.emplace(split_index, std::move(split)).second)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Vortex scan delivered split {} twice", split_index);
        }
        delivery_cv.notify_all();
        return 0;
    }
    catch (...)
    {
        /// Returning non-zero is what stops the scan here, and it is reported back through
        /// `onScanFinish`. Cancelling instead would suppress that report, and the first chunks can
        /// arrive before `vortex_ffi_scan_create` has handed the scan over, so there is not even a
        /// handle to cancel with yet.
        setBackgroundException(std::current_exception(), /* cancel_scan */ false);
        return 1;
    }
}

void VortexBlockInputFormat::onScanFinish(const char * error) noexcept
{
    {
        std::lock_guard lock(delivery_mutex);
        if (error && !background_exception)
            background_exception = makeVortexException(error, read_context->getException());
        scan_finished = true;
    }
    delivery_cv.notify_all();
}

void VortexBlockInputFormat::setBackgroundException(std::exception_ptr exception, bool cancel_scan) noexcept
{
    {
        std::lock_guard lock(delivery_mutex);
        if (!background_exception)
            background_exception = std::move(exception);
    }
    delivery_cv.notify_all();
    if (cancel_scan)
        cancelScan();
}

void VortexBlockInputFormat::cancelScan() noexcept
{
    std::lock_guard lock(scan_mutex);
    if (scan)
        vortex_ffi_scan_cancel(scan);
}

void VortexBlockInputFormat::onCancel() noexcept
{
    is_stopped = 1;
    cancelScan();
    {
        /// The functions of a step run in the callbacks of the scan, which exists only after `filter_steps` is set.
        std::lock_guard lock(scan_mutex);
        if (scan)
            for (const auto & step : filter_steps)
                for (const auto & node : step.actions->getNodes())
                    if (node.type == ActionsDAG::ActionType::FUNCTION && node.function)
                        node.function->cancelExecution();
    }
    /// As above: the mutex keeps the wake-up out of the gap between the check and the wait.
    {
        std::lock_guard lock(delivery_mutex);
    }
    delivery_cv.notify_all();
}

void VortexBlockInputFormat::stopTasks()
{
    closing.store(true, std::memory_order_release);
    cancelScan();
    /// Cancelling drains the queues, which is what makes the running drivers stop; the ones still
    /// waiting in the pool find the shutdown and return without touching the reader.
    if (tasks_shutdown)
        tasks_shutdown->shutdown();
}

void VortexBlockInputFormat::closeReader()
{
    stopTasks();
    {
        std::lock_guard lock(scan_mutex);
        if (scan)
        {
            vortex_ffi_scan_free(scan);
            scan = nullptr;
        }
        scan_schema.reset();
        visibility_only_structs.clear();
    }
    {
        std::lock_guard lock(delivery_mutex);
        delivered.clear();
        next_split_index = 0;
        scan_finished = false;
        background_exception = nullptr;
    }
    pending_split.reset();
    for (auto & running : running_drivers)
        running.store(0, std::memory_order_relaxed);
    /// `tasks_shutdown` is deliberately not reset: a notification running right now may be copying
    /// it into a task it is scheduling, and that task will find the shutdown and return. The next
    /// scan gets a fresh one from `prepareReader`.
    if (reader)
    {
        vortex_ffi_reader_free(reader);
        reader = nullptr;
    }
    if (runtime)
    {
        vortex_ffi_runtime_free(runtime);
        runtime = nullptr;
    }
    file_schema.reset();
    file.reset();
    read_context.reset();
    closing.store(false, std::memory_order_release);
}

void VortexBlockInputFormat::prepareReader()
{
    if (parser_shared_resources)
    {
        parser_shared_resources->initOnce(
            [&]
            {
                /// A single parsing thread means no thread pool at all: the tasks then run inside
                /// `read`, on the thread of the query pipeline.
                if (parser_shared_resources->max_parsing_threads <= 1)
                    parser_shared_resources->parsing_runner.initManual();
                else
                    parser_shared_resources->parsing_runner.initThreadPool(
                        getFormatParsingThreadPool().get(),
                        parser_shared_resources->max_parsing_threads,
                        ThreadName::VORTEX_DECODER,
                        CurrentThread::getGroup());

                if (parser_shared_resources->max_parsing_threads > 1 && parser_shared_resources->max_io_threads > 0)
                    parser_shared_resources->io_runner.initThreadPool(
                        getFormatParsingThreadPool().get(),
                        parser_shared_resources->max_io_threads,
                        ThreadName::VORTEX_READER,
                        CurrentThread::getGroup());
            });
    }

    tasks_shutdown = std::make_shared<ShutdownHelper>();
    /// Everything that can put a task on this runtime is destroyed before the runtime itself.
    runtime = vortex_ffi_runtime_new(this, parser_shared_resources ? vortexFFINotifyCallback : nullptr);

    const size_t cpu_threads = std::max<size_t>(maxDrivers(FFI_VortexTaskQueue::CPU), 1);
    const size_t io_threads = std::max<size_t>(maxDrivers(FFI_VortexTaskQueue::IO), 1);

    read_context = std::make_unique<VortexReadContext>();
    VortexMetadataCache::MappedPtr cached_footer;
    if (metadata_cache)
        cached_footer = metadata_cache->getFooter(metadata_cache_key);
    reader = openVortexReader(
        runtime, *in, format_settings, is_stopped, file, *read_context, file_schema, io_threads, is_remote_fs, cached_footer.get());
    if (!reader)
        return;
    if (metadata_cache && !cached_footer)
    {
        /// Null for a file that is not worth opening with its footer.
        if (VortexFooterPtr footer{vortex_ffi_reader_footer(reader)})
            metadata_cache->set(metadata_cache_key, std::move(footer));
    }

    if (format_settings.parquet.allow_geoparquet_parser)
    {
        auto geo_it = file_schema->custom_metadata.find("geo");
        geo_columns = parseGeoMetadataEncoding(geo_it != file_schema->custom_metadata.end() ? &geo_it->second : nullptr);
    }
    const VortexScanPlan plan = planVortexScan(getPort().getHeader(), *file_schema, format_filter_info.get(), format_settings, log);
    top_k_threshold_pushed = plan.has_top_k_threshold;
    filter_steps = plan.filter_steps;
    read_header = getPort().getHeader();
    for (const auto & input : plan.step_inputs)
        read_header.insert({input.type->createColumn(), input.type, input.name});
    columns_read_after_step.resize(filter_steps.size());
    for (size_t step = 0; step < filter_steps.size(); ++step)
    {
        auto & read_after = columns_read_after_step[step];
        read_after.assign(read_header.columns(), 0);
        std::fill_n(read_after.begin(), getPort().getHeader().columns(), 1);
        for (size_t later = step + 1; later < filter_steps.size(); ++later)
            for (const auto & name : filter_steps[later].actions->getRequiredColumns())
                if (auto position = read_header.findPositionByName(name))
                    read_after[*position] = 1;
    }

    /// With case-insensitive matching, header columns of different types can read one field. They are all taken
    /// from the one decoded field, which is then decoded with the requirements of all of them, as in `Arrow`.
    const ArrowIPC::DictionaryRegistry no_dictionaries;
    requested_types = ArrowIPC::RecordBatchDecoder(*file_schema, format_settings, no_dictionaries).bindRequestedTypes(read_header);

    /// Strings read as `IPv6` or as a 128-bit or 256-bit integer are raw bytes only if all values in the block have the
    /// width of the type (see `ArrowIPC::reinterpretStringLeaf`). For the result not to depend on
    /// `input_format_vortex_max_block_size`, such a read converts each split as one block.
    const auto is_raw_byte_type = [](const IDataType & type) { return ArrowIPC::rawByteWidth(WhichDataType(type)) != 0; };
    for (const auto & column : read_header)
        one_block_per_split |= anyInTypeTree(*column.type, is_raw_byte_type);

    const UInt64 num_rows = vortex_ffi_reader_row_count(reader);
    num_buckets = (num_rows + VortexFileBucketInfo::rows_per_bucket - 1) / VortexFileBucketInfo::rows_per_bucket;
    /// A row selection returns only the rows it names, so with it a bucket without returned rows can still have rows of
    /// the condition. It needs no buckets to read either: the rows it names have passed the condition, and the buckets
    /// the query condition cache leaves out have no such rows.
    const VortexFileBucketInfo * buckets = plan.rows_to_read ? nullptr : buckets_to_read.get();
    if (buckets)
    {
        const auto & ids = buckets->bucket_ids;
        if (ids.empty() || std::ranges::adjacent_find(ids, std::greater_equal<>()) != ids.end() || ids.back() >= num_buckets)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "The buckets to read are not sorted and unique buckets of the {} buckets of the Vortex file", num_buckets);
        ProfileEvents::increment(ProfileEvents::VortexScanSkippedBuckets, num_buckets - ids.size());
    }
    const FormatTopKFilterInfo * top_k_filter = format_filter_info ? format_filter_info->top_k_filter.get() : nullptr;
    tracks_buckets = !plan.rows_to_read
        && (buckets || (format_filter_info && format_filter_info->condition_hash) || (top_k_filter && top_k_filter->track_row_group_best_values));
    if (tracks_buckets)
    {
        std::lock_guard lock(buckets_mutex);
        matched_buckets.assign(num_buckets, 0);
        const auto * sort_column = top_k_filter ? getPort().getHeader().findByName(top_k_filter->column_name) : nullptr;
        if (sort_column && top_k_filter->track_row_group_best_values && sort_column->type->equals(*top_k_filter->threshold_tracker->getDataType()))
        {
            top_k_best_value_column = getPort().getHeader().getPositionByName(top_k_filter->column_name);
            top_k_best_values.assign(num_buckets, ColumnPtr{});
        }
    }

    if (need_only_count || (plan.column_names.empty() && !plan.filter && filter_steps.empty()))
    {
        /// A scanless read still owes its consumer the row numbers it asked for: `_row_number` and
        /// lazy materialization are not satisfied by a bare row count. `plan.rows_to_read` points
        /// into `format_filter_info`, which this format keeps alive.
        rows_without_columns_selection = plan.rows_to_read;
        if (plan.rows_to_read)
        {
            pending_rows_without_columns = plan.rows_to_read->size();
        }
        else if (buckets)
        {
            for (const size_t bucket : buckets->bucket_ids | std::views::reverse)
            {
                const UInt64 begin = bucket * VortexFileBucketInfo::rows_per_bucket;
                const UInt64 end = std::min(begin + VortexFileBucketInfo::rows_per_bucket, num_rows);
                if (!rows_without_columns_ranges.empty() && rows_without_columns_ranges.back().first == end)
                    rows_without_columns_ranges.back().first = begin;
                else
                    rows_without_columns_ranges.emplace_back(begin, end);
                pending_rows_without_columns += end - begin;
            }
        }
        else if (num_rows)
        {
            rows_without_columns_ranges.emplace_back(0, num_rows);
            pending_rows_without_columns = num_rows;
        }
        row_index_column = format_filter_info && format_filter_info->need_row_numbers;

        /// Every row of the buckets is returned.
        if (tracks_buckets)
        {
            std::lock_guard lock(buckets_mutex);
            for (const auto & [begin, end] : rows_without_columns_ranges)
                for (UInt64 bucket = begin / VortexFileBucketInfo::rows_per_bucket; bucket * VortexFileBucketInfo::rows_per_bucket < end; ++bucket)
                    matched_buckets[bucket] = 1;
        }
        return;
    }

    /// Points into `plan.column_names`, which must not be modified from here on.
    VectorWithMemoryTracking<const char *> column_name_pointers;
    column_name_pointers.reserve(plan.column_names.size());
    for (const auto & name : plan.column_names)
        column_name_pointers.push_back(name.c_str());

    FFI_VortexScanOptions options{};

    preserve_order = format_settings.vortex.preserve_order || plan.rows_to_read;
    /// A split the filter emptied only tells us that the file order moved on, and on a selective
    /// scan nearly every split is empty - so ask for them only when the order is what we restore.
    options.report_empty_splits = preserve_order;

    if (plan.rows_to_read)
    {
        options.row_selection_begin = plan.rows_to_read->begin();
        options.row_selection_len = plan.rows_to_read->size();
    }

    /// Null would mean every column.
    static const char * const no_columns[] = {nullptr};
    options.columns = column_name_pointers.empty() ? no_columns : column_name_pointers.data();
    options.num_columns = column_name_pointers.size();
    options.filter = plan.filter.get();

    row_index_column = format_filter_info && format_filter_info->need_row_numbers;
    options.row_index_column = row_index_column;

    /// Only read while the scan is created.
    VectorWithMemoryTracking<UInt64> bucket_ids;
    if (tracks_buckets && !plan.filter && filter_steps.empty() && !buckets && !top_k_best_value_column)
    {
        /// Without a filter the scan returns every row, so it does not have to tell the buckets of its splits.
        std::lock_guard lock(buckets_mutex);
        std::fill(matched_buckets.begin(), matched_buckets.end(), 1);
    }
    else if (tracks_buckets)
    {
        scan_has_buckets = true;
        options.bucket_rows = VortexFileBucketInfo::rows_per_bucket;
        if (buckets)
        {
            bucket_ids.assign(buckets->bucket_ids.begin(), buckets->bucket_ids.end());
            options.buckets = bucket_ids.data();
            options.num_buckets = bucket_ids.size();
        }
    }

    /// Splits allowed in flight at once: being read, decoded, or queued for `read`. Two per
    /// decoding thread leaves each thread something to decode while the next split is still being
    /// read. The limit is low because it counts splits and not bytes, and the decoded chunks of a
    /// wide projection are large.
    options.max_splits_in_flight = static_cast<uint32_t>(std::clamp<size_t>(2 * cpu_threads, 4, 64));

    FFI_VortexScanCallbacks callbacks{};
    callbacks.context = this;
    callbacks.on_chunk = vortexFFIChunkCallback;
    callbacks.on_usage = vortexFFIUsageCallback;
    callbacks.on_finish = vortexFFIFinishCallback;

    /// A split can reach `onChunk` before `vortex_ffi_scan_create` has returned, so the schema it
    /// is converted with has to exist beforehand: the file schema projected to the requested
    /// columns, the same way the library projects it.
    auto new_scan_schema = std::make_shared<ArrowIPC::ArrowSchema>();
    new_scan_schema->fields.reserve(plan.column_names.size() + 1);
    if (row_index_column)
    {
        /// The library names it by this rule too, so that it cannot collide with a column of the file.
        String row_index_name = "_row_index";
        while (std::ranges::find(plan.column_names, row_index_name) != plan.column_names.end())
            row_index_name.insert(0, "_");
        ArrowIPC::ArrowField row_index_field;
        row_index_field.name = row_index_name;
        row_index_field.type.kind = ArrowIPC::TypeKind::Int;
        row_index_field.type.bit_width = 64;
        row_index_field.type.is_signed = false;
        new_scan_schema->fields.push_back(std::move(row_index_field));
    }
    for (const auto & name : plan.column_names)
    {
        auto it = std::ranges::find_if(file_schema->fields, [&](const auto & field) { return field.name == name; });
        chassert(it != file_schema->fields.end());
        new_scan_schema->fields.push_back(*it);
    }
    scan_schema = std::move(new_scan_schema);
    visibility_only_structs = ArrowIPC::RecordBatchDecoder(*scan_schema, format_settings, no_dictionaries)
        .collectVisibilityOnlyStructs(/*keep_top_level_fields=*/nullptr, &requested_types);

    /// The statistics describe the whole file, not a selection of its rows or their numbers.
    if (format_filter_info && format_filter_info->min_max_from_statistics && !plan.rows_to_read && !buckets && !row_index_column)
    {
        if (auto piece = readMinMaxFromStatistics(column_name_pointers))
        {
            ProfileEvents::increment(ProfileEvents::VortexReadMinMaxFromStatistics);
            min_max_from_statistics = true;
            pending_split.emplace().pieces.push_back(std::move(*piece));
            return;
        }
    }

    char * error = nullptr;
    auto * new_scan = vortex_ffi_scan_create(reader, &options, &callbacks, &error);
    if (!new_scan)
    {
        /// The scan is started last, after everything that can fail, so nothing was delivered yet;
        /// this only makes sure no driver of this reader is running when the exception propagates.
        stopTasks();
        String message = takeVortexError(error);
        /// The translator only builds filters the scan can bind, so a failure here is a bug in it;
        /// the expression is the piece of context that makes such a report actionable.
        if (plan.filter)
            message += fmt::format(" (the scan was created with the pushed-down filter: {})", vortexExpressionToString(plan.filter.get()));
        std::rethrow_exception(makeVortexException(message, read_context->getException()));
    }

    /// The scan is owned from here on: what follows can throw (the import of the schema allocates),
    /// and `closeReader` cancels and frees only the scan it finds in the member.
    {
        std::lock_guard scan_lock(scan_mutex);
        scan = new_scan;
    }

    /// Cross-check that the library projects the schema the same way (the comparison itself is
    /// done in debug and sanitizer builds only).
    ::ArrowSchema c_schema{};
    if (vortex_ffi_scan_schema(new_scan, &c_schema, &error) == 0)
    {
        SCOPE_EXIT({
            if (c_schema.release)
                c_schema.release(&c_schema);
        });
        [[maybe_unused]] const auto library_schema = ArrowIPC::importSchemaFromC(c_schema);
        chassert(library_schema.fields.size() == scan_schema->fields.size());
        for ([[maybe_unused]] size_t i = 0; i < library_schema.fields.size(); ++i)
            chassert(library_schema.fields[i].name == scan_schema->fields[i].name
                && library_schema.fields[i].type.kind == scan_schema->fields[i].type.kind);
    }
    else if (error)
    {
        vortex_ffi_free_string(error);
    }
}

std::optional<VortexBlockInputFormat::DeliveredPiece>
VortexBlockInputFormat::readMinMaxFromStatistics(const VectorWithMemoryTracking<const char *> & columns)
{
    /// The rows stand for the file only if all the columns of the header are columns of the file.
    const Block & header = getPort().getHeader();
    if (columns.size() != header.columns())
        return {};
    for (const auto & column : header)
        if (!FormatFilterInfo::canTakeMinMaxFromStatistics(column.type))
            return {};

    char * error = nullptr;
    FFI_VortexSplit * split = vortex_ffi_reader_min_max(reader, columns.data(), columns.size(), &error);
    if (!split)
    {
        if (error)
            throwVortexError(error, read_context->getException());
        return {};
    }
    SCOPE_EXIT(vortex_ffi_split_free(split));

    bool last = false;
    const FFI_VortexColumnView view = vortex_ffi_split_next(split, std::numeric_limits<size_t>::max(), &last);
    auto file_columns = exportVortexColumns(view, *scan_schema, format_settings, requested_types);
    DeliveredPiece piece;
    piece.missing_values = BlockMissingValues(header.columns());
    piece.chunk = ArrowIPC::buildChunk(
        header, file_columns, view.rows, format_settings, /* allow_missing_columns */ true, geo_columns,
        format_settings.defaults_for_omitted_fields ? &piece.missing_values : nullptr, requested_types, visibility_only_structs);

    /// The rows are converted to the header like the rows of the file, so their `min` and `max` are those of reading it if the
    /// conversion keeps every value between the bounds. It does if it keeps both bounds and the header type has at least the
    /// scale of the file type, because each of these types holds the multiples of its unit in a range.
    for (size_t i = 0; i < header.columns(); ++i)
    {
        const DataTypePtr file_type = removeNullable(file_columns[i].type);
        const DataTypePtr header_type = removeNullable(header.getByPosition(i).type);
        if (!FormatFilterInfo::canTakeMinMaxFromStatistics(file_type)
            || tryGetDecimalScale(*header_type).value_or(0) < tryGetDecimalScale(*file_type).value_or(0))
            return {};

        const Field min = (*file_columns[i].column)[0];
        const Field max = (*file_columns[i].column)[1];
        const IColumn & column = *piece.chunk.getColumns()[i];
        /// Statistics with the minimum above the maximum are invalid.
        if (accurateLess(max, min) || !accurateEquals(min, column[0]) || !accurateEquals(max, column[1]))
            return {};
    }
    return piece;
}

Chunk VortexBlockInputFormat::takePendingPiece()
{
    auto & split = *pending_split;
    DeliveredPiece piece = std::move(split.pieces[split.next_piece]);
    ++split.next_piece;

    if (split.next_piece == split.pieces.size())
    {
        /// Frees a slot, so the scan may read one split further ahead.
        pending_split.reset();

        std::lock_guard lock(scan_mutex);
        if (scan)
            vortex_ffi_scan_release(scan, 1);
    }

    block_missing_values = std::move(piece.missing_values);
    if (piece.row_numbers)
    {
        const auto & row_numbers = assert_cast<const ColumnUInt64 &>(*piece.row_numbers).getData();
        piece.chunk.getChunkInfos().add(makeRowNumbers(row_numbers.data(), row_numbers.size()));
    }
    return std::move(piece.chunk);
}

Chunk VortexBlockInputFormat::readWithoutColumns()
{
    if (!pending_rows_without_columns)
        return {};

    size_t num_rows = std::min<UInt64>(pending_rows_without_columns, format_settings.vortex.max_block_size);
    std::shared_ptr<ChunkInfoRowNumbers> row_numbers;
    if (rows_without_columns_selection)
    {
        const UInt64 * selected = rows_without_columns_selection->data() + rows_without_columns_delivered;
        /// Selected rows that are too far apart to share a chunk go to the next one.
        if (row_index_column)
        {
            num_rows = rowNumbersPieceLength(selected, num_rows);
            row_numbers = makeRowNumbers(selected, num_rows);
        }
        rows_without_columns_delivered += num_rows;
    }
    else
    {
        /// No scan means no filter and no reordering: the rows are the ranges in their own order, and a
        /// chunk does not go past the end of a range, so that its row numbers are consecutive.
        auto & range = rows_without_columns_ranges.back();
        num_rows = std::min<UInt64>(num_rows, range.second - range.first);
        if (row_index_column)
            row_numbers = std::make_shared<ChunkInfoRowNumbers>(range.first);
        range.first += num_rows;
        if (range.first == range.second)
            rows_without_columns_ranges.pop_back();
    }
    pending_rows_without_columns -= num_rows;

    /// No column is read from the file: every column of the header is filled with defaults.
    BlockMissingValues * block_missing_values_ptr = format_settings.defaults_for_omitted_fields ? &block_missing_values : nullptr;
    ArrowIPC::RecordBatchDecoder::DecodedColumns no_columns;
    auto chunk = ArrowIPC::buildChunk(
        getPort().getHeader(), no_columns, num_rows, format_settings, /* allow_missing_columns */ true, geo_columns, block_missing_values_ptr,
        requested_types, /* visibility_only_structs */ {});

    if (row_numbers)
        chunk.getChunkInfos().add(std::move(row_numbers));

    return chunk;
}

Chunk VortexBlockInputFormat::read()
{
    if (!reader && !count_returned)
        prepareReader();

    if (is_stopped)
        return {};

    if (need_only_count)
    {
        if (count_returned)
            return {};
        count_returned = true;
        /// The rows of the buckets to read, or of the whole file.
        return getChunkForCount(rows_without_columns_selection ? vortex_ffi_reader_row_count(reader) : pending_rows_without_columns);
    }

    block_missing_values.clear();

    if (pending_split)
    {
        /// The bytes were attributed to the first piece of the split already.
        approx_bytes_read_for_chunk = 0;
        return takePendingPiece();
    }

    if (!scan)
        return readWithoutColumns();

    /// Without a thread pool the tasks have to be run here, between the waits.
    const bool run_tasks_inline
        = !parser_shared_resources || parser_shared_resources->parsing_runner.getMode() != ThreadPoolCallbackRunnerFast::Mode::ThreadPool;

    /// Consecutive waits that found the scan making no progress.
    size_t idle_checks = 0;

    std::unique_lock lock(delivery_mutex);
    while (true)
    {
        if (background_exception)
            std::rethrow_exception(background_exception);
        if (is_stopped)
            return {};

        if (!delivered.empty())
        {
            auto it = delivered.begin();
            if (!preserve_order || it->first == next_split_index)
            {
                const UInt64 split_index = it->first;
                DeliveredSplit split = std::move(it->second);
                delivered.erase(it);
                next_split_index = std::max(next_split_index, split_index) + 1;
                lock.unlock();

                if (split.pieces.empty())
                {
                    /// The split matched no rows; it only moves the file order forward.
                    if (split.holds_permit)
                    {
                        std::lock_guard scan_lock(scan_mutex);
                        if (scan)
                            vortex_ffi_scan_release(scan, 1);
                    }
                    lock.lock();
                    continue;
                }

                pending_split.emplace(std::move(split));
                /// The bytes read since the previous chunk was returned are attributed to this one.
                size_t bytes_read = read_context->bytes_read.load(std::memory_order_relaxed);
                approx_bytes_read_for_chunk = bytes_read - previous_approx_bytes_read;
                previous_approx_bytes_read = bytes_read;
                return takePendingPiece();
            }

            /// The split due next in file order has not arrived yet. Splits are delivered in the
            /// order they finish, so that is normal - unless the scan is already over.
            if (scan_finished)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Vortex reader lost split {} of the scan (the next delivered one is {})",
                    next_split_index,
                    it->first);
        }
        else if (scan_finished)
        {
            return {};
        }

        if (run_tasks_inline)
        {
            lock.unlock();
            char * error = nullptr;
            int64_t cpu_tasks = runDecodeTasks(runtime, /* max_tasks */ 8, &error);
            int64_t io_tasks = cpu_tasks < 0 ? 0 : vortex_ffi_runtime_run(runtime, FFI_VortexTaskQueue::IO, /* max_tasks */ 8, &error);
            if (cpu_tasks < 0 || io_tasks < 0)
                throwVortexError(error, read_context->getException());
            lock.lock();
            if (cpu_tasks == 0 && io_tasks == 0)
            {
                /// Nothing ran and nothing can run: no other thread will make this call progress.
                if (!scan_finished && !background_exception && !is_stopped)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Deadlock in the Vortex reader (single-threaded)");
            }
            continue;
        }

        /// The timeout is a safety net: the protocol between the notifications and the drivers
        /// should never leave a runnable task without a driver, but a bug there has to cost a stall
        /// rather than a query that never returns.
        Stopwatch wait_watch;
        const auto wait_status = delivery_cv.wait_for(lock, PROGRESS_CHECK_PERIOD);
        ProfileEvents::increment(ProfileEvents::VortexReadWaitMicroseconds, wait_watch.elapsedMicroseconds());
        if (wait_status != std::cv_status::timeout)
            continue;

        const bool idle = running_drivers[static_cast<size_t>(FFI_VortexTaskQueue::CPU)].load(std::memory_order_relaxed) == 0
            && running_drivers[static_cast<size_t>(FFI_VortexTaskQueue::IO)].load(std::memory_order_relaxed) == 0;
        if (!idle || scan_finished || background_exception)
        {
            idle_checks = 0;
            continue;
        }

        lock.unlock();
        const bool has_tasks = vortex_ffi_runtime_pending(runtime, FFI_VortexTaskQueue::CPU) > 0
            || vortex_ffi_runtime_pending(runtime, FFI_VortexTaskQueue::IO) > 0;
        if (has_tasks)
        {
            /// Tasks are queued and nothing is running them, which should not be reachable.
            /// Schedule the drivers again rather than hang.
            onNotify(FFI_VortexTaskQueue::CPU);
            onNotify(FFI_VortexTaskQueue::IO);
            idle_checks = 0;
        }
        else
        {
            /// Nothing queued and nothing running. Counted rather than reported at once, so that a
            /// task on its way into the queue is not mistaken for a dead scan.
            ++idle_checks;
        }
        lock.lock();

        const bool nothing_deliverable = delivered.empty() || (preserve_order && delivered.begin()->first != next_split_index);
        if (idle_checks >= IDLE_CHECKS_BEFORE_STUCK && nothing_deliverable && !scan_finished && !background_exception && !is_stopped)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Deadlock in the Vortex reader (thread pool)");
    }
}

void VortexBlockInputFormat::setMetadataCache(std::shared_ptr<Vortex::VortexMetadataCache> cache, String key)
{
    metadata_cache = std::move(cache);
    metadata_cache_key = std::move(key);
}

void VortexBlockInputFormat::resetParser()
{
    /// The scan tasks read through the buffer the base class is about to drain.
    closeReader();
    IInputFormat::resetParser();

    /// The next buffer can be another file.
    metadata_cache.reset();

    pending_rows_without_columns = 0;
    rows_without_columns_selection = nullptr;
    rows_without_columns_delivered = 0;
    rows_without_columns_ranges.clear();
    count_returned = false;
    min_max_from_statistics = false;
    buckets_to_read.reset();
    tracks_buckets = false;
    scan_has_buckets = false;
    num_buckets = 0;
    top_k_best_value_column.reset();
    top_k_threshold_pushed = false;
    read_header.clear();
    filter_steps.clear();
    columns_read_after_step.clear();
    {
        std::lock_guard lock(buckets_mutex);
        matched_buckets.clear();
        top_k_best_values.clear();
    }
    block_missing_values.clear();
    approx_bytes_read_for_chunk = 0;
    previous_approx_bytes_read = 0;
}

void VortexBlockInputFormat::resetReadBuffer()
{
    /// Same here: the buffer the scan tasks read through is about to be released.
    closeReader();
    IInputFormat::resetReadBuffer();
    /// The next buffer can be another file.
    metadata_cache.reset();
}

const BlockMissingValues * VortexBlockInputFormat::getMissingValues() const
{
    return &block_missing_values;
}

void VortexBlockInputFormat::setBucketsToRead(const FileBucketInfoPtr & buckets_to_read_)
{
    if (reader)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Vortex reader already initialized");
    buckets_to_read = std::dynamic_pointer_cast<const VortexFileBucketInfo>(buckets_to_read_);
    if (buckets_to_read_ && !buckets_to_read)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The buckets to read of a Vortex file are buckets of format {}", buckets_to_read_->getFormatName());
}

std::optional<std::pair<VectorWithMemoryTracking<size_t>, size_t>> VortexBlockInputFormat::getMatchedBuckets() const
{
    if (!tracks_buckets || min_max_from_statistics)
        return std::nullopt;
    /// Without `filter_rows` the threshold is only to skip whole row groups by their statistics, and the storage writes the
    /// buckets under the key of the condition alone, while the scan drops every row beyond the threshold. The scan takes no
    /// threshold of a type of variable size, which is the only kind without `filter_rows`.
    if (top_k_threshold_pushed && !format_filter_info->top_k_filter->filter_rows)
        return std::nullopt;

    VectorWithMemoryTracking<size_t> matched;
    std::lock_guard lock(buckets_mutex);
    for (size_t bucket = 0; bucket < matched_buckets.size(); ++bucket)
        if (matched_buckets[bucket])
            matched.push_back(bucket);
    return std::make_pair(std::move(matched), num_buckets);
}

VectorWithMemoryTracking<std::pair<size_t, Field>> VortexBlockInputFormat::getTopKBestValuesOfBuckets() const
{
    VectorWithMemoryTracking<std::pair<size_t, Field>> result;
    std::lock_guard lock(buckets_mutex);
    for (size_t bucket = 0; bucket < top_k_best_values.size(); ++bucket)
        if (top_k_best_values[bucket])
            result.emplace_back(bucket, (*top_k_best_values[bucket])[0]);
    return result;
}

bool VortexBlockInputFormat::isTopKFilterApplied() const
{
    return top_k_threshold_pushed && format_filter_info->top_k_filter->filter_rows;
}

void VortexFileBucketInfo::serialize(WriteBuffer & buffer, size_t /*protocol_version*/) const
{
    writeVarUInt(bucket_ids.size(), buffer);
    for (const size_t bucket : bucket_ids)
        writeVarUInt(bucket, buffer);
}

void VortexFileBucketInfo::deserialize(ReadBuffer & buffer, size_t /*protocol_version*/)
{
    /// The count comes from the peer, so the list grows as the elements arrive.
    size_t size = 0;
    readVarUInt(size, buffer);
    bucket_ids.clear();
    for (size_t i = 0; i < size; ++i)
    {
        size_t bucket = 0;
        readVarUInt(bucket, buffer);
        bucket_ids.push_back(bucket);
    }
}

String VortexFileBucketInfo::getIdentifier() const
{
    String result;
    for (const size_t bucket : bucket_ids)
        result += "_" + std::to_string(bucket);
    return result;
}

std::shared_ptr<FileBucketInfo> VortexFileBucketInfo::filterByMatchingRowGroups(const RowGroupIndices & matching_row_groups) const
{
    if (matching_row_groups.empty())
        return nullptr;
    if (bucket_ids.empty())
        return std::make_shared<VortexFileBucketInfo>(matching_row_groups);
    RowGroupIndices filtered;
    std::ranges::set_intersection(bucket_ids, matching_row_groups, std::back_inserter(filtered));
    if (filtered.empty())
        return nullptr;
    return std::make_shared<VortexFileBucketInfo>(std::move(filtered));
}

VortexSchemaReader::VortexSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_)
    : ISchemaReader(in_)
    , format_settings(format_settings_)
{
}

VortexSchemaReader::~VortexSchemaReader()
{
    if (reader)
        vortex_ffi_reader_free(reader);
    if (runtime)
        vortex_ffi_runtime_free(runtime);
}

void VortexSchemaReader::initializeIfNeeded()
{
    if (reader)
        return;

    /// No notification callback: this thread runs the tasks of the footer read itself.
    if (!runtime)
        runtime = vortex_ffi_runtime_new(nullptr, nullptr);
    read_context = std::make_unique<VortexReadContext>();
    reader = openVortexReader(
        runtime,
        in,
        format_settings,
        is_stopped,
        file,
        *read_context,
        file_schema,
        /* io_threads */ 1,
        /* is_remote_fs */ false,
        /* footer */ nullptr);
}

NamesAndTypesList VortexSchemaReader::readSchema()
{
    initializeIfNeeded();

    /// As the Apache Arrow library reader inferred the types of Vortex files: a field is nullable as in the file unless
    /// `schema_inference_make_columns_nullable` is 0, which removes `Nullable` at every depth, and with 1 the types are
    /// then made nullable recursively, which stops at a type that is nullable already (so the elements of a nullable
    /// struct keep their nullability).
    const UInt64 make_columns_nullable = format_settings.schema_inference_make_columns_nullable;
    NamesAndTypesList result;
    for (const auto & field : file_schema->fields)
    {
        auto type = ArrowIPC::fieldToCHType(
            field, format_settings, make_columns_nullable != 0 && ArrowIPC::isNullableField(field), /* allow_null_type */ true);
        if (make_columns_nullable == 0)
            type = ArrowIPC::removeNullableForInference(type, format_settings);
        else if (make_columns_nullable == 1)
            type = makeNullableRecursively(type, format_settings);
        result.emplace_back(field.name, std::move(type));
    }
    return result;
}

std::optional<size_t> VortexSchemaReader::readNumberOrRows()
{
    initializeIfNeeded();
    return vortex_ffi_reader_row_count(reader);
}

void registerInputFormatVortex(FormatFactory & factory);
void registerInputFormatVortex(FormatFactory & factory)
{
    /// With the path and the version of the file, its footer can be cached.
    factory.registerRandomAccessInputFormatWithMetadata(
        "Vortex",
        [](ReadBuffer & buf,
           const Block & sample,
           const FormatSettings & settings,
           const ReadSettings & /* read_settings */,
           bool is_remote_fs,
           FormatParserSharedResourcesPtr parser_shared_resources,
           FormatFilterInfoPtr format_filter_info,
           const std::optional<RelativePathWithMetadata> & object_with_metadata,
           const ContextPtr & context) -> InputFormatPtr
        {
            auto format = std::make_shared<VortexBlockInputFormat>(
                buf,
                std::make_shared<const Block>(sample),
                settings,
                std::move(parser_shared_resources),
                std::move(format_filter_info),
                is_remote_fs);
            /// The version identifies the bytes of the file, not the bytes decompressed from them.
            if (object_with_metadata && context->getSettingsRef()[Setting::use_vortex_metadata_cache]
                && !dynamic_cast<const CompressedReadBufferWrapper *>(&buf))
            {
                /// A zero-sized cache keeps nothing, so it is not even looked up.
                auto cache = context->tryGetVortexMetadataCache();
                auto key = VortexMetadataCache::makeKey(*object_with_metadata);
                if (cache && cache->maxSizeInBytes() != 0 && key)
                    format->setMetadataCache(std::move(cache), std::move(*key));
            }
            return format;
        });
    factory.registerRandomAccessInputFormat(
        "Vortex",
        [](ReadBuffer & buf,
           const Block & sample,
           const FormatSettings & settings,
           const ReadSettings & /* read_settings */,
           bool is_remote_fs,
           FormatParserSharedResourcesPtr parser_shared_resources,
           FormatFilterInfoPtr format_filter_info) -> InputFormatPtr
        {
            return std::make_shared<VortexBlockInputFormat>(
                buf,
                std::make_shared<const Block>(sample),
                settings,
                std::move(parser_shared_resources),
                std::move(format_filter_info),
                is_remote_fs);
        }, /*supports_reset_parser=*/ true);
    factory.markFormatSupportsSubsetOfColumns("Vortex");
    factory.registerPrewhereSupportChecker("Vortex", [](const FormatSettings &) { return true; });
    factory.registerFileBucketInfo("Vortex", [] { return std::make_shared<VortexFileBucketInfo>(); });

    factory.setDocumentation("Vortex", Documentation{.description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

[Vortex](https://vortex.dev/) is an extensible columnar file format for compressed Apache Arrow-compatible data,
designed for fast scans and random access. ClickHouse supports reading and writing Vortex files.

## Data types matching {#data-types-matching-vortex}

The table below shows the Vortex data types and the corresponding ClickHouse [data types](/reference/data-types/index)
in `INSERT` and `SELECT` queries.

| Vortex data type (`INSERT`)         | ClickHouse data type                                          | Vortex data type (`SELECT`) |
|-------------------------------------|---------------------------------------------------------------|-----------------------------|
| `Bool`                              | [Bool](/reference/data-types/boolean)                         | `Bool`                      |
| `I8`, `U8`                          | [Int8/UInt8](/reference/data-types/int-uint)                  | `I8`, `U8`                  |
| `I16`, `U16`                        | [Int16/UInt16](/reference/data-types/int-uint)                | `I16`, `U16`                |
| `I32`, `U32`                        | [Int32/UInt32](/reference/data-types/int-uint)                | `I32`, `U32`                |
| `I64`, `U64`                        | [Int64/UInt64](/reference/data-types/int-uint)                | `I64`, `U64`                |
| `F32`                               | [Float32](/reference/data-types/float)                        | `F32`                       |
| `F64`                               | [Float64](/reference/data-types/float)                        | `F64`                       |
| `Utf8`, `Binary`                    | [String](/reference/data-types/string)                        | `Utf8` (`Binary` with `output_format_vortex_string_as_string = 0`) |
| `Binary`                            | [FixedString](/reference/data-types/fixedstring)              | `Binary`                    |
| `Decimal`                           | [Decimal](/reference/data-types/decimal)                      | `Decimal`                   |
| `vortex.date`                       | [Date32](/reference/data-types/date32)                        | `vortex.date`               |
| `vortex.timestamp`                  | [DateTime](/reference/data-types/datetime)/[DateTime64](/reference/data-types/datetime64) | `vortex.timestamp` |
| `vortex.time`                       | [Time64](/reference/data-types/time64)                        | `vortex.time`               |
| `List`                              | [Array](/reference/data-types/array)                          | `List`                      |
| `Struct`                            | [Tuple](/reference/data-types/tuple)                          | `Struct`                    |
| `Map`                               | [Map](/reference/data-types/map)                              | `Map`                       |
| `Null`                              | [Nullable(Nothing)](/reference/data-types/special-data-types/nothing) | `Null`             |

Other types are not supported. In particular, [Int128/UInt128/Int256/UInt256](/reference/data-types/int-uint),
[IPv6](/reference/data-types/ipv6) and [Interval](/reference/data-types/special-data-types/interval) columns
cannot be written to Vortex files. Writing a [Map](/reference/data-types/map) nested in an
[Array](/reference/data-types/array) or in the value of another `Map`, directly or through a
[Tuple](/reference/data-types/tuple), can throw an exception depending on the data, because Vortex cannot compare
`Map` values.
[String](/reference/data-types/string) columns are written as `Utf8`, which Vortex compresses better
than `Binary`. Vortex requires `Utf8` values to be valid UTF-8 while ClickHouse strings are arbitrary
byte sequences, so writing a value that is not valid UTF-8 throws an exception; with
`output_format_vortex_string_as_string = 0` strings are written as `Binary` instead. Vortex has no
fixed-size binary type, so [FixedString](/reference/data-types/fixedstring) is always written as `Binary`;
schema inference reads it back as [String](/reference/data-types/string).
[LowCardinality](/reference/data-types/lowcardinality) columns are written as their underlying type
(Vortex chooses dictionary and other encodings adaptively by itself).
[DateTime](/reference/data-types/datetime) columns are written as `vortex.timestamp` with second precision,
so they are read back as [DateTime64](/reference/data-types/datetime64) with scale 0.
A `vortex.timestamp` carries a unit and not a scale, so only the scales that a unit spells exactly -
0, 3, 6 and 9 - survive schema inference; every other scale is written in the next wider unit and
inferred as that unit's scale, so [DateTime64](/reference/data-types/datetime64)`(1)` and `(2)` come back
as `DateTime64(3)`, `(4)` and `(5)` as `DateTime64(6)`, and `(7)` and `(8)` as `DateTime64(9)`. The values
are rescaled and keep their meaning; only the declared scale widens, and naming the type explicitly reads
it back unchanged. The same holds for [Time64](/reference/data-types/time64).
`vortex.time` is a time of day, while [Time/Time64](/reference/data-types/time64) in ClickHouse also holds
negative values and values of 24 hours and more; writing such a value throws instead of writing a wrong one.
[IPv4](/reference/data-types/ipv4) columns are written as `U32` because Vortex has no type for IP addresses,
so schema inference reads them back as [UInt32](/reference/data-types/int-uint). Specify the type explicitly
to read such a column back as `IPv4`: `SELECT * FROM file('data.vortex', Vortex, 'ip IPv4')`.

The data types of ClickHouse table columns do not have to match the corresponding Vortex data fields.
When inserting data, ClickHouse interprets data types according to the table above and then
[casts](/reference/functions/regular-functions/type-conversion-functions#CAST) the data to the data type set for the
ClickHouse table column.

## Example usage {#example-usage}

You can select data from a Vortex file:

```sql
SELECT * FROM file('data.vortex');
```

And write data to a Vortex file:

```sql
SELECT * FROM numbers(3) INTO OUTFILE 'numbers.vortex' FORMAT Vortex;
```

## Format settings {#format-settings}

| Setting                                  | Description                                                          | Default |
|------------------------------------------|----------------------------------------------------------------------|---------|
| `input_format_vortex_filter_push_down`   | Push translatable parts of the `WHERE` condition down into the scan, so that a selective query reads and decodes less data. Only the translated part of the condition is enforced inside the scan: a condition that is only partly translatable is widened to one that keeps at least every matching row, so rows that do not match can still be read and decoded, and ClickHouse reapplies the full filter afterwards. Pushdown currently supports top-level integer, floating-point, string/binary, `Bool`, `Date`, `Date32` and `DateTime64` columns. | `1` |
| `input_format_vortex_preserve_order`     | Return the rows in file order. By default the row splits of a file are decoded in parallel and returned as soon as they are ready, so the row order is not guaranteed; with the setting a slow split holds back the ones after it. | `0` |
| `input_format_vortex_max_block_size`     | The maximum number of rows in a block that the reader returns. | `65409` |
| `output_format_vortex_string_as_string`  | Write [String](/reference/data-types/string) columns as `Utf8` instead of `Binary`. A value that is not valid UTF-8 throws an exception; disable the setting to write such data as `Binary`. | `1` |
| `output_format_vortex_compression`       | The preset of the compressor: `default` uses lightweight encodings only; `compact` also tries Zstd for strings and binary data and Pco for numbers, which makes the files smaller, but slower to write and to decode. A filter or a point read on such a column decompresses the block first. | `default` |
| `output_format_vortex_compression_by_column` | Map from exact top-level output column names to `default` or `compact`. Other columns use `output_format_vortex_compression`. | `{}` |
| `output_format_vortex_parallel_encoding` | Compress in up to [max_threads](/reference/settings/session-settings/max-threads#max_threads) threads, the thread that writes the file included. The file is the same, byte for byte, as with the setting disabled. | `1` |
| `max_parsing_threads`                    | The number of threads that decode Vortex files (shared by the files read in parallel by one query). `1` disables the thread pool: the file is then read inside `read`, on the thread of the query pipeline. | number of cores |
| `max_download_threads`                   | The number of threads that read the file. `0` makes the reads share the decoding threads. | `4` |
| `use_vortex_metadata_cache`              | Take the parsed footer of a file from a cache of the server, so that a file read again is opened without a read of its footer. | `1` |

As in other columnar formats, only the columns used by the query are read from the file, and
columns missing in the file are filled with default values.

## Performance {#performance}

A file is read in parallel. The scan splits it into row ranges (aligned to the chunk boundaries of
the requested columns, at most 100 000 rows each) that are read, filtered and decoded concurrently:
the decoding runs on up to `max_parsing_threads` threads of the same pool the `Parquet` reader uses,
the reads on up to `max_download_threads` threads, and the conversion of a decoded chunk to
ClickHouse columns happens on the thread that decoded it. Chunks are returned as soon as they are
ready, so the row order is not guaranteed unless `input_format_vortex_preserve_order` is set. The
reads of segments that are close in the file are merged into one request (up to 4 MiB for local
files and 16 MiB for remote storage). Filter pushdown reduces the amount of data read and decoded
by selective queries.

`PREWHERE` is supported. Its conditions that the scan applies exactly are not evaluated again, and a column that
only they use is not read.

A query with a `WHERE` condition records which ranges of 65536 rows of a file returned no rows, so that with
the [query condition cache](/concepts/features/performance/caches/query-condition-cache) a later query with the
same condition does not read them.

A file is written on the thread of the query pipeline, and with
`output_format_vortex_parallel_encoding` (the default) up to `max_threads - 1` more threads
compress its chunks alongside it. All the files that a query writes share these threads.
The file is the same whichever threads compress it.
)DOCS_MD"});
}

void registerVortexSchemaReader(FormatFactory & factory);
void registerVortexSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader(
        "Vortex",
        [](ReadBuffer & buf, const FormatSettings & settings) -> SchemaReaderPtr
        { return std::make_shared<VortexSchemaReader>(buf, settings); });

    /// These settings determine the inferred types, so a cached schema is only valid for the same
    /// values of them.
    factory.registerAdditionalInfoForSchemaCacheGetter(
        "Vortex",
        [](const FormatSettings & settings)
        {
            return fmt::format(
                "schema_inference_make_columns_nullable={};schema_inference_make_json_columns_nullable={};"
                "schema_inference_allow_nullable_tuple_type={};"
                "allow_geoparquet_parser={}",
                settings.schema_inference_make_columns_nullable,
                settings.schema_inference_make_json_columns_nullable,
                settings.schema_inference_allow_nullable_tuple_type,
                settings.parquet.allow_geoparquet_parser);
        });
}

}

#else

namespace DB
{
class FormatFactory;
void registerInputFormatVortex(FormatFactory &);
void registerInputFormatVortex(FormatFactory &)
{
}

void registerVortexSchemaReader(FormatFactory &);
void registerVortexSchemaReader(FormatFactory &)
{
}
}

#endif
