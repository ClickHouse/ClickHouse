#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeReadPool.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <DataTypes/IDataType.h>
#include <base/arithmeticOverflow.h>
#include <base/range.h>
#include <Interpreters/Context.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <Storages/MergeTree/RequestResponse.h>
#include <IO/ReadPipeline.h>


namespace ProfileEvents
{
    extern const Event SlowRead;
    extern const Event ReadBackoff;
}

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 read_backoff_max_throughput;
    extern const SettingsUInt64 read_backoff_min_concurrency;
    extern const SettingsMilliseconds read_backoff_min_interval_between_events_ms;
    extern const SettingsUInt64 read_backoff_min_events;
    extern const SettingsMilliseconds read_backoff_min_latency_ms;
}

namespace ErrorCodes
{
extern const int CANNOT_SCHEDULE_TASK;
extern const int LOGICAL_ERROR;
extern const int BAD_ARGUMENTS;
}

namespace
{

/// The marks of the parts are loaded in one parallel round before the shares are cut by bytes.
constexpr size_t MAX_PARTS_FOR_BYTE_SHARES = 4;

/// The names and sizes of the data files of a column.
using ColumnStreams = VectorWithMemoryTracking<std::pair<String, UInt64>>;

/// The data streams of the one column a part is read from, if every task of the part reads all of them in full.
std::optional<ColumnStreams> findColumnStreams(const MergeTreeReadTaskInfo & info)
{
    /// Only a single stage is read for every row, and only a dense column without patches reads every granule of it.
    const auto & task_columns = info.task_columns;
    if (task_columns.pre_columns.size() + !task_columns.columns.empty() != 1 || info.delete_bitmap || !info.patch_parts.empty())
        return std::nullopt;

    const auto & stage = task_columns.pre_columns.empty() ? task_columns.columns : task_columns.pre_columns.front();
    if (stage.size() != 1)
        return std::nullopt;

    const auto & column = stage.front();
    const auto & part = *info.data_part_info;
    if (column.isSubcolumn() || !WhichDataType(column.getTypeInStorage()).isString() || !part.isWidePart())
        return std::nullopt;

    const auto column_in_part = part.tryGetColumn(column.name);
    if (!column_in_part || !column_in_part->type->equals(*column.type))
        return std::nullopt;

    const auto serialization = part.getSerialization(column);
    if (serialization->getKindStack() != ISerialization::KindStack{ISerialization::Kind::DEFAULT})
        return std::nullopt;

    ColumnStreams streams;
    bool all_generic = true;
    serialization->enumerateStreams([&](const ISerialization::SubstreamPath & path)
    {
        if (ISerialization::isEphemeralSubcolumn(path, path.size()))
            return;

        auto stream_name = IMergeTreeDataPart::getStreamNameForColumn(
            column, path, IMergeTreeDataPart::DATA_FILE_EXTENSION, part.getChecksums(), part.getStorageSettings());
        if (!stream_name || ISerialization::isMetadataStream(path) || ISerialization::isSingleValuePerPartStream(path)
            || ISerialization::isLowCardinalityDictionarySubcolumn(path))
        {
            all_generic = false;
            return;
        }
        streams.emplace_back(*stream_name, part.getFileSizeOrZero(*stream_name + IMergeTreeDataPart::DATA_FILE_EXTENSION));
    });

    if (!all_generic || streams.empty())
        return std::nullopt;
    return streams;
}

/// Whether the shares may be cut by bytes, apart from the ranges refiner and `allowSharesByBytes` (known at the first task).
bool mayCutSharesByBytes(
    const MergeTreeReaderSettings & reader_settings,
    size_t threads,
    const RangesInDataParts & parts_ranges,
    const std::vector<MergeTreeReadTaskInfoPtr> & per_part_infos,
    const std::vector<bool> & is_part_on_remote_disk,
    const MarkCachePtr & mark_cache,
    const ColumnsCachePtr & columns_cache)
{
    if (!ReadPipeline::usesReaderExecutorForObjectStorage(reader_settings.read_settings) || threads <= 1
        || parts_ranges.empty() || parts_ranges.size() > MAX_PARTS_FOR_BYTE_SHARES || columns_cache
        || !mark_cache || mark_cache->maxSizeInBytes() == 0 || !reader_settings.save_marks_in_cache)
        return false;

    for (size_t i = 0; i < parts_ranges.size(); ++i)
    {
        if (!is_part_on_remote_disk[i] || parts_ranges[i].ranges.size() != 1 || !findColumnStreams(*per_part_infos[i]))
            return false;
    }
    return true;
}

/// Queues a part whose marks fail to load or decode for a check, as the readers do.
void reportBrokenPart(IMergeTreeDataPartInfoForReader & part)
{
    if (!isRetryableException(std::current_exception()) && !isQueryCancellation(std::current_exception()))
        part.reportBroken();
}

struct PartStreams
{
    struct Stream
    {
        MergeTreeMarksGetterPtr marks;
        UInt64 file_size = 0;
    };

    MergeTreeDataPartInfoForReaderPtr part;
    VectorWithMemoryTracking<Stream> streams;
    size_t marks_count = 0;

    /// The bytes that the reader requests from the streams for the marks [begin, end).
    [[nodiscard]] UInt64 bytes(size_t begin, size_t end) const
    {
        try
        {
            UInt64 result = 0;
            for (const auto & stream : streams)
            {
                const UInt64 left = begin == marks_count ? stream.file_size : stream.marks->getMark(begin, 0).offset_in_compressed_file;
                const UInt64 right = end == marks_count ? stream.file_size : getRightOffsetOfGranules(*stream.marks, end, marks_count, stream.file_size);
                result += right - left;
            }
            return result;
        }
        catch (...)
        {
            reportBrokenPart(*part);
            throw;
        }
    }
};

VectorWithMemoryTracking<PartStreams> loadPartStreams(
    const std::vector<MergeTreeReadTaskInfoPtr> & per_part_infos,
    MarkCache * mark_cache,
    const MergeTreeReaderSettings & reader_settings,
    ThreadPool * load_marks_threadpool)
{
    VectorWithMemoryTracking<ColumnStreams> streams_per_part;
    for (const auto & info : per_part_infos)
    {
        auto streams = findColumnStreams(*info);
        if (!streams)
            return {};
        streams_per_part.push_back(std::move(*streams));
    }

    /// Created as `MergeTreeReaderWide` creates them, so the readers find these marks in the cache.
    VectorWithMemoryTracking<std::unique_ptr<MergeTreeMarksLoader>> loaders;
    for (size_t i = 0; i < per_part_infos.size(); ++i)
    {
        const auto & part = per_part_infos[i]->data_part_info;
        for (const auto & [stream_name, file_size] : streams_per_part[i])
        {
            loaders.push_back(std::make_unique<MergeTreeMarksLoader>(
                part,
                mark_cache,
                part->getIndexGranularityInfo().getMarksFilePath(stream_name),
                part->getMarksCount(),
                part->getIndexGranularityInfo(),
                reader_settings.save_marks_in_cache,
                reader_settings.read_settings,
                load_marks_threadpool,
                /*num_columns_in_mark=*/ 1,
                reader_settings.use_streaming_marks_compression));
            loaders.back()->startAsyncLoad();
        }
    }

    VectorWithMemoryTracking<PartStreams> result(per_part_infos.size());
    size_t loader_idx = 0;
    for (size_t i = 0; i < per_part_infos.size(); ++i)
    {
        result[i].part = per_part_infos[i]->data_part_info;
        result[i].marks_count = result[i].part->getMarksCount();
        try
        {
            for (const auto & [stream_name, file_size] : streams_per_part[i])
                result[i].streams.push_back({loaders[loader_idx++]->loadMarks(), file_size});
        }
        catch (...)
        {
            reportBrokenPart(*result[i].part);
            throw;
        }
    }
    return result;
}

UInt64 bytesInRanges(const PartStreams & part, const MarkRanges & ranges)
{
    UInt64 result = 0;
    for (const auto & range : ranges)
        result += part.bytes(range.begin, range.end);
    return result;
}

/// The number of marks at the front of `ranges` that hold `need` bytes (all of them if they hold less), at least 1.
size_t marksFromFrontForBytes(const PartStreams & part, const MarkRanges & ranges, UInt64 need)
{
    size_t marks = 0;
    UInt64 got = 0;
    for (const auto & range : ranges)
    {
        const UInt64 in_range = part.bytes(range.begin, range.end);
        if (got + in_range < need)
        {
            got += in_range;
            marks += range.end - range.begin;
            continue;
        }

        size_t low = range.begin + 1;
        size_t high = range.end;
        while (low < high)
        {
            const size_t mid = (low + high) / 2;
            if (part.bytes(range.begin, mid) >= need - got)
                high = mid;
            else
                low = mid + 1;
        }
        return marks + (low - range.begin);
    }
    return std::max<size_t>(marks, 1);
}

}

MergeTreeReadPool::MergeTreeReadPool(
    RangesInDataParts && parts_,
    MutationsSnapshotPtr mutations_snapshot_,
    VirtualFields shared_virtual_fields_,
    const IndexReadTasks & index_read_tasks_,
    const StorageSnapshotPtr & storage_snapshot_,
    const FilterDAGInfoPtr & row_level_filter_,
    const PrewhereInfoPtr & prewhere_info_,
    const ExpressionActionsSettings & actions_settings_,
    const MergeTreeReaderSettings & reader_settings_,
    const Names & column_names_,
    const PoolSettings & settings_,
    const MergeTreeReadTask::BlockSizeParams & params_,
    const ContextPtr & context_,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater_)
    : MergeTreeReadPoolBase(
          std::move(parts_),
          std::move(mutations_snapshot_),
          std::move(shared_virtual_fields_),
          index_read_tasks_,
          storage_snapshot_,
          row_level_filter_,
          prewhere_info_,
          actions_settings_,
          reader_settings_,
          column_names_,
          settings_,
          params_,
          context_)
    , updater(std::move(updater_))
    , backoff_settings{context_->getSettingsRef()}
    , backoff_state{pool_settings.threads}
{
    columns_cache_stripe_marks.assign(parts_ranges.size(), 0);
    if (owned_columns_cache && (reader_settings.enable_columns_cache_reads || reader_settings.enable_columns_cache_writes))
    {
        /// An aligned cut moves to the nearest end of a stripe, so a stripe larger than the share of a thread
        /// gives whole stripes to the first threads and nothing to the others: a table with wide rows has a
        /// few rows per granule and stripes of up to `ColumnsCacheStripes::MAX_STRIPE_MARKS` granules, and a
        /// small read has few marks to share. Such parts are cut without alignment: the cache still holds what
        /// is read, as runs of granules of a stripe, which is less efficient than whole stripes but keeps the
        /// read parallel.
        const size_t threads = std::max<size_t>(1, pool_settings.threads);
        const size_t marks_per_thread = (pool_settings.sum_marks + threads - 1) / threads;

        for (size_t i = 0; i < parts_ranges.size(); ++i)
        {
            /// Only the parts the reader caches, see `IMergeTreeReader::initColumnsCache`: for the others an aligned
            /// cut only moves the boundaries of the tasks.
            const auto & part = parts_ranges[i].data_part;
            if (!canUseColumnsCacheForPart(part->storage.getStorageID().uuid))
                continue;

            const size_t stripe_marks = ColumnsCacheStripes::forPart(*part->index_granularity).stripe_marks;
            if (stripe_marks <= marks_per_thread)
                columns_cache_stripe_marks[i] = stripe_marks;
        }
    }

    /// A read that may be cut by bytes loads marks, so it is cut at the first task, when the ranges refiner is known.
    if (!mayCutSharesByBytes(
            reader_settings, pool_settings.threads, parts_ranges, per_part_infos, is_part_on_remote_disk, owned_mark_cache,
            owned_columns_cache))
        std::call_once(shares_cut, [this] { fillPerThreadInfo(pool_settings.threads, pool_settings.sum_marks); });
}

/// The number of marks to take from the beginning of `range` to take about `marks` of them and
/// end at the end of a stripe of the columns cache, so that the blocks read from the range are
/// whole entries of the cache.
static size_t alignMarksToColumnsCacheStripes(const MarkRange & range, size_t marks, size_t stripe_marks)
{
    const size_t marks_in_range = range.end - range.begin;
    if (stripe_marks <= 1 || marks >= marks_in_range)
        return std::min(marks, marks_in_range);
    size_t end = (range.begin + marks + stripe_marks / 2) / stripe_marks * stripe_marks;
    if (end <= range.begin)
        end = (range.begin / stripe_marks + 1) * stripe_marks;
    return std::min(end, range.end) - range.begin;
}

MergeTreeReadTaskPtr MergeTreeReadPool::getTask(size_t task_idx, MergeTreeReadTask * previous_task)
{
    std::call_once(shares_cut, [this] { fillPerThreadInfo(pool_settings.threads, pool_settings.sum_marks); });

    while (true)
    {
        size_t part_idx = 0;
        size_t thread_idx = 0;
        size_t need_marks = 0;
        MarkRanges cut_ranges;

        if (!cutRangesToRead(task_idx, part_idx, thread_idx, need_marks, cut_ranges))
            return nullptr;

        MarkRanges task_ranges;
        if (!ranges_refiner)
        {
            task_ranges = std::move(cut_ranges);
        }
        else
        {
            /// Marks dropped by the refiner do not count towards the task size: keep cutting
            /// more marks from the same part until the task reaches its intended size in
            /// surviving marks or the part has nothing more to cut. Refinement may block
            /// (e.g. building a projection index bitmap on the first use for the part),
            /// so it always happens outside of the mutex.
            while (true)
            {
                auto refined = refineReadRanges(*per_part_infos[part_idx], std::move(cut_ranges));
                for (const auto & range : refined)
                {
                    if (!task_ranges.empty() && task_ranges.back().end == range.begin)
                        task_ranges.back().end = range.end;
                    else
                        task_ranges.push_back(range);
                }

                size_t marks_collected = task_ranges.getNumberOfMarks();
                if (marks_collected >= need_marks)
                    break;

                MarkRanges more_ranges;
                if (!cutMoreRangesToRead(thread_idx, part_idx, need_marks - marks_collected, more_ranges))
                    break;

                cut_ranges = std::move(more_ranges);
            }
        }

        /// Everything was refined away, take the next portion (possibly of another part).
        if (task_ranges.empty())
            continue;

        /// createTask() is costly and not needed guarded by mutex.
        return createTask(per_part_infos[part_idx], std::move(task_ranges), previous_task, updater);
    }
}

bool MergeTreeReadPool::cutRangesToRead(size_t task_idx, size_t & part_idx, size_t & thread_idx, size_t & need_marks, MarkRanges & ranges_to_get_from_part)
{
    const std::lock_guard lock{mutex};

    /// If number of threads was lowered due to backoff, then will assign work only for maximum 'backoff_state.current_threads' threads.
    if (task_idx >= backoff_state.current_threads)
        return false;

    if (remaining_thread_tasks.empty())
        return false;

    const auto tasks_remaining_for_this_thread = !threads_tasks[task_idx].sum_marks_in_parts.empty();
    if (!tasks_remaining_for_this_thread && pool_settings.do_not_steal_tasks)
        return false;

    /// Steal task if nothing to do and it's not prohibited
    thread_idx = task_idx;
    if (!tasks_remaining_for_this_thread)
    {
        auto it = remaining_thread_tasks.lower_bound(backoff_state.current_threads);
        // Grab the entire tasks of a thread which is killed by backoff
        if (it != remaining_thread_tasks.end())
        {
            threads_tasks[task_idx] = std::move(threads_tasks[*it]);
            remaining_thread_tasks.erase(it);
            remaining_thread_tasks.insert(task_idx);
        }
        else // Try steal tasks from the next thread
        {
            it = remaining_thread_tasks.upper_bound(task_idx);
            if (it == remaining_thread_tasks.end())
                it = remaining_thread_tasks.begin();
            thread_idx = *it;
        }
    }

    auto & thread_tasks = threads_tasks[thread_idx];

    part_idx = thread_tasks.parts_and_ranges.back().part_idx;
    const auto marks_in_part = thread_tasks.sum_marks_in_parts.back();
    const auto min_marks_per_task = per_part_infos[part_idx]->min_marks_per_task;

    if (is_part_on_remote_disk[part_idx] && !pool_settings.use_const_size_tasks_for_remote_reading)
        need_marks = marks_in_part;
    else /// Get whole part to read if it is small enough.
        need_marks = std::min(marks_in_part, adjustTaskSizeToReadEnd(min_marks_per_task));

    cutFromThreadTask(thread_tasks, thread_idx, need_marks, ranges_to_get_from_part);
    return true;
}

bool MergeTreeReadPool::cutMoreRangesToRead(size_t thread_idx, size_t part_idx, size_t need_marks, MarkRanges & ranges_to_get_from_part)
{
    const std::lock_guard lock{mutex};

    /// Continue only while the same part is on top of the same thread's queue: a read task
    /// must not span multiple parts. The queue may have been consumed or stolen concurrently.
    auto & thread_tasks = threads_tasks[thread_idx];
    if (thread_tasks.parts_and_ranges.empty() || thread_tasks.parts_and_ranges.back().part_idx != part_idx)
        return false;

    cutFromThreadTask(thread_tasks, thread_idx, need_marks, ranges_to_get_from_part);
    return true;
}

size_t MergeTreeReadPool::adjustTaskSizeToReadEnd(size_t min_marks_per_task) const
{
    size_t marks_for_all_threads = 0;
    if (common::mulOverflow(backoff_state.current_threads, min_marks_per_task, marks_for_all_threads))
        marks_for_all_threads = std::numeric_limits<size_t>::max();
    const bool is_end_of_read = remaining_marks <= marks_for_all_threads;
    if (is_end_of_read && pool_settings.min_marks_per_task_at_read_end)
        return pool_settings.min_marks_per_task_at_read_end;
    return min_marks_per_task;
}

void MergeTreeReadPool::cutFromThreadTask(ThreadTask & thread_tasks, size_t thread_idx, size_t need_marks, MarkRanges & ranges_to_get_from_part)
{
    auto & thread_task = thread_tasks.parts_and_ranges.back();
    auto & marks_in_part = thread_tasks.sum_marks_in_parts.back();
    const auto min_marks_per_task = per_part_infos[thread_task.part_idx]->min_marks_per_task;

    /// Do not leave too little rows in part for next time.
    if (marks_in_part > need_marks && marks_in_part - need_marks < adjustTaskSizeToReadEnd(min_marks_per_task) / 2)
        need_marks = marks_in_part;

    /// Get whole part to read if it is small enough.
    if (marks_in_part <= need_marks)
    {
        ranges_to_get_from_part = std::move(thread_task.ranges);
        remaining_marks -= marks_in_part;
        marks_in_part = 0;

        thread_tasks.parts_and_ranges.pop_back();
        thread_tasks.sum_marks_in_parts.pop_back();

        if (thread_tasks.sum_marks_in_parts.empty())
            remaining_thread_tasks.erase(thread_idx);
    }
    else
    {
        /// Loop through part ranges.
        while (need_marks > 0 && !thread_task.ranges.empty())
        {
            auto & range = thread_task.ranges.front();

            const size_t marks_to_get_from_range = alignMarksToColumnsCacheStripes(range, need_marks, columns_cache_stripe_marks[thread_task.part_idx]);

            ranges_to_get_from_part.emplace_back(range.begin, range.begin + marks_to_get_from_range);
            range.begin += marks_to_get_from_range;
            if (range.begin == range.end)
                thread_task.ranges.pop_front();

            marks_in_part -= marks_to_get_from_range;
            remaining_marks -= marks_to_get_from_range;
            need_marks -= std::min(need_marks, marks_to_get_from_range);
        }

        /// The cut was moved to the end of the part.
        if (marks_in_part == 0)
        {
            thread_tasks.parts_and_ranges.pop_back();
            thread_tasks.sum_marks_in_parts.pop_back();

            if (thread_tasks.sum_marks_in_parts.empty())
                remaining_thread_tasks.erase(thread_idx);
        }
    }
}

void MergeTreeReadPool::profileFeedback(ReadBufferFromFileBase::ProfileInfo info)
{
    if (backoff_settings.min_read_latency_ms == 0 || pool_settings.do_not_steal_tasks)
        return;

    /// Compared after the division (which is exact for this comparison): the settings are not bounded, so converting them
    /// to nanoseconds could overflow.
    if (info.nanoseconds / 1000000 < backoff_settings.min_read_latency_ms)
        return;

    std::lock_guard lock(mutex);

    if (backoff_state.current_threads <= backoff_settings.min_concurrency)
        return;

    size_t throughput = info.bytes_read * 1000000000 / info.nanoseconds;

    if (throughput >= backoff_settings.max_throughput)
        return;

    if (backoff_state.time_since_prev_event.elapsed() / 1000000 < backoff_settings.min_interval_between_events_ms)
        return;

    backoff_state.time_since_prev_event.restart();
    ++backoff_state.num_events;

    ProfileEvents::increment(ProfileEvents::SlowRead);
    LOG_DEBUG(log, "Slow read, event №{}: read {} bytes in {:.3f} sec., {}/s.",
        backoff_state.num_events, info.bytes_read, static_cast<double>(info.nanoseconds) / 1e9,
        ReadableSize(throughput));

    if (backoff_state.num_events < backoff_settings.min_events)
        return;

    backoff_state.num_events = 0;
    --backoff_state.current_threads;

    ProfileEvents::increment(ProfileEvents::ReadBackoff);
    LOG_DEBUG(log, "Will lower number of threads to {}", backoff_state.current_threads);
}

void MergeTreeReadPool::fillPerThreadInfo(size_t threads, size_t sum_marks)
{
    if (threads > 1000000ull)
        throw Exception(ErrorCodes::CANNOT_SCHEDULE_TASK, "Too many threads ({}) requested", threads);

    VectorWithMemoryTracking<PartStreams> part_streams;
    if (shares_by_bytes_allowed && !ranges_refiner
        && mayCutSharesByBytes(
            reader_settings, threads, parts_ranges, per_part_infos, is_part_on_remote_disk, owned_mark_cache, owned_columns_cache))
        part_streams = loadPartStreams(
            per_part_infos,
            owned_mark_cache.get(),
            reader_settings,
            reader_settings.load_marks_asynchronously ? &getContext()->getLoadMarksThreadpool() : nullptr);

    std::lock_guard lock(mutex);

    /// A cut that has thrown is retried from nothing.
    threads_tasks.assign(threads, {});
    remaining_thread_tasks.clear();
    remaining_marks = 0;
    if (parts_ranges.empty())
        return;

    struct PartInfo
    {
        RangesInDataPart part;
        size_t sum_marks;
        size_t part_idx;
    };

    using PartsInfo = std::vector<PartInfo>;
    std::queue<PartsInfo> parts_queue;

    auto per_part_sum_marks = getPerPartSumMarks();

    {
        /// Group parts by disk name.
        /// We try minimize the number of threads concurrently read from the same disk.
        /// It improves the performance for JBOD architecture.
        std::map<String, std::vector<PartInfo>> parts_per_disk;

        for (size_t i = 0; i < parts_ranges.size(); ++i)
        {
            PartInfo part_info{parts_ranges[i], per_part_sum_marks[i], i};
            parts_per_disk[parts_ranges[i].data_part->getDataPartStorage().getDiskName()].push_back(std::move(part_info));
        }

        for (auto & info : parts_per_disk)
            parts_queue.push(std::move(info.second));
    }

    const size_t min_marks_per_thread = (sum_marks - 1) / threads + 1;

    UInt64 total_bytes = 0;
    for (size_t i = 0; i < part_streams.size(); ++i)
        total_bytes += bytesInRanges(part_streams[i], parts_ranges[i].ranges);
    const bool by_bytes = !part_streams.empty() && total_bytes >= threads;
    const UInt64 bytes_per_thread = by_bytes ? (total_bytes - 1) / threads + 1 : 0;

    for (size_t i = 0; i < threads && !parts_queue.empty(); ++i)
    {
        auto need_marks = min_marks_per_thread;
        UInt64 need_bytes = i + 1 == threads ? std::numeric_limits<UInt64>::max() : bytes_per_thread;

        while ((by_bytes ? need_bytes > 0 : need_marks > 0) && !parts_queue.empty())
        {
            auto & current_parts = parts_queue.front();
            auto & part_with_ranges = current_parts.back().part;
            size_t & marks_in_part = current_parts.back().sum_marks;
            const auto part_idx = current_parts.back().part_idx;
            const auto min_marks_per_task = per_part_infos[part_idx]->min_marks_per_task;

            if (min_marks_per_task == 0)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "Chosen number of marks to read is zero (likely because of weird interference of settings)");

            if (by_bytes)
                need_marks = marksFromFrontForBytes(part_streams[part_idx], part_with_ranges.ranges, need_bytes);

            /// Do not get too few rows from part.
            if (marks_in_part >= min_marks_per_task && need_marks < min_marks_per_task)
                need_marks = min_marks_per_task;

            /// Do not leave too few rows in part for next time.
            if (marks_in_part > need_marks && marks_in_part - need_marks < min_marks_per_task)
                need_marks = marks_in_part;

            MarkRanges ranges_to_get_from_part;
            size_t marks_in_ranges = 0;

            /// Get whole part to read if it is small enough.
            if (marks_in_part <= need_marks)
            {
                ranges_to_get_from_part = part_with_ranges.ranges;
                marks_in_ranges = marks_in_part;

                need_marks -= marks_in_part;
                current_parts.pop_back();
                if (current_parts.empty())
                    parts_queue.pop();
            }
            else
            {
                /// Loop through part ranges.
                while (need_marks > 0)
                {
                    if (part_with_ranges.ranges.empty())
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected end of ranges while spreading marks among threads");

                    MarkRange & range = part_with_ranges.ranges.front();

                    const size_t marks_to_get_from_range = alignMarksToColumnsCacheStripes(range, need_marks, columns_cache_stripe_marks[part_idx]);

                    ranges_to_get_from_part.emplace_back(range.begin, range.begin + marks_to_get_from_range);
                    range.begin += marks_to_get_from_range;
                    marks_in_part -= marks_to_get_from_range;
                    marks_in_ranges += marks_to_get_from_range;
                    need_marks -= std::min(need_marks, marks_to_get_from_range);
                    if (range.begin == range.end)
                        part_with_ranges.ranges.pop_front();
                }

                /// The cut was moved to the end of the part.
                if (marks_in_part == 0)
                {
                    current_parts.pop_back();
                    if (current_parts.empty())
                        parts_queue.pop();
                }
            }

            if (by_bytes)
                need_bytes -= std::min(need_bytes, bytesInRanges(part_streams[part_idx], ranges_to_get_from_part));
            threads_tasks[i].parts_and_ranges.push_back({part_idx, ranges_to_get_from_part});
            threads_tasks[i].sum_marks_in_parts.push_back(marks_in_ranges);
            remaining_marks += marks_in_ranges;
            if (marks_in_ranges != 0)
                remaining_thread_tasks.insert(i);
        }

        /// Before processing next thread, change disk if possible.
        /// Different threads will likely start reading from different disk,
        /// which may improve read parallelism for JBOD.
        /// It also may be helpful in case we have backoff threads.
        /// Backoff threads will likely to reduce load for different disks, not the same one.
        if (parts_queue.size() > 1)
        {
            parts_queue.push(std::move(parts_queue.front()));
            parts_queue.pop();
        }
    }
}

MergeTreeReadPool::BackoffSettings::BackoffSettings(const DB::Settings & settings)
    : min_read_latency_ms(settings[Setting::read_backoff_min_latency_ms].totalMilliseconds())
    , max_throughput(settings[Setting::read_backoff_max_throughput])
    , min_interval_between_events_ms(settings[Setting::read_backoff_min_interval_between_events_ms].totalMilliseconds())
    , min_events(settings[Setting::read_backoff_min_events])
    , min_concurrency(settings[Setting::read_backoff_min_concurrency])
{}

}
