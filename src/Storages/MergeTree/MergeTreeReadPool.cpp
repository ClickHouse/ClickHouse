#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeReadPool.h>
#include <base/arithmeticOverflow.h>
#include <base/range.h>
#include <Interpreters/Context.h>
#include <Common/Stopwatch.h>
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

    fillPerThreadInfo(pool_settings.threads, pool_settings.sum_marks);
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
                const size_t cut_end = cut_ranges.back().end;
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
                if (!cutMoreRangesToRead(thread_idx, part_idx, cut_end, need_marks - marks_collected, more_ranges))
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

            /// With the `ReaderExecutor` the owner of a queue on a remote disk is already fetching the marks it reads next.
            if (ReadPipeline::usesReaderExecutorForObjectStorage(reader_settings.read_settings)
                && is_part_on_remote_disk[threads_tasks[thread_idx].parts_and_ranges.back().part_idx]
                && moveEndOfQueue(thread_idx, task_idx))
                thread_idx = task_idx;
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

bool MergeTreeReadPool::cutMoreRangesToRead(size_t thread_idx, size_t part_idx, size_t cut_end, size_t need_marks, MarkRanges & ranges_to_get_from_part)
{
    const std::lock_guard lock{mutex};

    /// Continue only while the same part is on top of the same thread's queue and its next marks follow the cut:
    /// a read task must not span multiple parts, and its ranges must be ascending (patch parts are applied to them
    /// in order). The queue may have been consumed, stolen or refilled concurrently.
    auto & thread_tasks = threads_tasks[thread_idx];
    if (thread_tasks.parts_and_ranges.empty())
        return false;
    const auto & next = thread_tasks.parts_and_ranges.back();
    if (next.part_idx != part_idx || next.ranges.front().begin < cut_end)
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

bool MergeTreeReadPool::moveEndOfQueue(size_t victim_idx, size_t thief_idx)
{
    auto & victim = threads_tasks[victim_idx];
    auto & thief = threads_tasks[thief_idx];
    chassert(thief.parts_and_ranges.empty());

    size_t total = 0;
    for (const auto marks : victim.sum_marks_in_parts)
        total += marks;
    const size_t min_marks_per_task = per_part_infos[victim.parts_and_ranges.back().part_idx]->min_marks_per_task;
    const size_t want = total / 2 < min_marks_per_task ? adjustTaskSizeToReadEnd(min_marks_per_task) : total / 2;
    if (want >= total || total - want < want / 2)
        return false;

    /// A queue is read from the back of `parts_and_ranges` and, within a part, from the front of its ranges,
    /// so its end is the front of `parts_and_ranges` and the back of that part's ranges.
    size_t moved = 0;
    size_t whole_parts = 0;
    while (whole_parts + 1 < victim.parts_and_ranges.size() && moved + victim.sum_marks_in_parts[whole_parts] <= want)
        moved += victim.sum_marks_in_parts[whole_parts++];

    /// Allocated before any range moves, so that an exception leaves no moved-from ranges in the victim's queue.
    thief.parts_and_ranges.reserve(whole_parts + 1);
    thief.sum_marks_in_parts.reserve(whole_parts + 1);
    thief.parts_and_ranges.assign(std::make_move_iterator(victim.parts_and_ranges.begin()),
                                  std::make_move_iterator(victim.parts_and_ranges.begin() + whole_parts));
    thief.sum_marks_in_parts.assign(victim.sum_marks_in_parts.begin(), victim.sum_marks_in_parts.begin() + whole_parts);
    victim.parts_and_ranges.erase(victim.parts_and_ranges.begin(), victim.parts_and_ranges.begin() + whole_parts);
    victim.sum_marks_in_parts.erase(victim.sum_marks_in_parts.begin(), victim.sum_marks_in_parts.begin() + whole_parts);

    /// `need` < the marks of the part now at the end, so the victim keeps at least one mark of it.
    if (size_t need = want - moved)
    {
        auto & part = victim.parts_and_ranges.front();
        auto & part_marks = victim.sum_marks_in_parts.front();
        MarkRanges cut;
        while (need > 0)
        {
            auto & range = part.ranges.back();
            const size_t marks_in_range = range.end - range.begin;
            if (need >= marks_in_range)
            {
                cut.push_back(range);
                part.ranges.pop_back();
                part_marks -= marks_in_range;
                need -= marks_in_range;
                continue;
            }
            const size_t keep = alignMarksToColumnsCacheStripes(range, marks_in_range - need, columns_cache_stripe_marks[part.part_idx]);
            if (keep < marks_in_range)
            {
                cut.emplace_back(range.begin + keep, range.end);
                part_marks -= marks_in_range - keep;
                range.end = range.begin + keep;
            }
            break;
        }
        if (!cut.empty())
        {
            std::reverse(cut.begin(), cut.end());
            const size_t cut_marks = cut.getNumberOfMarks();
            thief.parts_and_ranges.push_back({part.part_idx, std::move(cut)});
            thief.sum_marks_in_parts.push_back(cut_marks);
        }
    }

    if (thief.parts_and_ranges.empty())
        return false;
    remaining_thread_tasks.insert(thief_idx);
    return true;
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

    std::lock_guard lock(mutex);

    threads_tasks.resize(threads);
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

    for (size_t i = 0; i < threads && !parts_queue.empty(); ++i)
    {
        auto need_marks = min_marks_per_thread;

        while (need_marks > 0 && !parts_queue.empty())
        {
            auto & current_parts = parts_queue.front();
            auto & part_with_ranges = current_parts.back().part;
            size_t & marks_in_part = current_parts.back().sum_marks;
            const auto part_idx = current_parts.back().part_idx;
            const auto min_marks_per_task = per_part_infos[part_idx]->min_marks_per_task;

            if (min_marks_per_task == 0)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "Chosen number of marks to read is zero (likely because of weird interference of settings)");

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
