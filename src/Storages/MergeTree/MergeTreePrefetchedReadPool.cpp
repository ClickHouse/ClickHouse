#include <Core/Settings.h>
#include <IO/Operators.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/IMergeTreeReader.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Storages/MergeTree/MergeTreeBlockReadUtils.h>
#include <Storages/MergeTree/MergeTreeIndexPrefetch.h>
#include <Storages/MergeTree/MergeTreePrefetchedReadPool.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>
#include <Storages/MergeTree/MergeTreeSelectProcessor.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/FailPoint.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/logger_useful.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/setThreadName.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>


namespace ProfileEvents
{
    extern const Event MergeTreePrefetchedReadPoolInit;
    extern const Event WaitPrefetchTaskMicroseconds;
}

namespace DB
{
namespace Setting
{
    extern const SettingsNonZeroUInt64 filesystem_prefetch_max_memory_usage;
    extern const SettingsBool merge_tree_determine_task_size_by_prewhere_columns;
    extern const SettingsUInt64 filesystem_prefetch_step_bytes;
    extern const SettingsUInt64 filesystem_prefetch_step_marks;
    extern const SettingsUInt64 prefetch_buffer_size;
    extern const SettingsBool allow_calculating_subcolumns_sizes_for_merge_tree_reading;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

namespace FailPoints
{
    extern const char prefetched_reader_pool_failpoint[];
}

bool MergeTreePrefetchedReadPool::TaskHolder::operator<(const TaskHolder & other) const
{
    chassert(task->priority >= 0);
    chassert(other.task->priority >= 0);
    /// With default std::priority_queue, top() returns largest element.
    /// So closest to 0 will be on top with this comparator.
    return task->priority > other.task->priority; /// Less is better.
}

MergeTreePrefetchedReadPool::ThreadTask::ThreadTask(InfoPtr read_info_, MarkRanges ranges_, std::vector<MarkRanges> patches_ranges_, Priority priority_)
    : read_info(std::move(read_info_))
    , ranges(std::move(ranges_))
    , patches_ranges(std::move(patches_ranges_))
    , priority(priority_)
{
}

MergeTreePrefetchedReadPool::PrefetchedReaders::PrefetchedReaders(
    ThreadPool & pool,
    MergeTreeReadTask::Readers readers_,
    Priority priority_,
    MergeTreePrefetchedReadPool & read_prefetch)
    : is_valid(true)
    , readers(std::move(readers_))
    , prefetch_runner(pool, ThreadName::PREFETCH_READER)
{
    prefetch_runner.enqueueAndKeepTrack(read_prefetch.createPrefetchedTask(readers.main.get(), priority_));

    for (const auto & reader : readers.prewhere)
        prefetch_runner.enqueueAndKeepTrack(read_prefetch.createPrefetchedTask(reader.get(), priority_));

    for (const auto & patch_reader : readers.patches)
        prefetch_runner.enqueueAndKeepTrack(read_prefetch.createPrefetchedTask(patch_reader->getReader(), priority_));

    fiu_do_on(FailPoints::prefetched_reader_pool_failpoint,
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failpoint for prefetched reader enabled");
    });
}

MergeTreePrefetchedReadPool::PrefetchedReaders::PrefetchedReaders(
    ThreadPool & pool,
    ThreadTask & task,
    MergeTreePrefetchedReadPool & read_prefetch)
    : is_valid(true)
    , prefetch_runner(pool, ThreadName::PREFETCH_READER)
{
    /// Refinement may block (e.g. building a projection index bitmap on the first use for the
    /// part), so the whole chain - refine, create readers, prefetch - runs as a single job in
    /// the prefetch thread pool. Ranges dropped by the refiner are never prefetched.
    /// Both the task and the pool outlive this job: the task owns this object through
    /// readers_future and waits for the job in its destructor.
    prefetch_runner.enqueueAndKeepTrack([this, &task, &read_prefetch, current_component = Coordination::getCurrentComponent()]
    {
        auto component_guard = Coordination::setCurrentComponent(current_component);
        task.ranges = read_prefetch.refineReadRanges(*task.read_info, std::move(task.ranges));
        if (task.ranges.empty())
        {
            task.pruned_by_refiner = true;
            return;
        }

        task.patches_ranges = read_prefetch.ranges_in_patch_parts.getRanges(
            task.read_info->data_part_info->getDataPart(), task.read_info->patch_parts, task.ranges);

        const auto map = read_prefetch.getActualReadRequestMap(*task.read_info, nullptr);
        readers = MergeTreeReadTask::createReaders(
            task.read_info, read_prefetch.getExtras(), task.ranges, task.patches_ranges,
            map, read_prefetch.getActualPatchReadRequestMaps(*task.read_info, map));

        /// This is already a prefetch thread, so initiate the prefetches inline.
        read_prefetch.createPrefetchedTask(readers.main.get(), task.priority)();
        for (const auto & reader : readers.prewhere)
            read_prefetch.createPrefetchedTask(reader.get(), task.priority)();
        for (const auto & patch_reader : readers.patches)
            read_prefetch.createPrefetchedTask(patch_reader->getReader(), task.priority)();
    });
}

void MergeTreePrefetchedReadPool::PrefetchedReaders::wait()
{
    OpenTelemetry::SpanHolder span("MergeTreePrefetchedReadPool::PrefetchedReaders::wait");

    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::WaitPrefetchTaskMicroseconds);
    prefetch_runner.waitForAllToFinish();
}

MergeTreeReadTask::Readers MergeTreePrefetchedReadPool::PrefetchedReaders::get()
{
    OpenTelemetry::SpanHolder span("MergeTreePrefetchedReadPool::PrefetchedReaders::get");

    SCOPE_EXIT({ is_valid = false; });
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::WaitPrefetchTaskMicroseconds);

    prefetch_runner.waitForAllToFinishAndRethrowFirstError();

    return std::move(readers);
}

MergeTreePrefetchedReadPool::MergeTreePrefetchedReadPool(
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
    , prefetch_threadpool(getContext()->getPrefetchThreadpool())
    , log(getLogger(
          "MergeTreePrefetchedReadPool("
          + (parts_ranges.empty() ? "" : parts_ranges.front().data_part->storage.getStorageID().getNameForLogs()) + ")"))
    , index_look_ahead_runner(prefetch_threadpool, ThreadName::PREFETCH_READER)
{
    /// Tasks creation might also create a lost of readers - check they do not
    /// do any time consuming operations in ctor.
    ProfileEventTimeIncrement<Milliseconds> watch(ProfileEvents::MergeTreePrefetchedReadPoolInit);

    fillPerPartStatistics();
    fillPerThreadTasks(pool_settings.threads, pool_settings.sum_marks);
}

std::function<void()> MergeTreePrefetchedReadPool::createPrefetchedTask(IMergeTreeReader * reader, Priority priority)
{
    /// In order to make a prefetch we need to wait for marks to be loaded. But we just created
    /// a reader (which starts loading marks in its constructor), then if we do prefetch right
    /// after creating a reader, it will be very inefficient. We can do prefetch for all parts
    /// only inside this MergeTreePrefetchedReadPool, where read tasks are created and distributed,
    /// and we cannot block either, therefore make prefetch inside the pool and put the future
    /// into the thread task. When a thread calls getTask(), it will wait for it is not ready yet.
    return [=, context = getContext()]() mutable
    {
        /// For async read metrics in system.query_log.
        PrefetchIncrement watch(context->getAsyncReadCounters());
        reader->prefetchBeginOfRange(priority);
    };
}

void MergeTreePrefetchedReadPool::fillIndexLookAhead()
{
    if (!index_build_context || !index_build_context->prefetch_budget)
        return;

    /// The parts of each thread with their first tasks, in the order the thread takes them.
    VectorWithMemoryTracking<VectorWithMemoryTracking<const ThreadTask *>> parts_of_threads;
    for (const auto & [_, thread_tasks] : per_thread_tasks)
    {
        auto & parts = parts_of_threads.emplace_back();
        for (const auto & task : thread_tasks)
        {
            if (parts.empty() || parts.back()->read_info->part_index_in_query != task->read_info->part_index_in_query)
                parts.push_back(task.get());
        }
    }

    /// The threads go through their parts at about the same pace: the first part of each thread, then the second ones.
    for (size_t i = 0; ; ++i)
    {
        bool has_more = false;
        for (const auto & parts : parts_of_threads)
        {
            if (i >= parts.size())
                continue;

            has_more = true;
            const auto * task = parts[i];
            /// A part split between threads is started once, for the thread that comes first.
            if (index_look_ahead_states.emplace(task->read_info->part_index_in_query, IndexLookAheadState::Queued).second)
                index_look_ahead_queue.push_back({task->read_info, task->priority});
        }

        if (!has_more)
            break;
    }

    /// A part started ahead takes at least one prefetch: up to half of the limit, the other half is for the analysis in progress.
    const size_t limit = reader_settings.filesystem_prefetches_limit;
    index_look_ahead_limit = limit ? std::max<size_t>(1, limit / INDEX_LOOK_AHEAD_PREFETCH_SHARE) : index_look_ahead_queue.size();
}

void MergeTreePrefetchedReadPool::continueIndexLookAhead(std::optional<size_t> taken_part_index)
{
    if (taken_part_index)
    {
        if (auto it = index_look_ahead_states.find(*taken_part_index); it != index_look_ahead_states.end())
        {
            if (it->second == IndexLookAheadState::Started)
                --index_look_ahead_started;
            it->second = IndexLookAheadState::Taken;
        }
    }

    while (index_look_ahead_started < index_look_ahead_limit && !index_look_ahead_queue.empty())
    {
        auto part = std::move(index_look_ahead_queue.front());
        index_look_ahead_queue.pop_front();

        auto & state = index_look_ahead_states.at(part.read_info->part_index_in_query);
        if (state != IndexLookAheadState::Queued)
            continue;

        state = IndexLookAheadState::Started;
        ++index_look_ahead_started;

        /// Captured by value: the job owns all it uses.
        index_look_ahead_runner.enqueueAndKeepTrack(
            [build_context = index_build_context, read_info = std::move(part.read_info), metadata = storage_snapshot->metadata,
             priority = part.priority, context = getContext()]
            {
                PrefetchIncrement watch(context->getAsyncReadCounters());
                build_context->prefetchIndexReadResult(*read_info, metadata, priority);
            });
    }
}

void MergeTreePrefetchedReadPool::createPrefetchedReadersForTask(ThreadTask & task)
{
    if (task.isValidReadersFuture())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Task already has a reader");

    if (ranges_refiner)
    {
        /// The refining job never prefetches dropped ranges, but the task boundaries and the
        /// prefetch admission were decided at fill time from the unrefined ranges: a heavily
        /// refined task is not topped up to the intended size and a fully pruned one does not
        /// return its admission budget. Both need per-task cutting at prefetch time to fix
        /// (planned together with the range-gated reading, where the cutter must become
        /// range-aware anyway), and both only make the pool more conservative than possible,
        /// never worse than reading without refinement.
        task.readers_future = std::make_unique<PrefetchedReaders>(prefetch_threadpool, task, *this);
        return;
    }

    auto extras = getExtras();
    auto readers = MergeTreeReadTask::createReaders(task.read_info, extras, task.ranges, task.patches_ranges);
    task.readers_future = std::make_unique<PrefetchedReaders>(prefetch_threadpool, std::move(readers), task.priority, *this);
}

void MergeTreePrefetchedReadPool::startPrefetches()
{
    OpenTelemetry::SpanHolder span("MergeTreePrefetchedReadPool::startPrefetches");

    /// First: the analysis of a part on data read comes before the reading of its columns.
    fillIndexLookAhead();
    continueIndexLookAhead(/*taken_part_index=*/ std::nullopt);

    if (prefetch_queue.empty())
        return;

    [[maybe_unused]] TaskHolder prev;
    [[maybe_unused]] const Priority highest_priority{reader_settings.read_settings.priority.value + 1};
    /// Due to the difference in `estimated_memory_usage_for_single_prefetch` for different parts (column sizes might be different), it might happen that for the given thread, task number N won't fit in the prefetch memory limit, but the next task will.
    /// So the top of the queue may have a priority higher than `highest_priority`.
    chassert(prefetch_queue.top().task->priority >= highest_priority);

    while (!prefetch_queue.empty())
    {
        const auto & top = prefetch_queue.top();
        createPrefetchedReadersForTask(*top.task);
#ifndef NDEBUG
        if (prev.task)
        {
            chassert(top.task->priority >= highest_priority);
            if (prev.thread_id == top.thread_id)
                chassert(prev.task->priority < top.task->priority);
        }
        prev = top;
#endif
        prefetch_queue.pop();
    }
}

MergeTreeReadTaskPtr MergeTreePrefetchedReadPool::getTask(size_t task_idx, MergeTreeReadTask * previous_task)
{
    OpenTelemetry::SpanHolder span("MergeTreePrefetchedReadPool::getTask");

    /// A task may be fully dropped by the ranges refiner; in that case take the next one.
    while (true)
    {
        ThreadTaskPtr thread_task;

        {
            std::lock_guard lock(mutex);

            if (per_thread_tasks.empty())
                return nullptr;

            if (!started_prefetches)
            {
                started_prefetches = true;
                startPrefetches();
            }

            auto it = per_thread_tasks.find(task_idx);
            if (it == per_thread_tasks.end())
            {
                thread_task = stealTask(task_idx);
                if (!thread_task)
                    return nullptr;
            }
            else
            {
                auto & thread_tasks = it->second;
                chassert(!thread_tasks.empty());

                thread_task = std::move(thread_tasks.front());
                thread_tasks.pop_front();

                if (thread_tasks.empty())
                    per_thread_tasks.erase(it);
            }

            continueIndexLookAhead(thread_task->read_info->part_index_in_query);
        }

        /// Resolve the task outside of the mutex: waiting for the prefetch job and creating
        /// readers are potentially long, and refinement of a non-prefetched task may block.
        if (thread_task->isValidReadersFuture())
        {
            {
                /// Park the CPU lease while waiting for the prefetch (outside the pool mutex)
                CPULeaseParkGuard cpu_park;
                thread_task->readers_future->wait();
            }
            if (thread_task->pruned_by_refiner)
                continue;
        }
        else if (ranges_refiner)
        {
            thread_task->ranges = refineReadRanges(*thread_task->read_info, std::move(thread_task->ranges));
            if (thread_task->ranges.empty())
                continue;

            thread_task->patches_ranges = ranges_in_patch_parts.getRanges(
                thread_task->read_info->data_part_info->getDataPart(), thread_task->read_info->patch_parts, thread_task->ranges);
        }

        return createTask(*thread_task, previous_task);
    }
}

MergeTreePrefetchedReadPool::ThreadTaskPtr MergeTreePrefetchedReadPool::stealTask(size_t thread)
{
    auto non_prefetched_tasks_to_steal = per_thread_tasks.end();
    auto prefetched_tasks_to_steal = per_thread_tasks.end();
    int64_t best_prefetched_task_priority = -1;

    /// There is no point stealing in order (like in MergeTreeReadPool, where tasks can be stolen
    /// only from the next thread). Even if we steal task from the next thread, which reads from
    /// the same part as we just read, it might seem that we can reuse our own reader, do some
    /// seek avoiding and it will have a good result as we avoided seek (new request). But it is
    /// not so, because this next task will most likely have its own reader a prefetch already on
    /// the fly. (Not to mention that in fact we cannot reuse our own reader if initially we did
    /// not accounted this range into range request to object storage).
    for (auto thread_tasks_it = per_thread_tasks.begin(); thread_tasks_it != per_thread_tasks.end(); ++thread_tasks_it)
    {
        /// Prefer to steal tasks which have an initialized reader (with prefetched data). Thus we avoid
        /// losing a prefetch by creating our own reader (or resusing our own reader if the part
        /// is the same as last read by this thread).
        auto & thread_tasks = thread_tasks_it->second;

        auto task_it = std::find_if(
            thread_tasks.begin(), thread_tasks.end(),
            [](const auto & task) { return task->isValidReadersFuture(); });

        if (task_it == thread_tasks.end())
        {
            /// The follow back to non-prefetched task should lie on the thread which
            /// has more tasks than others.
            if (non_prefetched_tasks_to_steal == per_thread_tasks.end()
                || non_prefetched_tasks_to_steal->second.size() < thread_tasks.size())
                non_prefetched_tasks_to_steal = thread_tasks_it;
        }
        /// Try to steal task with the best (lowest) priority (because it will be executed faster).
        else if (prefetched_tasks_to_steal == per_thread_tasks.end()
            || (*task_it)->priority < best_prefetched_task_priority)
        {
            best_prefetched_task_priority = (*task_it)->priority;
            chassert(best_prefetched_task_priority >= 0);
            prefetched_tasks_to_steal = thread_tasks_it;
        }
    }

    if (prefetched_tasks_to_steal != per_thread_tasks.end())
    {
        auto & thread_tasks = prefetched_tasks_to_steal->second;
        chassert(!thread_tasks.empty());

        auto task_it = std::find_if(
            thread_tasks.begin(), thread_tasks.end(),
            [](const auto & task) { return task->isValidReadersFuture(); });

        chassert(task_it != thread_tasks.end());
        auto thread_task = std::move(*task_it);
        thread_tasks.erase(task_it);

        if (thread_tasks.empty())
            per_thread_tasks.erase(prefetched_tasks_to_steal);

        return thread_task;
    }

    /// TODO: it also makes sense to first try to steal from the next thread if it has ranges
    /// from the same part as current thread last read - to reuse the reader.
    if (non_prefetched_tasks_to_steal != per_thread_tasks.end())
    {
        auto & thread_tasks = non_prefetched_tasks_to_steal->second;
        chassert(!thread_tasks.empty());

        /// Get second half of the tasks.
        const size_t total_tasks = thread_tasks.size();
        const size_t half = total_tasks / 2;
        auto half_it = thread_tasks.begin() + half;
        chassert(half_it != thread_tasks.end());

        /// Give them to current thread, as current thread's tasks list is empty.
        auto & current_thread_tasks = per_thread_tasks[thread];
        current_thread_tasks.insert(
            current_thread_tasks.end(), make_move_iterator(half_it), make_move_iterator(thread_tasks.end()));

        /// Erase them from the thread from which we steal.
        thread_tasks.resize(half);
        if (thread_tasks.empty())
            per_thread_tasks.erase(non_prefetched_tasks_to_steal);

        auto thread_task = std::move(current_thread_tasks.front());
        current_thread_tasks.erase(current_thread_tasks.begin());
        if (current_thread_tasks.empty())
            per_thread_tasks.erase(thread);

        return thread_task;
    }

    return nullptr;
}

MergeTreeReadTaskPtr MergeTreePrefetchedReadPool::createTask(ThreadTask & task, MergeTreeReadTask * previous_task)
{
    if (task.isValidReadersFuture())
        return MergeTreeReadPoolBase::createTask(task.read_info, task.readers_future->get(), task.ranges, task.patches_ranges, updater);
    else
        return MergeTreeReadPoolBase::createTask(task.read_info, task.ranges, task.patches_ranges, previous_task, updater);
}

void MergeTreePrefetchedReadPool::fillPerPartStatistics()
{
    per_part_statistics.clear();
    per_part_statistics.reserve(parts_ranges.size());
    const auto & settings = getContext()->getSettingsRef();

    for (size_t i = 0; i < parts_ranges.size(); ++i)
    {
        auto & part_stat = per_part_statistics.emplace_back();
        const auto & read_info = *per_part_infos[i];

        /// The prefetched read pool is only used on the coordinator (owned parts), never the
        /// stateless-worker read path, so the concrete part is always present. Assert it once here
        /// so a future misuse that routes a borrowed part through this pool fails loudly instead of
        /// dereferencing nullptr in the getDataPart() calls further down (task sizing, logging).
        chassert(read_info.data_part_info->getDataPart());

        /// Sum up total size of all mark ranges in a data part.
        for (const auto & range : parts_ranges[i].ranges)
            part_stat.sum_marks += range.end - range.begin;

        part_stat.approx_size_of_mark = read_info.approx_size_of_mark;

        auto update_stat_for_column = [&](const auto & column_name)
        {
            size_t column_size = 0;
            auto column = read_info.data_part_info->tryGetColumnForTable(column_name, storage_snapshot->metadata->getColumns());
            if (column)
            {
                if (column->isSubcolumn() && settings[Setting::allow_calculating_subcolumns_sizes_for_merge_tree_reading])
                    column_size = read_info.data_part_info->getSubcolumnSize(column_name).data_compressed;
                else
                    column_size = read_info.data_part_info->getColumnSize(column->getNameInStorage()).data_compressed;
            }

            part_stat.estimated_memory_usage_for_single_prefetch += std::min<size_t>(column_size, settings[Setting::prefetch_buffer_size]);
            ++part_stat.required_readers_num;
        };

        /// adjustBufferSize(), which is done in MergeTreeReaderStream and MergeTreeReaderCompact,
        /// lowers buffer size if file size (or required read range) is less. So we know that the
        /// settings[Setting::prefetch_buffer_size] will be lowered there, therefore we account it here as well.
        /// But here we make a more approximate lowering (because we do not have loaded marks yet),
        /// while in adjustBufferSize it will be presize.
        for (const auto & column : read_info.task_columns.columns)
            update_stat_for_column(column.name);

        for (const auto & pre_columns : read_info.task_columns.pre_columns)
            for (const auto & column : pre_columns)
                update_stat_for_column(column.name);
    }
}

namespace
{
ALWAYS_INLINE inline String getPartNameForLogging(const DataPartPtr & part)
{
    return part->isProjectionPart() ? fmt::format("{}.{}", part->name, part->getParentPartName()) : part->name;
}
}


void MergeTreePrefetchedReadPool::fillPerThreadTasks(size_t threads, size_t sum_marks)
{
    if (per_part_infos.empty())
        return;

    const auto & context = getContext();
    const auto & settings = context->getSettingsRef();

    size_t total_size_approx = 0;
    for (const auto & part : per_part_statistics)
        total_size_approx += part.sum_marks * part.approx_size_of_mark;

    for (size_t i = 0; i < per_part_infos.size(); ++i)
    {
        auto & part_stat = per_part_statistics[i];

        if (settings[Setting::filesystem_prefetch_step_marks])
        {
            part_stat.prefetch_step_marks = settings[Setting::filesystem_prefetch_step_marks];
        }
        else if (settings[Setting::filesystem_prefetch_step_bytes] && part_stat.approx_size_of_mark)
        {
            part_stat.prefetch_step_marks = std::max<size_t>(
                1,
                static_cast<size_t>(
                    std::round(static_cast<double>(settings[Setting::filesystem_prefetch_step_bytes]) / static_cast<double>(part_stat.approx_size_of_mark))));
        }

        part_stat.prefetch_step_marks = std::max(part_stat.prefetch_step_marks, per_part_infos[i]->min_marks_per_task);

        if (part_stat.prefetch_step_marks == 0)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Chosen number of marks to read is zero (likely because of weird interference of settings)");

        LOG_TRACE(
            log,
            "Part: {}, sum_marks: {}, approx mark size: {}, prefetch_step_bytes: {}, prefetch_step_marks: {}, ranges: {}",
            getPartNameForLogging(parts_ranges[i].data_part),
            part_stat.sum_marks,
            part_stat.approx_size_of_mark,
            settings[Setting::filesystem_prefetch_step_bytes].value,
            part_stat.prefetch_step_marks,
            parts_ranges[i].ranges.size());
    }

    const size_t min_marks_per_thread = (sum_marks - 1) / threads + 1;

    LOG_DEBUG(
        log,
        "Sum marks: {}, threads: {}, min_marks_per_thread: {}, prefetches limit: {}, total_size_approx: {}",
        sum_marks,
        threads,
        min_marks_per_thread,
        reader_settings.filesystem_prefetches_limit,
        total_size_approx);

    size_t allowed_memory_usage = settings[Setting::filesystem_prefetch_max_memory_usage];

    std::optional<size_t> allowed_prefetches_num
        = reader_settings.filesystem_prefetches_limit ? std::optional<size_t>(reader_settings.filesystem_prefetches_limit) : std::nullopt;

    per_thread_tasks.clear();
    size_t total_tasks = 0;

    /// Make a copy to modify ranges.
    std::vector<MarkRanges> per_part_ranges;
    per_part_ranges.reserve(parts_ranges.size());
    for (const auto & part_with_ranges : parts_ranges)
    {
        auto & part_ranges = per_part_ranges.emplace_back(part_with_ranges.ranges);
        std::sort(part_ranges.begin(), part_ranges.end());
    }

    for (size_t i = 0, part_idx = 0; i < threads && part_idx < per_part_infos.size(); ++i)
    {
        int64_t need_marks = min_marks_per_thread;

        /// Priority is given according to the prefetch number for each thread,
        /// e.g. the first task of each thread has the same priority and is greater
        /// than the second task of each thread, and so on.
        /// Add 1 to query read priority because higher priority should be given to
        /// reads from pool which are from reader.
        Priority priority{reader_settings.read_settings.priority.value + 1};

        while (need_marks > 0 && part_idx < per_part_infos.size())
        {
            auto & part_stat = per_part_statistics[part_idx];
            auto & part_ranges = per_part_ranges[part_idx];

            if (part_stat.sum_marks == 0)
            {
                ++part_idx;
                continue;
            }

            MarkRanges ranges_to_get_from_part;
            size_t marks_to_get_from_part = std::min<size_t>(need_marks, part_stat.sum_marks);

            /// Split by prefetch step even if !allow_prefetch below. Because it will allow
            /// to make a better distribution of tasks which did not fill into memory limit
            /// or prefetches limit through tasks stealing.
            if (part_stat.prefetch_step_marks)
            {
                marks_to_get_from_part = std::min<size_t>(marks_to_get_from_part, part_stat.prefetch_step_marks);
            }

            if (part_stat.sum_marks == marks_to_get_from_part)
            {
                ranges_to_get_from_part = part_ranges;
            }
            else
            {
                if (part_stat.sum_marks < marks_to_get_from_part)
                {
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Requested {} marks from part {}, but part has only {} marks",
                        marks_to_get_from_part,
                        getPartNameForLogging(per_part_infos[part_idx]->data_part_info->getDataPart()),
                        part_stat.sum_marks);
                }

                size_t num_marks_to_get = marks_to_get_from_part;
                while (num_marks_to_get > 0)
                {
                    MarkRange & range = part_ranges.front();
                    const size_t marks_in_range = range.end - range.begin;
                    const size_t marks_to_get_from_range = std::min(marks_in_range, num_marks_to_get);
                    num_marks_to_get -= marks_to_get_from_range;

                    ranges_to_get_from_part.emplace_back(range.begin, range.begin + marks_to_get_from_range);
                    range.begin += marks_to_get_from_range;

                    if (range.begin == range.end)
                    {
                        part_ranges.pop_front();
                    }
                    else if (!num_marks_to_get && part_stat.prefetch_step_marks && range.end - range.begin < part_stat.prefetch_step_marks)
                    {
                        /// We already have `num_marks_to_get` marks, but current mark range has
                        /// less than `prefetch_step_marks` marks, then add them too.
                        ranges_to_get_from_part.emplace_back(range.begin, range.end);
                        marks_to_get_from_part += range.end - range.begin;
                        part_ranges.pop_front();
                    }
                }
            }

            /// The loop above may take more than the remaining budget: it deliberately adds the
            /// tail of a range shorter than one prefetch step after `num_marks_to_get` reaches
            /// zero. `need_marks` is signed and is meant to go negative when that happens, which it
            /// did by having both operands promoted to `size_t`, wrapping there, and converting the
            /// wrapped difference back. Subtracting as `int64_t` reaches the same value without the
            /// unsigned detour.
            need_marks -= static_cast<int64_t>(marks_to_get_from_part);
            sum_marks -= marks_to_get_from_part;
            part_stat.sum_marks -= marks_to_get_from_part;

            bool allow_prefetch = false;
            if (allowed_memory_usage
                && (!allowed_prefetches_num.has_value() || allowed_prefetches_num.value() > 0))
            {
                allow_prefetch = part_stat.estimated_memory_usage_for_single_prefetch <= allowed_memory_usage
                    && (!allowed_prefetches_num.has_value() || part_stat.required_readers_num <= allowed_prefetches_num.value());

                if (allow_prefetch)
                {
                    allowed_memory_usage -= part_stat.estimated_memory_usage_for_single_prefetch;
                    if (allowed_prefetches_num.has_value())
                        *allowed_prefetches_num -= part_stat.required_readers_num;
                }
            }

            const auto & read_info = per_part_infos[part_idx];
            auto patch_ranges = ranges_in_patch_parts.getRanges(read_info->data_part_info->getDataPart(), read_info->patch_parts, ranges_to_get_from_part);
            auto thread_task = std::make_unique<ThreadTask>(read_info, ranges_to_get_from_part, std::move(patch_ranges), priority);

            if (allow_prefetch)
                prefetch_queue.emplace(TaskHolder{thread_task.get(), i});

            per_thread_tasks[i].push_back(std::move(thread_task));

            ++priority.value;
            ++total_tasks;
        }
    }

    LOG_TEST(log, "Result tasks {} for {} threads: {}", total_tasks, threads, dumpTasks(per_thread_tasks));
}

std::string MergeTreePrefetchedReadPool::dumpTasks(const TasksPerThread & tasks)
{
    WriteBufferFromOwnString result;
    for (const auto & [thread_id, thread_tasks] : tasks)
    {
        result << "\tthread id: " << toString(thread_id) << ", tasks: " << toString(thread_tasks.size());
        if (!thread_tasks.empty())
        {
            size_t no = 0;
            for (const auto & task : thread_tasks)
            {
                result << '\t';
                result << ++no << ": ";
                result << "reader future: " << task->isValidReadersFuture() << ", ";
                result << "part: " << getPartNameForLogging(task->read_info->data_part_info->getDataPart()) << ", ";
                result << "ranges: " << toString(task->ranges);
            }
        }
    }
    return result.str();
}

bool MergeTreePrefetchedReadPool::checkReadMethodAllowed(LocalFSReadMethod method)
{
    return method == LocalFSReadMethod::pread_threadpool || method == LocalFSReadMethod::pread_fake_async;
}
bool MergeTreePrefetchedReadPool::checkReadMethodAllowed(RemoteFSReadMethod method)
{
    return method == RemoteFSReadMethod::threadpool;
}

}
