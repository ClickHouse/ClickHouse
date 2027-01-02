#include <Processors/Formats/Impl/Parquet/ReadManager.h>

#include <Common/BitHelpers.h>
#include <Common/FailPoint.h>
#include <Common/Logger.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/UniqueLock.h>
#include <Columns/ColumnsCommon.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatParserSharedResources.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/TopKThresholdTracker.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>
#include <base/sleep.h>

#include <limits>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_set>

namespace DB::ErrorCodes
{
    extern const int FAULT_INJECTED;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int QUERY_WAS_CANCELLED;
}

namespace DB::FailPoints
{
    extern const char parquet_read_manager_throw_after_row_group_read[];
}

namespace ProfileEvents
{
    extern const Event ParquetDecodingTasks;
    extern const Event ParquetDecodingTaskBatches;
    extern const Event ParquetReadRowGroups;
    extern const Event ParquetPrunedRowGroups;
    extern const Event ParquetTopKSkippedRowGroups;
    extern const Event ParquetColumnDataReadAheadRowGroups;
    extern const Event ParquetColumnDataReadAheadOfNextFile;
    extern const Event ParquetBloomFilterPrunedRowGroups;
    extern const Event ParquetDictionaryFilterPrunedRowGroups;
}

namespace DB::Parquet
{

/// Logs from the hot paths of task scheduling, run by many readers in parallel: `getLogger` locks a
/// global mutex, and copying a `LoggerPtr` makes the threads contend on its reference counter.
static LoggerRawPtr getLog()
{
    static LoggerRawPtr log = getRawLogger("ParquetReadManager");
    return log;
}

void AtomicBitSet::resize(size_t bits)
{
    a = VectorWithMemoryTracking<std::atomic<UInt64>>((bits + 63) / 64);
}

std::optional<size_t> AtomicBitSet::findNext(size_t start) const
{
    for (size_t i = start >> 6; i < a.size(); ++i)
    {
        UInt64 x = a[i].load(std::memory_order_relaxed);
        if (i == start >> 6)
            x &= ~0ull << (start & 63);
        if (x)
            return (i << 6) + getTrailingZeroBitsUnsafe(x);
    }
    return std::nullopt;
}

std::optional<size_t> AtomicBitSet::findNextAndNot(const AtomicBitSet & mask, size_t start) const
{
    chassert(mask.a.size() == a.size());
    for (size_t i = start >> 6; i < a.size(); ++i)
    {
        UInt64 x = a[i].load(std::memory_order_relaxed) & ~mask.a[i].load(std::memory_order_relaxed);
        if (i == start >> 6)
            x &= ~0ull << (start & 63);
        if (x)
            return (i << 6) + getTrailingZeroBitsUnsafe(x);
    }
    return std::nullopt;
}

void ReadManager::init(
    FormatParserSharedResourcesPtr parser_shared_resources_,
    RowGroupSelection row_groups_to_read_,
    bool other_row_groups_are_read_by_other_readers,
    bool defer_decoding)
{
    parser_shared_resources = parser_shared_resources_;

    if (!reader.file_footer)
        reader.setFileFooter(Reader::readFileFooter(reader.prefetcher, reader.options.format.parquet.footer_read_size));

    row_groups_to_read = std::move(row_groups_to_read_);
    reader.prefilterAndInitRowGroups(row_groups_to_read);
    /// The PREWHERE steps are used only to read row groups.
    if (!reader.row_groups.empty())
        reader.preparePrewhere();

    /// The row groups of other buckets of a split file are neither read nor pruned by this reader. Otherwise,
    /// the row groups not in the bucket count as pruned, e.g. the ones the query condition cache knows to
    /// have no matching rows.
    size_t row_groups_to_consider = reader.file_metadata().row_groups.size();
    const auto * row_group_ids = std::get_if<UnorderedSetWithMemoryTracking<UInt64>>(&row_groups_to_read);
    if (row_group_ids && other_row_groups_are_read_by_other_readers)
    {
        row_groups_to_consider = 0;
        for (UInt64 row_group_idx : *row_group_ids)
            row_groups_to_consider += row_group_idx < reader.file_metadata().row_groups.size();
    }
    ProfileEvents::increment(ProfileEvents::ParquetReadRowGroups, reader.row_groups.size());
    ProfileEvents::increment(ProfileEvents::ParquetPrunedRowGroups, row_groups_to_consider - reader.row_groups.size());

    size_t num_row_groups = reader.row_groups.size();
    for (size_t i = size_t(ReadStage::NotStarted) + 1; i < size_t(ReadStage::Deliver); ++i)
    {
        stages[i].schedulable_row_groups.resize(num_row_groups);
        stages[i].row_group_tasks_to_schedule.resize(num_row_groups);
    }
    /// Read-ahead starts nothing for row groups that are not processed, have an offset-index column or read the data of
    /// no column (all columns are in the columns cache or skipped with PREWHERE), so it is off if every row group is such
    /// or no column is read. It is also off for page cache reads: the cells they read are not counted by the read-ahead bound.
    column_data_read_ahead = reader.options.is_remote_fs && reader.prefetcher.readsInBackground()
        && !reader.prefetcher.readsThroughPageCache() && !reader.primitive_columns.empty()
        && std::any_of(reader.row_groups.begin(), reader.row_groups.end(), [&](const RowGroup & row_group)
            {
                if (!row_group.need_to_process
                    || std::any_of(row_group.columns.begin(), row_group.columns.end(),
                        [](const ColumnChunk & column) { return column.offset_index_prefetch || !column.offset_index.page_locations.empty(); }))
                    return false;
                for (size_t i = 0; i < row_group.columns.size(); ++i)
                    if (!row_group.columns[i].served_from_cache && !reader.isSkippedWithFilter(row_group, i))
                        return true;
                return false;
            });
    /// A reader of a split file that decodes in its own thread still reads its next row group ahead.
    if (other_row_groups_are_read_by_other_readers && parser_shared_resources->parsing_runner.isManual()
        && parser_shared_resources->max_io_threads > 1)
        min_read_ahead_depth = 2;
    column_data_read_ahead_row_groups.resize(num_row_groups);
    column_data_read_ahead_run_slots.assign(num_row_groups, 0);

    if (defer_decoding)
    {
        decoding_deferred.store(true, std::memory_order_relaxed);
        first_row_group_read_ahead = !reader.primitive_columns.empty() && !reader.row_groups_ordered_by_top_k;
    }

    /// Distribute memory budget among stages.
    /// The distribution is static to make sure no stage gets starved if others eat all the memory.
    /// E.g. if the budget was shared among all stages, the stages before ColumnData could run far ahead and eat
    /// all memory, and ColumnData would only make progress through the privileged row group (see is_privileged_task).
    double sum = 0;
    stages[size_t(ReadStage::NotStarted)].memory_target_fraction = 0;
    stages[size_t(ReadStage::Deliver)].memory_target_fraction = 0;
    /// `BloomFilterHeader` and `BloomFilterBlocks` share one stage's worth of budget: reading the
    /// bloom filter used to be a single stage together with the dictionary page, and both halves hold
    /// almost nothing (a header of at most a few hundred bytes and one 32-byte block per queried value
    /// per column chunk). Splitting the budget between them instead of handing each a full share keeps
    /// the stages that do hold memory - `Dictionary`, the index stages and `ColumnData` - on exactly
    /// the share they had when there were five of them, so `input_format_parquet_memory_high_watermark`
    /// means the same thing for the dictionary-pruning path as before.
    stages[size_t(ReadStage::BloomFilterHeader)].memory_target_fraction = 0.5;
    stages[size_t(ReadStage::BloomFilterBlocks)].memory_target_fraction = 0.5;
    for (const Stage & stage : stages)
        sum += stage.memory_target_fraction;
    for (Stage & stage : stages)
        stage.memory_target_fraction /= sum;

    MemoryUsageDiff diff(ReadStage::NotStarted);
    if (reader.row_groups_ordered_by_top_k)
    {
        top_k_admission.min_outstanding = SharedResourcesExt::getLimitsPerReader(*parser_shared_resources, 1.).parsing_threads;
        admitTopKRowGroups(diff);
    }
    else
    {
        /// The NotStarted stage completed for all row groups, transition to next stage.
        for (size_t i = 0; i < reader.row_groups.size(); ++i)
            finishRowGroupStage(i, ReadStage::NotStarted, diff);
    }
    flushMemoryUsageDiff(std::move(diff));
}

/// The ReadManager whose admitTopKRowGroups is running in this thread, to keep it from recursing.
static thread_local const ReadManager * top_k_admitting_manager = nullptr;

void ReadManager::admitTopKRowGroups(MemoryUsageDiff & diff)
{
    /// Starts row groups in order, each checked against the latest threshold right before it starts.
    if (top_k_admitting_manager == this)
        return; /// The loop below, higher up in this thread's stack, picks up the released admission.
    const ReadManager * outer_admitting_manager = top_k_admitting_manager;
    top_k_admitting_manager = this;
    SCOPE_EXIT(top_k_admitting_manager = outer_admitting_manager);

    while (true)
    {
        size_t row_group_idx = 0;
        {
            std::lock_guard lock(top_k_admission.mutex);
            size_t allowance = std::max(top_k_admission.min_outstanding, top_k_admission.admitted / 2);
            if (top_k_admission.next_row_group == reader.row_groups.size() || top_k_admission.outstanding >= allowance)
                return;
            row_group_idx = top_k_admission.next_row_group;
            ++top_k_admission.next_row_group;
            ++top_k_admission.outstanding;
        }

        RowGroup & row_group = reader.row_groups[row_group_idx];
        const bool skipped_by_threshold = row_group.need_to_process && reader.topKShouldSkipRowGroup(row_group);
        if (!row_group.need_to_process || skipped_by_threshold)
        {
            if (skipped_by_threshold)
            {
                row_group.skipped_by_top_k.store(true);
                ProfileEvents::increment(ProfileEvents::ParquetTopKSkippedRowGroups);
            }
            {
                std::lock_guard lock(top_k_admission.mutex);
                --top_k_admission.outstanding;
            }
            finishRowGroupStage(row_group_idx, ReadStage::Deliver, diff);
            continue;
        }

        {
            std::lock_guard lock(top_k_admission.mutex);
            ++top_k_admission.admitted;
        }
        row_group.holds_top_k_admission.store(true);
        finishRowGroupStage(row_group_idx, ReadStage::NotStarted, diff);
    }
}

void ReadManager::skipIfExcludedByTopK(const Task & task)
{
    RowGroup & row_group = reader.row_groups[task.row_group_idx];
    RowSubgroup & row_subgroup = row_group.subgroups.at(task.row_subgroup_idx);
    if (row_subgroup.filter.rows_pass == 0 || !reader.topKShouldSkipRowGroup(row_group))
        return;
    row_subgroup.filter.rows_pass = 0;
    row_group.skipped_by_top_k.store(true);
    const size_t first_step = row_subgroup.file_steps->steps.empty() ? 0 : 1;
    if (task.row_subgroup_idx == 0 && task.step_idx == first_step)
        ProfileEvents::increment(ProfileEvents::ParquetTopKSkippedRowGroups);
}

void ReadManager::releaseTopKAdmission(size_t row_group_idx, MemoryUsageDiff & diff)
{
    if (!reader.row_groups[row_group_idx].holds_top_k_admission.exchange(false))
        return;
    {
        std::lock_guard lock(top_k_admission.mutex);
        chassert(top_k_admission.outstanding > 0);
        --top_k_admission.outstanding;
    }
    admitTopKRowGroups(diff);
}

void ReadManager::shutdownTasks()
{
    shutdown->shutdown();
    reader.prefetcher.shutdownTasks();
}

ReadManager::~ReadManager()
{
    shutdownTasks();

    releaseReadAheadMemory();
    if (size_t bytes = stages[size_t(ReadStage::ColumnData)].memory_usage.load(std::memory_order_relaxed))
        SharedResourcesExt::get(*parser_shared_resources).column_data_memory.fetch_sub(bytes, std::memory_order_relaxed);

    /// No task runs any more, so the row groups can be touched. A row group not read to the end has written
    /// only some chunks of its columns to the columns cache, which are of no use without the rest.
    try
    {
        reader.withdrawColumnsCacheWrites();
    }
    catch (...)
    {
        tryLogCurrentException("ParquetReadManager");
    }
}

void ReadManager::cancel() noexcept
{
    {
        std::lock_guard lock(delivery_mutex);
        if (exception)
            return;
        exception = std::make_exception_ptr(Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Cancelled"));
    }
    delivery_cv.notify_all();
}

void ReadManager::finishRowGroupStage(size_t row_group_idx, ReadStage stage, MemoryUsageDiff & diff)
{
    RowGroup & row_group = reader.row_groups[row_group_idx];
    bool release_top_k_admission = false;

    /// Finish the stage.
    auto release_bloom_filters = [&]
    {
        for (auto & c : row_group.columns)
        {
            c.bloom_filter_header_prefetch.reset(&diff);
            c.bloom_filter_data_prefetch.reset(&diff);
            for (auto & b : c.bloom_filter_blocks)
                b.prefetch.reset(&diff);
            c.bloom_filter_blocks.clear();
        }
    };

    if (stage == ReadStage::BloomFilterBlocks)
    {
        /// Bloom filters are checked before the dictionary pages because they are much cheaper to
        /// read - a 32-byte block per queried value against a dictionary page of up to
        /// `input_format_parquet_dictionary_filter_push_down` bytes - and never report a false
        /// negative. So when they rule the row group out, the exact dictionary filter can only agree,
        /// and reading its pages would be pure loss. When they don't, the `Dictionary` stage below
        /// still reads them: the row group is then going to be read anyway (in which case the
        /// dictionary page has to be read to decode it, and the filter costs nothing extra), unless
        /// the dictionary rules it out exactly, which is the bloom filter's false positive.
        /// `applyBloomFilters` also drops the dictionary filter of every column whose own bloom filter
        /// already proved its atoms false, so the `Dictionary` stage reads only the pages that can
        /// still change the outcome.
        bool any_dictionary_filter = false;
        if (reader.applyBloomFilters(row_group))
        {
            any_dictionary_filter = std::any_of(
                row_group.columns.begin(), row_group.columns.end(),
                [](const ColumnChunk & c) { return c.use_dictionary_filter; });
        }
        else
        {
            ProfileEvents::increment(ProfileEvents::ParquetBloomFilterPrunedRowGroups);
            stage = ReadStage::Deliver; // skip the row group
        }

        /// Keep the blocks alive for `applyBloomAndDictionaryFilters`, which uses them as the
        /// fallback for a column whose dictionary does not fit the pruning memory budget.
        if (!any_dictionary_filter)
            release_bloom_filters();
    }
    else if (stage == ReadStage::Dictionary)
    {
        /// Without a condition, the stage only decoded the dictionaries for `decode_dictionary_early` or `decode_dictionary_for_top_k`.
        if (reader.bloom_filter_condition && !reader.applyBloomAndDictionaryFilters(row_group, pruningMemoryReservation(diff)))
        {
            ProfileEvents::increment(ProfileEvents::ParquetDictionaryFilterPrunedRowGroups);
            stage = ReadStage::Deliver; // skip the row group
        }
        else
        {
            reader.refineTopKRangeFromDictionary(row_group);
            for (auto & c : row_group.columns)
            {
                if (!c.decode_dictionary_for_top_k)
                    continue;
                c.dictionary.reset();
                c.dictionary_reservation.release(c.dictionary_reserved_bytes);
                c.dictionary_reserved_bytes = 0;
                c.top_k_dictionary_page_prefetch.reset(&diff);
            }
        }
        release_bloom_filters();
    }

    /// Determine what stage to transition to and which columns are involved.
    VectorWithMemoryTracking<Task> add_tasks;
    while (true) // loop over skipped stages
    {
        chassert(stage < ReadStage::Deallocated);
        stage = ReadStage(int(stage) + 1);

        /// Start the new stage.
        switch (stage)
        {
            case ReadStage::NotStarted:
            case ReadStage::ColumnData:
            case ReadStage::Deliver:
                chassert(false);
                break;

            case ReadStage::BloomFilterHeader:
                for (size_t i = 0; i < row_group.columns.size(); ++i)
                    if (row_group.columns[i].bloom_filter_header_prefetch)
                        add_tasks.push_back(Task {
                            .stage = ReadStage::BloomFilterHeader,
                            .row_group_idx = row_group_idx, .column_idx = i});
                break;
            case ReadStage::BloomFilterBlocks:
                for (size_t i = 0; i < row_group.columns.size(); ++i)
                    if (!row_group.columns[i].bloom_filter_blocks.empty())
                        add_tasks.push_back(Task {
                            .stage = ReadStage::BloomFilterBlocks,
                            .row_group_idx = row_group_idx, .column_idx = i});
                break;
            case ReadStage::Dictionary:
                for (size_t i = 0; i < row_group.columns.size(); ++i)
                {
                    auto & column = row_group.columns[i];
                    column.decode_dictionary_for_top_k = column.top_k_bound_from_dictionary
                        && reader.format_filter_info->top_k_filter->threshold_tracker->isSet()
                        && !column.use_dictionary_filter && !column.decode_dictionary_early;
                    if (!column.decode_dictionary_for_top_k)
                        column.top_k_dictionary_page_prefetch.reset(&diff);
                    if (column.use_dictionary_filter || column.decode_dictionary_early || column.decode_dictionary_for_top_k)
                        add_tasks.push_back(Task {
                            .stage = ReadStage::Dictionary,
                            .row_group_idx = row_group_idx, .column_idx = i});
                }
                break;
            case ReadStage::ColumnIndexAndOffsetIndex:
                for (size_t i = 0; i < row_group.columns.size(); ++i)
                    if (row_group.columns[i].use_column_index)
                        add_tasks.push_back(Task {
                            .stage = ReadStage::ColumnIndexAndOffsetIndex,
                            .row_group_idx = row_group_idx, .column_idx = i});
                break;
            case ReadStage::OffsetIndex: // (first of the per-row-subgroup stages)
                /// TopN dynamic filtering: this is the last point before column data is read, and
                /// the latest threshold published by the sorting transforms so far applies. Skipped
                /// this way, the row group follows the same path as one whose rows were all
                /// filtered out (empty subgroups below).
                if (reader.topKShouldSkipRowGroup(row_group))
                {
                    row_group.skipped_by_top_k.store(true);
                    if (row_group.need_to_process)
                        ProfileEvents::increment(ProfileEvents::ParquetTopKSkippedRowGroups);
                    stage = ReadStage::Deliver;
                    break;
                }
                reader.intersectColumnIndexResultsAndInitSubgroups(row_group);
                if (!row_group.subgroups.empty())
                {
                    row_group.stage.store(ReadStage::ColumnData);
                    row_group.stage_tasks_remaining.store(row_group.subgroups.size(), std::memory_order_relaxed);
                    /// Start the first subgroup.
                    finishRowSubgroupStage(row_group_idx, /*row_subgroup_idx=*/ 0, ReadStage::NotStarted, /*step_idx=*/ 0, diff);
                    return;
                }
                /// The whole row group was filtered out.
                stage = ReadStage::Deliver;
                break;
            case ReadStage::Deallocated:
                /// We should be careful which row_group fields we access here. Other threads may
                /// still be mutating subgroups or columns. In particular, if `!subgroups.empty()`,
                /// clearColumnChunk is called by finishRowSubgroupStage (after all subgroups are read),
                /// which can run in parallel with finishRowGroupStage (after all subgroups are delivered).
                /// It may be tempting to do things like `row_group.subgroups.clear()`, but we can't,
                /// not without adding some mutexes.
                if (row_group.subgroups.empty())
                {
                    for (auto & c : row_group.columns)
                        clearColumnChunk(c, diff);
                    release_top_k_admission = true;
                }
                /// All subgroups are delivered (or there are none), so nothing forms columns from
                /// the cached ones any more. Don't keep the columns alive after the cache evicts them.
                row_group.cached_columns.clear();
                break;
        }

        if (!add_tasks.empty() || stage == ReadStage::Deallocated)
            break;

        /// Nothing needs to be done for this stage, skip to next stage.
    }

    row_group.stage.store(stage);
    row_group.stage_tasks_remaining.store(add_tasks.size(), std::memory_order_relaxed);

    if (stage == ReadStage::Deallocated)
    {
        size_t i = first_incomplete_row_group.load();
        while (i < reader.row_groups.size() && reader.row_groups[i].stage.load() == ReadStage::Deallocated)
        {
            if (first_incomplete_row_group.compare_exchange_weak(i, i + 1))
            {
                diff.scheduleAllStages();

                /// Notify read() if everything is done or if it's relying on
                /// first_incomplete_row_group to deliver chunks in order.
                if (i + 1 == reader.row_groups.size() || reader.options.format.parquet.preserve_order)
                {
                    {
                        /// Lock and unlock to avoid race condition on condition variable.
                        /// (Otherwise the notify_all() may happen after read() saw the old
                        ///  first_incomplete_row_group value but before it started waiting
                        ///  on delivery_cv.)
                        std::lock_guard lock(delivery_mutex);
                    }
                    delivery_cv.notify_all();
                }
            }
        }
    }

    if (!add_tasks.empty())
        setTasksToSchedule(row_group_idx, stage, std::move(add_tasks), diff);

    if (release_top_k_admission)
        releaseTopKAdmission(row_group_idx, diff);
}

void ReadManager::setTasksToSchedule(size_t row_group_idx, ReadStage stage, VectorWithMemoryTracking<Task> add_tasks, MemoryUsageDiff & diff)
{
    LOG_TEST(getLog(), "setTasksToSchedule: row_group_idx={}, stage={}, add_tasks={}", row_group_idx, static_cast<Int32>(stage), add_tasks.size());
    for (const auto & task : add_tasks)
    {
        LOG_TEST(getLog(), "setTasksToSchedule: {} {} {} {} {}", task.column_idx, task.row_group_idx, task.cost_estimate_bytes, static_cast<Int32>(task.stage), task.step_idx);
    }
    chassert(!add_tasks.empty());
    Stage & stage_state = stages.at(size_t(stage));
    auto & tasks = stage_state.row_group_tasks_to_schedule.at(row_group_idx);
    chassert(tasks.empty());
    tasks = std::move(add_tasks);
    bool changed = stage_state.schedulable_row_groups.set(row_group_idx, std::memory_order_release);  /// NOLINT(clang-analyzer-deadcode.DeadStores)
    auto first_row_group = stage_state.schedulable_row_groups.findFirst();
    if (first_row_group)
        LOG_TEST(getLog(), "setTasksToSchedule: check row group is set: {}", *first_row_group);
    else
        LOG_TEST(getLog(), "setTasksToSchedule: no row groups to set");
    chassert(changed);
    diff.scheduleStage(stage);
}

void ReadManager::addTasksToReadColumns(size_t row_group_idx, size_t row_subgroup_idx, ReadStage stage, size_t step_idx, MemoryUsageDiff & diff)
{
    RowGroup & row_group = reader.row_groups[row_group_idx];
    RowSubgroup & row_subgroup = row_group.subgroups[row_subgroup_idx];
    VectorWithMemoryTracking<Task> add_tasks;

    while (true) // offset index, then data
    {
        bool is_offset_index = stage == ReadStage::OffsetIndex;

        for (size_t i = 0; i < reader.primitive_columns.size(); ++i)
        {
            if (row_subgroup.file_steps->first_step_to_calculate[i] != step_idx)
                continue;

            ColumnChunk & c = row_group.columns.at(i);
            /// Formed from the columns cache instead, see `Reader::getOrFormOutputColumn`.
            if (c.served_from_cache)
                continue;
            /// Its step is not run in this row group, see `RowGroup::filter_passes_all_rows`.
            if (reader.isSkippedWithFilter(row_group, i))
                continue;
            if (is_offset_index)
            {
                if ((c.offset_index_prefetch || c.locate_pages_from_headers) && c.offset_index.page_locations.empty())
                {
                    LOG_TEST(getLog(), "addTasksToReadColumns: added OffsetIndex: i={} step_idx={} row_group_idx={} row_subgroup_idx={}", i, step_idx, row_group_idx, row_subgroup_idx);

                    /// If offset index for this column wasn't read by previous stages, make a task
                    /// to read it before reading data.
                    add_tasks.push_back(Task {
                        .stage = ReadStage::OffsetIndex,
                        .step_idx = step_idx,
                        .row_group_idx = row_group_idx,
                        .row_subgroup_idx = row_subgroup_idx,
                        .column_idx = i});
                }
                else
                {
                    LOG_TEST(getLog(), "addTasksToReadColumns: not added due locations empty i={} step_idx={} row_group_idx={} row_subgroup_idx={}", i, step_idx, row_group_idx, row_subgroup_idx);
                }
            }
            else
            {
                /// Only columns whose data is read are checked.
                const auto & column_meta = c.meta->meta_data;
                const auto & size_statistics = column_meta.size_statistics;
                if (row_subgroup.filter.rows_pass > 0
                    && (column_meta.num_values < 0 || column_meta.total_uncompressed_size < 0
                        || (column_meta.__isset.size_statistics && size_statistics.__isset.unencoded_byte_array_data_bytes
                            && size_statistics.unencoded_byte_array_data_bytes < 0)))
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "Column '{}' in row group {} has a negative value count or size: num_values {}, total_uncompressed_size {}, unencoded_byte_array_data_bytes {}",
                        reader.primitive_columns[i].name, row_group.row_group_idx, column_meta.num_values, column_meta.total_uncompressed_size,
                        size_statistics.unencoded_byte_array_data_bytes);

                LOG_TEST(getLog(), "addTasksToReadColumns: added ColumnData: i={} step_idx={} row_group_idx={} row_subgroup_idx={}", i, step_idx, row_group_idx, row_subgroup_idx);
                add_tasks.push_back(Task {
                    .stage = ReadStage::ColumnData,
                    .step_idx = step_idx,
                    .row_group_idx = row_group_idx,
                    .row_subgroup_idx = row_subgroup_idx,
                    .column_idx = i});
            }
        }

        /// A column served from the columns cache has nothing to decode, but the rows of the subgroup are copied
        /// out of the cached chunk unless the subgroup is the whole chunk, see `Reader::getOrFormOutputColumn`.
        /// In the main step each such column gets a task, so the copies are made by the parsing threads, like the
        /// decoding of the columns read from the file. Otherwise they are made on delivery, by the one thread that
        /// reads from the format: a file of many columns that is wholly in the cache was read by one thread, and
        /// took longer than decoding it by all of them. By the main step every filter is applied, so the tasks copy
        /// the same rows as the delivery would.
        if (!is_offset_index && step_idx == 0)
        {
            for (size_t idx = 0; idx < reader.sample_block->columns(); ++idx)
            {
                if (reader.copiesOutputColumnFromColumnsCache(row_group, row_subgroup, idx))
                    add_tasks.push_back(Task {
                        .stage = ReadStage::ColumnData,
                        .step_idx = step_idx,
                        .row_group_idx = row_group_idx,
                        .row_subgroup_idx = row_subgroup_idx,
                        .cached_idx_in_output_block = idx});
            }
        }

        if (add_tasks.empty() && is_offset_index)
        {
            /// Don't need to read offset index, move on to next stage (ColumnData).
            stage = ReadStage::ColumnData;
            continue;
        }

        if (add_tasks.empty())
            /// If we don't need to read any columns, add a task that will just call finishRowGroupStage().
            /// (Why go through the task queue instead of skipping the stage at this function's call site?
            ///  Because (a) less code this way, (b) to make memory usage limiting for PREWHERE filter mask
            ///  (RowSubgroup.filter.memory) work correctly when PREWHERE expression doesn't use any
            ///  columns (note: the expression may still be nontrivial, e.g. `rand()%2=0`).)
            add_tasks.push_back(Task {
                .stage = ReadStage::ColumnData,
                .step_idx = step_idx,
                .row_group_idx = row_group_idx,
                .row_subgroup_idx = row_subgroup_idx,
                .column_idx = UINT64_MAX});

        row_subgroup.stage.exchange(stage, std::memory_order_relaxed);  /// NOLINT(clang-analyzer-deadcode.DeadStores)
        row_subgroup.stage_tasks_remaining.store(add_tasks.size(), std::memory_order_relaxed);
        setTasksToSchedule(row_group_idx, stage, std::move(add_tasks), diff);

        break;
    }
}

void ReadManager::finishRowSubgroupStage(size_t row_group_idx, size_t row_subgroup_idx, ReadStage stage, size_t step_idx, MemoryUsageDiff & diff)
{
    RowGroup & row_group = reader.row_groups[row_group_idx];
    RowSubgroup & row_subgroup = row_group.subgroups[row_subgroup_idx];
    std::optional<size_t> advanced_ptr;

    LOG_TEST(getLog(), "finishRowSubgroupStage: rg={} sg={} stage={} step={} rows_pass={} rows_total={}",
              row_group_idx, row_subgroup_idx, magic_enum::enum_name(stage), step_idx,
              row_subgroup.filter.rows_pass, row_subgroup.filter.rows_total);

    switch (stage)
    {
        case ReadStage::NotStarted:
        {
            reader.chooseFileSteps(row_subgroup, row_group);
            const auto & steps = row_subgroup.file_steps->steps;
            /// 1 if there are prewhere steps, 0 otherwise
            size_t first_step = steps.empty() ? 0 : 1;
            if (first_step < steps.size() + 1)
            {
                addTasksToReadColumns(row_group_idx, row_subgroup_idx, ReadStage::OffsetIndex, first_step, diff);
                return;
            }
            /// No steps, go directly to step 0
            addTasksToReadColumns(row_group_idx, row_subgroup_idx, ReadStage::OffsetIndex, 0, diff);
            return;
        }
        case ReadStage::ColumnData:
        {
            if (row_subgroup.filter.rows_pass == 0)
            {
                /// A filter step dropped all the rows at the previous step (the last one if this is the main step), so the
                /// row subgroup delivers no chunk, but its rows were read. Not if there were no rows to read from the
                /// start: then `rows_pass_before_prewhere` is 0.
                if (row_subgroup.rows_pass_before_prewhere > 0)
                    countReadWithoutChunk(row_group, row_subgroup, step_idx > 0 ? step_idx - 1 : row_subgroup.file_steps->steps.size());
                break;
            }
            const auto & steps = row_subgroup.file_steps->steps;
            if (step_idx > 0 && step_idx <= steps.size())
            {
                reader.applyPrewhereAndMeasure(row_subgroup, row_group, step_idx);

                size_t next_step = (step_idx < steps.size()) ? step_idx + 1 : 0;
                if (next_step > 0)
                {
                    /// More prewhere steps to process.
                    addTasksToReadColumns(row_group_idx, row_subgroup_idx, ReadStage::OffsetIndex, next_step, diff);
                    return;
                }
                else
                {
                    /// All prewhere steps done, move to step 0
                    addTasksToReadColumns(row_group_idx, row_subgroup_idx, ReadStage::OffsetIndex, 0, diff);
                    return;
                }
            }
            else if (step_idx == 0)
            {
                /// Main step finished. Move to Deliver.
                LOG_TEST(getLog(), "finishRowSubgroupStage: rg={} sg={} main step finished, moving to Deliver, advancing read_ptr",
                          row_group_idx, row_subgroup_idx);
                row_subgroup.stage.store(ReadStage::Deliver, std::memory_order::relaxed);

                /// Must add to delivery_queue before advancing read_ptr to deliver subgroups in order.
                {
                    std::lock_guard lock(delivery_mutex);
                    delivery_queue.push(Task {.stage = ReadStage::Deliver, .row_group_idx = row_group_idx, .row_subgroup_idx = row_subgroup_idx});
                    LOG_TEST(getLog(), "finishRowSubgroupStage: rg={} sg={} added to delivery_queue, size={}",
                              row_group_idx, row_subgroup_idx, delivery_queue.size());
                }

                row_group.read_ptr.store(row_subgroup_idx + 1);
                advanced_ptr = row_subgroup_idx + 1;
                LOG_TEST(getLog(), "finishRowSubgroupStage: rg={} sg={} advanced read_ptr -> {}",
                          row_group_idx, row_subgroup_idx, row_subgroup_idx + 1);
                delivery_cv.notify_one();
                break;
            }
            else
            {
                chassert(false);
                break;
            }
        }
        case ReadStage::Deliver:
        {
            row_subgroup.stage.store(ReadStage::Deallocated);
            clearRowSubgroup(row_subgroup, diff);
            advanceDeliveryPtrIfNeeded(row_group_idx, diff);
            return;
        }
        case ReadStage::BloomFilterHeader:
        case ReadStage::BloomFilterBlocks:
        case ReadStage::Dictionary:
        case ReadStage::ColumnIndexAndOffsetIndex:
        case ReadStage::OffsetIndex:
        {
            addTasksToReadColumns(row_group_idx, row_subgroup_idx, ReadStage::ColumnData, step_idx, diff);
            return;
        }
        case ReadStage::Deallocated:
            chassert(false);
            break;
    }

    /// Start reading the next row subgroup if ready.
    /// Skip subgroups that were fully filtered out by prewhere.
    size_t main_ptr = row_group.read_ptr.load();
    LOG_TEST(getLog(), "finishRowSubgroupStage: rg={} starting next subgroup, read_ptr={} subgroups={} delivery_ptr={}",
              row_group_idx, main_ptr, row_group.subgroups.size(), row_group.delivery_ptr.load());

    /// Start next subgroup to read (sequential: one subgroup at a time).
    while (main_ptr < row_group.subgroups.size())
    {
        RowSubgroup & next_subgroup = row_group.subgroups[main_ptr];
        ReadStage next_subgroup_stage = next_subgroup.stage.load();
        if (!next_subgroup.stage.compare_exchange_strong(
                next_subgroup_stage, ReadStage::OffsetIndex))
            break;

        if (next_subgroup.filter.rows_pass > 0)
        {
            reader.chooseFileSteps(next_subgroup, row_group);
            size_t first_step = next_subgroup.file_steps->steps.empty() ? 0 : 1;
            addTasksToReadColumns(row_group_idx, main_ptr, ReadStage::OffsetIndex, first_step, diff);
            break;
        }
        else
        {
            row_group.read_ptr.store(main_ptr + 1);
            main_ptr += 1;
            advanced_ptr = main_ptr;
            next_subgroup.stage.store(ReadStage::Deallocated);
            clearRowSubgroup(next_subgroup, diff);
        }
    }

    if (advanced_ptr.has_value())
    {
        advanceDeliveryPtrIfNeeded(row_group_idx, diff);

        if (*advanced_ptr == row_group.subgroups.size())
        {
            /// If we've read (not necessarily delivered) all subgroups, we can deallocate things
            /// like dictionary page and offset index. Clear all columns (including PREWHERE-only),
            /// since we scheduled ColumnData prefetches for all of them and must release the memory.
            for (size_t i = 0; i < reader.primitive_columns.size(); ++i)
                clearColumnChunk(row_group.columns.at(i), diff);

            fiu_do_on(FailPoints::parquet_read_manager_throw_after_row_group_read,
            {
                /// Throw only after read() saw every row group done and started joining the tasks.
                if (!parser_shared_resources->parsing_runner.isManual())
                    for (size_t i = 0; i < 1000 && !shutdown->shutdown_requested(); ++i)
                        sleepForMilliseconds(10);
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault after reading a row group");
            });

            reader.flushColumnsCacheWrites(row_group);

            releaseTopKAdmission(row_group_idx, diff);
        }
    }
}

void ReadManager::advanceDeliveryPtrIfNeeded(size_t row_group_idx, MemoryUsageDiff & diff)
{
    RowGroup & row_group = reader.row_groups[row_group_idx];
    size_t delivery_ptr = row_group.delivery_ptr.load();
    size_t initial_delivery_ptr = delivery_ptr;

    LOG_TEST(getLog(), "advanceDeliveryPtrIfNeeded: rg={} initial_delivery_ptr={} subgroups={} read_ptr={}",
              row_group_idx, delivery_ptr, row_group.subgroups.size(), row_group.read_ptr.load());

    while (delivery_ptr < row_group.subgroups.size() &&
           row_group.subgroups[delivery_ptr].stage.load() == ReadStage::Deallocated)
    {
        if (!row_group.delivery_ptr.compare_exchange_weak(delivery_ptr, delivery_ptr + 1))
            continue;
        size_t old_delivery_ptr = delivery_ptr;
        delivery_ptr += 1;

        if (delivery_ptr == row_group.subgroups.size()) // only if *this thread* incremented it
            finishRowGroupStage(row_group_idx, ReadStage::Deliver, diff);
        else if (first_incomplete_row_group.load() == row_group_idx)
             diff.scheduleAllStages();

        LOG_TEST(getLog(), "advanceDeliveryPtrIfNeeded: rg={} advanced delivery_ptr {} -> {}",
                  row_group_idx, old_delivery_ptr, delivery_ptr);
    }

    if (delivery_ptr > initial_delivery_ptr)
    {
        LOG_TEST(getLog(), "advanceDeliveryPtrIfNeeded: rg={} final delivery_ptr={} read_ptr={}",
                  row_group_idx, row_group.delivery_ptr.load(), row_group.read_ptr.load());
    }
}

static bool checkTaskSchedulingLimits(size_t memory_usage, size_t added_memory, size_t batches_in_progress, size_t added_tasks, const SharedResourcesExt::Limits & limits)
{
    if (added_tasks == 0)
    {
        return memory_usage < limits.memory_low_watermark ||
            (memory_usage <= limits.memory_high_watermark && batches_in_progress < limits.parsing_threads);
    }
    else
    {
        /// If we're going to pay the cost of adding tasks to the queue, prefer to add many at once.
        return added_memory < limits.memory_low_watermark ||
               (memory_usage + added_memory <= limits.memory_high_watermark &&
                added_tasks < limits.parsing_threads);
    }
}

void ReadManager::flushMemoryUsageDiff(MemoryUsageDiff && diff)
{
    chassert(!diff.finalized);
    diff.finalized = true;
    for (size_t i = 0; i < diff.by_stage.size(); ++i)
    {
        ssize_t d = diff.by_stage[i];
        if (i == size_t(ReadStage::Deliver))
        {
            chassert(d == 0);
            continue;
        }
        if (d != 0)
        {
            addMemoryUsage(i, d);
        }

        bool should_schedule = (diff.stages_to_schedule & (1ul << i)) != 0;
        if (!should_schedule && d < 0)
        {
            const auto & stage = stages[i];
            auto limits = SharedResourcesExt::getLimitsPerReader(*parser_shared_resources, stage.memory_target_fraction);
            should_schedule = checkTaskSchedulingLimits(
                i == size_t(ReadStage::ColumnData) ? getColumnDataMemoryUsage() : stage.memory_usage.load(std::memory_order_relaxed), 0,
                stage.batches_in_progress.load(std::memory_order_relaxed), 0, limits);
        }
        if (should_schedule)
            scheduleTasksIfNeeded(ReadStage(i));
    }
}

void ReadManager::scheduleTasksIfNeeded(ReadStage stage_idx)
{
    chassert(stage_idx < ReadStage::Deliver);

    if (deferTasks(stage_idx))
        return;

    Stage & stage = stages.at(size_t(stage_idx));
    MemoryUsageDiff diff(stage_idx);
    VectorWithMemoryTracking<Task> tasks;
    size_t released_read_ahead_slots = 0;

    /// Admission rounds run concurrently; read-ahead waits until their charges and batches are published.
    std::shared_lock<SharedMutex> prefetch_lock;
    if (stage_idx == ReadStage::ColumnData && (column_data_read_ahead || first_row_group_read_ahead))
        prefetch_lock = std::shared_lock(column_data_prefetch_mutex);

    auto limits = SharedResourcesExt::getLimitsPerReader(*parser_shared_resources, stage.memory_target_fraction);
    size_t memory_usage = stage_idx == ReadStage::ColumnData ? getColumnDataMemoryUsage() : stage.memory_usage.load(std::memory_order_relaxed);
    size_t batches_in_progress = stage.batches_in_progress.load(std::memory_order_relaxed);

    LOG_TEST(getLog(), "scheduleTasksIfNeeded: stage={} memory_usage={} batches_in_progress={} limits: mem_low={} mem_high={} threads={}",
              magic_enum::enum_name(stage_idx), memory_usage, batches_in_progress,
              limits.memory_low_watermark, limits.memory_high_watermark, limits.parsing_threads);
    /// Need to be careful to avoid getting deadlocked in a situation where tasks can't be scheduled
    /// because memory usage is high, while memory usage can't decrease because tasks can't be scheduled.
    /// The way we prevent it is by always allowing scheduling tasks for the lowest-numbered
    /// <row group, row subgroup> pair that hasn't been completed (delivered or skipped) yet.
    auto is_privileged_task = [&](size_t row_group_idx)
    {
        size_t i = first_incomplete_row_group.load();
        if (row_group_idx != i)
            return false;
        /// Stages before `ColumnData` handle the whole row group at once. The first incomplete row group
        /// must be able to pass them even when a later row group holds the stage's memory, otherwise
        /// it waits for that memory while the later row group waits for it to be delivered.
        if (stage_idx < ReadStage::ColumnData)
            return true;
        const RowGroup & row_group = reader.row_groups[row_group_idx];
        /// Must check stage first so that read_ptr is meaningful (we start advancing it in finishRowSubgroupStage).
        /// Using acquire ordering to synchronize with the release (seq_cst) store in `finishRowGroupStage`.
        if (row_group.stage.load(std::memory_order_acquire) < ReadStage::ColumnData)
            return false;
        return row_group.read_ptr.load() == row_group.delivery_ptr.load();
    };

    while (true)
    {
        auto row_group_maybe = stage.schedulable_row_groups.findFirst();
        if (!row_group_maybe.has_value())
        {
            LOG_TEST(getLog(), "scheduleTasksIfNeeded: stage={} no schedulable row groups",
                      magic_enum::enum_name(stage_idx));
            break;
        }
        size_t row_group_idx = *row_group_maybe;
        bool can_schedule = checkTaskSchedulingLimits(
                memory_usage, size_t(diff.by_stage[size_t(stage_idx)]),
                batches_in_progress, tasks.size(), limits);
        bool is_privileged = is_privileged_task(row_group_idx);
        LOG_TEST(getLog(), "scheduleTasksIfNeeded: stage={} rg={} can_schedule={} is_privileged={}",
                  magic_enum::enum_name(stage_idx), row_group_idx, can_schedule, is_privileged);

        if (!can_schedule && !is_privileged)
            break;

        if (!stage.schedulable_row_groups.unset(row_group_idx, std::memory_order_acquire))
        {
            LOG_TEST(getLog(), "scheduleTasksIfNeeded: another thread got row group {}", row_group_idx);
            continue; // another thread picked up this row group while we were checking limits
        }

        if (stage_idx == ReadStage::ColumnData && (column_data_read_ahead || first_row_group_read_ahead)
            && column_data_read_ahead_row_groups.unset(row_group_idx, std::memory_order_relaxed))
            released_read_ahead_slots += std::exchange(column_data_read_ahead_run_slots[row_group_idx], 0);

        /// Kicks off prefetches and adds their (and other) memory usage estimate to `diff`.
        auto & stage_tasks = stage.row_group_tasks_to_schedule[row_group_idx];
        LOG_TEST(getLog(), "scheduleTasksIfNeeded: want to schedule tasks rg={}, stage_tasks.size()={}", row_group_idx, stage_tasks.size());
        chassert(!stage_tasks.empty());
        for (size_t i = 0; i < stage_tasks.size(); ++i)
            scheduleTask(stage_tasks[i], i == 0, diff, tasks);
        stage_tasks.clear();
    }

    chassert(!diff.finalized);
    diff.finalized = true;
    for (size_t i = 0; i < diff.by_stage.size(); ++i)
    {
        chassert(diff.by_stage[i] >= 0); // scheduleTask doesn't do tracked deallocations
        if (diff.by_stage[i] != 0)
        {
            chassert(i != size_t(ReadStage::Deliver));
            addMemoryUsage(i, diff.by_stage[i]);
        }
    }

    if (!tasks.empty())
    {
        LOG_TEST(getLog(), "scheduleTasksIfNeeded: stage={} scheduling {} tasks in {} batches",
                  magic_enum::enum_name(stage_idx), tasks.size(), std::min(tasks.size(), limits.parsing_threads) + 1);

        /// Group tiny tasks into batches to reduce scheduling overhead.
        /// Batching also caps the number of jobs per stage and sets the ColumnData read-ahead depth.
        /// Removing it was faster on big local reads but slower with many tiny tasks and on object storage.
        VectorWithMemoryTracking<std::function<void()>> funcs;
        funcs.reserve(std::min(tasks.size(), limits.parsing_threads) + 1);
        size_t bytes_per_batch = size_t(diff.by_stage[size_t(stage_idx)]) / limits.parsing_threads;
        size_t tasks_per_batch = tasks.size() / limits.parsing_threads;
        size_t i = 0;
        while (i < tasks.size())
        {
            size_t bytes = 0;
            size_t n = 0;
            VectorWithMemoryTracking<Task> batch;
            while (i < tasks.size() && bytes <= bytes_per_batch && n <= tasks_per_batch)
            {
                batch.push_back(tasks[i]);
                bytes += tasks[i].cost_estimate_bytes;
                n += 1;
                ++i;
            }
            funcs.push_back([this, _batch = std::move(batch), _shutdown = shutdown]
            {
                std::shared_lock shutdown_lock(*_shutdown, std::try_to_lock);
                if (!shutdown_lock.owns_lock())
                    /// ReadManager may already be destroyed at this point — the destructor
                    /// calls shutdown->shutdown() which only waits for in-flight tasks (shared
                    /// lock holders), not for queued tasks. Accessing `this` here would be a
                    /// use-after-free. The batches_in_progress decrement is unnecessary because:
                    /// - In normal completion (read() calls shutdown), no tasks are queued
                    ///   (all row groups reached Deallocated before shutdown was called).
                    /// - In abnormal destruction (~ReadManager), nobody checks the counter.
                    return;
                runBatchOfTasks(_batch);
            });
        }
        stage.batches_in_progress.fetch_add(funcs.size(), std::memory_order_relaxed);
        if (prefetch_lock)
            prefetch_lock.unlock();
        ProfileEvents::increment(ProfileEvents::ParquetDecodingTasks, tasks.size());
        ProfileEvents::increment(ProfileEvents::ParquetDecodingTaskBatches, funcs.size());
        parser_shared_resources->parsing_runner.bulkSchedule(std::move(funcs));
    }
    else
    {
        LOG_TEST(getLog(), "scheduleTasksIfNeeded: stage={} no tasks to schedule",
                  magic_enum::enum_name(stage_idx));
    }
    if (prefetch_lock)
        prefetch_lock.unlock();

    /// After batches_in_progress counts the admitted row groups, so a read-ahead pass never sees their slots as free.
    if (released_read_ahead_slots)
        column_data_read_ahead_count.fetch_sub(released_read_ahead_slots, std::memory_order_release);

    if (stage_idx == ReadStage::ColumnData && column_data_read_ahead)
        readAheadColumnData();
}

void ReadManager::readAheadColumnData()
{
    size_t depth = std::max(parser_shared_resources->getIOThreadsPerReader(), min_read_ahead_depth);
    Stage & stage = stages[size_t(ReadStage::ColumnData)];
    auto limits = SharedResourcesExt::getLimitsPerReader(*parser_shared_resources, stage.memory_target_fraction);
    /// When decoding uses up the share, keep one more row group ahead if its read is small and admission would not merge it with others.
    bool only_small_reads = depth <= limits.parsing_threads;
    if (only_small_reads && parser_shared_resources->max_io_threads <= 1)
        return;

    size_t budget = limits.memory_high_watermark;
    if (auto available = getCurrentQueryAvailableMemory())
        budget = std::min(budget, size_t(static_cast<double>(*available) * SharedResourcesExt::getMemoryFractionPerReader(*parser_shared_resources, stage.memory_target_fraction)));

    MemoryUsageDiff diff(ReadStage::ColumnData);
    /// Row groups this pass cannot read ahead. It stops after `depth` of them, so passes do not rescan long runs of them.
    size_t skipped = 0;
    auto used_memory = [&]
    {
        return getColumnDataMemoryUsage() + size_t(diff.by_stage[size_t(ReadStage::ColumnData)]);
    };
    auto depth_is_full = [&]
    {
        size_t read_ahead_slots = column_data_read_ahead_count.load(std::memory_order_acquire);
        if (only_small_reads)
            return read_ahead_slots >= 1;
        return stage.batches_in_progress.load(std::memory_order_relaxed) + read_ahead_slots >= depth;
    };

    const size_t small_row_group_bytes = reader.options.min_bytes_for_seek / 16;

    /// Consecutive row groups below small_row_group_bytes with adjacent requests are started by one call, up to bytes_per_read_task.
    /// A run of one holds one depth slot; a longer run one per read task it created, owned by the first row group reading from it.
    VectorWithMemoryTracking<size_t> run;
    VectorWithMemoryTracking<PrefetchHandle *> run_prefetches;
    VectorWithMemoryTracking<size_t> run_prefetch_row_groups;
    std::optional<Prefetcher::AdjacentRanges> run_ranges;
    size_t run_begin = 0;
    size_t run_limit = 0;
    VectorWithMemoryTracking<size_t> created_tasks;

    /// Returns false if the pass must stop.
    auto try_start_run = [&]
    {
        size_t memory_usage = used_memory();
        if (memory_usage >= budget)
            return false;
        if (only_small_reads && !reader.prefetcher.readsSeparately(run_prefetches))
            return false;

        size_t limit = budget - memory_usage;
        if (only_small_reads)
            limit = std::min(limit, reader.options.min_bytes_for_seek);
        auto charged = reader.prefetcher.startPrefetchWithinLimit(run_prefetches, &diff, limit, &created_tasks);
        if (!charged)
            return false;
        if (*charged == 0)
        {
            ++skipped;
            return skipped != depth;
        }

        for (size_t i : run)
        {
            chassert(column_data_read_ahead_run_slots[i] == 0);
            column_data_read_ahead_row_groups.set(i, std::memory_order_relaxed);
        }
        size_t slots = 1;
        if (run.size() == 1)
        {
            column_data_read_ahead_run_slots[run[0]] = 1;
        }
        else
        {
            for (size_t pos : created_tasks)
                ++column_data_read_ahead_run_slots[run_prefetch_row_groups[pos]];
            slots = created_tasks.size();
        }
        column_data_read_ahead_count.fetch_add(slots, std::memory_order_relaxed);
        ProfileEvents::increment(ProfileEvents::ParquetColumnDataReadAheadRowGroups, run.size());
        return true;
    };
    auto start_run = [&]
    {
        bool keep_going = run.empty() || try_start_run();
        run.clear();
        run_prefetches.clear();
        run_prefetch_row_groups.clear();
        return keep_going;
    };

    std::lock_guard lock(column_data_prefetch_mutex);
    for (auto row_group_idx = stage.schedulable_row_groups.findNextAndNot(column_data_read_ahead_row_groups, 0); row_group_idx.has_value();
         row_group_idx = stage.schedulable_row_groups.findNextAndNot(column_data_read_ahead_row_groups, *row_group_idx + 1))
    {
        if (run.empty() && depth_is_full())
            break;

        /// Admission unsets the schedulable bit and takes the tasks under the same mutex, so a schedulable row group keeps its tasks.
        size_t i = *row_group_idx;
        if (!stage.schedulable_row_groups.test(i, std::memory_order_acquire))
            continue;

        const auto & tasks = stage.row_group_tasks_to_schedule[i];
        if (std::any_of(tasks.begin(), tasks.end(), [&](const Task & task)
            {
                return task.column_idx != UINT64_MAX && !reader.row_groups[i].columns.at(task.column_idx).offset_index.page_locations.empty();
            }))
        {
            if (!start_run())
                break;
            ++skipped;
            if (skipped == depth)
                break;
            continue;
        }

        VectorWithMemoryTracking<PrefetchHandle *> prefetches;
        for (const Task & task : tasks)
            addColumnDataPrefetches(task, prefetches);
        if (prefetches.empty())
        {
            if (!start_run())
                break;
            ++skipped;
            if (skipped == depth)
                break;
            continue;
        }

        auto ranges = reader.prefetcher.getAdjacentRanges(prefetches);
        if (ranges && (only_small_reads || ranges->end - ranges->begin >= small_row_group_bytes))
            ranges.reset();
        if (!run.empty() && !(ranges && run_ranges && reader.prefetcher.extendsAdjacentRanges(*run_ranges, *ranges) && ranges->end - run_begin <= run_limit)
            && !start_run())
            break;

        if (run.empty())
        {
            if (depth_is_full())
                break;
            size_t memory_usage = used_memory();
            run_begin = ranges ? ranges->begin : 0;
            run_limit = memory_usage < budget ? std::min(reader.options.bytes_per_read_task, budget - memory_usage) : 0;
            run_ranges = ranges;
        }
        else
        {
            run_ranges->last_range_idx = ranges->last_range_idx;
            run_ranges->end = std::max(run_ranges->end, ranges->end);
        }

        run.push_back(i);
        run_prefetches.insert(run_prefetches.end(), prefetches.begin(), prefetches.end());
        run_prefetch_row_groups.insert(run_prefetch_row_groups.end(), prefetches.size(), i);

        if (!ranges && !start_run())
            break;
    }
    start_run();

    diff.finalized = true;
    for (size_t i = 0; i < diff.by_stage.size(); ++i)
    {
        chassert(diff.by_stage[i] >= 0);
        if (diff.by_stage[i] != 0)
            addMemoryUsage(i, diff.by_stage[i]);
    }
}

bool ReadManager::deferTasks(ReadStage stage_idx)
{
    if (!decoding_deferred.load(std::memory_order_acquire))
        return false;

    /// `read` clears the flag under this mutex and then schedules every stage, so no deferred task is lost.
    std::lock_guard lock(column_data_prefetch_mutex);
    if (!decoding_deferred.load(std::memory_order_relaxed))
        return false;

    /// Bloom filters and dictionaries may hold memory until the row group is decoded, so only the offset index is read.
    if (stage_idx == ReadStage::OffsetIndex)
        return false;
    if (stage_idx == ReadStage::ColumnData)
    {
        /// A failure can leave pages of the first row group handed out but not started, so `read` keeps the stages deferred.
        try
        {
            readAheadFirstRowGroup();
        }
        catch (...)
        {
            std::exception_ptr current = std::current_exception();
            {
                std::lock_guard delivery_lock(delivery_mutex);
                if (!exception)
                    exception = current;
            }
            delivery_cv.notify_all();
            /// `read` copies the stored exception while the callers annotate the rethrown one, so rethrow a private copy.
            std::rethrow_exception(copyMutableException(current));
        }
    }
    return true;
}

void ReadManager::addMemoryUsage(size_t stage_idx, ssize_t bytes)
{
    stages[stage_idx].memory_usage.fetch_add(bytes, std::memory_order_relaxed);
    if (stage_idx == size_t(ReadStage::ColumnData))
        SharedResourcesExt::get(*parser_shared_resources).column_data_memory.fetch_add(bytes, std::memory_order_relaxed);
}

size_t ReadManager::getColumnDataMemoryUsage() const
{
    size_t read_ahead = SharedResourcesExt::get(*parser_shared_resources).column_data_memory_read_ahead.load(std::memory_order_relaxed);
    return stages[size_t(ReadStage::ColumnData)].memory_usage.load(std::memory_order_relaxed)
        + size_t(static_cast<double>(read_ahead) * SharedResourcesExt::getMemoryFractionPerReader(*parser_shared_resources, 1.));
}

void ReadManager::releaseReadAheadMemory()
{
    if (size_t bytes = std::exchange(first_row_group_read_ahead_memory, 0))
        SharedResourcesExt::get(*parser_shared_resources).column_data_memory_read_ahead.fetch_sub(bytes, std::memory_order_relaxed);
}

void ReadManager::readAheadFirstRowGroup()
{
    if (!first_row_group_read_ahead || first_row_group_read_ahead_done)
        return;

    /// If the row group is not at this stage yet, adding its tasks calls this again.
    Stage & stage = stages[size_t(ReadStage::ColumnData)];
    size_t row_group_idx = first_incomplete_row_group.load();
    if (row_group_idx >= reader.row_groups.size() || !stage.schedulable_row_groups.test(row_group_idx, std::memory_order_acquire))
        return;
    first_row_group_read_ahead_done = true;

    auto limits = SharedResourcesExt::getLimitsPerReader(*parser_shared_resources, stage.memory_target_fraction);
    size_t budget = limits.memory_high_watermark;
    if (auto available = getCurrentQueryAvailableMemory())
        budget = std::min(budget, size_t(static_cast<double>(*available) * SharedResourcesExt::getMemoryFractionPerReader(*parser_shared_resources, stage.memory_target_fraction)));
    /// What the streams use on average: it is not known which of them will read this file.
    auto & shared_resources = SharedResourcesExt::get(*parser_shared_resources);
    size_t memory_usage = size_t(static_cast<double>(shared_resources.column_data_memory.load(std::memory_order_relaxed))
        * SharedResourcesExt::getMemoryFractionPerReader(*parser_shared_resources, 1.));
    if (memory_usage >= budget)
        return;

    RowGroup & row_group = reader.row_groups[row_group_idx];
    const auto & tasks = stage.row_group_tasks_to_schedule[row_group_idx];

    size_t limit = std::min(budget - memory_usage, reader.options.bytes_per_read_task);
    size_t chunks_bytes = 0;
    bool has_short_chunk = false;
    VectorWithMemoryTracking<std::pair<size_t, size_t>> chunk_ranges;
    VectorWithMemoryTracking<bool> counted(row_group.columns.size());
    for (const Task & task : tasks)
    {
        if (task.column_idx == UINT64_MAX || counted.at(task.column_idx))
            continue;
        counted[task.column_idx] = true;
        const ColumnChunk & column = row_group.columns.at(task.column_idx);
        if (column.served_from_cache)
            continue;
        const auto & meta = column.meta->meta_data;
        size_t start = size_t(meta.__isset.dictionary_page_offset ? meta.dictionary_page_offset : meta.data_page_offset);
        size_t bytes = size_t(meta.total_compressed_size);
        chunks_bytes += bytes;
        has_short_chunk |= column.data_pages_bytes < reader.options.min_bytes_for_seek;
        chunk_ranges.emplace_back(start, start + bytes);
    }
    /// A short chunk's read spans the gaps less than `min_bytes_for_seek` to the other chunks, see `Prefetcher::splitRange`.
    size_t bound = chunks_bytes;
    if (has_short_chunk)
    {
        std::sort(chunk_ranges.begin(), chunk_ranges.end());
        bound = 0;
        for (size_t i = 0; i < chunk_ranges.size();)
        {
            auto [start, end] = chunk_ranges[i];
            for (++i; i < chunk_ranges.size() && chunk_ranges[i].first < end + reader.options.min_bytes_for_seek; ++i)
                end = std::max(end, chunk_ranges[i].second);
            bound += end - start;
        }
    }
    if (bound > limit)
        return;
    /// Admission reads a short chunk with the ranges near it (later row groups, PREWHERE steps), so reading it ahead
    /// would take those uncharged or split that read.
    if (has_short_chunk && reader.prefetcher.hasIncidentalRangesNear(chunk_ranges))
        return;

    /// `addColumnDataPrefetches` hands out pages once; a refused round hands them back, exact only if the row filter skipped no page.
    VectorWithMemoryTracking<std::pair<size_t, size_t>> pages_prefetch_idx;
    for (const Task & task : tasks)
    {
        if (task.column_idx == UINT64_MAX)
            continue;
        const auto & filter = row_group.subgroups.at(task.row_subgroup_idx).filter;
        if (filter.rows_pass != filter.rows_total)
            return;
        pages_prefetch_idx.emplace_back(task.column_idx, row_group.columns.at(task.column_idx).data_pages_prefetch_idx);
    }

    VectorWithMemoryTracking<PrefetchHandle *> prefetches;
    for (const Task & task : tasks)
        addColumnDataPrefetches(task, prefetches);
    /// The tasks need only the pages of the first row subgroup. Without the others, the rest of a chunk would take another request.
    for (size_t column_idx = 0; column_idx < counted.size(); ++column_idx)
    {
        ColumnChunk & column = row_group.columns[column_idx];
        if (counted[column_idx])
            for (size_t i = column.data_pages_prefetch_idx; i < column.data_pages.size(); ++i)
                prefetches.push_back(&column.data_pages[i].prefetch);
    }

    MemoryUsageDiff diff(ReadStage::ColumnData);
    std::optional<size_t> charged;
    if (!prefetches.empty())
        charged = reader.prefetcher.startPrefetchWithinLimit(prefetches, &diff, limit);
    if (charged.value_or(0) > 0)
    {
        /// Accounted as a read-ahead run of one row group, which the admission round releases.
        column_data_read_ahead_row_groups.set(row_group_idx, std::memory_order_relaxed);
        column_data_read_ahead_run_slots[row_group_idx] = 1;
        column_data_read_ahead_count.fetch_add(1, std::memory_order_relaxed);
        first_row_group_read_ahead_memory = *charged;
        shared_resources.column_data_memory_read_ahead.fetch_add(*charged, std::memory_order_relaxed);
        ProfileEvents::increment(ProfileEvents::ParquetColumnDataReadAheadOfNextFile);
    }
    else
    {
        for (auto [column_idx, prefetch_idx] : pages_prefetch_idx)
            row_group.columns.at(column_idx).data_pages_prefetch_idx = prefetch_idx;
    }

    diff.finalized = true;
    for (size_t i = 0; i < diff.by_stage.size(); ++i)
    {
        chassert(diff.by_stage[i] >= 0);
        if (diff.by_stage[i] != 0)
            addMemoryUsage(i, diff.by_stage[i]);
    }
}

void ReadManager::addColumnDataPrefetches(const Task & task, VectorWithMemoryTracking<PrefetchHandle *> & out)
{
    if (task.column_idx == UINT64_MAX)
        return;
    RowGroup & row_group = reader.row_groups[task.row_group_idx];
    RowSubgroup & row_subgroup = row_group.subgroups.at(task.row_subgroup_idx);
    if (row_subgroup.filter.rows_pass == 0)
        return;
    ColumnChunk & column = row_group.columns.at(task.column_idx);
    reader.determinePagesToPrefetch(column, row_subgroup, row_group, out);

    /// Side note: would be nice to avoid reading the dictionary if all dictionary-encoded
    /// pages were filtered out (e.g. if it's a 100 MB column chunk with unique long strings,
    /// typically only the first ~1 MB would be dictionary-encoded; if we only need a few
    /// rows, we likely won't hit that 1 MB). But AFAICT parquet metadata doesn't have
    /// enough information for that (there's no page encoding in offset/column indexes).
    if (!column.dictionary.isInitialized() && column.dictionary_page_prefetch)
    {
        out.push_back(&column.dictionary_page_prefetch);
    }

    if (column.data_pages.empty())
    {
        out.push_back(&column.data_pages_prefetch);
    }
}

MemoryUsageToken ReadManager::reserveOutputColumnMemory(size_t column_idx, const RowGroup & row_group, const RowSubgroup & row_subgroup, MemoryUsageDiff & diff)
{
    double bytes_per_row = reader.estimateColumnMemoryBytesPerRow(row_group.columns.at(column_idx), row_group, reader.primitive_columns.at(column_idx));
    return reserveEstimatedMemory(bytes_per_row * static_cast<double>(row_subgroup.filter.rows_pass), diff);
}

MemoryUsageToken ReadManager::reserveEstimatedMemory(double estimate, MemoryUsageDiff & diff) const
{
    /// Keeps this batch's signed sum representable whatever the estimate.
    ssize_t headroom = std::max<ssize_t>(0, std::numeric_limits<ssize_t>::max() / 2 - diff.by_stage.at(size_t(diff.cur_stage)));
    size_t max_charge = std::min(reader.memoryEstimateLimit(), size_t(headroom));
    size_t column_memory = estimate < static_cast<double>(max_charge) ? static_cast<size_t>(estimate) : max_charge;
    return MemoryUsageToken(column_memory, &diff);
}

void ReadManager::scheduleTask(Task task, bool is_first_in_group, MemoryUsageDiff & diff, VectorWithMemoryTracking<Task> & out_tasks)
{
    LOG_TEST(getLog(), "scheduleTask: schedule task.row_group_idx={}, task.row_subgroup_idx={}, task.stage={}, task.column_idx={}, task.cached_idx_in_output_block={}, task.step_idx={}", task.row_group_idx, task.row_subgroup_idx, static_cast<Int32>(task.stage), task.column_idx, task.cached_idx_in_output_block, task.step_idx);

    /// Kick off prefetches and count estimated memory usage.
    VectorWithMemoryTracking<PrefetchHandle *> prefetches;
    RowGroup & row_group = reader.row_groups[task.row_group_idx];
    ssize_t memory_before = diff.by_stage[size_t(diff.cur_stage)];

    /// The top-K threshold may have tightened while this batch waited to be scheduled.
    if (task.stage == ReadStage::ColumnData && is_first_in_group)
        skipIfExcludedByTopK(task);

    if (task.column_idx != UINT64_MAX)
    {
        ColumnChunk & column = row_group.columns.at(task.column_idx);
        switch (task.stage)
        {
            case ReadStage::BloomFilterHeader:
                prefetches.push_back(&column.bloom_filter_header_prefetch);
                break;
            case ReadStage::BloomFilterBlocks:
                for (auto & b : column.bloom_filter_blocks)
                    prefetches.push_back(&b.prefetch);
                break;
            case ReadStage::Dictionary:
                /// Alone: its read task holds no other range, so releasing the handle frees the page.
                if (column.decode_dictionary_for_top_k && column.top_k_dictionary_page_prefetch)
                    reader.prefetcher.startPrefetchWithinLimit(
                        {&column.top_k_dictionary_page_prefetch}, &diff, std::numeric_limits<size_t>::max());
                else
                    prefetches.push_back(&column.dictionary_page_prefetch);
                break;
            case ReadStage::ColumnIndexAndOffsetIndex:
            {
                prefetches.push_back(&column.column_index_prefetch);
                prefetches.push_back(&column.offset_index_prefetch);
                break;
            }
            case ReadStage::OffsetIndex:
                prefetches.push_back(&column.offset_index_prefetch);
                break;
            case ReadStage::ColumnData:
            {
                RowSubgroup & row_subgroup = row_group.subgroups.at(task.row_subgroup_idx);
                ColumnSubchunk & subchunk = row_subgroup.columns.at(task.column_idx);
                if (row_subgroup.filter.rows_pass == 0)
                    break;
                addColumnDataPrefetches(task, prefetches);

                subchunk.column_and_offsets_memory = reserveOutputColumnMemory(task.column_idx, row_group, row_subgroup, diff);
                break;
            }
            case ReadStage::NotStarted:
            case ReadStage::Deliver:
            case ReadStage::Deallocated:
                chassert(false);
                break;
        }
    }

    if (task.stage == ReadStage::ColumnData && is_first_in_group)
    {
        RowSubgroup & row_subgroup = row_group.subgroups.at(task.row_subgroup_idx);
        /// If we're reusing filter.memory for a new step (multistage prewhere), free the old memory first.
        if (!row_subgroup.filter.memory)
            row_subgroup.filter.memory = MemoryUsageToken(row_subgroup.filter.rows_total, &diff);

        /// The columns of this step served from the columns cache are not decoded, but forming them
        /// can copy their rows (see `Reader::getOrFormOutputColumn`), and the copies are kept until
        /// the subgroup is delivered. Account for them as for the columns that are decoded, but by the
        /// size of the rows in the cached chunk instead of the metadata of the file. The metadata can
        /// tell far too little (dictionary-encoded strings without size statistics: the dictionary of
        /// a cached column is not read), and the copies of the main step are made by tasks, ahead of
        /// the delivery: this memory is what bounds how many subgroups are copied in advance.
        if (!row_group.cached_columns.empty() && row_subgroup.filter.rows_pass > 0)
        {
            for (size_t idx = 0; idx < row_group.cached_columns.size(); ++idx)
            {
                if (row_group.cached_columns[idx].empty())
                    continue;
                /// The whole column is accounted on its first primitive column that this step reads.
                const auto & info = reader.output_columns.at(reader.sample_block_to_output_columns_idx.at(idx).value());
                for (size_t i = info.primitive_start; i < info.primitive_end; ++i)
                {
                    if (row_subgroup.file_steps->first_step_to_calculate[i] != task.step_idx)
                        continue;
                    ColumnSubchunk & subchunk = row_subgroup.columns.at(i);
                    if (!subchunk.column_and_offsets_memory)
                        subchunk.column_and_offsets_memory = reserveEstimatedMemory(
                            reader.estimateCachedColumnMemoryBytes(row_group, row_subgroup, idx), diff);
                    break;
                }
            }
        }
    }

    /// While decoding is deferred, column data is read only by `readAheadFirstRowGroup`, within its limit.
    reader.prefetcher.startPrefetch(prefetches, &diff, /*page_indexes_only*/ task.stage == ReadStage::OffsetIndex && decoding_deferred.load(std::memory_order_relaxed));

    /// We want to detect tiny tasks to group them together to reduce scheduling overhead.
    /// Use the predicted memory usage as a rough estimate of how long a task will take.
    /// E.g. main data read task's memory estimate consists of the input page sizes and the output
    /// column size; the run time is also roughly proportional to these sizes.
    /// Hope it's a good enough proxy in all cases.
    ssize_t memory_after = diff.by_stage[size_t(diff.cur_stage)];
    task.cost_estimate_bytes = size_t(std::max<ssize_t>(0, memory_after - memory_before));

    out_tasks.push_back(task);
}

void ReadManager::runBatchOfTasks(const VectorWithMemoryTracking<Task> & tasks) noexcept
{
    ReadStage stage = tasks.at(0).stage;
    size_t column_idx = UINT64_MAX;
    size_t cached_idx_in_output_block = UINT64_MAX;

    std::exception_ptr exc;
    try
    {
        MemoryUsageDiff diff(stage);
        for (size_t i = 0; i < tasks.size(); ++i)
        {
            chassert(tasks[i].stage == stage);
            column_idx = tasks[i].column_idx;
            cached_idx_in_output_block = tasks[i].cached_idx_in_output_block;

            runTask(tasks[i], i + 1 == tasks.size(), diff);
        }
        flushMemoryUsageDiff(std::move(diff));
    }
    catch (DB::Exception & e)
    {
        e.addMessage("read stage: {}", magic_enum::enum_name(stage));
        if (column_idx != UINT64_MAX)
            e.addMessage("column: {}", reader.primitive_columns[column_idx].name);
        else if (cached_idx_in_output_block != UINT64_MAX)
            e.addMessage("column: {}", reader.sample_block->getByPosition(cached_idx_in_output_block).name);
        exc = std::current_exception();
    }
    catch (...)
    {
        exc = std::current_exception();
    }
    if (exc)
    {
        {
            std::lock_guard lock(delivery_mutex);
            exception = exc;
        }
        delivery_cv.notify_all();
    }
}

PruningMemoryReservation ReadManager::pruningMemoryReservation(const MemoryUsageDiff & diff)
{
    if (reader.options.format.parquet.memory_high_watermark == 0)
        return {}; /// Unbounded.

    size_t idx = size_t(ReadStage::Dictionary);
    /// Budget the reservation with the same per-stage / per-reader limit the scheduler enforces in
    /// `scheduleTasksIfNeeded` (`getLimitsPerReader(..., stage.memory_target_fraction)`): the query-global
    /// `input_format_parquet_memory_high_watermark` scaled by this stage's fraction and split across the
    /// `num_streams` files read in parallel. Reserving against the full watermark instead would let a single
    /// `Dictionary` stage - and every concurrently-read file, since `stage_memory` is per-reader - each
    /// reserve the entire watermark, breaking its documented "total across those files" contract and
    /// overshooting the cap before scheduler throttling has a chance to help.
    size_t watermark = SharedResourcesExt::getLimitsPerReader(
        *parser_shared_resources, stages[idx].memory_target_fraction).memory_high_watermark;
    /// Never let a tiny per-reader budget round down to 0, which `PruningMemoryReservation` reads as
    /// "unbounded"; a near-zero budget must instead mean "reserve nothing", i.e. skip pruning (full scan).
    watermark = std::max(watermark, size_t(1));

    /// Reserve against the live stage counter (what previous batches flushed, plus the decoded
    /// dictionaries and value sets other row groups are holding right now), accounting for this batch's
    /// own not-yet-flushed pruning memory (e.g. bloom-filter prefetches charged in this batch) via
    /// `in_flight`. The decoded dictionaries of this batch are charged live to the stage counter (in
    /// `decodeDictionaryPage`), not to `diff`, so they are already reflected in the counter, not here.
    ssize_t in_flight = diff.by_stage[idx];
    return PruningMemoryReservation{
        .stage_memory = &stages[idx].memory_usage,
        .watermark = watermark,
        .in_flight = in_flight > 0 ? size_t(in_flight) : 0,
    };
}

void ReadManager::runTask(Task task, bool last_in_batch, MemoryUsageDiff & diff)
{
    RowGroup & row_group = reader.row_groups.at(task.row_group_idx);
    if (task.cached_idx_in_output_block != UINT64_MAX)
    {
        /// The column is kept in the subgroup, and `Reader::formChunk` takes it from there.
        /// Not copied for a row group that the delivery is going to skip by the threshold of TopN dynamic
        /// filtering, see `read`. If the delivery does not skip it after all, `Reader::formChunk` makes the copy.
        RowSubgroup & row_subgroup = row_group.subgroups.at(task.row_subgroup_idx);
        const bool skipped_by_top_k = reader.format_filter_info && reader.format_filter_info->top_k_filter
            && reader.topKShouldSkipRowGroup(row_group);
        if (row_subgroup.filter.rows_pass > 0 && !skipped_by_top_k)
            reader.getOrFormOutputColumn(row_group, row_subgroup, task.cached_idx_in_output_block);
    }
    else if (task.column_idx != UINT64_MAX)
    {
        ColumnChunk & column = row_group.columns.at(task.column_idx);
        const PrimitiveColumnInfo & column_info = reader.primitive_columns.at(task.column_idx);

        switch (task.stage)
        {
            case ReadStage::BloomFilterHeader:
                reader.processBloomFilterHeader(column, column_info);
                column.bloom_filter_header_prefetch.reset(&diff);
                break;
            case ReadStage::BloomFilterBlocks:
                /// Nothing to do: the blocks are read through the prefetcher while
                /// `Reader::applyBloomFilters` evaluates the condition.
                break;
            case ReadStage::Dictionary:
                /// The dictionary is decoded here for the dictionary filter, to estimate the size of the decoded strings
                /// (see `ColumnChunk::decode_dictionary_early`), or to bound the row group for the TopN threshold. The same
                /// budget is used for all: if the dictionary does not fit, the size of the strings stays unknown.
                if (column.use_dictionary_filter || column.decode_dictionary_early || column.decode_dictionary_for_top_k)
                {
                    /// Reserve the decoded dictionary's footprint live against the shared pruning-stage
                    /// budget so it is visible to every row group pruning in parallel the moment it is
                    /// taken - not only after this batch flushes - and the default-on pruning stays
                    /// within the reader's memory budget (see `decodeDictionaryPage`,
                    /// `pruningMemoryReservation`, `PruningMemoryReservation`, `hashDictionaryValues`).
                    /// The reservation (reduced to the actual footprint on success) is held until the
                    /// chunk is cleared, throttling how many row groups can prune in parallel. If the
                    /// dictionary is too large to reserve, skip pruning for this column:
                    /// `applyBloomAndDictionaryFilters` then treats it as a full scan, and the dictionary
                    /// is decoded later (throttled) on the data-read path if needed.
                    column.dictionary_reservation = pruningMemoryReservation(diff);
                    if (!reader.decodeDictionaryPage(
                            column, column_info, column.dictionary_reservation, &column.dictionary_reserved_bytes,
                            /*for_top_k_bound=*/ column.decode_dictionary_for_top_k))
                        column.use_dictionary_filter = false;
                }
                break;
            case ReadStage::ColumnIndexAndOffsetIndex:
                if (column.offset_index_prefetch)
                    reader.decodeOffsetIndex(column, column_info, row_group);
                column.offset_index_prefetch.reset(&diff);
                if (column.use_column_index)
                    reader.applyColumnIndex(column, column_info, row_group);
                column.column_index_prefetch.reset(&diff);
                break;
            case ReadStage::OffsetIndex:
                if (column.offset_index_prefetch)
                    reader.decodeOffsetIndex(column, column_info, row_group);
                /// Not for a row subgroup whose rows were all filtered out: a later one may need the pages.
                else if (row_group.subgroups.at(task.row_subgroup_idx).filter.rows_pass > 0)
                    reader.locatePagesFromHeaders(column, row_group, column_info);
                column.offset_index_prefetch.reset(&diff);
                break;
            case ReadStage::ColumnData:
            {
                RowSubgroup & row_subgroup = row_group.subgroups.at(task.row_subgroup_idx);
                /// The other tasks of this step have finished, so no other thread reads the filter.
                if (row_subgroup.stage_tasks_remaining.load() == 1)
                    skipIfExcludedByTopK(task);
                if (row_subgroup.filter.rows_pass == 0)
                    break;
                const bool measured = task.step_idx != 0 && !row_group.filter_passes_all_rows
                    && row_subgroup.file_steps->steps.at(task.step_idx - 1).measured;
                const UInt64 decode_started = measured ? clock_gettime_ns() : 0;
                if (!column.dictionary.isInitialized() && column.dictionary_page_prefetch)
                {
                    if (!reader.decodeDictionaryPage(column, column_info))
                    {
                        column.dictionary_page_prefetch.reset(&diff);
                    }
                }
                size_t prev_page_idx = column.data_pages_idx;

                chassert(task.row_subgroup_idx != UINT64_MAX);
                reader.decodePrimitiveColumn(
                    column, column_info, row_subgroup.columns.at(task.column_idx),
                    row_group, row_subgroup);

                for (size_t i = prev_page_idx; i < column.data_pages_idx; ++i)
                {
                    column.data_pages.at(i).prefetch.reset(&diff);
                }
                if (measured)
                    row_subgroup.step_decode_ns.fetch_add(clock_gettime_ns() - decode_started, std::memory_order_relaxed);
                break;
            }
            case ReadStage::NotStarted:
            case ReadStage::Deliver:
            case ReadStage::Deallocated:
                chassert(false);
                break;
        }
    }

    if (last_in_batch)
    {
        /// Decrement it before scheduling more tasks.
        size_t prev_batches_in_progress = stages.at(size_t(task.stage)).batches_in_progress.fetch_sub(1, std::memory_order_relaxed);  /// NOLINT(clang-analyzer-deadcode.DeadStores)
        chassert(prev_batches_in_progress > 0);
        diff.scheduleStage(task.stage);
    }

    if (task.row_subgroup_idx != UINT64_MAX)
    {
        size_t remaining = row_group.subgroups.at(task.row_subgroup_idx).stage_tasks_remaining.fetch_sub(1);
        chassert(remaining > 0);
        if (remaining == 1)
            finishRowSubgroupStage(task.row_group_idx, task.row_subgroup_idx, task.stage, task.step_idx, diff);
    }
    else
    {
        size_t remaining = row_group.stage_tasks_remaining.fetch_sub(1);
        chassert(remaining > 0);
        if (remaining == 1)
            finishRowGroupStage(task.row_group_idx, task.stage, diff);
    }
}

void ReadManager::clearColumnChunk(ColumnChunk & column, MemoryUsageDiff & diff)
{
    /// Many of these are usually cleared after the corresponding stages, but we clear them here too
    /// because stages can be skipped e.g. if the row group was filtered out by bloom filter.

    column.data_pages_prefetch.reset(&diff);
    /// Release the live pruning reservation for the decoded dictionary (see `runTask` /
    /// `PruningMemoryReservation`). Must happen before `column = {}` below drops the handle.
    /// Free the dictionary buffers first, then release the reservation that covers them, so a
    /// concurrent pruning task never observes this budget as free while the dictionary is still
    /// allocated (which would let the stage transiently oversubscribe the watermark).
    column.dictionary.reset();
    column.dictionary_values.reset();
    column.dictionary_reservation.release(column.dictionary_reserved_bytes);
    column.dictionary_reserved_bytes = 0;
    for (auto & page : column.data_pages)
        page.prefetch.reset(&diff);
    column.bloom_filter_header_prefetch.reset(&diff);
    column.bloom_filter_data_prefetch.reset(&diff);
    column.dictionary_page_prefetch.reset(&diff);
    column.top_k_dictionary_page_prefetch.reset(&diff);
    column.column_index_prefetch.reset(&diff);
    column.offset_index_prefetch.reset(&diff);
    column.data_pages_prefetch.reset(&diff);
    for (auto & block : column.bloom_filter_blocks)
        block.prefetch.reset(&diff);

    column = {};
}

void ReadManager::clearRowSubgroup(RowSubgroup & row_subgroup, MemoryUsageDiff & diff)
{
    row_subgroup.filter.clear(&diff);
    for (ColumnSubchunk & col : row_subgroup.columns)
        col.column_and_offsets_memory.reset(&diff);
    row_subgroup.freeStorage();
}

std::string ReadManager::collectDeadlockDiagnostics()
{
    std::string result;

    result += " first_inc_rg: " + std::to_string(first_incomplete_row_group.load(std::memory_order_relaxed)) + " ";
    {
        std::lock_guard lock(delivery_mutex);
        result += " delivery_queue.size(): " + std::to_string(delivery_queue.size());
    }
    result += " tot_rgs: " + std::to_string(reader.row_groups.size());

    result += " stages: ";
    for (size_t i = 0; i < size_t(ReadStage::Deallocated); ++i)
    {
        const auto & stage = stages[i];
        size_t schedulable_count = 0;
        for (const auto & atomic_bits : stage.schedulable_row_groups.a)
        {
            UInt64 bits = atomic_bits.load(std::memory_order_relaxed);
            schedulable_count += __builtin_popcountll(bits);
        }
        result += " st " + std::to_string(i) + " (" + std::string(magic_enum::enum_name(ReadStage(i))) + "):";
        result += " mem_u: " + std::to_string(stage.memory_usage.load(std::memory_order_relaxed));
        result += " btch: " + std::to_string(stage.batches_in_progress.load(std::memory_order_relaxed));
        result += " rgs_sch: " + std::to_string(schedulable_count) + "\t";
        size_t tasks_to_schedule = 0;
        for (const auto & tasks : stage.row_group_tasks_to_schedule)
            tasks_to_schedule += tasks.size();
        result += " tasks_to_sch: " + std::to_string(tasks_to_schedule) + "\t";
    }

    result += " RGs: ";
    for (size_t rg_idx = 0; rg_idx < reader.row_groups.size(); ++rg_idx)
    {
        const auto & row_group = reader.row_groups[rg_idx];
        result += " rg[" + std::to_string(rg_idx) + "]: ";
        result += " st: " + std::string(magic_enum::enum_name(row_group.stage.load(std::memory_order_relaxed)));
        result += " del_ptr: " + std::to_string(row_group.delivery_ptr.load(std::memory_order_relaxed)) + "/" + std::to_string(row_group.subgroups.size());
        result += " read_ptr: " + std::to_string(row_group.read_ptr.load(std::memory_order_relaxed));
        result += " ";

        size_t subgroups_in_progress = 0;
        size_t subgroups_delivered = 0;
        size_t subgroups_deallocated = 0;
        size_t subgroups_not_started = 0;
        for (const auto & subgroup : row_group.subgroups)
        {
            ReadStage sg_stage = subgroup.stage.load(std::memory_order_relaxed);
            if (sg_stage == ReadStage::Deliver)
                subgroups_delivered++;
            else if (sg_stage == ReadStage::Deallocated)
                subgroups_deallocated++;
            else if (sg_stage >= ReadStage::OffsetIndex)
                subgroups_in_progress++;
            else
                subgroups_not_started++;
        }
        result += " subrgs: ns=" + std::to_string(subgroups_not_started) +
                  ", in_pr=" + std::to_string(subgroups_in_progress) +
                  ", deliv=" + std::to_string(subgroups_delivered) +
                  ", deal=" + std::to_string(subgroups_deallocated) + " ";
    }

    return result;
}

ReadManager::ReadResult ReadManager::read()
{
    if (decoding_deferred.load(std::memory_order_relaxed))
    {
        bool failed = false;
        {
            std::lock_guard lock(column_data_prefetch_mutex);
            {
                std::lock_guard delivery_lock(delivery_mutex);
                failed = exception != nullptr;
            }
            /// After a failure the stages stay deferred, and the loop below rethrows the exception.
            if (!failed)
            {
                releaseReadAheadMemory();
                decoding_deferred.store(false, std::memory_order_relaxed);
            }
        }
        if (!failed)
        {
            MemoryUsageDiff diff(ReadStage::NotStarted);
            diff.scheduleAllStages();
            flushMemoryUsageDiff(std::move(diff));
        }
    }

    Task task;
    while (true)
    {
        {
            UniqueLock lock(delivery_mutex);

            while (true)
            {
                bool thread_pool_was_idle = parser_shared_resources->parsing_runner.isIdle();

                if (exception)
                    std::rethrow_exception(copyMutableException(exception));

                /// If `preserve_order`, only deliver chunks from `first_incomplete_row_group`.
                /// This ensures that row groups are delivered in order. Within a row group, row
                /// subgroups are read and added to `delivery_queue` in order.
                size_t first_inc = first_incomplete_row_group.load(std::memory_order_relaxed);
                bool can_deliver = !delivery_queue.empty() &&
                    (!reader.options.format.parquet.preserve_order ||
                     delivery_queue.top().row_group_idx == first_inc);

                LOG_TEST(getLog(), "read: delivery_queue.size()={} first_incomplete={} thread_pool_idle={} can_deliver={}",
                          delivery_queue.size(), first_inc, thread_pool_was_idle, can_deliver);

                if (can_deliver)
                {
                    task = delivery_queue.top();
                    delivery_queue.pop();
                    LOG_TEST(getLog(), "read: delivering task rg={} sg={}",
                              task.row_group_idx, task.row_subgroup_idx);
                    break;
                }

                if (first_incomplete_row_group.load(std::memory_order_relaxed) == reader.row_groups.size())
                {
                    /// All done. Check for memory accounting leaks.
                    /// First join the threads because they might still be decrementing memory_usage.
                    lock.unlock();
                    shutdown->shutdown();
                    lock.lock();

                    /// A task that failed after its row group was read did not flush its accounting.
                    if (exception)
                        std::rethrow_exception(copyMutableException(exception));

                    for (const RowGroup & row_group : reader.row_groups)
                    {
                        chassert(row_group.stage.load(std::memory_order_relaxed) == ReadStage::Deallocated);
                        chassert(row_group.delivery_ptr.load(std::memory_order_relaxed) == row_group.subgroups.size());
                        for (const RowSubgroup & subgroup : row_group.subgroups)
                            chassert(subgroup.stage.load(std::memory_order_relaxed) == ReadStage::Deallocated);
                        for (size_t i = 0; i < stages.size(); ++i)
                        {
                            size_t mem = stages[i].memory_usage.load(std::memory_order_relaxed);
                            size_t batches = stages[i].batches_in_progress.load(std::memory_order_relaxed);
                            size_t unsched = 0;
                            for (const auto & tasks : stages[i].row_group_tasks_to_schedule)
                                unsched += tasks.size();
                            if (mem != 0 || batches != 0 || unsched != 0)
                                throw Exception(ErrorCodes::LOGICAL_ERROR, "Leak in memory or task accounting in parquet reader: got {} bytes, {} batches, {} tasks in stage {}", mem, batches, unsched, i);
                        }
                    }
                    if (size_t n = column_data_read_ahead_count.load(std::memory_order_relaxed))
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Leak in parquet reader: {} column data read-ahead slots are held", n);

                    /// The row subgroups read after the last chunk, which delivered no chunk.
                    ReadResult res;
                    res.virtual_bytes_read = bytes_read_without_chunk.exchange(0, std::memory_order_relaxed);
                    res.virtual_rows_read = rows_read_without_chunk.exchange(0, std::memory_order_relaxed);
                    return res;
                }

                if (parser_shared_resources->parsing_runner.isManual())
                {
                    /// Pump the manual executor.
                    lock.unlock();
                    /// Note: the executor can be shared among multiple files, so we may execute someone
                    /// else's task, and someone else may execute our task.
                    /// Hence the thread_pool_was_idle check.
                    if (!parser_shared_resources->parsing_runner.runTaskInline() && thread_pool_was_idle)
                    {
                        std::string diagnostics = collectDeadlockDiagnostics();
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Deadlock in Parquet::ReadManager (single-threaded). {}", diagnostics);
                    }
                    lock.lock();
                }
                else if (thread_pool_was_idle)
                {
                    /// Task scheduling code is complicated and error-prone. In particular it's easy to
                    /// have a bug where tasks stop getting scheduled under some conditions
                    /// (see is_privileged_task). So we specifically check for getting stuck.
                    LOG_DEBUG(getLog(), "read: DEADLOCK DETECTED - thread pool idle, collecting diagnostics");
                    lock.unlock();
                    std::string diagnostics = collectDeadlockDiagnostics();
                    LOG_DEBUG(getLog(), "read: DEADLOCK diagnostics: {}", diagnostics);
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Deadlock in Parquet::ReadManager (thread pool).");
                }
                else
                {
                    /// Wait for progress. Re-check parsing_runner.isIdle() every few seconds.
                    delivery_cv.wait_for(lock.getUnderlyingLock(), std::chrono::seconds(10));
                }
            }
        }

        /// TopN dynamic filtering, the last check: the row group may have been read while the threshold was still
        /// loose, and the threshold has tightened since, as the sorting transforms consumed the chunks delivered
        /// before. This matters for row groups served from the columns cache, which are ready almost at once, so
        /// all of them pass the checks before reading while the first chunks are still being sorted.
        RowGroup & row_group_to_deliver = reader.row_groups.at(task.row_group_idx);
        if (!reader.format_filter_info || !reader.format_filter_info->top_k_filter
            || !reader.topKShouldSkipRowGroup(row_group_to_deliver))
            break;

        if (!row_group_to_deliver.skipped_by_top_k.exchange(true))
            ProfileEvents::increment(ProfileEvents::ParquetTopKSkippedRowGroups);
        MemoryUsageDiff diff(ReadStage::Deliver);
        finishRowSubgroupStage(task.row_group_idx, task.row_subgroup_idx, ReadStage::Deliver, /*step_idx=*/ 0, diff);
        flushMemoryUsageDiff(std::move(diff));
    }

    RowGroup & row_group = reader.row_groups.at(task.row_group_idx);
    RowSubgroup & row_subgroup = row_group.subgroups.at(task.row_subgroup_idx);
    chassert(row_subgroup.stage == ReadStage::Deliver);
    Chunk chunk = reader.formChunk(row_group, row_subgroup);
    if (reader.top_k_best_value_column_pos)
        reader.updateTopKBestValue(row_group, *chunk.getColumns()[*reader.top_k_best_value_column_pos]);
    BlockMissingValues block_missing_values = std::move(row_subgroup.block_missing_values);

    if (reader.format_filter_info && reader.format_filter_info->need_row_numbers)
    {
        auto row_numbers_info = std::make_shared<ChunkInfoRowNumbers>(
            row_subgroup.start_row_idx + row_group.start_global_row_idx);
        if (row_subgroup.filter.rows_pass != row_subgroup.filter.rows_total)
        {
            chassert(row_subgroup.filter.rows_pass > 0);
            chassert(!row_subgroup.filter.filter.empty());
            chassert(countBytesInFilter(row_subgroup.filter.filter) == chunk.getNumRows());

            row_numbers_info->applied_filter = std::move(row_subgroup.filter.filter);
        }
        chunk.getChunkInfos().add(std::move(row_numbers_info));
    }

    /// This is a terrible hack to make progress indication kind of work.
    ///
    /// TODO: Fix progress bar in many ways:
    ///        1. use number of rows instead of bytes;
    ///           don't lie about number of bytes read (getApproxBytesReadForChunk()),
    ///        2. estimate total rows to read after filtering row groups
    ///           (the rows filtered out by `PREWHERE` are reported as read, see `virtual_rows_read`),
    ///        3. report uncompressed deserialized IColumn bytes instead of file bytes, for
    ///           consistency with MergeTree reads,
    ///        4. correctly extrapolate progress when reading many files in sequence, e.g.
    ///           file('part{1..1000}.parquet'),
    ///        5. correctly merge progress info when a query reads both from MergeTree and files, or
    ///           parquet and text files.
    ///       Probably get rid of getApproxBytesReadForChunk() and use the existing
    ///       ISource::progress()/addTotalRowsApprox instead.
    ///       For (4) and (5), either add things to struct Progress or make progress bar use
    ///       ProfileEvents instead of Progress.
    size_t virtual_bytes_read = reader.approxBytesRead(row_group, row_subgroup.filter.rows_total)
        + bytes_read_without_chunk.exchange(0, std::memory_order_relaxed);
    size_t virtual_rows_read = row_subgroup.rows_pass_before_prewhere + rows_read_without_chunk.exchange(0, std::memory_order_relaxed);

    /// This updates `memory_usage` of previous stages, which may allow more tasks to be scheduled.
    MemoryUsageDiff diff(ReadStage::Deliver);
    finishRowSubgroupStage(task.row_group_idx, task.row_subgroup_idx, ReadStage::Deliver, /*step_idx=*/ 0, diff);
    flushMemoryUsageDiff(std::move(diff));

    return {std::move(chunk), std::move(block_missing_values), virtual_bytes_read, virtual_rows_read};
}

void ReadManager::countReadWithoutChunk(const RowGroup & row_group, const RowSubgroup & row_subgroup, size_t last_step)
{
    rows_read_without_chunk.fetch_add(row_subgroup.rows_pass_before_prewhere, std::memory_order_relaxed);
    /// Only the columns of the filter steps: the other columns of the row subgroup are never read.
    bytes_read_without_chunk.fetch_add(
        reader.approxBytesReadByFilterSteps(row_group, row_subgroup, last_step), std::memory_order_relaxed);
}

}
