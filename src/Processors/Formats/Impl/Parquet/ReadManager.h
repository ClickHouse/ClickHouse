#pragma once

#include <Processors/Formats/Impl/Parquet/Reader.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/SharedMutex.h>

#include <queue>

namespace DB
{
struct InputFormatStreamMemory;
using InputFormatStreamMemoryPtr = std::shared_ptr<InputFormatStreamMemory>;
}

namespace DB::Parquet
{

struct AtomicBitSet
{
    VectorWithMemoryTracking<std::atomic<UInt64>> a;

    void resize(size_t bits);

    bool set(size_t i, std::memory_order memory_order)
    {
        UInt64 mask = 1ull << (i & 63);
        UInt64 x = a[i >> 6].fetch_or(mask, memory_order);
        return (x & mask) == 0;
    }
    bool unset(size_t i, std::memory_order memory_order)
    {
        UInt64 mask = 1ull << (i & 63);
        UInt64 x = a[i >> 6].fetch_and(~mask, memory_order);
        return (x & mask) != 0;
    }

    [[nodiscard]] bool test(size_t i, std::memory_order memory_order) const
    {
        return (a[i >> 6].load(memory_order) >> (i & 63)) & 1;
    }

    /// First set bit at or after `start`.
    [[nodiscard]] std::optional<size_t> findNext(size_t start) const;
    [[nodiscard]] std::optional<size_t> findFirst() const { return findNext(0); }
    /// First bit at or after `start` that is set here and not in `mask` (of the same size).
    [[nodiscard]] std::optional<size_t> findNextAndNot(const AtomicBitSet & mask, size_t start) const;
};

// I'd like to talk to the manager.
class ReadManager
{
public:
    Reader reader;

    /// To initialize ReadManager:
    ///  1. call manager.reader.prefetcher.init
    ///  2. call manager.reader.init
    ///  3. call manager.init
    /// (I'm trying this style because the usual pattern of passing-through lots of arguments through
    /// layers of constructors seems bad. This seems better but still not great, hopefully there's an
    /// even better way.)
    /// `other_row_groups_are_read_by_other_readers` means that the row groups not in `row_groups_to_read_`
    /// are read by other readers of the same query, so they are not counted as pruned by this one.
    /// If `defer_decoding`, nothing is decoded before the first `read`, see `deferTasks`.
    void init(
        FormatParserSharedResourcesPtr parser_shared_resources_,
        RowGroupSelection row_groups_to_read_,
        bool other_row_groups_are_read_by_other_readers = false,
        bool defer_decoding = false,
        InputFormatStreamMemoryPtr stream_memory_ = nullptr);

    ~ReadManager();

    /// Same handshake as the destructor, but keeps `reader` and its metadata intact. After this
    /// returns, no decode task runs anymore, so nothing can re-enter the prefetcher. Idempotent.
    /// Drain this before the prefetcher: decode tasks read ranges through it.
    void shutdownTasks();

    struct ReadResult
    {
        Chunk chunk;
        BlockMissingValues block_missing_values;
        size_t virtual_bytes_read = 0;
        /// The rows read to produce `chunk`, including the rows that `PREWHERE` filtered out, as `MergeTree` counts
        /// them (see `RowSubgroup::rows_pass_before_prewhere`). Also the rows of the row subgroups read since the
        /// previous chunk in which `PREWHERE` filtered out all the rows: such a row subgroup delivers no chunk.
        size_t virtual_rows_read = 0;
    };

    /// Not thread safe.
    /// At the end, returns no chunk, with the rows and bytes read after the last chunk.
    ReadResult read();

    void cancel() noexcept;

private:
    using RowGroup = Reader::RowGroup;
    using RowSubgroup = Reader::RowSubgroup;
    using ColumnChunk = Reader::ColumnChunk;
    using ColumnSubchunk = Reader::ColumnSubchunk;
    using PrimitiveColumnInfo = Reader::PrimitiveColumnInfo;
    using OutputColumnState = Reader::OutputColumnState;

    struct Task
    {
        ReadStage stage{};
        size_t step_idx = 0; /// 0 = main step, (>=1) = prewhere steps
        size_t row_group_idx{};
        size_t row_subgroup_idx = UINT64_MAX;
        size_t column_idx = UINT64_MAX;
        size_t cost_estimate_bytes = 0;
        /// For a task that forms a column served from the columns cache, see `addTasksToReadColumns`: the index
        /// of the column in the output block. Such a task has no `column_idx`.
        size_t cached_idx_in_output_block = UINT64_MAX;

        struct Comparator
        {
            bool operator()(const Task & x, const Task & y) const
            {
                return std::make_tuple(x.row_group_idx, x.row_subgroup_idx) > std::make_tuple(y.row_group_idx, y.row_subgroup_idx);
            }
        };
    };

    /// A stage schedules its tasks in two steps:
    ///  1. When a row group or row subgroup reaches the stage, `setTasksToSchedule` stores its tasks in
    ///     `row_group_tasks_to_schedule`. Nothing is prefetched or charged for them yet, except by `readAheadColumnData`.
    ///  2. `scheduleTasksIfNeeded` takes stored tasks in row group order while the stage is within its share of the
    ///     reader's limits (see `is_privileged_task` for the exception). It starts their prefetches, charges the
    ///     prefetched bytes (and the estimated output of `ColumnData`) to `memory_usage`, and queues the tasks in the
    ///     thread pool. Below the low watermark it does so even when all the stage's threads are busy.
    /// So with background reads (`Prefetcher::readsInBackground`), data is read ahead of decoding as far as the stage's
    /// memory share allows, instead of when a thread picks the task up. The shares are per stage, see `MemoryUsageDiff`.
    struct Stage
    {
        std::atomic<size_t> memory_usage {0};
        /// Tasks that are either in thread pool's queue or executing.
        std::atomic<size_t> batches_in_progress {0};

        double memory_target_fraction = 1;

        /// We take advantage of the fact that each <row group, stage> pair can have at most one group
        /// of tasks in flight at a time. E.g. we create tasks to read columns in subgroup n, then
        /// wait for all of them to complete, then create tasks to read columns in subgroup n+1, etc.
        /// So each pair <row group, stage> is a sequence of groups of tasks, and their scheduling
        /// doesn't need any mutexes.
        AtomicBitSet schedulable_row_groups;
        VectorWithMemoryTracking<VectorWithMemoryTracking<Task>> row_group_tasks_to_schedule;
    };

    FormatParserSharedResourcesPtr parser_shared_resources;

    std::shared_ptr<ShutdownHelper> shutdown = std::make_shared<ShutdownHelper>();

    std::array<Stage, size_t(ReadStage::Deallocated)> stages;
    /// First row group that hasn't reached Deallocated stage.
    std::atomic<size_t> first_incomplete_row_group {0};

    std::mutex delivery_mutex;
    std::priority_queue<Task, VectorWithMemoryTracking<Task>, Task::Comparator> delivery_queue TSA_GUARDED_BY(delivery_mutex);
    std::condition_variable delivery_cv;
    std::exception_ptr exception TSA_GUARDED_BY(delivery_mutex);
    RowGroupSelection row_groups_to_read;

    /// Used when `reader.row_groups_ordered_by_top_k`, see admitTopKRowGroups.
    struct TopKAdmission
    {
        size_t min_outstanding = 1;
        std::mutex mutex;
        size_t next_row_group TSA_GUARDED_BY(mutex) = 0;
        /// Admitted row groups that are not fully read yet.
        size_t outstanding TSA_GUARDED_BY(mutex) = 0;
        size_t admitted TSA_GUARDED_BY(mutex) = 0;
    };
    TopKAdmission top_k_admission;

    /// Whether readAheadColumnData starts ColumnData prefetches of schedulable row groups ahead of their decoding.
    bool column_data_read_ahead = false;
    /// Row groups a reader may keep in flight, decoding or read ahead, at least.
    size_t min_read_ahead_depth = 0;
    /// Held shared by ColumnData admission rounds and exclusively by readAheadColumnData, which never overlaps them.
    SharedMutex column_data_prefetch_mutex;
    /// Row groups whose current ColumnData prefetches were started by read-ahead and whose decoding
    /// was not scheduled yet. Modified with column_data_prefetch_mutex locked.
    AtomicBitSet column_data_read_ahead_row_groups;
    /// Depth slots held by each such row group; set by readAheadColumnData, zeroed by the admission round that unsets its bit.
    VectorWithMemoryTracking<size_t> column_data_read_ahead_run_slots;
    /// Slots held by all row groups.
    std::atomic<size_t> column_data_read_ahead_count {0};

    /// Shared with the reader of the other file of the same source. Null if the reader is not created by such a source.
    InputFormatStreamMemoryPtr stream_memory;

    /// Cleared by the first `read` with `column_data_prefetch_mutex` locked, unless an exception is stored.
    std::atomic<bool> decoding_deferred {false};
    bool first_row_group_read_ahead = false;
    /// Modified with `column_data_prefetch_mutex` locked.
    bool first_row_group_read_ahead_done = false;

    /// The rows and the estimated bytes of the row subgroups that were read but deliver no chunk, see
    /// `countReadWithoutChunk`. `read` adds them to the next chunk, or returns them at the end.
    std::atomic<size_t> rows_read_without_chunk {0};
    std::atomic<size_t> bytes_read_without_chunk {0};

    /// For a row subgroup that was read but delivers no chunk, because the filter steps up to `last_step` (the TopN
    /// filter, the row-level filter and `PREWHERE`) dropped all its rows: its rows count as read all the same, with
    /// the bytes of the columns these steps read. (Not for a row subgroup that TopN dynamic filtering skips at
    /// delivery.)
    void countReadWithoutChunk(const RowGroup & row_group, const RowSubgroup & row_subgroup, size_t last_step);

    void scheduleTask(Task task, bool is_first_in_group, MemoryUsageDiff & diff, VectorWithMemoryTracking<Task> & out_tasks);
    /// The estimated memory of the output of the primitive column `column_idx` in the row subgroup.
    MemoryUsageToken reserveOutputColumnMemory(size_t column_idx, const RowGroup & row_group, const RowSubgroup & row_subgroup, MemoryUsageDiff & diff);
    /// Charges an estimate of memory to the stage of `diff`, bounded by `Reader::memoryEstimateLimit`.
    MemoryUsageToken reserveEstimatedMemory(double estimate, MemoryUsageDiff & diff) const;
    void runTask(Task task, bool last_in_batch, MemoryUsageDiff & diff);
    /// A live reservation handle on the memory the dictionary-filter pruning path may still use: the
    /// reader's memory high watermark minus what the `Dictionary` stage already holds (the decoded
    /// dictionaries and value sets other row groups are holding right now, plus this batch's
    /// in-flight `diff`). Both the decoded dictionaries (`Reader::decodeDictionaryPage`) and the value
    /// sets built while evaluating a row-group filter (`Reader::hashDictionaryValues`) reserve through it,
    /// charging the shared stage counter directly, so the pruning memory stays within the watermark
    /// across all row groups pruning in parallel (see `PruningMemoryReservation` and
    /// `Reader::applyBloomAndDictionaryFilters`).
    PruningMemoryReservation pruningMemoryReservation(const MemoryUsageDiff & diff);
    void runBatchOfTasks(const VectorWithMemoryTracking<Task> & tasks) noexcept;
    void scheduleTasksIfNeeded(ReadStage stage_idx);
    /// Whether the tasks of the stage wait for the first `read`. For `ColumnData`, reads the first row group ahead instead.
    bool deferTasks(ReadStage stage_idx);
    void readAheadColumnData();
    /// Called with `column_data_prefetch_mutex` locked.
    void readAheadFirstRowGroup();
    void addMemoryUsage(size_t stage_idx, ssize_t bytes);
    /// With `stream_memory`, that of both readers of the source, which share one stream's budget.
    [[nodiscard]] size_t getColumnDataMemoryUsage() const;
    void addColumnDataPrefetches(const Task & task, VectorWithMemoryTracking<PrefetchHandle *> & out);
    void finishRowGroupStage(size_t row_group_idx, ReadStage stage, MemoryUsageDiff & diff);
    void finishRowSubgroupStage(size_t row_group_idx, size_t row_subgroup_idx, ReadStage stage, size_t step_idx, MemoryUsageDiff & diff);
    /// Free some memory ColumnChunk that's not needed after decoding is done in all row sugroups.
    /// Call sites should be careful to not call it from multiple threads in parallel.
    void clearColumnChunk(ColumnChunk & column, MemoryUsageDiff & diff);
    void clearRowSubgroup(RowSubgroup & row_subgroup, MemoryUsageDiff & diff);
    void setTasksToSchedule(size_t row_group_idx, ReadStage stage, VectorWithMemoryTracking<Task> add_tasks, MemoryUsageDiff & diff);
    void addTasksToReadColumns(size_t row_group_idx, size_t row_subgroup_idx, ReadStage stage, size_t step_idx, MemoryUsageDiff & diff);
    void advanceDeliveryPtrIfNeeded(size_t row_group_idx, MemoryUsageDiff & diff);
    void admitTopKRowGroups(MemoryUsageDiff & diff);
    /// Drops the task's row subgroup if the top-K threshold now excludes its row group.
    void skipIfExcludedByTopK(const Task & task);
    /// Called when the row group is fully read or skipped; no-op if it wasn't admitted by admitTopKRowGroups.
    void releaseTopKAdmission(size_t row_group_idx, MemoryUsageDiff & diff);
    void flushMemoryUsageDiff(MemoryUsageDiff && diff);
    std::string collectDeadlockDiagnostics();
};

}
