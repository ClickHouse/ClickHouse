#pragma once
#include <Storages/MergeTree/MergeTreeReadPoolBase.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/RequestResponse.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <mutex>


namespace DB
{

/** Provides read tasks for MergeTreeThreadSelectAlgorithm in fine-grained batches, allowing for more
 *  uniform distribution of work amongst multiple threads. All parts and their ranges are divided into `threads`
 *  workloads with at most `sum_marks / threads` marks. Then, threads are performing reads from these workloads
 *  in "sequential" manner, requesting work in small batches. As soon as some thread has exhausted
 *  it's workload, it either is signaled that no more work is available (`do_not_steal_tasks == false`) or
 *  continues taking small batches from other threads' workloads (`do_not_steal_tasks == true`).
 */
class MergeTreeReadPool : public MergeTreeReadPoolBase
{
public:
    struct BackoffSettings;

    MergeTreeReadPool(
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
        RuntimeDataflowStatisticsCacheUpdaterPtr updater_);

    ~MergeTreeReadPool() override = default;

    String getName() const override { return "ReadPool"; }
    bool preservesOrderOfRanges() const override { return false; }
    MergeTreeReadTaskPtr getTask(size_t task_idx, MergeTreeReadTask * previous_task) override;

    /// Whether the read has no limit that makes eager setup costly and no index or lazy materialization filter in front
    /// of its readers, so that its shares may be cut by bytes, see `fillPerThreadInfo`. Must be called before `getTask`.
    void allowSharesByBytes(bool value) { shares_by_bytes_allowed = value; }

    /** Each worker could call this method and pass information about read performance.
      * If read performance is too low, pool could decide to lower number of threads: do not assign more tasks to several threads.
      * This allows to overcome excessive load to disk subsystem, when reads are not from page cache.
      */
    void profileFeedback(ReadBufferFromFileBase::ProfileInfo info) override;

    /** Pull could dynamically lower (backoff) number of threads, if read operation are too slow.
      * Settings for that backoff.
      */
    struct BackoffSettings
    {
        /// Pay attention only to reads, that took at least this amount of time. If set to 0 - means backoff is disabled.
        size_t min_read_latency_ms = 1000;
        /// Count events, when read throughput is less than specified bytes per second.
        size_t max_throughput = 1048576;
        /// Do not pay attention to event, if not enough time passed since previous event.
        size_t min_interval_between_events_ms = 1000;
        /// Number of events to do backoff - to lower number of threads in pool.
        size_t min_events = 2;
        /// Try keeping the minimal number of threads in pool.
        size_t min_concurrency = 1;

        /// Constants above is just an example.
        explicit BackoffSettings(const Settings & settings);

        BackoffSettings() : min_read_latency_ms(0) {}
    };

private:
    void fillPerThreadInfo(size_t threads, size_t sum_marks);

    /// Per part, the number of granules in a stripe of the columns cache, or 0 when the part is
    /// not read through the cache. The ranges are cut at the ends of stripes, see `ColumnsCacheStripes`.
    std::vector<size_t> columns_cache_stripe_marks;

    mutable std::mutex mutex;

    /// State to track numbers of slow reads.
    struct BackoffState
    {
        size_t current_threads;
        Stopwatch time_since_prev_event {CLOCK_MONOTONIC_COARSE};
        size_t num_events = 0;

        explicit BackoffState(size_t threads) : current_threads(threads) {}
    };

    RuntimeDataflowStatisticsCacheUpdaterPtr updater;

    const BackoffSettings backoff_settings;
    BackoffState backoff_state TSA_GUARDED_BY(mutex);

    struct ThreadTask
    {
        struct PartIndexAndRange
        {
            size_t part_idx{};
            MarkRanges ranges;
        };

        std::vector<PartIndexAndRange> parts_and_ranges;
        std::vector<size_t> sum_marks_in_parts;
    };

    std::vector<ThreadTask> threads_tasks TSA_GUARDED_BY(mutex);
    std::set<size_t> remaining_thread_tasks TSA_GUARDED_BY(mutex);
    /// The marks of all threads that no task has taken yet.
    size_t remaining_marks TSA_GUARDED_BY(mutex) = 0;

    /// Set once the shares of the threads are cut, see `fillPerThreadInfo`.
    std::once_flag shares_cut;
    bool shares_by_bytes_allowed = false;

    /// Returns the size of the tasks that are cut now from a part whose task size is `min_marks_per_task`:
    /// that size, or `PoolSettings::min_marks_per_task_at_read_end`, if it is set, once at most one task per
    /// thread is left in the pool. A thread that has read its share takes tasks from the shares of other
    /// threads, so at the end of the read the threads that still read their last tasks work alone, and
    /// smaller last tasks let all threads finish together. One task per thread is about what the other
    /// threads read while a thread reads one task, so a task of the larger size, which is cut before that
    /// point, ends while the pool still has marks. The marks are counted over the whole pool and not per
    /// share, because shares are read at different speeds, so the marks left at the end of the read belong to
    /// the slowest shares. The rest of the read keeps the larger tasks, because every task has a fixed cost
    /// and ends in a short block.
    /// For example, 64 threads with tasks of 24 marks get tasks of 8 marks once 1,536 marks are left.
    size_t adjustTaskSizeToReadEnd(size_t min_marks_per_task) const TSA_REQUIRES(mutex);

    /// Cuts the next portion of marks to read from the per-thread queues (possibly stealing from
    /// another thread's queue when the own one is exhausted). Returns false if there is no more work.
    /// Outputs the queue and the intended task size so that the caller can continue cutting from
    /// the same part with cutMoreRangesToRead when the ranges refiner drops a part of the cut.
    bool cutRangesToRead(size_t task_idx, size_t & part_idx, size_t & thread_idx, size_t & need_marks, MarkRanges & ranges_to_get_from_part);

    /// Cuts up to need_marks more marks of the same part, or returns false if the part
    /// is not on top of the given thread's queue anymore.
    bool cutMoreRangesToRead(size_t thread_idx, size_t part_idx, size_t need_marks, MarkRanges & ranges_to_get_from_part);

    void cutFromThreadTask(ThreadTask & thread_tasks, size_t thread_idx, size_t need_marks, MarkRanges & ranges_to_get_from_part) TSA_REQUIRES(mutex);

    LoggerPtr log = getLogger("MergeTreeReadPool");
};

}
