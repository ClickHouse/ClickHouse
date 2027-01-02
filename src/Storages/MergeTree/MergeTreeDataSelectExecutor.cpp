#include <algorithm>
#include <condition_variable>
#include <exception>
#include <mutex>
#include <optional>
#include <ranges>
#include <DataTypes/DataTypeString.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadGroupSwitcher.h>
#include <unordered_set>
#include <boost/functional/hash.hpp>
#include <boost/rational.hpp> /// For calculations related to sampling coefficients.

#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeIndexReader.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeIndexMinMax.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/GenericExclusionSearch.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/MergeTree/StorageFromMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeSelectProcessor.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Storages/MergeTree/StreamFromMergeTree.h>
#include <Storages/Statistics/StatisticsPartPruner.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSampleRatio.h>
#include <Parsers/IAST.h>
#include <Parsers/IASTHash.h>
#include <Interpreters/parseIdentifiersOrStringLiteralsWithSettings.h>
#include <Interpreters/ExpressionActions.h>
#include <Planner/AnalyzeExpression.h>
#include <Interpreters/InterpreterSelectQuery.h>
#if CLICKHOUSE_CLOUD
#include <Access/ContextAccess.h>
#include <Access/EnabledMaskingPolicies.h>
#endif
#include <Interpreters/Context.h>
#include <Interpreters/MaterializedColumnDependencies.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/WhatIf/HypotheticalObjectStore.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Cache/QueryConditionCacheBounds.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/Transforms/AggregatingTransform.h>

#include <Columns/ColumnConst.h>
#include <Columns/FilterDescription.h>
#include <Common/SipHash.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/LoggingFormatStringHelpers.h>
#include <Common/CurrentMetrics.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/quoteString.h>
#include <Common/FailPoint.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/ThreadPool.h>
#include <Common/UniqueLock.h>
#include <Interpreters/allocateCPUSlots.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/scope_guard_safe.h>
#include <base/sleep.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/iota.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeIndexVectorSimilarity.h>
#include <Storages/MergeTree/ConditionTemplate.h>


namespace CurrentMetrics
{
    extern const Metric MergeTreeDataSelectExecutorThreads;
    extern const Metric MergeTreeDataSelectExecutorThreadsActive;
    extern const Metric MergeTreeDataSelectExecutorThreadsScheduled;
    extern const Metric FilteringMarksWithPrimaryKey;
    extern const Metric FilteringMarksWithSecondaryKeys;
}

namespace ProfileEvents
{
extern const Event FilteringMarksWithPrimaryKeyProcessedMarks;
extern const Event FilteringMarksWithPrimaryKeyMicroseconds;
extern const Event FilteringMarksWithSecondaryKeysMicroseconds;
extern const Event GranulesDroppedByPrimaryKey;
extern const Event GranulesDroppedBySkipIndexes;
extern const Event IndexBinarySearchAlgorithm;
extern const Event IndexGenericExclusionSearchAlgorithm;
extern const Event IndexGenericExclusionSearchStepLimitReached;
extern const Event TextIndexGenericExclusionSearchAlgorithm;
extern const Event TextIndexGenericExclusionSearchStepLimitReached;
extern const Event FilterPartsByVirtualColumnsMicroseconds;
extern const Event IndexBulkFilteringEvaluatedGranules;
extern const Event IndexBulkFilteringBatches;
extern const Event QueryConditionCacheHits;
extern const Event QueryConditionCacheMisses;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool per_part_index_stats;
    extern const SettingsBool apply_deleted_mask;
    extern const SettingsString force_data_skipping_indexes;
    extern const SettingsBool force_index_by_date;
    extern const SettingsUInt64 max_rows_to_read;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsUInt64 max_threads_for_indexes;
    extern const SettingsNonZeroUInt64 max_parallel_replicas;
    extern const SettingsUInt64 merge_tree_coarse_index_granularity;
    extern const SettingsUInt64 merge_tree_generic_exclusion_search_max_steps;
    extern const SettingsUInt64 merge_tree_min_bytes_for_seek;
    extern const SettingsUInt64 merge_tree_min_rows_for_seek;
    extern const SettingsBool use_lightweight_primary_key_index_analysis;
    extern const SettingsUInt64 parallel_replica_offset;
    extern const SettingsUInt64 parallel_replicas_count;
    extern const SettingsParallelReplicasMode parallel_replicas_mode;
    extern const SettingsOverflowMode read_overflow_mode;
    extern const SettingsBool use_skip_indexes_for_disjunctions;
    extern const SettingsUInt64 use_skip_indexes_for_disjunctions_max_rpn_elements;
    extern const SettingsBool distributed_index_analysis;
    extern const SettingsBool use_query_condition_cache;
    extern const SettingsBool use_query_condition_cache_for_top_k;
    extern const SettingsBool use_query_condition_cache_for_changing_bounds;
    extern const SettingsBool use_primary_key;
    extern const SettingsBool secondary_indexes_enable_bulk_filtering;
    extern const SettingsBool vector_search_with_rescoring;
    extern const SettingsBool use_skip_indexes_for_top_k;
    extern const SettingsBool use_statistics_for_part_pruning;
    extern const SettingsUInt64 min_marks_per_part_to_load_statistics;
    extern const SettingsBool use_partition_minmax_for_primary_key_pruning;
    extern const SettingsUInt64 max_rows_to_read_leaf;
    extern const SettingsOverflowMode read_overflow_mode_leaf;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsBool use_concurrency_control_for_indexes;
}

namespace FailPoints
{
    extern const char slowdown_index_analysis_per_part[];
    extern const char pause_before_primary_key_exclusion_search[];
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INDEX_NOT_USED;
    extern const int ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER;
    extern const int ILLEGAL_COLUMN;
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int CANNOT_PARSE_TEXT;
    extern const int TOO_MANY_ROWS;
    extern const int INCORRECT_DATA;
    extern const int SAMPLING_NOT_SUPPORTED;
    extern const int ILLEGAL_STREAM;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// The CPU slot that the current thread runs on. It is created and destroyed on that thread:
/// a CPU lease charges the workload with the CPU time that the thread has spent in between.
/// While the thread waits for a read (e.g. from object storage), `CPULeaseParkGuard` gives the slot to other threads.
struct CPUSlotHolder : boost::noncopyable
{
    CPUSlotHolder(AcquiredSlotPtr slot_, bool preemptible)
        : slot(std::move(slot_))
        , previous_lease(getCurrentCPUSlot())
    {
        if (auto * lease = dynamic_cast<ISlotLease *>(slot.get()))
        {
            lease->startConsumption();
            setCurrentCPUSlot(lease);
            if (preemptible)
                renewable_lease = lease;
        }
    }

    ~CPUSlotHolder() { setCurrentCPUSlot(previous_lease); }

    /// Reports the CPU time spent to the workload scheduler, which can preempt the thread in return.
    /// Returns false if it did: the slot is lost, and the thread has to stop.
    bool renew()
    {
        if (!renewable_lease)
            return true;

        /// Once a millisecond at most, like `PipelineExecutor`: `ISlotLease::renew` makes a system call.
        const UInt64 now_ns = clock_gettime_ns();
        if (now_ns - last_renew_ns < 1'000'000)
            return true;
        last_renew_ns = now_ns;
        return renewable_lease->renew();
    }

    AcquiredSlotPtr slot;
    ISlotLease * previous_lease;
    ISlotLease * renewable_lease = nullptr;
    UInt64 last_renew_ns = 0;
};

/// Calls `process_part(part_index)` for the parts [0, num_parts), until one of the calls returns false or throws.
/// The parts are taken in order by the calling thread and by up to `num_threads - 1` threads of a pool.
///
/// With `use_concurrency_control` every thread that takes parts runs on a CPU slot (see `allocateCPUSlots`), but none waits for one:
/// - The calling thread always runs: it gets a slot at once and never renews it. Otherwise it could wait forever for
///   the slot that it holds itself as a thread of `PipelineExecutor` (`mergeTreeAnalyzeIndexes`), and `KILL QUERY`
///   does not interrupt such a wait. In return, the workload is not charged with its CPU time.
/// - A pool thread is started for each slot granted along the way, and stops once it is preempted.
template <typename ProcessPart>
void processPartsInParallel(size_t num_parts, size_t num_threads, bool use_concurrency_control, const ProcessPart & process_part)
{
    if (num_threads <= 1)
    {
        for (size_t part_index = 0; part_index < num_parts; ++part_index)
        {
            if (!process_part(part_index))
                return;
        }
        return;
    }

    SlotAllocationPtr cpu_slots = use_concurrency_control
        ? allocateCPUSlots(num_threads, /*lazy_allocation=*/ false, /*blocking=*/ false)
        : std::make_shared<GrantedAllocation>(num_threads);

    AcquiredSlotPtr calling_thread_slot = cpu_slots->acquire();
    /// The workload scheduler grants even free slots asynchronously and without a notification. Only its slots are leases.
    const bool wait_for_slots = dynamic_cast<ISlotLease *>(calling_thread_slot.get()) != nullptr;

    std::atomic<size_t> next_part_index = 0;
    std::atomic<bool> stopped = false;

    auto has_parts = [&]
    {
        return next_part_index.load(std::memory_order_relaxed) < num_parts && !stopped.load(std::memory_order_relaxed);
    };

    /// Returns false if no part is left or the processing is stopped.
    auto process_next_part = [&]
    {
        if (stopped.load(std::memory_order_relaxed))
            return false;

        const size_t part_index = next_part_index.fetch_add(1, std::memory_order_relaxed);
        if (part_index >= num_parts)
            return false;

        try
        {
            if (!process_part(part_index))
                stopped.store(true, std::memory_order_relaxed);
        }
        catch (...)
        {
            stopped.store(true, std::memory_order_relaxed);
            throw;
        }
        return true;
    };

    /// The waiting thread is not joined: it may use the variables of this function only under `mutex`, while not `finished`.
    struct SlotWaiter
    {
        std::mutex mutex;
        std::condition_variable finished_cv;
        bool finished TSA_GUARDED_BY(mutex) = false;
    };
    auto waiter = makeServerOwned<SlotWaiter>();
    std::exception_ptr waiter_exception;
    const ThreadGroupPtr thread_group = getCurrentThreadGroup();
    const auto component_name = Coordination::getCurrentComponent();

    /// Declared after everything its jobs use: its destructor joins them.
    ThreadPool pool(
        CurrentMetrics::MergeTreeDataSelectExecutorThreads,
        CurrentMetrics::MergeTreeDataSelectExecutorThreadsActive,
        CurrentMetrics::MergeTreeDataSelectExecutorThreadsScheduled,
        num_threads - 1);

    /// If the calling thread throws, stop the jobs before the pool joins them.
    SCOPE_EXIT({ stopped.store(true, std::memory_order_relaxed); });

    auto start_thread = [&](AcquiredSlotPtr granted_slot)
    {
        pool.scheduleOrThrowOnError(
            attachedJob(ThreadName::MERGETREE_INDEX, [&process_next_part, slot = std::move(granted_slot), component_name] mutable
            {
                /// ThreadGroupSwitcher does not carry the Keeper component, so propagate it
                /// explicitly: index analysis may read from a Keeper-backed disk.
                auto local_component_guard = Coordination::setCurrentComponent(component_name);
                CPUSlotHolder slot_holder(std::move(slot), /*preemptible=*/ true);
                while (process_next_part() && slot_holder.renew())
                    ;
            }));
    };

    /// Starts a thread for each granted slot, but only while parts are left: a thread that finds no part
    /// releases its slot, which is granted here again, and so on without an end.
    /// Needs `waiter->mutex`: only one of two concurrent `schedule` calls gets the exception of a job that stopped the pool.
    auto start_threads = [&]
    {
        while (has_parts())
        {
            auto granted_slot = cpu_slots->tryAcquire();
            if (!granted_slot)
                break;
            start_thread(std::move(granted_slot));
        }
    };

    auto wait_for_slots_and_start_threads = [&, waiter]
    {
        /// An overloaded server has such a thread for every query, so it looks less often while no slot is granted.
        std::chrono::milliseconds pause{1};
        UniqueLock lock(waiter->mutex);
        while (!waiter->finished && has_parts())
        {
            try
            {
                if (auto granted_slot = cpu_slots->tryAcquire())
                {
                    pause = std::chrono::milliseconds(1);
                    ThreadGroupSwitcher switcher(thread_group, ThreadName::MERGETREE_INDEX);
                    start_thread(std::move(granted_slot));
                    start_threads();
                }
            }
            catch (...)
            {
                waiter_exception = std::current_exception();
                stopped.store(true, std::memory_order_relaxed);
                return;
            }
            waiter->finished_cv.wait_for(lock.getUnderlyingLock(), pause);
            pause = std::min(pause * 2, std::chrono::milliseconds(8));
        }
    };

    {
        /// Main thread cannot be preemptible, since we need at least one thread which will do the job and check for cancellation
        CPUSlotHolder slot_holder(std::move(calling_thread_slot), /*preemptible=*/ false);

        SCOPE_EXIT({
            {
                std::lock_guard lock(waiter->mutex);
                waiter->finished = true;
            }
            waiter->finished_cv.notify_one();
        });

        if (wait_for_slots)
        {
            /// The thread frees its job when it is not attached to the query.
            ServerOwnedMemoryScope server_owned;
            ThreadFromGlobalPool(NamedJob{ThreadName::MERGETREE_INDEX, wait_for_slots_and_start_threads}).detach();
        }

        /// Slots are granted at any time, also after a pool thread has been preempted, so check for them before every part.
        do
        {
            std::lock_guard lock(waiter->mutex);
            start_threads();
        } while (process_next_part());
    }

    if (waiter_exception)
        std::rethrow_exception(waiter_exception);
    pool.wait();
}

}


MergeTreeDataSelectExecutor::MergeTreeDataSelectExecutor(const MergeTreeData & data_, ProjectionDescriptionRawPtr projection)
    : data(data_)
    , data_settings(data.getSettings(projection ? &projection->settings_changes : nullptr))
    , log(getLogger(data.getLogName() + " (SelectExecutor)"))
{
    /// TODO(unique-key): support reading via projections.
    if (projection && data.hasUniqueKey())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "UNIQUE KEY tables do not support reading via projections");
}

std::vector<std::optional<size_t>> MergeTreeDataSelectExecutor::buildPrimaryKeyToMinMaxSlotMapping(
    const StorageMetadataPtr & metadata_snapshot, const MergeTreeSettingsPtr & data_settings)
{
    const auto & primary_key = metadata_snapshot->getPrimaryKey();
    const auto minmax_names = MergeTreeData::getMinMaxColumns(
        *metadata_snapshot, data_settings, MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY).getNames();

    std::vector<std::optional<size_t>> mapping(primary_key.column_names.size());
    for (size_t i = 0; i < primary_key.column_names.size(); ++i)
    {
        /// `forAnyHyperrectangle` uses these bounds as the column universe, so a bound that can hide a
        /// NaN is not usable here: `containsRange` would be true where the NaN falsifies it. Such a
        /// column falls back to the whole universe.
        if (i < primary_key.data_types.size() && KeyCondition::typeMayHideNaN(primary_key.data_types[i]))
            continue;

        auto it = std::find(minmax_names.begin(), minmax_names.end(), primary_key.column_names[i]);
        if (it != minmax_names.end())
            mapping[i] = static_cast<size_t>(it - minmax_names.begin());
    }
    return mapping;
}

size_t MergeTreeDataSelectExecutor::getApproximateTotalRowsToRead(
    const RangesInDataParts & parts,
    const StorageMetadataPtr & metadata_snapshot,
    const KeyCondition & key_condition,
    const Settings & settings,
    LoggerPtr log,
    QueryStatus * query_status)
{
    size_t rows_count = 0;

    /// We will find out how many rows we would have read without sampling.
    LOG_DEBUG(log, "Preliminary index scan with condition: {}", key_condition.toString());

    std::vector<std::optional<size_t>> pk_to_minmax_slot;
    if (settings[Setting::use_partition_minmax_for_primary_key_pruning] && !parts.empty())
        pk_to_minmax_slot = buildPrimaryKeyToMinMaxSlotMapping(metadata_snapshot, parts.front().data_part->storage.getSettings());
    const auto * pk_to_minmax_slot_ptr = pk_to_minmax_slot.empty() ? nullptr : &pk_to_minmax_slot;

    for (const auto & part : parts)
    {
        MarkRanges part_ranges = markRangesFromPKRange(
            part, metadata_snapshot, key_condition, nullptr, nullptr, /*exact_ranges=*/nullptr, pk_to_minmax_slot_ptr, settings, log,
            /*stop_at_first_match=*/false, query_status);
        for (const auto & range : part_ranges)
            rows_count += part.data_part->index_granularity->getRowsCountInRange(range);
    }

    return rows_count;
}


size_t MergeTreeDataSelectExecutor::getMinMarksToLoadStatistics(size_t min_marks_per_part, size_t parts_to_load_statistics)
{
    if (parts_to_load_statistics && min_marks_per_part > std::numeric_limits<size_t>::max() / parts_to_load_statistics)
        return std::numeric_limits<size_t>::max();
    return min_marks_per_part * parts_to_load_statistics;
}


bool MergeTreeDataSelectExecutor::hasFewerMarksToReadThan(
    const RangesInDataParts & parts,
    const StorageMetadataPtr & metadata_snapshot,
    const ConditionTemplate<KeyCondition>::Ptr & key_condition,
    size_t limit,
    const Settings & settings,
    LoggerPtr log,
    PrimaryKeyProbeCache * probe_cache)
{
    if (limit == 0)
        return false;

    if (parts.getMarksCountAllParts() < limit)
        return true;

    if (!metadata_snapshot->hasPrimaryKey() || !key_condition || key_condition->generateUnsubstituted().alwaysUnknownOrTrue())
        return false;

    const size_t key_condition_transformations = probe_cache ? key_condition->getNumTransformations() : 0;

    std::vector<std::optional<size_t>> pk_to_minmax_slot;
    if (settings[Setting::use_partition_minmax_for_primary_key_pruning] && !parts.empty())
        pk_to_minmax_slot = buildPrimaryKeyToMinMaxSlotMapping(metadata_snapshot, parts.front().data_part->storage.getSettings());
    const auto * pk_to_minmax_slot_ptr = pk_to_minmax_slot.empty() ? nullptr : &pk_to_minmax_slot;

    /// Bound the analysis of each part by a small number of steps of the generic exclusion search. The ranges
    /// left unanalyzed are accepted as a whole, so the number of marks is an upper bound, and an inconclusive
    /// probe chooses to use statistics, which is what the read did before this check existed.
    static constexpr UInt64 max_steps_per_part = 256;
    Settings probe_settings = settings;
    const UInt64 user_max_steps = settings[Setting::merge_tree_generic_exclusion_search_max_steps];
    probe_settings[Setting::merge_tree_generic_exclusion_search_max_steps]
        = user_max_steps ? std::min(user_max_steps, max_steps_per_part) : max_steps_per_part;

    auto probe_part = [&](const RangesInDataPart & part) -> size_t
    {
        std::optional<size_t> part_marks;
        String cache_key;
        if (probe_cache)
        {
            cache_key = SkipIndexOrderCache::makeKey(*part.data_part);
            std::lock_guard lock(probe_cache->mutex);
            auto it = probe_cache->marks.find(cache_key);
            if (it != probe_cache->marks.end() && it->second.key_condition_transformations == key_condition_transformations
                && std::ranges::equal(it->second.ranges, part.ranges))
                part_marks = it->second.marks;
        }

        if (!part_marks)
        {
            part_marks = markRangesFromPKRange(
                part, metadata_snapshot, key_condition->generateForPart(part.data_part), nullptr, nullptr,
                /*exact_ranges=*/nullptr, pk_to_minmax_slot_ptr, probe_settings, log).getNumberOfMarks();

            if (probe_cache)
            {
                std::lock_guard lock(probe_cache->mutex);
                probe_cache->marks.insert_or_assign(
                    cache_key, PrimaryKeyProbeCache::Entry{part.ranges, key_condition_transformations, *part_marks});
            }
        }

        return *part_marks;
    };

    size_t num_threads = std::min<size_t>(parts.size(), settings[Setting::max_threads]);
    if (settings[Setting::max_threads_for_indexes])
        num_threads = std::min<size_t>(num_threads, settings[Setting::max_threads_for_indexes]);
    num_threads = std::max<size_t>(num_threads, 1);

    /// Loading the index dominates the analysis of a part, so other threads only help if there are indexes to load.
    if (num_threads > 1 && std::ranges::count_if(parts, [](const auto & part) { return !part.data_part->isIndexInMemory(); }) <= 1)
        num_threads = 1;
    else
        LOG_TRACE(log, "Analyzing the primary key of parts in up to {} threads to decide whether to load statistics", num_threads);

    /// Stop as soon as the limit is reached, so a large read costs the analysis of a few parts only.
    /// The parts are taken in order, so the analyzed parts are a prefix of `parts`, which has at least `limit` marks
    /// or an exception if the analysis has stopped early: the decision and the exception are those of the serial analysis.
    std::vector<size_t> part_marks(parts.size());
    std::vector<std::exception_ptr> part_exceptions(parts.size());
    std::atomic<size_t> marks_analyzed = 0;
    processPartsInParallel(parts.size(), num_threads, settings[Setting::use_concurrency_control] && settings[Setting::use_concurrency_control_for_indexes], [&](size_t part_index)
    {
        try
        {
            part_marks[part_index] = probe_part(parts[part_index]);
        }
        catch (...)
        {
            part_exceptions[part_index] = std::current_exception();
            return false;
        }
        return marks_analyzed.fetch_add(part_marks[part_index], std::memory_order_relaxed) + part_marks[part_index] < limit;
    });

    size_t marks = 0;
    for (size_t part_index = 0; part_index < parts.size(); ++part_index)
    {
        if (part_exceptions[part_index])
            std::rethrow_exception(part_exceptions[part_index]);

        marks += part_marks[part_index];
        if (marks >= limit)
            return false;
    }

    return true;
}


using RelativeSize = boost::rational<ASTSampleRatio::BigNum>;

static std::string toString(const RelativeSize & x)
{
    return ASTSampleRatio::toString(x.numerator()) + "/" + ASTSampleRatio::toString(x.denominator());
}

/// Converts sample size to an approximate number of rows (ex. `SAMPLE 1000000`) to relative value (ex. `SAMPLE 0.1`).
static RelativeSize convertAbsoluteSampleSizeToRelative(const ASTSampleRatio::Rational & ratio, size_t approx_total_rows)
{
    if (approx_total_rows == 0)
        return 1;

    auto absolute_sample_size = ratio.numerator / ratio.denominator;
    return std::min(RelativeSize(1), RelativeSize(absolute_sample_size) / RelativeSize(approx_total_rows));
}

QueryPlanPtr MergeTreeDataSelectExecutor::read(
    const Names & column_names_to_return,
    const StorageSnapshotPtr & storage_snapshot,
    const SelectQueryInfo & query_info,
    ContextPtr context,
    const UInt64 max_block_size,
    const size_t num_streams,
    PartitionIdToMaxBlockPtr max_block_numbers_to_read,
    bool enable_parallel_reading) const
{
    if (query_info.isStream())
    {
        if (enable_parallel_reading)
            throw Exception(ErrorCodes::ILLEGAL_STREAM,
                "STREAM is not supported with parallel replicas");

        auto plan = std::make_unique<QueryPlan>();
        plan->addStep(std::make_unique<StreamFromMergeTree>(data, column_names_to_return, query_info, storage_snapshot, context, max_block_size, num_streams));
        return plan;
    }

    const auto & snapshot_data = assert_cast<const MergeTreeData::SnapshotData &>(*storage_snapshot->data);

    auto step = readFromParts(
        snapshot_data.parts,
        snapshot_data.mutations_snapshot,
        column_names_to_return,
        storage_snapshot,
        query_info,
        context,
        max_block_size,
        num_streams,
        max_block_numbers_to_read,
        /*merge_tree_select_result_ptr=*/ nullptr,
        enable_parallel_reading);

    auto plan = std::make_unique<QueryPlan>();
    if (step)
        plan->addStep(std::move(step));
    return plan;
}

MergeTreeDataSelectSamplingData MergeTreeDataSelectExecutor::getSampling(
    const SelectQueryInfo & select_query_info,
    const RangesInDataParts & parts,
    ConditionTemplate<KeyCondition>::Ptr & key_condition,
    const MergeTreeData & data,
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr context,
    LoggerPtr log)
{
    const Settings & settings = context->getSettingsRef();
    /// Sampling.
    MergeTreeDataSelectSamplingData sampling;

    RelativeSize relative_sample_size = 0;
    RelativeSize relative_sample_offset = 0;

    std::optional<ASTSampleRatio::Rational> sample_size_ratio = select_query_info.getSampleSizeRatio();
    std::optional<ASTSampleRatio::Rational> sample_offset_ratio = select_query_info.getSampleOffsetRatio();

    if (sample_size_ratio)
    {
        relative_sample_size.assign(sample_size_ratio->numerator, sample_size_ratio->denominator);

        if (relative_sample_size < 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Negative sample size");

        relative_sample_offset = 0;
        if (sample_offset_ratio)
            relative_sample_offset.assign(sample_offset_ratio->numerator, sample_offset_ratio->denominator);

        if (relative_sample_offset < 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Negative sample offset");

        /// Convert absolute value of the sampling (in form `SAMPLE 1000000` - how many rows to
        /// read) into the relative `SAMPLE 0.1` (how much data to read).
        size_t approx_total_rows = 0;
        if (relative_sample_size > 1 || relative_sample_offset > 1)
            approx_total_rows = getApproximateTotalRowsToRead(
                parts, metadata_snapshot, key_condition->generateUnsubstituted(), settings, log, context->getProcessListElementSafe().get());

        if (relative_sample_size > 1)
        {
            relative_sample_size = convertAbsoluteSampleSizeToRelative(*sample_size_ratio, approx_total_rows);
            LOG_DEBUG(log, "Selected relative sample size: {}", toString(relative_sample_size));
        }

        /// SAMPLE 1 is the same as the absence of SAMPLE.
        if (relative_sample_size == RelativeSize(1))
            relative_sample_size = 0;

        if (relative_sample_offset > 0 && RelativeSize(0) == relative_sample_size)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Sampling offset is incorrect because no sampling");

        if (relative_sample_offset > 1)
        {
            relative_sample_offset = convertAbsoluteSampleSizeToRelative(*sample_offset_ratio, approx_total_rows);
            LOG_DEBUG(log, "Selected relative sample offset: {}", toString(relative_sample_offset));
        }
    }

    /** Which range of sampling key values do I need to read?
        * First, in the whole range ("universe") we select the interval
        *  of relative `relative_sample_size` size, offset from the beginning by `relative_sample_offset`.
        *
        * Example: SAMPLE 0.4 OFFSET 0.3
        *
        * [------********------]
        *        ^ - offset
        *        <------> - size
        *
        * If the interval passes through the end of the universe, then cut its right side.
        *
        * Example: SAMPLE 0.4 OFFSET 0.8
        *
        * [----------------****]
        *                  ^ - offset
        *                  <------> - size
        *
        * Next, if the `parallel_replicas_count`, `parallel_replica_offset` settings are set,
        *  then it is necessary to break the received interval into pieces of the number `parallel_replicas_count`,
        *  and select a piece with the number `parallel_replica_offset` (from zero).
        *
        * Example: SAMPLE 0.4 OFFSET 0.3, parallel_replicas_count = 2, parallel_replica_offset = 1
        *
        * [----------****------]
        *        ^ - offset
        *        <------> - size
        *        <--><--> - pieces for different `parallel_replica_offset`, select the second one.
        *
        * It is very important that the intervals for different `parallel_replica_offset` cover the entire range without gaps and overlaps.
        * It is also important that the entire universe can be covered using SAMPLE 0.1 OFFSET 0, ... OFFSET 0.9 and similar decimals.
        */

    const bool can_use_sampling_key_parallel_replicas =
        context->isParallelReplicasEnabled()
        && settings[Setting::max_parallel_replicas] > 1
        && settings[Setting::parallel_replicas_mode] == ParallelReplicasMode::SAMPLING_KEY;

    /// Parallel replicas has been requested but there is no way to sample data.
    /// Select all data from first replica and no data from other replicas.
    if (can_use_sampling_key_parallel_replicas && settings[Setting::parallel_replicas_count] > 1
        && !data.supportsSampling() && settings[Setting::parallel_replica_offset] > 0)
    {
        LOG_DEBUG(
            log,
            "Will use no data on this replica because parallel replicas processing has been requested"
            " (the setting 'max_parallel_replicas') but the table does not support sampling and this replica is not the first.");
        sampling.read_nothing = true;
        return sampling;
    }

    sampling.use_sampling = relative_sample_size > 0 || (can_use_sampling_key_parallel_replicas && settings[Setting::parallel_replicas_count] > 1 && data.supportsSampling());
    bool no_data = false; /// There is nothing left after sampling.

    if (sampling.use_sampling)
    {
        if (relative_sample_size != RelativeSize(0))
            sampling.used_sample_factor = 1.0 / boost::rational_cast<Float64>(relative_sample_size);

        RelativeSize size_of_universum = 0;
        const auto & sampling_key = metadata_snapshot->getSamplingKey();

        if (!metadata_snapshot->hasSamplingKey())
            throw Exception(ErrorCodes::SAMPLING_NOT_SUPPORTED,
                "Sampling is not supported: the table does not have a sampling key");

        DataTypePtr sampling_column_type = sampling_key.data_types.at(0);

        if (sampling_key.data_types.size() == 1)
        {
            if (typeid_cast<const DataTypeUInt64 *>(sampling_column_type.get()))
                size_of_universum = RelativeSize(std::numeric_limits<UInt64>::max()) + RelativeSize(1);
            else if (typeid_cast<const DataTypeUInt32 *>(sampling_column_type.get()))
                size_of_universum = RelativeSize(std::numeric_limits<UInt32>::max()) + RelativeSize(1);
            else if (typeid_cast<const DataTypeUInt16 *>(sampling_column_type.get()))
                size_of_universum = RelativeSize(std::numeric_limits<UInt16>::max()) + RelativeSize(1);
            else if (typeid_cast<const DataTypeUInt8 *>(sampling_column_type.get()))
                size_of_universum = RelativeSize(std::numeric_limits<UInt8>::max()) + RelativeSize(1);
        }

        if (size_of_universum == RelativeSize(0))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER,
                "Invalid sampling column type in storage parameters: {}. Must be one unsigned integer type",
                sampling_column_type->getName());

        if (settings[Setting::parallel_replicas_count] > 1)
        {
            if (relative_sample_size == RelativeSize(0))
                relative_sample_size = 1;

            relative_sample_size /= settings[Setting::parallel_replicas_count].value;
            relative_sample_offset += relative_sample_size * RelativeSize(settings[Setting::parallel_replica_offset].value);
        }

        if (relative_sample_offset >= RelativeSize(1))
            no_data = true;

        /// Calculate the half-interval of `[lower, upper)` column values.
        bool has_lower_limit = false;
        bool has_upper_limit = false;

        RelativeSize lower_limit_rational = relative_sample_offset * size_of_universum;
        RelativeSize upper_limit_rational = (relative_sample_offset + relative_sample_size) * size_of_universum;

        UInt64 lower = static_cast<UInt64>(boost::rational_cast<ASTSampleRatio::BigNum>(lower_limit_rational));
        UInt64 upper = static_cast<UInt64>(boost::rational_cast<ASTSampleRatio::BigNum>(upper_limit_rational));

        if (lower > 0)
            has_lower_limit = true;

        if (upper_limit_rational < size_of_universum)
            has_upper_limit = true;

        if ((has_upper_limit && upper == 0)
            || (has_lower_limit && has_upper_limit && lower == upper))
            no_data = true;

        if (no_data || (!has_lower_limit && !has_upper_limit))
        {
            sampling.use_sampling = false;
        }
        else
        {
            /// Let's add the conditions to cut off something else when the index is scanned again and when the request is processed.

            boost::intrusive_ptr<ASTFunction> lower_function;
            boost::intrusive_ptr<ASTFunction> upper_function;

            chassert(metadata_snapshot->getSamplingKeyAST() != nullptr);
            ASTPtr sampling_key_ast = metadata_snapshot->getSamplingKeyAST()->clone();

            if (has_lower_limit)
            {
                if (!std::ranges::contains(metadata_snapshot->getPrimaryKey().column_names, sampling_key.column_names[0]))
                    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Sampling column not in primary key");

                key_condition->addTransformation([lower, sampling_key_name = sampling_key.column_names[0], sampling_key_type = sampling_key.data_types[0]](KeyCondition & condition)
                {
                    condition.addCondition(sampling_key_name, Range::createLeftBounded(lower, true, isNullableOrLowCardinalityNullable(sampling_key_type)));
                });

                ASTPtr args = make_intrusive<ASTExpressionList>();
                args->children.push_back(sampling_key_ast);
                args->children.push_back(make_intrusive<ASTLiteral>(lower));

                lower_function = make_intrusive<ASTFunction>();
                lower_function->name = "greaterOrEquals";
                lower_function->arguments = args;
                lower_function->children.push_back(lower_function->arguments);

                sampling.filter_function = lower_function;
            }

            if (has_upper_limit)
            {
                if (!std::ranges::contains(metadata_snapshot->getPrimaryKey().column_names, sampling_key.column_names[0]))
                    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Sampling column not in primary key");

                key_condition->addTransformation([upper, sampling_key_name = sampling_key.column_names[0], sampling_key_type = sampling_key.data_types[0]](KeyCondition & condition)
                {
                    condition.addCondition(sampling_key_name, Range::createRightBounded(upper, false, isNullableOrLowCardinalityNullable(sampling_key_type)));
                });

                ASTPtr args = make_intrusive<ASTExpressionList>();
                args->children.push_back(sampling_key_ast);
                args->children.push_back(make_intrusive<ASTLiteral>(upper));

                upper_function = make_intrusive<ASTFunction>();
                upper_function->name = "less";
                upper_function->arguments = args;
                upper_function->children.push_back(upper_function->arguments);

                sampling.filter_function = upper_function;
            }

            if (has_lower_limit && has_upper_limit)
            {
                ASTPtr args = make_intrusive<ASTExpressionList>();
                args->children.push_back(lower_function);
                args->children.push_back(upper_function);

                sampling.filter_function = make_intrusive<ASTFunction>();
                sampling.filter_function->name = "and";
                sampling.filter_function->arguments = args;
                sampling.filter_function->children.push_back(sampling.filter_function->arguments);
            }

            sampling.filter_expression = std::make_shared<const ActionsDAG>(
                analyzeExpressionToActionsDAG(sampling.filter_function, metadata_snapshot->getColumns().getAllPhysical(), context));
        }
    }

    if (no_data)
    {
        LOG_DEBUG(log, "Sampling yields no data.");
        sampling.read_nothing = true;
    }

    return sampling;
}

ConditionTemplate<KeyCondition>::Ptr MergeTreeDataSelectExecutor::buildKeyConditionFromPartOffset(
    const std::shared_ptr<ActionsDAGWithInversionPushDown> & filter_dag,
    const StorageMetadataPtr & metadata_snapshot,
    bool skip_folding,
    ContextPtr context)
{
    if (!filter_dag || !filter_dag->predicate)
        return nullptr;

    auto part_offset_type = make_intrusive<DataTypeUInt64>();
    auto part_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    Block sample
        = {ColumnWithTypeAndName(part_offset_type->createColumn(), part_offset_type, "_part_offset"),
           ColumnWithTypeAndName(part_type->createColumn(), part_type, "_part")};

    auto dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(filter_dag->predicate, &sample, context);
    if (!dag)
        return nullptr;

    /// The _part filter should only be effective in conjunction with the _part_offset filter.
    auto required_columns = dag->getRequiredColumnsNames();
    if (std::find(required_columns.begin(), required_columns.end(), "_part_offset") == required_columns.end())
        return nullptr;

    auto factory = [sample, context](const ActionsDAG *, const ActionsDAG::Node * predicate) -> KeyCondition
    {
        return KeyCondition{
            ActionsDAGWithInversionPushDown(predicate, context, /* boolean_context */ false),
            context,
            sample.getNames(),
            std::make_shared<ExpressionActions>(ActionsDAG(sample.getColumnsWithTypeAndName()), ExpressionActionsSettings{}),
            {}};
    };

    auto sub_filter_dag = std::make_shared<ActionsDAGWithInversionPushDown>(dag->getOutputs().front(), context, /* boolean_context */ true);
    return std::make_shared<ConditionTemplate<KeyCondition>>(std::move(sub_filter_dag), std::move(factory), metadata_snapshot, context, skip_folding);
}

ConditionTemplate<KeyCondition>::Ptr MergeTreeDataSelectExecutor::buildKeyConditionFromTotalOffset(
    const std::shared_ptr<ActionsDAGWithInversionPushDown> & filter_dag,
    const StorageMetadataPtr & metadata_snapshot,
    bool skip_folding,
    ContextPtr context)
{
    if (!filter_dag || !filter_dag->predicate)
        return nullptr;

    auto part_offset_type = make_intrusive<DataTypeUInt64>();
    Block sample
        = {ColumnWithTypeAndName(part_offset_type->createColumn(), part_offset_type, "_part_offset"),
           ColumnWithTypeAndName(part_offset_type->createColumn(), part_offset_type, "_part_starting_offset")};

    auto dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(filter_dag->predicate, &sample, context);
    if (!dag)
        return nullptr;

    /// Try to recognize and fold expressions of the form:
    ///     _part_offset + _part_starting_offset
    /// or  _part_starting_offset + _part_offset
    ActionsDAG total_offset;
    const auto * part_offset = &total_offset.addInput("_part_offset", part_offset_type);
    const auto * part_starting_offset = &total_offset.addInput("_part_starting_offset", part_offset_type);
    const auto * node1
        = &total_offset.addFunction(FunctionFactory::instance().get("plus", context), {part_offset, part_starting_offset}, {});
    const auto * node2
        = &total_offset.addFunction(FunctionFactory::instance().get("plus", context), {part_starting_offset, part_offset}, {});
    auto matches = matchTrees({node1, node2}, *dag, false /* check_monotonicity */);
    auto new_inputs = resolveMatchedInputs(matches, {node1, node2}, dag->getOutputs());
    if (!new_inputs)
        return nullptr;
    dag = ActionsDAG::foldActionsByProjection(*new_inputs, dag->getOutputs());

    /// total_offset_condition is only valid if _part_offset and _part_starting_offset are used *together*.
    /// After folding, we expect a single input representing their combination.
    /// If more than one input remains, it means either of them is used independently,
    /// and we should skip adding total_offset_condition in that case.
    if (dag->getInputs().size() != 1)
        return nullptr;

    auto factory = [context](const ActionsDAG * specialized_dag, const ActionsDAG::Node * predicate) -> KeyCondition
    {
        chassert(specialized_dag);
        auto required_columns = specialized_dag->getRequiredColumns();
        return KeyCondition{
            ActionsDAGWithInversionPushDown(predicate, context, /* boolean_context */ false),
            context,
            required_columns.getNames(),
            std::make_shared<ExpressionActions>(ActionsDAG(required_columns), ExpressionActionsSettings{}),
            {}};
    };

    auto sub_filter_dag = std::make_shared<ActionsDAGWithInversionPushDown>(dag->getOutputs().front(), context, /* boolean_context */ true);
    return std::make_shared<ConditionTemplate<KeyCondition>>(std::move(sub_filter_dag), std::move(factory), metadata_snapshot, context, skip_folding);
}

std::optional<std::unordered_set<String>> MergeTreeDataSelectExecutor::filterPartsByVirtualColumns(
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeData & data,
    const RangesInDataParts & parts,
    const ActionsDAG::Node * predicate,
    ContextPtr context,
    const std::optional<SizeLimits> & keep_set_elements_within_limits)
{
    if (!predicate)
        return {};

    auto sample = data.getHeaderWithVirtualsForFilter(metadata_snapshot);
    auto dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(predicate, &sample, context);
    if (!dag)
        return {};

    /// Check if the extracted DAG actually uses any virtual columns.
    /// If it only contains constants (e.g., "greater(45, 0)"), skip the parts filtering that can be expensive
    /// if there are many parts (because it does a linear search over all parts).
    bool has_virtual_column_input = false;
    for (const auto & input : dag->getInputs())
    {
        if (sample.has(input->result_name))
        {
            has_virtual_column_input = true;
            break;
        }
    }

    if (!has_virtual_column_input)
    {
        /// If no virtual columns are referenced the the filter is a constant expression.
        /// A constant-false filter (e.g. pushed down from a UNION ALL branch that can never
        /// match) must still exclude all parts, so check for that before skipping.
        const auto & output_node = *dag->getOutputs().front();
        if (output_node.column)
        {
            ConstantFilterDescription filter_description(*output_node.column);
            if (filter_description.always_false)
                return std::unordered_set<String>{};
        }
        return {};
    }

    auto start_time = std::chrono::steady_clock::now();

    auto virtual_columns_block = data.getBlockWithVirtualsForFilter(metadata_snapshot, parts);

    /// The surviving parts are identified by name, so a physical column named `_part` shadowing the
    /// virtual one - which leaves it out of the block - makes this filtering unavailable. Keep every
    /// part; the predicate is still applied to the rows themselves.
    if (!virtual_columns_block.has("_part"))
        return {};

    VirtualColumnUtils::filterBlockWithExpression(
        VirtualColumnUtils::buildFilterExpression(std::move(*dag), context, keep_set_elements_within_limits), virtual_columns_block);
    auto result = VirtualColumnUtils::extractSingleValueFromBlock<String>(virtual_columns_block, "_part");

    auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start_time).count();
    ProfileEvents::increment(ProfileEvents::FilterPartsByVirtualColumnsMicroseconds, elapsed_us);

    return result;
}

RangesInDataParts MergeTreeDataSelectExecutor::filterParts(
    const RangesInDataParts & parts,
    const ReadFromMergeTree::Indexes & indexes,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeData & data,
    const ContextPtr & context,
    const PartitionIdToMaxBlock * max_block_numbers_to_read,
    LoggerPtr log,
    ReadFromMergeTree::IndexStats & index_stats)
{
    return filterPartsByPartition(
        parts, indexes.partition_pruner, indexes.minmax_idx_condition, indexes.part_values,
        metadata_snapshot, data, context, max_block_numbers_to_read, log, index_stats);
}

RangesInDataParts MergeTreeDataSelectExecutor::filterPartsByPartition(
    const RangesInDataParts & parts,
    const std::optional<PartitionPruner> & partition_pruner,
    const ConditionTemplate<KeyCondition>::Ptr & minmax_idx_condition,
    const std::optional<std::unordered_set<String>> & part_values,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeData & data,
    const ContextPtr & context,
    const PartitionIdToMaxBlock * max_block_numbers_to_read,
    LoggerPtr log,
    ReadFromMergeTree::IndexStats & index_stats,
    bool check_index_usage)
{
    RangesInDataParts res;
    const Settings & settings = context->getSettingsRef();
    DataTypes minmax_columns_types;

    if (minmax_idx_condition)
        minmax_columns_types = MergeTreeData::getMinMaxColumns(*metadata_snapshot, data.getSettings()).getTypes();

    if (check_index_usage && metadata_snapshot->hasPartitionKey() && settings[Setting::force_index_by_date]
        && (!minmax_idx_condition || minmax_idx_condition->generateUnsubstituted().alwaysUnknownOrTrue())
        && (!partition_pruner || partition_pruner->isUseless()))
    {
        const auto & partition_key = metadata_snapshot->getPartitionKey();
        const auto & partition_columns_names = partition_key.expression->getRequiredColumns();
        throw Exception(ErrorCodes::INDEX_NOT_USED,
            "Neither MinMax index by columns ({}) nor partition expr is used and setting 'force_index_by_date' is set",
            fmt::join(partition_columns_names, ", "));
    }

    QueryStatusPtr query_status = context->getProcessListElement();

    PartFilterCounters part_filter_counters;
    res = selectPartsToRead(
        parts,
        part_values,
        minmax_idx_condition,
        minmax_columns_types,
        partition_pruner,
        max_block_numbers_to_read,
        part_filter_counters,
        query_status);

    index_stats.emplace_back(ReadFromMergeTree::IndexStat{
        .type = ReadFromMergeTree::IndexType::None,
        .num_parts_after = part_filter_counters.num_initial_selected_parts,
        .num_granules_after = part_filter_counters.num_initial_selected_granules});

    if (minmax_idx_condition)
    {
        auto description = minmax_idx_condition->generateUnsubstituted().getDescription();
        index_stats.emplace_back(ReadFromMergeTree::IndexStat{
            .type = ReadFromMergeTree::IndexType::MinMax,
            .condition = std::move(description.condition),
            .used_keys = std::move(description.used_keys),
            .num_parts_after = part_filter_counters.num_parts_after_minmax,
            .num_granules_after = part_filter_counters.num_granules_after_minmax});
        LOG_DEBUG(log, "MinMax index condition: {}", minmax_idx_condition->generateUnsubstituted().toString());
    }

    if (partition_pruner)
    {
        auto description = partition_pruner->getKeyCondition().getDescription();
        index_stats.emplace_back(ReadFromMergeTree::IndexStat{
            .type = ReadFromMergeTree::IndexType::Partition,
            .condition = std::move(description.condition),
            .used_keys = std::move(description.used_keys),
            .num_parts_after = part_filter_counters.num_parts_after_partition_pruner,
            .num_granules_after = part_filter_counters.num_granules_after_partition_pruner});
    }

    return res;
}

bool MergeTreeDataSelectExecutor::partHasPendingAlterOrMetadataMutations(
    const MergeTreeData::DataPartPtr & part,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot)
{
    if (!mutations_snapshot || (!mutations_snapshot->hasAlterMutations() && !mutations_snapshot->hasMetadataMutations()))
        return false;

    for (const auto & command : mutations_snapshot->getOnFlyMutationCommandsForPart(part))
    {
        if (AlterConversions::isSupportedAlterMutation(command.type) || AlterConversions::isSupportedMetadataMutation(command.type))
            return true;
    }

    return false;
}

bool MergeTreeDataSelectExecutor::hasPendingAlterOrMetadataMutations(
    const RangesInDataParts & parts,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot)
{
    if (!mutations_snapshot || (!mutations_snapshot->hasAlterMutations() && !mutations_snapshot->hasMetadataMutations()))
        return false;

    return std::any_of(parts.begin(), parts.end(), [&](const auto & part)
    {
        return partHasPendingAlterOrMetadataMutations(part.data_part, mutations_snapshot);
    });
}

std::expected<void, PreformattedMessage> MergeTreeDataSelectExecutor::canUseIndex(
    const MergeTreeIndexPtr & index,
    const StorageMetadataPtr & metadata_snapshot,
    const NameSet & all_updated_columns,
    const NameSet & value_updated_columns,
    const ContextPtr & context,
    const SecondaryIndexColumnTypes * index_column_types)
{
    if (all_updated_columns.empty() && value_updated_columns.empty())
        return {};

    /// Two dotted column names overlap when they are equal, or when one is an ancestor
    /// of the other in the subcolumn hierarchy (a `.`-separated prefix). For example,
    /// `document` overlaps `document.country` (parent/child), but `document.city` and
    /// `document.country` do not (sibling subcolumns are independent).
    auto overlaps = [](std::string_view updated, std::string_view required)
    {
        if (updated.size() > required.size())
            std::swap(updated, required);
        return required.starts_with(updated)
            && (updated.size() == required.size() || required[updated.size()] == '.');
    };

    auto options = GetColumnsOptions(GetColumnsOptions::Kind::All).withSubcolumns();
    auto required_columns_names = index->getColumnsRequiredForIndexCalc();
    auto required_columns_list = metadata_snapshot->getColumns().getByNames(options, required_columns_names);

    auto updated_on_the_fly = [&](const String & required_name, std::string_view updated_by)
    {
        return std::unexpected(PreformattedMessage::create(
            "Index {} depends on column `{}` which will be updated on the fly (by update of `{}`)",
            index->index.name, required_name, updated_by));
    };

    /// Built on first use: analysing a MATERIALIZED default runs the analyzer.
    std::optional<MaterializedColumnDependencies> materialized_dependencies;

    for (const auto & required_column : required_columns_list)
    {
        /// A value change makes the granules describe stale values, so the index is unusable however it
        /// was typed.
        for (const auto & updated_column : value_updated_columns)
            if (overlaps(updated_column, required_column.name))
                return updated_on_the_fly(required_column.name, updated_column);

        /// So does a MATERIALIZED column the read recalculates from an updated input. Same rule as in
        /// `AlterConversions::buildMutationChainForRead`, so both agree on what is recalculated.
        if (!all_updated_columns.empty())
        {
            if (!materialized_dependencies)
                materialized_dependencies.emplace(metadata_snapshot->getColumns(), context);

            const auto storage_name = required_column.getNameInStorage();
            if (!materialized_dependencies->findColumnsToRecalculate(storage_name, all_updated_columns).empty())
                return std::unexpected(PreformattedMessage::create(
                    "Index {} depends on column `{}` which will be recalculated on the fly from updated columns",
                    index->index.name, required_column.name));
        }

        std::string_view updated_by;
        for (const auto & updated_column : all_updated_columns)
            if (overlaps(updated_column, required_column.name))
                updated_by = updated_column;

        if (updated_by.empty())
            continue;

        /// A value-preserving type change keeps the values, so the index still prunes when its granules
        /// were built against the current read type, which the part records. Without a record, stay
        /// conservative and reject.
        if (index_column_types)
        {
            auto built_type_name = index_column_types->tryGetBuiltType(index->index.name, required_column.name);
            if (built_type_name && *built_type_name == required_column.type->getName())
                continue;
        }

        return updated_on_the_fly(required_column.name, updated_by);
    }

    return {};
}


namespace
{

VectorWithMemoryTracking<std::pair<String, DataTypePtr>> getRequiredColumnTypesForStatistics(
    const StorageMetadataPtr & metadata_snapshot,
    const NameSet & required_columns)
{
    VectorWithMemoryTracking<std::pair<String, DataTypePtr>> result;
    result.reserve(required_columns.size());
    const auto & metadata_columns = metadata_snapshot->getColumns();
    for (const auto & column_name : required_columns)
    {
        auto metadata_column = metadata_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
        result.emplace_back(column_name, metadata_column ? metadata_column->type : nullptr);
    }
    return result;
}

bool partCanMatchStatistics(
    const IMergeTreeDataPart & part,
    StatisticsPartPruner & statistics_pruner,
    const ColumnsDescription & metadata_columns,
    const VectorWithMemoryTracking<std::pair<String, DataTypePtr>> & required_column_types,
    Estimates estimates,
    LoggerPtr log)
{
    /// The statistics describe the values as they are stored in the part. When the part stores a
    /// column with a type different from the current metadata, a read converts the values to the
    /// current type (`IMergeTreeReader::performRequiredConversions`), so the statistics do not
    /// describe what the query sees, unless the conversion keeps the representation (e.g. an
    /// extended `Enum`). This happens independently of the mutations snapshot: e.g. with
    /// `apply_mutations_on_fly = 0` the pending `MODIFY COLUMN` is not in the snapshot, and after
    /// `KILL MUTATION` it is gone, while the conversion on read still happens.
    /// Only the required columns are checked: the estimates may hold every column of the part.
    for (const auto & [column_name, metadata_type] : required_column_types)
    {
        auto it = estimates.find(column_name);
        if (it == estimates.end())
            continue;

        /// A column that the part does not hold is not taken for a subcolumn of another column named like it.
        auto part_column = part.tryGetColumnForTable(column_name, metadata_columns);
        if (!part_column || !metadata_type || !isRepresentationPreservingConversion(part_column->type.get(), metadata_type.get()))
            estimates.erase(it);
    }

    if (!statistics_pruner.checkPartCanMatch(estimates).can_be_true)
    {
        LOG_TRACE(log, "Part {} pruned by statistics", part.name);
        return false;
    }
    return true;
}

}

bool MergeTreeDataSelectExecutor::canUseStatisticsForPartPruning(
    const MergeTreeData & data,
    const SelectQueryInfo & query_info,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    const ContextPtr & context)
{
    return context->getSettingsRef()[Setting::use_statistics_for_part_pruning]
        && !query_info.isFinal()
        && !(mutations_snapshot && (mutations_snapshot->hasDataMutations() || mutations_snapshot->hasPatchParts()))
        && !data.hasEnabledMaskingPolicies(context)
        && !query_info.row_level_filter
        && !getEffectiveRowPolicyFilter(data, context);
}

bool MergeTreeDataSelectExecutor::canPartMatchFilterByStatistics(
    const MergeTreeData::DataPartPtr & part,
    size_t num_marks,
    const StorageMetadataPtr & metadata_snapshot,
    const ActionsDAG::Node & filter_node,
    const ContextPtr & context,
    LoggerPtr log)
{
    if (!part || part->isProjectionPart())
        return true;

    StatisticsPartPruner statistics_pruner(metadata_snapshot, filter_node, context);
    if (statistics_pruner.isUseless())
        return true;

    const NameSet required_columns = statistics_pruner.getRequiredColumns();
    std::optional<Estimates> estimates = part->tryGetEstimatesFromMemory(required_columns);
    if (!estimates && num_marks >= context->getSettingsRef()[Setting::min_marks_per_part_to_load_statistics])
        estimates = part->getEstimates(required_columns);

    if (!estimates)
        return true;

    return partCanMatchStatistics(
        *part, statistics_pruner, metadata_snapshot->getColumns(),
        getRequiredColumnTypesForStatistics(metadata_snapshot, required_columns), std::move(*estimates), log);
}

RangesInDataParts MergeTreeDataSelectExecutor::filterPartsByStatistics(
    const RangesInDataParts & parts,
    const StorageMetadataPtr & metadata_snapshot,
    const SelectQueryInfo & query_info,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    const ConditionTemplate<KeyCondition>::Ptr & key_condition,
    size_t min_marks_per_part_to_load_statistics,
    const ContextPtr & context,
    LoggerPtr log,
    ReadFromMergeTree::IndexStats & index_stats,
    RangesInDataParts * deferred_parts,
    NameSet * deferred_statistics_columns,
    PrimaryKeyProbeCache * probe_cache)
{
    const auto & settings = context->getSettingsRef();

    /// Disable statistics-based pruning when:
    /// 1. The setting is disabled
    /// 2. The query uses FINAL
    /// 3. There are on-the-fly mutations or patch parts (statistics only reflects original data).
    ///    `hasAlterMutations` covers a pending `ALTER MODIFY COLUMN`, which is a `READ_COLUMN` alter
    ///    mutation rather than a data mutation: a read already returns the converted values while the
    ///    statistics still describe the values as they were written, so pruning a part against them
    ///    drops rows the query has to see. `hasMetadataMutations` covers a pending `DROP COLUMN` or
    ///    `RENAME COLUMN`: the statistics are loaded under the names the columns have in the part,
    ///    so once a column with the same name is added again (or another column is renamed onto the
    ///    dropped name), a read returns the new column while the stale statistics of the dropped one
    ///    would prune the part. The neighbouring gate for the top-k minmax index
    ///    (`partHasStaleTopKIndex`) fences the same mutation kinds. The alter and metadata mutations
    ///    are checked per part below: the snapshot also holds finished ones, which must not disable
    ///    the pruning of the parts they were already applied to.
    /// 4. A masking policy applies: it rewrites values at read time, so the statistics (like
    ///    the on-the-fly mutations above) no longer describe the values the query sees.
    /// 5. A row policy applies: the statistics describe all rows of a part, including the ones the
    ///    policy hides, so the number of rows left to read after pruning by the query's predicate,
    ///    which is reported to the client, reveals the values of the hidden rows. The policy is
    ///    either pushed into this read (possibly from a wrapper such as `Alias`) or belongs to
    ///    this table and is applied above the read (e.g. for a child of `Merge`).
    if (parts.empty() || !canUseStatisticsForPartPruning(parts.front().data_part->storage, query_info, mutations_snapshot, context))
        return parts;

    if (!query_info.filter_actions_dag)
        return parts;

    const auto & filter_node = *query_info.filter_actions_dag->getOutputs().front();
    StatisticsPartPruner statistics_pruner(metadata_snapshot, filter_node, context);

    if (statistics_pruner.isUseless())
        return parts;

    const NameSet required_columns = statistics_pruner.getRequiredColumns();
    const auto required_column_types = getRequiredColumnTypesForStatistics(metadata_snapshot, required_columns);

    /// Statistics that are already in memory cost nothing, so the parts with them are always pruned.
    /// Only the parts whose statistics would be loaded count for the size of the read.
    /// The parts with estimates in memory are pruned right away, and only the decision is kept: the estimates
    /// of a part may contain every column with statistics, and holding them for all parts at once would take
    /// memory proportional to the number of parts, unlike the bounded window of `loadStatisticsOfPartsInParallel`.
    /// A part with a pending alter or metadata mutation is not pruned by statistics, so its statistics are not
    /// loaded: it is decided right away as well, and it is always kept.
    std::vector<char> decided_without_loading(parts.size());
    std::vector<char> can_match_without_loading(parts.size());
    RangesInDataParts parts_to_load_statistics;
    for (size_t i = 0; i < parts.size(); ++i)
    {
        if (partHasPendingAlterOrMetadataMutations(parts[i].data_part, mutations_snapshot))
        {
            decided_without_loading[i] = true;
            can_match_without_loading[i] = true;
        }
        else if (auto estimates = parts[i].data_part->tryGetEstimatesFromMemory(required_columns))
        {
            decided_without_loading[i] = true;
            can_match_without_loading[i] = partCanMatchStatistics(
                *parts[i].data_part, statistics_pruner, metadata_snapshot->getColumns(), required_column_types, std::move(*estimates), log);
        }
        else
            parts_to_load_statistics.push_back(parts[i]);
    }

    const size_t min_marks_to_load_statistics = getMinMarksToLoadStatistics(
        min_marks_per_part_to_load_statistics, parts_to_load_statistics.size());

    const bool load_statistics = !hasFewerMarksToReadThan(
        parts_to_load_statistics, metadata_snapshot, key_condition, min_marks_to_load_statistics, settings, log, probe_cache);

    if (!load_statistics)
        LOG_TRACE(log, "Not pruning {} parts without statistics in memory, because fewer than {} marks are left to read in them by the primary key",
            parts_to_load_statistics.size(), min_marks_to_load_statistics);

    if (!load_statistics && deferred_parts)
        *deferred_parts = parts_to_load_statistics;
    if (!load_statistics && deferred_statistics_columns)
        *deferred_statistics_columns = required_columns;

    /// A part needs its statistics loaded only if it is not decided yet and the read is large enough to load them.
    auto needs_loading = [&](size_t part_index) { return load_statistics && !decided_without_loading[part_index]; };

    RangesInDataParts res_parts;
    size_t total_parts_before = parts.size();

    std::vector<Estimates> parts_estimates(parts.size());
    MergeTreeData::loadStatisticsOfPartsInParallel(
        parts.size(),
        settings[Setting::max_threads],
        [&](size_t part_index) { return !needs_loading(part_index); },
        [&](size_t part_index)
        {
            if (needs_loading(part_index))
                parts_estimates[part_index] = parts[part_index].data_part->getEstimates(required_columns);
        },
        [&](size_t part_index)
        {
            const auto & part = parts[part_index];
            bool can_match = true;
            if (decided_without_loading[part_index])
            {
                can_match = can_match_without_loading[part_index];
            }
            else if (load_statistics)
            {
                can_match = partCanMatchStatistics(
                    *part.data_part, statistics_pruner, metadata_snapshot->getColumns(), required_column_types, std::move(parts_estimates[part_index]), log);
            }

            if (can_match)
                res_parts.push_back(part);
        });

    if (res_parts.size() < total_parts_before)
    {
        size_t total_granules_after = 0;
        for (const auto & part : res_parts)
            total_granules_after += part.getMarksCount();

        index_stats.emplace_back(ReadFromMergeTree::IndexStat{
            .type = ReadFromMergeTree::IndexType::Statistics,
            .used_keys = statistics_pruner.getUsedColumns(),
            .num_parts_after = res_parts.size(),
            .num_granules_after = total_granules_after});

        LOG_DEBUG(log, "Statistics pruning: {} parts -> {} parts", total_parts_before, res_parts.size());
    }

    return res_parts;
}


/// The minmax skip index reflects the physical rows of a part as they were written, so it goes
/// stale when a pending or materialized change is not yet merged into the part:
///  - a lightweight or ordinary delete hides rows, but the minmax still advertises their values;
///  - a lightweight update / patch part rewrites the indexed column, but the minmax still
///    advertises the pre-update values;
///  - an ALTER MODIFY COLUMN changes the indexed column's type, but the minmax still holds bytes
///    serialized with the old type, which order differently under the new type;
///  - a DROP COLUMN or RENAME COLUMN followed by adding a column with the same name (and an index
///    with the same name on it) makes a read return the new column, but the part still holds the
///    index file built over the old column's values.
/// The top-k granule optimization keeps only the globally extreme granules, so a part whose stale
/// minmax advertises an extreme value can displace and prune a part that holds the live top rows,
/// yielding wrong (often empty) results. Exclude such parts from candidate selection; they are then
/// read in full with mutations and patches applied on read, while the optimization stays active for
/// parts whose top-k index is up to date.
static bool partHasStaleTopKIndex(
    const MergeTreeData::DataPartPtr & part,
    const MergeTreeIndexPtr & top_k_index,
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    const ContextPtr & context)
{
    /// Materialized lightweight delete: the part carries a _row_exists column.
    if (part->hasLightweightDelete())
        return true;

    /// A Cloud masking policy rewrites the indexed column on read but is not part of the mutation
    /// snapshot: getAlterConversionsForPart appends it as an UPDATE command independently of the flags
    /// checked below. A table with only a masking policy therefore has none of hasDataMutations,
    /// hasAlterMutations or hasPatchParts set, so without this gate it would skip the canUseIndex check
    /// and let top-k rank/prune by the unmasked minmax. Include enabled masking policies for this part's
    /// table in the gate so such parts reach the overlap check.
#if CLICKHOUSE_CLOUD
    const auto enabled_masking_policies = context->getAccess()->getEnabledMaskingPolicies();
    const auto & storage_id = part->storage.getStorageID();
    const bool has_masking_policies = enabled_masking_policies
        && !enabled_masking_policies->getPolicies(storage_id.database_name, storage_id.table_name).empty();
#else
    const bool has_masking_policies = false;
#endif

    /// Pending on-the-fly mutations or patch parts not yet written into the part. hasAlterMutations()
    /// covers ALTER MODIFY COLUMN, which is a READ_COLUMN alter mutation (not a data mutation or patch);
    /// hasMetadataMutations() covers DROP COLUMN and RENAME COLUMN.
    if (mutations_snapshot
        && (mutations_snapshot->hasDataMutations() || mutations_snapshot->hasAlterMutations()
            || mutations_snapshot->hasMetadataMutations() || mutations_snapshot->hasPatchParts()
            || has_masking_policies))
    {
        auto alter_conversions = MergeTreeData::getAlterConversionsForPart(part, mutations_snapshot, context
#if CLICKHOUSE_CLOUD
                    , enabled_masking_policies
#endif
                );

        /// A pending delete hides rows of any value -> the index is stale. This covers both a
        /// lightweight DELETE (rewritten as an UPDATE of _row_exists) and an ordinary ALTER DELETE
        /// (which adds nothing to getAllUpdatedColumns(), so the canUseIndex check below misses it).
        if (alter_conversions->hasLightweightDelete() || alter_conversions->hasDeleteMutation())
            return true;

        /// A pending update / patch / MODIFY COLUMN that touches the indexed column, or a pending
        /// DROP COLUMN / RENAME COLUMN of its name, makes its minmax stale. Reuse the same overlap check
        /// the regular skip-index path uses (canUseIndex), so the top-k path is consistent with it.
        /// Changes to other columns leave the index valid.
        if (!MergeTreeDataSelectExecutor::canUseIndex(top_k_index, metadata_snapshot, alter_conversions->getColumnsInvalidatingIndexes(), alter_conversions->getValueUpdatedColumns(), context, &part->getSecondaryIndexColumnTypes()))
            return true;
    }

    return false;
}

void MergeTreeDataSelectExecutor::checkForcedSkipIndexes(
    const UsefulSkipIndexes & skip_indexes, const MergeTreeData & data, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::force_data_skipping_indexes].changed)
        return;

    const auto & indices_str = settings[Setting::force_data_skipping_indexes].toString();
    auto forced_indices = parseIdentifiersOrStringLiterals(indices_str, settings);

    if (forced_indices.empty())
        throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "No indices parsed from force_data_skipping_indices ('{}')", indices_str);

    std::unordered_set<std::string> useful_indices_names;
    for (const auto & useful_index : skip_indexes.useful_indices)
        useful_indices_names.insert(useful_index.index->index.name);
    if (context->skipsForcedHypotheticalIndexCheck())
        for (const auto & hypothetical : context->getHypotheticalObjectStore().getForTable(data.getStorageID()))
            useful_indices_names.insert(hypothetical.name());

    for (const auto & index_name : forced_indices)
    {
        if (!useful_indices_names.contains(index_name))
        {
            throw Exception(
                ErrorCodes::INDEX_NOT_USED,
                "Index {} is not used and setting 'force_data_skipping_indices' contains it",
                backQuote(index_name));
        }
    }
}

SkipIndexOrder MergeTreeDataSelectExecutor::computeSkipIndexOrder(
    const IMergeTreeDataPartInfoForReader & part,
    const VectorWithMemoryTracking<MergeTreeIndexWithCondition> & useful_indices,
    std::vector<size_t> & index_sizes_scratch)
{
    auto index_order = std::make_shared<VectorWithMemoryTracking<size_t>>(useful_indices.size());
    iota(index_order->data(), index_order->size(), size_t{0});

    index_sizes_scratch.clear();

    for (const auto & idx : useful_indices)
    {
        size_t index_size = 0;
        auto format = idx.index->getDeserializedFormat(part, idx.index->getFileName());

        for (const auto & substream : format.substreams)
        {
            String stream_name = idx.index->getFileName() + substream.suffix;
            /// `getIndexStreamFileSize` resolves the on-disk name and also sizes substreams
            /// with no checksums entry (bundled in skp_idx.packed), so the cost-based
            /// reordering accounts for them instead of treating them as free.
            auto component_guard = Coordination::setCurrentComponent("IMergeTreeDataPart::getFileSizeOrZeroResolved");
            index_size += getIndexStreamFileSize(part, stream_name, substream.extension);
        }

        index_sizes_scratch.emplace_back(index_size);
    }

    // Move minmax indices to first positions, so they will be applied first as cheapest ones
    ::stableSort(index_order->begin(), index_order->end(), [ &idx_sizes = std::as_const(index_sizes_scratch), &indices = std::as_const(useful_indices)](const auto & l, const auto & r)
    {
        const auto l_index = indices[l].index;
        const auto r_index = indices[r].index;

        const bool l_is_minmax = typeid_cast<const MergeTreeIndexMinMax *>(l_index.get());
        const bool r_is_minmax = typeid_cast<const MergeTreeIndexMinMax *>(r_index.get());

        auto l_index_priority = l_is_minmax ? 1 : 2;
        auto r_index_priority = r_is_minmax ? 1 : 2;

#if USE_USEARCH
        // A vector similarity index (if present) is the most selective, hence move it to front
        bool l_is_vectorsimilarity = typeid_cast<const MergeTreeIndexVectorSimilarity *>(l_index.get());
        bool r_is_vectorsimilarity = typeid_cast<const MergeTreeIndexVectorSimilarity *>(r_index.get());
        if (l_is_vectorsimilarity)
            l_index_priority = 0;
        if (r_is_vectorsimilarity)
            r_index_priority = 0;
#endif
        // reversed since we want to prioritize coarser indexes; `UInt64` keeps the full domain of the granularity
        const UInt64 neg_l_granularity = std::numeric_limits<UInt64>::max() - l_index->getGranularity();
        const UInt64 neg_r_granularity = std::numeric_limits<UInt64>::max() - r_index->getGranularity();

        const auto l_size = idx_sizes[l];
        const auto r_size = idx_sizes[r];

        return std::tie(l_index_priority, neg_l_granularity, l_size) < std::tie(r_index_priority, neg_r_granularity, r_size);
    });

    return index_order;
}

bool MergeTreeDataSelectExecutor::analyzeSinglePart(
    const SinglePartIndexAnalysisParams & params,
    const IMergeTreeDataPartInfoForReader & part,
    const std::function<MergeTreeDataPartInfoForReaderPtr()> & get_part_for_skip_indexes,
    const VectorWithMemoryTracking<size_t> * skip_index_order,
    PartRangesForIndexAnalysis ranges,
    IndexAnalysisStats & stats,
    std::span<IndexAnalysisStat> skip_index_stats)
{
    const auto & metadata_snapshot = params.metadata_snapshot;
    const auto & skip_indexes = params.skip_indexes;
    const auto & reader_settings = params.reader_settings;
    const auto & log = params.log;

    auto is_index_supported_on_data_read = [&](const MergeTreeIndexPtr & index) -> bool
    {
        /// Vector similarity indexes are not applicable on data reads.
        if (index->isVectorSimilarityIndex())
            return false;

        return params.use_skip_indexes_on_data_read;
    };

    bool skip_index_used = false;

    if (params.use_primary_key && (metadata_snapshot->hasPrimaryKey() || params.part_offset_condition || params.total_offset_condition))
    {
        CurrentMetrics::Increment metric(CurrentMetrics::FilteringMarksWithPrimaryKey);
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::FilteringMarksWithPrimaryKeyMicroseconds);

        const size_t total_marks_count = ranges.ranges.getNumberOfMarks();
        ProfileEvents::increment(ProfileEvents::FilteringMarksWithPrimaryKeyProcessedMarks, total_marks_count);
        stats.primary_key.total_parts.fetch_add(1, std::memory_order_relaxed);
        stats.primary_key.total_granules.fetch_add(total_marks_count, std::memory_order_relaxed);

        const auto & part_key_condition = params.key_condition.generateForPart(part);
        ranges.ranges = markRangesFromPKRange(
            part,
            ranges.ranges,
            ranges.part_starting_offset_in_query,
            metadata_snapshot,
            part_key_condition,
            params.part_offset_condition ? &params.part_offset_condition->generateForPart(part) : nullptr,
            params.total_offset_condition ? &params.total_offset_condition->generateForPart(part) : nullptr,
            params.find_exact_ranges ? &ranges.exact_ranges : nullptr,
            params.pk_to_minmax_slot,
            params.settings,
            log,
            params.stop_at_first_match,
            params.query_status.get());

        stats.primary_key.search_algorithm.store(ranges.ranges.search_algorithm, std::memory_order_relaxed);
        stats.primary_key.granules_dropped.fetch_add(total_marks_count - ranges.ranges.getNumberOfMarks(), std::memory_order_relaxed);
        /// an always true key condition drops nothing, all drops then come from `_part_offset` conditions
        if (params.report_index_usage && !part_key_condition.alwaysUnknownOrTrue())
            ProfileEvents::increment(ProfileEvents::GranulesDroppedByPrimaryKey, total_marks_count - ranges.ranges.getNumberOfMarks());
        if (ranges.ranges.empty())
            stats.primary_key.parts_dropped.fetch_add(1, std::memory_order_relaxed);
        stats.primary_key.elapsed_us.fetch_add(watch.elapsed(), std::memory_order_relaxed);
    }

    stats.marks_after_primary_key.fetch_add(ranges.ranges.getNumberOfMarks(), std::memory_order_relaxed);

    if (!ranges.ranges.empty())
        stats.parts_after_primary_key.fetch_add(1, std::memory_order_relaxed);

    if (params.keep_ranges_after_primary_key)
    {
        ranges.ranges_snapshot_after_pk_analysis = ranges.ranges;
    }

    /// Do not build alter conversions (linear in the number of patches) for a part dropped by the primary key.
    if (!skip_indexes.empty() && !ranges.ranges.empty())
    {
        CurrentMetrics::Increment metric(CurrentMetrics::FilteringMarksWithSecondaryKeys);
        const auto part_for_skip_indexes = get_part_for_skip_indexes();
        const auto alter_conversions = part_for_skip_indexes->getAlterConversions();
        const auto all_updated_columns = alter_conversions->getColumnsInvalidatingIndexes();
        const auto & value_updated_columns = alter_conversions->getValueUpdatedColumns();

        auto can_use_index = [&](const MergeTreeIndexPtr & index) -> std::expected<void, PreformattedMessage>
        {
            auto check_result = canUseIndex(index, metadata_snapshot, all_updated_columns, value_updated_columns, params.context, &part.getSecondaryIndexColumnTypes());
            if (!check_result)
            {
                return std::unexpected(PreformattedMessage::create(
                    "Index {} is not used for part {}. Reason: {}",
                    index->index.name, part.getPartName(), check_result.error().text));
            }

            /// A vector similarity index returns exactly as many candidates as the `LIMIT` asks for. A delete
            /// that the index does not know about (a lightweight delete, materialized or in a patch part, or a
            /// pending `ALTER DELETE` applied on the fly) does not shrink that shortlist: the deleted candidates
            /// are dropped after the read with nothing to take their place, and the query returns fewer rows
            /// than its `LIMIT`. Read such a part in full until a merge or a mutation rebuilds the index.
            /// With `apply_deleted_mask = 0` lightweight-deleted rows are returned and the read sees exactly
            /// the rows the index was built on, unless the query filters by `_row_exists` explicitly, which
            /// drops the deleted candidates in the same way. A pending `ALTER DELETE` is applied regardless.
            const bool has_deleted_rows = (params.query_hides_lightweight_deleted_rows
                    && (part.hasLightweightDelete() || alter_conversions->hasLightweightDelete()))
                || alter_conversions->hasDeleteMutation()
                /// TODO(unique-key): check the part's delete bitmap, not the table.
                || metadata_snapshot->hasUniqueKey();
            if (index->isVectorSimilarityIndex() && has_deleted_rows)
            {
                return std::unexpected(PreformattedMessage::create(
                    "Index {} is not used for part {}. Reason: the part has deleted rows that the index still returns",
                    index->index.name, part.getPartName()));
            }
            return {};
        };

        const auto num_indexes = skip_indexes.useful_indices.size();

        /// The same RPN template must be used for sizing the bitset, recording and merging the partial results.
        const KeyCondition * rpn_template_for_part
            = params.use_skip_indexes_for_disjunctions ? &params.key_condition_rpn_template->generateForPart(part) : nullptr;

        PartialDisjunctionResult partial_eval_results;
        if (rpn_template_for_part)
            partial_eval_results.init(
                /*first_mark=*/ 0,
                part.getIndexGranularity().getMarksCountWithoutFinal(),
                rpn_template_for_part->getRPN().size());

        /// in a disjunction the indexes exclude granules together in the merge below
        std::vector<size_t> indexes_without_own_drops;
        size_t total_granules = ranges.ranges.getNumberOfMarks();

        for (size_t idx = 0; idx < num_indexes; ++idx)
        {
            if (ranges.ranges.empty())
                break;

            ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::FilteringMarksWithSecondaryKeysMicroseconds);

            const auto index_idx = skip_index_order ? (*skip_index_order)[idx] : idx;
            const auto & index_and_condition = skip_indexes.useful_indices[index_idx];

            auto & stat = skip_index_stats[idx];

            stat.total_parts.fetch_add(1, std::memory_order_relaxed);
            stat.total_granules.fetch_add(total_granules, std::memory_order_relaxed);

            if (auto index_result = can_use_index(index_and_condition.index); !index_result)
            {
                LOG_TRACE(log, index_result.error());
                continue;
            }

            if (!is_index_supported_on_data_read(index_and_condition.index))
            {
                std::tie(ranges.ranges, ranges.read_hints) = filterMarksUsingIndex(
                    index_and_condition.index,
                    index_and_condition.condition_template->generateForPart(part),
                    tryGetIndexReadTask(params.index_read_tasks, index_and_condition.index->index.name),
                    rpn_template_for_part,
                    part_for_skip_indexes,
                    ranges.ranges,
                    ranges.read_hints,
                    reader_settings,
                    params.mark_cache,
                    params.uncompressed_cache,
                    params.vector_similarity_index_cache,
                    params.use_skip_indexes_for_disjunctions,
                    partial_eval_results,
                    params.query_status,
                    log);

                if (ranges.ranges.getNumberOfMarks() < total_granules)
                    stats.used_skip_indexes[index_idx] = true;
                else if (rpn_template_for_part && index_and_condition.index->getDeserializedFormat(part, index_and_condition.index->getFileName()))
                    indexes_without_own_drops.push_back(index_idx);
            }

            stat.granules_dropped.fetch_add(total_granules - ranges.ranges.getNumberOfMarks(), std::memory_order_relaxed);
            total_granules = ranges.ranges.getNumberOfMarks();
            if (ranges.ranges.empty())
                stat.parts_dropped.fetch_add(1, std::memory_order_relaxed);
            stat.elapsed_us.fetch_add(watch.elapsed(), std::memory_order_relaxed);
            skip_index_used = true;
        }

        if (rpn_template_for_part)
        {
            ranges.ranges = mergePartialResultsForDisjunctions(*part_for_skip_indexes,
                                ranges.ranges, *rpn_template_for_part,
                                partial_eval_results, reader_settings, log);

            if (ranges.ranges.getNumberOfMarks() < total_granules)
                for (size_t index_idx : indexes_without_own_drops)
                    stats.used_skip_indexes[index_idx] = true;

            stats.marks_after_disjunctions.fetch_add(ranges.ranges.getNumberOfMarks(), std::memory_order_relaxed);
            if (!ranges.ranges.empty())
                stats.parts_after_disjunctions.fetch_add(1, std::memory_order_relaxed);
        }

    }

    return skip_index_used;
}

RangesInDataParts MergeTreeDataSelectExecutor::filterPartsByPrimaryKeyAndSkipIndexes(IndexAnalysisContext & filter_context, RangesInDataParts parts_with_ranges, ReadFromMergeTree::IndexStats & index_stats)
{
    auto & metadata_snapshot = filter_context.metadata_snapshot;
    auto & mutations_snapshot = filter_context.mutations_snapshot;
    const auto & query_info = filter_context.query_info;
    const auto & context = filter_context.context;
    const auto & key_condition = filter_context.indexes.key_condition;
    const auto & part_offset_condition = filter_context.indexes.part_offset_condition;
    const auto & total_offset_condition = filter_context.indexes.total_offset_condition;
    const auto & key_condition_rpn_template = filter_context.indexes.key_condition_rpn_template;
    const auto & skip_indexes = filter_context.indexes.skip_indexes;
    const auto & index_read_tasks = filter_context.index_read_tasks;
    const auto & top_k_filter_info = filter_context.top_k_filter_info;
    const auto & reader_settings = filter_context.reader_settings;
    const auto & log = filter_context.log;
    size_t num_streams = filter_context.num_streams;
    bool use_skip_indexes = filter_context.indexes.use_skip_indexes;
    bool use_skip_indexes_for_disjunctions_ = filter_context.indexes.use_skip_indexes_for_disjunctions;
    bool use_skip_indexes_on_data_read_ = filter_context.indexes.use_skip_indexes_on_data_read;
    bool use_skip_indexes_if_final_exact_mode_ = filter_context.indexes.use_skip_indexes_if_final_exact_mode;
    bool find_exact_ranges = filter_context.find_exact_ranges;
    bool is_final_query = filter_context.query_info.isFinal();
    bool has_projections = filter_context.has_projections;
    bool use_primary_key = filter_context.use_primary_key;
    auto & result = filter_context.result;

    const auto original_num_parts = parts_with_ranges.size();
    const Settings & settings = context->getSettingsRef();

    if (use_skip_indexes)
        checkForcedSkipIndexes(skip_indexes, filter_context.data, context);

    size_t stat_size = skip_indexes.useful_indices.size();
    if (settings[Setting::per_part_index_stats])
    {
        stat_size = stat_size * parts_with_ranges.size();
    }

    IndexAnalysisStats stats(stat_size, skip_indexes.useful_indices.size());

    /// Part filtering precedes this stage. Compute costs only for the surviving parts,
    /// and only when there is an index order to choose. The result is memoized per part, so
    /// repeated analyses of the same read step (estimation, parallel replicas, then the executed
    /// read) walk the skip-index metadata once.
    std::vector<SkipIndexOrder> per_part_index_orders;
    if (skip_indexes.useful_indices.size() > 1)
    {
        auto & order_cache = *filter_context.indexes.skip_index_orders;
        per_part_index_orders.reserve(parts_with_ranges.size());

        std::vector<size_t> index_sizes;
        index_sizes.reserve(skip_indexes.useful_indices.size());

        for (const auto & part : parts_with_ranges)
        {
            const auto cache_key = SkipIndexOrderCache::makeKey(*part.data_part);

            {
                std::lock_guard lock(order_cache.mutex);
                auto it = order_cache.orders.find(cache_key);
                if (it != order_cache.orders.end())
                {
                    per_part_index_orders.emplace_back(it->second);
                    continue;
                }
            }

            LoadedMergeTreeDataPartInfoForReader part_info(part.data_part, nullptr);
            auto index_order = computeSkipIndexOrder(part_info, skip_indexes.useful_indices, index_sizes);

            {
                std::lock_guard lock(order_cache.mutex);
                order_cache.orders.emplace(cache_key, index_order);
            }

            per_part_index_orders.emplace_back(std::move(index_order));
        }
    }

    auto index_order_at = [&per_part_index_orders](size_t part_index, size_t idx) -> size_t
    {
        return per_part_index_orders.empty() ? idx : (*per_part_index_orders[part_index])[idx];
    };

    std::atomic<size_t> top_k_elapsed_us = 0;

    std::vector<size_t> skip_index_used_in_part(parts_with_ranges.size(), 0);

    std::vector<std::vector<MergeTreeIndexBulkGranulesMinMax::MinMaxGranule>> parts_top_k_granules(
                    parts_with_ranges.size(), std::vector<MergeTreeIndexBulkGranulesMinMax::MinMaxGranule>());

    /// Perform top-K optimization during index analysis itself? Not with sampling: its filter runs after the read and
    /// can discard every row of the granules selected here.
    bool perform_top_k_optimization = top_k_filter_info && skip_indexes.skip_index_for_top_k_filtering
        && !top_k_filter_info->where_clause && !result.sampling.use_sampling;
    /// TODO(unique-key): support top-k filtering by skip index.
    perform_top_k_optimization &= !metadata_snapshot->hasUniqueKey();
    const bool top_k_handle_ties = perform_top_k_optimization && (top_k_filter_info->num_sort_columns > 1 || skip_indexes.skip_index_for_top_k_filtering->index.granularity > 1);

    size_t num_threads = std::min<size_t>(num_streams, parts_with_ranges.size());
    if (settings[Setting::max_threads_for_indexes])
    {
        num_threads = std::min<size_t>(num_threads, settings[Setting::max_threads_for_indexes]);
    }

    /// Nothing to search in any part: taking the ranges of a part is cheaper than starting a thread.
    /// A condition that becomes useful only after partition constants folding is searched in one thread too.
    auto is_useless = [](const ConditionTemplate<KeyCondition>::Ptr & condition)
    {
        return !condition || condition->generateUnsubstituted().alwaysUnknownOrTrue();
    };

    if (is_useless(key_condition) && is_useless(part_offset_condition) && is_useless(total_offset_condition) && skip_indexes.empty())
        num_threads = 1;

    bool use_skip_indexes_for_disjunctions = useSkipIndexesForDisjunctions(
        use_skip_indexes_for_disjunctions_, use_skip_indexes_on_data_read_, key_condition_rpn_template.get(), settings);

    /// Whether the read drops lightweight-deleted rows: by the deleted mask or by an explicit filter on `_row_exists`.
    bool query_hides_lightweight_deleted_rows = settings[Setting::apply_deleted_mask];
    if (!query_hides_lightweight_deleted_rows)
    {
        auto dag_reads_row_exists = [](const ActionsDAG & dag)
        {
            for (const auto * input : dag.getInputs())
                if (input->result_name == RowExistsColumn::name)
                    return true;
            return false;
        };

        query_hides_lightweight_deleted_rows = (query_info.filter_actions_dag && dag_reads_row_exists(*query_info.filter_actions_dag))
            || (query_info.prewhere_info && dag_reads_row_exists(query_info.prewhere_info->prewhere_actions))
            || (query_info.row_level_filter && dag_reads_row_exists(query_info.row_level_filter->actions));
    }

    /// Let's find what range to read from each part.
    {
        auto mark_cache = context->getIndexMarkCache();
        auto uncompressed_cache = context->getIndexUncompressedCache();
        auto vector_similarity_index_cache = context->getVectorSimilarityIndexCache();

        auto query_status = context->getProcessListElement();

        // These limits are checked per part so that we can fail very quickly
        // if we hit row limits on large datasets. Row counts use an atomic
        // counter as part processing typically uses multiple threads (max_threads)
        auto [limits, leaf_limits] = filter_context.check_row_limits ? getRowLimits(*context, query_info) : RowLimits{};
        std::atomic<size_t> total_rows{0};

        /// Precompute the part-independent PK-position -> partition-minmax-slot mapping once for all parts.
        std::vector<std::optional<size_t>> pk_to_minmax_slot;
        if (settings[Setting::use_partition_minmax_for_primary_key_pruning] && !parts_with_ranges.empty())
            pk_to_minmax_slot = buildPrimaryKeyToMinMaxSlotMapping(
                metadata_snapshot, parts_with_ranges.front().data_part->storage.getSettings());
        const auto * pk_to_minmax_slot_ptr = pk_to_minmax_slot.empty() ? nullptr : &pk_to_minmax_slot;

        const SinglePartIndexAnalysisParams params{
            .metadata_snapshot = metadata_snapshot,
            .context = context,
            .settings = settings,
            .reader_settings = reader_settings,
            .log = log,
            .use_primary_key = use_primary_key,
            .report_index_usage = filter_context.report_index_usage,
            .key_condition = *key_condition,
            .part_offset_condition = part_offset_condition.get(),
            .total_offset_condition = total_offset_condition.get(),
            .pk_to_minmax_slot = pk_to_minmax_slot_ptr,
            .find_exact_ranges = find_exact_ranges,
            .keep_ranges_after_primary_key = is_final_query && use_skip_indexes_if_final_exact_mode_,
            /// The primary key decides part emptiness only when no skip index filters its ranges afterwards.
            .stop_at_first_match = filter_context.stop_at_first_match && skip_indexes.empty(),
            .skip_indexes = skip_indexes,
            .index_read_tasks = index_read_tasks,
            .key_condition_rpn_template = key_condition_rpn_template.get(),
            .use_skip_indexes_for_disjunctions = use_skip_indexes_for_disjunctions,
            .use_skip_indexes_on_data_read = use_skip_indexes_on_data_read_,
            .query_hides_lightweight_deleted_rows = query_hides_lightweight_deleted_rows,
            .mark_cache = mark_cache.get(),
            .uncompressed_cache = uncompressed_cache.get(),
            .vector_similarity_index_cache = vector_similarity_index_cache.get(),
            .query_status = query_status,
        };
        const size_t num_indexes = skip_indexes.useful_indices.size();

        auto process_part = [&](size_t part_index)
        {
            fiu_do_on(FailPoints::slowdown_index_analysis_per_part, { sleepForMilliseconds(3000); });

            if (query_status)
                query_status->checkTimeLimit();

            auto & ranges = parts_with_ranges[part_index];
            const LoadedMergeTreeDataPartInfoForReader part_info(ranges.data_part, /*alter_conversions_=*/ nullptr);
            /// Two references fit the inline buffer of `std::function`, so there is no allocation per part.
            auto get_part_for_skip_indexes = [&data_part = ranges.data_part, &filter_context]() -> MergeTreeDataPartInfoForReaderPtr
            {
                auto alter_conversions = MergeTreeData::getAlterConversionsForPart(data_part, filter_context.mutations_snapshot, filter_context.context
#if CLICKHOUSE_CLOUD
                    , filter_context.context->getAccess()->getEnabledMaskingPolicies()
#endif
                );
                return std::make_shared<LoadedMergeTreeDataPartInfoForReader>(data_part, std::move(alter_conversions));
            };
            const size_t stats_offset = settings[Setting::per_part_index_stats] ? num_indexes * part_index : 0;

            if (analyzeSinglePart(
                    params,
                    part_info,
                    get_part_for_skip_indexes,
                    per_part_index_orders.empty() ? nullptr : per_part_index_orders[part_index].get(),
                    {ranges.ranges, ranges.read_hints, ranges.exact_ranges, ranges.ranges_snapshot_after_pk_analysis,
                     ranges.part_starting_offset_in_query},
                    stats,
                    std::span(stats.skip_indexes).subspan(stats_offset, num_indexes)))
                skip_index_used_in_part[part_index] = 1; /// thread-safe

            /// Optimize ORDER BY <col> LIMIT n - if <col> is scalar numeric / date / datetime and has a minmax index
            if (perform_top_k_optimization
                && !partHasStaleTopKIndex(ranges.data_part, skip_indexes.skip_index_for_top_k_filtering, metadata_snapshot, mutations_snapshot, context))
            {
                ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::FilteringMarksWithSecondaryKeysMicroseconds);

                auto min_max_granules = getMinMaxIndexGranules(std::make_shared<LoadedMergeTreeDataPartInfoForReader>(ranges.data_part, std::make_shared<AlterConversions>()),
                                            skip_indexes.skip_index_for_top_k_filtering,
                                            ranges.ranges,
                                            top_k_filter_info->direction,
                                            false, /*access_by_mark*/
                                            reader_settings,
                                            mark_cache.get(),
                                            uncompressed_cache.get(),
                                            vector_similarity_index_cache.get());

                if (min_max_granules) /// minmax index may have not been materialized for this part, not a fatal error
                {
                    min_max_granules->getTopKMarks(top_k_filter_info->limit_n, top_k_handle_ties, parts_top_k_granules[part_index]);
                }
                top_k_elapsed_us.fetch_add(watch.elapsed(), std::memory_order_relaxed);
            }

            if (!ranges.ranges.empty() && !perform_top_k_optimization)
            {
                if (limits.max_rows || leaf_limits.max_rows)
                {
                    auto current_rows_estimate = ranges.getRowsCount();
                    size_t prev_rows_estimate = total_rows.fetch_add(current_rows_estimate, std::memory_order_relaxed);
                    size_t total_rows_estimate = current_rows_estimate + prev_rows_estimate;

                    if (query_info.trivial_limit > 0 && total_rows_estimate > query_info.trivial_limit)
                    {
                        total_rows_estimate = query_info.trivial_limit;
                    }

                    bool exceeds_limits = (limits.max_rows && total_rows_estimate > limits.max_rows)
                                       || (leaf_limits.max_rows && total_rows_estimate > leaf_limits.max_rows);

                    /// Even though we exceeded limits on parent parts, we may be able to use a projection
                    /// mark the result as unusable and return gracefully to analyze projection candidates
                    if (exceeds_limits && has_projections)
                    {
                        result.exceeded_row_limits = true;
                        return;
                    }

                    limits.check(total_rows_estimate, 0, "rows (controlled by 'max_rows_to_read' setting)", ErrorCodes::TOO_MANY_ROWS);
                    leaf_limits.check(total_rows_estimate, 0, "rows (controlled by 'max_rows_to_read_leaf' setting)", ErrorCodes::TOO_MANY_ROWS);
                }
            }
        };

        LOG_TRACE(log, "Filtering marks by primary and secondary keys");

        processPartsInParallel(parts_with_ranges.size(), num_threads, settings[Setting::use_concurrency_control] && settings[Setting::use_concurrency_control_for_indexes], [&](size_t part_index)
        {
            process_part(part_index);
            return true;
        });

    }

    /// merge top-N results if optimization is done
    const size_t sum_marks_before_top_k = parts_with_ranges.getMarksCountAllParts();
    size_t sum_marks_after_top_k = 0;
    size_t sum_parts_after_top_k = 0;
    if (perform_top_k_optimization)
    {
        std::vector<MarkRanges> top_k_granules_result;
        MergeTreeIndexBulkGranulesMinMax::getTopKMarks(top_k_filter_info->direction, top_k_filter_info->limit_n,
                                                       skip_indexes.skip_index_for_top_k_filtering->index.granularity,
                                                       top_k_handle_ties, parts_top_k_granules, top_k_granules_result);
        for (size_t part_index = 0; part_index < parts_with_ranges.size(); ++part_index)
        {
            if (!parts_top_k_granules[part_index].empty())
                parts_with_ranges[part_index].ranges = std::move(top_k_granules_result[part_index]);
            if (!parts_with_ranges[part_index].ranges.empty())
            {
                sum_parts_after_top_k++;
                sum_marks_after_top_k += parts_with_ranges[part_index].getMarksCount();
            }
        }
    }

    if (filter_context.report_index_usage)
        ProfileEvents::increment(ProfileEvents::GranulesDroppedBySkipIndexes, stats.marks_after_primary_key.load() - parts_with_ranges.getMarksCountAllParts());

    if (filter_context.report_index_usage && !query_info.is_internal && context->hasQueryContext())
    {
        auto add_used_index = [&](const auto & index)
        {
            context->getQueryContext()->addUsedDataSkippingIndex(parts_with_ranges.front().data_part->storage.getStorageID(), index->index.name);
        };

        for (auto [used, index_and_condition] : std::views::zip(stats.used_skip_indexes, skip_indexes.useful_indices))
            if (used)
                add_used_index(index_and_condition.index);

        if (perform_top_k_optimization && sum_marks_after_top_k < sum_marks_before_top_k)
            add_used_index(skip_indexes.skip_index_for_top_k_filtering);
    }

    if (metadata_snapshot->hasPrimaryKey())
    {
        LOG_DEBUG(
            log,
            "PK index has dropped {}/{} granules, it took {}ms across {} threads.",
            stats.primary_key.granules_dropped.load(),
            stats.primary_key.total_granules.load(),
            stats.primary_key.elapsed_us.load() / 1000,
            num_threads);

        auto description = key_condition->generateUnsubstituted().getDescription();

        index_stats.emplace_back(ReadFromMergeTree::IndexStat{
            .type = ReadFromMergeTree::IndexType::PrimaryKey,
            .condition = std::move(description.condition),
            .used_keys = std::move(description.used_keys),
            .num_parts_after = stats.parts_after_primary_key.load(std::memory_order_relaxed),
            .num_granules_after = stats.marks_after_primary_key.load(std::memory_order_relaxed),
            .search_algorithm = stats.primary_key.search_algorithm.load(std::memory_order_relaxed)
        });
    }

    const auto num_indices = skip_indexes.useful_indices.size();

    const auto part_stats_granularity = settings[Setting::per_part_index_stats] ? original_num_parts : 1;
    for (size_t part_index = 0; part_index < part_stats_granularity; ++part_index)
    {
        for (size_t idx = 0; idx < skip_indexes.useful_indices.size(); ++idx)
        {
            const auto & stat = stats.skip_indexes[part_index * num_indices + idx];
            const auto & index_and_condition = skip_indexes.useful_indices[index_order_at(part_index, idx)];
            const auto & index_name = index_and_condition.index->index.name;
            LOG_DEBUG(
                log,
                "Index {} has dropped {}/{} granules, it took {}ms across {} threads.",
                backQuote(index_name),
                stat.granules_dropped.load(),
                stat.total_granules.load(),
                stat.elapsed_us.load() / 1000,
                num_threads);

            std::string description = index_and_condition.index->index.type + " GRANULARITY " + std::to_string(index_and_condition.index->index.granularity);
            if (settings[Setting::per_part_index_stats])
            {
                description += " PART " + std::to_string(part_index) + "/" + std::to_string(part_stats_granularity);
                index_stats.emplace_back(ReadFromMergeTree::IndexStat{
                    .type = ReadFromMergeTree::IndexType::Skip,
                    .name = index_name,
                    .part_name = parts_with_ranges[part_index].data_part->name,
                    .description = std::move(description),
                    .condition = index_and_condition.condition_template->generateForPart(parts_with_ranges[part_index].data_part)->getDescription(),
                    .num_parts_after = stat.total_parts - stat.parts_dropped,
                    .num_granules_after = stat.total_granules - stat.granules_dropped});
            }
            else
            {
                index_stats.emplace_back(ReadFromMergeTree::IndexStat{
                    .type = ReadFromMergeTree::IndexType::Skip,
                    .name = index_name,
                    .description = std::move(description),
                    .condition = index_and_condition.condition_template->generateUnsubstituted()->getDescription(),
                    .num_parts_after = stat.total_parts - stat.parts_dropped,
                    .num_granules_after = stat.total_granules - stat.granules_dropped});
            }
        }

        if (use_skip_indexes_for_disjunctions)
        {
            index_stats.emplace_back(ReadFromMergeTree::IndexStat{
                .type = ReadFromMergeTree::IndexType::Skip,
                .name = "<Combined skip indexes>",
                .description = "Final set of granules after AND/OR processing",
                .num_parts_after = stats.parts_after_disjunctions.load(std::memory_order_relaxed),
                .num_granules_after = stats.marks_after_disjunctions.load(std::memory_order_relaxed)});
        }
    }

    if (perform_top_k_optimization)
    {
        index_stats.emplace_back(ReadFromMergeTree::IndexStat{
            .type = ReadFromMergeTree::IndexType::Skip,
            .name = skip_indexes.skip_index_for_top_k_filtering->index.name,
            .description = "Filter TopK Granules",
            .num_parts_after = sum_parts_after_top_k,
            .num_granules_after = sum_marks_after_top_k});
        LOG_DEBUG(
            log,
            "Skip index {} used for top N optimization, it took {}ms across {} threads.",
            skip_indexes.skip_index_for_top_k_filtering->index.name,
            top_k_elapsed_us.load() / 1000,
            num_threads);
    }
    /// Skip empty ranges.
    std::erase_if(
        parts_with_ranges,
        [&](const auto & part)
        {
            size_t index = &part - parts_with_ranges.data();
            if (is_final_query && use_skip_indexes_if_final_exact_mode_ && skip_index_used_in_part[index])
            {
                /// retain this part even if empty due to FINAL
                return false;
            }

            return !part.data_part || part.ranges.empty();
        });


    return parts_with_ranges;
}

MergeTreeDataSelectExecutor::RowLimits MergeTreeDataSelectExecutor::getRowLimits(
    const Context & context,
    const SelectQueryInfo & query_info)
{
    const auto & settings = context.getSettingsRef();
    RowLimits row_limits;

    /// Do not check number of read rows if we are
    /// reading in order via the sorting key with limit.
    /// In the general case, when you have a WHERE clause
    /// it's impossible to estimate number of rows precisely,
    /// because we can stop reading at any time, especially given
    /// part processing is done in multiple threads (max_threads)
    if (settings[Setting::read_overflow_mode] == OverflowMode::THROW
        && settings[Setting::max_rows_to_read]
        && !query_info.input_order_info)
        row_limits.limits = SizeLimits(settings[Setting::max_rows_to_read], 0, settings[Setting::read_overflow_mode]);

    if (context.getClientInfo().distributed_depth > 0
        && settings[Setting::read_overflow_mode_leaf] == OverflowMode::THROW
        && settings[Setting::max_rows_to_read_leaf]
        && !query_info.input_order_info)
        row_limits.leaf_limits = SizeLimits(settings[Setting::max_rows_to_read_leaf], 0, settings[Setting::read_overflow_mode_leaf]);

    return row_limits;
}

UInt64 MergeTreeDataSelectExecutor::getSkipIndexProfiledConditionHash(
    UInt64 condition_hash, const ReadFromMergeTree::Indexes & indexes, bool distributed_index_analysis)
{
    /// Without an effective skip index no exclusion depends on the index profile, so the bare key is
    /// sound. Not under distributed_index_analysis: replicas may prune with skip indexes this set lacks.
    if (indexes.skip_indexes.empty() && !distributed_index_analysis)
        return condition_hash;

    SipHash hash;
    hash.update(condition_hash);
    hash.update(indexes.use_skip_indexes);

    /// Salt with the identity of the skip indexes that index analysis actually used. This set is
    /// already the effective one: buildIndexes removes indexes disabled via ignore_data_skipping_indices,
    /// drops indexes no longer present in metadata, and leaves it empty when use_skip_indexes = 0. So
    /// any change to the running set (a different ignore list, an index dropped/added/redefined, skip
    /// indexes off) changes the key, and a query that did not run an index never reads a verdict
    /// produced by it. Each index contributes a stable identity: its name, its granularity, and the
    /// tree hash of its definition AST (type, expression, arguments). name and granularity are also
    /// folded in separately, so that the key stays correct regardless of what the tree hash covers:
    /// otherwise two indexes with the same expression and type but a different name or
    /// granularity would share a key (the partially-materialized case: a verdict produced while one
    /// index ran could be served to a query running only the other). The name is length-prefixed so
    /// distinct (name, granularity) pairs cannot collide by concatenation. Index names are unique
    /// within a table, so sorting by name is a deterministic, order-independent ordering.
    std::vector<std::tuple<String, UInt64, IASTHash>> index_identities;
    index_identities.reserve(indexes.skip_indexes.useful_indices.size());
    for (const auto & useful_index : indexes.skip_indexes.useful_indices)
        index_identities.emplace_back(
            useful_index.index->index.name,
            useful_index.index->index.granularity,
            useful_index.index->index.definition_ast->getTreeHash(/*ignore_aliases=*/true));
    std::sort(index_identities.begin(), index_identities.end(), [](const auto & l, const auto & r) { return std::get<0>(l) < std::get<0>(r); });

    hash.update(index_identities.size());
    for (const auto & [name, granularity, definition_hash] : index_identities)
    {
        hash.update(name.size());
        hash.update(name);
        hash.update(granularity);
        hash.update(definition_hash.low64);
        hash.update(definition_hash.high64);
    }

    /// use_skip_indexes_for_disjunctions changes the exclusions produced by the same indexes for OR
    /// predicates, so two queries with different effective modes must not share a key.
    hash.update(indexes.use_skip_indexes_for_disjunctions);

    return hash.get64();
}

static bool isTopKFilterFunction(const ActionsDAG::Node * node)
{
    return node->type == ActionsDAG::ActionType::FUNCTION
        && node->function_base
        && node->function_base->getName() == "__topKFilter";
}

/// Plain `SELECT ... WHERE <predicate>` (or `PREWHERE <predicate>`) entries are keyed on `<predicate>`
/// alone, so strip internal TopK nodes before probing reuse. In the WHERE DAG, `__topKFilter` no longer
/// originates from the optimizer (it is merged into the PREWHERE after the pass that builds that DAG);
/// in the PREWHERE, `buildTopKDynamicFilterPrewhere` produces `and(__topKFilter(...), <user PREWHERE>)`.
/// Returns the predicate-only node; the caller turns it into a cache key.
/// The returned node may be owned by `scratch`, which must outlive its use.
static const ActionsDAG::Node * getTopKReusePredicateOnlyNode(const ActionsDAG::Node * node, ActionsDAG & scratch)
{
    if (!node)
        return nullptr;

    if (node->type == ActionsDAG::ActionType::FUNCTION
        && node->function_base && node->function_base->getName() == "and")
    {
        std::vector<const ActionsDAG::Node *> where_children;
        where_children.reserve(node->children.size());
        for (const auto * child : node->children)
        {
            if (!isTopKFilterFunction(child))
                where_children.push_back(child);
        }

        if (where_children.empty())
            return nullptr;

        if (where_children.size() == node->children.size())
            return node;

        /// The common TopK shape is `and(__topKFilter(...), <WHERE-root>)`, where the WHERE root is a
        /// single (possibly nested `and`) node, so stripping the internal `__topKFilter` leaves exactly
        /// one child whose hash reproduces the key a plain `SELECT ... WHERE <predicate>` wrote.
        if (where_children.size() == 1)
            return where_children.front();

        /// The top-level `and` can also be flattened (`buildTopKDynamicFilterPrewhere` turns an explicit
        /// `PREWHERE a AND b` into `and(__topKFilter(...), a, b)`). A plain read keys its entries on its
        /// own `and(a, b)` node, so rebuild that node from the remaining children. It gets the default
        /// name `and(a, b)`, built from the names of the children, like the plain read's conjunction.
        FunctionOverloadResolverPtr func_builder_and
            = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
        return &scratch.addFunction(func_builder_and, std::move(where_children), {});
    }

    if (isTopKFilterFunction(node))
        return nullptr;

    return node;
}

void MergeTreeDataSelectExecutor::filterPartsByQueryConditionCache(
    RangesInDataParts & parts_with_ranges,
    const SelectQueryInfo & select_query_info,
    const std::optional<VectorSearchParameters> & vector_search_parameters,
    const std::optional<TopKFilterInfo> & top_k_filter_info,
    bool allow_top_k_prewhere_query_condition_cache,
    bool use_sampling,
    const MergeTreeData::MutationsSnapshotPtr & mutations_snapshot,
    const ReadFromMergeTree::Indexes & indexes,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & context,
    LoggerPtr log)
{
    /// A TopK-salted entry records granules that hold no row of the top N of the whole table, but
    /// `SAMPLE` computes the threshold from a subset of the rows, whose top N can lie in exactly those
    /// granules. So a sampled read consults only plain entries, which stay sound: a granule without a
    /// row matching the condition has none in any sample. The writers skip sampled reads altogether.
    const bool consult_top_k_entries = top_k_filter_info && !use_sampling;

    /// A TopK read analyzed before `installTopKDynamicFilter` has run (projection candidate analysis
    /// does that) does not have `__topKFilter` in its PREWHERE yet, but the executed read writes its
    /// entries under the PREWHERE with it. Consult under that one, or a warm query never hits them.
    PrewhereInfoPtr prewhere_info_for_cache = select_query_info.prewhere_info;
    if (consult_top_k_entries && top_k_filter_info->dynamic_filter_pending && !select_query_info.input_order_info)
    {
        if (auto with_top_k_filter = QueryPlanOptimizations::buildTopKDynamicFilterPrewhere(prewhere_info_for_cache, *top_k_filter_info))
            prewhere_info_for_cache = std::move(with_top_k_filter);
    }

    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::use_query_condition_cache]
            /// `apply_deleted_mask = 0` must return deleted rows, so it cannot reuse entries written
            /// by normal reads: those may exclude a granule whose only matching rows are deleted.
            || !settings[Setting::apply_deleted_mask]
            || (!prewhere_info_for_cache && !select_query_info.filter_actions_dag)
            || (vector_search_parameters.has_value()) /// vector search has filter in the ORDER BY
            || select_query_info.isFinal()
            /// A pending `ALTER MODIFY COLUMN` (an alter mutation) or `DROP COLUMN` / `RENAME COLUMN`
            /// (a metadata mutation) changes the values a read returns for a column name without
            /// changing the part name, so an entry recorded before the change would drop marks that
            /// match now. Only the mutations still applicable to the parts count: the snapshot also
            /// holds finished ones. The write sides are gated symmetrically (see `ReadFromMergeTree`).
            || (mutations_snapshot->hasDataMutations() || mutations_snapshot->hasPatchParts())
            || hasPendingAlterOrMetadataMutations(parts_with_ranges, mutations_snapshot)
            /// A masking policy rewrites the values this read filters without being in the mutations snapshot
            /// or the condition hash, so entries recorded by a read without the policy may drop matching marks.
            || (!parts_with_ranges.empty()
                && parts_with_ranges.front().data_part->storage.hasEnabledMaskingPolicies(context)))
        return;

    /// The query condition cache for `ORDER BY ... LIMIT n` (TopK) reads is gated behind the
    /// `use_query_condition_cache_for_top_k` setting (enabled by default). When it is off, skip the
    /// consult entirely for any read stamped as TopK — including shapes where no `__topKFilter` node
    /// is folded into the filter DAG (skip-index-only TopK, or a query with a PREWHERE), whose plain
    /// condition hash would otherwise still hit entries primed by an ordinary `SELECT ... WHERE`.
    /// The write sides are gated symmetrically (see updateQueryConditionCache, setTopKColumn and
    /// selectRangesToRead), so with the gate off a TopK read neither reads nor writes the cache.
    if (top_k_filter_info && !settings[Setting::use_query_condition_cache_for_top_k])
        return;

    QueryConditionCachePtr query_condition_cache = context->getQueryConditionCache();

    /// Each condition is looked up under two keys (see the write sides):
    ///   * the bare condition hash, holding row-level exclusions (FilterTransform,
    ///     MergeTreeSelectProcessor, object storage) which are always sound; and
    ///   * a hash salted with the effective skip-index profile that index analysis ran
    ///     (getSkipIndexProfiledConditionHash), holding the skip-index-analysis exclusions
    ///     written by ReadFromMergeTree.
    /// Skip-index exclusions can legitimately diverge from the row-level predicate (e.g. a text
    /// index with a preprocessor), so they must only be consulted by a query that ran the same set
    /// of indexes; salting the key with the running index set (and disjunction mode) guarantees a
    /// query that ran a different set (use_skip_indexes = 0, an index dropped/ignored, or a
    /// different disjunction mode) never reads them. The two verdicts are merged: a mark may be
    /// skipped iff either verdict says it does not match. This keeps the pure-QCC case
    /// (use_skip_indexes = 0 still reusing row-level entries) working while preventing the
    /// skip-index poisoning of issue #108519. TopK reads (which only get here when
    /// `use_query_condition_cache_for_top_k` is on, see the gate above) consult TopK-salted keys
    /// and also the `topk_reuse_predicate_only_hash` so plain `SELECT ... WHERE` entries can be
    /// reused; TopK-salted entries are not read otherwise.

    struct Stats
    {
        size_t total_granules = 0;
        size_t granules_dropped = 0;
    };

    const UInt64 settings_salt = queryConditionCacheSettingsSalt(context->getSettingsRef());

    auto drop_mark_ranges = [&](const ActionsDAG::Node * dag, bool apply_top_k_salt, bool prewhere_top_k_salt)
    {
        /// `size_t` (not `UInt64`) so `boost::hash_combine` binds on platforms where
        /// they differ (e.g. Apple, where `size_t` is `unsigned long` but `UInt64` is `unsigned long long`).
        size_t condition_hash = queryConditionCacheHash(dag->getHash(), settings_salt);
        size_t topk_reuse_predicate_only_hash = 0;
        bool has_topk_reuse_predicate_only_hash = false;
        /// A TopK read also reuses plain entries through the predicate-only hash below. This applies to a
        /// TopK-salted PREWHERE as well: `buildTopKDynamicFilterPrewhere` rewrites an explicit
        /// user PREWHERE to `and(__topKFilter(...), <user predicate>)`, while a plain read of the same
        /// PREWHERE records its entries under `<user predicate>` alone.
        if (apply_top_k_salt && top_k_filter_info && (prewhere_top_k_salt || top_k_filter_info->where_clause))
        {
            /// Only reuse when stripping actually recovered a predicate-only hash. Otherwise the hash
            /// would still carry `__topKFilter` (matching neither a plain `WHERE` entry nor the salted
            /// TopK entry), so probing it would just be wasted cache lookups per part.
            ActionsDAG scratch;
            if (const auto * stripped = getTopKReusePredicateOnlyNode(dag, scratch))
            {
                topk_reuse_predicate_only_hash = queryConditionCacheHash(stripped->getHash(), settings_salt);
                has_topk_reuse_predicate_only_hash = true;
            }
        }

        /// Mirror the salting done by the write paths. The WHERE writer
        /// (`updateQueryConditionCache`) folds only the TopK plan hash into the WHERE condition hash.
        /// The PREWHERE writer (`MergeTreeSelectProcessor::read`) instead folds a pre-combined salt
        /// of the TopK plan and post-PREWHERE filter hash into the PREWHERE condition hash. Preserve
        /// that nesting: `boost::hash_combine` is order-sensitive and non-associative.
        if (apply_top_k_salt && top_k_filter_info)
        {
            size_t top_k_salt = top_k_filter_info->condition_hash;
            if (prewhere_top_k_salt && select_query_info.filter_actions_dag)
                boost::hash_combine(top_k_salt, select_query_info.filter_actions_dag->getOutputs().front()->getHash());
            boost::hash_combine(condition_hash, top_k_salt);
        }

        /// The skip-index-analysis exclusions written by ReadFromMergeTree are stored under a key
        /// salted with the effective skip-index profile, computed from the same (top-k-salted)
        /// condition hash the write side used, so only a query that ran the same set of indexes
        /// consults them. See getSkipIndexProfiledConditionHash and issue #108519.
        UInt64 profiled_condition_hash
            = getSkipIndexProfiledConditionHash(condition_hash, indexes, settings[Setting::distributed_index_analysis]);
        const bool probe_profiled_condition_hash = profiled_condition_hash != condition_hash;
        const bool also_probe_topk_reuse_predicate_only_hash = has_topk_reuse_predicate_only_hash;
        const UInt64 topk_reuse_predicate_only_profiled_hash = also_probe_topk_reuse_predicate_only_hash
            ? getSkipIndexProfiledConditionHash(
                topk_reuse_predicate_only_hash, indexes, settings[Setting::distributed_index_analysis])
            : 0;
        const bool probe_topk_reuse_predicate_only_profiled_hash
            = also_probe_topk_reuse_predicate_only_hash
            && topk_reuse_predicate_only_profiled_hash != topk_reuse_predicate_only_hash;

        /// A condition with bounds can use the entries of its earlier variants with other values of
        /// the bounds (see `ConditionBounds`). Not for a TopK-salted key, whose entries depend on the
        /// TopK plan as well.
        struct EarlierBoundsVariant
        {
            UInt64 condition_hash = 0;
            UInt64 profiled_condition_hash = 0;
            std::vector<Field> values;
            /// The condition on the primary key for the band, built on first use. Without it there is no band.
            bool prepared = false;
            std::optional<ActionsDAG> band_dag;
            std::optional<KeyCondition> band;
        };
        std::optional<ConditionBounds> condition_bounds;
        std::vector<EarlierBoundsVariant> earlier_bounds_variants;
        /// Whether this execution found or wrote any entry under the hashes of this variant.
        bool has_entries_of_this_variant = false;
        const UUID table_uuid = parts_with_ranges.empty() ? UUIDHelpers::Nil : parts_with_ranges.front().data_part->storage.getStorageID().uuid;
        if (settings[Setting::use_query_condition_cache_for_changing_bounds] && !(apply_top_k_salt && top_k_filter_info))
            condition_bounds = abstractConditionBounds(dag);
        if (condition_bounds)
        {
            condition_bounds->structure_hash = queryConditionCacheHash(condition_bounds->structure_hash, settings_salt);
            for (auto & variant : query_condition_cache->getBoundsVariants(table_uuid, condition_bounds->structure_hash))
            {
                if (variant.condition_hash == condition_hash || variant.values.size() != condition_bounds->bounds.size())
                    continue;
                UInt64 variant_profiled_condition_hash
                    = getSkipIndexProfiledConditionHash(variant.condition_hash, indexes, settings[Setting::distributed_index_analysis]);
                earlier_bounds_variants.push_back({
                    .condition_hash = variant.condition_hash,
                    .profiled_condition_hash = variant_profiled_condition_hash,
                    .values = std::move(variant.values),
                    .band_dag = {},
                    .band = {},
                });
            }
        }

        /// Derive the matching marks of a part from the entries of an earlier variant: a mark that has no
        /// rows matching the earlier variant has no rows matching this one, unless it may have rows in the
        /// band. Record the derived marks under this variant as well, so that the entries of this variant
        /// stay complete for the next queries, which will use them instead of the older ones.
        auto read_earlier_bounds_variants = [&](
            const RangesInDataPart & part_with_ranges,
            const String & part_name,
            std::optional<QueryConditionCache::MatchingMarks> & row_level_marks,
            std::optional<QueryConditionCache::MatchingMarks> & skip_index_marks)
        {
            const auto & data_part = part_with_ranges.data_part;
            /// The band is checked with the primary key of the table.
            if (data_part->isProjectionPart())
                return;

            const size_t marks_count = data_part->index_granularity->getMarksCount();
            for (auto & variant : earlier_bounds_variants)
            {
                auto earlier_row_level_marks = query_condition_cache->read(table_uuid, part_name, variant.condition_hash, /*increment_profile_events=*/false);
                std::optional<QueryConditionCache::MatchingMarks> earlier_skip_index_marks;
                if (probe_profiled_condition_hash)
                    earlier_skip_index_marks = query_condition_cache->read(table_uuid, part_name, variant.profiled_condition_hash, /*increment_profile_events=*/false);
                if (!earlier_row_level_marks && !earlier_skip_index_marks)
                    continue;

                if (!variant.prepared)
                {
                    variant.prepared = true;
                    variant.band_dag = buildConditionBoundsBand(*condition_bounds, variant.values, context);
                    if (variant.band_dag)
                        variant.band.emplace(
                            ActionsDAGWithInversionPushDown(variant.band_dag->getOutputs().front(), context, /*boolean_context=*/ true),
                            context,
                            metadata_snapshot->getPrimaryKey(),
                            /*single_point_=*/ false,
                            /*skip_analysis_=*/ !settings[Setting::use_primary_key]);
                }

                /// The primary key tells nothing about the band (or must not be used), so every mark may have rows in it.
                if (variant.band && variant.band->alwaysUnknownOrTrue())
                    continue;

                MarkRanges band_ranges;
                if (variant.band)
                    band_ranges = markRangesFromPKRange(
                        part_with_ranges, metadata_snapshot, *variant.band, nullptr, nullptr, nullptr, nullptr, settings, log);

                auto derive_marks = [&](const std::optional<QueryConditionCache::MatchingMarks> & earlier_marks, UInt64 hash)
                    -> std::optional<QueryConditionCache::MatchingMarks>
                {
                    if (!earlier_marks || earlier_marks->size() != marks_count)
                        return std::nullopt;

                    QueryConditionCache::MatchingMarks marks(marks_count, true);
                    for (const auto & range : part_with_ranges.ranges)
                        for (size_t mark = range.begin; mark < range.end; ++mark)
                            marks[mark] = (*earlier_marks)[mark];
                    for (const auto & range : band_ranges)
                        std::fill(marks.begin() + range.begin, marks.begin() + range.end, true);

                    MarkRanges marks_without_matches;
                    for (size_t mark = 0; mark < marks_count; ++mark)
                    {
                        if (marks[mark])
                            continue;
                        if (!marks_without_matches.empty() && marks_without_matches.back().end == mark)
                            ++marks_without_matches.back().end;
                        else
                            marks_without_matches.emplace_back(mark, mark + 1);
                    }
                    if (!marks_without_matches.empty())
                    {
                        query_condition_cache->write(
                            table_uuid, part_name, hash, dag->result_name, marks_without_matches, marks_count, /*has_final_mark=*/ false);
                        has_entries_of_this_variant = true;
                    }

                    return marks;
                };

                row_level_marks = derive_marks(earlier_row_level_marks, condition_hash);
                skip_index_marks = derive_marks(earlier_skip_index_marks, profiled_condition_hash);
                if (row_level_marks || skip_index_marks)
                    return;
            }
        };

        Stats stats;

        auto merge_opt_marks = [](QueryConditionCache::MatchingMarks & matching_marks, const std::optional<QueryConditionCache::MatchingMarks> & marks_opt)
        {
            if (!marks_opt)
                return;
            if (matching_marks.empty())
                matching_marks = *marks_opt;
            else if (matching_marks.size() == marks_opt->size())
                for (size_t i = 0; i < matching_marks.size(); ++i)
                    matching_marks[i] = matching_marks[i] && (*marks_opt)[i];
        };

        for (auto it = parts_with_ranges.begin(); it != parts_with_ranges.end();)
        {
            auto & part_with_ranges = *it;
            stats.total_granules += part_with_ranges.getMarksCount();

            const auto & data_part = part_with_ranges.data_part;
            auto storage_id = data_part->storage.getStorageID();
            String part_name = data_part->isProjectionPart()
                ? fmt::format("{}:{}", data_part->getParentPartName(), data_part->name)
                : data_part->name;
            /// Row-level entries are sound under any profile; skip-index entries only under the
            /// matching profile. Merge the two verdicts: a mark must be read iff both say so.
            /// This is one logical cache consultation, so it must emit at most one
            /// QueryConditionCacheHits/Misses event regardless of how many keys are probed: count
            /// the hit/miss ourselves and suppress the per-read events on every lookup.
            const size_t marks_count = data_part->index_granularity->getMarksCount();
            auto read_marks = [&](UInt64 hash)
            {
                auto marks = query_condition_cache->read(storage_id.uuid, part_name, hash, /*increment_profile_events=*/false);
                /// An entry with another number of marks was written for an earlier part with the same name.
                if (marks && marks->size() != marks_count)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "The query condition cache entry for part {} has {} marks instead of {}",
                        part_name, marks->size(), marks_count);
                return marks;
            };
            auto row_level_marks_opt = read_marks(condition_hash);
            std::optional<QueryConditionCache::MatchingMarks> skip_index_marks_opt;
            if (probe_profiled_condition_hash)
                skip_index_marks_opt = read_marks(profiled_condition_hash);
            if (row_level_marks_opt || skip_index_marks_opt)
                has_entries_of_this_variant = true;
            std::optional<QueryConditionCache::MatchingMarks> topk_reuse_predicate_only_row_level_marks_opt;
            std::optional<QueryConditionCache::MatchingMarks> topk_reuse_predicate_only_skip_index_marks_opt;
            if (also_probe_topk_reuse_predicate_only_hash)
            {
                topk_reuse_predicate_only_row_level_marks_opt = read_marks(topk_reuse_predicate_only_hash);
                if (probe_topk_reuse_predicate_only_profiled_hash)
                    topk_reuse_predicate_only_skip_index_marks_opt = read_marks(topk_reuse_predicate_only_profiled_hash);
            }
            if (!row_level_marks_opt && !skip_index_marks_opt
                && !topk_reuse_predicate_only_row_level_marks_opt && !topk_reuse_predicate_only_skip_index_marks_opt
                && !earlier_bounds_variants.empty())
                read_earlier_bounds_variants(part_with_ranges, part_name, row_level_marks_opt, skip_index_marks_opt);
            if (!row_level_marks_opt && !skip_index_marks_opt
                && !topk_reuse_predicate_only_row_level_marks_opt && !topk_reuse_predicate_only_skip_index_marks_opt)
            {
                ProfileEvents::increment(ProfileEvents::QueryConditionCacheMisses);
                ++it;
                continue;
            }
            ProfileEvents::increment(ProfileEvents::QueryConditionCacheHits);

            QueryConditionCache::MatchingMarks matching_marks;
            merge_opt_marks(matching_marks, row_level_marks_opt);
            merge_opt_marks(matching_marks, skip_index_marks_opt);
            /// TopK WHERE reads may also hit predicate-only entries written by plain
            /// `SELECT ... WHERE`; AND-merge them with the TopK-salted verdicts above.
            merge_opt_marks(matching_marks, topk_reuse_predicate_only_row_level_marks_opt);
            merge_opt_marks(matching_marks, topk_reuse_predicate_only_skip_index_marks_opt);

            MarkRanges ranges;
            const auto & part = it->data_part;
            size_t min_marks_for_seek = roundRowsOrBytesToMarks(
                settings[Setting::merge_tree_min_rows_for_seek],
                settings[Setting::merge_tree_min_bytes_for_seek],
                part->index_granularity_info.fixed_index_granularity,
                part->index_granularity_info.index_granularity_bytes);

            for (const auto & mark_range : part_with_ranges.ranges)
            {
                size_t begin = mark_range.begin;
                for (size_t mark_it = begin; mark_it < mark_range.end;)
                {
                    if (!matching_marks[mark_it])
                    {
                        if (mark_it == begin)
                        {
                            /// mark_range.begin -> 0 0 0 1 x x x x. Need to skip starting zeros.
                            ++stats.granules_dropped;
                            ++begin;
                            ++mark_it;
                        }
                        else
                        {
                            size_t end = mark_it;
                            for (; end < mark_range.end && !matching_marks[end]; ++end)
                                ;

                            if (min_marks_for_seek && end != mark_range.end && end - mark_it <= min_marks_for_seek)
                            {
                                /// x x x 1 1 1 0 0 1 x x x. And gap is small enough to merge, skip gap.
                                mark_it = end + 1;
                            }
                            else
                            {
                                /// Case1: x x x 1 1 1 0 0 1 x x x. Gap is too big to merge, do not merge
                                /// Case2: x x x 1 1 1 0 0 0 0 -> mark_range.end. Reach the end of range, do not merge
                                stats.granules_dropped += end - mark_it;
                                ranges.emplace_back(begin, mark_it);
                                begin = end;

                                if (end == mark_range.end)
                                    break;

                                mark_it = end + 1;
                            }
                        }
                    }
                    else
                        ++mark_it;
                }

                if (begin != mark_range.begin && begin != mark_range.end)
                    ranges.emplace_back(begin, mark_range.end);
                else if (begin == mark_range.begin)
                    ranges.emplace_back(begin, mark_range.end);
            }

            if (ranges.empty())
                it = parts_with_ranges.erase(it);
            else
            {
                part_with_ranges.ranges = std::move(ranges);
                ++it;
            }
        }

        /// The writers of this query store their entries under this variant. A `SAMPLE` read does not
        /// write any (see `ReadFromMergeTree::initializePipeline`, where `use_query_condition_cache` is
        /// turned off for it), so remember its variant only if it has entries already: the history keeps
        /// a few variants per condition, and a variant without entries would push out a useful one.
        if (condition_bounds && (!use_sampling || has_entries_of_this_variant))
            query_condition_cache->addBoundsVariant(table_uuid, condition_bounds->structure_hash, {condition_hash, condition_bounds->values()});

        return stats;
    };

    if (const auto & prewhere_info = prewhere_info_for_cache)
    {
        for (const auto * outputs : prewhere_info->prewhere_actions.getOutputs())
        {
            if (outputs->result_name == prewhere_info->prewhere_column_name)
            {
                /// Salt exactly when the PREWHERE write path does (see `MergeTreeSelectProcessor::read`):
                /// a PREWHERE containing the dynamic `__topKFilter` records its granule drops under a
                /// key salted with the TopK plan parameters, while a deterministic user PREWHERE on a
                /// TopK-stamped read keeps writing plain entries shared with non-TopK queries.
                const bool apply_top_k_salt = top_k_filter_info && !VirtualColumnUtils::isDeterministic(outputs);
                /// The threshold is derived from rows passing the post-PREWHERE filter. It cannot
                /// be reused when that filter is non-deterministic, even if its structural hash is
                /// unchanged between executions.
                bool consult_salted = apply_top_k_salt;
                if (apply_top_k_salt && (!allow_top_k_prewhere_query_condition_cache
                    || (select_query_info.filter_actions_dag
                    && !VirtualColumnUtils::isDeterministicAllowingTopKFilter(select_query_info.filter_actions_dag->getOutputs().front()))
                    ))
                    consult_salted = false;
                /// The dynamic `TopK` threshold is computed after row policies are applied, but these
                /// `PREWHERE` cache entries are shared across users. The write path already avoids
                /// recording row-policy-filtered marks; also avoid reusing marks recorded by an
                /// unrestricted user before a restrictive policy gets a chance to filter rows.
                if (apply_top_k_salt && select_query_info.row_level_filter)
                    consult_salted = false;
                if (apply_top_k_salt && !consult_top_k_entries)
                    consult_salted = false;

                /// Entries written by plain reads of the user PREWHERE predicate (without `__topKFilter`)
                /// only record granules with no row matching that predicate, so they stay sound for any
                /// TopK read, also when the TopK-salted entries above cannot be consulted.
                const ActionsDAG::Node * prewhere_node = outputs;
                ActionsDAG scratch;
                if (apply_top_k_salt && !consult_salted)
                {
                    prewhere_node = getTopKReusePredicateOnlyNode(outputs, scratch);
                    if (!prewhere_node)
                        break;
                }
                auto stats = drop_mark_ranges(prewhere_node, consult_salted, /*prewhere_top_k_salt=*/consult_salted);
                LOG_DEBUG(log,
                        "Query condition cache has dropped {}/{} granules for PREWHERE condition {}.",
                        stats.granules_dropped,
                        stats.total_granules,
                        prewhere_info->prewhere_column_name);
                break;
            }
        }
    }

    /// A row policy needs no extra guard here: `optimizePrimaryKeyConditionAndLimit` ANDs it into
    /// `filter_actions_dag`, so a restricted read keys on a different condition than an unrestricted one.
    if (const auto & filter_actions_dag = select_query_info.filter_actions_dag)
    {
        const auto * output = filter_actions_dag->getOutputs().front();
        /// Reaching this point with a TopK read implies `use_query_condition_cache_for_top_k` is on
        /// (the gate returns early above otherwise), so the WHERE consult key is always partitioned
        /// by the TopK plan (with the predicate-only reuse path) for TopK reads, unless they sample.
        auto stats = drop_mark_ranges(output, /*apply_top_k_salt=*/!use_sampling, /*prewhere_top_k_salt=*/false);
        LOG_DEBUG(log,
                "Query condition cache has dropped {}/{} granules for WHERE condition {}.",
                stats.granules_dropped,
                stats.total_granules,
                filter_actions_dag->getOutputs().front()->result_name);
    }
}

ReadFromMergeTree::AnalysisResultPtr MergeTreeDataSelectExecutor::estimateNumMarksToRead(
    RangesInDataParts parts,
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot,
    const Names & column_names_to_return,
    const StorageMetadataPtr & metadata_snapshot,
    const SelectQueryInfo & query_info,
    const std::optional<TopKFilterInfo> & top_k_filter_info,
    ContextPtr context,
    size_t num_streams,
    PartitionIdToMaxBlockPtr max_block_numbers_to_read,
    bool use_query_condition_cache,
    bool allow_top_k_prewhere_query_condition_cache,
    bool stop_at_first_match) const
{
    size_t total_parts = parts.size();
    if (total_parts == 0)
        return std::make_shared<ReadFromMergeTree::AnalysisResult>();

    std::optional<ReadFromMergeTree::Indexes> indexes;
    return ReadFromMergeTree::selectRangesToRead(
        parts,
        mutations_snapshot,
        std::nullopt,
        top_k_filter_info,
        metadata_snapshot,
        query_info,
        context,
        num_streams,
        max_block_numbers_to_read,
        data,
        data_settings,
        column_names_to_return,
        log,
        indexes,
        /*index_read_tasks=*/ {},
        /*find_exact_ranges*/false,
        /*is_parallel_reading_from_replicas*/false,
        use_query_condition_cache,
        allow_top_k_prewhere_query_condition_cache,
        /*supports_skip_indexes_on_data_read*/false,
        /*check_row_limits=*/true,
        /*skip_ranges_analysis=*/false,
        /*report_index_usage=*/true,
        stop_at_first_match);
}

QueryPlanStepPtr MergeTreeDataSelectExecutor::readFromParts(
    RangesInDataPartsPtr parts,
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot,
    const Names & column_names_to_return,
    const StorageSnapshotPtr & storage_snapshot,
    const SelectQueryInfo & query_info,
    ContextPtr context,
    const UInt64 max_block_size,
    const size_t num_streams,
    PartitionIdToMaxBlockPtr max_block_numbers_to_read,
    ReadFromMergeTree::AnalysisResultPtr merge_tree_select_result_ptr,
    bool enable_parallel_reading,
    std::shared_ptr<ParallelReadingExtension> extension_,
    bool build_empty_step_for_distributed_read) const
{
    /// If merge_tree_select_result_ptr != nullptr, we use analyzed result so parts will always be empty.
    if (merge_tree_select_result_ptr)
    {
        if (merge_tree_select_result_ptr->parts_with_ranges.empty())
            return {};
    }
    else if (!parts)
        return {};
    /// A deserialized bucketed read still needs a step when this replica's snapshot is empty;
    /// initializePipeline resolves it to an empty read, or to a retryable divergence error when the
    /// coordinator pinned bucket marks to parts this replica does not have.
    else if (parts->empty() && !build_empty_step_for_distributed_read)
        return {};

    std::optional<MergeTreeAllRangesCallback> all_ranges_callback;
    std::optional<MergeTreeReadTaskCallback> read_task_callback;
    if (extension_)
    {
        all_ranges_callback = extension_->getAllRangesCallback();
        read_task_callback = extension_->getReadTaskCallback();
    }
    else if (enable_parallel_reading)
    {
        /// A coordinated read reaching here without an extension is one this replica executes itself, so
        /// the coordinator callbacks are the ones the protocol handler put in the query context.
        all_ranges_callback = context->getMergeTreeAllRangesCallback();
        read_task_callback = context->getMergeTreeReadTaskCallback();
    }

    return std::make_unique<ReadFromMergeTree>(
        parts,
        std::move(mutations_snapshot),
        column_names_to_return,
        data,
        data_settings,
        query_info,
        storage_snapshot,
        context,
        max_block_size,
        num_streams,
        max_block_numbers_to_read,
        log,
        merge_tree_select_result_ptr,
        enable_parallel_reading,
        std::move(all_ranges_callback),
        std::move(read_task_callback),
        extension_ ? std::optional(extension_->getNumberOfCurrentReplica()) : std::nullopt);
}


/// Marks are placed whenever threshold on rows or bytes is met.
/// So we have to return the number of marks on whatever estimate is higher - by rows or by bytes.
size_t MergeTreeDataSelectExecutor::roundRowsOrBytesToMarks(
    size_t rows_setting,
    size_t bytes_setting,
    size_t rows_granularity,
    size_t bytes_granularity)
{
    /// Round up without `x + granularity - 1`, which wraps around for a setting close to the maximum.
    size_t res = rows_setting / rows_granularity + (rows_setting % rows_granularity != 0);

    if (bytes_granularity == 0)
        return res;
    return std::max(res, bytes_setting / bytes_granularity + (bytes_setting % bytes_granularity != 0));
}

/// Same as roundRowsOrBytesToMarks() but do not return more then max_marks
size_t MergeTreeDataSelectExecutor::minMarksForConcurrentRead(
    size_t rows_setting, size_t bytes_setting, size_t rows_granularity, size_t bytes_granularity, size_t min_marks, size_t max_marks)
{
    size_t marks = 1;

    /// The granularity is zero, or `rows_setting + rows_granularity` would overflow.
    if (rows_granularity == 0 || rows_setting > std::numeric_limits<size_t>::max() - rows_granularity)
        marks = max_marks;
    else if (rows_setting)
        marks = (rows_setting + rows_granularity - 1) / rows_granularity;

    if (bytes_granularity)
    {
        /// `bytes_setting + bytes_granularity` would overflow.
        if (bytes_setting > std::numeric_limits<size_t>::max() - bytes_granularity)
            marks = max_marks;
        else if (bytes_setting)
            marks = std::max(marks, (bytes_setting + bytes_granularity - 1) / bytes_granularity);
    }
    return std::max(marks, min_marks);
}

/// Calculates a set of mark ranges, that could possibly contain keys, required by condition.
/// In other words, it removes subranges from whole range, that definitely could not contain required keys.
/// If @exact_ranges is not null, fill it with ranges containing marks of fully matched records.
MarkRanges MergeTreeDataSelectExecutor::markRangesFromPKRange(
    const RangesInDataPart & part_with_ranges,
    const StorageMetadataPtr & metadata_snapshot,
    const KeyCondition & key_condition,
    const KeyCondition * part_offset_condition,
    const KeyCondition * total_offset_condition,
    MarkRanges * exact_ranges,
    const std::vector<std::optional<size_t>> * pk_to_minmax_slot,
    const Settings & settings,
    LoggerPtr log,
    bool stop_at_first_match,
    QueryStatus * query_status)
{
    return markRangesFromPKRange(
        part_with_ranges.data_part,
        part_with_ranges.ranges,
        part_with_ranges.part_starting_offset_in_query,
        metadata_snapshot,
        key_condition,
        part_offset_condition,
        total_offset_condition,
        exact_ranges,
        pk_to_minmax_slot,
        settings,
        log,
        stop_at_first_match,
        query_status);
}

MarkRanges MergeTreeDataSelectExecutor::markRangesFromPKRange(
    const MergeTreeData::DataPartPtr & part,
    const MarkRanges & part_ranges,
    size_t part_starting_offset_in_query,
    const StorageMetadataPtr & metadata_snapshot,
    const KeyCondition & key_condition,
    const KeyCondition * part_offset_condition,
    const KeyCondition * total_offset_condition,
    MarkRanges * exact_ranges,
    const std::vector<std::optional<size_t>> * pk_to_minmax_slot,
    const Settings & settings,
    LoggerPtr log,
    bool stop_at_first_match,
    QueryStatus * query_status)
{
    return markRangesFromPKRange(
        LoadedMergeTreeDataPartInfoForReader(part, /*alter_conversions_=*/ nullptr),
        part_ranges,
        part_starting_offset_in_query,
        metadata_snapshot,
        key_condition,
        part_offset_condition,
        total_offset_condition,
        exact_ranges,
        pk_to_minmax_slot,
        settings,
        log,
        stop_at_first_match,
        query_status);
}

MarkRanges MergeTreeDataSelectExecutor::markRangesFromPKRange(
    const IMergeTreeDataPartInfoForReader & part,
    const MarkRanges & part_ranges,
    size_t part_starting_offset_in_query,
    const StorageMetadataPtr & metadata_snapshot,
    const KeyCondition & key_condition,
    const KeyCondition * part_offset_condition,
    const KeyCondition * total_offset_condition,
    MarkRanges * exact_ranges,
    const std::vector<std::optional<size_t>> * pk_to_minmax_slot,
    const Settings & settings,
    LoggerPtr log,
    bool stop_at_first_match,
    QueryStatus * query_status)
{
    MarkRanges res;

    size_t marks_count = part.getIndexGranularity().getMarksCount();
    if (marks_count == 0)
        return res;

    bool key_condition_useful = !key_condition.alwaysUnknownOrTrue();
    bool part_offset_condition_useful = part_offset_condition && !part_offset_condition->alwaysUnknownOrTrue();
    bool total_offset_condition_useful = total_offset_condition && !total_offset_condition->alwaysUnknownOrTrue();

    /// If index is not used.
    if (!key_condition_useful && !part_offset_condition_useful && !total_offset_condition_useful)
        return part_ranges;

    /// If conditions are relaxed, don't fill exact ranges.
    if (key_condition.isRelaxed() || (part_offset_condition && part_offset_condition->isRelaxed())
        || (total_offset_condition && total_offset_condition->isRelaxed()))
        exact_ranges = nullptr;

    const auto & primary_key = metadata_snapshot->getPrimaryKey();

    /// Neither are there exact ranges when a nested `NULL` or `NaN` of a key value costs every range its
    /// `can_be_false` claim. The search would otherwise trim the boundary marks of a continuous range and
    /// then find the interior marks not exact either, which looks like an inconsistent `KeyCondition`.
    if (exact_ranges && key_condition.mayClaimNestedNullOrNaN(primary_key.data_types))
        exact_ranges = nullptr;

    /// The columns are unnamed, because `KeyCondition` names the function results it caches in this block.
    auto index_columns = std::make_shared<ColumnsWithTypeAndName>();

    /// Which key columns are reverse-sorted.
    const KeyOrder & key_order = key_condition.getKeyOrder();
    chassert(key_order.matchesPrefix(metadata_snapshot->getSortingKey().reverse_flags, primary_key.column_names.size()));

    const auto index = part.getIndexPtr();
    const bool use_sparse_pk_representation
        = settings[Setting::use_lightweight_primary_key_index_analysis];

    /// If until index 4 of PK key columns is used in the filter, then used_key_prefix_size would be 5.
    /// There is no need to process later key columns.
    const size_t used_key_prefix_size = key_condition.getUsedKeyPrefixSize();

    /// Whether every key column the filter references has per-mark values in the in-memory primary index.
    /// A part may hold only a prefix of the key in memory (see the `MergeTree` setting
    /// `primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns`). The key columns beyond that
    /// prefix are analysed as constant coordinates over the whole universe, or over the part's partition
    /// minmax bound, instead of the actual per-mark values, which relaxes the analysis: a granule that the
    /// index cannot distinguish may still contain rows the filter rejects. The exact-range invariant below
    /// therefore only holds when the index resolves the whole used prefix.
    /// Only consulted by the debug-only consistency check on the exact ranges.
    [[maybe_unused]] const bool used_key_prefix_loaded_in_memory = used_key_prefix_size <= index->size();

    /// Do not touch the part's minmax index unless some key column the filter uses has a partition-minmax
    /// bound to consume: `getMinMaxIndex` may lazy-load `minmax_*.idx` from disk, and a bound at a key
    /// position the filter never references cannot affect the analysis. The minmax index may also be
    /// absent or uninitialized (e.g. for projection parts); such a part has no usable bounds either.
    const bool partition_bound_usable = pk_to_minmax_slot
        && std::any_of(pk_to_minmax_slot->begin(),
                       pk_to_minmax_slot->begin() + std::min(pk_to_minmax_slot->size(), used_key_prefix_size),
                       [](const auto & slot) { return slot.has_value(); });
    const auto part_minmax_index = partition_bound_usable ? part.getMinMaxIndex() : nullptr;
    const bool part_has_minmax_index = part_minmax_index && part_minmax_index->initialized;

    /// Number of leading primary key columns covered by the index analysis (`index_bounds` has one entry
    /// per such column). For the sparse representation this is the in-memory index prefix extended to the
    /// deepest used column with a partition-minmax bound; for the non-sparse one it is all key columns of
    /// the condition.
    size_t num_analyzed_key_columns = 0;

    /// Non-sparse representation that includes all columns whether Filter needs or not
    DataTypes key_types;
    size_t used_key_size = 0;
    std::vector<FieldRef> index_left;
    std::vector<FieldRef> index_right;

    /// Sparse representation that includes only columns that Filter needs
    std::vector<size_t> used_key_indices;
    size_t sparse_keys_size = 0;

    /// The part of the filter's used key prefix that is loaded in the in-memory index, i.e. the leading key
    /// columns with per-mark values (`index_columns` holds exactly these; `equal_boundaries_mask` covers
    /// exactly these). Key columns in [num_used_prefix_key_columns_loaded_in_memory, num_analyzed_key_columns)
    /// have no per-mark values: they are analysed via their partition-minmax bound (see `index_bounds` below)
    /// as constant coordinates.
    size_t num_used_prefix_key_columns_loaded_in_memory = 0;

    /// Number of leading `used_key_indices` entries that refer to key columns loaded in the in-memory index;
    /// only these get per-mark values in `sparse_key_left`/`sparse_key_right`.
    size_t num_sparse_keys_loaded_in_memory = 0;
    std::vector<FieldRef> sparse_key_left;
    std::vector<FieldRef> sparse_key_right;
    DataTypes sparse_key_types;
    std::vector<UInt8> equal_boundaries_mask;
    bool sparse_condition_can_be_true = true;

    if (use_sparse_pk_representation)
    {
        /// If earlier columns have high cardinality, then later columns may not be loaded
        const size_t num_index_columns_loaded = index->size();

        /// Do not process more columns than needed
        num_used_prefix_key_columns_loaded_in_memory = std::min(used_key_prefix_size, num_index_columns_loaded);

        //// Get PK columns potentially used in `KeyCondition` Filter
        used_key_indices = key_condition.getUsedColumnsInOrder();

        const auto has_partition_bound = [&](size_t idx)
        {
            chassert(!pk_to_minmax_slot || idx < pk_to_minmax_slot->size());
            return part_has_minmax_index && (*pk_to_minmax_slot)[idx].has_value();
        };

        /// A key column used by the filter that is not loaded in the in-memory index but is bounded by the part's
        /// partition minmax can still be analysed: it becomes a constant coordinate whose range is that bound (see
        /// `index_bounds` below). Cover the deepest such column so the bound is not lost. `used_key_indices` is
        /// ascending, so the last match is the deepest; it never exceeds `used_key_prefix_size` because the column
        /// is, by definition, referenced by the filter.
        size_t partition_bounded_prefix = 0;
        for (size_t used_column : used_key_indices)
            if (has_partition_bound(used_column))
                partition_bounded_prefix = used_column + 1;

        num_analyzed_key_columns = std::max(partition_bounded_prefix, num_used_prefix_key_columns_loaded_in_memory);

        for (size_t i = 0; i < num_used_prefix_key_columns_loaded_in_memory; ++i)
        {
            chassert(i < index->size());
            chassert(index->at(i));
            index_columns->emplace_back(index->at(i), primary_key.data_types[i], "");
        }

        /// Keep used_key_indices entries that are loaded, plus unloaded ones covered by a partition-minmax bound.
        used_key_indices.erase(
            std::remove_if(
                used_key_indices.begin(),
                used_key_indices.end(),
                [&](size_t idx) { return idx >= num_used_prefix_key_columns_loaded_in_memory && !has_partition_bound(idx); }),
            used_key_indices.end());

        /// Now we create sparse arrays for efficient processing in `KeyCondition`. The goal is to only send the information
        /// that is needed and avoid creation of `FieldRef`, `Range` both of which under the hood uses Field which are very slow.
        /// In the event of long PK, this can become extremely slow.
        /// So in the sparse form, we only have keys which are used in `KeyCondition` by some RPN element and are
        /// either loaded into memory or bounded by the part's partition minmax.
        sparse_keys_size = used_key_indices.size();

        /// Only the loaded sparse columns (a leading subsequence, since `used_key_indices` is ascending) have
        /// per-mark boundary values. The trailing constant-coordinate columns are handled inside `KeyCondition`
        /// via `index_bounds`, so nothing is written for them per mark range.
        num_sparse_keys_loaded_in_memory = static_cast<size_t>(
            std::lower_bound(used_key_indices.begin(), used_key_indices.end(), num_used_prefix_key_columns_loaded_in_memory)
            - used_key_indices.begin());

        sparse_key_left.resize(num_sparse_keys_loaded_in_memory);
        sparse_key_right.resize(num_sparse_keys_loaded_in_memory);

        /// Datatypes are always same regardless of `MarkRange`, so we construct it only once.
        sparse_key_types.reserve(sparse_keys_size);
        for (size_t sparse_pos = 0; sparse_pos < sparse_keys_size; ++sparse_pos)
        {
            size_t key_col = used_key_indices[sparse_pos];
            sparse_key_types.emplace_back(primary_key.data_types[key_col]);
        }

        /// Equality bitmap for the key columns present in the in-memory index (not only sparse):
        /// `equal_boundaries_mask[i] = (left_key_i == right_key_i)`
        /// For intermediate key columns that are not used by KeyCondition, we still need to know if their left and right
        /// marks are the same or not to properly construct all hyperrectangles. However, this is extremely fast because
        /// for intermediate columns we never create `Range`, `FieldRef`, or `Field` in `KeyCondition`.
        equal_boundaries_mask.resize(num_used_prefix_key_columns_loaded_in_memory);

        if (sparse_keys_size == 0 && key_condition_useful)
        {
            const BoolMask mask = key_condition.checkInRange(
                used_key_indices, sparse_key_left.data(), sparse_key_right.data(), sparse_key_types, primary_key.data_types,
                /*equal_boundaries_mask=*/ {}, /*initial_mask=*/ {}, /*key_bounds=*/ nullptr);
            sparse_condition_can_be_true = mask.can_be_true;
        }
    }
    else
    {
        num_analyzed_key_columns = key_condition.getNumKeyColumns();
        if (num_analyzed_key_columns > 0)
        {
            for (size_t i = 0; i < num_analyzed_key_columns; ++i)
            {
                if (i < index->size())
                    index_columns->emplace_back(index->at(i), primary_key.data_types[i], "");
                else
                    /// The column of the primary key was not loaded in memory - we'll skip it.
                    index_columns->emplace_back();

                key_types.emplace_back(primary_key.data_types[i]);
            }
        }

        used_key_size = num_analyzed_key_columns;
        index_left.resize(used_key_size);
        index_right.resize(used_key_size);
    }

    /// If there are no monotonic functions, there is no need to save block reference.
    /// Passing explicit field to FieldRef allows to optimize ranges and shows better performance.
    std::function<void(size_t, size_t, FieldRef &)> create_field_ref;
    if (key_condition.hasMonotonicFunctionsChain())
    {
        create_field_ref = [index_columns](size_t row, size_t column, FieldRef & field)
        {
            field = {index_columns.get(), row, column};
            // NULL_LAST
            if (field.isNull())
                field = POSITIVE_INFINITY;
        };
    }
    else
    {
        create_field_ref = [index_columns](size_t row, size_t column, FieldRef & field)
        {
            chassert((*index_columns)[column].column);
            (*index_columns)[column].column->get(row, field);
            // NULL_LAST
            if (field.isNull())
                field = POSITIVE_INFINITY;
        };
    }

    /// A key value that holds a NULL nested in a `Tuple` is not comparable in `Field` order the way the
    /// key column is stored: the key stores a nested NULL above every value of its element (the same
    /// `+inf` a flat `Nullable` NULL is mapped to), while `Field` orders `Null` below every value. Such a
    /// bound therefore comes out in `Field` order below where the key stores it. For the lower bound in
    /// value space this only widens the range. The upper bound is widened to `+inf` by `KeyCondition`
    /// where it is compared in `Field` order (a set is compared in the key's own order and needs no
    /// widening). That is not enough where a granule spans the boundary between non-NULL and NULL
    /// values: the upper bound then comes out below the lower one, and the range of the granule looks
    /// empty before any comparison is made. Only such a pair is replaced - by the extremes of its own
    /// sides, which claim nothing about the column. Returns whether the pair was replaced: a replaced
    /// pair no longer stands for the equal boundaries `equal_boundaries_mask` reports.
    /// Set once an upper bound holds a nested NULL: the mark ranges then no longer follow the
    /// condition's own continuity, because a granule the condition describes as wholly matching may
    /// hold rows the filter rejects. Only the exactness of the analysis is affected - a widened bound
    /// claims nothing about the column, so it can only widen `can_be_true`.
    bool boundary_pair_inexact = false;

    auto repair_boundary_pair = [&key_order, &boundary_pair_inexact](size_t column, FieldRef & left, FieldRef & right)
    {
        /// Boundaries follow the storage order of the column: values ascend unless the column does not.
        const bool reversed = key_order.isReversed(column);
        if (!KeyCondition::fieldHasNullInside(reversed ? left : right))
            return false;

        boundary_pair_inexact = true;

        const bool ordered = reversed ? !(left < right) : !(right < left);
        if (ordered)
            return false;

        left = key_order.physicalStartExtreme(column);
        right = key_order.physicalEndExtreme(column);
        return true;
    };

    /// For index columns that are also covered by the part's partition minmax index, use minmax bounds
    /// instead of (-inf, +inf). The same bounds are consulted by the full and the sparse key representation.
    /// Indexed by full primary key position (not by sparse position), so the sparse path can look up the
    /// bound of a key column by its key index. For key columns without per-mark values (not loaded in the
    /// in-memory index) these bounds are the only information: `KeyCondition` analyses them as constant
    /// coordinates whose range is the bound.
    /// Partition minmax index is always stored in value-ascending order, so key column direction does not matter here.
    Hyperrectangle index_bounds;
    index_bounds.reserve(num_analyzed_key_columns);
    for (size_t i = 0; i < num_analyzed_key_columns; ++i)
        index_bounds.push_back(Range::createWholeUniverseTypeAware(primary_key.data_types[i]));

    /// pk_to_minmax_slot maps each PK column to its slot in the part's partition-minmax index.
    if (part_has_minmax_index)
    {
        const auto & hyperrectangle = part_minmax_index->hyperrectangle;
        for (size_t i = 0; i < num_analyzed_key_columns; ++i)
        {
            const auto slot = (*pk_to_minmax_slot)[i];
            if (slot)
                index_bounds[i] = hyperrectangle[*slot];
        }
    }

    /// For _part_offset and _part virtual columns
    DataTypes part_offset_types
        = {make_intrusive<DataTypeUInt64>(), make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>())};
    std::vector<FieldRef> part_offset_left(2);
    std::vector<FieldRef> part_offset_right(2);

    /// The conditions that `check_in_range` evaluates. The generic exclusion search may replace them, see below.
    const KeyCondition * checked_key_condition = &key_condition;
    const KeyCondition * checked_part_offset_condition = part_offset_condition;
    const KeyCondition * checked_total_offset_condition = total_offset_condition;

    const String & part_name = part.isProjectionPart() ? fmt::format("{}.{}", part.getPartName(), part.getParentPartName()) : part.getPartName();

    auto check_in_range = [&](const MarkRange & range, BoolMask initial_mask = {})
    {
        auto check_key_condition = [&]() -> BoolMask
        {
            if (!key_condition_useful)
                return BoolMask(true, true);

            if (use_sparse_pk_representation)
            {
                /// No analysed key column: the mask does not depend on the range.
                if (sparse_keys_size == 0)
                    return BoolMask(sparse_condition_can_be_true, true);

                if (range.end == marks_count)
                {
                    /// Last mark: the boundary at the unknown physical end of the part is the column's
                    /// directional extreme. The boundaries are known to be equal only when the range
                    /// starts with a NULL and NULLs are stored physically last on the column — then the
                    /// column is NULL up to the end of the part (NULL's value-space stand-in, +inf,
                    /// equals the extreme). A non-nullable column is never NULL, so its boundaries are
                    /// never known to be equal.
                    for (size_t i = 0; i < num_used_prefix_key_columns_loaded_in_memory; ++i)
                    {
                        const auto & col = (*index_columns)[i].column;
                        chassert(col);
                        equal_boundaries_mask[i] = col->isNullAt(range.begin) && key_order.nullsAreStoredLast(i);
                    }

                    for (size_t sparse_pos = 0; sparse_pos < num_sparse_keys_loaded_in_memory; ++sparse_pos)
                    {
                        const size_t key_col = used_key_indices[sparse_pos];
                        create_field_ref(range.begin, key_col, sparse_key_left[sparse_pos]);
                        sparse_key_right[sparse_pos] = key_order.physicalEndExtreme(key_col);
                        /// On a descending column the upper bound is the left one, which can hold a nested NULL.
                        if (unlikely(repair_boundary_pair(key_col, sparse_key_left[sparse_pos], sparse_key_right[sparse_pos]))
                            && key_col < equal_boundaries_mask.size())
                            equal_boundaries_mask[key_col] = false;
                    }
                }
                else
                {
                    /// Non-final mark: compare PK index values at range.begin and range.end for all loaded key columns.
                    for (size_t i = 0; i < num_used_prefix_key_columns_loaded_in_memory; ++i)
                    {
                        const auto & col = (*index_columns)[i].column;

                        chassert(col);

                        equal_boundaries_mask[i] = (col->compareAt(range.begin, range.end, *col, 1) == 0);
                    }

                    /// Build left/right boundaries only for used loaded key columns. The trailing
                    /// constant-coordinate columns need no per-range values: `KeyCondition` takes their
                    /// range from `index_bounds` once per call.
                    for (size_t sparse_pos = 0; sparse_pos < num_sparse_keys_loaded_in_memory; ++sparse_pos)
                    {
                        const size_t key_col = used_key_indices[sparse_pos];
                        create_field_ref(range.begin, key_col, sparse_key_left[sparse_pos]);
                        create_field_ref(range.end, key_col, sparse_key_right[sparse_pos]);
                        if (unlikely(repair_boundary_pair(key_col, sparse_key_left[sparse_pos], sparse_key_right[sparse_pos]))
                            && key_col < equal_boundaries_mask.size())
                            equal_boundaries_mask[key_col] = false;
                    }
                }

                return checked_key_condition->checkInRange(
                    used_key_indices,
                    sparse_key_left.data(),
                    sparse_key_right.data(),
                    sparse_key_types,
                    primary_key.data_types,
                    equal_boundaries_mask,
                    initial_mask,
                    &index_bounds);
            }

            if (range.end == marks_count)
            {
                for (size_t i = 0; i < used_key_size; ++i)
                {
                    if ((*index_columns)[i].column)
                    {
                        create_field_ref(range.begin, i, index_left[i]);
                        /// The value at the unknown physical end of the part is the directional extreme.
                        index_right[i] = key_order.physicalEndExtreme(i);
                        repair_boundary_pair(i, index_left[i], index_right[i]);
                    }
                    else
                    {
                        /// Key column not loaded in the in-memory index: unknown at both boundaries.
                        /// The (start, end) extreme pair makes the decomposition take the whole
                        /// universe at this column, a safe over-approximation.
                        index_left[i] = key_order.physicalStartExtreme(i);
                        index_right[i] = key_order.physicalEndExtreme(i);
                    }
                }
            }
            else
            {
                for (size_t i = 0; i < used_key_size; ++i)
                {
                    if ((*index_columns)[i].column)
                    {
                        create_field_ref(range.begin, i, index_left[i]);
                        create_field_ref(range.end, i, index_right[i]);
                        repair_boundary_pair(i, index_left[i], index_right[i]);
                    }
                    else
                    {
                        index_left[i] = key_order.physicalStartExtreme(i);
                        index_right[i] = key_order.physicalEndExtreme(i);
                    }
                }
            }

            /// Nothing records the sorting key a part was written with, so its index can contradict the declared one.
            if (key_order.compareTuples(index_left.data(), index_right.data(), used_key_size) > 0)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Part {} is not sorted by the sorting key declared by this table: in the declared order its primary key "
                    "value at mark {} is greater than the value at mark {}",
                    part_name,
                    range.begin,
                    range.end);

            return checked_key_condition->checkInRange(
                used_key_size, index_left.data(), index_right.data(), key_types, initial_mask, &index_bounds);
        };

        auto check_part_offset_condition = [&]()
        {
            auto begin = part.getIndexGranularity().getMarkStartingRow(range.begin);
            auto end = part.getIndexGranularity().getMarkStartingRow(range.end) - 1;
            if (begin > end)
            {
                /// Empty mark (final mark)
                return BoolMask(false, true);
            }

            part_offset_left[0] = begin;
            part_offset_right[0] = end;

            part_offset_left[1] = part.getPartName();
            part_offset_right[1] = part.getPartName();

            return checked_part_offset_condition->checkInRange(
                2, part_offset_left.data(), part_offset_right.data(), part_offset_types, initial_mask);
        };

        auto check_total_offset_condition = [&]()
        {
            auto begin = part.getIndexGranularity().getMarkStartingRow(range.begin);
            auto end = part.getIndexGranularity().getMarkStartingRow(range.end) - 1;
            if (begin > end)
            {
                /// Empty mark (final mark)
                return BoolMask(false, true);
            }

            part_offset_left[0] = begin + part_starting_offset_in_query;
            part_offset_right[0] = end + part_starting_offset_in_query;
            return checked_total_offset_condition->checkInRange(
                1, part_offset_left.data(), part_offset_right.data(), part_offset_types, initial_mask);
        };

        BoolMask result(true, false);

        if (key_condition_useful)
            result = result & check_key_condition();

        if (part_offset_condition_useful)
            result = result & check_part_offset_condition();

        if (total_offset_condition_useful)
            result = result & check_total_offset_condition();

        return result;
    };

    bool key_condition_exact_range = !key_condition_useful || key_condition.matchesExactContinuousRange();
    bool part_offset_condition_exact_range = !part_offset_condition_useful || part_offset_condition->matchesExactContinuousRange();
    bool total_offset_condition_exact_range = !total_offset_condition_useful || total_offset_condition->matchesExactContinuousRange();

    if (!key_condition_exact_range || !part_offset_condition_exact_range || !total_offset_condition_exact_range)
    {
        // Do exclusion search, where we drop ranges that do not match

        if (settings[Setting::merge_tree_coarse_index_granularity] <= 1)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Setting merge_tree_coarse_index_granularity should be greater than 1");

        size_t min_marks_for_seek = roundRowsOrBytesToMarks(
            settings[Setting::merge_tree_min_rows_for_seek],
            settings[Setting::merge_tree_min_bytes_for_seek],
            part.getIndexGranularityInfo().fixed_index_granularity,
            part.getIndexGranularityInfo().index_granularity_bytes);

        /// Set when the query reaches its execution deadline with `timeout_overflow_mode = 'break'`: `checkTimeLimit`
        /// returns false instead of throwing, and the search accepts the remaining ranges whole.
        bool deadline_reached = false;

        GenericExclusionSearchSettings search_settings
        {
            .coarse_index_granularity = settings[Setting::merge_tree_coarse_index_granularity],
            .max_steps = settings[Setting::merge_tree_generic_exclusion_search_max_steps],
            .min_marks_for_seek = min_marks_for_seek,
            .stop_at_first_match = stop_at_first_match,
            .stop_requested = &deadline_reached,
        };

        FailPointInjection::pauseFailPoint(FailPoints::pause_before_primary_key_exclusion_search);

        /// A single part can take a long time to analyze. Check the cancellation flag at each probe,
        /// but amortize the clock and mutex in `checkTimeLimit` when the query is still running.
        static constexpr size_t probes_per_time_limit_check = 256;
        size_t probes = 0;
        auto check_range_with_cancellation = [&](const MarkRange & mark_range)
        {
            if (query_status)
            {
                const bool need_time_limit_check = query_status->isKilled() || probes % probes_per_time_limit_check == 0;
                ++probes;
                if (need_time_limit_check && !query_status->checkTimeLimit())
                {
                    /// The range is not evaluated: the search accepts it whole and not as an exact range.
                    deadline_reached = true;
                    return BoolMask(true, true);
                }
            }
            return check_in_range(mark_range, BoolMask());
        };

        GenericExclusionSearchResult search_result;
        std::list<KeyCondition> substituted_conditions;

        if (exact_ranges)
        {
            search_result = genericExclusionSearch(
                part_ranges,
                check_range_with_cancellation,
                search_settings,
                /*collect_exact_ranges=*/ true);

            *exact_ranges = std::move(search_result.exact_ranges);
        }
        else
        {
            /// Without exact ranges only `can_be_true` matters, so the atoms that cannot be evaluated may be assumed true.
            /// Then a range where no subrange can be excluded is certainly true, and the search does not split it.
            if (checked_key_condition && checked_key_condition->hasUnknownAtoms())
            {
                auto substituted = checked_key_condition->createWithUnknownAtomsAssumedTrue();
                checked_key_condition = &substituted_conditions.emplace_back(std::move(substituted));
            }

            if (checked_part_offset_condition && checked_part_offset_condition->hasUnknownAtoms())
            {
                auto substituted = checked_part_offset_condition->createWithUnknownAtomsAssumedTrue();
                checked_part_offset_condition = &substituted_conditions.emplace_back(std::move(substituted));
            }

            if (checked_total_offset_condition && checked_total_offset_condition->hasUnknownAtoms())
            {
                auto substituted = checked_total_offset_condition->createWithUnknownAtomsAssumedTrue();
                checked_total_offset_condition = &substituted_conditions.emplace_back(std::move(substituted));
            }

            search_result = genericExclusionSearch(
                part_ranges,
                check_range_with_cancellation,
                search_settings,
                /*collect_exact_ranges=*/ false);
        }

        res = std::move(search_result.ranges);
        res.search_algorithm = MarkRanges::SearchAlgorithm::GenericExclusionSearch;
        ProfileEvents::increment(ProfileEvents::IndexGenericExclusionSearchAlgorithm);
        if (search_result.reached_step_limit)
            ProfileEvents::increment(ProfileEvents::IndexGenericExclusionSearchStepLimitReached);
        LOG_TRACE(
            log,
            "Used generic exclusion search {}over index for part {} with {} steps{}{}",
            exact_ranges ? "with exact ranges " : "",
            part_name,
            search_result.num_steps,
            search_result.reached_step_limit ? " (step limit reached, remaining ranges were accepted without further splitting)" : "",
            search_result.stopped ? " (execution deadline reached, remaining ranges were accepted without checks)" : "");

        if (query_status)
            query_status->checkTimeLimit();
    }
    else
    {
        /// In case when SELECT's predicate defines a single continuous interval of keys,
        /// we can use binary search algorithm to find the left and right endpoint key marks of such interval.
        /// The returned value is the minimum range of marks, containing all keys for which KeyCondition holds

        res.search_algorithm = MarkRanges::SearchAlgorithm::BinarySearch;
        ProfileEvents::increment(ProfileEvents::IndexBinarySearchAlgorithm);
        LOG_TEST(log, "Running binary search on index range for part {} ({} marks)", part_name, marks_count);

        size_t steps = 0;

        for (const auto & part_range : part_ranges)
        {
            MarkRange result_range{};

            /// Invariant: !check_in_range(part_range.begin..searched_left).can_be_true
            ///             check_in_range(part_range.begin..searched_right).can_be_true
            /// (part_range.end + 1 is a sentinel out-of-bounds index, such that by definition
            ///  check_in_range(x..part_range.end+1).can_be_true is true. The binary search will never
            ///  actually call check_in_range with this out-of-bounds index.)
            /// If the condition is not true anywhere, we'll end up with searched_left == part_range.end.
            size_t searched_left = part_range.begin;
            size_t searched_right = part_range.end + 1;

            while (searched_left + 1 < searched_right)
            {
                const size_t middle = (searched_left + searched_right) / 2;
                MarkRange range(0, middle);
                if (check_in_range(range, BoolMask::consider_only_can_be_true).can_be_true)
                    searched_right = middle;
                else
                    searched_left = middle;
                ++steps;
            }
            result_range.begin = searched_left;
            LOG_TEST(log, "Found (LEFT) boundary mark: {}", searched_left);

            /// Invariant:  check_in_range(searched_left..part_range.end).can_be_true
            ///            !check_in_range(searched_right..part_range.end).can_be_true
            /// (Except if searched_left was initially already equal to part_range.end.)
            searched_right = part_range.end;
            while (searched_left + 1 < searched_right)
            {
                const size_t middle = (searched_left + searched_right) / 2;
                MarkRange range(middle, part_range.end);
                if (check_in_range(range, BoolMask::consider_only_can_be_true).can_be_true)
                    searched_left = middle;
                else
                    searched_right = middle;
                ++steps;
            }
            result_range.end = searched_right;
            LOG_TEST(log, "Found (RIGHT) boundary mark: {}", searched_right);

            if (result_range.begin < result_range.end)
            {
                res.emplace_back(result_range);

                if (exact_ranges)
                {
                    auto result_exact_range = result_range;
                    if (result_exact_range.begin < result_exact_range.end &&
                        check_in_range({result_exact_range.begin, result_exact_range.begin + 1}, BoolMask::consider_only_can_be_false).can_be_false)
                        ++result_exact_range.begin;

                    if (result_exact_range.begin < result_exact_range.end &&
                        check_in_range({result_exact_range.end - 1, result_exact_range.end}, BoolMask::consider_only_can_be_false).can_be_false)
                        --result_exact_range.end;

                    if (result_exact_range.begin < result_exact_range.end)
                    {
                        const size_t num_unevaluable_before = KeyCondition::getNumUnevaluableChainApplications();
                        const bool exact_range_can_be_false
                            = check_in_range(result_exact_range, BoolMask::consider_only_can_be_false).can_be_false;
                        /// A monotonic function chain that could not be evaluated on the range answers "unknown":
                        /// an over-approximation that supports no exactness claim and contradicts none either.
                        const bool exact_range_unevaluable
                            = KeyCondition::getNumUnevaluableChainApplications() != num_unevaluable_before;

                        if (exact_range_unevaluable)
                        {
                            /// Neither an exact range nor an inconsistency.
                        }
                        else if (exact_range_can_be_false)
                        {
                            /// key_condition.matchesExactContinuousRange returned true, but the
                            /// range doesn't seem to be continuous. Something's broken - most likely a
                            /// function reported inaccurate monotonicity (see the issue below).
                            ///
                            /// Log every participating condition (the key condition as well as the optional
                            /// _part_offset and total-offset conditions), the part and the offending mark ranges
                            /// before throwing, so the occurrence (typically found by a stress test or the fuzzer)
                            /// is actionable. check_in_range combines all useful conditions, so any of them could
                            /// be the culprit - in particular, a bad _part_offset / total-offset condition can trip
                            /// this branch while the primary key_condition is empty or unrelated.
                            /// The thrown message is deliberately kept constant: CI derives the failure's name
                            /// from the exception's format string, so the details go to the log instead of the
                            /// message to keep failures grouped under a single stable name.
                            ///
                            /// The check only means something when the in-memory index resolves every key column
                            /// the filter uses. Otherwise the unloaded columns were analysed as constant
                            /// coordinates, so an interior granule can legitimately hold rows the filter rejects
                            /// even though the condition itself describes one continuous key range - the exact
                            /// range is then simply dropped, the same as in a release build.
                            /// TODO: Remove the #ifndef and always throw after
                            ///       https://github.com/ClickHouse/ClickHouse/issues/90461 is fixed.
                            /// An upper bound holding a nested NULL breaks the same assumption in its own
                            /// way: it is widened to `+inf`, so an interior granule of a continuous range
                            /// is no longer claimed to match wholly.
#ifndef NDEBUG
                            if (used_key_prefix_loaded_in_memory && !boundary_pair_inexact)
                            {
                                auto describe_condition = [](const KeyCondition & condition)
                                {
                                    return fmt::format("(relaxed: {}): {}", condition.isRelaxed(), condition.toString());
                                };

                                String conditions_description = fmt::format(
                                    "key condition (useful: {}) {}", key_condition_useful, describe_condition(key_condition));
                                if (part_offset_condition_useful)
                                    conditions_description
                                        += fmt::format("; part offset condition {}", describe_condition(*part_offset_condition));
                                if (total_offset_condition_useful)
                                    conditions_description
                                        += fmt::format("; total offset condition {}", describe_condition(*total_offset_condition));

                                LOG_ERROR(
                                    log,
                                    "Inconsistent KeyCondition behavior: matchesExactContinuousRange() reported an exact "
                                    "continuous range, but the mark range [{}, {}) (exact subrange [{}, {})) of part {} is "
                                    "not exactly continuous. This is most likely caused by a function reporting inaccurate "
                                    "monotonicity (see https://github.com/ClickHouse/ClickHouse/issues/90461). "
                                    "Participating conditions: {}",
                                    result_range.begin, result_range.end,
                                    result_exact_range.begin, result_exact_range.end,
                                    part_name,
                                    conditions_description);
                                throw Exception(ErrorCodes::LOGICAL_ERROR, "Inconsistent KeyCondition behavior");
                            }
#endif
                        }
                        else
                        {
                            exact_ranges->emplace_back(std::move(result_exact_range));
                        }
                    }
                }
            }
        }

        LOG_TRACE(
            log, "Found {} range {}in {} steps", res.empty() ? "empty" : "continuous", exact_ranges ? "with exact range " : "", steps);
    }

    return res;
}

std::pair<MarkRanges, RangesInDataPartReadHints> MergeTreeDataSelectExecutor::filterMarksUsingIndex(
    MergeTreeIndexPtr index_helper,
    MergeTreeIndexConditionPtr condition,
    const IndexReadTask * index_read_task,
    const KeyCondition * key_condition_rpn_template,
    const MergeTreeDataPartInfoForReaderPtr & part_info,
    const MarkRanges & ranges,
    const RangesInDataPartReadHints & in_read_hints,
    const MergeTreeReaderSettings & reader_settings,
    MarkCache * mark_cache,
    UncompressedCache * uncompressed_cache,
    VectorSimilarityIndexCache * vector_similarity_index_cache,
    bool use_skip_indexes_for_disjunctions,
    PartialDisjunctionResult & partial_disjunction_result,
    const QueryStatusPtr & query_status,
    LoggerPtr log,
    std::unique_ptr<MergeTreeIndexReader> * kept_reader)
{
    /// A reader kept between calls is only created for an index whose file the part has.
    if (!(kept_reader && *kept_reader) && !index_helper->getDeserializedFormat(*part_info, index_helper->getFileName()))
    {
        LOG_DEBUG(log, "File for index {} does not exist ({}.*). Skipping it.", backQuote(index_helper->index.name),
            (fs::path(part_info->getDataPartStorage()->getFullPath()) / index_helper->getFileName()).string());
        return {ranges, in_read_hints};
    }

    auto skip_index_granularity = index_helper->index.granularity;
    const auto & index_granularity = part_info->getIndexGranularity();

    /// Whether we should use a more optimal filtering. The decision depends on the whole part and not on the ranges
    /// of this call, so that the calls for the tasks of one part agree.
    bool bulk_filtering = reader_settings.secondary_indices_enable_bulk_filtering
        && index_helper->supportsBulkFiltering()
        && condition->useBulkFilteringForPart(index_granularity.getMarksCountForSkipIndex(skip_index_granularity))
        && (!use_skip_indexes_for_disjunctions || condition->bulkFilteringPreservesPartialDisjunctions());
    size_t marks_count = index_granularity.getMarksCountWithoutFinal();

    const auto & index_granularity_info = part_info->getIndexGranularityInfo();
    const size_t min_marks_for_seek = roundRowsOrBytesToMarks(
        reader_settings.merge_tree_min_rows_for_seek,
        reader_settings.merge_tree_min_bytes_for_seek,
        index_granularity_info.fixed_index_granularity,
        index_granularity_info.index_granularity_bytes);

    /// The vector similarity index can only be used if the PK did not prune some ranges within the part.
    /// (the vector index is built on the entire part).
    const bool all_match  = (marks_count == ranges.getNumberOfMarks());
    if (index_helper->isVectorSimilarityIndex() && !all_match)
    {
        return {ranges, in_read_hints};
    }

    MarkRanges index_ranges;
    for (const auto & range : ranges)
    {
        /// The end rounds up without forming the sum, which wraps when the granularity is close to the maximum of size_t.
        MarkRange index_range(
                range.begin / skip_index_granularity,
                range.end / skip_index_granularity + (range.end % skip_index_granularity != 0));
        index_ranges.push_back(index_range);
    }

    /// A kept reader is created over the granules of the first call, as a reader of one call would be: the size of what it
    /// reads chooses the buffers, e.g. direct I/O for a large read. Later calls extend how far it reads.
    std::unique_ptr<MergeTreeIndexReader> own_reader;
    auto & reader_ptr = kept_reader ? *kept_reader : own_reader;
    if (!reader_ptr)
        reader_ptr = std::make_unique<MergeTreeIndexReader>(
            index_helper, part_info,
            index_granularity.getMarksCountForSkipIndex(skip_index_granularity),
            index_ranges,
            mark_cache,
            uncompressed_cache,
            vector_similarity_index_cache,
            reader_settings,
            /*interruptible_marks_read=*/ true);
    else
        reader_ptr->adjustRightMark(getLastMark(index_ranges));
    MergeTreeIndexReader & reader = *reader_ptr;

    MarkRanges res;
    size_t ranges_size = ranges.size();
    RangesInDataPartReadHints read_hints = in_read_hints;
    if (index_helper->isVectorSimilarityIndex())
        read_hints.vector_search_results.reset();

    auto create_update_partial_disjunction_result_fn = [&](size_t range_begin) -> KeyCondition::UpdatePartialDisjunctionResultFn
    {
        if (use_skip_indexes_for_disjunctions && key_condition_rpn_template)
        {
            /// One bit per element of the RPN template per mark.
            const size_t rpn_size = key_condition_rpn_template->getRPN().size();
            return [range_begin, rpn_size, &partial_disjunction_result](size_t position, bool element_result, bool is_unknown)
            {
                /// Index conditions may have extra condition-local RPN nodes after rewrites.
                /// `mergePartialResultsForDisjunctions` reads only positions from
                /// `key_condition_rpn_template`, so leave extra positions at the default.
                if (is_unknown || position >= rpn_size)
                    return;

                const auto bit_index = partial_disjunction_result.bitIndex(range_begin, rpn_size, position);
                if (bit_index >= partial_disjunction_result.bits.size())
                {
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Partial disjunction result bit index {} is out of range, bitset size: {}, mark: {}, first mark: {}, position: {}",
                        bit_index, partial_disjunction_result.bits.size(), range_begin, partial_disjunction_result.first_mark, position);
                }

                partial_disjunction_result.bits[bit_index] = element_result;
            };
        }
        return nullptr;
    };

    if (index_helper->isTextIndex())
    {
        MergeTreeIndexGranulePtr granule;
        /// The ranges are passed even when they cover the whole part: the cost of the pattern scan is weighed against them.
        reader.read(0, condition.get(), granule, &ranges, index_read_task);
        auto & granule_text = assert_cast<MergeTreeIndexGranuleText &>(*granule);

        auto may_be_true_on_range = [&](size_t mark_begin, size_t mark_end, auto && disjunction_result_fn) -> bool
        {
            size_t row_begin = index_granularity.getMarkStartingRow(mark_begin);
            size_t row_end = index_granularity.getMarkStartingRow(mark_end);

            if (row_begin == row_end)
                return false;

            granule_text.setCurrentRange(RowsRange(row_begin, row_end - 1));
            return condition->mayBeTrueOnGranule(granule, disjunction_result_fn);
        };

        if (use_skip_indexes_for_disjunctions && key_condition_rpn_template)
        {
            /// The disjunction analysis needs partial results for every mark, so check all marks one by one.
            for (const auto & range : ranges)
            {
                for (size_t mark = range.begin; mark < range.end; ++mark)
                {
                    if (may_be_true_on_range(mark, mark + 1, create_update_partial_disjunction_result_fn(mark)))
                    {
                        if (res.empty() || mark - res.back().end > min_marks_for_seek)
                            res.push_back(MarkRange(mark, mark + 1));
                        else
                            res.back().end = mark + 1;
                    }
                }
            }
        }
        else
        {
            /// The per-query checks in mayBeTrueOnGranule are monotone with respect to the row range:
            /// if the condition cannot be true on a range, it cannot be true on any of its subranges.
            /// So run an exclusion search like for the primary key: it drops a whole range as soon
            /// as the check proves that the range has no matches and descends into subranges otherwise.

            if (reader_settings.merge_tree_coarse_index_granularity <= 1)
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Setting merge_tree_coarse_index_granularity should be greater than 1");

            GenericExclusionSearchSettings search_settings
            {
                .coarse_index_granularity = reader_settings.merge_tree_coarse_index_granularity,
                .max_steps = reader_settings.merge_tree_generic_exclusion_search_max_steps,
                .min_marks_for_seek = min_marks_for_seek,
            };

            auto check_in_range = [&may_be_true_on_range](const MarkRange & mark_range)
            {
                return BoolMask(may_be_true_on_range(mark_range.begin, mark_range.end, nullptr), true);
            };

            auto search_result = genericExclusionSearch(ranges, check_in_range, search_settings, /*collect_exact_ranges=*/ false);
            res = std::move(search_result.ranges);

            ProfileEvents::increment(ProfileEvents::TextIndexGenericExclusionSearchAlgorithm);
            if (search_result.reached_step_limit)
                ProfileEvents::increment(ProfileEvents::TextIndexGenericExclusionSearchStepLimitReached);

            LOG_TRACE(
                log,
                "Used generic exclusion search over text index for part {} with {} steps{}",
                part_info->getPartName(),
                search_result.num_steps,
                search_result.reached_step_limit ? " (step limit reached, remaining ranges were accepted without further splitting)" : "");
        }

        read_hints.index_granules[index_helper->index.name] = std::move(granule);
    }
    else if (bulk_filtering)
    {
        /// Granules are evaluated in batches. A batch is not tied to one index range: when an earlier index
        /// or the primary key leaves the ranges fragmented, it collects the granules of many ranges, so the
        /// number of evaluations of the condition depends on the number of granules and not on the number of
        /// ranges. `batchCapacity` bounds a `minmax` batch by both `max_block_size` and the size of the
        /// bounds in bytes. A `set` batch is limited by the number of values across its granules.
        const size_t max_granules_in_batch = reader_settings.bulk_filtering_chunk_size;

        /// Bulk evaluation does not write the per-atom bits for partial-disjunction merging. Report a rejected
        /// granule instead: a later index may restore its marks by merging the ranges across a seek gap, and
        /// the final merge must still exclude them.
        const bool report_rejected_granules = use_skip_indexes_for_disjunctions && key_condition_rpn_template;

        /// The granules of a batch are numbered densely from zero in the order they are read, because they
        /// are not consecutive index marks once the batch spans several ranges. A segment maps a run of
        /// these numbers back to the index marks of one range.
        struct BatchSegment
        {
            size_t range_idx;
            size_t index_mark_begin;
            size_t num_granules;
        };
        VectorWithMemoryTracking<BatchSegment> batch_segments;
        MergeTreeIndexBulkGranulesPtr batch_granules;
        size_t num_granules_in_batch = 0;

        auto filter_batch = [&]
        {
            /// Observable signal that the vectorized bulk path was actually taken for this
            /// part (as opposed to silently falling back to the per-granule scalar path).
            ProfileEvents::increment(ProfileEvents::IndexBulkFilteringEvaluatedGranules, num_granules_in_batch);
            ProfileEvents::increment(ProfileEvents::IndexBulkFilteringBatches);

            /// Granule numbers are visited in ascending order, so the segment is found by moving forward.
            size_t segment_idx = 0;
            size_t segment_first_granule = 0;
            auto data_range_of = [&](size_t granule_num)
            {
                while (granule_num >= segment_first_granule + batch_segments[segment_idx].num_granules)
                {
                    segment_first_granule += batch_segments[segment_idx].num_granules;
                    ++segment_idx;
                }
                const BatchSegment & segment = batch_segments[segment_idx];
                const size_t index_mark = segment.index_mark_begin + (granule_num - segment_first_granule);
                return MarkRange(
                    std::max(ranges[segment.range_idx].begin, index_mark * skip_index_granularity),
                    std::min(ranges[segment.range_idx].end, (index_mark + 1) * skip_index_granularity));
            };

            auto report_rejected = [&](size_t granule_num_begin, size_t granule_num_end)
            {
                if (!report_rejected_granules)
                    return;
                for (size_t granule_num = granule_num_begin; granule_num < granule_num_end; ++granule_num)
                {
                    const MarkRange data_range = data_range_of(granule_num);
                    for (size_t mark = data_range.begin; mark < data_range.end; ++mark)
                        condition->reportBulkRejectedGranule(create_update_partial_disjunction_result_fn(mark));
                }
            };

            /// `getPossibleGranules` returns granule numbers in ascending order.
            size_t next_granule_num = 0;
            for (size_t granule_num : condition->getPossibleGranules(batch_granules))
            {
                report_rejected(next_granule_num, granule_num);
                next_granule_num = granule_num + 1;

                const MarkRange data_range = data_range_of(granule_num);
                if (res.empty() || data_range.begin - res.back().end > min_marks_for_seek)
                    res.push_back(data_range);
                else
                    res.back().end = data_range.end;
            }
            report_rejected(next_granule_num, num_granules_in_batch);

            /// Release the memory of the batch before the next one starts.
            batch_granules.reset();
            batch_segments.clear();
            num_granules_in_batch = 0;
        };

        for (size_t i = 0; i < ranges_size; ++i)
        {
            const MarkRange & index_range = index_ranges[i];
            size_t index_mark = index_range.begin;
            while (index_mark < index_range.end)
            {
                if (query_status)
                    query_status->throwIfKilled();

                if (!batch_granules)
                    batch_granules = index_helper->createIndexBulkGranules();

                /// Not zero: a full batch is evaluated right after the read that filled it.
                const size_t capacity = batch_granules->batchCapacity(max_granules_in_batch);
                const size_t granules_read = reader.readRange(
                    index_mark, std::min(index_range.end - index_mark, capacity), num_granules_in_batch, *batch_granules);

                batch_segments.push_back({i, index_mark, granules_read});
                num_granules_in_batch += granules_read;
                index_mark += granules_read;

                if (batch_granules->batchCapacity(max_granules_in_batch) == 0)
                    filter_batch();
            }
        }
        if (num_granules_in_batch)
            filter_batch();
    }
    else
    {
        /// Some granules can cover two or more ranges,
        /// this variable is stored to avoid reading the same granule twice.
        /// A kept reader lends its granule object, so that each call does not create one. A vector similarity granule
        /// can be owned by its cache, so it is never reused.
        MergeTreeIndexGranulePtr own_granule;
        MergeTreeIndexGranulePtr & granule = kept_reader && !index_helper->isVectorSimilarityIndex()
            ? reader.getReusableGranule() : own_granule;
        bool granule_read = false;
        size_t last_index_mark = 0;
        const bool is_vector_similarity_index = index_helper->isVectorSimilarityIndex();

        for (size_t i = 0; i < ranges_size; ++i)
        {
            const MarkRange & index_range = index_ranges[i];

            for (size_t index_mark = index_range.begin; index_mark < index_range.end; ++index_mark)
            {
                if (query_status)
                    query_status->throwIfKilled();

                if (index_mark != index_range.begin || !granule_read || last_index_mark != index_range.begin)
                {
                    reader.read(index_mark, condition.get(), granule, /*readable_ranges=*/ nullptr, /*index_read_task=*/ nullptr);
                    granule_read = true;
                }

                if (is_vector_similarity_index)
                {
                    auto vector_search_results = condition->calculateApproximateNearestNeighbors(granule);

                    /// We need to sort the result ranges ascendingly
                    auto rows = vector_search_results.rows;
                    std::sort(rows.begin(), rows.end());

                    /// The row numbers are read from the index file, so they can be anything if the file is damaged.
                    const size_t first_mark = index_mark * skip_index_granularity;
                    const size_t rows_in_index_granule = index_granularity.getRowsCountInRange(
                        first_mark, std::min<size_t>(marks_count, first_mark + skip_index_granularity));
                    if (!rows.empty() && rows.back() >= rows_in_index_granule)
                        throw Exception(
                            ErrorCodes::INCORRECT_DATA,
                            "Vector similarity index {} returned row {}, but its granule has {} rows. Please drop the index and create it again.",
                            backQuote(index_helper->index.name), rows.back(), rows_in_index_granule);
#ifndef NDEBUG
                    /// Duplicates should in theory not be possible but better be safe than sorry ...
                    const bool has_duplicates = std::adjacent_find(rows.begin(), rows.end()) != rows.end();
                    if (has_duplicates)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Usearch returned duplicate row numbers");
#endif
                    if (!vector_search_results.distances.has_value())
                    {
                        read_hints = {};
                    }
                    else
                    {
                        const auto & distances = vector_search_results.distances.value();
                        if (vector_search_results.rows.size() != distances.size())
                            throw Exception(
                                ErrorCodes::LOGICAL_ERROR,
                                "Vector search read hints size mismatch: {} row offsets and {} distances",
                                vector_search_results.rows.size(),
                                distances.size());

                        auto & accumulated_results = read_hints.vector_search_results;
                        if (!accumulated_results.has_value())
                            accumulated_results.emplace();
                        if (!accumulated_results->distances.has_value())
                            accumulated_results->distances.emplace();

                        const size_t first_row_in_index_granule = index_granularity.getMarkStartingRow(index_mark * skip_index_granularity);
                        for (size_t result_pos = 0; result_pos < vector_search_results.rows.size(); ++result_pos)
                        {
                            accumulated_results->rows.push_back(first_row_in_index_granule + vector_search_results.rows[result_pos]);
                            accumulated_results->distances->push_back(distances[result_pos]);
                        }
                    }

                    for (auto row : rows)
                    {
                        size_t num_marks = index_granularity.countMarksForRows(index_mark * skip_index_granularity, row);

                        MarkRange data_range(
                            std::max(ranges[i].begin, (index_mark * skip_index_granularity) + num_marks),
                            std::min(ranges[i].end, (index_mark * skip_index_granularity) + num_marks + 1));

                        if (!res.empty() && data_range.end == res.back().end)
                            /// Vector search may return >1 hit within the same granule/mark. Don't add to the result twice.
                            continue;

                        if (res.empty() || data_range.begin - res.back().end > min_marks_for_seek)
                            res.push_back(data_range);
                        else
                            res.back().end = data_range.end;
                    }
                }
                else
                {
                    size_t range_begin = std::max(ranges[i].begin, index_mark * skip_index_granularity);
                    bool may_be_true = condition->mayBeTrueOnGranule(granule, create_update_partial_disjunction_result_fn(range_begin));

                    if (!may_be_true)
                        continue;

                    MarkRange data_range(
                        std::max(ranges[i].begin, index_mark * skip_index_granularity),
                        std::min(ranges[i].end, (index_mark + 1) * skip_index_granularity));

                    if (res.empty() || data_range.begin - res.back().end > min_marks_for_seek)
                        res.push_back(data_range);
                    else
                        res.back().end = data_range.end;
                }
            }

            last_index_mark = index_range.end - 1;
        }
    }

    return {res, read_hints};
}

RangesInDataParts MergeTreeDataSelectExecutor::selectPartsToRead(
    const RangesInDataParts & parts,
    const std::optional<std::unordered_set<String>> & part_values,
    const ConditionTemplate<KeyCondition>::Ptr & minmax_idx_condition,
    const DataTypes & minmax_columns_types,
    const std::optional<PartitionPruner> & partition_pruner,
    const PartitionIdToMaxBlock * max_block_numbers_to_read,
    PartFilterCounters & counters,
    QueryStatusPtr query_status)
{
    RangesInDataParts res_parts;

    for (const auto & prev_part : parts)
    {
        const auto & part_or_projection = prev_part.data_part;
        const auto * part = part_or_projection->isProjectionPart() ? part_or_projection->getParentPart() : part_or_projection.get();
        const auto num_granules = part_or_projection->index_granularity->getMarksCountWithoutFinal();

        if (query_status)
            query_status->checkTimeLimit();

        if (part_values && !part_values->contains(part->name))
            continue;

        if (part->isEmpty())
            continue;

        if (max_block_numbers_to_read)
        {
            auto blocks_iterator = max_block_numbers_to_read->find(part->info.getPartitionId());
            if (blocks_iterator == max_block_numbers_to_read->end() || part->info.max_block > blocks_iterator->second)
                continue;
        }

        counters.num_initial_selected_parts += 1;
        counters.num_initial_selected_granules += num_granules;

        /// hyperrectangle must come from the part whose metadata built the condition.
        if (minmax_idx_condition && !minmax_idx_condition->generateForPart(part_or_projection).checkInHyperrectangle(part_or_projection->getMinMaxIndex()->hyperrectangle, minmax_columns_types).can_be_true)
            continue;

        counters.num_parts_after_minmax += 1;
        counters.num_granules_after_minmax += num_granules;

        if (partition_pruner)
        {
            if (partition_pruner->canBePruned(*part))
                continue;
        }

        counters.num_parts_after_partition_pruner += 1;
        counters.num_granules_after_partition_pruner += num_granules;

        res_parts.push_back(prev_part);
    }
    return res_parts;
}

/// Read and return index granules from a minmax index.
MergeTreeIndexBulkGranulesMinMaxPtr MergeTreeDataSelectExecutor::getMinMaxIndexGranules(
    const MergeTreeDataPartInfoForReaderPtr & part_info,
    MergeTreeIndexPtr skip_index_minmax,
    const MarkRanges & ranges,
    int direction,
    bool access_by_mark,
    const MergeTreeReaderSettings & reader_settings,
    MarkCache * mark_cache,
    UncompressedCache * uncompressed_cache,
    VectorSimilarityIndexCache * vector_similarity_index_cache)
{
    if (!skip_index_minmax->getDeserializedFormat(*part_info, skip_index_minmax->getFileName()))
    {
        return nullptr;
    }

    auto skip_index_granularity = skip_index_minmax->index.granularity;
    const auto & index_granularity = part_info->getIndexGranularity();
    auto part_marks_count = index_granularity.getMarksCountWithoutFinal();

    MarkRanges index_ranges;
    for (const auto & range : ranges)
    {
        /// The end rounds up without forming the sum, which wraps when the granularity is close to the maximum of size_t.
        MarkRange index_range(
            range.begin / skip_index_granularity,
            range.end / skip_index_granularity + (range.end % skip_index_granularity != 0));
        index_ranges.push_back(index_range);
    }

    MergeTreeIndexReader reader(
            skip_index_minmax,
            part_info,
            index_granularity.getMarksCountForSkipIndex(skip_index_granularity),
            index_ranges,
            mark_cache,
            uncompressed_cache,
            vector_similarity_index_cache,
            reader_settings,
            /*interruptible_marks_read=*/ true);

    auto min_max_granules = std::make_shared<MergeTreeIndexBulkGranulesMinMax>(skip_index_minmax->index.name,
                                    skip_index_minmax->index.sample_block, skip_index_granularity, direction,
                                    index_ranges.getNumberOfMarks(), part_marks_count, access_by_mark);
    auto bulk_granules = std::dynamic_pointer_cast<IMergeTreeIndexBulkGranules>(min_max_granules);

    /// Adjacent ranges can share an index granule, and each read appends all of its marks, so read every granule once.
    std::optional<size_t> last_read_index_mark;
    for (auto index_range : index_ranges)
    {
        for (size_t index_mark = index_range.begin; index_mark < index_range.end; ++index_mark)
        {
            if (index_mark == last_read_index_mark)
                continue;
            reader.read(index_mark, index_mark, bulk_granules);
            last_read_index_mark = index_mark;
        }
    }
    return min_max_granules;
}

bool MergeTreeDataSelectExecutor::isRPNSizeAllowedForSkipIndexesForDisjunctions(size_t rpn_size, const Settings & settings)
{
    const UInt64 max_rpn_elements = settings[Setting::use_skip_indexes_for_disjunctions_max_rpn_elements];
    return max_rpn_elements == 0 || rpn_size <= max_rpn_elements;
}

bool MergeTreeDataSelectExecutor::useSkipIndexesForDisjunctions(
    bool requested,
    bool use_skip_indexes_on_data_read,
    const ConditionTemplate<KeyCondition> * key_condition_rpn_template,
    const Settings & settings)
{
    /// NOTE: we must check the size of key_condition_rpn_template (not key_condition),
    /// because key_condition_rpn_template is the RPN used in mergePartialResultsForDisjunctions
    /// and in the callback that writes to the partial_disjunction_result bitset.
    /// When use_primary_key = false, key_condition has skip_analysis_ = true and its RPN
    /// has only 1 element, but the template has the full RPN.
    return requested
        && !use_skip_indexes_on_data_read
        && key_condition_rpn_template != nullptr
        && isRPNSizeAllowedForSkipIndexesForDisjunctions(
            key_condition_rpn_template->generateUnsubstituted().getRPN().size(), settings);
}

/// Evaluate the predicate condition using the saved partial results.
/// e.g (A = 5 OR (B = 5 AND C = 5))
/// For each range, we have saved the results of evaluation with
/// skip index A, skip index B, skip index C. Now we run a "final pass"
/// to see if the range qualifies on the whole condition.
/// rpn_template_for_eval_result is a "template" only. Hence the code
/// below only processes 5 specific RPNElement types.
MarkRanges MergeTreeDataSelectExecutor::mergePartialResultsForDisjunctions(
    const IMergeTreeDataPartInfoForReader & part_info,
    const MarkRanges & ranges,
    const KeyCondition & rpn_template_for_eval_result,
    const PartialDisjunctionResult & partial_eval_results,
    const MergeTreeReaderSettings & reader_settings,
    LoggerPtr log)
{
    MarkRanges res;

    /// A task that evaluates the indexes itself merges its results too, so this runs once per task.
    LOG_TEST(log, "Entered mergePartialResultsForDisjunctions for part {}, rpn = {}",
              part_info.getPartName(), rpn_template_for_eval_result.toString());

    const auto & index_granularity_info = part_info.getIndexGranularityInfo();
    const size_t min_marks_for_seek = roundRowsOrBytesToMarks(
                reader_settings.merge_tree_min_rows_for_seek,
                reader_settings.merge_tree_min_bytes_for_seek,
                index_granularity_info.fixed_index_granularity,
                index_granularity_info.index_granularity_bytes);

    /// Evaluate the RPN over all the ranges.
    const auto & rpn = rpn_template_for_eval_result.getRPN();

    /// One bit per element of the RPN template per mark, see `filterPartsByPrimaryKeyAndSkipIndexes`.
    if (partial_eval_results.bits.size() != partial_eval_results.marks_count * rpn.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Partial disjunction results have {} bits, expected {} marks * {} RPN elements, RPN = {}",
            partial_eval_results.bits.size(), partial_eval_results.marks_count, rpn.size(), rpn_template_for_eval_result.toString());
    for (const auto & range : ranges)
        if (range.begin < partial_eval_results.first_mark || range.end > partial_eval_results.first_mark + partial_eval_results.marks_count)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Range [{}, {}) is out of the marks [{}, {}) of partial disjunction results, RPN = {}",
                range.begin, range.end, partial_eval_results.first_mark,
                partial_eval_results.first_mark + partial_eval_results.marks_count, rpn_template_for_eval_result.toString());

    std::vector<bool> rpn_stack;
    for (auto range : ranges)
    {
        for (auto range_begin = range.begin; range_begin < range.end; range_begin++)
        {
            rpn_stack.clear();
            size_t position = 0;
            for (const auto & element : rpn)
            {
                if (element.function == KeyCondition::RPNElement::FUNCTION_UNKNOWN)
                {
                    rpn_stack.emplace_back(partial_eval_results.bits[partial_eval_results.bitIndex(range_begin, rpn.size(), position)]);
                }
                else if (element.function == KeyCondition::RPNElement::FUNCTION_NOT)
                {
                    /// NOT x = 'acd' is always True with BloomFilter even if x = 'acd' was True.
                    /// Hence rpn_stack.back() = !rpn_stack.back() will be wrong. We will
                    /// push True by default for NOT. This could cause false positives for
                    /// other skip indexes if NOT is used.
                    rpn_stack.back() = true;
                }
                else if (element.function == KeyCondition::RPNElement::FUNCTION_OR)
                {
                    auto arg1 = rpn_stack.back();
                    rpn_stack.pop_back();
                    auto arg2 = rpn_stack.back();
                    rpn_stack.back() = arg1 || arg2;
                }
                else if (element.function == KeyCondition::RPNElement::FUNCTION_AND)
                {
                    auto arg1 = rpn_stack.back();
                    rpn_stack.pop_back();
                    auto arg2 = rpn_stack.back();
                    rpn_stack.back() = arg1 && arg2;
                }
                else if (element.function == KeyCondition::RPNElement::ALWAYS_TRUE)
                {
                    rpn_stack.emplace_back(true);
                }
                else if (element.function == KeyCondition::RPNElement::ALWAYS_FALSE)
                {
                    rpn_stack.emplace_back(false);
                }
                else
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected function type {} in mergePartialResultsForDisjunctions(), RPN = {}", element.function, rpn_template_for_eval_result.toString());

                position++;
            }

            if (rpn_stack.size() != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected stack size {} in mergePartialResultsForDisjunctions(), RPN = {}", rpn_stack.size(), rpn_template_for_eval_result.toString());

            if (rpn_stack[0])
            {
                if (res.empty() || range_begin - res.back().end > min_marks_for_seek)
                    res.push_back({range_begin, range_begin + 1});
                else
                    res.back().end = range_begin + 1;
            }
        }
    }
    return res;
}

}
