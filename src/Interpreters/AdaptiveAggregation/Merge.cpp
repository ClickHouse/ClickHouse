/// The merge kernels of the adaptive aggregation: the partition-wise merge of the staged records with the source
/// tables, and the conversion of each bucket. They are member templates of `Aggregator` (defined here rather than in
/// `Aggregator.cpp`, following `ClientBaseOptimizedParts.cpp`), dispatched over the aggregation-method variants.

#include <algorithm>
#include <bit>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Arena.h>
#include <Common/CacheLine.h>
#include <Common/FailPoint.h>
#include <Common/assert_cast.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadPool.h>
#include <Common/threadPoolCallbackRunner.h>
#include <IO/ReadBufferFromMemory.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/MergeImpl.h>
#include <Interpreters/AdaptiveAggregation/GrowingCountTopK.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/RowDataStore.h>
#include <Interpreters/Squashing.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_AGGREGATED_DATA_VARIANT;
}

/// The per-method code of the adaptive merge is instantiated in `MergeBucket*.cpp`, see `MergeImpl.h`.
APPLY_FOR_AGGREGATOR_VARIANT_GROUPS(AGGREGATOR_EXTERN_ADAPTIVE_MERGE)


void Aggregator::executeStagedArguments(
    Arena * arena, PaddedPODArray<AggregateDataPtr> & places, const Columns & arguments, bool use_compiled_functions) const
{
    const size_t rows = places.size();
    AggregateColumns aggregate_columns(params.aggregates_size);
    AggregateFunctionInstructions instructions(params.aggregates_size + 1);
    NestedColumnsHolder nested_columns_holder;
    for (size_t i = 0; i < params.aggregates_size; ++i)
    {
        aggregate_columns[i].resize(aggregates_positions[i].size());
        for (size_t j = 0; j < aggregate_columns[i].size(); ++j)
            aggregate_columns[i][j] = arguments[aggregates_positions[i][j]].get();
        buildAggregateFunctionInstruction(
            i, /*has_sparse_arguments=*/false, aggregate_columns, instructions, nested_columns_holder);
    }
    instructions[params.aggregates_size].that = nullptr;

    executeAggregateInstructions(
        arena,
        0,
        rows,
        instructions.data(),
        places.data(),
        /*key_start=*/0,
        /*has_only_one_value_since_last_reset=*/false,
        /*all_keys_are_const=*/false,
        /*all_places_are_non_null=*/true,
        use_compiled_functions);
}

size_t Aggregator::collectAdaptiveTableStatistics(
    AggregatedDataVariants & variants,
    AdaptiveTopKCountBins * bins,
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_count_per_bucket,
    AdaptiveTopKThreshold * table_threshold) const
{
    size_t work = 0;
#define M(NAME) \
    else if (variants.type == AggregatedDataVariants::Type::NAME) \
        work = collectAdaptiveTableStatistics(*variants.NAME, variants.aggregates_pool, bins, max_count_per_bucket, table_threshold);

    if (variants.empty()) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M
    else
        throw Exception(
            ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT,
            "The adaptive aggregation cannot collect table statistics for variant {}", variants.getMethodName());
    return work;
}


std::optional<UInt64> Aggregator::adaptiveNullKeyRank(AggregatedDataVariants & variants) const
{
    std::optional<UInt64> rank;
    const auto read = [&](auto & method)
    {
        using Method = std::decay_t<decltype(method)>;
        if constexpr (keeps_null_key_slot<Method> && MapAggregationMethod<Method>)
        {
            if (!method.data.hasNullKeyData())
                return;
            ColumnUInt64::MutablePtr scratch;
            if (bucket_top_k_rank == BucketTopKRank::FinalizedResult)
                scratch = ColumnUInt64::create();
            rank = bucketTopKRank(method.data.getNullKeyData(), scratch.get(), variants.aggregates_pool);
        }
    };
#define M(NAME) \
    else if (variants.type == AggregatedDataVariants::Type::NAME) \
        read(*variants.NAME);

    if (variants.empty()) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M
    else
        throw Exception(
            ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT,
            "The adaptive aggregation cannot read the NULL key of variant {}",
            variants.getMethodName());
    return rank;
}


Aggregator::AggregatedChunks Aggregator::mergeAndConvertAdaptiveBucket(
    ManyAggregatedDataVariants & data,
    AdaptiveAggregationSession & session,
    AdaptiveMergeTask & task,
    bool final,
    Int32 bucket,
    const ParallelMergeThreshold & parallel_merge,
    std::atomic<bool> & is_cancelled,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater,
    size_t * merged_group_count) const
{
    auto & dest = *data[0];
    AggregatedChunks chunks;
    visitTwoLevelVariant(
        dest,
        [&](auto & method)
        {
            chunks = mergeAndConvertAdaptiveBucketImpl(
                dest, method, data, session, task, final, bucket, parallel_merge, is_cancelled, updater, merged_group_count);
        });
    return chunks;
}


void Aggregator::releaseAdaptiveMergeTable(ManyAggregatedDataVariants & data, const AdaptiveMergeTask & task) const
{
    if (task.previous_bucket < 0)
        return;
    /// The conversion of the task's last unit emptied the table and kept its buffer.
    visitTwoLevelVariant(
        *data[0],
        [&](auto & method)
        {
            auto & table = method.data.impls[task.previous_bucket];
            chassert(table.empty());
            table.clearAndShrink();
        });
}

void Aggregator::releaseAdaptiveMergeSources(ManyAggregatedDataVariants & data, AdaptiveAggregationSession & session) const
{
    /// The first variants are the destination, which keeps its states.
    resetAggregatorExceptFirst(data);

    /// The destination took the arenas of the sources over (see `prepareVariantsToMerge`). No unit is left to create
    /// or convert states, so it gives them up, all but its own first one.
    auto & destination_pools = data[0]->aggregates_pools;
    Arenas pools(std::make_move_iterator(destination_pools.begin() + 1), std::make_move_iterator(destination_pools.end()));
    destination_pools.resize(1);

    /// The memory scheduler reads the buffers under the mutex, and finds none from here on.
    std::vector<std::unique_ptr<PartitionedRecordBuffer>> buffers;
    {
        std::lock_guard lock(session.producer_buffers_mutex);
        buffers = std::exchange(session.producer_buffers, {});
    }

    std::vector<AdaptiveTopKCountBins> bins;
    if (session.top_k_pruning)
        bins = session.top_k_pruning->takeProducerBins();

    /// Item `i` is the `i`-th of each kind, about what one producer left: a source table, an arena, a staging buffer
    /// and the bins of a producer.
    const size_t items = std::max({data.size() - 1, pools.size(), buffers.size(), bins.size()});
    std::atomic<size_t> next_item = 0;
    const auto release = [&]
    {
        for (size_t i = next_item.fetch_add(1, std::memory_order_relaxed); i < items;
             i = next_item.fetch_add(1, std::memory_order_relaxed))
        {
            if (i + 1 < data.size())
                data[i + 1].reset();
            if (i < pools.size())
                pools[i].reset();
            if (i < buffers.size())
                buffers[i].reset();
            if (i < bins.size())
                bins[i] = {};
        }
    };

    /// A job per `adaptive_release_producers_per_job` items, one of them on this thread. The runner is declared last,
    /// so it joins its jobs before anything they use goes. It reserves the tracking of the jobs before scheduling any,
    /// because a job that the pool accepted but the runner failed to track would not be joined.
    const size_t jobs = std::min<size_t>(params.max_threads, items / adaptive_release_producers_per_job);
    ThreadPoolCallbackRunnerLocal<void> runner(*thread_pool, ThreadName::AGGREGATOR_POOL);
    runner.reserve(jobs);
    for (size_t job = 1; job < jobs; ++job)
        runner.enqueueAndKeepTrack([&release] { release(); }, Priority{});
    /// `release` returns once every item is taken, so the jobs that have not started by then have nothing to do.
    release();
    runner.cancelScheduledAndWaitForStartedAndRethrowFirstError();
}

AggregatedDataVariantsPtr Aggregator::createAdaptiveMergeDestination() const
{
    auto destination = std::make_shared<AggregatedDataVariants>();
    destination->aggregator = this;
    destination->keys_size = params.keys_size;
    destination->key_sizes = key_sizes;
    destination->init(convertToTwoLevelTypeIfPossible(method_chosen));
    /// The drain and the merge create the destination's states in per-unit arenas, which the slot of each bucket holds
    /// one at a time, for two reasons. Fresh arenas, rather than a source table's, because with a zero-size aggregate
    /// state (`Nothing`) an arena returns one address for every allocation, so a drained state would alias that table's
    /// states and the bucket merge would see a state merged into itself. And per unit, rather than per source, so a
    /// converted unit's states free with its arena (see `mergeAndConvertAdaptiveBucket`). The slots live outside
    /// `aggregates_pools`, which every bucket's output columns capture wholesale; each conversion is handed its own slot
    /// instead.
    destination->adaptive_merge_bucket_arenas.resize(ADAPTIVE_AGGREGATION_NUM_BUCKETS);
    for (auto & slot : destination->adaptive_merge_bucket_arenas)
        slot = std::make_shared<Arena>();
    return destination;
}

Aggregator::ParallelMergeThreshold
Aggregator::parallelMergeThreshold(const AdaptiveAggregationSession * session, size_t workers) const
{
    /// While the workers are busy, a group larger than a worker's share can hold up the merge, and very large states
    /// amortize the pool even when other groups are busy. Without the producers' estimate of the merge work, only a group
    /// of very large states takes the pool then. Small states do not justify its setup even with idle workers.
    chassert(workers > 0);
    ParallelMergeThreshold threshold{.busy = adaptive_parallel_merge_max_work, .idle = adaptive_parallel_merge_min_work};
    if (session)
        threshold.busy = std::clamp(
            session->estimated_merge_work / workers, adaptive_parallel_merge_min_work, adaptive_parallel_merge_max_work);
    return threshold;
}

void Aggregator::mergeSourceStates(
    PaddedPODArray<AggregateDataPtr> & places,
    const PaddedPODArray<AggregateDataPtr *> & source_slots,
    const ParallelMergeThreshold & parallel_merge,
    PaddedPODArray<UInt32> & order,
    AggregateDataPtrs & group,
    Arena * arena,
    std::atomic<bool> & is_cancelled) const
{
    const size_t merges = places.size();
    chassert(merges == source_slots.size());

    bool ordered = false;
    for (size_t i = 0; i < params.aggregates_size; ++i)
    {
        const IAggregateFunction & function = *aggregate_functions[i];
        const size_t offset = offsets_of_aggregate_states[i];
        if (!function.isAbleToParallelizeMerge() || !function.isParallelizeMergePrepareNeeded())
        {
            group.resize(merges);
            for (size_t j = 0; j < merges; ++j)
                group[j] = *source_slots[j] + offset;
            function.mergeBatch(0, merges, places.data(), offset, group.data(), *thread_pool, is_cancelled, arena);
            continue;
        }

        /// The merges of one destination are contiguous in this order. A giant set of the merge is the state of a group
        /// most producers hold, merged pairwise in one task: the tail of the whole merge. Merged together, the sets are
        /// converted to two-level in parallel where they are large (`parallelizeMergePrepare`), and each of their
        /// buckets is merged on the pool (`parallelizeMergeMulti`).
        if (!ordered)
        {
            order.resize(merges);
            std::iota(order.begin(), order.end(), 0);
            std::ranges::stable_sort(order, [&](UInt32 lhs, UInt32 rhs) { return std::less<AggregateDataPtr>{}(places[lhs], places[rhs]); });
            ordered = true;
        }
        for (size_t begin = 0; begin < merges;)
        {
            size_t end = begin + 1;
            while (end < merges && places[order[end]] == places[order[begin]])
                ++end;
            size_t group_work = function.getEstimatedMergeWork(places[order[begin]] + offset);
            for (size_t k = begin; k < end; ++k)
                group_work += function.getEstimatedMergeWork(*source_slots[order[k]] + offset);

            if (group_work <= parallel_merge.get())
            {
                for (size_t k = begin; k < end; ++k)
                    function.merge(places[order[k]] + offset, *source_slots[order[k]] + offset, arena);
            }
            else
            {
                group.clear();
                group.push_back(places[order[begin]] + offset);
                for (size_t k = begin; k < end; ++k)
                    group.push_back(*source_slots[order[k]] + offset);
                function.parallelizeMergePrepare(group, *thread_pool, is_cancelled);
                function.parallelizeMergeMulti(group, *thread_pool, is_cancelled, arena);
            }
            begin = end;
        }
    }

    /// Source tables retain ownership until every aggregate has merged successfully, so an exception
    /// leaves complete states for their ordinary cleanup. Then the sources are destroyed, which does not throw,
    /// and their slots cleared.
    auto & sources = group;
    sources.resize(merges);
    for (size_t j = 0; j < merges; ++j)
        sources[j] = *source_slots[j];
    for (size_t i = 0; i < params.aggregates_size; ++i)
        if (!aggregate_functions[i]->hasTrivialDestructor())
            aggregate_functions[i]->destroyBatch(0, merges, sources.data(), offsets_of_aggregate_states[i]);
    for (AggregateDataPtr * slot : source_slots)
        *slot = nullptr;
}

}
