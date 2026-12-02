#pragma once

/// The per-method merge and conversion code of `Aggregator`: merging blocks and tables of one aggregation method,
/// converting its tables to chunks, writing them to temporary files and destroying them. Like the execution path in
/// `Aggregator/ExecuteImpl.h`, it is instantiated explicitly, for one group of variants of `Aggregator/VariantGroups.h` per
/// translation unit: the merges in `Aggregator/Merge*.cpp` (`AGGREGATOR_INSTANTIATE_MERGE`) and the conversions in
/// `Aggregator/Convert*.cpp` (`AGGREGATOR_INSTANTIATE_CONVERT`). Every other translation unit that includes this header
/// declares them with `AGGREGATOR_EXTERN_MERGE` and `AGGREGATOR_EXTERN_CONVERT`.

#include <AggregateFunctions/AggregateFunctionCount.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/replaceNegativeZeros.h>
#include <Interpreters/AggregationUtils.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/Aggregator/VariantGroups.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/FailPoint.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/threadPoolCallbackRunner.h>


namespace ProfileEvents
{
    extern const Event AggregationBucketTopKConversions;
    extern const Event AggregationHavingPrefilterGroupsSkipped;
    extern const Event AggregationPartitionsMergedByCellIndex;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char aggregator_merge_collect_states_throw[];
    extern const char aggregator_convert_queued_states_throw[];
}

/// The row capacity of each chunk that `convertToBlockImpl` emits. +1 for `nullKeyData`: if the table
/// doesn't have it, that's not a problem, just memory for one excessive row is preallocated.
/// A non-zero `max_rows_per_block` lowers the `max_block_size` bound so that a table smaller than
/// one block can still be emitted as several chunks.
inline size_t convertedBlockSize(size_t table_size, size_t max_block_size, size_t max_rows_per_block, bool return_single_block)
{
    if (return_single_block)
        return table_size + 1;

    if (max_rows_per_block)
        max_block_size = std::min(max_block_size, max_rows_per_block);

    return std::min(max_block_size, table_size) + 1;
}

/// Extract raw key column pointers from partially aggregated columns, materializing `ColumnConst` keys and replacing negative zeros.
inline ColumnRawPtrs makeRawKeyColumnsForMerging(const Columns & columns, size_t keys_size, Columns & materialized_key_columns)
{
    ColumnRawPtrs key_columns(keys_size);
    for (size_t i = 0; i < keys_size; ++i)
    {
        const auto & column = columns[i];
        if (isColumnConst(*column))
        {
            materialized_key_columns.push_back(column->convertToFullColumnIfConst());
            key_columns[i] = materialized_key_columns.back().get();
        }
        else
        {
            key_columns[i] = column.get();
        }
    }
    replaceNegativeZeros(key_columns, materialized_key_columns);
    return key_columns;
}

/// Extract aggregate column data from columns with fixed layout (aggregates at positions keys_size..keys_size+aggregates_size-1).
inline Aggregator::AggregateColumnsConstData makeAggregateColumnsData(const Columns & columns, size_t keys_size, size_t aggregates_size)
{
    Aggregator::AggregateColumnsConstData aggregate_columns(aggregates_size);
    for (size_t i = 0; i < aggregates_size; ++i)
        aggregate_columns[i] = &typeid_cast<const ColumnAggregateFunction &>(*columns[keys_size + i]).getData();
    return aggregate_columns;
}

/// Measures what the keys of a conversion would occupy materialized, one key at a time on a single
/// reused row: a conversion that materializes only some of the groups still has to hand the runtime
/// dataflow statistics the untruncated size, and building the dropped output a second time to learn
/// it would cost the very memory and time the truncation saves. Both truncating conversions - the
/// bucket Top-K one and the HAVING pre-filter - account for the same thing through this meter.
template <typename Method>
class MaterializedKeyBytesMeter
{
public:
    /// `keep_sample` additionally retains a bounded copy of the keys, for a conversion whose emitted
    /// chunk is not a representative sample of them - in the limit, not a sample at all, because every
    /// group was rejected.
    MaterializedKeyBytesMeter(
        Method & method,
        OutputBlockColumns && columns_,
        const Sizes & key_sizes,
        bool serialize_string_with_zero_byte,
        bool keep_sample)
        : columns(std::move(columns_))
        , shuffled_key_sizes(method.shuffleKeyColumns(columns.raw_key_columns, key_sizes))
        , key_sizes_ref(shuffled_key_sizes ? *shuffled_key_sizes : key_sizes)
        , serialization_settings{.serialize_string_with_zero_byte = serialize_string_with_zero_byte}
    {
        /// `shuffleKeyColumns` may hand the raw pointers back in the packing order, so the owning
        /// column of a raw one - which the sample and the rebuild below need - is found by identity.
        owner_of_raw.reserve(columns.raw_key_columns.size());
        for (const auto * raw : columns.raw_key_columns)
        {
            size_t owner = 0;
            while (owner < columns.key_columns.size() && columns.key_columns[owner].get() != raw)
                ++owner;
            chassert(owner < columns.key_columns.size());
            owner_of_raw.push_back(owner);
        }

        /// The scratch row is measured by how much the column it goes into grows, so the size it
        /// starts from is remembered per column - an empty `LowCardinality` column already carries a
        /// dictionary, and that is not part of any key.
        scratch_bytes.reserve(columns.raw_key_columns.size());
        for (const auto * raw : columns.raw_key_columns)
            scratch_bytes.push_back(raw->byteSize());

        if (keep_sample)
        {
            sample_columns.reserve(columns.key_columns.size());
            for (const auto & column : columns.key_columns)
                sample_columns.push_back(column->cloneEmpty());
        }
    }

    template <typename Key>
    void add(Method & method, const Key & key)
    {
        method.insertKeyIntoColumns(key, columns.raw_key_columns, key_sizes_ref, &serialization_settings);
        takeRow(columns.raw_key_columns.size());
    }

    /// The NULL group lives outside the cells the conversion visits and is emitted as a default key.
    /// It only arises for the single-key methods, where the key column is the one the row goes into.
    void addDefaultKey()
    {
        chassert(columns.raw_key_columns.size() == 1);
        columns.raw_key_columns[0]->insertDefault();
        takeRow(1);
    }

    [[nodiscard]] UInt64 getBytes() const { return bytes; }

    /// The retained sample, in key order, or nothing if the meter kept none.
    Columns detachSample()
    {
        if (sample_columns.empty() || sample_columns.front()->empty())
            return {};

        Columns result;
        result.reserve(sample_columns.size());
        for (auto & column : sample_columns)
            result.push_back(std::move(column));
        sample_columns.clear();
        return result;
    }

private:
    /// One key is resident at a time, so the meter's own footprint does not follow the bucket's
    /// cardinality - with the one exception the rebuild below covers.
    void takeRow(size_t num_raw_columns)
    {
        /// Measured as whole-column growth rather than as `byteSizeAt` of the inserted row, because
        /// `byteSizeAt` is not additive: `ColumnLowCardinality::byteSizeAt` reports the referenced
        /// dictionary value alone, so summing it would drop every row's index byte and would charge a
        /// value repeated across groups once per group instead of once. The growth of the column the
        /// key goes into prices both the way a materialized column does.
        UInt64 row_bytes = 0;
        for (size_t raw = 0; raw < num_raw_columns; ++raw)
        {
            const size_t grown_to = columns.raw_key_columns[raw]->byteSize();
            row_bytes += grown_to - std::min(grown_to, scratch_bytes[raw]);
        }
        bytes += row_bytes;

        const bool sample_this_row = sampling && !sample_columns.empty();
        for (size_t raw = 0; raw < num_raw_columns; ++raw)
        {
            const size_t owner = owner_of_raw[raw];
            auto * column = columns.raw_key_columns[raw];
            if (sample_this_row)
                sample_columns[owner]->insertFrom(*column, column->size() - 1);

            column->popBack(1);

            /// `popBack` returns the scratch row to length zero, but not always the memory the value
            /// took: `ColumnLowCardinality::popBack` shrinks the index vector only and leaves the value
            /// interned in the dictionary, so a high-cardinality key would grow the scratch column with
            /// every distinct key. Rebuilding the column once it has outgrown the bound keeps the
            /// residency constant, at one allocation per `max_scratch_bytes` of keys measured.
            ///
            /// The rebuild starts the `LowCardinality` dictionary over, so a value that was already
            /// interned is charged its full bytes once more the next time it is seen. That is deliberate:
            /// keeping the dictionary across rebuilds would give up the residency bound, and the
            /// recharge is bounded by one value per distinct value per `max_scratch_bytes` of dictionary
            /// growth - at worst, for a single repeated value near the bound, it prices the key the way
            /// a materialized non-`LowCardinality` column would, which only makes the estimate
            /// conservative, never low.
            if (column->allocatedBytes() > max_scratch_bytes)
            {
                columns.key_columns[owner] = columns.key_columns[owner]->cloneEmpty();
                columns.raw_key_columns[raw] = columns.key_columns[owner].get();
            }

            /// Whatever `popBack` left behind - an interned dictionary value, a string's reserved
            /// characters - is where the next row's growth is measured from, so a value already in the
            /// scratch dictionary is charged its index alone the second time it is seen.
            scratch_bytes[raw] = columns.raw_key_columns[raw]->byteSize();
        }

        if (sample_this_row)
        {
            sampled_bytes += row_bytes;
            ++sampled_rows;
            if (sampled_rows >= max_sample_rows || sampled_bytes >= max_sample_bytes)
                sampling = false;
        }
    }

    /// The scratch row holds one key, so this bound is only ever reached by memory `popBack` does not
    /// return; it is large enough that a rebuild is rare and small enough to stay a rounding error.
    static constexpr size_t max_scratch_bytes = 1_MiB;
    /// The sample only has to carry a compression ratio, and the estimator itself compresses at most
    /// 8192 rows, so a few hundred wide keys are plenty - and are what the meter is allowed to keep.
    static constexpr size_t max_sample_rows = 1024;
    static constexpr size_t max_sample_bytes = 1_MiB;

    OutputBlockColumns columns;
    std::optional<Sizes> shuffled_key_sizes;
    const Sizes & key_sizes_ref;
    IColumn::SerializationSettings serialization_settings;
    std::vector<size_t> owner_of_raw;
    std::vector<size_t> scratch_bytes;
    MutableColumns sample_columns;
    UInt64 bytes = 0;
    size_t sampled_rows = 0;
    size_t sampled_bytes = 0;
    bool sampling = true;
};

/// Visits cells in `forEachValue` order. Tables that never prefetch keys only call `forEachValue`, so `func` stays inlined.
template <typename Table, typename Func>
void forEachValueSkippingKeyPrefetchIf(Table & table, bool skip_key_prefetch, Func && func)
{
    if constexpr (CouldPrefetchKey<typename Table::cell_type> && requires { table.begin(); table.end(); })
    {
        if (skip_key_prefetch)
        {
            for (auto & cell : table)
                func(cell.getKey(), cell.getMapped());
            return;
        }
    }
    table.forEachValue(func);
}

/// Ends a conversion's use of its table: frees the buffer in order to release memory early, or keeps it, emptied,
/// for a caller that fills the table again.
template <typename Table>
static void finishConvertedTable(Table & data, bool keep_table_buffer)
{
    if (keep_table_buffer)
        data.clear();
    else
        data.clearAndShrink();
}

template <typename Method>
Aggregator::AggregatedChunk Aggregator::convertOneBucketToChunk(
    AggregatedDataVariants & data_variants,
    Method & method,
    Arena * arena,
    bool final,
    Int32 bucket,
    UntruncatedAggregationKeys * untruncated_keys,
    size_t * merged_group_count,
    bool keep_table_buffer,
    std::optional<UInt64> top_k_threshold) const
{
    if (merged_group_count)
        *merged_group_count = method.data.impls[bucket].size();

    // Used in ConvertingAggregatedToChunksSource -> ConvertingAggregatedToChunksTransform (expects single chunk for each bucket_id).
    constexpr bool return_single_block = true;

    /// The adaptive merge holds the drained and merged states of the unit being converted in the
    /// arena of the bucket's slot, outside `aggregates_pools` (see `adaptive_merge_bucket_arenas`);
    /// the conversion must hand that arena to the output columns together with the ordinary pools,
    /// so non-final and -State results capture its ownership before the slot takes a fresh one.
    Arenas * pools_for_output = &data_variants.aggregates_pools;
    Arenas pools_with_bucket_arena;
    if (!data_variants.adaptive_merge_bucket_arenas.empty())
    {
        pools_with_bucket_arena = data_variants.aggregates_pools;
        pools_with_bucket_arena.push_back(data_variants.adaptive_merge_bucket_arenas[bucket]);
        pools_for_output = &pools_with_bucket_arena;
    }

    if (final && params.bucket_top_k && !method.data.impls[bucket].empty())
        return convertOneBucketToChunkTopK(method, arena, *pools_for_output, bucket, untruncated_keys, keep_table_buffer, top_k_threshold);

    /// The dataflow statistics (`untruncated_keys`) describe the conversion of every group, so the bucket converts as usual.
    if constexpr (MapAggregationMethod<Method>)
    {
        const size_t result_top_k = params.result_bucket_top_k;
        const size_t groups = method.data.impls[bucket].size();
        if (final && result_top_k && !untruncated_keys
            && params.having_prefilter_op == Params::HavingPrefilterOp::Disabled && groups > result_top_k
            && (result_top_k <= Params::result_bucket_top_k_any_bucket_limit
                || groups >= Params::result_bucket_top_k_min_groups_per_row * result_top_k))
            return convertOneBucketToChunkResultTopK(method, arena, *pools_for_output, bucket, keep_table_buffer);
    }

    const bool allow_having_prefilter = final && params.having_prefilter_op != Params::HavingPrefilterOp::Disabled;

    auto result = convertToBlockImpl(
        method,
        method.data.impls[bucket],
        arena,
        *pools_for_output,
        final,
        method.data.impls[bucket].size(),
        return_single_block,
        /*max_rows_per_block=*/0,
        allow_having_prefilter,
        allow_having_prefilter ? untruncated_keys : nullptr,
        keep_table_buffer);
    Chunk chunk = std::move(result[0]);

    return AggregatedChunk{std::move(chunk), bucket};
}

/// `bucket_top_k` ranks groups by an aggregate, which a set method cannot have. The call site tests it at run
/// time, so this overload is needed for the set instantiation to exist; it is never reached.
template <typename Method>
requires SetAggregationMethod<Method>
Aggregator::AggregatedChunk
Aggregator::convertOneBucketToChunkTopK(Method &, Arena *, Arenas &, Int32, UntruncatedAggregationKeys *, bool, std::optional<UInt64>) const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "The bucket-local Top-K conversion does not support set methods");
}

template <typename Method>
requires MapAggregationMethod<Method>
Aggregator::AggregatedChunk Aggregator::convertOneBucketToChunkTopK(
    Method & method,
    Arena * arena,
    Arenas & pools_for_output,
    Int32 bucket,
    UntruncatedAggregationKeys * untruncated_keys,
    bool keep_table_buffer,
    std::optional<UInt64> top_k_threshold) const
{
    if (bucket_top_k_rank == BucketTopKRank::FinalizedResult)
        return convertOneBucketToChunkTopKImpl</*finalized_rank=*/true>(
            method, arena, pools_for_output, bucket, untruncated_keys, keep_table_buffer, top_k_threshold);
    return convertOneBucketToChunkTopKImpl</*finalized_rank=*/false>(
        method, arena, pools_for_output, bucket, untruncated_keys, keep_table_buffer, top_k_threshold);
}

template <bool finalized_rank, typename Method>
requires MapAggregationMethod<Method>
Aggregator::AggregatedChunk Aggregator::convertOneBucketToChunkTopKImpl(
    Method & method,
    Arena * arena,
    Arenas & pools_for_output,
    Int32 bucket,
    UntruncatedAggregationKeys * untruncated_keys,
    bool keep_table_buffer,
    std::optional<UInt64> top_k_threshold) const
{
    auto & data = method.data.impls[bucket];
    chassert(params.bucket_top_k_rank_index < params.aggregates_size);
    ProfileEvents::increment(ProfileEvents::AggregationBucketTopKConversions);

    /// One selection pass with a bounded heap: the rank is read straight from the state (the inline table value for
    /// simple count, the count state's UInt64, or the result of `uniqExact` finalized from its state, see
    /// `finalizeBucketTopKRank`), so no group is finalized as a whole to be ranked, and the state pointers are chased
    /// exactly once - a second full pass over the bucket costs more than the whole materialization it saves. The heap
    /// keeps the first-seen cells on boundary ties, which is exact for LIMIT semantics: any correct top set is valid,
    /// and the sorter above orders it.
    const size_t rank_offset = offsets_of_aggregate_states[params.bucket_top_k_rank_index];
    /// A lone `count` keeps the count in the cell itself, so its groups have no states to read or destroy.
    const bool inline_count = !finalized_rank && bucket_top_k_rank == BucketTopKRank::InlineCount;
    const auto better
        = [ascending = params.bucket_top_k_ascending](UInt64 a, UInt64 b) { return ascending ? a < b : a > b; };

    /// The key is stored as whatever the cells hand out (the packed-string cell, for one,
    /// unpacks to a view), so the candidate insertion below takes it exactly like the ordinary
    /// conversion's per-cell callback does.
    using TableKey = std::decay_t<decltype(std::declval<const typename std::decay_t<decltype(data)>::cell_type &>().getKey())>;
    struct Candidate
    {
        UInt64 value;
        TableKey key;
        /// Where the table holds the cell's mapped value, which the scan does not move.
        AggregateDataPtr * mapped;
    };
    /// The root is the worst kept candidate, so a new cell only pays the heap when it beats it.
    const auto worse_first = [&](const Candidate & a, const Candidate & b) { return better(a.value, b.value); };

    std::vector<size_t> nontrivial_destructors;
    if (!inline_count)
        for (size_t i = 0; i < params.aggregates_size; ++i)
            if (!aggregate_functions[i]->hasTrivialDestructor())
                nontrivial_destructors.push_back(i);
    const auto discard = [&](AggregateDataPtr * mapped)
    {
        for (const auto i : nontrivial_destructors)
            aggregate_functions[i]->destroy(*mapped + offsets_of_aggregate_states[i]);
        *mapped = nullptr;
    };

    /// Only the dataflow statistics cache consumes this byte count, so a null out-parameter makes the
    /// per-group key materialization below dead work. Account for the full output using the same
    /// conversion as the final result: a serialized multi-key table stores a length-prefixed arena
    /// blob, whose size is not the size of the materialized key columns (in particular, every String
    /// key has an offset column). The kept rows are too few to carry the keys' compression ratio, so
    /// the meter keeps a sample of the bucket's keys.
    std::optional<MaterializedKeyBytesMeter<Method>> key_bytes_meter;
    if (untruncated_keys)
        key_bytes_meter.emplace(
            method,
            prepareOutputBlockColumns(
                params, aggregate_functions, key_types, aggregate_state_types, pools_for_output, /*final=*/true, /*rows=*/1),
            key_sizes,
            params.serialize_string_with_zero_byte,
            /*keep_sample=*/true);
    const auto account_key_bytes = [&](const auto & key)
    {
        if (key_bytes_meter)
            key_bytes_meter->add(method, key);
    };

    /// A finalized rank is the result of a `uniqExact` state, which owns its set, so every loser has a state to destroy:
    /// the scan destroys it and nulls the cell as soon as it rejects the cell, or evicts it from the heap, while the
    /// state is in the cache, instead of a second pass over the bucket that chases every state pointer again.
    std::vector<Candidate> top;
    top.reserve(std::min(params.bucket_top_k, data.size()));
    const auto offer = [&](UInt64 value, const TableKey & key, AggregateDataPtr * mapped)
    {
        /// A cell ranked worse than the threshold has `bucket_top_k` groups ahead of it in the output of the
        /// other conversions (see `convertOneBucketToChunk`), so it loses like a cell the full heap rejects.
        if (top_k_threshold && better(*top_k_threshold, value))
        {
            if constexpr (finalized_rank)
                discard(mapped);
            return;
        }
        if (top.size() < params.bucket_top_k)
        {
            top.push_back({value, key, mapped});
            std::push_heap(top.begin(), top.end(), worse_first);
        }
        else if (better(value, top.front().value))
        {
            std::pop_heap(top.begin(), top.end(), worse_first);
            if constexpr (finalized_rank)
                discard(top.back().mapped);
            top.back() = {value, key, mapped};
            std::push_heap(top.begin(), top.end(), worse_first);
        }
        else if constexpr (finalized_rank)
        {
            discard(mapped);
        }
    };

    /// The NULL key of a method that keeps it in a slot of its own is a group outside the cells, held by the
    /// table of bucket 0 (see `AggregationDataWithNullKeyTwoLevel`). It competes for the top by its rank like
    /// a cell, and it is offered first, so it stays on boundary ties.
    AggregateDataPtr * null_key_place = nullptr;
    if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
    {
        if (data.hasNullKeyData())
        {
            null_key_place = &data.getNullKeyData();
            if (key_bytes_meter)
                key_bytes_meter->addDefaultKey();
            offer(bucketTopKRank(*null_key_place, ColumnUInt64::create().get(), arena), TableKey{}, null_key_place);
        }
    }

    if (inline_count)
    {
        /// The count is the cell's own mapped value, so unless the key bytes are metered the scan reads no key bytes.
        forEachValueSkippingKeyPrefetchIf(
            data,
            /*skip_key_prefetch=*/ !key_bytes_meter,
            [&](const auto & key, auto & mapped)
            {
                account_key_bytes(key);
                offer(getInlineCountState(mapped), key, &mapped);
            });
    }
    else
    {
        /// The states sit in arena memory in the order they were created, which is unrelated to the
        /// cell order, so reading a group's rank when the scan reaches its cell stalls on a cache
        /// miss for nearly every group of a large bucket. Instead, the rank is prefetched when the
        /// scan reaches the cell and read `state_prefetch_distance` cells later, which keeps that
        /// many misses in flight. The cells are still offered in scan order, so boundary ties
        /// resolve as described above. The distance is a constant because the `PrefetchingHelper`
        /// estimate, which is derived from the duration of the first iterations, measured slower:
        /// on ClickBench Q30-Q32 at 16 and 64 threads, 32 beat 8 and 16 and matched 48. A finalized
        /// rank prefetches all of the rank aggregate's state, because a `uniqExact` set keeps its size
        /// behind its inline buffer.
        static constexpr size_t state_prefetch_distance = 32;
        const size_t rank_state_bytes = finalized_rank ? aggregate_functions[params.bucket_top_k_rank_index]->sizeOfData() : 1;
        [[maybe_unused]] ColumnUInt64::MutablePtr scratch;
        if constexpr (finalized_rank)
            scratch = ColumnUInt64::create();
        struct PendingCell
        {
            TableKey key{};
            AggregateDataPtr * mapped = nullptr;
        };
        std::array<PendingCell, state_prefetch_distance> pending{};
        size_t scanned = 0;
        const auto offer_pending = [&](const PendingCell & cell)
        {
            if constexpr (finalized_rank)
                offer(finalizeBucketTopKRank(*cell.mapped, *scratch, arena), cell.key, cell.mapped);
            else
                offer(getCountState(*cell.mapped + rank_offset), cell.key, cell.mapped);
        };
        data.forEachValue(
            [&](const auto & key, auto & mapped)
            {
                account_key_bytes(key);
                for (size_t line = 0; line < rank_state_bytes; line += CH_CACHE_LINE_SIZE)
                    __builtin_prefetch(mapped + rank_offset + line);
                PendingCell & slot = pending[scanned % state_prefetch_distance];
                if (scanned >= state_prefetch_distance)
                    offer_pending(slot);
                slot = {key, &mapped};
                ++scanned;
            });
        for (size_t i = scanned - std::min(scanned, state_prefetch_distance); i < scanned; ++i)
            offer_pending(pending[i % state_prefetch_distance]);
    }

    if (untruncated_keys)
    {
        untruncated_keys->bytes = key_bytes_meter->getBytes();
        untruncated_keys->sample_columns = key_bytes_meter->detachSample();
    }

    const size_t keep = top.size();
    auto out_cols = prepareOutputBlockColumns(params, aggregate_functions, key_types, aggregate_state_types, pools_for_output, /*final=*/true, keep);

    /// A kept NULL key becomes the first row, and the adaptive merge relies on that order to find its rank in
    /// the chunk. Its states go to `insertResultsIntoColumns` with those of the cells. A NULL key that lost
    /// leaves its states to the destruction of the losers.
    if (null_key_place)
        if (const auto null_key = std::ranges::find(top, null_key_place, &Candidate::mapped); null_key != top.end())
            std::iter_swap(top.begin(), null_key);

    auto shuffled_key_sizes = method.shuffleKeyColumns(out_cols.raw_key_columns, key_sizes);
    const auto & key_sizes_ref = shuffled_key_sizes ? *shuffled_key_sizes : key_sizes;
    IColumn::SerializationSettings serialization_settings{
        .serialize_string_with_zero_byte = params.serialize_string_with_zero_byte};

    PaddedPODArray<AggregateDataPtr> places;
    places.reserve(keep);
    for (const auto & candidate : top)
    {
        if (candidate.mapped == null_key_place)
            out_cols.key_columns[0]->insertDefault();
        else
            method.insertKeyIntoColumns(candidate.key, out_cols.raw_key_columns, key_sizes_ref, &serialization_settings);
        if (inline_count)
            assert_cast<ColumnUInt64 &>(*out_cols.final_aggregate_columns[0]).getData().push_back(candidate.value);
        else
            places.push_back(*candidate.mapped); // NOLINT(clang-analyzer-core.NonNullParamChecker): `mapped` points into the table
    }

    Chunk chunk;
    if (inline_count)
    {
        chunk = finalizeChunk(params, std::move(out_cols), /*final=*/true);
    }
    else
    {
        /// All keys are materialized before the states are handed to `insertResultsIntoColumns`, which destroys them
        /// after inserting their results, so the table still owns every winner if a key insertion throws.
        for (const auto & candidate : top)
            *candidate.mapped = nullptr;

        /// The losers of a count rank only need their nontrivial states destroyed - that is the one case that pays a
        /// second pass; for the common all-POD queries there is nothing to destroy and the bucket just clears.
        if constexpr (!finalized_rank)
        {
            if (!nontrivial_destructors.empty())
            {
                data.forEachValue(
                    [&](const auto &, auto & mapped)
                    {
                        if (mapped)
                            discard(&mapped);
                    });
                if (null_key_place && *null_key_place)
                    discard(null_key_place);
            }
        }

        bool use_compiled_functions = false;
#if USE_EMBEDDED_COMPILER
        use_compiled_functions = compiled_aggregate_functions_holder != nullptr && !Method::low_cardinality_optimization;
#endif
        chunk = insertResultsIntoColumns(places, std::move(out_cols), arena, /*has_null_key_data=*/false, use_compiled_functions);
    }

    finishConvertedTable(data, keep_table_buffer);
    return AggregatedChunk{std::move(chunk), bucket};
}

template <typename Method>
requires MapAggregationMethod<Method>
Aggregator::AggregatedChunk Aggregator::convertOneBucketToChunkResultTopK(
    Method & method, Arena * arena, Arenas & pools_for_output, Int32 bucket, bool keep_table_buffer) const
{
    auto & data = method.data.impls[bucket];
    const size_t rank_index = params.result_bucket_top_k_rank_index;
    const size_t limit = params.result_bucket_top_k;
    chassert(rank_index < params.aggregates_size && limit > 0);
    ProfileEvents::increment(ProfileEvents::AggregationBucketTopKConversions);

    using TableKey = std::decay_t<decltype(std::declval<const typename std::decay_t<decltype(data)>::cell_type &>().getKey())>;
    struct Candidate
    {
        TableKey key{};
        AggregateDataPtr * mapped = nullptr;
    };

    VectorWithMemoryTracking<size_t> nontrivial_destructors;
    for (size_t i = 0; i < params.aggregates_size; ++i)
        if (!aggregate_functions[i]->hasTrivialDestructor())
            nontrivial_destructors.push_back(i);
    const auto discard = [&](AggregateDataPtr * mapped)
    {
        for (const auto i : nontrivial_destructors)
            aggregate_functions[i]->destroy(*mapped + offsets_of_aggregate_states[i]);
        *mapped = nullptr;
    };

    const auto & rank_function = *aggregate_functions[rank_index];
    const size_t rank_offset = offsets_of_aggregate_states[rank_index];
    /// The comparison of the sort itself: its direction and `nulls_direction`, which also places NaN.
    const int direction = params.result_bucket_top_k_direction;
    const int nulls_direction = params.result_bucket_top_k_nulls_direction;
    const auto sort_direction
        = direction == -1 ? IColumn::PermutationSortDirection::Descending : IColumn::PermutationSortDirection::Ascending;

    /// After a compaction, row `limit - 1` of `kept_ranks` is the threshold. On a tie the earlier group stays: exact for `LIMIT`.
    auto kept_ranks = rank_function.getResultType()->createColumn();
    kept_ranks->reserve(2 * limit);
    VectorWithMemoryTracking<Candidate> kept;
    kept.reserve(2 * limit);
    bool has_threshold = false;

    const auto compact = [&]
    {
        IColumn::Permutation best;
        kept_ranks->getPermutation(sort_direction, IColumn::PermutationSortStability::Unstable, limit, nulls_direction, best);
        const size_t keep = std::min(limit, kept.size());
        PODArray<UInt8> selected(kept.size(), 0);
        for (size_t i = 0; i < keep; ++i)
            selected[best[i]] = 1;
        for (size_t i = 0; i < kept.size(); ++i)
            if (!selected[i])
                discard(kept[i].mapped);

        auto ranks = kept_ranks->cloneEmpty();
        ranks->reserve(2 * limit);
        VectorWithMemoryTracking<Candidate> candidates;
        candidates.reserve(2 * limit);
        for (size_t i = 0; i < keep; ++i)
        {
            ranks->insertFrom(*kept_ranks, best[i]);
            candidates.push_back(kept[best[i]]);
        }
        kept_ranks = std::move(ranks);
        kept = std::move(candidates);
        has_threshold = kept.size() == limit;
    };

    /// The states sit in the arena in creation order, not in cell order, so they are prefetched and finalized in batches.
    static constexpr size_t batch_size = 128;
    std::array<Candidate, batch_size> batch;
    PaddedPODArray<AggregateDataPtr> batch_places;
    batch_places.reserve(batch_size);
    auto batch_ranks = rank_function.getResultType()->createColumn();
    batch_ranks->reserve(batch_size);
    PaddedPODArray<Int8> compare_results;
    const size_t rank_state_lines = std::min<size_t>(4, (rank_function.sizeOfData() + CH_CACHE_LINE_SIZE - 1) / CH_CACHE_LINE_SIZE);

    const auto flush = [&]
    {
        const size_t rows = batch_places.size();
        if (!rows)
            return;
        rank_function.insertResultIntoBatchWithoutDestroying(0, rows, batch_places.data(), rank_offset, *batch_ranks, arena);
        /// A compaction inside the batch only tightens the threshold, so the one of the batch start admits a superset.
        const bool filter = has_threshold;
        if (filter)
        {
            compare_results.clear();
            batch_ranks->compareColumn(*kept_ranks, limit - 1, nullptr, compare_results, direction, nulls_direction);
        }
        for (size_t i = 0; i < rows; ++i)
        {
            if (filter && compare_results[i] >= 0)
            {
                discard(batch[i].mapped);
                continue;
            }
            kept_ranks->insertFrom(*batch_ranks, i);
            kept.push_back(batch[i]);
            if (kept.size() == 2 * limit)
                compact();
        }
        batch_ranks->popBack(rows);
        batch_places.clear();
    };

    const auto offer = [&](const TableKey & key, AggregateDataPtr * mapped)
    {
        for (size_t line = 0; line < rank_state_lines; ++line)
            __builtin_prefetch(*mapped + rank_offset + line * CH_CACHE_LINE_SIZE);
        batch[batch_places.size()] = {key, mapped};
        batch_places.push_back(*mapped);
        if (batch_places.size() == batch_size)
            flush();
    };

    /// The method of one `Nullable` or `LowCardinality` key keeps the NULL key in a slot of its own.
    AggregateDataPtr * null_key_place = nullptr;
    if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
    {
        if (data.hasNullKeyData())
        {
            null_key_place = &data.getNullKeyData();
            offer(TableKey{}, null_key_place);
        }
    }
    data.forEachValue([&](const auto & key, auto & mapped) { offer(key, &mapped); });
    flush();
    if (kept.size() > limit)
        compact();

    const size_t keep = kept.size();
    auto out_cols = prepareOutputBlockColumns(params, aggregate_functions, key_types, aggregate_state_types, pools_for_output, /*final=*/true, keep);
    auto shuffled_key_sizes = method.shuffleKeyColumns(out_cols.raw_key_columns, key_sizes);
    const auto & key_sizes_ref = shuffled_key_sizes ? *shuffled_key_sizes : key_sizes;
    IColumn::SerializationSettings serialization_settings{
        .serialize_string_with_zero_byte = params.serialize_string_with_zero_byte};

    PaddedPODArray<AggregateDataPtr> places;
    places.reserve(keep);
    for (const auto & candidate : kept)
    {
        if (candidate.mapped == null_key_place)
            out_cols.key_columns[0]->insertDefault();
        else
            method.insertKeyIntoColumns(candidate.key, out_cols.raw_key_columns, key_sizes_ref, &serialization_settings);
        places.push_back(*candidate.mapped);
    }

    /// All keys are materialized before the table gives up the winners' states, so it still owns every state if a key
    /// insertion throws. `insertResultsIntoColumns` destroys the winners' states after inserting their results.
    for (const auto & candidate : kept)
        *candidate.mapped = nullptr;

    bool use_compiled_functions = false;
#if USE_EMBEDDED_COMPILER
    use_compiled_functions = compiled_aggregate_functions_holder != nullptr && !Method::low_cardinality_optimization;
#endif
    Chunk chunk = insertResultsIntoColumns(places, std::move(out_cols), arena, /*has_null_key_data=*/false, use_compiled_functions);

    finishConvertedTable(data, keep_table_buffer);
    return AggregatedChunk{std::move(chunk), bucket};
}


template <typename Method>
void Aggregator::writeToTemporaryFileImpl(
    AggregatedDataVariants & data_variants,
    Method & method,
    TemporaryBlockStreamHolder & out,
    bool capture_kept_keys_seed) const
{
    size_t max_temporary_block_size_rows = 0;
    size_t max_temporary_block_size_bytes = 0;

    auto update_max_sizes = [&](const Block & block)
    {
        size_t block_size_rows = block.rows();
        size_t block_size_bytes = block.bytes();

        max_temporary_block_size_rows = std::max(block_size_rows, max_temporary_block_size_rows);
        max_temporary_block_size_bytes = std::max(block_size_bytes, max_temporary_block_size_bytes);
    };

    Block header;
    for (size_t i = 0; i < params.keys_size; ++i)
        header.insert({key_types[i]->createColumn(), key_types[i], params.keys[i]});
    for (size_t i = 0; i < params.aggregates_size; ++i)
        header.insert({aggregate_state_types[i]->createColumn(), aggregate_state_types[i], params.aggregates[i].column_name});

    auto to_block = [&](AggregatedChunk && agg_chunk)
    {
        Block block = header.cloneEmpty();
        block.info.bucket_num = agg_chunk.bucket_num;
        block.info.is_overflows = agg_chunk.is_overflows;
        block.setColumns(agg_chunk.chunk.detachColumns());
        return block;
    };

    /// The keys of the buckets, with empty aggregate states, in the mergeable block layout.
    /// Taken from the blocks the write materializes anyway, so it costs one copy of the key
    /// columns; the overflow row is deliberately left out of it.
    MutableColumns seed_columns;
    if (capture_kept_keys_seed)
        seed_columns = header.cloneEmptyColumns();

    for (UInt32 bucket = 0; bucket < Method::Data::NUM_BUCKETS; ++bucket)
    {
        auto agg_chunk = convertOneBucketToChunk(data_variants, method, data_variants.aggregates_pool, false, bucket, /*untruncated_keys=*/nullptr, /*merged_group_count=*/nullptr);
        auto block = to_block(std::move(agg_chunk));
        if (capture_kept_keys_seed)
        {
            const size_t block_rows = block.rows();
            for (size_t i = 0; i < params.keys_size; ++i)
                seed_columns[i]->insertRangeFrom(*block.getByPosition(i).column, 0, block_rows);
            for (size_t i = params.keys_size; i < seed_columns.size(); ++i)
                seed_columns[i]->insertManyDefaults(block_rows);
        }
        out->write(block);
        update_max_sizes(block);
    }

    if (params.overflow_row)
    {
        auto agg_chunk = prepareChunkAndFillWithoutKey(data_variants, false, true);
        auto block = to_block(std::move(agg_chunk));
        out->write(block);
        update_max_sizes(block);
    }

    if (capture_kept_keys_seed)
    {
        Block seed = header.cloneEmpty();
        seed.setColumns(std::move(seed_columns));
        data_variants.kept_keys_seed = std::make_shared<const Block>(std::move(seed));
    }

    /// Pass ownership of the aggregate functions states:
    /// `data_variants` will not destroy them in the destructor, they are now owned by ColumnAggregateFunction objects.
    data_variants.aggregator = nullptr;

    LOG_DEBUG(log, "Max size of temporary block: {} rows, {}.", max_temporary_block_size_rows, ReadableSize(max_temporary_block_size_bytes));
}

template <typename Method, typename TwoLevelMethod>
void NO_INLINE Aggregator::mergeSingleLevelPartitionsImpl(
    Method & dst_method,
    const std::vector<AggregatedDataVariants *> & sources,
    bool merge_by_cell_index,
    Arena * arena,
    size_t num_partitions,
    size_t first_partition,
    const ClaimMergePartition & claim,
    const ParallelMergeThreshold & parallel_merge,
    std::atomic<bool> & is_cancelled) const
{
    /// Set methods (GROUP BY without aggregate functions) have no aggregate states, so merging a source
    /// cell into the destination is just inserting its key - there is nothing to adopt, merge or destroy.
    static constexpr bool is_void_mapped = std::is_void_v<typename Method::Mapped>;

    /// When the merge reads the tables through their cell indexes (`merge_by_cell_index`), a partition of
    /// the merge is a partition of the indexes, the same in every table: the cells of the partition from every table,
    /// then their states, as the bucket merge of two-level tables merges a bucket. Only the destination states of one
    /// partition are touched at a time, and no table is walked for the cells of other partitions. A state with a
    /// destructor stays in its source table until the merge of its partition, whose large groups of states take the pool
    /// together (see `mergeSourceStates`). Otherwise the partition walks the tables source by source. Such a partition
    /// is a large share of the keys, so its pairs of states merge as each source comes, and only the large ones wait for
    /// the pool: holding the pairs of the whole partition for the merge by destination would cost memory and the
    /// locality of the pairs merged source by source.
    using Table = typename Method::Data;
    const bool collects_source_slots = merge_by_cell_index && !all_aggregates_has_trivial_destructor;

    /// The destination state of each pair, and either its source state, detached from the source table, or the slot of
    /// the source cell, whose table keeps the state until the merge of the partition.
    PaddedPODArray<AggregateDataPtr> dst_places;
    PaddedPODArray<AggregateDataPtr> src_places;
    PaddedPODArray<AggregateDataPtr *> src_slots;

    /// Large states (e.g. `uniqExact` sets past the two-level threshold) of the merge source by source are not merged in
    /// place but collected here and merged with all their sources in one parallel pass after the last source.
    DeferredMerges deferred;
    if (!merge_by_cell_index && worthDeferringLargeMerges())
        deferred.resize(params.aggregates_size);
    DeferredMerges * deferred_ptr = deferred.empty() ? nullptr : &deferred;

    /// Adopt or merge one source state into the destination cell it emplaced into.
    auto adopt_or_collect = [&](bool inserted, AggregateDataPtr & dst_data, AggregateDataPtr & src_data)
    {
        if (inserted)
        {
            dst_data = src_data;
            src_data = nullptr;
        }
        else if (is_simple_count)
        {
            getInlineCountState(dst_data) += getInlineCountState(src_data);
            src_data = nullptr;
        }
        else if (collects_source_slots)
        {
            dst_places.push_back(dst_data);
            src_slots.push_back(&src_data);
        }
        else
        {
            dst_places.push_back(dst_data);
            src_places.push_back(src_data);
            src_data = nullptr;
        }
    };

    /// Merges into `dst_table` a source cell that a walk of its table or its cell index handed out. `dst_table` is
    /// the destination table, or the sub-table of the destination that pairs with the walked sub-table of the
    /// source.
    auto merge_cell_into = [&](auto & dst_table, const auto & key, [[maybe_unused]] auto && src_data, size_t hash_value)
    {
        typename std::decay_t<decltype(dst_table)>::LookupResult it;
        bool inserted = false;

        if constexpr (is_void_mapped)
        {
            /// `src_data` is the cell's `VoidMapped` placeholder - the key union is the whole merge.
            dst_table.emplaceIteratedKey(key, it, inserted, hash_value);
        }
        else
        {
            /// A source state can be null if its creation once failed mid-way (see `destroyImpl`).
            if (!src_data)
                return;

            dst_table.emplaceIteratedKey(key, it, inserted, hash_value);
            adopt_or_collect(inserted, it->getMapped(), src_data);
        }
    };

    /// Merges a source cell that a walk of its table or its cell index handed out into the destination table.
    auto merge_cell = [&](const auto & key, auto && src_data, size_t hash_value)
    {
        merge_cell_into(dst_method.data, key, src_data, hash_value);
    };

    auto flush_merges = [&]
    {
        if (dst_places.empty())
            return;
        /// `mergeAndDestroyDetachedBatch` owns the batch from the call on, also when it throws, so the `catch` must not see it.
        SCOPE_EXIT({
            dst_places.clear();
            src_places.clear();
        });
        mergeAndDestroyDetachedBatch(dst_places, src_places, deferred_ptr, arena, is_cancelled, /*skip_compiled=*/ false);
    };

    /// The NULL key of the single-key nullable methods lives in a dedicated slot outside the cells,
    /// so partition 0's worker merges it.
    auto merge_null_slot = [&]([[maybe_unused]] auto & src_table)
    {
        if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
        {
            if (!src_table.hasNullKeyData())
                return;

            auto & dst_table = dst_method.data;
            if constexpr (is_void_mapped)
            {
                /// The null group carries no state: its presence in the destination is all there is.
                dst_table.hasNullKeyData() = true;
            }
            else
            {
                const bool inserted = !dst_table.hasNullKeyData();
                dst_table.hasNullKeyData() = true;
                adopt_or_collect(inserted, dst_table.getNullKeyData(), src_table.getNullKeyData());
            }
            src_table.hasNullKeyData() = false;
        }
    };

    /// The working memory of `mergeSourceStates` in the merge by cell index, which every partition reuses.
    PaddedPODArray<UInt32> order;
    AggregateDataPtrs group;

    /// A partition of the tables walked source by source takes the keys of the two-level buckets `b` with
    /// `b % num_partitions == partition_index`.
    chassert(merge_by_cell_index || std::has_single_bit(num_partitions));
    const size_t partition_mask = num_partitions - 1;

    const auto merge_partition = [&](size_t partition_index)
    {
        const bool owns_null_slot = partition_index == 0;

        if (merge_by_cell_index)
        {
            ProfileEvents::increment(ProfileEvents::AggregationPartitionsMergedByCellIndex);
            if (owns_null_slot)
                for (auto * source : sources)
                    merge_null_slot(getDataVariant<Method>(*source).data);

            /// The tables of one aggregation are indexed with the same partitions, those of the merge.
            for (auto * source : sources)
            {
                chassert(source->cellIndex().numPartitions() == num_partitions);
                source->cellIndex().forEachCell<Table>(partition_index, partition_index + 1, merge_cell);
            }

            if (!collects_source_slots)
            {
                flush_merges();
            }
            else if (!dst_places.empty())
            {
                mergeSourceStates(dst_places, src_slots, parallel_merge, order, group, arena, is_cancelled);
                dst_places.clear();
                src_slots.clear();
            }
            return;
        }

        try
        {
            for (auto * source : sources)
            {
                if (is_cancelled.load(std::memory_order_seq_cst))
                    break;

                auto & src = getDataVariant<Method>(*source).data;

                if (owns_null_slot)
                    merge_null_slot(src);

                if constexpr (IterableCells<Table>)
                {
                    static constexpr size_t prefetch_batch_size = 16;
                    using CellPtr = decltype(&*src.begin());
                    std::array<std::pair<CellPtr, size_t>, prefetch_batch_size> batch;

                    auto it = src.begin();
                    const auto end = src.end();
                    while (it != end)
                    {
                        size_t batch_size = 0;
                        for (; it != end && batch_size < prefetch_batch_size; ++it)
                        {
                            const size_t hash_value = it.getHash();
                            if ((TwoLevelMethod::Data::getBucketFromHash(hash_value) & partition_mask) != partition_index)
                                continue;
                            batch[batch_size++] = {&*it, hash_value};
                        }

                        if (params.enable_prefetch)
                        {
                            for (size_t i = 0; i < batch_size; ++i)
                                dst_method.data.prefetchByHash(batch[i].second);
                        }

                        for (size_t i = 0; i < batch_size; ++i)
                            merge_cell(
                                std::decay_t<decltype(*batch[i].first)>::getKey(batch[i].first->getValue()),
                                batch[i].first->getMapped(),
                                batch[i].second);
                    }
                }
                else if constexpr (requires { std::decay_t<decltype(src)>::forEachSubMapPair(src, src, [](auto &, auto &) {}); })
                {
                    /// A table that dispatches keys over sub-tables (a string table by size class, a table of
                    /// fixed-width keys and a string by whether the string is empty) has no unified cell
                    /// iterator: the sub-tables are merged in pairs.
                    auto & dst_table = dst_method.data;

                    /// A string table keeps the empty-string key in a dedicated slot outside its sub-tables. The
                    /// dispatch hash of that key is 0, so it belongs to partition 0 like the NULL key.
                    if constexpr (requires { src.emptyStringSlot(); })
                    {
                        if (owns_null_slot)
                        {
                            auto & src_slot = src.emptyStringSlot();
                            if (src_slot.hasZero() && src_slot.zeroValue()->getMapped())
                            {
                                auto & dst_slot = dst_table.emptyStringSlot();
                                typename std::decay_t<decltype(dst_slot)>::LookupResult slot_it;
                                bool inserted = false;

                                /// The empty-string slot ignores the key argument.
                                dst_slot.emplace(0, slot_it, inserted, 0);
                                adopt_or_collect(inserted, slot_it->getMapped(), src_slot.zeroValue()->getMapped());
                            }
                        }
                    }

                    std::decay_t<decltype(src)>::forEachSubMapPair(
                        src,
                        dst_table,
                        [&](auto & src_sub, auto & dst_sub)
                        {
                            for (auto it = src_sub.begin(); it != src_sub.end(); ++it)
                            {
                                const size_t hash_value = it.getHash();
                                if ((TwoLevelMethod::Data::getBucketFromHash(hash_value) & partition_mask) != partition_index)
                                    continue;

                                merge_cell_into(dst_sub, std::decay_t<decltype(*it)>::getKey(it->getValue()), it->getMapped(), hash_value);
                            }
                        });
                }
                else
                {
                    static_assert(false, "The aggregation method's table supports neither cell iteration nor sub-table pairing");
                }

                if (!src_places.empty())
                    fiu_do_on(FailPoints::aggregator_merge_collect_states_throw,
                    {
                        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault while collecting the states of a merge");
                    });

                flush_merges();
            }
        }
        catch (...)
        {
            /// The queued states are detached from their source tables and not merged yet.
            destroyDetachedSources(src_places, /*first_function=*/ 0, /*skip_compiled=*/ false);
            destroyDeferredMergeSources(deferred);
            throw;
        }

        /// On cancellation this only frees the deferred source states: the partition's result is thrown away.
        if (deferred_ptr)
            mergeDeferredLargeStates(deferred, arena, is_cancelled, /*destroy_sources=*/ true);
    };

    /// The partitions hold disjoint keys, so every partition that the worker claims merges into the one destination.
    for (std::optional<size_t> partition_index = first_partition; partition_index; partition_index = claim(dst_method.data.size()))
    {
        if (is_cancelled.load(std::memory_order_seq_cst))
            break;
        merge_partition(*partition_index);
    }
}

/// A set method has no aggregate states: it never takes the inline-count path of the map version below,
/// and has no compiled aggregate functions either, so converting its table to chunks only emits the keys.
template <typename Method, typename Table>
requires SetAggregationMethod<Method>
Chunks
Aggregator::convertToBlockImpl(
    Method & method,
    Table & data,
    Arena *,
    Arenas & aggregates_pools,
    bool final,
    size_t rows,
    bool return_single_block,
    size_t max_rows_per_block,
    bool,
    UntruncatedAggregationKeys *,
    bool keep_table_buffer) const
{
    if (data.empty())
    {
        auto && out_cols = prepareOutputBlockColumns(params, aggregate_functions, key_types, aggregate_state_types, aggregates_pools, final, rows);
        Chunks result;
        result.emplace_back(finalizeChunk(params, std::move(out_cols), final));
        return result;
    }

    Chunks res = convertToBlockImplKeysOnly(method, data, aggregates_pools, final, return_single_block, max_rows_per_block);

    /// In order to release memory early.
    finishConvertedTable(data, keep_table_buffer);

    return res;
}

template <typename Method, typename Table>
requires MapAggregationMethod<Method>
Chunks
Aggregator::convertToBlockImpl(
    Method & method,
    Table & data,
    Arena * arena,
    Arenas & aggregates_pools,
    bool final,
    size_t rows,
    bool return_single_block,
    size_t max_rows_per_block,
    bool allow_having_prefilter,
    UntruncatedAggregationKeys * untruncated_keys,
    bool keep_table_buffer) const
{
    if (data.empty())
    {
        auto && out_cols = prepareOutputBlockColumns(params, aggregate_functions, key_types, aggregate_state_types, aggregates_pools, final, rows);
        Chunks result;
        result.emplace_back(finalizeChunk(params, std::move(out_cols), final));
        return result;
    }
    Chunks res;

    if (is_simple_count)
    {
        const size_t max_block_size = convertedBlockSize(data.size(), params.max_block_size, max_rows_per_block, return_single_block);

        std::optional<OutputBlockColumns> out_cols;
        std::optional<Sizes> shuffled_key_sizes;
        Chunks chunks;
        AggregateFunctionCountData * states = nullptr;
        size_t rows_in_current_block = 0;
        size_t rows_in_states = 0;
        ColumnUInt64 * out_count_col = nullptr;

        /// Allocates enough count states (+1 for nullKeyData) to store inlined states in data.
        if (!final)
        {
            states = reinterpret_cast<AggregateFunctionCountData *>(
                arena->alignedAlloc(sizeof(AggregateFunctionCountData) * (data.size() + 1), alignof(AggregateFunctionCountData)));
        }

        auto init_out_cols = [&]()
        {
            out_cols = prepareOutputBlockColumns(params, aggregate_functions, key_types, aggregate_state_types, aggregates_pools, final, max_block_size);

            if (final)
                out_count_col = assert_cast<ColumnUInt64 *>(out_cols->final_aggregate_columns[0].get());

            if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
            {
                /**
                 * When one_key_nullable_optimization is enabled, null data will be written to the key column and result column in advance.
                 * And in insertResultsIntoColumns need to allocate memory for null data.
                 */
                if (data.hasNullKeyData())
                {
                    if (final)
                    {
                        out_cols->key_columns[0]->insertDefault();
                        out_count_col->insertValue(getInlineCountState(data.getNullKeyData()));
                        data.hasNullKeyData() = false;
                    }
                    else
                    {
                        out_cols->raw_key_columns[0]->insertDefault();
                        states[rows_in_states].count = getInlineCountState(data.getNullKeyData());
                        out_cols->aggregate_columns_data[0]->push_back(reinterpret_cast<AggregateDataPtr>(&states[rows_in_states]));

                        ++rows_in_states;
                        data.getNullKeyData() = nullptr;
                        data.hasNullKeyData() = false;
                    }

                    ++rows_in_current_block;
                }
            }

            shuffled_key_sizes = method.shuffleKeyColumns(out_cols->raw_key_columns, key_sizes);
        };

        init_out_cols();

        /// Here the lone aggregate's state is the mapped value itself, so a rejected group has nothing to destroy.
        size_t skipped = 0;

        std::optional<MaterializedKeyBytesMeter<Method>> key_bytes_meter;
        if (untruncated_keys)
        {
            key_bytes_meter.emplace(
                method,
                prepareOutputBlockColumns(
                    params, aggregate_functions, key_types, aggregate_state_types, aggregates_pools, final, /*rows=*/1),
                key_sizes,
                params.serialize_string_with_zero_byte,
                /*keep_sample=*/true);
            /// `init_out_cols` has already emitted the NULL group, if there is one, as a default key.
            if (rows_in_current_block != 0)
                key_bytes_meter->addDefaultKey();
        }

        auto fill_blocks = [&]<bool is_final, bool prefilter>(const auto & key, auto & mapped)
        {
            if (key_bytes_meter)
                key_bytes_meter->add(method, key);

            if constexpr (prefilter)
            {
                if (!havingPrefilterKeeps(getInlineCountState(mapped)))
                {
                    ++skipped;
                    return;
                }
            }

            if (!out_cols.has_value())
                init_out_cols();

            const auto & key_sizes_ref = shuffled_key_sizes ? *shuffled_key_sizes : key_sizes;
            IColumn::SerializationSettings serialization_settings{
                .serialize_string_with_zero_byte = params.serialize_string_with_zero_byte};
            method.insertKeyIntoColumns(key, out_cols->raw_key_columns, key_sizes_ref, &serialization_settings);

            if constexpr (is_final)
            {
                out_count_col->insertValue(getInlineCountState(mapped));
            }
            else
            {
                states[rows_in_states].count = getInlineCountState(mapped);
                out_cols->aggregate_columns_data[0]->push_back(reinterpret_cast<AggregateDataPtr>(&states[rows_in_states]));
            }

            ++rows_in_current_block;
            ++rows_in_states;
            if (!return_single_block && rows_in_current_block >= max_block_size)
            {
                chunks.emplace_back(finalizeChunk(params, std::move(out_cols.value()), final));
                out_cols.reset();
                rows_in_current_block = 0;
            }
        };

        if (final && allow_having_prefilter)
        {
            chassert(params.having_prefilter_count_index == 0);
            data.forEachValue([&](const auto & key, auto & mapped) { fill_blocks.template operator()<true, true>(key, mapped); });
        }
        else if (final)
            data.forEachValue([&](const auto & key, auto & mapped) { fill_blocks.template operator()<true, false>(key, mapped); });
        else
            data.forEachValue([&](const auto & key, auto & mapped) { fill_blocks.template operator()<false, false>(key, mapped); });

        if (skipped)
            ProfileEvents::increment(ProfileEvents::AggregationHavingPrefilterGroupsSkipped, skipped);

        if (untruncated_keys)
        {
            untruncated_keys->bytes = key_bytes_meter->getBytes();
            untruncated_keys->sample_columns = key_bytes_meter->detachSample();
        }

        if (return_single_block)
        {
            chunks.emplace_back(finalizeChunk(params, std::move(out_cols).value(), final));
            /// Like the general paths below: the inline count values are copied out (final)
            /// or rebuilt as arena states (non-final), so the table can be cleared or released.
            finishConvertedTable(data, keep_table_buffer);
            return chunks;
        }

        if (rows_in_current_block)
            chunks.emplace_back(finalizeChunk(params, std::move(out_cols).value(), final));

        finishConvertedTable(data, keep_table_buffer);
        return chunks;
    }

    bool use_compiled_functions = false;
    if (final)
    {
#if USE_EMBEDDED_COMPILER
        use_compiled_functions = compiled_aggregate_functions_holder != nullptr && !Method::low_cardinality_optimization;
#endif
        res = convertToBlockImplFinal<Method>(
            method, data, arena, aggregates_pools, use_compiled_functions, return_single_block, max_rows_per_block, allow_having_prefilter, untruncated_keys);
    }
    else
    {
        res = convertToBlockImplNotFinal(method, data, aggregates_pools, rows, return_single_block, max_rows_per_block);
    }

    /// In order to release memory early.
    finishConvertedTable(data, keep_table_buffer);

    return res;
}


template <typename Mapped>
inline void Aggregator::insertAggregatesIntoColumns(Mapped & mapped, MutableColumns & final_aggregate_columns, Arena * arena) const
{
    /** Final values of aggregate functions are inserted to columns.
      * Then states of aggregate functions, that are not longer needed, are destroyed.
      *
      * We mark already destroyed states with "nullptr" in data,
      *  so they will not be destroyed in destructor of Aggregator
      * (other values will be destroyed in destructor in case of exception).
      *
      * But it becomes tricky, because we have multiple aggregate states pointed by a single pointer in data.
      * So, if exception is thrown in the middle of moving states for different aggregate functions,
      *  we have to catch exceptions and destroy all the states that are no longer needed,
      *  to keep the data in consistent state.
      *
      * It is also tricky, because there are aggregate functions with "-State" modifier.
      * When we call "insertResultInto" for them, they insert a pointer to the state to ColumnAggregateFunction
      *  and ColumnAggregateFunction will take ownership of this state.
      * So, for aggregate functions with "-State" modifier, only states of all combinators that are used
      *  after -State will be destroyed after result has been transferred to ColumnAggregateFunction.
      *  For example, if we have function `uniqStateForEachMap` after aggregation we should destroy all states that
      *  were created by combinators `-ForEach` and `-Map`, because resulting ColumnAggregateFunction will be
      *  responsible only for destruction of the states created by `uniq` function.
      * But we should mark that the data no longer owns these states.
      */

    size_t insert_i = 0;
    std::exception_ptr exception;

    try
    {
        /// Insert final values of aggregate functions into columns.
        for (; insert_i < params.aggregates_size; ++insert_i)
            aggregate_functions[insert_i]->insertResultInto(
                mapped + offsets_of_aggregate_states[insert_i],
                *final_aggregate_columns[insert_i],
                arena);
    }
    catch (...)
    {
        exception = std::current_exception();
    }

    /** Destroy states that are no longer needed. This loop does not throw.
        *
        * For functions with -State combinator we destroy only states of all combinators that are used
        *  after -State, because the ownership of the rest states is transferred to ColumnAggregateFunction
        *  and ColumnAggregateFunction will take care.
        *
        * But it's only for states that has been transferred to ColumnAggregateFunction
        *  before exception has been thrown;
        */
    for (size_t destroy_i = 0; destroy_i < params.aggregates_size; ++destroy_i)
    {
        if (destroy_i < insert_i)
            aggregate_functions[destroy_i]->destroyUpToState(mapped + offsets_of_aggregate_states[destroy_i]);
        else
            aggregate_functions[destroy_i]->destroy(mapped + offsets_of_aggregate_states[destroy_i]);
    }

    /// Mark the cell as destroyed so it will not be destroyed in destructor.
    mapped = nullptr;

    if (exception)
        std::rethrow_exception(exception);
}

/// Converting a set method's table to chunks is only a matter of emitting the keys. It has no aggregate
/// states, so `final` changes nothing about the rows produced - it only selects the header that
/// `prepareOutputBlockColumns` and `finalizeChunk` build - and one function covers both, where the map
/// methods need `convertToBlockImplFinal` and `convertToBlockImplNotFinal` separately.
template <typename Method, typename Table>
requires SetAggregationMethod<Method>
Chunks Aggregator::convertToBlockImplKeysOnly(
    Method & method, Table & data, Arenas & aggregates_pools, bool final, bool return_single_block, size_t max_rows_per_block) const
{
    const size_t max_block_size = convertedBlockSize(data.size(), params.max_block_size, max_rows_per_block, return_single_block);

    std::optional<OutputBlockColumns> out_cols;
    std::optional<Sizes> shuffled_key_sizes;
    size_t rows_in_current_block = 0;
    Chunks chunks;

    auto init_out_cols = [&]()
    {
        out_cols = prepareOutputBlockColumns(params, aggregate_functions, key_types, aggregate_state_types, aggregates_pools, final, max_block_size);

        /// The NULL group lives outside the cells; it carries no state to insert alongside its key.
        if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
        {
            if (data.hasNullKeyData())
            {
                out_cols->raw_key_columns[0]->insertDefault();
                ++rows_in_current_block;
                data.hasNullKeyData() = false;
            }
        }

        shuffled_key_sizes = method.shuffleKeyColumns(out_cols->raw_key_columns, key_sizes);
    };

    // should be invoked at least once, because null data might be the only content of the `data`
    init_out_cols();

    data.forEachValue(
        [&](const auto & key)
        {
            if (!out_cols.has_value())
                init_out_cols();

            const auto & key_sizes_ref = shuffled_key_sizes ? *shuffled_key_sizes : key_sizes;
            IColumn::SerializationSettings serialization_settings{
                .serialize_string_with_zero_byte = params.serialize_string_with_zero_byte};
            method.insertKeyIntoColumns(key, out_cols->raw_key_columns, key_sizes_ref, &serialization_settings);

            ++rows_in_current_block;
            if (!return_single_block && rows_in_current_block >= max_block_size)
            {
                chunks.emplace_back(finalizeChunk(params, std::move(out_cols.value()), final));
                out_cols.reset();
                rows_in_current_block = 0;
            }
        });

    if (return_single_block)
    {
        chunks.emplace_back(finalizeChunk(params, std::move(out_cols).value(), final));
        return chunks;
    }

    if (out_cols.has_value())
        chunks.emplace_back(finalizeChunk(params, std::move(out_cols.value()), final));
    return chunks;
}

template <typename Method, typename Table>
Chunks Aggregator::convertToBlockImplFinal(
    Method & method,
    Table & data,
    Arena * arena,
    Arenas & aggregates_pools,
    bool use_compiled_functions [[maybe_unused]],
    bool return_single_block,
    size_t max_rows_per_block,
    bool allow_having_prefilter,
    UntruncatedAggregationKeys * untruncated_keys) const
{
    const size_t max_block_size = convertedBlockSize(data.size(), params.max_block_size, max_rows_per_block, return_single_block);
    const bool final = true;

    std::optional<OutputBlockColumns> out_cols;
    std::optional<Sizes> shuffled_key_sizes;
    PaddedPODArray<AggregateDataPtr> places;
    bool has_null_key_data = false;
    Chunks chunks;

    auto init_out_cols = [&]()
    {
        out_cols = prepareOutputBlockColumns(params, aggregate_functions, key_types, aggregate_state_types, aggregates_pools, final, max_block_size);

        if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
        {
            /**
             * When one_key_nullable_optimization is enabled, null data will be written to the key column and result column in advance.
             * And in insertResultsIntoColumns need to allocate memory for null data.
             */
            if (data.hasNullKeyData())
            {
                has_null_key_data = true;
                out_cols->key_columns[0]->insertDefault();
                insertAggregatesIntoColumns(data.getNullKeyData(), out_cols->final_aggregate_columns, arena);
                data.hasNullKeyData() = false;
            }
        }

        shuffled_key_sizes = method.shuffleKeyColumns(out_cols->raw_key_columns, key_sizes);

        places.reserve(max_block_size);
    };

    // should be invoked at least once, because null data might be the only content of the `data`
    init_out_cols();

    std::optional<MaterializedKeyBytesMeter<Method>> key_bytes_meter;
    if (untruncated_keys)
    {
        key_bytes_meter.emplace(
            method,
            prepareOutputBlockColumns(
                params, aggregate_functions, key_types, aggregate_state_types, aggregates_pools, final, /*rows=*/1),
            key_sizes,
            params.serialize_string_with_zero_byte,
            /*keep_sample=*/true);
        if (has_null_key_data)
            key_bytes_meter->addDefaultKey();
    }

    size_t skipped = 0;
    size_t count_offset = 0;
    std::vector<size_t> nontrivial_destructors;
    if (allow_having_prefilter)
    {
        chassert(params.having_prefilter_count_index < params.aggregates_size);
        count_offset = offsets_of_aggregate_states[params.having_prefilter_count_index];
        for (size_t i = 0; i < params.aggregates_size; ++i)
            if (!aggregate_functions[i]->hasTrivialDestructor())
                nontrivial_destructors.push_back(i);
    }

    auto fill_block = [&]<bool prefilter>(const auto & key, auto & mapped)
    {
        if (key_bytes_meter)
            key_bytes_meter->add(method, key);

        if constexpr (prefilter)
        {
            if (!havingPrefilterKeeps(getCountState(mapped + count_offset)))
            {
                ++skipped;
                /// The conversion clears the bucket, so no later sweep will reach a rejected cell's states.
                for (const auto i : nontrivial_destructors)
                    aggregate_functions[i]->destroy(mapped + offsets_of_aggregate_states[i]);
                mapped = nullptr;
                return;
            }
        }

        if (unlikely(!out_cols.has_value()))
            init_out_cols();

        const auto & key_sizes_ref = shuffled_key_sizes ? *shuffled_key_sizes : key_sizes;
        IColumn::SerializationSettings serialization_settings{
            .serialize_string_with_zero_byte = params.serialize_string_with_zero_byte};
        if (unlikely(places.size() == 1))
            fiu_do_on(FailPoints::aggregator_convert_queued_states_throw,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault while converting the states of a block");
            });
        method.insertKeyIntoColumns(key, out_cols->raw_key_columns, key_sizes_ref, &serialization_settings);
        places.emplace_back(mapped);

        /// Mark the cell as destroyed so it will not be destroyed in destructor.
        mapped = nullptr;

        if (!return_single_block && places.size() >= max_block_size)
        {
            /// `insertResultsIntoColumns` owns the states of `places` from the call on, also when it throws, so the `catch` must not see them.
            SCOPE_EXIT({ places.clear(); });
            chunks.emplace_back(
                insertResultsIntoColumns(places, std::move(out_cols.value()), arena, has_null_key_data, use_compiled_functions));
            out_cols.reset();
            has_null_key_data = false;
        }
    };

    try
    {
        if (allow_having_prefilter)
            data.forEachValue([&](const auto & key, auto & mapped) { fill_block.template operator()<true>(key, mapped); });
        else
            data.forEachValue([&](const auto & key, auto & mapped) { fill_block.template operator()<false>(key, mapped); });

        if (skipped)
            ProfileEvents::increment(ProfileEvents::AggregationHavingPrefilterGroupsSkipped, skipped);

        if (untruncated_keys)
        {
            untruncated_keys->bytes = key_bytes_meter->getBytes();
            untruncated_keys->sample_columns = key_bytes_meter->detachSample();
        }
    }
    catch (...)
    {
        /// The cells of the queued states are already nulled, so the table no longer destroys them.
        destroyDetachedSources(places, /*first_function=*/ 0, /*skip_compiled=*/ false);
        throw;
    }

    if (return_single_block)
    {
        chunks.emplace_back(
            insertResultsIntoColumns(places, std::move(out_cols.value()), arena, has_null_key_data, use_compiled_functions));
        return chunks;
    }

    if (out_cols.has_value())
    {
        chunks.emplace_back(
            insertResultsIntoColumns(places, std::move(out_cols.value()), arena, has_null_key_data, use_compiled_functions));
    }
    return chunks;
}

template <typename Method, typename Table>
Chunks NO_INLINE
Aggregator::convertToBlockImplNotFinal(Method & method, Table & data, Arenas & aggregates_pools, size_t, bool return_single_block, size_t max_rows_per_block) const
{
    const size_t max_block_size = convertedBlockSize(data.size(), params.max_block_size, max_rows_per_block, return_single_block);
    const bool final = false;
    Chunks res_chunks;

    std::optional<OutputBlockColumns> out_cols;
    std::optional<Sizes> shuffled_key_sizes;
    size_t rows_in_current_block = 0;

    auto init_out_cols = [&]()
    {
        out_cols = prepareOutputBlockColumns(params, aggregate_functions, key_types, aggregate_state_types, aggregates_pools, final, max_block_size);

        if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
        {
            if (data.hasNullKeyData())
            {
                out_cols->raw_key_columns[0]->insertDefault();

                for (size_t i = 0; i < params.aggregates_size; ++i)
                    out_cols->aggregate_columns_data[i]->push_back(data.getNullKeyData() + offsets_of_aggregate_states[i]);

                ++rows_in_current_block;
                data.getNullKeyData() = nullptr;
                data.hasNullKeyData() = false;
            }
        }

        shuffled_key_sizes = method.shuffleKeyColumns(out_cols->raw_key_columns, key_sizes);
    };

    // should be invoked at least once, because null data might be the only content of the `data`
    init_out_cols();
    data.forEachValue(
        [&](const auto & key, auto & mapped)
        {
            if (!out_cols.has_value())
                init_out_cols();

            const auto & key_sizes_ref = shuffled_key_sizes ? *shuffled_key_sizes : key_sizes;
            IColumn::SerializationSettings serialization_settings{
                .serialize_string_with_zero_byte = params.serialize_string_with_zero_byte};
            method.insertKeyIntoColumns(key, out_cols->raw_key_columns, key_sizes_ref, &serialization_settings);

            /// reserved, so push_back does not throw exceptions
            for (size_t i = 0; i < params.aggregates_size; ++i)
                out_cols->aggregate_columns_data[i]->push_back(mapped + offsets_of_aggregate_states[i]);

            mapped = nullptr;

            ++rows_in_current_block;
            if (!return_single_block && rows_in_current_block >= max_block_size)
            {
                res_chunks.emplace_back(finalizeChunk(params, std::move(out_cols.value()), final));
                out_cols.reset();
                rows_in_current_block = 0;
            }
        });

    if (return_single_block)
    {
        res_chunks.emplace_back(finalizeChunk(params, std::move(out_cols).value(), final));
        return res_chunks;
    }

    if (rows_in_current_block)
        res_chunks.emplace_back(finalizeChunk(params, std::move(out_cols).value(), final));
    return res_chunks;
}

template <typename Method>
Aggregator::AggregatedChunks Aggregator::prepareChunksAndFillTwoLevelImpl(AggregatedDataVariants & data_variants, Method & method, bool final) const
{
    /// TODO Make a custom threshold.
    const bool use_thread_pool = params.max_threads > 1 && data_variants.sizeWithoutOverflowRow() > 100000 && data_variants.isTwoLevel();
    const size_t max_threads = use_thread_pool ? params.max_threads : 1;
    if (max_threads > data_variants.aggregates_pools.size())
        for (size_t i = data_variants.aggregates_pools.size(); i < max_threads; ++i)
            data_variants.aggregates_pools.push_back(std::make_shared<Arena>());

    std::atomic<UInt32> next_bucket_to_merge = 0;
    /// The chunks by bucket number: the threads take the buckets in turn, but the result must be in the order of buckets,
    /// as the memory-efficient merging (`GroupingAggregatedTransform`) of a remote result relies on it.
    std::vector<std::optional<AggregatedChunk>> res(Method::Data::NUM_BUCKETS);

    auto converter = [this, &next_bucket_to_merge, &method, &data_variants, &res, final](const size_t thread_id)
    {
        while (true)
        {
            UInt32 bucket = next_bucket_to_merge.fetch_add(1);

            if (bucket >= Method::Data::NUM_BUCKETS)
                break;

            if (method.data.impls[bucket].empty())
                continue;

            /// Select Arena to avoid race conditions
            Arena * arena = data_variants.aggregates_pools.at(thread_id).get();
            res[bucket].emplace(convertOneBucketToChunk(data_variants, method, arena, final, bucket, /*untruncated_keys=*/nullptr, /*merged_group_count=*/nullptr));
        }
    };

    ThreadPoolCallbackRunnerLocal<void> runner(*thread_pool, ThreadName::AGGREGATOR_POOL);
    /// Reserve the tracking slots before scheduling: otherwise `enqueueAndKeepTrack` could throw after the pool
    /// has accepted a job, and nothing would wait for that job while it uses `converter` and `res` by reference.
    runner.reserve(max_threads - 1);
    try
    {
        for (size_t thread_id = 0; thread_id < max_threads - 1; ++thread_id)
        {
            /// Passing converter as a reference is fine, it will outlive runner. Also it's arguments will outlive it too
            /// Even if it didn't we capture all exceptions and wait for all tasks, so all of them will be deleted before arguments
            /// will be destroyed
            runner.enqueueAndKeepTrack([&converter, thread_id]() { return converter(thread_id); }, Priority{});
        }
        converter(max_threads - 1);
    }
    catch (...) // Ok: wait for parallel tasks to finish before rethrowing
    {
        runner.waitForAllToFinishAndRethrowFirstError();
        /// The exception may come from the synchronous conversion or from scheduling, with no task having failed.
        throw;
    }

    runner.cancelScheduledAndWaitForStartedAndRethrowFirstError();

    AggregatedChunks chunks;
    for (auto & chunk : res)
        if (chunk)
            chunks.push_back(std::move(*chunk));
    return chunks;
}

template <typename Method, typename Table>
void NO_INLINE Aggregator::mergeDataNullKey(
    Table & table_dst,
    Table & table_src,
    Arena * arena,
    DeferredMerges * deferred) const
{
    if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
    {
        if (table_src.hasNullKeyData())
        {
            if (!table_dst.hasNullKeyData())
            {
                table_dst.hasNullKeyData() = true;
                table_dst.getNullKeyData() = table_src.getNullKeyData();
            }
            else
            {
                /// The NULL group can be the dominant one, so its large states are deferred like those of the cells.
                mergeAndDestroyRowOrDefer(table_dst.getNullKeyData(), table_src.getNullKeyData(), arena, deferred);
            }

            table_src.hasNullKeyData() = false;
            table_src.getNullKeyData() = nullptr;
        }
    }
}

template <typename Table>
static void NO_INLINE mergeDataNullKeySimpleCount(Table & table_dst, Table & table_src)
{
    if (table_src.hasNullKeyData())
    {
        if (!table_dst.hasNullKeyData())
        {
            table_dst.hasNullKeyData() = true;
            table_dst.getNullKeyData() = table_src.getNullKeyData();
        }
        else
        {
            getInlineCountState(table_dst.getNullKeyData()) += getInlineCountState(table_src.getNullKeyData());
        }

        table_src.hasNullKeyData() = false;
        table_src.getNullKeyData() = nullptr;
    }
}

template <typename Method, typename Table>
requires SetAggregationMethod<Method>
void NO_INLINE Aggregator::mergeDataImpl(
    Table & table_dst, Table & table_src, Arena * arena, bool, bool prefetch, std::atomic<bool> &, const ParallelMergeWorker *,
    DeferredMerges *)
    const
{
    if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
        mergeDataNullKey<Method, Table>(table_dst, table_src, arena);

    if (prefetch)
        table_src.template mergeToViaEmplace<true>(table_dst);
    else
        table_src.template mergeToViaEmplace<false>(table_dst);
    table_src.clearAndShrink();
}

template <typename Method, typename Table>
requires MapAggregationMethod<Method>
void NO_INLINE Aggregator::mergeDataImpl(
    Table & table_dst, Table & table_src, Arena * arena, bool use_compiled_functions [[maybe_unused]],
    bool prefetch, std::atomic<bool> & is_cancelled, const ParallelMergeWorker * parallel_worker,
    DeferredMerges * deferred) const
{
    if (is_simple_count)
    {
        if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
            mergeDataNullKeySimpleCount(table_dst, table_src);

        auto merge = [&](AggregateDataPtr & __restrict dst, AggregateDataPtr & __restrict src, bool inserted)
        {
            if (inserted)
                getInlineCountState(dst) = getInlineCountState(src);
            else
                getInlineCountState(dst) += getInlineCountState(src);
        };

        if (parallel_worker)
        {
            if constexpr (std::is_same_v<Method, typename decltype(AggregatedDataVariants::key8)::element_type> ||
                std::is_same_v<Method, typename decltype(AggregatedDataVariants::key16)::element_type>)
                table_src.mergeToViaIndexFilter(table_dst, std::move(merge), parallel_worker->worker_id, parallel_worker->total_worker);
        }
        else
        {
            if (prefetch)
                table_src.template mergeToViaEmplace<decltype(merge), true>(table_dst, std::move(merge));
            else
                table_src.template mergeToViaEmplace<decltype(merge), false>(table_dst, std::move(merge));
            table_src.clearAndShrink();
        }
        return;
    }

    if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
        mergeDataNullKey<Method, Table>(table_dst, table_src, arena, deferred);

    PaddedPODArray<AggregateDataPtr> dst_places;
    PaddedPODArray<AggregateDataPtr> src_places;

    auto merge = [&](AggregateDataPtr & __restrict dst, AggregateDataPtr & __restrict src, bool inserted)
    {
        if (!inserted)
        {
            dst_places.push_back(dst);
            src_places.push_back(src);
        }
        else
        {
            dst = src;
        }

        src = nullptr;
    };

    try
    {
        if (parallel_worker)
        {
            if constexpr (std::is_same_v<Method, typename decltype(AggregatedDataVariants::key8)::element_type> ||
                std::is_same_v<Method, typename decltype(AggregatedDataVariants::key16)::element_type>)
                table_src.mergeToViaIndexFilter(table_dst, std::move(merge), parallel_worker->worker_id, parallel_worker->total_worker);
        }
        else
        {
            if (prefetch)
                table_src.template mergeToViaEmplace<decltype(merge), true>(table_dst, std::move(merge));
            else
                table_src.template mergeToViaEmplace<decltype(merge), false>(table_dst, std::move(merge));
            table_src.clearAndShrink();
        }

        if (!src_places.empty())
            fiu_do_on(FailPoints::aggregator_merge_collect_states_throw,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault while collecting the states of a merge");
            });
    }
    catch (...)
    {
        /// The queued states are detached from `table_src` and not merged yet.
        destroyDetachedSources(src_places, /*first_function=*/ 0, /*skip_compiled=*/ false);
        throw;
    }

    /// `mergeAndDestroyDetachedBatch` owns the batch from the call on, also when it throws, so the `catch` must not see it.
#if USE_EMBEDDED_COMPILER
    if (use_compiled_functions)
    {
        mergeStatesWithCompiledFunctions(dst_places, src_places);

        mergeAndDestroyDetachedBatch(dst_places, src_places, deferred, arena, is_cancelled, /*skip_compiled=*/ true);
        return;
    }
#endif

    mergeAndDestroyDetachedBatch(dst_places, src_places, deferred, arena, is_cancelled, /*skip_compiled=*/ false);
}

template <typename Method, typename Table>
requires SetAggregationMethod<Method>
void NO_INLINE Aggregator::mergeDataNoMoreKeysImpl(
    Table & table_dst, AggregatedDataWithoutKey &, Table & table_src, Arena * arena, DeferredMerges *) const
{
    /// What separates the two for a map method is where the states of the refused keys go: here into the
    /// overflow row, in `mergeDataOnlyExistingKeysImpl` nowhere. A set method has no states, so the overflow
    /// row would receive nothing and the two are the same operation.
    mergeDataOnlyExistingKeysImpl<Method, Table>(table_dst, table_src, arena, nullptr);
}

template <typename Method, typename Table>
requires MapAggregationMethod<Method>
void NO_INLINE Aggregator::mergeDataNoMoreKeysImpl(
    Table & table_dst,
    AggregatedDataWithoutKey & overflows,
    Table & table_src,
    Arena * arena,
    DeferredMerges * deferred) const
{
    if (is_simple_count)
    {
        if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
            mergeDataNullKeySimpleCount(table_dst, table_src);

        table_src.mergeToViaFind(table_dst, [&](AggregateDataPtr & __restrict dst, AggregateDataPtr & __restrict src, bool found)
        {
            if (found)
                getInlineCountState(dst) += getInlineCountState(src);
            else
                getCountState(overflows) += getInlineCountState(src);
        });
        table_src.clearAndShrink();
        return;
    }

    /// Note : will create data for NULL key if not exist
    if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
        mergeDataNullKey<Method, Table>(table_dst, table_src, arena, deferred);

    table_src.mergeToViaFind(table_dst, [&](AggregateDataPtr dst, AggregateDataPtr & src, bool found)
    {
        mergeAndDestroyRowOrDefer(found ? dst : overflows, src, arena, deferred);
        src = nullptr;
    });
    table_src.clearAndShrink();
}

template <typename Method, typename Table>
requires SetAggregationMethod<Method>
void NO_INLINE Aggregator::mergeDataOnlyExistingKeysImpl(Table & table_dst, Table & table_src, Arena * arena, DeferredMerges *) const
{
    /// The NULL group is carried over as the map version does: it lives outside the cells, so the "no more
    /// keys" cutoff does not apply to it and dropping it would lose a group the query is meant to return.
    if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
        mergeDataNullKey<Method, Table>(table_dst, table_src, arena);

    /// A set method has no aggregate states, so the keys already in dst stay and the keys only in src are
    /// dropped - nothing to merge. The source is still consumed: releasing it here is what keeps the tables
    /// of the threads not yet merged from being held until the whole merge finishes.
    table_src.clearAndShrink();
}

template <typename Method, typename Table>
requires MapAggregationMethod<Method>
void NO_INLINE Aggregator::mergeDataOnlyExistingKeysImpl(
    Table & table_dst,
    Table & table_src,
    Arena * arena,
    DeferredMerges * deferred) const
{
    if (is_simple_count)
    {
        if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
            mergeDataNullKeySimpleCount(table_dst, table_src);

        table_src.mergeToViaFind(table_dst, [&](AggregateDataPtr & __restrict dst, AggregateDataPtr & __restrict src, bool found)
        {
            if (!found)
                return;
            getInlineCountState(dst) += getInlineCountState(src);
        });
        table_src.clearAndShrink();
        return;
    }

    /// Note : will create data for NULL key if not exist
    if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
        mergeDataNullKey<Method, Table>(table_dst, table_src, arena, deferred);

    table_src.mergeToViaFind(table_dst,
        [&](AggregateDataPtr dst, AggregateDataPtr & src, bool found)
    {
        if (!found)
            return;

        mergeAndDestroyRowOrDefer(dst, src, arena, deferred);
        src = nullptr;
    });

    /// The merged cells are null by now, so this destroys the states of the keys missing from `table_dst`.
    if (!all_aggregates_has_trivial_destructor)
        destroyImpl<Method>(table_src);
    table_src.clearAndShrink();
}

template <typename Method>
void NO_INLINE Aggregator::mergeSingleLevelDataImpl(
    ManyAggregatedDataVariants & non_empty_data, std::atomic<bool> & is_cancelled) const
{
    AggregatedDataVariantsPtr & res = non_empty_data[0];
    bool no_more_keys = false;

    /// The merge inserts into the first table, which may move its cells, so its cell index goes.
    res->dropCellIndex();

    /// Enabled for all key types: unlike `executeImplBatch`, the merge path prefetches by the hash
    /// already stored in the source cell (`mergeToViaEmplace`), so it never rebuilds a key and
    /// `has_cheap_key_holder` does not apply here.
    const bool prefetch = params.enable_prefetch
        && (getDataVariant<Method>(*res).data.getBufferSizeInBytes()
            > minBytesForPrefetch<typename Method::Data, Method::State::has_mapped>(min_bytes_for_prefetch));

    DeferredMerges deferred;
    if (worthDeferringLargeMerges())
        deferred.resize(params.aggregates_size);
    DeferredMerges * deferred_ptr = deferred.empty() ? nullptr : &deferred;

    try
    {
        /// We merge all aggregation results to the first, need to ensure non_empty_data size is greater than 1.
        for (size_t result_num = 1, size = non_empty_data.size(); result_num < size; ++result_num)
        {
            if (!checkLimits(res->sizeWithoutOverflowRow(), no_more_keys))
                break;

            AggregatedDataVariants & current = *non_empty_data[result_num];

            if (!no_more_keys)
            {
#if USE_EMBEDDED_COMPILER
                if (compiled_aggregate_functions_holder)
                {
                    mergeDataImpl<Method>(
                        getDataVariant<Method>(*res).data, getDataVariant<Method>(current).data, res->aggregates_pool, true, prefetch,
                        is_cancelled, nullptr, deferred_ptr);
                }
                else
#endif
                {
                    mergeDataImpl<Method>(
                        getDataVariant<Method>(*res).data, getDataVariant<Method>(current).data, res->aggregates_pool, false, prefetch,
                        is_cancelled, nullptr, deferred_ptr);
                }
            }
            else if (res->without_key)
            {
                mergeDataNoMoreKeysImpl<Method>(
                    getDataVariant<Method>(*res).data,
                    res->without_key,
                    getDataVariant<Method>(current).data,
                    res->aggregates_pool,
                    deferred_ptr);
            }
            else
            {
                mergeDataOnlyExistingKeysImpl<Method>(
                    getDataVariant<Method>(*res).data,
                    getDataVariant<Method>(current).data,
                    res->aggregates_pool,
                    deferred_ptr);
            }

            /// `current` will not destroy the states of aggregate functions in the destructor
            current.aggregator = nullptr;
        }
    }
    catch (...)
    {
        destroyDeferredMergeSources(deferred);
        throw;
    }

    if (deferred_ptr)
        mergeDeferredLargeStates(deferred, res->aggregates_pool, is_cancelled, /*destroy_sources=*/ true);
}

template <typename Method>
void NO_INLINE Aggregator::mergeBucketImpl(
    ManyAggregatedDataVariants & data, Int32 bucket, Arena * arena, std::atomic<bool> & is_cancelled) const
{
    /// We merge all aggregation results to the first.
    AggregatedDataVariantsPtr & res = data[0];

    /// Enabled for all key types: unlike `executeImplBatch`, the merge path prefetches by the hash
    /// already stored in the source cell (`mergeToViaEmplace`), so it never rebuilds a key and
    /// `has_cheap_key_holder` does not apply here.
    const bool prefetch = params.enable_prefetch
        && (Method::Data::NUM_BUCKETS * getDataVariant<Method>(*res).data.impls[bucket].getBufferSizeInBytes()
            > minBytesForPrefetch<typename Method::Data, Method::State::has_mapped>(min_bytes_for_prefetch));

    auto & dst = getDataVariant<Method>(*res).data.impls[bucket];
    /// `StringHashTable::reserve` splits the hint evenly over its four size-class sub-maps,
    /// while a real key set concentrates in one of them, so it is not reserved.
    constexpr bool can_reserve = requires { dst.reserve(size_t{}); } && !requires { dst.emptyStringSlot(); };
    size_t input_keys = 0;
    if constexpr (can_reserve)
    {
        for (const auto & variants : data)
            input_keys += getDataVariant<Method>(*variants).data.impls[bucket].size();

        /// A bucket that is about to be abandoned must not add a buffer to the unwinding query.
        if (is_cancelled.load(std::memory_order_seq_cst))
            return;

        /// The counters are published input-first with the result released and read here
        /// result-first with an acquire, so every observed result contribution comes with its
        /// input contribution; extra input contributions only lower the ratio.
        const auto seen_result_keys = static_cast<double>(res->merged_buckets_result_keys.load(std::memory_order_acquire));
        const UInt64 seen_input_keys = res->merged_buckets_input_keys.load(std::memory_order_relaxed);
        if (seen_input_keys)
            dst.reserve(std::min(
                input_keys,
                static_cast<size_t>(seen_result_keys / static_cast<double>(seen_input_keys) * static_cast<double>(input_keys))));
    }

    DeferredMerges deferred;
    if (worthDeferringLargeMerges())
        deferred.resize(params.aggregates_size);
    DeferredMerges * deferred_ptr = deferred.empty() ? nullptr : &deferred;

    try
    {
        for (size_t result_num = 1, size = data.size(); result_num < size; ++result_num)
        {
            if (is_cancelled.load(std::memory_order_seq_cst))
                break;

            AggregatedDataVariants & current = *data[result_num];
#if USE_EMBEDDED_COMPILER
            if (compiled_aggregate_functions_holder)
            {
                mergeDataImpl<Method>(
                    getDataVariant<Method>(*res).data.impls[bucket], getDataVariant<Method>(current).data.impls[bucket], arena, true, prefetch,
                    is_cancelled, nullptr, deferred_ptr);
            }
            else
#endif
            {
                mergeDataImpl<Method>(
                    getDataVariant<Method>(*res).data.impls[bucket],
                    getDataVariant<Method>(current).data.impls[bucket],
                    arena,
                    false,
                    prefetch,
                    is_cancelled,
                    nullptr,
                    deferred_ptr);
            }
        }
    }
    catch (...)
    {
        destroyDeferredMergeSources(deferred);
        throw;
    }

    if (deferred_ptr)
        mergeDeferredLargeStates(deferred, arena, is_cancelled, /*destroy_sources=*/ true);

    if constexpr (can_reserve)
    {
        res->merged_buckets_input_keys.fetch_add(input_keys, std::memory_order_relaxed);
        res->merged_buckets_result_keys.fetch_add(dst.size(), std::memory_order_release);
    }
}

/// A set method has no aggregate states, so merging a partial block back into the table is only a matter
/// of re-registering each key's presence - none of the state building of the map version applies.
template <typename State, typename Table>
requires SetAggregationState<State>
void NO_INLINE Aggregator::mergeStreamsImplCase(
    Arena * aggregates_pool,
    State & state,
    Table & data,
    bool no_more_keys,
    AggregateDataPtr,
    size_t row_begin,
    size_t row_end,
    const AggregateColumnsConstData &,
    std::atomic<bool> &,
    Arena * arena_for_keys,
    DeferredMerges *) const
{
    /// With `no_more_keys` the keys that are not already there are dropped, so there is nothing to insert.
    if (no_more_keys)
        return;

    if (!arena_for_keys)
        arena_for_keys = aggregates_pool;

    for (size_t i = row_begin; i < row_end; ++i)
        state.emplaceKey(data, i, *arena_for_keys); /// NOLINT(clang-analyzer-core.NonNullParamChecker)
}

template <typename State, typename Table>
requires MapAggregationState<State>
void NO_INLINE Aggregator::mergeStreamsImplCase(
    Arena * aggregates_pool,
    State & state,
    Table & data,
    bool no_more_keys,
    AggregateDataPtr overflow_row,
    size_t row_begin,
    size_t row_end,
    const AggregateColumnsConstData & aggregate_columns_data,
    std::atomic<bool> & is_cancelled,
    Arena * arena_for_keys,
    DeferredMerges * external_deferred) const
{
    chassert(!is_simple_count);

    std::unique_ptr<AggregateDataPtr[]> places(new AggregateDataPtr[row_end]);

    if (!arena_for_keys)
        arena_for_keys = aggregates_pool;

    if (no_more_keys)
    {
        for (size_t i = row_begin; i < row_end; i++)
        {
            auto find_result = state.findKey(data, i, *arena_for_keys);
            /// aggregate_date == nullptr means that the new key did not fit in the hash table because of no_more_keys.
            AggregateDataPtr value = find_result.isFound() ? find_result.getMapped() : overflow_row;
            places[i] = value;
        }
    }
    else
    {
        for (size_t i = row_begin; i < row_end; i++)
        {
            /// clang-tidy complains wrongly about this one when running the analysis from an ARM host.
            /// The same thing does not fail when cross-compiling from a x86_64 host.
            /// Furthermore, arena_for_keys is set to be a pointer to the last member of aggregates_pools,
            /// which is always initialized to have at least 1 arena.
            auto emplace_result = state.emplaceKey(data, i, *arena_for_keys); /// NOLINT(clang-analyzer-core.NonNullParamChecker)
            if (!emplace_result.isInserted())
                places[i] = emplace_result.getMapped();
            else
            {
                emplace_result.setMapped(nullptr);

                AggregateDataPtr aggregate_data = aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
                createAggregateStates(aggregate_data);

                emplace_result.setMapped(aggregate_data);
                places[i] = aggregate_data;
            }
        }
    }

    /// Large states (e.g. `uniqExact` sets past the two-level threshold) are not merged row by row but
    /// collected and merged with all their sources in one parallel pass: below for the sources of this block,
    /// or by the caller for the sources of all its blocks if it passed `external_deferred`. The sources
    /// stay owned by the aggregate columns and are not destroyed.
    DeferredMerges local_deferred;
    if (!external_deferred && worthDeferringLargeMerges())
        local_deferred.resize(params.aggregates_size);
    DeferredMerges * deferred_ptr = external_deferred ? external_deferred : (local_deferred.empty() ? nullptr : &local_deferred);

    for (size_t j = 0; j < params.aggregates_size; ++j)
    {
        /// Merge state of aggregate functions.
        if (deferred_ptr && aggregate_functions[j]->isAbleToParallelizeMerge())
            aggregate_functions[j]->mergeBatchOrDefer(
                row_begin,
                row_end,
                places.get(),
                offsets_of_aggregate_states[j],
                aggregate_columns_data[j]->data(),
                (*deferred_ptr)[j].dst_places,
                (*deferred_ptr)[j].src_places,
                aggregates_pool);
        else
            aggregate_functions[j]->mergeBatch(
                row_begin,
                row_end,
                places.get(),
                offsets_of_aggregate_states[j],
                aggregate_columns_data[j]->data(),
                *thread_pool,
                is_cancelled,
                aggregates_pool);
    }

    if (!local_deferred.empty())
        mergeDeferredLargeStates(local_deferred, aggregates_pool, is_cancelled, /*destroy_sources=*/ false);
}

template <typename Method, typename Table>
void NO_INLINE Aggregator::mergeStreamsImpl(
    const Columns & columns,
    size_t rows,
    Arena * aggregates_pool,
    Method & method,
    Table & data,
    const HashMethodContextPtr & state_cache,
    AggregateDataPtr overflow_row,
    LastElementCacheStats & consecutive_keys_cache_stats,
    bool no_more_keys,
    std::atomic<bool> & is_cancelled,
    Arena * arena_for_keys,
    DeferredMerges * deferred) const
{
    const AggregateColumnsConstData & aggregate_columns_data = makeAggregateColumnsData(columns, params.keys_size, params.aggregates_size);

    /// Partially aggregated blocks can pass through transforms before `MergingAggregated`.
    /// Some transforms can introduce `ColumnConst` keys, while numeric merge methods read key columns through raw data.
    /// Materialize keys at this boundary so the merging code does not depend on which upstream transform produced them.
    Columns materialized_key_columns;
    ColumnRawPtrs key_columns = makeRawKeyColumnsForMerging(columns, params.keys_size, materialized_key_columns);

    mergeStreamsImpl</*for_sub_range=*/false, Method, Table>(
        aggregates_pool,
        method,
        data,
        state_cache,
        overflow_row,
        consecutive_keys_cache_stats,
        no_more_keys,
        0,
        rows,
        aggregate_columns_data,
        key_columns,
        is_cancelled,
        arena_for_keys,
        deferred);
}

template <bool for_sub_range, typename Method, typename Table>
void NO_INLINE Aggregator::mergeStreamsImpl(
    Arena * aggregates_pool,
    Method & method [[maybe_unused]],
    Table & data,
    const HashMethodContextPtr & state_cache,
    AggregateDataPtr overflow_row,
    LastElementCacheStats & consecutive_keys_cache_stats,
    bool no_more_keys,
    size_t row_begin,
    size_t row_end,
    const AggregateColumnsConstData & aggregate_columns_data,
    const ColumnRawPtrs & key_columns,
    std::atomic<bool> & is_cancelled,
    Arena * arena_for_keys,
    DeferredMerges * deferred) const
{
    UInt64 total_records = consecutive_keys_cache_stats.hits + consecutive_keys_cache_stats.misses;
    double cache_hit_rate = total_records ? static_cast<double>(consecutive_keys_cache_stats.hits) / static_cast<double>(total_records) : 1.0;
    bool use_cache = !is_simple_count && cache_hit_rate >= static_cast<double>(params.min_hit_rate_to_use_consecutive_keys_optimization);

    auto merge_count_variant = [&]<typename State>(State & state)
    {
        chassert(aggregate_columns_data.size() == 1);
        if (!arena_for_keys)
            arena_for_keys = aggregates_pool;
        const auto & other_aggregated_counts = *aggregate_columns_data[0];
        if (no_more_keys)
        {
            for (size_t row = row_begin; row < row_end; row++)
            {
                auto find_result = state.findKey(data, row, *arena_for_keys);

                if (find_result.isFound())
                    getInlineCountState(find_result.getMapped()) += getCountState(other_aggregated_counts[row]);
                else if (overflow_row)
                    getCountState(overflow_row) += getCountState(other_aggregated_counts[row]);
            }
        }
        else
        {
            for (size_t row = row_begin; row < row_end; row++)
            {
                /// clang-tidy complains wrongly about this one when running the analysis from an ARM host.
                /// The same thing does not fail when cross-compiling from a x86_64 host.
                /// Furthermore, arena_for_keys is set to be a pointer to the last member of aggregates_pools,
                /// which is always initialized to have at least 1 arena.
                auto emplace_result = state.emplaceKey(data, row, *arena_for_keys); /// NOLINT(clang-analyzer-core.NonNullParamChecker)
                if (emplace_result.isInserted())
                    getInlineCountState(emplace_result.getMapped()) = getCountState(other_aggregated_counts[row]);
                else
                    getInlineCountState(emplace_result.getMapped()) += getCountState(other_aggregated_counts[row]);
            }
        }
    };

    using State = std::conditional_t<for_sub_range, ColumnsHashing::SubRangeState<typename Method::State>, typename Method::State>;
    using StateNoCache
        = std::conditional_t<for_sub_range, ColumnsHashing::SubRangeState<typename Method::StateNoCache>, typename Method::StateNoCache>;

    if (use_cache)
    {
        State state(key_columns, key_sizes, state_cache, {row_begin, row_end});
        if (is_simple_count)
        {
            /// A set method has no aggregates, so it never sets `is_simple_count` and never reaches this.
            /// Guarding the call rather than the lambda keeps the lambda from being instantiated for one -
            /// its body reads the count out of a mapped slot that a set cell does not have.
            if constexpr (MapAggregationMethod<Method>)
                merge_count_variant(state);
        }
        else
        {
            mergeStreamsImplCase(
                aggregates_pool,
                state,
                data,
                no_more_keys,
                overflow_row,
                row_begin,
                row_end,
                aggregate_columns_data,
                is_cancelled,
                arena_for_keys,
                deferred);
        }

        consecutive_keys_cache_stats.update(row_end - row_begin, state.getCacheMissesSinceLastReset());
    }
    else
    {
        StateNoCache state(key_columns, key_sizes, state_cache, {row_begin, row_end});
        if (is_simple_count)
        {
            /// A set method has no aggregates, so it never sets `is_simple_count` and never reaches this.
            /// Guarding the call rather than the lambda keeps the lambda from being instantiated for one -
            /// its body reads the count out of a mapped slot that a set cell does not have.
            if constexpr (MapAggregationMethod<Method>)
                merge_count_variant(state);
        }
        else
        {
            mergeStreamsImplCase(
                aggregates_pool,
                state,
                data,
                no_more_keys,
                overflow_row,
                row_begin,
                row_end,
                aggregate_columns_data,
                is_cancelled,
                arena_for_keys,
                deferred);
        }
    }
}

template <typename Method>
void NO_INLINE Aggregator::convertBlockToTwoLevelImpl(
    Method & method,
    Arena * pool,
    ColumnRawPtrs & key_columns,
    const Columns & source,
    size_t rows,
    std::vector<AggregatedChunk> & destinations) const
{
    size_t num_columns = source.size();

    /// Create a 'selector' that will contain bucket index for every row. It will be used to scatter rows to buckets.
    IColumn::Selector selector(rows);

    /// Disable cache for simple count aggregation
    if (is_simple_count)
    {
        typename Method::StateNoCache state(key_columns, key_sizes, aggregation_state_cache);
        for (size_t i = 0; i < rows; ++i)
        {
            if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
            {
                if (state.isNullAt(i))
                {
                    selector[i] = 0;
                    continue;
                }
            }

            /// Calculate bucket number from row hash.
            auto hash = state.getHash(method.data, i, *pool);
            auto bucket = method.data.getBucketFromHash(hash);

            selector[i] = bucket;
        }
    }
    else
    {
        typename Method::State state(key_columns, key_sizes, aggregation_state_cache);
        for (size_t i = 0; i < rows; ++i)
        {
            if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
            {
                if (state.isNullAt(i))
                {
                    selector[i] = 0;
                    continue;
                }
            }

            /// Calculate bucket number from row hash.
            auto hash = state.getHash(method.data, i, *pool);
            auto bucket = method.data.getBucketFromHash(hash);

            selector[i] = bucket;
        }
    }

    UInt32 num_buckets = static_cast<UInt32>(destinations.size());

    for (size_t column_idx = 0; column_idx < num_columns; ++column_idx)
    {
        auto scattered_columns = source[column_idx]->scatter(num_buckets, selector);

        for (UInt32 bucket = 0, size = num_buckets; bucket < size; ++bucket)
        {
            if (!scattered_columns[bucket]->empty())
            {
                destinations[bucket].bucket_num = static_cast<Int32>(bucket);
                destinations[bucket].chunk.addColumn(std::move(scattered_columns[bucket]));
            }

            /** Inserted columns of type ColumnAggregateFunction will own states of aggregate functions
              *  by holding shared_ptr to source column. See ColumnAggregateFunction.h
              */
        }
    }
}

template <typename Method, typename Table>
void NO_INLINE Aggregator::destroyImpl(Table & table) const
{
    table.forEachMapped([&](AggregateDataPtr & data)
    {
        /** If an exception (usually a lack of memory, the MemoryTracker throws) arose
          *  after inserting the key into a hash table, but before creating all states of aggregate functions,
          *  then data will be equal nullptr.
          */
        if (nullptr == data)
            return;

        for (size_t i = 0; i < params.aggregates_size; ++i)
            aggregate_functions[i]->destroy(data + offsets_of_aggregate_states[i]);

        data = nullptr;
    });

    if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
    {
        if (table.getNullKeyData() != nullptr)
        {
            for (size_t i = 0; i < params.aggregates_size; ++i)
                aggregate_functions[i]->destroy(table.getNullKeyData() + offsets_of_aggregate_states[i]);

            table.getNullKeyData() = nullptr;
        }
    }
}

/// `PREFIX` is `extern` or empty, so it cannot be parenthesized.
// NOLINTBEGIN(bugprone-macro-parentheses)
/// The entry points of the merges for the variant `NAME` of kind `KIND`, as `AGGREGATOR_EXECUTE_INSTANTIATIONS` for the
/// execution path.
#define AGGREGATOR_MERGE_INSTANTIATIONS(PREFIX, NAME, KIND) \
    PREFIX template void Aggregator::mergeStreamsImpl<AGGREGATOR_VARIANT_METHOD(NAME), AGGREGATOR_VARIANT_METHOD(NAME)::Data>( \
        const Columns &, size_t, Arena *, AGGREGATOR_VARIANT_METHOD(NAME) &, AGGREGATOR_VARIANT_METHOD(NAME)::Data &, \
        const HashMethodContextPtr &, AggregateDataPtr, LastElementCacheStats &, bool, std::atomic<bool> &, Arena *, \
        DeferredMerges *) const; \
    PREFIX template void Aggregator::mergeStreamsImpl< \
        AGGREGATOR_IS_SINGLE_LEVEL_##KIND, AGGREGATOR_VARIANT_METHOD(NAME), AGGREGATOR_VARIANT_METHOD(NAME)::Data>( \
        Arena *, AGGREGATOR_VARIANT_METHOD(NAME) &, AGGREGATOR_VARIANT_METHOD(NAME)::Data &, const HashMethodContextPtr &, \
        AggregateDataPtr, LastElementCacheStats &, bool, size_t, size_t, const AggregateColumnsConstData &, \
        const ColumnRawPtrs &, std::atomic<bool> &, Arena *, DeferredMerges *) const; \
    PREFIX template void Aggregator::destroyImpl<AGGREGATOR_VARIANT_METHOD(NAME), AGGREGATOR_VARIANT_METHOD(NAME)::Data>( \
        AGGREGATOR_VARIANT_METHOD(NAME)::Data &) const; \
    AGGREGATOR_IF_SINGLE_LEVEL_##KIND( \
        PREFIX template void Aggregator::mergeSingleLevelDataImpl<AGGREGATOR_VARIANT_METHOD(NAME)>( \
            ManyAggregatedDataVariants &, std::atomic<bool> &) const;) \
    AGGREGATOR_IF_CONVERTIBLE_##KIND( \
        PREFIX template void Aggregator::mergeSingleLevelPartitionsImpl< \
            AGGREGATOR_VARIANT_METHOD(NAME), AGGREGATOR_VARIANT_METHOD(NAME##_two_level)>( \
            AGGREGATOR_VARIANT_METHOD(NAME) &, const std::vector<AggregatedDataVariants *> &, bool, Arena *, size_t, size_t, \
            const ClaimMergePartition &, const ParallelMergeThreshold &, std::atomic<bool> &) const;) \
    AGGREGATOR_IF_TWO_LEVEL_##KIND( \
        PREFIX template void Aggregator::mergeStreamsImpl< \
            AGGREGATOR_VARIANT_METHOD(NAME), AGGREGATOR_VARIANT_METHOD(NAME)::Data::Impl>( \
            const Columns &, size_t, Arena *, AGGREGATOR_VARIANT_METHOD(NAME) &, AGGREGATOR_VARIANT_METHOD(NAME)::Data::Impl &, \
            const HashMethodContextPtr &, AggregateDataPtr, LastElementCacheStats &, bool, std::atomic<bool> &, Arena *, \
            DeferredMerges *) const; \
        PREFIX template void Aggregator::mergeBucketImpl<AGGREGATOR_VARIANT_METHOD(NAME)>( \
            ManyAggregatedDataVariants &, Int32, Arena *, std::atomic<bool> &) const;)

/// The entry points of the conversions for the variant `NAME` of kind `KIND`.
#define AGGREGATOR_CONVERT_INSTANTIATIONS(PREFIX, NAME, KIND) \
    AGGREGATOR_IF_SINGLE_LEVEL_##KIND( \
        PREFIX template Chunks Aggregator::convertToBlockImpl<AGGREGATOR_VARIANT_METHOD(NAME), AGGREGATOR_VARIANT_METHOD(NAME)::Data>( \
            AGGREGATOR_VARIANT_METHOD(NAME) &, AGGREGATOR_VARIANT_METHOD(NAME)::Data &, Arena *, Arenas &, bool, size_t, bool, \
            size_t, bool, UntruncatedAggregationKeys *, bool) const;) \
    AGGREGATOR_IF_TWO_LEVEL_##KIND( \
        PREFIX template void Aggregator::writeToTemporaryFileImpl<AGGREGATOR_VARIANT_METHOD(NAME)>( \
            AggregatedDataVariants &, AGGREGATOR_VARIANT_METHOD(NAME) &, TemporaryBlockStreamHolder &, bool) const; \
        PREFIX template Aggregator::AggregatedChunk Aggregator::convertOneBucketToChunk<AGGREGATOR_VARIANT_METHOD(NAME)>( \
            AggregatedDataVariants &, AGGREGATOR_VARIANT_METHOD(NAME) &, Arena *, bool, Int32, UntruncatedAggregationKeys *, \
            size_t *, bool, std::optional<UInt64>) const; \
        PREFIX template Aggregator::AggregatedChunks Aggregator::prepareChunksAndFillTwoLevelImpl<AGGREGATOR_VARIANT_METHOD(NAME)>( \
            AggregatedDataVariants &, AGGREGATOR_VARIANT_METHOD(NAME) &, bool) const; \
        PREFIX template void Aggregator::convertBlockToTwoLevelImpl<AGGREGATOR_VARIANT_METHOD(NAME)>( \
            AGGREGATOR_VARIANT_METHOD(NAME) &, Arena *, ColumnRawPtrs &, const Columns &, size_t, \
            std::vector<AggregatedChunk> &) const;)

#define AGGREGATOR_INSTANTIATE_MERGE(NAME, KIND) AGGREGATOR_MERGE_INSTANTIATIONS(, NAME, KIND)
#define AGGREGATOR_EXTERN_MERGE(NAME, KIND) AGGREGATOR_MERGE_INSTANTIATIONS(extern, NAME, KIND)
#define AGGREGATOR_INSTANTIATE_CONVERT(NAME, KIND) AGGREGATOR_CONVERT_INSTANTIATIONS(, NAME, KIND)
#define AGGREGATOR_EXTERN_CONVERT(NAME, KIND) AGGREGATOR_CONVERT_INSTANTIATIONS(extern, NAME, KIND)
// NOLINTEND(bugprone-macro-parentheses)

}
