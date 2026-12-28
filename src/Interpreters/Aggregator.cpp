#include <algorithm>
#include <numeric>
#include <optional>
#include <ranges>
#include <unordered_map>
#include <vector>
#include <Common/CurrentMemoryTracker.h>
#include <Common/ListWithMemoryTracking.h>
#include <IO/MemoryReadWriteBuffer.h>
#include <IO/NullWriteBuffer.h>
#include <IO/copyData.h>
#include <Poco/Util/Application.h>

#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>

#include <base/unit.h>
#include <base/getL2CacheSize.h>

#include <AggregateFunctions/AggregateFunctionCount.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionArray.h>
#include <AggregateFunctions/Combinators/AggregateFunctionState.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Common/memcpySmall.h>
#include <bit>
#include <unordered_set>
#include <base/memcmpSmall.h>
#include <Columns/ColumnTuple.h>
#include <Columns/replaceNegativeZeros.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionInfo.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/FunctionHelpers.h>
#include <IO/Operators.h>
#include <Interpreters/AggregationUtils.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/JIT/CompiledExpressionCache.h>
#include <Interpreters/JIT/compileFunction.h>
#include <Interpreters/KeyRunsWindow.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/ThreadPool.h>
#include <Common/CacheLine.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/HashTable/Hash.h>
#include <Common/ColumnsHashing/LookAheadKeys.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>

#include <base/simd.h>
#include <base/types.h>
#include <base/wide_integer_to_string.h>
#include <fmt/ranges.h>


namespace ProfileEvents
{
    extern const Event ExternalAggregationCompressedBytes;
    extern const Event ExternalAggregationUncompressedBytes;
    extern const Event ExternalAggregationWritePart;
    extern const Event AggregationHashTablesInitializedAsTwoLevel;
    extern const Event AggregationPartitionsMergedByCellIndex;
    extern const Event AggregationTopKRowsSkipped;
    extern const Event ReplicatedColumnsRepeatedRowsSkipped;
    extern const Event AggregationTopKKeysEvicted;
    extern const Event AggregationTopKKeysPruned;
    extern const Event AggregationTopKHeapsFrozen;
    extern const Event AggregationSharedKeptKeysSpillReseeds;
    extern const Event OverflowThrow;
    extern const Event OverflowBreak;
    extern const Event OverflowAny;
    extern const Event AggregationOptimizedEqualRangesOfKeys;
    extern const Event AggregationBucketTopKConversions;
    extern const Event AggregationHavingPrefilterGroupsSkipped;
}

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForAggregation;
    extern const Metric AggregatorThreads;
    extern const Metric AggregatorThreadsActive;
    extern const Metric AggregatorThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_AGGREGATED_DATA_VARIANT;
    extern const int TOO_MANY_ROWS;
    extern const int EMPTY_DATA_PASSED;
    extern const int CANNOT_MERGE_DIFFERENT_AGGREGATED_DATA_VARIANTS;
    extern const int LOGICAL_ERROR;
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char aggregator_merge_collect_states_throw[];
    extern const char dictionary_aggregation_after_merge_task[];
    extern const char dictionary_aggregation_after_normalize_task[];
    extern const char dictionary_aggregation_after_normalize_batch[];
    extern const char dictionary_aggregation_small_normalization_shards[];
    extern const char dictionary_aggregation_throw_after_normalization_split[];
    extern const char aggregator_convert_queued_states_throw[];
    extern const char aggregator_convert_insert_results_throw[];
}

}


namespace
{
/// A learning block that can cross the adaptive freeze threshold runs in slices, so the
/// crossing is detected inside the block instead of after up to a whole block of overshoot.
/// A slice is never shorter than this many rows: the floor bounds the dispatches a table
/// hovering just below the threshold can spend per block, and in exchange the freeze can
/// overshoot the threshold by at most this many keys.
constexpr size_t adaptive_learning_slice_rows = 4'096;

/// The widest light aggregation state, in bytes: two words, such as the sum and the count of `avg` over
/// 64-bit numbers. A wider state is heavy, and so is one whose destructor frees memory (see
/// `Aggregator::hasHeavyStates`).
constexpr size_t max_light_state_bytes = 16;

bool reachedSpillFloor(size_t min_bytes_before_external_group_by, const DB::AggregatedDataVariants & result)
{
    return result.memoryUsage() >= min_bytes_before_external_group_by;
}

/// The row capacity of each chunk that `convertToBlockImpl` emits. +1 for `nullKeyData`: if the table
/// doesn't have it, that's not a problem, just memory for one excessive row is preallocated.
/// A non-zero `max_rows_per_block` lowers the `max_block_size` bound so that a table smaller than
/// one block can still be emitted as several chunks.
size_t convertedBlockSize(size_t table_size, size_t max_block_size, size_t max_rows_per_block, bool return_single_block)
{
    if (return_single_block)
        return table_size + 1;

    if (max_rows_per_block)
        max_block_size = std::min(max_block_size, max_rows_per_block);

    return std::min(max_block_size, table_size) + 1;
}

/// `may_freeze` tells that the table belongs to an adaptive producer that has not thawed.
/// `use_hash_table_size_hint` is false for a dictionary shard: the hint is intended for one table per producer.
void initDataVariantsWithSizeHint(
    DB::AggregatedDataVariants & result,
    DB::AggregatedDataVariants::Type method_chosen,
    const DB::Aggregator::Params & params,
    bool may_freeze,
    bool use_hash_table_size_hint = true)
{
    if (params.top_k || !use_hash_table_size_hint)
    {
        result.init(method_chosen);
        ProfileEvents::increment(ProfileEvents::AggregationHashTablesInitializedAsTwoLevel, result.isTwoLevel());
        return;
    }

    const auto & stats_collecting_params = params.stats_collecting_params;
    const auto max_threads = params.group_by_two_level_threshold != 0 ? std::max(params.max_threads, 1uz) : 1;
    if (auto hint = getSizeHint(stats_collecting_params, /*tables_cnt=*/max_threads))
    {
        /// A table that may freeze starts single-level at the default size, ignoring the hint. Two-level
        /// is ruled out because a two-level table cannot freeze: the generic initialization
        /// below goes two-level once the sizes reach `group_by_two_level_threshold`, and sizes
        /// recorded by a run that ended large would make the next run unfreezable. The hint's
        /// size is ignored because the freeze bounds make it worthless or harmful: such a
        /// table stays small enough that the rehash chain from the default size is trivial,
        /// while a pre-allocation at or above the byte bound would count as the table's
        /// footprint and freeze it at its first between-blocks check, after one block of keys.
        /// Ignoring the size keeps a warm run's freeze point identical to a cold run's.
        if (may_freeze)
        {
            result.init(method_chosen);
        }
        else
        {
            if (params.reachesTwoLevelThreshold(hint->sum_of_sizes, /*bytes=*/0))
                method_chosen = DB::convertToTwoLevelTypeIfPossible(method_chosen);
            result.init(
                method_chosen,
                DB::AggregatedDataVariants::SizeHint{
                    .keys = hint->median_size, .keys_with_empty_string = hint->medianSizeWithEmptyString()});
        }
    }
    else
    {
        result.init(method_chosen);
    }
    ProfileEvents::increment(ProfileEvents::AggregationHashTablesInitializedAsTwoLevel, result.isTwoLevel());
}

/// Stores what a run measured: the sizes of its tables `data_variants`, unless they are null, and its adaptive
/// `verdict` (see `Aggregator::adaptiveStagingVerdict`), if it has one.
void updateStatistics(
    const DB::ManyAggregatedDataVariants * data_variants,
    std::optional<DB::Aggregator::AdaptiveStagingVerdict> verdict,
    const DB::StatsCollectingParams & params)
{
    if (!params.isCollectionAndUseEnabled() || (!data_variants && !verdict))
        return;

    if (data_variants)
        for (const auto & variants : *data_variants)
            if (variants->topKHeapEverRejected())
                return;

    /// A run carries the stored sizes and verdicts over and replaces only what it measured itself, of the verdicts
    /// only that of its own kind of run. So the runs that start thawed because of a verdict do not erase it:
    /// runs of a kind marked repeat-dominated are not measured again until the entry is evicted.
    auto & stats = DB::getHashTablesStatistics<DB::AggregationEntry>();
    DB::AggregationEntry entry;
    if (const auto prev = stats.getSizeHint(params))
        entry = *prev;

    if (data_variants)
    {
        std::vector<size_t> sizes(data_variants->size());
        for (size_t i = 0; i < data_variants->size(); ++i)
            sizes[i] = (*data_variants)[i]->size();
        const auto median_size = sizes.begin() + sizes.size() / 2; // not precisely though...
        ::nth_element(sizes.begin(), median_size, sizes.end());
        entry.sum_of_sizes = std::accumulate(sizes.begin(), sizes.end(), 0ull);
        entry.median_size = *median_size;
        entry.sum_of_sizes_with_empty_string = 0;
        for (const auto & variants : *data_variants)
            entry.sum_of_sizes_with_empty_string += variants->sizeWithEmptyString();
    }

    if (verdict)
        entry.adaptiveStagingRepeatDominated(verdict->lone_producer) = verdict->repeat_dominated;
    stats.update(entry, params);
}

DB::ColumnNumbers calculateKeysPositions(const DB::Block & header, const DB::Aggregator::Params & params)
{
    /// In the merge path, keys are already at positions 0..keys_size-1.
    if (params.only_merge)
    {
        DB::ColumnNumbers keys_positions(params.keys_size);
        for (size_t i = 0; i < params.keys_size; ++i)
            keys_positions[i] = i;
        return keys_positions;
    }

    DB::ColumnNumbers keys_positions(params.keys_size);
    for (size_t i = 0; i < params.keys_size; ++i)
        keys_positions[i] = header.getPositionByName(params.keys[i]);
    return keys_positions;
}

DB::DataTypes calculateKeyTypes(const DB::Block & header, const DB::Aggregator::Params & params)
{
    DB::DataTypes types;
    types.reserve(params.keys_size);
    for (const auto & key : params.keys)
        types.push_back(header.getByName(key).type);
    return types;
}

DB::DataTypes calculateAggregateStateTypes(const DB::Block & header, const DB::Aggregator::Params & params)
{
    /// In the merge path, aggregate state columns are in the header by `column_name`.
    if (params.only_merge)
    {
        DB::DataTypes types;
        types.reserve(params.aggregates_size);
        for (const auto & aggregate : params.aggregates)
            types.push_back(header.getByName(aggregate.column_name).type);
        return types;
    }

    DB::DataTypes types;
    types.reserve(params.aggregates_size);
    for (const auto & aggregate : params.aggregates)
    {
        DB::DataTypes argument_types;
        argument_types.reserve(aggregate.argument_names.size());
        for (const auto & name : aggregate.argument_names)
            argument_types.push_back(header.getByName(name).type);
        types.push_back(make_intrusive<DB::DataTypeAggregateFunction>(aggregate.function, argument_types, aggregate.parameters));
    }
    return types;
}

DB::ColumnNumbersList calculateAggregatesPositions(const DB::Block & header, const DB::Aggregator::Params & params)
{
    /// Only used in the execute path.
    if (params.only_merge)
        return {};

    DB::ColumnNumbersList positions;
    positions.reserve(params.aggregates_size);
    for (const auto & aggregate : params.aggregates)
    {
        auto & pos = positions.emplace_back();
        pos.reserve(aggregate.argument_names.size());
        for (const auto & name : aggregate.argument_names)
            pos.push_back(header.getPositionByName(name));
    }
    return positions;
}

template <typename HashTable, typename KeyHolder>
concept HasPrefetchMemberFunc = requires
{
    {std::declval<HashTable>().prefetch(std::declval<KeyHolder>())};
};

size_t getMinBytesForPrefetch()
{
    /// Enable prefetch once the hash table no longer fits in L2; below that it
    /// is cache resident and prefetching is pure overhead.
    return getL2CacheSize();
}

/// Fills `places` from `row` while the keys are in the table and returns the first row with a new key, or `end`.
/// It calls nothing, so the table and the key columns stay in registers.
template <typename Data, typename State>
NO_INLINE size_t findRunOfKnownKeys(
    Data & __restrict data, State & __restrict state, DB::AggregateDataPtr * __restrict places, size_t row, size_t end, DB::Arena & pool)
{
    /// See the comment in `Set::executeImplCase`.
    __builtin_assume_dereferenceable(&data, sizeof(data));
    __builtin_assume_dereferenceable(&state, sizeof(state));
    for (; row < end; ++row)
    {
        auto find_result = state.findKnownKey(data, row, pool);
        if (!find_result.isFound())
            break;
        places[row] = find_result.getMapped();
    }
    return row;
}

}

namespace DB
{

size_t Aggregator::estimateSizeOfCompressedState(AggregatedDataVariants & result, ssize_t bucket) const
{
    auto estimate_size_of_compressed_state = [&](auto & table)
    {
        auto serialize_state = [&](size_t j, AggregateDataPtr place, WriteBuffer & buf)
        {
            is_simple_count ? writeVarUInt(getInlineCountState(place), buf)
                            : aggregate_functions[j]->serialize(place + offsets_of_aggregate_states[j], buf);
        };

        auto compressed_payload = [](const NullWriteBuffer & wb, const CompressedWriteBuffer & wbuf)
        {
            const size_t frame_overhead = wbuf.getFlushCount() * (sizeof(CityHash_v1_0_2::uint128) + COMPRESSED_BLOCK_HEADER_SIZE);
            return wb.count() > frame_overhead ? wb.count() - frame_overhead : 0;
        };

        bool has_null_key = false;
        if constexpr (requires { table.hasNullKeyData(); })
            has_null_key = table.hasNullKeyData();

        auto price_in_full = [&](size_t j, size_t max_bytes) -> std::optional<std::pair<size_t, size_t>>
        {
            MemoryWriteBuffer serialized(max_bytes);
            try
            {
                /// The state of the `NULL` key is stored outside the table, and `forEachMapped` does not visit it.
                if constexpr (requires { table.getNullKeyData(); })
                    if (has_null_key)
                        serialize_state(j, table.getNullKeyData(), serialized);
                table.forEachMapped([&](AggregateDataPtr place) { serialize_state(j, place, serialized); });
            }
            catch (const WriteBuffer::CurrentBufferExhausted &)
            {
                serialized.cancel();
                return {};
            }
            const size_t bytes = serialized.count();
            NullWriteBuffer wb;
            CompressedWriteBuffer wbuf(wb);
            copyData(*serialized.tryGetReadBuffer(), wbuf);
            wbuf.finalize();
            return std::pair<size_t, size_t>{compressed_payload(wb, wbuf), bytes};
        };

        static constexpr size_t max_states_priced_in_full = 1000;
        size_t res = 0;
        size_t full_pricing_budget = DBMS_DEFAULT_BUFFER_SIZE;
        for (size_t j = 0; j < params.aggregates_size; ++j)
        {
            /// We only interested in the size of compressed state, not the serialized representation itself.
            NullWriteBuffer wb;
            CompressedWriteBuffer wbuf(wb, /*codec_=*/ nullptr, DBMS_DEFAULT_BUFFER_SIZE, /*use_adaptive_buffer_size_=*/ true);

            /// In single-level case (bucket == -1) we need to choose smaller sampling periods, because we have only one hash table.
            /// In two-level case we sample across 256 buckets, so we can use a larger period.
            /// The single-level period is not capped, so that the samples span the whole table: fixed hash maps
            /// (`UInt8` and `UInt16` keys) are iterated in key order, and a prefix of them is biased
            /// whenever the size of the state correlates with the key.
            const auto period = bucket == -1 ? std::max<size_t>(table.size() / 100, 1) : 100;

            size_t it = 0;
            table.forEachMapped(
                [&](AggregateDataPtr place)
                {
                    chassert(place);
                    if (it % period == 0)
                        serialize_state(j, place, wbuf);
                    ++it;
                    /// A hundred samples should be enough to get a good estimate.
                    return it < 100 * period;
                });

            wbuf.finalize();
            /// `wb.count()` also carries the per-frame checksum and header, which the scaling below would
            /// multiply by the sampling period - on a hundred cheap states (a `count` state is a varint)
            /// that fixed cost outweighs the states themselves. The replicas write their states into full
            /// blocks, where it is amortized away, so charge only the compressed payload.
            const size_t samples = (it + period - 1) / period;
            size_t size = it ? static_cast<size_t>(table.size() * compressed_payload(wb, wbuf) / samples) : 0;

            /// The samples can miss the few large states of a small table, so such a table is priced in full if it fits the budget.
            const size_t sampled_bytes = it ? table.size() * wbuf.count() / samples : 0;
            if (bucket == -1 && (table.size() > 100 || has_null_key) && table.size() <= max_states_priced_in_full
                && full_pricing_budget > 0 && sampled_bytes <= full_pricing_budget)
            {
                if (auto all = price_in_full(j, full_pricing_budget))
                {
                    size = all->first;
                    full_pricing_budget -= all->second;
                }
                else
                    full_pricing_budget = 0;
            }
            res += size;
        }
        return res;
    };

    if (result.type == AggregatedDataVariants::Type::EMPTY)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty data passed to Aggregator::applyToAllStates");
    }
    else if (result.type == AggregatedDataVariants::Type::without_key)
    {
        if (!result.without_key)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty without_key data passed to Aggregator::applyToAllStates");

        size_t res = 0;
        for (size_t j = 0; j < params.aggregates_size; ++j)
        {
            NullWriteBuffer wb;
            CompressedWriteBuffer wbuf(wb, /*codec_=*/ nullptr, DBMS_DEFAULT_BUFFER_SIZE, /*use_adaptive_buffer_size_=*/ true);
            is_simple_count ? writeVarUInt(getCountState(result.without_key), wbuf)
                            : aggregate_functions[j]->serialize(result.without_key + offsets_of_aggregate_states[j], wbuf);
            wbuf.finalize();
            /// Charge the payload, as above.
            const size_t frame_overhead = wbuf.getFlushCount() * (sizeof(CityHash_v1_0_2::uint128) + COMPRESSED_BLOCK_HEADER_SIZE);
            res += wb.count() > frame_overhead ? wb.count() - frame_overhead : 0;
        }
        return res;
    }

#define M(NAME) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
    { \
        return estimate_size_of_compressed_state(result.NAME->data); \
    }

    APPLY_FOR_VARIANTS_SINGLE_LEVEL(M)
#undef M

#define M(NAME) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
    { \
        if (bucket >= 0) \
            return estimate_size_of_compressed_state(result.NAME->data.impls[bucket]); \
        else \
            return estimate_size_of_compressed_state(result.NAME->data); \
    }

    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M

    UNREACHABLE();
}

Aggregator::Params::Params(
    const Names & keys_,
    const AggregateDescriptions & aggregates_,
    bool overflow_row_,
    size_t max_rows_to_group_by_,
    OverflowMode group_by_overflow_mode_,
    size_t group_by_two_level_threshold_,
    size_t group_by_two_level_threshold_bytes_,
    size_t max_bytes_before_external_group_by_,
    size_t min_bytes_before_external_group_by_,
    bool empty_result_for_aggregation_by_empty_set_,
    TemporaryDataOnDiskScopePtr tmp_data_scope_,
    size_t max_threads_,
    size_t min_free_disk_space_,
    bool compile_aggregate_expressions_,
    size_t min_count_to_compile_aggregate_expression_,
    size_t max_block_size_,
    bool enable_prefetch_,
    bool only_merge_, // true for projections
    bool optimize_group_by_constant_keys_,
    float min_hit_rate_to_use_consecutive_keys_optimization_,
    const StatsCollectingParams & stats_collecting_params_,
    bool enable_producing_buckets_out_of_order_in_aggregation_,
    bool enable_parallel_single_level_merge_,
    bool enable_parallel_single_level_merge_by_index_,
    bool enable_packed_string_keys_,
    bool enable_fixed_and_packed_string_keys_,
    bool enable_adaptive_aggregator_,
    UInt64 adaptive_aggregator_freeze_threshold_,
    UInt64 adaptive_aggregator_freeze_threshold_bytes_,
    bool adaptive_aggregator_disable_thaw_,
    bool adaptive_aggregator_combine_rows_,
    bool use_aggregation_memory_tracker_)
    : keys(keys_)
    , keys_size(keys.size())
    , aggregates(aggregates_)
    , aggregates_size(aggregates.size())
    , overflow_row(overflow_row_)
    , max_rows_to_group_by(max_rows_to_group_by_)
    , group_by_overflow_mode(group_by_overflow_mode_)
    , group_by_two_level_threshold(group_by_two_level_threshold_)
    , group_by_two_level_threshold_bytes(group_by_two_level_threshold_bytes_)
    , max_bytes_before_external_group_by(max_bytes_before_external_group_by_)
    , min_bytes_before_external_group_by(min_bytes_before_external_group_by_)
    , empty_result_for_aggregation_by_empty_set(empty_result_for_aggregation_by_empty_set_)
    , tmp_data_scope(std::move(tmp_data_scope_))
    , max_threads(max_threads_)
    , min_free_disk_space(min_free_disk_space_)
    , compile_aggregate_expressions(compile_aggregate_expressions_)
    , min_count_to_compile_aggregate_expression(min_count_to_compile_aggregate_expression_)
    , max_block_size(max_block_size_)
    , only_merge(only_merge_)
    , enable_prefetch(enable_prefetch_)
    , optimize_group_by_constant_keys(optimize_group_by_constant_keys_)
    , min_hit_rate_to_use_consecutive_keys_optimization(min_hit_rate_to_use_consecutive_keys_optimization_)
    , stats_collecting_params(stats_collecting_params_)
    , enable_adaptive_aggregator(enable_adaptive_aggregator_)
    , adaptive_aggregator_freeze_threshold(adaptive_aggregator_freeze_threshold_)
    , adaptive_aggregator_freeze_threshold_bytes(adaptive_aggregator_freeze_threshold_bytes_)
    , adaptive_aggregator_disable_thaw(adaptive_aggregator_disable_thaw_)
    , adaptive_aggregator_combine_rows(adaptive_aggregator_combine_rows_)
    , use_aggregation_memory_tracker(use_aggregation_memory_tracker_)
    , enable_producing_buckets_out_of_order_in_aggregation(enable_producing_buckets_out_of_order_in_aggregation_)
    , enable_parallel_single_level_merge(enable_parallel_single_level_merge_)
    , enable_parallel_single_level_merge_by_index(enable_parallel_single_level_merge_by_index_)
    , enable_packed_string_keys(enable_packed_string_keys_)
    , enable_fixed_and_packed_string_keys(enable_fixed_and_packed_string_keys_)
{
}

size_t Aggregator::Params::getMaxBytesBeforeExternalGroupBy(size_t max_bytes_before_external_group_by, double max_bytes_ratio_before_external_group_by)
{
    return getMaxBytesBeforeExternalProcessing(
        max_bytes_before_external_group_by, max_bytes_ratio_before_external_group_by, "max_bytes_ratio_before_external_group_by");
}

Aggregator::Params::Params(
    const Names & keys_,
    const AggregateDescriptions & aggregates_,
    bool overflow_row_,
    size_t max_threads_,
    size_t max_block_size_,
    float min_hit_rate_to_use_consecutive_keys_optimization_,
    bool enable_packed_string_keys_,
    bool enable_fixed_and_packed_string_keys_)
    : keys(keys_)
    , keys_size(keys.size())
    , aggregates(aggregates_)
    , aggregates_size(aggregates_.size())
    , overflow_row(overflow_row_)
    , max_threads(max_threads_)
    , max_block_size(max_block_size_)
    , only_merge(true)
    , min_hit_rate_to_use_consecutive_keys_optimization(min_hit_rate_to_use_consecutive_keys_optimization_)
    , enable_packed_string_keys(enable_packed_string_keys_)
    , enable_fixed_and_packed_string_keys(enable_fixed_and_packed_string_keys_)
{
}

Block Aggregator::Params::getHeader(
    const Block & header, bool only_merge, const Names & keys, const AggregateDescriptions & aggregates, bool final)
{
    Block res;

    if (only_merge)
    {
        NameSet needed_columns(keys.begin(), keys.end());
        for (const auto & aggregate : aggregates)
            needed_columns.emplace(aggregate.column_name);

        for (const auto & column : header)
        {
            if (needed_columns.contains(column.name))
                res.insert(column.cloneEmpty());
        }

        if (final)
        {
            for (const auto & aggregate : aggregates)
            {
                auto & elem = res.getByName(aggregate.column_name);

                elem.type = aggregate.function->getResultType();
                elem.column = elem.type->createColumn();
            }
        }
    }
    else
    {
        for (const auto & key : keys)
            res.insert(header.getByName(key).cloneEmpty());

        for (const auto & aggregate : aggregates)
        {
            size_t arguments_size = aggregate.argument_names.size();
            DataTypes argument_types(arguments_size);
            for (size_t j = 0; j < arguments_size; ++j)
                argument_types[j] = header.getByName(aggregate.argument_names[j]).type;

            DataTypePtr type;
            if (final)
                type = aggregate.function->getResultType();
            else
                type = make_intrusive<DataTypeAggregateFunction>(aggregate.function, argument_types, aggregate.parameters);

            res.insert({ type, aggregate.column_name });
        }
    }

    return materializeBlock(res);
}

/// Extract raw key column pointers from partially aggregated columns, materializing `ColumnConst` keys and replacing negative zeros.
static ColumnRawPtrs makeRawKeyColumnsForMerging(const Columns & columns, size_t keys_size, Columns & materialized_key_columns)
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
static Aggregator::AggregateColumnsConstData makeAggregateColumnsData(const Columns & columns, size_t keys_size, size_t aggregates_size)
{
    Aggregator::AggregateColumnsConstData aggregate_columns;
    aggregate_columns.reserve(aggregates_size);
    for (size_t i = 0; i < aggregates_size; ++i)
        aggregate_columns.push_back(typeid_cast<const ColumnAggregateFunction &>(*columns[keys_size + i]).getData());
    return aggregate_columns;
}

#if USE_EMBEDDED_COMPILER

namespace
{
    std::mutex aggregator_jit_mutex;
    /// Shared ownership: in-flight compiles and cache-holder entries both keep their own copy.
    /// `resetAggregatorJITInstance` only drops this slot's reference; the CHJIT itself dies once
    /// every user has released its handle, so concurrent operations can never use a destroyed instance.
    std::shared_ptr<CHJIT> aggregator_jit_instance;
}

static std::shared_ptr<CHJIT> getJITInstancePtr()
{
    std::lock_guard lock(aggregator_jit_mutex);
    if (!aggregator_jit_instance)
        aggregator_jit_instance = std::make_shared<CHJIT>();
    return aggregator_jit_instance;
}

void resetAggregatorJITInstance()
{
    std::lock_guard lock(aggregator_jit_mutex);
    aggregator_jit_instance.reset();
}

class CompiledAggregateFunctionsHolder final : public CompiledExpressionCacheEntry
{
public:
    explicit CompiledAggregateFunctionsHolder(CompiledAggregateFunctions compiled_function_, std::shared_ptr<CHJIT> jit_owner_)
        : CompiledExpressionCacheEntry(compiled_function_.compiled_module.size)
        , compiled_aggregate_functions(std::move(compiled_function_))
        , jit_owner(std::move(jit_owner_))
    {}

    ~CompiledAggregateFunctionsHolder() override
    {
        try
        {
            /// Use the JIT instance that compiled this module, not the current global —
            /// `resetAggregatorJITInstance` may have swapped the global since.
            jit_owner->deleteCompiledModule(compiled_aggregate_functions.compiled_module);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    CompiledAggregateFunctions compiled_aggregate_functions;

private:
    /// Keeps the CHJIT that owns our `JITModuleMemoryManager` alive until eviction.
    std::shared_ptr<CHJIT> jit_owner;
};

#endif

namespace
{

/// The aggregation loops are not compiled for the variants that never take them (see the concepts in
/// `AggregatedDataVariants.h`). If such a variant takes one, it throws, out of line: the loops keep their code.
[[noreturn]] NO_INLINE void throwMergeBlocksMethodAggregatesRows()
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "An aggregation method of `mergeBlocks` cannot aggregate source rows");
}

[[noreturn]] NO_INLINE void throwMethodWithKeyOnlyTwinHasNoAggregates()
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "An aggregation method with a key-only twin is used without aggregate functions");
}

[[noreturn]] NO_INLINE void throwLowCardinalityMethodCountsInCellsUnderTopK()
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR, "An aggregation method for `LowCardinality` keys must keep the count state under the top-K heap");
}

/// If possible, changes the method to some_hash64; otherwise leaves it as is. A better hash function is
/// needed because during external aggregation, `mergeBlocks` may merge partitions of data with total
/// number of keys far greater than 4 billion.
AggregatedDataVariants::Type chooseMergeBlocksMethod(AggregatedDataVariants::Type method, bool has_nullable_keys)
{
    /// There is no packed hash64 method; `mergeBlocks` re-reads keys from block columns, so the
    /// `std::string_view`-keyed hash64 methods work just as well: `key_string_hash64` for a `String` key, and
    /// the serialized ones for fixed-width keys and one `String` key.
    if (method == AggregatedDataVariants::Type::key_packed_string)
        return AggregatedDataVariants::Type::key_string_hash64;
    if (AggregatedDataVariants::isKeysAndPackedString(method))
        method = AggregatedDataVariants::serializedMethodOfKeysAndPackedString(method, has_nullable_keys);

#define APPLY_FOR_VARIANTS_THAT_MAY_USE_BETTER_HASH_FUNCTION(M) \
    M(key64)                          \
    M(key64_void)                     \
    M(keys128_void)                   \
    M(keys256_void)                   \
    M(key_string)                     \
    M(key_fixed_string)               \
    M(keys128)                        \
    M(keys256)                        \
    M(serialized)                     \
    M(nullable_serialized)            \
    M(prealloc_serialized)            \
    M(nullable_prealloc_serialized)   \
    M(serialized_void)                     \
    M(nullable_serialized_void)            \
    M(prealloc_serialized_void)            \
    M(nullable_prealloc_serialized_void)   \
    M(nullable_key64)                 \
    M(nullable_keys128)               \
    M(nullable_keys256)               \
    M(nullable_key64_void)            \
    M(nullable_keys128_void)          \
    M(nullable_keys256_void)          \

#define M(NAME) \
    if (method == AggregatedDataVariants::Type::NAME) \
        method = AggregatedDataVariants::Type::NAME ## _hash64; \

    APPLY_FOR_VARIANTS_THAT_MAY_USE_BETTER_HASH_FUNCTION(M)
#undef M
#undef APPLY_FOR_VARIANTS_THAT_MAY_USE_BETTER_HASH_FUNCTION

    return method;
}

}

Aggregator::Aggregator(const Block & header_, const Params & params_)
    : keys_positions(calculateKeysPositions(header_, params_))
    , aggregates_positions(calculateAggregatesPositions(header_, params_))
    , key_types(calculateKeyTypes(header_, params_))
    , has_nullable_keys(std::ranges::any_of(key_types, isNullableOrLowCardinalityNullable))
    , aggregate_state_types(calculateAggregateStateTypes(header_, params_))
    , params(params_)
    , tmp_data(params.tmp_data_scope ? params.tmp_data_scope->childScope({
        .current_metric = CurrentMetrics::TemporaryFilesForAggregation,
        .bytes_compressed = ProfileEvents::ExternalAggregationCompressedBytes,
        .bytes_uncompressed = ProfileEvents::ExternalAggregationUncompressedBytes,
        .num_files = ProfileEvents::ExternalAggregationWritePart,
        .spilled_to_disk_operator = "aggregation"}) : nullptr)
    , min_bytes_for_prefetch(getMinBytesForPrefetch())
    , thread_pool(std::make_unique<ThreadPool>(
          CurrentMetrics::AggregatorThreads,
          CurrentMetrics::AggregatorThreadsActive,
          CurrentMetrics::AggregatorThreadsScheduled,
          params.max_threads))
{
    /// The execute path measures memory usage via a dedicated Thread-level tracker created under the
    /// current query tracker.
    // The merge path can't use this because it recieves pre-allocated state that can not be covered by
    // the memory tracker, so it falls back to the delta in query memory.
    memory_usage_before_aggregation = getCurrentQueryMemoryUsage();
    if (!params.only_merge)
        memory_tracker = tryCreateMemoryTrackerUnderCurrentQuery();

    aggregate_functions.resize(params.aggregates_size);
    for (size_t i = 0; i < params.aggregates_size; ++i)
    {
        aggregate_functions[i] = params.aggregates[i].function.get();
        has_function_with_parallelizable_merge |= aggregate_functions[i]->isAbleToParallelizeMerge();
    }

    /// Initialize sizes of aggregation states and its offsets.
    offsets_of_aggregate_states.resize(params.aggregates_size);
    total_size_of_aggregate_states = 0;
    all_aggregates_has_trivial_destructor = true;

    // aggregate_states will be aligned as below:
    // |<-- state_1 -->|<-- pad_1 -->|<-- state_2 -->|<-- pad_2 -->| .....
    //
    // pad_N will be used to match alignment requirement for each next state.
    // The address of state_1 is aligned based on maximum alignment requirements in states
    for (size_t i = 0; i < params.aggregates_size; ++i)
    {
        offsets_of_aggregate_states[i] = total_size_of_aggregate_states;

        total_size_of_aggregate_states += params.aggregates[i].function->sizeOfData();

        // aggregate states are aligned based on maximum requirement
        align_aggregate_states = std::max(align_aggregate_states, params.aggregates[i].function->alignOfData());

        // If not the last aggregate_state, we need pad it so that next aggregate_state will be aligned.
        if (i + 1 < params.aggregates_size)
        {
            size_t alignment_of_next_state = params.aggregates[i + 1].function->alignOfData();
            if ((alignment_of_next_state & (alignment_of_next_state - 1)) != 0)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "`alignOfData` is not 2^N");

            /// Extend total_size to next alignment requirement
            /// Add padding by rounding up 'total_size_of_aggregate_states' to be a multiplier of alignment_of_next_state.
            total_size_of_aggregate_states = (total_size_of_aggregate_states + alignment_of_next_state - 1) / alignment_of_next_state * alignment_of_next_state;
        }

        if (!params.aggregates[i].function->hasTrivialDestructor())
            all_aggregates_has_trivial_destructor = false;
        has_heavy_states |= params.aggregates[i].function->sizeOfData() > max_light_state_bytes
            || !params.aggregates[i].function->hasTrivialDestructor();
    }

    if (params.aggregates_size == 1)
    {
        /// Check if COUNT() or COUNT(non-nullable column) which can be verified by simply casting to `AggregateFunctionCount *`.
        if (typeid_cast<const AggregateFunctionCount *>(params.aggregates[0].function.get()))
            is_simple_count = true;
    }

    if (params.bucket_top_k)
    {
        const auto & rank_function = *params.aggregates[params.bucket_top_k_rank_index].function;
        if (params.bucket_top_k_extremum != Params::BucketTopKExtremum::None)
        {
            bucket_top_k_rank = BucketTopKRank::Extremum;
            const DataTypePtr & result_type = rank_function.getResultType();
            bucket_top_k_extremum_nullable = result_type->isNullable();
            bucket_top_k_extremum_type = removeNullable(result_type)->getTypeId();
            bucket_top_k_extremum_inverted = params.bucket_top_k_extremum == Params::BucketTopKExtremum::Min;
        }
        else if (params.bucket_top_k_positive_sum != Params::BucketTopKPositiveSum::None)
        {
            bucket_top_k_rank = BucketTopKRank::PositiveSum;
            bucket_top_k_positive_sum = params.bucket_top_k_positive_sum;
            const DataTypePtr & result_type = rank_function.getResultType();
            bucket_top_k_positive_sum_nullable = result_type->isNullable();
            bucket_top_k_extremum_type = removeNullable(result_type)->getTypeId();
            bucket_top_k_positive_sum_signed = bucket_top_k_extremum_type == TypeIndex::Int64;
            const auto & arguments = rank_function.getArgumentTypes();
            if (bucket_top_k_positive_sum != Params::BucketTopKPositiveSum::CountIf)
                bucket_top_k_positive_sum_value_type = removeNullable(arguments.front())->getTypeId();
            if (bucket_top_k_positive_sum != Params::BucketTopKPositiveSum::Sum)
                bucket_top_k_positive_sum_condition_type = removeNullable(arguments.back())->getTypeId();
        }
        else if (is_simple_count)
            bucket_top_k_rank = BucketTopKRank::InlineCount;
        else if (typeid_cast<const AggregateFunctionCount *>(&rank_function))
            bucket_top_k_rank = BucketTopKRank::CountState;
        else
            bucket_top_k_rank = BucketTopKRank::FinalizedResult;
        /// The rank is a `count`, `uniqExact` or `uniqExactIf` (see `tryPushBucketTopKIntoAggregation`). A
        /// group has at least one row, and the first row that the function does not skip makes the rank 1. So
        /// the rank is at least 1 unless the function can skip rows. A wrapper can: `uniqExactIf` skips the
        /// rows that its condition rejects, and the NULL adapter of a `Nullable` argument skips the NULLs. So
        /// can a function on an argument that can hold NULL, as `count(x)` of a `Nullable` argument does
        /// without a wrapper. For example, `uniqExact(number)` ranks at least 1, and `uniqExact(x)` of a
        /// `Nullable` `x` ranks 0 for a group whose `x` is always NULL.
        const bool may_skip_rows = rank_function.getNestedFunction()
            || std::ranges::any_of(rank_function.getArgumentTypes(), [](const DataTypePtr & type) { return canContainNull(*type); });
        bucket_top_k_min_rank = may_skip_rows ? 0 : 1;
    }

    method_chosen = AggregatedDataVariants::chooseMethod(header_, params.keys, key_sizes);

    /// See `enable_packed_string_keys_in_aggregation` for why the legacy method may be preferred.
    if (!params.enable_packed_string_keys && method_chosen == AggregatedDataVariants::Type::key_packed_string)
        method_chosen = AggregatedDataVariants::Type::key_string;

    /// See `Params::enable_fixed_and_packed_string_keys` and `AggregationHashVersion`.
    if (AggregatedDataVariants::isKeysAndPackedString(method_chosen)
        && (!params.enable_fixed_and_packed_string_keys
            || (has_nullable_keys && params.hash_version < AggregationHashVersion::NullableKeysAndPackedString)))
        method_chosen = AggregatedDataVariants::serializedMethodOfKeysAndPackedString(method_chosen, has_nullable_keys);

    /// Special case of `GROUP BY` with no aggregate functions (effectively `DISTINCT`): use a void-mapped
    /// hash table that stores only keys (no dead `AggregateDataPtr` slot, e.g. 16 -> 8 bytes per cell for
    /// UInt64, 32 -> 16 for keys128, 32 -> 24 for serialized). Covers single numbers (key32/key64), packed
    /// fixed keys (keys32/keys64/keys128/keys256), serialized keys (serialized/prealloc_serialized and their
    /// nullable forms), nullable fixed-width keys (nullable_key32/64, nullable_keys128/256) and fixed-width
    /// keys with one `String` key (keys32/64/128_packed_string, which take `LowCardinality` keys too); a
    /// single string or FixedString key and the other `LowCardinality` keys are not covered yet.
    /// This is an internal data-structure choice only: results are identical to the regular path, so - like the
    /// key8/key16/.../keys256 selection above - it is unconditional rather than gated by a setting.
    /// The aggregation loops rely on it: they are not compiled for the case of a method that has a key-only twin
    /// and no aggregate functions (see `AggregationMethodWithKeyOnlyTwin`).
    if (params.aggregates_size == 0)
    {
        switch (method_chosen)
        {
        #define M(NAME) \
            case AggregatedDataVariants::Type::NAME: \
                method_chosen = AggregatedDataVariants::Type::NAME##_void; \
                break;

            APPLY_FOR_VARIANTS_WITH_KEY_ONLY_TWIN(M)
        #undef M
            default:
                break;
        }
    }

    /// See `Params::aggregation_in_order` and `method_chosen_for_in_order`: the `prealloc_serialized`
    /// method serializes the whole block's keys on state construction, which is pathological for the
    /// per-run in-order path, where a fresh state is constructed for every run of equal order-key
    /// values. There it uses the plain `serialized` method, whose construction is O(1) and which
    /// serializes keys lazily. The whole-block paths (including `mergeBlocks`) keep `method_chosen`.
    method_chosen_for_in_order = method_chosen;
    if (params.aggregation_in_order)
    {
        if (method_chosen_for_in_order == AggregatedDataVariants::Type::prealloc_serialized)
            method_chosen_for_in_order = AggregatedDataVariants::Type::serialized;
        else if (method_chosen_for_in_order == AggregatedDataVariants::Type::nullable_prealloc_serialized)
            method_chosen_for_in_order = AggregatedDataVariants::Type::nullable_serialized;
        else if (method_chosen_for_in_order == AggregatedDataVariants::Type::prealloc_serialized_void)
            method_chosen_for_in_order = AggregatedDataVariants::Type::serialized_void;
        else if (method_chosen_for_in_order == AggregatedDataVariants::Type::nullable_prealloc_serialized_void)
            method_chosen_for_in_order = AggregatedDataVariants::Type::nullable_serialized_void;
    }

    /// Under the GROUP BY top-K heap only a single `LowCardinality` column keeps the inline count.
    if (params.top_k)
    {
        switch (method_chosen)
        {
            case AggregatedDataVariants::Type::low_cardinality_keys128:
            case AggregatedDataVariants::Type::low_cardinality_keys256:
            case AggregatedDataVariants::Type::low_cardinality_keys128_two_level:
            case AggregatedDataVariants::Type::low_cardinality_keys256_two_level:
                is_simple_count = false;
                break;
            default:
                break;
        }
    }

    /// After the top-K adjustment above: `canUseSingleLowCardinalityDictionary` depends on `is_simple_count`.
    can_reorder_dictionary_aggregation = canUseSingleLowCardinalityDictionary(method_chosen)
        && std::ranges::all_of(
            aggregate_functions,
            [](const auto * function)
            {
                const auto properties = AggregateFunctionFactory::instance().tryGetProperties(function->getName(), NullsAction::EMPTY);
                return properties && !properties->is_order_dependent;
            });

    /// See the comment on the member: the kept-keys cutoff must stay inert for the fixed hash
    /// map methods, whose tables are bounded by the key space anyway.
    if (params.shared_kept_keys_for_overflow_any)
    {
        switch (method_chosen)
        {
            case AggregatedDataVariants::Type::key8:
            case AggregatedDataVariants::Type::key16:
            case AggregatedDataVariants::Type::keys16:
            case AggregatedDataVariants::Type::nullable_key8:
            case AggregatedDataVariants::Type::nullable_key16:
            case AggregatedDataVariants::Type::low_cardinality_key8:
            case AggregatedDataVariants::Type::low_cardinality_key16:
                shared_kept_keys_cutoff_inert = true;
                break;
            default:
                break;
        }
    }

    HashMethodContext::Settings cache_settings;
    cache_settings.max_threads = params.max_threads;
    cache_settings.enable_prefetch = params.enable_prefetch;
    cache_settings.min_bytes_for_prefetch = min_bytes_for_prefetch;
    cache_settings.simple_count = is_simple_count;
    aggregation_state_cache = AggregatedDataVariants::createCache(method_chosen, cache_settings);
    merge_blocks_method = chooseMergeBlocksMethod(method_chosen, has_nullable_keys);
    merge_blocks_state_cache = AggregatedDataVariants::createCache(merge_blocks_method, cache_settings);

    if (params.enable_adaptive_aggregator)
        adaptive_packed_key_bytes = std::accumulate(key_sizes.begin(), key_sizes.end(), size_t{0});

    if (params.enable_adaptive_aggregator && params.aggregates_size)
    {
        /// A lone `count` stages count records, which combine without a row selection. Under the bucket
        /// top-K, the count bins and the count-first units add the rows that each record carries as rows of
        /// its group, which must bound the group's rank. A rank of `count` makes the selection count rows. A
        /// rank of `uniqExact` or `uniqExactIf` is compared, so a record carries at most one of its distinct
        /// values. The other rank, `count` of a `Nullable` argument, depends on every row, so its aggregation
        /// has no selection. An `Extremum` rank is the value of the row that its aggregate's slot keeps. A `PositiveSum`
        /// rank depends on every row, so its aggregation has no selection and every record is a row.
        if (params.adaptive_aggregator_combine_rows && !is_simple_count)
            adaptive_row_selection = adaptiveRowSelectionOf(params.aggregates);
        chassert(
            !adaptive_row_selection || !params.bucket_top_k || adaptive_row_selection->countsRows()
            || adaptive_row_selection->compares(params.bucket_top_k_rank_index)
            || bucket_top_k_rank == BucketTopKRank::Extremum);
        chassert(!adaptive_row_selection || bucket_top_k_rank != BucketTopKRank::PositiveSum);
        adaptive_aggregates_take_any_row = std::ranges::all_of(
            aggregate_functions,
            [](const IAggregateFunction * function)
            { return function->getRowSelection().kind == AggregateFunctionRowSelection::Kind::AnyRow; });
        /// A record of several ordering groups keeps a row per group, and the layout gives the arguments that
        /// the aggregates of the further groups read from theirs. The slot of group 0 is a base, so the slots
        /// of the other groups fit the bits of the divergence byte.
        static_assert(adaptive_max_ordering_groups - 1 <= staged_max_sharing_slots);
        /// The records of the method store a fixed-width key unless they stage its bytes (see `visitStagedArgumentRecordFormat`).
        bool key_is_fixed_width = false;
#define M(NAME) \
        else if (method_chosen == AggregatedDataVariants::Type::NAME) \
            key_is_fixed_width \
                = !adaptive_key_stages_bytes<AdaptiveRecordKey<decltype(AggregatedDataVariants::NAME##_two_level)::element_type>>;

        if (false) {} // NOLINT
        APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
#undef M
        adaptive_argument_layout = AdaptiveArgumentLayout::build(
            header_,
            keys_positions,
            aggregates_positions,
            /*with_multiplicity=*/adaptive_row_selection && adaptive_row_selection->countsRows(),
            key_is_fixed_width,
            adaptive_row_selection ? std::span<const std::optional<size_t>>(adaptive_row_selection->aggregate_slots)
                                   : std::span<const std::optional<size_t>>{},
            adaptive_row_selection ? std::span<const size_t>(adaptive_row_selection->compared_aggregates) : std::span<const size_t>{});
        /// Distinct tuples of the arguments describe one set-valued aggregate. Multiple independent sets
        /// can have different reduction factors, so they cannot share this estimate. The fixed states of
        /// the other aggregates are covered by the per-key state cost.
        size_t growing_aggregates = 0;
        group_record_state_versions.reserve(aggregate_functions.size());
        for (size_t i = 0; i < params.aggregates_size; ++i)
        {
            const auto * function = aggregate_functions[i];
            if (const size_t bytes = function->getStateBytesPerDistinctInput())
            {
                ++growing_aggregates;
                adaptive_state_bytes_per_distinct_input = bytes;
                adaptive_distinct_input_aggregate = i;
            }
            if (function->isAbleToParallelizeMerge() && function->isParallelizeMergePrepareNeeded())
                adaptive_parallel_merge_indices.push_back(i);
            group_record_state_versions.push_back(function->getVersionFromRevision(DBMS_TCP_PROTOCOL_VERSION));
        }
        if (growing_aggregates != 1)
            adaptive_state_bytes_per_distinct_input = 0;
    }

#if USE_EMBEDDED_COMPILER
    compileAggregateFunctionsIfNeeded();
#endif
}

Aggregator::~Aggregator() = default;

#if USE_EMBEDDED_COMPILER

void Aggregator::compileAggregateFunctionsIfNeeded()
{
    static std::unordered_map<UInt128, UInt64, UInt128Hash> aggregate_functions_description_to_count;
    static std::mutex mutex;

    if (!params.compile_aggregate_expressions)
        return;

    if (is_simple_count)
        return;

    std::vector<AggregateFunctionWithOffset> functions_to_compile;
    String functions_description;

    is_aggregate_function_compiled.resize(aggregate_functions.size());

    /// Add values to the aggregate functions.
    for (size_t i = 0; i < aggregate_functions.size(); ++i)
    {
        const auto * function = aggregate_functions[i];
        size_t offset_of_aggregate_function = offsets_of_aggregate_states[i];

        if (function->isCompilable())
        {
            AggregateFunctionWithOffset function_to_compile
            {
                .function = function,
                .aggregate_data_offset = offset_of_aggregate_function
            };

            functions_to_compile.emplace_back(std::move(function_to_compile));

            functions_description += function->getDescription();
            functions_description += ' ';

            functions_description += std::to_string(offset_of_aggregate_function);
            functions_description += ' ';
        }

        is_aggregate_function_compiled[i] = function->isCompilable();
    }

    if (functions_to_compile.empty())
        return;

    SipHash aggregate_functions_description_hash;
    aggregate_functions_description_hash.update(functions_description);

    const auto aggregate_functions_description_hash_key = aggregate_functions_description_hash.get128();

    {
        std::lock_guard<std::mutex> lock(mutex);
        UInt64 & count = aggregate_functions_description_to_count[aggregate_functions_description_hash_key];
        const UInt64 previous_count = count;
        ++count;
        if (previous_count < params.min_count_to_compile_aggregate_expression)
            return;
    }

    auto compile = [&] ()
    {
        LOG_TRACE(log, "Compile expression {}", functions_description);
        auto jit_owner = getJITInstancePtr();
        auto compiled_aggregate_functions = compileAggregateFunctions(*jit_owner, functions_to_compile, functions_description);
        return std::make_shared<CompiledAggregateFunctionsHolder>(std::move(compiled_aggregate_functions), std::move(jit_owner));
    };

    if (auto * compilation_cache = CompiledExpressionCacheFactory::instance().tryGetCache())
    {
        auto [compiled_function_cache_entry, _] = compilation_cache->getOrSet(aggregate_functions_description_hash_key, compile);
        compiled_aggregate_functions_holder = std::static_pointer_cast<CompiledAggregateFunctionsHolder>(compiled_function_cache_entry);
    }
    else
    {
        compiled_aggregate_functions_holder = compile();
    }
}

#endif

template <bool skip_compiled_aggregate_functions>
void Aggregator::createAggregateStates(AggregateDataPtr & aggregate_data) const
{
    for (size_t j = 0; j < params.aggregates_size; ++j)
    {
        if constexpr (skip_compiled_aggregate_functions)
            if (is_aggregate_function_compiled[j])
                continue;

        try
        {
            /** An exception may occur if there is a shortage of memory.
              * In order that then everything is properly destroyed, we "roll back" some of the created states.
              * The code is not very convenient.
              */
            aggregate_functions[j]->create(aggregate_data + offsets_of_aggregate_states[j]);
        }
        catch (...)
        {
            for (size_t rollback_j = 0; rollback_j < params.aggregates_size; ++rollback_j)
            {
                /// The JIT function created all compiled states before this loop, at any position.
                bool is_created = rollback_j < j;
                if constexpr (skip_compiled_aggregate_functions)
                    is_created = is_created || is_aggregate_function_compiled[rollback_j];

                if (is_created)
                    aggregate_functions[rollback_j]->destroy(aggregate_data + offsets_of_aggregate_states[rollback_j]);
            }

            throw;
        }
    }
}

void Aggregator::createAggregateStates(AggregateDataPtr & aggregate_data, bool use_compiled_functions [[maybe_unused]]) const
{
#if USE_EMBEDDED_COMPILER
    if (use_compiled_functions)
    {
        const auto & compiled_aggregate_functions = compiled_aggregate_functions_holder->compiled_aggregate_functions;
        callJITFunction(compiled_aggregate_functions.create_aggregate_states_function, aggregate_data);
        if (compiled_aggregate_functions.functions_count != aggregate_functions.size())
        {
            static constexpr bool skip_compiled_aggregate_functions = true;
            createAggregateStates<skip_compiled_aggregate_functions>(aggregate_data);
        }
        return;
    }
#endif
    createAggregateStates(aggregate_data);
}

void Aggregator::destroyAggregateStates(AggregateDataPtr aggregate_data) const
{
    for (size_t i = 0; i < params.aggregates_size; ++i)
        aggregate_functions[i]->destroy(aggregate_data + offsets_of_aggregate_states[i]);
}

bool Aggregator::hasSparseArguments(const AggregateFunctionInstruction * aggregate_instructions)
{
    for (const auto * inst = aggregate_instructions; inst->that; ++inst)
        if (inst->has_sparse_arguments)
            return true;
    return false;
}

/// Aggregation by dictionary index needs the dictionary of one `MergeTree` part, in which every key has one index.
/// `-0.` and `0.` are one key (see `replaceNegativeZeros`), but a dictionary can hold both of them as different values,
/// and `replaceNegativeZeros` would then rebuild the key column with a dictionary of its own, so that its indexes would
/// be meaningless for the table keyed by the indexes of the part's dictionary. Such a dictionary is aggregated by value.
static bool canAggregateByDictionaryIndex(const ColumnLowCardinality & column)
{
    return column.hasSingleDictionaryForPart() && !hasNegativeZeros(column);
}

bool Aggregator::shouldAggregateDictionaryByValue(const ColumnLowCardinality & column) const
{
    /// Without aggregate functions, the work per row is only the lookup of the key. The value-keyed method
    /// finds the cell of a row by its dictionary position in an array and looks up the hash table once per
    /// dictionary position that a block references, while the index-keyed method looks up the hash table
    /// for every row.
    if (params.aggregates_size != 0)
        return false;

    const size_t dictionary_size = column.getDictionary().size();

    /// When the dictionary is much smaller than a block, the value-keyed method is faster. The choice of the
    /// method sticks for the whole dictionary, so compare with the usual size of a block rather than with the
    /// current block, which can be a small remainder of a range of marks.
    static constexpr size_t min_rows_per_dictionary_value = 32;
    if (dictionary_size * min_rows_per_dictionary_value <= params.max_block_size)
        return true;

    /// The per-row lookup into a two-level table of `UInt64` keys, which spreads the keys over 256 small
    /// tables, is several times slower than into a single-level one (as for a plain `UInt64` key with a few
    /// thousand values). Only the single-level index-keyed table is faster than the value-keyed method, so keep
    /// the value-keyed method for a dictionary whose index-keyed table could become two-level. The estimate of
    /// the bytes is the buffer of a table with a cell for every value of the dictionary: the grower of the table
    /// is stepped the same way as by the insertions, so the estimate includes the rounding of the capacity
    /// (a table grows its buffer several times at once while it is small).
    /// `executeOnBlock` compares `group_by_two_level_threshold_bytes` with the memory of the tables of all
    /// producers together, so the estimate counts a table for each of the `max_threads` producers.
    AggregatedDataWithUInt64Key::grower_type grower;
    while (grower.overflow(dictionary_size))
        grower.increaseSize();
    const size_t estimated_table_bytes = grower.bufSize() * sizeof(AggregatedDataWithUInt64Key::cell_type);
    const size_t producers = std::max<size_t>(params.max_threads, 1);
    return params.reachesTwoLevelThreshold(dictionary_size, estimated_table_bytes * producers);
}

ColumnPtr Aggregator::getSingleLowCardinalityDictionaryForBlock(
    const Columns & columns, size_t num_shards, IColumn::Selector & selector) const
{
    /// Keep Top-K queries producer-local: merging retired shard candidates does not prune them.
    if (!can_reorder_dictionary_aggregation
        || params.keys_size != 1
        || params.max_rows_to_group_by != 0
        || params.top_k
        || params.overflow_row
        || !canUseSingleLowCardinalityDictionary(method_chosen))
        return {};

    ColumnPtr key_column = columns.at(keys_positions[0]);
    if (params.optimize_group_by_constant_keys && isColumnConst(*key_column))
        key_column = assert_cast<const ColumnConst &>(*key_column).getDataColumnPtr();
    else
        key_column = removeSpecialRepresentations(key_column)->convertToFullColumnIfConst();

    const auto * low_cardinality_column = typeid_cast<const ColumnLowCardinality *>(key_column.get());
    if (!low_cardinality_column || !canAggregateByDictionaryIndex(*low_cardinality_column)
        || shouldAggregateDictionaryByValue(*low_cardinality_column))
        return {};

    /// `ColumnAggregateFunction::index` retains source states and arenas that `byteSize` does not count.
    /// Keep these inputs producer-local instead of queuing them under the dictionary-shard byte budget.
    /// Inspect actual subcolumns as well: `Dynamic` can hide aggregate states from the input header.
    for (const auto & column : columns)
    {
        bool has_aggregate_states = column->getDataType() == TypeIndex::AggregateFunction;
        column->forEachSubcolumnRecursively([&](const IColumn & subcolumn)
        {
            has_aggregate_states |= subcolumn.getDataType() == TypeIndex::AggregateFunction;
        });
        if (has_aggregate_states)
            return {};
    }

    if (!std::has_single_bit(num_shards))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The number of dictionary aggregation shards must be a power of two");

    if (num_shards == 1)
        return low_cardinality_column->getDictionaryPtr();

    const size_t rows = columns.at(keys_positions[0])->size();
    selector.resize(rows);
    const auto & indexes = low_cardinality_column->getIndexes();
    const char * positions = indexes.getRawData().data();
    const size_t shard_mask = num_shards - 1;
    /// Use the same high hash bits as the two-level aggregation buckets, so each shard
    /// receives a contiguous range of buckets. Growing the shard count may leave older
    /// states outside that range; the dictionary pre-merge still combines their equal keys.
    const size_t shard_shift = 32 - std::countr_zero(num_shards);
    const bool is_constant = key_column->size() == 1 && rows != 1;

    auto fill_selector = [&]<typename Index>()
    {
        if (is_constant)
        {
            const size_t shard = (HashCRC32<UInt64>{}(unalignedLoad<Index>(positions)) >> shard_shift) & shard_mask;
            std::ranges::fill(selector, shard);
            return;
        }

        for (size_t row = 0; row < rows; ++row)
        {
            const UInt64 index = unalignedLoad<Index>(positions + row * sizeof(Index));
            selector[row] = (HashCRC32<UInt64>{}(index) >> shard_shift) & shard_mask;
        }
    };

    switch (low_cardinality_column->getSizeOfIndexType())
    {
        case sizeof(UInt8):
            fill_selector.template operator()<UInt8>();
            break;
        case sizeof(UInt16):
            fill_selector.template operator()<UInt16>();
            break;
        case sizeof(UInt32):
            fill_selector.template operator()<UInt32>();
            break;
        case sizeof(UInt64):
            fill_selector.template operator()<UInt64>();
            break;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected dictionary index size");
    }

    return low_cardinality_column->getDictionaryPtr();
}

bool Aggregator::canUseSingleLowCardinalityDictionary(AggregatedDataVariants::Type type) const
{
    /// The kept-keys cutoff rebuilds every producer's table from a value-keyed seed and tracks the
    /// producers' tables by index, so it cannot see index-keyed tables or dictionary shards.
    if (params.shared_kept_keys_for_overflow_any)
        return false;

    /// With the inline count, the value-keyed method counts the rows of each dictionary position of a
    /// block and does one lookup per distinct position, which is faster than the index-keyed table.
    if (is_simple_count)
        return false;

    using Type = AggregatedDataVariants::Type;
    switch (type)
    {
        /// `low_cardinality_key16` has no two-level counterpart. If an index-key table
        /// spills, normalization would write single-level `bucket_num = -1` blocks and
        /// the external merge could no longer bound memory one bucket at a time.
        case Type::low_cardinality_key16:
            return params.max_bytes_before_external_group_by == 0;

        /// The existing `low_cardinality_key8` method uses a `FixedHashMap`, which is faster
        /// than storing dictionary indexes in the `UInt64` hash table used by this method.
        case Type::low_cardinality_key32:
        case Type::low_cardinality_key64:
        case Type::low_cardinality_keys128:
        case Type::low_cardinality_keys256:
        case Type::low_cardinality_key_string:
        case Type::low_cardinality_key_fixed_string:
            return true;
        default:
            return false;
    }
}

const IColumn * Aggregator::getSingleLowCardinalityDictionary(const AggregatedDataVariants & result)
{
    if (result.type == AggregatedDataVariants::Type::low_cardinality_single_dictionary)
        return result.low_cardinality_single_dictionary->dictionary.get();
    if (result.type == AggregatedDataVariants::Type::low_cardinality_single_dictionary_two_level)
        return result.low_cardinality_single_dictionary_two_level->dictionary.get();
    return nullptr;
}

bool Aggregator::bindSingleLowCardinalityDictionary(
    AggregatedDataVariants & result, const ColumnRawPtrs & key_columns) const
{
    if (!result.isSingleLowCardinalityDictionary() || key_columns.size() != 1)
        return false;

    const auto * column = typeid_cast<const ColumnLowCardinality *>(key_columns[0]);
    if (!column)
        return false;

    /// The bound dictionary was checked when it was bound.
    if (getSingleLowCardinalityDictionary(result) != column->getDictionaryPtr().get() && !canAggregateByDictionaryIndex(*column))
        return false;

    if (result.type == AggregatedDataVariants::Type::low_cardinality_single_dictionary)
        return result.low_cardinality_single_dictionary->bindDictionary(*column);

    return result.low_cardinality_single_dictionary_two_level->bindDictionary(*column);
}

void Aggregator::normalizeSingleLowCardinalityDictionary(
    AggregatedDataVariants & result, const std::atomic<bool> * is_cancelled) const
{
    if (!result.isSingleLowCardinalityDictionary() || (is_cancelled && is_cancelled->load(std::memory_order_relaxed)))
        return;

    CurrentThread::checkIfNotCancelled();

    /// The heap's hash-table keys are dictionary indexes and cannot be used after re-keying
    /// the table by values. Preserve its effect on statistics; the normalized method starts
    /// a fresh heap epoch for subsequent blocks. The union of each epoch's candidates is
    /// sufficient because a key rejected by one epoch cannot belong to the query's global Top-K.
    result.top_k_heap_ever_rejected = result.topKHeapEverRejected();

    const bool was_two_level = result.isTwoLevel();
    AggregatedDataVariants normalized;
    normalized.aggregator = this;
    normalized.aggregates_pools = result.aggregates_pools;
    normalized.aggregates_pool = result.aggregates_pool;
    if (was_two_level && AggregatedDataVariants::isConvertibleToTwoLevel(method_chosen))
        normalized.init(method_chosen);
    else
        normalized.init(method_chosen, AggregatedDataVariants::SizeHint{.keys = result.sizeWithoutOverflowRow()});
    normalized.keys_size = params.keys_size;
    normalized.key_sizes = key_sizes;

    /// Initialize the final table shape before inserting anything. Converting an already
    /// populated value-key table would temporarily allocate a third hash table while this
    /// operation also keeps the index-key source table alive.
    if (was_two_level && normalized.isConvertibleToTwoLevel())
        normalized.convertToTwoLevel();

    auto transfer_to = [&]<typename SourceMethod, typename DestinationMethod>(
        SourceMethod & source_method,
        DestinationMethod & destination_method)
    {
        if (source_method.data.empty())
            return;

        if (!source_method.dictionary)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Single-dictionary aggregation method has no dictionary");

        static constexpr size_t max_rekey_batch_size = 65536;
        const size_t batch_size = std::clamp<size_t>(params.max_block_size, 1, max_rekey_batch_size);
        std::vector<AggregateDataPtr *> source_places;
        source_places.reserve(batch_size);
        const auto & source_dictionary = static_cast<const IColumnUnique &>(*source_method.dictionary);
        const auto & dictionary_type = assert_cast<const DataTypeLowCardinality &>(*key_types[0]).getDictionaryType();
        const size_t num_special_values = source_dictionary.getNestedTypeDefaultValueIndex() + 1;
        auto dictionary_indexes = ColumnUInt64::create(num_special_values);
        for (size_t i = 0; i < num_special_values; ++i)
            dictionary_indexes->getData()[i] = i;
        ColumnUInt64::MutablePtr key_indexes;

        auto reset_batch = [&]
        {
            dictionary_indexes->getData().resize(num_special_values);
            key_indexes = ColumnUInt64::create();
        };

        auto transfer_batch = [&]
        {
            if (source_places.empty())
                return;

            /// Keep per-dictionary caches bounded by the batch size, preserving the `NULL`/default
            /// prefix and the original key encodings. `cutAndCompact` would canonicalize distinct
            /// `NaN` payloads in older dictionaries after they already acquired separate states.
            auto keys = IColumn::mutate(source_dictionary.getNestedNotNullableColumn()->index(*dictionary_indexes, 0));
            MutableColumnPtr dictionary = DataTypeLowCardinality::createColumnUnique(*dictionary_type, std::move(keys));
            auto key_column = ColumnLowCardinality::create(std::move(dictionary), std::move(key_indexes), /*is_shared=*/false);
            ColumnRawPtrs batch_key_columns{key_column.get()};
            typename DestinationMethod::StateNoCache state(batch_key_columns, key_sizes, aggregation_state_cache);
            for (size_t row = 0; row < source_places.size(); ++row)
            {
                auto emplace_result = state.emplaceKey(destination_method.data, row, *result.aggregates_pool);
                if (!emplace_result.isInserted())
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Different LowCardinality dictionary indexes produced the same aggregation key");

                /// The dictionary is unique by key encoding, so every destination cell is new. Install
                /// the pointer in the destination before clearing the source: on an exception,
                /// `normalized` owns transferred states and `result` owns the rest.
                emplace_result.setMapped(*source_places[row]);
                *source_places[row] = nullptr;
            }
            source_places.clear();

            if (FailPointInjection::hasAnyFailPointBeenRegistered())
                FailPointInjection::pauseFailPoint(FailPoints::dictionary_aggregation_after_normalize_batch);

            CurrentThread::checkIfNotCancelled();
        };

        reset_batch();
        for (auto it = source_method.data.begin(); it != source_method.data.end(); ++it)
        {
            auto & source_place = it->getMapped();
            if (!source_place)
                continue;

            UInt64 index = it->getKey();
            if (index >= num_special_values)
            {
                index = dictionary_indexes->size();
                dictionary_indexes->getData().push_back(it->getKey());
            }
            key_indexes->getData().push_back(index);
            source_places.push_back(&source_place);
            if (source_places.size() >= batch_size)
            {
                transfer_batch();
                if (is_cancelled && is_cancelled->load(std::memory_order_relaxed))
                    return;
                reset_batch();
            }
        }
        transfer_batch();
    };

    auto dispatch_destination = [&]<typename SourceMethod>(SourceMethod & source_method)
    {
#define M(NAME) \
        else if (normalized.type == AggregatedDataVariants::Type::NAME) \
        { \
            transfer_to(source_method, *normalized.NAME); \
            normalized.NAME->top_k_heap.free_states = std::move(source_method.top_k_heap.free_states); \
        }

        if (false) {} // NOLINT
        M(low_cardinality_key16)
        M(low_cardinality_key32)
        M(low_cardinality_key64)
        M(low_cardinality_keys128)
        M(low_cardinality_keys256)
        M(low_cardinality_key_string)
        M(low_cardinality_key_fixed_string)
        M(low_cardinality_key32_two_level)
        M(low_cardinality_key64_two_level)
        M(low_cardinality_keys128_two_level)
        M(low_cardinality_keys256_two_level)
        M(low_cardinality_key_string_two_level)
        M(low_cardinality_key_fixed_string_two_level)
        else
            throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant");
#undef M
    };

    if (result.type == AggregatedDataVariants::Type::low_cardinality_single_dictionary)
        dispatch_destination(*result.low_cardinality_single_dictionary);
    else
        dispatch_destination(*result.low_cardinality_single_dictionary_two_level);

    /// On cancellation, `normalized` destroys transferred states and `result` retains the rest.
    if (is_cancelled && is_cancelled->load(std::memory_order_relaxed))
        return;

    /// All keyed states now belong to `normalized`; the overflow state never moved and remains
    /// owned by `result`. Replace only the active hash-table method and keep the original arenas.
    result.low_cardinality_single_dictionary.reset();
    result.low_cardinality_single_dictionary_two_level.reset();
    result.type = normalized.type;

#define M(NAME, IS_TWO_LEVEL) \
    if (normalized.type == AggregatedDataVariants::Type::NAME) \
        result.NAME = std::move(normalized.NAME);
    APPLY_FOR_AGGREGATED_VARIANTS(M)
#undef M

    normalized.aggregator = nullptr;
    normalized.type = AggregatedDataVariants::Type::EMPTY;
}

void Aggregator::executeOnBlockSmall(
    AggregatedDataVariants & result,
    size_t row_begin,
    size_t row_end,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions) const
{
    /// `result` will destroy the states of aggregate functions in the destructor
    result.aggregator = this;

    /// How to perform the aggregation?
    if (result.empty())
    {
        if (method_chosen_for_in_order != AggregatedDataVariants::Type::without_key)
            initDataVariantsWithSizeHint(result, method_chosen_for_in_order, params, /*may_freeze=*/false);
        else
            result.init(method_chosen_for_in_order);

        result.keys_size = params.keys_size;
        result.key_sizes = key_sizes;
    }

    executeImpl</*for_sub_range=*/true>(result, row_begin, row_end, key_columns, aggregate_instructions);
    CurrentMemoryTracker::check();
}

void Aggregator::mergeOnBlockSmall(
    AggregatedDataVariants & result,
    size_t row_begin,
    size_t row_end,
    const AggregateColumnsConstData & aggregate_columns_data,
    const ColumnRawPtrs & key_columns) const
{
    /// `result` will destroy the states of aggregate functions in the destructor
    result.aggregator = this;

    /// How to perform the aggregation?
    if (result.empty())
    {
        initDataVariantsWithSizeHint(result, method_chosen_for_in_order, params, /*may_freeze=*/false);
        result.keys_size = params.keys_size;
        result.key_sizes = key_sizes;
    }

    if ((params.overflow_row || result.type == AggregatedDataVariants::Type::without_key) && !result.without_key)
    {
        AggregateDataPtr place = result.aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
        createAggregateStates(place);
        result.without_key = place;
    }

    std::atomic<bool> is_cancelled{false};

    if (false) {} // NOLINT
#define M(NAME, IS_TWO_LEVEL) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
        mergeStreamsImpl<!(IS_TWO_LEVEL)>(result.aggregates_pool, *result.NAME, result.NAME->data, \
                         aggregation_state_cache, \
                         result.without_key, \
                         result.consecutive_keys_cache_stats, \
                         /* no_more_keys= */ false, \
                         row_begin, row_end, \
                         aggregate_columns_data, key_columns, is_cancelled, result.aggregates_pool);

    APPLY_FOR_AGGREGATED_VARIANTS(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");

    CurrentMemoryTracker::check();
}

template <bool for_sub_range>
void Aggregator::executeImpl(
    AggregatedDataVariants & result,
    size_t row_begin,
    size_t row_end,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    bool no_more_keys,
    bool all_keys_are_const,
    AggregateDataPtr overflow_row,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    /// A two-level variant keeps the whole-block state, which serves any rows: the in-order path reaches one only
    /// through a size hint, which does not justify a second copy of its aggregation loops.
    #define M(NAME, IS_TWO_LEVEL) \
        else if (result.type == AggregatedDataVariants::Type::NAME) \
            executeImpl<for_sub_range && !(IS_TWO_LEVEL)>(*result.NAME, result.aggregates_pool, row_begin, row_end, key_columns, aggregate_instructions, \
                        result.consecutive_keys_cache_stats, no_more_keys, all_keys_are_const, overflow_row, distinct_key_counter);

    if (false) {} // NOLINT
    APPLY_FOR_AGGREGATED_VARIANTS(M)
    #undef M
}

template <bool for_sub_range, typename Method>
requires MergeBlocksOnlyAggregationMethod<Method>
void Aggregator::executeImpl(
    Method &,
    Arena *,
    size_t,
    size_t,
    ColumnRawPtrs &,
    AggregateFunctionInstruction *,
    LastElementCacheStats &,
    bool,
    bool,
    AggregateDataPtr,
    AdaptiveDistinctKeyCounter *) const
{
    throwMergeBlocksMethodAggregatesRows();
}

template <bool for_sub_range, typename Method>
requires (!MergeBlocksOnlyAggregationMethod<Method>)
void NO_INLINE Aggregator::executeImpl(
    Method & method,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    LastElementCacheStats & consecutive_keys_cache_stats,
    bool no_more_keys,
    bool all_keys_are_const,
    AggregateDataPtr overflow_row,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    UInt64 total_records = consecutive_keys_cache_stats.hits + consecutive_keys_cache_stats.misses;
    double cache_hit_rate = total_records ? static_cast<double>(consecutive_keys_cache_stats.hits) / static_cast<double>(total_records) : 1.0;
    bool use_cache = !is_simple_count && cache_hit_rate >= static_cast<double>(params.min_hit_rate_to_use_consecutive_keys_optimization);

    using State = std::conditional_t<for_sub_range, ColumnsHashing::SubRangeState<typename Method::State>, typename Method::State>;
    using StateNoCache
        = std::conditional_t<for_sub_range, ColumnsHashing::SubRangeState<typename Method::StateNoCache>, typename Method::StateNoCache>;

    /// Const key columns hold one row, addressed as row 0 rather than through the block's range.
    ColumnsHashing::RowRange rows = all_keys_are_const ? ColumnsHashing::RowRange{} : ColumnsHashing::RowRange{row_begin, row_end};
    if constexpr (!for_sub_range)
        rows.skips_rows = params.top_k && !method.top_k_heap.frozen && method.top_k_heap.hasBoundary();

    auto run = [&]<typename CacheState, typename NoCacheState>() ALWAYS_INLINE
    {
        auto execute = [&](auto & dispatched_state)
        {
            executeImpl(
                method, dispatched_state, key_columns, aggregates_pool, row_begin, row_end, aggregate_instructions, no_more_keys,
                all_keys_are_const, overflow_row, distinct_key_counter);
        };
        if (use_cache)
        {
            CacheState state(key_columns, key_sizes, aggregation_state_cache, rows);
            ColumnsHashing::dispatchLowCardinalityDictionaryIndex(state, execute);
            consecutive_keys_cache_stats.update(row_end - row_begin, state.getCacheMissesSinceLastReset());
        }
        else
        {
            NoCacheState state(key_columns, key_sizes, aggregation_state_cache, rows);
            ColumnsHashing::dispatchLowCardinalityDictionaryIndex(state, execute);
        }
    };

    if constexpr (!for_sub_range && !std::is_same_v<ColumnsHashing::SparseState<State>, State>)
    {
        if (rows.skips_rows)
        {
            rows.asks_few_rows = true;
            run.template operator()<ColumnsHashing::SparseState<State>, ColumnsHashing::SparseState<StateNoCache>>();
            return;
        }
    }
    if constexpr (!for_sub_range && !std::is_same_v<ColumnsHashing::ChunkedState<State>, State>)
    {
        if (!all_keys_are_const && ColumnsHashing::keysOutgrowCache<State>(row_end - row_begin))
        {
            rows.asks_few_rows = rows.skips_rows;
            run.template operator()<ColumnsHashing::ChunkedState<State>, ColumnsHashing::ChunkedState<StateNoCache>>();
            return;
        }
    }
    run.template operator()<State, StateNoCache>();
}

template <typename Method, typename State>
void Aggregator::executeImpl(
    Method & method,
    State & state,
    const ColumnRawPtrs & key_columns,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    AggregateFunctionInstruction * aggregate_instructions,
    bool no_more_keys,
    bool all_keys_are_const,
    AggregateDataPtr overflow_row,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    /// The block may be aggregated in parts (e.g. the remainder after an adaptive aggregation split),
    /// the keys of the rows before `row_begin` are not needed. If all keys are const, only row 0 is used.
    if constexpr (requires { state.skipRowsBefore(row_begin); })
    {
        if (!all_keys_are_const)
            state.skipRowsBefore(row_begin);
    }

    if (params.top_k && !method.top_k_heap.frozen)
    {
        method.top_k_heap.initIfNeeded(
            key_columns, params.top_k->key_columns,
            params.keys.size(),
            params.top_k->k, params.top_k->directions,
            params.top_k->nulls_directions,
            params.top_k->observation_rows,
            params.top_k->shared_boundary ? &top_k_shared_boundary : nullptr,
            params.top_k->threshold_tracker);

        /// Before the freeze check, which must judge the heap against the latest shared boundary.
        method.top_k_heap.exchangeSharedBoundary();

        if (method.top_k_heap.shouldFreeze())
        {
            method.top_k_heap.freeze();
            ProfileEvents::increment(ProfileEvents::AggregationTopKHeapsFrozen);
        }
    }

    const bool top_k = params.top_k && !method.top_k_heap.frozen;

    /// No precomputed hashes along with the top-K filter, for the same reason as no prefetch below.
    if constexpr (requires { state.disablePrecomputedHashes(); })
    {
        if (top_k)
            state.disablePrecomputedHashes();
    }

    auto execute = [&]<bool prefetch_v, bool top_k_v>(bool no_more_keys_arg, bool use_compiled_functions)
    {
        /// No prefetch along with the top-K filter. The filter skips rows without a lookup in the hash table,
        /// and the look-ahead would calculate the hashes and prefetch the cells for these rows as well.
        /// The hash table is small with the filter, unless the limit is large or only a prefix of the keys
        /// is ranked, and in these cases the prefetch does not make the aggregation faster either.
        executeImplBatch<prefetch_v && !top_k_v, top_k_v>(
            method, state, key_columns, aggregates_pool, row_begin, row_end,
            aggregate_instructions, no_more_keys_arg, all_keys_are_const,
            use_compiled_functions, overflow_row, distinct_key_counter);
    };

    auto dispatch = [&]<bool top_k_v>()
    {
        if (!no_more_keys)
        {
            /// Prefetching doesn't make sense for small hash tables, because they fit in caches entirely.
            /// It also doesn't make sense when building the key holder is expensive: the look-ahead
            /// below calls `getKeyHolder` a second time for every row whose key does not store its
            /// hash, so a method that materializes its key there (e.g. serializing all key columns)
            /// would pay its dominant per-row cost twice - far more than the cache miss the prefetch
            /// hides. See `has_cheap_key_holder`.
            /// See `minBytesForPrefetch` for why a method whose cells carry no mapped value gets a
            /// smaller threshold.
            const size_t min_bytes = minBytesForPrefetch<typename Method::Data, State::has_mapped>(min_bytes_for_prefetch);
            const bool prefetch = State::has_cheap_key_holder && params.enable_prefetch
                && (bytesForPrefetch(method.data) > min_bytes);

#if USE_EMBEDDED_COMPILER
            if (compiled_aggregate_functions_holder && !hasSparseArguments(aggregate_instructions))
            {
                if (prefetch)
                    execute.template operator()<true, top_k_v>(false, true);
                else
                    execute.template operator()<false, top_k_v>(false, true);
            }
            else
#endif
            {
                if (prefetch)
                    execute.template operator()<true, top_k_v>(false, false);
                else
                    execute.template operator()<false, top_k_v>(false, false);
            }
        }
        else
        {
            execute.template operator()<false, top_k_v>(true, false);
        }
    };

    if (top_k)
    {
        dispatch.template operator()<true>();
        /// Publish this block's tightenings now: this may be the thread's last block.
        method.top_k_heap.exchangeSharedBoundary();
    }
    else
        dispatch.template operator()<false>();
}

template <typename Method>
void NO_INLINE
Aggregator::trimHeapAndPruneHashTable(Method & method, std::vector<DestroyedState> * destroyed_states, size_t current_row) const
{
    using DataType = typename Method::Data;
    using KeyType = typename Method::Key;

    constexpr bool prunes = requires(DataType d, KeyType k) { d.erase(k); };

    if (!prunes || method.top_k_heap.is_prefix_mode)
    {
        ProfileEvents::increment(ProfileEvents::AggregationTopKKeysEvicted, method.top_k_heap.trimAndCompact());
        return;
    }

    if constexpr (prunes)
    {
        [[maybe_unused]] auto destroy_state = [&](AggregateDataPtr mapped)
        {
            if (!mapped)
                return;
            destroyed_states->push_back({.slot = mapped, .row = current_row});
            /// Arena allocations are not reclaimable; reuse the slot instead.
            method.top_k_heap.free_states.push_back(mapped);
            for (size_t j = 0; j < aggregate_functions.size(); ++j)
                aggregate_functions[j]->destroy(mapped + offsets_of_aggregate_states[j]);
        };

        auto erase_evicted = [&](size_t evicted)
        {
            if constexpr (requires { method.data.hasNullKeyData(); })
            {
                if (method.top_k_heap.heap_column->isNullAt(evicted))
                {
                    if (method.data.hasNullKeyData())
                    {
                        if constexpr (MapAggregationMethod<Method>)
                        {
                            if (destroyed_states)
                                destroy_state(method.data.getNullKeyData());
                            method.data.getNullKeyData() = nullptr;
                        }
                        method.data.hasNullKeyData() = false;
                    }
                    return;
                }
            }

            const auto & key = method.top_k_heap.hashTableKeyAt(evicted);

            if constexpr (MapAggregationMethod<Method>)
            {
                if (destroyed_states)
                {
                    auto it = method.data.find(key);
                    if (it != nullptr)
                        destroy_state(it->getMapped());
                }
            }

            method.data.erase(key);
        };

        const size_t evicted_count = method.top_k_heap.trimAndCompact(erase_evicted);
        ProfileEvents::increment(ProfileEvents::AggregationTopKKeysEvicted, evicted_count);
        ProfileEvents::increment(ProfileEvents::AggregationTopKKeysPruned, evicted_count);
    }
}

size_t Aggregator::executeImplUntilAdaptiveFreeze(
    AggregatedDataVariants & result,
    size_t row_begin,
    size_t row_end,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    const size_t threshold = params.adaptive_aggregator_freeze_threshold;

    const auto dispatch = [&](auto & method, LastElementCacheStats & cache_stats) -> size_t
    {
        using Method = std::decay_t<decltype(method)>;

        /// One slice at a time until the table stands at the threshold: the shortest slice
        /// that can get it there, floored so a table hovering just below cannot degrade the
        /// block into row-sized dispatches (the floor is also the overshoot bound). The
        /// per-slice `after_slice` keeps the consecutive-keys cache statistics exact:
        /// `executeImplBatch` and `executeImplBatchNoAggregates` reset the cache on entry, so
        /// the misses must be collected slice by slice, not once at the end.
        const auto run_slices = [&](auto & state, auto && after_slice) -> size_t
        {
            size_t pos = row_begin;
            while (pos < row_end)
            {
                const size_t table_size = method.data.size();
                if (table_size >= threshold)
                    return pos;

                const size_t slice = std::min(row_end - pos, std::max(threshold - table_size, adaptive_learning_slice_rows));
                executeImpl(
                    method,
                    state,
                    key_columns,
                    result.aggregates_pool,
                    pos,
                    pos + slice,
                    aggregate_instructions,
                    /*no_more_keys=*/false,
                    /*all_keys_are_const=*/false,
                    /*overflow_row=*/nullptr,
                    distinct_key_counter);
                after_slice(slice);
                pos += slice;
            }
            return row_end;
        };

        UInt64 total_records = cache_stats.hits + cache_stats.misses;
        double cache_hit_rate = total_records ? static_cast<double>(cache_stats.hits) / static_cast<double>(total_records) : 1.0;
        bool use_cache = !is_simple_count && cache_hit_rate >= static_cast<double>(params.min_hit_rate_to_use_consecutive_keys_optimization);

        /// The hashing state is constructed once and shared by all slices: for the serialized
        /// and fixed-key methods its constructor does whole-block work (batch key serialization
        /// or packing), which must not be repeated per slice.
        const auto run = [&]<typename CacheState, typename NoCacheState>() -> size_t
        {
            if (use_cache)
            {
                CacheState state(key_columns, key_sizes, aggregation_state_cache);
                auto execute = [&](auto & dispatched_state)
                {
                    return run_slices(
                        dispatched_state, [&](size_t rows) { cache_stats.update(rows, state.getCacheMissesSinceLastReset()); });
                };
                return ColumnsHashing::dispatchLowCardinalityDictionaryIndex(state, execute);
            }
            NoCacheState state(key_columns, key_sizes, aggregation_state_cache);
            auto execute = [&](auto & dispatched_state) { return run_slices(dispatched_state, [](size_t) {}); };
            return ColumnsHashing::dispatchLowCardinalityDictionaryIndex(state, execute);
        };
        using State = typename Method::State;
        using StateNoCache = typename Method::StateNoCache;
        if constexpr (!std::is_same_v<ColumnsHashing::ChunkedState<State>, State>)
            if (ColumnsHashing::keysOutgrowCache<State>(row_end))
                return run.template operator()<ColumnsHashing::ChunkedState<State>, ColumnsHashing::ChunkedState<StateNoCache>>();
        return run.template operator()<State, StateNoCache>();
    };

    #define M(NAME) \
        else if (result.type == AggregatedDataVariants::Type::NAME) \
            return dispatch(*result.NAME, result.consecutive_keys_cache_stats);

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
    #undef M

    throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");
}

namespace
{

/// The per-row steps of the `GROUP BY ... LIMIT` top-K heap in an aggregation loop: skip the rows that cannot reach
/// the result, and admit the new keys. With `enabled = false` every step compiles to nothing.
/// A skipped row does nothing but read the bitmap: no counter, which the compiler may keep in memory (an increment
/// through memory on every row). The skipped rows are the batch's rows that never reached `admit`.
template <bool enabled, typename Heap>
class TopKRowFilter
{
public:
    explicit TopKRowFilter(Heap & heap_) : heap(heap_) {}

    /// Before a loop over `[begin, end)` that passes to `skip` every row the returned bitmap does not mark (or one row
    /// for all rows with the same key), and every row not skipped to `admit`. Null when disabled.
    const UInt8 * startBatch(const ColumnRawPtrs & key_columns, size_t begin, size_t end)
    {
        if constexpr (enabled)
        {
            skip_bitmap = heap.startBatch(key_columns, begin, end);
            batch_rows = end - begin;
        }
        return skip_bitmap;
    }

    [[nodiscard]] ALWAYS_INLINE bool skip(size_t row) const
    {
        if constexpr (enabled)
            return heap.shouldSkip(skip_bitmap, row);
        return false;
    }

    template <typename State, typename EmplaceResult>
    ALWAYS_INLINE void admit(State & state, size_t row, EmplaceResult & emplace_result, size_t rows = 1)
    {
        if constexpr (enabled)
        {
            admitted_rows += rows;
            if (!emplace_result.isInserted())
                return;
            if (state.isNullAt(row))
                heap.push(row);
            else
                heap.push(row, emplace_result.getKey());
        }
    }

    [[nodiscard]] bool needsTrim() const
    {
        if constexpr (enabled)
            return heap.needsTrim();
        return false;
    }

    void finish(size_t rows)
    {
        if constexpr (enabled)
        {
            const size_t skipped = batch_rows - admitted_rows;
            ProfileEvents::increment(ProfileEvents::AggregationTopKRowsSkipped, skipped);
            heap.recordRows(rows, skipped);
        }
    }

private:
    Heap & heap;
    const UInt8 * skip_bitmap = nullptr;
    size_t batch_rows = 0;
    size_t admitted_rows = 0;
};

}

namespace
{

/// Feeds the distinct key counter of an adaptive producer from an aggregation loop. The feed keeps its
/// values in memory, and its call is out of line, cold and takes only a row, so the loop keeps no register
/// for it. A register held for the feed would cost every row a reload from the stack, even when no keys
/// are counted.
template <typename Data, typename State>
struct DistinctKeyCounterFeed
{
    /// Null when the producer counts no keys.
    AdaptiveDistinctKeyCounter * counter;
    Data & data;
    State & state;
    Arena & pool;

    /// Adds the key of `row` by its hash in the table, which is the routing hash of the key's staged records
    /// (see `AdaptiveDistinctKeyCounter`). The caller guarantees that `counter` is set and that the table has
    /// just inserted the key of `row`. The NULL key of a single `Nullable` key counts without a hash: the
    /// table keeps it in a slot of its own, and the row holds an arbitrary value under the NULL, whose hash
    /// would count the NULL key again for every table that inserts it. A state that precomputes the
    /// hashes of its rows gives the hash without hashing the key again: after the emplace of a row,
    /// `getPrecomputedHash` returns its hash while `can_precompute_hashes` holds. Otherwise the key is
    /// taken from `state` again, and the state and `pool` stay as they were: a serialized key is written
    /// again, with the same bytes, into the scratch that the emplace result points to, or it is allocated in
    /// `pool` and rolled back. A `PackedStringRef` key stores its hash, so the table hashes it without
    /// reading the string.
    [[gnu::cold]] NO_INLINE void addRow(size_t row) const
    {
        if (state.isNullAt(row))
        {
            counter->addNullKey();
            return;
        }
        if constexpr (State::has_pre_computed_hashes)
        {
            if (state.can_precompute_hashes)
            {
                counter->add(state.getPrecomputedHash(data, row));
                return;
            }
        }
        auto key_holder = state.getKeyHolder(row, pool);
        counter->add(data.hash(keyHolderGetKey(key_holder)));
        keyHolderDiscardKey(key_holder);
    }
};

}

/// Register each key's presence, without building any aggregate state. This is the whole of the work for a
/// set method, and it is also the fast path a map method takes when it happens to have no aggregates - there
/// the cell's mapped value is set to a non-null dummy, so the existing "is this cell occupied" checks still
/// see it as set.
template <bool prefetch, bool top_k, typename Method, typename State>
void NO_INLINE Aggregator::executeImplBatchNoAggregates(
    Method & method,
    State & state,
    const ColumnRawPtrs & key_columns,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    bool all_keys_are_const,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    using KeyHolder = decltype(state.getKeyHolder(0, std::declval<Arena &>()));

    /// The misses since the last reset are reported for this range only. `executeImplUntilAdaptiveFreeze`
    /// runs one state over several ranges and must not count the misses of the earlier ones again.
    state.resetCache();

    /// During processing of row #i we will prefetch HashTable cell for row #(i + prefetch_look_ahead).
    PrefetchingHelper prefetching;
    size_t prefetch_look_ahead = PrefetchingHelper::getInitialLookAheadValue();

    /// This pointer is unused, but the logic will compare it for nullptr to check if the cell is set.
    [[maybe_unused]] AggregateDataPtr place = reinterpret_cast<AggregateDataPtr>(0x1);

    /// If all keys are const, the key columns hold 1 row.
    const size_t key_start = all_keys_are_const ? 0 : row_begin;
    const size_t key_end = all_keys_are_const ? 1 : row_end;

    TopKRowFilter<top_k, decltype(method.top_k_heap)> top_k_rows(method.top_k_heap);
    top_k_rows.startBatch(key_columns, key_start, key_end);
    const DistinctKeyCounterFeed<typename Method::Data, State> distinct_key_feed{
        distinct_key_counter, method.data, state, *aggregates_pool};

    static constexpr bool prefetch_cells = prefetch && HasPrefetchMemberFunc<decltype(method.data), KeyHolder>;

    /// Aggregation by dictionary index: look up the table only for the dictionary positions which are not known to be
    /// in it yet. Without this, the lookup of every row is slow when the table has become two-level, which happens by
    /// `group_by_two_level_threshold_bytes` with the memory of all producers and cannot be predicted reliably when the
    /// method is chosen.
    if constexpr (requires { State::has_index_deduplication; method.marks_of_keys_in_table; } && !top_k)
    {
        if (!all_keys_are_const)
        {
            if (method.data.size() != method.table_size_for_marks)
                method.marks_of_keys_in_table.clear();

            const bool done = state.forEachRowOfUnmarkedIndex(method.marks_of_keys_in_table, row_begin, row_end, [&](size_t i)
            {
                auto emplace_result = state.emplaceKey(method.data, i, *aggregates_pool);
                if constexpr (State::has_mapped)
                {
                    if (emplace_result.isInserted())
                        emplace_result.setMapped(place);
                }

                if (distinct_key_feed.counter && emplace_result.isInserted()) [[unlikely]]
                    distinct_key_feed.addRow(i);
            });
            if (done)
            {
                method.table_size_for_marks = method.data.size();
                return;
            }
        }
    }

    if constexpr (Method::low_cardinality_optimization && !top_k && !prefetch_cells)
    {
        if (!all_keys_are_const)
        {
            state.forEachRowOfNewPosition(row_begin, row_end, [&](size_t i)
            {
                auto emplace_result = state.emplaceKey(method.data, i, *aggregates_pool);
                if constexpr (State::has_mapped)
                {
                    if (emplace_result.isInserted())
                        emplace_result.setMapped(place);
                }

                if (distinct_key_feed.counter && emplace_result.isInserted()) [[unlikely]]
                    distinct_key_feed.addRow(i);
            });
            return;
        }
    }

    ColumnsHashing::LookAheadKeysFor<prefetch_cells, KeyHolder> look_ahead_keys(key_start);

    for (size_t i = key_start; i < key_end; ++i)
    {
        if constexpr (prefetch_cells)
        {
            if (i == key_start + PrefetchingHelper::iterationsToMeasure())
                prefetch_look_ahead = prefetching.calcPrefetchLookAhead();

            look_ahead_keys.prefetch(state, method.data, i, prefetch_look_ahead, key_end, *aggregates_pool);
        }

        if (top_k_rows.skip(i))
            continue;

        auto emplace_result = look_ahead_keys.emplaceKey(state, method.data, i, *aggregates_pool);

        // For some methods we simply don't have a set counterpart, so a map method is used.
        // Thus we have to set a `mapped` even though nothing reads it. Only the row that creates the
        // cell has to: for a key that is already there the cell holds the same sentinel, and writing it
        // again is a store into a random place of the table on every row.
        if constexpr (State::has_mapped)
        {
            if (emplace_result.isInserted())
                emplace_result.setMapped(place);
        }

        if (distinct_key_feed.counter && emplace_result.isInserted()) [[unlikely]]
            distinct_key_feed.addRow(i);

        top_k_rows.admit(state, i, emplace_result);
        if (top_k_rows.needsTrim())
        {
            trimHeapAndPruneHashTable(method, nullptr, i);
            state.resetCache();
        }
    }

    top_k_rows.finish(key_end - key_start);
}

/// A set method has no aggregate states at all, so the batch never gets past registering the keys.
template <bool prefetch, bool top_k, typename Method, typename State>
requires SetAggregationState<State>
void NO_INLINE Aggregator::executeImplBatch(
    Method & method,
    State & state,
    const ColumnRawPtrs & key_columns,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    AggregateFunctionInstruction *,
    bool no_more_keys,
    bool all_keys_are_const,
    bool,
    AggregateDataPtr,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    chassert(params.aggregates_size == 0);

    if (no_more_keys)
        return;

    executeImplBatchNoAggregates<prefetch, top_k>(
        method, state, key_columns, aggregates_pool, row_begin, row_end, all_keys_are_const, distinct_key_counter);
}

namespace
{

/// A window of at most `max_runs_to_count` runs is counted run by run: finding the runs and one lookup per
/// run cost less than a lookup per row. Near that limit both cost about the same, and measurements showed
/// that switching between them costs more, so a window of more than `max_runs_to_continue` runs ends the run
/// path for the rest of the range.
constexpr size_t max_runs_to_count = 48;
constexpr size_t max_runs_to_continue = 40;

/// Whether `countRowsByRunsOfEqualKeys` counts correctly for `Method` with `State`:
/// - It compares the bits of the keys in the array of `getKeyData`, which must be the keys of the rows as the
///   table compares them. That holds for one number key of 4 or 8 bytes, but not for a `Nullable` key, whose
///   rows hold any value under a NULL, nor for a `LowCardinality` key, whose `getKeyData` is its dictionary.
/// - It adds the rows of a run to the count that `emplaceKey` returns, which must be the cell's. The state
///   with the consecutive-keys cache returns a copy of the mapped value, and a lone `count` never runs with
///   it (see `executeImpl`).
/// - `runEndsInWindow` needs a little-endian target.
template <typename Method, typename State>
concept CountableByRunsOfEqualKeys = std::endian::native == std::endian::little && !Method::one_key_nullable_optimization
    && !Method::low_cardinality_optimization && std::same_as<State, typename Method::StateNoCache>
    && requires(const State & state)
    {
        requires std::same_as<std::remove_cvref_t<decltype(*state.getKeyData())>, UInt32>
            || std::same_as<std::remove_cvref_t<decltype(*state.getKeyData())>, UInt64>;
    };

/// Counts the rows from `row_begin` window by window, with one `emplaceKey` per run of equal keys in a
/// window, and returns the first row that it did not count, which the caller counts row by row. It stops
/// before a window of more than `max_runs_to_count` runs, after a window of more than `max_runs_to_continue`
/// runs, and before the last window of the range, whose last row has no row after it. Sorted or clustered
/// data often repeats the key of the previous row: in `hits`, ordered by
/// `(CounterID, EventDate, UserID, EventTime)`, the next hit of a user mostly has the same `RegionID`. Not
/// inlined, so that the caller's per-row loop keeps its machine code.
template <typename Method, typename State>
requires CountableByRunsOfEqualKeys<Method, State>
NO_INLINE size_t countRowsByRunsOfEqualKeys(
    Method & method,
    State & state,
    Arena & pool,
    const DistinctKeyCounterFeed<typename Method::Data, State> & distinct_key_feed,
    size_t row_begin,
    size_t row_end)
{
    const auto * keys = state.getKeyData();
    size_t row = row_begin;
    for (; row + key_runs_window_rows < row_end; row += key_runs_window_rows)
    {
        UInt64 run_ends = runEndsInWindow(keys + row);
        const size_t runs = static_cast<size_t>(std::popcount(run_ends));
        if (runs > max_runs_to_count)
            break;

        size_t run_begin = 0;
        do
        {
            const size_t run_end = static_cast<size_t>(std::countr_zero(run_ends)) + 1;
            run_ends &= run_ends - 1;
            auto emplace_result = state.emplaceKey(method.data, row + run_begin, pool);
            if (emplace_result.isInserted())
            {
                getInlineCountState(emplace_result.getMapped()) = run_end - run_begin;
                if (distinct_key_feed.counter) [[unlikely]]
                    distinct_key_feed.addRow(row + run_begin);
            }
            else
                getInlineCountState(emplace_result.getMapped()) += run_end - run_begin;
            run_begin = run_end;
        } while (run_ends);

        if (runs > max_runs_to_continue)
            return row + key_runs_window_rows;
    }
    return row;
}

}

/// `count()` alone keeps the count in the hash table cell, so the batch creates no aggregate states.
template <bool prefetch, bool top_k, typename Method, typename State>
void NO_INLINE Aggregator::executeImplBatchSimpleCount(
    Method & method,
    State & state,
    const ColumnRawPtrs & key_columns,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    bool no_more_keys,
    bool all_keys_are_const,
    AggregateDataPtr overflow_row,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    using KeyHolder = decltype(state.getKeyHolder(0, std::declval<Arena &>()));

    /// During processing of row #i we will prefetch HashTable cell for row #(i + prefetch_look_ahead).
    PrefetchingHelper prefetching;
    size_t prefetch_look_ahead = PrefetchingHelper::getInitialLookAheadValue();

    TopKRowFilter<top_k, decltype(method.top_k_heap)> top_k_rows(method.top_k_heap);

    if constexpr (Method::low_cardinality_optimization)
    {
        if (!all_keys_are_const && state.canCountPositions(row_begin, row_end))
        {
            if constexpr (top_k)
            {
                if (!no_more_keys)
                {
                    /// A dictionary position has one key, so the heap decides all its rows at once: the bitmap marks
                    /// them all or none, and `skip` re-decides the position at its first row.
                    const UInt8 * skip_rows = top_k_rows.startBatch(key_columns, row_begin, row_end);
                    state.template forEachPositionCount</*skip_marked_rows=*/true>(row_begin, row_end,
                        [&](size_t first_row, UInt64 count)
                        {
                            if (top_k_rows.skip(first_row))
                                return;

                            auto emplace_result = state.emplaceKey(method.data, first_row, *aggregates_pool);
                            top_k_rows.admit(state, first_row, emplace_result, count);

                            if (emplace_result.isInserted())
                                getInlineCountState(emplace_result.getMapped()) = count;
                            else
                                getInlineCountState(emplace_result.getMapped()) += count;

                            if (top_k_rows.needsTrim())
                            {
                                trimHeapAndPruneHashTable(method, nullptr, first_row);
                                state.resetCache();
                            }
                        },
                        skip_rows);
                    top_k_rows.finish(row_end - row_begin);
                    return;
                }
            }

            executeImplBatchCountPositions<prefetch>(
                method, state, aggregates_pool, row_begin, row_end, no_more_keys, overflow_row, prefetch_look_ahead);
            top_k_rows.finish(row_end - row_begin);
            return;
        }
    }

    const DistinctKeyCounterFeed<typename Method::Data, State> distinct_key_feed{
        distinct_key_counter, method.data, state, *aggregates_pool};

    if (all_keys_are_const)
    {
        const UInt64 count = row_end - row_begin;
        if (!no_more_keys)
        {
            auto emplace_result = state.emplaceKey(method.data, 0, *aggregates_pool);
            if (emplace_result.isInserted())
            {
                getInlineCountState(emplace_result.getMapped()) = count;
                if (distinct_key_feed.counter) [[unlikely]]
                    distinct_key_feed.addRow(0);
            }
            else
                getInlineCountState(emplace_result.getMapped()) += count;
        }
        else
        {
            auto find_result = state.findKey(method.data, 0, *aggregates_pool);
            if (find_result.isFound())
                getInlineCountState(find_result.getMapped()) += count;
            else if (overflow_row)
                getCountState(overflow_row) += count;
        }
    }
    else if (no_more_keys)
    {
        /// See the comment in `Set::executeImplCase`: without this the hash table fields are reloaded on every row.
        __builtin_assume_dereferenceable(&method.data, sizeof(method.data));
        __builtin_assume_dereferenceable(&state, sizeof(state));
        for (size_t i = row_begin; i < row_end; ++i)
        {
            auto find_result = state.findKey(method.data, i, *aggregates_pool);
            if (find_result.isFound())
                ++getInlineCountState(find_result.getMapped());
            else if (overflow_row)
                ++getCountState(overflow_row);
        }
    }
    else
    {
        /// The run path skips the steps of the top-K heap for each row. It runs only for a single-level table
        /// that is not prefetched, as such a table fits in the cache: the aggregation prefetches a table once
        /// it outgrows the L2 cache, unless prefetching is disabled.
        static constexpr bool count_by_runs
            = !prefetch && !top_k && !requires { Method::Data::NUM_BUCKETS; } && CountableByRunsOfEqualKeys<Method, State>;

        if constexpr (count_by_runs)
            row_begin = countRowsByRunsOfEqualKeys(method, state, *aggregates_pool, distinct_key_feed, row_begin, row_end);

        top_k_rows.startBatch(key_columns, row_begin, row_end);

        static constexpr bool prefetch_cells = prefetch && HasPrefetchMemberFunc<decltype(method.data), KeyHolder>;
        ColumnsHashing::LookAheadKeysFor<prefetch_cells, KeyHolder> look_ahead_keys(row_begin);

        for (size_t i = row_begin; i < row_end; ++i)
        {
            if constexpr (prefetch_cells)
            {
                if (i == row_begin + PrefetchingHelper::iterationsToMeasure())
                    prefetch_look_ahead = prefetching.calcPrefetchLookAhead();

                look_ahead_keys.prefetch(state, method.data, i, prefetch_look_ahead, row_end, *aggregates_pool);
            }

            if (top_k_rows.skip(i))
                continue;

            auto emplace_result = look_ahead_keys.emplaceKey(state, method.data, i, *aggregates_pool);
            top_k_rows.admit(state, i, emplace_result);

            if (emplace_result.isInserted())
            {
                getInlineCountState(emplace_result.getMapped()) = 1;
                if (distinct_key_feed.counter) [[unlikely]]
                    distinct_key_feed.addRow(i);
            }
            else
                ++getInlineCountState(emplace_result.getMapped());

            if (top_k_rows.needsTrim())
            {
                trimHeapAndPruneHashTable(method, nullptr, i);
                state.resetCache();
            }
        }
    }

    top_k_rows.finish(row_end - row_begin);
}

/// `count()` alone over a `LowCardinality` key: one hash table access per distinct dictionary position of the batch.
template <bool prefetch, typename Method, typename State>
void Aggregator::executeImplBatchCountPositions(
    Method & method,
    State & state,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    bool no_more_keys,
    AggregateDataPtr overflow_row,
    size_t prefetch_look_ahead) const
{
    if (no_more_keys)
    {
        state.forEachPositionCount(row_begin, row_end, [&](size_t first_row, UInt64 count)
        {
            auto find_result = state.findKey(method.data, first_row, *aggregates_pool);
            if (find_result.isFound())
                getInlineCountState(find_result.getMapped()) += count;
            else if (overflow_row)
                getCountState(overflow_row) += count;
        });
        return;
    }

    const auto add_count = [&](size_t first_row, UInt64 count) ALWAYS_INLINE
    {
        auto emplace_result = state.emplaceKey(method.data, first_row, *aggregates_pool);
        if (emplace_result.isInserted())
            getInlineCountState(emplace_result.getMapped()) = count;
        else
            getInlineCountState(emplace_result.getMapped()) += count;
    };

    if constexpr (prefetch && requires { method.data.prefetchByHash(size_t{}); })
    {
        PODArrayWithStackMemory<std::pair<UInt32, UInt32>, 4096> position_rows;
        state.forEachPositionCount(row_begin, row_end, [&](size_t first_row, UInt64 count)
        {
            position_rows.emplace_back(static_cast<UInt32>(first_row - row_begin), static_cast<UInt32>(count));
        });
        for (size_t i = 0; i < position_rows.size(); ++i)
        {
            if (i + prefetch_look_ahead < position_rows.size())
                method.data.prefetchByHash(
                    state.getHash(method.data, row_begin + position_rows[i + prefetch_look_ahead].first, *aggregates_pool));
            add_count(row_begin + position_rows[i].first, position_rows[i].second);
        }
    }
    else
    {
        state.forEachPositionCount(row_begin, row_end, add_count);
    }
}

#if USE_EMBEDDED_COMPILER
namespace
{

/** Whether a block with an 8-bit key is aggregated faster by the compiled aggregate functions than in the lookup tables
  * of the functions (see `IAggregateFunctionDataHelperWithLookupTable8`).
  *
  * The lookup tables take a pass over the block for every function. The compiled functions find the states of the rows
  * once and add a row to the states of all the functions at once, so they win when there are several functions.
  * But if a key repeats in consecutive rows, a compiled function has to wait until the previous row updates the same
  * state, and the lookup tables do not: the block is split into ranges, and a row of every range is added in turn.
  *
  * Measured on 20 million rows, in nanoseconds of CPU time per row, in the lookup tables and by the compiled functions.
  * Random keys: `sum` 0.8 and 1.2; `count, sum` 1.4 and 1.4; `sum, max` 2.2 and 1.5; `count, sum, max` 2.9 and 1.8;
  * four `sum` 3.1 and 2.2; `count, sum, min, max, avg` 5.2 and 2.5.
  * Runs of 1000 rows with equal keys: `count, sum` 1.5 and 2.7; three `sum` 2.6 and 2.8; four `sum` 3.1 and 2.9;
  * `count, sum, min, max, avg` 5.2 and 3.5.
  * Two functions are not slower when compiled while the runs are shorter than 8 rows on average, three functions
  * while the runs are shorter than 64 rows, and four functions on any runs.
  */
bool compiledFunctionsAreFasterThanLookupTables8(size_t num_compiled_functions, const UInt8 * key, size_t row_begin, size_t row_end)
{
    /// One function in a lookup table has no states of the rows to find.
    if (num_compiled_functions < 2)
        return false;

    if (num_compiled_functions >= 4)
        return true;

    const size_t max_average_run_length = num_compiled_functions == 2 ? 8 : 64;

    /// The length of the runs is estimated on a sample, 256 rows out of every 4096: the estimation must cost nothing
    /// next to the aggregation. The pieces of the sample are few and long, because every piece is a jump in the memory
    /// that is otherwise read sequentially.
    static constexpr size_t vector_size = 64;
    static constexpr size_t piece = 256;
    static constexpr size_t step = 4096;
    using Vector = UInt8VectorType<vector_size>;

    size_t num_sampled_rows = 0;
    size_t num_changes = 0;
    for (size_t piece_begin = row_begin + 1; piece_begin + piece <= row_end; piece_begin += step)
    {
        for (size_t i = piece_begin; i < piece_begin + piece; i += vector_size)
        {
            Vector current;
            Vector previous;
            SIMD::load(current, key + i);
            SIMD::load(previous, key + i - 1);
            num_changes += __builtin_reduce_add(__builtin_convertvector(SIMD::notEqual(current, previous), Vector));
        }
        num_sampled_rows += piece;
    }

    /// A block that is shorter than a piece of the sample is not worth the temporary tables of states.
    if (!num_sampled_rows)
        return true;

    return num_sampled_rows < (num_changes + 1) * max_average_run_length;
}

}
#endif

template <bool prefetch, bool top_k, typename Method, typename State>
requires MapAggregationState<State>
void NO_INLINE Aggregator::executeImplBatch(
    Method & method,
    State & state,
    const ColumnRawPtrs & key_columns,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    AggregateFunctionInstruction * aggregate_instructions,
    bool no_more_keys,
    bool all_keys_are_const,
    bool use_compiled_functions,
    AggregateDataPtr overflow_row,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    using KeyHolder = decltype(state.getKeyHolder(0, std::declval<Arena &>()));

    /// Optimization for special case when there are no aggregate functions.
    if (params.aggregates_size == 0)
    {
        if (no_more_keys)
            return;

        /// A method with a key-only twin has aggregate functions: without them the constructor chose the twin.
        if constexpr (AggregationMethodWithKeyOnlyTwin<Method>)
        {
            throwMethodWithKeyOnlyTwinHasNoAggregates();
        }
        else
        {
            executeImplBatchNoAggregates<prefetch, top_k>(
                method, state, key_columns, aggregates_pool, row_begin, row_end, all_keys_are_const, distinct_key_counter);
            return;
        }
    }

    /// Optimization for special case when aggregating by 8bit key.
    if constexpr (!top_k)
    {
        if (!no_more_keys)
        {
            if constexpr (std::is_same_v<Method, typename decltype(AggregatedDataVariants::key8)::element_type>)
            {
                if (!all_keys_are_const)
                {
                    if (is_simple_count)
                    {
                        const auto * key = state.getKeyData();
                        UInt64 * map = reinterpret_cast<UInt64 *>(method.data.data());
                        for (size_t i = row_begin; i < row_end; ++i)
                            ++map[key[i]];
                        return;
                    }

                    /// We use another method if there are aggregate functions with -Array combinator.
                    bool has_arrays = false;
                    for (AggregateFunctionInstruction * inst = aggregate_instructions; inst->that; ++inst)
                    {
                        if (inst->offsets)
                        {
                            has_arrays = true;
                            break;
                        }
                    }

                    bool use_lookup_tables = !has_arrays && !hasSparseArguments(aggregate_instructions);

#if USE_EMBEDDED_COMPILER
                    /// The functions that add to the lookup tables are not compiled, so the code below never calls
                    /// the compiled ones. The block goes the common way if they are faster.
                    if (use_lookup_tables && use_compiled_functions
                        && compiledFunctionsAreFasterThanLookupTables8(
                            compiled_aggregate_functions_holder->compiled_aggregate_functions.functions_count,
                            state.getKeyData(), row_begin, row_end))
                        use_lookup_tables = false;
#endif

                    if (use_lookup_tables)
                    {
                        /// The hash table is a lookup table of the pointers to the states.
                        AggregateDataPtr * map = reinterpret_cast<AggregateDataPtr *>(method.data.data());
                        const UInt8 * key = state.getKeyData();

                        auto create_states = [&](AggregateDataPtr & aggregate_data)
                        {
                            AggregateDataPtr place
                                = aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
                            createAggregateStates(place);
                            aggregate_data = place;
                        };

                        /// A few functions with small states (`sum`, `count`, ...) add the rows to temporary tables of states,
                        /// see `IAggregateFunctionDataHelperWithLookupTable8`. The other functions get the states of the rows,
                        /// as with the other types of keys. These states are found once for all such functions.
                        PODArray<AggregateDataPtr> places;
                        bool places_are_found = false;

                        for (AggregateFunctionInstruction * inst = aggregate_instructions; inst->that; ++inst)
                        {
                            if (inst->batch_that->hasAddBatchLookupTable8())
                            {
                                inst->batch_that->addBatchLookupTable8(
                                    row_begin, row_end, map, inst->state_offset, create_states, key, inst->batch_arguments, aggregates_pool);
                                continue;
                            }

                            if (!places_are_found)
                            {
                                places.resize(row_end);

                                /// If all rows of the block have the same key (the data is sorted by the key),
                                /// there is one state for all of them, and nothing to look up.
                                /// The comparison of the keys with themselves, shifted by one row, stops at the first other key.
                                const size_t num_rows = row_end - row_begin;
                                if (num_rows > 1 && 0 == memcmp(key + row_begin, key + row_begin + 1, num_rows - 1))
                                {
                                    AggregateDataPtr & place = map[key[row_begin]];
                                    if (!place)
                                        create_states(place);
                                    std::fill(places.begin() + row_begin, places.end(), place);
                                }
                                else
                                {
                                    for (size_t i = row_begin; i < row_end; ++i)
                                    {
                                        AggregateDataPtr & place = map[key[i]];
                                        if (unlikely(!place))
                                            create_states(place);
                                        places[i] = place;
                                    }
                                }
                                places_are_found = true;
                            }

                            addBatch(row_begin, row_end, inst, places.data(), aggregates_pool, /* all_places_are_non_null= */ true);
                        }
                        return;
                    }
                }
            }
        }
    }

    if (is_simple_count)
    {
        /// Under the top-K heap the packed `LowCardinality` keys keep the count state (see the constructor).
        if constexpr (top_k && LowCardinalityAggregationMethod<Method> && !Method::low_cardinality_optimization)
        {
            throwLowCardinalityMethodCountsInCellsUnderTopK();
        }
        else
        {
            executeImplBatchSimpleCount<prefetch, top_k>(
                method, state, key_columns, aggregates_pool, row_begin, row_end, no_more_keys, all_keys_are_const, overflow_row,
                distinct_key_counter);
            return;
        }
    }

    /// During processing of row #i we will prefetch HashTable cell for row #(i + prefetch_look_ahead).
    /// After the paths above, which have their own: its `Stopwatch` reads the clock, once per batch.
    PrefetchingHelper prefetching;
    size_t prefetch_look_ahead = PrefetchingHelper::getInitialLookAheadValue();

    /// NOTE: only row_end-row_start is required, but:
    /// - this affects only optimize_aggregation_in_order,
    /// - this is just a pointer, so it should not be significant,
    /// - and plus this will require other changes in the interface.
    size_t places_size = all_keys_are_const ? 1 : row_end;
    AllocatorWithMemoryTracking<AggregateDataPtr> allocator;
    auto places_deleter = [&allocator, &places_size](auto * ptr)
    {
        if (ptr) [[likely]]
            allocator.deallocate(ptr, places_size);
    };
    std::unique_ptr<AggregateDataPtr[], decltype(places_deleter)> places(allocator.allocate(places_size), places_deleter);

    size_t key_start = 0;
    size_t key_end = 0;
    /// If all keys are const, key columns contain only 1 row.
    if (all_keys_are_const)
    {
        key_start = 0;
        key_end = 1;
    }
    else
    {
        key_start = row_begin;
        key_end = row_end;
    }

    state.resetCache();

    TopKRowFilter<top_k, decltype(method.top_k_heap)> top_k_rows(method.top_k_heap);
    const DistinctKeyCounterFeed<typename Method::Data, State> distinct_key_feed{
        distinct_key_counter, method.data, state, *aggregates_pool};
    [[maybe_unused]] std::vector<DestroyedState> destroyed_states;
    /// Assign at the branch tails so `no_more_keys` is not live across either loop.
    bool all_places_are_non_null = false;

    /// For all rows.
    if (!no_more_keys)
    {
        top_k_rows.startBatch(key_columns, key_start, key_end);

        static constexpr bool prefetch_cells = prefetch && HasPrefetchMemberFunc<decltype(method.data), KeyHolder>;
        ColumnsHashing::LookAheadKeysFor<prefetch_cells, KeyHolder> look_ahead_keys(key_start);
        /// A found key starts a run of lookups in `findRunOfKnownKeys`: only for a single-level table that
        /// fits in the cache (checked for each block below), without prefetching or top-K, and for a state
        /// that uses `HashMethodBase::emplaceKey`, which `findKnownKey` repeats. The states with an
        /// `emplaceKey` of their own are the `LowCardinality` one, which `low_cardinality_optimization`
        /// excludes, and the serialized and hashed ones, which `has_cheap_key_holder` excludes. The typed state
        /// of the dictionary index method is not a `HashMethodBase` and has no `findKnownKey`.
        static constexpr bool may_look_up_known_keys = !prefetch && !top_k && State::has_cheap_key_holder
            && !Method::low_cardinality_optimization && !requires { Method::Data::NUM_BUCKETS; }
            && requires(State & s, typename Method::Data & d, Arena & a) { s.findKnownKey(d, size_t{}, a); };
        [[maybe_unused]] size_t known_keys_from = key_end;
        [[maybe_unused]] size_t known_keys_gap = 0;
        if constexpr (may_look_up_known_keys)
        {
            if (bytesForPrefetch(method.data) <= minBytesForPrefetch<typename Method::Data, State::has_mapped>(min_bytes_for_prefetch))
                known_keys_from = key_start;
        }

        for (size_t i = key_start; i < key_end; ++i)
        {
            AggregateDataPtr aggregate_data = nullptr;

            if constexpr (prefetch_cells)
            {
                if (i == key_start + PrefetchingHelper::iterationsToMeasure())
                    prefetch_look_ahead = prefetching.calcPrefetchLookAhead();

                /// Bound by `key_end` (not `row_end`): when all keys are const the key
                /// columns hold 1 row, so the look-ahead must not cross that row.
                look_ahead_keys.prefetch(state, method.data, i, prefetch_look_ahead, key_end, *aggregates_pool);
            }

            if (top_k_rows.skip(i))
            {
                places[i] = nullptr;
                continue;
            }

            auto emplace_result = look_ahead_keys.emplaceKey(state, method.data, i, *aggregates_pool);
            top_k_rows.admit(state, i, emplace_result);

            /// If a new key is inserted, initialize the states of the aggregate functions, and possibly something related to the key.
            if (emplace_result.isInserted())
            {
                /// exception-safety - if you can not allocate memory or create states, then destructors will not be called.
                emplace_result.setMapped(nullptr);

                if constexpr (top_k)
                {
                    auto & free_states = method.top_k_heap.free_states;
                    if (!free_states.empty())
                    {
                        aggregate_data = free_states.back();
                        free_states.pop_back();
                    }
                }

                if (!aggregate_data)
                    aggregate_data = aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);

                createAggregateStates(aggregate_data, use_compiled_functions);
                emplace_result.setMapped(aggregate_data);
                if (distinct_key_feed.counter) [[unlikely]]
                    distinct_key_feed.addRow(i);
            }
            else
            {
                aggregate_data = emplace_result.getMapped();

                if constexpr (may_look_up_known_keys)
                {
                    if (i >= known_keys_from)
                    {
                        places[i] = aggregate_data;
                        const size_t run_end = findRunOfKnownKeys(method.data, state, places.get(), i + 1, key_end, *aggregates_pool);
                        /// A short run does not pay for the failed lookup of the new key after it, which
                        /// `emplaceKey` repeats, so after a run of at most 8 rows the next 1, 3, ..., 63 rows
                        /// skip the run lookup: measurements showed that this keeps keys that repeat on two
                        /// rows at the cost of the loop without runs.
                        if (run_end - i <= 8)
                        {
                            known_keys_gap = std::min<size_t>(2 * known_keys_gap + 1, 63);
                            known_keys_from = run_end + known_keys_gap;
                        }
                        else
                            known_keys_gap = 0;
                        i = run_end - 1;
                        continue;
                    }
                }
            }

            if (top_k_rows.needsTrim())
            {
                trimHeapAndPruneHashTable(method, &destroyed_states, i);
                state.resetCache();
            }

            chassert(aggregate_data != nullptr);
            places[i] = aggregate_data;
        }

        if constexpr (top_k)
        {
            if (!destroyed_states.empty())
            {
                std::unordered_map<AggregateDataPtr, size_t> destroyed_before;
                destroyed_before.reserve(destroyed_states.size());
                for (const auto & destroyed : destroyed_states)
                {
                    auto & bound = destroyed_before[destroyed.slot];
                    bound = std::max(bound, destroyed.row + 1);
                }

                for (size_t j = key_start; j < key_end; ++j)
                {
                    if (!places[j])
                        continue;
                    auto it = destroyed_before.find(places[j]);
                    if (it != destroyed_before.end() && j < it->second)
                        places[j] = nullptr;
                }
            }
        }

        all_places_are_non_null = !top_k;
    }
    else
    {
        /// See the comment in `Set::executeImplCase`: without this the hash table fields are reloaded on every row.
        __builtin_assume_dereferenceable(&method.data, sizeof(method.data));
        __builtin_assume_dereferenceable(&state, sizeof(state));
        for (size_t i = key_start; i < key_end; ++i)
        {
            AggregateDataPtr aggregate_data = nullptr;
            /// Add only if the key already exists.
            auto find_result = state.findKey(method.data, i, *aggregates_pool);
            if (find_result.isFound())
                aggregate_data = find_result.getMapped();
            else
                aggregate_data = overflow_row;
            places[i] = aggregate_data;
        }

        all_places_are_non_null = false;
    }

    top_k_rows.finish(key_end - key_start);

    const bool has_only_one_value = top_k ? false : state.hasOnlyOneValueSinceLastReset();
    const bool use_jit = use_compiled_functions && !top_k;
    /// A constant key has no state when the top-K filter skips it, or when it is new after max_rows_to_group_by
    /// with no overflow row: then the block is not aggregated.
    const bool skip_aggregation = all_keys_are_const && places[key_start] == nullptr;

    if (!skip_aggregation)
        executeAggregateInstructions(
            aggregates_pool,
            row_begin,
            row_end,
            aggregate_instructions,
            places.get(),
            key_start,
            has_only_one_value,
            all_keys_are_const,
            all_places_are_non_null,
            use_jit);
}

void Aggregator::executeImplByGroups(
    AggregatedDataVariants & result,
    const ReplicatedRowsGroups & groups,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
#define M(NAME, IS_TWO_LEVEL) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
        executeImplByGroups(*result.NAME, result.aggregates_pool, groups, key_columns, aggregate_instructions, distinct_key_counter);

    if (false) {} // NOLINT
    APPLY_FOR_AGGREGATED_VARIANTS(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");
}

void NO_INLINE Aggregator::throwMethodTakesNoKeyGroups()
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "An aggregation method without a kernel for the groups of rows of replicated keys got such groups");
}

bool Aggregator::looksKeysUpByGroups(AggregatedDataVariants::Type type)
{
    switch (type)
    {
#define M(NAME, IS_TWO_LEVEL) \
        case AggregatedDataVariants::Type::NAME: \
            return AggregationMethodOfKeyGroups<decltype(AggregatedDataVariants::NAME)::element_type>;
        APPLY_FOR_AGGREGATED_VARIANTS(M)
#undef M
        default:
            return false;
    }
}

template <typename Method>
void NO_INLINE Aggregator::executeImplByGroups(
    Method & method,
    Arena * aggregates_pool,
    const ReplicatedRowsGroups & groups,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    /// The dispatch over the variants compiles this for every method, and only the methods that take the groups get
    /// the loops (see `looksKeysUpByGroups`).
    if constexpr (!AggregationMethodOfKeyGroups<Method>)
    {
        throwMethodTakesNoKeyGroups();
    }
    else
    {
        using State = typename Method::StateNoCache;
        const size_t num_groups = groups.num_groups;
        const size_t num_rows = groups.group_of_row.size();
        const UInt32 * group_of_row = groups.group_of_row.data();

        State state(key_columns, key_sizes, aggregation_state_cache, ColumnsHashing::RowRange{0, num_groups});
        state.resetCache();
        const DistinctKeyCounterFeed<typename Method::Data, State> distinct_key_feed{
            distinct_key_counter, method.data, state, *aggregates_pool};

        /// A lone `count` keeps its state in the cell of the key, which gets the rows of the group at once. The
        /// states of other aggregate functions are found for the groups here, and get the rows of the block below.
        /// Both go through one loop over the groups, so that the lookup is compiled once for the method.
        const bool counts_rows = is_simple_count;
        const bool use_compiled_functions = !counts_rows
#if USE_EMBEDDED_COMPILER
            && compiled_aggregate_functions_holder && !hasSparseArguments(aggregate_instructions);
#else
            && false;
#endif

        PaddedPODArray<UInt64> counts;
        PODArray<AggregateDataPtr> places_of_groups;
        if (counts_rows)
        {
            counts.resize_fill(num_groups, 0);
            for (size_t i = 0; i < num_rows; ++i)
                ++counts[group_of_row[i]];
        }
        else
            places_of_groups.resize(num_groups);

        for (size_t group = 0; group < num_groups; ++group)
        {
            auto emplace_result = state.emplaceKey(method.data, group, *aggregates_pool);
            const bool inserted = emplace_result.isInserted();
            if (counts_rows)
            {
                if (inserted)
                    getInlineCountState(emplace_result.getMapped()) = counts[group];
                else
                    getInlineCountState(emplace_result.getMapped()) += counts[group];
            }
            else
            {
                if (inserted)
                {
                    /// exception-safety - if you can not allocate memory or create states, then destructors will not be called.
                    emplace_result.setMapped(nullptr);
                    AggregateDataPtr aggregate_data = aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
                    createAggregateStates(aggregate_data, use_compiled_functions);
                    emplace_result.setMapped(aggregate_data);
                }
                places_of_groups[group] = emplace_result.getMapped();
            }
            if (inserted && distinct_key_feed.counter) [[unlikely]]
                distinct_key_feed.addRow(group);
        }

        if (counts_rows)
            return;

        PODArray<AggregateDataPtr> places(num_rows);
        for (size_t i = 0; i < num_rows; ++i)
            places[i] = places_of_groups[group_of_row[i]];

        executeAggregateInstructions(
            aggregates_pool,
            0,
            num_rows,
            aggregate_instructions,
            places.data(),
            0,
            /*has_only_one_value_since_last_reset=*/ num_groups == 1,
            /*all_keys_are_const=*/ false,
            /*all_places_are_non_null=*/ true,
            use_compiled_functions);
    }
}

void Aggregator::executeAggregateInstructions(
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    const AggregateFunctionInstruction * aggregate_instructions,
    AggregateDataPtr * places,
    size_t key_start,
    bool has_only_one_value_since_last_reset,
    bool all_keys_are_const,
    bool all_places_are_non_null,
    bool use_compiled_functions [[maybe_unused]]) const
{
#if USE_EMBEDDED_COMPILER
    if (use_compiled_functions)
    {
        std::vector<ColumnData> columns_data;
        bool can_optimize_equal_keys_ranges = true;

        for (size_t i = 0; i < aggregate_functions.size(); ++i)
        {
            if (!is_aggregate_function_compiled[i])
                continue;

            const AggregateFunctionInstruction * inst = aggregate_instructions + i;
            size_t arguments_size = inst->that->getArgumentTypes().size(); // NOLINT
            can_optimize_equal_keys_ranges &= inst->can_optimize_equal_keys_ranges;

            for (size_t argument_index = 0; argument_index < arguments_size; ++argument_index)
                columns_data.emplace_back(getColumnData(inst->batch_arguments[argument_index]));
        }

        if (all_keys_are_const || (can_optimize_equal_keys_ranges && has_only_one_value_since_last_reset))
        {
            ProfileEvents::increment(ProfileEvents::AggregationOptimizedEqualRangesOfKeys);
            auto add_into_aggregate_states_function_single_place = compiled_aggregate_functions_holder->compiled_aggregate_functions.add_into_aggregate_states_function_single_place;
            callJITFunction(add_into_aggregate_states_function_single_place, row_begin, row_end, columns_data.data(), places[key_start]);
        }
        else
        {
            auto add_into_aggregate_states_function = compiled_aggregate_functions_holder->compiled_aggregate_functions.add_into_aggregate_states_function;
            callJITFunction(add_into_aggregate_states_function, row_begin, row_end, columns_data.data(), places);
        }
    }
#endif

    /// Add values to the aggregate functions.
    for (size_t i = 0; i < aggregate_functions.size(); ++i)
    {
#if USE_EMBEDDED_COMPILER
        if (use_compiled_functions && is_aggregate_function_compiled[i])
            continue;
#endif

        const AggregateFunctionInstruction * inst = aggregate_instructions + i;

        if (all_keys_are_const || (inst->can_optimize_equal_keys_ranges && has_only_one_value_since_last_reset))
        {
            ProfileEvents::increment(ProfileEvents::AggregationOptimizedEqualRangesOfKeys);
            addBatchSinglePlace(row_begin, row_end, inst, places[key_start] + inst->state_offset, aggregates_pool);
        }
        else
        {
            addBatch(row_begin, row_end, inst, places, aggregates_pool, all_places_are_non_null);
        }
    }

}


void NO_INLINE Aggregator::executeWithoutKeyImpl(
    AggregatedDataWithoutKey & res,
    size_t row_begin,
    size_t row_end,
    AggregateFunctionInstruction * aggregate_instructions,
    Arena * arena,
    bool use_compiled_functions [[maybe_unused]],
    const std::atomic<bool> * is_cancelled) const
{
    if (row_begin == row_end)
        return;

    if (is_simple_count)
    {
        getCountState(res) += row_end - row_begin;
        return;
    }

#if USE_EMBEDDED_COMPILER
    if (use_compiled_functions)
    {
        std::vector<ColumnData> columns_data;

        for (size_t i = 0; i < aggregate_functions.size(); ++i)
        {
            if (!is_aggregate_function_compiled[i])
                continue;

            AggregateFunctionInstruction * inst = aggregate_instructions + i;
            size_t arguments_size = inst->that->getArgumentTypes().size();
            /// A compiled function reads the data of its arguments by rows, so it cannot take a replicated column as it is.
            chassert(!inst->has_replicated_argument);

            for (size_t argument_index = 0; argument_index < arguments_size; ++argument_index)
            {
                columns_data.emplace_back(getColumnData(inst->batch_arguments[argument_index]));
            }
        }

        auto add_into_aggregate_states_function_single_place = compiled_aggregate_functions_holder->compiled_aggregate_functions.add_into_aggregate_states_function_single_place;
        callJITFunction(add_into_aggregate_states_function_single_place, row_begin, row_end, columns_data.data(), res);
    }
#endif

    /// Functions of the same `LowCardinality` or replicated argument share its used values.
    std::vector<std::pair<const IColumn *, ColumnPtr>> used_values;

    /// Adding values
    for (size_t i = 0; i < aggregate_functions.size(); ++i)
    {
        AggregateFunctionInstruction * inst = aggregate_instructions + i;
#if USE_EMBEDDED_COMPILER
        if (use_compiled_functions && is_aggregate_function_compiled[i])
            continue;
#endif
        if (inst->constant_argument_rows)
        {
            const size_t rows = aggregate_functions[i]->getRowSelection().ignoresRepeatedRows() ? 1 : row_end - row_begin;
            for (size_t added = 0; added < rows; added += inst->constant_argument_rows)
            {
                if (is_cancelled && is_cancelled->load(std::memory_order_seq_cst))
                    return;
                addBatchSinglePlace(0, std::min(inst->constant_argument_rows, rows - added), inst, res + inst->state_offset, arena);
            }
        }
        else if (inst->has_low_cardinality_argument || inst->has_replicated_argument)
        {
            const IColumn * argument = inst->batch_arguments[0];
            auto it = std::find_if(used_values.begin(), used_values.end(), [&](const auto & entry) { return entry.first == argument; });
            if (it == used_values.end())
            {
                ColumnPtr values;
                if (inst->has_low_cardinality_argument)
                    values = assert_cast<const ColumnLowCardinality &>(*argument).getMinimalDictionary(row_begin, row_end - row_begin);
                else
                {
                    /// The same representation as the conversion of the whole column to a full one would give.
                    values = recursiveRemoveLowCardinality(recursiveRemoveSparse(
                        assert_cast<const ColumnReplicated &>(*argument).getUsedValues(row_begin, row_end - row_begin)));
                    ProfileEvents::increment(ProfileEvents::ReplicatedColumnsRepeatedRowsSkipped, row_end - row_begin - values->size());
                }
                it = used_values.emplace(used_values.end(), argument, std::move(values));
            }

            /// The used values in the order of their first occurrence: the state is the same as after adding every row.
            const IColumn * values = it->second.get();
            inst->batch_that->addBatchSinglePlace(0, values->size(), res + inst->state_offset, &values, arena);
        }
        else
            addBatchSinglePlace(row_begin, row_end, inst, res + inst->state_offset, arena);
    }
}

void Aggregator::addBatch(
    size_t row_begin, size_t row_end,
    const AggregateFunctionInstruction * inst,
    AggregateDataPtr * places,
    Arena * arena,
    bool all_places_are_non_null)
{
    if (inst->offsets)
        inst->batch_that->addBatchArray(
            row_begin, row_end, places,
            inst->state_offset,
            inst->batch_arguments,
            inst->offsets,
            arena);
    else if (inst->has_sparse_arguments)
        inst->batch_that->addBatchSparse(
            row_begin, row_end, places,
            inst->state_offset,
            inst->batch_arguments,
            arena);
    else if (all_places_are_non_null)
        inst->batch_that->addBatchWithNonNullPlaces(
            row_begin, row_end, places,
            inst->state_offset,
            inst->batch_arguments,
            arena);
    else
        inst->batch_that->addBatch(
            row_begin, row_end, places,
            inst->state_offset,
            inst->batch_arguments,
            arena);
}


void Aggregator::addBatchSinglePlace(
    size_t row_begin, size_t row_end,
    const AggregateFunctionInstruction * inst,
    AggregateDataPtr place,
    Arena * arena)
{
    if (inst->offsets)
        inst->batch_that->addBatchSinglePlace(
            inst->offsets[static_cast<ssize_t>(row_begin) - 1],
            inst->offsets[static_cast<ssize_t>(row_end) - 1],
            place,
            inst->batch_arguments,
            arena);
    else if (inst->has_sparse_arguments)
        inst->batch_that->addBatchSparseSinglePlace(
            row_begin, row_end, place,
            inst->batch_arguments,
            arena);
    else
        inst->batch_that->addBatchSinglePlace(
            row_begin, row_end, place,
            inst->batch_arguments,
            arena);
}


void NO_INLINE Aggregator::executeOnIntervalWithoutKey(
    AggregatedDataVariants & data_variants, size_t row_begin, size_t row_end, AggregateFunctionInstruction * aggregate_instructions) const
{
    /// `data_variants` will destroy the states of aggregate functions in the destructor
    data_variants.aggregator = this;
    data_variants.init(AggregatedDataVariants::Type::without_key);

    AggregatedDataWithoutKey & res = data_variants.without_key;

    if (is_simple_count)
    {
        getCountState(res) += row_end - row_begin;
        return;
    }

    /// Adding values
    for (AggregateFunctionInstruction * inst = aggregate_instructions; inst->that; ++inst)
    {
        if (inst->offsets)
            inst->batch_that->addBatchSinglePlace(
                inst->offsets[static_cast<ssize_t>(row_begin) - 1],
                inst->offsets[static_cast<ssize_t>(row_end) - 1],
                res + inst->state_offset,
                inst->batch_arguments,
                data_variants.aggregates_pool);
        else
            inst->batch_that->addBatchSinglePlace(
                row_begin, row_end, res + inst->state_offset, inst->batch_arguments, data_variants.aggregates_pool);
    }
}

void NO_INLINE Aggregator::mergeOnIntervalWithoutKey(
    AggregatedDataVariants & data_variants,
    size_t row_begin,
    size_t row_end,
    const AggregateColumnsConstData & aggregate_columns_data,
    std::atomic<bool> & is_cancelled) const
{
    /// `data_variants` will destroy the states of aggregate functions in the destructor
    data_variants.aggregator = this;
    data_variants.init(AggregatedDataVariants::Type::without_key);

    mergeWithoutKeyStreamsImpl(data_variants, row_begin, row_end, aggregate_columns_data, is_cancelled);
}


namespace
{

/// Whether the arguments of the function are arrays whose elements are the arguments of its nested function
/// (see `buildAggregateFunctionInstruction`).
bool hasArrayCombinator(const IAggregateFunction & function)
{
    const auto * that = &function;
    while (const auto * func = typeid_cast<const AggregateFunctionState *>(that))
        that = func->getNestedFunction().get();
    return typeid_cast<const AggregateFunctionArray *>(that) != nullptr;
}

}

void Aggregator::prepareAggregateInstructions(
    const Columns & columns,
    AggregateColumns & aggregate_columns,
    Columns & materialized_columns,
    AggregateFunctionInstructions & aggregate_functions_instructions,
    NestedColumnsHolder & nested_columns_holder) const
{
    for (size_t i = 0; i < params.aggregates_size; ++i)
        aggregate_columns[i].resize(params.aggregates[i].argument_names.size());

    aggregate_functions_instructions.resize(params.aggregates_size + 1);
    aggregate_functions_instructions[params.aggregates_size].that = nullptr;

    for (size_t i = 0; i < params.aggregates_size; ++i)
    {
        bool allow_sparse_arguments = aggregate_columns[i].size() == 1;
        bool has_sparse_arguments = false;
        const bool allow_low_cardinality_argument
            = params.keys_size == 0 && aggregate_columns[i].size() == 1 && aggregate_functions[i]->getRowSelection().ignoresRepeatedRows();
        bool has_low_cardinality_argument = false;
        /// The values of an array are the arguments of a function with the `-Array` combinator, so the column has to be an array.
        const bool allow_replicated_argument = allow_low_cardinality_argument && !hasArrayCombinator(*aggregate_functions[i]);
        bool has_replicated_argument = false;

        size_t constant_argument_rows = 0;
        if (params.keys_size == 0 && !aggregate_columns[i].empty())
        {
            const size_t rows = columns.at(aggregates_positions[i][0])->size();
            bool all_constant = rows > 0;
            size_t row_bytes = 0;
            for (size_t j = 0; all_constant && j < aggregate_columns[i].size(); ++j)
            {
                const auto * column_const = typeid_cast<const ColumnConst *>(columns.at(aggregates_positions[i][j]).get());
                if (column_const)
                    row_bytes += recursiveRemoveLowCardinality(column_const->getDataColumnPtr())->byteSize();
                else
                    all_constant = false;
            }

            static constexpr size_t max_bytes_of_constant_copy = 1_MiB;
            if (all_constant)
                constant_argument_rows = aggregate_functions[i]->getRowSelection().ignoresRepeatedRows()
                    ? 1
                    : std::clamp(max_bytes_of_constant_copy / std::max<size_t>(row_bytes, 1), static_cast<size_t>(1), rows);
        }

        for (size_t j = 0; j < aggregate_columns[i].size(); ++j)
        {
            const auto pos = aggregates_positions[i][j];
            aggregate_columns[i][j] = columns.at(pos).get();

            ColumnPtr column = columns.at(pos);
            if (constant_argument_rows)
                column = column->cloneResized(constant_argument_rows);

            /// Only the converted columns have to be held here, the original ones are held by the caller.
            auto converted_column = column->convertToFullColumnIfConst();

            /// A function that ignores repeated values gets every used value of a replicated column once,
            /// instead of the rows (see `executeWithoutKeyImpl`). Finding the used values pays off only for the blocks
            /// that repeat their rows, as it is with the dictionary of a `LowCardinality` column below.
            if (allow_replicated_argument && converted_column->isReplicated()
                && assert_cast<const ColumnReplicated &>(*converted_column).hasManyRepeatedRows(0, converted_column->size()))
            {
                has_replicated_argument = true;
                if (converted_column.get() != aggregate_columns[i][j])
                {
                    materialized_columns.push_back(std::move(converted_column));
                    aggregate_columns[i][j] = materialized_columns.back().get();
                }
                continue;
            }

            converted_column = converted_column->convertToFullColumnIfReplicated();
            if (converted_column.get() != aggregate_columns[i][j])
            {
                materialized_columns.push_back(std::move(converted_column));
                aggregate_columns[i][j] = materialized_columns.back().get();
            }

            /// Sparse columns without defaults may be handled incorrectly.
            if (aggregate_columns[i][j]->isSparse()
                && aggregate_columns[i][j]->getNumberOfDefaultRows() == 0)
                allow_sparse_arguments = false;

            /// Keep the column sparse only when it is a top-level ColumnSparse: the sparse add()
            /// path (addBatchSparse) works on a literal ColumnSparse. A column that is dense at the
            /// top level but contains sparse subcolumns (e.g. a Tuple with a sparse element) takes
            /// the regular add() path, where a function may assume dense leaves, so it must be fully
            /// materialized. recursiveRemoveSparse() is a no-op when there is nothing sparse to strip.
            auto full_column = (allow_sparse_arguments && aggregate_columns[i][j]->isSparse())
                ? aggregate_columns[i][j]->getPtr()
                : recursiveRemoveSparse(aggregate_columns[i][j]->getPtr());

            /// Mapping the indexes pays off only for strings and for blocks that repeat their values.
            const auto * low_cardinality
                = allow_low_cardinality_argument ? typeid_cast<const ColumnLowCardinality *>(full_column.get()) : nullptr;
            const IColumn * dictionary_values = low_cardinality ? low_cardinality->getDictionary().getNestedNotNullableColumn().get() : nullptr;
            if (dictionary_values && (typeid_cast<const ColumnString *>(dictionary_values) || typeid_cast<const ColumnFixedString *>(dictionary_values))
                && low_cardinality->getDictionary().size() * 2 <= low_cardinality->size())
                has_low_cardinality_argument = true;
            else
                full_column = recursiveRemoveLowCardinality(full_column);

            if (full_column.get() != aggregate_columns[i][j])
            {
                materialized_columns.emplace_back(std::move(full_column));
                aggregate_columns[i][j] = materialized_columns.back().get();
            }

            if (aggregate_columns[i][j]->isSparse())
                has_sparse_arguments = true;
        }

        buildAggregateFunctionInstruction(i, has_sparse_arguments, aggregate_columns, aggregate_functions_instructions, nested_columns_holder);
        aggregate_functions_instructions[i].has_low_cardinality_argument = has_low_cardinality_argument;
        aggregate_functions_instructions[i].has_replicated_argument = has_replicated_argument;
        aggregate_functions_instructions[i].constant_argument_rows = constant_argument_rows;
    }
}

void Aggregator::buildAggregateFunctionInstruction(
    size_t i,
    bool has_sparse_arguments,
    AggregateColumns & aggregate_columns,
    AggregateFunctionInstructions & aggregate_functions_instructions,
    NestedColumnsHolder & nested_columns_holder) const
{
    aggregate_functions_instructions[i].has_sparse_arguments = has_sparse_arguments;
    aggregate_functions_instructions[i].can_optimize_equal_keys_ranges = aggregate_functions[i]->canOptimizeEqualKeysRanges();
    aggregate_functions_instructions[i].arguments = aggregate_columns[i].data();
    aggregate_functions_instructions[i].state_offset = offsets_of_aggregate_states[i];

    const auto * that = aggregate_functions[i];
    /// Unnest consecutive trailing -State combinators
    while (const auto * func = typeid_cast<const AggregateFunctionState *>(that))
        that = func->getNestedFunction().get();
    aggregate_functions_instructions[i].that = that;

    if (const auto * func = typeid_cast<const AggregateFunctionArray *>(that))
    {
        /// Unnest consecutive -State combinators before -Array
        that = func->getNestedFunction().get();
        while (const auto * nested_func = typeid_cast<const AggregateFunctionState *>(that))
            that = nested_func->getNestedFunction().get();
        auto [nested_columns, offsets] = checkAndGetNestedArrayOffset(aggregate_columns[i].data(), that->getArgumentTypes().size());
        nested_columns_holder.push_back(std::move(nested_columns));
        aggregate_functions_instructions[i].batch_arguments = nested_columns_holder.back().data();
        aggregate_functions_instructions[i].offsets = offsets;
    }
    else
        aggregate_functions_instructions[i].batch_arguments = aggregate_columns[i].data();

    aggregate_functions_instructions[i].batch_that = that;
}

bool Aggregator::executeOnBlock(Columns columns,
    size_t row_begin, size_t row_end,
    AggregatedDataVariantsPtr & active_table,
    ColumnRawPtrs & key_columns,
    AggregateColumns & aggregate_columns,
    bool & no_more_keys,
    AdaptiveAggregationProducer * adaptive,
    const std::atomic<bool> * is_cancelled) const
{
    /// A replacement pays off only if another block arrives. A spill between blocks may already
    /// have emptied the table and put the producer back into its learning phase.
    if (adaptive && adaptive->relearningPending())
        startNewAdaptiveTable(active_table, *adaptive);

    return executeOnBlock(
        std::move(columns),
        row_begin,
        row_end,
        *active_table,
        key_columns,
        aggregate_columns,
        no_more_keys,
        adaptive,
        /*is_dictionary_shard=*/false,
        is_cancelled);
}

bool Aggregator::executeOnBlock(Columns columns,
    size_t row_begin, size_t row_end,
    AggregatedDataVariants & result,
    ColumnRawPtrs & key_columns,
    AggregateColumns & aggregate_columns,
    bool & no_more_keys,
    AdaptiveAggregationProducer * adaptive,
    bool is_dictionary_shard,
    const std::atomic<bool> * is_cancelled) const
{
    std::optional<MemoryTrackerSwitcher> memory_tracker_switcher;
    MemoryTracker * aggregator_tracker = switchToOwnTracker(result, memory_tracker_switcher);

    /// The block's materialized columns and the staged records of an adaptive producer are not part of this table: the
    /// table's tracker measures what writing the table releases, so they live under the aggregator's tracker instead.
    /// Only an adaptive producer reads the table's tracker on its own. The other decisions read the aggregator's
    /// tracker, which adds up the table's, so without an adaptive producer the scope stays closed and spares every block
    /// two tracker switches, which a stream of small blocks feels. A thread reports its allocations to its tracker in
    /// batches, and the switch holds the unreported ones back until the scope ends. The scope before the decisions on
    /// the table reports them to the table's tracker first: the write of a learning or thawed table reads the table's
    /// tracked memory, and the freeze takes it as the base of its growth (see `adaptiveTableWorthSpilling` and
    /// `freezeAdaptive`).
    const auto aggregator_scope = [&](std::optional<MemoryTrackerSwitcher> & scope, bool reports_table_memory)
    {
        if (aggregator_tracker && adaptive)
        {
            if (reports_table_memory)
                CurrentThread::flushUntrackedMemory();
            scope.emplace(aggregator_tracker);
        }
    };

    /// `result` will destroy the states of aggregate functions in the destructor
    result.aggregator = this;

    /// A zero-row keyed range cannot affect the aggregate state. Defer method selection and dictionary binding
    /// until rows arrive, so an empty `ARRAY JOIN` window cannot lock the producer into a fallback method.
    if (params.keys_size != 0 && row_begin == row_end)
        return true;

    /// Chooses the method of the table for the first rows. A single `LowCardinality` key may be aggregated by the
    /// indexes of its dictionary, which depends on the materialized key column, so the choice waits for it then.
    /// Otherwise the method is chosen before the keys are materialized, because the lookup of the keys of the groups
    /// of rows of replicated keys depends on it (see `looksKeysUpByGroups`): without it, the first block of every
    /// producer would materialize every row of the replicated keys.
    const auto init_method = [&]
    {
        auto initial_method = method_chosen;
        if (canUseSingleLowCardinalityDictionary(initial_method) && key_columns.size() == 1)
        {
            const auto * low_cardinality_column = typeid_cast<const ColumnLowCardinality *>(key_columns[0]);
            /// A dictionary shard was selected for this dictionary by `getSingleLowCardinalityDictionaryForBlock`.
            if (low_cardinality_column && canAggregateByDictionaryIndex(*low_cardinality_column)
                && (is_dictionary_shard || !shouldAggregateDictionaryByValue(*low_cardinality_column)))
            {
                /// Dictionary indexes are local to one verified `MergeTree` part: keep this producer
                /// on the baseline path, without staged adaptive records keyed by index.
                initial_method = AggregatedDataVariants::Type::low_cardinality_single_dictionary;
                if (adaptive)
                {
                    if (!adaptive->isBaseline())
                        adaptive->standDown();
                    /// The distinct key counter takes the hashes of the keys of the table, which are dictionary
                    /// indexes here: the same value has different indexes in different dictionaries, so it would
                    /// count more keys than there are. The exact checks of the table and of the merge apply instead.
                    adaptive->distinct_key_counter.reset();
                }
            }
        }

        initDataVariantsWithSizeHint(
            result,
            initial_method,
            params,
            /*may_freeze=*/adaptive && !adaptive->isBaseline(),
            /*use_hash_table_size_hint=*/!is_dictionary_shard);
        result.keys_size = params.keys_size;
        result.key_sizes = key_sizes;
        LOG_TRACE(log, "Aggregation method: {}", result.getMethodName());
    };
    if (result.empty() && !(params.keys_size == 1 && canUseSingleLowCardinalityDictionary(method_chosen)))
        init_method();

    /** Constant columns are not supported directly during aggregation.
      * To make them work anyway, we materialize them.
      */
    Columns materialized_columns;
    NestedColumnsHolder nested_columns_holder;
    AggregateFunctionInstructions aggregate_functions_instructions;
    /// The columns of the block as they came, if they are replaced in `columns` (see below).
    Columns block_columns;
    /// The groups of the rows of replicated keys, if the keys of the groups are looked up instead of the keys of the rows
    /// (see below).
    std::optional<ReplicatedRowsGroups> key_groups;

    /// The block's materialized key and argument columns are temporaries of this call, created and released in
    /// `aggregator_scope`: the guard releases them there, because a release is charged to the tracker current at the
    /// time.
    SCOPE_EXIT({
        std::optional<MemoryTrackerSwitcher> scope;
        aggregator_scope(scope, /*reports_table_memory=*/false);
        Columns().swap(materialized_columns);
        NestedColumnsHolder().swap(nested_columns_holder);
        AggregateFunctionInstructions().swap(aggregate_functions_instructions);
        key_groups.reset();
        /// The columns that replaced those of the block are temporaries of this call too,
        /// while the columns of the block are released by the caller, as they were.
        if (!block_columns.empty())
        {
            columns.swap(block_columns);
            Columns().swap(block_columns);
        }
    });
    std::optional<MemoryTrackerSwitcher> block_columns_scope;
    aggregator_scope(block_columns_scope, /*reports_table_memory=*/false);

    /// The rows that refer to the same rows of the nested columns of replicated keys have equal keys, and it is
    /// known before the keys are materialized, hashed and compared. Without aggregate functions only the first
    /// of such rows matters, so the others are dropped here, whatever way the aggregation goes then.
    /// With aggregate functions the key of such rows is looked up once, by a method that has a kernel for it (see
    /// `looksKeysUpByGroups`), while the table takes new keys: in the ordinary way of the aggregation, or, for a lone
    /// `count`, by a frozen adaptive one, whose records count rows. With other aggregate functions a frozen adaptive
    /// aggregation stages a record with the arguments of every row of a key that its table does not hold, and the
    /// top-K one ranks every row.
    const bool frozen_stages_rows = adaptive && adaptive->isFrozen() && !is_simple_count;
    if (params.keys_size != 0 && row_begin == 0 && row_end == columns.at(keys_positions[0])->size()
        && (params.aggregates_size == 0
            || (!params.top_k && !frozen_stages_rows && !no_more_keys && looksKeysUpByGroups(result.type))))
    {
        auto groups = groupRowsOfReplicatedColumns(columns, row_end, keys_positions);
        if (groups && groups->num_groups != row_end)
        {
            if (params.aggregates_size == 0)
            {
                block_columns = columns;
                row_end = filterRowsOfGroups(columns, *groups, 1);
            }
            else
                key_groups = std::move(groups);
        }
    }

    bool all_keys_are_const = false;
    /// A single key row stands for the whole block, so an empty block would get a group out of nothing.
    if (params.optimize_group_by_constant_keys && row_begin != row_end)
    {
        all_keys_are_const = true;
        for (size_t i = 0; i < params.keys_size; ++i)
            all_keys_are_const &= isColumnConst(*columns.at(keys_positions[i]));
    }

    /// The plan's `top_k` flag stays set after the heap has frozen, and `executeImpl` may freeze
    /// the heap at the start of this block. `topKHeapInactive` is true only when `executeImpl`
    /// certainly will not rank the block: it errs towards "active" when the shared-boundary
    /// exchange in `executeImpl` may still restart the profitability window and keep the heap
    /// running, so an active heap never sees key columns in a representation it cannot rank.
    const bool top_k_active = params.top_k && !result.topKHeapInactive();

    /// Remember the columns we will work with
    for (size_t i = 0; i < params.keys_size; ++i)
    {
        if (all_keys_are_const)
        {
            key_columns[i] = assert_cast<const ColumnConst &>(*columns.at(keys_positions[i])).getDataColumnPtr().get();
        }
        else if (key_groups)
        {
            /// The keys of the groups of rows, one row per group.
            materialized_columns.push_back(
                removeSpecialRepresentations(getKeyOfGroups(columns.at(keys_positions[i]), *key_groups))->convertToFullColumnIfConst());
            key_columns[i] = materialized_columns.back().get();
        }
        else
        {
            materialized_columns.push_back(removeSpecialRepresentations(columns.at(keys_positions[i]))->convertToFullColumnIfConst());
            key_columns[i] = materialized_columns.back().get();
        }
    }

    /// The table's own allocations belong to the table's tracker, not to the aggregator's scope of
    /// the block's temporaries.
    block_columns_scope.reset();

    if (result.empty())
        init_method();

    if (result.isSingleLowCardinalityDictionary() && !bindSingleLowCardinalityDictionary(result, key_columns))
    {
        if (is_dictionary_shard)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Shared LowCardinality aggregation shard has a different dictionary");

        normalizeSingleLowCardinalityDictionary(result);
        LOG_TRACE(log, "Aggregation method normalized to: {}", result.getMethodName());
    }

    aggregator_scope(block_columns_scope, /*table_may_freeze=*/false);

    for (size_t i = 0; i < params.keys_size; ++i)
    {
        if (!result.isLowCardinality())
        {
            /// Serialized methods read key columns through `IColumn` virtuals, so a non-nullable
            /// `LowCardinality` key can be serialized from its dictionary without being copied into a full
            /// column first. The methods of fixed-width keys and one `String` take every `LowCardinality` key
            /// as it is, nullable or not, as in the merge: they read the string through its dictionary and
            /// materialize a fixed-width key themselves (see `HashMethodKeysAndPackedString`). For the
            /// serialized methods, `LowCardinality(Nullable)` keys need the materialized representation,
            /// which carries their null map, and so does an active top-K heap, whose ranked columns are built
            /// from the key columns.
            const bool keys_and_packed_string = AggregatedDataVariants::isKeysAndPackedString(result.type);
            const bool reads_low_cardinality_in_place = result.isSerialized() || keys_and_packed_string;
            if (reads_low_cardinality_in_place && !top_k_active)
            {
                const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(key_columns[i]);
                if (low_cardinality && (keys_and_packed_string || !low_cardinality->getDictionary().nestedColumnIsNullable()))
                    continue;
            }

            auto column_no_lc = recursiveRemoveLowCardinality(key_columns[i]->getPtr());
            if (column_no_lc.get() != key_columns[i])
            {
                materialized_columns.emplace_back(std::move(column_no_lc));
                key_columns[i] = materialized_columns.back().get();
            }
        }
    }

    /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
    replaceNegativeZeros(key_columns, materialized_columns);

    prepareAggregateInstructions(columns, aggregate_columns, materialized_columns, aggregate_functions_instructions, nested_columns_holder);
    block_columns_scope.reset();

    if ((params.overflow_row || result.type == AggregatedDataVariants::Type::without_key) && !result.without_key)
    {
        AggregateDataPtr place = result.aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
        createAggregateStates(place);
        result.without_key = place;
    }

    /// We select one of the aggregation methods and call it.

    /// For the case when there are no keys (all aggregate into one row).
    if (result.type == AggregatedDataVariants::Type::without_key)
    {
        /// TODO: Enable compilation after investigation
        bool use_compiled_functions = false;
        executeWithoutKeyImpl(
            result.without_key,
            row_begin,
            row_end,
            aggregate_functions_instructions.data(),
            result.aggregates_pool,
            use_compiled_functions,
            is_cancelled);
    }
    else if (adaptive && adaptive->isFrozen())
    {
        /// The frozen adaptive path updates hits in the local table and stages misses as delayed records
        /// in the producer's partition buffers for the merge.
        std::optional<MemoryTrackerSwitcher> scope;
        aggregator_scope(scope, /*reports_table_memory=*/false);
        if (key_groups)
        {
            /// A lone `count` (see above): the key columns hold a row per group of rows.
            executeFrozenCountOfGroups(columns, *key_groups, result, key_columns, aggregate_functions_instructions.data(), *adaptive);
            ProfileEvents::increment(ProfileEvents::ReplicatedColumnsRepeatedRowsSkipped, row_end - key_groups->num_groups);
        }
        else
            executeFrozen(
                columns, row_begin, row_end, result, key_columns, aggregate_functions_instructions.data(), *adaptive, all_keys_are_const,
                aggregator_tracker ? result.memory_tracker.get() : nullptr);
    }
    else if (adaptive && adaptive->isLearning() && result.isConvertibleToTwoLevel() && !all_keys_are_const
             && !key_groups && result.sizeWithoutOverflowRow() + (row_end - row_begin) > params.adaptive_aggregator_freeze_threshold
             && adaptiveLearningSlices(*adaptive))
    {
        /// The learning adaptive path, taken when this block can push the table past the freeze
        /// threshold and the table still slices its blocks (see `adaptiveLearningSlices`): the
        /// same aggregation as below, but in slices, so the crossing is detected inside the
        /// block instead of overshooting by up to a block of new keys - everything above the
        /// threshold is state the frozen table would replicate on every worker. The
        /// slicer only reports the boundary; the transition is decided here. A const block
        /// stays on the baseline path: it adds at most one key, and the between-blocks check
        /// handles it. The admission gate rules out the dropping overflow modes and the
        /// overflow row, so `no_more_keys` can never become true, which is what entitles the
        /// slices to pass `no_more_keys = false` and no overflow destination. The groups of rows of replicated keys
        /// stay on the baseline path too: their key columns hold a row per group, not per row of the block.
        const size_t split = executeImplUntilAdaptiveFreeze(
            result, row_begin, row_end, key_columns, aggregate_functions_instructions.data(), adaptive->distinct_key_counter.get());
        if (split < row_end)
        {
            std::optional<MemoryTrackerSwitcher> scope;
            aggregator_scope(scope, /*reports_table_memory=*/true);

            /// Only the prefix of this block contributed to the density of the learning table.
            std::get<AdaptiveAggregationProducer::LearningState>(adaptive->phase).rows += split - row_begin;
            freezeAdaptive(result, *adaptive);
            executeFrozen(
                columns,
                split,
                row_end,
                result,
                key_columns,
                aggregate_functions_instructions.data(),
                *adaptive,
                /*all_keys_are_const=*/false,
                aggregator_tracker ? result.memory_tracker.get() : nullptr);
        }
    }
    else
    {
        /// This is where data is written that does not fit in `max_rows_to_group_by` with `group_by_overflow_mode = any`.
        AggregateDataPtr overflow_row_ptr = params.overflow_row ? result.without_key : nullptr;
        AdaptiveDistinctKeyCounter * distinct_key_counter = adaptive ? adaptive->distinct_key_counter.get() : nullptr;
        if (key_groups)
        {
            executeImplByGroups(result, *key_groups, key_columns, aggregate_functions_instructions.data(), distinct_key_counter);
            ProfileEvents::increment(ProfileEvents::ReplicatedColumnsRepeatedRowsSkipped, row_end - key_groups->num_groups);
        }
        else
            executeImpl(
                result, row_begin, row_end, key_columns, aggregate_functions_instructions.data(), no_more_keys, all_keys_are_const,
                overflow_row_ptr, distinct_key_counter);
    }

    size_t result_size = result.sizeWithoutOverflowRow();

    /// The check runs before the producer advances, so the block in which it thaws is checked too, and a
    /// producer over the limit throws before it writes its staged records to disk.
    if (adaptive && adaptive->distinct_key_counter)
        checkEstimatedGroupLimit(*adaptive->distinct_key_counter);
    Int64 current_memory_usage = getCurrentQueryMemoryUsage();
    const bool over_external_threshold = params.max_bytes_before_external_group_by
        && current_memory_usage > static_cast<Int64>(params.max_bytes_before_external_group_by);

    /// An adaptive producer advances its phase in place of the conversion below, until it is on the baseline path. Like
    /// the baseline, it checks the limits after the transition and before its table goes to disk.
    bool stays_adaptive = false;
    if (adaptive)
    {
        std::optional<MemoryTrackerSwitcher> scope;
        aggregator_scope(scope, /*reports_table_memory=*/!adaptive->isFrozen());
        stays_adaptive = advanceAdaptiveProducer(result, *adaptive, row_end - row_begin, over_external_threshold);
    }

    /// Here all the results in the sum are taken into account, from different threads.
    Int64 result_size_bytes = aggregator_tracker && params.use_aggregation_memory_tracker
        ? aggregator_tracker->get()
        : current_memory_usage - memory_usage_before_aggregation;

    /// The table of a producer that stays on the adaptive path does not convert: a learning table stays within its
    /// freeze bounds, a frozen one takes no new keys, and the producer indexes the cells of its table for the merges
    /// when it finishes.
    bool worth_convert_to_two_level = !stays_adaptive
        && params.reachesTwoLevelThreshold(result_size, static_cast<size_t>(std::max<Int64>(result_size_bytes, 0)));

    /** Converting to a two-level data structure.
      * It allows you to make, in the subsequent, an effective merge - either economical from memory or parallel.
      */
    if (result.isConvertibleToTwoLevel() && worth_convert_to_two_level)
        result.convertToTwoLevel();

    /// Checking the constraints.
    if (!checkLimits(result_size, no_more_keys))
        return false;

    /// Over the external-aggregation threshold the table of an adaptive producer is written to disk once the write
    /// frees enough memory, whatever the phase of the producer. It goes to the partitions of the staged records, so the
    /// merge stays the adaptive one.
    if (adaptive)
    {
        if (over_external_threshold && adaptiveTableWorthSpilling(result, *adaptive))
            spillAdaptiveTable(result, *adaptive, aggregator_tracker);
        return true;
    }

    bool reached_spill_floor = reachedSpillFloor(params.min_bytes_before_external_group_by, result);

    /** Flush data to disk if too much RAM is consumed.
      * Data can only be flushed to disk if a two-level aggregation structure is used.
      * With the kept-keys cutoff armed, the spill either abandons the cutoff (before the freeze)
      * or re-seeds the kept keys into the emptied table (after it); see
      * `spillAllowedUnderKeptKeysCutoff` and `reseedKeptKeysAfterSpill`.
      */
    if (over_external_threshold
        && result.isTwoLevel()
        && worth_convert_to_two_level
        && reached_spill_floor
        && spillAllowedUnderKeptKeysCutoff(no_more_keys, result))
    {
        writeToTemporaryFile(result, getTemporaryFileReserveSize(result.memoryUsage(), params.min_free_disk_space), /*capture_kept_keys_seed=*/keepsKeysAcrossSpills());
        reseedKeptKeysAfterSpill(result);
    }

    return true;
}

MemoryTracker * Aggregator::aggregatorTracker() const
{
    if (params.only_merge || !CurrentThread::getMemoryTracker())
        return nullptr;

    /// The aggregator tracker is inserted between the thread and query trackers and accounts for the
    /// aggregation state across all threads; the per-table tracker under it accounts for one table only.
    MemoryTracker * tracker = memory_tracker.get();
    if (!tracker || CurrentThread::getMemoryTracker()->getParent() != tracker->getParent())
        return nullptr;
    return tracker;
}

MemoryTracker * Aggregator::switchToOwnTracker(AggregatedDataVariants & result, std::optional<MemoryTrackerSwitcher> & switcher) const
{
    MemoryTracker * tracker = aggregatorTracker();
    if (!tracker)
        return nullptr;

    if (!result.memory_tracker || result.memory_tracker->getParent() != tracker)
        result.memory_tracker = std::make_unique<MemoryTracker>(tracker, VariableContext::Thread);
    switcher.emplace(result.memory_tracker.get());
    return tracker;
}

void Aggregator::writeToTemporaryFile(AggregatedDataVariants & data_variants, size_t max_temp_file_size, bool capture_kept_keys_seed) const
{
    if (!tmp_data)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot write to temporary file because temporary file is not initialized");

    Stopwatch watch;
    size_t rows = data_variants.size();
    const auto type_to_reinitialize = data_variants.type;

    /// A dictionary index is meaningful only together with its part's dictionary. Temporary
    /// files from different spills can use different dictionaries, so their bucket numbers
    /// must be calculated from the values that are actually written to the files.
    const bool had_dictionary_indexes = data_variants.isSingleLowCardinalityDictionary();
    if (had_dictionary_indexes)
    {
        normalizeSingleLowCardinalityDictionary(data_variants);
        if (data_variants.isConvertibleToTwoLevel() && !data_variants.isTwoLevel())
            data_variants.convertToTwoLevel();
    }

    auto & out_stream = [this, max_temp_file_size]() -> TemporaryBlockStreamHolder &
    {
        std::lock_guard lk(tmp_files_mutex);
        Block header;
        for (size_t i = 0; i < params.keys_size; ++i)
            header.insert({key_types[i]->createColumn(), key_types[i], params.keys[i]});
        for (size_t i = 0; i < params.aggregates_size; ++i)
            header.insert({aggregate_state_types[i]->createColumn(), aggregate_state_types[i], params.aggregates[i].column_name});
        return tmp_files.emplace_back(std::make_shared<const Block>(std::move(header)), tmp_data, max_temp_file_size);
    }();

    LOG_DEBUG(log, "Writing part of aggregation data into temporary file {}", out_stream.getHolder()->describeFilePath());

    /// Flush only two-level data and possibly overflow data.

#define M(NAME) \
    else if (data_variants.type == AggregatedDataVariants::Type::NAME) \
        writeToTemporaryFileImpl(data_variants, *data_variants.NAME, out_stream, capture_kept_keys_seed);

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M
    else if (had_dictionary_indexes)
        writeSingleLevelToTemporaryFileImpl(data_variants, out_stream);
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant");

    /// Continue with the method that aggregated this spill. In particular, an index-key method
    /// is normalized only for the file and remains available for the next input block.
    if (had_dictionary_indexes)
    {
        data_variants.resetAfterStateOwnershipTransfer();
        data_variants.init(type_to_reinitialize);
        data_variants.aggregates_pools = Arenas(1, std::make_shared<Arena>());
        data_variants.aggregates_pool = data_variants.aggregates_pools.back().get();
    }
    else
    {
        /// NOTE Instead of freeing up memory and creating new hash tables and arenas, you can re-use the old ones.
        data_variants.replaceWithEmpty();
    }
    if (params.overflow_row || data_variants.type == AggregatedDataVariants::Type::without_key)
    {
        AggregateDataPtr place = data_variants.aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
        createAggregateStates(place);
        data_variants.without_key = place;
    }

    auto stat = out_stream.finishWriting();

    double elapsed_seconds = watch.elapsedSeconds();
    double compressed_size = static_cast<double>(stat.compressed_size);
    double uncompressed_size = static_cast<double>(stat.uncompressed_size);
    LOG_DEBUG(log,
        "Written part in {:.3f} sec., {} rows, {} uncompressed, {} compressed,"
        " {:.3f} uncompressed bytes per row, {:.3f} compressed bytes per row, compression rate: {:.3f}"
        " ({:.3f} rows/sec., {}/sec. uncompressed, {}/sec. compressed)",
        elapsed_seconds,
        rows,
        ReadableSize(uncompressed_size),
        ReadableSize(compressed_size),
        rows ? static_cast<double>(uncompressed_size) / static_cast<double>(rows) : 0.0,
        rows ? static_cast<double>(compressed_size) / static_cast<double>(rows) : 0.0,
        static_cast<double>(uncompressed_size) / compressed_size,
        static_cast<double>(rows) / elapsed_seconds,
        ReadableSize(static_cast<double>(uncompressed_size) / elapsed_seconds),
        ReadableSize(static_cast<double>(compressed_size) / elapsed_seconds));
}

bool Aggregator::canSpill(const AggregatedDataVariants & variants) const
{
    return variants.isTwoLevel() || (variants.isConvertibleToTwoLevel() && !params.spill_keeps_single_level);
}

size_t Aggregator::spill(AggregatedDataVariants & data_variants, bool no_more_keys) const
{
    /// An emptied two-level table retains its buffers, but spilling it again cannot reclaim them.
    if (!data_variants.hasData())
        return 0;
    if (!canSpill(data_variants))
        return 0;
    if (!spillAllowedUnderKeptKeysCutoff(no_more_keys, data_variants))
        return 0;

    std::optional<MemoryTrackerSwitcher> memory_tracker_switcher;
    switchToOwnTracker(data_variants, memory_tracker_switcher);

    size_t before = data_variants.memoryUsage();
    if (!data_variants.isTwoLevel())
        data_variants.convertToTwoLevel();
    writeToTemporaryFile(data_variants, getTemporaryFileReserveSize(before, params.min_free_disk_space), /*capture_kept_keys_seed=*/keepsKeysAcrossSpills());
    reseedKeptKeysAfterSpill(data_variants);
    size_t after = data_variants.memoryUsage();
    return before > after ? before - after : 0;
}

namespace
{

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
        bool keep_sample)
        : columns(std::move(columns_))
        , shuffled_key_sizes(method.shuffleKeyColumns(columns.raw_key_columns, key_sizes))
        , key_sizes_ref(shuffled_key_sizes ? *shuffled_key_sizes : key_sizes)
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
        method.insertKeyIntoColumns(key, columns.raw_key_columns, key_sizes_ref);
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
            const auto * column = columns.raw_key_columns[raw];
            /// Aggregation by dictionary index inserts keys into a column that shares the source
            /// dictionary, and `byteSize` does not count a shared dictionary, so the column grows by
            /// the index alone. Price the referenced value as well: every group has a distinct key,
            /// so each value is charged once, the way a materialized column carries it.
            const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(column);
            if (low_cardinality && low_cardinality->isSharedDictionary())
            {
                const size_t last = low_cardinality->size() - 1;
                const auto & indexes = low_cardinality->getIndexes();
                row_bytes += indexes.byteSizeAt(last) + low_cardinality->getDictionary().byteSizeAt(indexes.getUInt(last));
                continue;
            }

            const size_t grown_to = column->byteSize();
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

}

std::optional<UInt64> Aggregator::getPeakMemoryUsage() const
{
    if (!memory_tracker)
        return std::nullopt;
    return std::max<Int64>(memory_tracker->getPeak(), 0);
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
Aggregator::AggregatedChunks Aggregator::convertOneBucketToChunks(
    AggregatedDataVariants & data_variants,
    Method & method,
    Arena * arena,
    bool final,
    Int32 bucket,
    UntruncatedAggregationKeys * untruncated_keys,
    size_t * merged_group_count,
    bool keep_table_buffer,
    std::optional<UInt64> top_k_threshold,
    size_t max_rows_per_chunk) const
{
    if (merged_group_count)
        *merged_group_count = method.data.impls[bucket].size();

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

    /// The threshold of the adaptive merge drops groups from a bucket of any size. Without it, a positive-sum rank is
    /// selected by its result (`result_bucket_top_k`).
    const size_t groups = method.data.impls[bucket].size();
    AggregatedChunks chunks;
    if (final && params.bucket_top_k && !method.data.impls[bucket].empty()
        && (top_k_threshold || (bucket_top_k_rank != BucketTopKRank::PositiveSum && params.selectsBestGroups(groups))))
    {
        chunks.push_back(
            convertOneBucketToChunkTopK(method, arena, *pools_for_output, bucket, untruncated_keys, keep_table_buffer, top_k_threshold));
        return chunks;
    }

    /// The dataflow statistics (`untruncated_keys`) describe the conversion of every group, so the bucket converts as usual.
    if constexpr (MapAggregationMethod<Method>)
    {
        if (final && params.result_bucket_top_k && !untruncated_keys && params.selectsBestGroups(groups))
        {
            chunks.push_back(convertOneBucketToChunkResultTopK(method, arena, *pools_for_output, bucket, keep_table_buffer));
            return chunks;
        }
    }

    const bool allow_having_prefilter = final && params.having_prefilter_op != Params::HavingPrefilterOp::Disabled;

    auto result = convertToBlockImpl(
        method,
        method.data.impls[bucket],
        arena,
        *pools_for_output,
        final,
        method.data.impls[bucket].size(),
        /*return_single_block=*/max_rows_per_chunk == 0,
        max_rows_per_chunk,
        allow_having_prefilter,
        allow_having_prefilter ? untruncated_keys : nullptr,
        keep_table_buffer);
    for (auto & chunk : result)
        chunks.push_back(AggregatedChunk{std::move(chunk), bucket});
    return chunks;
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
    auto chunks = convertOneBucketToChunks(
        data_variants, method, arena, final, bucket, untruncated_keys, merged_group_count, keep_table_buffer, top_k_threshold,
        /*max_rows_per_chunk=*/0);
    chassert(chunks.size() == 1);
    return std::move(chunks.front());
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
    if (bucketTopKRankNeedsFinalization())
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
    /// simple count, the count state's UInt64, or the result of `uniqExact`, `max` or `min` finalized from its state, see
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
            /*keep_sample=*/true);
    const auto account_key_bytes = [&](const auto & key)
    {
        if (key_bytes_meter)
            key_bytes_meter->add(method, key);
    };

    /// A finalized rank is the result of a state, and a `uniqExact` one owns its set, so every loser has a state to destroy:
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

    /// A NULL has the key 0, like the type's extreme value (or the smallest sum) that ranks before it, and the heap keeps the
    /// first-seen cell on a tie, so the NULL ranks are offered after every other one. Only `bucket_top_k` of them can be kept.
    const bool defer_null_ranks = finalized_rank && keyedBucketTopKRank() && keyedBucketTopKRankNullable();
    VectorWithMemoryTracking<Candidate> null_ranks;
    /// `value` is the rank of the result at row `row` of `results`.
    [[maybe_unused]] const auto offer_finalized
        = [&](UInt64 value, const IColumn & results, size_t row, const TableKey & key, AggregateDataPtr * mapped)
    {
        if (defer_null_ranks && value == 0 && results.isNullAt(row))
        {
            if (null_ranks.size() < params.bucket_top_k)
                null_ranks.push_back({value, key, mapped});
            else
                discard(mapped);
            return;
        }
        offer(value, key, mapped);
    };

    /// The NULL key of a method that keeps it in a slot of its own is a group outside the cells, held by the
    /// table of bucket 0 (see `AggregationDataWithNullKeyTwoLevel`). It competes for the top by its rank like
    /// a cell, and it is offered first, so it stays on boundary ties (a NULL rank: among the NULL ranks).
    AggregateDataPtr * null_key_place = nullptr;
    if constexpr (Method::low_cardinality_optimization || Method::one_key_nullable_optimization)
    {
        if (data.hasNullKeyData())
        {
            null_key_place = &data.getNullKeyData();
            if (key_bytes_meter)
                key_bytes_meter->addDefaultKey();
            if constexpr (finalized_rank)
            {
                auto null_key_scratch = createBucketTopKRankScratch();
                const UInt64 value = finalizeBucketTopKRank(*null_key_place, *null_key_scratch, arena);
                offer_finalized(value, *null_key_scratch, 0, TableKey{}, null_key_place);
            }
            else
                offer(bucketTopKRank(*null_key_place, createBucketTopKRankScratch().get(), arena), TableKey{}, null_key_place);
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
    else if constexpr (finalized_rank)
    {
        /// The states sit in arena memory in creation order, unrelated to the cell order: they are prefetched as the scan
        /// reaches their cells and finalized a batch at a time, and the cells are still offered in scan order. All of the
        /// rank aggregate's state is prefetched, because a `uniqExact` set keeps its size behind its inline buffer.
        static constexpr size_t finalize_batch_size = 128;
        const size_t rank_state_bytes = aggregate_functions[params.bucket_top_k_rank_index]->sizeOfData();
        auto scratch = createBucketTopKRankScratch();
        struct PendingCell
        {
            TableKey key{};
            AggregateDataPtr * mapped = nullptr;
        };
        VectorWithMemoryTracking<PendingCell> batch;
        batch.reserve(finalize_batch_size);
        PaddedPODArray<AggregateDataPtr> places;
        places.reserve(finalize_batch_size);
        PaddedPODArray<UInt64> keys;
        const auto offer_batch = [&]
        {
            const auto ranks = finalizeBucketTopKRanks(places, *scratch, keys, arena);
            for (size_t i = 0; i < batch.size(); ++i)
                offer_finalized(ranks[i], *scratch, i, batch[i].key, batch[i].mapped);
            batch.clear();
            places.clear();
        };
        data.forEachValue(
            [&](const auto & key, auto & mapped)
            {
                account_key_bytes(key);
                for (size_t line = 0; line < rank_state_bytes; line += CH_CACHE_LINE_SIZE)
                    __builtin_prefetch(mapped + rank_offset + line);
                batch.push_back({key, &mapped});
                places.push_back(mapped);
                if (batch.size() == finalize_batch_size)
                    offer_batch();
            });
        if (!batch.empty())
            offer_batch();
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
        /// on ClickBench Q30-Q32 at 16 and 64 threads, 32 beat 8 and 16 and matched 48.
        static constexpr size_t state_prefetch_distance = 32;
        struct PendingCell
        {
            TableKey key{};
            AggregateDataPtr * mapped = nullptr;
        };
        std::array<PendingCell, state_prefetch_distance> pending{};
        size_t scanned = 0;
        const auto offer_pending
            = [&](const PendingCell & cell) { offer(getCountState(*cell.mapped + rank_offset), cell.key, cell.mapped); };
        data.forEachValue(
            [&](const auto & key, auto & mapped)
            {
                account_key_bytes(key);
                __builtin_prefetch(mapped + rank_offset);
                PendingCell & slot = pending[scanned % state_prefetch_distance];
                if (scanned >= state_prefetch_distance)
                    offer_pending(slot);
                slot = {key, &mapped};
                ++scanned;
            });
        for (size_t i = scanned - std::min(scanned, state_prefetch_distance); i < scanned; ++i)
            offer_pending(pending[i % state_prefetch_distance]);
    }
    for (const auto & candidate : null_ranks)
        offer(candidate.value, candidate.key, candidate.mapped);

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

    PaddedPODArray<AggregateDataPtr> places;
    places.reserve(keep);
    for (const auto & candidate : top)
    {
        if (candidate.mapped == null_key_place)
            out_cols.key_columns[0]->insertDefault();
        else
            method.insertKeyIntoColumns(candidate.key, out_cols.raw_key_columns, key_sizes_ref);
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

    PaddedPODArray<AggregateDataPtr> places;
    places.reserve(keep);
    for (const auto & candidate : kept)
    {
        if (candidate.mapped == null_key_place)
            out_cols.key_columns[0]->insertDefault();
        else
            method.insertKeyIntoColumns(candidate.key, out_cols.raw_key_columns, key_sizes_ref);
        places.push_back(*candidate.mapped); // NOLINT(clang-analyzer-core.NonNullParamChecker): `mapped` points into the table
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

UInt64 Aggregator::finalizeBucketTopKRank(AggregateDataPtr place, IColumn & scratch, Arena * arena) const
{
    const size_t rank = params.bucket_top_k_rank_index;
    if (keyedBucketTopKRank())
    {
        /// The result of a `max` or `min` of a group has a value, unless its argument is `Nullable` and NULL in every row, and
        /// that of a `sum` unless it is NULL.
        if (!scratch.empty())
            scratch.popBack(scratch.size());
        aggregate_functions[rank]->insertResultInto(place + offsets_of_aggregate_states[rank], scratch, arena);
        if (keyedBucketTopKRankNullable())
        {
            const auto & result = assert_cast<const ColumnNullable &>(scratch);
            if (result.isNullAt(0))
                return 0;
            return extremumRankKey(orderedImageAt(bucket_top_k_extremum_type, result.getNestedColumn(), 0));
        }
        return extremumRankKey(orderedImageAt(bucket_top_k_extremum_type, scratch, 0));
    }
    auto & counts = assert_cast<ColumnUInt64 &>(scratch).getData();
    counts.clear();
    aggregate_functions[rank]->insertResultInto(place + offsets_of_aggregate_states[rank], scratch, arena);
    return counts.back();
}

UInt64 Aggregator::positiveSumMagnitude(UInt64 rank, const IColumn & scratch, size_t row) const
{
    if (isNullPositiveSum(rank, scratch, row))
        return 0;
    return adaptiveSumMagnitudeOfKey(rank, bucket_top_k_positive_sum_signed);
}

MutableColumnPtr Aggregator::createBucketTopKRankScratch() const
{
    if (keyedBucketTopKRank())
        return aggregate_functions[params.bucket_top_k_rank_index]->getResultType()->createColumn();
    return ColumnUInt64::create();
}

std::span<const UInt64> Aggregator::finalizeBucketTopKRanks(
    const PaddedPODArray<AggregateDataPtr> & places, IColumn & scratch, PaddedPODArray<UInt64> & keys, Arena * arena) const
{
    const size_t rank = params.bucket_top_k_rank_index;
    if (!scratch.empty())
        scratch.popBack(scratch.size());
    aggregate_functions[rank]->insertResultIntoBatchWithoutDestroying(
        0, places.size(), places.data(), offsets_of_aggregate_states[rank], scratch, arena);
    return bucketTopKRanks(scratch, keys);
}

std::span<const UInt64> Aggregator::bucketTopKRanks(const IColumn & column, PaddedPODArray<UInt64> & keys) const
{
    if (keyedBucketTopKRank())
    {
        keys.resize(column.size());
        fillExtremumRankKeys(column, nullptr, keys.size(), keys.data());
        return {keys.data(), keys.size()};
    }
    return assert_cast<const ColumnUInt64 &>(column).getData();
}

void Aggregator::fillExtremumRankKeys(const IColumn & column, const UInt32 * rows, size_t size, UInt64 * keys) const
{
    ColumnPtr full;
    const IColumn * values = &column;
    const ColumnUInt8 * null_map = nullptr;
    if (keyedBucketTopKRankNullable())
    {
        full = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
        const auto & nullable = assert_cast<const ColumnNullable &>(*full);
        values = &nullable.getNestedColumn();
        null_map = nullable.tryGetNullMapColumn();
    }
    auto * images = reinterpret_cast<Int64 *>(keys);
    fillOrderedImages(bucket_top_k_extremum_type, *values, rows, size, images);
    for (size_t i = 0; i < size; ++i)
        keys[i] = extremumRankKey(images[i]);
    if (null_map)
    {
        const auto & is_null = null_map->getData();
        for (size_t i = 0; i < size; ++i)
            if (is_null[rows ? rows[i] : i])
                keys[i] = 0;
    }
}

Aggregator::AggregatedChunk Aggregator::mergeAndConvertOneBucketToChunk(
    ManyAggregatedDataVariants & variants,
    Arena * arena,
    bool final,
    Int32 bucket,
    std::atomic<bool> & is_cancelled,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater,
    size_t * merged_group_count,
    std::atomic<int> * threshold_top_k_verdict) const
{
    auto & merged_data = *variants[0];
    auto method = merged_data.type;
    AggregatedChunk agg_chunk;

    /// The top-K threshold merge produces the bucket's k best groups directly, merging only the
    /// groups that can rank among them, and counts only those for the group limit. It is not used when:
    /// - dataflow statistics are collected (`updater`): they must describe the merge of every group;
    /// - the only aggregate is the count rank of the bucket conversion (`bucket_top_k`), which selects it cheaper;
    /// - the only aggregate is `count` without that conversion: its count lives in the cell instead of a state, and the
    ///   merge reads and merges states only;
    /// - the HAVING pre-filter is enabled: only the ordinary conversion applies it.
    if (final && params.threshold_top_k && !is_simple_count
        && (!params.bucket_top_k || params.aggregates_size > 1 || keyedBucketTopKRank())
        && params.having_prefilter_op == Params::HavingPrefilterOp::Disabled && !updater)
        if (auto threshold_chunk = tryMergeAndConvertOneBucketToChunkThresholdTopK(
                variants, arena, bucket, is_cancelled, threshold_top_k_verdict, merged_group_count))
            return std::move(*threshold_chunk);

    /// Filled by a conversion that materializes only some of the bucket's groups - the Top-K one or
    /// the HAVING pre-filter - when the statistics ask for it (left zero otherwise): the untruncated
    /// key bytes to account in the dataflow statistics, because the chunk carries only the kept
    /// groups, and a bounded sample of those keys, because the kept groups' keys compress differently.
    UntruncatedAggregationKeys untruncated_keys;

    if (false) {} // NOLINT
#define M(NAME) \
    else if (method == AggregatedDataVariants::Type::NAME) \
    { \
        mergeBucketImpl<decltype(merged_data.NAME)::element_type>(variants, bucket, arena, is_cancelled); \
        if (updater) \
            updater->recordAggregationStateSizes(merged_data, bucket); \
        if (is_cancelled.load(std::memory_order_seq_cst)) \
            return {}; \
        agg_chunk = convertOneBucketToChunk(merged_data, *merged_data.NAME, arena, final, bucket, updater ? &untruncated_keys : nullptr, merged_group_count); \
        if (updater) \
        { \
            if (untruncated_keys.bytes) \
                updater->recordAggregationKeySizes( \
                    agg_chunk.chunk, keys_positions, key_types, untruncated_keys.bytes, untruncated_keys.sample_columns); \
            else \
                updater->recordAggregationKeySizes(agg_chunk.chunk, keys_positions, key_types); \
        } \
    }

    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M

    return agg_chunk;
}

template <typename Method>
void Aggregator::mergeSingleLevelDataImplFixedMap(
    ManyAggregatedDataVariants & non_empty_data,
    Arena * arena,
    const UInt32 worker_id,
    const UInt32 total_worker,
    std::atomic<bool> & is_cancelled) const
{
    AggregatedDataVariantsPtr & res = non_empty_data[0];

    /// Each worker owns a disjoint subset of the keys, so the destinations of the deferred pairs
    /// of different workers never overlap, and every worker merges its own deferred pairs.
    DeferredMerges deferred;
    if (worthDeferringLargeMerges())
        deferred.resize(params.aggregates_size);
    DeferredMerges * deferred_ptr = deferred.empty() ? nullptr : &deferred;

    try
    {
        /// We merge all aggregation results to the first.
        for (size_t result_num = 1, size = non_empty_data.size(); result_num < size; ++result_num)
        {
            AggregatedDataVariants & current = *non_empty_data[result_num];
            ParallelMergeWorker parallel_param{worker_id, total_worker};

#if USE_EMBEDDED_COMPILER
            if (compiled_aggregate_functions_holder)
            {
                mergeDataImpl<Method>(
                    getDataVariant<Method>(*res).data,
                    getDataVariant<Method>(current).data,
                    arena, true,
                    false, /*prefetch*/
                    is_cancelled, &parallel_param, deferred_ptr);
            }
            else
#endif
            {
                mergeDataImpl<Method>(
                    getDataVariant<Method>(*res).data,
                    getDataVariant<Method>(current).data,
                    arena, false,
                    false, /*prefetch*/
                    is_cancelled, &parallel_param, deferred_ptr);
            }
        }
    }
    catch (...)
    {
        destroyDeferredMergeSources(deferred);
        throw;
    }

    /// On cancellation this only frees the deferred source states: the result is thrown away.
    if (deferred_ptr)
        mergeDeferredLargeStates(deferred, arena, is_cancelled, /*destroy_sources=*/ true);
}

Aggregator::AggregatedChunks Aggregator::convertOneBucketToChunks(
    AggregatedDataVariants & variants,
    Arena * arena,
    bool final,
    Int32 bucket,
    UntruncatedAggregationKeys * untruncated_keys,
    bool keep_table_buffer,
    std::optional<UInt64> top_k_threshold,
    size_t max_rows_per_chunk) const
{
    const auto method = variants.type;

    if (false) {} // NOLINT
#define M(NAME) \
    else if (method == AggregatedDataVariants::Type::NAME) \
        return convertOneBucketToChunks( \
            variants, *variants.NAME, arena, final, bucket, untruncated_keys, /*merged_group_count=*/nullptr, keep_table_buffer, \
            top_k_threshold, max_rows_per_chunk); \

    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M

    throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");
}

Aggregator::AggregatedChunk Aggregator::convertOneBucketToChunk(
    AggregatedDataVariants & variants,
    Arena * arena,
    bool final,
    Int32 bucket,
    UntruncatedAggregationKeys * untruncated_keys,
    bool keep_table_buffer,
    std::optional<UInt64> top_k_threshold) const
{
    auto chunks = convertOneBucketToChunks(
        variants, arena, final, bucket, untruncated_keys, keep_table_buffer, top_k_threshold, /*max_rows_per_chunk=*/0);
    chassert(chunks.size() == 1);
    return std::move(chunks.front());
}

ListWithMemoryTracking<TemporaryBlockStreamHolder> Aggregator::detachTemporaryData()
{
    std::lock_guard lk(tmp_files_mutex);
    return std::move(tmp_files);
}

bool Aggregator::hasTemporaryData() const
{
    std::lock_guard lk(tmp_files_mutex);
    return !tmp_files.empty();
}

void Aggregator::writeSingleLevelToTemporaryFileImpl(
    AggregatedDataVariants & data_variants,
    TemporaryBlockStreamHolder & out) const
{
    Block header;
    for (size_t i = 0; i < params.keys_size; ++i)
        header.insert({key_types[i]->createColumn(), key_types[i], params.keys[i]});
    for (size_t i = 0; i < params.aggregates_size; ++i)
        header.insert({aggregate_state_types[i]->createColumn(), aggregate_state_types[i], params.aggregates[i].column_name});

    size_t max_temporary_block_size_rows = 0;
    size_t max_temporary_block_size_bytes = 0;
    auto aggregated_chunks = convertToChunks(data_variants, /*final=*/false);
    for (auto & aggregated_chunk : aggregated_chunks)
    {
        Block block = header.cloneEmpty();
        block.info.bucket_num = -1;
        block.info.is_overflows = aggregated_chunk.is_overflows;
        block.setColumns(aggregated_chunk.chunk.detachColumns());

        max_temporary_block_size_rows = std::max(max_temporary_block_size_rows, block.rows());
        max_temporary_block_size_bytes = std::max(max_temporary_block_size_bytes, block.bytes());
        out->write(block);
    }

    LOG_DEBUG(
        log,
        "Max size of temporary block: {} rows, {}.",
        max_temporary_block_size_rows,
        ReadableSize(max_temporary_block_size_bytes));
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


bool Aggregator::spillAllowedUnderKeptKeysCutoff(bool no_more_keys, const AggregatedDataVariants & result) const
{
    /// A rebuild or a re-seed of the kept keys is in flight: those merges re-insert data the
    /// table already held, so flushing it in the middle of them would drop the rest of the
    /// rebuild (`AggregatedDataVariants::kept_keys_rebuild_in_progress`). With the shared cutoff
    /// it must not be abandoned here either — the kept keys are already frozen.
    if (result.kept_keys_rebuild_in_progress)
        return false;

    if (!params.shared_kept_keys_control)
        return true;

    /// This stream has already stopped admitting keys. Its table may be flushed only once it has
    /// been rebuilt to the frozen kept keys: then it holds nothing but kept keys, and it is
    /// re-seeded with them right after the flush, so the remaining rows of those keys keep being
    /// aggregated (`reseedKeptKeysAfterSpill`). Before the rebuild the table still holds arbitrary
    /// keys, whose merged values would be undercounted, so the spill is skipped — the very next
    /// chunk applies the cutoff and unblocks it.
    if (no_more_keys)
        return result.restricted_to_kept_keys && result.kept_keys_seed != nullptr;

    /// Before any freeze, the spill wins by permanently abandoning the cutoff: no rows have been
    /// dropped anywhere yet, `checkLimits` stops capping, and the aggregation completes exactly,
    /// spilling as it would without the optimization.
    return params.shared_kept_keys_control->tryAbandon();
}

void Aggregator::reseedKeptKeysAfterSpill(AggregatedDataVariants & result) const
{
    if (!result.kept_keys_seed)
        return;

    /// The flush emptied the table, so re-insert the keys it wrote out with empty aggregate
    /// states. Merging an empty state into another is a no-op, so the flushed partial states and
    /// the ones accumulated from here on add up exactly.
    /// A copy: `mergeOnBlock` below takes `result` by reference.
    const ConstBlockPtr seed = result.kept_keys_seed;

    /// `mergeOnBlock` inserts the whole block before it looks at the limits, so a cleared flag
    /// re-seeds every key even once the set is over `max_rows_to_group_by`. The flag it returns
    /// is discarded - the caller's own one decides whether the table still admits new keys.
    bool reseed_no_more_keys = false;
    std::atomic<bool> is_cancelled = false;
    result.kept_keys_rebuild_in_progress = true;
    SCOPE_EXIT({ result.kept_keys_rebuild_in_progress = false; });
    mergeOnBlock(seed->getColumns(), seed->rows(), /*is_overflows=*/false, result, reseed_no_more_keys, is_cancelled);

    ProfileEvents::increment(ProfileEvents::AggregationSharedKeptKeysSpillReseeds);
}

bool Aggregator::checkLimits(size_t result_size, bool & no_more_keys) const
{
    /// A cutoff abandoned in favor of external aggregation stops capping the tables entirely:
    /// the derived `max_rows_to_group_by` exists only to serve the cutoff (see
    /// `Params::SharedKeptKeysControl`).
    const bool cutoff_abandoned = params.shared_kept_keys_control && params.shared_kept_keys_control->isAbandoned();

    if (!no_more_keys && params.max_rows_to_group_by && !shared_kept_keys_cutoff_inert && !cutoff_abandoned
        && result_size > params.max_rows_to_group_by)
    {
        switch (params.group_by_overflow_mode)
        {
            case OverflowMode::THROW:
                ProfileEvents::increment(ProfileEvents::OverflowThrow);
                throw Exception(ErrorCodes::TOO_MANY_ROWS, "Limit for rows to GROUP BY exceeded: has {} rows, maximum: {}",
                    result_size, params.max_rows_to_group_by);

            case OverflowMode::BREAK:
                ProfileEvents::increment(ProfileEvents::OverflowBreak);
                return false;

            case OverflowMode::ANY:
                ProfileEvents::increment(ProfileEvents::OverflowAny);
                no_more_keys = true;
                break;
        }
    }

    /// Some aggregate functions cannot throw exceptions on allocations (e.g. from C malloc)
    /// but still tracks memory. Check it here.
    CurrentMemoryTracker::check();
    return true;
}


void Aggregator::checkEstimatedGroupLimit(const AdaptiveDistinctKeyCounter & counter) const
{
    /// The gate admits a `max_rows_to_group_by` only in throw mode, and a producer has a counter only under
    /// the limit.
    chassert(params.group_by_overflow_mode == OverflowMode::THROW);

    /// An excess within the error margin of the estimate is left to the exact count of the merge.
    const UInt64 keys = counter.getCount();
    const UInt64 limit = params.max_rows_to_group_by;
    if (keys <= limit || keys - limit <= counter.getErrorMargin())
        return;

    ProfileEvents::increment(ProfileEvents::OverflowThrow);
    throw Exception(ErrorCodes::TOO_MANY_ROWS, "Limit for rows to GROUP BY exceeded: has about {} rows, maximum: {}", keys, limit);
}

void Aggregator::checkMergedGroupLimit(std::atomic<size_t> & merged_groups, size_t bucket_groups) const
{
    if (params.max_rows_to_group_by == 0 || params.group_by_overflow_mode != OverflowMode::THROW)
        return;

    bool no_more_keys = false;
    checkLimits(merged_groups.fetch_add(bucket_groups) + bucket_groups, no_more_keys);
}


void Aggregator::ensureLimitsFixedMapMerge(AggregatedDataVariantsPtr data) const
{
    if (!data || data->empty())
        return;

    bool no_more_keys = false;
    /// We want to respect the limits of `max_rows_to_group_by`, depending on `group_by_overflow_mode`:
    /// - throw mode: this is the same, exception would be thrown.
    /// - break/any mode: do nothing for a few reasons.
    /// `max_rows_to_group_by` is to limit the memory usage, however `execute` and `merge` we already
    /// finishes the majority of the work. Additionally during execution phase, we already check the
    /// limit. Last this is for fixed hashmap, the number of rows are bounded.
    if (data->type == AggregatedDataVariants::Type::key8)
        checkLimits(data->key8->data.size(), no_more_keys);
    else if (data->type == AggregatedDataVariants::Type::key16)
        checkLimits(data->key16->data.size(), no_more_keys);
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "ensureLimitsFixedMapMerge only supports key8 and key16 variants.");
}


bool Aggregator::canMergeSingleLevelInPartitions(const AggregatedDataVariants & variants) const
{
    switch (variants.type)
    {
    #define M(NAME) \
        case AggregatedDataVariants::Type::NAME: \
            return true;

        APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)

    #undef M
        default:
            return false;
    }
}

bool Aggregator::mergesByCellIndex(const ManyAggregatedDataVariants & tables) const
{
    return params.enable_parallel_single_level_merge_by_index
        && std::ranges::all_of(tables, [](const auto & variants) { return variants->hasCellIndex(); });
}

Aggregator::AggregatedChunk Aggregator::mergeSingleLevelPartitionsAndConvertToChunk(
    ManyAggregatedDataVariants & non_empty_data,
    bool final,
    size_t num_partitions,
    size_t first_partition,
    const ClaimMergePartition & claim,
    size_t destination_size_hint,
    const ParallelMergeThreshold & parallel_merge,
    std::atomic<bool> & is_cancelled,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater) const
{
    const AggregatedDataVariantsPtr & first = non_empty_data.at(0);

    std::vector<AggregatedDataVariants *> sources;
    sources.reserve(non_empty_data.size());
    for (const auto & variants : non_empty_data)
        sources.push_back(variants.get());

    AggregatedDataVariants dst;
    dst.aggregator = this;
    dst.init(first->type, AggregatedDataVariants::SizeHint{.keys = destination_size_hint});
    /// `init` creates an empty method and does not copy its runtime dictionary. All sources
    /// were already verified to use the same dictionary in `prepareVariantsToMerge`.
    if (first->type == AggregatedDataVariants::Type::low_cardinality_single_dictionary)
    {
        chassert(first->low_cardinality_single_dictionary->dictionary);
        dst.low_cardinality_single_dictionary->dictionary
            = first->low_cardinality_single_dictionary->dictionary;
    }
    dst.keys_size = params.keys_size;
    dst.key_sizes = key_sizes;
    dst.aggregates_pools.insert(dst.aggregates_pools.end(), first->aggregates_pools.begin(), first->aggregates_pools.end());

    #define M(NAME) \
        else if (first->type == AggregatedDataVariants::Type::NAME) \
            mergeSingleLevelPartitionsImpl< \
                decltype(dst.NAME)::element_type, \
                decltype(dst.NAME ## _two_level)::element_type>( \
                *dst.NAME, \
                sources, \
                mergesByCellIndex(non_empty_data), \
                dst.aggregates_pool, \
                num_partitions, \
                first_partition, \
                claim, \
                parallel_merge, \
                is_cancelled);

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
    #undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");

    /// The chunks' tables are disjoint, and the dataflow-statistics updater accumulates, so the per-chunk records sum
    /// up to the whole result, the same accounting the two-level merge does per bucket.
    if (updater)
        updater->recordAggregationStateSizes(dst, /*bucket=*/-1);

    if (is_cancelled.load(std::memory_order_seq_cst))
        return {};

    auto agg_chunk = prepareChunkAndFillSingleLevel<true /* return_single_block */>(dst, final);

    if (updater)
        updater->recordAggregationKeySizes(agg_chunk.chunk, keys_positions, key_types);

    return agg_chunk;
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
                    for (auto it = src.begin(); it != src.end(); ++it)
                    {
                        const size_t hash_value = it.getHash();
                        if ((TwoLevelMethod::Data::getBucketFromHash(hash_value) & partition_mask) != partition_index)
                            continue;
                        merge_cell(std::decay_t<decltype(*it)>::getKey(it->getValue()), it->getMapped(), hash_value);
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

bool Aggregator::isTypeFixedSize(const ManyAggregatedDataVariants & data_variants) const
{
    if (data_variants.empty())
        return false;

    const auto & first = data_variants.at(0);
    return first->type == AggregatedDataVariants::Type::key8 ||
           first->type == AggregatedDataVariants::Type::key16;
}


void Aggregator::disableMinMaxOptimizationForFixedHashMaps(ManyAggregatedDataVariants & data_variants) const
{
    /// We have to disable min max optimization for the first variant because when emplace new values, multiple threads could
    /// update the min and max values at the same time, causing race condition.
    auto & first = data_variants.at(0);
    if (first->type == AggregatedDataVariants::Type::key8)
        first->key8->data.disableMinMaxOptimization();
    else if (first->type == AggregatedDataVariants::Type::key16)
        first->key16->data.disableMinMaxOptimization();
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "disableMinMaxOptimizationForFixedHashMaps only supports key8 and key16 variants.");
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
            method.insertKeyIntoColumns(key, out_cols->raw_key_columns, key_sizes_ref);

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


Chunk Aggregator::insertResultsIntoColumns(
    PaddedPODArray<AggregateDataPtr> & places,
    OutputBlockColumns && out_cols,
    Arena * arena,
    bool has_null_key_data [[maybe_unused]],
    bool use_compiled_functions [[maybe_unused]]) const
{
    std::exception_ptr exception;
    size_t aggregate_functions_destroy_index = 0;

    try
    {
#if USE_EMBEDDED_COMPILER
        if (use_compiled_functions)
        {
            /** For JIT compiled functions we need to resize columns before pass them into compiled code.
              * insert_aggregates_into_columns_function function does not throw exception.
              */
            std::vector<ColumnData> columns_data;

            auto compiled_functions = compiled_aggregate_functions_holder->compiled_aggregate_functions;

            for (size_t i = 0; i < params.aggregates_size; ++i)
            {
                if (!is_aggregate_function_compiled[i])
                    continue;

                auto & final_aggregate_column = out_cols.final_aggregate_columns[i];
                /**
                 * In convertToBlockImplFinal, additional data with a key of null may be written,
                 * and additional memory for null data needs to be allocated when using the compiled function
                 */
                final_aggregate_column = final_aggregate_column->cloneResized(places.size() + (has_null_key_data ? 1 : 0));
                columns_data.emplace_back(getMutableColumnData(final_aggregate_column.get(), (has_null_key_data ? 1 : 0)));
            }

            auto insert_aggregates_into_columns_function = compiled_functions.insert_aggregates_into_columns_function;
            callJITFunction(insert_aggregates_into_columns_function, 0, places.size(), columns_data.data(), places.data());
        }
#endif

        for (; aggregate_functions_destroy_index < params.aggregates_size;)
        {
#if USE_EMBEDDED_COMPILER
            if (use_compiled_functions && is_aggregate_function_compiled[aggregate_functions_destroy_index])
            {
                ++aggregate_functions_destroy_index;
                continue;
            }
#endif

            auto & final_aggregate_column = out_cols.final_aggregate_columns[aggregate_functions_destroy_index];
            size_t offset = offsets_of_aggregate_states[aggregate_functions_destroy_index];

            /** We increase aggregate_functions_destroy_index because by function contract if insertResultIntoBatch
              * throws exception, it also must destroy all necessary states.
              * Then code need to continue to destroy other aggregate function states with next function index.
              */
            size_t destroy_index = aggregate_functions_destroy_index;
            ++aggregate_functions_destroy_index;

            aggregate_functions[destroy_index]->insertResultIntoBatch(0, places.size(), places.data(), offset, *final_aggregate_column, arena);
            fiu_do_on(FailPoints::aggregator_convert_insert_results_throw,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault while inserting the results of a block");
            });
        }
    }
    catch (...)
    {
        exception = std::current_exception();
    }

    for (; aggregate_functions_destroy_index < params.aggregates_size; ++aggregate_functions_destroy_index)
    {
#if USE_EMBEDDED_COMPILER
        if (use_compiled_functions && is_aggregate_function_compiled[aggregate_functions_destroy_index])
        {
            continue;
        }
#endif

        size_t offset = offsets_of_aggregate_states[aggregate_functions_destroy_index];
        aggregate_functions[aggregate_functions_destroy_index]->destroyBatch(0, places.size(), places.data(), offset);
    }

    if (exception)
        std::rethrow_exception(exception);

    return finalizeChunk(params,std::move(out_cols), /* final */ true);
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
            method.insertKeyIntoColumns(key, out_cols->raw_key_columns, key_sizes_ref);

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
    bool use_compiled_functions,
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
        if (unlikely(places.size() == 1))
            fiu_do_on(FailPoints::aggregator_convert_queued_states_throw,
            {
                throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault while converting the states of a block");
            });
        method.insertKeyIntoColumns(key, out_cols->raw_key_columns, key_sizes_ref);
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
            method.insertKeyIntoColumns(key, out_cols->raw_key_columns, key_sizes_ref);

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

void Aggregator::addSingleKeyToAggregateColumns(
    AggregatedDataVariants & data_variants,
    MutableColumns & aggregate_columns) const
{
    auto & data = data_variants.without_key;

    size_t i = 0;
    try
    {
        for (i = 0; i < params.aggregates_size; ++i)
        {
            auto & column_aggregate_func = assert_cast<ColumnAggregateFunction &>(*aggregate_columns[i]);
            column_aggregate_func.getData().push_back(data + offsets_of_aggregate_states[i]);
        }
    }
    catch (...)
    {
        /// Rollback
        for (size_t rollback_i = 0; rollback_i < i; ++rollback_i)
        {
            auto & column_aggregate_func = assert_cast<ColumnAggregateFunction &>(*aggregate_columns[rollback_i]);
            column_aggregate_func.getData().pop_back();
        }
        throw;
    }

    data = nullptr;
}

void Aggregator::addArenasToAggregateColumns(
    const AggregatedDataVariants & data_variants,
    MutableColumns & aggregate_columns) const
{
    for (size_t i = 0; i < params.aggregates_size; ++i)
    {
        auto & column_aggregate_func = assert_cast<ColumnAggregateFunction &>(*aggregate_columns[i]);
        for (const auto & pool : data_variants.aggregates_pools)
            column_aggregate_func.addArena(pool);
    }
}

void Aggregator::fillKeyColumnsWithSingleKey(
    Columns & key_columns,
    size_t key_row,
    MutableColumns & final_key_columns) const
{
    for (size_t i = 0; i < params.keys_size; ++i)
    {
        final_key_columns[i]->insertFrom(*key_columns[i].get(), key_row);
    }
}

void Aggregator::createStatesAndFillKeyColumnsWithSingleKey(
    AggregatedDataVariants & data_variants,
    Columns & key_columns,
    size_t key_row,
    MutableColumns & final_key_columns) const
{
    AggregateDataPtr place = data_variants.aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
    createAggregateStates(place);
    data_variants.without_key = place;
    /// `data_variants` will destroy the states in the destructor until the result columns take them
    data_variants.aggregator = this;
    /// Called for every key of in-order aggregation: `init` is too costly there
    if (data_variants.type != AggregatedDataVariants::Type::without_key)
        data_variants.init(AggregatedDataVariants::Type::without_key);

    fillKeyColumnsWithSingleKey(key_columns, key_row, final_key_columns);
}

Aggregator::AggregatedChunk Aggregator::prepareChunkAndFillWithoutKey(AggregatedDataVariants & data_variants, bool final, bool is_overflows) const
{
    size_t rows = 1;
    auto && out_cols
        = prepareOutputBlockColumns(params, aggregate_functions, key_types, aggregate_state_types, data_variants.aggregates_pools, final, rows);
    auto && [key_columns, raw_key_columns, aggregate_columns, final_aggregate_columns, aggregate_columns_data] = out_cols;

    if (data_variants.type == AggregatedDataVariants::Type::without_key || params.overflow_row)
    {
        AggregatedDataWithoutKey & data = data_variants.without_key;

        if (!data)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong data variant passed.");

        if (!final)
        {
            for (size_t i = 0; i < params.aggregates_size; ++i)
                aggregate_columns_data[i]->push_back(data + offsets_of_aggregate_states[i]);
            data = nullptr;
        }
        else
        {
            /// Always single-thread. It's safe to pass current arena from 'aggregates_pool'.
            insertAggregatesIntoColumns(data, final_aggregate_columns, data_variants.aggregates_pool);
        }

        if (params.overflow_row)
            for (size_t i = 0; i < params.keys_size; ++i)
                key_columns[i]->insertDefault();
    }

    Chunk chunk = finalizeChunk(params, std::move(out_cols), final);
    /// Without keys and aggregate functions there is no column to carry the row.
    if (!chunk.hasColumns())
        chunk.setColumns(Columns{}, rows);

    if (final)
        destroyWithoutKey(data_variants);

    return AggregatedChunk{std::move(chunk), -1, is_overflows};
}

template <bool return_single_block>
std::conditional_t<return_single_block, Aggregator::AggregatedChunk, Aggregator::AggregatedChunks>
Aggregator::prepareChunkAndFillSingleLevel(AggregatedDataVariants & data_variants, bool final, size_t max_rows_per_block) const
{
    Chunks res_variant;
    const size_t rows = data_variants.sizeWithoutOverflowRow();
#define M(NAME) \
    else if (data_variants.type == AggregatedDataVariants::Type::NAME) \
    { \
        res_variant = convertToBlockImpl( \
            *data_variants.NAME, data_variants.NAME->data, data_variants.aggregates_pool, data_variants.aggregates_pools, final, rows, return_single_block, max_rows_per_block); \
    }

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_SINGLE_LEVEL(M)
#undef M
    else throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");

    if constexpr (return_single_block)
    {
        return AggregatedChunk{std::move(res_variant[0])};
    }
    else
    {
        AggregatedChunks chunks;
        for (auto & chunk : res_variant)
            chunks.emplace_back(std::move(chunk));
        return chunks;
    }
}


Aggregator::AggregatedChunks Aggregator::prepareChunksAndFillTwoLevel(AggregatedDataVariants & data_variants, bool final) const
{
#define M(NAME) \
    else if (data_variants.type == AggregatedDataVariants::Type::NAME) \
        return prepareChunksAndFillTwoLevelImpl(data_variants, *data_variants.NAME, final);

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");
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


Aggregator::AggregatedChunks Aggregator::convertToChunks(AggregatedDataVariants & data_variants, bool final, size_t max_rows_per_block) const
{
    LOG_TRACE(log, "Converting aggregated data to chunks");

    Stopwatch watch;

    AggregatedChunks chunks;

    /// In what data structure is the data aggregated?
    if (data_variants.empty())
        return {};

    if (data_variants.without_key)
        chunks.emplace_back(prepareChunkAndFillWithoutKey(
            data_variants, final, data_variants.type != AggregatedDataVariants::Type::without_key));

    if (data_variants.type != AggregatedDataVariants::Type::without_key)
    {
        if (!data_variants.isTwoLevel())
            chunks.splice(chunks.end(), prepareChunkAndFillSingleLevel<false>(data_variants, final, max_rows_per_block));
        else
            chunks.splice(chunks.end(), prepareChunksAndFillTwoLevel(data_variants, final));
    }

    if (!final)
    {
        /// data_variants will not destroy the states of aggregate functions in the destructor.
        /// Now ColumnAggregateFunction owns the states.
        data_variants.aggregator = nullptr;
    }

    size_t rows = 0;
    size_t bytes = 0;

    for (auto & agg_chunk : chunks)
    {
        rows += agg_chunk.chunk.getNumRows();
        bytes += agg_chunk.chunk.bytes();
    }

    double elapsed_seconds = watch.elapsedSeconds();
    LOG_DEBUG(log,
        "Converted aggregated data to chunks. {} rows, {} in {:.3f} sec. ({:.3f} rows/sec., {}/sec.)",
        rows, ReadableSize(bytes),
        elapsed_seconds, static_cast<double>(rows) / elapsed_seconds,
        ReadableSize(static_cast<double>(bytes) / elapsed_seconds));

    return chunks;
}

/// If the result references every value, the dictionary is kept as is. The values keep their binary
/// representation: different `NaN` values of a legacy dictionary are different groups.
void Aggregator::compactSharedDictionaries(Chunk & chunk)
{
    auto references_whole_dictionary = [](const ColumnLowCardinality & column)
    {
        const auto & dictionary = column.getDictionary();
        const size_t dictionary_size = dictionary.size();
        /// The default value (and `NULL`) is a part of every dictionary.
        const size_t num_special_values = dictionary.getNestedTypeDefaultValueIndex() + 1;
        const size_t rows = column.size();
        if (rows + num_special_values < dictionary_size)
            return false;

        PaddedPODArray<UInt8> is_referenced(dictionary_size, 0);
        size_t num_referenced = 0;
        for (size_t row = 0; row < rows; ++row)
        {
            const size_t index = column.getIndexAt(row);
            if (index >= num_special_values && !is_referenced[index])
            {
                is_referenced[index] = 1;
                ++num_referenced;
            }
        }
        return num_referenced + num_special_values >= dictionary_size;
    };

    const size_t rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    for (auto & column : columns)
    {
        const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(column.get());
        if (low_cardinality && low_cardinality->isSharedDictionary() && !references_whole_dictionary(*low_cardinality))
            column = low_cardinality->compactPreservingEncodings();
    }
    chunk.setColumns(std::move(columns), rows);
}

namespace
{

/// The fewest rows at which the fan-out of a single-level result ends a chunk. A chunk that ends because the
/// result runs out can hold fewer.
constexpr size_t min_rows_per_fan_out_chunk = 512;

}

size_t Aggregator::singleLevelChunkRowsForFanOut(size_t rows, size_t output_streams)
{
    const size_t num_chunks = std::clamp<size_t>(rows / min_rows_per_fan_out_chunk, 1, std::max<size_t>(output_streams, 1));
    if (num_chunks <= 1)
        return 0;

    return (rows + num_chunks - 1) / num_chunks;
}

bool Aggregator::singleLevelPartitionChunkEndsForFanOut(size_t rows, size_t claimed_partitions, size_t partitions, size_t output_streams)
{
    return claimed_partitions * output_streams >= partitions && rows >= min_rows_per_fan_out_chunk;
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
        const auto & compiled_functions = compiled_aggregate_functions_holder->compiled_aggregate_functions;
        callJITFunction(compiled_functions.merge_aggregate_states_function, dst_places.data(), src_places.data(), dst_places.size());

        mergeAndDestroyDetachedBatch(dst_places, src_places, deferred, arena, is_cancelled, /*skip_compiled=*/ true);
        return;
    }
#endif

    mergeAndDestroyDetachedBatch(dst_places, src_places, deferred, arena, is_cancelled, /*skip_compiled=*/ false);
}

void Aggregator::mergeAndDestroyDetachedBatch(
    PaddedPODArray<AggregateDataPtr> & dst_places,
    PaddedPODArray<AggregateDataPtr> & src_places,
    DeferredMerges * deferred,
    Arena * arena,
    std::atomic<bool> & is_cancelled,
    bool skip_compiled) const
{
    auto is_skipped = [&](size_t i)
    {
#if USE_EMBEDDED_COMPILER
        return skip_compiled && is_aggregate_function_compiled[i];
#else
        UNUSED(i);
        return false;
#endif
    };

    size_t i = 0;
    try
    {
        for (; i < params.aggregates_size; ++i)
        {
            if (is_skipped(i))
                continue;

            if (deferred && aggregate_functions[i]->isAbleToParallelizeMerge())
                aggregate_functions[i]->mergeAndDestroyBatchOrDefer(
                    dst_places.data(), src_places.data(), dst_places.size(), offsets_of_aggregate_states[i],
                    (*deferred)[i].dst_places, (*deferred)[i].src_places, arena);
            else
                aggregate_functions[i]->mergeAndDestroyBatch(
                    dst_places.data(), src_places.data(), dst_places.size(), offsets_of_aggregate_states[i], *thread_pool, is_cancelled, arena);
        }
    }
    catch (...)
    {
        /// The source states are detached from their hash table, so nobody else will destroy them. The function
        /// that threw has handled its own states of the batch (`mergeAndDestroyBatch` destroys all of them,
        /// `mergeAndDestroyBatchOrDefer` destroys or records them); the states of the following functions are
        /// untouched and are destroyed here.
        destroyDetachedSources(src_places, i + 1, skip_compiled);
        throw;
    }
}

void Aggregator::destroyDetachedSources(
    PaddedPODArray<AggregateDataPtr> & src_places, size_t first_function, [[maybe_unused]] bool skip_compiled) const noexcept
{
    for (size_t k = first_function; k < params.aggregates_size; ++k)
    {
#if USE_EMBEDDED_COMPILER
        if (skip_compiled && is_aggregate_function_compiled[k])
            continue;
#endif
        aggregate_functions[k]->destroyBatch(0, src_places.size(), src_places.data(), offsets_of_aggregate_states[k]);
    }
}

size_t Aggregator::numDeferredMerges(const DeferredMerges & deferred)
{
    size_t res = 0;
    for (const auto & pairs : deferred)
        res += pairs.dst_places.size();
    return res;
}

void Aggregator::destroyDeferredMergeSources(DeferredMerges & deferred) const noexcept
{
    for (size_t i = 0; i < deferred.size(); ++i)
    {
        for (auto * src : deferred[i].src_places)
            aggregate_functions[i]->destroy(src);
        deferred[i].dst_places.clear();
        deferred[i].src_places.clear();
    }
}

void Aggregator::mergeDeferredLargeStates(DeferredMerges & deferred, Arena * arena, std::atomic<bool> & is_cancelled, bool destroy_sources) const
{
    for (size_t i = 0; i < deferred.size(); ++i)
    {
        auto & pairs = deferred[i];
        const size_t num_pairs = pairs.dst_places.size();
        if (num_pairs == 0)
            continue;

        /// Group the pairs by destination: a destination repeats once per source it absorbs,
        /// and merging a destination with all its sources in one multi-way pass parallelizes
        /// over the whole group instead of source by source.
        std::vector<size_t> order;

        /// Sources at sorted positions below this index have been destroyed.
        size_t destroyed_prefix = 0;
        try
        {
            /// Built inside the `try`: if the allocation throws, the sources still have to be destroyed.
            order.resize(num_pairs);
            for (size_t j = 0; j < num_pairs; ++j)
                order[j] = j;
            ::sort(order.begin(), order.end(), [&](size_t lhs, size_t rhs) { return std::less<AggregateDataPtr>{}(pairs.dst_places[lhs], pairs.dst_places[rhs]); });

            AggregateDataPtrs places;
            for (size_t group_begin = 0; group_begin < num_pairs;)
            {
                if (is_cancelled.load(std::memory_order_seq_cst))
                    break;

                size_t group_end = group_begin + 1;
                while (group_end < num_pairs && pairs.dst_places[order[group_end]] == pairs.dst_places[order[group_begin]])
                    ++group_end;

                places.clear();
                places.reserve(group_end - group_begin + 1);
                places.push_back(pairs.dst_places[order[group_begin]]);
                for (size_t j = group_begin; j < group_end; ++j)
                    places.push_back(pairs.src_places[order[j]]);

                /// No `parallelizeMergePrepare` here: on a busy pool `parallelizeMergeMulti` merges a single-level destination
                /// source by source, which converting the destination would bypass.
                aggregate_functions[i]->parallelizeMergeMulti(places, *thread_pool, is_cancelled, arena);

                if (destroy_sources)
                {
                    for (size_t j = group_begin; j < group_end; ++j)
                        aggregate_functions[i]->destroy(pairs.src_places[order[j]]);
                }
                destroyed_prefix = group_end;

                group_begin = group_end;
            }
        }
        catch (...)
        {
            if (destroy_sources)
            {
                /// The source hash tables have been detached from these states, so nobody else will destroy them.
                /// If `order` could not be built, nothing has been merged or destroyed yet.
                if (order.size() == num_pairs)
                {
                    for (size_t j = destroyed_prefix; j < num_pairs; ++j)
                        aggregate_functions[i]->destroy(pairs.src_places[order[j]]);
                }
                else
                {
                    for (auto * src : pairs.src_places)
                        aggregate_functions[i]->destroy(src);
                }
                pairs.dst_places.clear();
                pairs.src_places.clear();

                for (size_t k = i + 1; k < deferred.size(); ++k)
                {
                    for (auto * src : deferred[k].src_places)
                        aggregate_functions[k]->destroy(src);
                    deferred[k].dst_places.clear();
                    deferred[k].src_places.clear();
                }
            }
            throw;
        }

        /// Leftover from the cancellation break: the result will be thrown away, only free the states.
        if (destroy_sources)
        {
            for (size_t j = destroyed_prefix; j < num_pairs; ++j)
                aggregate_functions[i]->destroy(pairs.src_places[order[j]]);
        }

        pairs.dst_places.clear();
        pairs.src_places.clear();
    }
}


void Aggregator::mergeAndDestroyRowOrDefer(AggregateDataPtr dst, AggregateDataPtr src, Arena * arena, DeferredMerges * deferred) const
{
    auto is_deferred = [&](size_t i)
    {
        return deferred && aggregate_functions[i]->isAbleToParallelizeMerge()
            && aggregate_functions[i]->isLargeMergePair(dst + offsets_of_aggregate_states[i], src + offsets_of_aggregate_states[i]);
    };

    /// Everything that can throw is done in this loop: the merges and the recording of the deferred pairs. The decision
    /// to defer a pair is taken once, here: a later check could see a destination grown by the serial merge of this
    /// very pair. If something throws, the pairs recorded for this row are removed again, so the source row is still
    /// owned by the source table and is destroyed once, by it.
    size_t i = 0;
    try
    {
        for (; i < params.aggregates_size; ++i)
        {
            if (is_deferred(i))
            {
                auto & pairs = (*deferred)[i];
                pairs.dst_places.reserve(pairs.dst_places.size() + 1);
                pairs.src_places.reserve(pairs.src_places.size() + 1);
                pairs.dst_places.push_back(dst + offsets_of_aggregate_states[i]);
                pairs.src_places.push_back(src + offsets_of_aggregate_states[i]);
            }
            else
                aggregate_functions[i]->merge(dst + offsets_of_aggregate_states[i], src + offsets_of_aggregate_states[i], arena);
        }
    }
    catch (...)
    {
        for (size_t j = 0; j < i; ++j)
        {
            if (isRecordedDeferredPair(deferred, j, src))
            {
                (*deferred)[j].dst_places.pop_back();
                (*deferred)[j].src_places.pop_back();
            }
        }
        throw;
    }

    /// The other source states are destroyed only after every merge of the row succeeded; `destroy` is `noexcept`.
    /// A recorded pair is the last one in its array: its source state is still alive, so no other recorded source
    /// can have the same address.
    for (size_t j = 0; j < params.aggregates_size; ++j)
    {
        if (!isRecordedDeferredPair(deferred, j, src))
            aggregate_functions[j]->destroy(src + offsets_of_aggregate_states[j]);
    }
}

bool Aggregator::isRecordedDeferredPair(const DeferredMerges * deferred, size_t i, ConstAggregateDataPtr src) const
{
    if (!deferred)
        return false;
    const auto & src_places = (*deferred)[i].src_places;
    return !src_places.empty() && src_places.back() == src + offsets_of_aggregate_states[i];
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


void NO_INLINE Aggregator::mergeWithoutKeyDataImpl(
    ManyAggregatedDataVariants & non_empty_data,
    std::atomic<bool> & is_cancelled) const
{
    AggregatedDataVariantsPtr & res = non_empty_data[0];
    AggregatedDataWithoutKey & res_data = res->without_key;

    if (is_simple_count)
    {
        for (size_t result_num = 1, size = non_empty_data.size(); result_num < size; ++result_num)
        {
            AggregatedDataWithoutKey & current_data = non_empty_data[result_num]->without_key;
            getCountState(res_data) += getCountState(current_data);
        }
        return;
    }

    /// Helper to collect aggregate data pointers for all states.
    auto collect_data_vec = [&](size_t aggregate_index)
    {
        VectorWithMemoryTracking<AggregateDataPtr> data_vec;
        data_vec.reserve(non_empty_data.size());
        for (const auto & result : non_empty_data)
            data_vec.emplace_back(result->without_key + offsets_of_aggregate_states[aggregate_index]);
        return data_vec;
    };

    /// Prepare for parallel merge if needed.
    for (size_t i = 0; i < params.aggregates_size; ++i)
    {
        if (aggregate_functions[i]->isParallelizeMergePrepareNeeded())
        {
            auto data_vec = collect_data_vec(i);
            aggregate_functions[i]->parallelizeMergePrepare(data_vec, *thread_pool, is_cancelled);
        }
    }

    /// Merge all aggregation results to the first.
    /// Use batch merge (parallelizeMergeMulti) when parallel merge is supported;
    /// the default implementation falls back to pairwise merge with thread pool.
    for (size_t i = 0; i < params.aggregates_size; ++i)
    {
        if (aggregate_functions[i]->isAbleToParallelizeMerge())
        {
            auto data_vec = collect_data_vec(i);
            aggregate_functions[i]->parallelizeMergeMulti(data_vec, *thread_pool, is_cancelled, res->aggregates_pool);
        }
        else
        {
            for (size_t result_num = 1, size = non_empty_data.size(); result_num < size; ++result_num)
                aggregate_functions[i]->merge(
                    res_data + offsets_of_aggregate_states[i],
                    non_empty_data[result_num]->without_key + offsets_of_aggregate_states[i],
                    res->aggregates_pool);
        }
    }

    /// Destroy source states and null without_key per row to maintain exception safety:
    /// if destruction of one row throws, already-nulled rows won't be double-destroyed during unwind.
    for (size_t result_num = 1, size = non_empty_data.size(); result_num < size; ++result_num)
    {
        for (size_t i = 0; i < params.aggregates_size; ++i)
            aggregate_functions[i]->destroy(non_empty_data[result_num]->without_key + offsets_of_aggregate_states[i]);
        non_empty_data[result_num]->without_key = nullptr;
    }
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
            if (is_cancelled.load(std::memory_order_relaxed))
            {
                destroyDeferredMergeSources(deferred);
                return;
            }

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

/// Not for the variants of `mergeBlocks`: their tables are never merged with each other.
#define M(NAME) \
    template void NO_INLINE Aggregator::mergeSingleLevelDataImpl<decltype(AggregatedDataVariants::NAME)::element_type>( \
        ManyAggregatedDataVariants & non_empty_data, std::atomic<bool> & is_cancelled) const;
    APPLY_FOR_VARIANTS_SINGLE_LEVEL_AGGREGATING_ROWS(M)
#undef M

void Aggregator::mergeSingleLevelDataImplFixedMap(
    ManyAggregatedDataVariants & non_empty_data,
    Arena * arena,
    UInt32 worker_id,
    UInt32 total_worker,
    std::atomic<bool> & is_cancelled) const
{
    if (non_empty_data.empty())
        return;

    AggregatedDataVariantsPtr & first = non_empty_data[0];
    if (first->type == AggregatedDataVariants::Type::key8)
        mergeSingleLevelDataImplFixedMap<decltype(first->key8)::element_type>(non_empty_data, arena, worker_id, total_worker, is_cancelled);
    else if (first->type == AggregatedDataVariants::Type::key16)
        mergeSingleLevelDataImplFixedMap<decltype(first->key16)::element_type>(non_empty_data, arena, worker_id, total_worker, is_cancelled);
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "mergeSingleLevelDataImplFixedMap only supports key8 and key16 variants.");
}

void Aggregator::resetAggregatorExceptFirst(ManyAggregatedDataVariants & data_variants) const
{
    for (size_t i = 1, size = data_variants.size(); i < size; ++i)
        data_variants[i]->aggregator = nullptr;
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

ManyAggregatedDataVariants Aggregator::prepareVariantsToMerge(
    ManyAggregatedDataVariants && data_variants,
    std::atomic<bool> & is_cancelled,
    AdaptiveAggregationSession * adaptive_session,
    bool require_stable_bucket_hash,
    bool hash_table_sizes_are_representative) const
{
    if (data_variants.empty())
        throw Exception(ErrorCodes::EMPTY_DATA_PASSED, "Empty data passed to Aggregator::prepareVariantsToMerge.");

    if (is_cancelled.load(std::memory_order_relaxed))
        return {};

    LOG_TRACE(log, "Merging aggregated data");

    /// Size hints need one complete table per producer. A spill leaves out groups, and several
    /// tables from the same producer can count the same key more than once. The thaw verdict still applies.
    const bool has_sizes = !adaptive_session || (!adaptive_session->has_spilled_tables && adaptive_session->completed_tables.empty());

    /// The completed tables of the producers are merged like their active tables, so the dictionary
    /// indexes of those tables are normalized below as well.
    if (adaptive_session)
    {
        data_variants.append_range(adaptive_session->completed_tables | std::views::as_rvalue);
        adaptive_session->completed_tables.clear();
    }

    /// Dictionary indexes can be merged directly when all initialized variants are index-keyed
    /// and every nonempty variant uses the exact same dictionary. This covers multiple threads
    /// reading one part. If variants came from different parts, or one already uses value keys,
    /// convert all remaining index-key variants to the ordinary value-key method before merging. Bucket
    /// numbers in non-final output must also be based on values: dictionary indexes are local
    /// to a part and cannot be compared after the chunks leave this aggregation step.
    const IColumn * common_dictionary = nullptr;
    /// An initialized zero-row two-level method still promotes the other methods below, so it
    /// must force normalization when those bucket numbers will leave this aggregation step.
    /// The adaptive bucket merge folds every table into a value-keyed destination (see
    /// `createAdaptiveMergeDestination`), so it needs value keys too. It is taken when some
    /// producer froze or spilled a table, or when the merge prunes by the top-K (see `merge_by_buckets`).
    bool can_merge_dictionary_indexes = (!adaptive_session || !adaptive_session->merge_by_buckets)
        && (!require_stable_bucket_hash
            || std::ranges::none_of(
                data_variants,
                [](const auto & data)
                {
                    return data->type == AggregatedDataVariants::Type::low_cardinality_single_dictionary_two_level;
                }));
    for (const auto & data : data_variants)
    {
        if (data->empty())
            continue;

        /// A spill leaves an initialized index-key table with no keyed rows and no dictionary.
        /// It does not constrain the shared-dictionary comparison; the stable-bucket check above
        /// handles the type of an empty two-level table separately. Initialized value-key tables
        /// still participate in the final merge even with no keys, so they must force normalization.
        if (data->isSingleLowCardinalityDictionary() && data->sizeWithoutOverflowRow() == 0)
            continue;

        const IColumn * dictionary = getSingleLowCardinalityDictionary(*data);
        if (!dictionary || (common_dictionary && common_dictionary != dictionary))
        {
            can_merge_dictionary_indexes = false;
            break;
        }
        common_dictionary = dictionary;
    }

    if (!can_merge_dictionary_indexes)
    {
        using Type = AggregatedDataVariants::Type;

        /// Different dictionaries require value re-keying before the final merge, but variants
        /// bound to the same dictionary can first merge by their UInt64 indexes. Besides making
        /// that merge cheaper, this ensures every distinct dictionary value is materialized only
        /// once per dictionary instead of once per reader stream.
        struct DictionaryIndexMergeGroup
        {
            ManyAggregatedDataVariants variants;
            Arenas merge_arenas;
            bool is_two_level = false;
            size_t rows_before = 0;
        };

        std::vector<DictionaryIndexMergeGroup> dictionary_groups;
        /// Aggregate functions which parallelize state merges need this same pool. Leave those
        /// on the established merge path instead of occupying the pool with outer bucket tasks.
        if (can_reorder_dictionary_aggregation
            && params.max_rows_to_group_by == 0
            && !params.top_k
            && !params.overflow_row
            && std::ranges::none_of(
                aggregate_functions,
                [](const auto * function) { return function->isAbleToParallelizeMerge(); })
            && (!adaptive_session || !adaptive_session->merge_by_buckets))
        {
            std::unordered_map<const IColumn *, size_t> group_by_dictionary;
            for (auto & data : data_variants)
            {
                if (!data->isSingleLowCardinalityDictionary() || data->sizeWithoutOverflowRow() == 0)
                    continue;

                const IColumn * dictionary = getSingleLowCardinalityDictionary(*data);
                if (!dictionary)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Single-dictionary aggregation method has no dictionary");

                auto [it, inserted] = group_by_dictionary.try_emplace(dictionary, dictionary_groups.size());
                if (inserted)
                    dictionary_groups.emplace_back();
                dictionary_groups[it->second].variants.push_back(data);
            }

            for (auto & group : dictionary_groups)
            {
                if (is_cancelled.load(std::memory_order_relaxed))
                    return {};

                if (group.variants.size() < 2)
                    continue;

                ::sort(
                    group.variants.begin(),
                    group.variants.end(),
                    [](const auto & lhs, const auto & rhs)
                    {
                        return lhs->sizeWithoutOverflowRow() > rhs->sizeWithoutOverflowRow();
                    });

                for (const auto & variant : group.variants)
                    group.rows_before += variant->sizeWithoutOverflowRow();
                group.is_two_level = std::ranges::any_of(
                    group.variants,
                    [](const auto & variant) { return variant->isTwoLevel(); });

                if (group.is_two_level)
                {
                    for (auto & variant : group.variants)
                        if (!variant->isTwoLevel())
                            variant->convertToTwoLevel();
                }

                const auto expected_type = group.is_two_level
                    ? Type::low_cardinality_single_dictionary_two_level
                    : Type::low_cardinality_single_dictionary;
                auto & destination = *group.variants.front();
                for (size_t i = 1; i < group.variants.size(); ++i)
                {
                    auto & source = *group.variants[i];
                    if (source.type != expected_type)
                        throw Exception(
                            ErrorCodes::CANNOT_MERGE_DIFFERENT_AGGREGATED_DATA_VARIANTS,
                            "Cannot merge different single-dictionary aggregation variants");
                    destination.aggregates_pools.insert(
                        destination.aggregates_pools.end(),
                        source.aggregates_pools.begin(),
                        source.aggregates_pools.end());
                    destination.top_k_heap_ever_rejected |= source.topKHeapEverRejected();
                }
            }
        }

        std::vector<DictionaryIndexMergeGroup *> dictionary_groups_to_merge;
        size_t dictionary_merge_tasks = 0;
        size_t dictionary_variants_before_merge = 0;
        size_t dictionary_rows_before_merge = 0;
        for (auto & group : dictionary_groups)
        {
            if (group.variants.size() < 2)
                continue;
            dictionary_groups_to_merge.push_back(&group);
            dictionary_variants_before_merge += group.variants.size();
            dictionary_rows_before_merge += group.rows_before;
            dictionary_merge_tasks += group.is_two_level
                ? decltype(AggregatedDataVariants::low_cardinality_single_dictionary_two_level)::element_type::Data::NUM_BUCKETS
                : 1;
        }

        if (!dictionary_groups_to_merge.empty())
        {
            constexpr size_t max_parallel_dictionary_merges = 16;
            const size_t num_dictionary_merge_workers
                = std::min({params.max_threads, dictionary_merge_tasks, max_parallel_dictionary_merges});
            for (auto * group : dictionary_groups_to_merge)
            {
                auto & destination = *group->variants.front();
                group->merge_arenas.reserve(num_dictionary_merge_workers);
                for (size_t i = 0; i < num_dictionary_merge_workers; ++i)
                {
                    group->merge_arenas.push_back(std::make_shared<Arena>());
                    destination.aggregates_pools.push_back(group->merge_arenas.back());
                }
                destination.aggregates_pool = group->merge_arenas.front().get();
            }

            struct DictionaryMergeTask
            {
                DictionaryIndexMergeGroup * group;
                Int32 bucket;
            };
            std::vector<DictionaryMergeTask> merge_tasks;
            merge_tasks.reserve(dictionary_merge_tasks);
            for (auto * group : dictionary_groups_to_merge)
            {
                if (group->is_two_level)
                {
                    constexpr size_t num_buckets
                        = decltype(AggregatedDataVariants::low_cardinality_single_dictionary_two_level)::element_type::Data::NUM_BUCKETS;
                    for (size_t bucket = 0; bucket < num_buckets; ++bucket)
                        merge_tasks.push_back({group, static_cast<Int32>(bucket)});
                }
                else
                {
                    merge_tasks.push_back({group, -1});
                }
            }

            std::atomic<size_t> next_merge_task = 0;
            auto merge_worker = [&](size_t worker_id)
            {
                while (!is_cancelled.load(std::memory_order_relaxed))
                {
                    const size_t task_index = next_merge_task.fetch_add(1);
                    if (task_index >= merge_tasks.size())
                        break;

                    auto & task = merge_tasks[task_index];
                    if (task.bucket >= 0)
                    {
                        mergeBucketImpl<
                            decltype(AggregatedDataVariants::low_cardinality_single_dictionary_two_level)::element_type>(
                            task.group->variants,
                            task.bucket,
                            task.group->merge_arenas[worker_id].get(),
                            is_cancelled);
                    }
                    else
                    {
                        mergeSingleLevelDataImpl<
                            decltype(AggregatedDataVariants::low_cardinality_single_dictionary)::element_type>(
                            task.group->variants,
                            is_cancelled);
                    }

                    if (FailPointInjection::hasAnyFailPointBeenRegistered())
                        FailPointInjection::pauseFailPoint(FailPoints::dictionary_aggregation_after_merge_task);
                }
            };

            if (num_dictionary_merge_workers == 1)
            {
                merge_worker(0);
            }
            else
            {
                ThreadPoolCallbackRunnerLocal<void> runner(*thread_pool, ThreadName::AGGREGATOR_POOL);
                /// Track every accepted task; `runner` waits before `merge_worker` and its captured state are destroyed.
                runner.reserve(num_dictionary_merge_workers);
                for (size_t i = 0; i < num_dictionary_merge_workers; ++i)
                    runner.enqueueAndKeepTrack([&, i]() { merge_worker(i); }, Priority{});
                runner.waitForAllToFinishAndRethrowFirstError();
            }

            /// A cancelled merge can leave source buckets untouched. Keep their destructor
            /// ownership instead of treating those sources as fully merged below.
            if (is_cancelled.load(std::memory_order_relaxed))
                return {};

            size_t dictionary_rows_after_merge = 0;
            std::unordered_set<const AggregatedDataVariants *> merged_sources;
            for (auto * group : dictionary_groups_to_merge)
            {
                dictionary_rows_after_merge += group->variants.front()->sizeWithoutOverflowRow();
                for (size_t i = 1; i < group->variants.size(); ++i)
                {
                    group->variants[i]->aggregator = nullptr;
                    merged_sources.insert(group->variants[i].get());
                }
            }

            ManyAggregatedDataVariants merged_data_variants;
            merged_data_variants.reserve(data_variants.size() - merged_sources.size());
            for (auto & data : data_variants)
                if (!merged_sources.contains(data.get()))
                    merged_data_variants.push_back(std::move(data));
            data_variants = std::move(merged_data_variants);
            hash_table_sizes_are_representative = false;

            LOG_TRACE(
                log,
                "Merged {} single-dictionary variants in {} dictionary groups by index into {} variants: {} rows to {} rows",
                dictionary_variants_before_merge,
                dictionary_groups_to_merge.size(),
                dictionary_groups_to_merge.size(),
                dictionary_rows_before_merge,
                dictionary_rows_after_merge);
        }

        if (is_cancelled.load(std::memory_order_relaxed))
            return {};

        /// Large two-level index tables otherwise form an indivisible normalization task. Move
        /// their already-independent source buckets into smaller variants so the existing worker
        /// queue can balance the compaction and value re-keying work. Each shard gets a separate
        /// current arena for destination keys while retaining the source aggregate-state arenas.
        const bool can_split_normalization
            = !params.top_k
            && !params.overflow_row
            && canUseSingleLowCardinalityDictionary(method_chosen);
        constexpr size_t max_normalization_shards = 8;
        if (can_split_normalization && params.max_threads > 1)
        {
            size_t target_rows_per_normalization_shard = 200'000;
            fiu_do_on(FailPoints::dictionary_aggregation_small_normalization_shards,
            {
                target_rows_per_normalization_shard = 32;
            });

            ManyAggregatedDataVariants sharded_data;
            sharded_data.reserve(data_variants.size());
            /// Keep the caller's entries non-null until the replacement is complete: allocating
            /// shards or growing `sharded_data` can throw, and `ManyAggregatedData` still owns them.
            for (const auto & data : data_variants)
            {
                const size_t rows = data->sizeWithoutOverflowRow();
                const bool can_split_variant
                    = data->type == Type::low_cardinality_single_dictionary_two_level
                    && data->without_key == nullptr
                    && data->adaptive_merge_bucket_arenas.empty()
                    && rows > target_rows_per_normalization_shard;
                if (!can_split_variant)
                {
                    sharded_data.push_back(data);
                    continue;
                }

                size_t num_shards = std::bit_ceil(
                    (rows + target_rows_per_normalization_shard - 1) / target_rows_per_normalization_shard);
                num_shards = std::min(num_shards, max_normalization_shards);
                std::vector<AggregatedDataVariantsPtr> shards(num_shards);
                shards[0] = data;
                auto & source_method = *shards[0]->low_cardinality_single_dictionary_two_level;
                const auto source_aggregate_pools = shards[0]->aggregates_pools;
                auto assign_arenas = [&](AggregatedDataVariants & destination)
                {
                    destination.aggregates_pools = source_aggregate_pools;
                    destination.aggregates_pools.push_back(std::make_shared<Arena>());
                    destination.aggregates_pool = destination.aggregates_pools.back().get();
                };
                assign_arenas(*shards[0]);
                for (size_t shard = 1; shard < num_shards; ++shard)
                {
                    shards[shard] = std::make_shared<AggregatedDataVariants>();
                    auto & destination = shards[shard];
                    destination->aggregator = this;
                    assign_arenas(*destination);
                    destination->init(Type::low_cardinality_single_dictionary_two_level);
                    destination->keys_size = shards[0]->keys_size;
                    destination->key_sizes = shards[0]->key_sizes;
                    destination->low_cardinality_single_dictionary_two_level->dictionary = source_method.dictionary;
                }

                for (size_t bucket = 0; bucket < AggregatedDataWithUInt64KeyTwoLevel::NUM_BUCKETS; ++bucket)
                {
                    const size_t shard = bucket % num_shards;
                    if (shard != 0)
                    {
                        auto & destination_method = *shards[shard]->low_cardinality_single_dictionary_two_level;
                        destination_method.data.impls[bucket] = std::move(source_method.data.impls[bucket]);
                    }
                }

                fiu_do_on(FailPoints::dictionary_aggregation_throw_after_normalization_split,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure after splitting dictionary aggregation buckets");
                });

                for (auto & shard : shards)
                    sharded_data.push_back(std::move(shard));
                hash_table_sizes_are_representative = false;
            }

            data_variants = std::move(sharded_data);
        }

        if (is_cancelled.load(std::memory_order_relaxed))
            return {};

        std::vector<AggregatedDataVariants *> variants_to_normalize;
        size_t rows_to_normalize = 0;
        for (auto & data : data_variants)
        {
            if (!data->isSingleLowCardinalityDictionary())
                continue;

            variants_to_normalize.push_back(data.get());
            rows_to_normalize += data->sizeWithoutOverflowRow();
        }

        /// Re-keying keeps the source and destination hash tables alive at the same time. A
        /// fixed worker limit bounds the transient memory and contention independently of the
        /// number of reader streams.
        constexpr size_t min_rows_for_parallel_normalization = 100'000;
        constexpr size_t max_parallel_normalizations = 16;
        if (variants_to_normalize.size() > 1
            && params.max_threads > 1
            && rows_to_normalize >= min_rows_for_parallel_normalization)
        {
            /// Process the largest variants first to minimize the tail after most workers have
            /// exhausted the shared queue.
            ::sort(
                variants_to_normalize.begin(),
                variants_to_normalize.end(),
                [](const auto * lhs, const auto * rhs)
                {
                    return lhs->sizeWithoutOverflowRow() > rhs->sizeWithoutOverflowRow();
                });

            std::atomic<size_t> next_variant = 0;
            auto normalizer = [this, &variants_to_normalize, &next_variant, &is_cancelled]
            {
                while (!is_cancelled.load(std::memory_order_relaxed))
                {
                    const size_t index = next_variant.fetch_add(1);
                    if (index >= variants_to_normalize.size())
                        break;
                    normalizeSingleLowCardinalityDictionary(*variants_to_normalize.at(index), &is_cancelled);

                    if (FailPointInjection::hasAnyFailPointBeenRegistered())
                        FailPointInjection::pauseFailPoint(FailPoints::dictionary_aggregation_after_normalize_task);
                }
            };

            ThreadPoolCallbackRunnerLocal<void> runner(*thread_pool, ThreadName::AGGREGATOR_POOL);
            const size_t num_threads
                = std::min({params.max_threads, variants_to_normalize.size(), max_parallel_normalizations});
            /// Track every accepted task. On an enqueue exception, `runner` waits for running
            /// tasks before the locals captured by `normalizer` are destroyed.
            runner.reserve(num_threads);
            for (size_t i = 0; i < num_threads; ++i)
                runner.enqueueAndKeepTrack([normalizer]() { normalizer(); }, Priority{});
            runner.waitForAllToFinishAndRethrowFirstError();
        }
        else
        {
            for (auto * data : variants_to_normalize)
            {
                if (is_cancelled.load(std::memory_order_relaxed))
                    return {};

                normalizeSingleLowCardinalityDictionary(*data, &is_cancelled);

                if (FailPointInjection::hasAnyFailPointBeenRegistered())
                    FailPointInjection::pauseFailPoint(FailPoints::dictionary_aggregation_after_normalize_task);
            }
        }

        if (is_cancelled.load(std::memory_order_relaxed))
            return {};
    }

    /// Dictionary shards do not have one representative table per producer either, while size
    /// hints are interpreted that way: keep the previous sizes instead of feeding shard sizes back.
    updateStatistics(
        has_sizes && hash_table_sizes_are_representative ? &data_variants : nullptr,
        adaptive_session ? adaptiveStagingVerdict(*adaptive_session) : std::nullopt,
        params.stats_collecting_params);

    ManyAggregatedDataVariants non_empty_data;
    non_empty_data.reserve(data_variants.size());
    /// A frozen adaptive producer can stage every row outside its local table. Keep its
    /// initialized method as the destination for draining that staged backlog.
    for (auto & data : data_variants)
        if (!data->empty())
            non_empty_data.push_back(data);

    if (non_empty_data.empty())
        return {};

    if (non_empty_data.size() > 1)
    {
        /// Sort the states in descending order so that the merge is more efficient (since all states are merged into the first).
        ::sort(non_empty_data.begin(), non_empty_data.end(),
            [](const AggregatedDataVariantsPtr & lhs, const AggregatedDataVariantsPtr & rhs)
            {
                return lhs->sizeWithoutOverflowRow() > rhs->sizeWithoutOverflowRow();
            });
    }

    /// If at least one of the options is two-level, then convert all the options into two-level ones, if there are not such.
    /// Note - perhaps it would be more optimal not to convert single-level versions before the merge, but merge them separately, at the end.
    /// The adaptive bucket merge reads every source by bucket: a two-level table through its buckets, a
    /// single-level one through its cell index. So it converts the single-level tables without an index, also
    /// when no table is two-level.
    const bool bucket_merge = adaptive_session && adaptive_session->merge_by_buckets;

    bool has_at_least_one_two_level = false;
    for (const auto & variant : non_empty_data)
    {
        if (variant->isTwoLevel())
        {
            has_at_least_one_two_level = true;
            break;
        }
    }

    if (has_at_least_one_two_level || bucket_merge)
    {
        std::vector<AggregatedDataVariants *> variants_to_convert;
        for (auto & variant : non_empty_data)
            if (!variant->isTwoLevel() && !(bucket_merge && variant->hasCellIndex()))
                variants_to_convert.push_back(variant.get());

        /// Convert in parallel. Initializing a two-level variant allocates and zeroes 256 bucket
        /// tables, and there is one variant per query thread, so a sequential loop here costs
        /// hundreds of milliseconds on machines with many cores, dominating short aggregation
        /// queries whose states crossed `group_by_two_level_threshold_bytes` mid-scan
        /// (https://github.com/ClickHouse/ClickHouse/issues/114640).
        /// `convertToTwoLevel` keeps both hash tables alive while copying. Restrict the parallel
        /// path to small hash tables and use a small fixed worker limit. This bounds the
        /// additional copy memory independently of the number of query threads.
        constexpr size_t max_rows_for_parallel_two_level_conversion = 1 << 14;
        constexpr size_t max_parallel_two_level_conversions = 4;
        const bool are_all_variants_small = std::ranges::all_of(
            variants_to_convert,
            [](const auto * variant) { return variant->sizeWithoutOverflowRow() <= max_rows_for_parallel_two_level_conversion; });

        if (variants_to_convert.size() > 1 && params.max_threads > 1 && are_all_variants_small)
        {
            std::atomic<size_t> next_variant_to_convert = 0;
            auto converter = [&variants_to_convert, &next_variant_to_convert]()
            {
                while (true)
                {
                    const size_t i = next_variant_to_convert.fetch_add(1);
                    if (i >= variants_to_convert.size())
                        break;
                    variants_to_convert[i]->convertToTwoLevel();
                }
            };

            ThreadPoolCallbackRunnerLocal<void> runner(*thread_pool, ThreadName::AGGREGATOR_POOL);
            const size_t threads = std::min({params.max_threads, variants_to_convert.size(), max_parallel_two_level_conversions});
            /// Reserve the tracking slots before scheduling: otherwise `enqueueAndKeepTrack` could throw after the pool
            /// has accepted a job, and nothing would wait for that job while it uses `converter` by reference.
            runner.reserve(threads - 1);
            try
            {
                for (size_t i = 0; i < threads - 1; ++i)
                    runner.enqueueAndKeepTrack(converter, Priority{});
                converter();
            }
            catch (...) // Ok: wait for parallel tasks to finish before rethrowing
            {
                runner.waitForAllToFinishAndRethrowFirstError();
                /// A failure to schedule must not leave some variants unconverted.
                throw;
            }
            runner.cancelScheduledAndWaitForStartedAndRethrowFirstError();
        }
        else
        {
            for (auto * variant : variants_to_convert)
                variant->convertToTwoLevel();
        }
    }

    /// The adaptive merge drains the staged records and folds the cells of every table, the largest one's included,
    /// into a fresh destination table one partition unit at a time (see `mergeAndConvertAdaptiveBucket`), so the
    /// destination goes in front of the tables and takes over their arenas, as the largest table does otherwise. It reads
    /// the cells of a bucket from a two-level table's bucket, or from the cell index of a single-level one, which its
    /// producer built (see `finishAdaptiveProducer`).
    if (bucket_merge)
        non_empty_data.insert(non_empty_data.begin(), createAdaptiveMergeDestination());

    AggregatedDataVariantsPtr & first = non_empty_data[0];

    /// The destination must retain every source arena, but normalization shards can share them.
    /// Keep each arena only once: final merge workers allocate through `aggregates_pools[thread]`.
    /// Build the replacement separately so an allocation failure leaves all ownership intact.
    Arenas merged_pools;
    std::unordered_set<Arena *> seen_pools;
    for (const auto & data : non_empty_data)
    {
        const bool indexed_source_of_destination = bucket_merge && data->hasCellIndex()
            && convertToTwoLevelTypeIfPossible(data->type) == first->type;
        if (first->type != data->type && !indexed_source_of_destination)
            throw Exception(ErrorCodes::CANNOT_MERGE_DIFFERENT_AGGREGATED_DATA_VARIANTS, "Cannot merge different aggregated data variants.");

        for (const auto & pool : data->aggregates_pools)
            if (seen_pools.insert(pool.get()).second)
                merged_pools.push_back(pool);
    }
    first->aggregates_pools = std::move(merged_pools);

    /// The bucket merge frees the tables itself once its last bucket merged (see `releaseAdaptiveMergeSources`), so it
    /// takes them over. The other merges only share them: their caller frees them, the large ones in parallel (see
    /// `ManyAggregatedData`).
    if (bucket_merge)
        data_variants.clear();

    return non_empty_data;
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
                aggregate_columns_data[j].data(),
                (*deferred_ptr)[j].dst_places,
                (*deferred_ptr)[j].src_places,
                aggregates_pool);
        else
            aggregate_functions[j]->mergeBatch(
                row_begin,
                row_end,
                places.get(),
                offsets_of_aggregate_states[j],
                aggregate_columns_data[j].data(),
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
        const auto & other_aggregated_counts = aggregate_columns_data[0];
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

    auto merge_variant = [&](auto & state)
    {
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
    };

    if (use_cache)
    {
        State state(key_columns, key_sizes, state_cache, {row_begin, row_end});
        ColumnsHashing::dispatchLowCardinalityDictionaryIndex(state, merge_variant);
        consecutive_keys_cache_stats.update(row_end - row_begin, state.getCacheMissesSinceLastReset());
    }
    else
    {
        StateNoCache state(key_columns, key_sizes, state_cache, {row_begin, row_end});
        ColumnsHashing::dispatchLowCardinalityDictionaryIndex(state, merge_variant);
    }
}


void NO_INLINE Aggregator::mergeBlockWithoutKeyStreamsImpl(
    const Columns & columns,
    size_t rows,
    AggregatedDataVariants & result,
    std::atomic<bool> & is_cancelled) const
{
    AggregateColumnsConstData aggregate_columns = makeAggregateColumnsData(columns, params.keys_size, params.aggregates_size);
    mergeWithoutKeyStreamsImpl(result, 0, rows, aggregate_columns, is_cancelled);
}

void NO_INLINE Aggregator::mergeWithoutKeyStreamsImpl(
    AggregatedDataVariants & result,
    size_t row_begin,
    size_t row_end,
    const AggregateColumnsConstData & aggregate_columns_data,
    std::atomic<bool> & is_cancelled) const
{
    using namespace CurrentMetrics;

    AggregatedDataWithoutKey & res = result.without_key;
    if (!res)
    {
        AggregateDataPtr place = result.aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
        createAggregateStates(place);
        res = place;
    }

    if (is_simple_count)
    {
        chassert(aggregate_columns_data.size() == 1);
        const auto & other_aggregated_counts = aggregate_columns_data[0];
        for (size_t row = row_begin; row < row_end; ++row)
            getCountState(res) += getCountState(other_aggregated_counts[row]);

        return;
    }

    for (size_t row = row_begin; row < row_end; ++row)
    {
        /// Adding Values
        for (size_t i = 0; i < params.aggregates_size; ++i)
        {
            if (aggregate_functions[i]->isParallelizeMergePrepareNeeded())
            {
                AggregateDataPtrs data_vec{res + offsets_of_aggregate_states[i], aggregate_columns_data[i][row]};
                aggregate_functions[i]->parallelizeMergePrepare(data_vec, *thread_pool, is_cancelled);
            }

            if (aggregate_functions[i]->isAbleToParallelizeMerge() && aggregate_functions[i]->isParallelizeMergePrepareNeeded())
            {
                AggregateDataPtrs places{res + offsets_of_aggregate_states[i], aggregate_columns_data[i][row]};
                aggregate_functions[i]->parallelizeMergeMulti(places, *thread_pool, is_cancelled, result.aggregates_pool);
            }
            else if (aggregate_functions[i]->isAbleToParallelizeMerge())
                aggregate_functions[i]->merge(
                    res + offsets_of_aggregate_states[i], aggregate_columns_data[i][row], *thread_pool, is_cancelled, result.aggregates_pool);
            else
                aggregate_functions[i]->merge(
                    res + offsets_of_aggregate_states[i], aggregate_columns_data[i][row], result.aggregates_pool);
        }
    }
}


bool Aggregator::mergeOnBlock(const Columns & columns, size_t rows, bool is_overflows, AggregatedDataVariants & result, bool & no_more_keys, std::atomic<bool> & is_cancelled) const
{
    /// `result` will destroy the states of aggregate functions in the destructor
    result.aggregator = this;

    /// How to perform the aggregation?
    if (result.empty())
    {
        result.init(method_chosen);
        result.keys_size = params.keys_size;
        result.key_sizes = key_sizes;
        LOG_TRACE(log, "Aggregation method: {}", result.getMethodName());
    }

    if ((params.overflow_row || result.type == AggregatedDataVariants::Type::without_key) && !result.without_key)
    {
        AggregateDataPtr place = result.aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
        createAggregateStates(place);
        result.without_key = place;
    }

    if (result.type == AggregatedDataVariants::Type::without_key || is_overflows)
        mergeBlockWithoutKeyStreamsImpl(columns, rows, result, is_cancelled);
#define M(NAME, IS_TWO_LEVEL) \
    else if (result.type == AggregatedDataVariants::Type::NAME) mergeStreamsImpl( \
        columns, \
        rows, \
        result.aggregates_pool, \
        *result.NAME, \
        result.NAME->data, \
        aggregation_state_cache, \
        result.without_key, \
        result.consecutive_keys_cache_stats, \
        no_more_keys, \
        is_cancelled);

    APPLY_FOR_AGGREGATED_VARIANTS(M)
#undef M
    else if (result.type != AggregatedDataVariants::Type::without_key)
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");

    size_t result_size = result.sizeWithoutOverflowRow();
    Int64 current_memory_usage = getCurrentQueryMemoryUsage();

    /// Here all the results in the sum are taken into account, from different threads.
    auto result_size_bytes = current_memory_usage - memory_usage_before_aggregation;

    bool worth_convert_to_two_level
        = params.reachesTwoLevelThreshold(result_size, static_cast<size_t>(std::max<Int64>(result_size_bytes, 0)));

    /** Converting to a two-level data structure.
      * It allows you to make, in the subsequent, an effective merge - either economical from memory or parallel.
      */
    if (result.isConvertibleToTwoLevel() && worth_convert_to_two_level)
        result.convertToTwoLevel();

    /// Checking the constraints; a rebuild or re-seed of the kept keys is not a new overflow.
    bool rebuild_no_more_keys = true;
    if (!checkLimits(result_size, result.kept_keys_rebuild_in_progress ? rebuild_no_more_keys : no_more_keys))
        return false;

    /** Flush data to disk if too much RAM is consumed.
      * Data can only be flushed to disk if a two-level aggregation structure is used.
      * With the kept-keys cutoff armed, the spill either abandons the cutoff (before the freeze)
      * or re-seeds the kept keys into the emptied table (after it); see
      * `spillAllowedUnderKeptKeysCutoff` and `reseedKeptKeysAfterSpill`.
      */
    bool reached_spill_floor = reachedSpillFloor(params.min_bytes_before_external_group_by, result);
    if (params.max_bytes_before_external_group_by
        && result.isTwoLevel()
        && current_memory_usage > static_cast<Int64>(params.max_bytes_before_external_group_by)
        && worth_convert_to_two_level
        && reached_spill_floor
        && spillAllowedUnderKeptKeysCutoff(no_more_keys, result))
    {
        writeToTemporaryFile(result, getTemporaryFileReserveSize(result.memoryUsage(), params.min_free_disk_space), /*capture_kept_keys_seed=*/keepsKeysAcrossSpills());
        reseedKeptKeysAfterSpill(result);
    }

    return true;
}


void Aggregator::mergeBlocks(BucketToChunks bucket_to_chunks, AggregatedDataVariants & result, std::atomic<bool> & is_cancelled)
{
    if (bucket_to_chunks.empty())
        return;

    UInt64 total_input_rows = 0;
    for (auto & bucket : bucket_to_chunks)
        for (auto & agg_chunk : bucket.second)
            total_input_rows += agg_chunk.chunk.getNumRows();

    /** `minus one` means the absence of information about the bucket
      * - in the case of single-level aggregation, as well as for blocks with "overflowing" values.
      * If there is at least one block with a bucket number greater or equal than zero, then there was a two-level aggregation.
      */
    auto max_bucket = bucket_to_chunks.rbegin()->first;
    bool has_two_level = max_bucket >= 0;

    if (has_two_level)
    {
    #define M(NAME) \
        if (method_chosen == AggregatedDataVariants::Type::NAME) \
            method_chosen = AggregatedDataVariants::Type::NAME ## _two_level;

        APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)

    #undef M
    }

    /// result will destroy the states of aggregate functions in the destructor
    result.aggregator = this;

    result.init(method_chosen);
    result.keys_size = params.keys_size;
    result.key_sizes = key_sizes;

    bool has_blocks_with_unknown_bucket = bucket_to_chunks.contains(-1);

    /// First, parallel the merge for the individual buckets. Then we continue merge the data not allocated to the buckets.
    if (has_two_level)
    {
        /** In this case, no_more_keys is not supported due to the fact that
          *  from different threads it is difficult to update the general state for "other" keys (overflows).
          * That is, the keys in the end can be significantly larger than max_rows_to_group_by.
          */

        LOG_TRACE(log, "Merging partially aggregated two-level data.");

        std::atomic<UInt32> next_bucket_to_merge = 0;

        auto merge_bucket = [&bucket_to_chunks, &result, &is_cancelled, &next_bucket_to_merge, max_bucket, this](Arena * aggregates_pool)
        {
            while (true)
            {
                const Int32 bucket = next_bucket_to_merge.fetch_add(1);

                if (bucket > max_bucket)
                    break;

                if (!bucket_to_chunks.contains(bucket))
                    continue;

                if (is_cancelled.load())
                    return;

                /// Large states of all chunks of the bucket are merged together after the last chunk.
                DeferredMerges deferred;
                if (worthDeferringLargeMerges())
                    deferred.resize(params.aggregates_size);
                DeferredMerges * deferred_ptr = deferred.empty() ? nullptr : &deferred;
                std::vector<Columns> columns_with_deferred_sources;

                for (auto & agg_chunk : bucket_to_chunks[bucket])
                {
                    /// Copy to avoid race.
                    auto consecutive_keys_cache_stats_copy = result.consecutive_keys_cache_stats;
                    size_t chunk_rows = agg_chunk.chunk.getNumRows();
                    auto chunk_columns = agg_chunk.chunk.detachColumns();
                    const size_t num_deferred_before = numDeferredMerges(deferred);
                #define M(NAME) \
                    else if (result.type == AggregatedDataVariants::Type::NAME) \
                        mergeStreamsImpl(chunk_columns, chunk_rows, aggregates_pool, *result.NAME, result.NAME->data.impls[bucket], aggregation_state_cache, nullptr, consecutive_keys_cache_stats_copy, false, is_cancelled, nullptr, deferred_ptr);

                    if (false) {} // NOLINT
                        APPLY_FOR_VARIANTS_TWO_LEVEL(M)
                #undef M
                    else
                        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");

                    /// The deferred source states live in the chunk's aggregate columns.
                    if (numDeferredMerges(deferred) != num_deferred_before)
                        columns_with_deferred_sources.push_back(std::move(chunk_columns));
                }

                if (deferred_ptr)
                    mergeDeferredLargeStates(deferred, aggregates_pool, is_cancelled, /*destroy_sources=*/ false);
            }
        };

        /// TODO Make a custom threshold.
        const bool use_thread_pool = params.max_threads > 1 && total_input_rows > 100000;

        if (use_thread_pool)
        {
            /// Not `thread_pool`: merging large states (e.g. `uniqExact`) inside `merge_bucket` schedules jobs on
            /// `thread_pool` and waits for them. If `merge_bucket` ran on `thread_pool` too, it could occupy all its
            /// threads and all its queue slots, and the nested jobs could never be scheduled.
            ThreadPool merge_bucket_pool(
                CurrentMetrics::AggregatorThreads,
                CurrentMetrics::AggregatorThreadsActive,
                CurrentMetrics::AggregatorThreadsScheduled,
                params.max_threads - 1);
            ThreadPoolCallbackRunnerLocal<void> runner(merge_bucket_pool, ThreadName::AGGREGATOR_POOL);
            runner.reserve(params.max_threads - 1);
            try
            {
                for (size_t i = 0; i < params.max_threads - 1; ++i)
                {
                    result.aggregates_pools.push_back(std::make_shared<Arena>());
                    Arena * aggregates_pool = result.aggregates_pools.back().get();
                    /// merge_bucket is passed by reference and it also has references as arguments
                    /// This is fine as runner has a narrower scope than those references and its destructor will be called first
                    runner.enqueueAndKeepTrack([&merge_bucket, aggregates_pool]() { merge_bucket(aggregates_pool); });
                }
                result.aggregates_pools.push_back(std::make_shared<Arena>());
                merge_bucket(result.aggregates_pools.back().get());
            }
            catch (...)
            {
                is_cancelled.store(true);
                throw;
            }
            runner.waitForAllToFinishAndRethrowFirstError();
        }
        else
        {
            result.aggregates_pools.push_back(std::make_shared<Arena>());
            Arena * aggregates_pool = result.aggregates_pools.back().get();
            merge_bucket(aggregates_pool);
        }

        LOG_TRACE(log, "Merged partially aggregated two-level data.");
    }

    if (has_blocks_with_unknown_bucket)
    {
        LOG_TRACE(log, "Merging partially aggregated single-level data.");

        bool no_more_keys = false;

        /// Large states of all chunks are merged together after the last chunk.
        DeferredMerges deferred;
        if (worthDeferringLargeMerges())
            deferred.resize(params.aggregates_size);
        DeferredMerges * deferred_ptr = deferred.empty() ? nullptr : &deferred;
        std::vector<Columns> columns_with_deferred_sources;

        auto & chunks = bucket_to_chunks[-1];
        for (auto & agg_chunk : chunks)
        {
            if (!checkLimits(result.sizeWithoutOverflowRow(), no_more_keys))
                break;

            size_t chunk_rows = agg_chunk.chunk.getNumRows();
            auto chunk_columns = agg_chunk.chunk.detachColumns();
            const size_t num_deferred_before = numDeferredMerges(deferred);

            if (result.type == AggregatedDataVariants::Type::without_key || agg_chunk.is_overflows)
                mergeBlockWithoutKeyStreamsImpl(chunk_columns, chunk_rows, result, is_cancelled);

        #define M(NAME, IS_TWO_LEVEL) \
            else if (result.type == AggregatedDataVariants::Type::NAME) \
                mergeStreamsImpl(chunk_columns, chunk_rows, result.aggregates_pool, *result.NAME, result.NAME->data, aggregation_state_cache, result.without_key, result.consecutive_keys_cache_stats, no_more_keys, is_cancelled, nullptr, deferred_ptr);

            APPLY_FOR_AGGREGATED_VARIANTS(M)
        #undef M
            else if (result.type != AggregatedDataVariants::Type::without_key)
                throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");

            /// The deferred source states live in the chunk's aggregate columns.
            if (numDeferredMerges(deferred) != num_deferred_before)
                columns_with_deferred_sources.push_back(std::move(chunk_columns));
        }

        if (deferred_ptr)
            mergeDeferredLargeStates(deferred, result.aggregates_pool, is_cancelled, /*destroy_sources=*/ false);

        LOG_TRACE(log, "Merged partially aggregated single-level data.");
    }

    CurrentMemoryTracker::check();
}


Aggregator::AggregatedChunk Aggregator::mergeBlocks(
    AggregatedChunks & chunks, bool final, std::atomic<bool> & is_cancelled,
    const RuntimeDataflowStatisticsCacheUpdaterPtr & dataflow_cache_updater)
{
    if (chunks.empty())
        return {};

    auto bucket_num = chunks.front().bucket_num;
    bool is_overflows = chunks.front().is_overflows;

    LOG_TRACE(log, "Merging partially aggregated blocks (bucket = {}).", bucket_num);
    Stopwatch watch;

    /// Temporary data for aggregation.
    AggregatedDataVariants result;

    /// result will destroy the states of aggregate functions in the destructor
    result.aggregator = this;

    result.init(merge_blocks_method);
    result.keys_size = params.keys_size;
    result.key_sizes = key_sizes;

    size_t source_rows = 0;

    /// In some aggregation methods (e.g. serialized) aggregates pools are used also to store serialized aggregation keys.
    /// Memory occupied by them will have the same lifetime as aggregate function states, while it is not actually necessary and leads to excessive memory consumption.
    /// To avoid this we use a separate arena to allocate memory for aggregation keys. Its memory will be freed at this function return.
    auto arena_for_keys = std::make_shared<Arena>();

    /// Large states of all chunks are merged together after the last chunk: a destination gets one source
    /// from each chunk (e.g. one per stream in aggregation in order), and merging them one chunk at a time
    /// would run a separate parallel merge for every source.
    DeferredMerges deferred;
    if (worthDeferringLargeMerges())
        deferred.resize(params.aggregates_size);
    DeferredMerges * deferred_ptr = deferred.empty() ? nullptr : &deferred;
    std::vector<Columns> columns_with_deferred_sources;

    for (auto & agg_chunk : chunks)
    {
        size_t chunk_rows = agg_chunk.chunk.getNumRows();
        source_rows += chunk_rows;

        if (bucket_num >= 0 && agg_chunk.bucket_num != bucket_num)
            bucket_num = -1;

        auto chunk_columns = agg_chunk.chunk.detachColumns();
        const size_t num_deferred_before = numDeferredMerges(deferred);

        if (result.type == AggregatedDataVariants::Type::without_key || is_overflows)
            mergeBlockWithoutKeyStreamsImpl(chunk_columns, chunk_rows, result, is_cancelled);

#define M(NAME, IS_TWO_LEVEL) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
        mergeStreamsImpl(chunk_columns, chunk_rows, result.aggregates_pool, *result.NAME, result.NAME->data, merge_blocks_state_cache, nullptr, result.consecutive_keys_cache_stats, false, is_cancelled, arena_for_keys.get(), deferred_ptr);

        APPLY_FOR_AGGREGATED_VARIANTS(M)
    #undef M
        else if (result.type != AggregatedDataVariants::Type::without_key)
            throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");

        /// The deferred source states live in the chunk's aggregate columns.
        if (numDeferredMerges(deferred) != num_deferred_before)
            columns_with_deferred_sources.push_back(std::move(chunk_columns));
    }

    if (deferred_ptr)
        mergeDeferredLargeStates(deferred, result.aggregates_pool, is_cancelled, /*destroy_sources=*/ false);
    /// Free the source states before building the result.
    columns_with_deferred_sources.clear();

    if (dataflow_cache_updater)
        dataflow_cache_updater->recordAggregationStateSizes(result, bucket_num);

    AggregatedChunk agg_chunk;
    if (result.type == AggregatedDataVariants::Type::without_key || is_overflows)
    {
        agg_chunk = prepareChunkAndFillWithoutKey(result, final, is_overflows);
    }
    else
    {
        // Used during memory efficient merging (SortingAggregatedTransform expects single chunk for each bucket_id).
        constexpr bool return_single_block = true;
        agg_chunk = prepareChunkAndFillSingleLevel<return_single_block>(result, final);
    }

    if (dataflow_cache_updater && agg_chunk.chunk.getNumRows())
        dataflow_cache_updater->recordAggregationKeySizes(agg_chunk.chunk, getKeysPositions(), getKeyTypes());
    /// NOTE: two-level data is not possible here - chooseAggregationMethod chooses only among single-level methods.

    agg_chunk.bucket_num = bucket_num;
    agg_chunk.is_overflows = is_overflows;

    if (!final)
    {
        /// Pass ownership of aggregate function states from result to ColumnAggregateFunction objects in the resulting block.
        result.aggregator = nullptr;
    }

    auto rows = static_cast<double>(agg_chunk.chunk.getNumRows());
    auto bytes = static_cast<double>(agg_chunk.chunk.bytes());
    double elapsed_seconds = watch.elapsedSeconds();
    LOG_DEBUG(
        log,
        "Merged partially aggregated blocks for bucket #{}. Got {} rows, {} from {} source rows in {:.3f} sec. ({:.3f} rows/sec., {}/sec.)",
        bucket_num,
        rows,
        ReadableSize(bytes),
        source_rows,
        elapsed_seconds,
        rows / elapsed_seconds,
        ReadableSize(bytes / elapsed_seconds));

    return agg_chunk;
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

    auto build_selector = [&](auto & state)
    {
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
    };

    /// Disable cache for simple count aggregation
    if (is_simple_count)
    {
        typename Method::StateNoCache state(key_columns, key_sizes, aggregation_state_cache);
        ColumnsHashing::dispatchLowCardinalityDictionaryIndex(state, build_selector);
    }
    else
    {
        typename Method::State state(key_columns, key_sizes, aggregation_state_cache);
        ColumnsHashing::dispatchLowCardinalityDictionaryIndex(state, build_selector);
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


std::vector<Aggregator::AggregatedChunk> Aggregator::convertBlockToTwoLevel(const Columns & columns, size_t rows) const
{
    if (columns.empty() || rows == 0)
        return {};

    AggregatedDataVariants data;

    Columns materialized_key_columns;
    ColumnRawPtrs key_columns = makeRawKeyColumnsForMerging(columns, params.keys_size, materialized_key_columns);

    AggregatedDataVariants::Type type = method_chosen;
    data.keys_size = params.keys_size;
    data.key_sizes = key_sizes;

#define M(NAME) \
    else if (type == AggregatedDataVariants::Type::NAME) \
        type = AggregatedDataVariants::Type::NAME ## _two_level;

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");

    data.init(type);

    size_t num_buckets = 0;

#define M(NAME) \
    else if (data.type == AggregatedDataVariants::Type::NAME) \
        num_buckets = data.NAME->data.NUM_BUCKETS;

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");

    std::vector<AggregatedChunk> split_chunks(num_buckets);

#define M(NAME) \
    else if (data.type == AggregatedDataVariants::Type::NAME) \
        convertBlockToTwoLevelImpl(*data.NAME, data.aggregates_pool, \
            key_columns, columns, rows, split_chunks);

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");

    return split_chunks;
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


void Aggregator::destroyWithoutKey(AggregatedDataVariants & result) const
{
    AggregatedDataWithoutKey & res_data = result.without_key;

    if (nullptr != res_data)
    {
        for (size_t i = 0; i < params.aggregates_size; ++i)
            aggregate_functions[i]->destroy(res_data + offsets_of_aggregate_states[i]);

        res_data = nullptr;
    }
}


void Aggregator::destroyAllAggregateStates(AggregatedDataVariants & result) const
{
    if (result.empty())
        return;

    /// In what data structure is the data aggregated?
    if (result.type == AggregatedDataVariants::Type::without_key || params.overflow_row)
        destroyWithoutKey(result);

#define M(NAME, IS_TWO_LEVEL) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
        destroyImpl<decltype(result.NAME)::element_type>(result.NAME->data);

    if (false) {} // NOLINT
    APPLY_FOR_AGGREGATED_VARIANTS(M)
#undef M
    else if (result.type != AggregatedDataVariants::Type::without_key)
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");
}
}
