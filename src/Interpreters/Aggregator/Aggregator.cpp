#include <algorithm>
#include <array>
#include <numeric>
#include <optional>
#include <unordered_map>
#include <Common/CurrentMemoryTracker.h>
#include <Common/ListWithMemoryTracking.h>
#include <Core/Settings.h>
#include <IO/NullWriteBuffer.h>
#include <Poco/Util/Application.h>

#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>

#include <base/unit.h>
#include <base/getL2CacheSize.h>

#include <AggregateFunctions/AggregateFunctionCount.h>
#include <AggregateFunctions/Combinators/AggregateFunctionArray.h>
#include <AggregateFunctions/Combinators/AggregateFunctionState.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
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
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/FunctionHelpers.h>
#include <IO/Operators.h>
#include <Interpreters/AggregationUtils.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/Aggregator/ExecuteImpl.h>
#include <Interpreters/Aggregator/MergeImpl.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Interpreters/JIT/CompiledExpressionCache.h>
#include <Interpreters/JIT/compileFunction.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/ThreadPool.h>
#include <Common/CacheLine.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/ColumnsHashing/LookAheadKeys.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/JSONBuilder.h>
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

#include <base/types.h>
#include <base/wide_integer_to_string.h>
#include <fmt/ranges.h>


namespace ProfileEvents
{
    extern const Event ExternalAggregationCompressedBytes;
    extern const Event ExternalAggregationUncompressedBytes;
    extern const Event ExternalAggregationWritePart;
    extern const Event AggregationHashTablesInitializedAsTwoLevel;
    extern const Event AggregationSharedKeptKeysSpillReseeds;
    extern const Event OverflowThrow;
    extern const Event OverflowBreak;
    extern const Event OverflowAny;
    extern const Event AggregationOptimizedEqualRangesOfKeys;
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
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
}


namespace FailPoints
{
    extern const char aggregator_convert_insert_results_throw[];
}

/// The per-method code is instantiated in `Aggregator/Execute*.cpp`, `Aggregator/Merge*.cpp` and
/// `Aggregator/Convert*.cpp`, see `Aggregator/ExecuteImpl.h` and `Aggregator/MergeImpl.h`.
APPLY_FOR_AGGREGATOR_VARIANT_GROUPS(AGGREGATOR_EXTERN_EXECUTE)
APPLY_FOR_AGGREGATOR_VARIANT_GROUPS(AGGREGATOR_EXTERN_MERGE)
APPLY_FOR_AGGREGATOR_VARIANT_GROUPS(AGGREGATOR_EXTERN_CONVERT)

}


namespace
{

/// The widest light aggregation state, in bytes: two words, such as the sum and the count of `avg` over
/// 64-bit numbers. A wider state is heavy, and so is one whose destructor frees memory (see
/// `Aggregator::hasHeavyStates`).
constexpr size_t max_light_state_bytes = 16;

bool worthConvertToTwoLevel(
    size_t group_by_two_level_threshold, size_t result_size, size_t group_by_two_level_threshold_bytes, auto result_size_bytes)
{
    // params.group_by_two_level_threshold will be equal to 0 if we have only one thread to execute aggregation (refer to AggregatingStep::transformPipeline).
    return (group_by_two_level_threshold && result_size >= group_by_two_level_threshold)
        || (group_by_two_level_threshold_bytes && result_size_bytes >= static_cast<Int64>(group_by_two_level_threshold_bytes));
}

bool reachedSpillFloor(size_t min_bytes_before_external_group_by, const DB::AggregatedDataVariants & result)
{
    return result.memoryUsage() >= min_bytes_before_external_group_by;
}


void initDataVariantsWithSizeHint(
    DB::AggregatedDataVariants & result, DB::AggregatedDataVariants::Type method_chosen, const DB::Aggregator::Params & params)
{
    if (params.top_k)
    {
        result.init(method_chosen);
        ProfileEvents::increment(ProfileEvents::AggregationHashTablesInitializedAsTwoLevel, result.isTwoLevel());
        return;
    }

    const auto & stats_collecting_params = params.stats_collecting_params;
    const auto max_threads = params.group_by_two_level_threshold != 0 ? std::max(params.max_threads, 1ul) : 1;
    if (auto hint = getSizeHint(stats_collecting_params, /*tables_cnt=*/max_threads))
    {
        /// An engaged run starts single-level at the default size, ignoring the hint. Two-level
        /// is ruled out because a two-level table cannot freeze: the generic initialization
        /// below goes two-level once the sizes reach `group_by_two_level_threshold`, and sizes
        /// recorded by a run that ended large would make the next run unfreezable. The hint's
        /// size is ignored because the freeze bounds make it worthless or harmful: an engaged
        /// table stays small enough that the rehash chain from the default size is trivial,
        /// while a pre-allocation at or above the byte bound would count as the table's
        /// footprint and freeze it at its first between-blocks check, after one block of keys.
        /// Ignoring the size keeps a warm run's freeze point identical to a cold run's.
        if (params.enable_adaptive_aggregator)
        {
            result.init(method_chosen);
        }
        else
        {
            if (worthConvertToTwoLevel(
                    params.group_by_two_level_threshold,
                    hint->sum_of_sizes,
                    /*group_by_two_level_threshold_bytes*/ 0,
                    /*result_size_bytes*/ 0))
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

/// Collection and use of the statistics should be enabled. `verdict` is the adaptive verdict of the run (see
/// `Aggregator::adaptiveStagingVerdict`), if it measured one.
void updateStatistics(
    const DB::ManyAggregatedDataVariants & data_variants,
    std::optional<DB::Aggregator::AdaptiveStagingVerdict> verdict,
    const DB::StatsCollectingParams & params)
{
    if (!params.isCollectionAndUseEnabled())
        return;

    for (const auto & variants : data_variants)
        if (variants->topKHeapEverRejected())
            return;

    std::vector<size_t> sizes(data_variants.size());
    for (size_t i = 0; i < data_variants.size(); ++i)
        sizes[i] = data_variants[i]->size();
    const auto median_size = sizes.begin() + sizes.size() / 2; // not precisely though...
    ::nth_element(sizes.begin(), median_size, sizes.end());
    const auto sum_of_sizes = std::accumulate(sizes.begin(), sizes.end(), 0ull);
    size_t sum_of_sizes_with_empty_string = 0;
    for (const auto & variants : data_variants)
        sum_of_sizes_with_empty_string += variants->sizeWithEmptyString();

    /// A run carries the stored verdicts over and replaces only the one it measured itself, which is the
    /// verdict of its own kind of run. So the runs that a verdict keeps off the adaptive path do not erase
    /// it: runs of a kind marked repeat-dominated are not measured again until the entry is evicted.
    auto & stats = DB::getHashTablesStatistics<DB::AggregationEntry>();
    DB::AggregationEntry entry;
    if (const auto prev = stats.getSizeHint(params))
        entry = *prev;
    entry.sum_of_sizes = sum_of_sizes;
    entry.median_size = *median_size;
    entry.sum_of_sizes_with_empty_string = sum_of_sizes_with_empty_string;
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
        types.push_back(std::make_shared<DB::DataTypeAggregateFunction>(aggregate.function, argument_types, aggregate.parameters));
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

size_t getMinBytesForPrefetch()
{
    /// Enable prefetch once the hash table no longer fits in L2; below that it
    /// is cache resident and prefetching is pure overhead.
    return getL2CacheSize();
}

}

namespace DB
{

size_t Aggregator::estimateSizeOfCompressedState(AggregatedDataVariants & result, ssize_t bucket) const
{
    auto estimate_size_of_compressed_state = [&](auto & table)
    {
        size_t res = 0;
        for (size_t j = 0; j < params.aggregates_size; ++j)
        {
            /// We only interested in the size of compressed state, not the serialized representation itself.
            NullWriteBuffer wb;
            CompressedWriteBuffer wbuf(wb);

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
                    if (it++ % period == 0)
                    {
                        is_simple_count ? writeVarUInt(getInlineCountState(place), wbuf)
                                        : aggregate_functions[j]->serialize(place + offsets_of_aggregate_states[j], wbuf);
                    }
                    /// A hundred samples should be enough to get a good estimate.
                    return it < 100 * period;
                });

            wbuf.finalize();
            /// `wb.count()` also carries the per-frame checksum and header, which the scaling below would
            /// multiply by the sampling period - on a hundred cheap states (a `count` state is a varint)
            /// that fixed cost outweighs the states themselves. The replicas write their states into full
            /// blocks, where it is amortized away, so charge only the compressed payload.
            const size_t frames = (wbuf.count() + DBMS_DEFAULT_BUFFER_SIZE - 1) / DBMS_DEFAULT_BUFFER_SIZE;
            const size_t frame_overhead = frames * (sizeof(CityHash_v1_0_2::uint128) + COMPRESSED_BLOCK_HEADER_SIZE);
            const size_t payload = wb.count() > frame_overhead ? wb.count() - frame_overhead : 0;
            res += it ? static_cast<size_t>(table.size() * payload / ((it + period - 1) / period)) : 0;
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
            CompressedWriteBuffer wbuf(wb);
            is_simple_count ? writeVarUInt(getCountState(result.without_key), wbuf)
                            : aggregate_functions[j]->serialize(result.without_key + offsets_of_aggregate_states[j], wbuf);
            wbuf.finalize();
            /// One state, one frame: charge the payload, as above.
            const size_t frame_overhead = sizeof(CityHash_v1_0_2::uint128) + COMPRESSED_BLOCK_HEADER_SIZE;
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
    bool serialize_string_with_zero_byte_,
    bool enable_parallel_single_level_merge_,
    bool enable_parallel_single_level_merge_by_index_,
    bool enable_packed_string_keys_,
    bool enable_fixed_and_packed_string_keys_,
    bool enable_adaptive_aggregator_,
    UInt64 adaptive_aggregator_freeze_threshold_,
    UInt64 adaptive_aggregator_freeze_threshold_bytes_,
    bool adaptive_aggregator_disable_thaw_,
    bool adaptive_aggregator_combine_arg_min_max_,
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
    , adaptive_aggregator_combine_arg_min_max(adaptive_aggregator_combine_arg_min_max_)
    , use_aggregation_memory_tracker(use_aggregation_memory_tracker_)
    , enable_producing_buckets_out_of_order_in_aggregation(enable_producing_buckets_out_of_order_in_aggregation_)
    , enable_parallel_single_level_merge(enable_parallel_single_level_merge_)
    , enable_parallel_single_level_merge_by_index(enable_parallel_single_level_merge_by_index_)
    , serialize_string_with_zero_byte(serialize_string_with_zero_byte_)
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
    bool serialize_string_with_zero_byte_,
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
    , serialize_string_with_zero_byte(serialize_string_with_zero_byte_)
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
                type = std::make_shared<DataTypeAggregateFunction>(aggregate.function, argument_types, aggregate.parameters);

            res.insert({ type, aggregate.column_name });
        }
    }

    return materializeBlock(res);
}


void Aggregator::Params::explain(ExplainFormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;
    auto & out = settings.out;

    out << prefix << "Keys:";
    bool first = true;
    for (const auto & key : keys)
    {
        out << (first ? " " : ", ");
        first = false;
        out << (settings.pretty ? QueryPlanFormat::formatColumnPretty(key, settings.pretty_names) : key);
    }
    out << '\n';

    if (!aggregates.empty())
    {
        if (settings.pretty)
        {
            out << prefix << "Aggregates:";
            first = true;
            for (const auto & aggregate : aggregates)
            {
                out << (first ? " " : ", ");
                first = false;
                aggregate.explainPretty(settings);
            }
            out << '\n';
        }
        else
        {
            out << prefix << "Aggregates:\n";
            for (const auto & aggregate : aggregates)
                aggregate.explain(out, prefix, 4);
        }
    }

    if (top_k)
        out << fmt::format(
            "{}Top-K: limit={}, columns={}, directions=[{}]\n", prefix, top_k->k, top_k->key_columns, fmt::join(top_k->directions, ","));
}

void Aggregator::Params::explain(JSONBuilder::JSONMap & map) const
{
    auto keys_array = std::make_unique<JSONBuilder::JSONArray>();

    for (const auto & key : keys)
        keys_array->add(key);

    map.add("Keys", std::move(keys_array));

    if (!aggregates.empty())
    {
        auto aggregates_array = std::make_unique<JSONBuilder::JSONArray>();

        for (const auto & aggregate : aggregates)
        {
            auto aggregate_map = std::make_unique<JSONBuilder::JSONMap>();
            aggregate.explain(*aggregate_map);
            aggregates_array->add(std::move(aggregate_map));
        }

        map.add("Aggregates", std::move(aggregates_array));
    }

    if (top_k)
    {
        auto top_k_map = std::make_unique<JSONBuilder::JSONMap>();
        top_k_map->add("Limit", top_k->k);
        top_k_map->add("Columns", top_k->key_columns);
        auto directions = std::make_unique<JSONBuilder::JSONArray>();
        for (int direction : top_k->directions)
            directions->add(direction);
        top_k_map->add("Directions", std::move(directions));
        map.add("Top-K", std::move(top_k_map));
    }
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
        , compiled_aggregate_functions(compiled_function_)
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

void Aggregator::mergeStatesWithCompiledFunctions(
    PaddedPODArray<AggregateDataPtr> & dst_places, PaddedPODArray<AggregateDataPtr> & src_places) const
{
    const auto & compiled_functions = compiled_aggregate_functions_holder->compiled_aggregate_functions;
    callJITFunction(compiled_functions.merge_aggregate_states_function, dst_places.data(), src_places.data(), dst_places.size());
}


#endif

namespace
{

/// If possible, changes the method to some_hash64; otherwise leaves it as is. A better hash function is
/// needed because during external aggregation, `mergeBlocks` may merge partitions of data with total
/// number of keys far greater than 4 billion.
AggregatedDataVariants::Type chooseMergeBlocksMethod(AggregatedDataVariants::Type method)
{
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

    /// There is no packed hash64 method; `mergeBlocks` re-reads keys from block columns, so the
    /// `std::string_view`-keyed hash64 methods work just as well: `key_string_hash64` for a `String` key, and
    /// `prealloc_serialized_hash64` or its key-only form for fixed-width keys and one `String` key.
    switch (method)
    {
        case AggregatedDataVariants::Type::key_packed_string:
            return AggregatedDataVariants::Type::key_string_hash64;
        case AggregatedDataVariants::Type::keys32_packed_string:
        case AggregatedDataVariants::Type::keys64_packed_string:
        case AggregatedDataVariants::Type::keys128_packed_string:
            return AggregatedDataVariants::Type::prealloc_serialized_hash64;
        case AggregatedDataVariants::Type::keys32_packed_string_void:
        case AggregatedDataVariants::Type::keys64_packed_string_void:
        case AggregatedDataVariants::Type::keys128_packed_string_void:
            return AggregatedDataVariants::Type::prealloc_serialized_void_hash64;
        default:
            break;
    }

#undef APPLY_FOR_VARIANTS_THAT_MAY_USE_BETTER_HASH_FUNCTION

    return method;
}

}

Aggregator::Aggregator(const Block & header_, const Params & params_)
    : keys_positions(calculateKeysPositions(header_, params_))
    , aggregates_positions(calculateAggregatesPositions(header_, params_))
    , key_types(calculateKeyTypes(header_, params_))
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
        if (is_simple_count)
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

    if (!params.enable_fixed_and_packed_string_keys && AggregatedDataVariants::isKeysAndPackedString(method_chosen))
        method_chosen = AggregatedDataVariants::Type::prealloc_serialized;

    /// Special case of `GROUP BY` with no aggregate functions (effectively `DISTINCT`): use a void-mapped
    /// hash table that stores only keys (no dead `AggregateDataPtr` slot, e.g. 16 -> 8 bytes per cell for
    /// UInt64, 32 -> 16 for keys128, 32 -> 24 for serialized). Covers single numbers (key32/key64), packed
    /// fixed keys (keys32/keys64/keys128/keys256), serialized keys (serialized/prealloc_serialized and their
    /// nullable forms), nullable fixed-width keys (nullable_key32/64, nullable_keys128/256) and fixed-width
    /// keys with one `String` key (keys32/64/128_packed_string, which take `LowCardinality` keys too); a
    /// single string or FixedString key and the other `LowCardinality` keys are not covered yet.
    /// This is an internal data-structure choice only: results are identical to the regular path, so - like the
    /// key8/key16/.../keys256 selection above - it is unconditional rather than gated by a setting.
    if (params.aggregates_size == 0)
    {
        using Type = AggregatedDataVariants::Type;
        switch (method_chosen)
        {
            case Type::key32:   method_chosen = Type::key32_void;   break;
            case Type::key64:   method_chosen = Type::key64_void;   break;
            case Type::keys32:  method_chosen = Type::keys32_void;  break;
            case Type::keys64:  method_chosen = Type::keys64_void;  break;
            case Type::keys128: method_chosen = Type::keys128_void; break;
            case Type::keys256: method_chosen = Type::keys256_void; break;
            case Type::serialized:                   method_chosen = Type::serialized_void;                   break;
            case Type::nullable_serialized:          method_chosen = Type::nullable_serialized_void;          break;
            case Type::prealloc_serialized:          method_chosen = Type::prealloc_serialized_void;          break;
            case Type::nullable_prealloc_serialized: method_chosen = Type::nullable_prealloc_serialized_void; break;
            case Type::nullable_key32:   method_chosen = Type::nullable_key32_void;   break;
            case Type::nullable_key64:   method_chosen = Type::nullable_key64_void;   break;
            case Type::nullable_keys128: method_chosen = Type::nullable_keys128_void; break;
            case Type::nullable_keys256: method_chosen = Type::nullable_keys256_void; break;
            case Type::keys32_packed_string:  method_chosen = Type::keys32_packed_string_void;  break;
            case Type::keys64_packed_string:  method_chosen = Type::keys64_packed_string_void;  break;
            case Type::keys128_packed_string: method_chosen = Type::keys128_packed_string_void; break;
            default: break;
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

    /// The GROUP BY top-K heap ranks the rows one by one, so there a `LowCardinality` key keeps the count state
    /// and the cached lookups of its dictionary positions.
    if (params.top_k)
    {
        switch (method_chosen)
        {
        #define M(NAME) \
            case AggregatedDataVariants::Type::NAME: \
                is_simple_count = false; \
                break;

            APPLY_FOR_LOW_CARDINALITY_VARIANTS(M)
        #undef M
            default:
                ;
        }
    }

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
    cache_settings.serialize_string_with_zero_byte = params.serialize_string_with_zero_byte;
    cache_settings.enable_prefetch = params.enable_prefetch;
    cache_settings.min_bytes_for_prefetch = min_bytes_for_prefetch;
    cache_settings.simple_count = is_simple_count;
    aggregation_state_cache = AggregatedDataVariants::createCache(method_chosen, cache_settings);
    merge_blocks_method = chooseMergeBlocksMethod(method_chosen);
    merge_blocks_state_cache = AggregatedDataVariants::createCache(merge_blocks_method, cache_settings);

    if (params.enable_adaptive_aggregator)
        adaptive_packed_key_bytes = std::accumulate(key_sizes.begin(), key_sizes.end(), size_t{0});

    if (params.enable_adaptive_aggregator && params.aggregates_size)
    {
        if (params.adaptive_aggregator_combine_arg_min_max)
            adaptive_row_selection = adaptiveRowSelectionOf(params.aggregates);
        /// A row selection under the bucket top-K counts rows, because its rank is then a `count` of rows:
        /// the other ranks, `uniqExact`, `uniqExactIf` and `count` of a `Nullable` argument, depend on every
        /// row. The count bins and the count-first units add the rows that each record carries.
        chassert(!adaptive_row_selection || !params.bucket_top_k || adaptive_row_selection->countsRows());
        adaptive_argument_layout = AdaptiveArgumentLayout::build(
            header_,
            keys_positions,
            aggregates_positions,
            /*with_multiplicity=*/adaptive_row_selection && adaptive_row_selection->countsRows());
        /// Distinct tuples of the arguments describe one set-valued aggregate. Multiple independent sets
        /// can have different reduction factors, so they cannot share this estimate. The fixed states of
        /// the other aggregates are covered by the per-key state cost.
        size_t growing_aggregates = 0;
        for (size_t i = 0; i < params.aggregates_size; ++i)
        {
            if (const size_t bytes = aggregate_functions[i]->getStateBytesPerDistinctInput())
            {
                ++growing_aggregates;
                adaptive_state_bytes_per_distinct_input = bytes;
                adaptive_distinct_input_aggregate = i;
            }
        }
        if (growing_aggregates != 1)
            adaptive_state_bytes_per_distinct_input = 0;
        for (size_t i = 0; i < params.aggregates_size; ++i)
            if (aggregate_functions[i]->isAbleToParallelizeMerge() && aggregate_functions[i]->isParallelizeMergePrepareNeeded())
                adaptive_parallel_merge_indices.push_back(i);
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
        if (aggregate_functions_description_to_count[aggregate_functions_description_hash_key]++ < params.min_count_to_compile_aggregate_expression)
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


#if USE_EMBEDDED_COMPILER
void Aggregator::createAggregateStatesWithCompiledFunctions(AggregateDataPtr & aggregate_data) const
{
    const auto & compiled_aggregate_functions = compiled_aggregate_functions_holder->compiled_aggregate_functions;
    callJITFunction(compiled_aggregate_functions.create_aggregate_states_function, aggregate_data);
    if (compiled_aggregate_functions.functions_count != aggregate_functions.size())
    {
        static constexpr bool skip_compiled_aggregate_functions = true;
        createAggregateStates<skip_compiled_aggregate_functions>(aggregate_data);
    }
}
#endif

bool Aggregator::hasSparseArguments(const AggregateFunctionInstruction * aggregate_instructions)
{
    for (const auto * inst = aggregate_instructions; inst->that; ++inst)
        if (inst->has_sparse_arguments)
            return true;
    return false;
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
            initDataVariantsWithSizeHint(result, method_chosen_for_in_order, params);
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
        initDataVariantsWithSizeHint(result, method_chosen_for_in_order, params);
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

namespace
{

/// Every variant must be in exactly one group of `Aggregator/VariantGroups.h`, with its kind: the per-method code is
/// instantiated only for the variants listed there, and only the entry points of their kind.
enum class AggregatedVariantKind : uint8_t
{
    single,
    convertible,
    two_level,
};

#define M(NAME) std::string_view(#NAME),
constexpr std::array convertible_variants{APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)};
#undef M

constexpr AggregatedVariantKind variantKind(std::string_view name, bool is_two_level)
{
    if (is_two_level)
        return AggregatedVariantKind::two_level;
    if (std::ranges::find(convertible_variants, name) != convertible_variants.end())
        return AggregatedVariantKind::convertible;
    return AggregatedVariantKind::single;
}

#define M(NAME, IS_TWO_LEVEL) std::pair{std::string_view(#NAME), variantKind(#NAME, IS_TWO_LEVEL)},
constexpr std::array all_aggregated_variants{APPLY_FOR_AGGREGATED_VARIANTS(M)};
#undef M

#define M(NAME, KIND) std::pair{std::string_view(#NAME), AggregatedVariantKind::KIND},
constexpr std::array grouped_aggregated_variants{APPLY_FOR_AGGREGATOR_VARIANT_GROUPS(M)};
#undef M

constexpr bool sameVariants(auto lhs, auto rhs)
{
    if (lhs.size() != rhs.size())
        return false;
    std::ranges::sort(lhs);
    std::ranges::sort(rhs);
    return lhs == rhs && std::ranges::adjacent_find(lhs) == lhs.end();
}

static_assert(
    sameVariants(all_aggregated_variants, grouped_aggregated_variants),
    "`APPLY_FOR_AGGREGATOR_VARIANT_GROUPS` must list every variant of `APPLY_FOR_AGGREGATED_VARIANTS` once, with its kind");

}

size_t Aggregator::executeImplUntilAdaptiveFreeze(
    AggregatedDataVariants & result,
    size_t row_begin,
    size_t row_end,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    #define M(NAME) \
        else if (result.type == AggregatedDataVariants::Type::NAME) \
            return executeImplUntilAdaptiveFreezeImpl( \
                *result.NAME, result.consecutive_keys_cache_stats, result.aggregates_pool, \
                row_begin, row_end, key_columns, aggregate_instructions, distinct_key_counter);

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
    #undef M

    throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant.");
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
    bool use_compiled_functions [[maybe_unused]]) const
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

            for (size_t argument_index = 0; argument_index < arguments_size; ++argument_index)
            {
                columns_data.emplace_back(getColumnData(inst->batch_arguments[argument_index]));
            }
        }

        auto add_into_aggregate_states_function_single_place = compiled_aggregate_functions_holder->compiled_aggregate_functions.add_into_aggregate_states_function_single_place;
        callJITFunction(add_into_aggregate_states_function_single_place, row_begin, row_end, columns_data.data(), res);
    }
#endif

    /// Functions of the same `LowCardinality` argument share its used values.
    std::vector<std::pair<const IColumn *, ColumnPtr>> low_cardinality_values;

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
            const size_t rows = aggregate_functions[i]->ignoresRepeatedValues() ? 1 : row_end - row_begin;
            for (size_t added = 0; added < rows; added += inst->constant_argument_rows)
                addBatchSinglePlace(0, std::min(inst->constant_argument_rows, rows - added), inst, res + inst->state_offset, arena);
        }
        else if (inst->has_low_cardinality_argument)
        {
            const IColumn * argument = inst->batch_arguments[0];
            auto it = std::find_if(
                low_cardinality_values.begin(), low_cardinality_values.end(), [&](const auto & entry) { return entry.first == argument; });
            if (it == low_cardinality_values.end())
                it = low_cardinality_values.emplace(
                    low_cardinality_values.end(),
                    argument,
                    assert_cast<const ColumnLowCardinality &>(*argument).getMinimalDictionary(row_begin, row_end - row_begin));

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
            = params.keys_size == 0 && aggregate_columns[i].size() == 1 && aggregate_functions[i]->ignoresRepeatedValues();
        bool has_low_cardinality_argument = false;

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
                constant_argument_rows = aggregate_functions[i]->ignoresRepeatedValues()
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
            auto converted_column = column->convertToFullColumnIfConst()->convertToFullColumnIfReplicated();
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
    AggregatedDataVariants & result,
    ColumnRawPtrs & key_columns,
    AggregateColumns & aggregate_columns,
    bool & no_more_keys,
    AdaptiveAggregationProducer * adaptive) const
{
    std::optional<MemoryTrackerSwitcher> memory_tracker_switcher;
    MemoryTracker * aggregator_tracker = switchToOwnTracker(result, memory_tracker_switcher);

    /// The block's materialized columns and the staged records of an adaptive producer are not part of this table: the
    /// table's tracker measures what writing the table releases, so they live under the aggregator's tracker instead.
    /// Only an adaptive producer reads the table's tracker on its own. The other decisions read the aggregator's
    /// tracker, which adds up the table's, so without an adaptive producer the scope stays closed and spares every block
    /// two tracker switches, which a stream of small blocks feels. A thread reports its allocations to its tracker in
    /// batches, and the switch holds the unreported ones back until the scope ends. A scope in which the table may
    /// freeze reports them to the table's tracker first: the write of a learning table reads the table's tracked
    /// memory, and the freeze takes it as the base of its growth (see `adaptiveTableWorthSpilling` and
    /// `freezeAdaptive`).
    const auto aggregator_scope = [&](std::optional<MemoryTrackerSwitcher> & scope, bool table_may_freeze)
    {
        if (aggregator_tracker && adaptive)
        {
            if (table_may_freeze)
                CurrentThread::flushUntrackedMemory();
            scope.emplace(aggregator_tracker);
        }
    };

    /// `result` will destroy the states of aggregate functions in the destructor
    result.aggregator = this;

    /// How to perform the aggregation?
    if (result.empty())
    {
        initDataVariantsWithSizeHint(result, method_chosen, params);
        result.keys_size = params.keys_size;
        result.key_sizes = key_sizes;
        LOG_TRACE(log, "Aggregation method: {}", result.getMethodName());
    }

    /** Constant columns are not supported directly during aggregation.
      * To make them work anyway, we materialize them.
      */
    Columns materialized_columns;
    NestedColumnsHolder nested_columns_holder;
    AggregateFunctionInstructions aggregate_functions_instructions;

    /// The block's materialized key and argument columns are temporaries of this call, created and released in
    /// `aggregator_scope`: the guard releases them there, because a release is charged to the tracker current at the
    /// time.
    SCOPE_EXIT({
        std::optional<MemoryTrackerSwitcher> scope;
        aggregator_scope(scope, /*table_may_freeze=*/false);
        Columns().swap(materialized_columns);
        NestedColumnsHolder().swap(nested_columns_holder);
        AggregateFunctionInstructions().swap(aggregate_functions_instructions);
    });
    std::optional<MemoryTrackerSwitcher> block_columns_scope;
    aggregator_scope(block_columns_scope, /*table_may_freeze=*/false);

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
        else
        {
            materialized_columns.push_back(removeSpecialRepresentations(columns.at(keys_positions[i]))->convertToFullColumnIfConst());
            key_columns[i] = materialized_columns.back().get();
        }


        if (!result.isLowCardinality())
        {
            /// Serialized methods read key columns through `IColumn` virtuals, so a non-nullable
            /// `LowCardinality` key can be serialized from its dictionary without being copied into a full
            /// column first. The methods of fixed-width keys and one `String` take non-nullable
            /// `LowCardinality` keys as they are too, as in the merge: they read the string through its
            /// dictionary and materialize a fixed-width key themselves (see `HashMethodKeysAndPackedString`).
            /// `LowCardinality(Nullable)` keys need the materialized representation, which carries their null
            /// map, and so does an active top-K heap, whose ranked columns are built from the key columns.
            const bool reads_low_cardinality_in_place
                = result.isSerialized() || AggregatedDataVariants::isKeysAndPackedString(result.type);
            if (reads_low_cardinality_in_place && !top_k_active)
            {
                const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(key_columns[i]);
                if (low_cardinality && !low_cardinality->getDictionary().nestedColumnIsNullable())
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
            use_compiled_functions);
    }
    else if (adaptive && adaptive->isFrozen())
    {
        /// The frozen adaptive path updates hits in the local table and stages misses as delayed records
        /// in the producer's partition buffers for the merge.
        std::optional<MemoryTrackerSwitcher> scope;
        aggregator_scope(scope, /*table_may_freeze=*/false);
        executeFrozen(
            columns, row_begin, row_end, result, key_columns, aggregate_functions_instructions.data(), *adaptive, all_keys_are_const,
            aggregator_tracker ? result.memory_tracker.get() : nullptr);
    }
    else if (adaptive && adaptive->isLearning() && result.isConvertibleToTwoLevel() && !all_keys_are_const
             && result.sizeWithoutOverflowRow() + (row_end - row_begin) > params.adaptive_aggregator_freeze_threshold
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
        /// slices to pass `no_more_keys = false` and no overflow destination.
        const size_t split = executeImplUntilAdaptiveFreeze(
            result, row_begin, row_end, key_columns, aggregate_functions_instructions.data(), adaptive->distinct_key_counter.get());
        if (split < row_end)
        {
            std::optional<MemoryTrackerSwitcher> scope;
            aggregator_scope(scope, /*table_may_freeze=*/true);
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
        executeImpl(
            result, row_begin, row_end, key_columns, aggregate_functions_instructions.data(), no_more_keys, all_keys_are_const,
            overflow_row_ptr, adaptive ? adaptive->distinct_key_counter.get() : nullptr);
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
        aggregator_scope(scope, /*table_may_freeze=*/adaptive->isLearning());
        stays_adaptive = advanceAdaptiveProducer(result, *adaptive, row_end - row_begin, over_external_threshold);
    }
    if (stays_adaptive)
    {
        /// Checking the constraints.
        if (!checkLimits(result_size, no_more_keys))
            return false;

        /// Unlike the baseline's table below, the table does not convert to two-level: a learning table stays within
        /// its freeze bounds, and its producer indexes its cells for the merges when it finishes. Over the
        /// external-aggregation threshold the table is written to disk once the write frees enough memory, whether it
        /// is learning or frozen, and its producer learns again.
        if (over_external_threshold && adaptiveTableWorthSpilling(result, *adaptive))
            spillAdaptiveTable(result, *adaptive, getTemporaryFileReserveSize(result.memoryUsage(), params.min_free_disk_space));
        return true;
    }

    /// Here all the results in the sum are taken into account, from different threads.
    Int64 result_size_bytes = aggregator_tracker && params.use_aggregation_memory_tracker
        ? aggregator_tracker->get()
        : current_memory_usage - memory_usage_before_aggregation;

    bool worth_convert_to_two_level = worthConvertToTwoLevel(
        params.group_by_two_level_threshold, result_size, params.group_by_two_level_threshold_bytes, result_size_bytes);

    /** Converting to a two-level data structure.
      * It allows you to make, in the subsequent, an effective merge - either economical from memory or parallel.
      */
    if (result.isConvertibleToTwoLevel() && worth_convert_to_two_level)
        result.convertToTwoLevel();

    /// Checking the constraints.
    if (!checkLimits(result_size, no_more_keys))
        return false;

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

Block Aggregator::getSpilledStatesHeader() const
{
    Block header;
    for (size_t i = 0; i < params.keys_size; ++i)
        header.insert({key_types[i]->createColumn(), key_types[i], params.keys[i]});
    for (size_t i = 0; i < params.aggregates_size; ++i)
        header.insert({aggregate_state_types[i]->createColumn(), aggregate_state_types[i], params.aggregates[i].column_name});
    return header;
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

    auto & out_stream = [this, max_temp_file_size]() -> TemporaryBlockStreamHolder &
    {
        std::lock_guard lk(tmp_files_mutex);
        return tmp_files.emplace_back(std::make_shared<const Block>(getSpilledStatesHeader()), tmp_data, max_temp_file_size);
    }();

    LOG_DEBUG(log, "Writing part of aggregation data into temporary file {}", out_stream.getHolder()->describeFilePath());

    /// Flush only two-level data and possibly overflow data.

#define M(NAME) \
    else if (data_variants.type == AggregatedDataVariants::Type::NAME) \
        writeToTemporaryFileImpl(data_variants, *data_variants.NAME, out_stream, capture_kept_keys_seed);

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant");

    /// NOTE Instead of freeing up memory and creating new hash tables and arenas, you can re-use the old ones.
    data_variants.init(data_variants.type);
    data_variants.aggregates_pools = Arenas(1, std::make_shared<Arena>());
    data_variants.aggregates_pool = data_variants.aggregates_pools.back().get();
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

size_t Aggregator::spill(AggregatedDataVariants & data_variants, bool no_more_keys) const
{
    /// An emptied two-level table retains its buffers, but spilling it again cannot reclaim them.
    if (!data_variants.hasData())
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


std::optional<UInt64> Aggregator::getPeakMemoryUsage() const
{
    if (!memory_tracker)
        return std::nullopt;
    return std::max<Int64>(memory_tracker->getPeak(), 0);
}


UInt64 Aggregator::finalizeBucketTopKRank(AggregateDataPtr place, IColumn & scratch, Arena * arena) const
{
    auto & counts = assert_cast<ColumnUInt64 &>(scratch).getData();
    counts.clear();
    const size_t rank = params.bucket_top_k_rank_index;
    aggregate_functions[rank]->insertResultInto(place + offsets_of_aggregate_states[rank], scratch, arena);
    return counts.back();
}

std::span<const UInt64> Aggregator::bucketTopKRanks(const Chunk & chunk) const
{
    return assert_cast<const ColumnUInt64 &>(*chunk.getColumns()[params.keys_size + params.bucket_top_k_rank_index]).getData();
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
    /// - the only aggregate is the rank of the bucket conversion (`bucket_top_k`), which selects it cheaper;
    /// - the only aggregate is `count` without that conversion, as in a distributed plan: its count lives in
    ///   the cell instead of a state, and the merge reads and merges states only;
    /// - the HAVING pre-filter is enabled: only the ordinary conversion applies it.
    if (final && params.threshold_top_k && !is_simple_count && (!params.bucket_top_k || params.aggregates_size > 1)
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

Aggregator::AggregatedChunk Aggregator::convertOneBucketToChunk(
    AggregatedDataVariants & variants,
    Arena * arena,
    bool final,
    Int32 bucket,
    UntruncatedAggregationKeys * untruncated_keys,
    bool keep_table_buffer,
    std::optional<UInt64> top_k_threshold) const
{
    const auto method = variants.type;
    AggregatedChunk agg_chunk;

    if (false) {} // NOLINT
#define M(NAME) \
    else if (method == AggregatedDataVariants::Type::NAME) \
        agg_chunk = convertOneBucketToChunk( \
            variants, *variants.NAME, arena, final, bucket, untruncated_keys, /*merged_group_count=*/nullptr, keep_table_buffer, \
            top_k_threshold); \

    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M

    return agg_chunk;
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
                columns_data.emplace_back(getColumnData(final_aggregate_column.get(), (has_null_key_data ? 1 : 0)));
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


void Aggregator::mergeAndDestroyDetachedBatch(
    PaddedPODArray<AggregateDataPtr> & dst_places,
    PaddedPODArray<AggregateDataPtr> & src_places,
    DeferredMerges * deferred,
    Arena * arena,
    std::atomic<bool> & is_cancelled,
    [[maybe_unused]] bool skip_compiled) const
{
    auto is_skipped = [&]([[maybe_unused]] size_t i)
    {
#if USE_EMBEDDED_COMPILER
        return skip_compiled && is_aggregate_function_compiled[i];
#else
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


ManyAggregatedDataVariants Aggregator::prepareVariantsToMerge(
    ManyAggregatedDataVariants && data_variants, AdaptiveAggregationSession * adaptive_session) const
{
    if (data_variants.empty())
        throw Exception(ErrorCodes::EMPTY_DATA_PASSED, "Empty data passed to Aggregator::prepareVariantsToMerge.");

    LOG_TRACE(log, "Merging aggregated data");

    updateStatistics(
        data_variants, adaptive_session ? adaptiveStagingVerdict(*adaptive_session) : std::nullopt, params.stats_collecting_params);

    ManyAggregatedDataVariants non_empty_data;
    non_empty_data.reserve(data_variants.size());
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
    const bool bucket_merge = adaptive_session && adaptive_session->mergesByBuckets();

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

    for (size_t i = 1, size = non_empty_data.size(); i < size; ++i)
    {
        const bool indexed_source_of_destination = bucket_merge && non_empty_data[i]->hasCellIndex()
            && convertToTwoLevelTypeIfPossible(non_empty_data[i]->type) == first->type;
        if (first->type != non_empty_data[i]->type && !indexed_source_of_destination)
            throw Exception(ErrorCodes::CANNOT_MERGE_DIFFERENT_AGGREGATED_DATA_VARIANTS, "Cannot merge different aggregated data variants.");

        /** Elements from the remaining sets can be moved to the first data set.
          * Therefore, it must own all the arenas of all other sets.
          */
        first->aggregates_pools.insert(first->aggregates_pools.end(),
            non_empty_data[i]->aggregates_pools.begin(), non_empty_data[i]->aggregates_pools.end());
    }

    /// The bucket merge frees the tables itself once its last bucket merged (see `releaseAdaptiveMergeSources`), so it
    /// takes them over. The other merges only share them: their caller frees them, the large ones in parallel (see
    /// `ManyAggregatedData`).
    if (bucket_merge)
        data_variants.clear();

    return non_empty_data;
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
        const auto & other_aggregated_counts = *aggregate_columns_data[0];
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
                AggregateDataPtrs data_vec{res + offsets_of_aggregate_states[i], (*aggregate_columns_data[i])[row]};
                aggregate_functions[i]->parallelizeMergePrepare(data_vec, *thread_pool, is_cancelled);
            }

            if (aggregate_functions[i]->isAbleToParallelizeMerge() && aggregate_functions[i]->isParallelizeMergePrepareNeeded())
            {
                AggregateDataPtrs places{res + offsets_of_aggregate_states[i], (*aggregate_columns_data[i])[row]};
                aggregate_functions[i]->parallelizeMergeMulti(places, *thread_pool, is_cancelled, result.aggregates_pool);
            }
            else if (aggregate_functions[i]->isAbleToParallelizeMerge())
                aggregate_functions[i]->merge(
                    res + offsets_of_aggregate_states[i], (*aggregate_columns_data[i])[row], *thread_pool, is_cancelled, result.aggregates_pool);
            else
                aggregate_functions[i]->merge(
                    res + offsets_of_aggregate_states[i], (*aggregate_columns_data[i])[row], result.aggregates_pool);
        }
    }
}


bool Aggregator::mergeOnBlock(Columns columns, size_t rows, bool is_overflows, AggregatedDataVariants & result, bool & no_more_keys, std::atomic<bool> & is_cancelled) const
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

    bool worth_convert_to_two_level = worthConvertToTwoLevel(
        params.group_by_two_level_threshold, result_size, params.group_by_two_level_threshold_bytes, result_size_bytes);

    /** Converting to a two-level data structure.
      * It allows you to make, in the subsequent, an effective merge - either economical from memory or parallel.
      */
    if (result.isConvertibleToTwoLevel() && worth_convert_to_two_level)
        result.convertToTwoLevel();

    /// Checking the constraints.
    if (!checkLimits(result_size, no_more_keys))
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
