#pragma once

#include <Common/ListWithMemoryTracking.h>
#include <array>
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <type_traits>

#include <AggregateFunctions/IAggregateFunction_fwd.h>

#include <Core/Block.h>
#include <Processors/Chunk.h>
#include <Core/Block_fwd.h>
#include <Core/ColumnNumbers.h>
#include <Common/Logger.h>
#include <Common/MemoryTracker.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ThreadPool_fwd.h>

#include <QueryPipeline/SizeLimits.h>

#include <Interpreters/AggregateDescription.h>
#include <Interpreters/JIT/compileFunction.h>
#include <Interpreters/TemporaryDataOnDisk.h>

#include <Parsers/IAST_fwd.h>

#include <Interpreters/AdaptiveAggregation/AdaptiveAggregation.h>
#include <Interpreters/AggregatedData.h>
#include <Interpreters/AggregatedDataVariants.h>
#include <Interpreters/AggregationMethod.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Common/PaddedSpan.h>

namespace DB
{

class Arena;
using ArenaPtr = std::shared_ptr<Arena>;
using Arenas = std::vector<ArenaPtr>;

using ColumnsHashing::HashMethodContext;
using ColumnsHashing::HashMethodContextPtr;
using ColumnsHashing::LastElementCacheStats;

class CompiledAggregateFunctionsHolder;
struct AggregationKeyHints;
struct IntegerRangeHint;
struct MemoryTrackerSwitcher;
class NativeWriter;
struct OutputBlockColumns;
struct ReplicatedRowsGroups;
class PartitionedRecordBuffer;
struct SpilledGroupStream;

struct GroupingSetsParams
{
    GroupingSetsParams() = default;

    GroupingSetsParams(Names used_keys_, Names missing_keys_) : used_keys(std::move(used_keys_)), missing_keys(std::move(missing_keys_)) { }

    Names used_keys;
    Names missing_keys;
};

using GroupingSetsParamsList = std::vector<GroupingSetsParams>;

class RuntimeDataflowStatisticsCacheUpdater;
using RuntimeDataflowStatisticsCacheUpdaterPtr = std::shared_ptr<RuntimeDataflowStatisticsCacheUpdater>;

/** How are "total" values calculated with WITH TOTALS?
  * (For more details, see TotalsHavingTransform.)
  *
  * In the absence of group_by_overflow_mode = 'any', the data is aggregated as usual, but the states of the aggregate functions are not finalized.
  * Later, the aggregate function states for all rows (passed through HAVING) are merged into one - this will be TOTALS.
  *
  * If there is group_by_overflow_mode = 'any', the data is aggregated as usual, except for the keys that did not fit in max_rows_to_group_by.
  * For these keys, the data is aggregated into one additional row - see below under the names `overflow_row`, `overflows`...
  * Later, the aggregate function states for all rows (passed through HAVING) are merged into one,
  *  also overflow_row is added or not added (depending on the totals_mode setting) also - this will be TOTALS.
  */


/// The state representation of simple-count aggregation (a lone `count()`): the mapped value
/// itself is the UInt64 counter, so there is no allocated place to point to.
inline UInt64 & getCountState(AggregateDataPtr __restrict place) /// NOLINT(readability-non-const-parameter)
{
    return *reinterpret_cast<UInt64 *>(place);
}

inline UInt64 & getInlineCountState(AggregateDataPtr & ptr)
{
    return getCountState(reinterpret_cast<AggregateDataPtr>(&ptr));
}

/// What a conversion that materializes only some of the bucket's groups - the Top-K one or the HAVING
/// pre-filter - reports to the runtime dataflow statistics about the groups it did not materialize.
struct UntruncatedAggregationKeys
{
    /// What every group's key - kept or skipped - would occupy materialized.
    UInt64 bytes = 0;

    /// A bounded copy of those keys, in key order, or empty. The statistics divide the byte count by a
    /// compression ratio, which the emitted chunk can only misrepresent: it holds the kept groups, and
    /// a conversion that rejected every group leaves no row there at all - and without a ratio the byte
    /// count is dropped instead of estimated.
    Columns sample_columns;
};

/** Aggregates the source of the blocks.
  */
/// The version of the hashes of the aggregation methods. The hash of a key numbers the two-level buckets, so all
/// processes of a distributed query must use the same version. A serialized `Aggregating` or `MergingAggregated` step
/// carries it (see `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION`). A new version is a
/// change of a method choice, of a hash function or of the bits that make the bucket number. The values are written
/// in serialized query plans: never change them.
enum class AggregationHashVersion : UInt8
{
    /// The methods of fixed-width keys and one `String` key do not take nullable keys. A nullable key uses a serialized
    /// method (see `AggregatedDataVariants::serializedMethodOfKeysAndPackedString`).
    Initial = 0,
    /// These methods take nullable keys, with a byte of null flags.
    NullableKeysAndPackedString = 1,

    Latest = NullableKeysAndPackedString,
};

class Aggregator final
{
public:
    using AggregateFunctionContainer = PaddedPODArray<AggregateDataPtr>;
    using AggregateColumns = std::vector<ColumnRawPtrs>;
    using AggregateColumnsData = std::vector<AggregateFunctionContainer *>;
    using AggregateColumnsConstData = std::vector<PaddedSpan<const AggregateDataPtr>>;
    using AggregateFunctionsPlainPtrs = std::vector<const IAggregateFunction *>;

    /// Result of aggregation: columns with metadata, without Block overhead.
    struct AggregatedChunk
    {
        Chunk chunk;
        Int32 bucket_num = -1;
        bool is_overflows = false;
    };
    using AggregatedChunks = std::list<AggregatedChunk>;

    struct Params
    {
        /// What to count.
        Names keys;
        size_t keys_size = 0;
        AggregateDescriptions aggregates;
        size_t aggregates_size = 0;

        ///
        /// The settings of approximate calculation of GROUP BY.
        ///
        /// Do we need to put into AggregatedDataVariants::without_key aggregates for keys that are not in max_rows_to_group_by.
        const bool overflow_row = false;
        size_t max_rows_to_group_by = 0;
        OverflowMode group_by_overflow_mode = OverflowMode::THROW;

        /// Two-level aggregation settings (used for a large number of keys).
        /// With how many keys or the size of the aggregation state in bytes,
        /// two-level aggregation begins to be used. Enough to reach of at least one of the thresholds.
        /// 0 - the corresponding threshold is not specified.
        size_t group_by_two_level_threshold = 0;
        size_t group_by_two_level_threshold_bytes = 0;
        /// A partial aggregation whose settings disable two-level aggregation: another server merges the partial results
        /// by bucket number and may number buckets differently, so a memory scheduler does not spill a single-level table.
        bool spill_keeps_single_level = false;

        /// Settings to flush temporary data to the filesystem (external aggregation).
        /// 0 - do not use external aggregation.
        size_t max_bytes_before_external_group_by = 0;
        size_t min_bytes_before_external_group_by = 0;
        /// Return empty result when aggregating without keys on empty set.
        bool empty_result_for_aggregation_by_empty_set = false;
        TemporaryDataOnDiskScopePtr tmp_data_scope;
        size_t max_threads = 0;
        const size_t min_free_disk_space = 0;
        bool compile_aggregate_expressions = false;
        size_t min_count_to_compile_aggregate_expression = 0;
        size_t max_block_size = 0;
        bool only_merge = false;
        bool enable_prefetch = false;
        bool optimize_group_by_constant_keys = false;
        const float min_hit_rate_to_use_consecutive_keys_optimization = 0.;

        /// Choices of the algorithm by the properties of the data of each block (see `AggregationKeyHints.h`).
        /// Kept out of the constructor and off the wire: they do not change the result.
        /// Aggregate in a lookup table of packed keys while the ranges of the integer keys are narrow.
        bool use_key_range_hints = false;
        /// Add a run of rows with equal keys to its state at once if the block consists of long runs.
        bool use_key_run_hints = false;
        StatsCollectingParams stats_collecting_params;

        bool enable_adaptive_aggregator = false;
        UInt64 adaptive_aggregator_freeze_threshold = 0;
        UInt64 adaptive_aggregator_freeze_threshold_bytes = 0;
        bool adaptive_aggregator_disable_thaw = false;
        /// Whether a frozen producer combines the misses of a key into one record when every aggregate
        /// depends on only some rows of its group (see `AdaptiveRowSelection`).
        bool adaptive_aggregator_combine_rows = false;

        bool use_aggregation_memory_tracker = true;

        /// Bucket-local Top-K of the final conversion, set by the `aggregation_bucket_top_k`
        /// plan optimization (never by users) when the plan proves this aggregation feeds
        /// `ORDER BY` with `LIMIT n` by the output of the aggregate `bucket_top_k_rank_index`: a lone `count`,
        /// `uniqExact` or `uniqExactIf`, a `max` descending or `min` ascending (see `bucket_top_k_extremum`), or a `sum`,
        /// `countIf` or `sumIf` descending (see `bucket_top_k_positive_sum`). Each
        /// two-level bucket it selects materializes only its n best cells by that rank. Exact, because a group outside
        /// its own bucket's best n has at least n groups ahead of it globally. Zero disables. Kept
        /// out of the constructor and off the wire deliberately: it is a property of the plan
        /// shape, and a deserialized plan re-runs without the optimization, which is the safe direction.
        size_t bucket_top_k = 0;
        bool bucket_top_k_ascending = false;
        size_t bucket_top_k_rank_index = 0;
        /// The rank of `bucket_top_k` is a `max` descending or a `min` ascending, read as an order-preserving `UInt64` key of
        /// its value, inverted for `min` so that the top-K is descending either way (`bucket_top_k_ascending` is false).
        /// The argument may be `Nullable`, ordered `NULLS LAST`: a NULL result has the key 0, the worst.
        /// Without the threshold of the adaptive merge, only the buckets where `valueSelectionPays` are selected.
        enum class BucketTopKExtremum : UInt8
        {
            None,
            Max,
            Min,
        };
        BucketTopKExtremum bucket_top_k_extremum = BucketTopKExtremum::None;
        /// The rank of `bucket_top_k` is a `sum`, `countIf` or `sumIf` descending, read like an extremum rank as the key of its result.
        /// An argument can be `Nullable`, and a `Nullable` result is ordered `NULLS LAST`.
        enum class BucketTopKPositiveSum : UInt8
        {
            None,
            Sum,
            CountIf,
            SumIf,
        };
        BucketTopKPositiveSum bucket_top_k_positive_sum = BucketTopKPositiveSum::None;

        /// Like `bucket_top_k`, for a rank it cannot read as a count: each bucket keeps its n best groups by the rank's
        /// finalized result, compared like the sort without a collation. The adaptive aggregation does not prune by it.
        /// Zero disables. Kept out of the constructor and off the wire, like `bucket_top_k`.
        size_t result_bucket_top_k = 0;
        int result_bucket_top_k_direction = 1;
        int result_bucket_top_k_nulls_direction = 1;
        size_t result_bucket_top_k_rank_index = 0;

        /// The largest `bucket_top_k` the plan optimization sets. The per-bucket selection scans every cell anyway; past
        /// this many candidate rows per bucket the saved materialization no longer pays for the selection scan.
        static constexpr size_t max_bucket_top_k = 65536;

        /// A selection by a value finalized per group (`result_bucket_top_k`, a `max` or `min` rank) selects in every
        /// bucket up to this n, and above it only in a bucket with at least `result_bucket_top_k_min_groups_per_row`
        /// groups per selected row. A smaller bucket converts as usual.
        static constexpr size_t result_bucket_top_k_any_bucket_limit = 50;
        static constexpr size_t result_bucket_top_k_min_groups_per_row = 64;
        [[nodiscard]] static bool valueSelectionPays(size_t groups, size_t n)
        {
            return groups > n
                && (n <= result_bucket_top_k_any_bucket_limit || groups >= result_bucket_top_k_min_groups_per_row * n);
        }

        /// Whether the final conversion of a two-level bucket with `groups` groups writes only the best of them.
        [[nodiscard]] bool selectsBestGroups(size_t groups) const
        {
            /// A positive-sum rank is selected by its result, unless the adaptive merge has a threshold.
            if (bucket_top_k && bucket_top_k_positive_sum == BucketTopKPositiveSum::None)
                return groups != 0 && (bucket_top_k_extremum == BucketTopKExtremum::None || valueSelectionPays(groups, bucket_top_k));
            return result_bucket_top_k && having_prefilter_op == HavingPrefilterOp::Disabled
                && valueSelectionPays(groups, result_bucket_top_k);
        }

        /// Whether a hash table of this size becomes a two-level one. Both thresholds are zero when the aggregation has
        /// only one thread (see `AggregatingStep::transformPipeline`).
        [[nodiscard]] bool reachesTwoLevelThreshold(size_t groups, size_t bytes) const
        {
            return (group_by_two_level_threshold && groups >= group_by_two_level_threshold)
                || (group_by_two_level_threshold_bytes && bytes >= group_by_two_level_threshold_bytes);
        }

        /// The bins bound ranks from above, so the merge can prune only when larger ranks win (see
        /// `AdaptiveTopKPruning`). This includes ascending `min`, whose rank is inverted. A throw-mode
        /// group limit still allows pruning because the merge checks the groups it builds (see
        /// `checkMergedGroupLimit`).
        [[nodiscard]] bool adaptiveTopKPrunes() const { return bucket_top_k && !bucket_top_k_ascending; }

        /// Whether a frozen producer of the adaptive aggregation may thaw: not with
        /// `adaptive_aggregator_disable_thaw`. A thaw keeps the top-K pruning exact, because a producer that
        /// froze counts the groups of its table into its bins at its finish. Under the pruning, a lone
        /// `count()` also weighs what the pruning would free (see
        /// `Aggregator::adaptiveTopKPruningFreesStaging`).
        [[nodiscard]] bool adaptiveMayThaw() const { return !adaptive_aggregator_disable_thaw; }

        /// With a zero key threshold each new table would freeze immediately. A top-K heap keeps
        /// its ordering boundary in the current table.
        [[nodiscard]] bool adaptiveMayRelearn() const
        {
            return enable_adaptive_aggregator && adaptive_aggregator_freeze_threshold && !top_k;
        }

        /// Top-K threshold merge (Fagin's Threshold Algorithm), set by the same plan optimization
        /// as `bucket_top_k` (never by users) when the plan proves this aggregation feeds
        /// `ORDER BY <the output of a single aggregate with a declared MergedValueBound> LIMIT n`.
        /// Instead of merging every group of a two-level bucket across the per-thread hash tables
        /// and materializing all of them, the merge walks the tables in the order of the partial
        /// values of that aggregate and stops as soon as no unseen group can rank among the
        /// bucket's n best, so only the candidate groups are merged and materialized. Exact for
        /// the same reason as `bucket_top_k`: a group outside its own bucket's best n has at
        /// least n groups ahead of it globally. Kept out of the constructor and off the wire
        /// deliberately, like `bucket_top_k`.
        struct ThresholdTopKParams
        {
            size_t k = 0;
            bool ascending = false;
            /// Index in `aggregates` of the function the query orders by.
            size_t aggregate_index = 0;
            MergedValueBound bound = MergedValueBound::Unknown;
        };
        std::optional<ThresholdTopKParams> threshold_top_k;

        /// A bound on the aggregate at `having_prefilter_count_index`, a no-argument `count()`, whose rejected
        /// groups may be skipped. The filter above stays authoritative, so skipping fewer is still correct.
        enum class HavingPrefilterOp : UInt8
        {
            Disabled,
            Greater,
            GreaterOrEqual,
            Less,
            LessOrEqual,
            Equal,
        };
        HavingPrefilterOp having_prefilter_op = HavingPrefilterOp::Disabled;
        UInt64 having_prefilter_threshold = 0;
        size_t having_prefilter_count_index = 0;

        bool enable_producing_buckets_out_of_order_in_aggregation = true;

        /// Merge the per-thread single-level hash tables in parallel, partitioned by the key hash,
        /// instead of the serial merge.
        bool enable_parallel_single_level_merge = false;

        /// Let the parallel single-level merge read the tables through their cell indexes when every table
        /// has one (see `Aggregator::mergesByCellIndex`), instead of scanning every cell of every table for
        /// each partition.
        bool enable_parallel_single_level_merge_by_index = true;

        struct TopKParams
        {
            /// LIMIT values above this never get the optimization; keeps the heap
            /// arithmetic and preallocation trivially safe.
            static constexpr size_t max_k = 100000;

            size_t k = 0;                           /// the query's LIMIT K (heap capacity)
            VectorWithMemoryTracking<int> directions;       /// per-column ORDER BY directions
            VectorWithMemoryTracking<int> nulls_directions; /// per-column NULLS/NaNs directions
            size_t key_columns = 0;                 /// leading GROUP BY columns the heap ranks on
            UInt64 observation_rows = 65536;        /// rows before the pure-overhead freeze check; 0 disables it (see the group_by_top_k_optimization_* settings)
            bool shared_boundary = true;            /// let the per-thread sets skip against the tightest boundary published by any thread

            /// Set by the plan optimization when the first ranked key is a column read straight from a `MergeTree`
            /// table: the heaps publish their boundary into it and the reading step filters rows and skips granules
            /// by the published value (see `enable_group_by_top_k_dynamic_filtering`). Never serialized: it is a
            /// link between two steps of the same local plan.
            TopKThresholdTrackerPtr threshold_tracker;
        };
        std::optional<TopKParams> top_k;

        /// Use the `PackedStringRef`-based hash table for a single non-nullable `String` key
        /// (`key_packed_string`); if false, fall back to the legacy `StringHashTable`-based method
        /// (`key_string`). The two methods hash keys differently, so all participants of a
        /// distributed query must agree on this value for two-level bucket exchange to be correct;
        /// that is why it also matters for merge-only aggregators (`convertBlockToTwoLevel`).
        bool enable_packed_string_keys = true;

        /// Use the `KeysAndPackedStringHashTable`-based hash tables for fixed-width keys and one `String` key
        /// (`keys32_packed_string`, `keys64_packed_string`, `keys128_packed_string`); if false, fall back to
        /// a serialized method (see `AggregatedDataVariants::serializedMethodOfKeysAndPackedString`). As for
        /// `enable_packed_string_keys`, the methods hash keys differently, so all participants of a
        /// distributed query must agree on this value.
        bool enable_fixed_and_packed_string_keys = true;

        /// See `AggregationHashVersion`.
        AggregationHashVersion hash_version = AggregationHashVersion::Latest;

        /// Set for aggregation in order (`AggregatingInOrderTransform`). In that mode a fresh
        /// aggregation-method state is constructed for every contiguous run of equal order-key
        /// values (via `executeOnBlockSmall` / `mergeOnBlockSmall`), so a method whose state
        /// construction does work proportional to the whole block turns a single block into
        /// O(number_of_runs * block_size) work. This is the case for the `prealloc_serialized`
        /// method, which serializes all of the block's keys up front on construction. In that mode
        /// the per-run path falls back to the plain `serialized` method (lazy, per-row key
        /// serialization) to keep it linear; see `Aggregator::method_chosen_for_in_order`. The
        /// whole-block merge stage (`mergeBlocks` in `MergingAggregatedBucketTransform`) keeps
        /// `prealloc_serialized`, where it is a win.
        bool aggregation_in_order = false;

        /// With `group_by_overflow_mode = ANY`: once any aggregation stream exceeds
        /// `max_rows_to_group_by`, freeze a single shared set of exactly `max_rows_to_group_by`
        /// kept keys and restrict every parallel stream to that set, so that the aggregate values
        /// of the returned keys stay exact. Without it the cutoff is per-stream: a key kept by one
        /// stream and rejected by another loses the other stream's rows and comes out of the merge
        /// with an undercounted value. Set by the trivial `GROUP BY ... LIMIT` optimization for
        /// local single-stage aggregation (see `addAggregationStep` in the planner); requires
        /// `ANY` overflow mode without an overflow row.
        /// For the fixed hash map methods (8/16-bit keys) the cutoff stays inert and the
        /// aggregation is exact and complete — see `Aggregator::shared_kept_keys_cutoff_inert`.
        /// See `ManyAggregatedData::SharedKeptKeys` for the protocol.
        bool shared_kept_keys_for_overflow_any = false;

        /// Runtime arbitration between the kept-keys cutoff and external aggregation, shared by
        /// every stream (and every `Aggregator`) of one aggregation step. Spilled buckets would
        /// bypass the restriction to the kept keys, so before the kept keys are frozen the two
        /// exclude each other, decided by whichever fires first:
        /// - a stream that needs to spill before any freeze permanently abandons the cutoff
        ///   (`checkLimits` stops capping the tables, no rows have been dropped anywhere, and the
        ///   aggregation completes exactly, spilling as it would without the optimization);
        /// - a freeze locks the cutoff in, and from then on only a table already rebuilt to the
        ///   kept keys may spill.
        /// After a freeze, capping the number of keys is not by itself a memory bound: the kept
        /// keys are bounded, but their aggregate states are not (`uniqExact`, `groupArray`,
        /// `topK`, the exact quantiles), so external aggregation has to stay available. A table
        /// rebuilt to the kept keys holds nothing but kept keys, so flushing it to disk cannot
        /// leak a dropped key into the result; the flush empties the table, which under
        /// `no_more_keys` would drop the remaining rows of the kept keys, so the `Aggregator`
        /// re-seeds it from `AggregatedDataVariants::kept_keys_seed` right after the flush and
        /// keeps aggregating exactly.
        /// A table that has not been rebuilt yet may not spill — it still holds arbitrary keys.
        /// Created by `AggregatingStep` when the cutoff is armed; null otherwise.
        struct SharedKeptKeysControl
        {
            enum class State : UInt8
            {
                Armed,
                Frozen,
                Abandoned,
            };

            std::atomic<State> state{State::Armed};

            /// The freezing stream claims the cutoff before dismantling its hash table.
            /// Fails when a spill has abandoned the cutoff or another stream froze it first.
            bool tryFreeze()
            {
                State expected = State::Armed;
                return state.compare_exchange_strong(expected, State::Frozen);
            }

            /// A stream that needs to spill abandons the cutoff. Fails (the spill must be
            /// skipped) when the kept keys are already frozen.
            bool tryAbandon()
            {
                State expected = State::Armed;
                return state.compare_exchange_strong(expected, State::Abandoned) || expected == State::Abandoned;
            }

            bool isAbandoned() const
            {
                return state.load() == State::Abandoned;
            }
        };

        std::shared_ptr<SharedKeptKeysControl> shared_kept_keys_control;

        static size_t getMaxBytesBeforeExternalGroupBy(size_t max_bytes_before_external_group_by, double max_bytes_ratio_before_external_group_by);

        Params(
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
            bool use_aggregation_memory_tracker_);

        /// Only parameters that matter during merge.
        Params(
            const Names & keys_,
            const AggregateDescriptions & aggregates_,
            bool overflow_row_,
            size_t max_threads_,
            size_t max_block_size_,
            float min_hit_rate_to_use_consecutive_keys_optimization_,
            bool enable_packed_string_keys_,
            bool enable_fixed_and_packed_string_keys_);

        [[nodiscard]] Params cloneWithKeys(const Names & keys_, bool only_merge_ = false) const
        {
            Params new_params = *this;
            new_params.keys = keys_;
            new_params.keys_size = keys_.size();
            new_params.only_merge = only_merge_;
            return new_params;
        }

        [[nodiscard]] Params cloneWithKeysAndAggregates(const Names & keys_, const AggregateDescriptions & aggregates_, bool only_merge_ = false) const
        {
            Params new_params = cloneWithKeys(keys_, only_merge_);
            new_params.aggregates = aggregates_;
            new_params.aggregates_size = aggregates_.size();
            return new_params;
        }

        static Block
        getHeader(const Block & header, bool only_merge, const Names & keys, const AggregateDescriptions & aggregates, bool final);

        [[nodiscard]] Block getHeader(const Block & header_, bool final) const { return getHeader(header_, only_merge, keys, aggregates, final); }

        /// Returns keys and aggregated for EXPLAIN query
        void explain(ExplainFormatSettings & settings) const;
        void explain(JSONBuilder::JSONMap & map) const;
    };

    explicit Aggregator(const Block & header_, const Params & params_);
    ~Aggregator();

    const Params & getParams() const { return params; }

    /// Process one block. Return false if the processing should be aborted (with group_by_overflow_mode = 'break').
    /// `adaptive` is the per-thread adaptive-aggregation context, or nullptr when the feature is off.
    /// A producer can replace `active_table` before the block and keep its old table for the merge.
    /// Once `is_cancelled` is set, the copies of constant arguments stop being added.
    bool executeOnBlock(Columns columns,
        size_t row_begin, size_t row_end,
        AggregatedDataVariantsPtr & active_table,
        ColumnRawPtrs & key_columns,
        AggregateColumns & aggregate_columns, /// Passed to not create them anew for each block
        bool & no_more_keys,
        AdaptiveAggregationProducer * adaptive,
        const std::atomic<bool> * is_cancelled = nullptr,
        const AggregationKeyHints * key_hints = nullptr) const;

    /// Whether `executeOnBlock` may aggregate in a lookup table of packed keys (see `AggregationNarrowKeys`).
    /// Then `finishNarrowKeys` must be called before the table is used by anything but `executeOnBlock`.
    [[nodiscard]] bool mayUseNarrowKeys() const { return narrow_keys_possible; }

    /// Converts the lookup table of packed keys, if the table is one, to the table of the chosen method.
    /// The keys of the table are added to the counter of the keys of an adaptive producer, if it is passed: they are
    /// not counted while they are in the lookup table (see `AdaptiveDistinctKeyCounter`).
    /// `may_freeze` tells that the table belongs to an adaptive producer that has not thawed: the table of the chosen
    /// method is then created so that it can freeze (see `initDataVariantsWithSizeHint`).
    void finishNarrowKeys(
        AggregatedDataVariants & result, AdaptiveDistinctKeyCounter * distinct_key_counter = nullptr, bool may_freeze = false) const;

    /// Chooses the partition layout and whether the `producers` streams start thawed (see
    /// `adaptiveProducersStartThawed`). Sets up the shared spill streams and top-K pruning when needed.
    AdaptiveAggregationSessionPtr createAdaptiveSession(size_t producers) const;

    /// Finishes a producer. If the aggregation has spilled, writes its completed tables and its active
    /// table to disk when each write frees enough memory. Hands any remaining completed tables, partitions
    /// and pruning bins to the session. The bins include the groups of all the producer's tables.
    /// For a producer without bins, such as one still learning in its first table, the merge includes
    /// its groups in the bounds.
    /// Adds the ranks of the NULL key of its tables to the session for a top-K (see `AdaptiveTopKNullKey`).
    /// Counts the producer toward the verdict of the run, and indexes the cells of a single-level table by
    /// the partitions of the layout for the merges. Every producer with the adaptive context calls it before
    /// the finish barrier, so the session holds every producer's contribution by the time the last finisher
    /// assembles the merge.
    void finishAdaptiveProducer(AggregatedDataVariants & local_variants, AdaptiveAggregationProducer & adaptive) const;

    /// Serves a spill request of the memory scheduler. Writes staged records first, then completed tables,
    /// then the active table, stopping once the writes release `at_least_bytes`.
    /// Unlike the writes over the external-aggregation threshold, these skip the floor of
    /// `adaptive_spill_min_bytes`: the scheduler asks for memory now, in amounts of at least `min_bytes_to_spill`,
    /// while the floor keeps a query that stays over the threshold from writing on every block. Returns the
    /// released bytes.
    size_t spillAdaptiveProducer(AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive, size_t at_least_bytes) const;

    /// Serves a spill request of the memory scheduler for the staged records that finished producers handed over to the
    /// session (see `AdaptiveAggregationSession::producer_buffers`): writes them all to the session's spill streams and
    /// frees them, while their spills have not ended at the finish barrier. Returns the released bytes.
    size_t spillHandedOverStagedRecords(AdaptiveAggregationSession & shared) const;

    /// The last producer calls this once after the finish barrier. It stops spills of the handed-over
    /// buffers, chooses the merge strategy and prepares the shared top-K threshold for a bucket merge.
    /// Runtime dataflow statistics require every group, so they disable pruning and early termination.
    void prepareAdaptiveMerge(AdaptiveAggregationSession & shared, bool collects_statistics) const;

    /// The work above which the states of one group of a merge take the pool together (see `mergeSourceStates`), read
    /// at each group. While the merge has claims of partitions or of buckets left to take, the other workers are busy,
    /// and only a group above `busy` takes the pool. Once every one is taken, the workers that finish wait for the last
    /// ones, so a group above `idle` takes the pool: merged by one worker, it would hold up the end of the merge.
    struct ParallelMergeThreshold
    {
        size_t busy = 0;
        size_t idle = 0;
        /// The merge's counter of the claims taken, which grows past `total` once every one is taken. Without it, the
        /// workers count as busy.
        const std::atomic<UInt32> * taken = nullptr;
        UInt32 total = 0;

        /// The other use of the pool: a merge unit whose groups have more bytes of large states on disk than this,
        /// counted before compression, reads them back together with the pool (see `mergeLargeSpilledStatesOnPool`).
        size_t large_state_bytes = 0;

        [[nodiscard]] size_t get() const { return taken && taken->load(std::memory_order_relaxed) >= total ? idle : busy; }
    };

    /// Merges the `buckets` consecutive buckets from `bucket` of an adaptive aggregation as one bucket, in
    /// the slots of `bucket`, and converts it, one merge unit at a time, as a step of `task`.
    /// A unit is a run of the bucket's partitions: its records from every producer and the cells of the sources that fall
    /// into it, read through a source's cell index or from its bucket tables, are merged into the destination's bucket
    /// table, grown for them, which is converted, and the unit's staged records are freed. `data[0]` is the empty
    /// destination that `prepareVariantsToMerge` puts in front of the sources. The table is kept, emptied, from one unit
    /// to the next, and taken over from the slot of the bucket the task merged before, so a task allocates and faults in
    /// one table instead of one per unit. Each unit creates its states in a fresh arena of the bucket's arena
    /// slot, so the states of a converted unit free with its arena, at once or with the chunk that captured it, and once
    /// the bucket's last unit converted, the slot retires. A unit reads the spill streams of its partitions back a block
    /// at a time and drains each block before the next, so the merge holds the unit's groups instead of all its spilled
    /// records; a count-first unit, which passes over its records twice, reads the spill streams back twice.
    /// `merged_group_count` receives the number of groups that the merge builds over all the bucket's units, before any
    /// top-K truncation. The groups that the top-K pruning skips, with their unit or with their count bin, add none, and
    /// so do the units that a settled ascending top-K skips. `parallel_merge` tells when the source states of one group
    /// merge together on the pool (see `mergeSourceStates`), and when a unit reads large states back on it.
    /// A unit converts into chunks of at most a block (see `adaptive_merge_block_bytes`), whose rows
    /// `adaptiveMergeRowsPerChunk` estimates, and into one chunk for a top-K, whose conversion keeps few
    /// rows, and with the runtime dataflow statistics, which price the chunk of a unit. Joining the small
    /// chunks is up to the caller. Every chunk carries `bucket` as its bucket number. The caller guarantees
    /// that `buckets` is a power of two whose run from `bucket` stays within the buckets, and that it is 1
    /// unless the merge is final, feeds no top-K and collects no runtime dataflow statistics (see
    /// `adaptiveMergeBucketsPerClaim`).
    AggregatedChunks mergeAndConvertAdaptiveBucket(
        ManyAggregatedDataVariants & data,
        AdaptiveAggregationSession & session,
        AdaptiveMergeTask & task,
        bool final,
        Int32 bucket,
        size_t buckets,
        const ParallelMergeThreshold & parallel_merge,
        std::atomic<bool> & is_cancelled,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater,
        size_t * merged_group_count) const;

    /// How many consecutive buckets a claim of the adaptive bucket merge of `session` takes, with up to
    /// `max_merge_threads` threads merging: a power of two that gives the claim up to
    /// `adaptive_merge_unit_records` records and source cells, or half of that with at most
    /// `adaptive_merge_few_threads` threads, at most `max_block_size`, and at most
    /// `adaptive_merge_claim_bytes` of keys and states. One bucket for a partial result, whose chunks the
    /// next merge groups by bucket, for the top-K, which prunes and orders single buckets, and when the
    /// runtime dataflow statistics, which price each bucket, are collected.
    size_t adaptiveMergeBucketsPerClaim(
        const AdaptiveAggregationSession & session, bool final, size_t max_merge_threads, bool collects_statistics) const;

    /// Frees the table that `task` kept from the bucket it merged last (see `mergeAndConvertAdaptiveBucket`), once
    /// the task has no bucket left to merge. The kept tables would otherwise wait for the destruction of the
    /// destination, which one thread does at the end of the query: it frees the table of every task, and where the
    /// states have destructors it first walks all their cells for states to destroy, although every cell is empty.
    void releaseAdaptiveMergeTable(ManyAggregatedDataVariants & data, const AdaptiveMergeTask & task) const;

    /// Ends the sources of an adaptive merge of `data` once every bucket merged, and frees what the producers
    /// left: the source tables with their cell indexes and arenas, the staging buffers, the count bins of the
    /// top-K pruning. Every bucket took the states out of its source cells (a
    /// skipped unit leaves those that need no destructor), so the source tables stop owning states and their
    /// destruction only frees memory. `data` is the result of `prepareVariantsToMerge`, which made it the
    /// only owner of the source tables. The caller guarantees that no merge task reads the sources any more.
    /// With many producers the thread pool shares the work of freeing the sources.
    void releaseAdaptiveMergeSources(ManyAggregatedDataVariants & data, AdaptiveAggregationSession & session) const;

    /// Holds a throw-mode `max_rows_to_group_by` against the groups of the buckets merged so far: adds
    /// `bucket_groups`, the groups of the bucket just merged, to `merged_groups`, the running total of the
    /// threads that merge the buckets, and checks the total. The buckets partition the key space, so the
    /// total never exceeds the final group count: once it crosses the limit, so does the final count. The
    /// producers' checks miss what this catches: each producer checks only its own keys, a baseline one by
    /// the size of its table and an adaptive one by an estimate that leaves an excess within its margin to
    /// this check (see `checkEstimatedGroupLimit`), so no producer sees the merged cardinality.
    /// The total covers only the groups that the merge builds: a merge that prunes by the top-K (the
    /// threshold merge, the adaptive top-K pruning, the settled adaptive merge of an ascending top-K) skips
    /// the groups that the top does not need, and a merge that stops early, as under a `LIMIT` without
    /// `ORDER BY`, never reaches its later buckets.
    /// The dropping modes keep the merge untouched: their contract is decided at the producers, and stopping
    /// the merge here would drop already-aggregated groups.
    void checkMergedGroupLimit(std::atomic<size_t> & merged_groups, size_t bucket_groups) const;

    /** This array serves two purposes.
      *
      * Function arguments are collected side by side, and they do not need to be collected from different places. Also the array is made zero-terminated.
      * The inner loop (for the case without_key) is almost twice as compact; performance gain of about 30%.
      */
    struct AggregateFunctionInstruction
    {
        const IAggregateFunction * that{};
        size_t state_offset{};
        const IColumn ** arguments{};
        const IAggregateFunction * batch_that{};
        const IColumn ** batch_arguments{};
        const UInt64 * offsets{};
        bool has_sparse_arguments = false;
        bool can_optimize_equal_keys_ranges = true;
        /// The only argument is a `LowCardinality` column whose used values are added once (aggregation without keys).
        bool has_low_cardinality_argument = false;
        /// The only argument is a `ColumnReplicated` whose used values are added once (aggregation without keys).
        bool has_replicated_argument = false;
        /// The arguments are copies of constants with this many rows, added repeatedly to cover the rows (aggregation without keys); 0 otherwise.
        size_t constant_argument_rows = 0;
    };

    /// Used for optimize_aggregation_in_order:
    /// - No two-level aggregation
    /// - No external aggregation
    /// - No without_key support (it is implemented using executeOnIntervalWithoutKey())
    void executeOnBlockSmall(
        AggregatedDataVariants & result,
        size_t row_begin,
        size_t row_end,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions) const;

    void executeOnIntervalWithoutKey(
        AggregatedDataVariants & data_variants,
        size_t row_begin,
        size_t row_end,
        AggregateFunctionInstruction * aggregate_instructions) const;

    /// Used for aggregate projection.
    bool mergeOnBlock(const Columns & columns, size_t rows, bool is_overflows,
        AggregatedDataVariants & result,
        bool & no_more_keys,
        std::atomic<bool> & is_cancelled) const;

    void mergeOnBlockSmall(
        AggregatedDataVariants & result,
        size_t row_begin,
        size_t row_end,
        const AggregateColumnsConstData & aggregate_columns_data,
        const ColumnRawPtrs & key_columns) const;

    void mergeOnIntervalWithoutKey(
        AggregatedDataVariants & data_variants,
        size_t row_begin,
        size_t row_end,
        const AggregateColumnsConstData & aggregate_columns_data,
        std::atomic<bool> & is_cancelled) const;

    /** Convert the aggregation data structure into a block.
      * If overflow_row = true, then aggregates for rows that are not included in max_rows_to_group_by are put in the first block.
      *
      * If final = false, then ColumnAggregateFunction is created as the aggregation columns with the state of the calculations,
      *  which can then be combined with other states (for distributed query processing).
      * If final = true, then columns with ready values are created as aggregate columns.
      * A non-zero `max_rows_per_block` caps the size of the emitted single-level chunks below `max_block_size`.
      */
    AggregatedChunks convertToChunks(AggregatedDataVariants & data_variants, bool final, size_t max_rows_per_block = 0) const;

    /// A single-level result smaller than `max_block_size` is converted to one chunk, and a `Resize`
    /// hands out whole chunks, so everything downstream of it runs in one thread. Returns a chunk size
    /// that splits `rows` into about one chunk per output stream, never below 512 rows per chunk, or 0
    /// to leave the result as is.
    static size_t singleLevelChunkRowsForFanOut(size_t rows, size_t output_streams);

    /// Decides where a merge by hash partitions (see `mergeSingleLevelPartitionsAndConvertToChunk`) ends its
    /// chunks for the fan-out of the output, as `singleLevelChunkRowsForFanOut` splits a merged result. Such
    /// a merge cannot count the rows of its result in advance: the sizes of the source tables overstate it by
    /// the keys they share. Hash partitions hold equal shares of the keys instead, so a chunk ends once it
    /// holds at least 512 rows and its share of the partitions for one chunk per output stream: 128 of 1024
    /// partitions for 8 streams. No chunk then holds more than the larger of its share of the result and 512
    /// rows, plus a partition, in whatever order the partitions are merged. Returns whether a chunk of `rows`
    /// rows from `claimed_partitions` of the `partitions` ends.
    static bool singleLevelPartitionChunkEndsForFanOut(size_t rows, size_t claimed_partitions, size_t partitions, size_t output_streams);

    /// The adaptive verdict of a finished run (see `adaptiveStagingVerdict`) with the kind of run that it
    /// holds for: a run with a lone producer, which thaws by a bound of its own, or a run with several (see
    /// `AggregationEntry`).
    struct AdaptiveStagingVerdict
    {
        bool lone_producer;
        bool repeat_dominated;
    };

    /// With an `adaptive_session`, the caller first calls `prepareAdaptiveMerge`. The session supplies
    /// the run's verdict for the hash-table statistics. A bucket merge puts its destination first and
    /// takes ownership of the sources, leaving `data_variants` empty (see `releaseAdaptiveMergeSources`).
    /// Other merges share the tables with the caller and leave `data_variants` unchanged.
    ManyAggregatedDataVariants prepareVariantsToMerge(
        ManyAggregatedDataVariants && data_variants, AdaptiveAggregationSession * adaptive_session) const;

    /// Whether the variants' single-level method can be merged in hash partitions
    /// (`mergeSingleLevelPartitionsAndConvertToChunk`): every method with a two-level counterpart, whose
    /// bucket function defines the partitions.
    bool canMergeSingleLevelInPartitions(const AggregatedDataVariants & variants) const;

    /// Hands out the partitions of a merge by partitions (see `mergeSingleLevelPartitionsAndConvertToChunk`): called with
    /// the rows of the chunk merged so far, it returns the next partition to merge into the chunk, or nothing to end it.
    using ClaimMergePartition = std::function<std::optional<size_t>(size_t rows)>;

    /// Whether the merge by partitions of `tables` reads them through their cell indexes (see
    /// `AggregatedDataVariants::indexCells`): when every one of them has one, unless
    /// `enable_parallel_single_level_merge_by_index` is off.
    bool mergesByCellIndex(const ManyAggregatedDataVariants & tables) const;

    /// Merges partition `first_partition` of `num_partitions`, then the partitions that `claim` hands out, out of every
    /// table of `non_empty_data` into one fresh table, and converts it to one output chunk. The partitions hold disjoint
    /// keys, so a worker merges all its partitions into one table, which spares a table and a chunk for every partition.
    /// When the merge reads the tables through their cell indexes (see `mergesByCellIndex`), the partitions are those of
    /// the indexes. Otherwise partition `p` is the keys whose two-level bucket `b` satisfies `b % num_partitions == p`,
    /// and `num_partitions` is a power of two up to the 256 buckets.
    /// The merge adopts the aggregate state pointers of first-seen keys and nulls the visited source cells, so distinct
    /// partitions may run concurrently over the same source tables and the tables' destruction afterwards cannot
    /// double-destroy. The NULL key of the single-key nullable methods belongs to partition 0. `destination_size_hint`
    /// pre-sizes the destination table; the caller derives it from the source tables before any partition starts, since
    /// once the workers run, the source tables are mutated concurrently and may not be read outside the partitions that
    /// a worker claimed. In the merge by cell index (see `mergesByCellIndex`), `parallel_merge` tells when the states
    /// of one group merge together on the pool. The tables walked source by source defer their large pairs of states
    /// to the pool (see `mergeDeferredLargeStates`).
    AggregatedChunk mergeSingleLevelPartitionsAndConvertToChunk(
        ManyAggregatedDataVariants & non_empty_data,
        bool final,
        size_t num_partitions,
        size_t first_partition,
        const ClaimMergePartition & claim,
        size_t destination_size_hint,
        const ParallelMergeThreshold & parallel_merge,
        std::atomic<bool> & is_cancelled,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater) const;

    /// Whether some aggregation state is heavy: wide, or owning memory that its destructor frees, such as the sets of
    /// `uniqExact` or the samples of `quantile`. Merging it copies or rehashes that memory, however few bytes the state
    /// itself takes, as with the 16 bytes of a `-ForEach` state over such a function.
    bool hasHeavyStates() const { return has_heavy_states; }

    /// The pool threshold of a merge while its workers are busy (see `ParallelMergeThreshold`): the share of
    /// one of the merge's `workers` in the merge work that the producers of `session` estimated, within fixed
    /// bounds, or the upper bound without a session. The caller guarantees that the merge has at least one
    /// worker and that the session's producers have finished. Once the workers run out of work, any group
    /// above the lower bound takes the pool. The limit of a unit for its large states on disk is a worker's share
    /// of all of them, within a lower bound.
    ParallelMergeThreshold parallelMergeThreshold(const AdaptiveAggregationSession * session, size_t workers) const;

    using BucketToChunks = std::map<Int32, AggregatedChunks>;
    /// Merge partially aggregated chunks separated to buckets into one data structure.
    void mergeBlocks(BucketToChunks bucket_to_chunks, AggregatedDataVariants & result, std::atomic<bool> & is_cancelled);

    /// Merge several partially aggregated chunks into one.
    /// Precondition: for all chunks the is_overflows flag must be the same.
    /// (either all chunks are from overflow data or none are).
    AggregatedChunk mergeBlocks(
        AggregatedChunks & chunks,
        bool final,
        std::atomic<bool> & is_cancelled,
        const RuntimeDataflowStatisticsCacheUpdaterPtr & dataflow_cache_updater);

    /** Split block with partially-aggregated data to many blocks, as if two-level method of aggregation was used.
      * This is needed to simplify merging of that data with other results, that are already two-level.
      */
    std::vector<AggregatedChunk> convertBlockToTwoLevel(const Columns & columns, size_t rows) const;

    /// For external aggregation. With `capture_kept_keys_seed` the flush snapshots the keys it
    /// writes out, for the caller to put back into the emptied table (see `keepsKeysAcrossSpills`).
    void writeToTemporaryFile(AggregatedDataVariants & data_variants, size_t max_temp_file_size = 0, bool capture_kept_keys_seed = false) const;

    /// Whether `spill` may write out the table: a two-level one, or a convertible one unless `spill_keeps_single_level`.
    bool canSpill(const AggregatedDataVariants & variants) const;

    /// Flushes the table on request of the memory scheduler; returns the released bytes.
    /// Releases nothing from a table that `canSpill` rejects. Requires temporary data storage.
    size_t spill(AggregatedDataVariants & data_variants, bool no_more_keys) const;

    bool hasTemporaryData() const;

    /// Peak memory of the aggregation state across all threads. Unavailable when the states
    /// arrive pre-allocated (merge-only aggregation) and cannot be tracked.
    std::optional<UInt64> getPeakMemoryUsage() const;

    ListWithMemoryTracking<TemporaryBlockStreamHolder> detachTemporaryData();

    /// Part of automatic parallel replicas implementation.
    size_t estimateSizeOfCompressedState(AggregatedDataVariants & result, ssize_t bucket) const;

    const ColumnNumbers & getKeysPositions() const { return keys_positions; }
    const DataTypes & getKeyTypes() const { return key_types; }

    const TemporaryDataOnDiskScope * getSpillScope() const { return tmp_data.get(); }


private:

    friend struct AggregatedDataVariants;
    friend class ConvertingAggregatedToChunksTransform;
    friend class ConvertingAggregatedToChunksSource;
    friend class ConvertingAggregatedToChunksWithMergingSource;
    friend class AdaptiveBucketMergingSource;
    friend class ConvertingAggregatedToChunksByPartitionMergingSource;
    friend class ConvertingAggregatedToChunksWithMergingSourceForFixedHashMap;
    friend class AggregatingInOrderTransform;

    /// Positions of aggregation key columns in the header.
    const ColumnNumbers keys_positions;
    /// Positions of aggregate function argument columns in the header.
    const ColumnNumbersList aggregates_positions;
    /// Types of key columns from the input header.
    const DataTypes key_types;
    /// Whether a key column is nullable, also as `LowCardinality(Nullable)`. The methods of fixed-width keys
    /// and one `String` key serve nullable and other keys alike, so their serialized replacement and the
    /// width of their staged keys depend on it.
    const bool has_nullable_keys;
    /// Types of aggregate function states (DataTypeAggregateFunction), one per aggregate.
    const DataTypes aggregate_state_types;
    Params params;

    /// The record layout of the staged aggregate arguments; set when the adaptive aggregation is engaged and the
    /// query has aggregate functions.
    std::unique_ptr<const AdaptiveArgumentLayout> adaptive_argument_layout;
    /// Set with the layout when every aggregate depends on only some rows of its group, so the misses of a
    /// key combine into one record (see `AdaptiveRowSelection`).
    std::unique_ptr<const AdaptiveRowSelection> adaptive_row_selection;
    /// Whether every aggregate takes any one row of its group, as `any` does (see
    /// `AggregateFunctionRowSelection::Kind::AnyRow`). The merge then applies only the record that creates
    /// a key, a staged one (see `drainAdaptivePartition`) or a group of a table (see `takeSpilledStates`).
    bool adaptive_aggregates_take_any_row = false;
    /// The sum of `key_sizes`, from which the staged records take the stored width of a packed key (see
    /// `stagedFixedKeyBytes`).
    size_t adaptive_packed_key_bytes = 0;
    /// Per-query aggregate metadata used to estimate the cost of retaining states and merging them.
    size_t adaptive_state_bytes_per_distinct_input = 0;
    /// The only aggregate whose state grows per distinct input; its arguments are sampled when
    /// `adaptive_state_bytes_per_distinct_input` is non-zero.
    size_t adaptive_distinct_input_aggregate = 0;
    std::vector<size_t> adaptive_parallel_merge_indices;

    /// A spill uses each aggregate's serializer at the current revision. The public state type of
    /// `groupBitmapOr` is `groupBitmap`, whose version omits the initialization flag. The default version
    /// of `groupConcat` loses empty strings.
    VectorWithMemoryTracking<size_t> group_record_state_versions;

    /// The tightest top-K skip boundary any aggregation thread has published; shared by the
    /// per-thread heaps of this aggregation (see `SharedTopKBoundary`). Mutable because the
    /// execution paths that publish and read it are `const`.
    mutable SharedTopKBoundary top_k_shared_boundary;

    AggregatedDataVariants::Type method_chosen;

    /// The keys are integers and nothing else prevents the aggregation in a lookup table of packed keys.
    bool narrow_keys_possible = false;
    /// Nothing prevents the aggregation by runs of equal keys.
    bool key_runs_possible = false;

    /// The aggregation method used by the per-run in-order path (`executeOnBlockSmall` /
    /// `mergeOnBlockSmall`, called only from `AggregatingInOrderTransform`). It equals
    /// `method_chosen`, except that when `Params::aggregation_in_order` is set the `prealloc_serialized`
    /// variants are replaced by their plain `serialized` counterparts. That path builds a fresh state
    /// for every run of equal order-key values, so the up-front whole-block serialization done by
    /// `prealloc_serialized` on construction would make it quadratic. All whole-block paths (including
    /// `mergeBlocks` used by `MergingAggregatedBucketTransform`) keep `method_chosen`, where
    /// `prealloc_serialized` is a win. The `serialized` and `prealloc_serialized` methods produce
    /// byte-identical keys and share the same hash-method context, so mixing them across pipeline
    /// stages is safe.
    AggregatedDataVariants::Type method_chosen_for_in_order;

    Sizes key_sizes;

    /// `shared_kept_keys_for_overflow_any` is requested, but `method_chosen` uses a fixed hash
    /// map (8/16-bit keys), where the cutoff is both useless and broken: the tables are bounded
    /// by the key space (at most 65536 cells), so capping them buys nothing, and the implicit-zero
    /// maps cannot represent a kept key with a zero inline `count()` state (such a cell reads as
    /// absent, so the seeded keys would be lost and their rows dropped). `checkLimits` ignores
    /// `max_rows_to_group_by` in that case and the aggregation stays exact and complete.
    bool shared_kept_keys_cutoff_inert = false;

    HashMethodContextPtr aggregation_state_cache;

    /// The method of `mergeBlocks`, which merges with a better hash function where the chosen method has one
    /// (see `chooseMergeBlocksMethod`), and the context of its hashing states: the two methods can differ in
    /// the type of the state, as `keys64_packed_string` does from its replacement
    /// `prealloc_serialized_hash64`.
    AggregatedDataVariants::Type merge_blocks_method = AggregatedDataVariants::Type::EMPTY;
    HashMethodContextPtr merge_blocks_state_cache;

    AggregateFunctionsPlainPtrs aggregate_functions;

    using AggregateFunctionInstructions = std::vector<AggregateFunctionInstruction>;
    using NestedColumnsHolder = VectorWithMemoryTracking<VectorWithMemoryTracking<const IColumn *>>;

    Sizes offsets_of_aggregate_states;    /// The offset to the n-th aggregate function in a row of aggregate functions.
    size_t total_size_of_aggregate_states = 0;    /// The total size of the row from the aggregate functions.

    // add info to track alignment requirement
    // If there are states whose alignment are v1, ..vn, align_aggregate_states will be max(v1, ... vn)
    size_t align_aggregate_states = 1;

    bool all_aggregates_has_trivial_destructor = false;

    /// Whether any of the aggregate functions supports parallel merging of large states
    /// (see IAggregateFunction::isAbleToParallelizeMerge), e.g. uniqExact.
    bool has_function_with_parallelizable_merge = false;

    /// Whether some state is heavy (see `hasHeavyStates`).
    bool has_heavy_states = false;

    /// How many RAM were used to process the query before processing the first block. Use for merge_only mode.
    Int64 memory_usage_before_aggregation = 0;
    /// Track memory held by the aggreagation state during execution.
    std::unique_ptr<MemoryTracker> memory_tracker;

    /// Redirects the thread's accounting to the per-table tracker (created on demand under the
    /// aggregator tracker). Returns the aggregator tracker, nullptr when there is none to switch to.
    MemoryTracker * switchToOwnTracker(AggregatedDataVariants & result, std::optional<MemoryTrackerSwitcher> & switcher) const;

    /// The aggregator tracker when the current thread reports to the query it accounts for, nullptr otherwise.
    MemoryTracker * aggregatorTracker() const;

    /// Indicates whether the aggregation is a simple `count()` / `count(*)` / `count(non-nullable_column)`
    ///
    /// If true, we can apply an important performance optimization:
    /// - The aggregation logic can be inlined, meaning each row is aggregated immediately during hash table probing.
    /// - There's no need to allocate and maintain full aggregation state.
    bool is_simple_count = false;

    /// How a group's rank by the aggregate of `Params::bucket_top_k` is read: the inline count of an aggregation by a
    /// lone `count`, the state of a `count` among other aggregates, which is the count itself, or the result of
    /// `uniqExact`, `uniqExactIf` or `count` of a `Nullable` argument, which `finalizeBucketTopKRank` reads
    /// from its state. The two count readings are those of `AggregateFunctionCount`: `count()` or `count` of
    /// a non-`Nullable` argument.
    enum class BucketTopKRank : UInt8
    {
        InlineCount,
        CountState,
        FinalizedResult,
        /// The key of a `max` or `min` (see `Params::bucket_top_k_extremum`), finalized like `FinalizedResult`.
        Extremum,
        /// The key of a `sum`, `countIf` or `sumIf` (see `Params::bucket_top_k_positive_sum`), read like `Extremum`.
        PositiveSum,
    };

    /// Whether the rank is the order-preserving key of the result of its aggregate.
    bool keyedBucketTopKRank() const
    {
        return bucket_top_k_rank == BucketTopKRank::Extremum || bucket_top_k_rank == BucketTopKRank::PositiveSum;
    }

    /// Set when `Params::bucket_top_k` is.
    BucketTopKRank bucket_top_k_rank = BucketTopKRank::InlineCount;

    TypeIndex bucket_top_k_extremum_type = TypeIndex::Nothing;
    bool bucket_top_k_extremum_inverted = false;
    bool bucket_top_k_extremum_nullable = false;

    /// Of a `PositiveSum` rank: its kind, whether its result is `Int64`, the types of its value and condition arguments
    /// without `Nullable`, and whether its result is `Nullable`. A NULL result, of a group whose values are all NULL, has
    /// the key 0, like the smallest value, which ranks before it (`NULLS LAST`), and no magnitude.
    Params::BucketTopKPositiveSum bucket_top_k_positive_sum = Params::BucketTopKPositiveSum::None;
    bool bucket_top_k_positive_sum_signed = false;
    TypeIndex bucket_top_k_positive_sum_value_type = TypeIndex::Nothing;
    TypeIndex bucket_top_k_positive_sum_condition_type = TypeIndex::Nothing;
    bool bucket_top_k_positive_sum_nullable = false;

    /// Whether the result of a keyed rank (see `keyedBucketTopKRank`) is `Nullable`.
    bool keyedBucketTopKRankNullable() const { return bucket_top_k_extremum_nullable || bucket_top_k_positive_sum_nullable; }

    /// The magnitude of the partial sum with the `PositiveSum` key `rank`, which `finalizeBucketTopKRank` has just read
    /// into `scratch`, or `finalizeBucketTopKRanks` into its row `row`.
    UInt64 positiveSumMagnitude(UInt64 rank, const IColumn & scratch, size_t row = 0) const;

    /// Whether `finalizeBucketTopKRank` has just read the NULL result of a `PositiveSum` rank into `scratch`, or
    /// `finalizeBucketTopKRanks` into its row `row`.
    bool isNullPositiveSum(UInt64 rank, const IColumn & scratch, size_t row = 0) const
    {
        return bucket_top_k_positive_sum_nullable && rank == 0 && scratch.isNullAt(row);
    }

    /// The `Extremum` key of a value with the ordered image `image` (see `fillOrderedImages`): larger for a better group.
    ALWAYS_INLINE UInt64 extremumRankKey(Int64 image) const
    {
        const UInt64 key = static_cast<UInt64>(image) ^ (1ULL << 63);
        return bucket_top_k_extremum_inverted ? ~key : key;
    }

    /// Fills `keys[i]` with the `Extremum` or `PositiveSum` key of `column` at `rows[i]`, or at `i` when `rows` is null. A NULL
    /// has the key 0.
    void fillExtremumRankKeys(const IColumn & column, const UInt32 * rows, size_t size, UInt64 * keys) const;

    bool bucketTopKRankNeedsFinalization() const
    {
        return bucket_top_k_rank == BucketTopKRank::FinalizedResult || keyedBucketTopKRank();
    }

    MutableColumnPtr createBucketTopKRankScratch() const;

    /// A top-K by `count` among other aggregates can count first and build the remaining states
    /// only for the best groups (see `AdaptiveMergeUnit::selectBestGroups`).
    bool ranksByCountState() const { return params.bucket_top_k && bucket_top_k_rank == BucketTopKRank::CountState; }

    /// The smallest rank that a group can have by the aggregate of `Params::bucket_top_k`, where an ascending
    /// top-K settles (see `AdaptiveTopKThreshold`). Set when `Params::bucket_top_k` is.
    UInt64 bucket_top_k_min_rank = 0;

    LoggerPtr log = getLogger("Aggregator");

    /// For external aggregation.
    TemporaryDataOnDiskScopePtr tmp_data;
    mutable std::mutex tmp_files_mutex;
    mutable ListWithMemoryTracking<TemporaryBlockStreamHolder> tmp_files TSA_GUARDED_BY(tmp_files_mutex);

    size_t min_bytes_for_prefetch = 0;

#if USE_EMBEDDED_COMPILER
    std::shared_ptr<CompiledAggregateFunctionsHolder> compiled_aggregate_functions_holder;
#endif

    std::vector<bool> is_aggregate_function_compiled;

    mutable std::unique_ptr<ThreadPool> thread_pool;

    /** Try to compile aggregate functions.
      */
    void compileAggregateFunctionsIfNeeded();

    /** Create states of aggregate functions for one key.
      */
    template <bool skip_compiled_aggregate_functions = false>
    void createAggregateStates(AggregateDataPtr & aggregate_data) const;

    /// The same, choosing the creation path the way the consume loop does: the compiled
    /// functions' states in one JIT call plus the rest generically when the query's functions
    /// are compiled, everything generically otherwise.
    void createAggregateStates(AggregateDataPtr & aggregate_data, bool use_compiled_functions) const;

    /// Destroys the states of aggregate functions for one key.
    void destroyAggregateStates(AggregateDataPtr aggregate_data) const;

    /** Call `destroy` methods for states of aggregate functions.
      * Used in the exception handler for aggregation, since RAII in this case is not applicable.
      */
    void destroyAllAggregateStates(AggregatedDataVariants & result) const;

    /// `for_sub_range`: the rows are one run of a block aggregated run by run (`executeOnBlockSmall`), so the
    /// hashing state is a `ColumnsHashing::SubRangeState` built over those rows only. `distinct_key_counter`,
    /// which an adaptive producer under a throw-mode limit passes, takes every key that the table inserts, by
    /// the hash of the key in the table: the routing hash of its staged records (see
    /// `AdaptiveDistinctKeyCounter` and `DistinctKeyCounterFeed`).
    template <bool for_sub_range = false>
    void executeImpl(
        AggregatedDataVariants & result,
        size_t row_begin,
        size_t row_end,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        bool no_more_keys = false,
        bool all_keys_are_const = false,
        AggregateDataPtr overflow_row = nullptr,
        AdaptiveDistinctKeyCounter * distinct_key_counter = nullptr) const;

    /// Process one data block, aggregate the data into a hash table.
    template <bool for_sub_range, typename Method>
    requires (!MergeBlocksOnlyAggregationMethod<Method>)
    void executeImpl(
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
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    /// A method that only `mergeBlocks` builds aggregates no source rows, so it gets no aggregation loops.
    template <bool for_sub_range, typename Method>
    requires MergeBlocksOnlyAggregationMethod<Method>
    [[noreturn]] void executeImpl(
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
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    template <typename Method, typename State>
    void executeImpl(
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
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    /// Aggregates the rows of a block whose key columns are replicated with common indexes (see `groupRowsOfReplicatedColumns`):
    /// `key_columns` hold the keys of the groups of rows, one row per group, and every key is looked up once for its group.
    /// The aggregate functions get the rows of the block as usual, with the states of their groups.
    /// Only for a method that `looksKeysUpByGroups`, and while the table takes new keys.
    void executeImplByGroups(
        AggregatedDataVariants & result,
        const ReplicatedRowsGroups & groups,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    template <typename Method>
    void executeImplByGroups(
        Method & method,
        Arena * aggregates_pool,
        const ReplicatedRowsGroups & groups,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    /// Whether the method of the variant looks a key up once for the rows of a block that share it (see
    /// `AggregationMethodOfKeyGroups`).
    [[nodiscard]] static bool looksKeysUpByGroups(AggregatedDataVariants::Type type);

    /// The kernels of the groups of rows are not compiled for the other methods. If one of them gets the groups, it
    /// throws, out of line.
    [[noreturn]] static void throwMethodTakesNoKeyGroups();

    /// The learning consume path of the adaptive aggregation, taken for a block that can push
    /// the table past the freeze threshold: aggregates like `executeImpl`, but in slices, and
    /// stops at the first row where the table stands at or past the threshold (the slicing
    /// gets it there with at most a slice of overshoot). Returns that boundary, or `row_end`
    /// when the block finished with the table still below; the transition and the routing of
    /// the rest of the block belong to the caller.
    size_t executeImplUntilAdaptiveFreeze(
        AggregatedDataVariants & result,
        size_t row_begin,
        size_t row_end,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    /// Specialization for a particular value no_more_keys.
    template <bool prefetch, bool top_k = false, typename Method, typename State>
    requires MapAggregationState<State>
    void executeImplBatch(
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
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    struct DestroyedState
    {
        AggregateDataPtr slot;
        size_t row;
    };

    template <typename Method>
    [[gnu::hot]] void trimHeapAndPruneHashTable(Method & method, std::vector<DestroyedState> * destroyed_states, size_t current_row) const;

    /// A set method has no aggregate states: the batch only registers the keys.
    template <bool prefetch, bool top_k = false, typename Method, typename State>
    requires SetAggregationState<State>
    void executeImplBatch(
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
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    /// The map methods' batch when the only aggregate is `count()`, kept in the hash table cell.
    template <bool prefetch, bool top_k, typename Method, typename State>
    void executeImplBatchSimpleCount(
        Method & method,
        State & state,
        const ColumnRawPtrs & key_columns,
        Arena * aggregates_pool,
        size_t row_begin,
        size_t row_end,
        bool no_more_keys,
        bool all_keys_are_const,
        AggregateDataPtr overflow_row,
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    template <bool prefetch, typename Method, typename State>
    void executeImplBatchCountPositions(
        Method & method,
        State & state,
        Arena * aggregates_pool,
        size_t row_begin,
        size_t row_end,
        bool no_more_keys,
        AggregateDataPtr overflow_row,
        size_t prefetch_look_ahead) const;

    /// Registers keys without building aggregate states; shared by the set methods and by the
    /// no-aggregates fast path of the map methods.
    template <bool prefetch, bool top_k, typename Method, typename State>
    void executeImplBatchNoAggregates(
        Method & method,
        State & state,
        const ColumnRawPtrs & key_columns,
        Arena * aggregates_pool,
        size_t row_begin,
        size_t row_end,
        bool all_keys_are_const,
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    /// Advances the producer between blocks. Over the external threshold it spills staged records and
    /// completed tables. A frozen producer can request a fresh table for the next block or thaw if its
    /// staged stream repeats. A thawed producer drops the distinct key counter once its table holds nearly
    /// all of its keys. A learning producer counts the block's `rows` toward the end of slicing
    /// (see `adaptiveLearningSlices`) and freezes its table at its bounds. Returns false once the
    /// producer is on the baseline path, whose checks then apply.
    bool advanceAdaptiveProducer(
        AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive, size_t rows, bool over_external_threshold) const;

    /// Retains the frozen table for spill or merge and starts learning in a fresh table.
    void startNewAdaptiveTable(AggregatedDataVariantsPtr & table, AdaptiveAggregationProducer & adaptive) const;

    /// Whether a learning table reached a bound of the freeze: its key count or the bytes of its hash-table buffer (see
    /// `AggregatedDataVariants::hashTableBufferBytes`).
    bool adaptiveFreezeBoundReached(const AggregatedDataVariants & result) const;

    /// Skipping the merge of heavy states can justify a bucket merge for pruning alone, even if no
    /// producer froze or spilled a table (see `prepareAdaptiveMerge`).
    bool adaptiveTopKPrunesHeavyStates() const { return params.adaptiveTopKPrunes() && has_heavy_states; }

    /// Whether a learning table still slices its blocks to freeze exactly at the key-count threshold: until it has
    /// taken more than `adaptive_learning_slicing_row_multiple` times the threshold in rows.
    bool adaptiveLearningSlices(const AdaptiveAggregationProducer & adaptive) const;

    /// Whether a producer over the external-aggregation threshold holds enough staged records to write them to disk.
    bool adaptiveStagingWorthSpilling(const AdaptiveAggregationProducer & adaptive) const;

    /// Whether writing a producer's table to disk over the external-aggregation threshold frees enough
    /// memory: a learning or thawed table grew by the floor of `adaptive_spill_min_bytes` in its tracked
    /// memory since the last write emptied it, a frozen one's states grew past the floor since the freeze, in
    /// its tracked memory or in its arenas. For a learning or thawed table the caller reports the thread's
    /// unreported allocations to the table's tracker first (see `executeOnBlock`).
    bool adaptiveTableWorthSpilling(const AggregatedDataVariants & result, const AdaptiveAggregationProducer & adaptive) const;

    /// The freeze transition: creates the producer's partitions and count bins if it has none, flips its phase,
    /// and records the event. Owned here so the mid-block crossing and the between-blocks check perform the identical
    /// transition. The frozen phase takes the table's arena bytes and tracked memory as the bases of its spill guard
    /// (see `adaptiveTableWorthSpilling`), so the caller reports the thread's unreported allocations to the table's
    /// tracker first (see `executeOnBlock`).
    void freezeAdaptive(AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive) const;

    /// The thaw transition: the producer returns to the baseline path for good, keeping the records it staged.
    void thawAdaptive(const AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive) const;

    /// Merges the source states into their destinations, the state of `*source_slots[i]` into `places[i]`, then destroys
    /// the sources and clears their slots. The source tables keep ownership until all aggregates merged successfully. The
    /// states of one destination form a group, which merges on the pool when its combined work exceeds the threshold of
    /// `parallel_merge`: there the group amortizes the setup of the pool or would hold up the rest of the merge. Smaller
    /// groups merge on the calling thread and use the parallelism across the buckets or partitions of the merge. `order`
    /// and `group` are working memory.
    void mergeSourceStates(
        PaddedPODArray<AggregateDataPtr> & places,
        PaddedSpan<AggregateDataPtr * const> source_slots,
        const ParallelMergeThreshold & parallel_merge,
        PaddedPODArray<UInt32> & order,
        AggregateDataPtrs & group,
        Arena * arena,
        std::atomic<bool> & is_cancelled) const;

    /// The adaptive verdict of a finished run: whether at least half of the producers whose tables froze
    /// thawed, so that the producers of later runs of the same kind should start thawed (see
    /// `adaptiveProducersStartThawed`), or nothing when the run measured nothing.
    std::optional<AdaptiveStagingVerdict> adaptiveStagingVerdict(const AdaptiveAggregationSession & shared) const;

    /// Whether the `producers` of a new session start on the baseline path: a prior run of their kind found
    /// its staged streams repeat-dominated.
    bool adaptiveProducersStartThawed(size_t producers) const;

    /// Whether a frozen producer thaws, checked between blocks: its own staged stream repeats its misses so
    /// much that its table would do better absorbing them in place (see the tuning constants in
    /// `AdaptiveAggregationImpl.h`).
    bool adaptiveStagingRepeats(const AdaptiveAggregationProducer & adaptive) const;

    /// Whether the top-K pruning is expected to free most of the records that a frozen producer of a lone
    /// `count()` stages, so that it stays frozen although its staged stream repeats. `table` is the
    /// producer's frozen table. The caller guarantees that the producer is frozen, and thaws its table when
    /// the result is `false`: a check holds its result until the staged records double, and only `true` can
    /// be held.
    bool adaptiveTopKPruningFreesStaging(AggregatedDataVariants & table, AdaptiveAggregationProducer & adaptive) const;

    /// The local top of a frozen producer of a lone `count()`: the `bucket_top_k`-th largest of the counts of
    /// its frozen table `table` and of its count bins `bins`, which bound the counts of its staged groups.
    /// Nothing when they hold fewer counts than that. The caller guarantees that the aggregation is a lone
    /// `count()`, whose cells hold their counts inline.
    std::optional<UInt64> adaptiveLocalTopKCount(AggregatedDataVariants & table, const AdaptiveTopKCountBins & bins) const;

    /// The frozen consume path: rows whose key the local table holds are aggregated in place,
    /// the other rows are appended to the producer's partitions as delayed records for the merge.
    /// The growth of the local states goes to `local_memory_tracker` when it is given, the staging to
    /// the caller's tracker.
    void executeFrozen(
        const Columns & columns,
        size_t row_begin,
        size_t row_end,
        AggregatedDataVariants & result,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveAggregationProducer & adaptive,
        bool all_keys_are_const,
        MemoryTracker * local_memory_tracker) const;

    /// The frozen path of a lone `count` for a block whose key columns are replicated with common indexes
    /// (see `groupRowsOfReplicatedColumns`): `key_columns` hold the keys of the groups of rows, one row per
    /// group. Every key is looked up once: a key of the local table gets the rows of its group, and any
    /// other key stages one record that counts them.
    void executeFrozenCountOfGroups(
        const Columns & columns,
        const ReplicatedRowsGroups & groups,
        AggregatedDataVariants & result,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveAggregationProducer & adaptive) const;

    /// `rows_in_group` are the rows of the block in every group.
    template <typename LocalMethod, typename SharedMethod>
    void executeFrozenCountOfGroupsImpl(
        LocalMethod & local_method,
        std::type_identity<SharedMethod>,
        const Columns & columns,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveAggregationProducer & adaptive,
        const PaddedPODArray<UInt32> & rows_in_group) const;

    /// Stages a frozen block without the frozen kernel when every row misses: the probe is bypassed and the
    /// tails are closed. Only for a key-only aggregation or a lone `count` by a fixed-width key without a
    /// slot for the `NULL` key, whose rows then do nothing but stage. The block gets the records of an
    /// `AdaptiveRunCombiner` and the counters of the closed-tails pass of `combineRowMisses` (see
    /// `AdaptiveBypassedRunCombiner`). It runs outside the kernels because measurements showed that a branch
    /// to it inside `combineRowMisses` slows their loops. Returns whether it staged the block.
    bool tryStageFrozenBlockDirectly(
        const Columns & columns,
        size_t row_begin,
        size_t row_end,
        AggregatedDataVariants & result,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveAggregationProducer & adaptive,
        bool all_keys_are_const) const;

    template <typename LocalMethod, typename SharedMethod>
    bool tryStageFrozenBlockDirectlyImpl(
        LocalMethod & local_method,
        std::type_identity<SharedMethod>,
        const Columns & columns,
        size_t row_begin,
        size_t row_end,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveAggregationProducer & adaptive) const;

    template <typename LocalMethod, typename SharedMethod, typename FindState>
    requires MapAggregationMethod<LocalMethod>
    void executeFrozenImpl(
        LocalMethod & local_method,
        std::type_identity<SharedMethod>,
        std::type_identity<FindState>,
        Arena * aggregates_pool,
        const Columns & columns,
        size_t row_begin,
        size_t row_end,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveAggregationProducer & adaptive,
        bool all_keys_are_const,
        MemoryTracker * local_memory_tracker) const;

    /// The set counterpart: with no aggregate functions there are no places to record and no states to
    /// advance, so a hit is just the probe and a miss stages the key alone.
    template <typename LocalMethod, typename SharedMethod, typename FindState>
    requires SetAggregationMethod<LocalMethod>
    void executeFrozenImpl(
        LocalMethod & local_method,
        std::type_identity<SharedMethod>,
        std::type_identity<FindState>,
        Arena * aggregates_pool,
        const Columns & columns,
        size_t row_begin,
        size_t row_end,
        ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveAggregationProducer & adaptive,
        bool all_keys_are_const,
        MemoryTracker * local_memory_tracker) const;

    /// Collects the misses of a block whose records carry no aggregate arguments into the producer's batch:
    /// those of an aggregation by a lone `count` (`with_count`) and those of one without aggregate functions.
    /// A row whose key the local table holds is a hit, which with `with_count` adds one to the key's inline
    /// count. A row of the NULL key that the method keeps in a slot of its own takes no lookup and is only
    /// counted (see `AdaptiveAggregationProducer::FrozenState`). The other rows become records, and a miss of
    /// the key of its partition's tail combines into the tail (see `AdaptivePartitionTails`), whose record
    /// with `with_count` counts the rows it combines. A batch whose kept key bytes reach their bound is
    /// staged by `stage_misses` in the middle of the block (see `adaptive_miss_batch_max_key_bytes`); the
    /// rest of the misses, the rows of the NULL key and the recording of the probe results are left to the
    /// caller. Returns the hits and the rows of the NULL key.
    template <bool with_count, typename RecordKey, typename LocalMethod, typename State, typename StageMisses>
    AdaptiveLocalProbes collectCombinedMisses(
        LocalMethod & local_method,
        State & find_state,
        size_t row_begin,
        size_t row_end,
        Arena & scratch_pool,
        AdaptiveAggregationProducer & adaptive,
        bool bypass_local_probe,
        const StageMisses & stage_misses) const;

    /// The probe/staging loop of a block whose records carry aggregate arguments, the counterpart of
    /// `collectCombinedMisses`. With `record_places` it stores the place of every row in `places_data`, null
    /// for a miss. A NULL key goes to its slot (`emplace_null_key`) without a lookup and needs a place, so
    /// without `record_places` the block has no such rows. Under a row selection (`adaptive_row_selection`) a
    /// miss of the key of its partition's tail combines into the tail by the rules of the selection (see
    /// `AdaptiveRowSelection`); otherwise every miss is a record.
    template <bool record_places, typename RecordKey, typename LocalMethod, typename State, typename EmplaceNullKey, typename StageMisses>
    AdaptiveLocalProbes collectArgumentMisses(
        LocalMethod & local_method,
        State & local_find_state,
        size_t row_begin,
        size_t row_end,
        Arena & scratch_pool,
        AdaptiveAggregationProducer & adaptive,
        bool bypass_local_probe,
        AggregateDataPtr * places_data,
        const EmplaceNullKey & emplace_null_key,
        const StageMisses & stage_misses) const;

    /// Appends the producer's batch of misses to its partitions in the format that `visitStagedRecordFormat`
    /// selects for `Method`, the two-level twin of the producer's table. Each record carries a key and either
    /// a multiplicity (an aggregation by a lone `count`), no payload (no aggregates), or the row's aggregate
    /// arguments laid out by `adaptive_argument_layout`, read from the argument columns of the block's
    /// `aggregate_instructions`, with the multiplicity of the combined rows when the layout has one (see
    /// `AdaptiveRowSelection`). A record of several ordering groups reads each field at the row of its slot,
    /// and a diverged record carries the slot fields (see `AdaptiveArgumentLayout`). The records of
    /// byte-staged keys also carry a hash and lengths; those of fixed-width keys recover the hash from the
    /// key when drained. The tails of the producer's partitions learn where the records went while they are
    /// open, and their gate watches the batch while they are closed (see
    /// `AdaptivePartitionTails::startBatch`). Returns what it staged for the accounting of the batch (see
    /// `accountStagedBatch`).
    template <typename Method, typename State>
    AdaptiveStagedBytes appendDelayedRecords(
        const AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveAggregationProducer & adaptive,
        State & local_find_state,
        Arena & scratch_pool) const;

    /// Accounts the producer's batch of misses, which `appendDelayedRecords` staged with `staged`, then clears the
    /// batch: adds the batch's rows to the count bins, its records to the merge-work estimate and to the profile events,
    /// and its footprint and sampled hashes to the evidence for relearning and thawing.
    void accountStagedBatch(const Columns & columns, AdaptiveAggregationProducer & adaptive, const AdaptiveStagedBytes & staged) const;

    void addExtremumRanksToBins(const Columns & columns, AdaptiveAggregationProducer & adaptive) const;

    void addPositiveSumsToBins(const Columns & columns, AdaptiveAggregationProducer & adaptive) const;

    /// The bytes of keys and states per group of the adaptive merge of `session`: a staged record counts as a
    /// group, with its bytes and the states of a row, and a source cell with its table's arena.
    size_t adaptiveMergeBytesPerGroup(const AdaptiveAggregationSession & session) const;

    /// The rows of a block of the output of the adaptive merge of `session` (see
    /// `adaptive_merge_block_bytes`): `max_block_size`, or fewer when the bytes per group fill the block's
    /// bytes first.
    size_t adaptiveMergeRowsPerChunk(const AdaptiveAggregationSession & session) const;

    template <typename Method>
    AggregatedChunks mergeAndConvertAdaptiveBucketImpl(
        AggregatedDataVariants & dest,
        Method & dest_method,
        std::span<const AggregatedDataVariantsPtr> sources,
        AdaptiveAggregationSession & session,
        AdaptiveMergeTask & task,
        bool final,
        Int32 bucket,
        size_t buckets,
        const ParallelMergeThreshold & parallel_merge,
        std::atomic<bool> & is_cancelled,
        const RuntimeDataflowStatisticsCacheUpdaterPtr & updater,
        size_t * merged_group_count) const;

    /// Drains one partition's records into `table`, only those whose routing hash `filter` takes: every record, those
    /// whose count bin the top-K pruning keeps alive (see `AdaptiveTopKPruning`), or those of the best groups of a
    /// count-first unit. New groups get their states in `arena`, the arena of the unit. String-like keys are emplaced
    /// pointing into the records, which are freed only after the table is converted or written, unless `copy_keys`:
    /// records read back from a spill go before, so their new keys are copied into `arena` too. The rows
    /// that an argument record stands for beyond its own go to the `count` states here (see
    /// `AdaptiveArgumentLayout::multiplicity_offset`). `places`, `records` and `diverged_records` are the
    /// working memory of the walk of argument records (see `AdaptiveMergeTask`). Returns how many records
    /// it skipped.
    template <typename Method, bool copy_keys, typename Table, typename Filter>
    size_t drainAdaptivePartition(
        Table & table,
        Arena * arena,
        const AdaptiveRecordRanges & ranges,
        const Filter & filter,
        PaddedPODArray<AggregateDataPtr> & places,
        RowPointers & records,
        PaddedPODArray<UInt32> & diverged_records) const;

    /// Whether the states of a producer's table have destructors to run. Where they have none, the cells of a
    /// merge unit that goes unread need no visit, and neither does a table that went to disk.
    bool adaptiveStatesHaveDestructors() const { return !is_simple_count && !all_aggregates_has_trivial_destructor; }

    /// Destroys the states of a source cell whose group cannot reach the top, and clears the cell's slot.
    void discardAdaptiveSourceState(AggregateDataPtr & place) const;

    /// All contributions to the groups of one run of partitions, shared by the count and merge passes.
    template <typename Method>
    class AdaptiveMergeUnit;

    /// Converts a merged unit before releasing its records, updates the top-K threshold and records
    /// the statistics of its groups. The caller keeps the empty bucket table for the next unit.
    AggregatedChunks convertAdaptiveUnit(
        AggregatedDataVariants & dest,
        const AdaptiveAggregationSession & session,
        bool final,
        Int32 bucket,
        size_t rows_per_chunk,
        bool may_output_null_key,
        const RuntimeDataflowStatisticsCacheUpdaterPtr & updater) const;

    /// Rebuilds the aggregate arguments of drained argument records of `format` (see `visitStagedRecordFormat`)
    /// into dense columns and applies them to the places of their groups (see `executeStagedArguments`).
    /// The caller guarantees that the first `places.size()` entries of `records` are the records of `places`;
    /// the entries after them are left over from earlier drains. `diverged_records` lists, in ascending order,
    /// the records that carry slot fields: their slot fields go to the slot aggregates first (see
    /// `executeStagedSlotArguments`).
    template <typename Record>
    void executeStagedArgumentRecords(
        const Record & format,
        Arena * arena,
        PaddedPODArray<AggregateDataPtr> & places,
        const RowPointers & records,
        const PaddedPODArray<UInt32> & diverged_records,
        bool use_compiled_functions) const;

    /// Applies the argument columns rebuilt from drained records to the places of their groups, as the batch executor
    /// applies a block.
    void executeStagedArguments(
        Arena * arena, PaddedPODArray<AggregateDataPtr> & places, const Columns & arguments, bool use_compiled_functions) const;

    /// Applies the rows of the slots of drained records to the slot aggregates of their groups (see
    /// `AdaptiveArgumentLayout::SharingSlot::aggregates`), before `executeStagedArguments` applies the fields of
    /// all the records to `places`. `slot_records[k]` holds, in ascending order, the records that carry the slot
    /// fields of sharing slot `k`. `arguments` holds the arguments rebuilt from the records: the fields of every
    /// record at the header's positions, of which the slot aggregates read the columns that every row of a
    /// record repeats, and the slot fields of each sharing slot, one row per record of `slot_records[k]`, at
    /// their staged positions. The fields then give a slot aggregate the row of its slot's base, which is no
    /// better in its group and, on a tie, a later row of the record, so a function that selects the best row
    /// keeps the row of its slot, as it keeps the earlier of two tied rows. Only a tie with the fields of an
    /// earlier record that carries no slot fields of the slot keeps the later row, also within one producer.
    /// `argMin` and `argMax` do not define which row of a tie they return, and a tie between the states of two
    /// producers may keep the later row as well.
    void executeStagedSlotArguments(
        Arena * arena,
        const PaddedPODArray<AggregateDataPtr> & places,
        std::span<const PaddedPODArray<UInt32>> slot_records,
        const Columns & arguments) const;

    /// The destination of the adaptive merge: an empty two-level variants of the aggregation's method with an
    /// arena slot per bucket, which holds the arena in which the merge creates the states of the bucket's
    /// unit.
    AggregatedDataVariantsPtr createAdaptiveMergeDestination() const;

    /// Before a spill or handover, records the estimated merge work of `table` and, for a top-K, the rank
    /// of its NULL key in `adaptive`. With `ranks_groups`, the group ranks set a lower bound on the K-th
    /// rank (see `AdaptiveAggregationSession::top_k_floor`) and update any pruning bins. A producer without
    /// bins can supply `max_rank_per_bucket` to collect the largest rank in each bucket.
    void accountAdaptiveTable(
        AggregatedDataVariants & table,
        AdaptiveAggregationProducer & adaptive,
        bool ranks_groups,
        std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_rank_per_bucket) const;

    /// Estimates the work of merging the selected states before a table goes to disk or to the merge.
    /// When requested, updates the producer's bins or per-bucket maxima and offers the ranks of all groups
    /// to `table_threshold`. A bin sums counts and keeps the best rank for `min` and `max`.
    size_t collectAdaptiveTableStatistics(
        AggregatedDataVariants & variants,
        AdaptiveTopKCountBins * bins,
        std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_rank_per_bucket,
        AdaptiveTopKThreshold * table_threshold) const;
    template <typename Method>
    size_t collectAdaptiveTableStatistics(
        Method & method,
        Arena * arena,
        AdaptiveTopKCountBins * bins,
        std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_rank_per_bucket,
        AdaptiveTopKThreshold * table_threshold) const;

    /// Adds the groups that the tables of the producers without count bins hold in bucket `bucket` (see
    /// `AdaptiveTopKPruning::isMergeCounted`) to the bucket's `bounds`, finding the bucket's partitions in
    /// their cell indexes by `layout`. It stays out of line: inlined into the bucket merge, its loops change
    /// the register allocation of the merge's hot loops.
    template <typename Method>
    void addMergeCountedTablesToBounds(
        std::span<const AggregatedDataVariantsPtr> sources,
        const AdaptivePartitionLayout & layout,
        Int32 bucket,
        const AdaptiveTopKPruning & pruning,
        std::span<UInt64> bounds,
        Arena * arena) const;

    /// Writes the staged records of `partitions`, a producer's or a finished producer's handed over to
    /// `shared`, to the session's spill streams, a block per partition, and frees them; a producer then keeps
    /// appending into new chunks. Called over the external-aggregation threshold and on request of the memory
    /// scheduler (see `spillAdaptiveStagedRecords` and `spillHandedOverStagedRecords`).
    void spillAdaptivePartitions(AdaptiveAggregationSession & shared, PartitionedRecordBuffer & partitions) const;

    /// Writes the staged records of a running producer to disk (see `spillAdaptivePartitions`) and drops the
    /// tails of its partitions, which point into those records (see `AdaptivePartitionTails`).
    void spillAdaptiveStagedRecords(AdaptiveAggregationProducer & adaptive) const;

    /// Writes the groups of a producer's table to the session's spill streams, each with its key and its
    /// serialized states (see `SpilledGroupRecord`), and frees the table: the producer goes on with an empty
    /// one. The streams are those of the staged records, one per partition, so the merge stays the adaptive
    /// one, which reads them back partition by partition. A learning or frozen producer learns its keys
    /// again, and a thawed one stays on the baseline path. Called over the external-aggregation threshold and
    /// at the producer's finish when the write frees enough memory (see `adaptiveTableWorthSpilling`), and on
    /// request of the memory scheduler (see `spillAdaptiveProducer`). The caller guarantees that the table
    /// has data and that its tracker is the current one; `aggregator_tracker` takes the memory of the write
    /// (see `switchToOwnTracker`).
    void spillAdaptiveTable(
        AggregatedDataVariants & table, AdaptiveAggregationProducer & adaptive, MemoryTracker * aggregator_tracker) const;

    /// Writes completed local tables using the same partition streams as the active table.
    size_t spillCompletedTables(AdaptiveAggregationProducer & adaptive) const;

    /// Counts the groups written from one table and their uncompressed bytes, including streamed states.
    struct WrittenGroups
    {
        size_t groups = 0;
        size_t bytes = 0;
    };

    template <typename Method>
    auto spilledGroupRecordFormat() const;

    /// Accounts for a local table's merge work and top-K ranks, then writes its groups to the
    /// producer's spill streams and counts them.
    WrittenGroups writeTableGroups(AggregatedDataVariants & table, AdaptiveAggregationProducer & adaptive) const;
    template <typename Method>
    class TableGroupsWriter;

    /// Write and read the states of a group on disk: those of its aggregates one after another, each in its
    /// version of `group_record_state_versions`.
    void serializeGroupStates(ConstAggregateDataPtr states, WriteBuffer & out) const;
    void deserializeGroupStates(AggregateDataPtr states, ReadBuffer & in, Arena * arena) const;

    /// Merges the states of a group on disk into `place`, the slot of the group's key in the table of a merge
    /// unit. A key that is new there (`inserted`) first gets empty states in `arena`, the arena of the unit. Large
    /// states can wait in `task` for the pool. A group too large for a batch streams directly from `streamed`.
    void takeSpilledStates(
        AggregateDataPtr & place, bool inserted, const SpilledGroupStates & spilled, SpilledGroupStream * streamed, Arena * arena, AdaptiveMergeTask & task) const;

    /// Reads the states of a group back from `in` and merges them into those at `place`.
    void mergeSpilledStates(AggregateDataPtr place, ReadBuffer & in, Arena * arena, AdaptiveMergeTask & task) const;

    /// Deserializes a batch of large states on the pool and merges them like the states of source tables.
    void mergeLargeSpilledStatesOnPool(
        AdaptiveMergeTask & task,
        const ParallelMergeThreshold & parallel_merge,
        Arena * arena,
        std::atomic<bool> & is_cancelled) const;

    /// Drains a block of groups of a spill stream into `table`, only those whose routing hash `filter` takes, as
    /// `drainAdaptivePartition` drains staged records. The next block overwrites this one, so new string-like
    /// keys are copied into `arena`. Returns how many groups it skipped.
    template <typename KeyFormat, typename Table, typename Filter>
    size_t drainSpilledGroups(
        const SpilledGroupRecord<KeyFormat> & format,
        Table & table,
        Arena * arena,
        const AdaptiveRecordRanges & ranges,
        const Filter & filter,
        AdaptiveMergeTask & task,
        SpilledGroupStream * streamed) const;

    void executeAggregateInstructions(
        Arena * aggregates_pool,
        size_t row_begin,
        size_t row_end,
        const AggregateFunctionInstruction * aggregate_instructions,
        AggregateDataPtr * places,
        size_t key_start,
        bool has_only_one_value_since_last_reset,
        bool all_keys_are_const,
        bool all_places_are_non_null,
        bool use_compiled_functions) const;

    /// Speculative aggregation in a lookup table of packed keys (see `AggregationNarrowKeys`).
    /// Replaces the key columns of the block with the column of packed keys and returns true,
    /// or leaves the table in the chosen method (converting it if needed) and returns false.
    /// The column of the packed keys of the block is put into `packed_keys`. For an adaptive producer, the lookup table
    /// only stands for a table that is learning its keys and is below the bounds at which it freezes.
    bool prepareNarrowKeys(
        AggregatedDataVariants & result,
        ColumnRawPtrs & key_columns,
        ColumnPtr & packed_keys,
        size_t row_begin,
        size_t row_end,
        bool all_keys_are_const,
        const AggregationKeyHints * key_hints,
        const AdaptiveAggregationProducer * adaptive) const;

    /// The packed keys of a lookup table of packed keys and their states.
    static void readNarrowKeys(
        AggregatedDataVariants & result, PaddedPODArray<UInt16> & packed_keys, PaddedPODArray<AggregateDataPtr> & places);

    /// Makes the lookup table of packed keys fit the keys of a block with these ranges: with a wider layout,
    /// or, if the keys do not fit in a lookup table, as the table of the chosen method. Then returns false.
    bool repackNarrowKeys(
        AggregatedDataVariants & result,
        const VectorWithMemoryTracking<IntegerRangeHint> & block_ranges,
        AdaptiveDistinctKeyCounter * distinct_key_counter,
        bool may_freeze) const;

    void convertNarrowKeysToChosenMethod(
        AggregatedDataVariants & result,
        const PaddedPODArray<UInt16> & packed_keys,
        const PaddedPODArray<AggregateDataPtr> & places,
        AdaptiveDistinctKeyCounter * distinct_key_counter,
        bool may_freeze) const;

    /// Puts the states with the keys of the rows of `key_columns` into an empty table of the method.
    template <typename Method>
    void insertStatesByKeys(
        Method & method,
        Arena * pool,
        const ColumnRawPtrs & key_columns,
        const PaddedPODArray<AggregateDataPtr> & places,
        size_t & num_inserted,
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    /// Aggregation by runs of equal keys: one lookup and one `addBatchSinglePlace` for a run.
    /// Returns false if the block does not consist of long runs, then it is aggregated as usual.
    bool tryExecuteByRuns(
        AggregatedDataVariants & result,
        size_t row_begin,
        size_t row_end,
        const ColumnRawPtrs & key_columns,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    template <typename Method>
    void executeByRunsImpl(
        Method & method,
        Arena * aggregates_pool,
        const ColumnRawPtrs & run_key_columns,
        const PaddedPODArray<UInt64> & run_ends,
        size_t row_begin,
        AggregateFunctionInstruction * aggregate_instructions,
        AdaptiveDistinctKeyCounter * distinct_key_counter) const;

    /// For case when there are no keys (all aggregate into one row).
    void executeWithoutKeyImpl(
        AggregatedDataWithoutKey & res,
        size_t row_begin,
        size_t row_end,
        AggregateFunctionInstruction * aggregate_instructions,
        Arena * arena,
        bool use_compiled_functions,
        const std::atomic<bool> * is_cancelled) const;

    template <typename Method>
    void writeToTemporaryFileImpl(
        AggregatedDataVariants & data_variants,
        Method & method,
        TemporaryBlockStreamHolder & out,
        bool capture_kept_keys_seed) const;

    /// Parameters for parallel merge workers for single level.
    struct ParallelMergeWorker
    {
        UInt32 worker_id;
        UInt32 total_worker;
    };

    /// Pairs of states (with the function's state offset applied) whose merge `mergeDataImpl` deferred
    /// because they are too large to merge serially; one entry per aggregate function.
    /// A destination repeats once per source it has to absorb, so after grouping by destination the
    /// group is merged in one parallel multi-way pass (`mergeDeferredLargeStates`).
    struct DeferredMergePairs
    {
        PaddedPODArray<AggregateDataPtr> dst_places;
        PaddedPODArray<AggregateDataPtr> src_places;
    };
    using DeferredMerges = std::vector<DeferredMergePairs>;

    /// True if the query can benefit from deferring large state merges: some aggregate function
    /// can parallelize its merge and there is a thread pool to run it on.
    bool worthDeferringLargeMerges() const { return has_function_with_parallelizable_merge && params.max_threads > 1; }

    /// Merge the pairs deferred by `mergeDataImpl` / `mergeSingleLevelPartitionsImpl` / `mergeStreamsImplCase`,
    /// using the thread pool. With `destroy_sources` the source states are destroyed afterwards (they were
    /// detached from the source hash tables); without it they stay owned by the caller (aggregate columns
    /// of a block of partial states). If `is_cancelled` is set, nothing is merged and only the destruction happens.
    void mergeDeferredLargeStates(DeferredMerges & deferred, Arena * arena, std::atomic<bool> & is_cancelled, bool destroy_sources) const;

    /// The total number of deferred pairs of all aggregate functions.
    static size_t numDeferredMerges(const DeferredMerges & deferred);

    /// Destroy the deferred source states without merging (used on the exception path: the source
    /// hash tables have already been detached from these states, so nothing else will destroy them).
    void destroyDeferredMergeSources(DeferredMerges & deferred) const noexcept;

    /// Destroy the states of the aggregate functions from `first_function` on of the detached source rows `src_places`,
    /// except, with `skip_compiled`, those of the compiled functions (see `mergeAndDestroyDetachedBatch`).
    void destroyDetachedSources(PaddedPODArray<AggregateDataPtr> & src_places, size_t first_function, bool skip_compiled) const noexcept;

    /// Merge NULL key data from hash table `src` into `dst`.
    /// `deferred` is the same as for `mergeDataImpl`.
    template <typename Method, typename Table>
    void mergeDataNullKey(
            Table & table_dst,
            Table & table_src,
            Arena * arena,
            DeferredMerges * deferred = nullptr) const;

    /// Merge data from hash table `src` into `dst`.
    /// If `deferred` is not null, pairs of states too large to merge serially are recorded there
    /// (per aggregate function) instead of being merged; the caller must pass them to
    /// `mergeDeferredLargeStates` afterwards.
    template <typename Method, typename Table>
    requires MapAggregationMethod<Method>
    void mergeDataImpl(
        Table & table_dst, Table & table_src, Arena * arena, bool use_compiled_functions, bool prefetch,
        std::atomic<bool> & is_cancelled, const ParallelMergeWorker * parallel_worker = nullptr,
        DeferredMerges * deferred = nullptr)
        const;

    /// Merge the states of one source row `src` into `dst` and destroy them. If `deferred` is not null,
    /// pairs of states too large to merge serially are recorded there instead, as in `mergeDataImpl`.
    void mergeAndDestroyRowOrDefer(AggregateDataPtr dst, AggregateDataPtr src, Arena * arena, DeferredMerges * deferred) const;

    /// Merge the batch of source rows `src_places` into `dst_places` and destroy them, deferring the large pairs to
    /// `deferred` if it is not null. The source rows are detached from their hash table: if it throws, every state
    /// of the batch has been destroyed, except those already recorded in `deferred` and, with `skip_compiled`, the
    /// states of the compiled functions, which the caller has merged by the JIT-compiled function.
    void mergeAndDestroyDetachedBatch(
        PaddedPODArray<AggregateDataPtr> & dst_places,
        PaddedPODArray<AggregateDataPtr> & src_places,
        DeferredMerges * deferred,
        Arena * arena,
        std::atomic<bool> & is_cancelled,
        bool skip_compiled) const;

    /// Whether the state of the `i`-th aggregate function of the source row `src` is the last pair recorded in `deferred`.
    bool isRecordedDeferredPair(const DeferredMerges * deferred, size_t i, ConstAggregateDataPtr src) const;

    /// Merge data from hash table `src` into `dst`, but only for keys that already exist in dst. In other cases, merge the data into `overflows`.
    /// `deferred` is the same as for `mergeDataImpl`.
    template <typename Method, typename Table>
    requires MapAggregationMethod<Method>
    void mergeDataNoMoreKeysImpl(
        Table & table_dst,
        AggregatedDataWithoutKey & overflows,
        Table & table_src,
        Arena * arena,
        DeferredMerges * deferred = nullptr) const;

    /// A set method has no aggregate states, so there is nothing to merge or overflow.
    template <typename Method, typename Table>
    requires SetAggregationMethod<Method>
    void mergeDataNoMoreKeysImpl(
        Table & table_dst,
        AggregatedDataWithoutKey & overflows,
        Table & table_src,
        Arena * arena,
        DeferredMerges * deferred = nullptr) const;

    /// A set method has no aggregate states: the merge is a plain key union.
    template <typename Method, typename Table>
    requires SetAggregationMethod<Method>
    void mergeDataImpl(
        Table & table_dst, Table & table_src, Arena * arena, bool use_compiled_functions, bool prefetch,
        std::atomic<bool> & is_cancelled, const ParallelMergeWorker * parallel_worker = nullptr,
        DeferredMerges * deferred = nullptr)
        const;

    /// Merge data from hash table `src` into `dst`, but only for keys that already exist in dst. In other cases, merge the data into `overflows`.
    template <typename Method, typename Table>
    void mergeDataNoMoreKeysImpl(
        Table & table_dst,
        AggregatedDataWithoutKey & overflows,
        Table & table_src,
        Arena * arena,
        DeferredMerges * deferred = nullptr) const;

    /// Same, but ignores the rest of the keys.
    template <typename Method, typename Table>
    requires MapAggregationMethod<Method>
    void mergeDataOnlyExistingKeysImpl(
        Table & table_dst,
        Table & table_src,
        Arena * arena,
        DeferredMerges * deferred = nullptr) const;

    /// A set method has no aggregate states, so there is nothing to merge.
    template <typename Method, typename Table>
    requires SetAggregationMethod<Method>
    void mergeDataOnlyExistingKeysImpl(
        Table & table_dst,
        Table & table_src,
        Arena * arena,
        DeferredMerges * deferred = nullptr) const;

    void mergeWithoutKeyDataImpl(
        ManyAggregatedDataVariants & non_empty_data,
        std::atomic<bool> & is_cancelled) const;

    template <typename Method>
    void mergeSingleLevelDataImpl(
        ManyAggregatedDataVariants & non_empty_data, std::atomic<bool> & is_cancelled) const;

    /// Disable min-max optimization for fixed-size hash tables to avoid race conditions.
    void disableMinMaxOptimizationForFixedHashMaps(ManyAggregatedDataVariants & data_variants) const;

    template <typename Method>
    void mergeSingleLevelDataImplFixedMap(
        ManyAggregatedDataVariants & non_empty_data,
        Arena * arena,
        UInt32 worker_id,
        UInt32 total_worker,
        std::atomic<bool> & is_cancelled) const;

    /// Non-template wrapper that handles type switch internally
    void mergeSingleLevelDataImplFixedMap(
        ManyAggregatedDataVariants & non_empty_data,
        Arena * arena,
        UInt32 worker_id,
        UInt32 total_worker,
        std::atomic<bool> & is_cancelled) const;

    /// Set data_variants[1..last] aggregator as nullptr to ensure aggregator destruction only invoked in data_variants[0]'s destructor.
    /// Used by the merges into the first variants: the parallel merge of fixed hash maps and the adaptive merge.
    void resetAggregatorExceptFirst(ManyAggregatedDataVariants & data_variants) const;

    bool havingPrefilterKeeps(UInt64 count) const
    {
        switch (params.having_prefilter_op)
        {
            case Params::HavingPrefilterOp::Greater: return count > params.having_prefilter_threshold;
            case Params::HavingPrefilterOp::GreaterOrEqual: return count >= params.having_prefilter_threshold;
            case Params::HavingPrefilterOp::Less: return count < params.having_prefilter_threshold;
            case Params::HavingPrefilterOp::LessOrEqual: return count <= params.having_prefilter_threshold;
            case Params::HavingPrefilterOp::Equal: return count == params.having_prefilter_threshold;
            case Params::HavingPrefilterOp::Disabled: return true;
        }
        return true;
    }

    /// `allow_having_prefilter` is sound only on a final conversion of a complete bucket; each caller establishes that.
    /// `untruncated_keys`, when non-null, receives what every group's key - kept or skipped - would occupy
    /// materialized, measured one key at a time on a single reused row, so the accounting stays bounded,
    /// together with a bounded sample of those keys.
    template <typename Method, typename Table>
    requires MapAggregationMethod<Method>
    Chunks convertToBlockImpl(
        Method & method,
        Table & data,
        Arena * arena,
        Arenas & aggregates_pools,
        bool final,
        size_t rows,
        bool return_single_block,
        size_t max_rows_per_block = 0,
        bool allow_having_prefilter = false,
        UntruncatedAggregationKeys * untruncated_keys = nullptr,
        bool keep_table_buffer = false) const;

    /// A set method skips the inline-count and compiled-function paths; it only emits keys.
    template <typename Method, typename Table>
    requires SetAggregationMethod<Method>
    Chunks convertToBlockImpl(
        Method & method,
        Table & data,
        Arena * arena,
        Arenas & aggregates_pools,
        bool final,
        size_t rows,
        bool return_single_block,
        size_t max_rows_per_block = 0,
        bool allow_having_prefilter = false,
        UntruncatedAggregationKeys * untruncated_keys = nullptr,
        bool keep_table_buffer = false) const;

    template <typename Mapped>
    void insertAggregatesIntoColumns(
        Mapped & mapped,
        MutableColumns & final_aggregate_columns,
        Arena * arena) const;

    Chunk insertResultsIntoColumns(
        PaddedPODArray<AggregateDataPtr> & places,
        OutputBlockColumns && out_cols,
        Arena * arena,
        bool has_null_key_data,
        bool use_compiled_functions) const;

    /// A set method has no aggregate states, so emitting its keys covers both the final and the non-final
    /// conversion; the map methods need the two below.
    template <typename Method, typename Table>
    requires SetAggregationMethod<Method>
    Chunks convertToBlockImplKeysOnly(
        Method & method, Table & data, Arenas & aggregates_pools, bool final, bool return_single_block, size_t max_rows_per_block) const;

    template <typename Method, typename Table>
    Chunks convertToBlockImplFinal(
        Method & method,
        Table & data,
        Arena * arena,
        Arenas & aggregates_pools,
        bool use_compiled_functions,
        bool return_single_block,
        size_t max_rows_per_block,
        bool allow_having_prefilter,
        UntruncatedAggregationKeys * untruncated_keys) const;

    template <typename Method, typename Table>
    Chunks
    convertToBlockImplNotFinal(Method & method, Table & data, Arenas & aggregates_pools, size_t rows, bool return_single_block, size_t max_rows_per_block) const;

    /// Converts the table of bucket `bucket` into one chunk, or into chunks of at most `max_rows_per_chunk`
    /// rows when that is not 0. The Top-K conversions make one chunk, which holds few rows.
    /// `untruncated_keys`, when non-null and the bucket goes through a conversion that materializes
    /// only some of its groups (the Top-K one or the HAVING pre-filter), receives the byte size all
    /// of the bucket's keys would occupy materialized: the runtime
    /// dataflow statistics must describe the untruncated aggregation output (it prices the
    /// shipping term of the parallel-replicas plan, where the partial aggregation materializes
    /// every group), so the chunk of a truncated conversion cannot be measured as is.
    /// `merged_group_count`, when non-null, receives the bucket table's group count, which the group
    /// limit is checked against (see `checkMergedGroupLimit`): the chunk's row count understates it
    /// when the Top-K conversion truncates the chunk.
    /// `keep_table_buffer` leaves the converted table empty but with its buffer, for a caller that fills it again
    /// (the adaptive merge's units), where an ordinary conversion releases the buffer at once.
    /// `top_k_threshold` serves the Top-K conversion: a floor for a descending order, a ceiling for an
    /// ascending one. The caller guarantees that a cell ranked worse than the threshold has `bucket_top_k`
    /// groups ahead of it in the output of the aggregation's other conversions, so it cannot reach the top,
    /// and the conversion drops it. The worst rank of the order trivially qualifies: no cell is ranked worse.
    template <typename Method>
    AggregatedChunks convertOneBucketToChunks(
        AggregatedDataVariants & data_variants,
        Method & method,
        Arena * arena,
        bool final,
        Int32 bucket,
        UntruncatedAggregationKeys * untruncated_keys,
        size_t * merged_group_count,
        bool keep_table_buffer,
        std::optional<UInt64> top_k_threshold,
        size_t max_rows_per_chunk) const;

    /// The conversion above into one chunk, which the merges that output a chunk per bucket expect, such as
    /// `ConvertingAggregatedToChunksSource` feeding `ConvertingAggregatedToChunksTransform`.
    template <typename Method>
    AggregatedChunk convertOneBucketToChunk(
        AggregatedDataVariants & data_variants,
        Method & method,
        Arena * arena,
        bool final,
        Int32 bucket,
        UntruncatedAggregationKeys * untruncated_keys,
        size_t * merged_group_count,
        bool keep_table_buffer = false,
        std::optional<UInt64> top_k_threshold = std::nullopt) const;

    /// The dispatch over the two-level variants of the conversions above, with their parameters.
    AggregatedChunks convertOneBucketToChunks(
        AggregatedDataVariants & variants,
        Arena * arena,
        bool final,
        Int32 bucket,
        UntruncatedAggregationKeys * untruncated_keys,
        bool keep_table_buffer,
        std::optional<UInt64> top_k_threshold,
        size_t max_rows_per_chunk) const;
    AggregatedChunk convertOneBucketToChunk(
        AggregatedDataVariants & variants,
        Arena * arena,
        bool final,
        Int32 bucket,
        UntruncatedAggregationKeys * untruncated_keys = nullptr,
        bool keep_table_buffer = false,
        std::optional<UInt64> top_k_threshold = std::nullopt) const;

    /// The bucket-local Top-K conversion (see `Params::bucket_top_k`): materializes only the
    /// bucket's n best cells by their rank and destroys the rest, so the sorter
    /// upstream receives at most n candidate rows of the bucket instead of every group. It also drops the cells
    /// ranked worse than `top_k_threshold` (see `convertOneBucketToChunk`).
    template <typename Method>
    requires MapAggregationMethod<Method>
    AggregatedChunk convertOneBucketToChunkTopK(
        Method & method,
        Arena * arena,
        Arenas & pools_for_output,
        Int32 bucket,
        UntruncatedAggregationKeys * untruncated_keys,
        bool keep_table_buffer,
        std::optional<UInt64> top_k_threshold) const;

    /// `bucket_top_k` ranks groups by an aggregate, so it is never set for a set method, which has no aggregate
    /// functions at all. This overload exists only because the call site tests it at run time.
    template <typename Method>
    requires SetAggregationMethod<Method>
    AggregatedChunk convertOneBucketToChunkTopK(
        Method & method,
        Arena * arena,
        Arenas & pools_for_output,
        Int32 bucket,
        UntruncatedAggregationKeys * untruncated_keys,
        bool keep_table_buffer,
        std::optional<UInt64> top_k_threshold) const;

    /// The bucket-local Top-K conversion for a count rank, read as the inline count or as the count state, or for a
    /// rank finalized from a `uniqExact`, `uniqExactIf`, `max` or `min` state (see `bucket_top_k_rank`). The two count readings
    /// differ only in branches outside the scan loops, so they share an instantiation: a third one per method would
    /// grow the binary for no faster scan.
    template <bool finalized_rank, typename Method>
    requires MapAggregationMethod<Method>
    AggregatedChunk convertOneBucketToChunkTopKImpl(
        Method & method,
        Arena * arena,
        Arenas & pools_for_output,
        Int32 bucket,
        UntruncatedAggregationKeys * untruncated_keys,
        bool keep_table_buffer,
        std::optional<UInt64> top_k_threshold) const;

    /// See `Params::result_bucket_top_k`. Destroys the states of the groups it does not select.
    template <typename Method>
    requires MapAggregationMethod<Method>
    AggregatedChunk convertOneBucketToChunkResultTopK(
        Method & method,
        Arena * arena,
        Arenas & pools_for_output,
        Int32 bucket,
        bool keep_table_buffer) const;

    /// The rank of the group with state `place` when `Params::bucket_top_k` ranks by `uniqExact`, `uniqExactIf` or a
    /// keyed rank: the aggregate's result, finalized into `scratch` (see `createBucketTopKRankScratch`) emptied first.
    /// `insertResultInto` leaves the state valid for the merge and the conversion that follow.
    UInt64 finalizeBucketTopKRank(AggregateDataPtr place, IColumn & scratch, Arena * arena) const;

    /// The ranks of the groups with states `places`, as `finalizeBucketTopKRank` reads them, mapped like `bucketTopKRanks`:
    /// the results are finalized into `scratch`, emptied first, whose row `i` is the result of `places[i]`.
    [[nodiscard]] std::span<const UInt64> finalizeBucketTopKRanks(
        const PaddedPODArray<AggregateDataPtr> & places, IColumn & scratch, PaddedPODArray<UInt64> & keys, Arena * arena) const;

    /// The rank of the group with the aggregate states at `mapped` when `Params::bucket_top_k` is set: its
    /// count, kept in the cell for a lone `count`, or the distinct count of its `uniqExact` or `uniqExactIf`
    /// rank or the rank key of its `max` or `min`, finalized into `scratch`.
    UInt64 bucketTopKRank(AggregateDataPtr & mapped, IColumn * scratch, Arena * arena) const;

    /// The ranks in `column`, a result column of the aggregate `Params::bucket_top_k_rank_index` when `Params::bucket_top_k`
    /// is set, which is `UInt64` for a count rank. An `Extremum` or `PositiveSum` rank is mapped to its keys in `keys`, which
    /// the span then refers to.
    [[nodiscard]] std::span<const UInt64> bucketTopKRanks(const IColumn & column, PaddedPODArray<UInt64> & keys) const;

    /// `merged_group_count`, when non-null, receives the number of groups merged for the bucket:
    /// every group of the bucket (see `convertOneBucketToChunk`), or, with the top-K threshold
    /// merge, only the groups that can rank among its k best.
    AggregatedChunk mergeAndConvertOneBucketToChunk(
        ManyAggregatedDataVariants & variants,
        Arena * arena,
        bool final,
        Int32 bucket,
        std::atomic<bool> & is_cancelled,
        RuntimeDataflowStatisticsCacheUpdaterPtr updater,
        size_t * merged_group_count,
        std::atomic<int> * threshold_top_k_verdict = nullptr) const;

    /// The top-K threshold merge (see `Params::threshold_top_k`): merges and materializes only
    /// the groups that can rank among the bucket's k best by the ordering aggregate. Returns
    /// nothing when it declines at run time (a method it does not serve, a bucket too small
    /// for the pruning to pay for the setup, or a value distribution the threshold cannot cut;
    /// the latter verdict is shared across the buckets through `threshold_top_k_verdict`), and
    /// the caller falls back to the ordinary merge. `merged_group_count`, when non-null, receives
    /// the number of groups it merged. Defined in AggregatorThresholdTopK.cpp.
    std::optional<AggregatedChunk> tryMergeAndConvertOneBucketToChunkThresholdTopK(
        ManyAggregatedDataVariants & variants,
        Arena * arena,
        Int32 bucket,
        std::atomic<bool> & is_cancelled,
        std::atomic<int> * threshold_top_k_verdict,
        size_t * merged_group_count) const;

    template <typename Method>
    requires MapAggregationMethod<Method>
    std::optional<AggregatedChunk> mergeAndConvertOneBucketToChunkThresholdTopKImpl(
        ManyAggregatedDataVariants & variants,
        Arena * arena,
        Int32 bucket,
        std::atomic<bool> & is_cancelled,
        std::atomic<int> * threshold_top_k_verdict,
        size_t * merged_group_count) const;

    /// The threshold merge ranks groups by an aggregate's value, which a set method cannot have.
    /// This overload exists only because the call site tests it at run time.
    template <typename Method>
    requires SetAggregationMethod<Method>
    std::optional<AggregatedChunk> mergeAndConvertOneBucketToChunkThresholdTopKImpl(
        ManyAggregatedDataVariants & variants,
        Arena * arena,
        Int32 bucket,
        std::atomic<bool> & is_cancelled,
        std::atomic<int> * threshold_top_k_verdict,
        size_t * merged_group_count) const;

    AggregatedChunk prepareChunkAndFillWithoutKey(AggregatedDataVariants & data_variants, bool final, bool is_overflows) const;
    AggregatedChunks prepareChunksAndFillTwoLevel(AggregatedDataVariants & data_variants, bool final) const;

    /// A non-zero `max_rows_per_block` caps the size of the emitted chunks below `max_block_size`.
    template <bool return_single_block>
    std::conditional_t<return_single_block, AggregatedChunk, AggregatedChunks>
    prepareChunkAndFillSingleLevel(AggregatedDataVariants & data_variants, bool final, size_t max_rows_per_block = 0) const;

    template <typename Method>
    AggregatedChunks prepareChunksAndFillTwoLevelImpl(AggregatedDataVariants & data_variants, Method & method, bool final) const;

    /// The per-method body of `mergeSingleLevelPartitionsAndConvertToChunk`'s merge. `TwoLevelMethod` is the method's
    /// two-level counterpart, whose bucket function defines the partitions of the tables walked source by source.
    template <typename Method, typename TwoLevelMethod>
    void mergeSingleLevelPartitionsImpl(
        Method & dst_method,
        const std::vector<AggregatedDataVariants *> & sources,
        bool merge_by_cell_index,
        Arena * arena,
        size_t num_partitions,
        size_t first_partition,
        const ClaimMergePartition & claim,
        const ParallelMergeThreshold & parallel_merge,
        std::atomic<bool> & is_cancelled) const;

    template <typename State, typename Table>
    requires MapAggregationState<State>
    void mergeStreamsImplCase(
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
        DeferredMerges * deferred = nullptr) const;

    /// A set method has no aggregate states: merging a block back only re-registers its keys.
    template <typename State, typename Table>
    requires SetAggregationState<State>
    void mergeStreamsImplCase(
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
        DeferredMerges * deferred = nullptr) const;

    /// `arena_for_keys` used to store serialized aggregation keys (in methods like `serialized`) to save some space.
    /// If not provided, aggregates_pool is used instead. Refer to mergeBlocks() for an usage example.
    /// If `deferred` is not null, pairs of large states are collected there instead of being merged at the end of
    /// the block, so that the caller can merge them together with the large states of other blocks via
    /// `mergeDeferredLargeStates`; the caller must keep the block's columns alive until then.
    template <typename Method, typename Table>
    void mergeStreamsImpl(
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
        Arena * arena_for_keys = nullptr,
        DeferredMerges * deferred = nullptr) const;

    /// `for_sub_range` as in `executeImpl`, for `mergeOnBlockSmall`.
    template <bool for_sub_range, typename Method, typename Table>
    void mergeStreamsImpl(
        Arena * aggregates_pool,
        Method & method,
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
        DeferredMerges * deferred = nullptr) const;

    void mergeBlockWithoutKeyStreamsImpl(
        const Columns & columns,
        size_t rows,
        AggregatedDataVariants & result,
        std::atomic<bool> & is_cancelled) const;

    void mergeWithoutKeyStreamsImpl(
        AggregatedDataVariants & result,
        size_t row_begin,
        size_t row_end,
        const AggregateColumnsConstData & aggregate_columns_data,
        std::atomic<bool> & is_cancelled) const;

    template <typename Method>
    void mergeBucketImpl(
        ManyAggregatedDataVariants & data, Int32 bucket, Arena * arena, std::atomic<bool> & is_cancelled) const;

    template <typename Method>
    void convertBlockToTwoLevelImpl(
        Method & method,
        Arena * pool,
        ColumnRawPtrs & key_columns,
        const Columns & source,
        size_t rows,
        std::vector<AggregatedChunk> & destinations) const;

    template <typename Method, typename Table>
    void destroyImpl(Table & table) const;

    void destroyWithoutKey(
        AggregatedDataVariants & result) const;


    /** Checks constraints on the maximum number of keys for aggregation.
      * If it is exceeded, then, depending on the group_by_overflow_mode, either
      * - throws an exception;
      * - returns false, which means that execution must be aborted;
      * - sets the variable no_more_keys to true.
      */
    bool checkLimits(size_t result_size, bool & no_more_keys) const;

    /// Holds a throw-mode `max_rows_to_group_by` against the keys of an adaptive producer, which the size of
    /// its table stops counting once the table freezes: throws `TOO_MANY_ROWS` when `counter`, the distinct
    /// key counter of the producer, puts its keys over the limit by more than the error margin of the
    /// estimate.
    void checkEstimatedGroupLimit(const AdaptiveDistinctKeyCounter & counter) const;

    /// Arbitration between an external-aggregation spill and the kept-keys cutoff
    /// (see `Params::SharedKeptKeysControl`). Always true when the cutoff is not armed.
    /// May permanently abandon the cutoff, so call it only when the spill would proceed.
    bool spillAllowedUnderKeptKeysCutoff(bool no_more_keys, const AggregatedDataVariants & result) const;

    /// Re-inserts the keys of the last flush, with empty states, into the table it emptied, so
    /// they keep aggregating instead of being dropped by the `ANY` overflow mode. No-op unless
    /// the flush captured them.
    void reseedKeptKeysAfterSpill(AggregatedDataVariants & result) const;

    /// A plain `max_rows_to_group_by` with `ANY`: every flush puts the keys it wrote out back
    /// into the emptied table, so the limit counts every key ever admitted instead of restarting
    /// at each flush, and it bounds what is retained. The shared cutoff manages its own set.
    bool keepsKeysAcrossSpills() const
    {
        return params.max_rows_to_group_by != 0 && params.group_by_overflow_mode == OverflowMode::ANY
            && !params.shared_kept_keys_control;
    }

    void ensureLimitsFixedMapMerge(AggregatedDataVariantsPtr data) const;

    /// Check if data variants use fixed-size hash tables (key8/key16) suitable for parallel merge
    /// at single level.
    bool isTypeFixedSize(const ManyAggregatedDataVariants & data_variants) const;

    /// The columns must be alive while the instructions are used.
    void prepareAggregateInstructions(
        const Columns & columns,
        AggregateColumns & aggregate_columns,
        Columns & materialized_columns,
        AggregateFunctionInstructions & instructions,
        NestedColumnsHolder & nested_columns_holder) const;

    /// The instruction-building tail of `prepareAggregateInstructions`: the combinator
    /// unwrapping (-State, -Array) and the batch wiring for one aggregate whose argument
    /// pointers are already in place. Called directly by the adaptive drain, whose argument
    /// columns are rebuilt from the staged records already in that form.
    void buildAggregateFunctionInstruction(
        size_t i,
        bool has_sparse_arguments,
        AggregateColumns & aggregate_columns,
        AggregateFunctionInstructions & instructions,
        NestedColumnsHolder & nested_columns_holder) const;

    void addSingleKeyToAggregateColumns(
        AggregatedDataVariants & data_variants,
        MutableColumns & aggregate_columns) const;

    void addArenasToAggregateColumns(
        const AggregatedDataVariants & data_variants,
        MutableColumns & aggregate_columns) const;

    /// Appends the key row without creating an aggregate state. For callers that aggregate into
    /// the hash table and never read `data_variants.without_key`.
    void fillKeyColumnsWithSingleKey(
        Columns & key_columns, size_t key_row,
        MutableColumns & final_key_columns) const;

    /// Additionally creates a state in `data_variants.without_key`, owned by `data_variants` until
    /// `addSingleKeyToAggregateColumns` transfers it to the result columns.
    void createStatesAndFillKeyColumnsWithSingleKey(
        AggregatedDataVariants & data_variants,
        Columns & key_columns, size_t key_row,
        MutableColumns & final_key_columns) const;

    static bool hasSparseArguments(const AggregateFunctionInstruction * aggregate_instructions);

    static void addBatch(
        size_t row_begin, size_t row_end,
        const AggregateFunctionInstruction * inst,
        AggregateDataPtr * places,
        Arena * arena,
        bool all_places_are_non_null);

    static void addBatchSinglePlace(
        size_t row_begin, size_t row_end,
        const AggregateFunctionInstruction * inst,
        AggregateDataPtr place,
        Arena * arena);
};

inline ALWAYS_INLINE UInt64 Aggregator::bucketTopKRank(AggregateDataPtr & mapped, IColumn * scratch, Arena * arena) const
{
    switch (bucket_top_k_rank)
    {
        case BucketTopKRank::InlineCount:
            return getInlineCountState(mapped);
        case BucketTopKRank::CountState:
            return getCountState(mapped + offsets_of_aggregate_states[params.bucket_top_k_rank_index]);
        case BucketTopKRank::FinalizedResult:
        case BucketTopKRank::Extremum:
        case BucketTopKRank::PositiveSum:
            chassert(scratch);
            return finalizeBucketTopKRank(mapped, *scratch, arena);
    }
}

/** Get the aggregation variant by its type. */
template <typename Method> Method & getDataVariant(AggregatedDataVariants & variants);

#define M(NAME, IS_TWO_LEVEL) \
    template <> inline decltype(AggregatedDataVariants::NAME)::element_type & getDataVariant<decltype(AggregatedDataVariants::NAME)::element_type>(AggregatedDataVariants & variants) { return *variants.NAME; } /// NOLINT

APPLY_FOR_AGGREGATED_VARIANTS(M)

#undef M

}
