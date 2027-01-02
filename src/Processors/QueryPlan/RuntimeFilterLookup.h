#pragma once

#include <Core/ColumnWithTypeAndName.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Range.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/BloomFilter.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/Set.h>
#include <Interpreters/SplitBlockBloomFilter.h>
#include <Processors/QueryPlan/RuntimeFilterGeometry.h>
#include <Common/SharedLockGuard.h>
#include <Common/SharedMutex.h>

#include <atomic>
#include <cstddef>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>
#include <base/defines.h>
#include <base/types.h>
#include <boost/noncopyable.hpp>

namespace DB
{

class ReadBuffer;
class WriteBuffer;

class RuntimeFilter;
using UniqueRuntimeFilterPtr = std::unique_ptr<RuntimeFilter>;
using SharedRuntimeFilterPtr = std::shared_ptr<RuntimeFilter>;
using RuntimeFilterConstPtr = std::shared_ptr<const RuntimeFilter>;

struct RuntimeFilterStats
{
    std::atomic<Int64> rows_checked = 0;
    std::atomic<Int64> rows_passed = 0;
    std::atomic<Int64> rows_skipped = 0;
    std::atomic<Int64> blocks_processed = 0;
    std::atomic<Int64> blocks_skipped = 0;
    /// Looked up while the filter was registered but not built yet; such rows pass unfiltered.
    std::atomic<Int64> rows_before_ready = 0;
};

enum class RuntimeFilterKind : UInt8
{
    /// Not every build stream has published its keys, e.g. the query was cancelled.
    Incomplete,
    /// No build keys.
    Empty,
    SingleValue,
    ExactSet,
    /// `NOT IN`
    PartialExactSet,
    DenseBitset,
    BloomFilter,
    SharedFixedHashMap,
    /// Covers the whole build side, including spilled buckets.
    JoinBloomFilter,
    Disabled,
};

enum class RuntimeFilterDisabledReason : UInt8
{
    None,
    /// Too many keys for the exact set, and the key type has no approximate filter.
    ExactSetOverflow,
    BloomFilterPredictedSaturated,
    BloomFilterSaturated,
    /// The exact set overflowed and the build streams left Bloom filter construction to the join.
    LeftToJoinBloomFilter,
};

[[nodiscard]] std::string_view toString(RuntimeFilterKind kind);
[[nodiscard]] std::string_view toString(RuntimeFilterDisabledReason reason);

struct RuntimeFilterDescription
{
    RuntimeFilterKind kind = RuntimeFilterKind::Incomplete;
    RuntimeFilterDisabledReason disabled_reason = RuntimeFilterDisabledReason::None;
    std::optional<UInt64> keys;
    std::optional<UInt64> bytes;
    /// Bloom filters only.
    std::optional<Float64> set_bits_ratio;
    /// The kind of the filter that was registered under the same key before it was replaced, see `IRuntimeFilterLookup::replace`.
    std::optional<RuntimeFilterKind> replaced_kind;
};

struct RuntimeFilterConfig
{
    const Float64 pass_ratio_threshold_for_disabling = 0.7;
    const UInt64 blocks_to_skip_before_reenabling = 30;
};

namespace detail
{

struct RuntimeFilterBuildState
{
    explicit RuntimeFilterBuildState(size_t filters_to_merge_, bool inserts_are_finished_ = false)
        : filters_to_merge(filters_to_merge_)
        , inserts_are_finished(inserts_are_finished_)
    {
    }

    void assertCanInsert() const;
    void assertCanFind() const;
    void assertCanMerge() const;
    [[nodiscard]] bool hasPendingMerges() const { return filters_to_merge != 0; }
    [[nodiscard]] bool isFinished() const { return inserts_are_finished; }
    void finishMerge();
    void finishInserts() { inserts_are_finished = true; }

private:
    size_t filters_to_merge = 0;
    bool inserts_are_finished = false;
};

/// Build-side key range collected for storage index analysis.
/// Access is synchronized by the owning RuntimeFilter.
class RuntimeFilterIndexAnalysis
{
public:
    RuntimeFilterIndexAnalysis(const DataTypePtr & data_type, bool positive_filter_);

    void enable() { enabled = true; }
    void disable() { enabled = false; }
    [[nodiscard]] bool isEnabled() const { return enabled; }
    [[nodiscard]] bool canUseExactValues() const { return enabled && positive_filter; }
    void insert(const IColumn & values);
    void mergeFrom(const RuntimeFilterIndexAnalysis & source);
    void setRange(const Range & range);
    [[nodiscard]] std::optional<Range> getRange() const;

private:
    static bool supportsDataType(const DataTypePtr & data_type);
    void extendRange(const Field & new_min, const Field & new_max);

    const bool range_supported;
    const bool positive_filter;
    bool enabled = false;
    bool has_range = false;
    Field range_min{};
    Field range_max{};
};

/// Thread-safe, nonnegative row budget used to throttle runtime-filter evaluation.
class RuntimeFilterSkipBudget
{
public:
    /// Add `rows * multiplier` to the budget, saturating at the maximum representable value.
    void replenish(UInt64 rows, UInt64 multiplier);

    /// Consume `rows` and return whether enough budget remains to skip the current block.
    bool consume(size_t rows);

private:
    std::atomic<Int64> rows_to_skip = 0;
};
}

class RuntimeFilterEvaluationState
{
public:
    explicit RuntimeFilterEvaluationState(RuntimeFilterConfig config_);

    /// `values_looked_up` can be less than `rows_checked`, e.g. for a `LowCardinality` key.
    void updateStats(UInt64 rows_checked, UInt64 rows_passed, UInt64 values_looked_up) const;
    void recordLookupBeforeReady(UInt64 rows) const { stats->rows_before_ready += rows; }
    const RuntimeFilterStats & getStats() const { return *stats; }
    /// Drops the statistics of this state and shares those of `other`, so both count into the same counters.
    void shareStatsWith(const RuntimeFilterEvaluationState & other) { stats = other.stats; }
    const RuntimeFilterConfig & getConfig() const { return config; }
    void markKeySetDropped() { key_set_dropped = true; }
    bool isKeySetDropped() const { return key_set_dropped.load(); }

    /// Checks if a block should bypass the filter because its key set was dropped or evaluation is temporarily throttled.
    bool shouldSkip(size_t next_block_rows) const;

private:
    void recordSkippedBlock(size_t rows_skipped) const;

    const RuntimeFilterConfig config;

    std::shared_ptr<RuntimeFilterStats> stats = std::make_shared<RuntimeFilterStats>();

    mutable detail::RuntimeFilterSkipBudget skip_budget;
    std::atomic<bool> key_set_dropped = false;
};

template <bool negate>
class ExactSetRuntimeFilter
{
public:
    static constexpr bool is_prebuilt = false;

    ExactSetRuntimeFilter(const DataTypePtr & filter_column_target_type_, UInt64 bytes_limit_, UInt64 exact_values_limit_);

    [[nodiscard]] bool isFull() const noexcept { return is_full; }

    /// Bound the bytes of the stored keys instead of the hash table buffer. Call before inserts.
    void boundKeyBytes() { bound_key_bytes = true; }

    size_t insert(ColumnPtr values);
    void finishInsert();
    void finishInsert(RuntimeFilterEvaluationState & evaluation_state);
    /// `rows_passed` is set only when the probe can count the passed rows for free while producing
    /// the mask; otherwise it is left untouched and the caller derives the count from the mask.
    ColumnPtr find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const;
    [[nodiscard]] ColumnPtr getValuesColumn() const;
    void mergeFrom(const ExactSetRuntimeFilter & source);
    void releaseExactValues();
    [[nodiscard]] ColumnPtr getRecordedKeyValues() const;
    [[nodiscard]] DataTypePtr getTargetType() const { return filter_column_target_type; }
    [[nodiscard]] RuntimeFilterDescription describe() const;

private:
    struct Empty
    {
        ColumnPtr column;
    };

    struct Single
    {
        ColumnPtr column;
    };

    struct Many
    {
        SetPtr exact_values;
    };

    using LookupState = std::variant<Empty, Single, Many>;

    Set & getExactValues();
    [[nodiscard]] const Set & getExactValues() const;
    /// The bytes of the set that `bytes_limit` bounds.
    [[nodiscard]] size_t getSetBytes() const;
    /// The keys of the filter from the elements of the set.
    [[nodiscard]] ColumnPtr fromSetElements(const Columns & set_elements) const;
    /// The keys of the set for the keys of the filter: the elements of a tuple key if `unpack_tuple`, else the key itself.
    [[nodiscard]] Columns toSetKeys(const ColumnPtr & values) const;
    [[nodiscard]] ColumnsWithTypeAndName toSetKeys(const ColumnWithTypeAndName & values) const;

    const DataTypePtr filter_column_target_type;
    const bool argument_can_have_nulls;
    /// The set holds only the non-NULL keys, as values of the nested type.
    const bool drop_null_keys;
    /// The set has one key per element of a tuple key instead of the tuple as one key.
    const bool unpack_tuple;
    const UInt64 bytes_limit;
    const UInt64 exact_values_limit;

    LookupState lookup_state;

    bool bound_key_bytes = false;
    bool is_full = false;
    bool is_finished = false;
};

extern template class ExactSetRuntimeFilter<false>;
extern template class ExactSetRuntimeFilter<true>;

/// Bloom-backed runtime filter for approximate set membership checks.
class ApproximateSetRuntimeFilter
{
public:
    static constexpr bool is_prebuilt = false;

    /// `Classic` is the layout of `BloomFilter`, the only one in the serialized state.
    enum class Layout : UInt8
    {
        SplitBlock,
        Classic,
    };

    static bool isDataTypeSupported(const DataTypePtr & data_type);

    /// `SplitBlock` ignores `bloom_filter_hash_functions_`: it sets `SplitBlockBloomFilter::BITS_PER_KEY` bits per key.
    ApproximateSetRuntimeFilter(UInt64 bytes_limit_, UInt64 bloom_filter_hash_functions_, Layout layout = Layout::SplitBlock);

    /// Takes the keys of the rows from `first_row` on, at most `max_rows` of them.
    void insert(ColumnPtr values, size_t first_row = 0, size_t max_rows = std::numeric_limits<size_t>::max());
    /// Sets `rows_passed` to the number of rows that passed the filter: the bloom probe counts the
    /// matches while filling the mask, so the caller must not rescan the mask to collect stats.
    ColumnPtr find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const;
    void mergeFrom(const ApproximateSetRuntimeFilter & source);

    /// The hashes of keys for a Bloom filter of `layout`, without the rows where the key is NULL.
    struct KeyHashes
    {
        Layout layout = Layout::SplitBlock;
        PaddedPODArray<UInt64> hashes;
        PaddedPODArray<BloomFilterHashPair> hash_pairs;
    };

    /// Hashes the keys as `insert` does. It needs no Bloom filter, so the hashes can be calculated by the thread
    /// that has the keys, and only inserted by the thread that has the filter, see `AdaptiveSetRuntimeFilter::prepareForMerge`.
    [[nodiscard]] static KeyHashes hashKeys(const ColumnPtr & values, Layout layout);
    [[nodiscard]] Layout getLayout() const;
    void insertHashes(const KeyHashes & key_hashes);

    struct BitCounts
    {
        size_t set_bits = 0;
        size_t total_bits = 0;

        /// If too many bits are set, the filter rejects little.
        [[nodiscard]] bool exceed(Float64 max_ratio_of_set_bits) const
        {
            return static_cast<Float64>(set_bits) > max_ratio_of_set_bits * static_cast<Float64>(total_bits);
        }
    };

    [[nodiscard]] BitCounts countBits() const;
    [[nodiscard]] bool isWorthUsing(Float64 max_ratio_of_set_bits_in_bloom_filter) const;
    [[nodiscard]] RuntimeFilterDescription describe() const;

    /// Writes the bloom filter parameters followed by its raw bits.
    void serialize(WriteBuffer & out) const;

    /// Reads the state written by `serialize`. The parameters found in the data are validated
    /// against the plan's geometry: every node of one filter exchange must allocate the same bits.
    static ApproximateSetRuntimeFilter deserialize(ReadBuffer & in, const RuntimeFilterGeometry & geometry);

private:
    void insertIntoBloomFilter(const ColumnPtr & values, size_t first_row, size_t max_rows);

    std::variant<SplitBlockBloomFilter, BloomFilter> bloom_filter;
};

/// Exact runtime filter for (U)Int8 and (U)Int16 keys: one bit per value of the key type.
class DenseBitsetRuntimeFilter
{
public:
    static bool isDataTypeSupported(const DataTypePtr & data_type);

    explicit DenseBitsetRuntimeFilter(const DataTypePtr & filter_column_target_type_);

    void insert(const ColumnPtr & values, size_t first_row = 0);
    void mergeFrom(const DenseBitsetRuntimeFilter & source);
    /// Sets `rows_passed`.
    ColumnPtr find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const;
    [[nodiscard]] ColumnPtr getValuesColumn() const;
    [[nodiscard]] RuntimeFilterDescription describe() const;

private:
    const DataTypePtr filter_column_target_type;
    /// At most 8 KiB, so a plain vector: it is counted, but not refused at the memory limit, and the switch from the
    /// exact set cannot throw halfway.
    std::vector<UInt64> words; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- must not be refused at the memory limit, see above
};

/// The Bloom filters that the streams of a pipeline fill for one runtime filter are merged when the streams end, and
/// only the merged filter shows that too many of its bits are set and that it has to be dropped: by then every key
/// of the build side has been hashed in vain. The filters that have this object in common add their bits to it from
/// time to time while they are filled, so that all of them stop as soon as their bits together are too many.
class RuntimeBloomFilterSaturation
{
public:
    /// `filters_` is the number of the filters that have this object in common.
    explicit RuntimeBloomFilterSaturation(size_t filters_);

    /// Whether the bits added so far are too many. Once true, it stays true.
    [[nodiscard]] bool isReached() const { return reached.load(std::memory_order_relaxed); }

    /// Adds the bits of `partial`, a filter that is still being filled and that has taken `rows_since_last_add` rows
    /// since it was added last; all the filters added have the same size and layout. Returns nullopt if the bits
    /// are too many now, see `isReached`. Otherwise returns the number of rows that `partial` can take before it
    /// has to be added again. It is the number of keys that the bits have room for until they are too many,
    /// divided among the filters as if all of them took keys equally fast, and multiplied by the number of rows
    /// that it took `partial` to add one new key: rows that repeat the keys do not bring the bits closer to that.
    std::optional<size_t> add(
        const ApproximateSetRuntimeFilter & partial, Float64 max_ratio_of_set_bits, UInt64 bits_set_per_key, size_t rows_since_last_add);

private:
    const size_t filters;
    std::atomic<bool> reached{false};
    std::mutex mutex;
    std::optional<ApproximateSetRuntimeFilter> bits TSA_GUARDED_BY(mutex);
    /// The number of different keys that set as many bits as `bits` has, by the estimate of `add`.
    Float64 keys TSA_GUARDED_BY(mutex) = 0;
};

using RuntimeBloomFilterSaturationPtr = std::shared_ptr<RuntimeBloomFilterSaturation>;

/// On exact-set overflow, eligible 8-bit and 16-bit integers use a dense bitset.
/// Other keys use a Bloom filter unless the stream leaves it to the join or statistics predict saturation.
class AdaptiveSetRuntimeFilter
{
public:
    static constexpr bool is_prebuilt = false;

    static bool isDataTypeSupported(const DataTypePtr & data_type);

    AdaptiveSetRuntimeFilter(
        const DataTypePtr & filter_column_target_type_,
        const RuntimeFilterGeometry & geometry_,
        std::optional<UInt64> distinct_keys_hint_,
        bool distinct_keys_hint_matches_filter_key_);

    void insert(ColumnPtr values);
    void finishInsert(RuntimeFilterEvaluationState & evaluation_state);
    /// Forwards `rows_passed` to the underlying exact/approximate filter (see their docs).
    ColumnPtr find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const;
    void mergeFrom(const AdaptiveSetRuntimeFilter & source);
    /// Call on a filter that is going to be merged into another one, before `mergeFrom`. It hashes the keys of
    /// an exact set for the Bloom filter that the other filter may have by then: otherwise `mergeFrom` hashes them
    /// under the lock of the other filter, which the build streams of the filter take one after another.
    void prepareForMerge();
    [[nodiscard]] ColumnPtr getRecordedKeyValues() const;
    [[nodiscard]] DataTypePtr getTargetType() const { return filter_column_target_type; }
    [[nodiscard]] RuntimeFilterDescription describe() const;

    /// Records the range of the inserted keys, so that it is serialized and merged with the state. A
    /// transported partial needs it: no `RuntimeFilter` is around it to record the range for index
    /// analysis, and a bloom filter cannot give the range back.
    void enableKeyRangeTracking() { key_range.enable(); }

    /// Makes a transported partial bound its exact set by the bytes of the stored keys, and switch to an
    /// approximate set of the `Classic` layout instead of a dense bitset or a split block bloom filter, which the
    /// serialized state cannot carry. Transport raises
    /// `exact_bytes_limit` to the estimated keys times the key width, and the hash table buffer would
    /// reach that bound long before the keys do. A local filter keeps the buffer bound. Call before inserts.
    void boundExactSetByKeyBytes();

    /// Bounds the work that is spent on a Bloom filter which is going to be dropped. It is for a filter that is built
    /// in addition to other filters and may reject no row that they pass, such as the filter on the tuple of the keys
    /// of a JOIN: the build side pays for it on every row, while its use is not known before the probe.
    ///
    /// The Bloom filter keeps the size of the geometry even when `distinct_keys_hint` asks for more, so a build
    /// side with many distinct keys saturates it. With the hint the filter is not even started then. Without it, the
    /// filters that have `saturation` in common stop being filled as soon as their bits together are too many,
    /// instead of all the keys being hashed to find that out when the filters are merged. `saturation` may be
    /// nullptr: then a filter stops only by the hint. Call before inserts.
    void boundBloomFilterBuild(RuntimeBloomFilterSaturationPtr saturation);

    /// Empty if tracking is off or the range is not known.
    [[nodiscard]] std::optional<Range> getKeyRange() const { return key_range.getRange(); }

    void leaveBloomFilterToJoin() { leave_bloom_filter_to_join = true; }
    [[nodiscard]] bool waitsForJoinBloomFilter() const;
    /// Fill limit adjusted for the number of bits set per key.
    [[nodiscard]] Float64 maxRatioOfSetBits() const;

    /// Writes the raw filter state (exact values or bloom filter bits, and the key range) so that a
    /// partial filter can be sent to another server and merged there. Captures the state: further
    /// inserts and merges throw. Exact values are written as a `Native` block at `native_revision`.
    void serialize(WriteBuffer & out, UInt64 native_revision);

    /// Reads the state written by `serialize`. Throws if the bloom parameters in the data differ from
    /// `geometry_`.
    static AdaptiveSetRuntimeFilter deserialize(
        ReadBuffer & in, const DataTypePtr & filter_column_target_type_, const RuntimeFilterGeometry & geometry_, UInt64 native_revision);

private:
    using ExactFilter = ExactSetRuntimeFilter<false>;
    struct KeySetDropped
    {
        /// No default: a dropped key set shows as `disabled` in `EXPLAIN ANALYZE`, which has to say why.
        explicit KeySetDropped(RuntimeFilterDisabledReason reason_)
            : reason(reason_)
        {
            chassert(reason != RuntimeFilterDisabledReason::None);
        }

        RuntimeFilterDisabledReason reason;
    };
    using Filter = std::variant<ExactFilter, DenseBitsetRuntimeFilter, ApproximateSetRuntimeFilter, KeySetDropped>;

    void insert(ColumnPtr values, Filter & filter);
    void dropKeySet(Filter & filter, RuntimeFilterDisabledReason reason);
    /// The replacement also takes the rows of `block` from `first_row` on.
    void switchFromExactFilter(Filter & filter, const ColumnPtr & block = nullptr, size_t first_row = 0);
    void switchToDenseBitset(Filter & filter, const ColumnPtr & block, size_t first_row);
    ApproximateSetRuntimeFilter * switchToApproximateFilter(Filter & filter, const ColumnPtr & block = nullptr, size_t first_row = 0);

    /// Inserts `values`, giving the rows to the Bloom filter in parts, and checks `bloom_filter_saturation` in between.
    void insertUntilBloomFilterSaturated(const ColumnPtr & values);

    /// Disables approximate filter if it is likely to have bad selectivity.
    void checkApproximateFilterWorthiness(
        RuntimeFilterEvaluationState & evaluation_state, const ApproximateSetRuntimeFilter & approximate_filter) const;

    [[nodiscard]] UInt64 bitsSetPerKey() const;

    const DataTypePtr filter_column_target_type;
    /// Bloom size used after the exact set overflows. Every task that merges one filter must use the same
    /// size, so it does not follow `exact_bytes_limit`.
    const UInt64 bloom_filter_bytes;
    const UInt64 bloom_filter_hash_functions;
    const Float64 max_ratio_of_set_bits_in_bloom_filter = 0.7;
    /// Measured distinct build-side keys from prior statistics, used to choose the bloom filter size.
    const std::optional<UInt64> distinct_keys_hint;
    /// Whether the hint counts distinct values of this complete filter key, rather than only providing an upper bound.
    const bool distinct_keys_hint_matches_filter_key;

    detail::RuntimeFilterIndexAnalysis key_range;
    Filter filter;
    /// Guards against inserts after `serialize` already captured the state: they would be silently
    /// missing from the transported partial.
    bool state_serialized = false;
    bool dense_bitset_allowed = true;
    bool split_block_bloom_allowed = true;

    /// See `boundBloomFilterBuild`.
    bool bloom_filter_growth_allowed = true;
    RuntimeBloomFilterSaturationPtr bloom_filter_saturation;
    /// The rows that the Bloom filter takes between two additions of its bits to `bloom_filter_saturation`, and
    /// the rows it has taken since the last one.
    size_t rows_between_saturation_checks = 0;
    size_t rows_since_saturation_check = 0;
    bool leave_bloom_filter_to_join = false;
    /// See `prepareForMerge`.
    std::optional<ApproximateSetRuntimeFilter::KeyHashes> key_hashes_for_merge;
};

/// Runtime filter that delegates probe to a function captured at publication time.
/// Used to share an already-built data structure (e.g. `HashJoin`'s `FixedHashMap`)
/// as a runtime filter without copying the data. The `probe_fn` closure is expected
/// to hold a `shared_ptr` to the underlying structure, so the data stays alive as
/// long as this filter is alive.
class SharedFixedHashTableRuntimeFilter
{
public:
    static constexpr bool is_prebuilt = true;

    using ProbeFn = std::function<ColumnPtr(const ColumnWithTypeAndName &)>;

    SharedFixedHashTableRuntimeFilter(
        const DataTypePtr & filter_column_target_type_,
        ProbeFn probe_fn_,
        std::optional<Range> key_range_ = {},
        ColumnPtr recorded_key_values_ = {});

    /// All build entry points are no-ops: the data was built inside `HashJoin` already.
    void insert(ColumnPtr) { }
    void finishInsert(RuntimeFilterEvaluationState &) { }
    void mergeFrom(const SharedFixedHashTableRuntimeFilter &) { }
    ColumnPtr find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const;
    ColumnPtr getRecordedKeyValues() const { return recorded_key_values; }
    DataTypePtr getTargetType() const { return filter_column_target_type; }
    const std::optional<Range> & getInitialKeyRange() const { return key_range; }
    [[nodiscard]] RuntimeFilterDescription describe() const;

private:
    const DataTypePtr filter_column_target_type;
    ProbeFn probe_fn;
    std::optional<Range> key_range;
    ColumnPtr recorded_key_values;
};

/// Probe keys must use the representation inserted by the join, either the key bytes or a `PackedStringJoinKey`.
class JoinBloomFilter
{
public:
    static constexpr bool is_prebuilt = true;

    enum class KeyHashing : UInt8
    {
        Bytes,
        PackedString,
    };

    JoinBloomFilter(
        DataTypePtr filter_column_target_type_,
        KeyHashing key_hashing_,
        std::shared_ptr<const SplitBlockBloomFilter> bloom_filter_,
        std::optional<Range> key_range_);

    void finishInsert(RuntimeFilterEvaluationState &) { }
    void mergeFrom(const JoinBloomFilter &) { }
    ColumnPtr find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const;
    [[nodiscard]] ColumnPtr getRecordedKeyValues() const { return nullptr; }
    [[nodiscard]] DataTypePtr getTargetType() const { return filter_column_target_type; }

    /// Hashes the key bytes for `KeyHashing::Bytes`.
    [[nodiscard]] static PaddedPODArray<UInt64> hashKeys(const IColumn & keys);
    [[nodiscard]] const std::optional<Range> & getInitialKeyRange() const { return key_range; }
    [[nodiscard]] RuntimeFilterDescription describe() const;

private:
    DataTypePtr filter_column_target_type;
    KeyHashing key_hashing;
    std::shared_ptr<const SplitBlockBloomFilter> bloom_filter;
    std::optional<Range> key_range;
};

class RuntimeFilter final
{
public:
    using ExactContains = ExactSetRuntimeFilter<false>;
    using ExactNotContains = ExactSetRuntimeFilter<true>;
    using Adaptive = AdaptiveSetRuntimeFilter;
    using SharedFixedHashTable = SharedFixedHashTableRuntimeFilter;
    using JoinBloom = JoinBloomFilter;

private:
    using Filter = std::variant<ExactContains, ExactNotContains, Adaptive, SharedFixedHashTable, JoinBloom>;

    struct Data
    {
        detail::RuntimeFilterBuildState build_state;
        Filter filter;
        detail::RuntimeFilterIndexAnalysis index_analysis;
    };

    template <typename FilterImpl>
    static Data makeData(size_t filters_to_merge, FilterImpl && filter)
    {
        using FilterType = std::decay_t<FilterImpl>;
        auto target_type = filter.getTargetType();
        std::optional<Range> initial_range;
        if constexpr (std::is_same_v<FilterType, Adaptive>)
            initial_range = filter.getKeyRange();
        Data result{
            detail::RuntimeFilterBuildState(FilterType::is_prebuilt ? 0 : filters_to_merge, FilterType::is_prebuilt),
            Filter(std::forward<FilterImpl>(filter)),
            detail::RuntimeFilterIndexAnalysis(target_type, !std::is_same_v<FilterType, ExactNotContains>)};
        if constexpr (FilterType::is_prebuilt)
        {
            result.index_analysis.enable();
            initial_range = std::get<FilterType>(result.filter).getInitialKeyRange();
        }
        /// Kept even before `enableIndexAnalysis`: it is used only after that call.
        if (initial_range)
            result.index_analysis.setRange(*initial_range);
        return result;
    }

    RuntimeFilter(RuntimeFilterConfig config_, Data data_);

public:
    template <typename FilterImpl>
    RuntimeFilter(size_t filters_to_merge_, RuntimeFilterConfig config_, FilterImpl && filter_)
        : RuntimeFilter(std::move(config_), makeData(filters_to_merge_, std::forward<FilterImpl>(filter_)))
    {
    }

    void insert(ColumnPtr values);

    /// No more inserts after this call, only finds.
    void finishInsert();

    /// Looks up each value and returns column of Bool values.
    ColumnPtr find(const ColumnWithTypeAndName & values) const;

    /// Whether building and all expected merges have finished.
    bool isReady() const
    {
        SharedLockGuard lock(mutex);
        return data.build_state.isFinished();
    }

    /// Add all keys from one filter to the other so that destination filter contains the union of both filters.
    /// The source must be a distinct filter. Both filters are locked in stable address order.
    void merge(const RuntimeFilter & source);
    /// Call before `merge` on the source, out of the lock of the destination, see `AdaptiveSetRuntimeFilter::prepareForMerge`.
    void prepareForMerge();

    /// Requires an adaptive filter. Call before the first insert.
    void leaveBloomFilterToJoin();
    /// True once every expected merge has finished and the merged filter left its Bloom filter to the join. False while
    /// merges are pending, even if one stream has already left its filter to the join.
    bool waitsForJoinBloomFilter() const;
    /// Requires an adaptive filter left to the join.
    Float64 maxRatioOfSetBitsInBloomFilter() const;

    /// Opt in to collecting build-side metadata for storage index analysis.
    void enableIndexAnalysis();
    ColumnPtr getRecordedKeyValues() const;
    std::optional<Range> getRecordedKeyRanges() const;
    DataTypePtr getFilterColumnTargetType() const { return filter_column_target_type; }

    /// Usage statistics
    const RuntimeFilterStats & getStats() const { return evaluation_state.getStats(); }
    const RuntimeFilterConfig & getConfig() const { return evaluation_state.getConfig(); }

    /// Counts the rows of a block that passed unfiltered because the filter was not ready.
    void recordLookupBeforeReady(UInt64 rows) const { evaluation_state.recordLookupBeforeReady(rows); }

    [[nodiscard]] RuntimeFilterDescription describe() const;

    /// Makes this filter continue `replaced` under its key: it counts into the statistics of `replaced`, which may
    /// have been probed already, and `describe` names it. Call before this filter is published.
    void supersede(const RuntimeFilter & replaced);

private:
    const DataTypePtr filter_column_target_type;

    RuntimeFilterEvaluationState evaluation_state;
    std::optional<RuntimeFilterKind> replaced_kind;
    mutable SharedMutex mutex;
    Data data TSA_GUARDED_BY(mutex);
};

/// Store and find per-query runtime filters that are used for optimizing some kinds of JOINs
/// by early pre-filtering of the left side of the JOIN.
struct IRuntimeFilterLookup : boost::noncopyable
{
    virtual ~IRuntimeFilterLookup() = default;

    /// Add a runtime filter under the given rendezvous key. `display_name` is the readable structural
    /// id kept only for logging; the lookup is keyed by `key`.
    virtual void add(const String & key, const String & display_name, UniqueRuntimeFilterPtr runtime_filter) = 0;

    /// Publish a prebuilt filter and preserve statistics from the previous filter under the same key.
    virtual void replace(const String & name, UniqueRuntimeFilterPtr runtime_filter) = 0;

    /// Return a registered filter, which may still be building. Check `isReady` before probing.
    [[nodiscard]] virtual RuntimeFilterConstPtr find(const String & name) const = 0;

    /// Mark the key while building the pipeline, before any stream starts inserting.
    virtual void leaveBloomFilterToJoin(const String & key) = 0;
    [[nodiscard]] virtual bool isLeftToJoinBloomFilter(const String & key) const = 0;

    /// Log various RuntimeFilter usage statistics such as number of filtered rows
    virtual void logStats() const { }
};

using RuntimeFilterLookupPtr = std::shared_ptr<IRuntimeFilterLookup>;

RuntimeFilterLookupPtr createRuntimeFilterLookup();

/// A runtime filter (by rendezvous key) bound to the left-side key to prune by.
struct RuntimeFilterIndexAnalysisDescriptor
{
    /// `key_` computes the probe key from the columns of the read. It has one output, the key as the filter gets it,
    /// and no aliases.
    RuntimeFilterIndexAnalysisDescriptor(String filter_id_, ActionsDAG key_);

    String filter_id;

    [[nodiscard]] const ActionsDAG & getKey() const { return *key; }
    [[nodiscard]] const ActionsDAG::Node & getKeyNode() const { return *key->getOutputs().front(); }
    /// The columns of the read that the key is computed from.
    [[nodiscard]] const ActionsDAG::NodeRawConstPtrs & getKeyInputs() const { return key->getInputs(); }
    /// The key is computed from at least one of the columns.
    [[nodiscard]] bool readsAnyOf(const Names & columns) const;
    /// The column, if the key is one column of the read with at most a cast above it; otherwise nullptr.
    [[nodiscard]] const ActionsDAG::Node * tryGetKeyColumn() const;
    /// The key is `tuple(key1, key2, ...)` of several columns of the read, each with at most a cast above it:
    /// the key of the filter on all the keys of a multi-key JOIN.
    [[nodiscard]] bool isTupleOfKeys() const;
    /// The key is the global row index of the read with at most a cast above it.
    [[nodiscard]] bool isGlobalRowIndex() const;

private:
    std::shared_ptr<const ActionsDAG> key;
};
using RuntimeFilterIndexAnalysisDescriptors = VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor>;

/// The `buildRuntimeRangePredicate` DAG of the JOIN runtime filters every row of a read passes, built once all of them are.
/// Shared by everything that prunes the read by them: the data files of an Iceberg table and the Parquet row groups.
class RuntimeFilterPruningPredicate
{
public:
    RuntimeFilterPruningPredicate(RuntimeFilterIndexAnalysisDescriptors descriptors_, RuntimeFilterLookupPtr lookup_, ContextPtr context_);

    /// nullopt while some filter is not built; then the predicate, or nullptr if no filter gives an `IN` set or a range.
    [[nodiscard]] std::optional<std::shared_ptr<const ActionsDAG>> tryGet() const;

    [[nodiscard]] const RuntimeFilterIndexAnalysisDescriptors & getDescriptors() const { return descriptors; }

private:
    const RuntimeFilterIndexAnalysisDescriptors descriptors;
    const RuntimeFilterLookupPtr lookup;
    const ContextPtr context;

    mutable std::mutex mutex;
    mutable bool built TSA_GUARDED_BY(mutex) = false;
    mutable std::shared_ptr<const ActionsDAG> predicate_dag TSA_GUARDED_BY(mutex);
};

/// Name of the `_part_offset + _part_starting_offset` key node of a global row index descriptor.
/// The reader recognizes the key by this name, in a predicate on the global row index only.
inline constexpr std::string_view runtime_filter_global_row_index_node_name = "plus(_part_offset, _part_starting_offset)";

/// The node is `_part_offset + _part_starting_offset` in either order, the global row index of a `MergeTree` read.
/// Aliases of the two columns are looked through.
[[nodiscard]] bool isRuntimeFilterGlobalRowIndex(const ActionsDAG::Node & node);

/// Whether a runtime filter over a key of this type tracks the [min, max] envelope, i.e.
/// can produce a range predicate even after the exact value set overflows into a bloom filter.
bool runtimeFilterKeySupportsMinMaxRange(const DataTypePtr & type);

/// AND the descriptors into one pruning predicate; nullptr if none (fail-open).
const ActionsDAG::Node * buildRuntimeRangePredicate(
    const IRuntimeFilterLookup & lookup,
    const VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> & descriptors,
    ActionsDAG & dag,
    const ContextPtr & context);

}
