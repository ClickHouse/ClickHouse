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
    /// Built by the join from its hash table, see `join_runtime_bloom_filter_lazy`.
    HashTableBloomFilter,
    Disabled,
};

enum class RuntimeFilterDisabledReason : UInt8
{
    None,
    /// Too many keys for the exact set, and the key type has no approximate filter.
    ExactSetOverflow,
    BloomFilterPredictedSaturated,
    BloomFilterSaturated,
    /// The build streams left the bloom filter to the join, which has not built it from its hash table,
    /// see `join_runtime_bloom_filter_lazy`.
    DeferredToHashTable,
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

    void updateStats(UInt64 rows_checked, UInt64 rows_passed) const;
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
    [[nodiscard]] ColumnPtr toFilterColumnType(const ColumnPtr & set_elements) const;

    const DataTypePtr filter_column_target_type;
    const bool argument_can_have_nulls;
    /// The set holds only the non-NULL keys, as values of the nested type.
    const bool drop_null_keys;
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

    void insert(ColumnPtr values, size_t first_row = 0);
    /// Sets `rows_passed` to the number of rows that passed the filter: the bloom probe counts the
    /// matches while filling the mask, so the caller must not rescan the mask to collect stats.
    ColumnPtr find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const;
    void mergeFrom(const ApproximateSetRuntimeFilter & source);
    [[nodiscard]] bool isWorthUsing(Float64 max_ratio_of_set_bits_in_bloom_filter) const;
    [[nodiscard]] RuntimeFilterDescription describe() const;

    /// Writes the bloom filter parameters followed by its raw bits.
    void serialize(WriteBuffer & out) const;

    /// Reads the state written by `serialize`. The parameters found in the data are validated
    /// against the plan's geometry: every node of one filter exchange must allocate the same bits.
    static ApproximateSetRuntimeFilter deserialize(ReadBuffer & in, const RuntimeFilterGeometry & geometry);

private:
    void insertIntoBloomFilter(const ColumnPtr & values, size_t first_row);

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

/// Starts with an exact set. Once the exact set becomes too large, switches to a dense bitset for (U)Int8 and
/// (U)Int16 keys, and to an approximate set otherwise.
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
    /// Empty if tracking is off or the range is not known.
    [[nodiscard]] std::optional<Range> getKeyRange() const { return key_range.getRange(); }

    /// Makes the filter drop its key set where it would switch from the exact set to a bloom filter, so that the join
    /// builds the bloom filter itself, see `join_runtime_bloom_filter_lazy`. Keeps a dense bitset.
    void deferApproximateFilterToHashTable() { defer_approximate_filter = true; }
    /// Whether the filter dropped its key set for the join to build a bloom filter.
    [[nodiscard]] bool isDeferredToHashTable() const;
    /// The share of set bits above which the bloom filter is dropped, for the bits that the filter sets per key.
    [[nodiscard]] Float64 maxRatioOfSetBits() const;

    /// Writes the raw filter state (exact values or bloom filter bits, and the key range) so that a
    /// partial filter can be sent to another server and merged there. Captures the state: further
    /// inserts and merges throw.
    void serialize(WriteBuffer & out);

    /// Reads the state written by `serialize`. Throws if the bloom parameters in the data differ from
    /// `geometry_`.
    static AdaptiveSetRuntimeFilter
    deserialize(ReadBuffer & in, const DataTypePtr & filter_column_target_type_, const RuntimeFilterGeometry & geometry_);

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
    bool defer_approximate_filter = false;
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

/// Bloom filter that a join built from every key of its build side, see `LazyRuntimeBloomFilter` and
/// `GraceRuntimeBloomFilter`. It hashes a probe key as the join hashed the build keys: the bytes of the key, or the
/// `PackedStringJoinKey` of a `String` key that the join packs.
class HashTableBloomFilter
{
public:
    static constexpr bool is_prebuilt = true;

    enum class KeyHashing : UInt8
    {
        Bytes,
        PackedString,
    };

    HashTableBloomFilter(
        const DataTypePtr & filter_column_target_type_,
        KeyHashing key_hashing_,
        SplitBlockBloomFilter bloom_filter_,
        size_t keys_,
        std::optional<Range> key_range_);

    /// The join inserted every key of its build side, so a build stream has no key to add.
    void insert(ColumnPtr) { }
    void finishInsert(RuntimeFilterEvaluationState &) { }
    void mergeFrom(const HashTableBloomFilter &) { }
    ColumnPtr find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const;
    ColumnPtr getRecordedKeyValues() const { return nullptr; }
    DataTypePtr getTargetType() const { return filter_column_target_type; }

    /// Appends the hash that `find` gives each value of `keys` with `KeyHashing::Bytes`.
    static void appendHashesOfKeys(const IColumn & keys, PaddedPODArray<UInt64> & hashes);
    const std::optional<Range> & getInitialKeyRange() const { return key_range; }
    [[nodiscard]] RuntimeFilterDescription describe() const;

private:
    DataTypePtr filter_column_target_type;
    KeyHashing key_hashing;
    /// Not `const`, so that moving the filter into a `RuntimeFilter` does not copy it.
    SplitBlockBloomFilter bloom_filter;
    size_t keys;
    std::optional<Range> key_range;
};

class RuntimeFilter final
{
public:
    using ExactContains = ExactSetRuntimeFilter<false>;
    using ExactNotContains = ExactSetRuntimeFilter<true>;
    using Adaptive = AdaptiveSetRuntimeFilter;
    using SharedFixedHashTable = SharedFixedHashTableRuntimeFilter;
    using HashTableBloom = HashTableBloomFilter;

private:
    using Filter = std::variant<ExactContains, ExactNotContains, Adaptive, SharedFixedHashTable, HashTableBloom>;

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

    /// See `AdaptiveSetRuntimeFilter::deferApproximateFilterToHashTable`. Call before inserts.
    void deferApproximateFilterToHashTable();
    /// Whether all build streams have merged into a filter that left its bloom filter to the hash table of the join.
    bool isDeferredToHashTable() const;
    /// See `AdaptiveSetRuntimeFilter::maxRatioOfSetBits`. Call only for a filter that `isDeferredToHashTable`.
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

    /// Replace the runtime filter with the specified name (if it exists, it is overwritten).
    /// Used by `HashJoin` to install a filter built from its hash table (`SharedFixedHashTableRuntimeFilter` or
    /// `HashTableBloomFilter`) in place of the `Set`/`BloomFilter` built by `BuildRuntimeFilterStep`,
    /// see `RuntimeFilter::supersede`.
    virtual void replace(const String & name, UniqueRuntimeFilterPtr runtime_filter) = 0;

    /// Return a registered filter, which may still be building. Check `isReady` before probing.
    [[nodiscard]] virtual RuntimeFilterConstPtr find(const String & name) const = 0;

    /// Marks the filter under `key` as one whose bloom filter the join builds itself, see
    /// `AdaptiveSetRuntimeFilter::deferApproximateFilterToHashTable`. Call while the pipeline is built, before it runs.
    virtual void deferApproximateFilterToHashTable(const String & key) = 0;
    [[nodiscard]] virtual bool shouldDeferApproximateFilterToHashTable(const String & key) const = 0;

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

    [[nodiscard]] const ActionsDAG::Node & getKeyNode() const { return *key->getOutputs().front(); }
    /// The columns of the read that the key is computed from.
    [[nodiscard]] const ActionsDAG::NodeRawConstPtrs & getKeyInputs() const { return key->getInputs(); }
    /// The key is computed from at least one of the columns.
    [[nodiscard]] bool readsAnyOf(const Names & columns) const;
    /// The column, if the key is one column of the read with at most a cast above it; otherwise nullptr.
    [[nodiscard]] const ActionsDAG::Node * tryGetKeyColumn() const;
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
