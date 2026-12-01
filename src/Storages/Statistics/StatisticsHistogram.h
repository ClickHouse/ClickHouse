#pragma once

#include <AggregateFunctions/QuantileTDigest.h>
#include <Storages/Statistics/Statistics.h>
#include <Common/HashTable/HashMap.h>
#include <Common/VectorWithMemoryTracking.h>

#include <mutex>
#include <optional>
#include <utility>

namespace DB
{

/// Misra-Gries summary of the most common finite values of a histogram column statistic.
/// Keys are finite Float64 values with canonical zero.
///
/// The summary keeps at most `capacity` counters. When a new value would exceed it, a purge subtracts the
/// median of all counters from every counter and deletes the counters that reach zero. The median is an
/// exact order statistic, so purges depend only on the counters and never on the hash table layout or on
/// the history of the summary. For every value: counter <= true count <= counter + maximum error, and values
/// without a counter occur at most maximum error times, so a value with more rows is certainly tracked. At most
/// half of the counters survive a purge, and a purge can delete all of them, so the summary can track fewer values
/// than requested, or none.
///
/// Every unit of weight that a purge removes from a counter is appended to a spill buffer, so the counters
/// and the spilled weight together account for every update exactly. This is not an `IStatistics`: it is
/// owned by `StatisticsHistogram`, which adds the spilled weight to its residual t-digest.
class HistogramFrequentValues
{
public:
    static constexpr UInt64 MIN_VALUES = 1;
    /// Bounds the payload (about 10 bytes per value) and the cost of a purge.
    static constexpr UInt64 MAX_VALUES = 768;

    struct Item
    {
        Float64 value;
        UInt64 count;
    };
    using Items = VectorWithMemoryTracking<Item>;
    /// (value, weight) pairs removed from counters by purges, in the order in which they were removed.
    using Spill = VectorWithMemoryTracking<std::pair<Float64, UInt64>>;

    /// A summary of `getCapacityFor(requested_values_)` counters.
    explicit HistogramFrequentValues(UInt64 requested_values_);
    /// A summary of `capacity_` counters, at least `requested_values_`: the size stored in a payload, which does not depend
    /// on how `getCapacityFor` rounds.
    HistogramFrequentValues(UInt64 requested_values_, UInt64 capacity_);

    /// The number of counters kept for `requested_values`: the summary sizes 6, 12, 24, ..., 768, rounded up.
    [[nodiscard]] static UInt64 getCapacityFor(UInt64 requested_values);

    /// Counts one row with a finite value with canonical zero.
    /// Weight evicted by a purge is appended to `spill`.
    void update(Float64 finite_value, Spill & spill);
    /// Adds the counters of `other` in value order, or in any order if they fit without a purge, so the result depends
    /// only on the counters, total weights and maximum errors of both summaries. Weight evicted by purges is appended to
    /// `spill`.
    void merge(const HistogramFrequentValues & other, Spill & spill);

    /// The number of values requested in `histogram(N, M)` (`M`).
    [[nodiscard]] UInt64 getRequestedValues() const { return requested_values; }
    /// The number of counters (the summary size): `M` rounded up, or the size stored in the payload it was read from.
    [[nodiscard]] UInt64 getCapacity() const { return capacity; }
    /// Maximum error (delta): true count - counter <= delta for every value, and untracked values occur
    /// at most delta times. Every purge removes at least `delta_of_purge * (capacity / 2 + 1)`, so
    /// delta <= (total weight - retained weight) / (capacity / 2 + 1) for summaries of one capacity.
    [[nodiscard]] UInt64 getMaximumError() const { return maximum_error; }
    /// Sum of all counters.
    [[nodiscard]] UInt64 getRetainedWeight() const { return retained_weight; }
    /// Number of finite rows seen.
    [[nodiscard]] UInt64 getTotalWeight() const { return total_weight; }
    [[nodiscard]] size_t size() const { return counters.size(); }

    /// Tracked values with their counters, sorted by value. A summary read from a payload is not sorted again.
    [[nodiscard]] Items getSortedItems() const;
    /// Bytes allocated by the summary, without `sizeof(HistogramFrequentValues)`.
    [[nodiscard]] size_t allocatedBytes() const;

    /// Writes the maximum error and the counters. The owner stores `M` and the summary size.
    void serialize(WriteBuffer & buf) const;
    /// Reads and validates the summary of `finite_rows` finite rows within the given finite bounds, with at most
    /// `getCapacity` counters.
    void deserialize(ReadBuffer & buf, UInt64 finite_rows, Float64 finite_min, Float64 finite_max);

private:
    /// Iteration order is never observable: purges are order independent and outputs are sorted by value.
    using Counters = HashMap<Float64, UInt64>;

    void add(Float64 value, UInt64 weight, Spill & spill);
    void purge(Spill & spill);
    /// True if `sorted_items` holds the counters.
    [[nodiscard]] bool hasSortedItems() const { return sorted_items.size() == counters.size(); }

    UInt64 requested_values;
    UInt64 capacity;
    Counters counters;
    /// The counters in value order as `deserialize` read them, so that a summary read from a payload is merged and
    /// serialized without sorting. Cleared when the counters change, so it holds either all counters or none.
    Items sorted_items;
    UInt64 total_weight = 0;
    UInt64 retained_weight = 0;
    UInt64 maximum_error = 0;
    /// Scratch space of `purge`, reserved when a purge starts, so that it does not allocate while it modifies the counters.
    Items purge_items;
    VectorWithMemoryTracking<UInt64> purge_counts;
};

/// `histogram(N, M)`: an equi-depth histogram with `N` buckets combined with a summary of the most common values of
/// size `M`, rounded up (see `HistogramFrequentValues`).
///
/// Every finite row is counted by a Misra-Gries summary (the MCVs) first. Weight that the summary evicts
/// while purging is spilled into a t-digest with `Float64` centroids, the residual. The counters and the
/// residual therefore split the finite rows exactly, and the histogram buckets, derived from the residual,
/// describe only the values that the summary evicted. Estimates combine the MCV counts with the residual buckets.
/// The residual rows that the t-digest keeps at exactly a tracked value, at most the maximum error, are counted with
/// that value both by `estimateEqual` and by range estimates, and the buckets describe the other residual rows.
///
/// The t-digest keeps neither its number of rows nor its bounds exactly, so they are kept beside it.
/// The residual is used in its canonical form, see `getCanonicalResidualCentroids`, so that estimates,
/// merges and the payload do not depend on whether the statistic was just built or read from a part.
/// `N` only sets the resolution of the buckets derived from the residual, which is stored whole, so the stored data
/// does not depend on it.
///
/// Parts built before `ALTER TABLE ... MODIFY STATISTICS` keep their parameters. A merge keeps the parameters of the
/// accumulating statistic, which merges of parts and the query-time estimator create from the table definition (see
/// `ColumnStatistics::cloneEmpty`). Merges of parts build the statistic of a part from its rows instead of merging a
/// smaller summary that has evicted rows, see `mergeLosesInformation`.
class StatisticsHistogram final : public IStatistics
{
public:
    static constexpr UInt64 MIN_BUCKETS = 2;
    static constexpr UInt64 MAX_BUCKETS = 1024;
    static constexpr UInt64 MIN_MCV_VALUES = HistogramFrequentValues::MIN_VALUES;
    static constexpr UInt64 MAX_MCV_VALUES = HistogramFrequentValues::MAX_VALUES;
    static constexpr UInt64 DEFAULT_BUCKETS_FOR_DESERIALIZATION = 128;
    static constexpr UInt64 DEFAULT_MCV_VALUES_FOR_DESERIALIZATION = 64;

    struct Parameters
    {
        UInt64 bucket_count;
        UInt64 mcv_values;
        bool operator==(const Parameters &) const = default;
    };

    /// Parses `histogram(N, M)`. An identifier or a null AST (internal placeholders) yields the defaults
    /// unless `require_parameters` is set. Throws BAD_ARGUMENTS for invalid descriptions.
    [[nodiscard]] static Parameters getParametersFromDescription(const SingleStatisticsDescription & description, bool require_parameters);
    /// Same as `getParametersFromDescription(description, false)`, but returns nullopt instead of throwing.
    [[nodiscard]] static std::optional<Parameters> tryGetParametersFromDescription(const SingleStatisticsDescription & description);

    StatisticsHistogram(const SingleStatisticsDescription & description, const DataTypePtr & data_type_);

    void build(const ColumnPtr & column) override;
    void merge(const StatisticsPtr & other_stats) override;

    void serialize(WriteBuffer & buf, StatisticsFileVersion version) override;
    void deserialize(ReadBuffer & buf, StatisticsFileVersion version) override;
    /// True if `deserialize` skipped a payload of an unknown version.
    [[nodiscard]] bool isUnusable() const override { return unusable; }

    /// Tracked values: the counter plus the residual weight at exactly that value, at most the maximum error.
    /// Untracked values: 0 if nothing was evicted or the value is outside of the bounds of the residual, no answer otherwise.
    [[nodiscard]] std::optional<Float64> estimateEqual(const Field & val) const override;
    [[nodiscard]] std::optional<Float64> estimateLess(const Field & val) const override;
    [[nodiscard]] std::optional<Float64> estimateLessOrEqual(const Field & val) const override;
    [[nodiscard]] std::optional<Float64> estimateGreater(const Field & val) const override;
    [[nodiscard]] std::optional<Float64> estimateGreaterOrEqual(const Field & val) const override;

    /// The answer of `estimateEqual`, and an upper bound for a value that it looked up but has no answer for.
    struct EqualEstimate
    {
        std::optional<Float64> rows;
        /// The maximum error, set iff the value is an untracked value inside the bounds of the residual, which occurs at
        /// most that many times. Not set for a value that cannot be converted to `Float64`.
        std::optional<Float64> upper_bound;
    };
    [[nodiscard]] EqualEstimate estimateEqualWithUpperBound(const Field & val) const;

    [[nodiscard]] String getNameForLogs() const override;
    /// `histogram(N, M)` with the parameters that the statistic was built, merged or read with.
    [[nodiscard]] ASTPtr getDescriptionAST() const override;
    [[nodiscard]] size_t allocatedBytes() const override;
    [[nodiscard]] bool isCompatibleWith(const IStatistics & other) const override;
    /// True iff `other` has a smaller summary that has evicted rows.
    [[nodiscard]] bool mergeLosesInformation(const IStatistics & other) const override;

    [[nodiscard]] UInt64 getBucketCount() const { return bucket_count; }
    [[nodiscard]] UInt64 getMcvValues() const { return frequent_values.getRequestedValues(); }
    [[nodiscard]] UInt64 getNonNullCount() const { return non_null_count; }
    [[nodiscard]] UInt64 getFiniteCount() const { return non_null_count - nan_count - negative_inf_count - positive_inf_count; }
    /// Number of finite rows held by the residual.
    [[nodiscard]] UInt64 getResidualCount() const { return residual_rows; }
    /// Maximum error of the MCV counters (delta).
    [[nodiscard]] UInt64 getMaximumError() const { return frequent_values.getMaximumError(); }
    /// Bucket boundaries of the residual rows that are not counted with the MCVs, see `Model`. Empty if there are none.
    [[nodiscard]] const VectorWithMemoryTracking<Float64> & getBucketBounds() const;
    /// The MCVs with their counters, sorted by value.
    [[nodiscard]] HistogramFrequentValues::Items getFrequentValues() const { return frequent_values.getSortedItems(); }

    /// Data for estimating values that are not tracked as MCVs (PostgreSQL's non-MCV formula).
    struct NonFrequentSummary
    {
        /// Number of finite rows (F).
        Float64 finite_rows = 0;
        /// Upper bound for the count of an untracked value (delta).
        UInt64 maximum_error = 0;
        /// Estimated rows of the MCVs whose counter exceeds delta, i.e. that are certainly frequent.
        Float64 frequent_rows = 0;
        /// Number of MCVs whose counter exceeds delta.
        UInt64 frequent_values = 0;
    };
    [[nodiscard]] NonFrequentSummary getNonFrequentSummary() const;

private:
    using Residual = QuantileTDigest<Float64, Float64, Float64>;

    /// Estimation model derived from the MCVs and the residual, built lazily under `model_mutex`.
    ///
    /// The residual weight of a tracked value is the weight of the residual centroids whose mean is exactly that value, at
    /// most the maximum error: the rows that the summary evicted from the value, as far as the t-digest knows. It is a
    /// point mass of the value. It is counted with the counter of the value, and it is taken from those centroids (in
    /// their order; weight above the maximum error stays) before the buckets are derived, so the buckets describe the
    /// other residual rows. At a tracked value, `<=` and `<` therefore differ by the estimate of `=`, or by more at a
    /// bucket bound that carries other residual rows.
    struct Model
    {
        /// MCVs sorted by value with their counters and their residual weights.
        VectorWithMemoryTracking<Float64> mcv_values;
        VectorWithMemoryTracking<UInt64> mcv_counts;
        VectorWithMemoryTracking<UInt64> mcv_residual_weights;
        /// mcv_prefix[i] = sum_{j < i} (mcv_counts[j] + mcv_residual_weights[j]).
        VectorWithMemoryTracking<UInt64> mcv_prefix;

        /// Equi-depth buckets over the residual rows without the residual weights of the MCVs, with those rows less
        /// than and less than or equal to each bound. The first and the last bound are the exact bounds of the residual.
        VectorWithMemoryTracking<Float64> bucket_bounds;
        VectorWithMemoryTracking<Float64> counts_less;
        VectorWithMemoryTracking<Float64> counts_less_or_equal;
        /// The residual rows without the residual weights of the MCVs.
        UInt64 residual_rows = 0;

        /// Rows of the MCVs < `value` (or <= if `inclusive`): their counters and their residual weights.
        [[nodiscard]] UInt64 frequentCountBelow(Float64 value, bool inclusive) const;
        /// Interpolated rows of the buckets with values < `value` (or <= if `inclusive`).
        [[nodiscard]] Float64 interpolateResidualBelow(Float64 value, bool inclusive) const;
        /// The memory of the vectors, at least the memory of `mcv_count` MCVs and `bound_count` bucket bounds.
        [[nodiscard]] size_t allocatedBytes(size_t mcv_count, size_t bound_count) const;
    };

    Float64 projectToFloat64(const IColumn & column, size_t row) const;
    /// Sorts `spill_buffer` by value, combines the weights of equal values and counts them in the residual rows and bounds.
    void combineSpill();
    /// Adds `spill_buffer` to the residual one value at a time, while building.
    void flushSpill();
    /// Merges `spill_buffer` into the residual as one sorted run, while merging.
    void mergeSpill();
    /// The centroids of the residual after `compress`, with their means clamped into the bounds of the residual and
    /// made non-decreasing. A mean can leave the bounds when it is rounded, and it overflows when the values are beyond
    /// +-8.9e307. The payload stores these centroids, and the model and merges use them.
    [[nodiscard]] Residual::Centroids getCanonicalResidualCentroids() const;
    /// Replaces the residual with its canonical form, unless it is canonical.
    void canonicalizeResidual();
    void assertInvariants() const;
    void invalidateModel();
    [[nodiscard]] const Model & getModel() const;
    /// Estimated finite rows with values < `value` (or <= if `inclusive`).
    [[nodiscard]] Float64 estimateFiniteBelow(Float64 value, bool inclusive) const;

    DataTypePtr data_type;
    String data_type_name;
    UInt64 bucket_count;
    HistogramFrequentValues frequent_values;
    UInt64 non_null_count = 0;
    UInt64 nan_count = 0;
    UInt64 negative_inf_count = 0;
    UInt64 positive_inf_count = 0;
    /// Exact bounds of all finite values, including the MCVs.
    std::optional<Float64> finite_min;
    std::optional<Float64> finite_max;
    /// The finite rows evicted from `frequent_values`, with their exact number and bounds (valid if `residual_rows` > 0).
    Residual residual;
    UInt64 residual_rows = 0;
    Float64 residual_min = 0;
    Float64 residual_max = 0;
    /// True if `residual` is in its canonical form: after `canonicalizeResidual` and `deserialize`, but not after spilled
    /// weight or other centroids were added or merged into it.
    bool residual_is_canonical = true;
    /// True if `deserialize` skipped a payload of an unknown version.
    bool unusable = false;

    HistogramFrequentValues::Spill spill_buffer;

    mutable std::mutex model_mutex;
    mutable std::optional<Model> model;
};

bool histogramStatisticsValidator(const SingleStatisticsDescription & description, const DataTypePtr & data_type);
StatisticsPtr histogramStatisticsCreator(const SingleStatisticsDescription & description, const DataTypePtr & data_type);

}
