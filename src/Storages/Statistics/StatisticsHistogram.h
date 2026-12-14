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

/// Misra-Gries summary of the most common values of a histogram column statistic, keyed by `Value`: the finite `Float64`
/// values with canonical zero of a numeric column (`HistogramFrequentValues`), or the 64-bit hashes of the values of a
/// string column (`HistogramFrequentHashes`). "Value order" is the order of the keys.
///
/// A purge subtracts the counter of the `(capacity + 1)`-th most common value from every counter and deletes the counters
/// that reach zero, so that at most `capacity` counters are left. This is the rule that makes Misra-Gries summaries
/// mergeable (Agarwal et al., "Mergeable Summaries", 2012). The subtracted count is an exact order statistic, so purges
/// depend only on the counters and never on the hash table layout or on the history of the summary. For every value:
/// counter <= true count <= counter + maximum error, and values without a counter occur at most maximum error times, so a
/// value with more rows is certainly tracked. A purge subtracts its count from each of the `capacity + 1` largest
/// counters, so the maximum error is at most (total weight - retained weight) / (capacity + 1). A purge keeps the
/// counters above the subtracted one, which are fewer than `capacity` if several values are as common as the
/// `(capacity + 1)`-th one.
///
/// While it counts rows (`update`), the summary keeps up to `capacity + COUNTING_SLACK` counters, and it purges only when
/// a new value would exceed them. The counters are exact between purges, which keeps the subtracted counts small, and the
/// cost of a purge is amortized over at least `COUNTING_SLACK` new values. The purges happen after the same rows however
/// the rows are split into blocks. A summary is final if it has at most `capacity` counters: `finalize` purges to them,
/// and only final summaries are serialized and merged. `merge` adds the counters of two final summaries and purges once,
/// so the order of the counters cannot be observed.
///
/// Every unit of weight that a purge removes from a counter is appended to a spill buffer, so the counters
/// and the spilled weight together account for every update exactly. This is not an `IStatistics`: it is
/// owned by `StatisticsHistogram`, which adds the spilled weight to its residual t-digest, or by
/// `StatisticsStringHistogram`, which drops it.
///
/// Every counter also keeps its purged rows: the rows that purges subtracted from it while its value was tracked. A
/// purge adds what it subtracts from a surviving counter to its purged rows, and a counter that a purge deletes forgets
/// them. Merges add the purged rows of a value like its counters. So for every tracked value: counter + purged rows <=
/// true count <= counter + maximum error, and counter + purged rows is the true count of a value that was tracked from
/// its first row in every merged summary. A value that enters again after a purge deleted it starts without purged rows.
template <typename Value>
class GenericHistogramFrequentValues
{
public:
    static constexpr UInt64 MIN_VALUES = 1;
    /// Bounds the payload (about 12 bytes per value) and the cost of a purge.
    static constexpr UInt64 MAX_VALUES = 768;
    /// The number of counters beyond the capacity that `update` keeps before it purges. They take about 400 KB while a
    /// part is counted.
    static constexpr UInt64 COUNTING_SLACK = 4096;

    struct Item
    {
        Value value;
        UInt64 count;
        /// The rows that purges subtracted from the counter while the value was tracked, at most the maximum error.
        UInt64 purged_rows;
    };
    using Items = VectorWithMemoryTracking<Item>;
    /// (value, weight) pairs removed from counters by purges, in the order in which they were removed.
    using Spill = VectorWithMemoryTracking<std::pair<Value, UInt64>>;

    /// A summary of `getCapacityFor(requested_values_)` counters.
    explicit GenericHistogramFrequentValues(UInt64 requested_values_);
    /// A summary of `capacity_` counters, at least `requested_values_`: the size stored in a payload, which does not depend
    /// on how `getCapacityFor` rounds.
    GenericHistogramFrequentValues(UInt64 requested_values_, UInt64 capacity_);

    /// The number of counters kept for `requested_values`: the summary sizes 6, 12, 24, ..., 768, rounded up.
    [[nodiscard]] static UInt64 getCapacityFor(UInt64 requested_values);

    /// Counts one row with a value (a finite `Float64` value with canonical zero, or a hash). Purges if the summary has more
    /// than `capacity + COUNTING_SLACK` counters then. Weight evicted by a purge is appended to `spill` in value order.
    void update(Value value, Spill & spill);
    /// True if the summary has at most `capacity` counters.
    [[nodiscard]] bool isFinal() const { return counters.size() <= capacity; }
    /// Purges if the summary is not final, which makes it final. Weight evicted by the purge is appended to `spill` in value
    /// order.
    void finalize(Spill & spill);
    /// A copy of this summary after `finalize`, whose purge appends the evicted weight to `spill`. Does not modify this
    /// summary, so counting more rows gives the same result as if it was not called.
    [[nodiscard]] GenericHistogramFrequentValues getFinalized(Spill & spill) const;
    /// Adds the counters and purged rows of `other` to those of this summary, and purges once if there are more than
    /// `capacity` counters then, so the result depends only on the counters, purged rows, total weights and maximum errors
    /// of both summaries. Both summaries must be final. Weight evicted by the purge is appended to `spill` in value order.
    void merge(const GenericHistogramFrequentValues & other, Spill & spill);

    /// The number of values requested in `histogram(M)` (`M`).
    [[nodiscard]] UInt64 getRequestedValues() const { return requested_values; }
    /// The number of counters (the summary size): `M` rounded up, or the size stored in the payload it was read from.
    [[nodiscard]] UInt64 getCapacity() const { return capacity; }
    /// Maximum error (delta): true count - counter <= delta for every value, and untracked values occur
    /// at most delta times. Every purge removes at least `delta_of_purge * (capacity + 1)`, so
    /// delta <= (total weight - retained weight) / (capacity + 1) for summaries of one capacity.
    [[nodiscard]] UInt64 getMaximumError() const { return maximum_error; }
    /// Sum of all counters.
    [[nodiscard]] UInt64 getRetainedWeight() const { return retained_weight; }
    /// Number of rows seen.
    [[nodiscard]] UInt64 getTotalWeight() const { return total_weight; }
    [[nodiscard]] size_t size() const { return counters.size(); }

    /// Tracked values with their counters and purged rows, sorted by value. A summary read from a payload is not sorted
    /// again.
    [[nodiscard]] Items getSortedItems() const;
    /// Bytes allocated by the summary, without `sizeof(HistogramFrequentValues)`.
    [[nodiscard]] size_t allocatedBytes() const;

    /// Writes the maximum error and the counters with their purged rows of a final summary. The owner stores `M` and the
    /// summary size.
    void serialize(WriteBuffer & buf) const;
    /// Reads and validates the summary of `total_rows` rows whose values are within [`min_value`, `max_value`], with at most
    /// `getCapacity` counters. `Float64` values must also be finite and canonical.
    void deserialize(ReadBuffer & buf, UInt64 total_rows, Value min_value, Value max_value);

private:
    struct Counter
    {
        UInt64 count;
        UInt64 purged_rows;
    };
    /// Iteration order is never observable: purges are order independent and outputs are sorted by value.
    using Counters = HashMap<Value, Counter>;

    /// Adds `weight` to the counter of `value` and `purged_rows` to its purged rows, without purging.
    void add(Value value, UInt64 weight, UInt64 purged_rows);
    /// Purges to at most `capacity` counters, if there are more.
    void purge(Spill & spill);
    /// Purges `purge_items`, more than `capacity` counters in value order with distinct values, and replaces the counters and
    /// the sorted items with the ones that survive. `added_weight` is the weight of `purge_items` that the retained weight
    /// does not count yet.
    void purgeSortedItems(UInt64 added_weight, Spill & spill);
    /// `merge` of another summary when both have sorted items: merges the sorted items in one pass and purges them.
    void mergeSortedItems(const GenericHistogramFrequentValues & other, Spill & spill);
    /// True if `sorted_items` holds the counters.
    [[nodiscard]] bool hasSortedItems() const { return sorted_items.size() == counters.size(); }

    UInt64 requested_values;
    UInt64 capacity;
    Counters counters;
    /// The counters in value order as `deserialize` read them or a purge left them, so that such a summary is merged and
    /// serialized without sorting. Cleared when the counters change, so it holds either all counters or none.
    Items sorted_items;
    UInt64 total_weight = 0;
    UInt64 retained_weight = 0;
    UInt64 maximum_error = 0;
    /// Scratch space of `purge`, reserved when a purge starts, so that it does not allocate while it modifies the counters.
    Items purge_items;
    VectorWithMemoryTracking<UInt64> purge_counts;
};

/// The summary of the finite values of a numeric column, see `StatisticsHistogram`.
using HistogramFrequentValues = GenericHistogramFrequentValues<Float64>;
/// The summary of the hashes of the values of a string column, see `StatisticsStringHistogram`.
using HistogramFrequentHashes = GenericHistogramFrequentValues<UInt64>;

extern template class GenericHistogramFrequentValues<Float64>;
extern template class GenericHistogramFrequentValues<UInt64>;

/// What `ColumnStatistics` asks `histogram(M)` for to combine it with the other statistics of a column, see
/// `ColumnStatistics::estimateEqual`. `StatisticsHistogram` implements it for numeric columns, and
/// `StatisticsStringHistogram` for string columns.
class IHistogramStatistics : public IStatistics
{
public:
    using IStatistics::IStatistics;

    /// The range of the rows of a value that `estimateEqual` has no answer for. `upper` is a bound. `lower` is a bound for
    /// an untracked value, but it can include an estimate for a tracked value, see `EqualEstimate`.
    struct EqualBounds
    {
        Float64 lower = 0;
        Float64 upper = 0;
    };
    /// The answer of `estimateEqual`, and the bounds of the rows of a value that it looked up but has no answer for.
    struct EqualEstimate
    {
        std::optional<Float64> rows;
        /// Set iff `rows` is not set and the value was looked up. An untracked value occurs from 0 to the maximum error
        /// times. A tracked value whose guaranteed rows (counter plus purged rows) are at most the maximum error, which can
        /// have entered the summary shortly before the end, occurs at least its guaranteed rows and at most its counter plus
        /// the maximum error times. For it, `lower` is the rows that it is counted with: its guaranteed rows, to which
        /// `StatisticsHistogram` adds an estimate of its forgotten rows (see `StatisticsHistogram::Model`), so its rows can be
        /// below `lower` there. Not set for a value that cannot be converted to the type of the column.
        std::optional<EqualBounds> bounds;
    };
    [[nodiscard]] virtual EqualEstimate estimateEqualWithBounds(const Field & val) const = 0;

    /// Data for estimating values that are not certainly frequent, tracked or not (PostgreSQL's non-MCV formula).
    struct NonFrequentSummary
    {
        /// Number of rows that the summary counts (F): the finite rows of a numeric column, the non-NULL rows of a string
        /// column.
        Float64 finite_rows = 0;
        /// Upper bound for the count of an untracked value (delta).
        UInt64 maximum_error = 0;
        /// Estimated rows of the MCVs whose guaranteed rows (counter plus purged rows) exceed delta, i.e. that are
        /// certainly frequent: the rows that they are counted with, which `estimateEqual` answers for them.
        Float64 frequent_rows = 0;
        /// Number of MCVs whose guaranteed rows exceed delta.
        UInt64 frequent_values = 0;
    };
    [[nodiscard]] virtual NonFrequentSummary getNonFrequentSummary() const = 0;

    /// The rows that are not NULL.
    [[nodiscard]] virtual UInt64 getNonNullCount() const = 0;
};

/// The cumulative distribution of the residual t-digest of `StatisticsHistogram`, as `QuantileTDigest::getCountLessThan`
/// interpolates it: the rows of a centroid of one row are at its mean, the rows of a larger centroid are spread around its
/// mean, half below and half above it, except that no rows are below the first mean or above the last one, and the rows
/// between the means of neighbouring centroids are interpolated linearly. At every distinct mean, it keeps the rows less
/// than the mean and the rows less than or equal to it, so that the rows less than or equal to a value are the rows less
/// than it plus the rows that the centroids keep at exactly that value. Interpolating a value between two means is
/// monotone, and it stays finite for the whole range of `Float64`.
class HistogramCumulativeCentroids
{
public:
    using Centroid = QuantileTDigest<Float64, Float64, Float64>::Centroid;

    HistogramCumulativeCentroids() = default;
    /// The distribution of `centroids` in the order of their means, whose counts are positive integers with a sum of at most
    /// 2^53, so that the cumulative counts are exact.
    explicit HistogramCumulativeCentroids(std::span<const Centroid> centroids);

    [[nodiscard]] Float64 getTotalCount() const { return total_count; }
    /// The rows with values < `value` (or <= if `inclusive`), for a value that is not NaN.
    [[nodiscard]] Float64 getCountBelow(Float64 value, bool inclusive) const;
    /// The memory of the vectors, at least the memory of `mean_count` distinct means.
    [[nodiscard]] size_t allocatedBytes(size_t mean_count) const;

private:
    /// The distinct means of the centroids in increasing order, with the rows less than and less than or equal to each.
    VectorWithMemoryTracking<Float64> means;
    VectorWithMemoryTracking<Float64> counts_less;
    VectorWithMemoryTracking<Float64> counts_less_or_equal;
    Float64 total_count = 0;
};

/// `histogram(M)`: a summary of the most common values of size `M`, rounded up (see `HistogramFrequentValues`), and a
/// t-digest of the other values.
///
/// Every finite row is counted by a Misra-Gries summary (the MCVs) first. Weight that the summary evicts
/// while purging is spilled into a t-digest with `Float64` centroids, the residual. The counters and the
/// residual therefore split the finite rows exactly, and the residual describes only the values that the summary
/// evicted. Estimates combine the MCV counts with the cumulative distribution of the residual centroids.
/// A tracked value is counted with its counted rows by range estimates and by `estimateEqual` of a certainly frequent
/// value, and the residual centroids describe the other residual rows, see `Model`. The counted rows are the guaranteed
/// rows, its counter plus its purged rows (see `HistogramFrequentValues`), which are a lower bound of its rows, plus its
/// estimated forgotten rows, which are an estimate and not a bound. A tracked value is certainly frequent if its guaranteed
/// rows exceed the maximum error.
///
/// The t-digest keeps neither its number of rows nor its bounds exactly, so they are kept beside it.
/// The residual is kept in its canonical form, see `getCanonicalCentroids`, so that estimates,
/// merges and the payload do not depend on whether the statistic was just built or read from a part.
///
/// While it is built, the summary can have more counters than its size (see `HistogramFrequentValues`). The statistic is
/// used as `finalize` would leave it: it is serialized, estimated and merged into another statistic like that, without
/// being modified (see `getFinalized`), and merging into it finalizes it first.
///
/// Parts built before `ALTER TABLE ... MODIFY STATISTICS` keep their parameters. A merge keeps the parameters of the
/// accumulating statistic, which merges of parts and the query-time estimator create from the table definition (see
/// `ColumnStatistics::cloneEmpty`). Merges of parts build the statistic of a part from its rows instead of merging a
/// smaller summary that has evicted rows, see `mergeLosesInformation`.
///
/// String columns get `StatisticsStringHistogram` instead, see `histogramStatisticsCreator`.
class StatisticsHistogram final : public IHistogramStatistics
{
public:
    static constexpr UInt64 MIN_MCV_VALUES = HistogramFrequentValues::MIN_VALUES;
    static constexpr UInt64 MAX_MCV_VALUES = HistogramFrequentValues::MAX_VALUES;
    static constexpr UInt64 DEFAULT_MCV_VALUES_FOR_DESERIALIZATION = 64;

    struct Parameters
    {
        UInt64 mcv_values;
        bool operator==(const Parameters &) const = default;
    };

    /// Parses `histogram(M)`. An identifier or a null AST (internal placeholders) yields the default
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

    /// Certainly frequent values: the counted rows, see `Model`.
    /// Untracked values: 0 if nothing was evicted or the value is outside of the bounds of the residual. No answer for the
    /// other values, see `estimateEqualWithBounds`.
    [[nodiscard]] std::optional<Float64> estimateEqual(const Field & val) const override;
    [[nodiscard]] std::optional<Float64> estimateLess(const Field & val) const override;
    [[nodiscard]] std::optional<Float64> estimateLessOrEqual(const Field & val) const override;
    [[nodiscard]] std::optional<Float64> estimateGreater(const Field & val) const override;
    [[nodiscard]] std::optional<Float64> estimateGreaterOrEqual(const Field & val) const override;

    /// See `IHistogramStatistics::EqualEstimate`. An untracked value is bounded only inside the bounds of the residual. The
    /// lower end of the bounds of a tracked value is its counted rows, see `Model`. No bounds for a value that cannot be
    /// converted to `Float64`.
    [[nodiscard]] EqualEstimate estimateEqualWithBounds(const Field & val) const override;

    [[nodiscard]] String getNameForLogs() const override;
    /// `histogram(M)` with the parameter that the statistic was built, merged or read with.
    [[nodiscard]] ASTPtr getDescriptionAST() const override;
    [[nodiscard]] size_t allocatedBytes() const override;
    [[nodiscard]] bool isCompatibleWith(const IStatistics & other) const override;
    /// True iff `other` has a smaller summary that has evicted rows.
    [[nodiscard]] bool mergeLosesInformation(const IStatistics & other) const override;

    [[nodiscard]] UInt64 getMcvValues() const { return frequent_values.getRequestedValues(); }
    [[nodiscard]] UInt64 getNonNullCount() const override { return non_null_count; }
    [[nodiscard]] UInt64 getFiniteCount() const { return non_null_count - nan_count - negative_inf_count - positive_inf_count; }
    /// Number of finite rows held by the residual, after `finalize`.
    [[nodiscard]] UInt64 getResidualCount() const;
    /// Maximum error of the MCV counters (delta), after `finalize`.
    [[nodiscard]] UInt64 getMaximumError() const;
    /// The MCVs with their counters and purged rows, sorted by value, after `finalize`.
    [[nodiscard]] HistogramFrequentValues::Items getFrequentValues() const;

    /// See `IHistogramStatistics::NonFrequentSummary`. The certainly frequent values are counted with their counted rows,
    /// see `Model`.
    [[nodiscard]] NonFrequentSummary getNonFrequentSummary() const override;

private:
    using Residual = QuantileTDigest<Float64, Float64, Float64>;

    /// Estimation model derived from the MCVs and the residual, built lazily under `model_mutex`.
    ///
    /// The counted rows of a tracked value are its counter, its purged rows and its estimated forgotten rows. The purged
    /// rows and the estimated forgotten rows are residual rows that are taken out of the residual centroids, and the
    /// cumulative distribution of the centroids that are left describes the other residual rows.
    ///
    /// The purged rows of a value are residual rows of that value, which purges spilled into the t-digest at exactly the
    /// value, but the t-digest can merge them with the rows of neighbouring values. They are taken from the centroids whose
    /// mean is exactly the value first, and then from the centroids with the nearest means, but not from those at exactly
    /// another tracked value unless no other rows are left (see `takePurgedRows`). The counter plus the purged rows, the
    /// guaranteed rows, are a lower bound of the rows of the value.
    ///
    /// The estimated forgotten rows of a value are an estimate, not a bound, of the rows that the summary forgot when
    /// purges deleted earlier counters of the value: the weight of the residual centroids whose mean is exactly that value
    /// after the purged rows were taken, at most the maximum error minus the purged rows, taken from those centroids in
    /// their order. They can include rows of other values that a centroid with that mean holds, so the counted rows can
    /// exceed the rows of the value, but they are at most its counter plus the maximum error.
    ///
    /// At a tracked value, `<=` and `<` therefore differ by its counted rows, or by more if centroids whose mean is exactly
    /// the value are left, whose rows the t-digest keeps at the value (see `HistogramCumulativeCentroids`). For a certainly
    /// frequent value, this is the estimate of `=`. For the other tracked values, it is the lower end of the range that the
    /// estimate of `=` is clamped into, which goes up to the counter plus the maximum error (see `estimateEqualWithBounds`):
    /// the range estimates still count every row once, but `<=` minus `<` can be up to the maximum error below the estimate
    /// of `=`.
    struct Model
    {
        /// MCVs sorted by value with their counters, their purged rows and their estimated forgotten rows.
        VectorWithMemoryTracking<Float64> mcv_values;
        VectorWithMemoryTracking<UInt64> mcv_counts;
        VectorWithMemoryTracking<UInt64> mcv_purged_rows;
        VectorWithMemoryTracking<UInt64> mcv_estimated_forgotten_rows;
        /// mcv_prefix[i] = the sum of the counted rows of the MCVs before the i-th one.
        VectorWithMemoryTracking<UInt64> mcv_prefix;

        /// The residual centroids without the rows counted with the MCVs. Their means are within the exact bounds of the
        /// residual, so no residual row is estimated below its minimum or above its maximum.
        HistogramCumulativeCentroids residual_centroids;

        /// The maximum error of the summary and the rows and bounds of the residual after `finalize`.
        UInt64 maximum_error = 0;
        UInt64 residual_rows = 0;
        Float64 residual_min = 0;
        Float64 residual_max = 0;

        /// Counted rows of the MCVs < `value` (or <= if `inclusive`).
        [[nodiscard]] UInt64 frequentCountBelow(Float64 value, bool inclusive) const;
        /// The memory of the vectors, at least the memory of `mcv_count` MCVs and `residual_mean_count` distinct means of the
        /// residual centroids.
        [[nodiscard]] size_t allocatedBytes(size_t mcv_count, size_t residual_mean_count) const;
    };

    /// The summary and the residual of a statistic after `finalize`, see `getFinalized`.
    struct Finalized
    {
        HistogramFrequentValues frequent_values;
        Residual residual;
        UInt64 residual_rows = 0;
        Float64 residual_min = 0;
        Float64 residual_max = 0;
    };
    /// References to the summary and the residual after `finalize`, see `getFinalView`.
    struct FinalView
    {
        const HistogramFrequentValues & frequent_values;
        const Residual & residual;
        UInt64 residual_rows;
        Float64 residual_min;
        Float64 residual_max;
    };

    Float64 projectToFloat64(const IColumn & column, size_t row) const;
    /// Merges the weight in `spill`, which one purge spilled in value order, into the canonical `residual` as one sorted run,
    /// and counts it in the rows and the bounds of the residual. Clears `spill`. The residual has to be canonicalized after.
    static void mergeSpillInto(
        Residual & residual_, UInt64 & residual_rows_, Float64 & residual_min_, Float64 & residual_max_, HistogramFrequentValues::Spill & spill);
    /// The centroids of `residual` after `compress`, with their means clamped into the bounds of the residual and made
    /// non-decreasing. A mean can leave the bounds when it is rounded, and it overflows when the values are beyond
    /// +-8.9e307. These centroids are the canonical form of the residual, which the payload stores, and which the residual of
    /// a statistic is replaced with after every change.
    [[nodiscard]] static Residual::Centroids getCanonicalCentroids(const Residual & residual_, Float64 residual_min_, Float64 residual_max_);
    /// Replaces `residual_` with its canonical form.
    static void canonicalize(Residual & residual_, Float64 residual_min_, Float64 residual_max_);
    /// Merges `spill_buffer` into the residual of this statistic and canonicalizes it.
    void mergeSpillIntoResidual();
    /// Purges the summary to its size, if it has more counters, and merges the evicted weight into the residual.
    void finalize();
    /// The summary and the residual after `finalize`, without modifying this statistic, so that building more rows gives the
    /// same result as if it was not called.
    [[nodiscard]] Finalized getFinalized() const;
    /// The summary and the residual of this statistic if its summary is final, else those of `getFinalized`, which is put
    /// into `storage`.
    [[nodiscard]] FinalView getFinalView(std::optional<Finalized> & storage) const;
    void assertInvariants() const;
    void invalidateModel();
    [[nodiscard]] const Model & getModel() const;
    /// Estimated finite rows with values < `value` (or <= if `inclusive`).
    [[nodiscard]] Float64 estimateFiniteBelow(Float64 value, bool inclusive) const;

    DataTypePtr data_type;
    String data_type_name;
    HistogramFrequentValues frequent_values;
    UInt64 non_null_count = 0;
    UInt64 nan_count = 0;
    UInt64 negative_inf_count = 0;
    UInt64 positive_inf_count = 0;
    /// Exact bounds of all finite values, including the MCVs.
    std::optional<Float64> finite_min;
    std::optional<Float64> finite_max;
    /// The finite rows evicted from `frequent_values`, with their exact number and bounds (valid if `residual_rows` > 0).
    /// Always in its canonical form (see `getCanonicalCentroids`).
    Residual residual;
    UInt64 residual_rows = 0;
    Float64 residual_min = 0;
    Float64 residual_max = 0;
    /// True if `deserialize` skipped a payload of an unknown version.
    bool unusable = false;

    HistogramFrequentValues::Spill spill_buffer;

    mutable std::mutex model_mutex;
    mutable std::optional<Model> model;
};

bool histogramStatisticsValidator(const SingleStatisticsDescription & description, const DataTypePtr & data_type);
StatisticsPtr histogramStatisticsCreator(const SingleStatisticsDescription & description, const DataTypePtr & data_type);

}
