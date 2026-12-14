#pragma once

#include <Columns/IColumn.h>
#include <Storages/Statistics/StatisticsHistogram.h>

#include <mutex>
#include <optional>
#include <string_view>

namespace DB
{

class ColumnLowCardinality;

/// `histogram(M)` on a `String` or `FixedString` column, also in `LowCardinality` and `Nullable`: the summary of the most
/// common values of `StatisticsHistogram` (see `GenericHistogramFrequentValues`), without the residual. It estimates `=`,
/// and through it `!=` and `IN`. It does not estimate ranges or `LIKE`.
///
/// The summary counts a 64-bit hash of every non-NULL value instead of the value: `xxh3` of the bytes that the column stores,
/// which are the bytes of the string, and the `N` bytes with the zero padding for a `FixedString(N)`. The hashes are
/// persisted, so the hash function must not change. A value whose hash equals the hash of a tracked value is estimated as
/// that value. With at most 768 tracked values, the probability that a given value collides with one of them is below
/// 768 / 2^64.
///
/// The rows that a purge evicts are not kept. So an untracked value is known to be absent only if no row was evicted;
/// otherwise it occurs at most the maximum error times. A tracked value is counted with its guaranteed rows (its counter
/// plus its purged rows), which are a lower bound of its rows, and its true count if it was tracked from its first row in
/// every merged summary. Without a residual, there is no estimate of its forgotten rows.
///
/// The statistic is deterministic and mergeable like `StatisticsHistogram`: the purges do not depend on the hash table
/// layout or on the block boundaries, it is serialized, estimated and merged as `finalize` would leave it, a merge keeps
/// the parameter of the accumulating statistic, and merges of parts build it from the rows of a part whose summary is
/// smaller and has evicted rows.
class StatisticsStringHistogram final : public IHistogramStatistics
{
public:
    StatisticsStringHistogram(const SingleStatisticsDescription & description, const DataTypePtr & data_type_);

    /// The hash that the summary counts for a value whose bytes, as the column stores them, are `bytes`.
    [[nodiscard]] static UInt64 hashValue(std::string_view bytes);

    void build(const ColumnPtr & column) override;
    void merge(const StatisticsPtr & other_stats) override;

    void serialize(WriteBuffer & buf, StatisticsFileVersion version) override;
    void deserialize(ReadBuffer & buf, StatisticsFileVersion version) override;
    /// True if `deserialize` skipped a payload of an unknown version.
    [[nodiscard]] bool isUnusable() const override { return unusable; }

    /// Certainly frequent values: their guaranteed rows. Untracked values: 0 if no row was evicted. No answer for the other
    /// values, see `estimateEqualWithBounds`.
    [[nodiscard]] std::optional<Float64> estimateEqual(const Field & val) const override;
    /// See `IHistogramStatistics::EqualEstimate`. The lower end of the bounds of a tracked value is its guaranteed rows. No
    /// bounds for a value that cannot be converted to the type of the column, or that a `FixedString(N)` cannot hold.
    [[nodiscard]] EqualEstimate estimateEqualWithBounds(const Field & val) const override;
    /// See `IHistogramStatistics::NonFrequentSummary`. The certainly frequent values are counted with their guaranteed rows.
    [[nodiscard]] NonFrequentSummary getNonFrequentSummary() const override;
    [[nodiscard]] UInt64 getNonNullCount() const override { return non_null_count; }

    [[nodiscard]] String getNameForLogs() const override;
    /// `histogram(M)` with the parameter that the statistic was built, merged or read with.
    [[nodiscard]] ASTPtr getDescriptionAST() const override;
    [[nodiscard]] size_t allocatedBytes() const override;
    [[nodiscard]] bool isCompatibleWith(const IStatistics & other) const override;
    /// True iff `other` has a smaller summary that has evicted rows.
    [[nodiscard]] bool mergeLosesInformation(const IStatistics & other) const override;

    [[nodiscard]] UInt64 getMcvValues() const { return frequent_values.getRequestedValues(); }
    /// Maximum error of the counters (delta), after `finalize`.
    [[nodiscard]] UInt64 getMaximumError() const;
    /// The tracked hashes with their counters and purged rows, sorted by hash, after `finalize`.
    [[nodiscard]] HistogramFrequentHashes::Items getFrequentValues() const;

private:
    /// The summary after `finalize`, sorted for lookups, built lazily under `model_mutex`.
    struct Model
    {
        HistogramFrequentHashes::Items items;
        UInt64 maximum_error = 0;
        /// The guaranteed rows and the number of the certainly frequent values, see `getNonFrequentSummary`.
        UInt64 frequent_rows = 0;
        UInt64 frequent_values = 0;
    };

    /// Counts one non-NULL row with the value of hash `hash`.
    void add(UInt64 hash);
    /// Counts the rows of a block of a `LowCardinality` column.
    void buildLowCardinality(const ColumnLowCardinality & column);
    /// The hash of `val` converted to the type of the column, unless it cannot be converted or is not a value of the column.
    [[nodiscard]] std::optional<UInt64> tryHashField(const Field & val) const;
    /// Purges the summary to its size, if it has more counters.
    void finalize();
    /// The summary of this statistic if it is final, else the summary after `finalize`, which is put into `storage`.
    [[nodiscard]] const HistogramFrequentHashes & getFinal(std::optional<HistogramFrequentHashes> & storage) const;
    void invalidateModel();
    [[nodiscard]] const Model & getModel() const;

    DataTypePtr data_type;
    String data_type_name;
    /// The size of a value of a `FixedString` column, 0 for a `String` column.
    size_t fixed_string_size = 0;
    HistogramFrequentHashes frequent_values;
    UInt64 non_null_count = 0;
    /// True if `deserialize` skipped a payload of an unknown version.
    bool unusable = false;

    /// Purges append the weight that they evict here, which is dropped: empty between calls.
    HistogramFrequentHashes::Spill spill_buffer;

    mutable std::mutex model_mutex;
    mutable std::optional<Model> model;
};

}
