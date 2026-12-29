#pragma once

#include <optional>
#include <span>

#include <base/types.h>
#include <Columns/IColumn_fwd.h>
#include <Common/PODArray.h>
#include <base/defines.h>
#include <Core/ColumnNumbers.h>
#include <Core/TypeId.h>

namespace DB
{

class AdaptiveMissBatch;
class AdaptiveTopKBins;
struct AggregateDescription;
struct SortColumnDescription;

/// One `ORDER BY <aggregate> LIMIT n` selects at most n groups per bucket. A group outside its
/// bucket's best n already has n groups ahead of it globally. There are two ways to compare groups.
/// - A count is its own `UInt64` rank. Other bounded aggregates have order-preserving rank keys,
///   inverted for ascending order so that larger keys always win.
/// - A result of any comparable type can be compared like the sort. For `avg` and sums the conversion
///   uses this comparison unless the adaptive merge supplies a threshold in rank keys.
class BucketTopK
{
public:
    /// The selection scans every cell. Above this limit the saved materialization no longer pays
    /// for the scan and the heap of candidates.
    static constexpr size_t max_limit = 65536;

    /// A `HAVING` comparison that keeps a prefix of the sort order. The one-row column has the
    /// aggregate's result type, so each top-K strategy can rank it like a finalized group.
    struct HavingBound
    {
        ColumnPtr value;
        bool strict;
    };

    /// Returns a disabled selection if neither comparison applies. The caller guarantees that
    /// `sort` orders by the output of `aggregate` alone and the limit includes the offset.
    static BucketTopK forAggregate(
        size_t limit,
        size_t index,
        const AggregateDescription & aggregate,
        const SortColumnDescription & sort,
        std::optional<HavingBound> having = std::nullopt);

    [[nodiscard]] const std::optional<HavingBound> & getHavingBound() const { return having; }

    /// The inclusive cutoff in the order of `ranks`, when the aggregate has a rank key.
    [[nodiscard]] std::optional<UInt64> getHavingRank() const { return having_rank; }

    [[nodiscard]] size_t getLimit() const { return limit; }
    [[nodiscard]] size_t getAggregateIndex() const { return aggregate_index; }
    [[nodiscard]] int getDirection() const { return direction; }
    [[nodiscard]] int getNullsDirection() const { return nulls_direction; }

    [[nodiscard]] bool hasRank() const { return limit && kind != Kind::Result; }
    [[nodiscard]] bool usesResult() const { return limit && !isCount() && !isExtremum(); }
    [[nodiscard]] bool isCount() const { return kind == Kind::Count; }
    [[nodiscard]] bool isExtremum() const { return kind == Kind::Extremum; }
    [[nodiscard]] bool isAverage() const { return kind == Kind::Avg; }
    [[nodiscard]] bool rankAscending() const { return isCount() && direction > 0; }
    [[nodiscard]] bool nullable() const { return nullable_result; }

    /// Set when the order has more keys after the count (`ORDER BY count() DESC, key LIMIT n`). The limit
    /// then chooses among the groups that tie at its boundary by the rest of the keys, so not any n best
    /// groups are a correct answer: the selection keeps every group whose count equals the worst kept one,
    /// and a group is dropped only when n groups have a strictly better count. The thresholds and the count
    /// bins of the adaptive aggregation already compare this way. What relies on an arbitrary choice among
    /// the ties stands down: the count-first units of the adaptive merge.
    /// Only for a plain `count` ranked by its count, in the descending order: an ascending order settles,
    /// which is such a choice as well, and its ties are usually a large part of the groups.
    [[nodiscard]] bool keepsTies() const { return keeps_ties; }
    void setKeepsTies()
    {
        chassert(isCount() && !rankAscending());
        keeps_ties = true;
    }

    /// The selection that keeps the ties copies every tied group aside, which costs more than converting the
    /// bucket as usual when a large part of it ties (all the groups of `GROUP BY` by a unique key have the
    /// count 1). A bucket is selected from only while it has at least this many groups per tied one,
    /// or no more ties than the limit; otherwise it converts as usual.
    static constexpr size_t min_groups_per_tie = 8;
    /// A bucket this large that was given up tells the same about the other buckets
    /// (see `Aggregator::bucket_top_k_ties_given_up`). A smaller one decides only for itself.
    static constexpr size_t min_groups_to_give_up_all = 8192;

    /// Only the count ranks can have an ascending order. The bins bound ranks from above, so the
    /// adaptive merge can prune by them only when larger ranks win.
    [[nodiscard]] bool prunes() const { return hasRank() && !rankAscending(); }

    /// Partial sums can wrap, and a partial mean can move in either direction. Neither gives the
    /// merge a floor. A `countIf` uses sum bins but its partial counts give a floor.
    [[nodiscard]] bool canSeedThreshold() const { return isCount() || isExtremum() || kind == Kind::CountIf; }

    /// Whether selection pays for a bucket converted without an adaptive threshold.
    [[nodiscard]] bool selectsBestGroups(size_t groups) const;

    /// How to combine the contributions of rows and partial groups. Counts use narrow row counters.
    /// A signed sum adds magnitudes so cancellation cannot lower the bound on another group's sum.
    enum class Bound : UInt8
    {
        Count,
        Maximum,
        UnsignedSum,
        SignedSum,
    };

    /// The caller guarantees that `hasRank` holds.
    [[nodiscard]] Bound bound() const;
    [[nodiscard]] TypeIndex argumentType() const { return argument_type; }

    /// Reads one finalized result or a whole result column. The returned span borrows the count
    /// column directly or the supplied `keys` for an encoded result. A NULL result ranks last.
    [[nodiscard]] UInt64 rank(const IColumn & result) const;
    [[nodiscard]] std::span<const UInt64> ranks(const IColumn & results, PaddedPODArray<UInt64> & keys) const;

    /// The contribution of a partial group to its bound. For a signed sum the caller supplies the
    /// result column because the smallest `Int64` and NULL both have rank zero.
    [[nodiscard]] UInt64 contribution(UInt64 key, const IColumn * results, size_t row = 0) const
    {
        return signed_sum ? sumMagnitude(key, *results, row) : key;
    }

    /// Scratch space reused across batches of staged records.
    struct Scratch
    {
        PaddedPODArray<UInt64> keys;
        PaddedPODArray<Int64> values;
        PaddedPODArray<Int64> conditions;
    };

    /// Adds the contributions of the staged argument rows to their bins. The caller supplies the
    /// slot of the ranking aggregate when a combined record keeps more than one row.
    void addToBins(
        const Columns & columns,
        const ColumnNumbers & positions,
        const AdaptiveMissBatch & misses,
        size_t slot,
        AdaptiveTopKBins & bins,
        Scratch & scratch) const;

private:
    enum class Kind : UInt8
    {
        Result,
        Count,
        Extremum,
        Avg,
        Sum,
        CountIf,
        SumIf,
    };

    static Kind rankOf(const AggregateDescription & aggregate, bool ascending, bool nulls_last);
    [[nodiscard]] bool isNumericAverage() const { return isAverage() && result_type == TypeIndex::Float64; }
    [[nodiscard]] UInt64 sumMagnitude(UInt64 key, const IColumn & results, size_t row) const;

    /// Turns the signed image of an integer or a decimal into an unsigned rank key.
    [[nodiscard]] UInt64 integerKey(Int64 image) const
    {
        const UInt64 key = static_cast<UInt64>(image) ^ (1ULL << 63);
        return direction > 0 ? ~key : key;
    }

    void fillKeys(const IColumn & column, const UInt32 * rows, size_t size, UInt64 * keys) const;

    size_t limit = 0;
    size_t aggregate_index = 0;
    int direction = 1;
    int nulls_direction = 1;
    Kind kind = Kind::Result;
    TypeIndex result_type = TypeIndex::Nothing;
    TypeIndex argument_type = TypeIndex::Nothing;
    bool nullable_result = false;
    bool signed_sum = false;
    bool keeps_ties = false;
    std::optional<HavingBound> having;
    std::optional<UInt64> having_rank;
};

}
