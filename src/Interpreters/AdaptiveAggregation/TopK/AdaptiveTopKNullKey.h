#pragma once

#include <algorithm>
#include <limits>
#include <optional>

#include <base/types.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKPruning.h>

namespace DB
{

class AdaptiveTopKThreshold;

/// The NULL key of a top-K (see `Aggregator::Params::bucket_top_k`) over a method that keeps the NULL key in
/// a slot of its own (see `keeps_null_key_slot`). The NULL key is a group outside the cells of the table, and
/// it has no hash, so no count bin bounds it (see `AdaptiveTopKPruning`). Its ranks in the producers' tables
/// bound its final rank instead: the final rank of a `count` is the sum of these ranks once every producer
/// finished, and a `uniqExact` merges to at least the largest and at most the sum of them, because a union
/// has no more elements than its parts together. By these bounds, the merge takes the NULL key into the top-K
/// like a group of the bins: the threshold takes a rank of it before any unit is converted
/// (`offerBeforeMerge`), the unit that holds it merges it only while it can reach the top (`canReachTop`),
/// and its exact rank replaces the offered one once its unit is converted (`replaceOffer`). The rules of the
/// three share one invariant: the threshold counts the offered rank only while the unit would still merge the
/// NULL key.
class AdaptiveTopKNullKey
{
public:
    /// Adds the rank of the NULL key in a producer's table. The caller holds the session's
    /// `producer_buffers_mutex`.
    void addProducerRank(UInt64 rank)
    {
        held = true;
        if (ranks_bound_only)
        {
            const UInt64 magnitude = adaptiveSumMagnitudeOfKey(rank, signed_keys);
            rank_sum = magnitude > std::numeric_limits<UInt64>::max() - rank_sum ? std::numeric_limits<UInt64>::max() : rank_sum + magnitude;
        }
        else if (!ranks_combine_by_max)
            rank_sum += rank;
        rank_max = std::max(rank_max, rank);
    }

    /// Makes the ranks combine by their largest value, as those of a `max` or `min` do. Called before any producer finishes.
    void setRanksCombineByMax() { ranks_combine_by_max = true; }

    /// Makes the ranks keys of a `sum` or a `sumIf`, whose partial sums bound the final one only from above: by the sum
    /// of their magnitudes (see `adaptiveSumBoundToKey`). Called before any producer finishes.
    void setRanksBoundOnly(bool signed_keys_)
    {
        ranks_bound_only = true;
        signed_keys = signed_keys_;
    }

    /// A rank that the NULL key does not exceed once every producer finished: the sum of its ranks in the
    /// producers' tables, or their largest one when the ranks combine by it, 0 when no producer held it. When the ranks
    /// bound only, the largest key of a sum whose magnitude is at most the sum of their magnitudes.
    [[nodiscard]] UInt64 upperBound() const
    {
        if (ranks_bound_only)
            return adaptiveSumBoundToKey(rank_sum, signed_keys);
        return ranks_combine_by_max ? rank_max : rank_sum;
    }

    /// Offers `threshold` a rank of the NULL key before the merge, so the threshold rises before any unit is
    /// converted, and a large NULL key drops more of the units that the merge tasks merge first. A descending
    /// order takes a bound from below: the sum of the counts, which is the exact count once every producer
    /// finished, or the largest distinct count in one table. An ascending order takes only the exact count,
    /// the sum of the counts once every producer finished, because `canReachTop` judges an ascending NULL key
    /// by its offered rank. A producer without the adaptive context, another aggregator of a mixed projection
    /// pipeline, does not add its NULL key. The caller calls it once, after the finish barrier and before the
    /// merge starts.
    void offerBeforeMerge(AdaptiveTopKThreshold & threshold, bool ascending_, bool exact_ranks, bool every_producer_finished);

    /// Whether the unit that holds the NULL key merges it, at the threshold of the moment. With the count
    /// bins of a descending order (`pruned`), it can reach the top while its upper bound reaches the
    /// threshold. The threshold counts the exact rank that an ascending order offered, so the NULL key must
    /// reach the output while that rank is not worse than the threshold, even once the threshold settled.
    /// Otherwise it is merged unless a settled threshold skips every unit left.
    [[nodiscard]] bool canReachTop(const AdaptiveTopKThreshold & threshold, bool pruned) const;

    /// Replaces the rank offered before the merge by `rank`, the exact rank of the NULL key in the output of
    /// its unit (see `AdaptiveTopKThreshold::replaceOffer`). Returns whether the NULL key had an offered
    /// rank: the caller then leaves the NULL key out of the unit's offer, because an offer counts a group
    /// once.
    bool replaceOffer(AdaptiveTopKThreshold & threshold, UInt64 rank) const;

private:
    bool held = false;
    bool ascending = false;
    bool ranks_combine_by_max = false;
    bool ranks_bound_only = false;
    bool signed_keys = false;
    /// The sum of the ranks, or of their magnitudes when the ranks bound only, saturating then.
    UInt64 rank_sum = 0;
    UInt64 rank_max = 0;
    /// The rank that `offerBeforeMerge` offered.
    std::optional<UInt64> offered;
};

}
