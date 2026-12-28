#pragma once

#include <algorithm>
#include <limits>
#include <optional>

#include <base/types.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKPruning.h>

namespace DB
{

class AdaptiveTopKThreshold;

/// A table with a separate slot for the NULL key (see `keeps_null_key_slot`) stores every NULL row
/// there. The key has no hash, so no bin bounds its rank (see `AdaptiveTopKPruning`). Instead,
/// each producer reports the rank in every table it spills and in the table it keeps in memory.
/// After the finish barrier the ranks give the following bounds.
/// - The sum of the counts is the exact `count` or `countIf`.
/// - The largest rank is exact for `max` and `min`, whose ranks increase towards the better value.
/// - A `uniqExact` union has at least as many elements as the largest set and at most their sum.
/// - The magnitude of a `sum` or a `sumIf` is at most the sum of the magnitudes of its partial sums, which bound nothing
///   from below.
///
/// The threshold can use a bound before any unit merges (see `offerBeforeMerge`). The unit holding
/// the NULL key must then keep it while that rank can reach the top (see `canReachTop`). The exact
/// rank replaces the bound after conversion, so the threshold counts this group only once.
class AdaptiveTopKNullKey
{
public:
    /// The ranks of the NULL key in the tables that hold it.
    struct TableRanks
    {
        /// Whether some table holds the NULL key. Its rank there can be 0.
        bool held = false;
        UInt64 upper_bound = 0;
        UInt64 max = 0;

        void add(const TableRanks & other, bool extremum)
        {
            held |= other.held;
            max = std::max(max, other.max);
            if (extremum)
                upper_bound = max;
            else if (__builtin_add_overflow(upper_bound, other.upper_bound, &upper_bound))
                upper_bound = std::numeric_limits<UInt64>::max();
        }

        void add(UInt64 rank, bool extremum)
        {
            add(TableRanks{.held = true, .upper_bound = rank, .max = rank}, extremum);
        }
    };

    /// Adds the ranks of the NULL key in the tables of a producer. The caller holds the session's
    /// `producer_buffers_mutex`.
    void addProducerRanks(const TableRanks & producer_ranks, bool extremum) { ranks.add(producer_ranks, extremum); }

    /// Makes the ranks keys of a `sum` or a `sumIf`, whose partial sums bound only from above: the producers add the
    /// magnitudes of the keys (see `adaptiveSumMagnitudeOfKey`), and no rank is offered. Called before any producer finishes.
    void setRanksBoundOnly(bool signed_keys_)
    {
        ranks_bound_only = true;
        signed_keys = signed_keys_;
    }

    /// The exact rank for `count`, `countIf`, `max` and `min`, and an upper bound for `uniqExact`, `sum` and `sumIf`.
    /// Returns zero if no table held the key.
    [[nodiscard]] UInt64 upperBound() const
    {
        return ranks_bound_only ? adaptiveSumBoundToKey(ranks.upper_bound, signed_keys) : ranks.upper_bound;
    }

    /// Offers the exact rank in either order. For distinct counts only a descending top-K can use
    /// the largest individual set as a floor. The caller has finished every producer.
    void offerBeforeMerge(AdaptiveTopKThreshold & threshold, bool ascending_, bool exact_ranks);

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
    TableRanks ranks;
    bool ascending = false;
    bool ranks_bound_only = false;
    bool signed_keys = false;

    /// The rank that `offerBeforeMerge` offered.
    std::optional<UInt64> offered;
};

}
