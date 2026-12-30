#pragma once

#include <algorithm>
#include <atomic>
#include <mutex>
#include <optional>
#include <span>
#include <vector>

#include <base/defines.h>
#include <base/types.h>

namespace DB
{

/// The merge threads of an adaptive aggregation share a top-K threshold in the order of
/// `BucketTopK::ranks`. Each group lives in one merge unit, so the ranks that a converted unit
/// offers are final. The worst of the `limit` best ranks is a floor for descending order and a ceiling for
/// ascending order. A group ranked worse already has `limit` groups ahead of it.
///
/// Two bounds can prune even the first units, before any thread has produced output.
/// - In descending order a producer can find a floor that `limit` groups reach by offering the ranks of its
///   table to a threshold of its own (see `Aggregator::accountAdaptiveTable`). The largest such floor seeds
///   the merge threshold. Without one the threshold starts at the worst rank in the order.
/// - A `HAVING` bound can reject groups even if fewer than `limit` groups qualify. It tightens the cutoff
///   used by conversions, count-first units and bin pruning (see `AdaptiveTopKPruning`), independently of
///   the ranks offered.
///
/// Settling: when no group can rank better than `best_possible_rank`, a threshold that reaches it means that
/// every group the merge has not converted can at best tie with `limit` output groups. `LIMIT` may return any
/// of the tied groups, so the merge skips the units left without draining them. For example,
/// `GROUP BY URL ORDER BY count() ASC LIMIT 10` over 18M groups, 11M of them with one row, settles with its
/// first unit, because no count is below 1.
///
/// Every merge thread offers the output of each unit under one mutex, so the work under it must stay constant
/// per rank. A heap of the best ranks would cost a logarithmic sift with cache misses per rank, which
/// measured tens of milliseconds under the mutex at `LIMIT 50000` over 64 threads. Instead, the ranks better
/// than the threshold are appended, and a selection keeps the `limit` best of them and publishes the worst.
/// The first selection runs at `limit` kept ranks, and every later one once the kept ranks exceed `limit` by
/// an eighth of it: with `limit` 50000, at 50000 kept ranks and then after every 6250 more. A selection reads
/// every kept rank once, so each kept rank costs a few dozen sequential comparisons. The frequent selections
/// keep the threshold close to the exact one even when the units output far fewer groups than `limit`.
///
/// A published threshold is exact: a rank no better than it can join the `limit` best only as a tie with
/// their worst, which leaves the threshold the same. Between selections the threshold lags the offers, which
/// only drops fewer groups. For example, with `limit` 3 and a descending order, the offers 5, 9 and 2 publish
/// the threshold 2. The offers 7 and 8 that follow publish 5 and then 7, because with a `limit` this small
/// every kept rank past it selects again. Later offers of 1 and 6 are dropped, as they are no better than 7.
///
/// `TopKThresholdCollector` publishes the same kind of value for the sorting of `ORDER BY ... LIMIT`, but it
/// takes sorted `IColumn` prefixes of at most 1000 rows, while a conversion outputs unsorted `UInt64` ranks
/// and `limit` reaches `BucketTopK::max_limit`.
class AdaptiveTopKThreshold
{
public:
    /// The caller guarantees that `limit_` is positive and, when `best_possible_rank_` is set, that no group
    /// ranks better than it. `known_floor_` is a rank that at least `limit_` groups reach, 0 when none is known,
    /// and only a descending order takes one. `having_rank_` is an inclusive bound in the same order.
    /// Bounds on partial averages may underestimate the final rank by at most `rounding_allowance_` steps.
    AdaptiveTopKThreshold(
        size_t limit_,
        bool ascending_,
        std::optional<UInt64> best_possible_rank_,
        UInt64 known_floor_ = 0,
        UInt64 rounding_allowance_ = 0,
        std::optional<UInt64> having_rank_ = std::nullopt);

    /// Returns the tighter of the shared threshold and the `HAVING` bound. A lock-free read can lag
    /// the offers of other threads, which only drops fewer groups.
    [[nodiscard]] ALWAYS_INLINE UInt64 current() const
    {
        const UInt64 rank = threshold.load(std::memory_order_relaxed);
        return ascending ? std::min(rank, having_rank) : std::max(rank, having_rank);
    }

    /// Compares bounds of partial averages with a looser threshold. Final ranks always use `current`.
    [[nodiscard]] UInt64 forPruning() const
    {
        const UInt64 rank = current();
        return rank > rounding_allowance ? rank - rounding_allowance : 0;
    }

    /// Only actual groups can settle the merge. For example, `HAVING count() <= 1` sets the best
    /// possible ascending rank before the merge has found even one group with that count.
    [[nodiscard]] bool settled() const
    {
        return best_possible_rank && threshold.load(std::memory_order_relaxed) == *best_possible_rank;
    }

    /// Offers the ranks of groups, each group at most once: the threshold is the worst of the `limit` best
    /// ranks offered. The merge offers the ranks of the groups that a converted unit output, and guarantees
    /// that each is the final rank of its group, merged from every source, and that the group reaches the
    /// output: that is what lets it drop the groups ranked worse than the threshold. A producer offers the
    /// ranks that the groups have in its own table, which only bound the final ranks from below. Before any
    /// unit is converted, the merge also offers the NULL key of a method that keeps it in a slot of its own
    /// (see `AdaptiveTopKNullKey`), with a rank no better than its final one, which the conversion of its
    /// unit replaces later (see `replaceOffer`). While the threshold keeps that rank, the threshold is no
    /// better than the NULL key's final rank, so neither the bound check of its unit nor a conversion drops
    /// a qualifying NULL key. The selection of its unit drops it only behind `limit` output groups that rank at
    /// least as well. Once a selection drops the offered rank, the threshold no longer counts the NULL key.
    void offer(std::span<const UInt64> ranks);

    /// Replaces `offered`, the rank with which `offer` took a group before its final rank was known, with
    /// `rank`, the final rank. The caller guarantees that `offered` is no better than `rank`, so the group
    /// stays counted once, with a rank at least as good. For example, the merge offers the NULL key of a
    /// descending top-K by `uniqExact` with its largest distinct count in one table before any unit is
    /// converted, and replaces it with the merged distinct count when its unit is converted. A kept `offered`
    /// is replaced in place: every kept rank is at least as good as the threshold, so `rank` is too. When a
    /// selection has already dropped `offered`, `rank` is offered as a new rank.
    void replaceOffer(UInt64 offered, UInt64 rank);

private:
    template <typename Better>
    void offerImpl(std::span<const UInt64> ranks);

    /// Keeps the `limit` best of the kept ranks, publishes the worst of them and returns it.
    template <typename Better>
    UInt64 selectBest() TSA_REQUIRES(mutex);

    const size_t limit;
    const bool ascending;
    const std::optional<UInt64> best_possible_rank;
    const UInt64 rounding_allowance;
    const UInt64 having_rank;

    /// How many ranks past `limit` the kept ranks reach before the next selection: an eighth of `limit`, at
    /// least one.
    const size_t selection_slack;

    std::mutex mutex;
    std::atomic<UInt64> threshold;
    /// The ranks better than the threshold when they were offered: the `limit` best of the last selection,
    /// then the ranks offered after it.
    std::vector<UInt64> kept TSA_GUARDED_BY(mutex);
    /// How many kept ranks trigger the next selection: `limit` for the first one, then
    /// `limit + selection_slack`.
    size_t select_at TSA_GUARDED_BY(mutex);
};

}
