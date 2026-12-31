#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKThreshold.h>

#include <algorithm>
#include <functional>
#include <limits>

#include <base/sort.h>

namespace DB
{

AdaptiveTopKThreshold::AdaptiveTopKThreshold(
    size_t limit_,
    bool ascending_,
    std::optional<UInt64> best_possible_rank_,
    UInt64 known_floor_,
    UInt64 rounding_allowance_,
    std::optional<UInt64> having_rank_)
    : limit(limit_)
    , ascending(ascending_)
    , best_possible_rank(best_possible_rank_)
    , rounding_allowance(rounding_allowance_)
    , having_rank(having_rank_.value_or(ascending ? std::numeric_limits<UInt64>::max() : 0))
    , selection_slack(std::max<size_t>(limit_ / 8, 1))
    , threshold(ascending_ ? std::numeric_limits<UInt64>::max() : known_floor_)
    , select_at(limit_)
{
    chassert(!ascending || !known_floor_);
}

void AdaptiveTopKThreshold::offer(std::span<const UInt64> ranks)
{
    if (ascending)
        offerImpl<std::less<>>(ranks);
    else
        offerImpl<std::greater<>>(ranks);
}

void AdaptiveTopKThreshold::replaceOffer(UInt64 offered, UInt64 rank)
{
    {
        std::lock_guard lock(mutex);
        if (const auto kept_offered = std::ranges::find(kept, offered); kept_offered != kept.end())
        {
            *kept_offered = rank;
            return;
        }
    }
    offer({&rank, 1});
}

template <typename Better>
void AdaptiveTopKThreshold::offerImpl(std::span<const UInt64> ranks)
{
    std::lock_guard lock(mutex);
    UInt64 worst = threshold.load(std::memory_order_relaxed);
    for (const UInt64 rank : ranks)
    {
        if (!Better{}(rank, worst))
            continue;
        kept.push_back(rank);
        if (kept.size() == select_at)
            worst = selectBest<Better>();
    }
}

template <typename Better>
UInt64 AdaptiveTopKThreshold::selectBest()
{
    ::nth_element(kept.begin(), kept.begin() + (limit - 1), kept.end(), Better{});
    kept.resize(limit);
    const UInt64 worst = kept.back();
    threshold.store(worst, std::memory_order_relaxed);
    select_at = limit + selection_slack;
    return worst;
}

}
