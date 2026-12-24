#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKNullKey.h>

#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKThreshold.h>

namespace DB
{

void AdaptiveTopKNullKey::offerBeforeMerge(AdaptiveTopKThreshold & threshold, bool ascending_, bool exact_ranks)
{
    ascending = ascending_;
    if (!ranks.held || ranks_bound_only)
        return;
    if (exact_ranks)
        offered = upperBound();
    else if (!ascending)
        offered = ranks.max;
    if (offered)
        threshold.offer({&*offered, 1});
}

bool AdaptiveTopKNullKey::canReachTop(const AdaptiveTopKThreshold & threshold, bool pruned) const
{
    if (!ranks.held)
        return false;
    if (pruned)
        return upperBound() >= threshold.current();
    if (ascending && offered)
        return *offered <= threshold.current();
    return !threshold.settled();
}

bool AdaptiveTopKNullKey::replaceOffer(AdaptiveTopKThreshold & threshold, UInt64 rank) const
{
    if (!offered)
        return false;
    if (rank != *offered)
        threshold.replaceOffer(*offered, rank);
    return true;
}

}
