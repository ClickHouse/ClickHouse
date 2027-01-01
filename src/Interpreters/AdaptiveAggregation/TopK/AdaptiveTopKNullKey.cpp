#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKNullKey.h>

#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKThreshold.h>

namespace DB
{

void AdaptiveTopKNullKey::offerBeforeMerge(AdaptiveTopKThreshold & threshold, const BucketTopK & top_k, bool exact_count)
{
    ascending = top_k.rankAscending();
    if (!ranks.held || !top_k.canSeedThreshold())
        return;
    if (!top_k.isCount() || exact_count)
        offered = upperBound(top_k.bound());
    else if (!ascending)
        offered = ranks.max;
    if (offered)
        threshold.offer({&*offered, 1});
}

bool AdaptiveTopKNullKey::canReachTop(const AdaptiveTopKThreshold & threshold, const AdaptiveTopKPruning * pruning) const
{
    if (!ranks.held)
        return false;
    if (pruning)
        return upperBound(pruning->bound()) >= threshold.forPruning();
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
