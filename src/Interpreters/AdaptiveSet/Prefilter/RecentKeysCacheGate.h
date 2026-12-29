#pragma once

#include <base/types.h>


namespace DB
{

/// What the lookups of a chunk of keys found in a `RecentKeysCache` (see `RecentKeysCacheGate`).
struct RecentKeysCacheLookups
{
    size_t lookups = 0;

    /// The lookups that found their key.
    size_t hits = 0;
};

/// Decides whether a stream checks every key in its `RecentKeysCache`, as `AdaptiveTailsGate` decides
/// for the partition tails of the adaptive aggregator. The cache stays open while its hits save enough
/// shared lookups or bucket appends to pay for checking every key.
///
/// One credit follows the hits of the recent windows of lookups: every window takes a quarter of the credit
/// away and adds its hits per `window` lookups. The stream routes its keys in chunks of `chunk_keys` keys and
/// reports the lookup and hit counts after each chunk.
/// - Open cache: every key looks it up, and a window is `window` lookups or more. The cache stays open while
///   the credit is at least what windows with one hit in `min_hit_rate_inverse` lookups keep it at. For
///   example, after windows in which every second lookup hit, three windows without a hit leave the cache
///   open, and the fourth closes it.
/// - Closed cache: only the keys of a sample of its lanes look it up, as the stream chooses, and a window is
///   `watch_window` of their lookups or more. The cache opens at the first chunk after the watch has taken
///   the credit back. For example, a cache that has been closed for long opens after one watched window in
///   which nearly every lookup hit, or after two in which half of them did.
///
/// A closed cache keeps the keys from before it closed in the lanes that are not sampled, so the first
/// `fill_lookups` lookups after it opens only refill them and are not judged. A new cache starts open, with
/// the credit at the floor.
class RecentKeysCacheGate
{
public:
    /// The keys of a chunk, after which the stream reports their lookups.
    static constexpr size_t chunk_keys = 1024;

    explicit RecentKeysCacheGate(size_t fill_lookups_) : fill_lookups(fill_lookups_) { }

    /// Only hits on the watched lanes can earn enough credit to reopen a closed cache.
    [[nodiscard]] bool isOpen() const { return credit >= credit_floor; }

    /// Takes the lookups of a chunk through the open cache. The cache closes when a window ends with the
    /// credit below the floor.
    void addLookups(RecentKeysCacheLookups chunk)
    {
        lookups += chunk.lookups;
        hits += chunk.hits;
        if (lookups < (filling ? fill_lookups : window))
            return;
        if (filling)
        {
            filling = false;
            lookups = 0;
            hits = 0;
            return;
        }
        endWindow();
    }

    /// Returns true when the caller should watch other lanes. A few hot keys may all fall outside
    /// this sample. Keep the same lanes while their hits earn enough credit to reopen the cache.
    bool addWatched(RecentKeysCacheLookups watched, size_t keys)
    {
        lookups += watched.lookups;
        hits += watched.hits;
        unwatched_keys = watched.lookups ? 0 : unwatched_keys + keys;
        if (lookups >= watch_window)
        {
            const bool cold = hits * min_hit_rate_inverse < lookups;
            endWindow();
            filling = isOpen();
            return cold;
        }
        if (unwatched_keys < chunk_keys)
            return false;
        unwatched_keys = 0;
        return true;
    }

private:
    /// The lookups that a window of the open cache has at least.
    static constexpr size_t window = 1024;

    /// One hit in this many lookups keeps the cache open. A hit saves a shared lookup or a bucket
    /// append and an insert into the final set.
    static constexpr size_t min_hit_rate_inverse = 5;

    /// The watched lookups that a window of the closed cache has at least.
    static constexpr size_t watch_window = 256;

    /// The credit of windows with exactly the hit rate that keeps the cache open: each takes a quarter away
    /// and adds `window / min_hit_rate_inverse` hits.
    static constexpr size_t credit_floor = 4 * window / min_hit_rate_inverse;

    /// Ends a window. It may have more lookups than its least, so its hits count in proportion.
    void endWindow()
    {
        credit = credit - credit / 4 + hits * window / lookups;
        lookups = 0;
        hits = 0;
    }

    const size_t fill_lookups;

    /// Whether the lookups refill the lanes after the cache opened.
    bool filling = true;

    /// The lookups, or the watched lookups, of the current window so far, and the hits among them.
    size_t lookups = 0;
    size_t hits = 0;

    /// The credit of the recent windows of lookups (see the comment of the class).
    size_t credit = credit_floor;

    /// A chunk's worth of keys without a watched lookup prompts the stream to choose new lanes.
    size_t unwatched_keys = 0;
};

}
