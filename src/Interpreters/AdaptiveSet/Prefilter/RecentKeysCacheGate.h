#pragma once

#include <base/types.h>

#include <algorithm>


namespace DB
{

/// What the lookups of a chunk of keys found in a `RecentKeysCache` (see `RecentKeysCacheGate`).
struct RecentKeysCacheLookups
{
    size_t lookups = 0;

    /// The lookups that found their key.
    size_t hits = 0;
};

/// Decides whether the keys of a stream look its cache of recent keys up (see `RecentKeysCache`), as
/// `AdaptiveTailsGate` decides for the partition tails of the adaptive aggregator. A lookup costs every key,
/// and it pays only for the keys that it finds, which skip their bucket and their insert into the set. So the
/// cache is open while its lookups find enough keys, and it closes when they stop.
///
/// One credit follows the hits of the recent windows of lookups: every window takes a quarter of the credit
/// away and adds its hits per `window` lookups. The stream routes its keys in chunks of `chunk_keys` keys and
/// reports after each chunk what their lookups found, so its loop only counts the hits.
/// - Open cache: every key looks it up, and a window is `window` lookups or more. The cache stays open while
///   the credit is at least what windows with one hit in `min_hit_rate_inverse` lookups keep it at. For
///   example, after windows in which every second lookup hit, three windows without a hit leave the cache
///   open, and the fourth closes it.
/// - Closed cache: only the keys of a sample of its lanes look it up, as the stream chooses, and a window is
///   `watch_window` of their lookups or more. The cache opens at the first chunk after the watch has taken
///   the credit back. For example, a cache that has been closed for long opens after one watched window in
///   which nearly every lookup hit, or after two in which half of them did. The sample sees a part of the
///   keys, so it can miss repeats that sit in a few keys: a closed cache also opens for a try after
///   `retry_keys` keys, whatever the watch found.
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

    /// Starts a chunk, and returns whether all its keys look the cache up. A closed cache opens when the
    /// watch has taken the credit back, or for a try.
    bool startChunk()
    {
        if (!open && (credit >= credit_floor || closed_keys >= retry_keys))
        {
            open = true;
            filling = true;
            lookups = 0;
            hits = 0;
            credit = std::max(credit, credit_floor);
        }
        return open;
    }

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
        if (credit < credit_floor)
        {
            open = false;
            closed_keys = 0;
        }
    }

    /// Takes a chunk of `keys` keys that passed the closed cache, and the lookups of its sampled keys.
    void addWatched(RecentKeysCacheLookups watched, size_t keys)
    {
        closed_keys += keys;
        lookups += watched.lookups;
        hits += watched.hits;
        if (lookups >= watch_window)
            endWindow();
    }

private:
    /// The lookups that a window of the open cache has at least.
    static constexpr size_t window = 1024;

    /// The hit rate that keeps the cache open: one lookup in this many. A lookup reads one cache line that
    /// stays in the first-level cache, while a hit saves an append to a bucket and an insert into the set, so
    /// the cache pays from a low hit rate.
    static constexpr size_t min_hit_rate_inverse = 5;

    /// The watched lookups that a window of the closed cache has at least.
    static constexpr size_t watch_window = 256;

    /// The keys after which a closed cache opens for a try.
    static constexpr size_t retry_keys = 1024 * window;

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
    bool open = true;

    /// Whether the lookups refill the lanes after the cache opened.
    bool filling = true;

    /// The lookups, or the watched lookups, of the current window so far, and the hits among them.
    size_t lookups = 0;
    size_t hits = 0;

    /// The credit of the recent windows of lookups (see the comment of the class).
    size_t credit = credit_floor;

    /// The keys that passed the cache since it closed.
    size_t closed_keys = 0;
};

}
