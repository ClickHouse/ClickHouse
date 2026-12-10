#pragma once

#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Prefilter/LocalKeySet.h>
#include <Interpreters/AdaptiveSet/Prefilter/RecentKeysCache.h>
#include <base/defines.h>
#include <Common/PODArray.h>

#include <algorithm>
#include <span>


namespace DB
{

/// Drops the repeated keys of one stream of an `AdaptiveSetBuilder` as they arrive, in front of its
/// `BufferedKeys`, and reads no key twice:
/// - A key equal to the one before it is skipped. That drops the runs of equal keys that a subquery over a
///   table sorted by the key gives.
/// - While the keys repeat, they go into an exact set of the stream, which holds each key once and hands its
///   keys to the buckets when it gives up (see `LocalKeySet`).
/// - Otherwise the keys go to their buckets. On the way, a cache of the keys that the stream routed last
///   skips a key that it routed a moment ago, while its gate finds that this pays (see `RecentKeysCache`),
///   and a sample of the keys tells when the set would catch them again. The sampled keys are those of one
///   lane of the cache in `LocalKeySet::sample_rate`, which look the cache up even while its gate is closed,
///   so that the gate watches them.
///
/// Repeats that none of these catch reach the build, which inserts each key once. For example, 300,000 keys
/// in random order over 100M rows leave the streams with all 100M keys.
template <typename Key, typename Hashes>
class RepeatFilter
{
public:
    using Buffered = BufferedKeys<Key, Hashes>;

    /// Appends the keys that are not repeats to `buffered`, or keeps them in the set.
    void append(const PaddedPODArray<Key> & keys, Buffered & buffered)
    {
        const Key * pos = keys.data();
        const Key * const end = pos + keys.size();
        while (pos != end)
        {
            if (local_keys.isActive())
                pos = appendToLocalKeys(pos, end, buffered);
            else
                pos = appendRouted(pos, end, buffered);
        }
    }

    /// Moves the keys of the set to `buffered`. Call it before the buckets are read.
    void finish(Buffered & buffered) { moveLocalKeys(buffered); }

    /// Passes the keys of the set in batches of at most `max_rows`, and frees the set. Each batch stays valid
    /// until `consume` returns.
    template <typename Consume>
    void drainLocalKeys(size_t max_rows, Consume && consume)
    {
        chassert(max_rows);
        PaddedPODArray<Key> batch;
        local_keys.takeKeys([&](Key key)
        {
            batch.push_back(key);
            if (batch.size() == max_rows)
            {
                consume(std::span<const Key>{batch.data(), batch.size()});
                batch.clear();
            }
        });
        if (!batch.empty())
            consume(std::span<const Key>{batch.data(), batch.size()});
    }

    /// The exact number of distinct keys in the set.
    [[nodiscard]] size_t getLocalDistinctCount() const { return local_keys.size(); }

    /// A lower bound of the distinct keys of the stream: the most keys that the set held at once. The bound
    /// stays when the set gives its keys up to the buckets.
    [[nodiscard]] size_t getDistinctKeysLowerBound() const { return std::max(max_local_distinct_count, local_keys.size()); }

    /// Returns the bytes of the buffer of the set.
    [[nodiscard]] size_t getByteCount() const { return local_keys.getBufferSizeInBytes(); }

private:
    using LocalKeys = LocalKeySet<Key, Hashes>;
    using RecentKeys = RecentKeysCache<Key, Hashes>;
    static_assert(RecentKeys::num_lanes % LocalKeys::sample_rate == 0);

    /// The key that the first key of an append is compared with: the last key of the stream if it holds that
    /// key, and otherwise a key different from the first one.
    Key previousKeyBefore(const Key * keys) const { return has_previous_key ? previous_key : Key(~keys[0]); }

    void setPreviousKey(Key key)
    {
        previous_key = key;
        has_previous_key = true;
    }

    /// Inserts the keys from `pos` into the set, up to `end` or up to the key after which the set gives up,
    /// and then moves its keys to the buckets. Returns the position after the last key that it took.
    const Key * appendToLocalKeys(const Key * pos, const Key * end, Buffered & buffered)
    {
        Key previous = previousKeyBefore(pos);
        pos = local_keys.insert(pos, end, previous);
        setPreviousKey(previous);
        if (!local_keys.isActive())
        {
            max_local_distinct_count = std::max(max_local_distinct_count, local_keys.size());
            moveLocalKeys(buffered);
        }
        return pos;
    }

    void moveLocalKeys(Buffered & buffered)
    {
        typename Buffered::Sink sink(buffered);
        local_keys.takeKeys([&](Key key) { sink.add(Hashes::regionHash(key), key); });
        sink.finish();
    }

    /// Appends the keys from `pos` to their buckets, past the set, up to `end` or up to the key after which
    /// the sample brings the set back. Returns the position after the last key that it took.
    const Key * appendRouted(const Key * pos, const Key * end, Buffered & buffered)
    {
        Key previous = previousKeyBefore(pos);
        typename Buffered::Sink sink(buffered);
        bool set_is_back = false;
        while (pos != end && !set_is_back)
        {
            /// The gate decides for each chunk whether all its keys look the recent keys up, or only the
            /// sampled ones, and takes what they found after the chunk.
            const bool open = recent_keys.gate.startChunk();
            const Key * const chunk_begin = pos;
            const Key * const chunk_end = pos + std::min(static_cast<size_t>(end - pos), RecentKeysCacheGate::chunk_keys);
            const size_t added_before = sink.added();
            size_t sampled_lookups = 0;
            size_t hits = 0;
            for (; pos != chunk_end; ++pos)
            {
                const Key key = *pos;
                if (key == previous)
                    continue;
                previous = key;

                /// The top bits of the hash give the lane and the bucket, and the low ones the bit of a
                /// sampled key.
                const UInt64 hash = Hashes::regionHash(key);
                const size_t lane = RecentKeys::laneOf(hash);
                if (lane % LocalKeys::sample_rate == 0) [[unlikely]]
                {
                    ++sampled_lookups;
                    const bool hit = recent_keys.isRepeat(lane, key);
                    hits += hit;
                    if (!hit)
                        sink.add(hash, key);
                    if (local_keys.sampleKey(hash))
                    {
                        set_is_back = true;
                        ++pos;
                        break;
                    }
                    continue;
                }
                if (open && recent_keys.isRepeat(lane, key))
                {
                    ++hits;
                    continue;
                }
                sink.add(hash, key);
            }

            /// Through the open cache, every key that looked it up either hit or went to its bucket.
            if (open)
                recent_keys.gate.addLookups({.lookups = hits + sink.added() - added_before, .hits = hits});
            else
                recent_keys.gate.addWatched({.lookups = sampled_lookups, .hits = hits}, static_cast<size_t>(pos - chunk_begin));
        }
        sink.finish();
        setPreviousKey(previous);
        return pos;
    }

    /// The last key of the stream, which it holds, if `has_previous_key`.
    Key previous_key{};
    bool has_previous_key = false;

    LocalKeys local_keys;

    /// The most keys that the set held when it gave them up (see `getDistinctKeysLowerBound`).
    size_t max_local_distinct_count = 0;

    /// The keys that the stream routed last, which it holds, and the gate that decides whether keys look them
    /// up.
    RecentKeys recent_keys;
};

}
