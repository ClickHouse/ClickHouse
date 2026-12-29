#pragma once

#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Prefilter/LocalKeySet.h>
#include <Interpreters/AdaptiveSet/Prefilter/RecentKeysCache.h>
#include <Interpreters/AdaptiveSet/Prefilter/SharedKeyCache.h>
#include <base/defines.h>
#include <Common/PODArray.h>

#include <algorithm>
#include <span>


namespace DB
{

/// Drops repeated keys in one pass over a stream of an `AdaptiveSetBuilder`.
/// - The stream skips adjacent repeats, such as runs from a table sorted by the key.
/// - While keys repeat often enough, an exact `LocalKeySet` keeps each key once. When it gives up or
///   the stream ends, the set sends its keys straight to the buckets.
/// - Otherwise the stream checks its `RecentKeysCache` and then the `SharedKeyCache`, when enabled.
///   Only misses reach the buckets. The final build removes any remaining repeats.
template <typename Key, typename Hashes>
class RepeatFilter
{
public:
    using Buffered = BufferedKeys<Key, Hashes>;
    using Cache = SharedKeyCache<Key, Hashes>;

    explicit RepeatFilter(Cache & shared_cache_) : shared_cache(shared_cache_) {}

    /// Routes keys to the buckets or keeps them in the local set.
    void append(std::span<const Key> keys, Buffered & buffered)
    {
        typename Cache::Reader reader(shared_cache, sample);
        const Key * pos = keys.data();
        const Key * const end = pos + keys.size();
        while (pos != end)
        {
            if (local_keys.isActive())
                pos = appendToLocalKeys(pos, end, buffered);
            else
                pos = appendRouted(pos, end, buffered, reader);
        }
    }

    /// Offers the stream's sample once the builder has checked whether the buffered keys should spill.
    void mergeCacheSample() { shared_cache.mergeSample(sample); }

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
        local_keys.takeKeys([&](Key key) { sink.add(Hashes::hash(key), key); });
        sink.finish();
    }

    /// The exact set samples only keys that would otherwise keep accumulating in the buckets.
    /// Counting hits in either cache could bring back a private copy in every stream.
    const Key * appendRouted(const Key * pos, const Key * end, Buffered & buffered, typename Cache::Reader & reader)
    {
        Key previous = previousKeyBefore(pos);
        typename Buffered::Sink sink(buffered);
        while (pos != end && !local_keys.isActive())
        {
            typename RecentKeys::Batch recent(recent_keys);
            auto shared = reader.startBatch();
            const Key * const chunk_begin = pos;
            const Key * const chunk_end = pos + std::min(static_cast<size_t>(end - pos), RecentKeysCacheGate::chunk_keys);
            for (; pos != chunk_end; ++pos)
            {
                const Key key = *pos;
                if (key == previous)
                    continue;
                previous = key;

                const UInt64 hash = Hashes::hash(key);
                const size_t lane = RecentKeys::laneOf(hash);
                if (recent.isRepeat(lane, key) || shared.findOrInsert(hash, key, sink))
                    continue;

                sink.add(hash, key);
                if (local_keys.sampleKey(hash, lane))
                {
                    ++pos;
                    break;
                }
            }

            recent.finish({chunk_begin, pos});
            shared.finish();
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

    RecentKeys recent_keys;
    Cache & shared_cache;
    typename Cache::Sample sample;
};

}
