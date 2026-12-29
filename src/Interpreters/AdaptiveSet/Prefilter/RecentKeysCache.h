#pragma once

#include <Interpreters/AdaptiveSet/Prefilter/RecentKeysCacheGate.h>
#include <base/defines.h>
#include <base/types.h>
#include <Common/HashTable/Hash.h>

#include <algorithm>
#include <array>
#include <span>


namespace DB
{

/// The last keys a stream checked before probing the shared cache or appending to a bucket (see
/// `RepeatFilter`). The top bits of `Hashes::hash` divide the keys into `num_lanes` lanes. Each lane
/// holds the last two keys that entered it. A key equal to either is a repeat. Otherwise the key enters
/// its lane and pushes the older key out. For example, keys of one lane that alternate as `a b a b` are
/// repeats from the third key on.
///
/// The cache usually catches repeats within about a thousand other keys. While it finds few repeats,
/// only a sample of its lanes stays active (see `RecentKeysCacheGate`).
template <typename Key, typename Hashes>
class RecentKeysCache
{
public:
    /// With two `UInt64` keys per lane, 4,096 lanes take 64 KiB. More lanes catch repeats farther apart.
    /// When the keys are mostly distinct, the gate limits lookups to a sample of the lanes.
    static constexpr size_t lane_bits = 12;
    static constexpr size_t num_lanes = 1ULL << lane_bits;

    RecentKeysCache() { fillWithKeysOfOtherLanes(); }

    /// The lane of a key whose `Hashes::hash` is `hash`.
    static size_t laneOf(UInt64 hash) { return topHashBits(hash, lane_bits); }

    /// While the cache is closed, each batch checks only the watched group of lanes. The gate judges
    /// the whole batch at once, so the routing loop can keep its counters in registers.
    class Batch
    {
    public:
        explicit Batch(RecentKeysCache & cache_) : cache(cache_), open(cache.gate.isOpen()) {}

        /// The caller passes the lane of `key`. A miss replaces the older key of a checked lane.
        ALWAYS_INLINE bool isRepeat(size_t lane, Key key)
        {
            if (!open && lane % watch_stride != cache.watched_group)
                return false;
            ++stats.lookups;
            Key * const keys = cache.lanes.data() + lane * ways;
            if (keys[0] == key || keys[1] == key)
            {
                ++stats.hits;
                return true;
            }
            keys[1] = keys[0];
            keys[0] = key;
            return false;
        }

        /// A cold or empty sample switches to a group that receives keys. Varying the position lets
        /// alternating keys supply both groups even when every chunk is the same size.
        void finish(std::span<const Key> keys)
        {
            if (open)
                cache.gate.addLookups(stats);
            else if (cache.gate.addWatched(stats, keys.size()))
            {
                const Key key = keys[cache.watch_offset % keys.size()];
                ++cache.watch_offset;
                cache.watched_group = laneOf(Hashes::hash(key)) % watch_stride;
            }
        }

    private:
        RecentKeysCache & cache;
        const bool open;
        RecentKeysCacheLookups stats;
    };

private:
    static constexpr size_t ways = 2;

    /// A closed cache checks one lane in this many, so it sees every copy of a watched key.
    static constexpr size_t watch_stride = 64;
    static_assert(num_lanes % watch_stride == 0);

    /// Gives every lane two keys of another lane, which no key of its own can match. The second key is found
    /// in steps of an odd constant with high bits set in every word. So a step changes the lane of a
    /// prehashed key too, whose hash is one of its words, whatever the order of the words.
    void fillWithKeysOfOtherLanes()
    {
        constexpr UInt64 step_word = 0x9E3779B97F4A7C15ULL;
        Key step = Key(step_word);
        if constexpr (sizeof(Key) > sizeof(UInt64))
            std::ranges::fill(step.items, step_word);

        const Key first{};
        const size_t first_lane = laneOf(Hashes::hash(first));
        Key second = first;
        do
            second += step;
        while (laneOf(Hashes::hash(second)) == first_lane);
        for (size_t lane = 0; lane < num_lanes; ++lane)
            for (size_t way = 0; way < ways; ++way)
                lanes[lane * ways + way] = lane == first_lane ? second : first;
    }

    RecentKeysCacheGate gate{num_lanes * ways};

    /// The two keys of every lane, the one that entered last first.
    std::array<Key, num_lanes * ways> lanes{};
    size_t watched_group = 0;
    size_t watch_offset = 0;
};

}
