#pragma once

#include <Interpreters/AdaptiveSet/Prefilter/RecentKeysCacheGate.h>
#include <base/defines.h>
#include <base/types.h>
#include <Common/HashTable/Hash.h>

#include <algorithm>
#include <array>


namespace DB
{

/// The keys that a stream of an `AdaptiveSetBuilder` routed last, so that the stream skips a key that it
/// routed a moment ago (see `RepeatFilter`). The keys fall into `num_lanes` lanes by the top bits of
/// `Hashes::regionHash`, and each lane holds the last two keys that entered it. A key equal to one of them is
/// a repeat. Otherwise the key enters its lane and pushes the older key out. For example, keys of one lane
/// that alternate as `a b a b` are repeats from the third key on.
///
/// The cache finds a key only when it repeats within about a thousand other keys, so the keys look it up only
/// while its gate finds that this pays (see `RecentKeysCacheGate`).
template <typename Key, typename Hashes>
class RecentKeysCache
{
public:
    /// 4,096 lanes of two keys take 64 KiB of `UInt64` keys. More lanes catch repeats farther apart, and the
    /// gate keeps the cache closed while it finds few keys, so a larger cache costs distinct keys nothing.
    static constexpr size_t lane_bits = 12;
    static constexpr size_t num_lanes = 1ULL << lane_bits;

    RecentKeysCache() { fillWithKeysOfOtherLanes(); }

    /// The lane of a key whose `Hashes::regionHash` is `hash`.
    static size_t laneOf(UInt64 hash) { return topHashBits(hash, lane_bits); }

    /// Whether `key`, whose lane is `lane`, is one of the two keys of its lane. Otherwise `key` enters the
    /// lane in place of its older key.
    ALWAYS_INLINE bool isRepeat(size_t lane, Key key)
    {
        Key * const keys = lanes.data() + lane * ways;
        if (keys[0] == key || keys[1] == key)
            return true;
        keys[1] = keys[0];
        keys[0] = key;
        return false;
    }

    /// Whether the keys look the cache up.
    RecentKeysCacheGate gate{num_lanes * ways};

private:
    static constexpr size_t ways = 2;

    /// Gives every lane two keys of another lane, which no key of its own can match. The second key is found
    /// in steps of an odd constant with high bits set in every word. So a step changes the lane of a
    /// prehashed key too, whose region hash is one of its words, whatever the order of the words.
    void fillWithKeysOfOtherLanes()
    {
        constexpr UInt64 step_word = 0x9E3779B97F4A7C15ULL;
        Key step = Key(step_word);
        if constexpr (sizeof(Key) > sizeof(UInt64))
            std::ranges::fill(step.items, step_word);

        const Key first{};
        const size_t first_lane = laneOf(Hashes::regionHash(first));
        Key second = first;
        do
            second += step;
        while (laneOf(Hashes::regionHash(second)) == first_lane);
        for (size_t lane = 0; lane < num_lanes; ++lane)
            for (size_t way = 0; way < ways; ++way)
                lanes[lane * ways + way] = lane == first_lane ? second : first;
    }

    /// The two keys of every lane, the one that entered last first.
    std::array<Key, num_lanes * ways> lanes{};
};

}
