#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <Common/HashTable/Hash.h>
#include <Common/HyperLogLogCounter.h>
#include <Common/PODArray.h>

#include <algorithm>
#include <bit>
#include <limits>


namespace DB
{

/// Replays the keys that pass the streams' local filters in a scaled copy of the shared cache.
/// The same hash selects a key in every stream, so even one copy per stream can reveal a repeat.
/// Only the real cache discards keys. The replay compares hashes to estimate the savings.
template <typename Key, typename Cell, bool track_bounds>
class SharedKeyCachePolicy
{
public:
    static constexpr size_t bytes = 16 << 20;
    static constexpr size_t capacity = bytes / sizeof(Cell);
    static_assert(std::has_single_bit(capacity));

    /// Most cells stay empty so that a miss usually ends in a few probes.
    static constexpr size_t max_keys = capacity * 3 / 8;
    static constexpr size_t max_probes = 16;

    /// Each stream reports at least this many lookups per merge.
    static constexpr size_t min_batch = 16384;

    enum class Mode
    {
        None,
        All,
        Repeated,
        Bitmap,
    };

    struct Plan
    {
        Mode mode = Mode::None;
        UInt64 base = 0;
        size_t words = 0;
    };

    enum class Action
    {
        KeepSampling,
        StartNewWindow,
        ChangeTable,
    };

    struct Decision
    {
        Action action = Action::KeepSampling;
        Plan plan{};
    };

    /// Zero marks an empty tag in both the replay and the shared cache.
    static UInt8 tag(UInt64 hash) { return std::max<UInt8>(1, static_cast<UInt8>(hash)); }

private:
    static constexpr size_t sample_bits = 8;
    static constexpr size_t sample_rate = 1 << sample_bits;
    static constexpr size_t sample_capacity = capacity / sample_rate;
    static constexpr size_t window_lookups = 2 * capacity;

    struct Range
    {
        UInt64 low = std::numeric_limits<UInt64>::max();
        UInt64 high = 0;
    };

public:
    struct Sample
    {
        size_t count = 0;
        size_t rejections = 0;
        UInt32 generation = 0;
        Range range;
        PODArray<UInt64> hashes;

        void clear()
        {
            count = 0;
            rejections = 0;
            range = {};
            hashes.clear();
        }

        void startBatch(UInt32 current_generation)
        {
            if (generation != current_generation)
            {
                clear();
                generation = current_generation;
            }
        }

        ALWAYS_INLINE void add(UInt64 hash, Key key)
        {
            ++count;
            if (topHashBits(hash, sample_bits) == 0) [[unlikely]]
            {
                /// Limit each stream to the expected sample size of a full window. A single block can
                /// span the entire window before the stream reports its sample.
                if (hashes.size() < window_lookups / sample_rate)
                    hashes.push_back(hash);
                if constexpr (track_bounds)
                {
                    range.low = std::min<UInt64>(range.low, key);
                    range.high = std::max<UInt64>(range.high, key);
                }
            }
        }
    };

    void merge(Sample & part)
    {
        count += part.count;
        rejections += part.rejections;
        range.low = std::min(range.low, part.range.low);
        range.high = std::max(range.high, part.range.high);
        for (UInt64 hash : part.hashes)
            observe(hash);
        part.clear();
    }

    /// A running cache gets at least one batch per stream on average. A cycle of one million keys
    /// can contain long runs of misses even when most keys hit. Waiting that long to enable the
    /// cache would let the buffers grow with the stream count.
    [[nodiscard]] Decision decide(bool active, size_t streams) const
    {
        if (active && count < std::max(capacity, streams * min_batch))
            return {Action::KeepSampling};

        const Plan plan = choose();
        if (!active && plan.mode == Mode::None)
            return {count < window_lookups ? Action::KeepSampling : Action::StartNewWindow};

        if (active)
        {
            /// If the whole sample fits a fresh cache, the rejected keys must pay for one refill.
            /// Otherwise keep the current cache while it handles at least one key in four.
            const bool fits = plan.mode == Mode::Bitmap || plan.mode == Mode::All;
            const size_t threshold = fits ? estimator.size() * sample_rate : count * 3 / 4;
            if (rejections <= threshold)
                return {Action::StartNewWindow};
        }
        return {Action::ChangeTable, plan};
    }

    [[nodiscard]] size_t lookups() const { return count; }
    [[nodiscard]] size_t rejected() const { return rejections; }

private:
    [[nodiscard]] Plan choose() const
    {
        /// A hot sampled key can supply many copies before much input has arrived.
        if (count < capacity / 4 || sampled < sample_capacity / 4)
            return {};

        const size_t distinct = estimator.size();
        if constexpr (track_bounds)
        {
            /// A bit per value costs at most eight bytes per distinct key in this range. Leave
            /// space on either side because the sample can miss the endpoints.
            const UInt64 span = range.high - range.low;
            if (span < bytes * 8 && span / 64 < distinct * sample_rate && sampled >= 2 * distinct)
            {
                const size_t margin = std::min((bytes * 8 - span - 1) / 2, std::max<size_t>(64, span / 64));
                const UInt64 base = range.low - std::min<UInt64>(range.low, margin);
                return {Mode::Bitmap, base, (range.high - base + margin) / 64 + 1};
            }
        }

        /// Admit the first copy when the whole set fits. Otherwise the smaller table has to
        /// demonstrate that admitting only probable repeats can save half the appends.
        if (distinct <= max_keys / sample_rate && sampled >= 4 * distinct)
            return {Mode::All};
        if (hits * 2 >= sampled)
            return {Mode::Repeated};
        return {};
    }

    /// Uses the same share of keys and slots. The sample fixes the high bits of the hash to
    /// zero, so the next bits select a slot and `hash + 1` never equals the empty marker.
    void observe(UInt64 hash)
    {
        ++sampled;
        estimator.insert(hash);
        if (slots.empty())
        {
            slots.resize(sample_capacity);
            tags.resize(sample_capacity);
        }

        const size_t home = topHashBits(hash << sample_bits, std::countr_zero(sample_capacity));
        for (size_t i = 0; i < max_probes; ++i)
        {
            auto & slot = slots[(home + i) & (sample_capacity - 1)];
            if (!slot)
            {
                if (inserted == max_keys / sample_rate)
                    return;
                if (tags[home] != tag(hash))
                {
                    tags[home] = tag(hash);
                    return;
                }
                slot = hash + 1;
                ++inserted;
                return;
            }
            if (slot == hash + 1)
            {
                ++hits;
                return;
            }
        }
    }

    size_t count = 0;
    size_t rejections = 0;
    size_t sampled = 0;
    size_t hits = 0;
    size_t inserted = 0;
    Range range;
    HyperLogLogCounter<12, UInt64, TrivialHash, UInt64> estimator;
    PODArray<UInt64, 4096, Allocator<true>> slots;
    PODArray<UInt8, 4096, Allocator<true>> tags;
};

}
