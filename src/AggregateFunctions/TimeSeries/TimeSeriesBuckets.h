#pragma once

#include <algorithm>
#include <bit>
#include <cstddef>
#include <limits>
#include <memory>
#include <utility>

#include <base/defines.h>
#include <base/types.h>

#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashMap.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

/// Grower for the bucket maps. The stock `HashTableGrower` quadruples the buffer below `max_size_degree`,
/// which leaves the table at a load factor as low as ~0.125; with the whole `Bucket` stored in every cell that
/// wastes a lot of memory across many aggregation states. This one doubles the buffer and fills it up to 3/4:
/// bucket keys are mostly consecutive, and `TrivialHash` puts a run of them in consecutive cells without collisions.
struct TimeSeriesBucketsHashTableGrower : public HashTableGrower<4>
{
    [[nodiscard]] size_t maxFill() const { return bufSize() / 4 * 3; }
    [[nodiscard]] bool overflow(size_t elems) const { return elems > maxFill(); }

    void increaseSize()
    {
        ++size_degree;
    }

    /// `reserve` sizes the buffer here, so it follows the same 3/4 limit.
    void set(size_t num_elems)
    {
        size_degree = 4;
        while (overflow(num_elems))
            ++size_degree;
    }
};

/// The bucket map of the `timeSeries*ToGrid` aggregation states: maps a bucket index in `[0, bucket_count)` to
/// the bucket's aggregate data. Also used by the `timeseries_to_grid_range_scan_vs_std_sort` example, which
/// tunes `BUCKET_DENSITY_TO_ENABLE_RANGE_SCAN` for this exact container.
template <typename Bucket>
using TimeSeriesBucketsMap = HashMap<UInt64, Bucket, TrivialHash, TimeSeriesBucketsHashTableGrower>;

/// The buckets of one `timeSeries*ToGrid` state. They are kept in a plain array over the indices they span while they
/// fill at least half of it and it takes no more memory than a `TimeSeriesBucketsMap`, and in such a map otherwise.
template <typename Bucket>
class TimeSeriesBuckets
{
public:
    [[nodiscard]] size_t size() const { return map ? map->size() : count; }

    /// Returns the bucket with this index (less than `limit`), adding an empty one if it is missing.
    /// With `may_move_to_array = false` buckets in the map stay there, as merges in any order would move them back and forth.
    ALWAYS_INLINE Bucket & get(size_t index, size_t limit, bool may_move_to_array = true)
    {
        /// Consecutive samples of a series mostly fall into one bucket, which then takes no lookup, also when
        /// the rows of several series alternate and each sample of a state is added on its own.
        if (index == last_index)
            return *last_bucket;
        Bucket & bucket = getUncached(index, limit, may_move_to_array);
        /// Only a lookup of another index moves the buckets, and it replaces the cached one.
        last_index = index;
        last_bucket = &bucket;
        return bucket;
    }

    [[nodiscard]] const Bucket * find(size_t index) const
    {
        if (map)
        {
            const auto * cell = map->find(index);
            return cell ? &cell->getMapped() : nullptr;
        }
        if (index < first || index - first >= slots.size() || !present[index - first])
            return nullptr;
        return &slots[index - first];
    }

    /// Whether looking up a missing index is cheap: always in the array, and in the map only with a cell per index.
    [[nodiscard]] bool hasCellPerIndex(size_t limit) const { return !map || map->getBufferSizeInBytes() / sizeof(typename Map::cell_type) >= limit; }

    /// Calls `f(index, bucket)` for each bucket, in index order when they are in the array.
    template <typename F>
    void forEach(F && f) const
    {
        if (map)
        {
            for (const auto & cell : *map)
                f(cell.getKey(), cell.getMapped());
            return;
        }
        for (size_t slot = 0; slot < slots.size(); ++slot)
            if (present[slot])
                f(first + slot, slots[slot]);
    }

private:
    using Map = TimeSeriesBucketsMap<Bucket>;

    ALWAYS_INLINE Bucket & getUncached(size_t index, size_t limit, bool may_move_to_array)
    {
        /// An index inside the array, or ahead of it within the reserved capacity, takes no call.
        if (!map && index >= first)
        {
            const size_t slot = index - first;
            if (slot < slots.size())
                return addToArray(slot);
            if (slot < slots.capacity() && slot < 2 * (count + 1) && slot + 1 <= maxSlotsInMapMemory(count + 1))
            {
                present.resize(slot + 1);
                slots.resize(slot + 1);
                return addToArray(slot);
            }
        }
        return getSlow(index, limit, may_move_to_array);
    }

    ALWAYS_INLINE Bucket & addToArray(size_t slot)
    {
        if (!present[slot])
        {
            present[slot] = 1;
            ++count;
        }
        return slots[slot];
    }

    NO_INLINE Bucket & getSlow(size_t index, size_t limit, bool may_move_to_array)
    {
        const bool below_array = !map && index < first;
        if (!map && !(index >= first && index - first < slots.size()))
            growArray(index, limit);

        if (map)
        {
            const size_t old_size = map->size();
            Bucket & bucket = (*map)[index];
            /// Checked at powers of two and right after an index below the array, so moving stays cheap.
            if (!may_move_to_array || map->size() == old_size || !(below_array || std::has_single_bit(map->size())) || !moveToArrayIfDense())
                return bucket;
        }
        return addToArray(index - first);
    }

    /// Extends the array up to `index`, or moves the buckets to the map if `index` is below the array,
    /// or the array would be less than half full or take more memory than the map.
    void growArray(size_t index, size_t limit)
    {
        if (slots.empty())
            first = index;
        if (index < first || index - first >= 2 * (count + 1))
        {
            /// An index below the array means descending samples, which would move the buckets back and forth.
            moves_below += index < first;
            moveToMap();
            return;
        }
        const size_t new_size = index - first + 1;
        if (new_size > slots.capacity())
        {
            /// Doubles the capacity, but never past the last possible index or the memory of the map.
            const size_t new_capacity = std::min({std::max(new_size, 2 * slots.capacity()), limit - first, maxSlotsInMapMemory(count + 1)});
            if (new_capacity < new_size)
            {
                moveToMap();
                return;
            }
            present.reserve(new_capacity);
            slots.reserve(new_capacity);
        }
        present.resize(new_size);
        slots.resize(new_size);
    }

    /// The number of array slots that take no more memory than the map with this many buckets.
    static size_t maxSlotsInMapMemory(size_t num_buckets)
    {
        TimeSeriesBucketsHashTableGrower grower;
        grower.set(num_buckets);
        return grower.bufSize() * sizeof(typename Map::cell_type) / (sizeof(Bucket) + sizeof(UInt8));
    }

    void moveToMap()
    {
        /// Reserved, so that moving the buckets does not allocate.
        auto new_map = std::make_unique<Map>(count);
        for (size_t slot = 0; slot < slots.size(); ++slot)
            if (present[slot])
                (*new_map)[first + slot] = std::move(slots[slot]);
        map = std::move(new_map);
        VectorWithMemoryTracking<Bucket>().swap(slots);
        VectorWithMemoryTracking<UInt8>().swap(present);
        count = 0;
    }

    /// Moves the buckets to an array over the indices they span if they fill at least half of it
    /// and it takes no more memory than the map.
    bool moveToArrayIfDense()
    {
        if (moves_below >= 2)
            return false;

        size_t min_index = std::numeric_limits<size_t>::max();
        size_t max_index = 0;
        for (const auto & cell : *map)
        {
            min_index = std::min<size_t>(min_index, cell.getKey());
            max_index = std::max<size_t>(max_index, cell.getKey());
        }
        if (max_index - min_index >= 2 * map->size()
            || (max_index - min_index + 1) * (sizeof(Bucket) + sizeof(UInt8)) > map->getBufferSizeInBytes())
            return false;

        VectorWithMemoryTracking<UInt8> new_present(max_index - min_index + 1);
        VectorWithMemoryTracking<Bucket> new_slots(max_index - min_index + 1);
        for (auto & cell : *map)
        {
            new_present[cell.getKey() - min_index] = 1;
            new_slots[cell.getKey() - min_index] = std::move(cell.getMapped());
        }
        present.swap(new_present);
        slots.swap(new_slots);
        first = min_index;
        count = map->size();
        map.reset();
        return true;
    }

    std::unique_ptr<Map> map;                 /// Holds the buckets while they are sparse.
    VectorWithMemoryTracking<Bucket> slots;   /// Otherwise slot `i` holds the bucket with index `first + i`.
    VectorWithMemoryTracking<UInt8> present;  /// Whether slot `i` was added, as the map keeps added empty buckets.
    size_t first = 0;
    size_t count = 0;                         /// The number of added slots.
    UInt8 moves_below = 0;                    /// How many times an index below the array moved the buckets to the map.

    /// The bucket `get` returned last.
    size_t last_index = std::numeric_limits<size_t>::max();
    Bucket * last_bucket = nullptr;
};

}
