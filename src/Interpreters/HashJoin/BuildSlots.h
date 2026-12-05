#pragma once

#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Common/CacheLine.h>
#include <Common/HashTable/BucketPartitionedTable.h>
#include <Common/VectorWithMemoryTracking.h>

#include <absl/functional/function_ref.h>

#include <algorithm>
#include <mutex>
#include <span>
#include <thread>
#include <vector>

namespace DB
{

/// The slots that the build threads of a hash join insert through. Slot `s` holds bucket `b` of the
/// map when `b % size() == s`. Its lock guards those buckets, so
/// threads that insert into different slots do not wait for each other. `StorageJoin` clones share
/// the slots of the join they read, but never insert.
class BuildSlots
{
public:
    /// 256 cells, the initial size of a `TwoLevelHashTableGrower<>` bucket.
    static constexpr size_t min_keys_per_bucket = 128;
    /// In a round of a two-phase build an insert grows a bucket only once it is filled above this, see
    /// `HashJoinTable::roundMaxFillPercent`.
    static constexpr size_t round_max_fill_percent = 75;

    explicit BuildSlots(size_t num_slots)
        : slots(num_slots)
        , reserved(num_slots, 0)
        , sized_round(num_slots, 0)
    {
    }

    [[nodiscard]] size_t size() const { return slots.size(); }

    /// The bytes of the buckets of `map` in `slot`. Only this slot's buffers: the others are
    /// growing under their own locks.
    template <typename Map>
    [[nodiscard]] size_t slotBytes(const Map & map, size_t slot) const
    {
        size_t res = 0;
        /// A `PartitionedFixedHashTable` has one buffer, allocated when the table is created. Slot 0 counts it.
        if constexpr (is_partitioned_fixed_table<Map>)
            res += slot == 0 ? map.getBufferSizeInBytes() : 0;
        else
            for (size_t bucket = slot; bucket < Map::NUM_BUCKETS; bucket += slots.size())
                res += map.impls[bucket].getBufferSizeInBytes();
        return res;
    }

    /// The cells of the buffers of `map`. Reads the buckets of each slot under its lock, so inserts may run meanwhile.
    template <typename Map>
    [[nodiscard]] size_t bufferSizeInCells(const Map & map) const
    {
        if constexpr (is_partitioned_fixed_table<Map>)
            return map.getBufferSizeInCells();
        else
        {
            size_t res = 0;
            for (size_t slot = 0; slot < slots.size(); ++slot)
            {
                std::lock_guard lock(slots[slot].mutex);
                for (size_t bucket = slot; bucket < Map::NUM_BUCKETS; bucket += slots.size())
                    res += map.impls[bucket].getBufferSizeInCells();
            }
            return res;
        }
    }

    /// Reserving every bucket up front would be serial work before the build. So each slot reserves its
    /// share of `reserve_keys_` keys at its first insert, under its own lock.
    void setReserve(size_t reserve_keys_) { reserve_keys = reserve_keys_; }

    /// Call under the lock of `slot`. On the first insert of `slot` into `map`, reserves the
    /// slot's share of `reserve_keys` over the slot's buckets, and at least `min_keys_per_bucket` keys in each.
    /// Returns the share of `reserve_keys`. The caller uses it only for `HashJoinPreallocatedElementsInHashTables`.
    template <typename Map>
    size_t reserveOnFirstInsert(Map & map, size_t slot)
    {
        /// A `PartitionedFixedHashTable` has all its cells from the start.
        if constexpr (is_partitioned_fixed_table<Map>)
            return 0;
        else
        {
            if (reserved[slot])
                return 0;
            const size_t keys_per_bucket = std::max<size_t>(reserve_keys / Map::NUM_BUCKETS, min_keys_per_bucket);
            for (size_t bucket = slot; bucket < Map::NUM_BUCKETS; bucket += slots.size())
                map.impls[bucket].reserve(keys_per_bucket);
            reserved[slot] = 1;
            return reserve_keys / slots.size() + (slot < reserve_keys % slots.size());
        }
    }

    /// The buckets of the next round of a two-phase build get at least `cells` cells, in the Robin Hood mode if `robin_hood`, and
    /// grow only once filled above `max_fill_percent`, or never unless `may_grow`. Each slot applies the size under its lock at
    /// its first insert of the round, so that the thread that inserts into the buckets also allocates and zeroes them. Call
    /// while no insert runs.
    void setRoundSize(size_t cells, size_t max_fill_percent, bool robin_hood, bool may_grow)
    {
        round_cells = cells;
        round_max_fill = max_fill_percent;
        round_robin_hood = robin_hood;
        ++round;
        for (auto & slot : slots)
            slot.growth_stop.refuse = !may_grow;
    }

    /// The buckets of the next round grow as the keys come. Call while no insert runs.
    void allowGrowth()
    {
        for (auto & slot : slots)
            slot.growth_stop.refuse = false;
    }

    /// Use under the lock of `slot`.
    JoinGrowthStop & growthStop(size_t slot) { return slots[slot].growth_stop; }

    /// Call under the lock of `slot`. Sizes the buckets of `slot` for the round if it did not yet.
    template <typename Map>
    void sizeForRound(Map & map, size_t slot)
    {
        if constexpr (!is_partitioned_fixed_table<Map>)
        {
            if (sized_round[slot] == round)
                return;
            for (size_t bucket = slot; bucket < Map::NUM_BUCKETS; bucket += slots.size())
            {
                map.impls[bucket].resizeWithMaxFill(round_cells, round_max_fill, round_robin_hood);
                map.impls[bucket].getGrower().growth_stop = &slots[slot].growth_stop;
            }
            sized_round[slot] = round;
        }
    }

    /// Call under the lock of `slot`. The highest fill of the buckets of `slot`, in percent. A `PartitionedFixedHashTable` has
    /// all its cells, so it reports 0.
    template <typename Map>
    [[nodiscard]] size_t maxFillPercent(const Map & map, size_t slot) const
    {
        size_t res = 0;
        if constexpr (!is_partitioned_fixed_table<Map>)
            for (size_t bucket = slot; bucket < Map::NUM_BUCKETS; bucket += slots.size())
                res = std::max(res, map.impls[bucket].size() * 100 / map.impls[bucket].getBufferSizeInCells());
        return res;
    }

    /// Calls `f(slot)` under the lock of every slot that `per_slot` gives rows to. Slots are taken in whatever order they come
    /// free. Inserts call it, and so do lookups that may run while other threads insert.
    void forEachLocked(std::span<const ScatteredBlock::Selector> per_slot, absl::FunctionRef<void(size_t)> f) const
    {
        const size_t num_slots = slots.size();
        std::vector<char> pending(num_slots);
        for (size_t slot = 0; slot < num_slots; ++slot)
            pending[slot] = per_slot[slot].size() != 0;
        size_t slots_left = std::ranges::count(pending, 1);
        if (!slots_left)
            return;

        /// Where to look for a slot to wait for. It differs between the threads, so that they do not queue
        /// for the same slot while the other slots become free.
        size_t wait_from = std::hash<std::thread::id>()(std::this_thread::get_id()) % num_slots;

        while (slots_left > 0)
        {
            bool made_progress = false;

            /// Take the slots that are free at the moment.
            for (size_t slot = 0; slot < num_slots; ++slot)
            {
                if (!pending[slot])
                    continue;

                std::unique_lock lock(slots[slot].mutex, std::try_to_lock);
                if (!lock.owns_lock())
                    continue;

                made_progress = true;
                f(slot);
                pending[slot] = 0;
                --slots_left;
                wait_from = (slot + 1) % num_slots;
            }

            if (made_progress)
                continue;

            /// Every slot that is left is taken by another thread, so wait for one of them on its mutex.
            /// Do not try again in a loop, not even with a yield in between: a thread that does it
            /// takes the CPU time from the threads that insert.
            size_t slot = wait_from;
            while (!pending[slot])
                slot = (slot + 1) % num_slots;

            std::lock_guard lock(slots[slot].mutex);
            f(slot);
            pending[slot] = 0;
            --slots_left;
            wait_from = (slot + 1) % num_slots;
        }
    }

private:
    struct alignas(CH_CACHE_LINE_SIZE) Slot
    {
        mutable std::mutex mutex;
        /// The growers of the buckets of the slot point to it once a round sized them.
        JoinGrowthStop growth_stop;
    };

    std::vector<Slot> slots;

    size_t reserve_keys = 0;
    /// Per slot. A slot's flag is used only under its lock.
    std::vector<char> reserved;

    size_t round_cells = 0;
    size_t round_max_fill = 0;
    bool round_robin_hood = false;
    size_t round = 0;
    /// Per slot, the last round that sized its buckets. Used only under the slot's lock.
    VectorWithMemoryTracking<size_t> sized_round;
};

}
