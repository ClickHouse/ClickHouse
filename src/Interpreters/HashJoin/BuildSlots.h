#pragma once

#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Common/CacheLine.h>
#include <Common/HashTable/BucketPartitionedTable.h>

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
    explicit BuildSlots(size_t num_slots)
        : slots(num_slots)
        , reserved(num_slots, 0)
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

    /// 256 cells, the initial size of a `TwoLevelHashTableGrower<>` bucket.
    static constexpr size_t min_keys_per_bucket = 128;

    /// Call under the lock of `slot`. At the first call for `slot`, reserves `min_keys_per_bucket` keys in each of its buckets.
    template <typename Map>
    void reserveOnFirstInsert(Map & map, size_t slot)
    {
        /// A `PartitionedFixedHashTable` has all its cells from the start.
        if constexpr (!is_partitioned_fixed_table<Map>)
        {
            if (reserved[slot])
                return;
            for (size_t bucket = slot; bucket < Map::NUM_BUCKETS; bucket += slots.size())
            {
                map.impls[bucket].reserve(min_keys_per_bucket);
                map.impls[bucket].getGrower().growth_stop = &slots[slot].growth_stop;
            }
            reserved[slot] = 1;
        }
    }

    /// The buckets of the next round get at least `cells` cells, in the Robin Hood mode if `robin_hood`. They grow only if
    /// `may_grow`, once filled above `max_fill_percent`. Each slot applies the size under its lock at its first insert of the
    /// round, see `applyRoundBucketSize`. Call while no insert runs.
    void setRoundBucketSize(size_t cells, size_t max_fill_percent, bool robin_hood, bool may_grow)
    {
        round_cells = cells;
        round_max_fill = max_fill_percent;
        round_robin_hood = robin_hood;
        for (auto & slot : slots)
        {
            slot.growth_stop = {.growth_disabled = !may_grow};
            slot.needs_round_size = true;
        }
    }

    /// The buckets of the next round grow as the keys come, up to `max_cells` cells if it is set, see `JoinGrowthStop`. Call
    /// while no insert runs.
    void allowGrowth(size_t max_cells, size_t max_fill_percent)
    {
        for (auto & slot : slots)
            slot.growth_stop = {.max_cells = max_cells, .max_fill_percent = max_fill_percent};
    }

    /// Use under the lock of `slot`.
    [[nodiscard]] const JoinGrowthStop & growthStop(size_t slot) const { return slots[slot].growth_stop; }

    /// Call under the lock of `slot`. Sizes the buckets of `slot` for the round if it did not yet.
    template <typename Map>
    void applyRoundBucketSize(Map & map, size_t slot)
    {
        if constexpr (!is_partitioned_fixed_table<Map>)
        {
            if (!slots[slot].needs_round_size)
                return;
            for (size_t bucket = slot; bucket < Map::NUM_BUCKETS; bucket += slots.size())
            {
                /// Here and not in `setRoundBucketSize`, so that the thread that inserts into the buckets also allocates and zeroes them.
                map.impls[bucket].resizeWithMaxFill(round_cells, round_max_fill, round_robin_hood);
                map.impls[bucket].getGrower().growth_stop = &slots[slot].growth_stop;
            }
            slots[slot].needs_round_size = false;
        }
    }

    /// Calls `insert_slot(slot)` under the lock of every slot that `per_slot` gives rows to, until it returns false. Slots are
    /// taken in whatever order they come free. Returns false if `insert_slot` did.
    bool insert(std::span<const ScatteredBlock::Selector> per_slot, absl::FunctionRef<bool(size_t)> insert_slot)
    {
        const size_t num_slots = slots.size();
        std::vector<char> pending(num_slots);
        for (size_t slot = 0; slot < num_slots; ++slot)
            pending[slot] = per_slot[slot].size() != 0;
        size_t slots_left = std::ranges::count(pending, 1);
        if (!slots_left)
            return true;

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
                if (!insert_slot(slot))
                    return false;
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
            if (!insert_slot(slot))
                return false;
            pending[slot] = 0;
            --slots_left;
            wait_from = (slot + 1) % num_slots;
        }
        return true;
    }

private:
    struct alignas(CH_CACHE_LINE_SIZE) Slot
    {
        std::mutex mutex;
        /// The growers of the buckets of the slot point to it once a round sized them or an insert reserved them.
        JoinGrowthStop growth_stop;
        /// Set by `setRoundBucketSize`, and cleared under `mutex` once `applyRoundBucketSize` sized the buckets of the slot.
        bool needs_round_size = false;
    };

    std::vector<Slot> slots;

    /// Per slot. A slot's flag is used only under its lock.
    std::vector<char> reserved;

    size_t round_cells = 0;
    size_t round_max_fill = 0;
    bool round_robin_hood = false;
};

}
