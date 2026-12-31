#pragma once

#include <Interpreters/HashJoin/HashJoin.h>
#include <Common/CacheLine.h>
#include <Common/HashTable/BucketPartitionedTable.h>

#include <absl/functional/function_ref.h>

#include <algorithm>
#include <bit>
#include <mutex>
#include <span>
#include <thread>
#include <vector>

namespace DB
{

/// The slots that the build threads of a hash join insert through. Slot `s` holds bucket `b` of the
/// map when `b % size() == s`. Its lock guards those buckets, so
/// threads that insert into different slots do not wait for each other. With one slot, `HashJoinTable::insertTyped`
/// inserts without the lock, and `HashJoin::openRound` runs one worker. `StorageJoin` clones share
/// the slots of the join they read, but never insert.
class BuildSlots
{
public:
    explicit BuildSlots(size_t num_slots)
        : slots(num_slots)
    {
        /// `HashJoinTable::scatterBySlot` takes `bucket % num_slots` as `bucket & (num_slots - 1)`.
        chassert(std::has_single_bit(num_slots));
    }

    [[nodiscard]] size_t size() const { return slots.size(); }

    /// 256 cells, the initial size of a `TwoLevelHashTableGrower<>` bucket.
    static constexpr size_t min_keys_per_bucket = 128;

    /// Each slot applies the initial size and growth limit at its first insert. Call while no insert runs.
    void setRoundBucketSize(size_t initial_cells, size_t max_fill_percent, bool robin_hood, size_t max_cells)
    {
        round_cells = initial_cells;
        round_max_fill = max_fill_percent;
        round_robin_hood = robin_hood;
        for (auto & slot : slots)
        {
            slot.growth_stop = {.max_cells = max_cells};
            slot.needs_round_size = true;
        }
    }

    /// Use under the lock of `slot`.
    [[nodiscard]] const JoinGrowthStop & growthStop(size_t slot) const { return slots[slot].growth_stop; }

    /// Call under the slot lock. At the first insert of a round, sizes the buckets of `slot` and returns the bytes their
    /// buffers grew by. An unsized round reserves `min_keys_per_bucket` keys per bucket, or `max_cells / 2` if smaller,
    /// once over the lifetime of the slot.
    template <typename Map>
    size_t prepareSlot(Map & map, size_t slot)
    {
        size_t growth = 0;
        if constexpr (!is_partitioned_fixed_table<Map>)
        {
            if (!slots[slot].needs_round_size)
                return 0;
            auto & stop = slots[slot].growth_stop;
            for (size_t bucket = slot; bucket < Map::NUM_BUCKETS; bucket += slots.size())
            {
                auto & impl = map.impls[bucket];
                const size_t before = impl.getBufferSizeInBytes();
                if (round_cells)
                    impl.resizeWithMaxFill(round_cells, round_max_fill, round_robin_hood);
                else if (!impl.getGrower().growth_stop)
                    impl.reserve(stop.max_cells ? std::min(min_keys_per_bucket, stop.max_cells / 2) : min_keys_per_bucket);
                growth += impl.getBufferSizeInBytes() - before;
                impl.getGrower().growth_stop = &stop;
            }
            slots[slot].needs_round_size = false;
        }
        return growth;
    }

    /// Calls `insert_slot(slot)` under the lock of every slot that `per_slot` gives rows to, until it returns false. Slots are
    /// taken in whatever order they come free, and the span of each inserted slot is cleared. Returns false if `insert_slot` did.
    bool insert(std::span<std::span<const UInt32>> per_slot, absl::FunctionRef<bool(size_t)> insert_slot)
    {
        const size_t num_slots = slots.size();
        size_t slots_left = std::ranges::count_if(per_slot, [](auto rows) { return !rows.empty(); });

        /// Where to look for a slot to wait for. It differs between the threads, so that they do not queue
        /// for the same slot while the other slots become free.
        size_t wait_from = std::hash<std::thread::id>()(std::this_thread::get_id()) % num_slots;

        while (slots_left > 0)
        {
            bool made_progress = false;

            /// Take the slots that are free at the moment.
            for (size_t slot = 0; slot < num_slots; ++slot)
            {
                if (per_slot[slot].empty())
                    continue;

                std::unique_lock lock(slots[slot].mutex, std::try_to_lock);
                if (!lock.owns_lock())
                    continue;

                made_progress = true;
                if (!insert_slot(slot))
                    return false;
                per_slot[slot] = {};
                --slots_left;
                wait_from = (slot + 1) % num_slots;
            }

            if (made_progress)
                continue;

            /// Every slot that is left is taken by another thread, so wait for one of them on its mutex.
            /// Do not try again in a loop, not even with a yield in between: a thread that does it
            /// takes the CPU time from the threads that insert.
            size_t slot = wait_from;
            while (per_slot[slot].empty())
                slot = (slot + 1) % num_slots;

            std::lock_guard lock(slots[slot].mutex);
            if (!insert_slot(slot))
                return false;
            per_slot[slot] = {};
            --slots_left;
            wait_from = (slot + 1) % num_slots;
        }
        return true;
    }

private:
    struct alignas(CH_CACHE_LINE_SIZE) Slot
    {
        std::mutex mutex;
        /// The growers of the buckets of the slot point to it after `prepareSlot`.
        JoinGrowthStop growth_stop;
        bool needs_round_size = false;
    };

    std::vector<Slot> slots;

    size_t round_cells = 0;
    size_t round_max_fill = 0;
    bool round_robin_hood = false;
};

}
