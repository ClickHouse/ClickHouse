#pragma once

#include <Interpreters/HashJoin/HashJoin.h>
#include <Common/CacheLine.h>
#include <Common/HashTable/BucketPartitionedTable.h>

#include <algorithm>
#include <bit>
#include <vector>

namespace DB
{

/// The slots that the build threads of a hash join insert through. Slot `s` holds bucket `b` of the
/// map when `b % size() == s`. One thread at a time inserts into a slot, so
/// threads that insert into different slots do not wait for each other. A table has one slot, or one per bucket.
/// With one slot, `HashJoinTable::insertTyped` inserts, and `HashJoin::openRound` runs one worker. With a slot per
/// bucket, `JoinPartitionedBuild` gives each bucket one writer at a time. `StorageJoin` clones share
/// the slots of the join they read, but never insert.
class BuildSlots
{
public:
    explicit BuildSlots(size_t num_slots)
        : slots(num_slots)
    {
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

    /// For the thread that inserts into `slot`.
    [[nodiscard]] const JoinGrowthStop & growthStop(size_t slot) const { return slots[slot].growth_stop; }

    /// For the thread that inserts into `slot`. At the first insert of a round, sizes the buckets of `slot` and returns the bytes their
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

private:
    struct alignas(CH_CACHE_LINE_SIZE) Slot
    {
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
