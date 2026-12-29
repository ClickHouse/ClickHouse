#include <Interpreters/HashJoin/JoinGrowthBudget.h>
#include <Interpreters/HashJoin/HashJoin.h>

#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>

#include <algorithm>
#include <bit>

namespace ProfileEvents
{
    extern const Event JoinRobinHoodSwitchesOnMemoryPressure;
}

namespace DB
{

bool JoinGrowthBudget::Table::preferSmallerTable(size_t growth_cells, size_t bucket_cells)
{
    std::lock_guard lock(join.mutex);
    const size_t next = bucket_cells + growth_cells;
    if (!join.latched && (!join.max_cells || next <= join.max_cells))
    {
        /// Count a table of an `OR` only once it reaches this size. Sizes are powers of two,
        /// so the size itself is the bit in the set of sizes this table has visited.
        auto arrive = [&](size_t cells) -> size_t &
        {
            auto & count = join.pending_buckets[static_cast<size_t>(std::countr_zero(cells))];
            if (!(sizes & cells))
            {
                sizes |= cells;
                count += NUM_HASH_TABLE_BUCKETS;
            }
            return count;
        };

        auto & pending = arrive(bucket_cells);
        const size_t step = join.cell_size * growth_cells * std::max<size_t>(1, pending);
        const size_t peak = step + join.cell_size * bucket_cells * join.workers + join.other_workers_scratch;
        const bool below_threshold = !join.max_join_bytes || join.join_bytes.load(std::memory_order_relaxed) + join.grown_bytes + step < join.max_join_bytes;
        if (const auto available = getAvailableMemoryForSpilling(); below_threshold && (!available || *available > peak))
        {
            join.grown_bytes += join.cell_size * growth_cells;
            if (pending)
                --pending;
            arrive(next);
            return false;
        }
    }
    join.latched = true;
    ProfileEvents::increment(ProfileEvents::JoinRobinHoodSwitchesOnMemoryPressure);
    return true;
}

}
