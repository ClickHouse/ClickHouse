#pragma once

#include <base/types.h>


/// How a hash table grower may use the Robin Hood mode, see `HashTableGrowerWithPrecalculationAndRobinHood`.
enum class RobinHoodMode : UInt8
{
    Never,
    OnMemoryPressure,
    /// Only while the keys of a large hash table are dense: close to their optimal cells, as consecutive integers are with CRC32.
    OnDenseKeys,
    /// `OnMemoryPressure` and `OnDenseKeys` together.
    OnMemoryPressureOrDenseKeys,
    Always,
};

constexpr bool switchesOnMemoryPressure(RobinHoodMode mode)
{
    return mode == RobinHoodMode::OnMemoryPressure || mode == RobinHoodMode::OnMemoryPressureOrDenseKeys;
}

constexpr bool switchesOnDenseKeys(RobinHoodMode mode)
{
    return mode == RobinHoodMode::OnDenseKeys || mode == RobinHoodMode::OnMemoryPressureOrDenseKeys;
}

/// Tells a grower that switches on memory pressure (see `switchesOnMemoryPressure`) whether the hash table should stay smaller.
struct HashTableGrowthBudget
{
    virtual ~HashTableGrowthBudget() = default;

    /// Whether to take the smaller table instead of adding `growth_cells` cells to a bucket that now has `bucket_cells`.
    /// A no counts the bucket as grown from its size.
    bool preferSmallerTable(size_t growth_cells, size_t bucket_cells)
    {
        if (preferSmallerTableUncounted(growth_cells, bucket_cells))
            return true;
        countGrowth(growth_cells, bucket_cells);
        return false;
    }

    /// The same without counting a no. A caller that then grows the bucket calls `countGrowth` with the same arguments.
    virtual bool preferSmallerTableUncounted(size_t growth_cells, size_t bucket_cells) = 0;

    /// Counts the bucket as grown from `bucket_cells` by `growth_cells`.
    virtual void countGrowth(size_t growth_cells, size_t bucket_cells) = 0;
};
