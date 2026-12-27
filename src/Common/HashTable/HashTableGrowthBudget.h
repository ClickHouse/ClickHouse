#pragma once

#include <base/types.h>


/// How a hash table grower may use the Robin Hood mode, see `HashTableGrowerWithPrecalculationAndRobinHood`.
enum class RobinHoodMode : UInt8
{
    Never,
    OnMemoryPressure,
    Always,
};

/// Tells a grower in the mode `RobinHoodMode::OnMemoryPressure` whether the hash table should stay smaller.
struct HashTableGrowthBudget
{
    virtual ~HashTableGrowthBudget() = default;

    /// Whether to take the smaller table instead of adding `growth_cells` cells to a bucket that now has `bucket_cells`.
    virtual bool preferSmallerTable(size_t growth_cells, size_t bucket_cells) = 0;
};
