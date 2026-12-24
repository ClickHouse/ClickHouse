#pragma once

#include <optional>

#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <Interpreters/AggregationCellIndex.h>

namespace DB
{

struct AggregatedDataVariants;

/// Visits a bucket of a two-level table with the same `callback(key, mapped, hash)` as
/// `AggregationCellIndex::forEachCell`. A set passes a `VoidMapped` placeholder. The key can be a
/// temporary, but the string bytes it references stay valid until the table changes. A short string
/// can point into the integer that packs it, so only its own bytes may be read. A destination table
/// inserts these keys with `emplaceIteratedKey`.
template <typename Table, typename Callback>
void forEachBucketCell(Table & bucket, Callback && callback)
{
    using Traits = CellIndexTraits<Table>;
    Traits::forEachCellWithHash(bucket, [&](auto key_class, auto & cell, size_t hash)
    {
        callback(Traits::template iteratedKey<decltype(key_class)::value>(cell), cell.getMapped(), hash);
    });
}

/// A reference to a producer's separate NULL group. The merge clears the flag when it takes the
/// group. The state stays in its slot until the merge adopts it, merges it or destroys it.
struct AdaptiveNullKeySlot
{
    bool & present;
    AggregateDataPtr & state;
};

/// Returns the slot only if the table holds the NULL key outside its cells. A two-level table
/// keeps that slot in bucket 0. The references remain valid until the table is released.
std::optional<AdaptiveNullKeySlot> findAdaptiveNullKey(AggregatedDataVariants & table);

}
