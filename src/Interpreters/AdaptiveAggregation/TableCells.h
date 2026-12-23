#pragma once

#include <optional>

#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AggregatedDataVariants.h>
#include <Interpreters/AggregationCellIndex.h>
#include <Interpreters/Aggregator.h>

/// The access to the groups of a producer's table for its merge and for its write to disk: the walks over its
/// cells, and the NULL key that the table keeps outside them. The table is two-level, or single-level with an
/// index of its cells by the partitions of the session's layout (see `AggregatedDataVariants::indexCells`), which
/// maps a bucket to its partitions. So a table of either level gives the cells of one bucket.
///
/// A walk hands out a key as the table stores it. The key goes into another table with `emplaceIteratedKey`. The
/// view of a short string can lie in the integer that packs it, so only its own bytes may be read. The keys and
/// the mapped values stay valid until the table changes.

namespace DB
{

/// Visits the cells of `bucket` of a producer's table, where `Method` is the two-level method. Calls
/// `callback(key, mapped, hash)` with the same keys and mapped values for both levels of the table.
/// The index and the direct walk use the same `CellIndexTraits`, so both visit string submaps in the
/// same order and pass a `VoidMapped` placeholder for a set method.
template <typename Method, typename Callback>
void forEachCellOfBucket(AggregatedDataVariants & table, const AdaptivePartitionLayout & layout, size_t bucket, Callback && callback)
{
    if (!table.isTwoLevel())
    {
        table.cellIndex().forEachCell<AdaptiveBucketTable<Method>>(
            layout.firstPartition(bucket), layout.firstPartition(bucket + 1), callback);
        return;
    }

    using Traits = CellIndexTraits<AdaptiveBucketTable<Method>>;
    auto & bucket_table = getDataVariant<Method>(table).data.impls[bucket];
    Traits::forEachCellWithHash(bucket_table, [&](auto key_class, auto & cell, size_t hash)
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
