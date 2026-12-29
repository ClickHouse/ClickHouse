#pragma once

#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Utils/RouteBuckets.h>
#include <Interpreters/AdaptiveSet/Prefilter/HashFilter.h>
#include <Common/HashTable/PartitionedHashSet.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

/// What the streams know about the fingerprints that they buffered, before a form holds them: every
/// fingerprint lies between `min` and `max`, and about `estimated_distinct` are distinct.
template <typename Key>
struct FingerprintStats
{
    Key min{};
    Key max{};
    size_t estimated_distinct = 0;
};

/// The fingerprints that the streams buffered, and their statistics for the choice of the form.
template <typename Key, typename Hashes>
struct BufferedFingerprintsWithStats
{
    /// The buffers of the streams, which hold `count` fingerprints in `bytes` bytes.
    VectorWithMemoryTracking<BufferedKeys<Key, Hashes> *> streams;
    size_t count = 0;
    size_t bytes = 0;

    /// The fingerprints that came into the streams, before they dropped repeats; `count` is what they
    /// buffered.
    size_t input_count = 0;

    /// Their bounds and the estimate of the distinct ones, which is at most `count`.
    FingerprintStats<Key> stats;
};

/// The form of the keys that the streams buffered, as `planForm` chooses it.
struct FormPlan
{
    /// Whether the hash table takes cells of 4 bytes, which hold the distance of a fingerprint to the
    /// smallest one plus one, because 0 is an empty cell. Fingerprints of 8 bytes take them when the largest
    /// minus the smallest is below 2^32 - 1, such as `UInt64` identifiers from 10^12 to 10^12 + 10^9.
    bool narrow = false;

    /// The layout of the hash table.
    PartitionedHashSetLayout layout;

    /// The filter of hashes in front of the hash table, if any (see `HashFilter::choose`).
    HashFilter::Plan hash_filter;
};

/// Calls `function.template operator()<Cell>()` with the type of the cells of the hash table.
template <typename Key, typename Hashes, typename F>
void withCell(bool narrow, F && function)
{
    if constexpr (tracks_bounds<Key, Hashes>)
    {
        if (narrow)
        {
            function.template operator()<UInt32>();
            return;
        }
    }
    function.template operator()<Key>();
}

/// Chooses the form of the keys that the streams buffered, from their statistics `stats`. The caller
/// guarantees that they buffer some.
template <typename Key, typename Hashes>
FormPlan planForm(const FingerprintStats<Key> & stats)
{
    FormPlan plan;
    if constexpr (tracks_bounds<Key, Hashes>)
    {
        plan.narrow = sizeof(Key) > sizeof(UInt32)
            && PartitionedHashSet<Key, UInt32, Hashes>::cellsHold(stats.min, stats.max);
    }
    withCell<Key, Hashes>(plan.narrow, [&]<typename Cell>()
    {
        using Table = PartitionedHashSet<Key, Cell, Hashes>;
        plan.layout = Table::chooseLayout(stats.estimated_distinct, route_bucket_bits);
        plan.hash_filter = HashFilter::choose(stats.estimated_distinct, plan.layout.numCells(), plan.layout.bucket_bits);
    });
    return plan;
}

}
