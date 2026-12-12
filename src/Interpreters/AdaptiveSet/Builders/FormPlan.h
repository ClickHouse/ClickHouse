#pragma once

#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Utils/RouteBuckets.h>
#include <Interpreters/AdaptiveSet/Prefilter/HashFilter.h>
#include <Interpreters/AdaptiveSet/Prefilter/TagFilter.h>
#include <Common/HashTable/BitmapSet.h>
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
    /// Which structure holds the keys. `planForm` chooses it from the smallest and the largest fingerprint
    /// and the estimate of the distinct ones.
    enum class Kind
    {
        /// A partitioned hash table (`PartitionedHashSet`), which `narrow` and `layout` describe. It holds any
        /// fingerprints, so it takes every key that the bitmap does not:
        /// - one `String`, or keys with a `String` or of more than 32 bytes, whose fingerprints are hashes
        ///   that span all values;
        /// - fixed-size keys of more than 8 bytes, such as a `UUID` or a tuple of two `UInt64` (see
        ///   `tracks_bounds`);
        /// - sparse fixed-size keys of up to 8 bytes, with fewer than one key in 64 values of their range,
        ///   such as random identifiers or hash values: 10,000 keys between 1 and 1,000,000.
        Hash,

        /// A bit for every value from the smallest fingerprint to the largest (`BitmapSet`). It takes dense
        /// fixed-size keys of up to 8 bytes, with at least one key in 64 values of their range (see
        /// `bitmapPaysFor`), such as identifiers that a sequence assigned: 20,000 keys between 1 and
        /// 1,000,000. The bitmap then takes fewer bytes than the hash table, and a lookup tests one bit.
        Bitmap,
    };

    Kind kind = Kind::Hash;

    /// Whether the hash table takes cells of 4 bytes, which hold the distance of a fingerprint to the
    /// smallest one plus one, because 0 is an empty cell. Fingerprints of 8 bytes take them when the largest
    /// minus the smallest is below 2^32 - 1, such as `UInt64` identifiers from 10^12 to 10^12 + 10^9.
    bool narrow = false;

    /// The layout of the hash table.
    PartitionedHashSetLayout layout;

    /// The filter of hashes in front of the hash table, if any (see `HashFilter::choose`).
    HashFilter::Plan hash_filter;

    /// The most bytes that the build of the form takes.
    size_t build_bytes = 0;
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

/// Whether a bitmap of the values from `min_key` to `max_key` pays for about `distinct_keys` keys: the span
/// has at most 64 values for each key, so the bitmap takes at most 8 bytes per key, against at least 8 for
/// the 4-byte cells of a hash table that is at most half full.
template <typename Key>
bool bitmapPaysFor(Key min_key, Key max_key, size_t distinct_keys)
{
    return distinct_keys > 0 && UInt64(max_key - min_key) / 64 < distinct_keys;
}

/// Chooses the form of the keys that the streams buffered, from their statistics `stats`. The caller
/// guarantees that they buffer some.
template <typename Key, typename Hashes>
FormPlan planForm(const FingerprintStats<Key> & stats)
{
    FormPlan plan;
    if constexpr (tracks_bounds<Key, Hashes>)
    {
        /// Dense fingerprints take a bitmap, which wins over the hash table: a lookup tests one bit, and
        /// probes in key order read the bitmap in order.
        if (bitmapPaysFor(stats.min, stats.max, stats.estimated_distinct))
        {
            plan.kind = FormPlan::Kind::Bitmap;
            plan.build_bytes = BitmapSet<Key>::bytesFor(stats.min, stats.max);
            return plan;
        }
        plan.narrow = sizeof(Key) > sizeof(UInt32)
            && PartitionedHashSet<Key, UInt32, Hashes>::cellsHold(stats.min, stats.max);
    }
    withCell<Key, Hashes>(plan.narrow, [&]<typename Cell>()
    {
        using Table = PartitionedHashSet<Key, Cell, Hashes>;
        plan.layout = Table::chooseLayout(stats.estimated_distinct, route_bucket_bits);
        plan.build_bytes = Table::estimateBuildBytes(plan.layout);

        /// Keys with tags also take the filter of their tags and the notes of its fill (see
        /// `TagFilter::estimateBuildBytes`). When some keys have no tag, the table takes a filter of their
        /// hashes, which the threads fill with the buckets. Strings take both filters, because the short ones
        /// have no tag.
        if constexpr (Hashes::has_tags)
            plan.build_bytes += TagFilter::estimateBuildBytes(plan.layout.numCells(), stats.estimated_distinct);
        if constexpr (Hashes::has_untagged_keys)
        {
            plan.hash_filter = HashFilter::choose(stats.estimated_distinct, plan.layout.numCells(), plan.layout.bucket_bits);
            plan.build_bytes += plan.hash_filter.bytes();
        }
    });
    return plan;
}

}
