#pragma once

#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>
#include <Interpreters/AdaptiveSet/Encoding/FingerprintHashes.h>
#include <Interpreters/AdaptiveSet/Prefilter/FilteredKeys.h>
#include <Common/HashTable/PartitionedHashSet.h>

#include <memory>
#include <span>
#include <variant>

namespace DB
{

template <typename Key, typename Cell, typename Hashes>
using PartitionedSetKeys = FilteredKeys<PartitionedHashSet<Key, Cell, Hashes>, Hashes>;

/// Each partition holds its own part of the table. A narrow cell holds the distance of a key
/// from the smallest key, so a table of 8-byte keys may use 4-byte cells.
/// The hash tables can use a filter of hashes to settle most misses before reading the table.
using KeysInMemory = std::variant<
    std::unique_ptr<PartitionedSetKeys<UInt32, UInt32, FixedSizeFingerprintHashes<UInt32>>>,
    std::unique_ptr<PartitionedSetKeys<UInt64, UInt32, FixedSizeFingerprintHashes<UInt64>>>,
    std::unique_ptr<PartitionedSetKeys<UInt64, UInt64, FixedSizeFingerprintHashes<UInt64>>>,
    std::unique_ptr<PartitionedSetKeys<UInt128, UInt128, FixedSizeFingerprintHashes<UInt128>>>,
    std::unique_ptr<PartitionedSetKeys<UInt256, UInt256, FixedSizeFingerprintHashes<UInt256>>>>;

using AdaptiveSetKeys = KeysInMemory;

/// The immutable keys of an adaptive build and the encoding used for both build and lookup.
class AdaptiveSet
{
public:
    AdaptiveSet(FingerprintEncoding encoding_, AdaptiveSetKeys keys_);
    ~AdaptiveSet();

    [[nodiscard]] size_t getTotalRowCount() const;

    /// Returns the bytes of memory that hold the fingerprints, which `max_bytes_in_set` limits. The
    /// filters in front of a table do not count, as the Bloom filters of a set on disk do not.
    [[nodiscard]] size_t getTotalByteCount() const;

    /// Sets `found[row]` to whether row `row` of `key_columns` is a key. The caller prepares the probed
    /// columns as for the table of the set: cast to the key types, without wrappers, and with
    /// `transform_null_in = 0` as the nested columns of `Nullable` ones. The caller settles the rows with a
    /// `NULL` key itself.
    void containsBatch(const ColumnRawPtrs & key_columns, std::span<UInt8> found) const;

    /// Appends one row per key to `key_columns`. If the builder saved the distinct fingerprints, decoding
    /// them directly avoids reading the keys back from the table. The caller guarantees that the keys are
    /// in memory.
    void decode(MutableColumns & key_columns, const IColumn * distinct_fingerprints) const;

private:
    const FingerprintEncoding encoding;
    const AdaptiveSetKeys keys;
};

}
