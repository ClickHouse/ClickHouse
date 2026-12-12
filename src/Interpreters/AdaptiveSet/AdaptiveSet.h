#pragma once

#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>
#include <Interpreters/AdaptiveSet/Encoding/FingerprintHashes.h>
#include <Interpreters/AdaptiveSet/Prefilter/FilteredKeys.h>
#include <Interpreters/DiskSet/DiskSet.h>
#include <Common/HashTable/BitmapSet.h>
#include <Common/HashTable/FixedHashSet.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/PartitionedHashSet.h>

#include <memory>
#include <span>
#include <variant>

namespace DB
{

class DiskSetBuilder;

/// The two forms of hash tables behind the filters of their keys (see `KeysInMemory`).
template <typename Key, typename Hashes>
using SmallSetKeys = FilteredKeys<HashSet<Key, typename Hashes::KeyHash>, Hashes>;
template <typename Key, typename Cell, typename Hashes>
using PartitionedSetKeys = FilteredKeys<PartitionedHashSet<Key, Cell, Hashes>, Hashes>;

/// The fingerprints of an adaptive set in memory (see `FingerprintEncoding`), in the form that the
/// builder chose (see `IAdaptiveSetBuilder`):
/// - `FixedHashSet`: keys of 1 or 2 bytes, a byte for every possible value;
/// - `BitmapSet`: a bit for every value between the bounds of dense fingerprints of 4 or 8 bytes;
/// - `SmallSetKeys`: a small set, in one `HashSet` that the hash of whole fingerprints places (see
///   `KeyHash`);
/// - `PartitionedSetKeys`: any other set, in a `PartitionedHashSet`, with cells of 4 bytes when they can hold
///   the distance from the smallest fingerprint.
/// The hash tables stand behind the filters of their keys (see `FilteredKeys`): the filter of the tags of
/// long strings and of rows that carry tags, and a filter of the hashes of the other keys, short strings
/// among them, when the build gives one. Every form has `key_type`, `containsBatch`, `size`,
/// `getBufferSizeInBytes`, `forEachValue` and `appendKeysTo`, as `HashSet` names them. `FilteredKeys` also
/// has `allocatedBytes`, which adds the bytes of its filters.
using KeysInMemory = std::variant<
    std::unique_ptr<FixedHashSet<UInt8>>,
    std::unique_ptr<FixedHashSet<UInt16>>,
    std::unique_ptr<BitmapSet<UInt32>>,
    std::unique_ptr<BitmapSet<UInt64>>,
    std::unique_ptr<SmallSetKeys<UInt32, FixedSizeFingerprintHashes<UInt32>>>,
    std::unique_ptr<SmallSetKeys<UInt64, FixedSizeFingerprintHashes<UInt64>>>,
    std::unique_ptr<SmallSetKeys<UInt128, FixedSizeFingerprintHashes<UInt128>>>,
    std::unique_ptr<SmallSetKeys<UInt256, FixedSizeFingerprintHashes<UInt256>>>,
    std::unique_ptr<SmallSetKeys<UInt128, PrehashedFingerprintHashes>>,
    std::unique_ptr<SmallSetKeys<UInt128, PrehashedStringFingerprintHashes>>,
    std::unique_ptr<SmallSetKeys<UInt128, PrehashedTaggedRowFingerprintHashes>>,
    std::unique_ptr<PartitionedSetKeys<UInt32, UInt32, FixedSizeFingerprintHashes<UInt32>>>,
    std::unique_ptr<PartitionedSetKeys<UInt64, UInt32, FixedSizeFingerprintHashes<UInt64>>>,
    std::unique_ptr<PartitionedSetKeys<UInt64, UInt64, FixedSizeFingerprintHashes<UInt64>>>,
    std::unique_ptr<PartitionedSetKeys<UInt128, UInt128, FixedSizeFingerprintHashes<UInt128>>>,
    std::unique_ptr<PartitionedSetKeys<UInt256, UInt256, FixedSizeFingerprintHashes<UInt256>>>,
    std::unique_ptr<PartitionedSetKeys<UInt128, UInt128, PrehashedFingerprintHashes>>,
    std::unique_ptr<PartitionedSetKeys<UInt128, UInt128, PrehashedStringFingerprintHashes>>,
    std::unique_ptr<PartitionedSetKeys<UInt128, UInt128, PrehashedTaggedRowFingerprintHashes>>>;

/// The fingerprints of an adaptive set on disk.
using KeysOnDisk = std::unique_ptr<DiskSet>;

/// Where the fingerprints of an adaptive set are: in memory, in one of the forms, or in a `DiskSet`.
using AdaptiveSetKeys = std::variant<KeysInMemory, KeysOnDisk>;

/// The keys of a `Set` that an adaptive build made (see `IAdaptiveSetBuilder`), which the set holds instead
/// of its table: their fingerprints, in memory (`KeysInMemory`) or in a `DiskSet`, and the encoding
/// that computed them, which computes those of probes too (see `FingerprintEncoding`). It is immutable, so
/// concurrent lookups need no synchronization.
class AdaptiveSet
{
public:
    AdaptiveSet(FingerprintEncoding encoding_, AdaptiveSetKeys keys_);
    ~AdaptiveSet();

    [[nodiscard]] bool isInMemory() const { return std::holds_alternative<KeysInMemory>(keys); }

    [[nodiscard]] size_t getTotalRowCount() const;

    /// Returns the bytes of memory or disk that hold the fingerprints, which `max_bytes_in_set` limits. The
    /// filters in front of a table do not count, as the Bloom filters of a set on disk do not.
    [[nodiscard]] size_t getTotalByteCount() const;

    /// Returns the bytes of memory that the set takes: its fingerprints and the filters in front of them. The
    /// caller guarantees that the set is in memory.
    [[nodiscard]] size_t allocatedBytes() const;

    /// Returns the width of a fingerprint in bytes.
    [[nodiscard]] size_t getKeyBytes() const { return encoding.getBytes(); }

    /// Whether the fingerprints are the keys themselves, packed, rather than hashes.
    [[nodiscard]] bool hasFixedSizeKeys() const { return encoding.hasFixedSizeKeys(); }

    /// Sets `found[row]` to whether row `row` of `key_columns` is a key. The caller prepares the probed
    /// columns as for the table of the set: cast to the key types, without wrappers, and with
    /// `transform_null_in = 0` as the nested columns of `Nullable` ones. The caller settles the rows with a
    /// NULL key itself.
    void containsBatch(const ColumnRawPtrs & key_columns, std::span<UInt8> found) const;

    /// Appends the keys to `key_columns`, one row per key. The caller guarantees that the keys are in memory
    /// and that their fingerprints decode (see `FingerprintEncoding::canDecode`).
    void decode(MutableColumns & key_columns) const;

    /// Writes the fingerprints to `builder` in columns of at most `max_rows` fingerprints and returns an
    /// `AdaptiveSet` of the same keys in the `DiskSet` that `builder` finishes. The caller guarantees that
    /// the keys are in memory and that `builder` takes keys of `getKeyBytes` bytes.
    [[nodiscard]] std::unique_ptr<AdaptiveSet> spill(DiskSetBuilder & builder, size_t max_rows) const;

private:
    using KeysOnDisk = std::unique_ptr<DiskSet>;

    /// Passes the fingerprints to `consume` as columns of at most `max_rows` rows, each fingerprint once. The
    /// caller guarantees that the keys are in memory.
    template <typename Consume>
    void readFingerprints(size_t max_rows, Consume && consume) const;

    const FingerprintEncoding encoding;
    const AdaptiveSetKeys keys;
};

}
