#pragma once

#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>
#include <Interpreters/AdaptiveSet/Encoding/FingerprintHashes.h>
#include <Interpreters/AdaptiveSet/Prefilter/TaggedStrings.h>
#include <Interpreters/DiskSet/DiskSet.h>
#include <Common/HashTable/BitmapSet.h>
#include <Common/HashTable/FixedHashSet.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/RegionHashSet.h>

#include <memory>
#include <span>
#include <variant>

namespace DB
{

class DiskSetBuilder;

/// The fingerprints of an adaptive set in memory, in the form that the builder chose (see
/// `IAdaptiveSetBuilder`):
/// - `FixedHashSet<UInt8>`: keys of 1 byte, a byte for every possible value;
/// - `BitmapSet`: a bit for every possible value of keys of 2 bytes, or for every value between the bounds of
///   dense fingerprints of 4 or 8 bytes;
/// - `HashSet`: a small set, in one table that the hash of whole fingerprints places (see `KeyHash`);
/// - `RegionHashSet`: any other set, in a table of regions, with cells of 4 bytes when they can hold the
///   distance from the smallest fingerprint.
/// The tables of strings keep the filter of their tags next to them (see `TaggedStrings`). Every form has
/// `key_type`, `containsBatch`, `size`, `getBufferSizeInBytes` and `forEachValue`, as `HashSet` names them.
using KeysInMemory = std::variant<
    std::unique_ptr<FixedHashSet<UInt8>>,
    std::unique_ptr<BitmapSet<UInt16>>,
    std::unique_ptr<BitmapSet<UInt32>>,
    std::unique_ptr<BitmapSet<UInt64>>,
    std::unique_ptr<HashSet<UInt32, FixedSizeFingerprintHashes<UInt32>::KeyHash>>,
    std::unique_ptr<HashSet<UInt64, FixedSizeFingerprintHashes<UInt64>::KeyHash>>,
    std::unique_ptr<HashSet<UInt128, FixedSizeFingerprintHashes<UInt128>::KeyHash>>,
    std::unique_ptr<HashSet<UInt256, FixedSizeFingerprintHashes<UInt256>::KeyHash>>,
    std::unique_ptr<HashSet<UInt128, PrehashedFingerprintHashes::KeyHash>>,
    std::unique_ptr<TaggedStrings<HashSet<UInt128, PrehashedStringFingerprintHashes::KeyHash>>>,
    std::unique_ptr<RegionHashSet<UInt32, UInt32, FixedSizeFingerprintHashes<UInt32>>>,
    std::unique_ptr<RegionHashSet<UInt64, UInt32, FixedSizeFingerprintHashes<UInt64>>>,
    std::unique_ptr<RegionHashSet<UInt64, UInt64, FixedSizeFingerprintHashes<UInt64>>>,
    std::unique_ptr<RegionHashSet<UInt128, UInt128, FixedSizeFingerprintHashes<UInt128>>>,
    std::unique_ptr<RegionHashSet<UInt256, UInt256, FixedSizeFingerprintHashes<UInt256>>>,
    std::unique_ptr<RegionHashSet<UInt128, UInt128, PrehashedFingerprintHashes>>,
    std::unique_ptr<TaggedStrings<RegionHashSet<UInt128, UInt128, PrehashedStringFingerprintHashes>>>>;

/// Where the fingerprints of an adaptive set are: in memory, in one of the forms, or in a `DiskSet`.
using AdaptiveSetKeys = std::variant<KeysInMemory, std::unique_ptr<DiskSet>>;

/// The keys of a `Set` that an adaptive build made (see `IAdaptiveSetBuilder`), which the set holds instead
/// of its table: their fingerprints, in memory (`KeysInMemory`) or in a `DiskSet`, and the encoding that
/// computed them, which computes the fingerprints of probes too. It is immutable, so concurrent lookups need
/// no synchronization.
class AdaptiveSet
{
public:
    AdaptiveSet(FingerprintEncoding encoding_, AdaptiveSetKeys keys_);
    ~AdaptiveSet();

    [[nodiscard]] bool isInMemory() const { return std::holds_alternative<KeysInMemory>(keys); }

    [[nodiscard]] size_t getTotalRowCount() const;

    /// Returns the bytes of memory or disk that hold the fingerprints.
    [[nodiscard]] size_t getTotalByteCount() const;

    /// Returns the width of a fingerprint in bytes.
    [[nodiscard]] size_t getKeyBytes() const { return encoding.getBytes(); }

    /// Whether the fingerprints are the keys themselves, packed, rather than hashes.
    [[nodiscard]] bool hasFixedSizeKeys() const { return encoding.hasFixedSizeKeys(); }

    /// Sets `found[row]` to whether row `row` of `key_columns` is a key. The caller prepares the probed
    /// columns as for the table of the set: cast to the key types, and with `transform_null_in = 0` as the
    /// nested columns of `Nullable` ones. The caller settles the rows with a NULL key itself.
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
