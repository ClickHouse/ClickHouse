#pragma once

#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <Common/SipHash.h>

#include <functional>
#include <span>
#include <vector>


namespace DB
{

class ColumnString;
class Set;
class StringTagFilter;
using Sizes = std::vector<size_t>;

/// Turns the keys of a set into fingerprints: unsigned integers of a fixed width that stand for the keys. An
/// adaptive set stores the fingerprints of its keys, in memory or in a `DiskSet`, and looks up a probe by its
/// fingerprint. `forSet` fixes the encoding of a set from the method of its table (see `Kind`).
class FingerprintEncoding
{
public:
    /// The encoding of the keys of a set. The kind follows the method that `SetVariants::chooseMethod` picks
    /// for the key columns.
    enum class Kind : uint8_t
    {
        /// Fixed-size columns, such as numbers, dates, `UUID` and `FixedString`, of at most 32 bytes
        /// together: the methods `key8` to `key64`, `keys32` to `keys256`, `nullable_keys128` and
        /// `nullable_keys256`.
        /// - The fingerprint is the key itself, packed into an unsigned integer of 1, 2, 4, 8, 16 or 32
        ///   bytes, with the first column most significant (see `encodeFixedSizeKeys`).
        /// - A smaller key gets a smaller fingerprint, and the fingerprint decodes back into the key.
        FixedSize,
        /// One `String`, or one `FixedString` of more than 32 bytes: the methods `key_string` and
        /// `key_fixed_string`. The fingerprint has 128 bits, and its first word is a hash, so a hash table
        /// places it without hashing it again (see `PrehashedStringFingerprintHashes`).
        /// - Up to 15 bytes: the bytes and the length (`PackedStringKey`), mixed reversibly, so the
        ///   fingerprint is exact.
        /// - 16 bytes or more: 95 bits of a SipHash with a random key per set, a flag that marks a long
        ///   string, and a 32-bit tag, a cheap hash of the length and of at most 48 bytes. A probe whose tag
        ///   no key has needs no SipHash (see `StringTagFilter`).
        Strings,
        /// Any other key, such as a tuple with a `String` or keys of more than 32 bytes: the method `hashed`.
        /// - The fingerprint is the 128-bit SipHash of the row (`ColumnsHashing::hash128`, see
        ///   `computeHashedKeys`), whose first word places it in a hash table (see
        ///   `PrehashedFingerprintHashes`).
        RowHashes,
    };

    /// Returns the encoding of the keys of `set`. The caller guarantees that the set got its header and has
    /// no keys yet (see `Set::getTable`).
    static FingerprintEncoding forSet(const Set & set);

    [[nodiscard]] Kind getKind() const { return kind; }

    /// Returns the width of a fingerprint in bytes.
    [[nodiscard]] size_t getBytes() const { return bytes; }

    /// Whether the keys have a fixed size, so that the fingerprints are the keys themselves.
    [[nodiscard]] bool hasFixedSizeKeys() const { return kind == Kind::FixedSize; }

    /// Whether `decode` can turn the fingerprints back into the keys.
    [[nodiscard]] bool canDecode() const { return kind == Kind::FixedSize; }

    /// Computes the fingerprints of the rows of `key_columns`, keys of the set, and skips the rows marked in
    /// `null_map`. Without a null map, the fingerprints keep the positions of their rows.
    [[nodiscard]] ColumnPtr computeFingerprints(const ColumnRawPtrs & key_columns, size_t rows, ConstNullMapPtr null_map) const;

    /// Appends the keys that `fingerprints` stand for to `key_columns`. The caller guarantees `canDecode`.
    void decode(const IColumn & fingerprints, MutableColumns & key_columns) const;

    /// Sets `found[row]` to whether row `row` of `strings` is a key of a set of strings that `tag_filter` and
    /// `look_up` hold: `tag_filter` has the tags of its long strings, and `look_up(fingerprints, found)`
    /// looks up a span of fingerprints in its table. The filter settles most absent long strings before their
    /// SipHash and their lookup. The caller guarantees the kind `Strings` and a set built with this encoding.
    void containsStrings(
        const StringTagFilter & tag_filter,
        const ColumnString & strings,
        std::span<UInt8> found,
        const std::function<void(std::span<const UInt128>, std::span<UInt8>)> & look_up) const;

private:
    /// Only `forSet` creates an encoding, for the keys of a set.
    FingerprintEncoding() = default;

    Kind kind = Kind::FixedSize;
    size_t bytes = 0;

    /// The sizes of the key columns, which fixed-size keys pack into a fingerprint (see `Set::getKeySizes`).
    Sizes key_sizes;
    SipHashKey hash_key{};

    /// Set for fixed-size keys and row hashes, whose fingerprints are the disk keys of the method of the set.
    ColumnPtr (*compute_disk_set_keys)(const ColumnRawPtrs &, const Sizes &, size_t, ConstNullMapPtr) = nullptr;

    /// Set for fixed-size keys only.
    void (*decode_fixed_size_keys)(const IColumn &, const Sizes &, MutableColumns &) = nullptr;

    static SipHashKey randomHashKey();
};

}
