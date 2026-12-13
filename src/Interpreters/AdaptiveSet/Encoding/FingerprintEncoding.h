#pragma once

#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <Common/SipHash.h>

#include <functional>
#include <optional>
#include <span>
#include <vector>


namespace DB
{

class ColumnString;
class Set;
class TagFilter;
using Sizes = std::vector<size_t>;

/// Turns the keys of a set into fingerprints: unsigned integers of a fixed width that stand for the keys.
/// `forSet` fixes the encoding of a set from the method of its table (see `Kind`). Some fingerprints carry a
/// tag, a cheap hash of the key in place of 32 bits of their hash, which the filter of tags holds as well
/// (see `TagFilter`). The tables and the set on disk hold whole fingerprints, so a lookup compares the tag
/// too, and a probe tests its tag first and computes the rest of its fingerprint only when the filter passes
/// it (`containsTagged`).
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
        /// One `String`: the method `key_string`. The fingerprint has 128 bits, and its first word is a hash,
        /// so a hash table places it without hashing it again (see `PrehashedStringFingerprintHashes`).
        /// - Up to 15 bytes: the bytes and the length (`PackedStringKey`), mixed reversibly, so the
        ///   fingerprint is exact.
        /// - 16 bytes or more: 95 bits of a SipHash with a random key per set, a flag that marks a long
        ///   string, and a 32-bit tag, a cheap hash of the length and of at most 48 bytes. A probe whose tag
        ///   no key has needs no SipHash (see `TagFilter`).
        Strings,
        /// The keys of the method `hashed` whose rows cannot carry tags, such as a tuple with an `Array`. The
        /// fingerprint is the 128-bit SipHash of the row (`ColumnsHashing::hash128`, see
        /// `computeHashedKeys`), whose first word places it in a hash table (see
        /// `PrehashedFingerprintHashes`).
        RowHashes,
        /// Rows that carry tags: one `FixedString` of more than 32 bytes (the method `key_fixed_string`), and
        /// the keys of the method `hashed` whose columns are all numbers, `String`, `FixedString`, or
        /// `Nullable` or tuples of these (see `RowTags::canTag`), such as a tuple with a `String`.
        /// - The fingerprint is the 128-bit SipHash of the row with 32 bits in place of a tag of the row, a
        ///   cheap hash with a random key per set (see `RowTags` and `PrehashedTaggedRowFingerprintHashes`).
        /// - A probe whose tag no key has needs no SipHash (see `containsTagged`).
        TaggedRowHashes,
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

    /// Whether the encoding of `set` can turn its fingerprints back into the keys (see `canDecode`), without
    /// creating the encoding.
    [[nodiscard]] static bool canDecodeKeysOf(const Set & set);

    /// Decides, block by block, whether the rows of keys whose fingerprints are hashes are compared with the
    /// row before them, so that a repeated row gets no hash: the strings of 16 bytes or more of `Strings`, and
    /// the rows of `TaggedRowHashes` that are hashed in batches. The comparison is on at the start and stays on
    /// while at least one compared row in 8 repeats. While it is off, the fingerprints or tags that a block
    /// computes anyway show whether neighboring rows repeat that often again. A stream of the build keeps one
    /// across its chunks, and a probe keeps one per call.
    class RepeatSkipping
    {
    public:
        [[nodiscard]] bool isOn() const { return on; }

        /// Records that `repeats` of the `rows` rows of a block repeat the row before them: the rows that
        /// the comparison marked while it is on, or the neighbors with equal fingerprints or tags while it
        /// is off.
        void recordBlock(size_t repeats, size_t rows) { on = pays(repeats, rows); }

    private:
        /// Skipping the repeats pays for comparing the rows when at least one row in 8 repeats: the comparison
        /// of a row costs a small part of the hash and the tag that a repeat saves.
        static bool pays(size_t repeats, size_t rows) { return 8 * repeats >= rows; }

        bool on = true;
    };

    /// Computes the fingerprints of the keys in the rows of `key_columns`, with their tags, and skips the rows
    /// marked in `null_map`. The fingerprints are in row order. With `repeat_skipping` on, a row with the key
    /// of the row before it gives no fingerprint either (see `RepeatSkipping`). Without a null map and
    /// without `repeat_skipping`, the fingerprints keep the positions of their rows, as the probes need.
    [[nodiscard]] ColumnPtr computeFingerprints(
        const ColumnRawPtrs & key_columns, size_t rows, std::optional<NullMapView> null_map, RepeatSkipping * repeat_skipping = nullptr) const;

    /// Appends the keys that `fingerprints` stand for to `key_columns`. The caller guarantees `canDecode`.
    void decode(const IColumn & fingerprints, MutableColumns & key_columns) const;

    /// Looks up a span of fingerprints in the table of a set and sets whether each is a key.
    using LookUp = std::function<void(std::span<const UInt128>, std::span<UInt8>)>;

    /// Sets `found[row]` to whether row `row` of `key_columns` is a key of a set whose keys carry tags (the
    /// kinds `Strings` and `TaggedRowHashes`): `tag_filter` holds the tags of its keys, and `look_up` looks
    /// up fingerprints in its table. The filter settles most absent keys with tags before their
    /// SipHash and their lookup. The caller guarantees a set built with this encoding, and probe columns
    /// prepared as `Set::prepareKeyColumns` prepares the keys: cast to the key types and without wrappers.
    void containsTagged(const TagFilter & tag_filter, const ColumnRawPtrs & key_columns, std::span<UInt8> found, const LookUp & look_up) const;

private:
    /// Only `forSet` creates an encoding, for the keys of a set.
    FingerprintEncoding() = default;

    /// `containsTagged` for the strings of the kind `Strings`, whose short strings have no tag.
    void containsStrings(const TagFilter & tag_filter, const ColumnString & strings, std::span<UInt8> found, const LookUp & look_up) const;

    /// `containsTagged` for the kind `TaggedRowHashes`, whose rows all have tags.
    void containsRows(const TagFilter & tag_filter, const ColumnRawPtrs & key_columns, std::span<UInt8> found, const LookUp & look_up) const;

    Kind kind = Kind::FixedSize;
    size_t bytes = 0;

    /// The sizes of the key columns, which fixed-size keys pack into a fingerprint (see `Set::getKeySizes`).
    Sizes key_sizes;

    /// The random key of the SipHash of strings, and of the tags of rows.
    SipHashKey hash_key{};

    /// Set for fixed-size keys and row hashes without tags, whose fingerprints are the disk keys of the
    /// method of the set.
    ColumnPtr (*compute_disk_set_keys)(const ColumnRawPtrs &, const Sizes &, size_t, std::optional<NullMapView>) = nullptr;

    /// Set for fixed-size keys only.
    void (*decode_fixed_size_keys)(const IColumn &, const Sizes &, MutableColumns &) = nullptr;

    static SipHashKey randomHashKey();
};

}
