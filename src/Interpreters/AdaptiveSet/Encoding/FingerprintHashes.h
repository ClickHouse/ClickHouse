#pragma once

#include <Interpreters/PackedStringKey.h>
#include <base/types.h>
#include <Common/HashTable/Hash.h>

#include <bit>
#include <type_traits>


namespace DB
{

/// The hash that the cells of fingerprints of a width use: the hashes of the tables of `SetVariants` for the
/// same widths.
template <typename T>
using FingerprintCellHash = std::conditional_t<
    sizeof(T) <= sizeof(UInt64),
    HashCRC32<T>,
    std::conditional_t<sizeof(T) == sizeof(UInt128), UInt128HashCRC32, UInt256HashCRC32>>;

/// The hashes of the fingerprints of fixed-size keys (see `FingerprintEncoding::Kind::FixedSize`). Such a
/// fingerprint is its key packed into an integer, not a hash, so both hashes mix it:
/// - `regionHash`: its top bits give the route bucket and the lane of a stream (see `topHashBits`) and the
///   region of a `RegionHashSet` (see `regionOf`), so a route bucket holds whole regions;
/// - `cellHash`, a second hash of what a cell holds: it spreads the fingerprints of a region over its cells;
/// - `KeyHash`, the same hash of a whole fingerprint for a `HashSet`: the local sets of the streams and the
///   table of a small set.
template <typename Key>
struct FixedSizeFingerprintHashes
{
    static constexpr bool prehashed = false;
    static constexpr bool has_tags = false;
    /// Whether some fingerprints have no tag, so that only a filter of hashes settles their probes before the
    /// table (see `FilteredKeys`).
    static constexpr bool has_untagged_keys = true;

    using KeyHash = FingerprintCellHash<Key>;

    /// Every bit of the fingerprint reaches the top bits, so sequential fingerprints spread evenly over the
    /// regions.
    static UInt64 regionHash(Key fingerprint) { return DefaultHash<Key>()(fingerprint); }

    template <typename Cell>
    static UInt64 cellHash(Cell cell) { return FingerprintCellHash<Cell>()(cell); }

    /// The stored fingerprint of `fingerprint` (see `FingerprintEncoding`): the fingerprint itself.
    static Key storedKey(Key fingerprint) { return fingerprint; }
};

/// The hashes of prehashed fingerprints: 128-bit fingerprints whose first word is a hash of the key already,
/// as the row hashes of the `hashed` method are. The top bits of that word name the region of the fingerprint
/// and its low bits name the cell, so a fingerprint is placed without hashing it.
struct PrehashedFingerprintHashes
{
    static constexpr bool prehashed = true;
    static constexpr bool has_tags = false;
    static constexpr bool has_untagged_keys = true;

    /// The hash of a whole fingerprint for a `HashSet`, as `cellHash`.
    struct KeyHash
    {
        size_t operator()(UInt128 fingerprint) const { return fingerprint.items[0]; }
    };

    static UInt64 regionHash(UInt128 fingerprint) { return fingerprint.items[0]; }
    static UInt64 cellHash(UInt128 cell) { return cell.items[0]; }

    /// The stored fingerprint of `fingerprint` (see `FingerprintEncoding`): the fingerprint itself.
    static UInt128 storedKey(UInt128 fingerprint) { return fingerprint; }
};

/// The hashes of prehashed fingerprints that may carry a tag: a cheap 32-bit hash of the key in 32 bits of
/// the second word, in place of 32 bits of its hash (see `withTag`). A probe computes the tag first, and
/// computes the rest of the fingerprint only when the filter of the tags of the keys passes it (see
/// `TagFilter`). A stored fingerprint has no tag (see `storedKey`), which only the filter holds, so a probe
/// that does not test the filter computes no tag. The tag lies in the second word, so a stored fingerprint
/// keeps the first word, which every hash reads.
struct PrehashedTaggedFingerprintHashes : PrehashedFingerprintHashes
{
    static constexpr bool has_tags = true;

    /// Each policy with tags defines its own, because only it knows which fingerprints have a tag.
    static UInt128 storedKey(UInt128 /*fingerprint*/) = delete;

    /// The tag is the half of the second word away from its last byte, which holds the length of a short
    /// string and the flag of a hashed one in the fingerprints of strings.
    static constexpr size_t tag_shift = std::endian::native == std::endian::little ? 0 : 32;
    static constexpr UInt64 tag_mask = UInt64(0xFFFFFFFF) << tag_shift;

    /// The tag of a fingerprint that has one.
    static UInt32 tag(UInt128 fingerprint) { return static_cast<UInt32>(fingerprint.items[1] >> tag_shift); }

    /// Returns `hashed` with `tag` in place of its bits under `tag_mask`.
    static UInt128 withTag(UInt128 hashed, UInt32 tag)
    {
        hashed.items[1] = (hashed.items[1] & ~tag_mask) | (UInt64(tag) << tag_shift);
        return hashed;
    }

    /// Returns `hashed` with the bits under `tag_mask` cleared.
    static UInt128 withoutTag(UInt128 hashed)
    {
        hashed.items[1] &= ~tag_mask;
        return hashed;
    }
};

/// The hashes of the fingerprints of strings (see `FingerprintEncoding::Kind::Strings`). A string of 16 bytes
/// or more has a tag; a string of up to 15 bytes has an exact fingerprint and no tag, so only the filter of
/// hashes settles its probes.
struct PrehashedStringFingerprintHashes : PrehashedTaggedFingerprintHashes
{
    /// Whether `fingerprint` belongs to a string of 16 bytes or more, which has a tag. The flag of such a
    /// string lies outside the bits of the tag, so a stored fingerprint keeps it.
    static bool hasTag(UInt128 fingerprint) { return (fingerprint.items[1] & PackedStringKey::hashed_flag) != 0; }

    /// The stored fingerprint of `fingerprint`: a long string without its tag, a short string as it is.
    static UInt128 storedKey(UInt128 fingerprint) { return hasTag(fingerprint) ? withoutTag(fingerprint) : fingerprint; }
};

/// The hashes of the fingerprints of rows hashed as a whole that carry tags (see
/// `FingerprintEncoding::Kind::TaggedRowHashes`): every such fingerprint has a tag.
struct PrehashedTaggedRowFingerprintHashes : PrehashedTaggedFingerprintHashes
{
    /// The filter of tags settles the probes of every absent row, so the table needs no filter of hashes.
    static constexpr bool has_untagged_keys = false;

    static bool hasTag(UInt128 /*fingerprint*/) { return true; }

    /// The stored fingerprint of `fingerprint`: the row hash without its tag.
    static UInt128 storedKey(UInt128 fingerprint) { return withoutTag(fingerprint); }
};

}
