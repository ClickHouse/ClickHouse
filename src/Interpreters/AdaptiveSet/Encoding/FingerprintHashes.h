#pragma once

#include <Interpreters/PackedStringKey.h>
#include <base/sanitizer_defs.h>
#include <base/types.h>
#include <Common/HashTable/Hash.h>

#include <bit>
#include <type_traits>


namespace DB
{

/// The hashes of the fingerprints of fixed-size keys (see `FingerprintEncoding::Kind::FixedSize`). Such a
/// fingerprint is its key packed into an integer, not a hash, so the hashes mix it:
/// - `hash`, one 64-bit hash. Its top bits give the route bucket (see `topHashBits`), the lane in the cache of
///   recent keys of a stream (see `RecentKeysCache::laneOf`) and the home cell in a `PartitionedHashSet` (see
///   `PartitionedHashSet::homeOf`), so a route bucket owns one range of the cells. The filters in front of the
///   tables take all its bits.
/// - `KeyHash`, the CRC that `hash` multiplies, for a `HashSet`: the local sets of the streams and the table of
///   a small set. A `HashSet` takes only the low bits of a hash, so it needs no multiplication.
template <typename Key>
struct FixedSizeFingerprintHashes
{
    static constexpr bool prehashed = false;
    static constexpr bool has_tags = false;

    /// Whether some fingerprints have no tag, so that only a filter of hashes settles their probes before the
    /// table (see `FilteredKeys`).
    static constexpr bool has_untagged_keys = true;

    /// The CRC32-C of the fingerprint, as the tables of `SetVariants` hash keys of the same width.
    using KeyHash = std::conditional_t<
        sizeof(Key) <= sizeof(UInt64),
        HashCRC32<Key>,
        std::conditional_t<sizeof(Key) == sizeof(UInt128), UInt128HashCRC32, UInt256HashCRC32>>;

    /// `KeyHash` times an odd constant.
    /// - Every bit of the fingerprint reaches every bit of the CRC, so fingerprints with a pattern, such as
    ///   sequential ones or multiples of 65,536, spread over the cells as random ones do. A multiplication
    ///   alone leaves such fingerprints in a few long chains.
    /// - The multiplication spreads the 32 bits of the CRC over the 64 bits of the hash, so its top bits and
    ///   its low bits both differ from key to key.
    static UInt64 NO_SANITIZE_UNSIGNED_OVERFLOW hash(Key fingerprint) { return KeyHash()(fingerprint) * 0x9E3779B97F4A7C15ULL; }
};

/// The hashes of prehashed fingerprints: 128-bit fingerprints whose first word is a hash of the key already,
/// as the row hashes of the `hashed` method are. That word is the `hash`, so a fingerprint is placed without
/// hashing it.
struct PrehashedFingerprintHashes
{
    static constexpr bool prehashed = true;
    static constexpr bool has_tags = false;
    static constexpr bool has_untagged_keys = true;

    static UInt64 hash(UInt128 fingerprint) { return fingerprint.items[0]; }

    /// `hash` as the functor of a `HashSet`.
    struct KeyHash
    {
        size_t operator()(UInt128 fingerprint) const { return hash(fingerprint); }
    };
};

/// The hashes of prehashed fingerprints that may carry a tag: a cheap 32-bit hash of the key in 32 bits of
/// the second word, in place of 32 bits of its hash (see `withTag`). A probe computes the tag first, and
/// computes the rest of the fingerprint only when the filter of the tags of the keys passes it (see
/// `TagFilter`). The tables hold the tag with the rest of the fingerprint and compare it too. The tag lies in
/// the second word, so the first word, which `hash` reads, stays a hash of the key.
struct PrehashedTaggedFingerprintHashes : PrehashedFingerprintHashes
{
    static constexpr bool has_tags = true;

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
