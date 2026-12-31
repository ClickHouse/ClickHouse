#pragma once

#include <base/sanitizer_defs.h>
#include <base/types.h>
#include <Common/HashTable/Hash.h>

#include <type_traits>


namespace DB
{

/// The hashes of the fingerprints of fixed-size keys (see `FingerprintEncoding`). Such a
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

}
