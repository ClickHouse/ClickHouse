#pragma once

#include <base/types.h>


/** A key of `NullableFixedKeysHashTable`: the values of at most 8 fixed-width keys, some of them `Nullable`, that fit
  * in `Narrow` but not together with their null bitmap, and whether one of them is NULL.
  *
  * A key without a NULL holds the values of the keys in `GROUP BY` order from the first byte of `narrow` on, as
  * `packFixedBatchOrdered` packs them. A key with a NULL holds the values of the keys that are not NULL one after
  * another from the first byte on, and the null bitmap of the keys, bit `i` for key `i`, in the last byte: the values
  * leave that byte zero, because the key that is NULL takes at least one byte of the width of the values. `has_null`
  * tells the two forms apart. So a key takes `sizeof(Narrow)` bytes and one, where the packed key of the
  * `nullable_keys256` method takes 32: the key states, the misses and the staged records of the adaptive aggregator
  * carry the narrow form, and no row is packed into, or rebuilt from, 32 bytes.
  */
template <typename Narrow>
struct NullableFixedKey
{
    Narrow narrow;
    UInt8 has_null;

    bool operator==(const NullableFixedKey & rhs) const { return narrow == rhs.narrow && has_null == rhs.has_null; }
};

template <typename T>
constexpr bool is_nullable_fixed_key = false;

template <typename Narrow>
constexpr bool is_nullable_fixed_key<NullableFixedKey<Narrow>> = true;
