#pragma once

#include <base/types.h>


/// A key of `NullableFixedKeysHashTable`: the values of at most 8 fixed-width keys, some of them `Nullable`, that fit
/// in `Narrow` but not together with their null bitmap, and whether one of them is NULL.
/// Without a NULL, `narrow` holds the values in `GROUP BY` order, as `packFixedBatchOrdered` packs them. With a NULL,
/// it holds the values that are not NULL one after another and the null bitmap (bit `i` for key `i`) in the last byte,
/// which the values leave zero because the NULL key takes at least one byte of their width.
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
