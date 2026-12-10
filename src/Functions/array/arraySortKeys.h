#pragma once

#include <Columns/IColumn.h>
#include <Common/PODArray.h>
#include <base/extended_types.h>

namespace DB
{

/** Sorting the rows of a column of numbers by their values.
  *
  * A comparator that is specific to the type of the column and to the direction of sorting makes the compiler
  * generate the code of the sorting algorithms for every type and for every direction. Instead, the values are
  * converted to unsigned integers of the same size that are ordered in the same way as the values are in the
  * requested direction, and the rows are sorted by these keys with a comparator that is specific only to the size.
  *
  * The order of the keys is the order of `IColumn::compareAt` with the `nan_direction_hint` that puts NaNs last:
  * NaNs are equal to each other and greater than every other value in both directions, and the negative zero
  * is equal to the positive one.
  */

/// The size of a key in bytes (1, 2, 4, 8, 16 or 32) for the values of the column,
/// or zero if the values of the column have no such keys.
size_t getSortKeySize(const IColumn & column);

/// Returns the keys of all rows of the column. `Key` is the unsigned integer of the size `getSortKeySize(column)`.
/// The keys are in `holder`, unless the values of the column are the keys themselves.
template <typename Key>
const Key * getSortKeys(const IColumn & column, bool ascending, PaddedPODArray<Key> & holder);

extern template const UInt8 * getSortKeys<UInt8>(const IColumn &, bool, PaddedPODArray<UInt8> &);
extern template const UInt16 * getSortKeys<UInt16>(const IColumn &, bool, PaddedPODArray<UInt16> &);
extern template const UInt32 * getSortKeys<UInt32>(const IColumn &, bool, PaddedPODArray<UInt32> &);
extern template const UInt64 * getSortKeys<UInt64>(const IColumn &, bool, PaddedPODArray<UInt64> &);
extern template const UInt128 * getSortKeys<UInt128>(const IColumn &, bool, PaddedPODArray<UInt128> &);
extern template const UInt256 * getSortKeys<UInt256>(const IColumn &, bool, PaddedPODArray<UInt256> &);

/// Calls `f<Key>` for the type of the key with the given size.
template <typename F>
auto callWithSortKeyType(size_t key_size, F && f)
{
    switch (key_size)
    {
        case 1: return f.template operator()<UInt8>();
        case 2: return f.template operator()<UInt16>();
        case 4: return f.template operator()<UInt32>();
        case 8: return f.template operator()<UInt64>();
        case 16: return f.template operator()<UInt128>();
        default: return f.template operator()<UInt256>();
    }
}

}
