#pragma once

#include <Columns/ColumnFixedSizeHelper.h>
#include <base/extended_types.h>
#include <base/unaligned.h>


namespace DB
{

/** For aggregate functions that only store the values of a fixed-size type and copy them back to a column of the
  * same type, without comparing, hashing or computing with them (the result of `argMin`, the elements of
  * `groupArray`). Such a function can keep a value as the unsigned integer of its width and access the column
  * through `ColumnFixedSizeHelper`, so that all the types of one width share one instantiation.
  *
  * Whether a type can be stored like this is up to the function: the column must derive from
  * `ColumnFixedSizeHelper`, the state must be serialized as the bytes of the value, and the default of the type,
  * if the function inserts it, must be zero.
  */
template <size_t width> struct StoredValueOfWidthImpl;
template <> struct StoredValueOfWidthImpl<1> { using Type = UInt8; };
template <> struct StoredValueOfWidthImpl<2> { using Type = UInt16; };
template <> struct StoredValueOfWidthImpl<4> { using Type = UInt32; };
template <> struct StoredValueOfWidthImpl<8> { using Type = UInt64; };
template <> struct StoredValueOfWidthImpl<16> { using Type = UInt128; };
template <> struct StoredValueOfWidthImpl<32> { using Type = UInt256; };
template <> struct StoredValueOfWidthImpl<64> { using Type = UInt512; };

template <size_t width>
using StoredValueOfWidth = typename StoredValueOfWidthImpl<width>::Type;

/// The values of `column` as the stored type `Stored` of their width.
template <typename Stored>
[[nodiscard]] const char * storedValuesBegin(const IColumn & column)
{
    return static_cast<const ColumnFixedSizeHelper &>(column).getRawDataBegin<sizeof(Stored)>();
}

template <typename Stored>
[[nodiscard]] Stored loadStoredValue(const IColumn & column, size_t row_num)
{
    return unalignedLoad<Stored>(storedValuesBegin<Stored>(column) + row_num * sizeof(Stored));
}

/// Appends `count` values to `column` of `size` values, without initialization, and returns where the first of them starts.
template <typename Stored>
[[nodiscard]] char * appendStoredValues(IColumn & column, size_t size, size_t count)
{
    return static_cast<ColumnFixedSizeHelper &>(column).resizeRawData<sizeof(Stored)>(size + count) + size * sizeof(Stored);
}

template <typename Stored>
[[nodiscard]] char * appendStoredValues(IColumn & column, size_t count)
{
    return appendStoredValues<Stored>(column, column.size(), count);
}

}
