#pragma once

#include <Columns/IColumn.h>
#include <Common/PODArray.h>

#include <bit>
#include <cstring>
#include <optional>
#include <type_traits>

#include <base/simd.h>

/// Common helper methods for implementation of different columns.

namespace DB
{

[[noreturn]] void throwIndexesSizeTooSmall(size_t indexes_size, size_t limit);
[[noreturn]] void throwUnsupportedIndexesColumnType(const std::string & name);
/// Out of line and taking values by value: an inlined `throw` gives the per-row `insertRangeFrom` a stack canary.
[[noreturn]] void throwInsertRangeFromOutOfBound(std::string_view column_name, size_t start, size_t length, size_t size);

/// A bit for every non-zero byte of 64 bytes, defined below.
inline UInt64 bytes64MaskToBits64Mask(const UInt8 * bytes64);

/// The values of 16, 32 and 64 bytes: the numbers and decimals of 128 bits and wider, `UUID`, `IPv6`.
template <typename T>
concept IsWideFixedSizeValue = std::is_trivially_copyable_v<T> && (sizeof(T) == 16 || sizeof(T) == 32 || sizeof(T) == 64);

/// `res = condition ? value_true : value_false` for a wide value, as a blend of its 64-bit lanes by a mask.
/// The conditional operator over such values is compiled either to a jump, which is mispredicted for half of the rows
/// when the condition is random, or to a load of the chosen one of two copies of the values written to the stack.
template <IsWideFixedSizeValue T>
ALWAYS_INLINE void selectWideValue(T & res, bool condition, const T & value_true, const T & value_false)
{
    using Lanes = UInt64VectorType<sizeof(T) / sizeof(UInt64)>;

    Lanes lanes_true;
    Lanes lanes_false;
    SIMD::load(lanes_true, &value_true);
    SIMD::load(lanes_false, &value_false);

    /// All ones for a true condition.
    const UInt64 mask = static_cast<UInt64>(-static_cast<Int64>(condition));
    const Lanes lanes = (lanes_true & mask) | (lanes_false & ~mask);
    SIMD::store(&res, lanes);
}

/// `out[i] = condition[i] ? src_true[i] : src_false[i]` for `rows` wide values. A constant source has one value.
///
/// The rows are blended, see `selectWideValue`: there is no jump to mispredict, and both sources are read in order.
/// The exception is the rows where a jump would be predicted and the values of one source would not be read:
/// a condition often holds for long runs of rows. So the rows are processed in groups of 1024, and a group
/// where the condition is the same for all the rows is copied from one source.
///
/// A group where one source is taken for a few rows depends on the size of the value. Values of 16 bytes are blended:
/// reading the whole of the rare source in order is cheaper than the cache misses of its few values.
/// For values of 32 and 64 bytes it is the opposite, so the group is copied from the frequent source,
/// and the few other rows are copied over it one by one.
///
/// The decision is not made for a smaller unit: where groups of the two kinds alternate, a source is read
/// in every other group, which is slower than reading all of it.
template <IsWideFixedSizeValue T, bool true_is_const, bool false_is_const>
void selectWideValues(T * out, const UInt8 * condition, const T * src_true, const T * src_false, size_t rows)
{
    static constexpr size_t rows_in_chunk = 64;
    static constexpr size_t chunks_in_group = 16;
    static constexpr size_t rows_in_group = rows_in_chunk * chunks_in_group;
    static constexpr size_t max_rows_to_copy_one_by_one = sizeof(T) >= 32 ? 16 : 0;

    auto blend = [&](size_t from, size_t to) ALWAYS_INLINE
    {
        for (size_t i = from; i < to; ++i)
            selectWideValue(out[i], condition[i] != 0, src_true[true_is_const ? 0 : i], src_false[false_is_const ? 0 : i]);
    };

    /// Copies a group from the source, and then the other rows from the other source.
    /// The other rows are the ones with a set bit in `rows_true`, or with a clear bit if `other_rows_are_false`.
    auto copy = [&](const T * src, bool is_const, const T * other_src, bool other_is_const,
        const UInt64 * rows_true, bool other_rows_are_false, size_t from) ALWAYS_INLINE
    {
        if (is_const)
        {
            /// The constant is kept in a register: `std::fill_n` reads it from the memory for every row.
            UInt64VectorType<sizeof(T) / sizeof(UInt64)> value;
            SIMD::load(value, src);
            for (size_t i = from; i < from + rows_in_group; ++i)
                SIMD::store(&out[i], value);
        }
        else
            memcpy(static_cast<void *>(out + from), src + from, rows_in_group * sizeof(T));

        for (size_t chunk = 0; chunk < chunks_in_group; ++chunk)
        {
            UInt64 other_rows = other_rows_are_false ? ~rows_true[chunk] : rows_true[chunk];
            while (other_rows)
            {
                const size_t i = from + chunk * rows_in_chunk + std::countr_zero(other_rows);
                out[i] = other_src[other_is_const ? 0 : i];
                other_rows &= other_rows - 1;
            }
        }
    };

    size_t pos = 0;
    for (; pos + rows_in_group <= rows; pos += rows_in_group)
    {
        /// A bit for a row where the condition holds.
        UInt64 rows_true[chunks_in_group];
        size_t count_true = 0;
        for (size_t chunk = 0; chunk < chunks_in_group; ++chunk)
        {
            rows_true[chunk] = bytes64MaskToBits64Mask(condition + pos + chunk * rows_in_chunk);
            count_true += std::popcount(rows_true[chunk]);
        }

        if (count_true <= max_rows_to_copy_one_by_one)
            copy(src_false, false_is_const, src_true, true_is_const, rows_true, false, pos);
        else if (rows_in_group - count_true <= max_rows_to_copy_one_by_one)
            copy(src_true, true_is_const, src_false, false_is_const, rows_true, true, pos);
        else
            blend(pos, pos + rows_in_group);
    }

    blend(pos, rows);
}

/// Implements `IColumn::insertFromEither` for columns of fixed-size values: appends `condition.size()` values,
/// `src_true[i]` where `condition[i]` is non-zero and `src_false[i]` otherwise (`[0]` for a constant source).
template <typename Container>
void insertFromEitherFixedSize(
    Container & res,
    const Container & src_true,
    bool src_true_is_const,
    const Container & src_false,
    bool src_false_is_const,
    IColumn::FilterView condition)
{
    const size_t rows = condition.size();
    const size_t old_size = res.size();
    res.resize(old_size + rows);

    auto * out = res.data() + old_size;
    const auto * true_data = src_true.data();
    const auto * false_data = src_false.data();
    const UInt8 * condition_data = condition.data();

    /// Both values are loaded unconditionally, so that the loop is a select and can be vectorized.
    /// The wide values, which do not fit into a register, have a loop of their own.
    auto select = [&]<bool true_is_const, bool false_is_const>()
    {
        using T = typename Container::value_type;
        if constexpr (IsWideFixedSizeValue<T>)
        {
            selectWideValues<T, true_is_const, false_is_const>(out, condition_data, true_data, false_data, rows);
        }
        else
        {
            for (size_t i = 0; i < rows; ++i)
            {
                const auto value_true = true_data[true_is_const ? 0 : i];
                const auto value_false = false_data[false_is_const ? 0 : i];
                out[i] = condition_data[i] ? value_true : value_false;
            }
        }
    };

    if (src_true_is_const && src_false_is_const)
        select.template operator()<true, true>();
    else if (src_true_is_const)
        select.template operator()<true, false>();
    else if (src_false_is_const)
        select.template operator()<false, true>();
    else
        select.template operator()<false, false>();
}

/// Transform 64-byte mask to 64-bit mask
inline UInt64 bytes64MaskToBits64Mask(const UInt8 * bytes64)
{
#if CH_SIMD_ARM
    /// NEON has no instruction that extracts a bit per lane, so the mask is built by hand: each
    /// lane keeps its own bit of the result, and a pairwise-add tree folds the four groups into
    /// one register, leaving a single move out of the vector unit.
    const UInt8x16 bitmask = {0x01, 0x02, 0x4, 0x8, 0x10, 0x20, 0x40, 0x80, 0x01, 0x02, 0x4, 0x8, 0x10, 0x20, 0x40, 0x80};
    const UInt8x16 t0 = simdEqualZero(simdLoad16(bytes64)) & bitmask;
    const UInt8x16 t1 = simdEqualZero(simdLoad16(bytes64 + 16)) & bitmask;
    const UInt8x16 t2 = simdEqualZero(simdLoad16(bytes64 + 32)) & bitmask;
    const UInt8x16 t3 = simdEqualZero(simdLoad16(bytes64 + 48)) & bitmask;
    UInt8x16 sum0 = simdPairwiseAdd(t0, t1);
    const UInt8x16 sum1 = simdPairwiseAdd(t2, t3);
    sum0 = simdPairwiseAdd(sum0, sum1);
    sum0 = simdPairwiseAdd(sum0, sum0);
    return ~simdLow64(sum0);
#else
    /// Compiles to `vpcmpeqb` plus `vpmovmskb` at `x86-64-v3`, and to a single `vptestmb`
    /// plus `kmovq` at `x86-64-v4`.
    UInt8x64 bytes;
    SIMD::load(bytes, bytes64);
    return SIMD::bitMask<64>(SIMD::nonZero(bytes));
#endif
}

/// Counts how many bytes of `filt` are greater than zero.
size_t countBytesInFilter(const UInt8 * filt, size_t start, size_t end);
size_t countBytesInFilter(IColumn::FilterView filt);
size_t countBytesInFilterWithNull(IColumn::FilterView filt, const UInt8 * null_map, size_t start, size_t end);

/// Replaces the non-zero bytes of `first`, in order, by the bytes of `second`,
/// which has one byte per non-zero byte of `first`.
void combineFiltersInPlace(IColumn::Filter & first, IColumn::FilterView second);

/// Returns vector with num_columns elements. vector[i] is the count of i values in selector.
/// Selector must contain values from 0 to num_columns - 1. NOTE: this is not checked.
VectorWithMemoryTracking<size_t> countColumnsSizeInSelector(size_t num_columns, IColumn::SelectorView selector);

/// Returns true, if the memory contains only zeros.
bool memoryIsZero(const void * data, size_t start, size_t end);
bool memoryIsByte(const void * data, size_t start, size_t end, uint8_t byte);

/// The general implementation of `filter` function for ColumnArray and ColumnString.
template <typename T>
void filterArraysImpl(
    PaddedSpan<const T> src_elems, IColumn::OffsetsView src_offsets,
    PaddedPODArray<T> & res_elems, IColumn::Offsets & res_offsets,
    IColumn::FilterView filt, ssize_t result_size_hint);

/// Same as above, but not fills res_offsets.
template <typename T>
void filterArraysImplOnlyData(
    PaddedSpan<const T> src_elems, IColumn::OffsetsView src_offsets,
    PaddedPODArray<T> & res_elems,
    IColumn::FilterView filt, ssize_t result_size_hint);

/// In-place version of filterArraysImpl for when src and res are the same arrays
template <typename T>
void filterArraysImplInPlace(
    PaddedPODArray<T> & elems, IColumn::Offsets & offsets,
    IColumn::FilterView filt);

namespace detail
{
    template <typename T>
    std::optional<PaddedSpan<const T>> getIndexesData(const IColumn & indexes);
}

/// Check limit <= indexes->size() and call column.indexImpl(const PaddedPodArray<Type> & indexes, UInt64 limit).
template <typename Column>
ColumnPtr selectIndexImpl(const Column & column, const IColumn & indexes, size_t limit)
{
    if (limit == 0)
        limit = indexes.size();

    if (indexes.size() < limit)
        throwIndexesSizeTooSmall(indexes.size(), limit);

    if (const auto data_uint8 = detail::getIndexesData<UInt8>(indexes))
        return column.template indexImpl<UInt8>(*data_uint8, limit);
    if (const auto data_uint16 = detail::getIndexesData<UInt16>(indexes))
        return column.template indexImpl<UInt16>(*data_uint16, limit);
    if (const auto data_uint32 = detail::getIndexesData<UInt32>(indexes))
        return column.template indexImpl<UInt32>(*data_uint32, limit);
    if (const auto data_uint64 = detail::getIndexesData<UInt64>(indexes))
        return column.template indexImpl<UInt64>(*data_uint64, limit);

    throwUnsupportedIndexesColumnType(indexes.getName());
}

size_t getLimitForPermutation(size_t column_size, size_t perm_size, size_t limit);

template <typename Column>
ColumnPtr permuteImpl(const Column & column, IColumn::PermutationView perm, size_t limit)
{
    limit = getLimitForPermutation(column.size(), perm.size(), limit);
    return column.indexImpl(perm, limit);
}

/// NOLINTNEXTLINE
#define INSTANTIATE_INDEX_IMPL(Column) \
    template ColumnPtr Column::indexImpl<UInt8>(PaddedSpan<const UInt8> indexes, size_t limit) const; \
    template ColumnPtr Column::indexImpl<UInt16>(PaddedSpan<const UInt16> indexes, size_t limit) const; \
    template ColumnPtr Column::indexImpl<UInt32>(PaddedSpan<const UInt32> indexes, size_t limit) const; \
    template ColumnPtr Column::indexImpl<UInt64>(PaddedSpan<const UInt64> indexes, size_t limit) const;

#define INSTANTIATE_INDEX_TEMPLATE_IMPL(ColumnTemplate) \
    template ColumnPtr ColumnTemplate<UInt8>::indexImpl<UInt8>(PaddedSpan<const UInt8> indexes, size_t limit) const; \
    template ColumnPtr ColumnTemplate<UInt16>::indexImpl<UInt16>(PaddedSpan<const UInt16> indexes, size_t limit) const; \
    template ColumnPtr ColumnTemplate<UInt32>::indexImpl<UInt32>(PaddedSpan<const UInt32> indexes, size_t limit) const; \
    template ColumnPtr ColumnTemplate<UInt64>::indexImpl<UInt64>(PaddedSpan<const UInt64> indexes, size_t limit) const;
}
