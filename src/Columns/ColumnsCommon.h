#pragma once

#include <Columns/IColumn.h>
#include <Common/PODArray.h>

#include <algorithm>
#include <bit>
#include <functional>

#include <base/simd.h>

/// Common helper methods for implementation of different columns.

namespace DB
{

[[noreturn]] void throwIndexesSizeTooSmall(size_t indexes_size, size_t limit);
[[noreturn]] void throwUnsupportedIndexesColumnType(const std::string & name);
/// Out of line and taking values by value: an inlined `throw` gives the per-row `insertRangeFrom` a stack canary.
[[noreturn]] void throwInsertRangeFromOutOfBound(std::string_view column_name, size_t start, size_t length, size_t size);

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
    auto select = [&]<bool true_is_const, bool false_is_const>()
    {
        for (size_t i = 0; i < rows; ++i)
        {
            const auto value_true = true_data[true_is_const ? 0 : i];
            const auto value_false = false_data[false_is_const ? 0 : i];
            out[i] = condition_data[i] ? value_true : value_false;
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
#if defined(__aarch64__) && defined(__ARM_NEON)
    /// NEON has no instruction that extracts a bit per lane, so the mask is built by hand: each
    /// lane keeps its own bit of the result, and a pairwise-add tree folds the four groups into
    /// one register, leaving a single move out of the vector unit.
    const SimdUInt8x16 bitmask = {0x01, 0x02, 0x4, 0x8, 0x10, 0x20, 0x40, 0x80, 0x01, 0x02, 0x4, 0x8, 0x10, 0x20, 0x40, 0x80};
    const SimdUInt8x16 t0 = simdEqualZero(simdLoad16(bytes64)) & bitmask;
    const SimdUInt8x16 t1 = simdEqualZero(simdLoad16(bytes64 + 16)) & bitmask;
    const SimdUInt8x16 t2 = simdEqualZero(simdLoad16(bytes64 + 32)) & bitmask;
    const SimdUInt8x16 t3 = simdEqualZero(simdLoad16(bytes64 + 48)) & bitmask;
    SimdUInt8x16 sum0 = simdPairwiseAdd(t0, t1);
    SimdUInt8x16 sum1 = simdPairwiseAdd(t2, t3);
    sum0 = simdPairwiseAdd(sum0, sum1);
    sum0 = simdPairwiseAdd(sum0, sum0);
    return ~simdLow64(sum0);
#else
    if constexpr (std::endian::native == std::endian::little)
    {
        /// Compiles to `vpcmpeqb` plus `vpmovmskb` at `x86-64-v3`, and to a single `vptestmb`
        /// plus `kmovq` at `x86-64-v4`.
        using ByteVector = UInt8 __attribute__((ext_vector_type(64)));
        using BitMask = bool __attribute__((ext_vector_type(64)));
        static_assert(sizeof(BitMask) == sizeof(UInt64), "A lane of `BitMask` must be one bit");

        ByteVector bytes;
        __builtin_memcpy(&bytes, bytes64, sizeof(bytes));

        /// Converting to `bool` lanes is `!= 0`; a comparison would depend on `-faltivec-src-compat` on PowerPC.
        const BitMask mask = __builtin_convertvector(bytes, BitMask);

        return std::bit_cast<UInt64>(mask);
    }
    else
    {
        /// A bitcast of a vector of bits to an integer follows the endianness of the target, so on
        /// a big-endian machine the branch above puts the first byte in the most significant bit.
        UInt64 res = 0;
        for (size_t i = 0; i < 64; ++i)
            res |= static_cast<UInt64>(0 == bytes64[i]) << i;
        return ~res;
    }
#endif
}

/// Counts how many bytes of `filt` are greater than zero.
size_t countBytesInFilter(const UInt8 * filt, size_t start, size_t end);
size_t countBytesInFilter(IColumn::FilterView filt);
size_t countBytesInFilterWithNull(IColumn::FilterView filt, const UInt8 * null_map, size_t start, size_t end);

/// Returns vector with num_columns elements. vector[i] is the count of i values in selector.
/// Selector must contain values from 0 to num_columns - 1. NOTE: this is not checked.
VectorWithMemoryTracking<size_t> countColumnsSizeInSelector(size_t num_columns, IColumn::SelectorView selector);

/// Returns true, if the memory contains only zeros.
bool memoryIsZero(const void * data, size_t start, size_t end);
bool memoryIsByte(const void * data, size_t start, size_t end, uint8_t byte);

/// Returns the first element that is greater than the next one, as `std::adjacent_find` with `std::greater` does,
/// or `end` if there is none.
template <typename T>
const T * findFirstDecrease(const T * begin, const T * end)
{
    static constexpr size_t block_size = 1024;
    const T * block_begin = begin;
    while (end - block_begin >= 2)
    {
        /// Consecutive blocks share an element, to compare the pair across them.
        const T * block_end = static_cast<size_t>(end - block_begin) > block_size ? block_begin + block_size : end;
        bool decreases = false;
        for (const T * it = block_begin + 1; it < block_end; ++it)
            decreases |= it[-1] > it[0];
        if (decreases)
            return std::adjacent_find(block_begin, block_end, std::greater<>());
        block_begin = block_end - 1;
    }
    return end;
}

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
    const PaddedPODArray<T> * getIndexesData(const IColumn & indexes);
}

/// Check limit <= indexes->size() and call column.indexImpl(const PaddedPodArray<Type> & indexes, UInt64 limit).
template <typename Column>
ColumnPtr selectIndexImpl(const Column & column, const IColumn & indexes, size_t limit)
{
    if (limit == 0)
        limit = indexes.size();

    if (indexes.size() < limit)
        throwIndexesSizeTooSmall(indexes.size(), limit);

    if (const auto * data_uint8 = detail::getIndexesData<UInt8>(indexes))
        return column.template indexImpl<UInt8>(*data_uint8, limit);
    if (const auto * data_uint16 = detail::getIndexesData<UInt16>(indexes))
        return column.template indexImpl<UInt16>(*data_uint16, limit);
    if (const auto * data_uint32 = detail::getIndexesData<UInt32>(indexes))
        return column.template indexImpl<UInt32>(*data_uint32, limit);
    if (const auto * data_uint64 = detail::getIndexesData<UInt64>(indexes))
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
