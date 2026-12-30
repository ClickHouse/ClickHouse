#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/transformEndianness.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/Hash.h>
#include <Common/RadixSort.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>

#include <Core/DecimalFunctions.h>
#include <Core/TypeId.h>

#include <IO/Operators.h>
#include <IO/WriteHelpers.h>

#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnMemoryHolder.h>
#include <Columns/CompressBlock.h>
#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <Columns/findEqualRangeEndOfValuesAssumeSorted.h>
#include <Columns/IColumnImpl.h>
#include <Columns/MaskOperations.h>
#include <Columns/RadixSortHelper.h>


#include <Processors/Transforms/ColumnGathererTransform.h>

#include <base/TypeName.h>
#include <base/sort.h>

#include <algorithm>

#if USE_EMBEDDED_COMPILER
#include <DataTypes/Native.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
}

template <is_decimal T>
const char * ColumnDecimal<T>::getFamilyName() const
{
    return TypeName<T>.data();
}

template <is_decimal T>
TypeIndex ColumnDecimal<T>::getDataType() const
{
    return TypeToTypeIndex<T>;
}

template <is_decimal T>
std::span<char> ColumnDecimal<T>::insertRawUninitialized(size_t count)
{
    size_t start = data.size();
    data.resize(start + count);
    return {reinterpret_cast<char *>(data.data() + start), count * sizeof(T)};
}


template <is_decimal T>
#if !defined(DEBUG_OR_SANITIZER_BUILD)
int ColumnDecimal<T>::compareAt(size_t n, size_t m, const IColumn & rhs_, int) const
#else
int ColumnDecimal<T>::doCompareAt(size_t n, size_t m, const IColumn & rhs_, int) const
#endif
{
    auto & other = static_cast<const Self &>(rhs_);
    const T & a = data[n];
    const T & b = other.data[m];

    if (scale == other.scale)
        return a > b ? 1 : (a < b ? -1 : 0);
    return decimalLess<T>(b, a, other.scale, scale) ? 1 : (decimalLess<T>(a, b, scale, other.scale) ? -1 : 0);
}

template <is_decimal T>
Int64 ColumnDecimal<T>::compareTrackAt(size_t n, size_t m, const IColumn & rhs_, int) const
{
    const auto & other = assert_cast<const Self &>(rhs_);
    const T * lhs_data = data.data();
    const T * rhs_data = other.data.data();
    const T a = lhs_data[n];
    const T b = rhs_data[m];
    static constexpr size_t linear_probe = 16;

    /// The scale dispatch is hoisted out of the run search; same-scale probes are native comparisons.
    if (scale == other.scale)
        return compareTrackAtImpl(
            a > b ? 1 : (a < b ? -1 : 0),
            n, m, data.size(), other.data.size(), linear_probe,
            [&](size_t row) { return lhs_data[row] < b; },
            [&](size_t row) { return rhs_data[row] < a; });

    return compareTrackAtImpl(
        decimalLess<T>(b, a, other.scale, scale) ? 1 : (decimalLess<T>(a, b, scale, other.scale) ? -1 : 0),
        n, m, data.size(), other.data.size(), linear_probe,
        [&](size_t row) { return decimalLess<T>(lhs_data[row], b, scale, other.scale); },
        [&](size_t row) { return decimalLess<T>(rhs_data[row], a, other.scale, scale); });
}

#if USE_EMBEDDED_COMPILER

template <is_decimal T>
bool ColumnDecimal<T>::isComparatorCompilable() const
{
    return std::is_integral_v<NativeT>;
}

template <is_decimal T>
llvm::Value * ColumnDecimal<T>::compileComparator(llvm::IRBuilderBase & builder, llvm::Value * lhs, llvm::Value * rhs, llvm::Value *) const
{
    if constexpr (std::is_integral_v<NativeT>)
        return compileIntegerComparator(builder, lhs, rhs, std::is_signed_v<NativeT>);
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Method compileComparator is not supported for type {}", TypeName<T>);
}

#endif

template <is_decimal T>
size_t ColumnDecimal<T>::getEqualRangeEndAssumeSorted(size_t begin, size_t end, int) const
{
    static_assert(sizeof(T) == sizeof(NativeT));
    return findEqualRangeEndOfValuesAssumeSorted<NativeT>(data.data(), begin, end);
}

template <is_decimal T>
Float64 ColumnDecimal<T>::getFloat64(size_t n) const
{
    return DecimalUtils::convertTo<Float64>(data[n], scale);
}

template <is_decimal T>
void ColumnDecimal<T>::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings *)
{
    T dec{};
    readBinaryLittleEndian(dec, in);
    data.push_back(std::move(dec));
}

template <is_decimal T>
UInt64 ColumnDecimal<T>::get64(size_t n) const
{
    if constexpr (sizeof(T) > sizeof(UInt64))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method get64 is not supported for {}", getFamilyName());
    else
        return static_cast<NativeT>(data[n]);
}

template <is_decimal T>
void ColumnDecimal<T>::updateHashWithValue(size_t n, SipHash & hash) const
{
    hash.update(data[n].value);
}

template <is_decimal T>
void ColumnDecimal<T>::updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const
{
    /// Value by value on big-endian platforms, so that the hash is the same as on little-endian ones.
    if constexpr (std::endian::native == std::endian::big)
    {
        for (size_t i = begin; i < end; ++i)
            updateHashWithValue(i, hash);
    }
    else
        hash.update(reinterpret_cast<const char *>(&data[begin]), (end - begin) * sizeof(T));
}

/// Finalized per-row CRC32C hash of a decimal value (seeded with `WEAK_HASH32_INITIAL_VALUE`).
/// Accesses `.value` directly to avoid `wide::integer` implicit-conversion constraints; `intHashCRC32`
/// consumes the whole native word (folding 64-bit words for 128/256-bit decimals).
template <is_decimal T>
static inline UInt32 weakHashDecimalValue32(const T & v) noexcept
{
    return static_cast<UInt32>(intHashCRC32(v.value, WEAK_HASH32_INITIAL_VALUE));
}

template <is_decimal T>
void ColumnDecimal<T>::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    /// CRC32C is a hardware dependency chain with no packed form, so SIMD multi-versioning
    /// would not vectorise; keep a plain scalar loop. See IColumn::computeHashInto.
    const T * src = data.data() + row_begin;
    const size_t n = row_end - row_begin;
    if (initial)
        for (size_t i = 0; i < n; ++i)
            hash_out[i] = weakHashDecimalValue32(src[i]);
    else
        for (size_t i = 0; i < n; ++i)
            hash_out[i] = combineWeakHash32(weakHashDecimalValue32(src[i]), hash_out[i]);
}

template <is_decimal T>
void ColumnDecimal<T>::updateHashFast(SipHash & hash) const
{
    hash.update(reinterpret_cast<const char *>(data.data()), size() * sizeof(data[0]));
}

template <is_decimal T>
void ColumnDecimal<T>::getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                    size_t limit, int, IColumn::Permutation & res) const
{
    auto comparator_ascending = [this](size_t lhs, size_t rhs) { return data[lhs] < data[rhs]; };
    auto comparator_ascending_stable = [this](size_t lhs, size_t rhs)
    {
        if (unlikely(data[lhs] == data[rhs]))
            return lhs < rhs;

        return data[lhs] < data[rhs];
    };
    auto comparator_descending = [this](size_t lhs, size_t rhs) { return data[lhs] > data[rhs]; };
    auto comparator_descending_stable = [this](size_t lhs, size_t rhs)
    {
        if (unlikely(data[lhs] == data[rhs]))
            return lhs < rhs;

        return data[lhs] > data[rhs];
    };

    size_t data_size = data.size();
    res.resize_exact(data_size);

    if (limit >= data_size)
        limit = 0;

    iota(res.data(), data_size, IColumn::Permutation::value_type(0));

    if constexpr (is_arithmetic_v<NativeT> && !is_big_int_v<NativeT>)
    {
        if (!limit)
        {
            /// A case for radix sort
            /// LSD RadixSort is stable

            bool reverse = direction == IColumn::PermutationSortDirection::Descending;
            bool ascending = direction == IColumn::PermutationSortDirection::Ascending;
            bool sort_is_stable = stability == IColumn::PermutationSortStability::Stable;

            /// TODO: LSD RadixSort is currently not stable if direction is descending
            bool use_radix_sort = (sort_is_stable && ascending) || !sort_is_stable;

            /// Thresholds on size. Lower threshold is arbitrary. Upper threshold is chosen by the type for histogram counters.
            if (data_size >= 256 && data_size <= std::numeric_limits<UInt32>::max() && use_radix_sort)
            {
                iota(res.data(), data_size, IColumn::Permutation::value_type(0));

                bool try_sort = false;

                if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
                    try_sort = trySort(res.begin(), res.end(), comparator_ascending);
                else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
                    try_sort = trySort(res.begin(), res.end(), comparator_ascending_stable);
                else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
                    try_sort = trySort(res.begin(), res.end(), comparator_descending);
                else
                    try_sort = trySort(res.begin(), res.end(), comparator_descending_stable);

                if (try_sort)
                    return;

                PaddedPODArray<ValueWithIndex<NativeT>> pairs(data_size);
                for (UInt32 i = 0; i < static_cast<UInt32>(data_size); ++i)
                    pairs[i] = {data[i].value, i};

                RadixSort<RadixSortTraits<NativeT>>::executeLSD(pairs.data(), data_size, reverse, res.data());
                return;
            }
        }
    }

    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        this->getPermutationImpl(limit, res, comparator_ascending, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        this->getPermutationImpl(limit, res, comparator_ascending_stable, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        this->getPermutationImpl(limit, res, comparator_descending, DefaultSort(), DefaultPartialSort());
    else
        this->getPermutationImpl(limit, res, comparator_descending_stable, DefaultSort(), DefaultPartialSort());
}

template <is_decimal T>
void ColumnDecimal<T>::updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                        size_t limit, int, IColumn::Permutation & res, EqualRanges & equal_ranges) const
{
    auto comparator_descending = [this](size_t lhs, size_t rhs) { return data[lhs] > data[rhs]; };
    auto comparator_descending_stable = [this](size_t lhs, size_t rhs)
    {
        if (unlikely(data[lhs] == data[rhs]))
            return lhs < rhs;

        return data[lhs] > data[rhs];
    };

    auto comparator_ascending = [this](size_t lhs, size_t rhs) { return data[lhs] < data[rhs]; };
    auto comparator_ascending_stable = [this](size_t lhs, size_t rhs)
    {
        if (unlikely(data[lhs] == data[rhs]))
            return lhs < rhs;

        return data[lhs] < data[rhs];
    };
    auto equals_comparator = [this](size_t lhs, size_t rhs) { return data[lhs] == data[rhs]; };
    auto sort = [&](auto begin, auto end, auto pred)
    {
        bool reverse = direction == IColumn::PermutationSortDirection::Descending;
        bool ascending = direction == IColumn::PermutationSortDirection::Ascending;
        bool sort_is_stable = stability == IColumn::PermutationSortStability::Stable;

        /// TODO: LSD RadixSort is currently not stable if direction is descending
        bool use_radix_sort = (sort_is_stable && ascending) || !sort_is_stable;
        size_t size = end - begin;

        if (size >= 256 && size <= std::numeric_limits<UInt32>::max() && use_radix_sort)
        {
            /// `trySort` can reorder equal values even when it returns false.
            /// Stable radix sorting must preserve the incoming order within equal ranges.
            if (!sort_is_stable && trySort(begin, end, pred))
                return;

            PaddedPODArray<ValueWithIndex<NativeT>> pairs(size);
            size_t index = 0;

            for (auto * it = begin; it != end; ++it)
            {
                pairs[index] = {data[*it].value, static_cast<UInt32>(*it)};
                ++index;
            }

            RadixSort<RadixSortTraits<NativeT>>::executeLSD(pairs.data(), size, reverse, begin);
            return;
        }

        ::sort(begin, end, pred);
    };
    auto partial_sort = [](auto begin, auto mid, auto end, auto pred) { ::partial_sort(begin, mid, end, pred); };

    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
    {
        this->updatePermutationImpl(
            limit, res, equal_ranges,
            comparator_ascending,
            equals_comparator, sort, partial_sort);
    }
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
    {
        this->updatePermutationImpl(
            limit, res, equal_ranges,
            comparator_ascending_stable,
            equals_comparator, sort, partial_sort);
    }
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
    {
        this->updatePermutationImpl(
            limit, res, equal_ranges,
            comparator_descending,
            equals_comparator, sort, partial_sort);
    }
    else
    {
        this->updatePermutationImpl(
            limit, res, equal_ranges,
            comparator_descending_stable,
            equals_comparator, sort, partial_sort);
    }
}

template <is_decimal T>
size_t ColumnDecimal<T>::estimateCardinalityInPermutedRange(IColumn::PermutationView permutation, const EqualRange & equal_range) const
{
    const size_t range_size = equal_range.size();
    if (range_size <= 1)
        return range_size;

    /// TODO use sampling if the range is too large (e.g. 16k elements, but configurable)
    HashSet<T> elements;
    for (size_t i = equal_range.from; i < equal_range.to; ++i)
    {
        size_t permuted_i = permutation[i];
        elements.insert(data[permuted_i]);
    }
    return elements.size();
}

template <is_decimal T>
void ColumnDecimal<T>::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const IColumn::Options &options) const
{
    if (options.notFull(name_buf))
        name_buf << FieldVisitorToString()(data[n], scale);
}

template <is_decimal T>
ColumnPtr ColumnDecimal<T>::permute(IColumn::PermutationView perm, size_t limit) const
{
    return permuteImpl(*this, perm, limit);
}

template <is_decimal T>
MutableColumnPtr ColumnDecimal<T>::cloneResized(size_t size) const
{
    auto res = this->create(0, scale);

    if (size > 0)
    {
        auto & new_col = static_cast<Self &>(*res);
        new_col.data.resize_exact(size);

        size_t count = std::min(this->size(), size);

        memcpy(new_col.data.data(), data.data(), count * sizeof(data[0]));

        if (size > count)
        {
            void * tail = &new_col.data[count];
            memset(tail, 0, (size - count) * sizeof(T));
        }
    }

    return res;
}

template <is_decimal T>
bool ColumnDecimal<T>::tryInsert(const Field & x)
{
    DecimalField<T> value;
    if (!x.tryGet<DecimalField<T>>(value) || value.getScale() != scale)
        return false;
    data.push_back(value);
    return true;
}

template <is_decimal T>
void ColumnDecimal<T>::insertData(const char * src, size_t /*length*/)
{
    T tmp{};
    memcpy(&tmp, src, sizeof(T));
    data.emplace_back(tmp);
}

template <is_decimal T>
#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnDecimal<T>::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnDecimal<T>::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    const ColumnDecimal & src_vec = assert_cast<const ColumnDecimal &>(src);

    if (start > src_vec.data.size() || length > src_vec.data.size() - start)
        throwInsertRangeFromOutOfBound("ColumnDecimal<T>", start, length, src_vec.data.size());

    size_t old_size = data.size();
    data.resize(old_size + length);

    memcpy(data.data() + old_size, &src_vec.data[start], length * sizeof(data[0]));
}

template <is_decimal T>
ColumnPtr ColumnDecimal<T>::sliceImpl(size_t start, size_t length, const IColumn & owner) const
{
    if (start > data.size() || length > data.size() - start)
        throwSliceOutOfBound("ColumnDecimal<T>", start, length, data.size());

    if (start == 0 && length == data.size() && &owner == this)
        return this->getPtr();

    auto res = this->create(0, scale);
    borrowRangeOfColumnArray(res->data, data, start, length, owner);
    return res;
}

template <is_decimal T>
void ColumnDecimal<T>::insertFromEither(
    const IColumn & src_true, bool src_true_is_const, const IColumn & src_false, bool src_false_is_const, IColumn::FilterView condition)
{
    /// The arrays of the sources rather than spans of them: a source can be this column, and it is read after the resize.
    insertFromEitherFixedSize(
        data,
        assert_cast<const Self &>(src_true).data,
        src_true_is_const,
        assert_cast<const Self &>(src_false).data,
        src_false_is_const,
        condition);
}

template <is_decimal T>
ColumnPtr ColumnDecimal<T>::filter(IColumn::FilterView filt, ssize_t result_size_hint) const
{
    size_t size = data.size();
    if (size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), size);

    auto res = this->create(0, scale);
    Container & res_data = res->getData();

    if (result_size_hint)
        res_data.reserve_exact(result_size_hint > 0 ? result_size_hint : size);

    const UInt8 * filt_pos = filt.data();
    const UInt8 * filt_end = filt_pos + size;
    const T * data_pos = data.data();

    /** A slightly more optimized version.
    * Based on the assumption that often pieces of consecutive values
    *  completely pass or do not pass the filter.
    * Therefore, we will optimistically check the parts of `SIMD_BYTES` values.
    */
    static constexpr size_t SIMD_BYTES = 64;
    const UInt8 * filt_end_aligned = filt_pos + size / SIMD_BYTES * SIMD_BYTES;

#if defined(__SSSE3__) || CH_SIMD_ARM
    if constexpr (sizeof(T) <= 8)
        doFilterAlignedShuffle<T, Container, SIMD_BYTES>(filt_pos, filt_end_aligned, data_pos, res_data);
    else
#endif
    {
        while (filt_pos < filt_end_aligned)
        {
            UInt64 mask = bytes64MaskToBits64Mask(filt_pos);

            if (0xffffffffffffffff == mask)
            {
                res_data.insert(data_pos, data_pos + SIMD_BYTES);
            }
            else
            {
                while (mask)
                {
                    size_t index = std::countr_zero(mask);
                    res_data.push_back(data_pos[index]);
                    mask = mask & (mask - 1);
                }
            }

            filt_pos += SIMD_BYTES;
            data_pos += SIMD_BYTES;
        }
    }

    while (filt_pos < filt_end)
    {
        if (*filt_pos)
            res_data.push_back(*data_pos);

        ++filt_pos;
        ++data_pos;
    }

    return res;
}

template <is_decimal T>
void ColumnDecimal<T>::filter(IColumn::FilterView filt)
{
    size_t size = data.size();
    if (size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), size);

    /// The values are moved in place, so they must not be in the memory of another column (see `slice`).
    data.makeOwned();

    const UInt8 * filt_pos = filt.data();
    const UInt8 * filt_end = filt_pos + size;
    const T * data_pos = data.data();
    T * res_data = data.data();
    size_t res_size = 0;

    /** A slightly more optimized version.
    * Based on the assumption that often pieces of consecutive values
    *  completely pass or do not pass the filter.
    * Therefore, we will optimistically check the parts of `SIMD_BYTES` values.
    */
    static constexpr size_t SIMD_BYTES = 64;
    const UInt8 * filt_end_aligned = filt_pos + size / SIMD_BYTES * SIMD_BYTES;

#if defined(__SSSE3__) || CH_SIMD_ARM
    if constexpr (sizeof(T) <= 8)
        res_size = doFilterAlignedShuffleInPlace<T, SIMD_BYTES>(filt_pos, filt_end_aligned, data_pos, res_data);
    else
#endif
    {
        while (filt_pos < filt_end_aligned)
        {
            UInt64 mask = bytes64MaskToBits64Mask(filt_pos);

            if (0xffffffffffffffff == mask)
            {
                memmove(res_data + res_size, data_pos, SIMD_BYTES * sizeof(T));
                res_size += SIMD_BYTES;
            }
            else
            {
                while (mask)
                {
                    size_t index = std::countr_zero(mask);
                    res_data[res_size] = data_pos[index];
                    ++res_size;
                    mask = mask & (mask - 1);
                }
            }

            filt_pos += SIMD_BYTES;
            data_pos += SIMD_BYTES;
        }
    }

    while (filt_pos < filt_end)
    {
        if (*filt_pos)
        {
            res_data[res_size] = *data_pos;
            ++res_size;
        }

        ++filt_pos;
        ++data_pos;
    }

    data.resize_assume_reserved(res_size);
}

template <is_decimal T>
void ColumnDecimal<T>::expand(IColumn::FilterView mask, bool inverted)
{
    expandDataByMask<T>(data, mask, inverted);
}

template <is_decimal T>
ColumnPtr ColumnDecimal<T>::index(const IColumn & indexes, size_t limit) const
{
    return selectIndexImpl(*this, indexes, limit);
}

template <is_decimal T>
ColumnPtr ColumnDecimal<T>::replicate(IColumn::OffsetsView offsets) const
{
    size_t size = data.size();
    if (size != offsets.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of offsets doesn't match size of column.");

    auto res = this->create(0, scale);
    if (size == 0 || offsets.back() == 0)
        return res;

    typename Self::Container & res_data = res->getData();
    res_data.resize_exact(offsets.back());

    const T * src = data.data();
    T * dst = res_data.data();

    IColumn::Offset prev_offset = 0;
    for (size_t i = 0; i < size; ++i)
    {
        size_t count = offsets[i] - prev_offset;
        prev_offset = offsets[i];

        std::fill_n(dst, count, src[i]);
        dst += count;
    }

    return res;
}

template <is_decimal T>
ColumnPtr ColumnDecimal<T>::compress(bool force_compression) const
{
    const size_t data_size = data.size();
    const size_t source_size = data_size * sizeof(T);

    /// Don't compress small blocks.
    if (source_size < 4096) /// A wild guess.
        return ColumnCompressed::wrap(this->getPtr());

    auto compressed = ColumnCompressed::compressBuffer(data.data(), source_size, force_compression);

    if (!compressed)
        return ColumnCompressed::wrap(this->getPtr());

    const size_t compressed_size = compressed->size();
    return ColumnCompressed::create(data_size, compressed_size,
        [my_compressed = std::move(compressed), column_size = data_size, my_scale = this->scale]
        {
            auto res = ColumnDecimal<T>::create(0, my_scale);
            auto & res_data = res->getData();
            res_data.reserve_exact(column_size + (ColumnCompressed::decompress_padding_bytes + sizeof(T) - 1) / sizeof(T));
            res_data.resize(column_size);
            ColumnCompressed::decompressBuffer(
                my_compressed->data(), res_data.data(), my_compressed->size(), column_size * sizeof(T));
            return res;
        });
}

template <is_decimal T>
void ColumnDecimal<T>::getExtremes(Field & min, Field & max, size_t start, size_t end) const
{
    if (start >= end)
    {
        min = NearestFieldType<T>(T(0), scale);
        max = NearestFieldType<T>(T(0), scale);
        return;
    }

    T cur_min = data[start];
    T cur_max = data[start];

    for (size_t i = start + 1; i < end; ++i)
    {
        if (data[i] < cur_min)
            cur_min = data[i];
        else if (data[i] > cur_max)
            cur_max = data[i];
    }

    min = NearestFieldType<T>(cur_min, scale);
    max = NearestFieldType<T>(cur_max, scale);
}

template <is_decimal T>
void ColumnDecimal<T>::updateAt(const IColumn & src, size_t dst_pos, size_t src_pos)
{
    /// Before the view of the source is taken: the source can be this column.
    data.makeOwned();
    const auto & src_data = assert_cast<const Self &>(src).getData();
    data[dst_pos] = src_data[src_pos];
}

template <is_decimal T>
bool ColumnDecimal<T>::hasOnlyTypeDefaults() const
{
    return memoryIsZero(data.data(), 0, data.size() * sizeof(T));
}

template <is_decimal T>
ColumnPtr ColumnDecimal<T>::createWithOffsets(IColumn::OffsetsView offsets, const ColumnConst & column_with_default_value, size_t total_rows, size_t shift) const
{
    if (offsets.size() + shift != size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Incompatible sizes of offsets ({}), shift ({}) and size of column {}", offsets.size(), shift, size());

    auto res = this->create(total_rows, scale);
    auto & res_data = res->getData();

    T default_value = assert_cast<const Self &>(column_with_default_value.getDataColumn()).getElement(0);
    std::fill(res_data.begin(), res_data.end(), default_value);

    for (size_t i = 0; i < offsets.size(); ++i)
    {
        const size_t position = offsets[i];
        if (position >= total_rows) [[unlikely]]
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Offset of a non-default value {} is out of range [0, {})", position, total_rows);
        res_data[position] = data[i + shift];
    }

    return res;
}

template <is_decimal T>
void ColumnDecimal<T>::serializeAsComparable(size_t n, String & out) const
{
    using Native = T::NativeType;
    if constexpr (!std::is_same_v<T, Time64> && (std::is_integral_v<Native> || is_big_int_v<Native>))
    {
        Native value = data[n].value;
        transformEndianness<std::endian::big>(value);
        char * bytes = reinterpret_cast<char *>(&value);
        bytes[0] ^= 0x80;
        out.append(reinterpret_cast<const char *>(&value), sizeof(Native));
    }
    else
    {
        IColumn::serializeAsComparable(n, out);
    }
}

template <is_decimal T>
void ColumnDecimal<T>::batchSerializeAsComparable(
    size_t num_rows,
    VectorWithMemoryTracking<String> & out,
    const IColumn::Permutation * permutation,
    const UInt8 * null_map) const
{
    batchSerializeAsComparableImpl(
        num_rows, out, permutation, null_map,
        [this](size_t src, String & dst) { serializeAsComparable(src, dst); });
}

template class ColumnDecimal<Decimal32>;
template class ColumnDecimal<Decimal64>;
template class ColumnDecimal<Decimal128>;
template class ColumnDecimal<Decimal256>;
template class ColumnDecimal<Decimal512>;
template class ColumnDecimal<DateTime64>;
template class ColumnDecimal<Time64>;

}
