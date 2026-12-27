#include <Columns/IColumn.h>
#include <Columns/ColumnVector.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <Common/HashTable/HashSet.h>
#include <Common/TargetSpecific.h>
#include <base/simd_intrinsics.h>
#include <array>
#include <bit>
#include <cstring>
#include <optional>
#include <Columns/ColumnsCommon.h>

#if USE_X86_64_MULTITARGET_CODE
#include <immintrin.h>
#endif


namespace DB
{

namespace
{
    /// Converting to `bool` lanes is `!= 0`; a comparison would depend on `-faltivec-src-compat` on PowerPC.
    /// The helpers take vectors by reference, because by value they change the ABI without AVX-512 (clang 21 `-Wpsabi`),
    /// and `min_vector_width` keeps their callers in 512-bit registers with AVX-512.
    ALWAYS_INLINE __attribute__((min_vector_width(512))) BoolVectorType<64> isNonZero(const UInt8x64 & bytes)
    {
        return SIMD::nonZero(bytes);
    }
}

size_t countBytesInFilter(const UInt8 * filt, size_t start, size_t end)
{
    if (start == end)
        return 0;

    chassert(start <= end);
    chassert(filt != nullptr);

    /// In theory, `filt` should only contain zeros and ones, but every byte that is not zero
    /// counts as set, so a filter holding other values is still counted consistently.

    const UInt8 * pos = filt + start;
    const UInt8 * end_pos = filt + end;

    size_t count = SIMD::countLanesInBlocks(pos, end_pos, [](const UInt8 * block)
    {
        UInt8x64 bytes;
        SIMD::load(bytes, block);
        return isNonZero(bytes);
    });

    for (; pos < end_pos; ++pos)
        count += *pos != 0;

    return count;
}

size_t countBytesInFilter(IColumn::FilterView filt)
{
    return countBytesInFilter(filt.data(), 0, filt.size());
}

size_t countBytesInFilterWithNull(IColumn::FilterView filt, const UInt8 * null_map, size_t start, size_t end)
{
    if (start == end)
        return 0;

    chassert(start <= end);
    chassert(filt.data() != nullptr);
    chassert(null_map != nullptr);

    /// As above, any byte of `filt` that is not zero counts as set.

    const UInt8 * pos = filt.data() + start;
    const UInt8 * null_pos = null_map + start;
    const UInt8 * end_pos = filt.data() + end;

    size_t count = SIMD::countLanesInBlocks(pos, end_pos, [&](const UInt8 * block)
    {
        UInt8x64 bytes;
        UInt8x64 nulls;
        SIMD::load(bytes, block);
        SIMD::load(nulls, null_pos);
        null_pos += 64;
        return isNonZero(bytes) & ~isNonZero(nulls);
    });

    for (; pos < end_pos; ++pos, ++null_pos)
        count += (*pos != 0 && *null_pos == 0);

    return count;
}

DECLARE_X86_ICELAKE_SPECIFIC_CODE(
inline void combineFiltersImpl(UInt8 * first_begin, const UInt8 * first_end, const UInt8 * second_begin)
{
    constexpr size_t AVX512_VEC_SIZE_IN_BYTES = 64;

    while (static_cast<size_t>(first_end - first_begin) >= AVX512_VEC_SIZE_IN_BYTES)
    {
        UInt64 mask = bytes64MaskToBits64Mask(first_begin);
        __m512i src = _mm512_loadu_si512(reinterpret_cast<void *>(first_begin));
        __m512i dst = _mm512_mask_expandloadu_epi8(src, static_cast<__mmask64>(mask), reinterpret_cast<const void *>(second_begin));
        _mm512_storeu_si512(reinterpret_cast<void *>(first_begin), dst);

        first_begin += AVX512_VEC_SIZE_IN_BYTES;
        second_begin += std::popcount(mask);
    }

    for (/* empty */; first_begin < first_end; ++first_begin)
    {
        if (*first_begin)
        {
            *first_begin = *second_begin;
            ++second_begin;
        }
    }
}
)

/* For each 8-bit mask of non-zero bytes of the first filter, `combine_filters_expand_table` holds a byte shuffle control
 * that moves the next bytes of the second filter to the set positions. The control byte 0x80 yields zero for both
 * `pshufb` (high bit set) and `tbl` (index out of range), also after adding up to 8 to it.
 *
 * Do not replace this with `_pdep_u64`: it is microcoded on AMD Zen 1 and Zen 2, where it is slower than the scalar loop.
 *
 * The shuffle is `SIMD::shuffleBytes` (`pshufb` or `tbl`). Other targets keep the scalar loop: a per-lane
 * `source[control[i]]` loop in place of the shuffle is ~2x slower (the table layout also assumes little-endian).
 *
 * Both filters have the padding of `PaddedPODArray`, so loading 16 bytes at `second_begin` is safe near the end.
 */
#if defined(__SSSE3__) || CH_SIMD_ARM
static constexpr auto combine_filters_expand_table = []
{
    std::array<UInt64, 256> table{};
    for (size_t mask = 0; mask < 256; ++mask)
    {
        UInt64 source_index = 0;
        for (size_t i = 0; i < 8; ++i)
        {
            if ((mask >> i) & 1)
            {
                table[mask] |= source_index << (8 * i);
                ++source_index;
            }
            else
                table[mask] |= static_cast<UInt64>(0x80) << (8 * i);
        }
    }
    return table;
}();

inline void combineFiltersImpl(UInt8 * first_begin, const UInt8 * first_end, const UInt8 * second_begin)
{
    while (first_end - first_begin >= 64)
    {
        UInt64 mask = bytes64MaskToBits64Mask(first_begin);
        for (size_t i = 0; i < 4; ++i, mask >>= 16)
        {
            UInt64 low = mask & 0xFF;
            UInt64 high = (mask >> 8) & 0xFF;
            /// The second half takes its bytes after the ones taken by the first half.
            UInt64x2 control = {
                combine_filters_expand_table[low],
                combine_filters_expand_table[high] + static_cast<UInt64>(std::popcount(low)) * 0x0101010101010101ULL};

            UInt8x16 source;
            SIMD::load(source, second_begin);
            SIMD::store(first_begin, SIMD::shuffleBytes(source, __builtin_bit_cast(UInt8x16, control)));

            first_begin += 16;
            second_begin += std::popcount(mask & 0xFFFF);
        }
    }

    for (/* empty */; first_begin < first_end; ++first_begin)
    {
        if (*first_begin)
        {
            *first_begin = *second_begin;
            ++second_begin;
        }
    }
}
#endif

void combineFiltersInPlace(IColumn::Filter & first, IColumn::FilterView second)
{
    const auto * second_data = second.data();

#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
    {
        TargetSpecific::x86_64_icelake::combineFiltersImpl(first.begin(), first.end(), second_data);
    }
    else
#endif
    {
#if defined(__SSSE3__) || CH_SIMD_ARM
        combineFiltersImpl(first.begin(), first.end(), second_data);
#else
        for (auto & val : first)
        {
            if (val)
            {
                val = *second_data;
                ++second_data;
            }
        }
#endif
    }
}

VectorWithMemoryTracking<size_t> countColumnsSizeInSelector(size_t num_columns, IColumn::SelectorView selector)
{
    VectorWithMemoryTracking<size_t> counts(num_columns);
    for (auto idx : selector)
        ++counts[idx];

    return counts;
}

bool memoryIsByte(const void * data, size_t start, size_t end, uint8_t byte)
{
    size_t size = end - start;
    if (size == 0)
        return true;
    const auto * ptr = reinterpret_cast<const uint8_t *>(data) + start;
    return *ptr == byte && memcmp(ptr, ptr + 1, size - 1) == 0;
}

bool memoryIsZero(const void * data, size_t start, size_t end)
{
    return memoryIsByte(data, start, end, 0x0);
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int PARAMETER_OUT_OF_BOUND;
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
}

void throwIndexesSizeTooSmall(size_t indexes_size, size_t limit)
{
    throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH,
        "Size of indexes ({}) is less than required ({})", indexes_size, limit);
}

void throwUnsupportedIndexesColumnType(const std::string & name)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Indexes column for IColumn::select must be ColumnUInt, got {}", name);
}

NO_INLINE void throwInsertRangeFromOutOfBound(std::string_view column_name, size_t start, size_t length, size_t size)
{
    throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND,
        "Parameters start = {}, length = {} are out of bound in {}::insertRangeFrom method (size = {})",
        start, length, column_name, size);
}


namespace
{
    /// Implementation details of filterArraysImpl function, used as template parameter.
    /// Allow to build or not to build offsets array.

    struct ResultOffsetsBuilder
    {
        IColumn::Offsets & res_offsets;
        IColumn::Offset current_src_offset = 0;

        explicit ResultOffsetsBuilder(IColumn::Offsets * res_offsets_) : res_offsets(*res_offsets_) {}

        void reserve(ssize_t result_size_hint, size_t src_size)
        {
            res_offsets.reserve_exact(result_size_hint > 0 ? result_size_hint : src_size);
        }

        void insertOne(size_t array_size)
        {
            current_src_offset += array_size;
            res_offsets.push_back(current_src_offset);
        }

        template <size_t SIMD_BYTES>
        void insertChunk(
            const IColumn::Offset * src_offsets_pos,
            bool first,
            IColumn::Offset chunk_offset,
            size_t chunk_size)
        {
            const auto offsets_size_old = res_offsets.size();
            res_offsets.resize(offsets_size_old + SIMD_BYTES);
            memcpy(&res_offsets[offsets_size_old], src_offsets_pos, SIMD_BYTES * sizeof(IColumn::Offset));

            if (!first)
            {
                /// difference between current and actual offset
                const auto diff_offset = chunk_offset - current_src_offset;

                if (diff_offset > 0)
                {
                    auto * res_offsets_pos = &res_offsets[offsets_size_old];

                    /// adjust offsets
                    for (size_t i = 0; i < SIMD_BYTES; ++i)
                        res_offsets_pos[i] -= diff_offset;
                }
            }
            current_src_offset += chunk_size;
        }
    };

    struct NoResultOffsetsBuilder
    {
        explicit NoResultOffsetsBuilder(IColumn::Offsets *) {}
        void reserve(ssize_t, size_t) {}
        void insertOne(size_t) {}

        template <size_t SIMD_BYTES>
        void insertChunk(
            const IColumn::Offset *,
            bool,
            IColumn::Offset,
            size_t)
        {
        }
    };

    struct InPlaceResultOffsetsBuilder
    {
        IColumn::Offset * res_offsets;
        IColumn::Offset current_src_offset = 0;
        size_t size = 0;

        explicit InPlaceResultOffsetsBuilder(IColumn::Offset * res_offsets_) : res_offsets(res_offsets_) {}

        void insertOne(size_t array_size)
        {
            current_src_offset += array_size;
            res_offsets[size] = current_src_offset;
            ++size;
        }

        template <size_t SIMD_BYTES>
        void insertChunk(
            const IColumn::Offset * src_offsets_pos,
            IColumn::Offset chunk_offset,
            size_t chunk_size)
        {
            /// difference between current and actual offset
            const auto diff_offset = chunk_offset - current_src_offset;

            memmove(&res_offsets[size], src_offsets_pos, SIMD_BYTES * sizeof(IColumn::Offset));

            if (diff_offset)
            {
                /// adjust offsets
                for (size_t i = 0; i < SIMD_BYTES; ++i)
                    res_offsets[size + i] -= diff_offset;
            }

            size += SIMD_BYTES;
            current_src_offset += chunk_size;
        }
    };

    template <typename T, typename ResultOffsetsBuilder>
    void filterArraysImplGeneric(
        PaddedSpan<const T> src_elems, IColumn::OffsetsView src_offsets,
        PaddedPODArray<T> & res_elems, IColumn::Offsets * res_offsets,
        IColumn::FilterView filt, ssize_t result_size_hint)
    {
        const size_t size = src_offsets.size();
        if (size != filt.size())
            throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), size);

        ResultOffsetsBuilder result_offsets_builder(res_offsets);

        if (result_size_hint)
        {
            result_offsets_builder.reserve(result_size_hint, size);

            if (result_size_hint < 0)
                res_elems.reserve_exact(src_elems.size());
            else if (result_size_hint < 1000000000 && src_elems.size() < 1000000000)    /// Avoid overflow.
                res_elems.reserve_exact((result_size_hint * src_elems.size() + size - 1) / size);
        }

        const UInt8 * filt_pos = filt.data();
        const auto * filt_end = filt_pos + size;

        const auto * offsets_pos = src_offsets.data();
        const auto * offsets_begin = offsets_pos;

        /// copy array ending at *end_offset_ptr
        const auto copy_array = [&] (const IColumn::Offset * offset_ptr)
        {
            const auto arr_offset = offset_ptr[-1];
            const auto arr_size = *offset_ptr - arr_offset;

            result_offsets_builder.insertOne(arr_size);

            const auto elems_size_old = res_elems.size();
            res_elems.resize(elems_size_old + arr_size);
            memcpy(&res_elems[elems_size_old], &src_elems[arr_offset], arr_size * sizeof(T));
        };

        /** A slightly more optimized version.
        * Based on the assumption that often pieces of consecutive values
        *  completely pass or do not pass the filter.
        * Therefore, we will optimistically check the parts of `SIMD_BYTES` values.
        */
        static constexpr size_t SIMD_BYTES = 64;
        const auto * filt_end_aligned = filt_pos + size / SIMD_BYTES * SIMD_BYTES;

        while (filt_pos < filt_end_aligned)
        {
            uint64_t mask = bytes64MaskToBits64Mask(filt_pos);

            if (0xffffffffffffffff == mask)
            {
                /// SIMD_BYTES consecutive rows pass the filter
                const auto first = offsets_pos == offsets_begin;

                const auto chunk_offset = offsets_pos[-1];
                const auto chunk_size = offsets_pos[SIMD_BYTES - 1] - chunk_offset;

                result_offsets_builder.template insertChunk<SIMD_BYTES>(offsets_pos, first, chunk_offset, chunk_size);

                /// copy elements for SIMD_BYTES arrays at once
                const auto elems_size_old = res_elems.size();
                res_elems.resize(elems_size_old + chunk_size);
                memcpy(&res_elems[elems_size_old], &src_elems[chunk_offset], chunk_size * sizeof(T));
            }
            else
            {
                while (mask)
                {
                    size_t index = std::countr_zero(mask);
                    copy_array(offsets_pos + index);
                    mask = mask & (mask - 1);
                }
            }

            filt_pos += SIMD_BYTES;
            offsets_pos += SIMD_BYTES;
        }

        while (filt_pos < filt_end)
        {
            if (*filt_pos)
                copy_array(offsets_pos);

            ++filt_pos;
            ++offsets_pos;
        }
    }
}


template <typename T>
void filterArraysImpl(
    PaddedSpan<const T> src_elems, IColumn::OffsetsView src_offsets,
    PaddedPODArray<T> & res_elems, IColumn::Offsets & res_offsets,
    IColumn::FilterView filt, ssize_t result_size_hint)
{
    return filterArraysImplGeneric<T, ResultOffsetsBuilder>(src_elems, src_offsets, res_elems, &res_offsets, filt, result_size_hint);
}

template <typename T>
void filterArraysImplInPlace(
    PaddedPODArray<T> & elems, IColumn::Offsets & offsets,
    IColumn::FilterView filt)
{
    const size_t size = offsets.size();
    if (size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), size);

    const UInt8 * filt_pos = filt.data();
    const auto * filt_end = filt_pos + size;

    auto * offsets_pos = offsets.data();
    auto * elem_pos = elems.data();
    size_t res_elems_size = 0;

    InPlaceResultOffsetsBuilder result_offsets_builder(offsets_pos);

    const auto copy_array_inplace = [&] (const IColumn::Offset * offset_ptr)
    {
        const auto arr_offset = offset_ptr[-1];
        const auto arr_size = *offset_ptr - arr_offset;

        result_offsets_builder.insertOne(arr_size);

        memmove(&elem_pos[res_elems_size], &elem_pos[arr_offset], arr_size * sizeof(T));

        res_elems_size += arr_size;
    };

    /** A slightly more optimized version.
    * Based on the assumption that often pieces of consecutive values
    *  completely pass or do not pass the filter.
    * Therefore, we will optimistically check the parts of `SIMD_BYTES` values.
    */
    static constexpr size_t SIMD_BYTES = 64;
    const auto * filt_end_aligned = filt_pos + size / SIMD_BYTES * SIMD_BYTES;

    while (filt_pos < filt_end_aligned)
    {
        uint64_t mask = bytes64MaskToBits64Mask(filt_pos);

        if (0xffffffffffffffff == mask)
        {
            /// SIMD_BYTES consecutive rows pass the filter
            const auto chunk_offset = offsets_pos[-1];
            const auto chunk_size = offsets_pos[SIMD_BYTES - 1] - chunk_offset;

            result_offsets_builder.insertChunk<SIMD_BYTES>(offsets_pos, chunk_offset, chunk_size);

            /// copy elements for SIMD_BYTES arrays at once
            memmove(&elem_pos[res_elems_size], &elem_pos[chunk_offset], chunk_size * sizeof(T));

            res_elems_size += chunk_size;
        }
        else
        {
            while (mask)
            {
                size_t index = std::countr_zero(mask);
                copy_array_inplace(offsets_pos + index);
                mask = mask & (mask - 1);
            }
        }

        filt_pos += SIMD_BYTES;
        offsets_pos += SIMD_BYTES;
    }

    while (filt_pos < filt_end)
    {
        if (*filt_pos)
            copy_array_inplace(offsets_pos);

        ++filt_pos;
        ++offsets_pos;
    }

    /// Resize to actual sizes
    elems.resize_assume_reserved(res_elems_size);
    offsets.resize_assume_reserved(result_offsets_builder.size);
}

template <typename T>
void filterArraysImplOnlyData(
    PaddedSpan<const T> src_elems, IColumn::OffsetsView src_offsets,
    PaddedPODArray<T> & res_elems,
    IColumn::FilterView filt, ssize_t result_size_hint)
{
    return filterArraysImplGeneric<T, NoResultOffsetsBuilder>(src_elems, src_offsets, res_elems, nullptr, filt, result_size_hint);
}


/// Explicit instantiations - not to place the implementation of the function above in the header file.
#define INSTANTIATE(TYPE) \
template void filterArraysImpl<TYPE>( \
    PaddedSpan<const TYPE>, IColumn::OffsetsView, \
    PaddedPODArray<TYPE> &, IColumn::Offsets &, \
    IColumn::FilterView, ssize_t); \
template void filterArraysImplOnlyData<TYPE>( \
    PaddedSpan<const TYPE>, IColumn::OffsetsView, \
    PaddedPODArray<TYPE> &, \
    IColumn::FilterView, ssize_t); \
template void filterArraysImplInPlace<TYPE>( \
    PaddedPODArray<TYPE> &, IColumn::Offsets &, \
    IColumn::FilterView);

INSTANTIATE(UInt8)
INSTANTIATE(UInt16)
INSTANTIATE(UInt32)
INSTANTIATE(UInt64)
INSTANTIATE(UInt128)
INSTANTIATE(UInt256)
INSTANTIATE(UInt512)
INSTANTIATE(Int8)
INSTANTIATE(Int16)
INSTANTIATE(Int32)
INSTANTIATE(Int64)
INSTANTIATE(Int128)
INSTANTIATE(Int256)
INSTANTIATE(Int512)
INSTANTIATE(BFloat16)
INSTANTIATE(Float32)
INSTANTIATE(Float64)
INSTANTIATE(Decimal32)
INSTANTIATE(Decimal64)
INSTANTIATE(Decimal128)
INSTANTIATE(Decimal256)
INSTANTIATE(Decimal512)

#undef INSTANTIATE

namespace detail
{
    template <typename T>
    std::optional<PaddedSpan<const T>> getIndexesData(const IColumn & indexes)
    {
        auto * column = typeid_cast<const ColumnVector<T> *>(&indexes);
        if (column)
            return column->getData();

        return std::nullopt;
    }

    template std::optional<PaddedSpan<const UInt8>> getIndexesData<UInt8>(const IColumn & indexes);
    template std::optional<PaddedSpan<const UInt16>> getIndexesData<UInt16>(const IColumn & indexes);
    template std::optional<PaddedSpan<const UInt32>> getIndexesData<UInt32>(const IColumn & indexes);
    template std::optional<PaddedSpan<const UInt64>> getIndexesData<UInt64>(const IColumn & indexes);
}

size_t getLimitForPermutation(size_t column_size, size_t perm_size, size_t limit)
{
    if (limit == 0)
        limit = column_size;
    else
        limit = std::min(column_size, limit);

    if (perm_size < limit)
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH,
            "Size of permutation ({}) is less than required ({})", perm_size, limit);

    return limit;
}


}
