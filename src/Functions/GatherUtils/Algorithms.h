#pragma once

#include <base/arithmeticOverflow.h>
#include <base/types.h>
#include <base/sanitizer_defs.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Functions/GatherUtils/Sources.h>
#include <Functions/GatherUtils/Sinks.h>
#include <Core/AccurateComparison.h>
#include <Interpreters/CancellationBudget.h>
#include <Functions/GatherUtils/GatherUtils.h>
#include <Functions/GatherUtils/sliceEqualElements.h>
#include <Functions/GatherUtils/sliceHasImplAnyAll.h>
#include <Common/PaddedSpan.h>

#include <optional>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace DB::GatherUtils
{

inline constexpr size_t MAX_ARRAY_SIZE = 1 << 30;


/// Methods to copy Slice to Sink, overloaded for various combinations of types.

template <typename T>
void writeSlice(const NumericArraySlice<T> & slice, NumericArraySink<T> & sink)
{
    sink.elements.resize(sink.current_offset + slice.size);
    memcpySmallAllowReadWriteOverflow15(&sink.elements[sink.current_offset], slice.data, slice.size * sizeof(T));
    sink.current_offset += slice.size;
}

template <typename T, typename U>
void writeSlice(const NumericArraySlice<T> & slice, NumericArraySink<U> & sink)
{
    using NativeU = NativeType<U>;

    sink.elements.resize(sink.current_offset + slice.size);
    for (size_t i = 0; i < slice.size; ++i)
    {
        const auto & src = slice.data[i];
        auto & dst = sink.elements[sink.current_offset];

        if constexpr (is_over_big_int<T> || is_over_big_int<U>)
        {
            if constexpr (is_decimal<T>)
                dst = static_cast<NativeU>(src.value);
            else
                dst = static_cast<NativeU>(src);
        }
        else
            dst = static_cast<NativeU>(src);

        ++sink.current_offset;
    }
}

inline ALWAYS_INLINE void writeSlice(const StringSource::Slice & slice, StringSink & sink)
{
    sink.elements.resize(sink.current_offset + slice.size);
    memcpySmallAllowReadWriteOverflow15(&sink.elements[sink.current_offset], slice.data, slice.size);
    sink.current_offset += slice.size;
}

inline ALWAYS_INLINE void writeSlice(const StringSource::Slice & slice, FixedStringSink & sink)
{
    memcpySmallAllowReadWriteOverflow15(&sink.elements[sink.current_offset], slice.data, slice.size);
}

/// Assuming same types of underlying columns for slice and sink if (ArraySlice, ArraySink) is (GenericArraySlice, GenericArraySink).
inline ALWAYS_INLINE void writeSlice(const GenericArraySlice & slice, GenericArraySink & sink)
{
    if (slice.elements->structureEquals(sink.elements))
    {
        sink.elements.insertRangeFrom(*slice.elements, slice.begin, slice.size);
        sink.current_offset += slice.size;
    }
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Function writeSlice expects same column types for GenericArraySlice and GenericArraySink.");
}

template <typename T>
inline ALWAYS_INLINE void writeSlice(const GenericArraySlice & slice, NumericArraySink<T> & sink)
{
    sink.elements.resize(sink.current_offset + slice.size);
    for (size_t i = 0; i < slice.size; ++i)
    {
        Field field;
        slice.elements->get(slice.begin + i, field);
        sink.elements.push_back(applyVisitor(FieldVisitorConvertToNumber<T>(), field));
    }
    sink.current_offset += slice.size;
}

template <typename T>
inline ALWAYS_INLINE void writeSlice(const NumericArraySlice<T> & slice, GenericArraySink & sink)
{
    for (size_t i = 0; i < slice.size; ++i)
    {
        if constexpr (is_decimal<T>)
        {
            DecimalField field(T(slice.data[i]), 0); /// TODO: Decimal scale
            sink.elements.insert(field);
        }
        else
        {
            Field field = T(slice.data[i]);
            sink.elements.insert(field);
        }
    }
    sink.current_offset += slice.size;
}

template <typename Slice, typename ArraySink>
inline ALWAYS_INLINE void writeSlice(const NullableSlice<Slice> & slice, NullableArraySink<ArraySink> & sink)
{
    sink.null_map.resize(sink.current_offset + slice.size);

    if (slice.size == 1) /// Always true for ValueSlice.
        sink.null_map[sink.current_offset] = *slice.null_map;
    else
        memcpySmallAllowReadWriteOverflow15(&sink.null_map[sink.current_offset], slice.null_map, slice.size * sizeof(UInt8));

    writeSlice(static_cast<const Slice &>(slice), static_cast<ArraySink &>(sink));
}

template <typename Slice, typename ArraySink>
inline ALWAYS_INLINE void writeSlice(const Slice & slice, NullableArraySink<ArraySink> & sink)
{
    sink.null_map.resize(sink.current_offset + slice.size);

    if (slice.size == 1) /// Always true for ValueSlice.
        sink.null_map[sink.current_offset] = 0;
    else if (slice.size)
        memset(&sink.null_map[sink.current_offset], 0, slice.size * sizeof(UInt8));

    writeSlice(slice, static_cast<ArraySink &>(sink));
}


template <typename T, typename U>
void writeSlice(const NumericValueSlice<T> & slice, NumericArraySink<U> & sink)
{
    sink.elements.resize(sink.current_offset + 1);
    sink.elements[sink.current_offset] = slice.value;
    ++sink.current_offset;
}

/// Assuming same types of underlying columns for slice and sink if (ArraySlice, ArraySink) is (GenericValueSlice, GenericArraySink).
inline ALWAYS_INLINE void writeSlice(const GenericValueSlice & slice, GenericArraySink & sink)
{
    if (slice.elements->structureEquals(sink.elements))
    {
        sink.elements.insertFrom(*slice.elements, slice.position);
        ++sink.current_offset;
    }
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Function writeSlice expects same column types for GenericValueSlice and GenericArraySink.");
}

template <typename T>
inline ALWAYS_INLINE void writeSlice(const GenericValueSlice & slice, NumericArraySink<T> & sink)
{
    sink.elements.resize(sink.current_offset + 1);

    Field field;
    slice.elements->get(slice.position, field);
    sink.elements.push_back(applyVisitor(FieldVisitorConvertToNumber<T>(), field));
    ++sink.current_offset;
}

template <typename T>
inline ALWAYS_INLINE void writeSlice(const NumericValueSlice<T> & slice, GenericArraySink & sink)
{
    Field field = T(slice.value);
    sink.elements.insert(field);
    ++sink.current_offset;
}


template <typename SourceA, typename SourceB, typename Sink>
void NO_INLINE concat(SourceA && src_a, SourceB && src_b, Sink && sink)
{
    size_t size_to_reserve = 0;
    if (!common::addOverflow(src_a.getSizeForReserve(), src_b.getSizeForReserve(), size_to_reserve))
        sink.reserve(size_to_reserve);

    while (!src_a.isEnd())
    {
        writeSlice(src_a.getWhole(), sink);
        writeSlice(src_b.getWhole(), sink);

        sink.next();
        src_a.next();
        src_b.next();
    }
}

template <typename Source, typename Sink>
void concat(const VectorWithMemoryTracking<std::unique_ptr<IArraySource>> & array_sources, Sink && sink)
{
    size_t sources_num = array_sources.size();
    VectorWithMemoryTracking<char> is_const(sources_num);

    auto check_and_get_size_to_reserve = [] (auto source, IArraySource * array_source)
    {
        if (source == nullptr)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Concat function expected {} or {} but got {}",
                            demangle(typeid(Source).name()), demangle(typeid(ConstSource<Source>).name()),
                            demangle(typeid(*array_source).name()));
        return source->getSizeForReserve();
    };

    size_t size_to_reserve = 0;
    bool size_overflow = false;
    for (size_t i = 0; i < sources_num; ++i)
    {
        const auto & source = array_sources[i];
        is_const[i] = source->isConst();
        const size_t source_size = is_const[i]
            ? check_and_get_size_to_reserve(typeid_cast<ConstSource<Source> *>(source.get()), source.get())
            : check_and_get_size_to_reserve(typeid_cast<Source *>(source.get()), source.get());
        size_overflow |= common::addOverflow(size_to_reserve, source_size, size_to_reserve);
    }

    /// Only elements that take no memory (`Tuple()`, `Nothing`) can overflow the sum, and their sink refuses such a result.
    if (!size_overflow)
        sink.reserve(size_to_reserve);

    auto write_next = [& sink] (auto source)
    {
        writeSlice(source->getWhole(), sink);
        source->next();
    };

    while (!sink.isEnd())
    {
        for (size_t i = 0; i < sources_num; ++i)
        {
            const auto & source = array_sources[i];
            if (is_const[i])
                write_next(static_cast<ConstSource<Source> *>(source.get()));
            else
                write_next(static_cast<Source *>(source.get()));
        }
        sink.next();
    }
}

template <typename Sink>
void NO_INLINE concat(StringSources & sources, Sink && sink)
{
    while (!sink.isEnd())
    {
        for (auto & source : sources)
        {
            writeSlice(source->getWhole(), sink);
            source->next();
        }
        sink.next();
    }
}


template <typename Source, typename Sink>
void NO_INLINE sliceFromLeftConstantOffsetUnbounded(Source && src, Sink && sink, size_t offset)
{
    while (!src.isEnd())
    {
        writeSlice(src.getSliceFromLeft(offset), sink);
        sink.next();
        src.next();
    }
}

template <typename Source, typename Sink>
NO_SANITIZE_UNSIGNED_OVERFLOW
void NO_INLINE sliceFromLeftConstantOffsetBounded(Source && src, Sink && sink, size_t offset, ssize_t length)
{
    while (!src.isEnd())
    {
        ssize_t size = length;
        if (size < 0)
            size += static_cast<ssize_t>(src.getElementSize()) - offset;

        if (size > 0)
            writeSlice(src.getSliceFromLeft(offset, size), sink);

        sink.next();
        src.next();
    }
}

template <typename Source, typename Sink>
void NO_INLINE sliceFromRightConstantOffsetUnbounded(Source && src, Sink && sink, size_t offset)
{
    while (!src.isEnd())
    {
        writeSlice(src.getSliceFromRight(offset), sink);
        sink.next();
        src.next();
    }
}

template <typename Source, typename Sink>
NO_SANITIZE_UNSIGNED_OVERFLOW
void NO_INLINE sliceFromRightConstantOffsetBounded(Source && src, Sink && sink, size_t offset, ssize_t length)
{
    while (!src.isEnd())
    {
        ssize_t size = length;
        if (size < 0)
            size += offset;

        if (size > 0)
            writeSlice(src.getSliceFromRight(offset, size), sink);

        sink.next();
        src.next();
    }
}

template <typename Source, typename Sink>
NO_SANITIZE_UNSIGNED_OVERFLOW
void NO_INLINE sliceDynamicOffsetUnbounded(Source && src, Sink && sink, const IColumn & offset_column)
{
    const bool is_null = offset_column.onlyNull();
    const auto * nullable = typeid_cast<const ColumnNullable *>(&offset_column);
    std::optional<NullMapView> null_map;
    if (nullable)
        null_map = nullable->tryGetNullMapData();
    const IColumn * nested_column = nullable ? &nullable->getNestedColumn() : &offset_column;

    while (!src.isEnd())
    {
        auto row_num = src.rowNum();
        bool has_offset = !is_null && !(null_map && (*null_map)[row_num]);
        Int64 offset = has_offset ? nested_column->getInt(row_num) : 1;

        if (offset != 0)
        {
            typename std::decay_t<Source>::Slice slice;

            if (offset > 0)
                slice = src.getSliceFromLeft(offset - 1);
            else
                slice = src.getSliceFromRight(common::negateIgnoreOverflow(static_cast<UInt64>(offset)));

            writeSlice(slice, sink);
        }

        sink.next();
        src.next();
    }
}


template <bool inverse, typename Source, typename Sink>
NO_SANITIZE_UNSIGNED_OVERFLOW
static void sliceDynamicOffsetBoundedImpl(Source && src, Sink && sink, const IColumn * offset_column, const IColumn * length_column)
{
    const bool is_offset_null = !offset_column || offset_column->onlyNull();
    std::optional<NullMapView> offset_null_map;
    const IColumn * offset_nested_column = nullptr;

    if (!is_offset_null)
    {
        const auto * offset_nullable = typeid_cast<const ColumnNullable *>(offset_column);
        if (offset_nullable)
            offset_null_map = offset_nullable->tryGetNullMapData();
        offset_nested_column = offset_nullable ? &offset_nullable->getNestedColumn() : offset_column;
    }

    const bool is_length_null = !length_column || length_column->onlyNull();
    std::optional<NullMapView> length_null_map;
    const IColumn * length_nested_column = nullptr;

    if (!is_length_null)
    {
        const auto * length_nullable = typeid_cast<const ColumnNullable *>(length_column);
        if (length_nullable)
            length_null_map = length_nullable->tryGetNullMapData();
        length_nested_column = length_nullable ? &length_nullable->getNestedColumn() : length_column;
    }

    while (!src.isEnd())
    {
        size_t row_num = src.rowNum();
        bool has_offset = !is_offset_null && !(offset_null_map && (*offset_null_map)[row_num]);
        bool has_length = !is_length_null && !(length_null_map && (*length_null_map)[row_num]);
        Int64 offset = has_offset ? offset_nested_column->getInt(row_num) : 1;
        Int64 size = has_length ? length_nested_column->getInt(row_num) : static_cast<Int64>(src.getElementSize());

        if (size < 0)
        {
            /// Compute in 128 bits and saturate: a negative length reaching past the start gives an empty slice
            /// instead of an overflow error.
            Int128 adjustment = offset > 0
                ? static_cast<Int128>(src.getElementSize()) - (static_cast<Int128>(offset) - 1)
                : -static_cast<Int128>(offset);
            Int128 new_size = static_cast<Int128>(size) + adjustment;
            size = new_size < 0 ? 0 : new_size > std::numeric_limits<Int64>::max() ? std::numeric_limits<Int64>::max() : static_cast<Int64>(new_size);
        }

        if (offset != 0 && size > 0)
        {
            typename std::decay_t<Source>::Slice slice;

            if (offset > 0)
            {
                if constexpr (inverse)
                    slice = src.getSliceFromRight(UInt64(size) + UInt64(offset) - 1, size);
                else
                    slice = src.getSliceFromLeft(UInt64(offset) - 1, size);
            }
            else
            {
                if constexpr (inverse)
                    slice = src.getSliceFromLeft(-UInt64(offset), size);
                else
                    slice = src.getSliceFromRight(-UInt64(offset), size);
            }

            writeSlice(slice, sink);
        }

        sink.next();
        src.next();
    }
}


template <typename Source, typename Sink>
void NO_INLINE sliceDynamicOffsetBounded(Source && src, Sink && sink, const IColumn & offset_column, const IColumn & length_column)
{
    sliceDynamicOffsetBoundedImpl<false>(std::forward<Source>(src), std::forward<Sink>(sink), &offset_column, &length_column);
}

/// Similar to above, but with no offset.
template <typename Source, typename Sink>
void NO_INLINE sliceFromLeftDynamicLength(Source && src, Sink && sink, const IColumn & length_column)
{
    sliceDynamicOffsetBoundedImpl<false>(std::forward<Source>(src), std::forward<Sink>(sink), nullptr, &length_column);
}

template <typename Source, typename Sink>
void NO_INLINE sliceFromRightDynamicLength(Source && src, Sink && sink, const IColumn & length_column)
{
    sliceDynamicOffsetBoundedImpl<true>(std::forward<Source>(src), std::forward<Sink>(sink), nullptr, &length_column);
}


template <typename SourceA, typename SourceB, typename Sink>
void NO_INLINE conditional(SourceA && src_a, SourceB && src_b, Sink && sink, PaddedSpan<const UInt8> condition)
{
    sink.reserve(std::max(src_a.getSizeForReserve(), src_b.getSizeForReserve()));

    const UInt8 * cond_pos = condition.data();
    const UInt8 * cond_end = cond_pos + condition.size();

    while (cond_pos < cond_end)
    {
        if (*cond_pos)
            writeSlice(src_a.getWhole(), sink);
        else
            writeSlice(src_b.getWhole(), sink);

        src_a.next();
        src_b.next();

        ++cond_pos;
        sink.next();
    }
}


template <typename T>
bool insliceEqualElements(const NumericArraySlice<T> & first [[maybe_unused]],
                          size_t first_ind [[maybe_unused]],
                          size_t second_ind [[maybe_unused]])
{
    if constexpr (is_decimal<T>)
        return accurate::equalsOp(first.data[first_ind].value, first.data[second_ind].value);
    else
        return accurate::equalsOp(first.data[first_ind], first.data[second_ind]);
}
inline ALWAYS_INLINE bool insliceEqualElements(const GenericArraySlice & first, size_t first_ind, size_t second_ind)
{
    return first.elements->compareAt(first_ind + first.begin, second_ind + first.begin, *first.elements, -1) == 0;
}

/// `insliceEqualElements` as a function object, for the templates of the search algorithms.
struct InsliceEqualElements
{
    template <typename SliceType>
    ALWAYS_INLINE bool operator()(const SliceType & slice, size_t first_ind, size_t second_ind) const
    {
        return insliceEqualElements(slice, first_ind, second_ind);
    }
};

template <
    ArraySearchType search_type,
    typename FirstSliceType,
    typename SecondSliceType,
    typename IsEqual>
bool sliceHasImplStartsEndsWith(const FirstSliceType & first, const SecondSliceType & second, const UInt8 * first_null_map, const UInt8 * second_null_map)
{
    const bool has_first_null_map = first_null_map != nullptr;
    const bool has_second_null_map = second_null_map != nullptr;

    if (first.size < second.size)
        return false;

    size_t first_index = (search_type == ArraySearchType::StartsWith) ? 0 : first.size - second.size;
    for (size_t second_index = 0; second_index < second.size; ++second_index, ++first_index)
    {
        const bool is_first_null = has_first_null_map && first_null_map[first_index];
        const bool is_second_null = has_second_null_map && second_null_map[second_index];
        if (is_first_null != is_second_null)
            return false;
        if (!is_first_null && !is_second_null && !IsEqual{}(first, second, first_index, second_index))
            return false;
    }
    return true;
}

/// For details of Knuth-Morris-Pratt string matching algorithm see
/// https://en.wikipedia.org/wiki/Knuth%E2%80%93Morris%E2%80%93Pratt_algorithm.
/// A "prefix-function" is defined as: i-th element is the length of the longest of all prefixes that end in i-th position
template <typename SliceType, typename EqualityFunc>
VectorWithMemoryTracking<size_t> buildKMPPrefixFunction(const SliceType & pattern, const EqualityFunc & isEqualFunc)
{
    VectorWithMemoryTracking<size_t> result(pattern.size);
    result[0] = 0;

    for (size_t i = 1; i < pattern.size; ++i)
    {
        result[i] = 0;
        for (size_t length = i; length > 0;)
        {
            length = result[length - 1];
            if (isEqualFunc(pattern, i, length))
            {
                result[i] = length + 1;
                break;
            }
        }
    }

    return result;
}


template < typename FirstSliceType,
           typename SecondSliceType,
           typename IsEqual,
           typename IsEqualUnary>
bool sliceHasImplSubstr(const FirstSliceType & first, const SecondSliceType & second, const UInt8 * first_null_map, const UInt8 * second_null_map)
{
    if (second.size == 0)
        return true;

    if (first.size < second.size)
        return false;

    const bool has_first_null_map = first_null_map != nullptr;
    const bool has_second_null_map = second_null_map != nullptr;

    VectorWithMemoryTracking<size_t> prefix_function;
    if (has_second_null_map)
    {
        prefix_function = buildKMPPrefixFunction(second,
                [null_map = second_null_map](const SecondSliceType & pattern, size_t i, size_t j)
                {
                    return !!null_map[i] == !!null_map[j] && (!!null_map[i] || IsEqualUnary{}(pattern, i, j));
                });
    }
    else
    {
        prefix_function = buildKMPPrefixFunction(second,
                [](const SecondSliceType & pattern, size_t i, size_t j) { return IsEqualUnary{}(pattern, i, j); });
    }

    size_t first_cur = 0;
    size_t second_cur = 0;
    while (first_cur < first.size && second_cur < second.size)
    {
        const bool is_first_null = has_first_null_map && first_null_map[first_cur];
        const bool is_second_null = has_second_null_map && second_null_map[second_cur];

        const bool cond_both_null_match = is_first_null && is_second_null;
        const bool cond_both_not_null = !is_first_null && !is_second_null;
        if (cond_both_null_match || (cond_both_not_null && IsEqual{}(first, second, first_cur, second_cur)))
        {
            ++first_cur;
            ++second_cur;
        }
        else if (second_cur > 0)
        {
            second_cur = prefix_function[second_cur - 1];
        }
        else
        {
            ++first_cur;
        }
    }

    return second_cur == second.size;
}


template <
    ArraySearchType search_type,
    typename FirstSliceType,
    typename SecondSliceType,
    typename IsEqual,
    typename IsEqualSecond>
bool sliceHasImpl(const FirstSliceType & first, const SecondSliceType & second, const UInt8 * first_null_map, const UInt8 * second_null_map)
{
    if constexpr (search_type == ArraySearchType::Substr)
        return sliceHasImplSubstr<FirstSliceType, SecondSliceType, IsEqual, IsEqualSecond>(first, second, first_null_map, second_null_map);
    else if constexpr (search_type == ArraySearchType::StartsWith || search_type == ArraySearchType::EndsWith)
        return sliceHasImplStartsEndsWith<search_type, FirstSliceType, SecondSliceType, IsEqual>(first, second, first_null_map, second_null_map);
    else
        return sliceHasImplAnyAll<search_type, FirstSliceType, SecondSliceType, IsEqual>(first, second, first_null_map, second_null_map);
}

template <ArraySearchType search_type, typename T, typename U>
bool sliceHas(const NumericArraySlice<T> & first, const NumericArraySlice<U> & second)
{
    return sliceHasImpl<search_type, NumericArraySlice<T>, NumericArraySlice<U>, SliceEqualElements, InsliceEqualElements>(
        first, second, nullptr, nullptr);
}

template <ArraySearchType search_type>
bool sliceHas(const GenericArraySlice & first, const GenericArraySlice & second)
{
    /// Generic arrays should have the same type in order to use column.compareAt(...)
    if (!first.elements->structureEquals(*second.elements))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Function sliceHas expects same column types for slices.");

    return sliceHasImpl<search_type, GenericArraySlice, GenericArraySlice, SliceEqualElements, InsliceEqualElements>(
        first, second, nullptr, nullptr);
}

template <ArraySearchType search_type, typename U>
bool sliceHas(const GenericArraySlice & /*first*/, const NumericArraySlice<U> & /*second*/)
{
    return false;
}

template <ArraySearchType search_type, typename T>
bool sliceHas(const NumericArraySlice<T> & /*first*/, const GenericArraySlice & /*second*/)
{
    return false;
}

template <ArraySearchType search_type, typename FirstArraySlice, typename SecondArraySlice>
bool sliceHas(const FirstArraySlice & first, const NullableSlice<SecondArraySlice> & second)
{
    return sliceHasImpl<search_type, FirstArraySlice, SecondArraySlice, SliceEqualElements, InsliceEqualElements>(
        first, second, nullptr, second.null_map);
}

template <ArraySearchType search_type, typename FirstArraySlice, typename SecondArraySlice>
bool sliceHas(const NullableSlice<FirstArraySlice> & first, const SecondArraySlice & second)
{
    return sliceHasImpl<search_type, FirstArraySlice, SecondArraySlice, SliceEqualElements, InsliceEqualElements>(
        first, second, first.null_map, nullptr);
}

template <ArraySearchType search_type, typename FirstArraySlice, typename SecondArraySlice>
bool sliceHas(const NullableSlice<FirstArraySlice> & first, const NullableSlice<SecondArraySlice> & second)
{
    return sliceHasImpl<search_type, FirstArraySlice, SecondArraySlice, SliceEqualElements, InsliceEqualElements>(
        first, second, first.null_map, second.null_map);
}

template <ArraySearchType search_type, typename FirstSource, typename SecondSource>
void NO_INLINE arrayAllAny(FirstSource && first, SecondSource && second, UInt8 * result, size_t size)
{
    for (UInt8 * result_end = result + size; result < result_end; ++result)
    {
        *result = static_cast<UInt8>(sliceHas<search_type>(first.getWhole(), second.getWhole()));
        first.next();
        second.next();
    }
}

template <typename T>
size_t valueBytes(const NumericValueSlice<T> &) { return sizeof(T); }

/// `rangeBytes` of a column that wraps others, from its components.
size_t wrappedRangeBytes(const IColumn & column, size_t begin, size_t end);

/// The sum of `byteSizeAt` over rows [begin, end), without visiting each element of fixed-size, string or array data.
inline size_t rangeBytes(const IColumn & column, size_t begin, size_t end)
{
    if (column.valuesHaveFixedSize())
        return (end - begin) * column.sizeOfValueIfFixed();
    const ssize_t before_begin = static_cast<ssize_t>(begin) - 1;
    const ssize_t before_end = static_cast<ssize_t>(end) - 1;
    if (const auto * strings = typeid_cast<const ColumnString *>(&column))
        return (end - begin) * sizeof(ColumnString::Offset) + strings->getOffsets()[before_end] - strings->getOffsets()[before_begin];
    if (const auto * array = typeid_cast<const ColumnArray *>(&column))
        return (end - begin) * sizeof(ColumnArray::Offset)
            + rangeBytes(array->getData(), array->getOffsets()[before_begin], array->getOffsets()[before_end]);
    return wrappedRangeBytes(column, begin, end);
}

inline size_t valueBytes(const GenericValueSlice & slice) { return rangeBytes(*slice.elements, slice.position, slice.position + 1); }

template <typename Slice>
size_t valueBytes(const NullableSlice<Slice> & slice) { return valueBytes(static_cast<const Slice &>(slice)) + 1; }

template <typename T>
size_t averageValueBytes(const NumericValueSource<T> &) { return sizeof(T); }

inline size_t averageValueBytes(const GenericValueSource & source)
{
    return source.column->byteSize() / std::max<size_t>(1, source.column->size());
}

template <typename Base>
size_t averageValueBytes(const NullableValueSource<Base> & source) { return averageValueBytes(static_cast<const Base &>(source)) + 1; }

template <typename Source>
constexpr bool is_const_source = false;

template <typename Base>
constexpr bool is_const_source<ConstSource<Base>> = true;

/// Fewer copies of a non-constant value are priced by the average value of its column: the size of a value can cost
/// more to compute than to copy the value.
constexpr size_t min_copies_to_price_value = 16;

template <typename ValueSource, typename Sink>
NO_INLINE void writeValueRepeatedlyChunked(
    ValueSource && value_source, Sink && sink, size_t count, size_t units_per_value, CancellationBudget & budget)
{
    const size_t max_chunk = std::max<size_t>(1, CancellationBudget::units_per_check / units_per_value);
    while (count > 0)
    {
        size_t chunk = std::min(count, max_chunk);
        for (size_t i = 0; i < chunk; ++i)
            writeSlice(value_source.getWhole(), sink);
        budget.chargeUnits(chunk * units_per_value);
        count -= chunk;
    }
}

/// `average_units_per_value` is 0 until the first fill.
template <typename ValueSource, typename Sink>
ALWAYS_INLINE void writeValueRepeatedly(
    ValueSource && value_source, Sink && sink, size_t count, size_t & average_units_per_value, CancellationBudget & budget)
{
    if (count == 0)
        return;
    if (average_units_per_value == 0)
        average_units_per_value = 1 + averageValueBytes(value_source) / CancellationBudget::bytes_per_unit;
    size_t units_per_value = average_units_per_value;
    if (!is_const_source<std::remove_cvref_t<ValueSource>> && count >= min_copies_to_price_value)
        units_per_value = 1 + valueBytes(value_source.getWhole()) / CancellationBudget::bytes_per_unit;
    if (count * units_per_value > CancellationBudget::units_per_check)
    {
        writeValueRepeatedlyChunked(value_source, sink, count, units_per_value, budget);
        return;
    }
    for (size_t i = 0; i < count; ++i)
        writeSlice(value_source.getWhole(), sink);
    budget.chargeUnits(count * units_per_value);
}

[[noreturn]] inline NO_INLINE void throwTooLargeArraySize(size_t size)
{
    throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large array size: {}, maximum: {}", size, MAX_ARRAY_SIZE);
}

/// `resizeDynamicSize` and `resizeConstantSize` are not inlined into their callers, which are specific to the type
/// of the sink: the code of these functions is the same for the element types of the same size, and the linker
/// keeps one copy of identical functions. For the same reason they throw the exception in a separate function:
/// the linker does not merge the functions that have exception tables.
template <typename ArraySource, typename ValueSource, typename Sink>
NO_SANITIZE_UNSIGNED_OVERFLOW
void NO_INLINE resizeDynamicSize(
    ArraySource && array_source, ValueSource && value_source, Sink && sink, const IColumn & size_column, CancellationBudget & budget)
{
    const auto * size_nullable = typeid_cast<const ColumnNullable *>(&size_column);
    const UInt8 * size_null_map = size_nullable ? size_nullable->getNullMapRawDataOrZeros() : nullptr;
    const IColumn * size_nested_column = size_nullable ? &size_nullable->getNestedColumn() : &size_column;
    size_t average_units_per_value = 0;

    while (!sink.isEnd())
    {
        size_t row_num = array_source.rowNum();
        bool has_size = !size_null_map || size_null_map[row_num];

        if (has_size)
        {
            auto size = size_nested_column->getInt(row_num);
            auto array_size = array_source.getElementSize();

            if (size >= 0)
            {
                size_t length = static_cast<size_t>(size);
                if (length > MAX_ARRAY_SIZE)
                    throwTooLargeArraySize(length);

                if (array_size <= length)
                {
                    writeSlice(array_source.getWhole(), sink);
                    writeValueRepeatedly(value_source, sink, length - array_size, average_units_per_value, budget);
                }
                else
                    writeSlice(array_source.getSliceFromLeft(0, length), sink);
            }
            else
            {
                size_t length = common::negateIgnoreOverflow(static_cast<size_t>(size));
                if (length > MAX_ARRAY_SIZE)
                    throwTooLargeArraySize(length);

                if (array_size <= length)
                {
                    writeValueRepeatedly(value_source, sink, length - array_size, average_units_per_value, budget);
                    writeSlice(array_source.getWhole(), sink);
                }
                else
                    writeSlice(array_source.getSliceFromRight(length, length), sink);
            }
        }
        else
            writeSlice(array_source.getWhole(), sink);

        value_source.next();
        array_source.next();
        sink.next();
    }
}

template <typename ArraySource, typename ValueSource, typename Sink>
void NO_INLINE resizeConstantSize(
    ArraySource && array_source, ValueSource && value_source, Sink && sink, const ssize_t size, CancellationBudget & budget)
{
    size_t average_units_per_value = 0;
    while (!sink.isEnd())
    {
        auto array_size = array_source.getElementSize();

        if (size >= 0)
        {
            size_t length = static_cast<size_t>(size);
            if (length > MAX_ARRAY_SIZE)
                throwTooLargeArraySize(length);

            if (array_size <= length)
            {
                writeSlice(array_source.getWhole(), sink);
                writeValueRepeatedly(value_source, sink, length - array_size, average_units_per_value, budget);
            }
            else
                writeSlice(array_source.getSliceFromLeft(0, length), sink);
        }
        else
        {
            size_t length = common::negateIgnoreOverflow(static_cast<size_t>(size));
            if (length > MAX_ARRAY_SIZE)
                throwTooLargeArraySize(length);

            if (array_size <= length)
            {
                writeValueRepeatedly(value_source, sink, length - array_size, average_units_per_value, budget);
                writeSlice(array_source.getWhole(), sink);
            }
            else
                writeSlice(array_source.getSliceFromRight(length, length), sink);
        }

        value_source.next();
        array_source.next();
        sink.next();
    }
}

}
