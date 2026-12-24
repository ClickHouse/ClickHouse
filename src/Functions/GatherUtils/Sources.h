#pragma once

#include <cstddef>

#include <base/unaligned.h>

#include <Columns/ColumnVector.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnIndex.h>

#include <Common/typeid_cast.h>
#include <Common/UTF8Helpers.h>
#include <Common/VectorWithMemoryTracking.h>

#include <DataTypes/EnumValues.h>

#include <Functions/GatherUtils/IArraySource.h>
#include <Functions/GatherUtils/IValueSource.h>
#include <Functions/GatherUtils/Slices.h>
#include <Functions/FunctionHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int ILLEGAL_COLUMN;
}

namespace GatherUtils
{
template <typename T> struct NumericArraySink;
struct StringSink;
struct FixedStringSink;
struct GenericArraySink;
template <typename ArraySink> struct NullableArraySink;

template <typename T>
struct NumericArraySource : public ArraySourceImpl<NumericArraySource<T>>
{
    using ColVecType = ColumnVectorOrDecimal<T>;
    using Slice = NumericArraySlice<T>;
    using Column = ColumnArray;

    using SinkType = NumericArraySink<T>;

    const ColVecType & column;
    typename ColVecType::ContainerView elements;
    typename ColumnArray::OffsetsView offsets;

    size_t row_num = 0;
    ColumnArray::Offset prev_offset = 0;

    MutableColumnPtr createValuesColumn()
    {
        return column.cloneEmpty();
    }

    explicit NumericArraySource(const ColumnArray & arr)
        : column(typeid_cast<const ColVecType &>(arr.getData()))
        , elements(typeid_cast<const ColVecType &>(arr.getData()).getData()), offsets(arr.getOffsets())
    {
    }

    void next()
    {
        prev_offset = offsets[row_num];
        ++row_num;
    }

    [[nodiscard]] bool isEnd() const
    {
        return row_num == offsets.size();
    }

    [[nodiscard]] size_t rowNum() const
    {
        return row_num;
    }

    [[nodiscard]] ColumnArray::OffsetsView getOffsets() const override
    {
        return offsets;
    }

    /// Get size for corresponding call or Sink::reserve to reserve memory for elements.
    [[nodiscard]] size_t getSizeForReserve() const override
    {
        return elements.size();
    }

    [[nodiscard]] size_t getColumnSize() const override
    {
        return offsets.size();
    }

    [[nodiscard]] size_t getElementSize() const
    {
        return offsets[row_num] - prev_offset;
    }

    [[nodiscard]] Slice getWhole() const
    {
        return {&elements[prev_offset], offsets[row_num] - prev_offset};
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset >= elem_size)
            return {&elements[prev_offset], 0};
        return {&elements[prev_offset + offset], elem_size - offset};
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset, size_t length) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset >= elem_size)
            return {&elements[prev_offset], 0};
        return {&elements[prev_offset + offset], std::min(length, elem_size - offset)};
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset > elem_size)
            return {&elements[prev_offset], elem_size};
        return {&elements[offsets[row_num] - offset], offset};
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset, size_t length) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset > elem_size)
            return {&elements[prev_offset], length + elem_size > offset ? std::min(elem_size, length + elem_size - offset) : 0};
        return {&elements[offsets[row_num] - offset], std::min(length, offset)};
    }
};


/// The methods can be virtual or not depending on the template parameter. See IStringSource.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wsuggest-override"
#pragma clang diagnostic ignored "-Wsuggest-destructor-override"

/// NOLINTBEGIN(hicpp-use-override, modernize-use-override)

template <typename Base>
struct ConstSource : public Base
{
    using Slice = typename Base::Slice;
    using Column = ColumnConst;

    using SinkType = typename Base::SinkType;

    size_t total_rows;
    size_t row_num = 0;

    explicit ConstSource(const ColumnConst & col_)
        : Base(static_cast<const typename Base::Column &>(col_.getDataColumn()))
        , total_rows(col_.size())
    {
    }

    template <typename ColumnType>
    ConstSource(const ColumnType & col_, size_t total_rows_)
        : Base(col_)
        , total_rows(total_rows_)
    {
    }

    template <typename ColumnType>
    ConstSource(const ColumnType & col_, const UInt8 * null_map_, size_t total_rows_)
        : Base(col_, null_map_)
        , total_rows(total_rows_)
    {
    }

    ConstSource(const ConstSource &) = default;
    virtual ~ConstSource() = default;

    virtual void accept(ArraySourceVisitor & visitor) // override
    {
        if constexpr (std::is_base_of_v<IArraySource, Base>)
            visitor.visit(*this);
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                            "accept(ArraySourceVisitor &) is not implemented for {} because {} "
                            "is not derived from IArraySource",
                            demangle(typeid(ConstSource<Base>).name()), demangle(typeid(Base).name()));
    }

    virtual void accept(ValueSourceVisitor & visitor) // override
    {
        if constexpr (std::is_base_of_v<IValueSource, Base>)
            visitor.visit(*this);
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                            "accept(ValueSourceVisitor &) is not implemented for {} because {} "
                            "is not derived from IValueSource",
                            demangle(typeid(ConstSource<Base>).name()), demangle(typeid(Base).name()));
    }

    void next()
    {
        ++row_num;
    }

    [[nodiscard]] bool isEnd() const
    {
        return row_num == total_rows;
    }

    [[nodiscard]] size_t rowNum() const
    {
        return row_num;
    }

    [[nodiscard]] size_t getSizeForReserve() const
    {
        return total_rows * Base::getSizeForReserve();
    }

    [[nodiscard]] size_t getColumnSize() const
    {
        return total_rows;
    }

    [[nodiscard]] bool isConst() const
    {
        return true;
    }
};

/// NOLINTEND(hicpp-use-override, modernize-use-override)

#pragma clang diagnostic pop


/// ReplicatedSource<Base> makes the pair (nested array column, replication indexes) look like a flat source of logical rows.
/// Base is an array source: NumericArraySource, GenericArraySource, or NullableArraySource
///
/// nested_row: the unreplicated data, a block of 3 array have 3 nested_rows (0, 1, 2)
/// logical_row: a row_index into the column as consumers see it:
///
/// i.e.
///     nested column (3 rows):     A      B  C
///     replication_indexes:        [0, 0, 1, 2, 2, 2]
///     logical view (6 rows):      A  A  B  C  C  C
template <typename Base>
struct ReplicatedSource : public Base
{
    using Slice = typename Base::Slice;
    using SinkType = typename Base::SinkType;
    using Base::row_num;
    using Base::prev_offset;
    using Base::offsets;

    const ColumnIndex & replication_indexes;
    size_t total_rows;
    size_t logical_row = 0;

    template <typename ColumnType>
    ReplicatedSource(const ColumnType & col_, const ColumnIndex & replication_indexes_)
        : Base(col_)
        , replication_indexes(replication_indexes_)
        , total_rows(replication_indexes_.size())
    {
        positionAtCurrentRow();
    }

    template <typename ColumnType>
    ReplicatedSource(const ColumnType & col_, const UInt8 * null_map_, const ColumnIndex & replication_indexes_)
        : Base(col_, null_map_)
        , replication_indexes(replication_indexes_)
        , total_rows(replication_indexes_.size())
    {
        positionAtCurrentRow();
    }

    void accept(ArraySourceVisitor & visitor) override
    {
        visitor.visit(*this);
    }

    void next()
    {
        ++logical_row;
        positionAtCurrentRow();
    }

    [[nodiscard]] bool isEnd() const
    {
        return logical_row == total_rows;
    }

    [[nodiscard]] size_t rowNum() const
    {
        return logical_row;
    }

    [[nodiscard]] size_t getSizeForReserve() const override
    {
        /// A proportional estimate: the exact size would need an extra pass over the indexes.
        size_t nested_rows = offsets.size();
        return nested_rows == 0 ? 0 : Base::getSizeForReserve() / nested_rows * total_rows;
    }

    [[nodiscard]] size_t getColumnSize() const override
    {
        return total_rows;
    }

    [[nodiscard]] bool isReplicated() const override
    {
        return true;
    }

private:
    /// Point the base source at the nested row of the current logical row.
    void positionAtCurrentRow()
    {
        if (logical_row == total_rows)
            return;
        ssize_t nested_row = replication_indexes.getIndexAt(logical_row);
        row_num = nested_row;
        /// `offsets[-1]` is a guaranteed zero (`PaddedPODArray` left padding), same as `ColumnArray::offsetAt`.
        prev_offset = offsets[nested_row - 1];
    }
};

struct StringSource
{
    using Slice = NumericArraySlice<UInt8>;
    using Column = ColumnString;

    using SinkType = StringSink;

    typename ColumnString::CharsView elements;
    typename ColumnString::OffsetsView offsets;

    size_t row_num = 0;
    ColumnString::Offset prev_offset = 0;

    explicit StringSource(const ColumnString & col)
        : elements(col.getChars())
        , offsets(col.getOffsets())
    {
    }

    void next()
    {
        prev_offset = offsets[row_num];
        ++row_num;
    }

    [[nodiscard]] bool isEnd() const
    {
        return row_num == offsets.size();
    }

    [[nodiscard]] size_t rowNum() const
    {
        return row_num;
    }

    [[nodiscard]] size_t getSizeForReserve() const
    {
        return elements.size();
    }

    [[nodiscard]] size_t getElementSize() const
    {
        return offsets[row_num] - prev_offset;
    }

    [[nodiscard]] size_t getColumnSize() const
    {
        return offsets.size();
    }

    [[nodiscard]] Slice getWhole() const
    {
        return {&elements[prev_offset], offsets[row_num] - prev_offset};
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset >= elem_size)
            return {&elements[prev_offset], 0};
        return {&elements[prev_offset + offset], elem_size - offset};
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset, size_t length) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset >= elem_size)
            return {&elements[prev_offset], 0};
        return {&elements[prev_offset + offset], std::min(length, elem_size - offset)};
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset > elem_size)
            return {&elements[prev_offset], elem_size};
        return {&elements[prev_offset + elem_size - offset], offset};
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset, size_t length) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset > elem_size)
            return {&elements[prev_offset], length + elem_size > offset ? std::min(elem_size, length + elem_size - offset) : 0};
        return {&elements[prev_offset + elem_size - offset], std::min(length, offset)};
    }

    [[nodiscard]] ColumnString::CharsView getElements() const { return elements; }
};

/// Treats Enum values as Strings, modeled after StringSource
template <typename EnumDataType>
struct EnumSource
{
    using Column = typename EnumDataType::ColumnType;
    using Slice = NumericArraySlice<UInt8>;

    using SinkType = StringSink;

    typename Column::ContainerView data;
    const EnumDataType & data_type;

    size_t row_num = 0;

    EnumSource(const Column & col, const EnumDataType & data_type_)
        : data(col.getData())
        , data_type(data_type_)
    {
    }

    void next()
    {
        ++row_num;
    }

    [[nodiscard]] bool isEnd() const
    {
        return row_num == data.size();
    }

    [[nodiscard]] size_t rowNum() const
    {
        return row_num;
    }

    [[nodiscard]] size_t getSizeForReserve() const
    {
        return data.size();
    }

    [[nodiscard]] size_t getElementSize() const
    {
        std::string_view name = data_type.getNameForValue(data[row_num]);
        return name.size();
    }

    [[nodiscard]] size_t getColumnSize() const
    {
        return data.size();
    }

    [[nodiscard]] Slice getWhole() const
    {
        std::string_view name = data_type.getNameForValue(data[row_num]);
        return {reinterpret_cast<const UInt8 *>(name.data()), name.size()};
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset) const
    {
        std::string_view name = data_type.getNameForValue(data[row_num]);
        if (offset >= name.size())
            return {reinterpret_cast<const UInt8 *>(name.data()), 0};
        return {reinterpret_cast<const UInt8 *>(name.data()) + offset, name.size() - offset};
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset, size_t length) const
    {
        std::string_view name = data_type.getNameForValue(data[row_num]);
        if (offset >= name.size())
            return {reinterpret_cast<const UInt8 *>(name.data()), 0};
        return {reinterpret_cast<const UInt8 *>(name.data()) + offset, std::min(length, name.size() - offset)};
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset) const
    {
        std::string_view name = data_type.getNameForValue(data[row_num]);
        if (offset > name.size())
            return {reinterpret_cast<const UInt8 *>(name.data()), name.size()};
        return {reinterpret_cast<const UInt8 *>(name.data()) + name.size() - offset, offset};
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset, size_t length) const
    {
        std::string_view name = data_type.getNameForValue(data[row_num]);
        if (offset > name.size())
            return {reinterpret_cast<const UInt8 *>(name.data()), length + name.size() > offset ? std::min(name.size(), length + name.size() - offset) : 0};
        return {reinterpret_cast<const UInt8 *>(name.data()) + name.size() - offset, std::min(length, offset)};
    }
};


/// Differs to StringSource by having 'offset' and 'length' in code points instead of bytes in getSlice* methods.
struct UTF8StringSource : public StringSource
{
    using StringSource::StringSource;

private:
    static constexpr size_t ascii_word_size = sizeof(UInt64);
    static constexpr size_t ascii_chunk_size = 4 * ascii_word_size;

    /// The caller must ensure that the whole word is within the source bounds.
    static bool isAllASCIIWord(const ColumnString::Char * data)
    {
        return (unalignedLoad<UInt64>(data) & 0x8080808080808080ULL) == 0;
    }

    /// Check four words at once without alignment requirements or architecture-specific code.
    /// The caller must ensure that the whole chunk is within the source bounds.
    static bool isAllASCIIChunk(const ColumnString::Char * data)
    {
        UInt64 bytes = 0;
        for (size_t offset = 0; offset < ascii_chunk_size; offset += ascii_word_size)
            bytes |= unalignedLoad<UInt64>(data + offset);
        return (bytes & 0x8080808080808080ULL) == 0;
    }

public:
    static const ColumnString::Char * skipCodePointsForward(const ColumnString::Char * pos, size_t size, const ColumnString::Char * end)
    {
        /// Use the wide probe only for a full requested chunk. Short requests stay on the
        /// word path, so bytes outside the requested prefix cannot make the fast path fail.
        while (size >= ascii_chunk_size && end - pos >= static_cast<std::ptrdiff_t>(ascii_chunk_size)
               && isAllASCIIChunk(pos))
        {
            pos += ascii_chunk_size;
            size -= ascii_chunk_size;
        }

        /// Skip complete ASCII words in a mixed chunk, a short request, or near the end of the string.
        while (size >= ascii_word_size && end - pos >= static_cast<std::ptrdiff_t>(ascii_word_size)
               && isAllASCIIWord(pos))
        {
            pos += ascii_word_size;
            size -= ascii_word_size;
        }

        for (size_t i = 0; i < size && pos < end; ++i)
            pos += UTF8::seqLength(*pos);   /// NOTE pos may become greater than end. It is Ok due to padding in PaddedPODArray.
        return pos;
    }

    static const ColumnString::Char * skipCodePointsBackward(
        const ColumnString::Char * pos, size_t size, const ColumnString::Char * begin, size_t * skipped = nullptr)
    {
        const size_t requested = size;
        while (size >= ascii_chunk_size && pos - begin >= static_cast<std::ptrdiff_t>(ascii_chunk_size)
               && isAllASCIIChunk(pos - ascii_chunk_size))
        {
            pos -= ascii_chunk_size;
            size -= ascii_chunk_size;
        }

        while (size >= ascii_word_size && pos - begin >= static_cast<std::ptrdiff_t>(ascii_word_size)
               && isAllASCIIWord(pos - ascii_word_size))
        {
            pos -= ascii_word_size;
            size -= ascii_word_size;
        }

        for (; size && pos > begin; --size)
        {
            --pos;
            if (pos != begin)
                UTF8::syncBackward(pos, begin);
        }
        if (skipped)
            *skipped = requested - size;
        return pos;
    }

    [[nodiscard]] size_t getElementSize() const
    {
        return UTF8::countCodePoints(&elements[prev_offset], StringSource::getElementSize());
    }

    /// These run once per row. A request shorter than a word (8 code points) cannot use the ASCII skips of
    /// skipCodePointsForward/Backward, so it is walked here, inline. Longer requests call the full walks out of
    /// line: inlined, they make these functions too large to be inlined into the row loops, and then every row,
    /// short or long, pays for a call.
    [[nodiscard]] ALWAYS_INLINE Slice getSliceFromLeft(size_t offset) const
    {
        if (offset >= ascii_word_size)
            return getSliceFromLeftNoInline(offset);

        const auto * begin = &elements[prev_offset];
        const auto * end = elements.data() + offsets[row_num];
        const auto * res_begin = skipCodePointsForwardScalar(begin, offset, end);

        if (res_begin >= end)
            return {begin, 0};

        return {res_begin, size_t(end - res_begin)};
    }

    [[nodiscard]] ALWAYS_INLINE Slice getSliceFromLeft(size_t offset, size_t length) const
    {
        if (offset >= ascii_word_size || length >= ascii_word_size)
            return getSliceFromLeftNoInline(offset, length);

        const auto * begin = &elements[prev_offset];
        const auto * end = elements.data() + offsets[row_num];
        const auto * res_begin = skipCodePointsForwardScalar(begin, offset, end);

        if (res_begin >= end)
            return {begin, 0};

        const auto * res_end = skipCodePointsForwardScalar(res_begin, length, end);

        if (res_end >= end)
            return {res_begin, size_t(end - res_begin)};

        return {res_begin, size_t(res_end - res_begin)};
    }

    [[nodiscard]] ALWAYS_INLINE Slice getSliceFromRight(size_t offset) const
    {
        if (offset >= ascii_word_size)
            return getSliceFromRightNoInline(offset);

        const auto * begin = &elements[prev_offset];
        const auto * end = elements.data() + offsets[row_num];
        const auto * res_begin = skipCodePointsBackwardScalar(end, offset, begin);

        return {res_begin, size_t(end - res_begin)};
    }

    [[nodiscard]] ALWAYS_INLINE Slice getSliceFromRight(size_t offset, size_t length) const
    {
        /// The walks below are offset - length and length code points, both shorter than offset.
        if (offset >= ascii_word_size)
            return getSliceFromRightNoInline(offset, length);

        const auto * begin = &elements[prev_offset];
        const auto * end = elements.data() + offsets[row_num];

        if (length >= offset)
        {
            const auto * res_begin = skipCodePointsBackwardScalar(end, offset, begin);
            return {res_begin, size_t(end - res_begin)};
        }

        /// See getSliceFromRightNoInline.
        size_t skipped = 0;
        const auto * res_end = skipCodePointsBackwardScalar(end, offset - length, begin, &skipped);
        if (skipped < offset - length)
            return {begin, 0};

        const auto * res_begin = skipCodePointsBackwardScalar(res_end, length, begin);
        return {res_begin, size_t(res_end - res_begin)};
    }

private:
    /// The scalar part of skipCodePointsForward/Backward, for requests too short for the ASCII skips.
    ALWAYS_INLINE static const ColumnString::Char * skipCodePointsForwardScalar(
        const ColumnString::Char * pos, size_t size, const ColumnString::Char * end)
    {
        for (size_t i = 0; i < size && pos < end; ++i)
            pos += UTF8::seqLength(*pos);   /// NOTE pos may become greater than end. It is Ok due to padding in PaddedPODArray.
        return pos;
    }

    ALWAYS_INLINE static const ColumnString::Char * skipCodePointsBackwardScalar(
        const ColumnString::Char * pos, size_t size, const ColumnString::Char * begin, size_t * skipped = nullptr)
    {
        const size_t requested = size;
        for (; size && pos > begin; --size)
        {
            --pos;
            if (pos != begin)
                UTF8::syncBackward(pos, begin);
        }
        if (skipped)
            *skipped = requested - size;
        return pos;
    }

    NO_INLINE Slice getSliceFromLeftNoInline(size_t offset) const
    {
        const auto * begin = &elements[prev_offset];
        const auto * end = elements.data() + offsets[row_num];
        const auto * res_begin = skipCodePointsForward(begin, offset, end);

        if (res_begin >= end)
            return {begin, 0};

        return {res_begin, size_t(end - res_begin)};
    }

    NO_INLINE Slice getSliceFromLeftNoInline(size_t offset, size_t length) const
    {
        const auto * begin = &elements[prev_offset];
        const auto * end = elements.data() + offsets[row_num];
        const auto * res_begin = skipCodePointsForward(begin, offset, end);

        if (res_begin >= end)
            return {begin, 0};

        const auto * res_end = skipCodePointsForward(res_begin, length, end);

        if (res_end >= end)
            return {res_begin, size_t(end - res_begin)};

        return {res_begin, size_t(res_end - res_begin)};
    }

    NO_INLINE Slice getSliceFromRightNoInline(size_t offset) const
    {
        const auto * begin = &elements[prev_offset];
        const auto * end = elements.data() + offsets[row_num];
        const auto * res_begin = skipCodePointsBackward(end, offset, begin);

        return {res_begin, size_t(end - res_begin)};
    }

    NO_INLINE Slice getSliceFromRightNoInline(size_t offset, size_t length) const
    {
        const auto * begin = &elements[prev_offset];
        const auto * end = elements.data() + offsets[row_num];

        if (length >= offset)
            return getSliceFromRightNoInline(offset);

        /// Both boundaries are found walking backward, `offset` code points in total. A forward walk of `length`
        /// code points from the start would count a lone continuation byte as its own code point, while the
        /// backward walk merges it into the preceding byte, so on invalid UTF-8 it could stop before the end.
        /// The end is `offset - length` code points from the right also when the start is clipped at `begin`.
        size_t skipped = 0;
        const auto * res_end = skipCodePointsBackward(end, offset - length, begin, &skipped);
        if (skipped < offset - length)
            return {begin, 0};

        const auto * res_begin = skipCodePointsBackward(res_end, length, begin);
        return {res_begin, size_t(res_end - res_begin)};
    }
};


struct FixedStringSource
{
    using Slice = NumericArraySlice<UInt8>;
    using Column = ColumnFixedString;

    using SinkType = FixedStringSink;

    const UInt8 * pos;
    const UInt8 * end;
    size_t string_size;
    typename ColumnString::CharsView elements;

    size_t row_num = 0;
    size_t column_size = 0;

    explicit FixedStringSource(const ColumnFixedString & col) : string_size(col.getN()), elements(col.getChars())
    {
        const auto & chars = col.getChars();
        pos = chars.data();
        end = pos + chars.size();
        column_size = col.size();
    }

    void next()
    {
        pos += string_size;
        ++row_num;
    }

    [[nodiscard]] bool isEnd() const
    {
        return pos == end;
    }

    [[nodiscard]] size_t rowNum() const
    {
        return row_num;
    }

    [[nodiscard]] size_t getSizeForReserve() const
    {
        return end - pos;
    }

    [[nodiscard]] size_t getElementSize() const
    {
        return string_size;
    }

    [[nodiscard]] size_t getColumnSize() const
    {
        return column_size;
    }

    [[nodiscard]] Slice getWhole() const
    {
        return {pos, string_size};
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset) const
    {
        if (offset >= string_size)
            return {pos, 0};
        return {pos + offset, string_size - offset};
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset, size_t length) const
    {
        if (offset >= string_size)
            return {pos, 0};
        return {pos + offset, std::min(length, string_size - offset)};
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset) const
    {
        if (offset > string_size)
            return {pos, string_size};
        return {pos + string_size - offset, offset};
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset, size_t length) const
    {
        if (offset > string_size)
            return {pos, length + string_size > offset ? std::min(string_size, length + string_size - offset) : 0};
        return {pos + string_size - offset, std::min(length, offset)};
    }

    [[nodiscard]] ColumnString::CharsView getElements() const { return elements; }
};


struct IStringSource
{
    using Slice = NumericArraySlice<UInt8>;

    virtual void next() = 0;
    [[nodiscard]] virtual bool isEnd() const = 0;
    [[nodiscard]] virtual size_t getSizeForReserve() const = 0;
    [[nodiscard]] virtual Slice getWhole() const = 0;
    virtual ~IStringSource() = default;
};


template <typename Impl>
struct DynamicStringSource final : IStringSource
{
    Impl impl;

    explicit DynamicStringSource(const IColumn & col) : impl(static_cast<const typename Impl::Column &>(col)) {}

    void next() override { impl.next(); }
    [[nodiscard]] bool isEnd() const override { return impl.isEnd(); }
    [[nodiscard]] size_t getSizeForReserve() const override { return impl.getSizeForReserve(); }
    [[nodiscard]] Slice getWhole() const override { return impl.getWhole(); }
};

inline std::unique_ptr<IStringSource> createDynamicStringSource(const IColumn & col)
{
    if (checkColumn<ColumnString>(&col))
        return std::make_unique<DynamicStringSource<StringSource>>(col);
    if (checkColumn<ColumnFixedString>(&col))
        return std::make_unique<DynamicStringSource<FixedStringSource>>(col);
    if (checkColumnConst<ColumnString>(&col))
        return std::make_unique<DynamicStringSource<ConstSource<StringSource>>>(col);
    if (checkColumnConst<ColumnFixedString>(&col))
        return std::make_unique<DynamicStringSource<ConstSource<FixedStringSource>>>(col);
    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected type of string column: {}", col.getName());
}

using StringSources = VectorWithMemoryTracking<std::unique_ptr<IStringSource>>;


struct GenericArraySource : public ArraySourceImpl<GenericArraySource>
{
    using Slice = GenericArraySlice;
    using Column = ColumnArray;

    using SinkType = GenericArraySink;

    const IColumn & elements;
    typename ColumnArray::OffsetsView offsets;

    size_t row_num = 0;
    ColumnArray::Offset prev_offset = 0;

    MutableColumnPtr createValuesColumn()
    {
        return elements.cloneEmpty();
    }

    explicit GenericArraySource(const ColumnArray & arr)
        : elements(arr.getData())
        , offsets(arr.getOffsets())
    {
    }

    void next()
    {
        prev_offset = offsets[row_num];
        ++row_num;
    }

    [[nodiscard]] bool isEnd() const
    {
        return row_num == offsets.size();
    }

    [[nodiscard]] size_t rowNum() const
    {
        return row_num;
    }

    [[nodiscard]] ColumnArray::OffsetsView getOffsets() const override
    {
        return offsets;
    }

    [[nodiscard]] size_t getSizeForReserve() const override
    {
        return elements.size();
    }

    [[nodiscard]] size_t getColumnSize() const override
    {
        return offsets.size();
    }

    [[nodiscard]] size_t getElementSize() const
    {
        return offsets[row_num] - prev_offset;
    }

    [[nodiscard]] Slice getWhole() const
    {
        return {&elements, prev_offset, offsets[row_num] - prev_offset};
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset >= elem_size)
            return {&elements, prev_offset, 0};
        return {&elements, prev_offset + offset, elem_size - offset};
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset, size_t length) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset >= elem_size)
            return {&elements, prev_offset, 0};
        return {&elements, prev_offset + offset, std::min(length, elem_size - offset)};
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset > elem_size)
            return {&elements, prev_offset, elem_size};
        return {&elements, offsets[row_num] - offset, offset};
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset, size_t length) const
    {
        size_t elem_size = offsets[row_num] - prev_offset;
        if (offset > elem_size)
            return {&elements, prev_offset, length + elem_size > offset ? std::min(elem_size, length + elem_size - offset) : 0};
        return {&elements, offsets[row_num] - offset, std::min(length, offset)};
    }
};


template <typename ArraySource>
struct NullableArraySource : public ArraySource
{
    using Slice = NullableSlice<typename ArraySource::Slice>;
    using ArraySource::prev_offset;
    using ArraySource::row_num;
    using ArraySource::offsets;

    using SinkType = NullableArraySink<typename ArraySource::SinkType>;

    const UInt8 * null_map;

    NullableArraySource(const ColumnArray & arr, const UInt8 * null_map_)
            : ArraySource(arr), null_map(null_map_)
    {
    }

    MutableColumnPtr createValuesColumn()
    {
        return ColumnNullable::create(static_cast<ArraySource *>(this)->createValuesColumn(), ColumnUInt8::create());
    }

    void accept(ArraySourceVisitor & visitor) override { visitor.visit(*this); }

    [[nodiscard]] Slice getWhole() const
    {
        Slice slice = ArraySource::getWhole();
        slice.null_map = &null_map[prev_offset];
        return slice;
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset) const
    {
        Slice slice = ArraySource::getSliceFromLeft(offset);
        if (offsets[row_num] > prev_offset + offset)
            slice.null_map = &null_map[prev_offset + offset];
        else
            slice.null_map = &null_map[prev_offset];
        return slice;
    }

    [[nodiscard]] Slice getSliceFromLeft(size_t offset, size_t length) const
    {
        Slice slice = ArraySource::getSliceFromLeft(offset, length);
        if (offsets[row_num] > prev_offset + offset)
            slice.null_map = &null_map[prev_offset + offset];
        else
            slice.null_map = &null_map[prev_offset];
        return slice;
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset) const
    {
        Slice slice = ArraySource::getSliceFromRight(offset);
        if (offsets[row_num] > prev_offset + offset)
            slice.null_map = &null_map[offsets[row_num] - offset];
        else
            slice.null_map = &null_map[prev_offset];
        return slice;
    }

    [[nodiscard]] Slice getSliceFromRight(size_t offset, size_t length) const
    {
        Slice slice = ArraySource::getSliceFromRight(offset, length);
        if (offsets[row_num] > prev_offset + offset)
            slice.null_map = &null_map[offsets[row_num] - offset];
        else
            slice.null_map = &null_map[prev_offset];
        return slice;
    }

    [[nodiscard]] bool isNullable() const override
    {
        return true;
    }
};


template <typename T>
struct NumericValueSource : ValueSourceImpl<NumericValueSource<T>>
{
    using Slice = NumericValueSlice<T>;
    using Column = ColumnVectorOrDecimal<T>;

    using SinkType = NumericArraySink<T>;

    const T * begin;
    size_t total_rows;
    size_t row_num = 0;

    explicit NumericValueSource(const Column & col)
    {
        const auto & container = col.getData();
        begin = container.data();
        total_rows = container.size();
    }

    void next()
    {
        ++row_num;
    }

    [[nodiscard]] bool isEnd() const
    {
        return row_num == total_rows;
    }

    [[nodiscard]] size_t rowNum() const
    {
        return row_num;
    }

    [[nodiscard]] size_t getSizeForReserve() const
    {
        return total_rows;
    }

    [[nodiscard]] Slice getWhole() const
    {
        Slice slice;
        slice.value = begin[row_num];
        return slice;
    }
};

struct GenericValueSource : public ValueSourceImpl<GenericValueSource>
{
    using Slice = GenericValueSlice;
    using SinkType = GenericArraySink;
    using Column = IColumn;

    const IColumn * column;
    size_t total_rows;
    size_t row_num = 0;

    explicit GenericValueSource(const IColumn & col)
    {
        column = &col;
        total_rows = col.size();
    }

    void next()
    {
        ++row_num;
    }

    [[nodiscard]] bool isEnd() const
    {
        return row_num == total_rows;
    }

    [[nodiscard]] size_t rowNum() const
    {
        return row_num;
    }

    [[nodiscard]] size_t getSizeForReserve() const
    {
        return total_rows;
    }

    [[nodiscard]] Slice getWhole() const
    {
        Slice slice;
        slice.elements = column;
        slice.position = row_num;
        return slice;
    }
};

template <typename ValueSource>
struct NullableValueSource : public ValueSource
{
    using SinkType = NullableArraySink<typename ValueSource::SinkType>;

    using Slice = NullableSlice<typename ValueSource::Slice>;
    using ValueSource::row_num;

    const UInt8 * null_map;

    template <typename Column>
    NullableValueSource(const Column & col, const UInt8 * null_map_)
        : ValueSource(col)
        , null_map(null_map_)
    {}

    void accept(ValueSourceVisitor & visitor) override { visitor.visit(*this); }

    [[nodiscard]] Slice getWhole() const
    {
        Slice slice = ValueSource::getWhole();
        slice.null_map = null_map + row_num;
        return slice;
    }
};

}
}
