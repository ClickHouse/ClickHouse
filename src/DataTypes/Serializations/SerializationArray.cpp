#include <Common/SipHash.h>
#include <DataTypes/Serializations/SerializationArray.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/SerializationNamed.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

#include <Formats/FormatSettings.h>
#include <Formats/JSONUtils.h>
#include <Formats/ParseError.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CANNOT_READ_ARRAY_FROM_TEXT;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

UInt128 SerializationArray::getHash(const SerializationPtr & nested_)
{
    SipHash hash;
    hash.update("Array");
    hash.update(nested_->getHash());
    return hash.get128();
}

SerializationPtr SerializationArray::create(const SerializationPtr & nested_, const DataTypePtr & nested_type_)
{
    if (!nested_->supportsPooling())
        return std::shared_ptr<ISerialization>(new SerializationArray(nested_, nested_type_));
    return ISerialization::pooled(getHash(nested_), [&] { return new SerializationArray(nested_, nested_type_); });
}

bool SerializationArray::isArraySizesSubcolumn(const SubstreamPath & path)
{
    return !path.empty() && path.back().type == Substream::ArraySizes;
}

bool SerializationArray::isTopLevelArraySizesSubcolumn(const NameAndTypePair & column)
{
    if (column.getSubcolumnName() != "size0")
        return false;

    auto info = column.getTypeInStorage()->tryGetSubcolumnInfo(column.getSubcolumnName());
    return info && isArraySizesSubcolumn(info->substreams_path);
}

static constexpr size_t MAX_ARRAY_SIZE = 1ULL << 30;
static constexpr size_t MAX_ARRAYS_SIZE = 1ULL << 40;


void SerializationArray::serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const Array & a = field.safeGet<Array>();
    writeVarUInt(a.size(), ostr);
    for (const auto & i : a)
    {
        nested->serializeBinary(i, ostr, settings);
    }
}


void SerializationArray::deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const
{
    size_t size = 0;
    readVarUInt(size, istr);
    if (settings.binary.max_binary_array_size && size > settings.binary.max_binary_array_size)
        throw Exception(
            ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Too large array size: {}. The maximum is: {}. To increase the maximum, use setting "
            "format_binary_max_array_size",
            size,
            settings.binary.max_binary_array_size);

    field = Array();
    Array & arr = field.safeGet<Array>();
    arr.reserve(size);
    for (size_t i = 0; i < size; ++i)
        nested->deserializeBinary(arr.emplace_back(), istr, settings);
}


void SerializationArray::serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnArray & column_array = assert_cast<const ColumnArray &>(column);
    ColumnArray::OffsetsView offsets = column_array.getOffsets();

    size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
    size_t next_offset = offsets[row_num];
    size_t size = next_offset - offset;

    writeVarUInt(size, ostr);

    if (size > 1 && nested_has_fast_binary_range)
    {
        nested->serializeBinaryRange(column_array.getData(), offset, next_offset, ostr, settings);
        return;
    }

    const IColumn & nested_column = column_array.getData();
    for (size_t i = offset; i < next_offset; ++i)
        nested->serializeBinary(nested_column, i, ostr, settings);
}


void SerializationArray::deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    ColumnArray & column_array = assert_cast<ColumnArray &>(column);
    ColumnArray::Offsets & offsets = column_array.getOffsets();

    size_t size = 0;
    readVarUInt(size, istr);
    if (settings.binary.max_binary_array_size && size > settings.binary.max_binary_array_size)
        throw Exception(
            ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "Too large array size: {}. The maximum is: {}. To increase the maximum, use setting "
            "format_binary_max_array_size",
            size,
            settings.binary.max_binary_array_size);

    IColumn & nested_column = column_array.getData();

    size_t i = 0;
    try
    {
        for (; i < size; ++i)
            nested->deserializeBinary(nested_column, istr, settings);
    }
    catch (...)
    {
        if (i)
            nested_column.popBack(i);
        throw;
    }

    offsets.push_back(offsets.back() + size);
}

void SerializationArray::serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const
{
    const ColumnArray & column_array = assert_cast<const ColumnArray &>(column);
    ColumnArray::OffsetsView offsets = column_array.getOffsets();

    size_t offset = offsets[ssize_t(row_num) - 1];
    size_t next_offset = offsets[row_num];
    size_t size = next_offset - offset;

    writeVarUInt(size, ostr);

    const IColumn & nested_column = column_array.getData();
    for (size_t i = offset; i < next_offset; ++i)
        nested->serializeForHashCalculation(nested_column, i, ostr);
}

namespace
{
    void serializeArraySizesPositionIndependent(const IColumn & offsets_column, WriteBuffer & ostr, UInt64 offset, UInt64 limit)
    {
        ColumnArray::OffsetsView offset_values = assert_cast<const ColumnArray::ColumnOffsets &>(offsets_column).getData();
        size_t size = offset_values.size();

        if (!size)
            return;

        size_t end = limit && (offset + limit < size)
            ? offset + limit
            : size;

        ColumnArray::Offset prev_offset = offset_values[static_cast<ssize_t>(offset) - 1];
        for (size_t i = offset; i < end; ++i)
        {
            ColumnArray::Offset current_offset = offset_values[i];
            writeBinaryLittleEndian(current_offset - prev_offset, ostr);
            prev_offset = current_offset;
        }
    }

    void deserializeArraySizesPositionIndependent(IColumn & offsets_column, ReadBuffer & istr, UInt64 limit)
    {
        ColumnArray::Offsets & offset_values = assert_cast<ColumnArray::ColumnOffsets &>(offsets_column).getData();
        size_t initial_size = offset_values.size();
        offset_values.resize(initial_size + limit);

        size_t i = initial_size;
        ColumnArray::Offset current_offset = initial_size ? offset_values[static_cast<ssize_t>(initial_size) - 1] : 0;
        while (i < initial_size + limit && !istr.eof())
        {
            ColumnArray::Offset current_size = 0;
            readBinaryLittleEndian(current_size, istr);

            if (unlikely(current_size > MAX_ARRAY_SIZE))
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Array size at index {} is too large: {}", i, current_size);
            if (unlikely(__builtin_add_overflow(current_offset, current_size, &current_offset)))
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Deserialization of array offsets will lead to overflow");

            offset_values[i] = current_offset;
            ++i;
        }

        offset_values.resize(i);
    }

    void insertArraySizesToOffsets(IColumn & offsets_column, const ColumnPtr & array_sizes_column, size_t start, size_t end)
    {
        auto & offsets_data = assert_cast<ColumnArray::ColumnOffsets &>(offsets_column).getData();
        const auto & sizes_data =  assert_cast<const ColumnArray::ColumnOffsets &>(*array_sizes_column).getData();
        offsets_data.reserve(offsets_data.size() + end - start);
        IColumn::Offset prev_offset = offsets_data.back();
        for (size_t i = start; i < end; ++i)
        {
            prev_offset += sizes_data[i];
            offsets_data.push_back(prev_offset);
        }
    }

}

ColumnPtr arrayOffsetsToSizes(const IColumn & column)
{
    const auto & column_offsets = assert_cast<const ColumnArray::ColumnOffsets &>(column);
    MutableColumnPtr column_sizes = column_offsets.cloneEmpty();

    if (column_offsets.empty())
        return column_sizes;

    const auto & offsets_data = column_offsets.getData();
    auto & sizes_data = assert_cast<ColumnArray::ColumnOffsets &>(*column_sizes).getData();

    sizes_data.resize(offsets_data.size());

    IColumn::Offset prev_offset = 0;
    for (size_t i = 0, size = offsets_data.size(); i < size; ++i)
    {
        auto current_offset = offsets_data[i];
        sizes_data[i] = current_offset - prev_offset;
        prev_offset = current_offset;
    }

    return column_sizes;
}

DataTypePtr SerializationArray::SubcolumnCreator::create(const DataTypePtr & prev) const
{
    return make_intrusive<DataTypeArray>(prev);
}

SerializationPtr SerializationArray::SubcolumnCreator::create(const SerializationPtr & prev, const DataTypePtr & prev_type) const
{
    return SerializationArray::create(prev, prev_type);
}

ColumnPtr SerializationArray::SubcolumnCreator::create(const ColumnPtr & prev, const DataTypePtr &) const
{
    return ColumnArray::create(prev, offsets);
}

void SerializationArray::enumerateStreams(
    EnumerateStreamsSettings & settings,
    const StreamCallback & callback,
    const SubstreamData & data) const
{
    const auto * type_array = data.type ? &assert_cast<const DataTypeArray &>(*data.type) : nullptr;
    const auto * column_array = data.column ? &assert_cast<const ColumnArray &>(*data.column) : nullptr;
    auto offsets = column_array ? column_array->getOffsetsPtr() : nullptr;

    /// The name only describes the substream: its stream is named by the path it is read at.
    auto subcolumn_name = "size" + std::to_string(getArrayLevel(settings.path));
    auto offsets_serialization = SerializationNamed::create(
        SerializationNumber<UInt64>::create(),
        subcolumn_name, SubstreamType::NamedOffsets);

    auto offsets_column = offsets && !settings.position_independent_encoding
        ? arrayOffsetsToSizes(*offsets)
        : offsets;

    settings.path.push_back(Substream::ArraySizes);
    settings.path.back().data = SubstreamData(offsets_serialization)
        .withType(type_array ? make_intrusive<DataTypeUInt64>() : nullptr)
        .withColumn(std::move(offsets_column))
        .withSerializationInfo(data.serialization_info);

    callback(settings.path);

    settings.path.back() = Substream::ArrayElements;
    settings.path.back().data = data;
    settings.path.back().creator = std::make_shared<SubcolumnCreator>(offsets);

    auto next_data = SubstreamData(nested)
        .withType(type_array ? type_array->getNestedType() : nullptr)
        .withColumn(column_array ? column_array->getDataPtr() : nullptr)
        .withSerializationInfo(data.serialization_info)
        .withDeserializeState(data.deserialize_state);

    nested->enumerateStreams(settings, callback, next_data);
    settings.path.pop_back();
}

void SerializationArray::serializeBinaryBulkStatePrefix(
    const IColumn & column,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    settings.path.push_back(Substream::ArrayElements);
    const auto & column_array = assert_cast<const ColumnArray &>(column);
    nested->serializeBinaryBulkStatePrefix(column_array.getData(), settings, state);
    settings.path.pop_back();
}


void SerializationArray::serializeBinaryBulkStateSuffix(
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    settings.path.push_back(Substream::ArrayElements);
    nested->serializeBinaryBulkStateSuffix(settings, state);
    settings.path.pop_back();
}


void SerializationArray::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsDeserializeStatesCache * cache) const
{
    settings.path.push_back(Substream::ArrayElements);
    nested->deserializeBinaryBulkStatePrefix(settings, state, cache);
    settings.path.pop_back();
}

void SerializationArray::serializeOffsetsBinaryBulk(
    const IColumn & offsets_column,
    size_t offset,
    size_t limit,
    WriteBuffer & stream,
    bool position_independent_encoding)
{
    if (position_independent_encoding)
        serializeArraySizesPositionIndependent(offsets_column, stream, offset, limit);
    else
        SerializationNumber<ColumnArray::Offset>::create()->serializeBinaryBulk(offsets_column, stream, offset, limit);
}

void SerializationArray::serializeOffsetsBinaryBulk(
    const IColumn & offsets_column,
    size_t offset,
    size_t limit,
    ISerialization::SerializeBinaryBulkSettings & settings)
{
    if (auto * stream = settings.getter(settings.path))
        serializeOffsetsBinaryBulk(offsets_column, offset, limit, *stream, settings.position_independent_encoding);
}

void SerializationArray::serializeBinaryBulkWithMultipleStreams(
    const IColumn & column,
    size_t offset,
    size_t limit,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    const ColumnArray & column_array = typeid_cast<const ColumnArray &>(column);

    /// First serialize array sizes.
    settings.path.push_back(Substream::ArraySizes);
    serializeOffsetsBinaryBulk(column_array.getOffsetsColumn(), offset, limit, settings);

    /// Then serialize contents of arrays.
    settings.path.back() = Substream::ArrayElements;
    ColumnArray::OffsetsView offset_values = column_array.getOffsets();

    if (offset > offset_values.size())
        return;

    /** offset - from which array to write.
      * limit - how many arrays should be written, or 0, if you write everything that is.
      * end - up to which array the recorded piece ends.
      *
      * nested_offset - from which element of the innards to write.
      * nested_limit - how many elements of the innards to write, or 0, if you write everything that is.
      */

    size_t end = std::min(offset + limit, offset_values.size());

    size_t nested_offset = offset ? offset_values[static_cast<ssize_t>(offset) - 1] : 0;
    size_t nested_limit = limit
        ? offset_values[static_cast<ssize_t>(end) - 1] - nested_offset
        : 0;

    if (limit == 0 || nested_limit)
        nested->serializeBinaryBulkWithMultipleStreams(column_array.getData(), nested_offset, nested_limit, settings, state);
    /// Even if there is no data to write, we still have to call nested serialization,
    /// because we might need to call the stream getter for all existing substreams even
    /// if nothing is written there. It's needed in Compact parts when we write
    /// marks per substreams inside the stream getter.
    else
        nested->serializeBinaryBulkWithMultipleStreams(column_array.getData(), column_array.getData().size(), 0, settings, state);

    settings.path.pop_back();
}

bool SerializationArray::deserializeOffsetsBinaryBulk(
    IColumn & offsets_column,
    size_t limit,
    ISerialization::DeserializeBinaryBulkSettings & settings,
    ISerialization::SubstreamsCache * cache)
{
    if (auto cached_column_with_num_read_rows = getColumnWithNumReadRowsFromSubstreamsCache(cache, settings.path))
    {
        auto [cached_column, num_read_rows] = *cached_column_with_num_read_rows;
        insertArraySizesToOffsets(offsets_column, cached_column, cached_column->size() - num_read_rows, cached_column->size());
        return true;
    }

    if (auto * stream = settings.getter(settings.path))
    {
        size_t prev_size = offsets_column.size();

        if (settings.position_independent_encoding)
            deserializeArraySizesPositionIndependent(offsets_column, *stream, limit);
        else
            SerializationNumber<ColumnArray::Offset>::create()->deserializeBinaryBulk(offsets_column, *stream, limit, 0);

        /// Verify offsets that were read as absolute values. The other branch accumulates sizes, so it
        /// is monotonic by construction. Only the values appended by this call are new: everything below
        /// `prev_size` was verified by the previous call, and starting one element earlier keeps the
        /// comparison across the range boundary.
        if (!settings.position_independent_encoding)
        {
            const auto & offsets = assert_cast<const ColumnArray::ColumnOffsets &>(offsets_column).getData();
            const auto * const scan_begin = offsets.begin() + (prev_size ? prev_size - 1 : 0);
            const auto * const it = std::adjacent_find(scan_begin, offsets.end(), std::greater<>());
            if (it != offsets.end())
            {
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrays offsets are not monotonically increasing (starting at {}, value {})",
                    std::distance(offsets.begin(), it),
                    *it);
            }
        }

        /// Add array sizes read from current range into the cache.
        if (cache)
            addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, arrayOffsetsToSizes(offsets_column), offsets_column.size() - prev_size);

        return true;
    }

    return false;
}

size_t SerializationArray::deserializeOffsetsBinaryBulkAndGetNestedLimit(
    IColumn & offsets_column,
    size_t limit,
    ISerialization::DeserializeBinaryBulkSettings & settings,
    ISerialization::SubstreamsCache * cache)
{
    const auto & offsets_data = assert_cast<const ColumnArray::ColumnOffsets &>(offsets_column).getData();
    size_t prev_last_offset = offsets_data.back();
    if (!deserializeOffsetsBinaryBulk(offsets_column, limit, settings, cache))
        return 0;

    ColumnArray::OffsetsView offset_values = assert_cast<const ColumnArray::ColumnOffsets &>(offsets_column).getData();

    /// Number of values corresponding with `offset_values` must be read.
    size_t last_offset = offset_values.back();
    if (last_offset < prev_last_offset)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Array elements column is longer (>{}) than the last offset ({})", prev_last_offset, last_offset);
    return last_offset - prev_last_offset;
}

void SerializationArray::deserializeElementsWithRowRanges(
    ColumnArray & column_array,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    const RowRanges & row_ranges = *settings.row_ranges;

    /// The sizes of all rows are needed to find the elements of the selected rows.
    auto all_offsets_column = ColumnArray::ColumnOffsets::create();
    settings.path.push_back(Substream::ArraySizes);
    bool has_offsets = deserializeOffsetsBinaryBulk(*all_offsets_column, limit, settings, cache);
    const auto & all_offsets = all_offsets_column->getData();
    if (has_offsets && !row_ranges.empty() && all_offsets.size() < row_ranges.back().second)
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot read all array sizes: read just {} of {}",
            all_offsets.size(), row_ranges.back().second);

    RowRanges nested_row_ranges;
    ColumnArray::Offsets & offset_values = column_array.getOffsets();
    const size_t prev_num_rows = offset_values.size();
    if (has_offsets)
    {
        nested_row_ranges.reserve(row_ranges.size());
        for (const auto & [begin, end] : row_ranges)
        {
            /// Rows separated only by empty arrays have adjacent elements.
            if (!nested_row_ranges.empty() && nested_row_ranges.back().second == all_offsets[begin - 1])
                nested_row_ranges.back().second = all_offsets[end - 1];
            else if (all_offsets[begin - 1] != all_offsets[end - 1])
                nested_row_ranges.emplace_back(all_offsets[begin - 1], all_offsets[end - 1]);
            for (size_t row = begin; row < end; ++row)
                offset_values.push_back(offset_values.back() + all_offsets[row] - all_offsets[row - 1]);
        }
        settings.num_skipped_bytes += (all_offsets.size() - (offset_values.size() - prev_num_rows)) * sizeof(ColumnArray::Offset);
    }

    size_t nested_limit = all_offsets.back();
    if (unlikely(nested_limit > MAX_ARRAYS_SIZE))
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Array sizes are too large: {}", nested_limit);

    settings.path.back() = Substream::ArrayElements;
    settings.row_ranges = &nested_row_ranges;
    nested->deserializeBinaryBulkWithMultipleStreams(column_array.getData(), nested_limit, settings, state, cache);
    settings.row_ranges = &row_ranges;
    settings.path.pop_back();

    if (column_array.getData().size() != offset_values.back())
        throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot read all array values: read just {} of {}",
            column_array.getData().size(), offset_values.back());
}

void SerializationArray::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    ColumnArray & column_array = typeid_cast<ColumnArray &>(column);

    if (settings.row_ranges)
    {
        deserializeElementsWithRowRanges(column_array, limit, settings, state, cache);
        return;
    }

    settings.path.push_back(Substream::ArraySizes);
    size_t nested_limit = deserializeOffsetsBinaryBulkAndGetNestedLimit(column_array.getOffsetsColumn(), limit, settings, cache);

    settings.path.back() = Substream::ArrayElements;

    ColumnArray::Offsets & offset_values = column_array.getOffsets();
    IColumn & nested_column = column_array.getData();
    size_t last_offset = offset_values.back();

    if (unlikely(nested_limit > MAX_ARRAYS_SIZE))
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Array sizes are too large: {}", nested_limit);

    nested->deserializeBinaryBulkWithMultipleStreams(
        nested_column, nested_limit, settings, state, cache);

    settings.path.pop_back();

    /// Check consistency between offsets and elements subcolumns.
    if (nested_column.size() != last_offset)
    {
        if (!nested_column.empty())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Cannot read all array values: read just {} of {}",
                toString(nested_column.size()), toString(last_offset));

        /// Only a caller that discards this column and refills it afterwards may see it - see
        /// `partially_read_columns_are_refilled`. For anyone else the column would reach the query
        /// pipeline with offsets that index past the end of its elements, so it is rejected here
        /// instead of being read out of bounds later.
        if (!settings.partially_read_columns_are_refilled)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Cannot read array values: elements column is empty while the last offset is {}", toString(last_offset));
    }
}


template <typename Writer>
static void serializeTextImpl(const IColumn & column, size_t row_num, WriteBuffer & ostr, Writer && write_nested)
{
    const ColumnArray & column_array = assert_cast<const ColumnArray &>(column);
    ColumnArray::OffsetsView offsets = column_array.getOffsets();

    size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
    size_t next_offset = offsets[row_num];

    const IColumn & nested_column = column_array.getData();

    writeChar('[', ostr);
    for (size_t i = offset; i < next_offset; ++i)
    {
        if (i != offset)
            writeChar(',', ostr);
        write_nested(nested_column, i);
    }
    writeChar(']', ostr);
}


template <typename ReturnType = void, typename Reader>
static ReturnType deserializeTextImpl(IColumn & column, ReadBuffer & istr, Reader && read_nested, bool allow_unenclosed)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    ColumnArray & column_array = assert_cast<ColumnArray &>(column);
    ColumnArray::Offsets & offsets = column_array.getOffsets();

    IColumn & nested_column = column_array.getData();

    /// Rolling back to the recorded size (instead of popping the elements this loop counted)
    /// also drops rows a failing nested reader appended before it threw or returned false.
    const size_t initial_nested_size = nested_column.size();
    size_t size = 0;

    bool has_braces = false;
    if (checkChar('[', istr))
        has_braces = true;
    else if (!allow_unenclosed)
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_READ_ARRAY_FROM_TEXT, "Array does not start with '[' character");
        return ReturnType(false);
    }
    else
    {
        skipWhitespaceIfAny(istr);
        if (istr.eof())
        {
            if constexpr (throw_exception)
                throw Exception(ErrorCodes::CANNOT_READ_ARRAY_FROM_TEXT, "Cannot read array from text, expected opening bracket '[' or array element");
            return ReturnType(false);
        }
    }

    auto on_error_no_throw = [&]()
    {
        if (nested_column.size() > initial_nested_size)
            nested_column.popBack(nested_column.size() - initial_nested_size);
        return ReturnType(false);
    };

    try
    {
        bool first = true;
        while (!istr.eof() && *istr.position() != ']')
        {
            if (!first)
            {
                if (*istr.position() == ',')
                {
                    ++istr.position();
                }
                else
                {
                    if constexpr (throw_exception)
                        throw Exception(ErrorCodes::CANNOT_READ_ARRAY_FROM_TEXT,
                            "Cannot read array from text, expected comma or end of array, found '{}'",
                            *istr.position());
                    return on_error_no_throw();
                }
            }

            first = false;

            skipWhitespaceIfAny(istr);

            if (*istr.position() == ']')
                break;

            if constexpr (throw_exception)
                read_nested(nested_column);
            else if (!read_nested(nested_column))
                return on_error_no_throw();

            ++size;

            skipWhitespaceIfAny(istr);
        }

        if (has_braces)
        {
            if constexpr (throw_exception)
                assertChar(']', istr);
            else if (!checkChar(']', istr))
                return on_error_no_throw();
        }
        else /// If array is not enclosed in braces, we read until EOF.
        {
            if constexpr (throw_exception)
                assertEOF(istr);
            else if (!istr.eof())
                return on_error_no_throw();
        }
    }
    catch (...)
    {
        if (nested_column.size() > initial_nested_size)
            nested_column.popBack(nested_column.size() - initial_nested_size);
        if constexpr (throw_exception)
            throw;
        /// Other errors (e.g. MEMORY_LIMIT_EXCEEDED) must propagate, not be reported as a failed parse.
        rethrowIfNotParseError();
        return ReturnType(false);
    }

    offsets.push_back(offsets.back() + size);
    return ReturnType(true);
}

void SerializationArray::restoreArrayAfterFailedRead(IColumn & column, size_t initial_size)
{
    ColumnArray & column_array = assert_cast<ColumnArray &>(column);
    ColumnArray::Offsets & offsets = column_array.getOffsets();
    IColumn & nested_column = column_array.getData();

    if (offsets.size() > initial_size)
    {
        chassert(offsets.size() - initial_size == 1);
        offsets.pop_back();
    }

    if (nested_column.size() > offsets.back())
        nested_column.popBack(nested_column.size() - offsets.back());
}

void SerializationArray::serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnArray & column_array = assert_cast<const ColumnArray &>(column);
    ColumnArray::OffsetsView offsets = column_array.getOffsets();

    size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
    size_t next_offset = offsets[row_num];

    const IColumn & nested_column = column_array.getData();

    const size_t level = settings.hive_text.nesting_level;
    const char separator = getHiveTextDelimiter(settings, level);

    auto child_settings = settings;
    child_settings.hive_text.nesting_level = level + 1;

    for (size_t i = offset; i < next_offset; ++i)
    {
        if (i != offset)
            writeChar(separator, ostr);

        nested->serializeTextHive(nested_column, i, ostr, child_settings);
    }
}

void SerializationArray::serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeTextImpl(column, row_num, ostr,
        [&](const IColumn & nested_column, size_t i)
        {
            nested->serializeTextQuoted(nested_column, i, ostr, settings);
        });
}


void SerializationArray::deserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, bool whole) const
{
    deserializeTextImpl(column, istr,
        [&](IColumn & nested_column)
        {
            if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(nested_column))
                SerializationNullable::deserializeNullAsDefaultOrNestedTextQuoted(nested_column, istr, settings, nested, nested_type.get());
            else
                nested->deserializeTextQuoted(nested_column, istr, settings);
        }, false);

    if (whole && !istr.eof())
        throwUnexpectedDataAfterParsedValue(column, istr, settings, "Array");
}

bool SerializationArray::tryDeserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings, bool whole) const
{
    auto read_nested = [&](IColumn & nested_column)
    {
        if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(nested_column))
            return SerializationNullable::tryDeserializeNullAsDefaultOrNestedTextQuoted(nested_column, istr, settings, nested, nested_type.get());
        return nested->tryDeserializeTextQuoted(nested_column, istr, settings);
    };

    bool ok = deserializeTextImpl<bool>(column, istr, std::move(read_nested), false);

    if (!ok)
        return false;

    if (whole && !istr.eof())
    {
        column.popBack(1);
        return false;
    }

    return true;
}

void SerializationArray::serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnArray & column_array = assert_cast<const ColumnArray &>(column);
    ColumnArray::OffsetsView offsets = column_array.getOffsets();

    size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
    size_t next_offset = offsets[row_num];

    const IColumn & nested_column = column_array.getData();

    writeChar('[', ostr);
    for (size_t i = offset; i < next_offset; ++i)
    {
        if (i != offset)
            writeChar(',', ostr);
        nested->serializeTextJSON(nested_column, i, ostr, settings);
    }
    writeChar(']', ostr);
}

void SerializationArray::serializeTextJSONPretty(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings, size_t indent) const
{
    const ColumnArray & column_array = assert_cast<const ColumnArray &>(column);
    ColumnArray::OffsetsView offsets = column_array.getOffsets();

    size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
    size_t next_offset = offsets[row_num];

    const IColumn & nested_column = column_array.getData();

    if (offset == next_offset)
    {
        writeCString("[]", ostr);
        return;
    }

    auto nested_column_type = removeNullable(column_array.getDataPtr())->getDataType();
    bool print_each_element_on_separate_line =
        nested_column_type == TypeIndex::Array ||
        nested_column_type == TypeIndex::Map ||
        nested_column_type == TypeIndex::Object ||
        nested_column_type == TypeIndex::Tuple;


    writeChar('[', ostr);
    for (size_t i = offset; i < next_offset; ++i)
    {
        if (i != offset)
            writeChar(',', ostr);

        if (print_each_element_on_separate_line)
        {
            writeChar('\n', ostr);
            writeChar(settings.json.pretty_print_indent, (indent + 1) * settings.json.pretty_print_indent_multiplier, ostr);
        }

        nested->serializeTextJSONPretty(nested_column, i, ostr, settings, indent + 1);
    }

    if (print_each_element_on_separate_line)
    {
        writeChar('\n', ostr);
        writeChar(settings.json.pretty_print_indent, indent * settings.json.pretty_print_indent_multiplier, ostr);
    }
    writeChar(']', ostr);
}


template <typename ReturnType>
ReturnType SerializationArray::deserializeTextJSONImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto deserialize_nested = [&settings, this](IColumn & nested_column, ReadBuffer & buf) -> ReturnType
    {
        if constexpr (std::is_same_v<ReturnType, void>)
        {
            if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(nested_column))
                SerializationNullable::deserializeNullAsDefaultOrNestedTextJSON(nested_column, buf, settings, nested, nested_type.get());
            else
                nested->deserializeTextJSON(nested_column, buf, settings);
        }
        else
        {
            if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(nested_column))
                return SerializationNullable::tryDeserializeNullAsDefaultOrNestedTextJSON(nested_column, buf, settings, nested, nested_type.get());
            return nested->tryDeserializeTextJSON(nested_column, buf, settings);
        }
    };

    if (settings.json.empty_as_default)
        return deserializeTextImpl<ReturnType>(column, istr,
            [&deserialize_nested, &istr, this](IColumn & nested_column) -> ReturnType
            {
                return JSONUtils::deserializeEmpyStringAsDefaultOrNested<ReturnType>(nested_column, istr, deserialize_nested, nested_type.get());
            }, false);
    return deserializeTextImpl<ReturnType>(
        column,
        istr,
        [&deserialize_nested, &istr](IColumn & nested_column) -> ReturnType { return deserialize_nested(nested_column, istr); },
        false);
}


void SerializationArray::deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeTextJSONImpl<void>(column, istr, settings);
}

bool SerializationArray::tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    return deserializeTextJSONImpl<bool>(column, istr, settings);
}


void SerializationArray::serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnArray & column_array = assert_cast<const ColumnArray &>(column);
    ColumnArray::OffsetsView offsets = column_array.getOffsets();

    size_t offset = offsets[static_cast<ssize_t>(row_num) - 1];
    size_t next_offset = offsets[row_num];

    const IColumn & nested_column = column_array.getData();

    writeCString("<array>", ostr);
    for (size_t i = offset; i < next_offset; ++i)
    {
        writeCString("<elem>", ostr);
        nested->serializeTextXML(nested_column, i, ostr, settings);
        writeCString("</elem>", ostr);
    }
    writeCString("</array>", ostr);
}


void SerializationArray::serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    /// There is no good way to serialize an array in CSV. Therefore, we serialize it into a string, and then write the resulting string in CSV.
    WriteBufferFromOwnString wb;
    serializeText(column, row_num, wb, settings);
    writeCSV(wb.str(), ostr);
}


void SerializationArray::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String s;
    readCSV(s, istr, settings.csv);
    ReadBufferFromString rb(s);

    if (settings.csv.arrays_as_nested_csv)
    {
        deserializeTextImpl(column, rb,
            [&](IColumn & nested_column)
            {
                if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(nested_column))
                    SerializationNullable::deserializeNullAsDefaultOrNestedTextCSV(nested_column, rb, settings, nested, nested_type.get());
                else
                    nested->deserializeTextCSV(nested_column, rb, settings);
            }, true);
    }
    else
    {
        deserializeTextImpl(column, rb,
            [&](IColumn & nested_column)
            {
                if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(nested_column))
                    SerializationNullable::deserializeNullAsDefaultOrNestedTextQuoted(nested_column, rb, settings, nested, nested_type.get());
                else
                    nested->deserializeTextQuoted(nested_column, rb, settings);
            }, true);
    }
}

bool SerializationArray::tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String s;
    if (!tryReadCSV(s, istr, settings.csv))
        return false;
    ReadBufferFromString rb(s);

    if (settings.csv.arrays_as_nested_csv)
    {
        auto read_nested = [&](IColumn & nested_column)
        {
            if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(nested_column))
                return SerializationNullable::tryDeserializeNullAsDefaultOrNestedTextCSV(nested_column, rb, settings, nested, nested_type.get());
            return nested->tryDeserializeTextCSV(nested_column, rb, settings);
        };

        return deserializeTextImpl<bool>(column, rb, read_nested, true);
    }

    auto read_nested = [&](IColumn & nested_column)
    {
        if (settings.null_as_default && !isColumnNullableOrLowCardinalityNullable(nested_column))
            return SerializationNullable::tryDeserializeNullAsDefaultOrNestedTextQuoted(nested_column, rb, settings, nested, nested_type.get());
        return nested->tryDeserializeTextQuoted(nested_column, rb, settings);
    };

    return deserializeTextImpl<bool>(column, rb, read_nested, true);
}

}
