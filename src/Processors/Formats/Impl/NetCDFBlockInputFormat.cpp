#include <Processors/Formats/Impl/NetCDFBlockInputFormat.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>
#include <Formats/castColumnToRequestedType.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/ReadBufferFromFileDescriptor.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/WithFileSize.h>
#include <IO/WriteBufferFromVector.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/transformEndianness.h>
#include <Core/Defines.h>

#include <base/arithmeticOverflow.h>
#include <base/sort.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <queue>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int THERE_IS_NO_COLUMN;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int TYPE_MISMATCH;
}

namespace
{

/// A range of elements smaller than this is read contiguously even when most of it is not needed
/// by the chunk: one large read is cheaper than collecting the needed elements run by run.
constexpr UInt64 min_sparse_read_range_bytes = 8 * 1024 * 1024;

/// The budget of the values of one chunk when `input_format_max_block_size_bytes` is not set. The
/// number of rows of a chunk is otherwise bounded only by the number of rows of the file, and a
/// wide value broadcast over many rows, such as a long `char` label of a large grid, would be
/// materialized in every row of the chunk before a `LIMIT` could stop the query.
constexpr UInt64 default_max_chunk_bytes = 16 * 1024 * 1024;

/// The size of the data of the source when it is known without reading the data, `std::nullopt`
/// otherwise. Only the size is needed, not random access, so it depends neither on
/// `input_format_allow_seeks` nor on whether the source can actually seek (an HTTP server without
/// range requests still reports `Content-Length`). The reported size is the size of the data only
/// for a seekable buffer, not for a decompressing one, which reports the size of the compressed
/// data, and a file descriptor has to be a regular file for that: a pipe reports zero. Format
/// detection wraps the source in `PeekableReadBuffer`, which does not change the data, so the size
/// of the wrapped source is the size of the data.
/// The source under the wrappers of `PeekableReadBuffer`, which format detection and schema
/// inference put over the source and which do not change the data.
ReadBuffer & unwrapPeekableReadBuffers(ReadBuffer & in)
{
    ReadBuffer * source = &in;
    while (auto * peekable = dynamic_cast<PeekableReadBuffer *>(source))
        source = &peekable->getSubBuffer();
    return *source;
}

std::optional<UInt64> tryGetSizeOfData(ReadBuffer & in)
{
    ReadBuffer * source = &unwrapPeekableReadBuffers(in);

    auto * seekable = dynamic_cast<SeekableReadBuffer *>(source);
    auto * descriptor = dynamic_cast<ReadBufferFromFileDescriptor *>(source);
    if (seekable && isBufferWithFileSize(*source) && (!descriptor || descriptor->checkIfActuallySeekable()))
        return tryGetFileSizeFromReadBuffer(*source);

    return std::nullopt;
}

/// Checks that the data of every variable is inside the file, which the header alone does not
/// guarantee: it stores the offset of the data of a variable, and the number of records, without
/// any relation to the actual size of the file, so a truncated file has a well-formed header.
void checkDataFitsInFile(const NetCDFHeader & header, UInt64 file_size)
{
    for (const auto & variable : header.variables)
    {
        UInt64 required_size = 0;
        bool overflow = false;

        if (!variable.is_record)
        {
            overflow = common::addOverflow(variable.begin, variable.slab_size, required_size);
        }
        else if (header.num_records != 0)
        {
            overflow = common::mulOverflow(header.num_records - 1, header.record_size, required_size)
                || common::addOverflow(required_size, variable.begin, required_size)
                || common::addOverflow(required_size, variable.slab_size, required_size);
        }

        if (overflow || required_size > file_size)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The data of the variable {} does not fit in the NetCDF file: it needs {} bytes, but the file is {} bytes",
                variable.name, overflow ? "more than 2^64" : std::to_string(required_size), file_size);
    }
}

/// The approximate size in memory of one value of a type that the reader creates rather than
/// reads: a default value of a column that the file lacks, or the result of a cast. A type of
/// values of variable size, such as String, takes the memory of its default value, which holds
/// the offsets and the null maps, plus `data_bytes` of the data of the value.
UInt64 approximateValueBytes(const IDataType & type, UInt64 data_bytes)
{
    if (type.haveMaximumSizeOfValue())
        return type.getMaximumSizeOfValueInMemory();

    auto column = type.createColumn();
    column->insertDefault();
    UInt64 default_bytes = column->byteSize();
    UInt64 value_bytes = 0;
    if (common::addOverflow(default_bytes, data_bytes, value_bytes))
        return std::numeric_limits<UInt64>::max();
    return value_bytes;
}

DataTypePtr getDataType(NetCDFType type)
{
    switch (type)
    {
        case NetCDFType::Byte: return make_intrusive<DataTypeInt8>();
        case NetCDFType::Char: return make_intrusive<DataTypeString>();
        case NetCDFType::Short: return make_intrusive<DataTypeInt16>();
        case NetCDFType::Int: return make_intrusive<DataTypeInt32>();
        case NetCDFType::Float: return make_intrusive<DataTypeFloat32>();
        case NetCDFType::Double: return make_intrusive<DataTypeFloat64>();
        case NetCDFType::UByte: return make_intrusive<DataTypeUInt8>();
        case NetCDFType::UShort: return make_intrusive<DataTypeUInt16>();
        case NetCDFType::UInt: return make_intrusive<DataTypeUInt32>();
        case NetCDFType::Int64: return make_intrusive<DataTypeInt64>();
        case NetCDFType::UInt64: return make_intrusive<DataTypeUInt64>();
    }
    return nullptr;
}

/// The `_Unsigned` attribute of the netCDF conventions changes the interpretation of the bits of
/// the signed integer types: the three which classic NetCDF has and the 64-bit one of `CDF-5`. Its
/// value is a `char` string, `true` or `True` (the reference decoder `netCDF4` accepts both). The
/// zero bytes of the text are removed first, as the reference decoder does: a C writer that passes
/// `sizeof("true")` to `nc_put_att_text` stores the terminating zero byte as well.
bool hasUnsignedAttribute(const NetCDFVariable & variable)
{
    const auto * attribute = variable.tryGetAttribute("_Unsigned");
    if (!attribute || attribute->type != NetCDFType::Char)
        return false;

    String text;
    for (char c : attribute->data)
    {
        if (c != '\0')
            text += c;
        /// Longer than any of the recognized spellings.
        if (text.size() > 4)
            return false;
    }
    return text == "true" || text == "True";
}

DataTypePtr getDataType(const NetCDFVariable & variable)
{
    if (hasUnsignedAttribute(variable))
    {
        switch (variable.type)
        {
            case NetCDFType::Byte: return make_intrusive<DataTypeUInt8>();
            case NetCDFType::Short: return make_intrusive<DataTypeUInt16>();
            case NetCDFType::Int: return make_intrusive<DataTypeUInt32>();
            case NetCDFType::Int64: return make_intrusive<DataTypeUInt64>();
            default: break;
        }
    }

    return getDataType(variable.type);
}

/// Puts the axes in an order that agrees with the order of the axes of every variable, so that a
/// variable that uses all of them is stored in exactly the order the rows are produced. Among the
/// axes that are not ordered relative to each other, the one whose dimension is declared first in
/// the file goes first.
VectorWithMemoryTracking<size_t> orderRowAxes(size_t num_axes, const VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> & variable_axes)
{
    VectorWithMemoryTracking<bool> is_used(num_axes, false);
    VectorWithMemoryTracking<UnorderedSetWithMemoryTracking<size_t>> successors(num_axes);
    VectorWithMemoryTracking<size_t> in_degree(num_axes, 0);
    size_t num_used = 0;

    for (const auto & axes : variable_axes)
    {
        for (size_t i = 0; i < axes.size(); ++i)
        {
            if (!is_used[axes[i]])
            {
                is_used[axes[i]] = true;
                ++num_used;
            }

            if (i + 1 < axes.size() && successors[axes[i]].insert(axes[i + 1]).second)
                ++in_degree[axes[i + 1]];
        }
    }

    VectorWithMemoryTracking<size_t> order;
    order.reserve(num_used);
    VectorWithMemoryTracking<bool> is_ordered(num_axes, false);

    /// The axes that can go next: the ones with no unordered predecessor, the smallest id first.
    /// An axis gets here at most once, when its last predecessor is ordered, so the whole ordering
    /// takes O((axes + edges) * log(axes)) rather than a scan of all the axes for every axis. The
    /// number of axes is not bounded by the amount of data: a file of one row can have hundreds of
    /// thousands of them, as repeated uses of dimensions of length one.
    std::priority_queue<size_t, VectorWithMemoryTracking<size_t>, std::greater<>> ready;
    for (size_t i = 0; i < num_axes; ++i)
        if (is_used[i] && in_degree[i] == 0)
            ready.push(i);

    /// Every axis before this one is either unused or already ordered.
    size_t first_unordered = 0;

    while (order.size() < num_used)
    {
        size_t chosen = 0;
        if (!ready.empty())
        {
            chosen = ready.top();
            ready.pop();
        }
        else
        {
            /// The orders of the axes of two variables contradict each other, which is possible
            /// only in a file where, for example, one variable has the dimensions (x, y) and
            /// another one has (y, x). Any order will disagree with one of them, so take the first
            /// axis that is left.
            while (!is_used[first_unordered] || is_ordered[first_unordered])
                ++first_unordered;
            chosen = first_unordered;
        }

        is_ordered[chosen] = true;
        order.push_back(chosen);

        /// A successor that is already ordered was taken out of turn to break a contradiction.
        for (size_t successor : successors[chosen])
        {
            --in_degree[successor];
            if (in_degree[successor] == 0 && !is_ordered[successor])
                ready.push(successor);
        }
    }

    return order;
}

}

NamesAndTypesList NetCDFTableLayout::getNamesAndTypes() const
{
    NamesAndTypesList result;
    for (const auto & column : columns)
        result.emplace_back(column.name, column.type);
    return result;
}

NetCDFTableLayout getNetCDFTableLayout(const NetCDFHeader & header, const FormatSettings & settings)
{
    NetCDFTableLayout layout;

    /// The classic format has no string type: a string is an array of characters, and the last
    /// dimension of a `char` variable can be the length of the strings rather than a dimension of
    /// the row space. It is one only when nothing else in the file needs it as a real axis, which is
    /// the condition that `xarray` documents for its `concat_characters`: the dimension has no
    /// variable of its own, and it is used nowhere but as the last dimension of a `char` variable.
    /// Otherwise, as in `char station(station)` or in a file where a numeric variable is also over
    /// the would-be length dimension, the dimension stays in the row space, and the `char` variable
    /// is read as one character per row.
    /// The unlimited dimension is never a length, because it is always the first one.
    VectorWithMemoryTracking<bool> is_string_length(header.dimensions.size(), true);

    for (size_t i = 0; i < header.dimensions.size(); ++i)
        if (header.dimensions[i].is_unlimited)
            is_string_length[i] = false;

    UnorderedSetWithMemoryTracking<std::string_view> variable_names;
    for (const auto & variable : header.variables)
        variable_names.insert(variable.name);

    /// A variable with the name of a dimension describes that dimension, so the dimension is a part
    /// of the row space even if only `char` variables are over it.
    for (size_t i = 0; i < header.dimensions.size(); ++i)
        if (variable_names.contains(header.dimensions[i].name))
            is_string_length[i] = false;

    for (const auto & variable : header.variables)
    {
        for (size_t position = 0; position < variable.dimension_ids.size(); ++position)
        {
            bool is_trailing_char_dimension = variable.type == NetCDFType::Char
                && position + 1 == variable.dimension_ids.size();
            if (!is_trailing_char_dimension)
                is_string_length[variable.dimension_ids[position]] = false;
        }
    }

    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> effective_dimensions(header.variables.size());
    VectorWithMemoryTracking<UInt64> string_lengths(header.variables.size(), 1);
    VectorWithMemoryTracking<bool> has_string_length_dimension(header.variables.size(), false);

    for (size_t i = 0; i < header.variables.size(); ++i)
    {
        const auto & variable = header.variables[i];
        effective_dimensions[i].assign(variable.dimension_ids.begin(), variable.dimension_ids.end());

        if (variable.type == NetCDFType::Char && !effective_dimensions[i].empty()
            && is_string_length[effective_dimensions[i].back()])
        {
            string_lengths[i] = header.dimensions[effective_dimensions[i].back()].length;
            effective_dimensions[i].pop_back();
            has_string_length_dimension[i] = true;
        }
    }

    /// A variable may use the same dimension more than once, as in `correlation(instrument,
    /// instrument)`, and then each occurrence is an axis of the row space of its own: such a
    /// variable is read as one row per combination of the indexes along its axes. The first use of
    /// a dimension is the axis with the id of the dimension itself, so that the k-th use of a
    /// dimension means the same axis in every variable.
    layout.axis_dimensions.resize(header.dimensions.size());
    for (size_t i = 0; i < header.dimensions.size(); ++i)
        layout.axis_dimensions[i] = i;

    MapWithMemoryTracking<std::pair<size_t, size_t>, size_t> axis_of_repeated_use;
    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> variable_axes(header.variables.size());

    for (size_t i = 0; i < header.variables.size(); ++i)
    {
        UnorderedMapWithMemoryTracking<size_t, size_t> uses;
        for (size_t dimension_id : effective_dimensions[i])
        {
            size_t & num_uses = uses[dimension_id];
            size_t use = num_uses;
            ++num_uses;
            if (use == 0)
            {
                variable_axes[i].push_back(dimension_id);
            }
            else
            {
                auto [it, inserted] = axis_of_repeated_use.emplace(
                    std::pair{dimension_id, use}, layout.axis_dimensions.size());
                if (inserted)
                    layout.axis_dimensions.push_back(dimension_id);
                variable_axes[i].push_back(it->second);
            }
        }
    }

    layout.row_axes = orderRowAxes(layout.axis_dimensions.size(), variable_axes);

    bool has_empty_row_axis = false;
    for (size_t axis_id : layout.row_axes)
    {
        UInt64 length = header.dimensions[layout.axis_dimensions[axis_id]].length;
        layout.row_axis_lengths.push_back(length);
        has_empty_row_axis |= length == 0;
    }

    /// An empty axis makes the Cartesian product empty whatever the lengths of the other axes are,
    /// so the product of the other axes may not fit in 64 bits, wherever the empty axis is.
    layout.num_rows = has_empty_row_axis ? 0 : 1;
    if (!has_empty_row_axis)
    {
        for (UInt64 length : layout.row_axis_lengths)
            if (common::mulOverflow(layout.num_rows, length, layout.num_rows))
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                    "The number of rows of the NetCDF file does not fit in 64 bits");
    }

    UnorderedMapWithMemoryTracking<std::string_view, size_t> variable_ids;
    for (size_t i = 0; i < header.variables.size(); ++i)
        if (!variable_ids.emplace(header.variables[i].name, i).second)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The NetCDF file has more than one variable named {}", header.variables[i].name);

    /// The columns with the indexes along the dimensions come first, so that the columns with the
    /// data of the variables keep the order they have in the file.
    if (settings.netcdf.add_dimension_columns)
    {
        /// The name of a generated column has to differ from the name of a variable and from the
        /// name of another generated column, or one of the columns would be unreachable.
        UnorderedSetWithMemoryTracking<String> used_column_names;
        for (const auto & variable : header.variables)
            used_column_names.insert(variable.name);

        /// For every dimension, the first candidate for the name of a column that was not found
        /// taken yet: 0 is the name of the dimension, 1 is the name with the `_index` suffix, and
        /// a larger one has the number appended as well.
        UnorderedMapWithMemoryTracking<std::string_view, size_t> next_column_name_attempts;

        for (size_t position = 0; position < layout.row_axes.size(); ++position)
        {
            size_t axis_id = layout.row_axes[position];
            const auto & dimension = header.dimensions[layout.axis_dimensions[axis_id]];

            /// A coordinate variable already provides the values along its dimension. It is a
            /// variable that has the name of the dimension and is one-dimensional over it - a
            /// variable that merely shares the name says nothing about the axis, and then the index
            /// along the dimension is only available as a column of its own. The shape is judged
            /// after the string-length dimension of a `char` variable has been stripped: such a
            /// variable, as in `char station(station, nchar)`, is read as one string per index of
            /// the dimension, which are exactly the values along the axis. A coordinate variable
            /// describes only the axis of the first use of its dimension: along the axis of a
            /// repeated use the index is available only as a column of its own.
            auto it = variable_ids.find(dimension.name);
            bool has_coordinate_variable = it != variable_ids.end()
                && variable_axes[it->second] == VectorWithMemoryTracking<size_t>{axis_id};

            if (has_coordinate_variable)
                continue;

            /// The name of the dimension is taken by a variable that is not a coordinate variable,
            /// or by the column of another axis of the same dimension. The names are never
            /// released, so the candidates that were found taken for a dimension stay taken, and
            /// the search for the next axis of that dimension continues from where the previous
            /// one stopped. Otherwise a variable that repeats a dimension many times would make
            /// the number of the probes quadratic.
            auto make_column_name = [&](size_t attempt) -> String
            {
                if (attempt == 0)
                    return dimension.name;
                if (attempt == 1)
                    return dimension.name + "_index";
                return dimension.name + "_index_" + std::to_string(attempt);
            };

            size_t & attempt = next_column_name_attempts[dimension.name];
            String column_name = make_column_name(attempt);
            while (used_column_names.contains(column_name))
            {
                ++attempt;
                column_name = make_column_name(attempt);
            }

            NetCDFTableLayout::Column column;
            column.name = std::move(column_name);
            used_column_names.insert(column.name);
            column.type = make_intrusive<DataTypeUInt64>();
            column.axis_position = position;
            layout.columns.push_back(std::move(column));
        }
    }

    for (size_t i = 0; i < header.variables.size(); ++i)
    {
        const auto & variable = header.variables[i];

        NetCDFTableLayout::Column column;
        column.name = variable.name;
        column.variable = &variable;
        column.is_string = variable.type == NetCDFType::Char;
        column.has_string_length_dimension = has_string_length_dimension[i];
        column.element_size = column.is_string ? string_lengths[i] : netCDFTypeSize(variable.type);
        column.axis_ids = variable_axes[i];
        column.type = getDataType(variable);

        column.num_elements = 1;
        for (size_t axis_id : column.axis_ids)
            column.num_elements *= header.dimensions[layout.axis_dimensions[axis_id]].length;

        /// A variable can declare the value that marks the data that is missing. The `_FillValue`
        /// attribute must be scalar; `missing_value` may hold several sentinels. A `char` variable
        /// exposed as strings is the exception to both: its attribute is one string sentinel, of any
        /// length, after its trailing padding is removed.
        if (settings.netcdf.fill_value_as_null)
        {
            for (std::string_view attribute_name : {"_FillValue", "missing_value"})
            {
                const auto * attribute = variable.tryGetAttribute(attribute_name);
                if (attribute_name == "_FillValue" && !column.has_string_length_dimension
                    && attribute && attribute->type == variable.type && attribute->num_elements != 1)
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "The _FillValue attribute of the variable {} must be scalar, but has {} values",
                        variable.name, attribute->num_elements);

                if (attribute && attribute->type == variable.type && attribute->num_elements != 0
                    && attribute->data.size() == attribute->num_elements * netCDFTypeSize(variable.type))
                {
                    if (column.has_string_length_dimension)
                    {
                        size_t length = attribute->data.size();
                        while (length != 0 && attribute->data[length - 1] == '\0')
                            --length;
                        column.null_values.push_back({std::string_view(attribute->data.data(), length), length});
                    }
                    else
                    {
                        column.null_values.push_back({std::string_view(attribute->data), netCDFTypeSize(variable.type)});
                    }
                    column.type = makeNullable(column.type);
                }
            }
        }

        layout.columns.push_back(std::move(column));
    }

    return layout;
}


NetCDFBlockInputFormat::NetCDFBlockInputFormat(ReadBuffer & in_, SharedHeader header_, const FormatSettings & format_settings_)
    : IInputFormat(std::move(header_), &in_), format_settings(format_settings_), block_missing_values(getPort().getHeader().columns())
{
}

void NetCDFBlockInputFormat::resetParser()
{
    IInputFormat::resetParser();

    is_initialized = false;
    states.clear();
    block_missing_values.clear();
    layout = {};
    moving_axes.clear();
    netcdf_header = {};
    content.clear();
    seekable_in = nullptr;
    file_size = 0;
    current_row = 0;
    max_chunk_rows = 0;
    approx_bytes_read_for_chunk = 0;
}

void NetCDFBlockInputFormat::readAt(UInt64 offset, UInt64 size, char * to)
{
    if (offset > file_size || size > file_size - offset)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Cannot read {} bytes at the offset {} of the NetCDF file of {} bytes", size, offset, file_size);

    approx_bytes_read_for_chunk += size;

    if (seekable_in)
    {
        seekable_in->seek(static_cast<off_t>(offset), SEEK_SET);
        seekable_in->readStrict(to, size);
        return;
    }

    memcpy(to, content.data() + offset, size);
}

void NetCDFBlockInputFormat::prepareNullValues(ColumnState & state)
{
    const auto & column = *state.column;
    auto & result = state.null_values;
    const bool is_float = column.variable->type == NetCDFType::Float || column.variable->type == NetCDFType::Double;
    const size_t size = column.element_size;

    /// The values of the integer types of one or two bytes are deduplicated by a bitmap, which
    /// keeps the prepared sentinels small even for a huge attribute.
    VectorWithMemoryTracking<UInt8> seen;
    if (!is_float && size <= 2)
        seen.assign(size_t(1) << (8 * size), 0);

    size_t num_processed = 0;
    for (const auto & sentinels : column.null_values)
    {
        if (sentinels.value_size != size)
            continue;

        for (size_t offset = 0; offset + size <= sentinels.data.size(); offset += size)
        {
            /// Preparing a `missing_value` attribute of millions of values takes a while.
            ++num_processed;
            if (num_processed % 65536 == 0 && isCancelled())
                return;

            const char * value = sentinels.data.data() + offset;
            if (column.variable->type == NetCDFType::Float)
            {
                Float32 sentinel = 0;
                memcpy(&sentinel, value, sizeof(sentinel));
                transformEndianness<std::endian::native, std::endian::big>(sentinel);
                if (std::isnan(sentinel))
                    result.has_nan = true;
                else
                    result.floats.push_back(static_cast<Float64>(sentinel));
            }
            else if (column.variable->type == NetCDFType::Double)
            {
                Float64 sentinel = 0;
                memcpy(&sentinel, value, sizeof(sentinel));
                transformEndianness<std::endian::native, std::endian::big>(sentinel);
                if (std::isnan(sentinel))
                    result.has_nan = true;
                else
                    result.floats.push_back(sentinel);
            }
            else
            {
                /// The bits of the value in the big-endian order of the file.
                UInt64 sentinel = 0;
                for (size_t i = 0; i < size; ++i)
                    sentinel = (sentinel << 8) | static_cast<UInt8>(value[i]);

                if (seen.empty())
                    result.integers.push_back(sentinel);
                else
                    seen[sentinel] = 1;
            }
        }
    }

    if (!seen.empty())
    {
        for (size_t i = 0; i < seen.size(); ++i)
            if (seen[i])
                result.integers.push_back(i);
    }
    else
    {
        ::sort(result.integers.begin(), result.integers.end());
        result.integers.erase(std::unique(result.integers.begin(), result.integers.end()), result.integers.end());
    }

    /// `-0.0` and `+0.0` are equal, so the sorted values are searched as values, not as bits.
    ::sort(result.floats.begin(), result.floats.end());
    result.floats.erase(std::unique(result.floats.begin(), result.floats.end()), result.floats.end());
    result.integers.shrink_to_fit();
    result.floats.shrink_to_fit();
}

void NetCDFBlockInputFormat::initialize()
{
    is_initialized = true;

    /// The input buffer is always set. The explicit check tells the static analyzer so: otherwise it
    /// derives a null input from a null result of the cast below.
    if (!in)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The input buffer of the NetCDF format is not set");
    ReadBuffer & input = *in;
    /// The data is read by absolute offsets, so a `PeekableReadBuffer` left over a seekable source
    /// by schema inference (as `StorageFile` does for a file descriptor) is bypassed: the source
    /// under it still gives random access, and nothing is read through the wrapper afterwards.
    ReadBuffer & source = unwrapPeekableReadBuffers(input);
    auto * seekable = dynamic_cast<SeekableReadBuffer *>(&source);
    if (seekable && format_settings.seekable_read && isBufferWithFileSize(source) && seekable->checkIfActuallySeekable())
    {
        seekable_in = seekable;
        file_size = getFileSizeFromReadBuffer(source);
        seekable_in->seek(0, SEEK_SET);
        netcdf_header = readNetCDFHeader(source);
    }
    else if (need_only_count)
    {
        /// Counting needs only the header and the size of the file, which validates the header
        /// and gives the number of records of a file written in the streaming mode, so the input
        /// is not kept in memory. When the source does not report its size, the data after the
        /// header is skipped to measure it.
        std::optional<UInt64> known_size = tryGetSizeOfData(input);
        size_t start = input.count();
        netcdf_header = readNetCDFHeader(input);

        if (known_size)
        {
            file_size = *known_size;
        }
        else
        {
            while (!input.eof())
            {
                if (isCancelled())
                    return;
                input.position() = input.buffer().end();
            }
            file_size = input.count() - start;
        }
    }
    else
    {
        /// The data of the variables is scattered over the file and is not read in the order in
        /// which it is stored, so an input that cannot be seeked has to be kept in memory.
        /// The copy stops when the query is cancelled, and a partially copied file is not parsed.
        /// The buffer is tracked by the memory tracker, so a file that does not fit in the memory
        /// limit fails here instead of being copied anyway.
        {
            WriteBufferFromVector<PODArray<char>> content_out(content);
            while (!input.eof())
            {
                if (isCancelled())
                    break;
                content_out.write(input.position(), input.available());
                input.position() = input.buffer().end();
            }
            content_out.finalize();
        }

        if (isCancelled())
        {
            content.clear();
            content.shrink_to_fit();
            return;
        }

        file_size = content.size();
        ReadBufferFromMemory content_in(content.data(), content.size());
        netcdf_header = readNetCDFHeader(content_in);
    }

    netcdf_header.resolveNumberOfRecords(file_size);
    checkDataFitsInFile(netcdf_header, file_size);

    layout = getNetCDFTableLayout(netcdf_header, format_settings);

    UnorderedMapWithMemoryTracking<std::string_view, const NetCDFTableLayout::Column *> columns_by_name;
    for (const auto & column : layout.columns)
        columns_by_name.emplace(column.name, &column);

    /// The axes of length one never change their position, so only the other axes take part in
    /// computing the indexes of the values. They are at most 64, because the number of rows is
    /// their product, so the strides of a column take constant memory however many unit dimensions
    /// the file has.
    static constexpr size_t no_moving_axis = std::numeric_limits<size_t>::max();
    moving_axes.clear();
    VectorWithMemoryTracking<size_t> moving_index_of_position(layout.row_axes.size(), no_moving_axis);
    for (size_t position = 0; position < layout.row_axes.size(); ++position)
    {
        if (layout.row_axis_lengths[position] > 1)
        {
            moving_index_of_position[position] = moving_axes.size();
            moving_axes.push_back(position);
        }
    }

    UnorderedMapWithMemoryTracking<size_t, size_t> position_of_axis;
    for (size_t position = 0; position < layout.row_axes.size(); ++position)
        position_of_axis[layout.row_axes[position]] = position;

    auto set_stride = [&](ColumnState & state, size_t position, UInt64 stride)
    {
        size_t moving_index = moving_index_of_position[position];
        if (moving_index != no_moving_axis)
            state.strides[moving_index] = stride;
    };

    for (const auto & requested : getPort().getHeader())
    {
        auto it = columns_by_name.find(requested.name);
        if (it == columns_by_name.end())
        {
            /// A schema that is inferred in the `union` mode of `schema_inference_mode` has the
            /// variables of all the files, so a file may lack some of its columns.
            if (!format_settings.netcdf.allow_missing_columns)
                throw Exception(ErrorCodes::THERE_IS_NO_COLUMN,
                    "The NetCDF file has no variable named {}", requested.name);

            states.emplace_back();
            continue;
        }

        ColumnState state;
        state.column = it->second;
        state.strides.assign(moving_axes.size(), 0);

        if (state.column->variable)
        {
            UInt64 stride = 1;
            for (size_t i = state.column->axis_ids.size(); i > 0; --i)
            {
                size_t axis_id = state.column->axis_ids[i - 1];
                set_stride(state, position_of_axis.at(axis_id), stride);
                stride *= netcdf_header.dimensions[layout.axis_dimensions[axis_id]].length;
            }

            state.is_identity = state.column->axis_ids == layout.row_axes;
            state.is_constant = state.column->axis_ids.empty();

            /// The sentinels of a `char` variable read as one character per row are single bytes,
            /// prepared like those of a numeric column, so a large `missing_value` attribute is not
            /// scanned for every row.
            if ((!state.column->is_string || !state.column->has_string_length_dimension) && !state.column->null_values.empty())
            {
                prepareNullValues(state);
                if (isCancelled())
                    return;
            }
        }
        else
        {
            /// The index along an axis is its own position in the row space.
            set_stride(state, state.column->axis_position, 1);
        }

        states.push_back(std::move(state));
    }

    /// The approximate size of one row in memory: the value of every column, the offset of a
    /// String and the byte of the null map of a Nullable column. A column that the file lacks
    /// takes the memory of the default values of the requested type, and a column of another
    /// type than the variable takes the memory of the result of the cast in addition.
    UInt64 row_bytes = 0;
    const auto & requested_header = getPort().getHeader();
    for (size_t i = 0; i < states.size(); ++i)
    {
        const auto & state = states[i];
        const auto & requested_type = *requested_header.getByPosition(i).type;
        UInt64 value_bytes = 0;

        if (!state.column)
        {
            value_bytes = approximateValueBytes(requested_type, 0);
        }
        else
        {
            const auto & column = *state.column;
            value_bytes = column.variable ? column.element_size : sizeof(UInt64);
            if (column.is_string)
                value_bytes += sizeof(UInt64);
            if (column.type->isNullable())
                value_bytes += 1;
            if (!requested_type.equals(*column.type))
                value_bytes += approximateValueBytes(requested_type, column.is_string ? column.element_size : 0);
        }

        if (common::addOverflow(row_bytes, value_bytes, row_bytes))
            row_bytes = std::numeric_limits<UInt64>::max();
    }

    UInt64 max_chunk_bytes = format_settings.max_block_size_bytes ? format_settings.max_block_size_bytes : default_max_chunk_bytes;
    max_chunk_rows = DEFAULT_BLOCK_SIZE;
    if (row_bytes != 0)
        max_chunk_rows = std::clamp<UInt64>(max_chunk_bytes / row_bytes, 1, DEFAULT_BLOCK_SIZE);
}

void NetCDFBlockInputFormat::readElements(
    const NetCDFTableLayout::Column & column, UInt64 first_element, UInt64 num_elements_to_read, char * to)
{
    const auto & variable = *column.variable;

    if (first_element + num_elements_to_read > column.num_elements)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Reading the values [{}, {}) of the variable {} of the NetCDF file, which has {} values",
            first_element, first_element + num_elements_to_read, variable.name, column.num_elements);

    UInt64 remaining_bytes = num_elements_to_read * column.element_size;
    UInt64 offset_in_data = first_element * column.element_size;

    if (!variable.is_record)
    {
        readAt(variable.begin + offset_in_data, remaining_bytes, to);
        return;
    }

    /// The records of all record variables are interleaved, so the data of one variable has to be
    /// collected from one record at a time.
    UInt64 record = offset_in_data / variable.slab_size;
    UInt64 offset_in_record = offset_in_data % variable.slab_size;

    while (remaining_bytes != 0)
    {
        UInt64 to_read = std::min(remaining_bytes, variable.slab_size - offset_in_record);
        readAt(variable.begin + record * netcdf_header.record_size + offset_in_record, to_read, to);

        to += to_read;
        remaining_bytes -= to_read;
        ++record;
        offset_in_record = 0;
    }
}

void NetCDFBlockInputFormat::loadElements(ColumnState & state, UInt64 first_element, UInt64 num_elements_to_read)
{
    if (num_elements_to_read == 0)
        return;

    if (state.buffer_num_elements != 0 && first_element >= state.buffer_first_element
        && first_element + num_elements_to_read <= state.buffer_first_element + state.buffer_num_elements)
        return;

    state.buffer.resize(num_elements_to_read * state.column->element_size);
    state.buffer_first_element = first_element;
    state.buffer_num_elements = num_elements_to_read;
    readElements(*state.column, first_element, num_elements_to_read, state.buffer.data());
}

void NetCDFBlockInputFormat::loadElementsSparse(ColumnState & state, PaddedPODArray<UInt64> & indexes)
{
    /// The buffer holds a set of elements that is not a contiguous range of the variable, so it
    /// must not serve a later contiguous load.
    state.buffer_first_element = 0;
    state.buffer_num_elements = 0;

    VectorWithMemoryTracking<UInt64> elements(indexes.begin(), indexes.end());
    std::sort(elements.begin(), elements.end());
    elements.erase(std::unique(elements.begin(), elements.end()), elements.end());

    const auto & column = *state.column;
    state.buffer.resize(elements.size() * column.element_size);
    char * to = state.buffer.data();

    /// Runs of consecutive elements are read together.
    for (size_t i = 0; i < elements.size();)
    {
        size_t run_end = i + 1;
        while (run_end < elements.size() && elements[run_end] == elements[run_end - 1] + 1)
            ++run_end;

        readElements(column, elements[i], run_end - i, to);
        to += (run_end - i) * column.element_size;
        i = run_end;
    }

    /// The values are addressed by their positions in the buffer from now on.
    for (auto & index : indexes)
        index = std::lower_bound(elements.begin(), elements.end(), index) - elements.begin();
}

void NetCDFBlockInputFormat::getElementIndexes(
    const ColumnState & state, UInt64 first_row, UInt64 count, PaddedPODArray<UInt64> & indexes) const
{
    indexes.resize(count);

    if (state.is_identity)
    {
        for (UInt64 i = 0; i < count; ++i)
            indexes[i] = first_row + i;
        return;
    }

    if (state.is_constant)
    {
        for (UInt64 i = 0; i < count; ++i)
            indexes[i] = 0;
        return;
    }

    /// Only the axes of length two and more are decomposed: the position along an axis of length
    /// one is always zero, and the strides are kept only for the other axes.
    size_t num_moving_axes = moving_axes.size();
    VectorWithMemoryTracking<UInt64> positions(num_moving_axes);
    UInt64 rest = first_row;
    for (size_t j = num_moving_axes; j > 0; --j)
    {
        UInt64 length = layout.row_axis_lengths[moving_axes[j - 1]];
        positions[j - 1] = rest % length;
        rest /= length;
    }

    UInt64 index = 0;
    for (size_t j = 0; j < num_moving_axes; ++j)
        index += positions[j] * state.strides[j];

    for (UInt64 row = 0; row < count; ++row)
    {
        indexes[row] = index;

        /// Move to the next row: increment the index along the last axis and carry over.
        for (size_t j = num_moving_axes; j > 0; --j)
        {
            UInt64 length = layout.row_axis_lengths[moving_axes[j - 1]];
            ++positions[j - 1];
            index += state.strides[j - 1];

            if (positions[j - 1] < length)
                break;

            index -= state.strides[j - 1] * length;
            positions[j - 1] = 0;
        }
    }
}

namespace
{

/// Whether the string of `size` bytes is one of the sentinels. The sentinels of a string have the
/// length of the whole attribute, so a value of another length matches none of them. There is one
/// sentinel per attribute, so this is not a scan of a large array.
bool isNullValue(const VectorWithMemoryTracking<NetCDFTableLayout::Column::NullValues> & null_values, const char * value, size_t size)
{
    for (const auto & sentinels : null_values)
    {
        if (sentinels.value_size != size)
            continue;

        if (size == 0)
            return true;

        for (size_t offset = 0; offset + size <= sentinels.data.size(); offset += size)
            if (0 == memcmp(value, sentinels.data.data() + offset, size))
                return true;
    }
    return false;
}

template <typename T>
void insertNumbers(IColumn & column, const char * data, UInt64 first_element, const PaddedPODArray<UInt64> & indexes, const NetCDFNumericNullValues & null_values)
{
    ColumnVector<T> * values = nullptr;
    NullMap * null_map = nullptr;

    if (auto * nullable = typeid_cast<ColumnNullable *>(&column))
    {
        values = &assert_cast<ColumnVector<T> &>(nullable->getNestedColumn());
        null_map = &nullable->getNullMapData();
    }
    else
    {
        values = &assert_cast<ColumnVector<T> &>(column);
    }

    auto & data_to = values->getData();
    size_t old_size = data_to.size();
    data_to.resize(old_size + indexes.size());

    if (null_map)
        null_map->resize_fill(old_size + indexes.size(), 0);

    for (size_t i = 0; i < indexes.size(); ++i)
    {
        const char * from = data + (indexes[i] - first_element) * sizeof(T);

        T value;
        memcpy(&value, from, sizeof(T));
        transformEndianness<std::endian::native, std::endian::big>(value);
        data_to[old_size + i] = value;

        if (!null_map)
            continue;

        /// A floating-point sentinel is compared by value, as the reference implementation does
        /// it, rather than by its bytes: `-0.0` equals the sentinel `+0.0`, and a NaN sentinel
        /// matches every NaN, whatever its payload is.
        bool is_null = false;
        if constexpr (std::is_floating_point_v<T>)
            is_null = std::isnan(value)
                ? null_values.has_nan
                : std::binary_search(null_values.floats.begin(), null_values.floats.end(), static_cast<Float64>(value));
        else
            is_null = std::binary_search(null_values.integers.begin(), null_values.integers.end(),
                static_cast<UInt64>(static_cast<std::make_unsigned_t<T>>(value)));

        if (is_null)
            (*null_map)[old_size + i] = 1;
    }
}

}

void NetCDFBlockInputFormat::fillColumn(const ColumnState & state, IColumn & column, const PaddedPODArray<UInt64> & indexes) const
{
    const auto & description = *state.column;

    /// The column with the index along a dimension is the index itself.
    if (!description.variable)
    {
        auto & data_to = assert_cast<ColumnUInt64 &>(column).getData();
        data_to.insert(indexes.begin(), indexes.end());
        return;
    }

    const char * data = state.buffer.data();

    if (description.is_string)
    {
        auto * string_column = typeid_cast<ColumnString *>(&column);
        PaddedPODArray<UInt8> * null_map = nullptr;
        if (!string_column)
        {
            auto & nullable_column = assert_cast<ColumnNullable &>(column);
            string_column = &assert_cast<ColumnString &>(nullable_column.getNestedColumn());
            null_map = &nullable_column.getNullMapData();
        }

        for (UInt64 index : indexes)
        {
            const char * from = data + (index - state.buffer_first_element) * description.element_size;

            /// A string shorter than the dimension that holds it is padded with zero bytes. A `char`
            /// variable whose dimensions all stay in the row space holds one character per row, not
            /// padded strings, so a zero byte there is data and is kept.
            size_t length = description.element_size;
            if (description.has_string_length_dimension)
                while (length != 0 && from[length - 1] == '\0')
                    --length;

            string_column->insertData(from, length);

            if (null_map)
            {
                if (description.has_string_length_dimension)
                    null_map->push_back(isNullValue(description.null_values, from, length));
                else
                    null_map->push_back(length == 1 && std::binary_search(state.null_values.integers.begin(),
                        state.null_values.integers.end(), static_cast<UInt64>(static_cast<UInt8>(from[0]))));
            }
        }
        return;
    }

    switch (description.variable->type)
    {
        case NetCDFType::Byte:
            if (hasUnsignedAttribute(*description.variable))
                insertNumbers<UInt8>(column, data, state.buffer_first_element, indexes, state.null_values);
            else
                insertNumbers<Int8>(column, data, state.buffer_first_element, indexes, state.null_values);
            return;
        case NetCDFType::Short:
            if (hasUnsignedAttribute(*description.variable))
                insertNumbers<UInt16>(column, data, state.buffer_first_element, indexes, state.null_values);
            else
                insertNumbers<Int16>(column, data, state.buffer_first_element, indexes, state.null_values);
            return;
        case NetCDFType::Int:
            if (hasUnsignedAttribute(*description.variable))
                insertNumbers<UInt32>(column, data, state.buffer_first_element, indexes, state.null_values);
            else
                insertNumbers<Int32>(column, data, state.buffer_first_element, indexes, state.null_values);
            return;
        case NetCDFType::Float:
            insertNumbers<Float32>(column, data, state.buffer_first_element, indexes, state.null_values);
            return;
        case NetCDFType::Double:
            insertNumbers<Float64>(column, data, state.buffer_first_element, indexes, state.null_values);
            return;
        case NetCDFType::UByte:
            insertNumbers<UInt8>(column, data, state.buffer_first_element, indexes, state.null_values);
            return;
        case NetCDFType::UShort:
            insertNumbers<UInt16>(column, data, state.buffer_first_element, indexes, state.null_values);
            return;
        case NetCDFType::UInt:
            insertNumbers<UInt32>(column, data, state.buffer_first_element, indexes, state.null_values);
            return;
        case NetCDFType::Int64:
            if (hasUnsignedAttribute(*description.variable))
                insertNumbers<UInt64>(column, data, state.buffer_first_element, indexes, state.null_values);
            else
                insertNumbers<Int64>(column, data, state.buffer_first_element, indexes, state.null_values);
            return;
        case NetCDFType::UInt64:
            insertNumbers<UInt64>(column, data, state.buffer_first_element, indexes, state.null_values);
            return;
        case NetCDFType::Char:
            break;
    }

    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected data type of the variable {}", description.name);
}

Chunk NetCDFBlockInputFormat::read()
{
    if (!is_initialized)
        initialize();

    if (isCancelled() || current_row >= layout.num_rows)
        return {};

    approx_bytes_read_for_chunk = 0;
    block_missing_values.clear();

    UInt64 count = std::min<UInt64>(max_chunk_rows, layout.num_rows - current_row);

    /// The number of rows is known from the header, so counting them reads no data. The chunks
    /// stay bounded, because the virtual columns, such as `_path`, are materialized for all their
    /// rows after this.
    if (need_only_count)
    {
        current_row += count;
        return getChunkForCount(count);
    }

    const auto & result_header = getPort().getHeader();

    Columns result;
    result.reserve(states.size());

    PaddedPODArray<UInt64> indexes;

    for (size_t i = 0; i < states.size(); ++i)
    {
        auto & state = states[i];
        const auto & requested_type = result_header.getByPosition(i).type;

        if (!state.column)
        {
            if (format_settings.force_null_for_omitted_fields && !isNullableOrLowCardinalityNullable(requested_type))
                throw Exception(ErrorCodes::TYPE_MISMATCH,
                    "Cannot insert NULL value into a column `{}` of type '{}'",
                    result_header.getByPosition(i).name, requested_type->getName());

            /// The default of the type, not of the column: for `Enum` the zero of the underlying
            /// integer column is not a valid value.
            auto column = requested_type->createColumn();
            requested_type->insertManyDefaultsInto(*column, count);
            result.push_back(std::move(column));
            if (format_settings.defaults_for_omitted_fields)
                block_missing_values.setBits(i, count);
            continue;
        }

        getElementIndexes(state, current_row, count, indexes);

        if (state.column->variable)
        {
            /// The indexes grow and shrink as the indexes along the dimensions that the variable
            /// does not use are cycled through, so the whole range they cover is read at once. It
            /// is not read again while the following chunks stay inside it, which is what happens
            /// for the variables along the outer dimensions of the row space.
            UInt64 first_element = *std::min_element(indexes.begin(), indexes.end());
            UInt64 last_element = *std::max_element(indexes.begin(), indexes.end());
            UInt64 range = last_element - first_element + 1;

            /// When the dimension orders of two variables contradict each other, such as (x, y)
            /// and (y, x), the order of the rows disagrees with one of the variables, and the
            /// elements that one chunk needs from it are spread over a range that can be
            /// arbitrarily larger than the chunk. Buffering the range would take memory
            /// proportional to the size of the variable rather than of the chunk, so only the
            /// needed elements are read.
            UInt64 range_bytes = 0;
            bool range_is_large = common::mulOverflow(range, state.column->element_size, range_bytes)
                || range_bytes > min_sparse_read_range_bytes;

            if (range > 2 * indexes.size() && range_is_large)
                loadElementsSparse(state, indexes);
            else
                loadElements(state, first_element, range);
        }

        auto column = state.column->type->createColumn();
        column->reserve(count);
        fillColumn(state, *column, indexes);

        ColumnWithTypeAndName read_column{std::move(column), state.column->type, result_header.getByPosition(i).name};

        /// A variable that is read as Nullable, because of its `_FillValue` or `missing_value`
        /// attribute, gives the default value of a column that is not Nullable for its NULLs.
        /// The format settings are passed to parse a `String` (a character variable) with them,
        /// e.g. into a `JSON` column, as the other schema-bearing formats do.
        const RequestedTypeCastSettings cast_settings{
            .null_as_default = format_settings.null_as_default,
            .check_conversion_from_numbers_to_enum = format_settings.check_conversion_from_numbers_to_enum,
            .format_settings = &format_settings};
        castColumnToRequestedType(
            read_column, requested_type, cast_settings, i,
            format_settings.defaults_for_omitted_fields ? &block_missing_values : nullptr);
        result.push_back(std::move(read_column.column));
    }

    current_row += count;
    return Chunk(std::move(result), count);
}


NetCDFSchemaReader::NetCDFSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_)
    : ISchemaReader(in_), format_settings(format_settings_)
{
}

void NetCDFSchemaReader::initialize()
{
    if (is_initialized)
        return;

    is_initialized = true;

    /// The number of records of a file written in the streaming mode is not in the header and is
    /// derived from the size of the file, exactly as the input format does it, so that the number
    /// of rows of such a file is also answered from the metadata.
    ///
    /// The size is taken whenever the source reports it, as the input format does it, otherwise
    /// the header of a truncated file would be accepted and cached here while the input format
    /// rejects the same file.
    file_size = tryGetSizeOfData(in);

    netcdf_header = readNetCDFHeader(in);

    if (file_size)
    {
        netcdf_header.resolveNumberOfRecords(*file_size);
        /// The same check the input format does before it reads anything, so that a file whose
        /// header promises data that the file does not contain is rejected here as well, instead
        /// of its number of rows being inferred from the header and cached.
        checkDataFitsInFile(netcdf_header, *file_size);
    }

    layout = getNetCDFTableLayout(netcdf_header, format_settings);
}

NamesAndTypesList NetCDFSchemaReader::readSchema()
{
    initialize();
    return layout.getNamesAndTypes();
}

std::optional<size_t> NetCDFSchemaReader::readNumberOrRows()
{
    initialize();

    /// The number of records of a file written in the streaming mode is not in the header: it has
    /// to be calculated from the size of the file, which is not available here.
    if (netcdf_header.num_records_is_streaming)
        return std::nullopt;

    /// Without the size of the file the header cannot be checked against the data that the file
    /// actually contains, and an unvalidated number of rows must not be published: it would be
    /// cached and answer a `count()` for a file that the reader itself rejects.
    if (!file_size)
        return std::nullopt;

    return layout.num_rows;
}


void registerInputFormatNetCDF(FormatFactory & factory);
void registerInputFormatNetCDF(FormatFactory & factory)
{
    factory.registerRandomAccessInputFormat(
        "NetCDF",
        [](ReadBuffer & buf,
           const Block & sample,
           const FormatSettings & settings,
           const ReadSettings &,
           bool /* is_remote_fs */,
           FormatParserSharedResourcesPtr,
           FormatFilterInfoPtr) -> InputFormatPtr
        { return std::make_shared<NetCDFBlockInputFormat>(buf, std::make_shared<const Block>(sample), settings); });

    factory.markFormatSupportsSubsetOfColumns("NetCDF");
    factory.registerFileExtension("nc", "NetCDF");

    factory.setDocumentation("NetCDF", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

[NetCDF](https://www.unidata.ucar.edu/software/netcdf/) is a self-describing binary format for
multidimensional arrays, used mostly for climate, weather, oceanographic and other scientific data.

ClickHouse supports the three "classic" versions of the format: CDF-1 (the original classic format),
CDF-2 (the 64-bit offset format) and CDF-5 (the 64-bit data format). The NetCDF-4 format, which is a
different format built on top of HDF5, is not supported; convert such a file first, for example with
`nccopy -k cdf5 input.nc output.nc`.

## Data model {#data-model}

A NetCDF file is a set of named multidimensional arrays, called variables, over a set of named
dimensions. Every variable becomes a column, and the rows enumerate the Cartesian product of all the
dimensions that the variables use. A variable that does not use some of these dimensions has the
same value repeated for every index along them. For a file in which no variable uses the same
dimension more than once, the `to_dataframe` method of the `xarray` library produces a table with
the same columns and the same set of rows, but the rows can come in a different order:
`to_dataframe` puts the dimensions in alphabetical order by default, while ClickHouse keeps the
order of the dimensions of the variables, as described below. Variables that use the same dimension
more than once are read as described below as well, which is beyond what `to_dataframe` currently
does: it does not support duplicate dimension names and raises an error on such a variable.

For example, a file with the dimensions `time`, `lat`, `lon` and the variables `time(time)`,
`lat(lat)`, `lon(lon)` and `temperature(time, lat, lon)` is read as a table with the columns `time`,
`lat`, `lon`, `temperature` and `time * lat * lon` rows, where the coordinate columns repeat.

The order of the dimensions in a row follows the order they have in the variables, so a variable
that uses all of them is read sequentially. The rows enumerate the last dimension first, which is
the order in which a NetCDF file stores its data.

A variable may use the same dimension more than once, as in `correlation(instrument, instrument)`.
Every use is then an axis of the row space of its own, as if the uses were distinct dimensions of
the same length: that file is read with `instrument * instrument` rows. A coordinate variable
provides the values only along the first use of its dimension; along a repeated use the index is
available through the setting `input_format_netcdf_add_dimension_columns`, in a column named after
the dimension, with the suffix `_index`, `_index_2` and so on when that name is already taken.

The classic format has no string type. A `char` variable is read as a String column whose length is
the last dimension of the variable, so `char station_name(station, name_length)` is read as one
string per station. The trailing zero bytes that pad a shorter string are removed.

The last dimension of a `char` variable is taken as the length of the strings only when nothing else
in the file needs it as a dimension of the row space: it has no variable of its own, it is not the
unlimited dimension, and it is used nowhere but as the last dimension of a `char` variable. This is
the same condition that the `concat_characters` option of `xarray` documents. Otherwise, as in
`char station(station)`, the dimension stays in the row space and the variable is read as one
character per row, whose byte is kept as it is even when it is zero: only the strings that a length
dimension holds are padded, so only they are trimmed.

Attributes of the file and of the variables are not part of the table, with the exception of
`_FillValue` and `missing_value`, which are used by the setting
`input_format_netcdf_fill_value_as_null`. In particular, the `scale_factor` and `add_offset`
attributes of the CF conventions are not applied: a packed variable is read as the integers that
are stored in the file.

## Data types matching {#data_types-matching}

| NetCDF data type (`INSERT`) | ClickHouse data type                                | NetCDF data type (`SELECT`) |
|-----------------------------|-----------------------------------------------------|-----------------------------|
| `byte`                      | [Int8](/reference/data-types/int-uint)              | `byte`                      |
| `short`                     | [Int16](/reference/data-types/int-uint)             | `short`                     |
| `int`                       | [Int32](/reference/data-types/int-uint)             | `int`                       |
| `int64`                     | [Int64](/reference/data-types/int-uint)             | `int64`                     |
| `ubyte`                     | [UInt8](/reference/data-types/int-uint)             | `ubyte`                     |
| `ushort`                    | [UInt16](/reference/data-types/int-uint)            | `ushort`                    |
| `uint`                      | [UInt32](/reference/data-types/int-uint)            | `uint`                      |
| `uint64`                    | [UInt64](/reference/data-types/int-uint)            | `uint64`                    |
| `float`                     | [Float32](/reference/data-types/float)              | `float`                     |
| `double`                    | [Float64](/reference/data-types/float)              | `double`                    |
| `char`                      | [String](/reference/data-types/string)              | `char`                      |
|                             | [FixedString](/reference/data-types/fixedstring)    | `char`                      |
|                             | [Enum8](/reference/data-types/enum)                 | `byte`                      |
|                             | [Enum16](/reference/data-types/enum)                | `short`                     |
|                             | [Date](/reference/data-types/date)                  | `ushort`                    |
|                             | [Date32](/reference/data-types/date32)              | `int`                       |
|                             | [DateTime](/reference/data-types/datetime)          | `uint`                      |
|                             | [DateTime64](/reference/data-types/datetime64)      | `int64`                     |

The types `ubyte`, `ushort`, `uint`, `int64` and `uint64` exist only in CDF-5.

A column with dates or times is written as the number that is stored in it, together with the
`units` attribute of the CF conventions that says what that number means, such as
`days since 1970-01-01`, and the `calendar` attribute `proleptic_gregorian`, because ClickHouse
counts the days in the proleptic Gregorian calendar, while the default calendar of the CF
conventions is Julian before 1582-10-15. On reading, such a variable is a plain number again.

The CF conventions name only the units of the `DateTime64` scales 0, 3, 6 and 9. A column of
another scale is written in the next finer named unit, with the values multiplied accordingly:
a `DateTime64(5)` becomes microseconds, for example. A value that does not fit in 64 bits after
the multiplication cannot be stored, and writing it throws an exception.

## Example usage {#example-usage}

```sql title="Query"
SELECT * FROM file('temperature.nc') ORDER BY time, lat, lon LIMIT 3
```

```response title="Response"
┌─time─┬─lat─┬──lon─┬─temperature─┐
│    0 │ -90 │ -180 │      241.75 │
│    0 │ -90 │ -179 │      241.81 │
│    0 │ -90 │ -178 │      241.87 │
└──────┴─────┴──────┴─────────────┘
```

Writing a table to a file:

```sql title="Query"
SELECT * FROM measurements INTO OUTFILE 'measurements.nc' FORMAT NetCDF
```

On output every column becomes a one-dimensional variable over a single dimension named `row`, and
a String column additionally gets a dimension that holds the length of the longest string in it, so
a file written by ClickHouse is read back with the same column names and the same rows. The types
come back as the table above prescribes, because the file stores only the types of the classic
format: a FixedString is read back as a String, an Enum or a LowCardinality column as the type it
wraps, dates and times as plain numbers, and a Nullable column as its base type, unless the file is
read with `input_format_netcdf_fill_value_as_null`.

The offsets of the data of the variables are a part of the header, and the header is at the beginning
of the file, so the whole result is kept in memory while it is written, and it is written out at the
end. A large export is therefore limited by the memory available to the query, and not only by the
space for the file: it can exceed `max_memory_usage` even when the resulting file would be valid.

A string shorter than its dimension is padded with zero bytes, as the format prescribes, so a
String or FixedString value that itself ends in a zero byte cannot be stored: it would be read back
without its trailing zero bytes by every implementation of the format. Writing such a value throws
an exception instead of corrupting it.

The names of the classic format are UTF-8 text that begins with a letter, a digit, an underscore or
a character outside of ASCII, and contains no slashes, no control characters and no trailing spaces.
A name is also limited to 256 bytes, the limit of the reference library, which applies to the
generated string-length dimension of a String column as well. A column whose name is not one of
these - including a name that is not valid UTF-8, which a quoted identifier of ClickHouse may be -
cannot be written, and throws an exception.
A name outside of ASCII has to be NFC-normalized as well, so that canonically equivalent names
cannot collide; a build without ICU cannot check it, and rejects every name outside of ASCII.

The reader requires the same of the names of the dimensions and of the variables of a file, because
they become the names of the columns: a file that carries an empty name, a name that is not valid
UTF-8, or a name with a control character or a trailing space is rejected instead of publishing
that byte string as a column name. The NFC normalization is not required of a file, because a
reader of another implementation accepts it either way, and the length of a name is only limited to
65536 bytes, so that the files of other writers with longer names can still be read.

The names of the variables of a file are unique, so a result set with two columns of the same name,
which a query such as `SELECT x, x FROM t` produces, cannot be written and throws an exception.

The version of the format is chosen automatically: CDF-5 when a column needs one of the types that
only CDF-5 has, or when a number that the header of a CDF-2 file writes as a 32-bit value - the
length of a dimension or the size of a variable - does not fit into it, and CDF-2 otherwise.

A [Nullable](/reference/data-types/nullable) column that contains a `NULL` is written with the
`_FillValue` attribute, which is the way the format marks missing data. The value of the attribute is the
default fill value of the type of the netCDF library, or, when the data of the column contains that
value, another value that the data does not contain, so that a value of the column is never read
back as a `NULL`. Read the file back with `input_format_netcdf_fill_value_as_null` to get the
`NULL`s again. This requires a value of the type of the column to be left over, which is not the
case for a small type whose every value is present in the data: a `Nullable(UInt8)` column that
contains a `NULL` and all of the 256 values of `UInt8` cannot be written, and throws an exception.
A column that has no `NULL`s at all is written without the attribute instead, and is read back as
not `Nullable`, unless its data contains the default fill value of its type: the readers of the
format take that value as missing even without the attribute, so then the column is written with a
`_FillValue` that its data does not contain, the same as a column with a `NULL`. This applies to
the types of one byte as well: the netCDF conventions exempt them, but `netCDF4` masks their default
fill values in the classic formats all the same. A column without `NULL`s that takes every value of
its type, such as a `UInt8` column with all of the 256 values, has no value left for the attribute,
and the readers would take one of its values as missing either way, so it cannot be written and
throws an exception; cast it to a wider type. A String column works the same way: the `_FillValue` of a `char` variable is a
single character other than the zero byte, chosen so that it does not occur anywhere in the data of
the column, so a `NULL` and an empty string stay different values. A column that contains a `NULL`
and all of the 255 such characters cannot be written, and throws an exception. A String column
without `NULL`s gets the attribute when its values contain a zero byte, which is the default fill
value of `char`, so that the readers do not take that byte as missing; when its values contain
every byte, it cannot be written, and throws an exception.

## Format settings {#format-settings}

| Setting                                                                                                                           | Description                                                                                     | Default |
|-----------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------|---------|
| [`input_format_netcdf_fill_value_as_null`](/reference/settings/formats/input-format#input_format_netcdf_fill_value_as_null)       | Read the values equal to the `_FillValue` or `missing_value` attribute of a variable as `NULL`. | `false` |
| [`input_format_netcdf_add_dimension_columns`](/reference/settings/formats/input-format#input_format_netcdf_add_dimension_columns) | Add a column with the index along every axis of the row space that has no coordinate variable.  | `false` |
| [`input_format_netcdf_allow_missing_columns`](/reference/settings/formats/input-format#input_format_netcdf_allow_missing_columns) | Fill a requested column that the file has no variable for with the default values of its type.  | `true`  |
)DOCS_MD",
        .introduced_in = {27, 1},
        .related = {"Npy", "Parquet"}});
}

void registerNetCDFSchemaReader(FormatFactory & factory);
void registerNetCDFSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader("NetCDF", [](ReadBuffer & buf, const FormatSettings & settings)
    {
        return std::make_shared<NetCDFSchemaReader>(buf, settings);
    });

    /// Both settings change the inferred schema - one adds the columns with the dimension indexes,
    /// the other makes the columns that have a fill value Nullable - so a schema inferred with one
    /// of them must not be reused for a query that has the other.
    factory.registerAdditionalInfoForSchemaCacheGetter("NetCDF", [](const FormatSettings & settings)
    {
        return fmt::format(
            "fill_value_as_null={}, add_dimension_columns={}",
            settings.netcdf.fill_value_as_null,
            settings.netcdf.add_dimension_columns);
    });
}

}
