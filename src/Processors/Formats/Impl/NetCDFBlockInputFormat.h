#pragma once

#include <Core/BlockMissingValues.h>
#include <Core/NamesAndTypes.h>
#include <Formats/FormatSettings.h>
#include <Formats/NetCDF.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <optional>
#include <string_view>

namespace DB
{

class SeekableReadBuffer;

/// How the variables of a NetCDF file are mapped to the columns and the rows of a table.
///
/// Every variable becomes a column, and the rows enumerate the Cartesian product of the axes of
/// the row space. An axis is one use of a dimension: usually the axes are exactly the dimensions
/// that the variables use, but a variable may use the same dimension more than once, as in
/// `correlation(instrument, instrument)`, and then every occurrence is an axis of its own.
/// A variable that does not use some of the axes has the same value repeated for every index along
/// them. This is the same table that the `to_dataframe` method of `xarray` produces.
struct NetCDFTableLayout
{
    struct Column
    {
        String name;
        DataTypePtr type;

        /// The variable the column reads, or nullptr when the column holds the index along an
        /// axis of the row space.
        const NetCDFVariable * variable = nullptr;
        /// The position of the axis in the row space, for a column holding a dimension index.
        size_t axis_position = 0;

        /// A `char` variable is read as a String whose length is the last dimension of the variable.
        bool is_string = false;
        /// Whether the last dimension of the variable was taken as the length of the strings. Only
        /// such a variable pads a shorter string with zero bytes, so only its values are trimmed.
        /// A `char` variable whose dimensions all stay in the row space keeps its bytes as they are.
        bool has_string_length_dimension = false;
        /// The number of bytes of one value.
        UInt64 element_size = 1;
        /// The number of values in the variable.
        UInt64 num_elements = 0;
        /// The axes of the variable, one per use of a dimension, without the dimension that holds
        /// the length of the strings.
        VectorWithMemoryTracking<size_t> axis_ids;
        /// The values that are read as NULL, in the representation of the file: one entry per
        /// attribute that declares them. Each entry refers to the data of the attribute in the
        /// header, which holds `size() / value_size` sentinels of `value_size` bytes each, so a
        /// large `missing_value` array is not copied. Empty for a column that is not Nullable.
        struct NullValues
        {
            std::string_view data;
            size_t value_size = 0;
        };
        VectorWithMemoryTracking<NullValues> null_values;
    };

    /// The dimension behind every axis. The first `header.dimensions.size()` axes are the first
    /// uses of the dimensions themselves; an axis for a repeated use of a dimension comes after.
    VectorWithMemoryTracking<size_t> axis_dimensions;
    /// The axes of the row space, in the order in which they enumerate the rows.
    VectorWithMemoryTracking<size_t> row_axes;
    VectorWithMemoryTracking<UInt64> row_axis_lengths;
    UInt64 num_rows = 0;
    VectorWithMemoryTracking<Column> columns;

    [[nodiscard]] NamesAndTypesList getNamesAndTypes() const;
};

NetCDFTableLayout getNetCDFTableLayout(const NetCDFHeader & header, const FormatSettings & settings);

/// The values of a numeric column that are read as NULL, prepared once from the attributes in
/// `NetCDFTableLayout::Column::null_values` and sorted, so that a value is looked up by a binary
/// search rather than compared to every sentinel. The integer sentinels are the bits of the
/// values, zero-extended; the floating-point ones are compared by value, and a NaN sentinel
/// matches every NaN.
struct NetCDFNumericNullValues
{
    VectorWithMemoryTracking<UInt64> integers;
    VectorWithMemoryTracking<Float64> floats;
    bool has_nan = false;
};

class NetCDFBlockInputFormat final : public IInputFormat
{
public:
    NetCDFBlockInputFormat(ReadBuffer & in_, SharedHeader header_, const FormatSettings & format_settings_);

    String getName() const override { return "NetCDFBlockInputFormat"; }

    void resetParser() override;

    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }

    const BlockMissingValues * getMissingValues() const override { return &block_missing_values; }

protected:
    Chunk read() override;

private:
    /// A column of the result together with the state of reading the variable behind it.
    struct ColumnState
    {
        /// Null for a requested column that the file has no variable for, which is filled with
        /// the default values of its type.
        const NetCDFTableLayout::Column * column = nullptr;

        /// How much the index of the value changes when the index along a row dimension grows by one,
        /// for each of `moving_axes`. The other axes have length one and do not change the index.
        VectorWithMemoryTracking<UInt64> strides;
        /// True when the index of the value is the number of the row, which is the common case of a
        /// variable that uses all the dimensions of the row space.
        bool is_identity = false;
        /// True when the variable has a single value that is repeated in every row.
        bool is_constant = false;

        /// The values of a numeric column that are read as NULL.
        NetCDFNumericNullValues null_values;

        /// The part of the data of the variable that is currently in memory.
        String buffer;
        UInt64 buffer_first_element = 0;
        UInt64 buffer_num_elements = 0;
    };

    void initialize();
    /// Fills the sorted sentinels of a numeric column that is read as Nullable.
    void prepareNullValues(ColumnState & state);
    /// Reads a range of the values of the variable of the column into `to`.
    void readElements(const NetCDFTableLayout::Column & column, UInt64 first_element, UInt64 num_elements_to_read, char * to);
    /// Reads the data of the variable at the given range of values into the buffer of the column.
    void loadElements(ColumnState & state, UInt64 first_element, UInt64 num_elements_to_read);
    /// Reads only the values at the given indexes into the buffer of the column and replaces the
    /// indexes with the positions of the values in the buffer. For a variable whose order of the
    /// dimensions disagrees with the order of the rows, where the values of one chunk are spread
    /// over a range that is arbitrarily larger than the chunk.
    void loadElementsSparse(ColumnState & state, PaddedPODArray<UInt64> & indexes);
    /// Reads `size` bytes at the given offset from the beginning of the file.
    void readAt(UInt64 offset, UInt64 size, char * to);
    /// The indexes of the values of the variable for a range of rows.
    void getElementIndexes(const ColumnState & state, UInt64 first_row, UInt64 count, PaddedPODArray<UInt64> & indexes) const;
    void fillColumn(const ColumnState & state, IColumn & column, const PaddedPODArray<UInt64> & indexes) const;

    const FormatSettings format_settings;

    bool is_initialized = false;
    NetCDFHeader netcdf_header;
    NetCDFTableLayout layout;
    /// The positions in `layout.row_axes` of the axes of length two and more, which are the only
    /// axes whose position changes from row to row.
    VectorWithMemoryTracking<size_t> moving_axes;
    VectorWithMemoryTracking<ColumnState> states;

    /// The whole file, when the input is not seekable and has to be read into memory.
    PODArray<char> content;
    SeekableReadBuffer * seekable_in = nullptr;
    UInt64 file_size = 0;

    UInt64 current_row = 0;
    /// The number of rows of a chunk, bounded by `input_format_max_block_size_bytes` or by a default
    /// budget, so that a chunk of a few wide values does not take an unreasonable amount of memory.
    UInt64 max_chunk_rows = 0;
    size_t approx_bytes_read_for_chunk = 0;
    BlockMissingValues block_missing_values;
};

class NetCDFSchemaReader final : public ISchemaReader
{
public:
    NetCDFSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_);

    NamesAndTypesList readSchema() override;
    std::optional<size_t> readNumberOrRows() override;

private:
    void initialize();

    const FormatSettings format_settings;
    bool is_initialized = false;
    /// The size of the file, when the input is seekable. Without it the header cannot be checked
    /// against the data of the file, and the number of rows it declares is not published.
    std::optional<UInt64> file_size;
    NetCDFHeader netcdf_header;
    NetCDFTableLayout layout;
};

}
