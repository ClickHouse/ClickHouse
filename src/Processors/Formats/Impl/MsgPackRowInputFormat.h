#pragma once

#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Formats/MsgPack.h>
#include <IO/PeekableReadBuffer.h>
#include <Processors/Formats/IRowInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>


namespace DB
{

class ReadBuffer;

class MsgPackRowInputFormat final : public IRowInputFormat
{
public:
    MsgPackRowInputFormat(SharedHeader header_, ReadBuffer & in_, Params params_, const FormatSettings & settings);

    String getName() const override { return "MsgPackRowInputFormat"; }
    void setReadBuffer(ReadBuffer & in_) override;
    void resetReadBuffer() override;

private:
    MsgPackRowInputFormat(SharedHeader header_, std::unique_ptr<PeekableReadBuffer> buf_, Params params_, const FormatSettings & settings);

    bool readRow(MutableColumns & columns, RowReadExtension & ext) override;

    size_t countRows(size_t max_block_size) override;
    bool supportsCountRows() const override { return true; }

    /// Reads one value from the stream into the column.
    void readValue(IColumn & top_column, const DataTypePtr & top_type, UInt8 * read);

    /// An array, tuple or map that is being read.
    struct OpenContainer
    {
        enum class Kind : uint8_t
        {
            Array,
            Tuple,
            Map,
        };

        Kind kind;
        /// The type of the array, tuple or map, without `Nullable`.
        const IDataType * type;
        /// The nested column of an array, the tuple column, the column of the key and value tuples of a map.
        IColumn * column;
        /// The number of items: elements, or keys and values.
        UInt64 size;
        /// The item that is read now.
        UInt64 index;
    };

    std::unique_ptr<PeekableReadBuffer> buf;
    MsgPack::ValueScanner scanner;
    VectorWithMemoryTracking<OpenContainer> open_containers;
    /// The payload of a string, binary or extension that crosses the end of the buffer.
    StringWithMemoryTracking payload_storage;
    const DataTypes data_types;
    const bool null_as_default;
    const bool check_conversion_from_numbers_to_enum;
};

class MsgPackSchemaReader final : public IRowSchemaReader
{
public:
    MsgPackSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_);

private:
    /// The type of one complete value in memory, nullptr if it cannot be inferred. Advances `pos` past the value.
    DataTypePtr getDataType(const char *& pos, const char * end, size_t depth);
    std::optional<DataTypes> readRowAndGetDataTypes() override;
    /// Counts the elements of an inferred `Tuple` against the limit of the row, before their types are copied.
    void chargeTupleElements(UInt64 elements);

    /// The most elements of all `Tuple` types inferred from one row (an array of elements of different types becomes a
    /// `Tuple` with one element per array element). Inferred elements are `Nullable` by default: the name of a `Tuple` of
    /// 8192 elements of `Nullable(Int64)` (17 bytes with the separator) has about 140 KB, below the default
    /// `max_query_size` of 256 KiB, so the inferred structure can still be written in a query. It also bounds the
    /// references to one type object by the types of a row, far below the 32-bit reference counter of `IDataType`.
    static constexpr UInt64 MAX_TUPLE_ELEMENTS_IN_ROW = 8192;

    PeekableReadBuffer buf;
    UInt64 number_of_columns;
    MsgPack::ValueScanner scanner;
    MsgPack::ValueScanner skipper;
    UInt64 tuple_elements_in_row = 0;

    /// One object of each scalar type, so that the elements of an array do not allocate a type each. They belong to the
    /// reader, not to the process: the references to them are bounded by the types of the rows of this reader.
    const DataTypePtr int64_type;
    const DataTypePtr float32_type;
    const DataTypePtr float64_type;
    const DataTypePtr uint8_type;
    const DataTypePtr string_type;
    const DataTypePtr uuid_type;
};

}
