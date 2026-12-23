#pragma once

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

    /// Inserts one complete value from memory into the column. The value was checked by `MsgPack::ValueScanner`.
    void insertValue(const char *& pos, const char * end, IColumn & column, const DataTypePtr & type, UInt8 * read);

    std::unique_ptr<PeekableReadBuffer> buf;
    MsgPack::ValueScanner scanner;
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

    PeekableReadBuffer buf;
    UInt64 number_of_columns;
    MsgPack::ValueScanner scanner;
    MsgPack::ValueScanner skipper;
};

}
