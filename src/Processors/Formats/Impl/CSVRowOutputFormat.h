#pragma once

#include <span>
#include <Processors/Formats/IRowOutputFormat.h>
#include <Processors/Formats/Impl/TextOutputColumn.h>
#include <Formats/FormatSettings.h>


namespace DB
{

class Block;
class WriteBuffer;


/** The stream for outputting data in csv format.
  * Does not conform with https://tools.ietf.org/html/rfc4180 because it uses LF, not CR LF.
  */
class CSVRowOutputFormat final : public IRowOutputFormat
{
public:
    /** with_names - output in the first line a header with column names
      * with_types - output in the next line header with the names of the types
      */
    CSVRowOutputFormat(WriteBuffer & out_, SharedHeader header_, bool with_names_, bool with_types, const FormatSettings & format_settings_);

    String getName() const override { return "CSV"; }

    bool supportsSpecialSerializationKinds() const override { return format_settings.allow_special_serialization_kinds; }

private:
    void consume(Chunk chunk) override;
    template <bool with_number_columns>
    void writeRows(size_t num_rows);

    void write(const Columns & columns, size_t row_num) override;
    void writeField(const IColumn & column, const ISerialization & serialization, size_t row_num) override;
    void writeFieldDelimiter() override;
    void writeRowEndDelimiter() override;

    bool supportTotals() const override { return true; }
    bool supportExtremes() const override { return true; }

    void writeBeforeTotals() override;
    void writeBeforeExtremes() override;

    void writePrefix() override;
    void writeLine(std::span<const String> values);

    bool with_names;
    bool with_types;
    const FormatSettings format_settings;
    DataTypes data_types;
    VectorWithMemoryTracking<TextOutputColumn> chunk_columns;
};

}
