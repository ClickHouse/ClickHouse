#pragma once

#include <Formats/FormatSettings.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Formats/RowInputFormatWithNamesAndTypes.h>
#include <Processors/Formats/ISchemaReader.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/ReadHelpers.h>


namespace DB
{

class TabSeparatedFormatReader;

/** A stream to input data in tsv format.
  */
class TabSeparatedRowInputFormat final : public RowInputFormatWithNamesAndTypes<TabSeparatedFormatReader>
{
public:
    /** with_names - the first line is the header with the names of the columns
      * with_types - on the next line header with type names
      */
    TabSeparatedRowInputFormat(SharedHeader header_, ReadBuffer & in_, const Params & params_,
                               bool with_names_, bool with_types_, bool is_raw, const FormatSettings & format_settings_);

    String getName() const override { return "TabSeparatedRowInputFormat"; }

    void setReadBuffer(ReadBuffer & in_) override;
    void resetReadBuffer() override;

private:
    TabSeparatedRowInputFormat(SharedHeader header_, std::unique_ptr<PeekableReadBuffer> in_, const Params & params_,
                               bool with_names_, bool with_types_, bool is_raw, const FormatSettings & format_settings_);

    bool allowSyncAfterError() const override { return true; }
    void syncAfterError() override;
    bool isGarbageAfterField(size_t, ReadBuffer::Position pos) override { return *pos != '\n' && *pos != '\t'; }

    bool supportsCountRows() const override { return true; }

    std::unique_ptr<PeekableReadBuffer> buf;
};

class TabSeparatedFormatReader final : public FormatWithNamesAndTypesReader
{
public:
    TabSeparatedFormatReader(PeekableReadBuffer & in_, const FormatSettings & format_settings, bool is_raw_);

    bool readField(IColumn & column, const DataTypePtr & type,
                   const SerializationPtr & serialization, bool is_last_file_column, const String & column_name, size_t column_index) override;

    /// Reads a field from `istr`, which is either the buffer of the reader or a buffer with the rest of the row.
    template <typename Buffer>
    bool readFieldFrom(Buffer & istr, IColumn & column, const DataTypePtr & type, const SerializationPtr & serialization, size_t column_index);

    [[nodiscard]] bool canReadRowsInBatches() const override;
    std::unique_ptr<DelimitedTextBatchReader> createBatchReader(const DataTypes & data_types, const Serializations & serializations, const ColumnMapping & column_mapping) override;
    /// The end of the first row is checked for a carriage return.
    [[nodiscard]] bool canReadNextRowInBatch() const override { return !first_row; }

    void setDataTypes(const DataTypes & types) override;

    void skipField(size_t /*file_column*/) override { skipField(); }
    void skipField() { skipFieldFrom(*buf); }
    void skipFieldFrom(ReadBuffer & istr);
    void skipHeaderRow();
    void skipNames() override { skipHeaderRow(); }
    void skipTypes() override { skipHeaderRow(); }
    void skipFieldDelimiter() override { assertChar('\t', *buf); }
    void skipRowEndDelimiter() override;
    void skipPrefixBeforeHeader() override;

    VectorWithMemoryTracking<String> readRow() { return readRowImpl<false>(); }
    VectorWithMemoryTracking<String> readNames() override { return readHeaderRow(); }
    VectorWithMemoryTracking<String> readTypes() override { return readHeaderRow(); }
    VectorWithMemoryTracking<String> readHeaderRow() { return readRowImpl<true>(); }

    void skipRow() override;
    size_t skipRows(size_t max_rows) override;

    template <bool read_string>
    String readFieldIntoString();

    VectorWithMemoryTracking<String> readRowForHeaderDetection() override { return readHeaderRow(); }

    void checkNullValueForNonNullable(DataTypePtr type) override;

    bool parseFieldDelimiterWithDiagnosticInfo(WriteBuffer & out) override;
    bool parseRowEndWithDiagnosticInfo(WriteBuffer & out) override;
    [[nodiscard]] FormatSettings::EscapingRule getEscapingRule() const override
    {
        return is_raw ? FormatSettings::EscapingRule::Raw : FormatSettings::EscapingRule::Escaped;
    }

    void setReadBuffer(ReadBuffer & in_) override;
    void resetState() { first_row = true; }

    bool checkForSuffix() override;
    bool checkForEndOfRow() override;

private:
    template <bool is_header>
    VectorWithMemoryTracking<String> readRowImpl();

    PeekableReadBuffer * buf;
    bool is_raw;
    bool first_row = true;

    /// Whether the `\r` of a CRLF line ending (`input_format_tsv_crlf_end_of_line`) is removed from the last field of a row
    /// of a raw format. The readers of raw fields and values do not stop at it by themselves.
    bool remove_carriage_return_from_raw_fields = false;

    /// Whether a `NULL` is read as the default value of the type (`input_format_null_as_default` for a column whose type
    /// cannot contain `NULL`), for every column of the header.
    VectorWithMemoryTracking<UInt8> null_as_default_for_field;
};

class TabSeparatedSchemaReader final : public FormatWithNamesAndTypesSchemaReader
{
public:
    TabSeparatedSchemaReader(ReadBuffer & in_, bool with_names_, bool with_types_, bool is_raw_, const FormatSettings & format_settings);

private:
    [[nodiscard]] bool allowVariableNumberOfColumns() const override { return format_settings.tsv.allow_variable_number_of_columns; }

    std::optional<DataTypes> readRowAndGetDataTypesImpl() override;
    std::optional<std::pair<VectorWithMemoryTracking<String>, DataTypes>> readRowAndGetFieldsAndDataTypes() override;

    PeekableReadBuffer buf;
    TabSeparatedFormatReader reader;
};

}
