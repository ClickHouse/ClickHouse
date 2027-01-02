#pragma once

#include <Core/CaseAwareBlockNameMap.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Formats/RowInputFormatWithDiagnosticInfo.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Formats/FormatSettings.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

class FormatWithNamesAndTypesReader;
class DelimitedTextBatchReader;
struct ColumnMapping;

/// Base class for input formats with -WithNames and -WithNamesAndTypes suffixes.
/// It accepts 2 parameters in constructor - with_names and with_types and implements
/// input format depending on them:
///  - if with_names is true, it will expect that the first row of data contains column
///    names. If setting input_format_with_names_use_header is set to 1, columns mapping
///    will be performed.
///  - if with_types is true, it will expect that the second row of data contains column
///    types. If setting input_format_with_types_use_header is set to 1, types from input
///    will be compared types from header.
/// It's important that firstly this class reads/skips names and only
/// then reads/skips types. So you can this invariant.
template <typename FormatReaderImpl>
class RowInputFormatWithNamesAndTypes : public RowInputFormatWithDiagnosticInfo
{
protected:
    /** is_binary - it is a binary format (e.g. don't search for BOM)
      * with_names - in the first line the header with column names
      * with_types - in the second line the header with column names
      */
    RowInputFormatWithNamesAndTypes(
        SharedHeader header_,
        ReadBuffer & in_,
        const Params & params_,
        bool is_binary_,
        bool with_names_,
        bool with_types_,
        const FormatSettings & format_settings_,
        std::unique_ptr<FormatReaderImpl> format_reader_,
        bool try_detect_header_,
        bool allow_variable_number_of_columns_);

    ~RowInputFormatWithNamesAndTypes() override;

    void resetParser() override;
    bool isGarbageAfterField(size_t index, ReadBuffer::Position pos) override;
    void setReadBuffer(ReadBuffer & in_) override;
    void switchReadBuffer(ReadBuffer & in_) override;
    void readPrefix() override;
    bool supportsCustomSerializations() const override { return true; }
    [[nodiscard]] size_t getNumberOfHeaderRows() const override { return number_of_header_rows; }
    void setSerializationHints(const SerializationInfoByName & hints) override;

    const FormatSettings format_settings;
    DataTypes data_types;
    bool end_of_stream = false;

private:
    bool readRow(MutableColumns & columns, RowReadExtension & ext) override;

    ReadRowsResult readRows(MutableColumns & columns, size_t max_rows, size_t max_bytes, BlockMissingValues & missing_values) override;
    bool supportsReadRows() const override;

    size_t countRows(size_t max_block_size) override;

    bool parseRowAndPrintDiagnosticInfo(MutableColumns & columns, WriteBuffer & out, size_t row_number,
                                        bool is_row_between_delimiter_already_skipped) override;
    void tryDeserializeField(const DataTypePtr & type, IColumn & column, size_t file_column) override;

    void tryDetectHeader(VectorWithMemoryTracking<String> & column_names, VectorWithMemoryTracking<String> & type_names);

protected:
    void setReadBufferWithoutBOMWrapping(ReadBuffer & in_);

    bool with_names;
    bool with_types;

    std::unique_ptr<FormatReaderImpl> format_reader;
    CaseAwareBlockNameMap column_indexes_by_names;

private:
    bool is_binary;
    bool try_detect_header;
    bool allow_variable_number_of_columns;
    bool is_header_detected = false;
    size_t number_of_header_rows = 0;

    /// For `countRows`: the number of rows to skip with `skipRow` before `skipRows` of the reader is called again.
    /// It is one row (the row it has stopped at) after a call that has skipped many rows. After the calls
    /// that have skipped a few rows or none, it is also one more row, then two, then twice as many every time,
    /// so that the calls cost little where they do not help.
    size_t rows_to_skip_one_by_one = 0;
    size_t next_rows_to_skip_one_by_one = 1;

    /// Created by `readRows`, when the mapping of the columns is known and the input has more than a few rows.
    std::unique_ptr<DelimitedTextBatchReader> batch_reader;
};

/// Base class for parsing data in input formats with -WithNames and -WithNamesAndTypes suffixes.
/// Used for reading/skipping names/types/delimiters in specific format.
class FormatWithNamesAndTypesReader
{
public:
    explicit FormatWithNamesAndTypesReader(ReadBuffer & in_, const FormatSettings & format_settings_) : in(&in_), format_settings(format_settings_) {}

    /// Called once, before any row is read, with the types of the header columns. A reader can use
    /// it to work out per-column decisions here instead of deriving them from the type of every
    /// single field while parsing.
    virtual void setDataTypes(const DataTypes &) {}

    /// Read single field from input. Return false if there was no real value and we inserted default value.
    /// `column_index` is the index of the column in the header, i.e. the index `setDataTypes` saw.
    virtual bool readField(IColumn & column, const DataTypePtr & type, const SerializationPtr & serialization, bool is_last_file_column, const String & column_name, size_t column_index) = 0;

    /// Whether the format, with its settings, can be read in batches of rows, and not only row by row.
    [[nodiscard]] virtual bool canReadRowsInBatches() const { return false; }

    /// Returns a reader of batches of rows for the columns of the header mapped to the fields of the input.
    /// It is called only if `canReadRowsInBatches`. The references must stay valid while the reader is used.
    virtual std::unique_ptr<DelimitedTextBatchReader> createBatchReader(const DataTypes & /*data_types*/, const Serializations & /*serializations*/, const ColumnMapping & /*column_mapping*/);

    /// Whether the next row can be read in a batch. It can be false for a row that needs a check which is done only when the rows are read one by one.
    [[nodiscard]] virtual bool canReadNextRowInBatch() const { return true; }

    /// Methods for parsing with diagnostic info.
    virtual void checkNullValueForNonNullable(DataTypePtr) {}
    virtual bool parseRowStartWithDiagnosticInfo(WriteBuffer &) { return true; }
    virtual bool parseFieldDelimiterWithDiagnosticInfo(WriteBuffer &) { return true; }
    virtual bool parseRowEndWithDiagnosticInfo(WriteBuffer &) { return true;}
    virtual bool parseRowBetweenDelimiterWithDiagnosticInfo(WriteBuffer &) { return true;}
    virtual bool tryParseSuffixWithDiagnosticInfo(WriteBuffer &) { return true; }
    virtual bool isGarbageAfterField(size_t, ReadBuffer::Position) { return false; }

    /// Read row with names and return the list of them.
    virtual VectorWithMemoryTracking<String> readNames() = 0;
    /// Read row with types and return the list of them.
    virtual VectorWithMemoryTracking<String> readTypes() = 0;

    /// Read row with raw values.
    virtual VectorWithMemoryTracking<String> readRowForHeaderDetection()
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method readRowAndGetFieldsAndDataTypes is not implemented for format reader");
    }

    /// Skip single field, it's used to skip unknown columns.
    virtual void skipField(size_t file_column) = 0;
    /// Skip the whole row with names.
    virtual void skipNames() = 0;
    /// Skip the whole row with types.
    virtual void skipTypes() = 0;

    virtual size_t countRows(size_t /*max_block_size*/)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method countRows is not implemented for format reader");
    }

    virtual void skipRow()
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method skipRow is not implemented for format reader");
    }

    /// Skip the prefix before the header. Returns the number of skipped rows (lines skipped by
    /// `input_format_*_skip_first_lines`), which the file segmentation engine counts as rows.
    virtual size_t skipPrefixBeforeHeader() { return 0; }

    /// Skips several whole rows at once, at most `max_rows`, and returns their number, if the format finds the ends
    /// of many rows faster than `skipRow` finds the end of each. It is called at the start of a row and leaves
    /// the position right after the last skipped row. It can skip fewer rows than there are, or none:
    /// the next row is then skipped with `skipRow`.
    virtual size_t skipRows(size_t /*max_rows*/) { return 0; }

    /// Skip delimiters, if any.
    virtual void skipRowStartDelimiter() {}
    virtual void skipFieldDelimiter() {}
    virtual void skipRowEndDelimiter() {}
    virtual void skipRowBetweenDelimiter() {}

    /// Check suffix.
    virtual bool checkForSuffix() { return in->eof(); }

    /// Check if we are at the end of row, not between fields.
    virtual bool checkForEndOfRow() { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method checkForEndOfRow is not implemented"); }

    [[nodiscard]] const FormatSettings & getFormatSettings() const { return format_settings; }

    virtual void setReadBuffer(ReadBuffer & in_) { in = &in_; }

    virtual ~FormatWithNamesAndTypesReader() = default;

    [[nodiscard]] virtual FormatSettings::EscapingRule getEscapingRule() const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Format reader doesn't have an escaping rule");
    }

protected:
    ReadBuffer * in;
    FormatSettings format_settings;
};

/// Base class for schema inference for formats with -WithNames and -WithNamesAndTypes suffixes.
/// For formats with -WithNamesAndTypes suffix the schema will be determined by first two rows.
/// For formats with -WithNames suffix the names of columns will be determined by the first row
/// and types of columns by the rows with data.
/// For formats without suffixes default column names will be used
/// and types will be determined by the rows with data.
class FormatWithNamesAndTypesSchemaReader : public IRowSchemaReader
{
public:
    FormatWithNamesAndTypesSchemaReader(
        ReadBuffer & in,
        const FormatSettings & format_settings_,
        bool with_names_,
        bool with_types_,
        FormatWithNamesAndTypesReader * format_reader_,
        DataTypePtr default_type_ = nullptr,
        bool try_detect_header_ = false);

    NamesAndTypesList readSchema() override;

    void transformTypesIfNeeded(DataTypePtr & type, DataTypePtr & new_type) override;

    /// The -WithNamesAndTypes formats carry the declared column types in the second header row; when the
    /// parser is configured to use that header (`input_format_with_types_use_header`), it validates those
    /// types against the destination exactly (see RowInputFormatWithNamesAndTypes::readPrefix). The same
    /// applies to a types row auto-detected in the data of a plain format (`*_detect_header`), which
    /// `readSchema` latches in `types_detected_from_data`.
    [[nodiscard]] bool hasExactTypesFromData() const override
    {
        return (with_types || types_detected_from_data) && format_settings.with_types_use_header;
    }

    /// `RowInputFormatWithNamesAndTypes::readPrefix` compares the declared type name with `getName` of
    /// the destination type, not the types themselves.
    [[nodiscard]] bool validatesDeclaredTypesByName() const override { return hasExactTypesFromData(); }

    [[nodiscard]] UnorderedMapWithMemoryTracking<String, String> getDeclaredTypeNames() const override { return declared_type_names; }

    /// When a types row is present but the parser is configured to ignore it
    /// (`input_format_with_types_use_header` = 0), `readSchema` still returns those declared types
    /// verbatim, while the parser reads the data by value instead. The inferred schema then does not
    /// describe what is parsed, so a comparison against it would attach a misleading explanation to an
    /// unrelated value-level parse error (e.g. a `CSVWithNamesAndTypes` types row declaring `String` for a
    /// `UInt8` destination that happily accepts the quoted number `"1"` in the data).
    [[nodiscard]] bool schemaDescribesParsedData() const override
    {
        return !((with_types || types_detected_from_data) && !format_settings.with_types_use_header);
    }

    /// A header row with column names auto-detected in the data of a plain format (`*_detect_header`,
    /// latched by `readSchema` in `names_detected_from_data`) makes the parser map the columns by name,
    /// like the -WithNames formats do, as long as the parser is configured to use a names header
    /// (`input_format_with_names_use_header`).
    [[nodiscard]] bool hasStrictOrderOfColumns() const override
    {
        return !(names_detected_from_data && format_settings.with_names_use_header);
    }

    /// A `*WithNames*` format (`with_names`) carries a names header, and so does a plain format whose
    /// header was auto-detected in the data (`names_detected_from_data`); in both cases the parser maps
    /// the columns by name when configured to use that header (`input_format_with_names_use_header`),
    /// see `RowInputFormatWithNamesAndTypes::readPrefix`. This covers the `*WithNames*` formats that do
    /// not advertise `FormatFactory::checkIfFormatSupportsSubsetOfColumns` (e.g.
    /// `RowBinaryWithNamesAndTypes`), which `hasStrictOrderOfColumns` alone does not capture.
    [[nodiscard]] bool mapsColumnsByName() const override
    {
        return (with_names || names_detected_from_data) && format_settings.with_names_use_header;
    }

    /// The header names are resolved against the destination through `CaseAwareBlockNameMap`
    /// (see `ColumnMapping::addColumns`), honoring `input_format_column_name_matching_mode`.
    [[nodiscard]] bool honorsColumnNameMatchingMode() const override { return true; }

    [[nodiscard]] bool readRowsAheadToDetectHeaderAndFoundNone() const override
    {
        return header_detection_attempted && !names_detected_from_data && !types_detected_from_data;
    }

    [[nodiscard]] bool headerDetectionAgreesWithParser(const Names & expected_names) const override;

protected:
    std::optional<DataTypes> readRowAndGetDataTypes() override;

    virtual std::optional<DataTypes> readRowAndGetDataTypesImpl()
    {
        throw Exception{ErrorCodes::NOT_IMPLEMENTED, "Method readRowAndGetDataTypesImpl is not implemented"};
    }

    /// Return column fields with inferred types. In case of no more rows, return nullopt.
    virtual std::optional<std::pair<VectorWithMemoryTracking<String>, DataTypes>> readRowAndGetFieldsAndDataTypes()
    {
        throw Exception{ErrorCodes::NOT_IMPLEMENTED, "Method readRowAndGetFieldsAndDataTypes is not implemented"};
    }

    bool with_names;
    bool with_types;

private:
    void tryDetectHeader(VectorWithMemoryTracking<String> & column_names_out, VectorWithMemoryTracking<String> & type_names_out);
    [[nodiscard]] VectorWithMemoryTracking<String> readNamesFromFields(const VectorWithMemoryTracking<String> & fields) const;
    [[nodiscard]] VectorWithMemoryTracking<String> readHeaderDetectionValuesFromFields(const VectorWithMemoryTracking<String> & fields) const;

    FormatWithNamesAndTypesReader * format_reader;
    bool try_detect_header;
    bool names_detected_from_data = false;
    bool types_detected_from_data = false;
    /// The type names of the types row as read by the last `readSchema` call, see `getDeclaredTypeNames`.
    UnorderedMapWithMemoryTracking<String, String> declared_type_names;
    bool header_detection_attempted = false;
    /// The raw fields of the first two rows seen by the header detection of the last `readSchema` call,
    /// see `headerDetectionAgreesWithParser`. `header_detection_second_row` is unset when the data has a
    /// single row.
    VectorWithMemoryTracking<String> header_detection_first_row;
    std::optional<VectorWithMemoryTracking<String>> header_detection_second_row;
    DataTypes buffered_types;
};

}
