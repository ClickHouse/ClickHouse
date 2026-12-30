#pragma once

#include <Processors/Formats/RowInputFormatWithNamesAndTypes.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Formats/ParsedTemplateFormatString.h>
#include <Formats/SchemaInferenceUtils.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/ReadHelpers.h>

namespace DB
{

class CustomSeparatedFormatReader;
class CustomSeparatedRowInputFormat final : public RowInputFormatWithNamesAndTypes<CustomSeparatedFormatReader>
{
public:
    CustomSeparatedRowInputFormat(
        SharedHeader header_,
        ReadBuffer & in_,
        const Params & params_,
        bool with_names_, bool with_types_, bool ignore_spaces_, const FormatSettings & format_settings_);

    String getName() const override { return "CustomSeparatedRowInputFormat"; }
    void setReadBuffer(ReadBuffer & in_) override;
    void resetReadBuffer() override;

private:
    CustomSeparatedRowInputFormat(
        SharedHeader header_,
        std::unique_ptr<PeekableReadBuffer> in_buf_,
        const Params & params_,
        bool with_names_, bool with_types_, bool ignore_spaces_, const FormatSettings & format_settings_);

    bool allowSyncAfterError() const override;
    void syncAfterError() override;
    void readPrefix() override;

    bool supportsCountRows() const override;

    std::unique_ptr<PeekableReadBuffer> buf;
    bool ignore_spaces;
};

class CustomSeparatedFormatReader final : public FormatWithNamesAndTypesReader
{
public:
    CustomSeparatedFormatReader(PeekableReadBuffer & buf_, bool ignore_spaces_, const FormatSettings & format_settings_);

    using EscapingRule = FormatSettings::EscapingRule;

    void setDataTypes(const DataTypes & types) override;

    bool readField(IColumn & column, const DataTypePtr & type, const SerializationPtr & serialization, bool is_last_file_column, const String & column_name, size_t column_index) override;

    void skipField(size_t /*file_column*/) override { skipField(); }
    void skipField();
    void skipNames() override { skipRow(); }
    void skipTypes() override { skipRow(); }
    void skipRow() override;

    size_t skipPrefixBeforeHeader() override;
    void skipRowStartDelimiter() override;
    void skipFieldDelimiter() override;
    void skipRowEndDelimiter() override;
    void skipRowBetweenDelimiter() override;

    bool checkForSuffix() override;

    bool parseRowStartWithDiagnosticInfo(WriteBuffer & out) override;
    bool parseFieldDelimiterWithDiagnosticInfo(WriteBuffer & out) override;
    bool parseRowEndWithDiagnosticInfo(WriteBuffer & out) override;
    bool parseRowBetweenDelimiterWithDiagnosticInfo(WriteBuffer & out) override;
    bool tryParseSuffixWithDiagnosticInfo(WriteBuffer & out) override;

    VectorWithMemoryTracking<String> readNames() override { return readHeaderRow(); }
    VectorWithMemoryTracking<String> readTypes() override { return readHeaderRow(); }
    VectorWithMemoryTracking<String> readHeaderRow() {return readRowImpl<ReadFieldMode::AS_STRING>(); }

    VectorWithMemoryTracking<String> readRow() { return readRowImpl<ReadFieldMode::AS_FIELD>(); }

    VectorWithMemoryTracking<String> readRowForHeaderDetection() override { return readRowImpl<ReadFieldMode::AS_POSSIBLE_STRING>(); }

    bool checkForEndOfRow() override;

    bool checkForSuffixImpl(bool check_eof);
    void skipSpaces() { if (ignore_spaces) skipWhitespaceIfAny(*buf, true); }

    [[nodiscard]] EscapingRule getEscapingRule() const override { return format_settings.custom.escaping_rule; }

    void setReadBuffer(ReadBuffer & in_) override;
    void resetState();

private:
    enum class ReadFieldMode : uint8_t
    {
        AS_STRING,
        AS_FIELD,
        AS_POSSIBLE_STRING,
    };

    template <ReadFieldMode mode>
    VectorWithMemoryTracking<String> readRowImpl();

    template <ReadFieldMode mode>
    String readFieldIntoString(bool is_first, bool is_last, bool is_unknown);

    void updateFormatSettings(bool is_last_column);

    template <typename Output>
    void readEscapedBeforeEndOfRow(Output & out);

    bool isInsideCSVTuple(bool is_last);

    PeekableReadBuffer * buf;
    bool ignore_spaces;
    const bool needs_row_end_lookup;
    const bool is_row_end_exact;
    size_t columns = 0;
    const char default_csv_delimiter;
    VectorWithMemoryTracking<UInt8> null_as_default_for_field;
};

class CustomSeparatedSchemaReader final : public FormatWithNamesAndTypesSchemaReader
{
public:
    CustomSeparatedSchemaReader(ReadBuffer & in_, bool with_names_, bool with_types_, bool ignore_spaces_, const FormatSettings & format_setting_);

private:
    [[nodiscard]] bool allowVariableNumberOfColumns() const override { return format_settings.custom.allow_variable_number_of_columns; }
    [[nodiscard]] bool readsNumericValueIntoBoolColumn() const override { return false; }

    /// `CustomSeparatedFormatReader::readField` routes every field through
    /// `deserializeFieldByEscapingRule` with the configured `format_custom_escaping_rule`, so the
    /// value-form capabilities follow that rule: `Quoted` reads every field with the quoted-text
    /// deserializer exactly like `MySQLDump`, and `JSON` reads typed JSON value tokens. The other
    /// rules (`Escaped`, `CSV`, `Raw`) read the raw text of the field, matching the defaults, and
    /// `XML` never reads a value at all (it fails before any parse error), so it keeps them too.
    [[nodiscard]] bool readsTypedJSONValueTokens() const override { return format_settings.custom.escaping_rule == FormatSettings::EscapingRule::JSON; }
    [[nodiscard]] bool readsQuotedTextValues() const override { return format_settings.custom.escaping_rule == FormatSettings::EscapingRule::Quoted; }
    [[nodiscard]] BoolValueIntoNumericColumn readsBoolValueIntoNumericColumn() const override
    {
        return format_settings.custom.escaping_rule == FormatSettings::EscapingRule::JSON
            ? BoolValueIntoNumericColumn::AllNumeric
            : BoolValueIntoNumericColumn::None;
    }

    std::optional<DataTypes> readRowAndGetDataTypesImpl() override;

    std::optional<std::pair<VectorWithMemoryTracking<String>, DataTypes>> readRowAndGetFieldsAndDataTypes() override;

    void transformTypesIfNeeded(DataTypePtr & type, DataTypePtr & new_type) override;
    void transformTypesFromDifferentFilesIfNeeded(DataTypePtr & type, DataTypePtr & new_type) override;
    void transformFinalTypeIfNeeded(DataTypePtr & type) override;

    PeekableReadBuffer buf;
    CustomSeparatedFormatReader reader;
    bool first_row = true;
    JSONInferenceInfo json_inference_info;
    bool no_more_data = false;
};

}
