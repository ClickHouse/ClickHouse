#pragma once

#include <span>
#include <Formats/FormatSettings.h>
#include <Formats/SchemaInferenceUtils.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <IO/ReadBuffer.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

FormatSettings::EscapingRule stringToEscapingRule(const String & escaping_rule);

String escapingRuleToString(FormatSettings::EscapingRule escaping_rule);

void skipFieldByEscapingRule(ReadBuffer & buf, FormatSettings::EscapingRule escaping_rule, const FormatSettings & format_settings);

/// True when a CSV-escaped `Tuple` occupies one field per element, so a null field belongs to the
/// first element and not to the whole column.
bool isCSVSeparateColumnsTuple(const DataTypePtr & type, const FormatSettings & format_settings);

bool deserializeFieldByEscapingRule(
    const DataTypePtr & type,
    const SerializationPtr & serialization,
    IColumn & column,
    ReadBuffer & buf,
    FormatSettings::EscapingRule escaping_rule,
    const FormatSettings & format_settings);

/// The same, with `parse_as_nullable` = `format_settings.null_as_default && !isNullableOrLowCardinalityNullable(type)`
/// computed by the caller once per column.
bool deserializeFieldByEscapingRule(
    const DataTypePtr & type,
    const SerializationPtr & serialization,
    IColumn & column,
    ReadBuffer & buf,
    FormatSettings::EscapingRule escaping_rule,
    const FormatSettings & format_settings,
    bool parse_as_nullable);

void serializeFieldByEscapingRule(
    const IColumn & column,
    const ISerialization & serialization,
    WriteBuffer & out,
    size_t row_num,
    FormatSettings::EscapingRule escaping_rule,
    const FormatSettings & format_settings);

/// Returns true if the settings-driven literals that the value serializations of the given escaping
/// rule write verbatim are not guaranteed to be valid UTF-8. `SerializationBool` writes
/// `bool_true_representation` / `bool_false_representation` verbatim in the plain text, `Escaped`,
/// `CSV`, and `Raw` kinds, and `SerializationNullable` writes the `TSV` / `CSV` `NULL`
/// representations verbatim in the `Escaped` / `Raw` / `CSV` kinds. These literals are knowable from
/// the settings before any row is written, unlike the row values themselves, so text output formats
/// use this in their `may_produce_raw_bytes` checkers and the text framings reject the output
/// accordingly (see `FormatFactory::checkIfOutputFormatMayProduceRawBytes`). The check is
/// deliberately conservative on the settings alone: whether a particular header actually emits a
/// literal depends on the whole serialization tree (top-level vs nested columns, and `Dynamic` /
/// `Variant` columns can dispatch to any serialization at run time), while a configuration whose
/// literals are not valid UTF-8 is intrinsically non-textual. Pass `EscapingRule::None` for formats
/// that serialize the values through the plain `serializeText` kind (`Pretty`, `Vertical`, and the
/// `*Strings*` JSON variants), where only the `Bool` representations apply.
bool settingsLiteralsMayProduceRawBytes(const FormatSettings & format_settings, FormatSettings::EscapingRule escaping_rule);

void writeStringByEscapingRule(const String & value, WriteBuffer & out, FormatSettings::EscapingRule escaping_rule, const FormatSettings & format_settings);

/// Read String serialized in specified escaping rule.
String readStringByEscapingRule(ReadBuffer & buf, FormatSettings::EscapingRule escaping_rule, const FormatSettings & format_settings);
/// Read any field serialized in specified escaping rule. It can be any fild like number/array/etc.
/// This function should return value exactly as it was in the data without changes
/// (for example without parsing escaped sequences)
String readFieldByEscapingRule(ReadBuffer & buf, FormatSettings::EscapingRule escaping_rule, const FormatSettings & format_settings);
/// In case if we don't know if we have String value or not, but need to read String values as String (with correct escaped sequences parsing).
String readStringOrFieldByEscapingRule(ReadBuffer & buf, FormatSettings::EscapingRule escaping_rule, const FormatSettings & format_settings);

/// Try to determine the type of the field written by a specific escaping rule.
/// If cannot, return nullptr.
/// See tryInferDataTypeForSingle(JSON)Field in SchemaInferenceUtils.h
DataTypePtr tryInferDataTypeByEscapingRule(const String & field, const FormatSettings & format_settings, FormatSettings::EscapingRule escaping_rule, JSONInferenceInfo * json_info = nullptr);
DataTypes tryInferDataTypesByEscapingRule(std::span<const String> fields, const FormatSettings & format_settings, FormatSettings::EscapingRule escaping_rule, JSONInferenceInfo * json_info = nullptr);

/// Check if we need to transform types inferred from data and transform it if necessary.
/// See transformInferred(JSON)TypesIfNeeded in SchemaInferenceUtils.h
void transformInferredTypesByEscapingRuleIfNeeded(DataTypePtr & first, DataTypePtr & second, const FormatSettings & settings, FormatSettings::EscapingRule escaping_rule, JSONInferenceInfo * json_info = nullptr);

/// Apply final transformation to the type inferred from data by escaping rule.
/// See transformFinalInferredJSONTypeIfNeeded in SchemaInferenceUtils.h
void transformFinalInferredTypeByEscapingRuleIfNeeded(DataTypePtr & type, const FormatSettings & settings, FormatSettings::EscapingRule escaping_rule, JSONInferenceInfo * json_info = nullptr);

DataTypePtr getDefaultDataTypeForEscapingRule(FormatSettings::EscapingRule escaping_rule);
DataTypes getDefaultDataTypeForEscapingRules(const VectorWithMemoryTracking<FormatSettings::EscapingRule> & escaping_rules);

String getAdditionalFormatInfoForAllRowBasedFormats(const FormatSettings & settings);
String getAdditionalFormatInfoByEscapingRule(const FormatSettings & settings, FormatSettings::EscapingRule escaping_rule);

void checkSupportedDelimiterAfterField(FormatSettings::EscapingRule escaping_rule, const String & delimiter, const DataTypePtr & type);

}
