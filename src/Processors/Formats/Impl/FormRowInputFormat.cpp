#include <IO/ReadBufferFromString.h>
#include <Processors/Formats/Impl/FormRowInputFormat.h>
#include <Formats/EscapingRuleUtils.h>
#include <Formats/FormatFactory.h>
#include <Formats/SchemaInferenceUtils.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeNullable.h>

#include <Poco/URI.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{
    String readFieldName(ReadBuffer & buf)
    {
        String field;
        readStringUntilEquals(field, buf);
        assertChar('=', buf);
        return field;
    }

    /// In application/x-www-form-urlencoded data '+' encodes a space. Replace it before
    /// percent-decoding so that "%2B" still decodes to a literal '+'. Poco::URI::decode with
    /// plusAsSpace = true is not enough: it only handles '+' after a '?' in the input.
    /// Poco::URI::decode appends to its destination, so clear it first.
    void decodeFormValue(String & encoded, String & decoded)
    {
        std::ranges::replace(encoded, '+', ' ');
        decoded.clear();
        Poco::URI::decode(encoded, decoded);
    }
}

FormRowInputFormat::FormRowInputFormat(ReadBuffer & in_, SharedHeader header_, Params params_, const FormatSettings & format_settings_) : IRowInputFormat(std::move(header_), in_, std::move(params_)), format_settings(format_settings_)
{
    const auto & header = getPort().getHeader();
    size_t num_columns = header.columns();
    for (size_t i = 0; i < num_columns; ++i)
        name_map[header.getByPosition(i).name] = i;
}

void FormRowInputFormat::readPrefix()
{
    skipBOMIfExists(*in);
}

const String & FormRowInputFormat::columnName(size_t i) const
{
    return getPort().getHeader().getByPosition(i).name;
}

void FormRowInputFormat::readField(size_t index, MutableColumns & columns)
{
    if (seen_columns[index] && !format_settings.skip_duplicated_fields)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Duplicate field found while parsing Form format: {}. You can enable setting input_format_skip_duplicated_fields to keep the first value of a repeated field",
            columnName(index));

    const auto & serialization = serializations[index];

    String encoded_str;
    String decoded_str;
    readStringUntilAmpersand(encoded_str,*in);

    if (!in->eof())
        assertChar('&', *in);

    if (seen_columns[index])
        return;

    seen_columns[index] = true;
    decodeFormValue(encoded_str, decoded_str);
    ReadBufferFromString buf(decoded_str);
    serialization->deserializeWholeText(*columns[index], buf, format_settings);
}

void FormRowInputFormat::readFormData(MutableColumns & columns)
{
    size_t index = 0;
    std::string_view name_ref;
    while (true)
    {
        if (in->eof())
            break;

        auto tmp = readFieldName(*in);
        name_ref = std::string_view(tmp);
        auto * it = name_map.find(name_ref);

        if (!it)
        {
            if (!format_settings.skip_unknown_fields)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown field found while parsing Form format: {}", name_ref);

            if (needToCheckSkippedUnknownField())
                reportSkippedUnknownField(name_ref);

            /// Skip the value if key is not found.
            String encoded_str;
            readStringUntilAmpersand(encoded_str, *in);

            if (!in->eof())
                assertChar('&',*in);

        }
        else
        {
            index = it->getMapped();
            readField(index, columns);
        }
    }
}

bool FormRowInputFormat::readRow(MutableColumns & columns, RowReadExtension & ext)
{
    if (in->eof())
        return false;

    size_t num_columns = columns.size();
    seen_columns.assign(num_columns, false);

    readFormData(columns);

    const auto & header = getPort().getHeader();
    /// Non-visited columns get filled with default values
    for (size_t i = 0; i < num_columns; ++i)
        if (!seen_columns[i])
            header.getByPosition(i).type->insertDefaultInto(*columns[i]);

    /// Return info about defaults set.
    /// If defaults_for_omitted_fields is set to 0, then we leave already inserted defaults.
    if (format_settings.defaults_for_omitted_fields)
        ext.read_columns = seen_columns;
    else
        ext.read_columns.assign(seen_columns.size(), true);
    return true;
}

void FormRowInputFormat::resetParser()
{
    IRowInputFormat::resetParser();
    seen_columns.clear();
}

FormSchemaReader::FormSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_)
    : IRowWithNamesSchemaReader(in_, format_settings_,getDefaultDataTypeForEscapingRule(FormatSettings::EscapingRule::Escaped))
{
}

static NamesAndTypesList readRowAndGetNamesAndDataTypesForFormRow(ReadBuffer & in, const FormatSettings & settings)
{
    NamesAndTypesList names_and_types;
    NameSet row_field_names;
    do
    {
        /// Declared inside the loop: `readStringUntilAmpersand` appends to its argument, so a buffer
        /// kept across iterations carries the previous fields into this one and makes the inferred
        /// type of a field depend on the fields before it.
        String value;
        String decoded_value;
        auto name = readFieldName(in);
        readStringUntilAmpersand(value,in);
        if (settings.skip_duplicated_fields && !row_field_names.insert(name).second)
            continue;
        decodeFormValue(value, decoded_value);
        DataTypePtr type = tryInferDataTypeByEscapingRule(decoded_value, settings, FormatSettings::EscapingRule::Raw);
        /// The value is read verbatim with `deserializeWholeText`, while the type inference follows a
        /// different grammar: it skips surrounding whitespace, looks inside single quotes, and unescapes
        /// nested strings before recognizing dates (e.g. " 42", "'2026-11-17'" or "['2026\\x2D11\\x2D17']").
        /// Keep a value as a string unless the reader of the inferred type accepts it.
        /// Incomplete types (e.g. `Nullable(Nothing)` for `\N`) cannot be read; they are left for
        /// schema finalization, which replaces them with `String`.
        if (type && !isString(removeNullable(type)) && checkIfTypeIsComplete(type))
        {
            auto column = type->createColumn();
            ReadBufferFromString value_buf(decoded_value);
            if (!type->getDefaultSerialization()->tryDeserializeWholeText(*column, value_buf, settings) || !value_buf.eof())
                type = make_intrusive<DataTypeString>();
        }
        names_and_types.emplace_back(name, type);
    }
    while (checkChar('&',in));
    return names_and_types;
}

NamesAndTypesList FormSchemaReader::readRowAndGetNamesAndDataTypes(bool & eof)
{
    if (in.eof())
    {
        eof = true;
        return {};
    }
    return readRowAndGetNamesAndDataTypesForFormRow(in, format_settings);
}

void registerInputFormatForm(FormatFactory & factory);
void registerInputFormatForm(FormatFactory & factory)
{
    factory.registerInputFormat("Form", [](
        ReadBuffer & buf,
        const Block & sample,
        IRowInputFormat::Params params,
        const FormatSettings & settings)
    {
        return std::make_shared<FormRowInputFormat>(buf, std::make_shared<const Block>(sample), std::move(params),settings);
    }, /*supports_reset_parser=*/ true);
    factory.markInputFormatIsText("Form");

    factory.setDocumentation("Form", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✗      |       |

## Description {#description}

The `Form` format can be used to read a single record in the application/x-www-form-urlencoded format 
in which data is formatted as `key1=value1&key2=value2`.

## Example usage {#example-usage}

Given a file `data.tmp` placed in the `user_files` path with some URL encoded data:

```text title="data.tmp"
t_page=116&c.e=ls7xfkpm&c.tti.m=raf&rt.start=navigation&rt.bmr=390%2C11%2C10
```

```sql title="Query"
SELECT * FROM file(data.tmp, Form) FORMAT vertical;
```

```response title="Response"
Row 1:
──────
t_page:   116
c.e:      ls7xfkpm
c.tti.m:  raf
rt.start: navigation
rt.bmr:   390,11,10
```

## Format settings {#format-settings}
)DOCS_MD"});
}

void registerFormSchemaReader(FormatFactory & factory);
void registerFormSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader("Form", [](ReadBuffer & buffer, const FormatSettings & settings)
    {
        return std::make_shared<FormSchemaReader>(buffer, settings);
    });
    factory.registerAdditionalInfoForSchemaCacheGetter("Form", [](const FormatSettings & settings)
    {
        /// Raw matches the rule readRowAndGetNamesAndDataTypesForFormRow infers with.
        /// The inferred type is also validated with the reader of the type, whose acceptance of
        /// a value depends on `input_format_null_as_default`.
        return getAdditionalFormatInfoByEscapingRule(settings, FormatSettings::EscapingRule::Raw)
            + fmt::format(", null_as_default={}", settings.null_as_default);
    });
}

}
