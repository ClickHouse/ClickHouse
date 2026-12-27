#include <Common/SipHash.h>
#include <DataTypes/Serializations/SerializationEnum.h>

#include <Columns/ColumnVector.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/assert_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

template <typename Type>
void SerializationEnum<Type>::serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    writeString(ref_enum_values.getNameForValue(assert_cast<const ColumnType &>(column).getData()[row_num]), ostr);
}

template <typename Type>
void SerializationEnum<Type>::serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    writeEscapedString(ref_enum_values.getNameForValue(assert_cast<const ColumnType &>(column).getData()[row_num]), ostr);
}

template <typename Type>
void SerializationEnum<Type>::deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (settings.tsv.enum_as_number)
        assert_cast<ColumnType &>(column).getData().push_back(readValue(istr));
    else
    {
        /// NOTE It would be nice to do without creating a temporary object - at least extract std::string out.
        std::string field_name;
        settings.tsv.crlf_end_of_line_input ? readEscapedStringCRLF(field_name, istr) : readEscapedString(field_name, istr);
        assert_cast<ColumnType &>(column).getData().push_back(ref_enum_values.getValue(std::string_view(field_name)));
    }
}

template <typename Type>
bool SerializationEnum<Type>::tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    FieldType x;
    if (settings.tsv.enum_as_number)
    {
        if (!tryReadValue(istr, x))
            return false;
    }
    else
    {
        std::string field_name;
        readEscapedString(field_name, istr);
        if (!ref_enum_values.tryGetValue(x, std::string_view(field_name)))
            return false;
    }

    assert_cast<ColumnType &>(column).getData().push_back(x);
    return true;
}

template <typename Type>
void SerializationEnum<Type>::serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto name = ref_enum_values.getNameForValue(assert_cast<const ColumnType &>(column).getData()[row_num]);
    if (settings.values.mysql_string_literals)
        writeQuotedStringMySQL(name, ostr);
    else if (settings.values.escape_quote_with_quote)
        writeQuotedStringPostgreSQL(name, ostr);
    else
        writeQuotedString(name, ostr);
}

template <typename Type>
void SerializationEnum<Type>::deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings &) const
{
    std::string field_name;
    readQuotedStringWithSQLStyle(field_name, istr);
    assert_cast<ColumnType &>(column).getData().push_back(ref_enum_values.getValue(std::string_view(field_name)));
}

template <typename Type>
bool SerializationEnum<Type>::tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings &) const
{
    std::string field_name;
    if (!tryReadQuotedStringWithSQLStyle(field_name, istr))
        return false;

    FieldType x;
    if (!ref_enum_values.tryGetValue(x, std::string_view(field_name)))
        return false;
    assert_cast<ColumnType &>(column).getData().push_back(x);
    return true;
}

/// The whole text is read by name, or by value when no name matches. `input_format_tsv_enum_as_number` is not applied
/// here: this also reads values outside of the TSV formats, like the string in `enum_column = 'name'`.
template <typename Type>
void SerializationEnum<Type>::deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings &) const
{
    std::string field_name;
    readStringUntilEOF(field_name, istr);
    assert_cast<ColumnType &>(column).getData().push_back(ref_enum_values.getValue(std::string_view(field_name)));
}

template <typename Type>
bool SerializationEnum<Type>::tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings &) const
{
    std::string field_name;
    readStringUntilEOF(field_name, istr);
    FieldType x;
    if (!ref_enum_values.tryGetValue(x, std::string_view(field_name)))
        return false;

    assert_cast<ColumnType &>(column).getData().push_back(x);
    return true;
}

/// `TSVRaw` and the `Raw` escaping rule, where `input_format_tsv_enum_as_number` reads the value instead of the name.
template <typename Type>
void SerializationEnum<Type>::deserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    /// Read until \t or \n.
    readString(field, istr);
    ReadBufferFromString buf(field);
    if (!settings.tsv.enum_as_number)
    {
        deserializeWholeText(column, buf, settings);
        return;
    }

    assert_cast<ColumnType &>(column).getData().push_back(readValue(buf));
    if (!buf.eof())
        ISerialization::throwUnexpectedDataAfterParsedValue(column, buf, settings, "Enum");
}

template <typename Type>
bool SerializationEnum<Type>::tryDeserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    /// Read until \t or \n.
    readString(field, istr);
    ReadBufferFromString buf(field);
    if (!settings.tsv.enum_as_number)
        return tryDeserializeWholeText(column, buf, settings);

    FieldType x;
    if (!tryReadValue(buf, x) || !buf.eof())
        return false;

    assert_cast<ColumnType &>(column).getData().push_back(x);
    return true;
}

template <typename Type>
void SerializationEnum<Type>::serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    writeJSONString(ref_enum_values.getNameForValue(assert_cast<const ColumnType &>(column).getData()[row_num]), ostr, settings);
}

template <typename Type>
void SerializationEnum<Type>::serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    writeXMLStringForTextElement(ref_enum_values.getNameForValue(assert_cast<const ColumnType &>(column).getData()[row_num]), ostr);
}

template <typename Type>
void SerializationEnum<Type>::deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (!istr.eof() && *istr.position() != '"')
        assert_cast<ColumnType &>(column).getData().push_back(readValue(istr));
    else
    {
        std::string field_name;
        readJSONString(field_name, istr, settings.json);
        assert_cast<ColumnType &>(column).getData().push_back(ref_enum_values.getValue(std::string_view(field_name)));
    }
}

template <typename Type>
bool SerializationEnum<Type>::tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    FieldType x;
    if (!istr.eof() && *istr.position() != '"')
    {
        if (!tryReadValue(istr, x))
            return false;
    }
    else
    {
        std::string field_name;
        readJSONString(field_name, istr, settings.json);
        if (!ref_enum_values.tryGetValue(x, std::string_view(field_name)))
            return false;
    }

    assert_cast<ColumnType &>(column).getData().push_back(x);
    return true;
}

template <typename Type>
void SerializationEnum<Type>::serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    writeCSVString(ref_enum_values.getNameForValue(assert_cast<const ColumnType &>(column).getData()[row_num]), ostr);
}

template <typename Type>
void SerializationEnum<Type>::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (settings.csv.enum_as_number)
        assert_cast<ColumnType &>(column).getData().push_back(readValue(istr));
    else
    {
        std::string field_name;
        readCSVString(field_name, istr, settings.csv);
        assert_cast<ColumnType &>(column).getData().push_back(ref_enum_values.getValue(std::string_view(field_name)));
    }
}

template <typename Type>
bool SerializationEnum<Type>::tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    FieldType x;

    if (settings.csv.enum_as_number)
    {
        if (!tryReadValue(istr, x))
            return false;
    }
    else
    {
        std::string field_name;
        readCSVString(field_name, istr, settings.csv);
        if (!ref_enum_values.tryGetValue(x, std::string_view(field_name)))
            return false;
    }

    assert_cast<ColumnType &>(column).getData().push_back(x);
    return true;
}

template <typename Type>
void SerializationEnum<Type>::serializeTextMarkdown(
    const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    if (settings.markdown.escape_special_characters)
        writeMarkdownEscapedString(ref_enum_values.getNameForValue(assert_cast<const ColumnType &>(column).getData()[row_num]), ostr);
    else
        serializeTextEscaped(column, row_num, ostr, settings);
}

template <typename Type>
UInt128 SerializationEnum<Type>::getHash(const Values & values)
{
    SipHash hash;
    hash.update("Enum");
    hash.update(TypeName<Type>);
    for (const auto & [name, value] : values)
    {
        hash.update(name.size());
        hash.update(name);
        hash.update(value);
    }
    return hash.get128();
}

template <typename Type>
SerializationPtr SerializationEnum<Type>::create(const boost::intrusive_ptr<const DataTypeEnum<Type>> & enum_type)
{
    return ISerialization::pooled(enum_type->getSerializationHash(), [&] { return new SerializationEnum(enum_type); });
}

template <typename Type>
SerializationPtr SerializationEnum<Type>::create(const Values & values_)
{
    return ISerialization::pooled(getHash(values_), [&] { return new SerializationEnum(values_); });
}

template <typename Type>
size_t SerializationEnum<Type>::allocatedBytes() const
{
    size_t bytes = sizeof(*this);
    if (own_enum_values)
        bytes += own_enum_values->allocatedBytes();
    return bytes;
}

template <typename Type>
void SerializationEnum<Type>::serializeTextHive(const IColumn &, size_t, WriteBuffer &, const FormatSettings &) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Type Enum is not supported by the HiveText output format");
}

template class SerializationEnum<Int8>;
template class SerializationEnum<Int16>;

}
