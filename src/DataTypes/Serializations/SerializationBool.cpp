#include <Common/SipHash.h>
#include <Formats/FormatSettings.h>
#include <DataTypes/Serializations/SerializationBool.h>

#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <IO/WriteBuffer.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/PeekableReadBuffer.h>

#include <algorithm>
#include <cstring>
#include <unordered_set>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int CANNOT_PARSE_BOOL;
}

UInt128 SerializationBool::getHash(const SerializationPtr & nested_)
{
    SipHash hash;
    hash.update("Bool");
    hash.update(nested_->getHash());
    return hash.get128();
}

namespace
{

constexpr char str_true[5] = "true";
constexpr char str_false[6] = "false";

const ColumnUInt8 * checkAndGetSerializeColumnType(const IColumn & column)
{
    const auto * col = checkAndGetColumn<ColumnUInt8>(&column);
    if (!col)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Bool type can only serialize columns of type UInt8.{}", column.getName());
    return col;
}

ColumnUInt8 * checkAndGetDeserializeColumnType(IColumn & column)
{
    auto * col =  typeid_cast<ColumnUInt8 *>(&column);
    if (!col)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Bool type can only deserialize columns of type UInt8.{}",
                        column.getName());
    return col;
}

void serializeCustom(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings)
{
    const auto * col = checkAndGetSerializeColumnType(column);

    if (col->getData()[row_num])
    {
        writeString(settings.bool_true_representation, ostr);
    }
    else
    {
        writeString(settings.bool_false_representation, ostr);
    }
}

void serializeSimple(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &)
{
    const auto * col = checkAndGetSerializeColumnType(column);

    if (col->getData()[row_num])
        ostr.write(str_true, sizeof(str_true) - 1);
    else
        ostr.write(str_false, sizeof(str_false) - 1);
}

bool tryDeserializeAllVariants(ColumnUInt8 * column, ReadBuffer & istr)
{
    if (checkCharCaseInsensitive('1', istr))
    {
        column->insert(true);
    }
    else if (checkCharCaseInsensitive('0', istr))
    {
        column->insert(false);
    }
    /// 'True' and 'T'
    else if (checkCharCaseInsensitive('t', istr))
    {
        /// Check if it's just short form `T` or full form `True`
        if (checkCharCaseInsensitive('r', istr))
        {
            if (!checkStringCaseInsensitive("ue", istr))
                return false;
        }
        column->insert(true);
    }
    /// 'False' and 'F'
    else if (checkCharCaseInsensitive('f', istr))
    {
        /// Check if it's just short form `F` or full form `False`
        if (checkCharCaseInsensitive('a', istr))
        {
            if (!checkStringCaseInsensitive("lse", istr))
                return false;
        }
        column->insert(false);
    }
    /// 'Yes' and 'Y'
    else if (checkCharCaseInsensitive('y', istr))
    {
        /// Check if it's just short form `Y` or full form `Yes`
        if (checkCharCaseInsensitive('e', istr))
        {
            if (!checkCharCaseInsensitive('s', istr))
                return false;
        }
        column->insert(true);
    }
    /// 'No' and 'N'
    else if (checkCharCaseInsensitive('n', istr))
    {
        /// Check if it's just short form `N` or full form `No`
        checkCharCaseInsensitive('o', istr);
        column->insert(false);
    }
    /// 'On' and 'Off'
    else if (checkCharCaseInsensitive('o', istr))
    {
        if (checkCharCaseInsensitive('n', istr))
            column->insert(true);
        else if (checkStringCaseInsensitive("ff", istr))
        {
            column->insert(false);
        }
        else
            return false;
    }
    /// 'Enable' and 'Enabled'
    else if (checkStringCaseInsensitive("enable", istr))
    {
        /// Check if it's 'enable' or 'enabled'
        checkCharCaseInsensitive('d', istr);
        column->insert(true);
    }
    /// 'Disable' and 'Disabled'
    else if (checkStringCaseInsensitive("disable", istr))
    {
        /// Check if it's 'disable' or 'disabled'
        checkCharCaseInsensitive('d', istr);
        column->insert(false);
    }
    else
    {
        return false;
    }

    return true;
}

template <typename ReturnType = void>
ReturnType deserializeImpl(
    IColumn & column, ReadBuffer & istr, const FormatSettings & settings, std::function<bool(ReadBuffer &)> check_end_of_value)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    ColumnUInt8 * col = checkAndGetDeserializeColumnType(column);
    auto restore_column_if_needed = [&, prev_size = col->size()]()
    {
        if (col->size() > prev_size)
            col->popBack(1);
    };

    /// Creating a `PeekableReadBuffer` for every value is slow, and it is needed only if the value, including the character
    /// after it, can cross the end of the buffer. The longest of the special values is `disabled`.
    const size_t max_value_size = std::max({settings.bool_true_representation.size(), settings.bool_false_representation.size(), strlen("disabled")});
    if (istr.available() > max_value_size || istr.isMemoryBuffer())
    {
        char * begin = istr.position();
        auto check_or_rollback = [&](bool parsed)
        {
            if (parsed && check_end_of_value(istr))
                return true;
            istr.position() = begin;
            return false;
        };

        if (check_or_rollback(checkString(settings.bool_true_representation, istr)))
        {
            col->insert(true);
            return ReturnType(true);
        }

        if (check_or_rollback(checkString(settings.bool_false_representation, istr)))
        {
            col->insert(false);
            return ReturnType(true);
        }

        if (settings.allow_special_bool_values && check_or_rollback(tryDeserializeAllVariants(col, istr)))
            return ReturnType(true);

        restore_column_if_needed();
        if constexpr (!throw_exception)
            return ReturnType(false);
    }

    PeekableReadBuffer buf(istr);
    buf.setCheckpoint();
    if (checkString(settings.bool_true_representation, buf) && check_end_of_value(buf))
    {
        col->insert(true);
        return ReturnType(true);
    }

    buf.rollbackToCheckpoint();
    if (checkString(settings.bool_false_representation, buf) && check_end_of_value(buf))
    {
        buf.dropCheckpoint();
        if (buf.hasUnreadData())
        {
            if constexpr (throw_exception)
                throw Exception(
                    ErrorCodes::CANNOT_PARSE_BOOL,
                    "Cannot continue parsing after parsed bool value because it will result in the loss of some data. It may happen if "
                    "bool_true_representation or bool_false_representation contains some delimiters of input format");
            return ReturnType(false);
        }
        col->insert(false);
        return ReturnType(true);
    }

    buf.rollbackToCheckpoint();
    if (settings.allow_special_bool_values && tryDeserializeAllVariants(col, buf) && check_end_of_value(buf))
    {
        buf.dropCheckpoint();
        if (buf.hasUnreadData())
        {
            restore_column_if_needed();
            if constexpr (throw_exception)
                throw Exception(
                    ErrorCodes::CANNOT_PARSE_BOOL,
                    "Cannot continue parsing after parsed bool value because it will result in the loss of some data. It may happen if "
                    "bool_true_representation or bool_false_representation contains some delimiters of input format");
            return ReturnType(false);
        }
        return ReturnType(true);
    }

    buf.makeContinuousMemoryFromCheckpointToPos();
    buf.rollbackToCheckpoint();
    restore_column_if_needed();
    if constexpr (throw_exception)
        throw Exception(
            ErrorCodes::CANNOT_PARSE_BOOL,
            "Cannot parse boolean value here: '{}', should be '{}' or '{}' controlled by setting bool_true_representation and "
            "bool_false_representation or one of "
            "True/False/T/F/Y/N/Yes/No/On/Off/Enable/Disable/Enabled/Disabled/1/0",
            String(buf.position(), std::min(10uz, buf.available())),
            settings.bool_true_representation, settings.bool_false_representation);

    return ReturnType(false);
}

}

void SerializationBool::deserializeBinary(DB::Field & field, DB::ReadBuffer & istr, const DB::FormatSettings & settings) const
{
    nested_serialization->deserializeBinary(field, istr, settings);
    if (!settings.binary.read_bool_field_as_int)
        field = bool(field.safeGet<bool>());
}

void SerializationBool::deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    nested_serialization->deserializeBinary(column, istr, settings);
    if (settings.binary.read_nonzero_bool_as_true)
    {
        auto & value = assert_cast<ColumnUInt8 &>(column).getData().back();
        value = value != 0;
    }
}

SerializationBool::SerializationBool(const SerializationPtr &nested_)
        : SerializationWrapper(nested_)
{
}

void SerializationBool::serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    /// Hive's LazySimpleSerDe boolean parser only accepts the fixed words `true`/`false`, so write them
    /// unconditionally rather than delegating to serializeCustom, which honors bool_true_representation /
    /// bool_false_representation and could emit tokens Hive reads as null/invalid.
    serializeSimple(column, row_num, ostr, settings);
}

void SerializationBool::serializeText(const IColumn & column, size_t row_num, WriteBuffer &ostr, const FormatSettings & settings) const
{
    serializeCustom(column, row_num, ostr, settings);
}

void SerializationBool::serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeCustom(column, row_num, ostr, settings);
}

void SerializationBool::deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (istr.eof())
        throw Exception(ErrorCodes::CANNOT_PARSE_BOOL, "Expected boolean value but get EOF.");
    if (settings.tsv.crlf_end_of_line_input)
        deserializeImpl(column, istr, settings, [](ReadBuffer & buf){ return buf.eof() || *buf.position() == '\t' || *buf.position() == '\n' || *buf.position() == '\r'; });
    else
        deserializeImpl(column, istr, settings, [](ReadBuffer & buf){ return buf.eof() || *buf.position() == '\t' || *buf.position() == '\n'; });
}

bool SerializationBool::tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (istr.eof())
        return false;

    return deserializeImpl<bool>(column, istr, settings, [](ReadBuffer & buf){ return buf.eof() || *buf.position() == '\t' || *buf.position() == '\n'; });
}

void SerializationBool::serializeTextJSON(const IColumn &column, size_t row_num, WriteBuffer &ostr, const FormatSettings &settings) const
{
    serializeSimple(column, row_num, ostr, settings);
}

void SerializationBool::serializeTextJSONPretty(const IColumn &column, size_t row_num, WriteBuffer &ostr, const FormatSettings &settings, size_t) const
{
    serializeSimple(column, row_num, ostr, settings);
}

void SerializationBool::deserializeTextJSON(IColumn &column, ReadBuffer &istr, const FormatSettings & settings) const
{
    if (istr.eof())
        throw Exception(ErrorCodes::CANNOT_PARSE_BOOL, "Expected boolean value but get EOF.");

    ColumnUInt8 * col = checkAndGetDeserializeColumnType(column);
    bool value = false;

    char first_char = *istr.position();
    if (first_char == 't' || first_char == 'f')
        readBoolTextWord(value, istr);
    /// Numeric 1/0 is only accepted when special bool values are allowed, mirroring the text/CSV
    /// paths. This keeps Variant/Dynamic JSON inference (which disables special bool values) from
    /// greedily reading 1/0 as Bool instead of a wider integer type.
    else if ((first_char == '1' || first_char == '0') && settings.allow_special_bool_values)
        readBoolText(value, istr);
    else
        throw Exception(ErrorCodes::CANNOT_PARSE_BOOL,
            "Invalid boolean value, should be true/false, 1/0, but it starts with the '{}' character.", first_char);

    col->insert(value);
}

bool SerializationBool::tryDeserializeTextJSON(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings & settings) const
{
    if (istr.eof())
        return false;

    ColumnUInt8 * col = checkAndGetDeserializeColumnType(column);
    bool value = false;
    char first_char = *istr.position();
    if (first_char == 't' || first_char == 'f')
    {
        if (!readBoolTextWord<bool>(value, istr))
            return false;
    }
    else if ((first_char == '1' || first_char == '0') && settings.allow_special_bool_values)
    {
        /// Doesn't throw.
        readBoolText(value, istr);
    }
    else
    {
        return false;
    }

    col->insert(value);
    return true;
}

void SerializationBool::serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeCustom(column, row_num, ostr, settings);
}

void SerializationBool::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (istr.eof())
        throw Exception(ErrorCodes::CANNOT_PARSE_BOOL, "Expected boolean value but get EOF.");

    deserializeImpl(column, istr, settings, [&](ReadBuffer & buf){ return buf.eof() || *buf.position() == settings.csv.delimiter || *buf.position() == '\n' || *buf.position() == '\r'; });
}

bool SerializationBool::tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (istr.eof())
        return false;

    return deserializeImpl<bool>(column, istr, settings, [&](ReadBuffer & buf){ return buf.eof() || *buf.position() == settings.csv.delimiter || *buf.position() == '\n' || *buf.position() == '\r'; });
}

void SerializationBool::serializeTextRaw(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeCustom(column, row_num, ostr, settings);
}

void SerializationBool::deserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (istr.eof())
        throw Exception(ErrorCodes::CANNOT_PARSE_BOOL, "Expected boolean value but get EOF.");

    deserializeImpl(column, istr, settings, [&](ReadBuffer & buf){ return buf.eof() || *buf.position() == '\t' || *buf.position() == '\n'; });
}

bool SerializationBool::tryDeserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (istr.eof())
        return false;

    return deserializeImpl<bool>(column, istr, settings, [&](ReadBuffer & buf){ return buf.eof() || *buf.position() == '\t' || *buf.position() == '\n'; });
}

void SerializationBool::serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeSimple(column, row_num, ostr, settings);
}

template <typename ReturnType>
ReturnType deserializeTextQuotedImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings)
{
    static constexpr bool throw_exception = std::is_same_v<ReturnType, void>;

    if (istr.eof())
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_BOOL, "Expected boolean value but get EOF.");
        return ReturnType(false);
    }

    auto * col = checkAndGetDeserializeColumnType(column);

    char symbol = toLowerIfAlphaASCII(*istr.position());
    if ((symbol == '1' || symbol == '0') && !settings.allow_special_bool_values)
    {
        if constexpr (throw_exception)
            throw Exception(ErrorCodes::CANNOT_PARSE_BOOL, "Cannot parse boolean value here: '{}', numeric 1/0 is not allowed", symbol);
        return ReturnType(false);
    }

    switch (symbol)
    {
        case 't':
            if constexpr (throw_exception)
                assertStringCaseInsensitive("true", istr);
            else if (!checkStringCaseInsensitive("true", istr))
                return ReturnType(false);
            col->insert(true);
            break;
        case 'f':
            if constexpr (throw_exception)
                assertStringCaseInsensitive("false", istr);
            else if (!checkStringCaseInsensitive("false", istr))
                return ReturnType(false);
            col->insert(false);
            break;
        case '1':
            /// Advance the position like every other branch, otherwise the container reader
            /// re-reads the same digit and fails with CANNOT_READ_ARRAY_FROM_TEXT.
            ++istr.position();
            col->insert(true);
            break;
        case '0':
            ++istr.position();
            col->insert(false);
            break;
        case '\'':
            ++istr.position();
            if constexpr (throw_exception)
            {
                deserializeImpl(column, istr, settings, [](ReadBuffer & buf){ return !buf.eof() && *buf.position() == '\''; });
                assertChar('\'', istr);
            }
            else
            {
                if (!deserializeImpl<bool>(column, istr, settings, [](ReadBuffer & buf) { return !buf.eof() && *buf.position() == '\''; }) || !checkChar('\'', istr))
                    return ReturnType(false);
            }
            break;
        default:
        {
            if constexpr (throw_exception)
                throw Exception(
                    ErrorCodes::CANNOT_PARSE_BOOL,
                    "Cannot parse boolean value here: '{}', should be true/false, 1/0 or on of "
                    "True/False/T/F/Y/N/Yes/No/On/Off/Enable/Disable/Enabled/Disabled/1/0 in quotes",
                    String(istr.position(), std::min(10uz, istr.available())));
            return ReturnType(false);
        }
    }

    return ReturnType(true);
}

SerializationPtr SerializationBool::create(const SerializationPtr & nested_)
{
    if (!nested_->supportsPooling())
        return std::shared_ptr<ISerialization>(new SerializationBool(nested_));
    return ISerialization::pooled(getHash(nested_), [&] { return new SerializationBool(nested_); });
}

void SerializationBool::deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeTextQuotedImpl<void>(column, istr, settings);
}

bool SerializationBool::tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    return deserializeTextQuotedImpl<bool>(column, istr, settings);
}

void SerializationBool::deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (istr.eof())
        throw Exception(ErrorCodes::CANNOT_PARSE_BOOL, "Expected boolean value but get EOF.");

    deserializeImpl(column, istr, settings, [&](ReadBuffer & buf){ return buf.eof(); });
}

bool SerializationBool::tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    if (istr.eof())
        return false;

    return deserializeImpl<bool>(column, istr, settings, [&](ReadBuffer & buf){ return buf.eof(); });
}

void SerializationBool::serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeSimple(column, row_num, ostr, settings);
}

}
