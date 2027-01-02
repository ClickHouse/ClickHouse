#include <Core/MySQL/MySQLBinaryJSON.h>

#include <Core/MySQL/MySQLBinaryDecimal.h>
#include <Core/MySQL/MySQLBinlogEvents.h>
#include <Core/MySQL/MySQLTemporal.h>
#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/isValidUTF8.h>
#include <Core/Types.h>
#include <IO/DoubleConverter.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <cmath>


namespace DB
{

namespace ErrorCodes
{
    extern const int MYSQL_REPLICATION_ERROR;
}

namespace MySQLReplication
{

namespace
{

/// The types of the values in the binary form of JSON.
enum class JSONType : UInt8
{
    SmallObject = 0x00,
    LargeObject = 0x01,
    SmallArray = 0x02,
    LargeArray = 0x03,
    Literal = 0x04,
    Int16 = 0x05,
    UInt16 = 0x06,
    Int32 = 0x07,
    UInt32 = 0x08,
    Int64 = 0x09,
    UInt64 = 0x0A,
    Double = 0x0B,
    String = 0x0C,
    Opaque = 0x0F,
};

constexpr size_t max_depth = 100;

[[noreturn]] void throwInvalid(const char * what)
{
    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "Invalid value of the JSON type of MySQL in the binary form: {}", what);
}

/// Reads from a piece of a document by offsets, with checks of the bounds.
struct Fragment
{
    std::string_view data;

    void check(size_t offset, size_t size) const
    {
        if (offset > data.size() || size > data.size() - offset)
            throwInvalid("an offset is out of bounds");
    }

    [[nodiscard]] UInt64 readUInt(size_t offset, size_t size) const
    {
        check(offset, size);
        UInt64 res = 0;
        for (size_t i = 0; i < size; ++i)
            res |= static_cast<UInt64>(static_cast<UInt8>(data[offset + i])) << (8 * i);
        return res;
    }

    [[nodiscard]] std::string_view readBytes(size_t offset, size_t size) const
    {
        check(offset, size);
        return data.substr(offset, size);
    }

    [[nodiscard]] Fragment sub(size_t offset) const
    {
        check(offset, 0);
        return Fragment{data.substr(offset)};
    }

    /// The length of a string or of an opaque value: seven bits in a byte, the highest bit means that there are more bytes.
    UInt64 readVariableLength(size_t & offset) const
    {
        UInt64 res = 0;
        for (size_t i = 0; i < 5; ++i)
        {
            check(offset, 1);
            const UInt8 byte = static_cast<UInt8>(data[offset]);
            ++offset;
            res |= static_cast<UInt64>(byte & 0x7F) << (7 * i);
            if (!(byte & 0x80))
                return res;
        }
        throwInvalid("a length is too long");
    }
};

void writeQuotedAsMySQL(std::string_view value, WriteBuffer & out)
{
    /// The strings and the keys of a document are in `utf8mb4`: the server does not store other bytes in them.
    if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(value.data()), value.size()))
        throwInvalid("a string is not valid UTF-8");

    out.write('"');
    for (char c : value)
    {
        const UInt8 byte = static_cast<UInt8>(c);
        if (byte > 0x1F && c != '"' && c != '\\')
        {
            out.write(c);
            continue;
        }

        out.write('\\');
        switch (c)
        {
            case '\b': out.write('b'); break;
            case '\t': out.write('t'); break;
            case '\n': out.write('n'); break;
            case '\f': out.write('f'); break;
            case '\r': out.write('r'); break;
            case '"':
            case '\\':
                out.write(c);
                break;
            default:
                out.write("u00", 3);
                out.write(hexDigitLowercase(byte >> 4));
                out.write(hexDigitLowercase(byte & 0xF));
                break;
        }
    }
    out.write('"');
}

void writePadded(UInt64 value, size_t width, WriteBuffer & out)
{
    char digits[20];
    size_t size = 0;
    do
    {
        digits[size] = static_cast<char>('0' + value % 10);
        ++size;
        value /= 10;
    } while (value);

    for (size_t i = size; i < width; ++i)
        out.write('0');
    while (size)
    {
        --size;
        out.write(digits[size]);
    }
}

/// A value of a temporal type inside of JSON: eight bytes of the packed form.
void writeTemporal(ColumnType type, std::string_view data, WriteBuffer & out)
{
    if (data.size() != 8)
        throwInvalid("a temporal value is not of 8 bytes");

    UInt64 packed = 0;
    for (size_t i = 0; i < 8; ++i)
        packed |= static_cast<UInt64>(static_cast<UInt8>(data[i])) << (8 * i);

    /// The packed form is a signed number. Its magnitude is calculated on the bits: the negation of the smallest
    /// signed number, which the bytes of a damaged value can be, overflows.
    const bool negative = (packed >> 63) != 0;
    const UInt64 value = negative ? ~packed + 1 : packed;
    const UInt64 microseconds = value % (1ULL << 24);
    const UInt64 integer_part = value >> 24;

    /// The packed form has more bits than the ranges of the parts need. The servers write only the values
    /// of the ranges: what is out of them is not shown as if it were a value.
    auto check = [](const char * what_is_invalid)
    {
        if (what_is_invalid)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "Invalid value of the JSON type of MySQL in the binary form: a temporal value is not one which a server writes: {}",
                what_is_invalid);
    };

    if (type == ColumnType::Time)
    {
        /// All the bits above the minutes are the hours: the servers write up to 838 of them.
        const UInt64 hour = integer_part >> 12;
        const UInt64 minute = (integer_part >> 6) % (1 << 6);
        const UInt64 second = integer_part % (1 << 6);
        check(findInvalidPartOfTime(hour, minute, second, microseconds));

        out.write('"');
        if (negative)
            out.write('-');
        writePadded(hour, 2, out);
        out.write(':');
        writePadded(minute, 2, out);
        out.write(':');
        writePadded(second, 2, out);
        out.write('.');
        writePadded(microseconds, 6, out);
    }
    else
    {
        const UInt64 year_month_day = integer_part >> 17;
        const UInt64 year_month = year_month_day >> 5;
        const UInt64 time = integer_part % (1 << 17);

        const UInt64 year = year_month / 13;
        const UInt64 month = year_month % 13;
        const UInt64 day = year_month_day % (1 << 5);
        const UInt64 hour = time >> 12;
        const UInt64 minute = (time >> 6) % (1 << 6);
        const UInt64 second = time % (1 << 6);

        if (negative)
            check("a date is negative");
        check(findInvalidPartOfDateTime(year, month, day, hour, minute, second, microseconds));
        /// A date is written in the form of a date with a time, whose time is zero.
        if (type == ColumnType::Date && (time || microseconds))
            check("a date has a time");

        out.write('"');
        writePadded(year, 4, out);
        out.write('-');
        writePadded(month, 2, out);
        out.write('-');
        writePadded(day, 2, out);

        if (type != ColumnType::Date)
        {
            out.write(' ');
            writePadded(hour, 2, out);
            out.write(':');
            writePadded(minute, 2, out);
            out.write(':');
            writePadded(second, 2, out);
            out.write('.');
            writePadded(microseconds, 6, out);
        }
    }
    out.write('"');
}

void writeOpaque(UInt8 type, std::string_view data, WriteBuffer & out)
{
    const auto column_type = static_cast<ColumnType>(type);
    switch (column_type)
    {
        case ColumnType::NewDecimal:
        {
            /// The precision, the scale and the value.
            if (data.size() < 2)
                throwInvalid("a decimal value is too short");
            /// The value takes all the bytes which follow them: no less and no more.
            const UInt32 precision = static_cast<UInt8>(data[0]);
            const UInt32 scale = static_cast<UInt8>(data[1]);
            writeBinaryDecimalAsText(data.substr(2), precision, scale, out);
            return;
        }
        case ColumnType::Date:
        case ColumnType::Time:
        case ColumnType::DateTime:
        case ColumnType::Timestamp:
            writeTemporal(column_type, data, out);
            return;
        default:
            break;
    }

    /// The values of the other types are shown as their bytes.
    out.write('"');
    writeString(fmt::format("base64:type{}:", static_cast<UInt32>(type)), out);
    writeString(base64Encode(String(data)), out);
    out.write('"');
}

void writeValue(JSONType type, Fragment fragment, WriteBuffer & out, size_t depth, bool whole_doubles_with_fraction);

void writeScalar(JSONType type, Fragment fragment, WriteBuffer & out, bool whole_doubles_with_fraction)
{
    switch (type)
    {
        case JSONType::Literal:
        {
            const UInt64 literal = fragment.readUInt(0, 1);
            if (literal == 0)
                writeString("null", out);
            else if (literal == 1)
                writeString("true", out);
            else if (literal == 2)
                writeString("false", out);
            else
                throwInvalid("an unknown literal");
            return;
        }
        case JSONType::Int16:
            writeIntText(static_cast<Int16>(fragment.readUInt(0, 2)), out);
            return;
        case JSONType::UInt16:
            writeIntText(static_cast<UInt16>(fragment.readUInt(0, 2)), out);
            return;
        case JSONType::Int32:
            writeIntText(static_cast<Int32>(fragment.readUInt(0, 4)), out);
            return;
        case JSONType::UInt32:
            writeIntText(static_cast<UInt32>(fragment.readUInt(0, 4)), out);
            return;
        case JSONType::Int64:
            writeIntText(static_cast<Int64>(fragment.readUInt(0, 8)), out);
            return;
        case JSONType::UInt64:
            writeIntText(fragment.readUInt(0, 8), out);
            return;
        case JSONType::Double:
        {
            const UInt64 bits = fragment.readUInt(0, 8);
            Float64 value = 0;
            memcpy(&value, &bits, sizeof(value));

            /// The text of the number tells that it is not an integer, if the server writes it so.
            WriteBufferFromOwnString number;
            writeDoubleAsMySQL(value, number);
            out.write(number.str().data(), number.str().size());
            if (whole_doubles_with_fraction && number.str().find_first_of(".e") == String::npos)
                writeString(".0", out);
            return;
        }
        case JSONType::String:
        {
            size_t offset = 0;
            const UInt64 length = fragment.readVariableLength(offset);
            writeQuotedAsMySQL(fragment.readBytes(offset, length), out);
            return;
        }
        case JSONType::Opaque:
        {
            const UInt8 opaque_type = static_cast<UInt8>(fragment.readUInt(0, 1));
            size_t offset = 1;
            const UInt64 length = fragment.readVariableLength(offset);
            writeOpaque(opaque_type, fragment.readBytes(offset, length), out);
            return;
        }
        default:
            throwInvalid("an unknown type of a value");
    }
}

/// Whether a value of the type is kept in the place of the offset in the list of the values of an object or of an array.
bool isInlined(JSONType type, bool large)
{
    switch (type)
    {
        case JSONType::Literal:
        case JSONType::Int16:
        case JSONType::UInt16:
            return true;
        case JSONType::Int32:
        case JSONType::UInt32:
            return large;
        default:
            return false;
    }
}

void writeContainer(Fragment fragment, bool is_object, bool large, WriteBuffer & out, size_t depth, bool whole_doubles_with_fraction)
{
    if (depth > max_depth)
        throwInvalid("the document is too deep");

    const size_t offset_size = large ? 4 : 2;
    const UInt64 count = fragment.readUInt(0, offset_size);
    const UInt64 size = fragment.readUInt(offset_size, offset_size);

    /// Everything of this container is within its size.
    if (size > fragment.data.size())
        throwInvalid("the size of an object or of an array is out of bounds");
    fragment.data = fragment.data.substr(0, size);

    const size_t key_entry_size = offset_size + 2;
    const size_t value_entry_size = 1 + offset_size;
    const size_t key_entries = 2 * offset_size;

    /// The count is checked before it is used in the arithmetic of the offsets.
    if (count > size / value_entry_size)
        throwInvalid("the number of the elements is out of bounds");

    const size_t value_entries = key_entries + (is_object ? count * key_entry_size : 0);

    /// The layout: the lists of the keys and of the values, the keys one after another, the values.
    /// An offset which points before its place would make a key or a value out of the bytes of the lists
    /// or of the keys, and a document could refer to itself.
    const size_t end_of_entries = value_entries + count * value_entry_size;
    if (end_of_entries > size)
        throwInvalid("the number of the elements is out of bounds");

    size_t end_of_keys = end_of_entries;
    if (is_object)
    {
        for (UInt64 i = 0; i < count; ++i)
        {
            const size_t entry = key_entries + i * key_entry_size;
            const UInt64 key_offset = fragment.readUInt(entry, offset_size);
            const UInt64 key_length = fragment.readUInt(entry + offset_size, 2);
            if (key_offset < end_of_keys)
                throwInvalid("an offset of a key points to the header or to another key");
            fragment.check(key_offset, key_length);
            end_of_keys = key_offset + key_length;
        }
    }

    out.write(is_object ? '{' : '[');
    for (UInt64 i = 0; i < count; ++i)
    {
        if (i)
            writeString(", ", out);

        if (is_object)
        {
            const size_t entry = key_entries + i * key_entry_size;
            const UInt64 key_offset = fragment.readUInt(entry, offset_size);
            const UInt64 key_length = fragment.readUInt(entry + offset_size, 2);
            writeQuotedAsMySQL(fragment.readBytes(key_offset, key_length), out);
            writeString(": ", out);
        }

        const size_t entry = value_entries + i * value_entry_size;
        const auto type = static_cast<JSONType>(fragment.readUInt(entry, 1));
        if (isInlined(type, large))
        {
            writeScalar(type, Fragment{fragment.readBytes(entry + 1, offset_size)}, out, whole_doubles_with_fraction);
        }
        else
        {
            const UInt64 value_offset = fragment.readUInt(entry + 1, offset_size);
            if (value_offset < end_of_keys)
                throwInvalid("an offset of a value points to the header or to the keys");
            writeValue(type, fragment.sub(value_offset), out, depth + 1, whole_doubles_with_fraction);
        }
    }
    out.write(is_object ? '}' : ']');
}

void writeValue(JSONType type, Fragment fragment, WriteBuffer & out, size_t depth, bool whole_doubles_with_fraction)
{
    switch (type)
    {
        case JSONType::SmallObject:
            writeContainer(fragment, true, false, out, depth, whole_doubles_with_fraction);
            return;
        case JSONType::LargeObject:
            writeContainer(fragment, true, true, out, depth, whole_doubles_with_fraction);
            return;
        case JSONType::SmallArray:
            writeContainer(fragment, false, false, out, depth, whole_doubles_with_fraction);
            return;
        case JSONType::LargeArray:
            writeContainer(fragment, false, true, out, depth, whole_doubles_with_fraction);
            return;
        default:
            writeScalar(type, fragment, out, whole_doubles_with_fraction);
            return;
    }
}

}

namespace
{

/// The number of the bytes which a value takes: the document which is given by the binary log is one value,
/// so there is nothing after it. (Inside of an object or of an array there can be bytes which belong to no value:
/// MySQL leaves them when it changes a part of a document in its place.)
size_t getSizeOfValue(JSONType type, const Fragment & fragment)
{
    switch (type)
    {
        case JSONType::SmallObject:
        case JSONType::SmallArray:
            return fragment.readUInt(2, 2);
        case JSONType::LargeObject:
        case JSONType::LargeArray:
            return fragment.readUInt(4, 4);
        case JSONType::Literal:
            return 1;
        case JSONType::Int16:
        case JSONType::UInt16:
            return 2;
        case JSONType::Int32:
        case JSONType::UInt32:
            return 4;
        case JSONType::Int64:
        case JSONType::UInt64:
        case JSONType::Double:
            return 8;
        case JSONType::String:
        {
            size_t offset = 0;
            const UInt64 length = fragment.readVariableLength(offset);
            return offset + length;
        }
        case JSONType::Opaque:
        {
            size_t offset = 1;
            const UInt64 length = fragment.readVariableLength(offset);
            return offset + length;
        }
    }
    throwInvalid("an unknown type of a value");
}

}

void convertBinaryJSONToText(std::string_view data, WriteBuffer & out, bool whole_doubles_with_fraction)
{
    /// An empty value is the `null` of JSON, and it is not a damaged one. MySQL stores an empty string in a `JSON` column
    /// which is not nullable when it is given `NULL` in a mode which is not strict (`INSERT IGNORE`), shows it as `null`,
    /// and writes it to the binary log as a value of zero bytes (the row event of MySQL 8.0 has the length 0 there).
    if (data.empty())
    {
        writeString("null", out);
        return;
    }

    const auto type = static_cast<JSONType>(data[0]);
    const Fragment fragment{data.substr(1)};
    if (getSizeOfValue(type, fragment) != fragment.data.size())
        throwInvalid("the size of the value is not the size of the document");
    writeValue(type, fragment, out, 1, whole_doubles_with_fraction);
}

void writeDoubleAsMySQL(Float64 value, WriteBuffer & out)
{
    /// JSON does not have infinities and NaN, and MySQL does not write them: such bytes are a damaged value.
    if (!std::isfinite(value))
        throwInvalid("a number which is not finite");

    /// The shortest sequence of digits which is read back as the same number.
    char digits[32];
    bool negative = false;
    int length = 0;
    int point = 0;
    double_conversion::DoubleToStringConverter::DoubleToAscii(
        value, double_conversion::DoubleToStringConverter::SHORTEST, 0, digits, sizeof(digits), &negative, &length, &point);

    /// MySQL keeps the sign of the negative zero in the text of a `JSON` value (`-0.0`).
    if (negative)
        out.write('-');

    /// The same choice between the notations as in `my_gcvt` of MySQL with the widest field:
    /// without an exponent while the decimal point is not farther than 15 places from the digits.
    constexpr int max_point_for_fixed = 15;
    const bool fixed = point >= -max_point_for_fixed + 1 && (point <= max_point_for_fixed || length > point);

    if (fixed)
    {
        if (point <= 0)
        {
            writeString("0.", out);
            for (int i = point; i < 0; ++i)
                out.write('0');
            out.write(digits, length);
        }
        else
        {
            out.write(digits, std::min(length, point));
            for (int i = length; i < point; ++i)
                out.write('0');
            if (length > point)
            {
                out.write('.');
                out.write(digits + point, length - point);
            }
        }
    }
    else
    {
        out.write(digits[0]);
        if (length > 1)
        {
            out.write('.');
            out.write(digits + 1, length - 1);
        }
        out.write('e');
        const int exponent = point - 1;
        if (exponent < 0)
            out.write('-');
        writeIntText(static_cast<UInt32>(exponent < 0 ? -exponent : exponent), out);
    }
}

void writeBinaryDecimalAsText(std::string_view data, UInt32 precision, UInt32 scale, WriteBuffer & out)
{
    /// It is a value of the server, not of a column: the precision is the one which the server had for it
    /// (66 for a value of `DECIMAL(65, 30)`, 72 for a number of 65 digits), and a literal can have a longer fraction
    /// than a column can. So the digits are written as they are, without a number of ClickHouse in between.
    if (scale > precision || precision > max_binary_decimal_digits)
        throwInvalid("the parameters of a decimal value are out of range");

    if (data.size() != getBinaryDecimalSize(precision, scale))
        throwInvalid("the size of a decimal value is not the one of its precision and scale");

    String integer_part;
    String fraction;
    const bool negative = readBinaryDecimalGroups(data, precision, scale, max_binary_decimal_digits,
        [&](UInt32 group, size_t digits, bool is_fraction)
        {
            String & part = is_fraction ? fraction : integer_part;
            const size_t offset = part.size();
            part.resize(offset + digits);
            for (size_t i = digits; i > 0; --i)
            {
                part[offset + i - 1] = static_cast<char>('0' + group % 10);
                group /= 10;
            }
        });

    /// As the server shows it: the integer part without the zeros at the beginning, all the digits of the fraction.
    const size_t first_digit = integer_part.find_first_not_of('0');
    const bool is_zero = first_digit == String::npos && fraction.find_first_not_of('0') == String::npos;

    if (negative && !is_zero)
        out.write('-');
    if (first_digit == String::npos)
        out.write('0');
    else
        out.write(integer_part.data() + first_digit, integer_part.size() - first_digit);
    if (!fraction.empty())
    {
        out.write('.');
        out.write(fraction.data(), fraction.size());
    }
}

}

}
