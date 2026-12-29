#include <Common/Kerberos/ASN1.h>

#include <Common/Exception.h>

#include <base/scope_guard.h>

#include <openssl/crypto.h>

#include <array>
#include <functional>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
    extern const int LOGICAL_ERROR;
}

namespace Kerberos::ASN1
{

namespace
{

[[noreturn]] void throwMalformed(std::string_view what, std::string_view reason)
{
    throw Exception(ErrorCodes::KERBEROS_ERROR, "Malformed DER in {}: {}", what, reason);
}

/// Parses the element at the start of `input`. Returns the element; its `encoding` tells how much was consumed.
Element parseElement(std::string_view input, std::string_view what)
{
    const auto * bytes = reinterpret_cast<const UInt8 *>(input.data());
    size_t size = input.size();
    size_t position = 0;

    if (size == 0)
        throwMalformed(what, "unexpected end of data");

    UInt8 identifier = bytes[position];
    ++position;
    Tag tag;
    tag.tag_class = static_cast<TagClass>(identifier & 0xC0);
    tag.constructed = (identifier & 0x20) != 0;
    tag.number = identifier & 0x1F;

    if (tag.number == 0x1F)
    {
        /// High tag number form: base 128, most significant group first, no leading zero groups.
        UInt32 number = 0;
        while (true)
        {
            if (position >= size)
                throwMalformed(what, "truncated tag");
            UInt8 byte = bytes[position];
            ++position;
            if (number == 0 && byte == 0x80)
                throwMalformed(what, "non-minimal tag number");
            number = (number << 7) | (byte & 0x7F);
            if (number > MAX_TAG_NUMBER)
                throwMalformed(what, "tag number too large");
            if ((byte & 0x80) == 0)
                break;
        }
        if (number < 0x1F)
            throwMalformed(what, "non-minimal tag number");
        tag.number = number;
    }

    if (position >= size)
        throwMalformed(what, "truncated length");
    UInt8 first_length_byte = bytes[position];
    ++position;
    size_t length = 0;
    if (first_length_byte < 0x80)
    {
        length = first_length_byte;
    }
    else if (first_length_byte == 0x80)
    {
        throwMalformed(what, "indefinite length");
    }
    else
    {
        size_t length_size = first_length_byte & 0x7F;
        if (length_size > 4)
            throwMalformed(what, "length too large");
        if (length_size > size - position)
            throwMalformed(what, "truncated length");
        if (bytes[position] == 0)
            throwMalformed(what, "non-minimal length");
        for (size_t i = 0; i < length_size; ++i)
        {
            length = (length << 8) | bytes[position];
            ++position;
        }
        if (length < 0x80)
            throwMalformed(what, "non-minimal length");
    }

    if (length > size - position)
        throwMalformed(what, "length exceeds the data");

    Element element;
    element.tag = tag;
    element.contents = input.substr(position, length);
    element.encoding = input.substr(0, position + length);
    return element;
}

String tagToString(Tag tag)
{
    std::string_view class_name;
    switch (tag.tag_class)
    {
        case TagClass::Universal: class_name = "UNIVERSAL"; break;
        case TagClass::Application: class_name = "APPLICATION"; break;
        case TagClass::Context: class_name = "CONTEXT"; break;
        case TagClass::Private: class_name = "PRIVATE"; break;
    }
    return fmt::format("[{} {}{}]", class_name, tag.number, tag.constructed ? " constructed" : "");
}

/// Checks the contents of an INTEGER or ENUMERATED and decodes it.
Int64 decodeInteger(std::string_view contents, std::string_view what)
{
    const auto * bytes = reinterpret_cast<const UInt8 *>(contents.data());
    size_t size = contents.size();
    if (size == 0)
        throwMalformed(what, "empty integer");
    if (size > 1 && ((bytes[0] == 0x00 && (bytes[1] & 0x80) == 0) || (bytes[0] == 0xFF && (bytes[1] & 0x80) != 0)))
        throwMalformed(what, "non-minimal integer");
    if (size > 8)
        throwMalformed(what, "integer out of range");

    UInt64 value = (bytes[0] & 0x80) ? ~UInt64(0) : 0;
    for (size_t i = 0; i < size; ++i)
        value = (value << 8) | bytes[i];
    return static_cast<Int64>(value);
}

/// Checks the contents of an OBJECT IDENTIFIER. Calls `on_arc` for each subidentifier.
template <typename OnArc>
void decodeObjectIdentifier(std::string_view encoded, std::string_view what, OnArc && on_arc)
{
    if (encoded.empty())
        throwMalformed(what, "empty object identifier");
    if (static_cast<UInt8>(encoded.back()) & 0x80)
        throwMalformed(what, "truncated object identifier");

    UInt64 arc = 0;
    bool at_start = true;
    for (char c : encoded)
    {
        auto byte = static_cast<UInt8>(c);
        if (at_start && byte == 0x80)
            throwMalformed(what, "non-minimal object identifier");
        if (arc > (std::numeric_limits<UInt64>::max() >> 7))
            throwMalformed(what, "object identifier arc too large");
        arc = (arc << 7) | (byte & 0x7F);
        at_start = (byte & 0x80) == 0;
        if (at_start)
        {
            on_arc(arc);
            arc = 0;
        }
    }
}

/// Days since 1970-01-01 of a date of the proleptic Gregorian calendar.
Int64 daysFromCivil(Int64 year, Int64 month, Int64 day)
{
    year -= month <= 2;
    const Int64 era = (year >= 0 ? year : year - 399) / 400;
    const Int64 year_of_era = year - era * 400;
    const Int64 day_of_year = (153 * (month + (month > 2 ? -3 : 9)) + 2) / 5 + day - 1;
    const Int64 day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    return era * 146097 + day_of_era - 719468;
}

struct CivilDate
{
    Int64 year;
    Int64 month;
    Int64 day;
};

CivilDate civilFromDays(Int64 days)
{
    days += 719468;
    const Int64 era = (days >= 0 ? days : days - 146096) / 146097;
    const Int64 day_of_era = days - era * 146097;
    const Int64 year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
    const Int64 day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    const Int64 shifted_month = (5 * day_of_year + 2) / 153;
    const Int64 day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    const Int64 month = shifted_month < 10 ? shifted_month + 3 : shifted_month - 9;
    return {year_of_era + era * 400 + (month <= 2), month, day};
}

bool isLeapYear(Int64 year)
{
    return (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
}

constexpr Int64 SECONDS_PER_DAY = 86400;
/// 0000-01-01T00:00:00Z and 9999-12-31T23:59:59Z.
constexpr Int64 MIN_GENERALIZED_TIME = -62167219200;
constexpr Int64 MAX_GENERALIZED_TIME = 253402300799;

}

String objectIdentifierToString(std::string_view encoded)
{
    /// The OIDs in use have at most a few dozen bytes; a long one from a peer is not copied into messages and logs.
    constexpr size_t max_formatted_size = 64;
    if (encoded.size() > max_formatted_size)
        return fmt::format("(an object identifier of {} bytes)", encoded.size());

    String result;
    bool first = true;
    decodeObjectIdentifier(encoded, "OBJECT IDENTIFIER", [&](UInt64 arc)
    {
        if (first)
        {
            /// The first subidentifier holds the first two arcs.
            UInt64 top = arc < 40 ? 0 : (arc < 80 ? 1 : 2);
            result = fmt::format("{}.{}", top, arc - top * 40);
            first = false;
        }
        else
        {
            result += fmt::format(".{}", arc);
        }
    });
    return result;
}

Int64 parseGeneralizedTime(std::string_view text, std::string_view what)
{
    if (text.size() != 15 || text[14] != 'Z')
        throwMalformed(what, "time is not in the form YYYYMMDDHHMMSSZ");
    std::array<Int64, 14> digits{};
    for (size_t i = 0; i < 14; ++i)
    {
        if (text[i] < '0' || text[i] > '9')
            throwMalformed(what, "time is not in the form YYYYMMDDHHMMSSZ");
        digits[i] = text[i] - '0';
    }
    Int64 year = digits[0] * 1000 + digits[1] * 100 + digits[2] * 10 + digits[3];
    Int64 month = digits[4] * 10 + digits[5];
    Int64 day = digits[6] * 10 + digits[7];
    Int64 hour = digits[8] * 10 + digits[9];
    Int64 minute = digits[10] * 10 + digits[11];
    Int64 second = digits[12] * 10 + digits[13];

    static constexpr std::array<Int64, 12> days_in_month{31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    if (month < 1 || month > 12)
        throwMalformed(what, "invalid month");
    Int64 month_days = days_in_month[month - 1] + ((month == 2 && isLeapYear(year)) ? 1 : 0);
    if (day < 1 || day > month_days || hour > 23 || minute > 59 || second > 59)
        throwMalformed(what, "invalid time");

    return daysFromCivil(year, month, day) * SECONDS_PER_DAY + hour * 3600 + minute * 60 + second;
}

String formatGeneralizedTime(Int64 seconds)
{
    if (seconds < MIN_GENERALIZED_TIME || seconds > MAX_GENERALIZED_TIME)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Time {} cannot be encoded as a KerberosTime", seconds);
    Int64 days = seconds / SECONDS_PER_DAY;
    Int64 second_of_day = seconds % SECONDS_PER_DAY;
    if (second_of_day < 0)
    {
        second_of_day += SECONDS_PER_DAY;
        --days;
    }
    CivilDate date = civilFromDays(days);
    return fmt::format("{:04}{:02}{:02}{:02}{:02}{:02}Z",
        date.year, date.month, date.day, second_of_day / 3600, second_of_day / 60 % 60, second_of_day % 60);
}

std::optional<Tag> Reader::peekTag(std::string_view what) const
{
    if (input.empty())
        return std::nullopt;
    return parseElement(input, what).tag;
}

bool Reader::nextIs(TagClass tag_class, UInt32 number, std::string_view what) const
{
    auto tag = peekTag(what);
    return tag && tag->tag_class == tag_class && tag->number == number;
}

Element Reader::readElement(std::string_view what)
{
    Element element = parseElement(input, what);
    input.remove_prefix(element.encoding.size());
    return element;
}

Element Reader::readElement(Tag expected, std::string_view what)
{
    Element element = parseElement(input, what);
    if (element.tag != expected)
        throwMalformed(what, fmt::format("expected tag {}, got {}", tagToString(expected), tagToString(element.tag)));
    input.remove_prefix(element.encoding.size());
    return element;
}

Reader Reader::enter(const Element & element, std::string_view what) const
{
    if (!element.tag.constructed)
        throwMalformed(what, "expected a constructed element");
    if (nesting_depth >= MAX_NESTING_DEPTH)
        throwMalformed(what, "nesting too deep");
    return Reader(element.contents, nesting_depth + 1);
}

Reader Reader::readConstructed(TagClass tag_class, UInt32 number, std::string_view what)
{
    Element element = readElement(Tag{tag_class, true, number}, what);
    return enter(element, what);
}

std::string_view Reader::readPrimitive(UInt32 number, std::string_view what)
{
    return readElement(Tag{TagClass::Universal, false, number}, what).contents;
}

Int64 Reader::readInteger(std::string_view what)
{
    return decodeInteger(readPrimitive(UniversalTag::INTEGER, what), what);
}

Int32 Reader::readInt32(std::string_view what)
{
    Int64 value = readInteger(what);
    if (value < std::numeric_limits<Int32>::min() || value > std::numeric_limits<Int32>::max())
        throwMalformed(what, fmt::format("integer {} out of range of Int32", value));
    return static_cast<Int32>(value);
}

UInt32 Reader::readUInt32(std::string_view what)
{
    Int64 value = readInteger(what);
    if (value < 0 || value > std::numeric_limits<UInt32>::max())
        throwMalformed(what, fmt::format("integer {} out of range of UInt32", value));
    return static_cast<UInt32>(value);
}

UInt32 Reader::readUInt32AllowingNegative(std::string_view what)
{
    Int64 value = readInteger(what);
    if (value < std::numeric_limits<Int32>::min() || value > std::numeric_limits<UInt32>::max())
        throwMalformed(what, fmt::format("integer {} out of range of UInt32", value));
    return static_cast<UInt32>(static_cast<UInt64>(value));
}

Int64 Reader::readEnumerated(std::string_view what)
{
    return decodeInteger(readPrimitive(UniversalTag::ENUMERATED, what), what);
}

UInt32 Reader::readFlags(std::string_view what)
{
    std::string_view contents = readPrimitive(UniversalTag::BIT_STRING, what);
    if (contents.empty())
        throwMalformed(what, "empty bit string");
    auto unused_bits = static_cast<UInt8>(contents[0]);
    if (unused_bits > 7)
        throwMalformed(what, "invalid number of unused bits");
    if (contents.size() == 1 && unused_bits != 0)
        throwMalformed(what, "unused bits in an empty bit string");
    if (contents.size() > 1 && (static_cast<UInt8>(contents.back()) & ((1U << unused_bits) - 1)) != 0)
        throwMalformed(what, "unused bits are not zero");

    UInt32 flags = 0;
    for (size_t i = 0; i < 4; ++i)
    {
        flags <<= 8;
        if (i + 1 < contents.size())
            flags |= static_cast<UInt8>(contents[i + 1]);
    }
    return flags;
}

String Reader::readOctetString(std::string_view what)
{
    return String(readPrimitive(UniversalTag::OCTET_STRING, what));
}

String Reader::readGeneralString(std::string_view what)
{
    std::string_view contents = readPrimitive(UniversalTag::GENERAL_STRING, what);
    if (contents.contains('\0'))
        throwMalformed(what, "NUL byte in a string");
    return String(contents);
}

Int64 Reader::readGeneralizedTime(std::string_view what)
{
    return parseGeneralizedTime(readPrimitive(UniversalTag::GENERALIZED_TIME, what), what);
}

std::string_view Reader::readObjectIdentifier(std::string_view what)
{
    std::string_view contents = readPrimitive(UniversalTag::OBJECT_IDENTIFIER, what);
    decodeObjectIdentifier(contents, what, [](UInt64) {});
    return contents;
}

std::string_view Reader::readRemaining()
{
    std::string_view result = input;
    input = {};
    return result;
}

void Reader::expectEnd(std::string_view what) const
{
    if (!input.empty())
        throwMalformed(what, fmt::format("{} unexpected trailing bytes", input.size()));
}

std::optional<Reader> FieldReader::optionalField(UInt32 number)
{
    if (static_cast<Int64>(number) <= last_number)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Fields of {} are asked for out of order", what);
    last_number = number;

    auto tag = contents.peekTag(what);
    if (!tag)
        return std::nullopt;
    if (tag->tag_class != TagClass::Context)
        throwMalformed(what, fmt::format("unexpected element {}", tagToString(*tag)));
    if (tag->number < number)
        throwMalformed(what, fmt::format("field [{}] is out of order or repeated", tag->number));
    if (tag->number > number)
        return std::nullopt;

    Element element = contents.readElement(what);
    return contents.enter(element, what);
}

Reader FieldReader::requiredField(UInt32 number)
{
    std::optional<Reader> field = optionalField(number);
    if (!field)
        throwMalformed(what, fmt::format("missing field [{}]", number));
    return *field;
}

void FieldReader::finish()
{
    while (!contents.empty())
    {
        Element element = contents.readElement(what);
        if (element.tag.tag_class != TagClass::Context || !element.tag.constructed)
            throwMalformed(what, fmt::format("unexpected element {}", tagToString(element.tag)));
        if (static_cast<Int64>(element.tag.number) <= last_number)
            throwMalformed(what, fmt::format("field [{}] is out of order or repeated", element.tag.number));
        last_number = element.tag.number;
    }
}

void Writer::writeTagAndLength(Tag tag, size_t length)
{
    auto identifier = static_cast<UInt8>(static_cast<UInt8>(tag.tag_class) | (tag.constructed ? 0x20 : 0x00));
    if (tag.number < 0x1F)
    {
        output.push_back(static_cast<char>(identifier | tag.number));
    }
    else
    {
        if (tag.number > MAX_TAG_NUMBER)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Tag number {} is too large", tag.number);
        output.push_back(static_cast<char>(identifier | 0x1F));
        int shift = 28;
        while (shift > 0 && (tag.number >> shift) == 0)
            shift -= 7;
        for (; shift > 0; shift -= 7)
            output.push_back(static_cast<char>(0x80 | ((tag.number >> shift) & 0x7F)));
        output.push_back(static_cast<char>(tag.number & 0x7F));
    }

    if (length < 0x80)
    {
        output.push_back(static_cast<char>(length));
    }
    else
    {
        if (length > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::KERBEROS_ERROR, "DER element of {} bytes is too large", length);
        size_t length_size = 0;
        for (size_t rest = length; rest != 0; rest >>= 8)
            ++length_size;
        output.push_back(static_cast<char>(0x80 | length_size));
        for (size_t i = length_size; i > 0; --i)
            output.push_back(static_cast<char>((length >> (8 * (i - 1))) & 0xFF));
    }
}

void Writer::writeElement(Tag tag, std::string_view contents)
{
    /// Writing the header can reallocate `output`, so contents that point into it are copied first.
    const char * begin = output.data();
    const std::less<> less;
    if (!contents.empty() && !less(contents.data(), begin) && less(contents.data(), begin + output.size()))
    {
        String copy(contents);
        SCOPE_EXIT(OPENSSL_cleanse(copy.data(), copy.size()));
        writeTagAndLength(tag, copy.size());
        output.append(copy);
        return;
    }
    writeTagAndLength(tag, contents.size());
    output.append(contents);
}

void Writer::appendConstructed(Tag tag, Writer & inner)
{
    /// Also on an exception, because the contents may hold keys.
    SCOPE_EXIT(
    {
        OPENSSL_cleanse(inner.output.data(), inner.output.size());
        inner.output.clear();
    });
    writeElement(tag, inner.output);
}

void Writer::writeIntegerWithTag(UInt32 number, Int64 value)
{
    std::array<char, 8> bytes{};
    auto bits = static_cast<UInt64>(value);
    for (size_t i = 0; i < 8; ++i)
        bytes[i] = static_cast<char>((bits >> (8 * (7 - i))) & 0xFF);
    size_t start = 0;
    while (start < 7)
    {
        auto current = static_cast<UInt8>(bytes[start]);
        auto next = static_cast<UInt8>(bytes[start + 1]);
        if ((current == 0x00 && (next & 0x80) == 0) || (current == 0xFF && (next & 0x80) != 0))
            ++start;
        else
            break;
    }
    writeElement(Tag{TagClass::Universal, false, number}, std::string_view(bytes.data() + start, 8 - start));
}

void Writer::writeInteger(Int64 value)
{
    writeIntegerWithTag(UniversalTag::INTEGER, value);
}

void Writer::writeEnumerated(Int64 value)
{
    writeIntegerWithTag(UniversalTag::ENUMERATED, value);
}

void Writer::writeFlags(UInt32 flags)
{
    std::array<char, 5> contents{0, static_cast<char>(flags >> 24), static_cast<char>((flags >> 16) & 0xFF),
        static_cast<char>((flags >> 8) & 0xFF), static_cast<char>(flags & 0xFF)};
    writeElement(Tag{TagClass::Universal, false, UniversalTag::BIT_STRING}, std::string_view(contents.data(), contents.size()));
}

void Writer::writeOctetString(std::string_view value)
{
    writeElement(Tag{TagClass::Universal, false, UniversalTag::OCTET_STRING}, value);
}

void Writer::writeGeneralString(std::string_view value)
{
    if (value.contains('\0'))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot encode a Kerberos string with a NUL byte");
    writeElement(Tag{TagClass::Universal, false, UniversalTag::GENERAL_STRING}, value);
}

void Writer::writeGeneralizedTime(Int64 seconds)
{
    writeElement(Tag{TagClass::Universal, false, UniversalTag::GENERALIZED_TIME}, formatGeneralizedTime(seconds));
}

void Writer::writeObjectIdentifier(std::string_view encoded)
{
    decodeObjectIdentifier(encoded, "OBJECT IDENTIFIER to write", [](UInt64) {});
    writeElement(Tag{TagClass::Universal, false, UniversalTag::OBJECT_IDENTIFIER}, encoded);
}

void Writer::writeEncoded(std::string_view element)
{
    Element parsed = parseElement(element, "encoded element to write");
    if (parsed.encoding.size() != element.size())
        throwMalformed("encoded element to write", "trailing bytes after the element");
    output.append(element);
}

}

}
