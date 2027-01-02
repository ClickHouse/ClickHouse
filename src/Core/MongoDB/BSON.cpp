#include <Core/MongoDB/BSON.h>

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <Common/thread_local_rng.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/unaligned.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <cmath>
#include <cstring>
#include <limits>
#include <random>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
}

}

namespace DB::BSON
{

namespace
{

constexpr char empty_document[] = "\x05\x00\x00\x00\x00";

/// The length prefix and the terminator.
constexpr size_t min_document_size = 5;

constexpr Int32 decimal128_exponent_max = 6111;
constexpr Int32 decimal128_exponent_min = -6176;
constexpr Int32 decimal128_exponent_bias = 6176;
constexpr size_t decimal128_max_digits = 34;

/// Reads a number at the offset. The caller has checked that the bytes are there.
template <typename T>
T load(std::string_view data, size_t offset = 0)
{
    return unalignedLoadLittleEndian<T>(static_cast<const void *>(data.data() + offset));
}

void checkDocument(std::string_view data)
{
    if (data.size() < min_document_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the size is {} bytes, less than the minimum of 5 bytes", data.size());

    const Int32 declared_size = load<Int32>(data);
    if (declared_size < 0 || static_cast<size_t>(declared_size) != data.size())
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Malformed BSON document: the declared size is {} bytes, the actual size is {} bytes",
            declared_size, data.size());

    if (data.back() != BSON_DOCUMENT_END)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: no terminating zero byte");
}

/// The name of an element for the text of an exception.
/// The names are sent by the other side, so they can be of any length.
String nameForMessage(std::string_view name)
{
    static constexpr size_t max_size = 64;
    if (name.size() <= max_size)
        return String(name);
    return fmt::format("{}... ({} bytes in total)", name.substr(0, max_size), name.size());
}

/// The size of a string value: the length prefix, the characters and the terminator.
/// `data` is what is left of the document from the beginning of the value.
size_t stringValueSize(std::string_view data, std::string_view name)
{
    if (data.size() < 4)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the value of the element '{}' is truncated", nameForMessage(name));

    const Int32 length = load<Int32>(data);
    if (length < 1 || static_cast<size_t>(length) > data.size() - 4)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the string '{}' has invalid length {}", nameForMessage(name), length);

    if (data[4 + length - 1] != 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the string '{}' is not terminated with a zero byte", nameForMessage(name));

    return 4 + static_cast<size_t>(length);
}

/// The size of a zero-terminated string with the terminator.
size_t cstringSize(std::string_view data, std::string_view name)
{
    const size_t terminator = data.find('\0');
    if (terminator == std::string_view::npos)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the value of the element '{}' is truncated", nameForMessage(name));
    return terminator + 1;
}

/// The size of the value of an element. `data` is what is left of the document from the beginning of the value.
size_t valueSize(UInt8 type, std::string_view data, std::string_view name)
{
    const size_t available = data.size();
    auto fixed = [&](size_t size)
    {
        if (available < size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the value of the element '{}' is truncated", nameForMessage(name));
        return size;
    };

    switch (type)
    {
        case static_cast<UInt8>(BSONType::DOUBLE):
        case static_cast<UInt8>(BSONType::DATETIME):
        case static_cast<UInt8>(BSONType::TIMESTAMP):
        case static_cast<UInt8>(BSONType::INT64):
            return fixed(8);
        case static_cast<UInt8>(BSONType::INT32):
            return fixed(4);
        case static_cast<UInt8>(BSONType::BOOL):
            return fixed(1);
        case static_cast<UInt8>(BSONType::OBJECT_ID):
            return fixed(BSON_OBJECT_ID_SIZE);
        case static_cast<UInt8>(BSONType::DECIMAL128):
            return fixed(16);
        case static_cast<UInt8>(BSONType::NULL_VALUE):
        case static_cast<UInt8>(BSONType::UNDEFINED):
        case static_cast<UInt8>(BSONType::MIN_KEY):
        case static_cast<UInt8>(BSONType::MAX_KEY):
            return 0;
        case static_cast<UInt8>(BSONType::STRING):
        case static_cast<UInt8>(BSONType::JAVA_SCRIPT_CODE):
        case static_cast<UInt8>(BSONType::SYMBOL):
            return stringValueSize(data, name);
        case static_cast<UInt8>(BSONType::DOCUMENT):
        case static_cast<UInt8>(BSONType::ARRAY):
        {
            fixed(4);
            const Int32 size = load<Int32>(data);
            if (size < static_cast<Int32>(min_document_size) || static_cast<size_t>(size) > available)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the embedded document '{}' has invalid size {}", nameForMessage(name), size);
            if (data[size - 1] != BSON_DOCUMENT_END)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the embedded document '{}' has no terminating zero byte", nameForMessage(name));
            return static_cast<size_t>(size);
        }
        case static_cast<UInt8>(BSONType::BINARY):
        {
            fixed(5);
            const Int32 size = load<Int32>(data);
            if (size < 0 || static_cast<size_t>(size) > available - 5)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the binary '{}' has invalid size {}", nameForMessage(name), size);
            /// The obsolete subtype repeats the size inside the data.
            if (static_cast<UInt8>(data[4]) == static_cast<UInt8>(BSONBinarySubtype::BINARY_OLD)
                && (size < 4 || load<Int32>(data, 5) != size - 4))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the binary '{}' of the old subtype has invalid inner size", nameForMessage(name));
            return 5 + static_cast<size_t>(size);
        }
        case static_cast<UInt8>(BSONType::REGEXP):
        {
            const size_t pattern_size = cstringSize(data, name);
            const size_t options_size = cstringSize(data.substr(pattern_size), name);
            return pattern_size + options_size;
        }
        case static_cast<UInt8>(BSONType::DB_POINTER):
        {
            const size_t collection_size = stringValueSize(data, name);
            if (available - collection_size < BSON_DB_POINTER_SIZE)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the value of the element '{}' is truncated", nameForMessage(name));
            return collection_size + BSON_DB_POINTER_SIZE;
        }
        case static_cast<UInt8>(BSONType::JAVA_SCRIPT_CODE_W_SCOPE):
        {
            fixed(4);
            const Int32 size = load<Int32>(data);
            /// The total size, an empty string and an empty document.
            if (size < 4 + 5 + 5 || static_cast<size_t>(size) > available)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the code with scope '{}' has invalid size {}", nameForMessage(name), size);
            return static_cast<size_t>(size);
        }
        default:
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the element '{}' has unknown type 0x{}", nameForMessage(name), getHexUIntUppercase(type));
    }
}

const FormatSettings & jsonFormatSettings()
{
    static const FormatSettings settings = []
    {
        FormatSettings res;
        res.json.escape_forward_slashes = false;
        return res;
    }();
    return settings;
}

void writeJSONKey(std::string_view key, WriteBuffer & out)
{
    writeJSONString(key, out, jsonFormatSettings());
    writeCString(" : ", out);
}

void writeJSONDouble(Float64 value, WriteBuffer & out)
{
    WriteBufferFromOwnString buf;
    writeFloatText(value, buf);
    const String & text = buf.str();
    writeString(text, out);

    /// Keep a fractional part, so that the number is told apart from an integer.
    if (std::all_of(text.begin(), text.end(), [](char c) { return isNumericASCII(c) || c == '-'; }))
        writeCString(".0", out);
}

}


ObjectId ObjectId::generate()
{
    struct ProcessState
    {
        std::array<UInt8, 5> random{};
        std::atomic<UInt32> counter;

        ProcessState()
        {
            const UInt64 value = thread_local_rng();
            memcpy(random.data(), &value, random.size());
            counter = static_cast<UInt32>(thread_local_rng());
        }
    };
    static ProcessState state;

    ObjectId res;
    const UInt32 timestamp = static_cast<UInt32>(time(nullptr));
    const UInt32 counter = state.counter.fetch_add(1, std::memory_order_relaxed);

    res.bytes[0] = static_cast<UInt8>(timestamp >> 24);
    res.bytes[1] = static_cast<UInt8>(timestamp >> 16);
    res.bytes[2] = static_cast<UInt8>(timestamp >> 8);
    res.bytes[3] = static_cast<UInt8>(timestamp);
    memcpy(&res.bytes[4], state.random.data(), state.random.size());
    res.bytes[9] = static_cast<UInt8>(counter >> 16);
    res.bytes[10] = static_cast<UInt8>(counter >> 8);
    res.bytes[11] = static_cast<UInt8>(counter);
    return res;
}

bool ObjectId::tryParse(std::string_view hex, ObjectId & result)
{
    if (hex.size() != 2 * BSON_OBJECT_ID_SIZE)
        return false;

    for (char c : hex)
        if (!isHexDigit(c))
            return false;

    for (size_t i = 0; i < BSON_OBJECT_ID_SIZE; ++i)
        result.bytes[i] = unhex2(hex.data() + 2 * i);
    return true;
}

ObjectId ObjectId::parse(std::string_view hex)
{
    ObjectId res;
    if (!tryParse(hex, res))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse '{}' as MongoDB ObjectId: expected 24 hexadecimal digits", hex);
    return res;
}

String ObjectId::toString() const
{
    String res(2 * BSON_OBJECT_ID_SIZE, '\0');
    for (size_t i = 0; i < BSON_OBJECT_ID_SIZE; ++i)
        writeHexByteLowercase(bytes[i], res.data() + 2 * i);
    return res;
}

UInt32 ObjectId::getTimestamp() const
{
    return (static_cast<UInt32>(bytes[0]) << 24) | (static_cast<UInt32>(bytes[1]) << 16) | (static_cast<UInt32>(bytes[2]) << 8) | bytes[3];
}


String Decimal128::toString() const
{
    String res;
    if (static_cast<Int64>(high) < 0)
        res += '-';

    const UInt32 combination = static_cast<UInt32>((high >> 58) & 0x1f);
    Int32 biased_exponent = 0;
    UInt64 significand_high = 0;

    if ((combination >> 3) == 3)
    {
        if (combination == 30)
            return res + "Infinity";
        if (combination == 31)
            return "NaN";

        /// The form with the implicit leading bits `100` of the significand.
        /// Such a significand is larger than 34 digits, so the value is not canonical.
        biased_exponent = static_cast<Int32>((high >> 47) & 0x3fff);
        significand_high = (high & ((1ULL << 46) - 1)) | ((0x8 + ((high >> 46) & 0x1)) << 46);
    }
    else
    {
        biased_exponent = static_cast<Int32>((high >> 49) & 0x3fff);
        significand_high = high & ((1ULL << 49) - 1);
    }

    const Int32 exponent = biased_exponent - decimal128_exponent_bias;

    /// IEEE 754 interprets a non-canonical significand, one that has more than 34 digits, as zero.
    /// 10^34 - 1 is 0x1ED09BEAD87C0'378D8E63FFFFFFFF.
    static constexpr unsigned __int128 max_significand = (static_cast<unsigned __int128>(0x1ED09BEAD87C0ULL) << 64) | 0x378D8E63FFFFFFFFULL;
    unsigned __int128 significand = (static_cast<unsigned __int128>(significand_high) << 64) | low;
    if (significand > max_significand)
        significand = 0;

    char digits[40];
    size_t num_digits = 0;
    if (significand == 0)
    {
        digits[num_digits] = '0';
        ++num_digits;
    }
    else
    {
        while (significand != 0)
        {
            digits[num_digits] = static_cast<char>('0' + static_cast<UInt8>(significand % 10));
            ++num_digits;
            significand /= 10;
        }
        std::reverse(digits, digits + num_digits);
    }

    const Int32 scientific_exponent = static_cast<Int32>(num_digits) - 1 + exponent;

    /// A positive exponent means trailing zeros, which cannot be written out without changing the precision.
    if (scientific_exponent < -6 || exponent > 0)
    {
        res += digits[0];
        if (num_digits > 1)
        {
            res += '.';
            res.append(digits + 1, num_digits - 1);
        }
        res += 'E';
        res += scientific_exponent < 0 ? '-' : '+';
        res += std::to_string(std::abs(scientific_exponent));
    }
    else if (exponent == 0)
    {
        res.append(digits, num_digits);
    }
    else
    {
        const Int32 radix_position = static_cast<Int32>(num_digits) + exponent;
        if (radix_position > 0)
            res.append(digits, radix_position);
        else
            res += '0';

        res += '.';
        for (Int32 i = radix_position; i < 0; ++i)
            res += '0';
        const size_t fraction_begin = radix_position > 0 ? radix_position : 0;
        res.append(digits + fraction_begin, num_digits - fraction_begin);
    }

    return res;
}

namespace
{

/// The decimal of `text`, or nothing with the reason in `error`.
std::optional<Decimal128> parseDecimal128(std::string_view text, std::string_view & error)
{
    auto fail = [&](std::string_view reason) -> std::optional<Decimal128>
    {
        error = reason;
        return std::nullopt;
    };

    Decimal128 res;
    std::string_view rest = text;

    bool is_negative = false;
    if (!rest.empty() && (rest.front() == '+' || rest.front() == '-'))
    {
        is_negative = rest.front() == '-';
        rest.remove_prefix(1);
    }

    if (rest.empty())
        return fail("no digits");

    if (!isNumericASCII(rest.front()) && rest.front() != '.')
    {
        if (equalsCaseInsensitive(rest, "inf") || equalsCaseInsensitive(rest, "infinity"))
            res.high = 0x7800000000000000ULL | (is_negative ? 0x8000000000000000ULL : 0);
        else if (equalsCaseInsensitive(rest, "nan"))
            res.high = 0x7c00000000000000ULL;
        else
            return fail("not a number");
        return res;
    }

    /// The significant digits, without leading zeros.
    String digits;
    bool saw_radix = false;
    bool saw_digit = false;
    Int64 fraction_digits = 0;

    size_t pos = 0;
    for (; pos < rest.size(); ++pos)
    {
        const char c = rest[pos];
        if (c == '.')
        {
            if (saw_radix)
                return fail("more than one decimal point");
            saw_radix = true;
            continue;
        }
        if (!isNumericASCII(c))
            break;

        saw_digit = true;
        if (saw_radix)
            ++fraction_digits;
        if (c != '0' || !digits.empty())
            digits += c;
    }

    if (!saw_digit)
        return fail("no digits");

    Int64 exponent = 0;
    if (pos < rest.size() && (rest[pos] == 'e' || rest[pos] == 'E'))
    {
        ++pos;
        const char * begin = rest.data() + pos;
        const char * end = rest.data() + rest.size();
        /// `std::from_chars` does not accept the plus sign.
        if (begin != end && *begin == '+')
        {
            ++begin;
            if (begin != end && *begin == '-')
                return fail("invalid exponent");
        }
        Int32 parsed_exponent = 0;
        const auto [ptr, ec] = std::from_chars(begin, end, parsed_exponent);
        if (ec != std::errc() || ptr == begin)
            return fail("invalid exponent");
        exponent = parsed_exponent;
        pos = ptr - rest.data();
    }

    if (pos != rest.size())
        return fail("unexpected characters after the number");

    exponent -= fraction_digits;

    /// More digits than fit are allowed only if the extra ones are zeros.
    while (digits.size() > decimal128_max_digits)
    {
        if (digits.back() != '0')
            return fail("more than 34 significant digits");
        digits.pop_back();
        ++exponent;
    }

    if (digits.empty())
    {
        /// Zero keeps its exponent as far as the format allows.
        exponent = std::clamp<Int64>(exponent, decimal128_exponent_min, decimal128_exponent_max);
    }
    else
    {
        /// Bring the exponent into the range by moving zeros between the exponent and the significand.
        while (exponent > decimal128_exponent_max)
        {
            if (digits.size() >= decimal128_max_digits)
                return fail("the exponent is too large");
            digits += '0';
            --exponent;
        }
        while (exponent < decimal128_exponent_min)
        {
            if (digits.back() != '0' || digits.size() == 1)
                return fail("the exponent is too small");
            digits.pop_back();
            ++exponent;
        }
    }

    unsigned __int128 significand = 0;
    for (char c : digits)
        significand = significand * 10 + static_cast<UInt8>(c - '0');

    const UInt64 biased_exponent = static_cast<UInt64>(exponent + decimal128_exponent_bias);
    res.low = static_cast<UInt64>(significand);
    /// At most 34 digits take 113 bits, so the form with the implicit leading bits is never needed.
    res.high = (biased_exponent << 49) | static_cast<UInt64>(significand >> 64);
    if (is_negative)
        res.high |= 0x8000000000000000ULL;
    return res;
}

}

Decimal128 Decimal128::parse(std::string_view text)
{
    std::string_view error;
    if (auto res = parseDecimal128(text, error))
        return *res;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse '{}' as Decimal128: {}", text, error);
}

std::optional<Decimal128> Decimal128::tryParse(std::string_view text)
{
    std::string_view error;
    return parseDecimal128(text, error);
}


void Element::checkType(BSONType expected) const
{
    if (element_type != expected)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "BSON element '{}' has type {}, expected {}",
            nameForMessage(element_name), getBSONTypeName(element_type), getBSONTypeName(expected));
}

Float64 Element::getDouble() const
{
    checkType(BSONType::DOUBLE);
    return load<Float64>(value);
}

std::string_view Element::getString() const
{
    checkType(BSONType::STRING);
    return value.substr(4, value.size() - 5);
}

DocumentView Element::getDocument() const
{
    checkType(BSONType::DOCUMENT);
    return DocumentView(value, DocumentView::Unchecked{});
}

DocumentView Element::getArray() const
{
    checkType(BSONType::ARRAY);
    return DocumentView(value, DocumentView::Unchecked{});
}

Binary Element::getBinary() const
{
    checkType(BSONType::BINARY);
    Binary res;
    res.subtype = static_cast<UInt8>(value[4]);
    res.data = value.substr(5);
    /// Skip the repeated size of the obsolete subtype.
    if (res.subtype == static_cast<UInt8>(BSONBinarySubtype::BINARY_OLD))
        res.data.remove_prefix(4);
    return res;
}

ObjectId Element::getObjectId() const
{
    checkType(BSONType::OBJECT_ID);
    ObjectId res;
    memcpy(res.bytes.data(), value.data(), BSON_OBJECT_ID_SIZE);
    return res;
}

bool Element::getBool() const
{
    checkType(BSONType::BOOL);
    return value[0] != 0;
}

Int64 Element::getDateTime() const
{
    checkType(BSONType::DATETIME);
    return load<Int64>(value);
}

Regex Element::getRegex() const
{
    checkType(BSONType::REGEXP);
    Regex res;
    /// The iterator has checked that both strings are terminated.
    const size_t pattern_size = value.find('\0');
    res.pattern = value.substr(0, pattern_size);
    res.options = value.substr(pattern_size + 1, value.size() - pattern_size - 2);
    return res;
}

DBPointer Element::getDBPointer() const
{
    checkType(BSONType::DB_POINTER);
    DBPointer res;
    const size_t collection_size = value.size() - BSON_DB_POINTER_SIZE;
    res.collection = value.substr(4, collection_size - 5);
    memcpy(res.id.bytes.data(), value.data() + collection_size, BSON_DB_POINTER_SIZE);
    return res;
}

std::string_view Element::getJavaScriptCode() const
{
    checkType(BSONType::JAVA_SCRIPT_CODE);
    return value.substr(4, value.size() - 5);
}

std::string_view Element::getSymbol() const
{
    checkType(BSONType::SYMBOL);
    return value.substr(4, value.size() - 5);
}

std::pair<std::string_view, DocumentView> Element::getJavaScriptCodeWithScope() const
{
    checkType(BSONType::JAVA_SCRIPT_CODE_W_SCOPE);
    /// The total size was checked by the iterator, the parts inside were not.
    const size_t code_size = stringValueSize(value.substr(4), element_name);
    const std::string_view code = value.substr(8, code_size - 5);
    return {code, DocumentView(value.substr(4 + code_size))};
}

Int32 Element::getInt32() const
{
    checkType(BSONType::INT32);
    return load<Int32>(value);
}

Timestamp Element::getTimestamp() const
{
    checkType(BSONType::TIMESTAMP);
    Timestamp res;
    res.increment = load<UInt32>(value);
    res.seconds = load<UInt32>(value, 4);
    return res;
}

Int64 Element::getInt64() const
{
    checkType(BSONType::INT64);
    return load<Int64>(value);
}

Decimal128 Element::getDecimal128() const
{
    checkType(BSONType::DECIMAL128);
    Decimal128 res;
    res.low = load<UInt64>(value);
    res.high = load<UInt64>(value, 8);
    return res;
}

bool Element::isNumber() const
{
    return element_type == BSONType::INT32 || element_type == BSONType::INT64 || element_type == BSONType::DOUBLE;
}

Int64 Element::getNumberAsInt64() const
{
    switch (element_type)
    {
        case BSONType::INT32:
            return load<Int32>(value);
        case BSONType::INT64:
            return load<Int64>(value);
        case BSONType::BOOL:
            return value[0] != 0;
        case BSONType::DOUBLE:
        {
            const Float64 number = load<Float64>(value);
            /// The bounds are exactly representable, unlike the maximum of `Int64`.
            if (!(number >= -9223372036854775808.0 && number < 9223372036854775808.0) || std::trunc(number) != number)
                throw Exception(ErrorCodes::INCORRECT_DATA, "BSON element '{}' has value {}, which is not an integer", nameForMessage(element_name), number);
            return static_cast<Int64>(number);
        }
        default:
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "BSON element '{}' has type {}, expected a number", nameForMessage(element_name), getBSONTypeName(element_type));
    }
}

bool Element::isTrue() const
{
    switch (element_type)
    {
        case BSONType::BOOL:
            return value[0] != 0;
        case BSONType::INT32:
            return load<Int32>(value) != 0;
        case BSONType::INT64:
            return load<Int64>(value) != 0;
        case BSONType::DOUBLE:
            return load<Float64>(value) != 0.0;
        default:
            return false;
    }
}

void Element::writeJSON(WriteBuffer & out) const
{
    const auto & settings = jsonFormatSettings();

    switch (element_type)
    {
        case BSONType::DOUBLE:
            writeJSONDouble(getDouble(), out);
            break;
        case BSONType::STRING:
            writeJSONString(getString(), out, settings);
            break;
        case BSONType::DOCUMENT:
            getDocument().writeJSON(out, /* is_array= */ false);
            break;
        case BSONType::ARRAY:
            getArray().writeJSON(out, /* is_array= */ true);
            break;
        case BSONType::BINARY:
        {
            const auto binary = getBinary();
            writeCString(R"({ "$binary" : ")", out);
            writeString(base64Encode(String(binary.data)), out);
            writeCString(R"(", "$type" : ")", out);
            char subtype[2];
            writeHexByteLowercase(binary.subtype, subtype);
            out.write(subtype, 2);
            writeCString(R"(" })", out);
            break;
        }
        case BSONType::UNDEFINED:
            writeCString(R"({ "$undefined" : true })", out);
            break;
        case BSONType::OBJECT_ID:
            writeCString(R"({ "$oid" : ")", out);
            writeString(getObjectId().toString(), out);
            writeCString(R"(" })", out);
            break;
        case BSONType::BOOL:
            writeCString(getBool() ? "true" : "false", out);
            break;
        case BSONType::DATETIME:
            writeCString(R"({ "$date" : )", out);
            writeIntText(getDateTime(), out);
            writeCString(" }", out);
            break;
        case BSONType::NULL_VALUE:
            writeCString("null", out);
            break;
        case BSONType::REGEXP:
        {
            const auto regex = getRegex();
            writeCString(R"({ "$regex" : )", out);
            writeJSONString(regex.pattern, out, settings);
            writeCString(R"(, "$options" : )", out);
            writeJSONString(regex.options, out, settings);
            writeCString(" }", out);
            break;
        }
        case BSONType::DB_POINTER:
        {
            const auto pointer = getDBPointer();
            writeCString(R"({ "$ref" : )", out);
            writeJSONString(pointer.collection, out, settings);
            writeCString(R"(, "$id" : ")", out);
            writeString(pointer.id.toString(), out);
            writeCString(R"(" })", out);
            break;
        }
        case BSONType::JAVA_SCRIPT_CODE:
            writeCString(R"({ "$code" : )", out);
            writeJSONString(getJavaScriptCode(), out, settings);
            writeCString(" }", out);
            break;
        case BSONType::SYMBOL:
            writeJSONString(getSymbol(), out, settings);
            break;
        case BSONType::JAVA_SCRIPT_CODE_W_SCOPE:
        {
            const auto [code, scope] = getJavaScriptCodeWithScope();
            writeCString(R"({ "$code" : )", out);
            writeJSONString(code, out, settings);
            writeCString(R"(, "$scope" : )", out);
            scope.writeJSON(out, /* is_array= */ false);
            writeCString(" }", out);
            break;
        }
        case BSONType::INT32:
            writeIntText(getInt32(), out);
            break;
        case BSONType::TIMESTAMP:
        {
            const auto timestamp = getTimestamp();
            writeCString(R"({ "$timestamp" : { "t" : )", out);
            writeIntText(timestamp.seconds, out);
            writeCString(R"(, "i" : )", out);
            writeIntText(timestamp.increment, out);
            writeCString(" } }", out);
            break;
        }
        case BSONType::INT64:
            writeIntText(getInt64(), out);
            break;
        case BSONType::DECIMAL128:
            writeCString(R"({ "$numberDecimal" : ")", out);
            writeString(getDecimal128().toString(), out);
            writeCString(R"(" })", out);
            break;
        case BSONType::MIN_KEY:
            writeCString(R"({ "$minKey" : 1 })", out);
            break;
        case BSONType::MAX_KEY:
            writeCString(R"({ "$maxKey" : 1 })", out);
            break;
    }
}


DocumentView::DocumentView() : bytes(empty_document, min_document_size)
{
}

DocumentView::DocumentView(std::string_view data_) : bytes(data_)
{
    checkDocument(bytes);
}

DocumentView::Iterator::Iterator(std::string_view document_, size_t position_) : document(document_), position(position_)
{
    parse();
}

void DocumentView::Iterator::parse()
{
    /// The terminator of the document.
    const size_t end = document.size() - 1;
    if (position >= end)
    {
        element.reset();
        return;
    }

    const char * data = document.data();
    const UInt8 type = static_cast<UInt8>(data[position]);
    if (type == BSON_DOCUMENT_END)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: a zero byte instead of an element at offset {}", position);

    const char * name_begin = data + position + 1;
    const void * name_end = memchr(name_begin, 0, end - (position + 1));
    if (!name_end)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: the name of the element at offset {} is not terminated", position);

    const std::string_view name(name_begin, static_cast<const char *>(name_end) - name_begin);
    const size_t value_offset = position + 1 + name.size() + 1;
    const size_t value_size = valueSize(type, document.substr(value_offset, end - value_offset), name);

    element.emplace(static_cast<BSONType>(type), name, document.substr(value_offset, value_size));
    next_position = value_offset + value_size;
}

DocumentView::Iterator & DocumentView::Iterator::operator++()
{
    position = next_position;
    parse();
    return *this;
}

DocumentView::Iterator DocumentView::begin() const
{
    return Iterator(bytes, 4);
}

DocumentView::Iterator DocumentView::end() const
{
    Iterator res;
    res.document = bytes;
    res.position = bytes.size() - 1;
    return res;
}

std::optional<Element> DocumentView::find(std::string_view name) const
{
    for (const auto & element : *this)
        if (element.name() == name)
            return element;
    return {};
}

Element DocumentView::at(std::string_view name) const
{
    auto element = find(name);
    if (!element)
        throw Exception(ErrorCodes::INCORRECT_DATA, "BSON document has no element '{}'", name);
    return *element;
}

void DocumentView::writeJSON(WriteBuffer & out, bool is_array) const
{
    /// The documents can be nested.
    checkStackSize();

    writeChar(is_array ? '[' : '{', out);
    bool first = true;
    for (const auto & element : *this)
    {
        writeCString(first ? " " : ", ", out);
        first = false;
        if (!is_array)
            writeJSONKey(element.name(), out);
        element.writeJSON(out);
    }
    writeChar(' ', out);
    writeChar(is_array ? ']' : '}', out);
}

String DocumentView::toJSON(bool is_array) const
{
    WriteBufferFromOwnString out;
    writeJSON(out, is_array);
    return out.str();
}


Document::Document(StringWithMemoryTracking && data_) : bytes(std::move(data_)), length(bytes.size())
{
    checkDocument(data());
}

Document::Document(StringWithMemoryTracking && buffer, size_t offset_, size_t length_) : bytes(std::move(buffer)), offset(offset_), length(length_)
{
    if (offset > bytes.size() || length > bytes.size() - offset)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed BSON document: it does not fit into its buffer");
    checkDocument(data());
}

Document::Document(Document && other) noexcept : bytes(std::move(other.bytes)), offset(other.offset), length(other.length)
{
    other.offset = 0;
    other.length = 0;
}

Document & Document::operator=(Document && other) noexcept
{
    if (this != &other)
    {
        bytes = std::move(other.bytes);
        offset = other.offset;
        length = other.length;
        other.offset = 0;
        other.length = 0;
    }
    return *this;
}

std::string_view Document::data() const
{
    if (length == 0)
        return {empty_document, min_document_size};
    return {bytes.data() + offset, length};
}


DocumentBuilder::DocumentBuilder() : bytes(4, '\0')
{
}

void DocumentBuilder::addHeader(BSONType type, std::string_view name)
{
    if (name.contains('\0'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of a BSON element must not contain zero bytes");

    bytes += static_cast<char>(type);
    bytes += name;
    bytes += '\0';
}

template <typename T>
void DocumentBuilder::addLittleEndian(T value)
{
    char buffer[sizeof(T)];
    unalignedStoreLittleEndian<T>(buffer, value);
    bytes.append(buffer, sizeof(T));
}

DocumentBuilder & DocumentBuilder::addDouble(std::string_view name, Float64 value)
{
    addHeader(BSONType::DOUBLE, name);
    addLittleEndian<Float64>(value);
    return *this;
}

DocumentBuilder & DocumentBuilder::addString(std::string_view name, std::string_view value)
{
    if (value.size() >= static_cast<size_t>(std::numeric_limits<Int32>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The string is too long for BSON: {} bytes", value.size());

    addHeader(BSONType::STRING, name);
    addLittleEndian<Int32>(static_cast<Int32>(value.size() + 1));
    bytes += value;
    bytes += '\0';
    return *this;
}

DocumentBuilder & DocumentBuilder::addDocument(std::string_view name, const DocumentView & value)
{
    addHeader(BSONType::DOCUMENT, name);
    bytes += value.data();
    return *this;
}

DocumentBuilder & DocumentBuilder::addArray(std::string_view name, const DocumentView & value)
{
    addHeader(BSONType::ARRAY, name);
    bytes += value.data();
    return *this;
}

DocumentBuilder & DocumentBuilder::addBinary(std::string_view name, std::string_view value, UInt8 subtype)
{
    const bool is_old_binary = subtype == static_cast<UInt8>(BSONBinarySubtype::BINARY_OLD);
    if (value.size() >= static_cast<size_t>(std::numeric_limits<Int32>::max()) - 4)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The binary is too long for BSON: {} bytes", value.size());

    addHeader(BSONType::BINARY, name);
    addLittleEndian<Int32>(static_cast<Int32>(value.size() + (is_old_binary ? 4 : 0)));
    bytes += static_cast<char>(subtype);
    /// The obsolete subtype repeats the size inside the data.
    if (is_old_binary)
        addLittleEndian<Int32>(static_cast<Int32>(value.size()));
    bytes += value;
    return *this;
}

DocumentBuilder & DocumentBuilder::addObjectId(std::string_view name, const ObjectId & value)
{
    addHeader(BSONType::OBJECT_ID, name);
    bytes.append(reinterpret_cast<const char *>(value.bytes.data()), value.bytes.size());
    return *this;
}

DocumentBuilder & DocumentBuilder::addBool(std::string_view name, bool value)
{
    addHeader(BSONType::BOOL, name);
    bytes += static_cast<char>(value);
    return *this;
}

DocumentBuilder & DocumentBuilder::addDateTime(std::string_view name, Int64 value)
{
    addHeader(BSONType::DATETIME, name);
    addLittleEndian<Int64>(value);
    return *this;
}

DocumentBuilder & DocumentBuilder::addNull(std::string_view name)
{
    addHeader(BSONType::NULL_VALUE, name);
    return *this;
}

DocumentBuilder & DocumentBuilder::addInt32(std::string_view name, Int32 value)
{
    addHeader(BSONType::INT32, name);
    addLittleEndian<Int32>(value);
    return *this;
}

DocumentBuilder & DocumentBuilder::addInt64(std::string_view name, Int64 value)
{
    addHeader(BSONType::INT64, name);
    addLittleEndian<Int64>(value);
    return *this;
}

DocumentBuilder & DocumentBuilder::addDecimal128(std::string_view name, const Decimal128 & value)
{
    addHeader(BSONType::DECIMAL128, name);
    addLittleEndian<UInt64>(value.low);
    addLittleEndian<UInt64>(value.high);
    return *this;
}

DocumentBuilder & DocumentBuilder::addMinKey(std::string_view name)
{
    addHeader(BSONType::MIN_KEY, name);
    return *this;
}

DocumentBuilder & DocumentBuilder::addMaxKey(std::string_view name)
{
    addHeader(BSONType::MAX_KEY, name);
    return *this;
}

DocumentBuilder & DocumentBuilder::addElement(const Element & element)
{
    addHeader(element.type(), element.name());
    bytes += element.rawValue();
    return *this;
}

DocumentBuilder & DocumentBuilder::addElements(const DocumentView & document)
{
    for (const auto & element : document)
        addElement(element);
    return *this;
}

Document DocumentBuilder::build()
{
    bytes += '\0';
    if (bytes.size() > static_cast<size_t>(std::numeric_limits<Int32>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The BSON document is too large: {} bytes", bytes.size());

    unalignedStoreLittleEndian<Int32>(bytes.data(), static_cast<Int32>(bytes.size()));

    Document res(std::move(bytes));
    bytes.assign(4, '\0');
    return res;
}


std::string_view ArrayBuilder::nextName()
{
    const auto [end, ec] = std::to_chars(name_buffer, name_buffer + sizeof(name_buffer), count);
    ++count;
    return {name_buffer, static_cast<size_t>(end - name_buffer)};
}

Document ArrayBuilder::build()
{
    count = 0;
    return document.build();
}

}
