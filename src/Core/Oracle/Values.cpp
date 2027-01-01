#include <Core/Oracle/Values.h>

#include <Common/Exception.h>
#include <base/arithmeticOverflow.h>
#include <base/unaligned.h>

#include <bit>
#include <cstring>

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int INCORRECT_DATA;
}

namespace Oracle
{

namespace
{

constexpr UInt8 NUMBER_NEGATIVE_TERMINATOR = 102;
constexpr size_t NUMBER_MAX_BASE100_DIGITS = 20;
constexpr Int32 NUMBER_MIN_BASE100_EXPONENT = -65;
constexpr Int32 NUMBER_MAX_BASE100_EXPONENT = 62;

constexpr UInt32 DURATION_MID = 0x80000000;
constexpr UInt8 DURATION_OFFSET = 60;

/// The precision of the years of an interval is at most 9 digits.
constexpr Int64 MAX_INTERVAL_YEARS = 999'999'999;

constexpr char ROWID_ALPHABET[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

void appendBase64(String & out, UInt64 value, size_t num_chars)
{
    const size_t offset = out.size();
    out.resize(offset + num_chars);
    for (size_t i = 0; i < num_chars; ++i)
    {
        out[offset + num_chars - i - 1] = ROWID_ALPHABET[value & 0x3f];
        value >>= 6;
    }
}

void appendCodePointAsUTF8(UInt32 code_point, String & out)
{
    if (code_point < 0x80)
    {
        out.push_back(static_cast<char>(code_point));
    }
    else if (code_point < 0x800)
    {
        out.push_back(static_cast<char>(0xC0 | (code_point >> 6)));
        out.push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
    }
    else if (code_point < 0x10000)
    {
        out.push_back(static_cast<char>(0xE0 | (code_point >> 12)));
        out.push_back(static_cast<char>(0x80 | ((code_point >> 6) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
    }
    else
    {
        out.push_back(static_cast<char>(0xF0 | (code_point >> 18)));
        out.push_back(static_cast<char>(0x80 | ((code_point >> 12) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | ((code_point >> 6) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
    }
}

}

DecodedNumber decodeNumber(std::string_view bytes)
{
    DecodedNumber res;

    if (bytes.empty() || bytes.size() > NUMBER_MAX_BASE100_DIGITS + 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid length of an Oracle NUMBER: {} bytes", bytes.size());

    const UInt8 first = static_cast<UInt8>(bytes[0]);
    const bool positive = (first & 0x80) != 0;
    res.negative = !positive;

    if (bytes.size() == 1)
    {
        /// Zero, or the negative infinity.
        if (!positive)
            res.infinite = true;
        res.negative = !positive;
        return res;
    }

    if (first == 0xFF && static_cast<UInt8>(bytes[1]) == 101 && bytes.size() == 2)
    {
        res.infinite = true;
        return res;
    }

    const UInt8 exponent_byte = positive ? first : static_cast<UInt8>(~first);
    const Int32 base100_exponent = static_cast<Int32>(exponent_byte & 0x7f) - 65;

    size_t num_base100_digits = bytes.size() - 1;
    if (!positive && static_cast<UInt8>(bytes.back()) == NUMBER_NEGATIVE_TERMINATOR)
        --num_base100_digits;

    for (size_t i = 0; i < num_base100_digits; ++i)
    {
        const UInt8 byte = static_cast<UInt8>(bytes[i + 1]);
        const Int32 digit = positive ? static_cast<Int32>(byte) - 1 : 101 - static_cast<Int32>(byte);
        if (digit < 0 || digit > 99)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid digit in an Oracle NUMBER");
        res.digits[res.num_digits] = static_cast<UInt8>(digit / 10);
        ++res.num_digits;
        res.digits[res.num_digits] = static_cast<UInt8>(digit % 10);
        ++res.num_digits;
    }

    res.exponent = 2 * (base100_exponent - static_cast<Int32>(num_base100_digits) + 1);

    while (res.num_digits && res.digits[res.num_digits - 1] == 0)
    {
        --res.num_digits;
        ++res.exponent;
    }

    size_t leading_zeros = 0;
    while (leading_zeros < res.num_digits && res.digits[leading_zeros] == 0)
        ++leading_zeros;
    if (leading_zeros)
    {
        res.num_digits -= leading_zeros;
        memmove(res.digits, res.digits + leading_zeros, res.num_digits);
    }

    if (res.num_digits == 0)
    {
        res.negative = false;
        res.exponent = 0;
    }

    return res;
}

size_t encodeNumber(bool negative, std::string_view digits, Int32 exponent, char * out)
{
    while (!digits.empty() && digits.front() == '0')
        digits.remove_prefix(1);
    while (!digits.empty() && digits.back() == '0')
    {
        digits.remove_suffix(1);
        ++exponent;
    }

    if (digits.empty())
    {
        out[0] = static_cast<char>(0x80);
        return 1;
    }

    /// Align to base 100: a zero is added at the end if the exponent is odd, and at the start
    /// if the number of digits is odd then.
    UInt8 decimal_digits[DecodedNumber::MAX_DIGITS + 2];
    size_t num_digits = 0;

    const bool append_zero = exponent % 2 != 0;
    const bool prepend_zero = (digits.size() + (append_zero ? 1 : 0)) % 2 != 0;
    if (digits.size() + (append_zero ? 1 : 0) + (prepend_zero ? 1 : 0) > DecodedNumber::MAX_DIGITS)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "A number with {} significant digits cannot be represented as an Oracle NUMBER", digits.size());

    if (prepend_zero)
    {
        decimal_digits[num_digits] = 0;
        ++num_digits;
    }
    for (char c : digits)
    {
        if (c < '0' || c > '9')
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid digit in a number for the Oracle server");
        decimal_digits[num_digits] = static_cast<UInt8>(c - '0');
        ++num_digits;
    }
    if (append_zero)
    {
        decimal_digits[num_digits] = 0;
        ++num_digits;
        --exponent;
    }

    const size_t num_base100_digits = num_digits / 2;
    const Int32 base100_exponent = exponent / 2 + static_cast<Int32>(num_base100_digits) - 1;
    if (base100_exponent < NUMBER_MIN_BASE100_EXPONENT || base100_exponent > NUMBER_MAX_BASE100_EXPONENT)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "A number is out of the range of an Oracle NUMBER");

    const UInt8 exponent_byte = static_cast<UInt8>(193 + base100_exponent);
    size_t size = 0;
    out[size] = static_cast<char>(negative ? static_cast<UInt8>(~exponent_byte) : exponent_byte);
    ++size;
    for (size_t i = 0; i < num_base100_digits; ++i)
    {
        const UInt8 digit = static_cast<UInt8>(decimal_digits[2 * i] * 10 + decimal_digits[2 * i + 1]);
        out[size] = static_cast<char>(negative ? 101 - digit : digit + 1);
        ++size;
    }
    if (negative && num_base100_digits < NUMBER_MAX_BASE100_DIGITS)
    {
        out[size] = static_cast<char>(NUMBER_NEGATIVE_TERMINATOR);
        ++size;
    }
    return size;
}

DecodedDateTime decodeDateTime(std::string_view bytes)
{
    if (bytes.size() != 7 && bytes.size() != 11 && bytes.size() != 13)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid length of an Oracle date: {} bytes", bytes.size());

    const auto * data = reinterpret_cast<const UInt8 *>(bytes.data());

    DecodedDateTime res;
    res.year = (static_cast<Int32>(data[0]) - 100) * 100 + (static_cast<Int32>(data[1]) - 100);
    res.month = data[2];
    res.day = data[3];

    if (res.month < 1 || res.month > 12 || res.day < 1 || res.day > 31
        || data[4] < 1 || data[4] > 24 || data[5] < 1 || data[5] > 60 || data[6] < 1 || data[6] > 60)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid Oracle date");

    res.hour = static_cast<UInt8>(data[4] - 1);
    res.minute = static_cast<UInt8>(data[5] - 1);
    res.second = static_cast<UInt8>(data[6] - 1);

    if (bytes.size() >= 11)
    {
        res.nanosecond = unalignedLoadBigEndian<UInt32>(data + 7);
        if (res.nanosecond >= 1'000'000'000)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid fractional seconds in an Oracle timestamp");
    }

    return res;
}

void encodeDateTime(const DecodedDateTime & value, bool with_fraction, char * out)
{
    out[0] = static_cast<char>(value.year / 100 + 100);
    out[1] = static_cast<char>(value.year % 100 + 100);
    out[2] = static_cast<char>(value.month);
    out[3] = static_cast<char>(value.day);
    out[4] = static_cast<char>(value.hour + 1);
    out[5] = static_cast<char>(value.minute + 1);
    out[6] = static_cast<char>(value.second + 1);
    if (with_fraction)
        unalignedStoreBigEndian<UInt32>(out + 7, value.nanosecond);
}

Float32 decodeBinaryFloat(std::string_view bytes)
{
    if (bytes.size() != sizeof(Float32))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid length of an Oracle BINARY_FLOAT: {} bytes", bytes.size());
    UInt32 bits = unalignedLoadBigEndian<UInt32>(bytes.data());
    bits = (bits & 0x80000000U) ? (bits & 0x7fffffffU) : ~bits;
    return std::bit_cast<Float32>(bits);
}

Float64 decodeBinaryDouble(std::string_view bytes)
{
    if (bytes.size() != sizeof(Float64))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid length of an Oracle BINARY_DOUBLE: {} bytes", bytes.size());
    UInt64 bits = unalignedLoadBigEndian<UInt64>(bytes.data());
    bits = (bits & 0x8000000000000000ULL) ? (bits & 0x7fffffffffffffffULL) : ~bits;
    return std::bit_cast<Float64>(bits);
}

void encodeBinaryDouble(Float64 value, char * out)
{
    UInt64 bits = std::bit_cast<UInt64>(value);
    bits = (bits & 0x8000000000000000ULL) ? ~bits : (bits | 0x8000000000000000ULL);
    unalignedStoreBigEndian<UInt64>(out, bits);
}

Int64 decodeIntervalYearToMonth(std::string_view bytes)
{
    if (bytes.size() != 5)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid length of an Oracle INTERVAL YEAR TO MONTH: {} bytes", bytes.size());
    const Int64 years = static_cast<Int64>(unalignedLoadBigEndian<UInt32>(bytes.data())) - static_cast<Int64>(DURATION_MID);
    const Int64 months = static_cast<Int64>(static_cast<UInt8>(bytes[4])) - DURATION_OFFSET;
    return years * 12 + months;
}

Int64 decodeIntervalDayToSecond(std::string_view bytes)
{
    if (bytes.size() != 11)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid length of an Oracle INTERVAL DAY TO SECOND: {} bytes", bytes.size());
    const auto * data = reinterpret_cast<const UInt8 *>(bytes.data());
    const Int64 days = static_cast<Int64>(unalignedLoadBigEndian<UInt32>(data)) - static_cast<Int64>(DURATION_MID);
    const Int64 hours = static_cast<Int64>(data[4]) - DURATION_OFFSET;
    const Int64 minutes = static_cast<Int64>(data[5]) - DURATION_OFFSET;
    const Int64 seconds = static_cast<Int64>(data[6]) - DURATION_OFFSET;
    const Int64 nanoseconds = static_cast<Int64>(unalignedLoadBigEndian<UInt32>(data + 7)) - static_cast<Int64>(DURATION_MID);

    /// The magnitude of the number of seconds is less than 2^48, so that only the last two operations may overflow.
    const Int64 total_seconds = ((days * 24 + hours) * 60 + minutes) * 60 + seconds;
    Int64 res = 0;
    if (common::mulOverflow(total_seconds, static_cast<Int64>(1'000'000'000), res) || common::addOverflow(res, nanoseconds, res))
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "An Oracle INTERVAL DAY TO SECOND of {} days does not fit into a 64-bit number of nanoseconds", days);
    return res;
}

void encodeIntervalYearToMonth(Int64 months, char * out)
{
    /// The parts of an interval have the same sign, like the quotient and the remainder here.
    const Int64 years = months / 12;
    if (years < -MAX_INTERVAL_YEARS || years > MAX_INTERVAL_YEARS)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "An interval of {} months is too long for an Oracle INTERVAL YEAR TO MONTH", months);
    unalignedStoreBigEndian<UInt32>(out, static_cast<UInt32>(years + static_cast<Int64>(DURATION_MID)));
    out[4] = static_cast<char>(months % 12 + DURATION_OFFSET);
}

void encodeIntervalDayToSecond(Int64 nanoseconds, char * out)
{
    /// The parts of an interval have the same sign, like the quotients and the remainders here.
    /// The number of days of a 64-bit number of nanoseconds is less than 2^17.
    Int64 rest = nanoseconds / 1'000'000'000;
    const Int64 fraction = nanoseconds % 1'000'000'000;
    const Int64 seconds = rest % 60;
    rest /= 60;
    const Int64 minutes = rest % 60;
    rest /= 60;
    const Int64 hours = rest % 24;
    const Int64 days = rest / 24;

    unalignedStoreBigEndian<UInt32>(out, static_cast<UInt32>(days + static_cast<Int64>(DURATION_MID)));
    out[4] = static_cast<char>(hours + DURATION_OFFSET);
    out[5] = static_cast<char>(minutes + DURATION_OFFSET);
    out[6] = static_cast<char>(seconds + DURATION_OFFSET);
    unalignedStoreBigEndian<UInt32>(out + 7, static_cast<UInt32>(fraction + static_cast<Int64>(DURATION_MID)));
}

String formatRowID(UInt32 object_id, UInt16 file_number, UInt32 block_number, UInt16 row_number)
{
    String res;
    res.reserve(18);
    appendBase64(res, object_id, 6);
    appendBase64(res, file_number, 3);
    appendBase64(res, block_number, 6);
    appendBase64(res, row_number, 3);
    return res;
}

String formatUniversalRowID(std::string_view bytes)
{
    if (bytes.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Empty Oracle UROWID");

    const auto * data = reinterpret_cast<const UInt8 *>(bytes.data());

    /// A physical row identifier.
    if (data[0] == 1)
    {
        if (bytes.size() < 13)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid length of an Oracle UROWID: {} bytes", bytes.size());
        return formatRowID(
            unalignedLoadBigEndian<UInt32>(data + 1),
            unalignedLoadBigEndian<UInt16>(data + 5),
            unalignedLoadBigEndian<UInt32>(data + 7),
            unalignedLoadBigEndian<UInt16>(data + 11));
    }

    /// A logical row identifier: an asterisk and the bytes in base 64 without padding.
    String res;
    res.reserve(1 + (bytes.size() - 1) * 4 / 3 + 3);
    res.push_back('*');
    size_t pos = 1;
    while (pos < bytes.size())
    {
        const size_t left = bytes.size() - pos;
        const UInt32 b0 = data[pos];
        const UInt32 b1 = left > 1 ? data[pos + 1] : 0;
        const UInt32 b2 = left > 2 ? data[pos + 2] : 0;
        res.push_back(ROWID_ALPHABET[b0 >> 2]);
        res.push_back(ROWID_ALPHABET[((b0 & 0x3) << 4) | (b1 >> 4)]);
        if (left > 1)
            res.push_back(ROWID_ALPHABET[((b1 & 0xf) << 2) | (b2 >> 6)]);
        if (left > 2)
            res.push_back(ROWID_ALPHABET[b2 & 0x3f]);
        pos += std::min<size_t>(left, 3);
    }
    return res;
}

void appendCESU8AsUTF8(std::string_view bytes, String & out)
{
    const auto * data = reinterpret_cast<const UInt8 *>(bytes.data());
    const size_t size = bytes.size();
    out.reserve(out.size() + size);

    /// A surrogate is encoded as `ED A0..BF 80..BF`: the high ones have `A0..AF` in the second byte, the low ones `B0..BF`.
    const auto is_surrogate = [&](size_t pos, UInt8 second_byte_prefix)
    {
        return pos + 3 <= size && data[pos] == 0xED && (data[pos + 1] & 0xF0) == second_byte_prefix && (data[pos + 2] & 0xC0) == 0x80;
    };

    size_t pos = 0;
    while (pos < size)
    {
        if (is_surrogate(pos, 0xA0) && is_surrogate(pos + 3, 0xB0))
        {
            const UInt32 high = (static_cast<UInt32>(data[pos + 1] & 0x0F) << 6) | (data[pos + 2] & 0x3F);
            const UInt32 low = (static_cast<UInt32>(data[pos + 4] & 0x0F) << 6) | (data[pos + 5] & 0x3F);
            const UInt32 code_point = 0x10000 + ((high << 10) | low);
            out.push_back(static_cast<char>(0xF0 | (code_point >> 18)));
            out.push_back(static_cast<char>(0x80 | ((code_point >> 12) & 0x3F)));
            out.push_back(static_cast<char>(0x80 | ((code_point >> 6) & 0x3F)));
            out.push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
            pos += 6;
        }
        else if (is_surrogate(pos, 0xA0) || is_surrogate(pos, 0xB0))
        {
            out += "\xEF\xBF\xBD";
            pos += 3;
        }
        else
        {
            out.push_back(static_cast<char>(data[pos]));
            ++pos;
        }
    }
}

void appendUTF16BEAsUTF8(std::string_view bytes, String & out)
{
    constexpr UInt32 replacement = 0xFFFD;
    const auto * data = reinterpret_cast<const UInt8 *>(bytes.data());
    const size_t num_units = bytes.size() / 2;
    out.reserve(out.size() + bytes.size());

    for (size_t i = 0; i < num_units; ++i)
    {
        const UInt32 unit = unalignedLoadBigEndian<UInt16>(data + 2 * i);
        if (unit >= 0xD800 && unit < 0xDC00)
        {
            if (i + 1 < num_units)
            {
                const UInt32 low = unalignedLoadBigEndian<UInt16>(data + 2 * (i + 1));
                if (low >= 0xDC00 && low < 0xE000)
                {
                    appendCodePointAsUTF8(0x10000 + ((unit - 0xD800) << 10) + (low - 0xDC00), out);
                    ++i;
                    continue;
                }
            }
            appendCodePointAsUTF8(replacement, out);
        }
        else if (unit >= 0xDC00 && unit < 0xE000)
        {
            appendCodePointAsUTF8(replacement, out);
        }
        else
        {
            appendCodePointAsUTF8(unit, out);
        }
    }

    if (bytes.size() % 2)
        appendCodePointAsUTF8(replacement, out);
}

}

}
