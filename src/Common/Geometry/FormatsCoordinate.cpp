#include <Common/Geometry/Formats.h>

#include <Common/Geometry/Interrupt.h>

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <iterator>
#include <limits>

namespace DB::Geo
{

namespace
{

/// The shortest decimal representation of a positive finite number that converts back to it:
/// `0.d1 d2 ... dn * 10^point` (the decimal point stands after `point` digits), without trailing zeros.
struct Decimal
{
    /// A `Float64` needs at most 17 digits; one more place is for the carry of the rounding.
    char digits[20] = {};
    int size = 0;
    int point = 0;
};

void toShortestDecimal(Float64 value, Decimal & decimal)
{
    /// The scientific notation of `std::to_chars` is the shortest one that converts back: `d.ddde+XX`.
    char buf[40];
    const auto res = std::to_chars(buf, buf + sizeof(buf), value, std::chars_format::scientific);

    const char * pos = buf;
    for (; pos != res.ptr && *pos != 'e'; ++pos)
        if (*pos != '.')
        {
            decimal.digits[decimal.size] = *pos;
            ++decimal.size;
        }

    int exponent = 0;
    if (pos != res.ptr)
    {
        ++pos;
        const bool is_negative = *pos == '-';
        ++pos;
        for (; pos != res.ptr; ++pos)
            exponent = exponent * 10 + (*pos - '0');
        if (is_negative)
            exponent = -exponent;
    }
    decimal.point = exponent + 1;

    while (decimal.size > 1 && decimal.digits[decimal.size - 1] == '0')
        --decimal.size;
}

/// Leaves the first `keep` digits, rounding half to even, as PostGIS does: the tie is decided by the decimal digits
/// of the shortest representation, not by the exact binary value (0.15 with one digit is 0.2 and 0.25 is 0.2).
/// Returns true if the rounding carried out of the first digit: then the digits are zeros and the value is
/// `1 * 10^point`, and the caller decides how to write it.
bool roundDigits(Decimal & decimal, int keep)
{
    if (keep >= decimal.size)
        return false;

    if (keep < 0)
    {
        /// Less than a half of the last place.
        decimal.size = 0;
        return false;
    }

    const char next = decimal.digits[keep];
    bool round_up = next > '5';
    if (next == '5')
    {
        /// The digits have no trailing zeros, so more digits mean more than a half.
        if (keep + 1 < decimal.size)
            round_up = true;
        else
            round_up = keep > 0 && ((decimal.digits[keep - 1] - '0') & 1);
    }

    decimal.size = keep;
    if (!round_up)
        return false;

    for (int i = keep; i > 0; --i)
    {
        if (decimal.digits[i - 1] != '9')
        {
            ++decimal.digits[i - 1];
            return false;
        }
        decimal.digits[i - 1] = '0';
    }
    return true;
}

void appendFixed(Decimal & decimal, int max_decimal_digits, bool is_negative, String & out)
{
    /// The number of digits before the decimal point can be negative: then zeros follow the point.
    const bool carry = roundDigits(decimal, decimal.point + max_decimal_digits);
    if (carry)
    {
        /// 9.99 -> 10.0: one more digit before the point.
        decimal.digits[0] = '1';
        for (int i = 1; i <= decimal.size; ++i)
            decimal.digits[i] = '0';
        ++decimal.size;
        ++decimal.point;
    }

    /// The zeros at the end of the fraction are not written.
    while (decimal.size > 0 && decimal.size > decimal.point && decimal.digits[decimal.size - 1] == '0')
        --decimal.size;

    if (decimal.size == 0)
    {
        /// Rounded to zero: without the sign.
        out += '0';
        return;
    }

    if (is_negative)
        out += '-';

    if (decimal.point <= 0)
    {
        out += "0.";
        out.append(static_cast<size_t>(-decimal.point), '0');
        out.append(decimal.digits, static_cast<size_t>(decimal.size));
    }
    else if (decimal.size <= decimal.point)
    {
        out.append(decimal.digits, static_cast<size_t>(decimal.size));
        out.append(static_cast<size_t>(decimal.point - decimal.size), '0');
    }
    else
    {
        out.append(decimal.digits, static_cast<size_t>(decimal.point));
        out += '.';
        out.append(decimal.digits + decimal.point, static_cast<size_t>(decimal.size - decimal.point));
    }
}

void appendExponential(Decimal & decimal, int max_decimal_digits, bool is_negative, String & out)
{
    const int exponent = decimal.point - 1;
    const bool carry = roundDigits(decimal, 1 + max_decimal_digits);

    if (is_negative)
        out += '-';

    if (carry)
    {
        /// PostGIS does not renormalize the mantissa: 9.9996e+20 with three digits is `10e+20`.
        out += "10";
    }
    else
    {
        while (decimal.size > 1 && decimal.digits[decimal.size - 1] == '0')
            --decimal.size;
        out += decimal.digits[0];
        if (decimal.size > 1)
        {
            out += '.';
            out.append(decimal.digits + 1, static_cast<size_t>(decimal.size - 1));
        }
    }

    out += 'e';
    out += exponent < 0 ? '-' : '+';

    char buf[8];
    const auto res = std::to_chars(buf, buf + sizeof(buf), exponent < 0 ? -exponent : exponent);
    out.append(buf, static_cast<size_t>(res.ptr - buf));
}

/// A text of that many bytes and more gets its new memory in `growLargeText`, not in `append`.
constexpr size_t large_text_size = 1 << 24;

/// What a large text has to have place for when a number is written: the number itself, and what a format
/// writes between two numbers (a separator, the tags of an element, the header of a member).
constexpr size_t large_text_reserve = 1 << 12;

/// Gives the text twice its memory. A string that is full copies itself to the new memory inside `append`,
/// and for the text of a geometry of tens of millions of points that is a pass over gigabytes in one call.
/// Here the text is copied in blocks, with looks at the query between them.
[[gnu::noinline]] void growLargeText(String & out)
{
    reserveWithInterrupt(out, 2 * out.capacity());
}

}

void writeCoordinate(Float64 value, int max_decimal_digits, String & out)
{
    /// Every text format writes its numbers here: the text of a geometry of millions of points takes a second.
    checkInterrupt();

    if (out.size() >= large_text_size && out.capacity() - out.size() < large_text_reserve) [[unlikely]]
        growLargeText(out);

    if (std::isnan(value))
    {
        out += "NaN";
        return;
    }

    if (std::isinf(value))
    {
        out += value > 0 ? "Infinity" : "-Infinity";
        return;
    }

    if (value == 0)
    {
        /// Also the negative zero.
        out += '0';
        return;
    }

    /// More digits than a `Float64` has in any notation change nothing; the bound keeps the arithmetic in `int`.
    if (max_decimal_digits < 0)
        max_decimal_digits = 0;
    else if (max_decimal_digits > 1000)
        max_decimal_digits = 1000;

    const bool is_negative = value < 0;
    const Float64 magnitude = is_negative ? -value : value;

    Decimal decimal;
    toShortestDecimal(magnitude, decimal);

    /// The bounds of the fixed notation are the ones of PostGIS: 1e-8 itself and 1e15 itself are written with an exponent.
    if (magnitude > 1e-8 && magnitude < 1e15)
        appendFixed(decimal, max_decimal_digits, is_negative, out);
    else
        appendExponential(decimal, max_decimal_digits, is_negative, out);
}

namespace
{

/// `fmt` calculates at most 767 significant digits of a number in the fixed notation, which is the most that
/// a `Float64` has, and writes nothing after them. So a number with digits before the decimal point comes out with
/// fewer digits after the point than were asked for, and the digits of a small number are cut at the 767th place.
/// A `Float64` has at most 309 digits before the point: up to this many digits after the point are all there.
constexpr size_t MAX_FIXED_DIGITS_OF_FMT = 400;

/// Appends the digits of the integer `mantissa * 5^power_of_five * 2^power_of_two`, the most significant one first.
/// One of the powers is zero: the integer is a `Float64` without its decimal point.
void appendDigitsOfProduct(UInt64 mantissa, size_t power_of_five, size_t power_of_two, String & out)
{
    /// The integer is groups of nine decimal digits, the least significant group first.
    /// The longest one is 2^53 * 5^1074, of 767 digits.
    constexpr UInt64 group = 1000000000;
    std::array<UInt32, 96> groups{};
    size_t size = 0;
    for (UInt64 rest = mantissa; rest != 0; rest /= group)
    {
        groups[size] = static_cast<UInt32>(rest % group);
        ++size;
    }

    /// A group times a factor of 31 bits, with the carry, is less than 2^64.
    const auto multiply = [&](UInt64 factor)
    {
        UInt64 carry = 0;
        for (size_t i = 0; i < size; ++i)
        {
            const UInt64 product = groups[i] * factor + carry;
            groups[i] = static_cast<UInt32>(product % group);
            carry = product / group;
        }
        for (; carry != 0; carry /= group)
        {
            groups[size] = static_cast<UInt32>(carry % group);
            ++size;
        }
    };

    constexpr size_t fives_at_once = 13;
    constexpr UInt64 power_of_five_at_once = 1220703125;
    for (; power_of_five >= fives_at_once; power_of_five -= fives_at_once)
        multiply(power_of_five_at_once);
    for (; power_of_five > 0; --power_of_five)
        multiply(5);

    constexpr size_t twos_at_once = 30;
    for (; power_of_two >= twos_at_once; power_of_two -= twos_at_once)
        multiply(1ULL << twos_at_once);
    if (power_of_two > 0)
        multiply(1ULL << power_of_two);

    if (size == 0)
    {
        out += '0';
        return;
    }

    fmt::format_to(std::back_inserter(out), "{}", groups[size - 1]);
    for (size_t i = size - 1; i > 0; --i)
        fmt::format_to(std::back_inserter(out), "{:09}", groups[i - 1]);
}

/// The fixed notation with any number of digits: the decimal digits of a binary number are the digits of an integer.
NO_INLINE void writeLongFixedNotation(Float64 value, size_t digits_after_point, String & out)
{
    if (std::signbit(value))
        out += '-';

    /// The number is `mantissa * 2^exponent`, and the mantissa is odd or zero.
    int exponent = 0;
    constexpr int bits = std::numeric_limits<Float64>::digits;
    UInt64 mantissa = static_cast<UInt64>(std::ldexp(std::frexp(std::abs(value), &exponent), bits));
    exponent -= bits;
    if (mantissa == 0)
    {
        exponent = 0;
    }
    else
    {
        const int zeros = std::countr_zero(mantissa);
        mantissa >>= zeros;
        exponent += zeros;
    }

    /// With a negative exponent it is `mantissa * 5^-exponent / 10^-exponent`:
    /// the last `-exponent` digits of the integer are the ones after the decimal point.
    const size_t fraction = exponent < 0 ? static_cast<size_t>(-exponent) : 0;
    const size_t begin = out.size();
    appendDigitsOfProduct(mantissa, fraction, exponent > 0 ? static_cast<size_t>(exponent) : 0, out);

    /// A number below one has a zero before the point and zeros after it.
    if (out.size() - begin <= fraction)
        out.insert(begin, begin + fraction + 1 - out.size(), '0');
    size_t point = out.size() - fraction;

    if (digits_after_point >= fraction)
    {
        out.append(digits_after_point - fraction, '0');
    }
    else
    {
        /// The digits that are not written round the last one that is: a half to even, as `printf` does it.
        const size_t end = point + digits_after_point;
        bool is_rounded_up = out[end] > '5';
        if (out[end] == '5')
            is_rounded_up = out.find_first_not_of('0', end + 1) != String::npos || (out[end - 1] - '0') % 2 == 1;
        out.resize(end);

        if (is_rounded_up)
        {
            size_t pos = end;
            while (pos > begin && out[pos - 1] == '9')
            {
                --pos;
                out[pos] = '0';
            }
            if (pos > begin)
            {
                ++out[pos - 1];
            }
            else
            {
                out.insert(begin, 1, '1');
                ++point;
            }
        }
    }

    if (digits_after_point > 0)
        out.insert(point, 1, '.');
}

}

void writeFixedNotation(Float64 value, size_t digits_after_point, String & out)
{
    if (digits_after_point <= MAX_FIXED_DIGITS_OF_FMT || !std::isfinite(value)) [[likely]]
    {
        fmt::format_to(
            std::back_inserter(out), "{:.{}f}", value, static_cast<int>(std::min(digits_after_point, MAX_FIXED_DIGITS_OF_FMT)));
        return;
    }

    writeLongFixedNotation(value, digits_after_point, out);
}

}
