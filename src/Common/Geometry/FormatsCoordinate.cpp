#include <Common/Geometry/Formats.h>

#include <Common/Geometry/Interrupt.h>

#include <charconv>
#include <cmath>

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
            decimal.digits[decimal.size++] = *pos;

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

}
