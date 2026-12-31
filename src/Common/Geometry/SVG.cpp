#include <Common/Geometry/SVG.h>

#include <algorithm>
#include <bit>

namespace DB::Geo
{

namespace
{

/// The number of significant digits: the default precision of output streams and of `printf`.
constexpr size_t PRECISION = 6;

/// Appends the number in the form of the `%g` format of `printf`, which is the default form of output streams:
/// the number is rounded to `PRECISION` significant digits (exactly: a tie is possible only if the binary number
/// itself is in the middle, and then it is rounded to the even digit); it is written with an exponent
/// if the exponent is less than -4 or not less than `PRECISION`; trailing zeros of the fraction are removed.
void writeNumber(Float64 value, String & out)
{
    UInt64 bits = std::bit_cast<UInt64>(value);
    if (bits >> 63)
        out += '-';

    UInt64 mantissa = bits & ((1ULL << 52) - 1);
    Int32 exponent = static_cast<Int32>((bits >> 52) & 0x7FF);

    if (exponent == 0x7FF)
    {
        out += mantissa ? "nan" : "inf";
        return;
    }

    if (exponent == 0 && mantissa == 0)
    {
        out += '0';
        return;
    }

    /// The magnitude is `mantissa * 2^exponent` with an odd `mantissa`.
    if (exponent)
    {
        mantissa |= 1ULL << 52;
        exponent -= 1075;
    }
    else
        exponent = -1074;

    Int32 trailing_zeros = std::countr_zero(mantissa);
    mantissa >>= trailing_zeros;
    exponent += trailing_zeros;

    /// The magnitude as an integer multiplied by a power of ten: `mantissa * 2^exponent` if the exponent is not negative,
    /// otherwise `(mantissa * 5^-exponent) * 10^exponent`. The integer is calculated exactly: it has at most 767 digits.
    /// It is kept in base 10^9, the least significant limb first.
    constexpr UInt64 BASE = 1'000'000'000;
    UInt32 limbs[88];
    size_t size = 0;
    for (; mantissa; mantissa /= BASE)
    {
        limbs[size] = static_cast<UInt32>(mantissa % BASE);
        ++size;
    }

    auto multiply = [&](UInt64 factor)
    {
        UInt64 carry = 0;
        for (size_t i = 0; i < size; ++i)
        {
            UInt64 product = limbs[i] * factor + carry;
            limbs[i] = static_cast<UInt32>(product % BASE);
            carry = product / BASE;
        }
        for (; carry; carry /= BASE)
        {
            limbs[size] = static_cast<UInt32>(carry % BASE);
            ++size;
        }
    };

    Int32 decimal_exponent = 0;
    if (exponent >= 0)
    {
        for (; exponent >= 29; exponent -= 29)
            multiply(1ULL << 29);
        if (exponent)
            multiply(1ULL << exponent);
    }
    else
    {
        static constexpr UInt32 powers_of_five[] = {1, 5, 25, 125, 625, 3125, 15625, 78125, 390625, 1953125, 9765625, 48828125, 244140625};
        decimal_exponent = exponent;
        Int32 power = -exponent;
        for (; power >= 13; power -= 13)
            multiply(1'220'703'125); /// 5^13
        if (power)
            multiply(powers_of_five[power]);
    }

    /// The digits of the two most significant limbs (more than `PRECISION` digits if the integer has that many).
    char digits[18];
    size_t digits_size = 0;
    /// The mantissa is not zero (a zero has returned above, and without its trailing zeros it is odd), so there is a limb.
    /// The analyzer does not know that the shift by `std::countr_zero` leaves a non-zero number.
    for (UInt32 limb = limbs[size - 1]; limb; limb /= 10) /// NOLINT(clang-analyzer-core.uninitialized.Assign): see above.
    {
        digits[digits_size] = static_cast<char>('0' + limb % 10);
        ++digits_size;
    }
    std::reverse(digits, digits + digits_size);

    /// The decimal exponent of the first digit.
    Int32 first_exponent = static_cast<Int32>(digits_size + 9 * (size - 1)) - 1 + decimal_exponent;

    if (size > 1)
    {
        UInt32 limb = limbs[size - 2];
        for (size_t i = 9; i > 0; --i)
        {
            digits[digits_size + i - 1] = static_cast<char>('0' + limb % 10);
            limb /= 10;
        }
        digits_size += 9;
    }

    char result[PRECISION];
    for (size_t i = 0; i < PRECISION; ++i)
        result[i] = i < digits_size ? digits[i] : '0';

    if (digits_size > PRECISION)
    {
        /// Are there nonzero digits after the digit that follows the last one that remains?
        bool has_more = false;
        for (size_t i = PRECISION + 1; i < digits_size; ++i)
            has_more |= digits[i] != '0';
        for (size_t i = 0; i + 2 < size; ++i)
            has_more |= limbs[i] != 0;

        char next = digits[PRECISION];
        if (next > '5' || (next == '5' && (has_more || (result[PRECISION - 1] - '0') % 2)))
        {
            size_t i = PRECISION;
            while (i > 0 && result[i - 1] == '9')
            {
                --i;
                result[i] = '0';
            }
            if (i > 0)
                ++result[i - 1];
            else
            {
                result[0] = '1';
                ++first_exponent;
            }
        }
    }

    size_t result_size = PRECISION;
    while (result_size > 1 && result[result_size - 1] == '0')
        --result_size;

    if (first_exponent < -4 || first_exponent >= static_cast<Int32>(PRECISION))
    {
        out += result[0];
        if (result_size > 1)
        {
            out += '.';
            out.append(result + 1, result_size - 1);
        }
        out += 'e';
        out += first_exponent < 0 ? '-' : '+';
        /// At least two digits.
        UInt32 magnitude = first_exponent < 0 ? -first_exponent : first_exponent;
        if (magnitude >= 100)
            out += static_cast<char>('0' + magnitude / 100);
        out += static_cast<char>('0' + magnitude / 10 % 10);
        out += static_cast<char>('0' + magnitude % 10);
    }
    else if (first_exponent >= 0)
    {
        size_t integer_size = first_exponent + 1;
        out.append(result, integer_size);
        if (result_size > integer_size)
        {
            out += '.';
            out.append(result + integer_size, result_size - integer_size);
        }
    }
    else
    {
        out += "0.";
        out.append(-first_exponent - 1, '0');
        out.append(result, result_size);
    }
}

void writeCoordinates(const Point & point, String & out)
{
    writeNumber(point.x, out);
    out += ',';
    writeNumber(point.y, out);
}

/// `<NAME points="x,y x,y" style="STYLE"/>`
void writePoints(PointsView points, std::string_view name, std::string_view style, std::string_view style_suffix, String & out)
{
    out += '<';
    out += name;
    out += " points=\"";
    for (size_t i = 0; i < points.size(); ++i)
    {
        if (i)
            out += ' ';
        writeCoordinates(points[i], out);
    }
    out += "\" style=\"";
    out += style;
    out += style_suffix;
    out += "\"/>";
}

/// A ring as a part of a path: `M x,y L x,y L x,y`
void writePath(PointsView points, String & out)
{
    for (size_t i = 0; i < points.size(); ++i)
    {
        out += i ? " L " : "M ";
        writeCoordinates(points[i], out);
    }
}

}


void writeNumberAsStream(Float64 value, String & out)
{
    writeNumber(value, out);
}

void writeSVG(const Point & point, std::string_view style, String & out)
{
    out += "<circle cx=\"";
    writeNumber(point.x, out);
    out += "\" cy=\"";
    writeNumber(point.y, out);
    out += R"(" r="5" style=")";
    out += style;
    out += "\"/>";
}

void writeSVG(const MultiPoint & multi_point, std::string_view style, String & out)
{
    for (const auto & point : multi_point)
        writeSVG(point, style, out);
}

void writeSVG(const LineString & line_string, std::string_view style, String & out)
{
    writePoints(line_string, "polyline", style, ";fill:none", out);
}

void writeSVG(const MultiLineString & multi_line_string, std::string_view style, String & out)
{
    for (const auto & line_string : multi_line_string)
        writeSVG(line_string, style, out);
}

void writeSVG(const Ring & ring, std::string_view style, String & out)
{
    writePoints(ring, "polygon", style, "", out);
}

void writeSVG(const Polygon & polygon, std::string_view style, String & out)
{
    out += R"(<g fill-rule="evenodd"><path d=")";
    writePath(polygon.outer, out);
    for (const auto & ring : polygon.inners)
        writePath(ring, out);
    out += " z \" style=\"";
    out += style;
    out += "\"/></g>";
}

void writeSVG(const MultiPolygon & multi_polygon, std::string_view style, String & out)
{
    for (const auto & polygon : multi_polygon)
        writeSVG(polygon, style, out);
}

}
