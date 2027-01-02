#include <IO/WriteHelpers.h>
#include <Formats/FormatSettings.h>
#include <base/DecomposedFloat.h>
#include <Common/ByteSetLookup.h>
#include <Common/Hex.h>
#include <Common/formatIPv6.h>
#include <Common/NaNUtils.h>

#include <zmij.h>

#include <algorithm>
#include <bit>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

template <typename IteratorSrc, typename IteratorDst>
void formatHex(IteratorSrc src, IteratorDst dst, size_t num_bytes)
{
    size_t src_pos = 0;
    size_t dst_pos = 0;
    for (; src_pos < num_bytes; ++src_pos)
    {
        writeHexByteLowercase(src[src_pos], &dst[dst_pos]);
        dst_pos += 2;
    }
}

std::array<char, 36> formatUUID(const UUID & uuid)
{
    std::array<char, 36> dst{};
    auto * dst_ptr = dst.data();

#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    const auto * src_ptr = reinterpret_cast<const UInt8 *>(&uuid);
    const std::reverse_iterator<const UInt8 *> src(src_ptr + 16);
#else
    const auto * src = reinterpret_cast<const UInt8 *>(&uuid);
#endif
    formatHex(src + 8, dst_ptr, 4);
    dst[8] = '-';
    formatHex(src + 12, dst_ptr + 9, 2);
    dst[13] = '-';
    formatHex(src + 14, dst_ptr + 14, 2);
    dst[18] = '-';
    formatHex(src, dst_ptr + 19, 2);
    dst[23] = '-';
    formatHex(src + 2, dst_ptr + 24, 6);

    return dst;
}

void writeIPv4Text(const IPv4 & ip, WriteBuffer & buf)
{
    std::string_view text = oneByteToString(static_cast<UInt8>(ip >> 24));
    buf.write(text.data(), text.size());
    buf.write('.');
    text = oneByteToString(static_cast<UInt8>(ip >> 16));
    buf.write(text.data(), text.size());
    buf.write('.');
    text = oneByteToString(static_cast<UInt8>(ip >> 8));
    buf.write(text.data(), text.size());
    buf.write('.');
    text = oneByteToString(static_cast<UInt8>(ip));
    buf.write(text.data(), text.size());
}

void writeIPv6Text(const IPv6 & ip, WriteBuffer & buf)
{
    char addr[IPV6_MAX_TEXT_LENGTH] {};
    char * paddr = addr;

    formatIPv6(reinterpret_cast<const unsigned char *>(&ip), paddr);
    buf.write(addr, paddr - addr);
}

void writeException(const Exception & e, WriteBuffer & buf, bool with_stack_trace)
{
    writeBinaryLittleEndian(e.code(), buf);
    writeBinary(String(e.name()), buf);
    writeBinary(e.displayText() + getExtraExceptionInfo(e), buf);

    if (with_stack_trace)
        writeBinary(e.getStackTraceString(), buf);
    else
        writeBinary(String(), buf);

    bool has_nested = false;
    writeBinary(has_nested, buf);
}


/// The same, but quotes apply only if there are characters that do not match the identifier without quotes
/// Names inside data type names do not use this list, see `writeProbablyBackQuotedStringInTypeName`.
template <typename F>
static inline void writeProbablyQuotedStringImpl(std::string_view s, WriteBuffer & buf, F && write_quoted_string)
{
    /// These are valid identifiers but are problematic if present unquoted in SQL query
    /// because they are keywords that the parser interprets as clause starters or modifiers,
    /// causing the formatted AST to fail parsing back.
    auto isCaseInsensitiveEqual = [](std::string_view a, std::string_view b)
    {
        return a.size() == b.size()
            && 0 == strncasecmp(a.data(), b.data(), a.size()); // NOLINT(bugprone-suspicious-stringview-data-usage)
    };

    /// These are valid identifiers that the parser reads back as a literal instead of an identifier:
    /// `ParserNumber` hands a bare word to `strtod`, which accepts `inf`, `infinity` and `nan`, and
    /// `true`/`false` are parsed as `Bool` literals. (`null` is already rejected by
    /// `isValidIdentifier`.) Left unquoted, a reference to a column with such a name silently turns
    /// into a constant: a table with a column named `inf` has `ORDER BY inf` written to its
    /// metadata, and the next server start fails to load it with `Sorting key cannot contain
    /// constants`.
    auto isParsedAsLiteral = [&](std::string_view identifier)
    {
        return isCaseInsensitiveEqual(identifier, "inf")
            || isCaseInsensitiveEqual(identifier, "infinity")
            || isCaseInsensitiveEqual(identifier, "nan")
            || isCaseInsensitiveEqual(identifier, "true")
            || isCaseInsensitiveEqual(identifier, "false");
    };

    if (isValidIdentifier(s)
        && !isParsedAsLiteral(s)
        && !isCaseInsensitiveEqual(s, "distinct")
        && !isCaseInsensitiveEqual(s, "all")
        /// The parser can consume a bare `SOME` as the array-quantifier keyword, which rewrites the
        /// node at parse time, so a function of that name has to stay quoted to survive a re-parse.
        && !isCaseInsensitiveEqual(s, "some")
        && !isCaseInsensitiveEqual(s, "table")
        /// SELECT unquoted as an identifier would be re-parsed as the SELECT keyword and produce a
        /// different AST, e.g. arrayElement(Identifier("SELECT"), x) formats as SELECT[x], which
        /// re-parses as a subquery (SELECT [x]) with a different structure.
        && !isCaseInsensitiveEqual(s, "select")
        /// CUBE and ROLLUP are parsed as GROUP BY modifiers when left unquoted, so identifiers
        /// with these names must stay quoted to survive formatting and re-parsing.
        && !isCaseInsensitiveEqual(s, "cube")
        && !isCaseInsensitiveEqual(s, "rollup")
        /// RECURSIVE is parsed as the WITH RECURSIVE keyword when left unquoted, so a CTE named
        /// `recursive` must stay quoted to survive formatting and re-parsing.
        && !isCaseInsensitiveEqual(s, "recursive")
        /// These keywords cause parsing ambiguity when used as function or identifier names
        /// because the parser consumes them as clause-starting keywords.
        && !isCaseInsensitiveEqual(s, "from")
        && !isCaseInsensitiveEqual(s, "top")
        && !isCaseInsensitiveEqual(s, "values")
        /// Parsed as unary NOT operator
        && !isCaseInsensitiveEqual(s, "not")
        /// `CAST(as AS T)` fails to parse
        && !isCaseInsensitiveEqual(s, "as")
        /// `interval AS DAY` parses as INTERVAL literal
        && !isCaseInsensitiveEqual(s, "interval")
        /// `EXCEPT strict` parses as EXCEPT STRICT modifier
        && !isCaseInsensitiveEqual(s, "strict")
        /// `SYSTEM FLUSH LOGS on` parses as the start of `ON CLUSTER`
        && !isCaseInsensitiveEqual(s, "on"))
    {
        writeString(s, buf);
    }
    else
        write_quoted_string(s, buf);
}

void writeProbablyBackQuotedString(std::string_view s, WriteBuffer & buf)
{
    writeProbablyQuotedStringImpl(s, buf, [](std::string_view s_, WriteBuffer & buf_) { writeBackQuotedString(s_, buf_); });
}

void writeProbablyBackQuotedStringInTypeName(std::string_view s, WriteBuffer & buf)
{
    /// Data type names are persisted: `Variant` orders its alternatives by their names and names
    /// their streams in data parts after them, and `Dynamic` writes the names of its types to the
    /// data. Quoting one more name here renames the type and breaks reading data written before, so
    /// unlike the list in `writeProbablyQuotedStringImpl` used to format queries, this list is frozen
    /// at the names quoted by 26.10.
    static constexpr std::string_view quoted_names[] = {
        "inf", "infinity", "nan", "true", "false", "distinct", "all", "some",
        "table", "select", "cube", "rollup", "recursive", "from", "top", "values"};

    auto is_quoted_name = [&](std::string_view name)
    {
        return s.size() == name.size()
            && 0 == strncasecmp(s.data(), name.data(), s.size()); // NOLINT(bugprone-suspicious-stringview-data-usage)
    };

    if (isValidIdentifier(s) && std::ranges::none_of(quoted_names, is_quoted_name))
        writeString(s, buf);
    else
        writeBackQuotedString(s, buf);
}

void writeProbablyDoubleQuotedString(std::string_view s, WriteBuffer & buf)
{
    writeProbablyQuotedStringImpl(s, buf, [](std::string_view s_, WriteBuffer & buf_) { writeDoubleQuotedString(s_, buf_); });
}

void writeProbablyDoubleQuotedStringPostgreSQL(std::string_view s, WriteBuffer & buf)
{
    writeProbablyQuotedStringImpl(s, buf, [](std::string_view s_, WriteBuffer & buf_) { writeDoubleQuotedStringPostgreSQL(s_, buf_); });
}

void writeProbablyBackQuotedStringMySQL(std::string_view s, WriteBuffer & buf)
{
    writeProbablyQuotedStringImpl(s, buf, [](std::string_view s_, WriteBuffer & buf_) { writeBackQuotedStringMySQL(s_, buf_); });
}

void writeProbablyBackQuotedStringSQLite(std::string_view s, WriteBuffer & buf)
{
    writeProbablyQuotedStringImpl(s, buf, [](std::string_view s_, WriteBuffer & buf_) { writeBackQuotedStringSQLite(s_, buf_); });
}

void writePointerHex(const void * ptr, WriteBuffer & buf)
{
    writeString("0x", buf);
    char hex_str[2 * sizeof(ptr)];
    writeHexUIntLowercase(reinterpret_cast<uintptr_t>(ptr), hex_str);
    buf.write(hex_str, 2 * sizeof(ptr));
}

String fourSpaceIndent(size_t indent)
{
    return std::string(indent * 4, ' ');
}

namespace
{
/// When a floating-point number is an integer but its exponent exceeds the mantissa
/// width, the ULP (unit in the last place) is greater than 1. This means multiple
/// integers map to the same float. For example, Float32 with exp=25 has ULP=4, so
/// the floats are ..., 33554444, 33554448, 33554452, ...
///
/// A simple cast to integer (itoa) gives the exact value (e.g. 33554448), but
/// shortest-representation algorithms like dragonbox prefer "rounder" decimals
/// (e.g. 33554450) — values with more trailing zeros — as long as they round-trip
/// to the same float.
///
/// The two functions below (Float32 and Float64 variants) find the "roundest"
/// integer within the valid range centered on the exact value. They try powers
/// of 10 from largest to smallest, checking if a multiple of that power falls
/// within the range where any decimal rounds back to the same float.
///
/// The valid range is [exact - half_ulp_lower, exact + half_ulp_upper], where:
///
///   - For most floats, half_ulp_lower == half_ulp_upper == ULP/2.
///
///   - At power-of-2 boundaries (mantissa == 0), the previous float has a smaller
///     exponent, so the gap on the lower side is half the gap on the upper side.
///     Example: for 2^25 = 33554432 (Float32, exp=25, mantissa=0):
///       - Next float: 33554436 (gap = 4 = ULP)
///       - Previous float: 33554430 (gap = 2 = ULP/2, because it's in exp=24 territory)
///       - half_ulp_upper = 2, half_ulp_lower = 1
///
///   - IEEE 754 round-to-nearest-even tie-breaking: at the boundary midpoint, the
///     float with even mantissa "wins". Even mantissa → boundaries are inclusive;
///     odd mantissa → boundaries are exclusive.
///
/// The boundary condition is folded into the half_ulp values by subtracting 1
/// for odd mantissa. This turns "d < h || (d == h && inclusive)" into "d <= h_adj",
/// eliminating a parameter and multiple branches per power-of-10 check.
///
/// Try rounding v (positive) to the nearest multiple of compile-time constant p
/// that falls within [v - lo, v + hi]. If a candidate is found, writes it via
/// itoa to `buffer`, stores the total length (from `start`) in `result`, and
/// returns true. Returns false if neither the lower nor upper multiple is in range.
///
/// When rem == 0, v is already a multiple of p — down_ok is trivially true
/// (distance 0 <= lo), so the function returns v unchanged. No special case needed.
template <auto p, typename IntType>
ALWAYS_INLINE inline bool tryRoundToShortest(IntType v, IntType lo, IntType hi, char * buffer, const char * start, size_t & result)
{
    IntType rem = v % p;
    IntType d_up = p - rem;
    bool down_ok = rem <= lo;
    bool up_ok = d_up <= hi;
    if (down_ok | up_ok)
    {
        /// Prefer "up" when it's in range AND (down is not in range OR up is strictly closer).
        /// When equidistant (rem == d_up), prefer down (closer to zero).
        bool prefer_up = up_ok & (!down_ok | (d_up < rem));
        result = itoa(prefer_up ? v + d_up : v - rem, buffer) - start;
        return true;
    }
    return false;
}

}

namespace detail
{

/// Float32 variant: exp 25-30, shift = exp - 23 (2..7), half_ulp 2..64.
///   shift=2:    % 10 only
///   shift=3..6: % 100, fallback % 10
///   shift=7:    % 1000, fallback % 100
///
/// Verified: exhaustive check of all ~4.3 billion Float32 values (positive
/// and negative) confirms exact match with dragonbox output.
NO_INLINE size_t writeFloatTextFastPathFloat32Rounded(Float32 f32, int16_t exp, char * buffer)
{
    UInt32 bits = 0;
    memcpy(&bits, &f32, sizeof(bits));
    UInt32 mantissa = bits & 0x7FFFFFu;

    Int32 shift = exp - 23;
    UInt32 half_ulp = UInt32(1) << (shift - 1);

    /// At power-of-2 boundaries (mantissa == 0), the previous float has a smaller
    /// exponent, so the lower half of the valid range is narrower.
    UInt32 half_ulp_lower = (mantissa == 0) ? (half_ulp >> 1) : half_ulp;

    /// Fold the inclusive/exclusive boundary into the half_ulp values:
    /// even mantissa → inclusive boundaries → no adjustment;
    /// odd mantissa → exclusive boundaries → subtract 1, turning < into <=.
    UInt32 adj = mantissa & 1;
    UInt32 lo = half_ulp_lower - adj;
    UInt32 hi = half_ulp - adj;

    /// Handle negative floats (e.g. BFloat16) by writing the sign, then
    /// rounding the absolute value.
    Int32 raw = Int32(f32);
    char * start = buffer;
    if (raw < 0)
    {
        *buffer = '-';
        ++buffer;
        raw = -raw;
    }
    UInt32 v = static_cast<UInt32>(raw);

    chassert(shift >= 2 && shift <= 7);

    size_t result = 0;
    if (shift >= 7 && tryRoundToShortest<1000>(v, lo, hi, buffer, start, result)) return result;
    if (shift >= 3 && tryRoundToShortest<100>(v, lo, hi, buffer, start, result)) return result;
    if (tryRoundToShortest<10>(v, lo, hi, buffer, start, result)) return result;

    return itoa(v, buffer) - start;
}

/// Float64 variant: exp 54-62, shift = exp - 52 (2..10), half_ulp 2..512.
///   shift=2:     % 10 only
///   shift=3..6:  % 100, fallback % 10
///   shift=7..9:  % 1000, fallback % 100, fallback % 10
///   shift=10:    % 10000, fallback % 1000, fallback % 100, fallback % 10
///
/// Verified: 10 billion random Float64 samples (500M per exponent, exp 53-62,
/// both positive and negative) plus all power-of-2 boundaries and their
/// neighbors — zero mismatches with dragonbox. Exhaustive check is infeasible
/// for Float64 (2^62 values in range).
NO_INLINE size_t writeFloatTextFastPathFloat64Rounded(Float64 f64, int16_t exp, char * buffer)
{
    UInt64 bits = 0;
    memcpy(&bits, &f64, sizeof(bits));
    UInt64 mantissa = bits & ((1ULL << 52) - 1);

    Int32 shift = exp - 52;
    UInt64 half_ulp = UInt64(1) << (shift - 1);

    /// At power-of-2 boundaries (mantissa == 0), the lower half of the valid range is narrower.
    UInt64 half_ulp_lower = (mantissa == 0) ? (half_ulp >> 1) : half_ulp;

    /// Fold the inclusive/exclusive boundary into the half_ulp values.
    UInt64 adj = mantissa & 1;
    UInt64 lo = half_ulp_lower - adj;
    UInt64 hi = half_ulp - adj;

    /// Handle negative values: write sign, then round the absolute value.
    Int64 raw = Int64(f64);
    char * start = buffer;
    if (raw < 0)
    {
        *buffer = '-';
        ++buffer;
        raw = -raw;
    }
    UInt64 v = static_cast<UInt64>(raw);

    chassert(shift >= 2 && shift <= 10);

    size_t result = 0;
    if (shift >= 10 && tryRoundToShortest<10000>(v, lo, hi, buffer, start, result)) return result;
    if (shift >= 7 && tryRoundToShortest<1000>(v, lo, hi, buffer, start, result)) return result;
    if (shift >= 3 && tryRoundToShortest<100>(v, lo, hi, buffer, start, result)) return result;
    if (tryRoundToShortest<10>(v, lo, hi, buffer, start, result)) return result;

    return itoa(v, buffer) - start;
}

char * writeIntegerFloatText(Int64 x, char * buffer)
{
    return itoa(x, buffer);
}

char * writeIntegerFloatText(Int32 x, char * buffer)
{
    return itoa(x, buffer);
}

char * writeShortestFloatText(Float64 x, char * buffer)
{
    return zmij::detail::write(buffer, x);
}

char * writeShortestFloatText(Float32 x, char * buffer)
{
    return zmij::detail::write(buffer, x);
}

template <typename T>
requires is_floating_point<T>
void writeFloatTextThroughStackBuffer(T x, WriteBuffer & buf, bool force_decimal_point)
{
    DoubleConverter<false>::BufferType buffer;
    size_t result = writeFloatTextFastPath(x, buffer, force_decimal_point);
    buf.write(buffer, result);
}

template void writeFloatTextThroughStackBuffer(Float64 x, WriteBuffer & buf, bool force_decimal_point);
template void writeFloatTextThroughStackBuffer(Float32 x, WriteBuffer & buf, bool force_decimal_point);
template void writeFloatTextThroughStackBuffer(BFloat16 x, WriteBuffer & buf, bool force_decimal_point);

}

namespace
{

/// The number of '0' at the end of the `size` digits at `digits`, eight at a time.
size_t countTrailingZeroDigits(const char * digits, size_t size)
{
    size_t rest = size;
    while (rest >= 8)
    {
        UInt64 word = 0;
        memcpy(&word, digits + rest - 8, 8);
        word ^= 0x3030303030303030ULL;
        if (word)
        {
            /// The last digit is the most significant byte of the word on little-endian, the least on big-endian.
            if constexpr (std::endian::native == std::endian::little)
                return size - rest + std::countl_zero(word) / 8;
            else
                return size - rest + std::countr_zero(word) / 8;
        }
        rest -= 8;
    }
    while (rest > 0 && digits[rest - 1] == '0')
        --rest;
    return size - rest;
}

UInt32 countTrailingZeroBits(const UInt128 & value)
{
    if (UInt64 low = value.items[UInt128::_impl::little(0)])
        return std::countr_zero(low);
    return 64 + std::countr_zero(value.items[UInt128::_impl::little(1)]);
}

/// The digits are copied this many bytes at a time, which takes a few vector moves rather than a call: the bytes after
/// the digits are not part of the text, and the next write overwrites them.
template <typename T>
constexpr size_t wide_decimal_digits_chunk = (max_int_width<make_unsigned_t<T>> + 15) / 16 * 16;

/// The longest fractional field: the longest fixed fractional length that `writeText` accepts.
template <typename T>
constexpr size_t max_wide_decimal_fractional_length
    = sizeof(T) > sizeof(UInt256) ? std::numeric_limits<UInt512>::digits10 : std::numeric_limits<UInt256>::digits10;

/// The sign, the whole digits, the point, and the longest fractional field or a whole chunk of digits.
template <typename T>
constexpr size_t max_wide_decimal_text_length
    = 3 + max_int_width<make_unsigned_t<T>> + std::max(wide_decimal_digits_chunk<T>, max_wide_decimal_fractional_length<T>);

/// Writes at most `max_wide_decimal_text_length<T>` bytes from `p`, and returns the end of the text.
template <typename T>
char * writeWideDecimalTextImpl(const T & value, UInt32 scale, bool negative, char * p, bool trailing_zeros,
                                bool fixed_fractional_length, UInt32 fractional_length, bool force_decimal_point)
{
    using U = make_unsigned_t<T>;
    constexpr size_t chunk = wide_decimal_digits_chunk<T>;

    /// Not `-value`: the minimum has no positive counterpart, and only `U` holds its magnitude.
    const U magnitude = value < 0 ? static_cast<U>(-(value + 1)) + 1 : static_cast<U>(value);

    *p = '-';
    p += negative;

    if constexpr (std::is_same_v<T, Int128>)
    {
        /// The fractional part can only be zero when the lowest `scale` bits are, as 10^scale is a multiple of 2^scale.
        /// That is the case of whole numbers, which one division tells apart, and whose whole part is shorter to convert.
        /// Only for `Decimal128`: for the wider types, converting all the digits is faster than that division.
        if (scale && countTrailingZeroBits(magnitude) >= scale)
        {
            const U multiplier = static_cast<U>(DecimalUtils::scaleMultiplier<T>(scale));
            /// The multiplier of a scale above 19 takes more than 64 bits, and the division by it is a loop over the bits
            /// of the quotient. Two divisions by multipliers of 64 bits give the same quotient (see
            /// `DecimalUtils::getWholePart`).
            const U whole = DecimalUtils::hasWideMultiplier128(scale)
                ? magnitude / static_cast<U>(DecimalUtils::scaleMultiplier<T>(DecimalUtils::max_scale_of_64_bit_multiplier))
                    / static_cast<U>(DecimalUtils::scaleMultiplier<T>(scale - DecimalUtils::max_scale_of_64_bit_multiplier))
                : magnitude / multiplier;
            if (whole * multiplier == magnitude)
            {
                p = itoa(whole, p);
                if (trailing_zeros)
                {
                    *p = '.';
                    ++p;
                    const size_t length = fixed_fractional_length ? fractional_length : scale;
                    memset(p, '0', length);
                    return p + length;
                }
                *p = '.';
                return p + (force_decimal_point ? 1 : 0);
            }
        }
    }

    /// The chunks below read past the digits: those bytes are copied, but never become part of the text.
    char digits[max_int_width<U> + chunk];
    const size_t length = static_cast<size_t>(itoa(magnitude, digits) - digits);

    /// The fractional field is `fraction_digits` digits from `fraction`, after the leading zeros of a value that has
    /// fewer digits than the scale: all its digits, and a whole part of zero.
    const char * fraction = digits;
    size_t fraction_digits = length;
    if (length > scale)
    {
        memcpy(p, digits, chunk);
        p += length - scale;
        fraction = digits + length - scale;
        fraction_digits = scale;
    }
    else
    {
        *p = '0';
        ++p;
    }

    const size_t trailing = countTrailingZeroDigits(fraction, fraction_digits);
    if (trailing < fraction_digits || trailing_zeros)
    {
        *p = '.';
        ++p;
        memset(p, '0', chunk);
        memcpy(p + scale - fraction_digits, fraction, chunk);
        if (fixed_fractional_length)
        {
            /// Not shorter than the scale: `writeText` has rounded the value to it.
            if (fractional_length > scale)
                memset(p + scale, '0', fractional_length - scale);
            return p + fractional_length;
        }
        return p + (trailing_zeros ? scale : scale - trailing);
    }

    *p = '.';
    return p + (force_decimal_point ? 1 : 0);
}

}

namespace detail
{

template <typename T>
void writeWideDecimalText(const T & value, UInt32 scale, bool negative, WriteBuffer & ostr, bool trailing_zeros,
                          bool fixed_fractional_length, UInt32 fractional_length, bool force_decimal_point)
{
    constexpr size_t max_length = max_wide_decimal_text_length<T>;
    if (likely(ostr.available() >= max_length))
    {
        ostr.position() = writeWideDecimalTextImpl(
            value, scale, negative, ostr.position(), trailing_zeros, fixed_fractional_length, fractional_length, force_decimal_point);
        return;
    }

    char buf[max_length];
    char * end = writeWideDecimalTextImpl(
        value, scale, negative, buf, trailing_zeros, fixed_fractional_length, fractional_length, force_decimal_point);
    ostr.write(buf, end - buf);
}

template void writeWideDecimalText(const Int128 & value, UInt32 scale, bool negative, WriteBuffer & ostr,
                                   bool trailing_zeros, bool fixed_fractional_length, UInt32 fractional_length,
                                   bool force_decimal_point);
template void writeWideDecimalText(const Int256 & value, UInt32 scale, bool negative, WriteBuffer & ostr,
                                   bool trailing_zeros, bool fixed_fractional_length, UInt32 fractional_length,
                                   bool force_decimal_point);
template void writeWideDecimalText(const Int512 & value, UInt32 scale, bool negative, WriteBuffer & ostr,
                                   bool trailing_zeros, bool fixed_fractional_length, UInt32 fractional_length,
                                   bool force_decimal_point);

}

template <typename T>
requires is_floating_point<T>
void writeFloatText(T x, WriteBuffer & buf, const FormatSettings & settings, bool force_decimal_point)
{
    /// `force_decimal_point` is deliberately a separate parameter rather than read from `settings`
    /// here: JSON output routes floats through this overload too (via `writeJSONNumber`) and must
    /// not force a trailing point, otherwise a bare `1.` would be an invalid JSON number.
    if (settings.float_precision == 0 || !isFinite(x))
    {
        /// Special values (`inf`/`nan`) never receive a decimal point; the fast path applies
        /// `force_decimal_point` only to bare-integer representations of finite values.
        writeFloatText(x, buf, force_decimal_point);
        return;
    }

    using Converter = double_conversion::DoubleToStringConverter;
    const int max_fixed_digits = Converter::kMaxFixedDigitsAfterPoint;
    if (settings.float_precision > static_cast<UInt64>(max_fixed_digits))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Too high precision requested for Float, must not be more than {}, got {}",
            max_fixed_digits, settings.float_precision);

    /// Writes the chosen representation and, when requested, appends a trailing decimal point if it
    /// is a bare integer (no '.', exponent or inf/nan). Scientific-notation fallbacks are left as-is.
    auto write_representation = [&](const char * data, size_t len)
    {
        buf.write(data, len);
        if (force_decimal_point
            && find_first_symbols<'.', 'e', 'E'>(data, data + len) == data + len)
            writeChar('.', buf);
    };

    /// First compute the default shortest round-trip representation.
    /// If it already has fewer or equal decimal places than requested, use it directly
    /// to avoid introducing floating-point artefacts from ToFixed.
    char default_buf[64];
    const size_t default_len = writeFloatTextFastPath(x, default_buf, /* force_decimal_point= */ false);

    /// Count decimal places in the default representation. Scientific notation (containing 'e'/'E') gets default_decimals = -1.
    /// It is emitted as-is only as a fallback: when ToFixed fails (magnitude too large) or rounds the value to +/-0.
    int default_decimals = -1;
    if (!memchr(default_buf, 'e', default_len) && !memchr(default_buf, 'E', default_len))
    {
        const char * dot = static_cast<const char *>(memchr(default_buf, '.', default_len));
        default_decimals = dot ? static_cast<int>(default_buf + default_len - dot - 1) : 0;
    }

    /// For fixed-notation defaults with few enough decimal places, use them directly.
    if (default_decimals >= 0 && default_decimals <= static_cast<int>(settings.float_precision))
    {
        write_representation(default_buf, default_len);
        return;
    }

    /// Otherwise use ToFixed to produce a fixed-notation form with the requested precision.
    /// ToFixed returns false for values with large magnitude; use the default in that case.
    DoubleConverter<false>::BufferType buffer;
    double_conversion::StringBuilder builder{buffer, sizeof(buffer)};
    if (!DoubleConverter<false>::instance().ToFixed(static_cast<double>(x), static_cast<int>(settings.float_precision), &builder))
    {
        write_representation(default_buf, default_len);
        return;
    }

    /// Strip trailing zeros after the decimal point (and the point itself if unneeded).
    int len = builder.position();
    const char * dot = static_cast<const char *>(memchr(buffer, '.', len));
    if (dot)
    {
        int decimal_pos = static_cast<int>(dot - buffer);
        while (len > decimal_pos + 1 && buffer[len - 1] == '0')
            --len;
        if (len == decimal_pos + 1)
            --len;
    }

    /// For values in scientific notation (e.g. 1.23e-20) that ToFixed rounds to ±0 at
    /// the requested precision, fall back to the default representation to avoid
    /// silently discarding information.
    if (default_decimals < 0)
    {
        int non_sign = (buffer[0] == '-') ? 1 : 0;
        if (len - non_sign == 1 && buffer[non_sign] == '0')
        {
            write_representation(default_buf, default_len);
            return;
        }
    }

    write_representation(buffer, static_cast<size_t>(len));
}

template void writeFloatText(Float64 x, WriteBuffer & buf, const FormatSettings & settings, bool force_decimal_point);
template void writeFloatText(Float32 x, WriteBuffer & buf, const FormatSettings & settings, bool force_decimal_point);
template void writeFloatText(BFloat16 x, WriteBuffer & buf, const FormatSettings & settings, bool force_decimal_point);

namespace
{

/// A byte in the set never gets copied verbatim; it always reaches the switch in `writeJSONString`.
/// 0xE2 is in the set because it leads U+2028 and U+2029: a bulk copy would swallow the lead byte and
/// emit the sequence raw. Their continuation bytes need not be, being written unchanged either way.
constexpr auto json_string_stop_sets = []
{
    constexpr auto escaped = [](char c) { return static_cast<UInt8>(c) <= 0x1F || c == '"' || c == '\\' || static_cast<UInt8>(c) == 0xE2; };
    return std::array<ByteSetLookup, 2>{
        ByteSetLookup::fromPredicate(escaped), ByteSetLookup::fromPredicate([escaped](char c) { return escaped(c) || c == '/'; })};
}();

}

void writeJSONString(const char * begin, const char * end, WriteBuffer & buf, const FormatSettings & settings)
{
    writeJSONStringWithSlashEscaping(begin, end, buf, settings.json.escape_forward_slashes);
}

void writeJSONStringWithSlashEscaping(const char * begin, const char * end, WriteBuffer & buf, bool escape_forward_slashes)
{
    const auto & stop = json_string_stop_sets[escape_forward_slashes];

    writeChar('"', buf);

    const char * it = begin;

    while (true)
    {
        const char * run_end = stop.find<true>(it, end);

        if (run_end != it)
        {
            buf.write(it, static_cast<size_t>(run_end - it));
            it = run_end;
        }

        if (it == end)
            break;

        switch (*it)
        {
            case '\b':
                buf.write("\\b", 2);
                break;
            case '\f':
                buf.write("\\f", 2);
                break;
            case '\n':
                buf.write("\\n", 2);
                break;
            case '\r':
                buf.write("\\r", 2);
                break;
            case '\t':
                buf.write("\\t", 2);
                break;
            case '\\':
                buf.write("\\\\", 2);
                break;
            case '/':
                if (escape_forward_slashes)
                    buf.write("\\/", 2);
                else
                    writeChar('/', buf);
                break;
            case '"':
                buf.write("\\\"", 2);
                break;
            default:
                UInt8 c = *it;
                if (c <= 0x1F)
                {
                    /// Escaping of ASCII control characters.

                    UInt8 higher_half = c >> 4;
                    UInt8 lower_half = c & 0xF;

                    writeCString("\\u00", buf);
                    writeChar('0' + higher_half, buf);

                    if (lower_half <= 9)
                        writeChar('0' + lower_half, buf);
                    else
                        writeChar('A' + lower_half - 10, buf);
                }
                else if (end - it >= 3 && it[0] == '\xE2' && it[1] == '\x80' && (it[2] == '\xA8' || it[2] == '\xA9'))
                {
                    /// This is for compatibility with JavaScript, because unescaped line separators are prohibited in string literals,
                    ///  and these code points are alternative line separators.

                    if (it[2] == '\xA8')
                        writeCString("\\u2028", buf);
                    if (it[2] == '\xA9')
                        writeCString("\\u2029", buf);

                    /// Byte sequence is 3 bytes long. We have additional two bytes to skip.
                    it += 2;
                }
                else
                    writeChar(*it, buf);
        }

        ++it;
    }

    writeChar('"', buf);
}

}
