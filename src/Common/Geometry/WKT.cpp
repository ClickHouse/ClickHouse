#include <Common/Geometry/WKT.h>

#include <Common/Exception.h>

#include <fast_float/fast_float.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_TEXT;
}

namespace Geo
{

namespace
{

constexpr UInt64 maskOf(char c)
{
    return 1ULL << static_cast<UInt8>(c);
}

/// These characters separate tokens and are not tokens themselves. Other whitespace characters are parts of tokens.
constexpr UInt64 SPACES = maskOf(' ') | maskOf('\n') | maskOf('\t') | maskOf('\r');
/// Each of these characters is a token.
constexpr UInt64 PUNCTUATION = maskOf(',') | maskOf('(') | maskOf(')');

/// What a number can start with after its signs.
inline bool startsNumber(char c)
{
    return (c >= '0' && c <= '9') || c == '.';
}

/// `mask` is a set of characters with codes below 64.
inline bool isOneOf(char c, UInt64 mask)
{
    auto code = static_cast<UInt8>(c);
    return code < 64 && ((mask >> code) & 1);
}

/// `upper` consists of uppercase Latin letters. Only Latin letters are compared without regard to case.
bool equalsIgnoreCase(std::string_view token, std::string_view upper)
{
    if (token.size() != upper.size())
        return false;
    for (size_t i = 0; i < token.size(); ++i)
        if ((token[i] & ~0x20) != upper[i])
            return false;
    return true;
}

int hexDigit(char c)
{
    if (c >= '0' && c <= '9')
        return c - '0';
    char lower = static_cast<char>(c | 0x20);
    if (lower >= 'a' && lower <= 'f')
        return lower - 'a' + 10;
    return -1;
}

/// The exponent of the least significant bit of subnormal numbers.
constexpr Int64 MIN_EXPONENT = -1074;

/// A hexadecimal floating-point number: `digits` are after the prefix `0x`. Returns false if it is not accepted.
///
/// The reader of Boost.Geometry converts numbers with `strtod`. The conversion here gives the same result as `strtod` of musl,
/// including what it does at the edges of the range:
/// - a number that is too large is the infinity, but if its exponent is far above the range, it is rejected;
/// - a number that is rounded to zero is a zero, but if it is a power of two or its exponent is far below the range,
///   it is rejected;
/// - a subnormal number of which 31 bits remain is not always rounded to the nearest (see below).
bool parseHexadecimal(std::string_view digits, bool negative, Float64 & value)
{
    const char * p = digits.data();
    const char * token_end = p + digits.size();

    /// The significant digits (the ones after the leading zeros) of the mantissa: the first 8 of them,
    /// the next 16 of them aligned to the left, and whether there are nonzero digits after them.
    UInt32 head = 0;
    UInt64 tail = 0;
    bool sticky = false;
    Int64 significant_digits = 0;
    /// The number of significant digits before the point (negative if there are zeros between the point and them).
    Int64 point_position = 0;
    bool has_point = false;
    bool has_digits = false;

    for (; p != token_end && *p == '0'; ++p)
        has_digits = true;

    if (p != token_end && *p == '.')
    {
        has_point = true;
        for (++p; p != token_end && *p == '0'; ++p)
        {
            has_digits = true;
            --point_position;
        }
    }

    for (; p != token_end; ++p)
    {
        if (*p == '.')
        {
            if (has_point)
                return false;
            has_point = true;
            point_position = significant_digits;
            continue;
        }

        int digit = hexDigit(*p);
        if (digit < 0)
            break;

        has_digits = true;
        if (significant_digits < 8)
            head = head * 16 + digit;
        else if (significant_digits < 24)
            tail |= static_cast<UInt64>(digit) << (60 - 4 * (significant_digits - 8));
        else if (digit)
            sticky = true;
        ++significant_digits;
    }

    if (!has_digits)
        return false;
    if (!has_point)
        point_position = significant_digits;
    if (significant_digits > 0 && significant_digits < 8)
        head <<= 4 * (8 - significant_digits);

    Int64 exponent = 0;
    if (p != token_end)
    {
        if (*p != 'p' && *p != 'P')
            return false;
        ++p;
        bool negative_exponent = p != token_end && *p == '-';
        if (p != token_end && (*p == '-' || *p == '+'))
            ++p;
        if (p == token_end)
            return false;
        for (; p != token_end; ++p)
        {
            if (*p < '0' || *p > '9')
                return false;
            /// An exponent that does not fit is out of the range anyway.
            if (exponent < 1'000'000'000'000LL)
                exponent = exponent * 10 + (*p - '0');
        }
        if (negative_exponent)
            exponent = -exponent;
    }
    else if (digits.back() == 'e' || digits.back() == 'E')
    {
        /// Boost rejects every number that ends with `e`, even if `e` is a digit.
        return false;
    }

    if (head == 0)
    {
        value = negative ? -0.0 : 0.0;
        return true;
    }

    /// The number is `(head + tail / 2^64) * 2^exponent`.
    exponent += 4 * point_position - 32;

    /// The exponents out of this range are rejected. The lower bound is relative to the precision of `long double`,
    /// in which musl does the conversion.
    if (exponent > -MIN_EXPONENT || exponent < MIN_EXPONENT - 2 * std::numeric_limits<long double>::digits)
        return false;

    if (int shift = std::countl_zero(head))
    {
        head = (head << shift) | static_cast<UInt32>(tail >> (64 - shift));
        tail <<= shift;
        exponent -= shift;
    }

    /// The number of bits of the number that are above the least significant bit of `Float64` numbers of this magnitude.
    Int64 bits = std::clamp<Int64>(32 + exponent - MIN_EXPONENT, 0, 53);

    UInt64 mantissa = 0;
    if (bits >= 32)
    {
        /// Rounding to the nearest, ties to even.
        Int64 kept = bits - 32;
        mantissa = static_cast<UInt64>(head) << kept;
        if (kept)
            mantissa |= tail >> (64 - kept);
        UInt64 rest = tail << kept;
        bool more_than_half = (rest << 1) != 0 || sticky;
        if ((rest >> 63) && (more_than_half || (mantissa & 1)))
            ++mantissa;
        exponent -= kept;
    }
    else
    {
        /// Less than 32 bits remain of a subnormal number. Nonzero bits after `head` only make `head` odd,
        /// and then `head` is rounded. If 31 bits remain, an odd `head` is a tie, although the number is not.
        UInt64 odd_head = head | static_cast<UInt32>(tail != 0 || sticky);
        Int64 dropped = 32 - bits;
        UInt64 half = 1ULL << (dropped - 1);
        UInt64 rest = odd_head & (2 * half - 1);
        mantissa = odd_head >> dropped;
        if (rest > half || (rest == half && (mantissa & 1)))
            ++mantissa;
        exponent += dropped;
    }

    /// Rounded to zero.
    if (mantissa == 0)
        return false;

    Float64 magnitude = 0;
    if (exponent >= MIN_EXPONENT)
        magnitude = std::ldexp(static_cast<Float64>(mantissa), static_cast<int>(exponent));

    value = negative ? -magnitude : magnitude;
    return true;
}

/// Numbers that are not decimal: infinities, NaN and hexadecimal numbers.
bool parseSpecialNumber(std::string_view token, Float64 & value)
{
    bool negative = token[0] == '-';
    if (negative || token[0] == '+')
        token.remove_prefix(1);

    if (equalsIgnoreCase(token, "NAN"))
    {
        value = std::bit_cast<Float64>(negative ? 0xFFF8000000000000ULL : 0x7FF8000000000000ULL);
        return true;
    }

    if (equalsIgnoreCase(token, "INF") || equalsIgnoreCase(token, "INFINITY"))
    {
        value = negative ? -std::numeric_limits<Float64>::infinity() : std::numeric_limits<Float64>::infinity();
        return true;
    }

    if (token.size() > 2 && token[0] == '0' && (token[1] == 'x' || token[1] == 'X'))
        return parseHexadecimal(token.substr(2), negative, value);

    return false;
}


class Reader
{
public:
    explicit Reader(std::string_view wkt)
        : begin(wkt.data())
        , end(begin + wkt.size())
        , pos(begin)
    {
    }

    /// Reads the name of the geometry type and the tags after it. Returns false if the geometry is empty.
    bool readHeader(std::string_view name)
    {
        std::string_view token = peekToken();
        if (!equalsIgnoreCase(token, name))
            throwError("Should start with '" + String(name) + "'", ErrorPlace::Text);
        skipToken(token);
        return readTags();
    }

    /// Reads the tags after the name of a geometry type. Returns false if the geometry is empty.
    bool readTags()
    {
        bool has_empty = false;
        bool has_z = false;
        while (true)
        {
            std::string_view token = peekToken();
            if (equalsIgnoreCase(token, "EMPTY"))
                has_empty = true;
            else if (equalsIgnoreCase(token, "Z") || equalsIgnoreCase(token, "ZM") || equalsIgnoreCase(token, "MZ"))
                has_z = true;
            else if (!equalsIgnoreCase(token, "M"))
                break;
            skipToken(token);
        }

        if (has_z)
            throwError("Z only allowed for 3 or more dimensions", ErrorPlace::Text);

        return !has_empty;
    }

    void expectOpen()
    {
        skipSpaces();
        if (pos == end || *pos != '(')
            throwError("Expected '('", ErrorPlace::Token);
        ++pos;
    }

    void expectClose()
    {
        skipSpaces();
        if (pos == end || *pos != ')')
            throwError("Expected ')'", ErrorPlace::Token);
        ++pos;
    }

    /// Nothing but spaces remains.
    void finish()
    {
        skipSpaces();
        if (pos != end)
            throwError("Too many tokens", ErrorPlace::Token);
    }

    /// Whether there is a member of a list in parentheses to read: the list is not closed.
    bool hasNext()
    {
        skipSpaces();
        return pos != end && *pos != ')';
    }

    bool hasOpen()
    {
        skipSpaces();
        return pos != end && *pos == '(';
    }

    /// The comma after a member of a list is optional.
    void skipComma()
    {
        skipSpaces();
        if (pos != end && *pos == ',')
            ++pos;
    }

    /// Coordinates until a comma or a closing parenthesis; the missing ones are zeros.
    Point readPoint()
    {
        Float64 x = readCoordinate();
        Float64 y = readCoordinate();
        return Point(x, y);
    }

    /// `(x y, x y, ...)`
    void readPoints(Vector<Point> & points)
    {
        points.clear();
        expectOpen();
        while (hasNext())
        {
            points.push_back(readPoint());
            skipComma();
        }
        expectClose();
    }

    /// `(x y, x y, ...)` or `((x y), (x y), ...)`
    void readMultiPoint(MultiPoint & multi_point)
    {
        multi_point.clear();
        expectOpen();
        bool in_parentheses = hasOpen();
        while (hasNext())
        {
            if (in_parentheses)
            {
                expectOpen();
                multi_point.push_back(readPoint());
                expectClose();
            }
            else
                multi_point.push_back(readPoint());
            skipComma();
        }
        expectClose();
    }

    /// `((x y, ...), (x y, ...), ...)`: the first ring is the exterior one.
    void readPolygon(Polygon & polygon)
    {
        polygon.outer.clear();
        size_t inners = 0;
        bool has_outer = false;
        expectOpen();
        while (hasNext())
        {
            if (!has_outer)
            {
                readPoints(polygon.outer);
                has_outer = true;
            }
            else
            {
                if (inners == polygon.inners.size())
                    polygon.inners.emplace_back();
                readPoints(polygon.inners[inners]);
                ++inners;
            }
            skipComma();
        }
        expectClose();
        polygon.inners.resize(inners);
    }

    /// The members of a geometry collection in parentheses, each with the name of its type: `(POINT(1 2), LINESTRING(0 0, 1 1), ...)`.
    /// They are appended to `collection`. A member that is a collection is not stored as such: its members are appended instead.
    /// `depth` is the depth of this collection, starting from one.
    void readGeometryCollectionMembers(GeometryCollection & collection, size_t depth)
    {
        if (depth > MAX_GEOMETRY_COLLECTION_NESTING_DEPTH)
            throwError("Too deep nesting of geometry collections", ErrorPlace::Token);

        expectOpen();
        while (hasNext())
        {
            std::string_view name = peekToken();
            if (equalsIgnoreCase(name, "GEOMETRYCOLLECTION"))
            {
                skipToken(name);
                if (readTags())
                    readGeometryCollectionMembers(collection, depth + 1);
            }
            else if (equalsIgnoreCase(name, "POINT"))
            {
                skipToken(name);
                /// A point is a pair of numbers: there is no empty point, see also `readWKT` of a point.
                if (!readTags())
                    throwError("An empty point cannot be a member of a geometry collection", ErrorPlace::Token);
                expectOpen();
                Point point = readPoint();
                expectClose();
                collection.emplace_back(point);
            }
            else if (equalsIgnoreCase(name, "MULTIPOINT"))
            {
                skipToken(name);
                MultiPoint multi_point;
                if (readTags())
                    readMultiPoint(multi_point);
                collection.emplace_back(std::move(multi_point));
            }
            else if (equalsIgnoreCase(name, "LINESTRING"))
            {
                skipToken(name);
                LineString line_string;
                if (readTags())
                    readPoints(line_string);
                collection.emplace_back(std::move(line_string));
            }
            else if (equalsIgnoreCase(name, "MULTILINESTRING"))
            {
                skipToken(name);
                MultiLineString multi_line_string;
                if (readTags())
                    readList(multi_line_string, [&](LineString & line_string) { readPoints(line_string); });
                collection.emplace_back(std::move(multi_line_string));
            }
            else if (equalsIgnoreCase(name, "POLYGON"))
            {
                skipToken(name);
                Polygon polygon;
                if (readTags())
                    readPolygon(polygon);
                collection.emplace_back(std::move(polygon));
            }
            else if (equalsIgnoreCase(name, "MULTIPOLYGON"))
            {
                skipToken(name);
                MultiPolygon multi_polygon;
                if (readTags())
                    readList(multi_polygon, [&](Polygon & polygon) { readPolygon(polygon); });
                collection.emplace_back(std::move(multi_polygon));
            }
            else
                throwError("Expected a geometry", ErrorPlace::Token);

            skipComma();
        }
        expectClose();
    }

    /// A list of members in parentheses. The members that the list already has are overwritten to reuse their memory.
    template <typename List, typename ReadMember>
    void readList(List & list, ReadMember && read_member)
    {
        size_t count = 0;
        expectOpen();
        while (hasNext())
        {
            if (count == list.size())
                list.emplace_back();
            read_member(list[count]);
            ++count;
            skipComma();
        }
        expectClose();
        list.resize(count);
    }

private:
    const char * const begin;
    const char * const end;
    const char * pos;

    enum class ErrorPlace : UInt8
    {
        /// The error is at the next token.
        Token,
        /// The error is about the whole text.
        Text,
    };

    void skipSpaces()
    {
        while (pos != end && isOneOf(*pos, SPACES))
            ++pos;
    }

    const char * findTokenEnd(const char * token_begin) const
    {
        const char * token_end = token_begin + 1;
        if (!isOneOf(*token_begin, PUNCTUATION))
            while (token_end != end && !isOneOf(*token_end, SPACES | PUNCTUATION))
                ++token_end;
        return token_end;
    }

    /// The next token; empty if there are no more tokens.
    std::string_view peekToken()
    {
        skipSpaces();
        if (pos == end)
            return {};
        return std::string_view(pos, findTokenEnd(pos) - pos);
    }

    void skipToken(std::string_view token)
    {
        pos = token.data() + token.size();
    }

    Float64 readCoordinate()
    {
        skipSpaces();
        if (pos == end || *pos == ',' || *pos == ')')
            return 0;

        /// The usual case: a decimal number that is the whole token. Everything else is in `readOtherNumber`.
        /// The number may start with a plus, and "inf" and "nan" are not numbers here. Both are checked before
        /// the parser is called, so that it gets its plain format: a number after the signs starts with a digit
        /// or with the decimal point (this is also what the parser requires after a sign).
        const char * number_begin = pos;
        if (*number_begin == '+' && number_begin + 1 != end && startsNumber(number_begin[1]))
            ++number_begin;

        const char * first_digit = number_begin;
        if (*first_digit == '-')
            ++first_digit;

        Float64 value = 0;
        const char * number_end = pos;
        bool in_range = false;
        if (first_digit != end && startsNumber(*first_digit))
        {
            auto [parsed_end, error] = fast_float::from_chars(number_begin, end, value, fast_float::chars_format::general);
            /// If nothing is parsed, the parser is where it started, and the token starts where it starts.
            if (parsed_end != number_begin)
                number_end = parsed_end;
            in_range = error == std::errc();
        }
        if (in_range && (number_end == end || isOneOf(*number_end, SPACES | PUNCTUATION))) [[likely]]
        {
            pos = number_end;
            return value;
        }

        return readOtherNumber(number_end);
    }

    /// The token is not a decimal number until `number_end`, or the number is out of range.
    Float64 readOtherNumber(const char * number_end)
    {
        const char * token_end = findTokenEnd(pos);
        std::string_view token(pos, token_end - pos);

        Float64 value = 0;
        if (number_end == token_end || !parseSpecialNumber(token, value))
            throwError("bad lexical cast: source type value could not be interpreted as target", ErrorPlace::Token);

        pos = token_end;
        return value;
    }

    /// The descriptions of errors are the same as the ones of Boost.Geometry, including the unbalanced quote
    /// of the second form and the cut at a zero byte.
    [[noreturn]] void throwError(std::string_view message, ErrorPlace place)
    {
        std::string_view text(begin, std::min<size_t>(end - begin, 100));

        String description(message);
        if (place == ErrorPlace::Token)
        {
            std::string_view token = peekToken();
            if (!token.empty())
            {
                description += " at '";
                description += token.substr(0, token.find('\0'));
                description += "'";
            }
            description += " in '";
            description += text;
            description += "'";
        }
        else
        {
            description += "' in (";
            description += text;
            description += ")";
        }
        description.resize(std::min(description.size(), description.find('\0')));

        throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Cannot parse WKT string: {}", description);
    }
};

}


bool readWKT(std::string_view wkt, Point & point)
{
    Reader reader(wkt);
    if (!reader.readHeader("POINT"))
    {
        reader.finish();
        return false;
    }

    reader.expectOpen();
    Point result = reader.readPoint();
    reader.expectClose();
    reader.finish();
    point = result;
    return true;
}

void readWKT(std::string_view wkt, MultiPoint & multi_point)
{
    Reader reader(wkt);
    if (reader.readHeader("MULTIPOINT"))
        reader.readMultiPoint(multi_point);
    else
        multi_point.clear();
    reader.finish();
}

void readWKT(std::string_view wkt, LineString & line_string)
{
    Reader reader(wkt);
    if (reader.readHeader("LINESTRING"))
        reader.readPoints(line_string);
    else
        line_string.clear();
    reader.finish();
}

void readWKT(std::string_view wkt, MultiLineString & multi_line_string)
{
    Reader reader(wkt);
    if (reader.readHeader("MULTILINESTRING"))
        reader.readList(multi_line_string, [&](LineString & line_string) { reader.readPoints(line_string); });
    else
        multi_line_string.clear();
    reader.finish();
}

void readWKT(std::string_view wkt, Ring & ring)
{
    Reader reader(wkt);
    if (reader.readHeader("POLYGON"))
    {
        reader.expectOpen();
        reader.readPoints(ring);
        reader.expectClose();
    }
    else
        ring.clear();
    reader.finish();
}

void readWKT(std::string_view wkt, Polygon & polygon)
{
    Reader reader(wkt);
    if (reader.readHeader("POLYGON"))
        reader.readPolygon(polygon);
    else
    {
        polygon.outer.clear();
        polygon.inners.clear();
    }
    reader.finish();
}

void readWKT(std::string_view wkt, MultiPolygon & multi_polygon)
{
    Reader reader(wkt);
    if (reader.readHeader("MULTIPOLYGON"))
        reader.readList(multi_polygon, [&](Polygon & polygon) { reader.readPolygon(polygon); });
    else
        multi_polygon.clear();
    reader.finish();
}

void readWKT(std::string_view wkt, GeometryCollection & collection)
{
    Reader reader(wkt);
    collection.clear();
    if (reader.readHeader("GEOMETRYCOLLECTION"))
        reader.readGeometryCollectionMembers(collection, 1);
    reader.finish();
}

}

}
