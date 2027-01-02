#include <Common/Geometry/Formats.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>

#include <fast_float/fast_float.h>

#include <algorithm>
#include <limits>
#include <string>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_TEXT;
    extern const int TOO_DEEP_RECURSION;
}

namespace Geo
{

Int32 normalizeSRID(Int32 srid)
{
    if (srid <= 0)
        return 0;
    if (srid > 999999)
        return 999000 + srid % 999;
    return srid;
}

namespace
{

/// The reader of WKT and EWKT. The grammar is the one of PostGIS, found by experiments:
///
///     text      = [ "SRID=" [ "-" ] digits ";" ] geometry
///     geometry  = type [ "Z" | "M" | "ZM" ] ( "EMPTY" | "(" content ")" )
///     point     = number number [ number [ number ] ]
///
/// - Keywords are in any letter case and need no separator between them: `POINTZEMPTY` is `POINT Z EMPTY`.
/// - Whitespace is a space, a tab, a line feed or a carriage return. It is allowed between any two tokens
///   except inside of `SRID=n`.
/// - A number is `[-] digits [ "." ]`, or `[-] [ digits ] [ "." ] digits [ exponent ]`: there is no leading plus,
///   and `1.e5` is not a number while `1.` and `1.0e5` are. `NaN` in any letter case, without a sign, is a number;
///   infinity is not written, but a number that is too large is read as infinity.
///   A number is followed by whitespace, a comma or a closing parenthesis.
/// - All points of a geometry have the same number of coordinates, which is three after `Z` and `M`, and four after
///   `ZM`. An `EMPTY` member of a multi-geometry counts as having as many coordinates as the qualifier says, two if
///   there is none: `MULTIPOINT(EMPTY, 1 2 3)` is an error and `MULTIPOINT Z (EMPTY, 1 2 3)` is not.
class WKTReader
{
public:
    WKTReader(std::string_view text, GeometryOrCollection & result_)
        : begin(text.data()), pos(text.data()), end(text.data() + text.size()), result(result_)
    {
    }

    void read(Int32 * srid)
    {
        skipWhitespace();

        Int32 parsed_srid = 0;
        if (tryKeyword("SRID="))
        {
            parsed_srid = readSRID();
            skipWhitespace();
            expect(';');
            skipWhitespace();
        }
        if (srid)
            *srid = parsed_srid;

        if (tryKeyword("GEOMETRYCOLLECTION"))
        {
            result.startCollection();
            readCollection(1);
        }
        else
        {
            geometry = &result.startGeometry();
            readGeometry();
        }

        skipWhitespace();
        if (pos != end)
            fail("unexpected characters after the geometry");
    }

private:
    const char * begin;
    const char * pos;
    const char * end;
    GeometryOrCollection & result;
    /// The geometry that is read now: the result, or a member of the collection.
    Geometry * geometry = nullptr;

    /// The number of coordinates of every point; zero until it is known.
    int coordinate_count = 0;
    /// It is known from `Z`, `M` or `ZM`.
    bool has_qualifier = false;
    /// The qualifier is `M`.
    bool is_measured = false;

    /// What the points of a geometry have besides `x` and `y`: all the members of a collection have the same.
    struct Dimensions
    {
        int coordinate_count = 2;
        bool is_measured = false;

        bool operator==(const Dimensions &) const = default;
    };

    [[noreturn]] void fail(const char * description) const
    {
        throw Exception(
            ErrorCodes::CANNOT_PARSE_TEXT,
            "Cannot parse a geometry from WKT: {} at position {}", description, static_cast<size_t>(pos - begin));
    }

    static bool isWhitespace(char c) { return c == ' ' || c == '\t' || c == '\n' || c == '\r'; }

    /// A run of whitespace, which can be nearly all of the text.
    void skipWhitespace()
    {
        scanTokenWithInterrupt(pos, end, [&]
        {
            if (!isWhitespace(*pos))
                return false;
            ++pos;
            return true;
        });
    }

    /// `keyword` is in upper case; letters are compared without regard to case.
    bool tryKeyword(std::string_view keyword)
    {
        if (static_cast<size_t>(end - pos) < keyword.size())
            return false;
        for (size_t i = 0; i < keyword.size(); ++i)
        {
            char c = pos[i];
            if (c >= 'a' && c <= 'z')
                c = static_cast<char>(c - 'a' + 'A');
            if (c != keyword[i])
                return false;
        }
        pos += keyword.size();
        return true;
    }

    bool tryChar(char c)
    {
        if (pos == end || *pos != c)
            return false;
        ++pos;
        return true;
    }

    void expect(char c)
    {
        if (tryChar(c))
            return;
        switch (c)
        {
            case '(': fail("expected '('");
            case ')': fail("expected ')'");
            case ';': fail("expected ';' after the spatial reference identifier");
            default: fail("unexpected character");
        }
    }

    static bool isDigit(char c) { return c >= '0' && c <= '9'; }

    /// A run of digits from `p`, which can be all of the text.
    void skipDigits(const char *& p) const
    {
        scanTokenWithInterrupt(p, end, [&]
        {
            if (!isDigit(*p))
                return false;
            ++p;
            return true;
        });
    }

    /// The number is read the way `strtol` and a cast to a 32-bit integer do it, as PostGIS does: a value that
    /// does not fit wraps around.
    Int32 readSRID()
    {
        const bool is_negative = tryChar('-');
        if (pos == end || !isDigit(*pos))
            fail("expected the spatial reference identifier after 'SRID='");

        constexpr UInt64 max_value = static_cast<UInt64>(std::numeric_limits<Int64>::max());
        UInt64 value = 0;
        scanTokenWithInterrupt(pos, end, [&]
        {
            if (!isDigit(*pos))
                return false;
            const UInt64 digit = static_cast<UInt64>(*pos - '0');
            if (value > (max_value - digit) / 10)
                value = max_value;
            else
                value = value * 10 + digit;
            ++pos;
            return true;
        });

        Int64 signed_value = static_cast<Int64>(value);
        if (is_negative)
            signed_value = value == max_value ? std::numeric_limits<Int64>::min() : -signed_value;
        return normalizeSRID(static_cast<Int32>(static_cast<UInt32>(static_cast<UInt64>(signed_value) & 0xFFFFFFFF)));
    }

    Float64 readNumber()
    {
        checkInterrupt();
        Float64 value = 0;
        if (tryKeyword("NAN"))
        {
            value = std::numeric_limits<Float64>::quiet_NaN();
        }
        else
        {
            const char * number_begin = pos;
            const char * p = pos;
            if (p != end && *p == '-')
                ++p;

            const char * integer_begin = p;
            skipDigits(p);
            const bool has_integer = p != integer_begin;

            bool has_fraction = false;
            bool ends_with_point = false;
            if (p != end && *p == '.')
            {
                ++p;
                const char * fraction_begin = p;
                skipDigits(p);
                has_fraction = p != fraction_begin;
                ends_with_point = !has_fraction;
            }

            if (!has_integer && !has_fraction)
                fail("expected a number");

            /// The exponent is not allowed right after the point.
            if (!ends_with_point && p != end && (*p == 'e' || *p == 'E'))
            {
                const char * e = p + 1;
                if (e != end && (*e == '-' || *e == '+'))
                    ++e;
                if (e != end && isDigit(*e))
                {
                    skipDigits(e);
                    p = e;
                }
            }

            /// The runs of digits are counted where they are gone through.

            /// The syntax is checked above, so only the range can be wrong: a number that is too large is
            /// the infinity and a number that is too small is zero, as `strtod` gives them.
            const auto res = fast_float::from_chars(number_begin, p, value);
            if (res.ptr != p || (res.ec != std::errc() && res.ec != std::errc::result_out_of_range))
                fail("cannot parse a number");
            pos = p;
        }

        if (pos != end && !isWhitespace(*pos) && *pos != ',' && *pos != ')')
            fail("unexpected character after a number");
        return value;
    }

    void checkCoordinateCount(int count)
    {
        if (coordinate_count == 0)
            coordinate_count = count;
        else if (coordinate_count != count)
            fail("the points of the geometry have different numbers of coordinates, or not as many as its dimension (Z, M, ZM) says");
    }

    /// An `EMPTY` member of a multi-geometry.
    void checkEmptyMember()
    {
        /// A member without numbers: the steps of the other members are counted where a number is read.
        checkInterrupt();
        if (!has_qualifier)
            checkCoordinateCount(2);
    }

    /// Reads the coordinates of a point; Z and M are dropped.
    Point readPoint()
    {
        Point point;
        point.x = readNumber();
        skipWhitespace();
        point.y = readNumber();
        int count = 2;
        while (true)
        {
            skipWhitespace();
            if (pos == end || *pos == ',' || *pos == ')')
                break;
            if (count == 4)
                fail("a point has more than four coordinates");
            readNumber();
            ++count;
        }
        checkCoordinateCount(count);
        return point;
    }

    /// The points of a line or of a ring, after the opening parenthesis, up to and including the closing one.
    void readPoints()
    {
        while (true)
        {
            skipWhitespace();
            geometry->add(readPoint());
            if (tryChar(')'))
                return;
            expect(',');
        }
    }

    /// The rings of a polygon, after the opening parenthesis, up to and including the closing one.
    void readRings()
    {
        while (true)
        {
            skipWhitespace();
            expect('(');
            readPoints();
            geometry->endPart();
            skipWhitespace();
            if (tryChar(')'))
                return;
            expect(',');
        }
    }

    void readMultiPoint()
    {
        while (true)
        {
            skipWhitespace();
            if (tryKeyword("EMPTY"))
            {
                /// A multi-point has no place for an empty point: it is skipped.
                checkEmptyMember();
            }
            else if (tryChar('('))
            {
                skipWhitespace();
                geometry->add(readPoint());
                expect(')');
            }
            else
            {
                geometry->add(readPoint());
            }
            skipWhitespace();
            if (tryChar(')'))
                return;
            expect(',');
        }
    }

    void readMultiLineString()
    {
        while (true)
        {
            skipWhitespace();
            if (tryKeyword("EMPTY"))
            {
                checkEmptyMember();
            }
            else
            {
                expect('(');
                readPoints();
            }
            geometry->endPart();
            skipWhitespace();
            if (tryChar(')'))
                return;
            expect(',');
        }
    }

    void readMultiPolygon()
    {
        while (true)
        {
            skipWhitespace();
            if (tryKeyword("EMPTY"))
            {
                checkEmptyMember();
            }
            else
            {
                expect('(');
                readRings();
            }
            geometry->endPolygon();
            skipWhitespace();
            if (tryChar(')'))
                return;
            expect(',');
        }
    }

    void readGeometry()
    {
        /// The longer names go first where one is a prefix of another.
        static constexpr std::pair<std::string_view, GeometryType> supported_types[] = {
            {"POINT", GeometryType::Point},
            {"LINESTRING", GeometryType::LineString},
            {"POLYGON", GeometryType::Polygon},
            {"MULTIPOINT", GeometryType::MultiPoint},
            {"MULTILINESTRING", GeometryType::MultiLineString},
            {"MULTIPOLYGON", GeometryType::MultiPolygon},
        };

        static constexpr std::string_view unsupported_types[] = {
            "CIRCULARSTRING", "COMPOUNDCURVE", "CURVEPOLYGON", "MULTICURVE", "MULTISURFACE",
            "POLYHEDRALSURFACE", "TRIANGLE", "TIN",
        };

        bool found = false;
        for (const auto & [name, type] : supported_types)
        {
            if (tryKeyword(name))
            {
                geometry->clear(type);
                found = true;
                break;
            }
        }

        if (!found)
        {
            for (const auto & name : unsupported_types)
                if (tryKeyword(name))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Geometries of the type {} are not supported", name);
            fail("expected the name of a geometry type");
        }

        skipWhitespace();
        if (tryKeyword("ZM"))
        {
            coordinate_count = 4;
        }
        else if (tryKeyword("Z"))
        {
            coordinate_count = 3;
        }
        else if (tryKeyword("M"))
        {
            coordinate_count = 3;
            is_measured = true;
        }
        has_qualifier = coordinate_count != 0;

        skipWhitespace();
        if (tryKeyword("EMPTY"))
            return;

        expect('(');
        switch (geometry->type)
        {
            case GeometryType::Point:
                skipWhitespace();
                geometry->add(readPoint());
                expect(')');
                break;
            case GeometryType::LineString:
                readPoints();
                break;
            case GeometryType::Polygon:
                readRings();
                break;
            case GeometryType::MultiPoint:
                readMultiPoint();
                break;
            case GeometryType::MultiLineString:
                readMultiLineString();
                break;
            case GeometryType::MultiPolygon:
                readMultiPolygon();
                break;
            case GeometryType::Ring:
            case GeometryType::Box:
                break;
        }
    }

    /// The members of a collection, after its name: `[ "Z" | "M" | "ZM" ] ( "EMPTY" | "(" geometry { "," geometry } ")" )`.
    /// The members of a collection inside it are added in its place. All the members have the same dimensions,
    /// which are the ones of the qualifier of the collection if it has one; a member that is empty and has
    /// no qualifier is of two dimensions. Returns the dimensions.
    Dimensions readCollection(size_t depth)
    {
        if (depth > MAX_GEOMETRY_COLLECTION_NESTING_DEPTH)
            throw Exception(
                ErrorCodes::TOO_DEEP_RECURSION,
                "Cannot parse a geometry from WKT: geometry collections are nested deeper than {} levels",
                MAX_GEOMETRY_COLLECTION_NESTING_DEPTH);

        std::optional<Dimensions> dimensions;
        skipWhitespace();
        if (tryKeyword("ZM"))
            dimensions = Dimensions{4, false};
        else if (tryKeyword("Z"))
            dimensions = Dimensions{3, false};
        else if (tryKeyword("M"))
            dimensions = Dimensions{3, true};

        skipWhitespace();
        if (tryKeyword("EMPTY"))
            return dimensions.value_or(Dimensions{});

        expect('(');
        while (true)
        {
            /// A member can be `POINT EMPTY`, which reads no number: the members are counted here.
            checkInterrupt();
            skipWhitespace();

            Dimensions member;
            if (tryKeyword("GEOMETRYCOLLECTION"))
            {
                member = readCollection(depth + 1);
            }
            else
            {
                coordinate_count = 0;
                has_qualifier = false;
                is_measured = false;
                geometry = &result.addMember(GeometryType::Point);
                readGeometry();
                member = Dimensions{coordinate_count == 0 ? 2 : coordinate_count, is_measured};
            }

            if (!dimensions)
                dimensions = member;
            else if (!(member == *dimensions))
                fail("the members of a geometry collection have different dimensions");

            skipWhitespace();
            if (tryChar(')'))
                return *dimensions;
            expect(',');
        }
    }
};


void appendPoint(const Point & point, int max_decimal_digits, String & out)
{
    writeCoordinate(point.x, max_decimal_digits, out);
    out += ' ';
    writeCoordinate(point.y, max_decimal_digits, out);
}

/// `(x y,x y)`
void appendPoints(PointsView points, int max_decimal_digits, String & out)
{
    out += '(';
    for (size_t i = 0; i < points.size(); ++i)
    {
        if (i != 0)
            out += ',';
        appendPoint(points[i], max_decimal_digits, out);
    }
    out += ')';
}

/// A polygon of a multi-polygon: the parts from `begin` up to the next exterior ring. A ring without points is not
/// written: neither the format nor PostGIS has it. Writes `EMPTY` if no ring is left. Returns the end of the polygon.
size_t appendPolygonMember(const GeometryView & geometry, size_t begin, int max_decimal_digits, String & out)
{
    size_t polygon_end = begin + 1;
    while (polygon_end < geometry.parts.size() && !geometry.parts[polygon_end].starts_polygon)
        ++polygon_end;
    checkInterruptAfterPass(polygon_end - begin);

    bool has_rings = false;
    for (size_t i = begin; i < polygon_end; ++i)
    {
        /// The coordinates are counted where they are written (`writeCoordinate`), and a ring without points
        /// writes nothing: a part is a step of the loops over the parts here and below.
        checkInterrupt();
        if (geometry.parts[i].size == 0)
            continue;
        out += has_rings ? ',' : '(';
        has_rings = true;
        appendPoints(geometry.parts[i].points(), max_decimal_digits, out);
    }

    out += has_rings ? ")" : "EMPTY";
    return polygon_end;
}

void appendWKT(const GeometryView & geometry, int max_decimal_digits, bool is_extended, String & out)
{
    const auto & parts = geometry.parts;

    switch (geometry.type)
    {
        case GeometryType::Point:
            out += "POINT";
            if (parts.empty() || parts[0].size == 0)
            {
                out += " EMPTY";
            }
            else
            {
                out += '(';
                appendPoint(parts[0].data[0], max_decimal_digits, out);
                out += ')';
            }
            break;

        case GeometryType::LineString:
            out += "LINESTRING";
            if (parts.empty() || parts[0].size == 0)
                out += " EMPTY";
            else
                appendPoints(parts[0].points(), max_decimal_digits, out);
            break;

        case GeometryType::MultiPoint:
        {
            out += "MULTIPOINT";
            bool has_points = false;
            for (const Part & part : parts)
            {
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    out += has_points ? ',' : '(';
                    has_points = true;
                    /// The points are in parentheses in WKT of the standard, and without them in EWKT of PostGIS.
                    if (!is_extended)
                        out += '(';
                    appendPoint(part.data[i], max_decimal_digits, out);
                    if (!is_extended)
                        out += ')';
                }
            }
            out += has_points ? ")" : " EMPTY";
            break;
        }

        case GeometryType::MultiLineString:
            out += "MULTILINESTRING";
            if (parts.empty())
            {
                out += " EMPTY";
                break;
            }
            for (size_t i = 0; i < parts.size(); ++i)
            {
                checkInterrupt();
                out += i == 0 ? '(' : ',';
                if (parts[i].size == 0)
                    out += "EMPTY";
                else
                    appendPoints(parts[i].points(), max_decimal_digits, out);
            }
            out += ')';
            break;

        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
            out += "POLYGON";
            if (parts.empty())
            {
                out += " EMPTY";
                break;
            }
            /// All parts are the rings of one polygon, whatever their marks say.
            {
                bool has_rings = false;
                for (const Part & part : parts)
                {
                    checkInterrupt();
                    if (part.size == 0)
                        continue;
                    out += has_rings ? ',' : '(';
                    has_rings = true;
                    appendPoints(part.points(), max_decimal_digits, out);
                }
                out += has_rings ? ")" : " EMPTY";
            }
            break;

        case GeometryType::MultiPolygon:
            out += "MULTIPOLYGON";
            if (parts.empty())
            {
                out += " EMPTY";
                break;
            }
            for (size_t i = 0; i < parts.size();)
            {
                checkInterrupt();
                out += i == 0 ? '(' : ',';
                i = appendPolygonMember(geometry, i, max_decimal_digits, out);
            }
            out += ')';
            break;
    }
}

/// `GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))`, `GEOMETRYCOLLECTION EMPTY`; a geometry that is not
/// a collection as it is.
void appendCollectionWKT(const CollectionView & collection, int max_decimal_digits, bool is_extended, String & out)
{
    if (!collection.is_collection)
    {
        appendWKT(collection.members.front(), max_decimal_digits, is_extended, out);
        return;
    }

    out += "GEOMETRYCOLLECTION";
    if (collection.members.empty())
    {
        out += " EMPTY";
        return;
    }
    out += '(';
    for (size_t i = 0; i < collection.members.size(); ++i)
    {
        checkInterrupt();
        if (i != 0)
            out += ',';
        appendWKT(collection.members[i], max_decimal_digits, is_extended, out);
    }
    out += ')';
}

int clampDigits(Int64 max_decimal_digits)
{
    return static_cast<int>(std::clamp<Int64>(max_decimal_digits, 0, 1000));
}

}

void readGeometryWKT(std::string_view text, GeometryOrCollection & result, Int32 * srid)
{
    result.startGeometry().clear(GeometryType::Point);
    WKTReader(text, result).read(srid);
}

void readGeometryWKT(std::string_view text, Geometry & geometry, Int32 * srid)
{
    GeometryOrCollection result;
    std::swap(result.geometry, geometry);
    readGeometryWKT(text, result, srid);
    if (result.is_collection)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Geometries of the type GEOMETRYCOLLECTION are not supported");
    std::swap(result.geometry, geometry);
}

void writeCollectionWKT(const CollectionView & collection, String & out, int max_decimal_digits)
{
    out.clear();
    appendCollectionWKT(collection, max_decimal_digits, false, out);
}

void writeCollectionEWKT(const CollectionView & collection, String & out, int max_decimal_digits, Int32 srid)
{
    out.clear();
    if (srid > 0)
    {
        out += "SRID=";
        out += std::to_string(srid);
        out += ';';
    }
    appendCollectionWKT(collection, max_decimal_digits, true, out);
}

void writeGeometryWKT(const GeometryView & geometry, String & out, int max_decimal_digits)
{
    out.clear();
    appendWKT(geometry, max_decimal_digits, false, out);
}

void writeGeometryEWKT(const GeometryView & geometry, String & out, int max_decimal_digits, Int32 srid)
{
    out.clear();
    if (srid > 0)
    {
        out += "SRID=";
        out += std::to_string(srid);
        out += ';';
    }
    appendWKT(geometry, max_decimal_digits, true, out);
}

void asText(const CollectionView & geometry, String & out)
{
    writeCollectionWKT(geometry, out);
}

void asTextWithDigits(const CollectionView & geometry, Int64 max_decimal_digits, String & out)
{
    writeCollectionWKT(geometry, out, clampDigits(max_decimal_digits));
}

void asEWKT(const CollectionView & geometry, Int32 srid, String & out)
{
    writeCollectionEWKT(geometry, out, 15, srid);
}

void asEWKTWithDigits(const CollectionView & geometry, Int32 srid, Int64 max_decimal_digits, String & out)
{
    writeCollectionEWKT(geometry, out, clampDigits(max_decimal_digits), srid);
}

void geomFromText(std::string_view text, GeometryOrCollection & result)
{
    readGeometryWKT(text, result);
}

}

}
