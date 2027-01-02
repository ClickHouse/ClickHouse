#include <Processors/Formats/Impl/ArrowGeoTypes.h>

#include <bit>
#include <cstring>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <base/types.h>
#include <Common/Exception.h>
#include <Common/WKT.h>
#include <Functions/geometryConverters.h>
#include <boost/algorithm/string/predicate.hpp>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeFactory.h>
#include <Columns/ColumnVariant.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int LOGICAL_ERROR;
extern const int TOO_DEEP_RECURSION;
}

UnorderedMapWithMemoryTracking<String, GeoColumnMetadata> parseGeoMetadataEncoding(const std::string * geo_json_str)
{
    if (!geo_json_str)
        return {};

    Poco::JSON::Parser parser;
    Poco::Dynamic::Var result = parser.parse(*geo_json_str);
    const Poco::JSON::Object::Ptr & obj = result.extract<Poco::JSON::Object::Ptr>();

    if (!obj->has("columns"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect geo json metadata: missing \"columns\"");
    const Poco::JSON::Object::Ptr & columns = obj->getObject("columns");

    UnorderedMapWithMemoryTracking<String, GeoColumnMetadata> geo_columns;

    for (const auto & column_entry : *columns)
    {
        const std::string & column_name = column_entry.first;
        Poco::JSON::Object::Ptr column_obj = column_entry.second.extract<Poco::JSON::Object::Ptr>();

        String encoding_name = column_obj->getValue<std::string>("encoding");
        GeoEncoding geo_encoding = {};
        /// The geometry type implied by a native (GeoArrow) encoding.
        std::optional<GeoType> native_type;

        if (encoding_name == "WKB")
            geo_encoding = GeoEncoding::WKB;
        else if (encoding_name == "WKT")
            geo_encoding = GeoEncoding::WKT;
        else if (encoding_name == "point")
            native_type = GeoType::Point;
        else if (encoding_name == "linestring")
            native_type = GeoType::LineString;
        else if (encoding_name == "polygon")
            native_type = GeoType::Polygon;
        else if (encoding_name == "multipoint")
            native_type = GeoType::MultiPoint;
        else if (encoding_name == "multilinestring")
            native_type = GeoType::MultiLineString;
        else if (encoding_name == "multipolygon")
            native_type = GeoType::MultiPolygon;
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect encoding name in geo json metadata: {}", encoding_name);

        Poco::JSON::Array::Ptr types = column_obj->getArray("geometry_types");

        /// Per the GeoParquet spec, a missing or empty geometry_types array means the geometry
        /// types are unknown (any type is valid). Multiple entries mean the column has mixed types.
        /// In both cases, use GeoType::Mixed which maps to the Geometry (Variant) type.
        GeoType result_type = {};
        if (!types || types->size() == 0)
        {
            result_type = GeoType::Mixed;
        }
        else if (types->size() == 1)
        {
            String type = types->getElement<std::string>(0);
            if (type == "Point")
                result_type = GeoType::Point;
            else if (type == "MultiPoint")
                result_type = GeoType::MultiPoint;
            else if (type == "LineString")
                result_type = GeoType::LineString;
            else if (type == "Polygon")
                result_type = GeoType::Polygon;
            else if (type == "MultiLineString")
                result_type = GeoType::MultiLineString;
            else if (type == "MultiPolygon")
                result_type = GeoType::MultiPolygon;
            else if (type == "GeometryCollection")
                result_type = GeoType::GeometryCollection;
            else
                /// Unknown or unsupported type name (e.g. "Point Z" for 3D geometries).
                result_type = GeoType::Mixed;
        }
        else
        {
            result_type = GeoType::Mixed;
        }

        if (native_type)
        {
            /// A native encoding can store only one geometry type, and `geometry_types` can only
            /// repeat it (possibly with Z or M coordinates, which are then rejected when the data is
            /// read, because the struct has more fields than the two of `Point`).
            geo_encoding = GeoEncoding::Native;
            result_type = *native_type;
        }

        GeoColumnMetadata meta;
        meta.encoding = geo_encoding;
        meta.type = result_type;

        /// Parse optional covering.bbox.
        /// GeoParquet 1.1.0 format: {"covering": {"bbox": {"xmin": ["col", "field"], ...}}}
        /// Each value is an array of path components joined with '.' to form the primitive column name.
        if (column_obj->has("covering"))
        {
            const auto covering_obj = column_obj->getObject("covering");
            if (covering_obj && covering_obj->has("bbox"))
            {
                const auto bbox_obj = covering_obj->getObject("bbox");
                if (bbox_obj
                    && bbox_obj->has("xmin") && bbox_obj->has("ymin")
                    && bbox_obj->has("xmax") && bbox_obj->has("ymax"))
                {
                    /// Convert path-component array ["col", "field"] → "col.field"
                    auto get_col = [&](const std::string & bbox_key) -> String
                    {
                        const auto arr = bbox_obj->getArray(bbox_key);
                        if (!arr || arr->size() == 0)
                            return {};
                        String path;
                        for (unsigned j = 0; j < arr->size(); ++j)
                        {
                            if (j > 0) path += ".";
                            path += arr->getElement<std::string>(j);
                        }
                        return path;
                    };
                    String xmin = get_col("xmin");
                    String ymin = get_col("ymin");
                    String xmax = get_col("xmax");
                    String ymax = get_col("ymax");
                    if (!xmin.empty() && !ymin.empty() && !xmax.empty() && !ymax.empty())
                        meta.covering_bbox = GeoColumnMetadata::BboxCovering{xmin, ymin, xmax, ymax};
                }
            }
        }

        geo_columns[column_name] = std::move(meta);
    }

    return geo_columns;
}

inline void skipWKTSeparators(ReadBuffer & in_buffer)
{
    char ch = 0;
    while (in_buffer.peek(ch) && isWKTSeparator(ch))
        in_buffer.ignore();
}

/// After the type keyword the grammar allows either the coordinate list, which starts with '(',
/// or the token EMPTY in place of it: "LINESTRING EMPTY" == "LINESTRING()". Returns true for the
/// EMPTY form. Any other token is invalid WKT (readWKT rejects it too), so it is reported here
/// rather than left half-consumed for readOpenBracket, which would accept the '(' that follows
/// and silently import "LINESTRING E(1 1, 2 2)".
/// Called ONLY right after the type keyword: EMPTY is not a list element, so "POLYGON(EMPTY)"
/// keeps failing, as it does in readWKT.
inline bool readWKTEmptyToken(ReadBuffer & in_buffer)
{
    skipWKTSeparators(in_buffer);
    char ch = 0;
    /// At EOF let readOpenBracket report the missing '('.
    if (!in_buffer.peek(ch) || ch == '(')
        return false;

    /// The token ends at a separator or at a bracket or a comma: a member of a geometry collection
    /// is followed by one of them, as in "GEOMETRYCOLLECTION(LINESTRING EMPTY, POINT(1 2))".
    std::string token;
    while (in_buffer.peek(ch) && !isWKTSeparator(ch) && ch != '(' && ch != ')' && ch != ',')
    {
        token.push_back(ch);
        in_buffer.ignore();
    }
    if (!boost::iequals(token, "EMPTY"))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Error while reading WKT format: expected '(' or EMPTY, got {}", token);
    return true;
}

/// "()" (separators allowed in between) is an empty element list: "LINESTRING()" == "LINESTRING
/// EMPTY". Legal at every nesting depth, so "POLYGON(())" is an empty polygon too.
/// Call right after readOpenBracket; consumes the closing ')' when the list is empty.
inline bool checkWKTEmptyList(ReadBuffer & in_buffer)
{
    skipWKTSeparators(in_buffer);
    char ch = 0;
    if (!in_buffer.peek(ch) || ch != ')')
        return false;
    in_buffer.ignore();
    return true;
}

inline Geo::Point parseWKTPoint(ReadBuffer & in_buffer, bool precise_float_parsing)
{
    Float64 x = 0;
    Float64 y = 0;
    skipWKTSeparators(in_buffer);
    if (precise_float_parsing)
    {
        tryReadFloatTextPrecise(x, in_buffer);
        skipWKTSeparators(in_buffer);
        readFloatTextPrecise(y, in_buffer);
    }
    else
    {
        tryReadFloatImpreciseForCompatibility(x, in_buffer);
        skipWKTSeparators(in_buffer);
        readFloatImpreciseForCompatibility(y, in_buffer);
    }
    return {x, y};
}

inline void readOpenBracket(ReadBuffer & in_buffer)
{
    /// Only separators may precede '('. `readWKT` rejects any other
    /// token here, e.g. "POINT x(1 2)".
    skipWKTSeparators(in_buffer);
    char ch = 0;
    if (!in_buffer.read(ch) || ch != '(')
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error while reading WKT format: expected '('");
}

inline void readCloseBracket(ReadBuffer & in_buffer)
{
    /// Only separators may precede ')'.
    skipWKTSeparators(in_buffer);
    char ch = 0;
    if (!in_buffer.read(ch) || ch != ')')
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error while reading WKT format: expected ')'");
}

inline bool readItemEnding(ReadBuffer & in_buffer)
{
    /// A parsed item is followed only by separators and then ')' (end) or ',' (next item).
    /// readWKT rejects other tokens here, e.g. "LINESTRING(1 1 xx, 2 2)".
    skipWKTSeparators(in_buffer);
    char ch = 0;
    if (!in_buffer.read(ch))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error while reading WKT format: expected ')' or ','");
    if (ch == ')')
        return true;
    if (ch == ',')
        return false;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error while reading WKT format: expected ')' or ','");
}

inline Geo::LineString parseWKTLine(ReadBuffer & in_buffer, bool precise_float_parsing)
{
    Geo::LineString ls;
    readOpenBracket(in_buffer);
    if (checkWKTEmptyList(in_buffer))
        return ls;
    while (true)
    {
        ls.push_back(parseWKTPoint(in_buffer, precise_float_parsing));
        if (readItemEnding(in_buffer))
            break;
    }
    return ls;
}

inline Geo::Ring parseWKTRing(ReadBuffer & in_buffer, bool precise_float_parsing)
{
    Geo::Ring ring;
    readOpenBracket(in_buffer);
    if (checkWKTEmptyList(in_buffer))
        return ring;
    while (true)
    {
        ring.push_back(parseWKTPoint(in_buffer, precise_float_parsing));
        if (readItemEnding(in_buffer))
            break;
    }
    return ring;
}

inline Geo::Polygon parseWKTPolygon(ReadBuffer & in_buffer, bool precise_float_parsing)
{
    Geo::Polygon poly;
    readOpenBracket(in_buffer);
    if (checkWKTEmptyList(in_buffer))
        return poly;
    bool should_complete_outer = true;
    while (true)
    {
        auto parsed_line = parseWKTRing(in_buffer, precise_float_parsing);
        if (should_complete_outer)
        {
            should_complete_outer = false;
            poly.outer = std::move(parsed_line);
        }
        else
        {
            poly.inners.push_back(std::move(parsed_line));
        }
        if (readItemEnding(in_buffer))
            break;
    }
    return poly;
}

inline Geo::MultiPoint parseWKTMultiPoint(ReadBuffer & in_buffer, bool precise_float_parsing)
{
    Geo::MultiPoint result;
    readOpenBracket(in_buffer);
    if (checkWKTEmptyList(in_buffer))
        return result;
    while (true)
    {
        /// Both MULTIPOINT (1 1, 2 2) and MULTIPOINT ((1 1), (2 2)) are valid WKT spellings.
        /// Reuse the shared separator/bracket helpers so this path stays as strict as readWKT:
        /// any separator (space, tab, newline) is tolerated, and a parenthesized point must be
        /// closed by ')' with nothing but separators in between (so "MULTIPOINT ((1 1 x))" throws).
        skipWKTSeparators(in_buffer);
        char ch = 0;
        const bool parenthesized = in_buffer.peek(ch) && ch == '(';
        if (parenthesized)
            in_buffer.ignore();
        result.push_back(parseWKTPoint(in_buffer, precise_float_parsing));
        if (parenthesized)
            readCloseBracket(in_buffer);
        if (readItemEnding(in_buffer))
            break;
    }
    return result;
}

inline Geo::MultiLineString parseWKTMultiLineString(ReadBuffer & in_buffer, bool precise_float_parsing)
{
    Geo::MultiLineString result;
    readOpenBracket(in_buffer);
    if (checkWKTEmptyList(in_buffer))
        return result;
    while (true)
    {
        result.push_back(parseWKTLine(in_buffer, precise_float_parsing));
        if (readItemEnding(in_buffer))
            break;
    }
    return result;
}

inline Geo::MultiPolygon parseWKTMultiPolygon(ReadBuffer & in_buffer, bool precise_float_parsing)
{
    Geo::MultiPolygon poly;
    readOpenBracket(in_buffer);
    if (checkWKTEmptyList(in_buffer))
        return poly;
    while (true)
    {
        poly.push_back(parseWKTPolygon(in_buffer, precise_float_parsing));
        if (readItemEnding(in_buffer))
            break;
    }
    return poly;
}

/// The type keyword is a single WKT token: skip leading separators, then read the keyword up
/// to the first separator or '('. readOpenBracket consumes any separators before '('. This
/// matches `readWKT`, which treats ' \t\n\r' as token separators.
static std::string readWKTTypeKeyword(ReadBuffer & in_buffer)
{
    std::string type;
    skipWKTSeparators(in_buffer);
    while (true)
    {
        char current_symbol = 0;
        if (!in_buffer.peek(current_symbol))
            break;
        if (current_symbol == '(' || isWKTSeparator(current_symbol))
            break;
        type.push_back(current_symbol);
        in_buffer.ignore();
    }
    return type;
}

static GeometricObject parseWKTGeometry(ReadBuffer & in_buffer, const std::string & type, bool precise_float_parsing);

/// The members of a geometry collection after its keyword: a list of geometries with their keywords.
/// They are appended to `collection`. A member that is a collection is not stored as such: its members are appended instead.
/// `depth` is the depth of this collection, starting from one.
static void parseWKTGeometryCollectionMembers(
    ReadBuffer & in_buffer, bool precise_float_parsing, size_t depth, Geo::GeometryCollection & collection)
{
    if (depth > Geo::MAX_GEOMETRY_COLLECTION_NESTING_DEPTH)
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION,
            "Error while reading WKT format: too deep nesting of geometry collections (limit: {})",
            Geo::MAX_GEOMETRY_COLLECTION_NESTING_DEPTH);

    readOpenBracket(in_buffer);
    if (checkWKTEmptyList(in_buffer))
        return;
    while (true)
    {
        std::string type = readWKTTypeKeyword(in_buffer);
        if (boost::iequals(type, "GEOMETRYCOLLECTION"))
        {
            if (!readWKTEmptyToken(in_buffer))
                parseWKTGeometryCollectionMembers(in_buffer, precise_float_parsing, depth + 1, collection);
        }
        else
        {
            std::visit(
                [&](auto && member)
                {
                    if constexpr (std::is_same_v<std::decay_t<decltype(member)>, Geo::GeometryCollection>)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "A nested geometry collection must have been flattened");
                    else
                        collection.emplace_back(std::forward<decltype(member)>(member));
                },
                parseWKTGeometry(in_buffer, type, precise_float_parsing));
        }
        if (readItemEnding(in_buffer))
            break;
    }
}

GeometricObject parseWKTFormat(ReadBuffer & in_buffer, bool precise_float_parsing)
{
    std::string type = readWKTTypeKeyword(in_buffer);

    skipWKTSeparators(in_buffer);
    char next_symbol = 0;
    /// A dimensioned collection is not supported: it is rejected by `parseWKTGeometry` on the missing '('.
    if (!boost::iequals(type, "GEOMETRYCOLLECTION") && in_buffer.peek(next_symbol)
        && (next_symbol == 'Z' || next_symbol == 'z' || next_symbol == 'M' || next_symbol == 'm'))
    {
        String dimensioned;
        readStringUntilEOF(dimensioned, in_buffer);
        dimensioned.insert(0, type + " ");
        auto normalized = normalizeWKTDimensions(dimensioned, /* allow_two_ordinate_measure = */ false);
        if (!normalized)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error while reading WKT format: invalid dimension tag");
        ReadBufferFromString normalized_buffer(*normalized);
        return parseWKTFormat(normalized_buffer, precise_float_parsing);
    }

    GeometricObject result = parseWKTGeometry(in_buffer, type, precise_float_parsing);

    /// Only separators may follow the geometry (each caller passes a buffer holding a single WKT
    /// value). readWKT rejects trailing tokens, e.g. "POINT(1 2) trailing" or "POINT(1 2))".
    skipWKTSeparators(in_buffer);
    if (!in_buffer.eof())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error while reading WKT format: unexpected trailing data");

    return result;
}

/// Reads a geometry after its type keyword.
static GeometricObject parseWKTGeometry(ReadBuffer & in_buffer, const std::string & type, bool precise_float_parsing)
{
    /// The keyword is matched case-insensitively with boost::iequals, like `readWKT`.
    /// Diagnostics keep the original spelling.
    GeometricObject result;
    if (boost::iequals(type, "POINT"))
    {
        /// A ClickHouse Point is Tuple(Float64, Float64) with no empty representation, so
        /// "POINT EMPTY" is rejected here as it is in readWKT (#110692). Report it explicitly
        /// instead of failing on the missing '('.
        if (readWKTEmptyToken(in_buffer))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error while reading WKT format: empty points are not supported");
        readOpenBracket(in_buffer);
        auto point = parseWKTPoint(in_buffer, precise_float_parsing);
        readCloseBracket(in_buffer);
        result = point;
    }
    else if (boost::iequals(type, "LINESTRING"))
    {
        if (readWKTEmptyToken(in_buffer))
            result = Geo::LineString{};
        else
            result = parseWKTLine(in_buffer, precise_float_parsing);
    }
    else if (boost::iequals(type, "POLYGON"))
    {
        if (readWKTEmptyToken(in_buffer))
            result = Geo::Polygon{};
        else
            result = parseWKTPolygon(in_buffer, precise_float_parsing);
    }
    else if (boost::iequals(type, "MULTIPOINT"))
    {
        if (readWKTEmptyToken(in_buffer))
            result = Geo::MultiPoint{};
        else
            result = parseWKTMultiPoint(in_buffer, precise_float_parsing);
    }
    else if (boost::iequals(type, "MULTILINESTRING"))
    {
        if (readWKTEmptyToken(in_buffer))
            result = Geo::MultiLineString{};
        else
            result = parseWKTMultiLineString(in_buffer, precise_float_parsing);
    }
    else if (boost::iequals(type, "MULTIPOLYGON"))
    {
        if (readWKTEmptyToken(in_buffer))
            result = Geo::MultiPolygon{};
        else
            result = parseWKTMultiPolygon(in_buffer, precise_float_parsing);
    }
    else if (boost::iequals(type, "GEOMETRYCOLLECTION"))
    {
        Geo::GeometryCollection collection;
        if (!readWKTEmptyToken(in_buffer))
            parseWKTGeometryCollectionMembers(in_buffer, precise_float_parsing, 1, collection);
        result = std::move(collection);
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error while reading WKT format: type {}", type);

    return result;
}

DataTypePtr getGeoDataType(GeoType type)
{
    switch (type)
    {
        case GeoType::Point: return DataTypeFactory::instance().get("Point");
        case GeoType::MultiPoint: return DataTypeFactory::instance().get("MultiPoint");
        case GeoType::LineString: return DataTypeFactory::instance().get("LineString");
        case GeoType::Polygon: return DataTypeFactory::instance().get("Polygon");
        case GeoType::MultiLineString: return DataTypeFactory::instance().get("MultiLineString");
        case GeoType::MultiPolygon: return DataTypeFactory::instance().get("MultiPolygon");
        case GeoType::Mixed: return DataTypeFactory::instance().get("Geometry");
        case GeoType::GeometryCollection: return DataTypeFactory::instance().get("GeometryCollection");
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid GeoType: {}", uint8_t(type));
}

static void appendPointToGeoColumn(const Geo::Point & point, IColumn & col)
{
    auto & tuple = assert_cast<ColumnTuple &>(col);
    assert_cast<ColumnFloat64 &>(tuple.getColumn(0)).getData().push_back(point.x);
    assert_cast<ColumnFloat64 &>(tuple.getColumn(1)).getData().push_back(point.y);
}

static void appendMultiPointToGeoColumn(const Geo::MultiPoint & multipoint, IColumn & col)
{
    auto & array = assert_cast<ColumnArray &>(col);

    for (const auto & point : multipoint)
        appendPointToGeoColumn(point, array.getData());

    auto & offsets = array.getOffsets();
    offsets.push_back(offsets.back() + multipoint.size());
}

static void appendLineStringToGeoColumn(const Geo::LineString & line, IColumn & col)
{
    auto & array = assert_cast<ColumnArray &>(col);

    for (const auto & point : line)
        appendPointToGeoColumn(point, array.getData());

    auto & offsets = array.getOffsets();
    offsets.push_back(offsets.back() + line.size());
}

static void appendPolygonToGeoColumn(const Geo::Polygon & polygon, IColumn & col)
{
    auto & array = assert_cast<ColumnArray &>(col);

    /// `Geo::Polygon` always has an exterior ring: it is empty when the polygon has no rings.
    if (polygon.outer.empty() && polygon.inners.empty())
    {
        array.insertDefault();
        return;
    }

    appendLineStringToGeoColumn(Geo::LineString(polygon.outer.begin(), polygon.outer.end()), array.getData());

    for (const auto & inner_circle : polygon.inners)
        appendLineStringToGeoColumn(Geo::LineString(inner_circle.begin(), inner_circle.end()), array.getData());

    auto & offsets = array.getOffsets();
    offsets.push_back(offsets.back() + polygon.inners.size() + 1);
}

static void appendMultiLineStringToGeoColumn(const Geo::MultiLineString & multilinestring, IColumn & col)
{
    auto & array = assert_cast<ColumnArray &>(col);

    for (const auto & line : multilinestring)
        appendLineStringToGeoColumn(line, array.getData());

    auto & offsets = array.getOffsets();
    offsets.push_back(offsets.back() + multilinestring.size());
}

static void appendMultiPolygonToGeoColumn(const Geo::MultiPolygon & multipolygon, IColumn & col)
{
    auto & array = assert_cast<ColumnArray &>(col);

    for (const auto & polygon : multipolygon)
        appendPolygonToGeoColumn(polygon, array.getData());

    auto & offsets = array.getOffsets();
    offsets.push_back(offsets.back() + multipolygon.size());
}

static void appendGeometryCollectionToGeoColumn(const Geo::GeometryCollection & collection, IColumn & col)
{
    auto & array = assert_cast<ColumnArray &>(col);
    auto & members = assert_cast<ColumnVariant &>(array.getData());

    for (const auto & member : collection)
    {
        /// The index of an alternative of `Geo::GeometryCollectionMember` is the discriminator of the member.
        const auto global_discr = static_cast<ColumnVariant::Discriminator>(member.index());
        IColumn & member_col = members.getVariantByGlobalDiscriminator(global_discr);

        /// The discriminator and the offset are recorded before appending, like for `Geometry` below.
        members.getLocalDiscriminators().push_back(members.localDiscriminatorByGlobal(global_discr));
        members.getOffsets().push_back(member_col.size());

        std::visit(
            [&](const auto & geometry)
            {
                using Member = std::decay_t<decltype(geometry)>;
                if constexpr (std::is_same_v<Member, Geo::Point>)
                    appendPointToGeoColumn(geometry, member_col);
                else if constexpr (std::is_same_v<Member, Geo::MultiPoint>)
                    appendMultiPointToGeoColumn(geometry, member_col);
                else if constexpr (std::is_same_v<Member, Geo::LineString>)
                    appendLineStringToGeoColumn(geometry, member_col);
                else if constexpr (std::is_same_v<Member, Geo::MultiLineString>)
                    appendMultiLineStringToGeoColumn(geometry, member_col);
                else if constexpr (std::is_same_v<Member, Geo::Polygon>)
                    appendPolygonToGeoColumn(geometry, member_col);
                else
                    appendMultiPolygonToGeoColumn(geometry, member_col);
            },
            member);
    }

    auto & offsets = array.getOffsets();
    offsets.push_back(offsets.back() + collection.size());
}

/// Global discriminators for the Geometry type (fixed order, new geo types are appended):
/// LineString=0, MultiLineString=1, MultiPolygon=2, Point=3, Polygon=4, Ring=5, MultiPoint=6, GeometryCollection=7
static constexpr ColumnVariant::Discriminator kLineStringDiscriminator = 0;
static constexpr ColumnVariant::Discriminator kMultiLineStringDiscriminator = 1;
static constexpr ColumnVariant::Discriminator kMultiPolygonDiscriminator = 2;
static constexpr ColumnVariant::Discriminator kPointDiscriminator = 3;
static constexpr ColumnVariant::Discriminator kPolygonDiscriminator = 4;
static constexpr ColumnVariant::Discriminator kMultiPointDiscriminator = 6;
static constexpr ColumnVariant::Discriminator kGeometryCollectionDiscriminator = 7;

void appendObjectToGeoColumn(const GeometricObject & object, GeoType type, IColumn & col)
{
    switch (type)
    {
        case GeoType::Point:
            if (!std::holds_alternative<Geo::Point>(object))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Types in parquet mismatched - expected point");
            appendPointToGeoColumn(std::get<Geo::Point>(object), col);
            return;
        case GeoType::MultiPoint:
            if (!std::holds_alternative<Geo::MultiPoint>(object))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Types in parquet mismatched - expected multi point");
            appendMultiPointToGeoColumn(std::get<Geo::MultiPoint>(object), col);
            return;
        case GeoType::LineString:
            if (!std::holds_alternative<Geo::LineString>(object))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Types in parquet mismatched - expected line string");
            appendLineStringToGeoColumn(std::get<Geo::LineString>(object), col);
            return;
        case GeoType::Polygon:
            if (!std::holds_alternative<Geo::Polygon>(object))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Types in parquet mismatched - expected multiline");
            appendPolygonToGeoColumn(std::get<Geo::Polygon>(object), col);
            return;
        case GeoType::MultiLineString:
            if (!std::holds_alternative<Geo::MultiLineString>(object))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Types in parquet mismatched - expected multiline");
            appendMultiLineStringToGeoColumn(std::get<Geo::MultiLineString>(object), col);
            return;
        case GeoType::MultiPolygon:
            if (!std::holds_alternative<Geo::MultiPolygon>(object))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Types in parquet mismatched - expected multi polygon");
            appendMultiPolygonToGeoColumn(std::get<Geo::MultiPolygon>(object), col);
            return;
        case GeoType::GeometryCollection:
            if (!std::holds_alternative<Geo::GeometryCollection>(object))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Types in parquet mismatched - expected geometry collection");
            appendGeometryCollectionToGeoColumn(std::get<Geo::GeometryCollection>(object), col);
            return;
        case GeoType::Mixed:
        {
            auto & variant_col = assert_cast<ColumnVariant &>(col);
            ColumnVariant::Discriminator global_discr = 0;

            if (std::holds_alternative<Geo::Point>(object))
                global_discr = kPointDiscriminator;
            else if (std::holds_alternative<Geo::LineString>(object))
                global_discr = kLineStringDiscriminator;
            else if (std::holds_alternative<Geo::Polygon>(object))
                global_discr = kPolygonDiscriminator;
            else if (std::holds_alternative<Geo::MultiLineString>(object))
                global_discr = kMultiLineStringDiscriminator;
            else if (std::holds_alternative<Geo::MultiPolygon>(object))
                global_discr = kMultiPolygonDiscriminator;
            else if (std::holds_alternative<Geo::MultiPoint>(object))
                global_discr = kMultiPointDiscriminator;
            else if (std::holds_alternative<Geo::GeometryCollection>(object))
                global_discr = kGeometryCollectionDiscriminator;
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown geometry type in WKB/WKT data");

            IColumn & nested_col = variant_col.getVariantByGlobalDiscriminator(global_discr);

            /// Must record discriminator and offset before appending, so offset equals
            /// the pre-insertion size of the nested column.
            auto local_discr = variant_col.localDiscriminatorByGlobal(global_discr);
            variant_col.getLocalDiscriminators().push_back(local_discr);
            variant_col.getOffsets().push_back(nested_col.size());

            if (std::holds_alternative<Geo::Point>(object))
                appendPointToGeoColumn(std::get<Geo::Point>(object), nested_col);
            else if (std::holds_alternative<Geo::LineString>(object))
                appendLineStringToGeoColumn(std::get<Geo::LineString>(object), nested_col);
            else if (std::holds_alternative<Geo::Polygon>(object))
                appendPolygonToGeoColumn(std::get<Geo::Polygon>(object), nested_col);
            else if (std::holds_alternative<Geo::MultiLineString>(object))
                appendMultiLineStringToGeoColumn(std::get<Geo::MultiLineString>(object), nested_col);
            else if (std::holds_alternative<Geo::MultiPoint>(object))
                appendMultiPointToGeoColumn(std::get<Geo::MultiPoint>(object), nested_col);
            else if (std::holds_alternative<Geo::GeometryCollection>(object))
                appendGeometryCollectionToGeoColumn(std::get<Geo::GeometryCollection>(object), nested_col);
            else
                appendMultiPolygonToGeoColumn(std::get<Geo::MultiPolygon>(object), nested_col);

            return;
        }
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid GeoType: {}", uint8_t(type));
}

}
