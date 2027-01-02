#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVariant.h>
#include <DataTypes/DataTypeCustomGeo.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/geometryConverters.h>

#include <Common/Geometry/WKT.h>
#include <Common/StringUtils.h>

#include <cctype>
#include <string>
#include <memory>
#include <type_traits>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_TEXT;
}

namespace
{

/// Reads the WKT of a geometry of the type `T`.
/// "POINT EMPTY" is valid WKT, but a ClickHouse Point is a fixed Tuple(Float64, Float64)
/// with no empty representation, so it is rejected.
/// (The name differs from `Geo::readWKT` on purpose: an unqualified call would find that one by its argument.)
template <typename T>
void readGeometry(std::string_view str, T & out)
{
    if constexpr (std::is_same_v<T, Geo::Point>)
    {
        if (!Geo::readWKT(str, out))
            throw Exception(ErrorCodes::CANNOT_PARSE_TEXT, "Empty points are not supported: {}", str);
    }
    else
        Geo::readWKT(str, out);
}

template <class DataTypeName, class Geometry, class Serializer, class NameHolder>
class FunctionReadWKT final : public IFunction
{
public:
    explicit FunctionReadWKT() = default;

    static constexpr const char * name = NameHolder::name;

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(String) -> " + DataTypeName{}.getName();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        const auto & column_string = checkAndGetColumn<ColumnString>(*arguments[0].column);

        Serializer serializer;

        /// The reader clears the geometry, and its memory is reused between rows.
        Geometry geometry;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            readGeometry(column_string.getDataAt(i), geometry);
            serializer.add(geometry);
        }

        return serializer.finalize();
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }

    /// An empty string is not WKT.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionReadWKT<DataTypeName, Geometry, Serializer, NameHolder>>();
    }
};

class FunctionReadWKTCommon final : public IFunction
{
public:
    /// Must match the global discriminators of the Geometry Variant type.
    enum class WKTTypes
    {
        LineString,
        MultiLineString,
        MultiPolygon,
        Point,
        Polygon,
        Ring,
        MultiPoint,
        GeometryCollection,
    };

    explicit FunctionReadWKTCommon() = default;

    static constexpr const char * name = "readWKT";

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override { return "(MaybeNullable(String | IsNothing)) -> Geometry"; }

    /// `Geometry` cannot be inside `Nullable`, so a NULL row is written as the NULL of the `Variant`.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    /// These follow `useDefaultImplementationForNulls` by default, keep them for `Dynamic` and `Variant` arguments.
    [[nodiscard]] bool useDefaultImplementationForDynamic() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForVariant() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        const IColumn * column = arguments[0].column.get();
        const UInt8 * null_map = nullptr;
        if (const auto * column_nullable = checkAndGetColumn<ColumnNullable>(column))
        {
            column = &column_nullable->getNestedColumn();
            if (const auto * null_map_column = column_nullable->tryGetNullMapColumn())
                null_map = null_map_column->getData().data();
        }

        PointSerializer point_serializer;
        MultiPointSerializer multipoint_serializer;
        LineStringSerializer linestring_serializer;
        PolygonSerializer polygon_serializer;
        MultiLineStringSerializer multilinestring_serializer;
        MultiPolygonSerializer multipolygon_serializer;
        RingSerializer ring_serializer;
        GeometryCollectionSerializer geometry_collection_serializer;

        auto discriminators_column = ColumnVariant::ColumnDiscriminators::create();

        /// The geometries of the rows of each type: the reader clears them, and their memory is reused.
        Geo::LineString linestring;
        Geo::Polygon polygon;
        Geo::MultiLineString multilinestring;
        Geo::MultiPolygon multipolygon;
        Geo::Ring ring;
        Geo::MultiPoint multipoint;
        Geo::GeometryCollection geometry_collection;

        /// The type prefix may be preceded by whitespace, which the WKT grammar (and the typed
        /// readWKT* readers) accept; strip it before matching so readWKT stays consistent.
        auto has_prefix = [](std::string_view data, std::string_view target_prefix)
        {
            size_t begin = 0;
            while (begin < data.size() && isWhitespaceASCII(data[begin]))
                ++begin;
            data.remove_prefix(begin);
            if (data.size() < target_prefix.size())
                return false;
            for (size_t pos = 0; pos < target_prefix.size(); ++pos)
                if (toLowerASCII(data[pos]) != target_prefix[pos])
                    return false;
            return true;
        };

        auto add_type = [&](WKTTypes type) { discriminators_column->insertValue(static_cast<UInt8>(type)); };

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            if (null_map && null_map[i])
            {
                discriminators_column->insertValue(ColumnVariant::NULL_DISCRIMINATOR);
                continue;
            }

            const std::string_view str = column->getDataAt(i);

            if (has_prefix(str, "point"))
            {
                Geo::Point point;
                readGeometry(str, point);
                point_serializer.add(point);
                add_type(WKTTypes::Point);
                continue;
            }

            if (has_prefix(str, "linestring"))
            {
                readGeometry(str, linestring);
                linestring_serializer.add(linestring);
                add_type(WKTTypes::LineString);
                continue;
            }

            if (has_prefix(str, "polygon"))
            {
                readGeometry(str, polygon);
                polygon_serializer.add(polygon);
                add_type(WKTTypes::Polygon);
                continue;
            }

            if (has_prefix(str, "multilinestring"))
            {
                readGeometry(str, multilinestring);
                multilinestring_serializer.add(multilinestring);
                add_type(WKTTypes::MultiLineString);
                continue;
            }

            if (has_prefix(str, "multipolygon"))
            {
                readGeometry(str, multipolygon);
                multipolygon_serializer.add(multipolygon);
                add_type(WKTTypes::MultiPolygon);
                continue;
            }

            if (has_prefix(str, "ring"))
            {
                readGeometry(str, ring);
                ring_serializer.add(ring);
                add_type(WKTTypes::Ring);
                continue;
            }

            if (has_prefix(str, "multipoint"))
            {
                readGeometry(str, multipoint);
                multipoint_serializer.add(multipoint);
                add_type(WKTTypes::MultiPoint);
                continue;
            }

            if (has_prefix(str, "geometrycollection"))
            {
                readGeometry(str, geometry_collection);
                geometry_collection_serializer.add(geometry_collection);
                add_type(WKTTypes::GeometryCollection);
                continue;
            }

            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect WKT format value: {}", str);
        }

        Columns result_columns;
        result_columns.push_back(linestring_serializer.finalize());
        result_columns.push_back(multilinestring_serializer.finalize());
        result_columns.push_back(multipolygon_serializer.finalize());
        result_columns.push_back(point_serializer.finalize());
        result_columns.push_back(polygon_serializer.finalize());
        result_columns.push_back(ring_serializer.finalize());
        result_columns.push_back(multipoint_serializer.finalize());
        result_columns.push_back(geometry_collection_serializer.finalize());

        return ColumnVariant::create(std::move(discriminators_column), result_columns);
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionReadWKTCommon>(); }
};

struct ReadWKTPointNameHolder
{
    static constexpr const char * name = "readWKTPoint";
};

struct ReadWKTLineStringNameHolder
{
    static constexpr const char * name = "readWKTLineString";
};

struct ReadWKTMultiPointNameHolder
{
    static constexpr const char * name = "readWKTMultiPoint";
};

struct ReadWKTMultiLineStringNameHolder
{
    static constexpr const char * name = "readWKTMultiLineString";
};

struct ReadWKTRingNameHolder
{
    static constexpr const char * name = "readWKTRing";
};

struct ReadWKTPolygonNameHolder
{
    static constexpr const char * name = "readWKTPolygon";
};

struct ReadWKTMultiPolygonNameHolder
{
    static constexpr const char * name = "readWKTMultiPolygon";
};

struct ReadWKTGeometryCollectionNameHolder
{
    static constexpr const char * name = "readWKTGeometryCollection";
};

}

REGISTER_FUNCTION(ReadWKT)
{
    FunctionDocumentation::Description description_point = R"(
The `readWKTPoint` function in ClickHouse parses a Well-Known Text (WKT) representation of a Point geometry and returns a point in the internal ClickHouse format.
    )";
    FunctionDocumentation::Syntax syntax_point = "readWKTPoint(wkt_string)";
    FunctionDocumentation::Arguments arguments_point = {{"wkt_string", "The input WKT string representing a Point geometry.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_point = {"Returns a ClickHouse internal representation of the Point geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_point = {{"Usage example", "SELECT readWKTPoint('POINT (1.2 3.4)');", "(1.2,3.4)"}};
    FunctionDocumentation::IntroducedIn introduced_in_point = {21, 4};
    FunctionDocumentation::Category category_point = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_point = {description_point, syntax_point, arguments_point, {}, returned_value_point, examples_point, introduced_in_point, category_point};

    factory.registerFunction<FunctionReadWKT<DataTypePointName, Geo::Point, PointSerializer, ReadWKTPointNameHolder>>(function_documentation_point);

    FunctionDocumentation::Description description_linestring = R"(
Parses a Well-Known Text (WKT) representation of a LineString geometry and returns it in the internal ClickHouse format.
    )";
    FunctionDocumentation::Syntax syntax_linestring = "readWKTLineString(wkt_string)";
    FunctionDocumentation::Arguments arguments_linestring = {
        {"wkt_string", "The input WKT string representing a LineString geometry.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_linestring = {"Returns a ClickHouse internal representation of the linestring geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_linestring =
    {
    {
        "Usage example",
        "SELECT readWKTLineString('LINESTRING (1 1, 2 2, 3 3, 1 1)');",
        R"(
┌─readWKTLineString('LINESTRING (1 1, 2 2, 3 3, 1 1)')─┐
│ [(1,1),(2,2),(3,3),(1,1)]                            │
└──────────────────────────────────────────────────────┘
        )"
    },
    {
        "LineString example",
        "SELECT toTypeName(readWKTLineString('LINESTRING (1 1, 2 2, 3 3, 1 1)'));",
        R"(
┌─toTypeName(readWKTLineString('LINESTRING (1 1, 2 2, 3 3, 1 1)'))─┐
│ LineString                                                       │
└──────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_linestring = {21, 4};
    FunctionDocumentation::Category category_linestring = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_linestring = {description_linestring, syntax_linestring, arguments_linestring, {}, returned_value_linestring, examples_linestring, introduced_in_linestring, category_linestring};

    factory.registerFunction<FunctionReadWKT<DataTypeLineStringName, Geo::LineString, LineStringSerializer, ReadWKTLineStringNameHolder>>(function_documentation_linestring);

    FunctionDocumentation::Description description_multipoint = R"(
Parses a Well-Known Text (WKT) representation of a MultiPoint geometry and returns it in the internal ClickHouse format.
    )";
    FunctionDocumentation::Syntax syntax_multipoint = "readWKTMultiPoint(wkt_string)";
    FunctionDocumentation::Arguments arguments_multipoint = {
        {"wkt_string", "The input WKT string representing a MultiPoint geometry.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_multipoint = {"Returns a ClickHouse internal representation of the multipoint geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_multipoint = {
    {
        "Usage example",
        "SELECT readWKTMultiPoint('MULTIPOINT (1 1, 2 2, 3 3)');",
        R"(
┌─readWKTMultiPoint('MULTIPOINT (1 1, 2 2, 3 3)')─┐
│ [(1,1),(2,2),(3,3)]                             │
└─────────────────────────────────────────────────┘
        )"
    },
    {
        "MultiPoint example",
        "SELECT toTypeName(readWKTMultiPoint('MULTIPOINT (1 1, 2 2)'));",
        R"(
┌─toTypeName(readWKTMultiPoint('MULTIPOINT (1 1, 2 2)'))─┐
│ MultiPoint                                             │
└────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_multipoint = {26, 7};
    FunctionDocumentation::Category category_multipoint = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_multipoint = {description_multipoint, syntax_multipoint, arguments_multipoint, {}, returned_value_multipoint, examples_multipoint, introduced_in_multipoint, category_multipoint};

    factory.registerFunction<FunctionReadWKT<DataTypeMultiPointName, Geo::MultiPoint, MultiPointSerializer, ReadWKTMultiPointNameHolder>>(function_documentation_multipoint);

    FunctionDocumentation::Description description_multilinestring = R"(
Parses a Well-Known Text (WKT) representation of a MultiLineString geometry and returns it in the internal ClickHouse format.
    )";
    FunctionDocumentation::Syntax syntax_multilinestring = "readWKTMultiLineString(wkt_string)";
    FunctionDocumentation::Arguments arguments_multilinestring = {
        {"wkt_string", "The input WKT string representing a MultiLineString geometry.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_multilinestring = {"Returns the function returns a ClickHouse internal representation of the multilinestring geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_multilinestring = {
    {
        "Usage example",
        "SELECT readWKTMultiLineString('MULTILINESTRING ((1 1, 2 2, 3 3), (4 4, 5 5, 6 6))');",
        R"(
┌─readWKTMultiLineString('MULTILINESTRING ((1 1, 2 2, 3 3), (4 4, 5 5, 6 6))')─┐
│ [[(1,1),(2,2),(3,3)],[(4,4),(5,5),(6,6)]]                                    │
└──────────────────────────────────────────────────────────────────────────────┘

        )"
    },
    {
        "MultiLineString example",
        "SELECT toTypeName(readWKTMultiLineString('MULTILINESTRING ((1 1, 2 2, 3 3, 1 1))'));",
        R"(
┌─toTypeName(readWKTMultiLineString('MULTILINESTRING ((1 1, 2 2, 3 3, 1 1))'))─┐
│ MultiLineString                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_multilinestring = {21, 4};
    FunctionDocumentation::Category category_multilinestring = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_multilinestring = {description_multilinestring, syntax_multilinestring, arguments_multilinestring, {}, returned_value_multilinestring, examples_multilinestring, introduced_in_multilinestring, category_multilinestring};

    factory.registerFunction<FunctionReadWKT<DataTypeMultiLineStringName, Geo::MultiLineString, MultiLineStringSerializer, ReadWKTMultiLineStringNameHolder>>(function_documentation_multilinestring);

    FunctionDocumentation::Description description_ring = R"(
Parses a Well-Known Text (WKT) representation of a Polygon geometry and returns a ring (closed linestring) in the internal ClickHouse format.
    )";
    FunctionDocumentation::Syntax syntax_ring = "readWKTRing(wkt_string)";
    FunctionDocumentation::Arguments arguments_ring = {{"wkt_string", "The input WKT string representing a Polygon geometry.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_ring = {"Returns a ClickHouse internal representation of the ring (closed linestring) geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_ring = {{"Usage example", "SELECT readWKTRing('POLYGON ((1 1, 2 2, 3 3, 1 1))');", "[(1,1),(2,2),(3,3),(1,1)]"}};
    FunctionDocumentation::IntroducedIn introduced_in_ring = {21, 4};
    FunctionDocumentation::Category category_ring = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_ring = {description_ring, syntax_ring, arguments_ring, {}, returned_value_ring, examples_ring, introduced_in_ring, category_ring};

    factory.registerFunction<FunctionReadWKT<DataTypeRingName, Geo::Ring, RingSerializer, ReadWKTRingNameHolder>>(function_documentation_ring);

    FunctionDocumentation::Description description_polygon = R"(
Converts a WKT (Well Known Text) MultiPolygon into a Polygon type.
    )";
    FunctionDocumentation::Syntax syntax_polygon = "readWKTPolygon(wkt_string)";
    FunctionDocumentation::Arguments arguments_polygon = {{"wkt_string", "String starting with `POLYGON`", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_polygon = {"Returns a Polygon", {"Polygon"}};
    FunctionDocumentation::Examples examples_polygon =
    {
    {
        "Usage example",
        R"(
SELECT
    toTypeName(readWKTPolygon('POLYGON((2 0,10 0,10 10,0 10,2 0))')) AS type,
    readWKTPolygon('POLYGON((2 0,10 0,10 10,0 10,2 0))') AS output
        )",
        R"DOCS_MD(
Polygon	[[(2,0),(10,0),(10,10),(0,10),(2,0)]]
        )DOCS_MD"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_polygon = {21, 4};
    FunctionDocumentation::Category category_polygon = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_polygon = {description_polygon, syntax_polygon, arguments_polygon, {}, returned_value_polygon, examples_polygon, introduced_in_polygon, category_polygon};

    factory.registerFunction<FunctionReadWKT<DataTypePolygonName, Geo::Polygon, PolygonSerializer, ReadWKTPolygonNameHolder>>(function_documentation_polygon);

    FunctionDocumentation::Description description_multipolygon = R"(
Converts a WKT (Well Known Text) MultiPolygon into a MultiPolygon type.
    )";
    FunctionDocumentation::Syntax syntax_multipolygon = "readWKTMultiPolygon(wkt_string)";
    FunctionDocumentation::Arguments arguments_multipolygon = {{"wkt_string", "String starting with `MULTIPOLYGON`", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_multipolygon = {"Returns a MultiPolygon", {"MultiPolygon"}};
    FunctionDocumentation::Examples examples_multipolygon =
    {
    {
        "Usage example",
        R"(
SELECT
    toTypeName(readWKTMultiPolygon('MULTIPOLYGON(((2 0,10 0,10 10,0 10,2 0),(4 4,5 4,5 5,4 5,4 4)),((-10 -10,-10 -9,-9 10,-10 -10)))')) AS type,
    readWKTMultiPolygon('MULTIPOLYGON(((2 0,10 0,10 10,0 10,2 0),(4 4,5 4,5 5,4 5,4 4)),((-10 -10,-10 -9,-9 10,-10 -10)))') AS output
        )",
        R"DOCS_MD(
MultiPolygon	[[[(2,0),(10,0),(10,10),(0,10),(2,0)],[(4,4),(5,4),(5,5),(4,5),(4,4)]],[[(-10,-10),(-10,-9),(-9,10),(-10,-10)]]]
        )DOCS_MD"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_multipolygon = {21, 4};
    FunctionDocumentation::Category category_multipolygon = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_multipolygon = {description_multipolygon, syntax_multipolygon, arguments_multipolygon, {}, returned_value_multipolygon, examples_multipolygon, introduced_in_multipolygon, category_multipolygon};

    factory.registerFunction<FunctionReadWKT<DataTypeMultiPolygonName, Geo::MultiPolygon, MultiPolygonSerializer, ReadWKTMultiPolygonNameHolder>>(function_documentation_multipolygon);

    FunctionDocumentation::Description description_geometry_collection = R"(
Parses a Well-Known Text (WKT) representation of a GeometryCollection and returns it in the internal ClickHouse format.

The members keep the order of the text. A member that is a collection is not stored as such: its members are put in its place.
The nesting of collections is limited by 128 levels. An empty point (`POINT EMPTY`) cannot be a member.
    )";
    FunctionDocumentation::Syntax syntax_geometry_collection = "readWKTGeometryCollection(wkt_string)";
    FunctionDocumentation::Arguments arguments_geometry_collection = {
        {"wkt_string", "String starting with `GEOMETRYCOLLECTION`", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_geometry_collection = {"Returns a GeometryCollection", {"GeometryCollection"}};
    FunctionDocumentation::Examples examples_geometry_collection =
    {
    {
        "Usage example",
        "SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2), LINESTRING(0 0, 1 1))') AS gc, toTypeName(gc);",
        R"(
┌─gc────────────────────┬─toTypeName(gc)─────┐
│ [(1,2),[(0,0),(1,1)]] │ GeometryCollection │
└───────────────────────┴────────────────────┘
        )"
    },
    {
        "Nested collections are flattened",
        "SELECT wkt(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2), GEOMETRYCOLLECTION(POINT(3 4), GEOMETRYCOLLECTION EMPTY))'));",
        "GEOMETRYCOLLECTION(POINT(1 2),POINT(3 4))"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_geometry_collection = {27, 1};
    FunctionDocumentation::Category category_geometry_collection = FunctionDocumentation::Category::Geo;
    FunctionDocumentation function_documentation_geometry_collection = {description_geometry_collection, syntax_geometry_collection, arguments_geometry_collection, {}, returned_value_geometry_collection, examples_geometry_collection, introduced_in_geometry_collection, category_geometry_collection};

    factory.registerFunction<FunctionReadWKT<DataTypeGeometryCollectionName, Geo::GeometryCollection, GeometryCollectionSerializer, ReadWKTGeometryCollectionNameHolder>>(function_documentation_geometry_collection);

    FunctionDocumentation::Description description_common = R"(
Parses a Well-Known Text (WKT) representation of Geometry and returns it in the internal ClickHouse format.

The type of the geometry is taken from the text: `POINT`, `MULTIPOINT`, `LINESTRING`, `MULTILINESTRING`, `POLYGON`, `MULTIPOLYGON` or `GEOMETRYCOLLECTION`.
    )";
    FunctionDocumentation::Syntax syntax_common = "readWKT(wkt_string)";
    FunctionDocumentation::Arguments arguments_common = {{"wkt_string", "The input WKT string representing a LineString geometry.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_common = {"Returns a ClickHouse internal representation of the Geometry."};
    FunctionDocumentation::Examples examples_common =
    {
    {
        "Usage example",
        "SELECT readWKT('LINESTRING (1 1, 2 2, 3 3, 1 1)');",
        R"(
┌─readWKT('LINESTRING (1 1, 2 2, 3 3, 1 1)')─┐
│ [(1,1),(2,2),(3,3),(1,1)]                  │
└────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_common = {25, 12};
    FunctionDocumentation::Category category_common = FunctionDocumentation::Category::Geo;
    FunctionDocumentation function_documentation_common = {description_common, syntax_common, arguments_common, {}, returned_value_common, examples_common, introduced_in_common, category_common};

    factory.registerFunction<FunctionReadWKTCommon>(function_documentation_common);

    /// This was initially added by mistake, but we have to keep it:
    factory.registerAlias("readWkt", "readWKT");

    /// The names of PostGIS. Unlike PostGIS, which returns NULL for a geometry of another type, these throw an exception.
    factory.registerAlias("ST_PointFromText", ReadWKTPointNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_LineFromText", ReadWKTLineStringNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_PolyFromText", ReadWKTPolygonNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_PolygonFromText", ReadWKTPolygonNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_MPointFromText", ReadWKTMultiPointNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_MultiPointFromText", ReadWKTMultiPointNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_MLineFromText", ReadWKTMultiLineStringNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_MultiLineStringFromText", ReadWKTMultiLineStringNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_MPolyFromText", ReadWKTMultiPolygonNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_MultiPolygonFromText", ReadWKTMultiPolygonNameHolder::name, FunctionFactory::Case::Insensitive);
}

}
