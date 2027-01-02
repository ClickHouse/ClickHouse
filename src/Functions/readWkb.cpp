#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeCustomGeo.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <IO/ReadBufferFromString.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeFixedString.h>
#include <Common/Exception.h>
#include <Common/WKB.h>
#include <Functions/geometryConverters.h>
#include <Columns/ColumnVariant.h>
#include <Interpreters/Context.h>

#include <memory>
#include <variant>


namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace Setting
{
    extern const SettingsUInt64 max_wkb_geometry_elements;
}

namespace
{

template <class ReturnDataTypeName, class Geometry, class Serializer, class NameHolder>
class FunctionReadWKB final : public IFunction
{
public:
    explicit FunctionReadWKB(UInt32 max_wkb_elements_) : max_wkb_elements(max_wkb_elements_) {}

    static constexpr const char * name = NameHolder::name;

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        static const String sig = String("(StringOrFixedString) -> ") + ReturnDataTypeName().getName();
        return sig;
    }

    [[nodiscard]] ColumnPtr
    executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        auto column = arguments[0].column;
        Serializer serializer;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            auto str = column->getDataAt(i);
            ReadBufferFromString in_buffer(str);

            auto object = parseWKBFormat(in_buffer, max_wkb_elements);
            if (!std::holds_alternative<Geometry>(object))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Function {}: expected geometry type {}, got variant index {}",
                    NameHolder::name, ReturnDataTypeName().getName(), object.index());
            serializer.add(std::get<Geometry>(object));
        }
        return serializer.finalize();
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    /// An empty string is not WKB.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionReadWKB<ReturnDataTypeName, Geometry, Serializer, NameHolder>>(
            static_cast<UInt32>(std::min<UInt64>(context->getSettingsRef()[Setting::max_wkb_geometry_elements], MAX_WKB_GEOMETRY_ELEMENTS_HARD_LIMIT)));
    }

private:
    UInt32 max_wkb_elements;
};

struct ReadWKBPointNameHolder
{
    static constexpr const char * name = "readWKBPoint";
};

struct ReadWKBLineStringNameHolder
{
    static constexpr const char * name = "readWKBLineString";
};

struct ReadWKBMultiPointNameHolder
{
    static constexpr const char * name = "readWKBMultiPoint";
};

struct ReadWKBMultiLineStringNameHolder
{
    static constexpr const char * name = "readWKBMultiLineString";
};

struct ReadWKBPolygonNameHolder
{
    static constexpr const char * name = "readWKBPolygon";
};

struct ReadWKBMultiPolygonNameHolder
{
    static constexpr const char * name = "readWKBMultiPolygon";
};

struct ReadWKBGeometryCollectionNameHolder
{
    static constexpr const char * name = "readWKBGeometryCollection";
};

class FunctionReadWKBCommon final : public IFunction
{
public:
    /// Must match the global discriminators of the Geometry Variant type.
    enum class WKBTypes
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

    explicit FunctionReadWKBCommon(UInt32 max_wkb_elements_) : max_wkb_elements(max_wkb_elements_) {}

    static constexpr const char * name = "readWKB";

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override { return "(MaybeNullable(String | IsNothing)) -> Geometry"; }

    /// `Geometry` cannot be inside `Nullable`, so a NULL row is written as the NULL of the `Variant`.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    /// These follow `useDefaultImplementationForNulls` by default, keep them for `Dynamic` and `Variant` arguments.
    [[nodiscard]] bool useDefaultImplementationForDynamic() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForVariant() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        auto column = arguments[0].column;
        const UInt8 * null_map = nullptr;
        if (const auto * column_nullable = checkAndGetColumn<ColumnNullable>(column.get()))
        {
            column = column_nullable->getNestedColumnPtr();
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

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            if (null_map && null_map[i])
            {
                discriminators_column->insertValue(ColumnVariant::NULL_DISCRIMINATOR);
                continue;
            }

            auto str = column->getDataAt(i);
            ReadBufferFromString in_buffer(str);

            auto object = parseWKBFormat(in_buffer, max_wkb_elements);
            UInt8 converted_type = -1;
            if (std::holds_alternative<Geo::Point>(object))
            {
                point_serializer.add(std::get<Geo::Point>(object));
                converted_type = static_cast<UInt8>(WKBTypes::Point);
            }
            else if (std::holds_alternative<Geo::LineString>(object))
            {
                linestring_serializer.add(std::get<Geo::LineString>(object));
                converted_type = static_cast<UInt8>(WKBTypes::LineString);
            }
            else if (std::holds_alternative<Geo::Polygon>(object))
            {
                polygon_serializer.add(std::get<Geo::Polygon>(object));
                converted_type = static_cast<UInt8>(WKBTypes::Polygon);
            }
            else if (std::holds_alternative<Geo::MultiLineString>(object))
            {
                multilinestring_serializer.add(std::get<Geo::MultiLineString>(object));
                converted_type = static_cast<UInt8>(WKBTypes::MultiLineString);
            }
            else if (std::holds_alternative<Geo::MultiPolygon>(object))
            {
                multipolygon_serializer.add(std::get<Geo::MultiPolygon>(object));
                converted_type = static_cast<UInt8>(WKBTypes::MultiPolygon);
            }
            else if (std::holds_alternative<Geo::MultiPoint>(object))
            {
                multipoint_serializer.add(std::get<Geo::MultiPoint>(object));
                converted_type = static_cast<UInt8>(WKBTypes::MultiPoint);
            }
            else if (std::holds_alternative<Geo::GeometryCollection>(object))
            {
                geometry_collection_serializer.add(std::get<Geo::GeometryCollection>(object));
                converted_type = static_cast<UInt8>(WKBTypes::GeometryCollection);
            }
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect WKB format value: {}", str);

            discriminators_column->insertValue(converted_type);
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

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionReadWKBCommon>(
            static_cast<UInt32>(std::min<UInt64>(context->getSettingsRef()[Setting::max_wkb_geometry_elements], MAX_WKB_GEOMETRY_ELEMENTS_HARD_LIMIT)));
    }

private:
    UInt32 max_wkb_elements;
};

}

REGISTER_FUNCTION(ReadWKB)
{
    FunctionDocumentation::Description description_point = R"(
Parses a Well-Known Binary (WKB) representation of a Point geometry and returns it in the internal ClickHouse format.
ISO WKB and EWKB inputs with `Z`, `M`, or `ZM` coordinates are accepted. Only X and Y are returned; additional coordinates and any EWKB SRID are discarded without transforming the coordinate reference system.
    )";
    FunctionDocumentation::Syntax syntax_point = "readWKBPoint(wkb_string)";
    FunctionDocumentation::Arguments arguments_point = {
        {"wkb_string", "The input WKB string representing a Point geometry.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_point = {"The function returns a ClickHouse internal representation of the point geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_point =
    {
    {
        "Usage example",
        R"(
SELECT readWKBPoint(unhex('0101000000333333333333f33f3333333333330b40'));
        )",
        R"(
(1.2,3.4)
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_point = {25, 6};
    FunctionDocumentation::Category category_point = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_point = {description_point, syntax_point, arguments_point, {}, returned_value_point, examples_point, introduced_in_point, category_point};

    factory.registerFunction<FunctionReadWKB<DataTypePointName, Geo::Point, PointSerializer, ReadWKBPointNameHolder>>(function_documentation_point);

    FunctionDocumentation::Description description_linestring = R"(
Parses a Well-Known Binary (WKB) representation of a LineString geometry and returns it in the internal ClickHouse format.
ISO WKB and EWKB inputs with `Z`, `M`, or `ZM` coordinates are accepted. Only X and Y are returned; additional coordinates and any EWKB SRID are discarded without transforming the coordinate reference system.
    )";
    FunctionDocumentation::Syntax syntax_linestring = "readWKBLineString(wkb_string)";
    FunctionDocumentation::Arguments arguments_linestring = {{"wkb_string", "The input WKB string representing a LineString geometry.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_linestring = {"Returns returns a ClickHouse internal representation of the linestring geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_linestring =
    {
    {
        "Usage example",
        R"(
SELECT readWKBLineString(unhex('010200000004000000000000000000f03f000000000000f03f0000000000000040000000000000004000000000000008400000000000000840000000000000f03f000000000000f03f'));
        )",
        R"(
[(1,1),(2,2),(3,3),(1,1)]
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_linestring = {25, 6};
    FunctionDocumentation::Category category_linestring = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_linestring = {description_linestring, syntax_linestring, arguments_linestring, {}, returned_value_linestring, examples_linestring, introduced_in_linestring, category_linestring};

    factory.registerFunction<FunctionReadWKB<DataTypeLineStringName, Geo::LineString, LineStringSerializer, ReadWKBLineStringNameHolder>>(function_documentation_linestring);

    FunctionDocumentation::Description description_multipoint = R"(
Parses a Well-Known Binary (WKB) representation of a MultiPoint geometry and returns it in the internal ClickHouse format.
ISO WKB and EWKB inputs with `Z`, `M`, or `ZM` coordinates are accepted. Only X and Y are returned; additional coordinates and any EWKB SRID are discarded without transforming the coordinate reference system.
    )";
    FunctionDocumentation::Syntax syntax_multipoint = "readWKBMultiPoint(wkb_string)";
    FunctionDocumentation::Arguments arguments_multipoint = {{"wkb_string", "The input WKB string representing a MultiPoint geometry.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_multipoint = {"Returns a ClickHouse internal representation of the multipoint geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_multipoint =
    {
    {
        "Usage example",
        R"(
SELECT readWKBMultiPoint(unhex('0104000000020000000101000000000000000000f03f000000000000f03f010100000000000000000000400000000000000040'));
        )",
        R"(
[(1,1),(2,2)]
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_multipoint = {26, 7};
    FunctionDocumentation::Category category_multipoint = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_multipoint = {description_multipoint, syntax_multipoint, arguments_multipoint, {}, returned_value_multipoint, examples_multipoint, introduced_in_multipoint, category_multipoint};

    factory.registerFunction<FunctionReadWKB<DataTypeMultiPointName, Geo::MultiPoint, MultiPointSerializer, ReadWKBMultiPointNameHolder>>(function_documentation_multipoint);

    FunctionDocumentation::Description description_multilinestring = R"(
Parses a Well-Known Binary (WKB) representation of a MultiLineString geometry and returns it in the internal ClickHouse format.
ISO WKB and EWKB inputs with `Z`, `M`, or `ZM` coordinates are accepted. Only X and Y are returned; additional coordinates and any EWKB SRID are discarded without transforming the coordinate reference system.
    )";
    FunctionDocumentation::Syntax syntax_multilinestring = "readWKBMultiLineString(wkb_string)";
    FunctionDocumentation::Arguments arguments_multilinestring = {{"wkb_string", "The input WKB string representing a MultiLineString geometry.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_multilinestring = {"Returns a ClickHouse internal representation of the multilinestring geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_multilinestring =
    {
    {
        "Usage example",
        R"(
SELECT readWKBMultiLineString(unhex('010500000002000000010200000003000000000000000000f03f000000000000f03f0000000000000040000000000000004000000000000008400000000000000840010200000003000000000000000000104000000000000010400000000000001440000000000000144000000000000018400000000000001840'));
        )",
        R"(
[[(1,1),(2,2),(3,3)],[(4,4),(5,5),(6,6)]]
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_multilinestring = {25, 6};
    FunctionDocumentation::Category category_multilinestring = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_multilinestring = {description_multilinestring, syntax_multilinestring, arguments_multilinestring, {}, returned_value_multilinestring, examples_multilinestring, introduced_in_multilinestring, category_multilinestring};

    factory.registerFunction<FunctionReadWKB<DataTypeMultiLineStringName, Geo::MultiLineString, MultiLineStringSerializer, ReadWKBMultiLineStringNameHolder>>(function_documentation_multilinestring);

    FunctionDocumentation::Description description_polygon = R"(
Parses a Well-Known Binary (WKB) representation of a Polygon geometry and returns it in the internal ClickHouse format.
ISO WKB and EWKB inputs with `Z`, `M`, or `ZM` coordinates are accepted. Only X and Y are returned; additional coordinates and any EWKB SRID are discarded without transforming the coordinate reference system.
    )";
    FunctionDocumentation::Syntax syntax_polygon = "readWKBPolygon(wkb_string)";
    FunctionDocumentation::Arguments arguments_polygon = {{"wkb_string", "The input WKB string representing a Polygon geometry.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_polygon = {"Returns a ClickHouse internal representation of the Polygon geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_polygon =
    {
    {
        "Usage example",
        R"(
SELECT
    toTypeName(readWKBPolygon(unhex('010300000001000000050000000000000000000040000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000244000000000000000400000000000000000'))) AS type,
    readWKBPolygon(unhex('010300000001000000050000000000000000000040000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000244000000000000000400000000000000000'));
        )",
        R"DOCS_MD(
Polygon	[[(2,0),(10,0),(10,10),(0,10),(2,0)]]
        )DOCS_MD"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_polygon = {25, 6};
    FunctionDocumentation::Category category_polygon = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_polygon = {description_polygon, syntax_polygon, arguments_polygon, {}, returned_value_polygon, examples_polygon, introduced_in_polygon, category_polygon};

    factory.registerFunction<FunctionReadWKB<DataTypePolygonName, Geo::Polygon, PolygonSerializer, ReadWKBPolygonNameHolder>>(function_documentation_polygon);

    FunctionDocumentation::Description description_multipolygon = R"(
Parses a Well-Known Binary (WKB) representation of a MultiPolygon geometry and returns it in the internal ClickHouse format.
ISO WKB and EWKB inputs with `Z`, `M`, or `ZM` coordinates are accepted. Only X and Y are returned; additional coordinates and any EWKB SRID are discarded without transforming the coordinate reference system.
    )";
    FunctionDocumentation::Syntax syntax_multipolygon = "readWKBMultiPolygon(wkb_string)";
    FunctionDocumentation::Arguments arguments_multipolygon = {{"wkb_string", "The input WKB string representing a MultiPolygon geometry.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_multipolygon = {"Returns a ClickHouse internal representation of the MultiPolygon geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_multipolygon =
    {
    {
        "Usage example",
        R"(
SELECT
    toTypeName(readWKBMultiPolygon(unhex('0106000000020000000103000000020000000500000000000000000000400000000000000000000000000000244000000000000000000000000000002440000000000000244000000000000000000000000000002440000000000000004000000000000000000500000000000000000010400000000000001040000000000000144000000000000010400000000000001440000000000000144000000000000010400000000000001440000000000000104000000000000010400103000000010000000400000000000000000024c000000000000024c000000000000024c000000000000022c000000000000022c0000000000000244000000000000024c000000000000024c0'))) AS type,
    readWKBMultiPolygon(unhex('0106000000020000000103000000020000000500000000000000000000400000000000000000000000000000244000000000000000000000000000002440000000000000244000000000000000000000000000002440000000000000004000000000000000000500000000000000000010400000000000001040000000000000144000000000000010400000000000001440000000000000144000000000000010400000000000001440000000000000104000000000000010400103000000010000000400000000000000000024c000000000000024c000000000000024c000000000000022c000000000000022c0000000000000244000000000000024c000000000000024c0')) FORMAT Vertical;
        )",
        R"(
Row 1:
──────
type:                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         MultiPolygon
readWKBMultiPolygon(unhex('0106000000020000000103000000020000000500000000000000000000400000000000000000000000000000244000000000000000000000000000002440000000000000244000000000000000000000000000002440000000000000004000000000000000000500000000000000000010400000000000001040000000000000144000000000000010400000000000001440000000000000144000000000000010400000000000001440000000000000104000000000000010400103000000010000000400000000000000000024c000000000000024c000000000000024c000000000000022c000000000000022c0000000000000244000000000000024c000000000000024c0')): [[[(2,0),(10,0),(10,10),(0,10),(2,0)],[(4,4),(5,4),(5,5),(4,5),(4,4)]],[[(-10,-10),(-10,-9),(-9,10),(-10,-10)]]]
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_multipolygon = {25, 6};
    FunctionDocumentation::Category category_multipolygon = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_multipolygon = {description_multipolygon, syntax_multipolygon, arguments_multipolygon, {}, returned_value_multipolygon, examples_multipolygon, introduced_in_multipolygon, category_multipolygon};

    factory.registerFunction<FunctionReadWKB<DataTypeMultiPolygonName, Geo::MultiPolygon, MultiPolygonSerializer, ReadWKBMultiPolygonNameHolder>>(function_documentation_multipolygon);

    FunctionDocumentation::Description description_geometry_collection = R"(
Parses a Well-Known Binary (WKB) representation of a GeometryCollection and returns it in the internal ClickHouse format.

The members keep the order of the input. A member that is a collection is not stored as such: its members are put in its place.
The nesting of collections is limited by 128 levels.
The setting `max_wkb_geometry_elements` limits the number of members of every collection of the input and of the result.
    )";
    FunctionDocumentation::Syntax syntax_geometry_collection = "readWKBGeometryCollection(wkb_string)";
    FunctionDocumentation::Arguments arguments_geometry_collection = {{"wkb_string", "The input WKB string representing a GeometryCollection.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_geometry_collection = {"Returns a GeometryCollection", {"GeometryCollection"}};
    FunctionDocumentation::Examples examples_geometry_collection =
    {
    {
        "Usage example",
        R"(
SELECT readWKBGeometryCollection(unhex('0107000000020000000101000000000000000000F03F000000000000004001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F')) AS gc, toTypeName(gc);
        )",
        R"DOCS_MD(
[(1,2),[(0,0),(1,1)]]	GeometryCollection
        )DOCS_MD"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_geometry_collection = {27, 1};
    FunctionDocumentation::Category category_geometry_collection = FunctionDocumentation::Category::Geo;
    FunctionDocumentation function_documentation_geometry_collection = {description_geometry_collection, syntax_geometry_collection, arguments_geometry_collection, {}, returned_value_geometry_collection, examples_geometry_collection, introduced_in_geometry_collection, category_geometry_collection};

    factory.registerFunction<FunctionReadWKB<DataTypeGeometryCollectionName, Geo::GeometryCollection, GeometryCollectionSerializer, ReadWKBGeometryCollectionNameHolder>>(function_documentation_geometry_collection);

    factory.registerAlias("ST_GeomCollFromWKB", ReadWKBGeometryCollectionNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_PointFromWKB", ReadWKBPointNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_LineFromWKB", ReadWKBLineStringNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_MPointFromWKB", ReadWKBMultiPointNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_MLineFromWKB", ReadWKBMultiLineStringNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_PolyFromWKB", ReadWKBPolygonNameHolder::name, FunctionFactory::Case::Insensitive);
    factory.registerAlias("ST_MPolyFromWKB", ReadWKBMultiPolygonNameHolder::name, FunctionFactory::Case::Insensitive);

    FunctionDocumentation::Description description_common = R"(
Parses a Well-Known Binary (WKB) representation of a Geometry and returns it in the internal ClickHouse format.
ISO WKB and EWKB inputs with `Z`, `M`, or `ZM` coordinates are accepted. Only X and Y are returned; additional coordinates and any EWKB SRID are discarded without transforming the coordinate reference system.
    )";
    FunctionDocumentation::Syntax syntax_common = "readWKB(wkb_string)";
    FunctionDocumentation::Arguments arguments_common = {{"wkb_string", "The input WKB string representing a Point geometry.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_common = {"Returns a ClickHouse internal representation of the Geometry.", {"Geo"}};
    FunctionDocumentation::Examples examples_common =
    {
    {
        "Usage example",
        R"(
SELECT readWKB(unhex('010300000001000000050000000000000000000040000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000244000000000000000400000000000000000'));
        )",
        R"(
[[(2,0),(10,0),(10,10),(0,10),(2,0)]]
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_common = {25, 12};
    FunctionDocumentation::Category category_common = FunctionDocumentation::Category::Geo;
    FunctionDocumentation function_documentation_common = {description_common, syntax_common, arguments_common, {}, returned_value_common, examples_common, introduced_in_common, category_common};

    factory.registerFunction<FunctionReadWKBCommon>(function_documentation_common);

    /// This was initially added by mistake, but we have to keep it:
    factory.registerAlias("readWkb", "readWKB");
}

}
