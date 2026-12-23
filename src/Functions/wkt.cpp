#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionGeometryDomainChecked.h>
#include <Functions/geometryConverters.h>
#include <Functions/geometryFormatting.h>
#include <Columns/ColumnString.h>
#include <IO/WriteBufferFromVector.h>

#include <memory>

namespace DB
{

namespace
{

class FunctionWKT final : public FunctionGeometryDomainChecked
{
public:
    static inline const char * name = "wkt";

    explicit FunctionWKT() = default;

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionWKT>();
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Any) -> String";
    }

    /// The `ColumnsWithTypeAndName` overload lives in the base: it forwards to the check below.
    using FunctionGeometryDomainChecked::getReturnTypeImpl;

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        /// A non-geometry argument is refused during analysis, not only once a row reaches `executeImpl`.
        if (!isGeometryCollection(arguments[0]))
            checkGeometryArgumentIsGeometry(arguments[0]);
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        auto res_column = ColumnString::create();
        auto & chars = res_column->getChars();
        auto & offsets = res_column->getOffsets();
        offsets.resize(input_rows_count);

        WriteBufferFromVector<ColumnString::Chars> out(chars);
        if (isGeometryCollection(arguments[0].type))
        {
            ColumnGeometryCollections collections(*arguments[0].column);
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                writeWKT(out, collections, i);
                offsets[i] = out.count();
            }
        }
        else
        {
            const GeometryKind kind = getGeometryKind(arguments[0].type);
            ColumnGeometries geometries(arguments[0].column, kind, RingCorrection::None, input_rows_count);

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                writeWKT(out, geometries.get(i), kind);
                offsets[i] = out.count();
            }
        }
        out.finalize();

        return res_column;
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }
};

}

REGISTER_FUNCTION(WKT)
{
    FunctionDocumentation::Description description = R"(
Converts a ClickHouse geometry object to its [Well-Known Text (WKT)](https://en.wikipedia.org/wiki/Well-known_text_representation_of_geometry) representation.
    )";
    FunctionDocumentation::Syntax syntax = "wkt(geometry)";
    FunctionDocumentation::Arguments arguments = {
        {"geometry", "Geometry object (Point, MultiPoint, Ring, LineString, MultiLineString, Polygon, MultiPolygon, GeometryCollection).", {"Point", "MultiPoint", "Ring", "LineString", "MultiLineString", "Polygon", "MultiPolygon", "GeometryCollection"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the WKT string representation of the geometry.", {"String"}};
    FunctionDocumentation::Examples examples = {
        {"Basic point", "SELECT wkt((0.0, 1.0))", "POINT(0 1)"},
        {"Geometry collection", "SELECT wkt(readWKT('GEOMETRYCOLLECTION (POINT (1 2), LINESTRING (0 0, 1 1))'))", "GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))"},
        {"Empty geometry collection", "SELECT wkt(readWKT('GEOMETRYCOLLECTION EMPTY'))", "GEOMETRYCOLLECTION EMPTY"}};
    FunctionDocumentation::IntroducedIn introduced_in = {21, 4};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Geo;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionWKT>(documentation);
    factory.registerAlias("WKT", "wkt");
}

}
