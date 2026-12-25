#include <Functions/FunctionFactory.h>
#include <Functions/FunctionGeometryDomainChecked.h>
#include <Functions/geometryConverters.h>

#include <Common/Geometry/Measures.h>


#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>

#include <memory>
#include <string>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

template <typename CoordinateSystem>
class FunctionPolygonPerimeter final : public FunctionGeometryDomainChecked
{
public:
    static const char * name;

    explicit FunctionPolygonPerimeter() = default;

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionPolygonPerimeter>();
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool isVariadic() const override
    {
        return false;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Any) -> Float64";
    }

    /// The `ColumnsWithTypeAndName` overload lives in the base: it forwards to the check below.
    using FunctionGeometryDomainChecked::getReturnTypeImpl;

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        checkGeometryArgumentIsNotPoint(getGeometryKind(arguments[0]), getName());
        return make_intrusive<DataTypeFloat64>();
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeFloat64>();
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t input_rows_count) const override
    {
        auto res_column = ColumnFloat64::create();
        auto & res_data = res_column->getData();
        res_data.reserve(input_rows_count);

        const GeometryKind kind = getGeometryKind(arguments[0].type);
        if (kind == GeometryKind::Point)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "The argument of function {} must not be Point", getName());

        ColumnGeometries geometries(arguments[0].column, kind, RingCorrection::None, input_rows_count);
        for (size_t i = 0; i < input_rows_count; ++i)
            res_data.push_back(Geo::perimeter<CoordinateSystem>(geometries.get(i)));

        return res_column;
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }
};

template <>
const char * FunctionPolygonPerimeter<Geo::Cartesian>::name = "polygonPerimeterCartesian";

template <>
const char * FunctionPolygonPerimeter<Geo::Spherical>::name = "polygonPerimeterSpherical";

}

REGISTER_FUNCTION(PolygonPerimeter)
{
    FunctionDocumentation::Description description_cartesian = R"(
Calculates the perimeter of a polygon: the length of the lines through the points of its rings as they are stored.
A ring that is stored without its closing point is not closed, so the segment from its last point to its first one is not counted;
[`perimeterCartesian`](/reference/functions/regular-functions/geo/geometry#perimetercartesian) counts it.
    )";
    FunctionDocumentation::Syntax syntax_cartesian = "polygonPerimeterCartesian(polygon)";
    FunctionDocumentation::Arguments arguments_cartesian = {
        {"polygon", "A Polygon value.", {"Polygon"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_cartesian = {"Returns the perimeter of the polygon.", {"Float64"}};
    FunctionDocumentation::Examples examples_cartesian =
    {
    {
        "Usage example",
        R"(
SELECT polygonPerimeterCartesian([[[(0., 0.), (0., 5.), (5., 5.), (5., 0.)]]])
        )",
        R"(
15
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_cartesian = {21, 4};
    FunctionDocumentation::Category category_cartesian = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_cartesian = {description_cartesian, syntax_cartesian, arguments_cartesian, {}, returned_value_cartesian, examples_cartesian, introduced_in_cartesian, category_cartesian};

    factory.registerFunction<FunctionPolygonPerimeter<Geo::Cartesian>>(function_documentation_cartesian);

    FunctionDocumentation::Description description_spherical = R"(
Calculates the perimeter of the polygon on a sphere: the length of the lines through the points of its rings as they are stored.
A ring that is stored without its closing point is not closed, so the segment from its last point to its first one is not counted;
[`perimeterSpherical`](/reference/functions/regular-functions/geo/geometry#perimeterspherical) counts it.
    )";
    FunctionDocumentation::Syntax syntax_spherical = "polygonPerimeterSpherical(polygon)";
    FunctionDocumentation::Arguments arguments_spherical = {{"polygon", "A value of type [`Polygon`](/reference/data-types/geo#polygon)"}};
    FunctionDocumentation::ReturnedValue returned_value_spherical = {"The perimeter of the polygon on a sphere", {"Float64"}};
    FunctionDocumentation::Examples examples_spherical = {{"spherical_example",
                  R"(
SELECT round(polygonPerimeterSpherical([[[(4.346693, 50.858306), (4.367945, 50.852455), (4.366227, 50.840809), (4.344961, 50.833264), (4.338074, 50.848677), (4.346693, 50.858306)]]]), 6)
                  )",
                  R"(
0.001201
                  )"}};
    FunctionDocumentation::IntroducedIn introduced_in_spherical = {21, 4};
    FunctionDocumentation::Category category_spherical = FunctionDocumentation::Category::GeoPolygon;
    FunctionDocumentation function_documentation_spherical = {description_spherical, syntax_spherical, arguments_spherical, {}, returned_value_spherical, examples_spherical, introduced_in_spherical, category_spherical};

    factory.registerFunction<FunctionPolygonPerimeter<Geo::Spherical>>(function_documentation_spherical);
}


}
