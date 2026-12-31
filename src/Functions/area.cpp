#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>
#include <Functions/geometry.h>

#include <Common/Geometry/Measures.h>

namespace DB
{

template <typename CoordinateSystem>
struct AreaCalculator
{
    Float64 operator()(const Geo::GeometryView & geometry, GeometryKind)
    {
        return Geo::area<CoordinateSystem>(geometry);
    }
};

template <typename CoordinateSystem>
using FunctionArea = FunctionGeometry<CoordinateSystem, AreaCalculator<CoordinateSystem>>;

template <>
const char * FunctionArea<Geo::Cartesian>::name = "areaCartesian";

template <>
const char * FunctionArea<Geo::Spherical>::name = "areaSpherical";

REGISTER_FUNCTION(Area)
{
    {
        FunctionDocumentation::Description description = R"(
    Returns the area of the object.
        )";
        FunctionDocumentation::Syntax syntax = "areaCartesian(object)";
        FunctionDocumentation::Arguments arguments = {
            {"object", "geometry object", {"Geometry"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the area of the object.",
            {"Float64"}
        };
        FunctionDocumentation::Examples examples;

        FunctionDocumentation::IntroducedIn introduced_in = {25, 12};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::Geo;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<FunctionArea<Geo::Cartesian>>(documentation);
    }
    {
        FunctionDocumentation::Description description = R"(
    Returns the area of the object.
        )";
        FunctionDocumentation::Syntax syntax = "areaSpherical(object)";
        FunctionDocumentation::Arguments arguments = {
            {"object", "geometry object", {"Geometry"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the area on a sphere of radius 1, in steradians (coordinates are longitude and latitude in degrees). Multiply by the square of the radius of the sphere to get an area.",
            {"Float64"}
        };
        FunctionDocumentation::Examples examples;
        FunctionDocumentation::IntroducedIn introduced_in = {25, 12};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::Geo;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<FunctionArea<Geo::Spherical>>(documentation);
    }
}

}
