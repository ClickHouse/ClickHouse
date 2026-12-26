#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>
#include <Functions/geometry.h>

#include <Common/Geometry/Measures.h>

#include <cmath>

namespace DB
{

template <typename CoordinateSystem>
struct AreaCalculator
{
    Float64 operator()(const Geo::GeometryView & geometry, GeometryKind)
    {
        /// Unlike `Geo::area`, which follows Boost.Geometry and gives signed ring areas, the area of a geometry
        /// does not depend on the orientation of its rings: the area of a polygon is the absolute area of its
        /// exterior ring minus the absolute areas of its holes, and the polygons of a multi-polygon are summed
        /// separately, so components with opposite winding do not cancel.
        if (geometry.dimension != Geo::Dimension::Areal)
            return 0;

        Float64 total = 0;
        Float64 polygon_area = 0;
        bool has_polygon = false;

        for (const Geo::Part & part : geometry.parts)
        {
            Float64 ring_area = std::abs(Geo::ringArea<CoordinateSystem>(part.points()));
            if (part.starts_polygon || !has_polygon)
            {
                total += polygon_area;
                polygon_area = ring_area;
            }
            else
            {
                polygon_area -= ring_area;
            }
            has_polygon = true;
        }

        return total + polygon_area;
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
