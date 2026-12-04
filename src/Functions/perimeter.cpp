#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>
#include <Functions/geometry.h>

#include <Common/Geometry/Measures.h>

namespace DB
{

template <typename CoordinateSystem>
struct PerimeterCalculator
{
    /// A ring that does not end with its first point is closed: the boundary of a polygon has the segment
    /// from the last point of a ring to its first one, whether the ring is stored with its closing point or not.
    static constexpr RingCorrection ring_correction = RingCorrection::Close;

    Float64 operator()(const Geo::GeometryView & geometry, GeometryKind)
    {
        /// The perimeter of a line is its length.
        if (geometry.dimension == Geo::Dimension::Linear)
            return Geo::length<CoordinateSystem>(geometry);
        return Geo::perimeter<CoordinateSystem>(geometry);
    }
};

template <typename CoordinateSystem>
using FunctionPerimeter = FunctionGeometry<CoordinateSystem, PerimeterCalculator<CoordinateSystem>>;

template <>
const char * FunctionPerimeter<Geo::Cartesian>::name = "perimeterCartesian";

template <>
const char * FunctionPerimeter<Geo::Spherical>::name = "perimeterSpherical";

REGISTER_FUNCTION(Perimeter)
{
    {
        FunctionDocumentation::Description description = R"(
Returns the perimeter of the object: the length of the boundaries of its polygons, of their exterior rings and of their holes. A ring that is stored without its closing point is closed: the segment from its last point to its first one is a part of the boundary.

For a `LineString` or a `MultiLineString`, returns its length, while `ST_Perimeter` of PostGIS returns `0` for lines.
        )";
        FunctionDocumentation::Syntax syntax = "perimeterCartesian(object)";
        FunctionDocumentation::Arguments arguments = {
            {"object", "geometry object", {"Variant"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the perimeter of the object.",
            {"Float64"}
        };
        FunctionDocumentation::Examples examples;

        FunctionDocumentation::IntroducedIn introduced_in = {25, 12};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::Geo;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<FunctionPerimeter<Geo::Cartesian>>(documentation);
        registerPostGISAliases(factory, FunctionPerimeter<Geo::Cartesian>::name, {"ST_Perimeter", "ST_Perimeter2D"});
    }
    {
            FunctionDocumentation::Description description = R"(
Returns the perimeter of the object on a sphere: the length of the boundaries of its polygons, of their exterior rings and of their holes. A ring that is stored without its closing point is closed: the segment from its last point to its first one is a part of the boundary.

For a `LineString` or a `MultiLineString`, returns its length.
        )";
        FunctionDocumentation::Syntax syntax = "perimeterSpherical(object)";
        FunctionDocumentation::Arguments arguments = {
            {"object", "geometry object", {"Variant"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the perimeter on a sphere of radius 1, in radians (coordinates are longitude and latitude in degrees). Multiply by the radius of the sphere to get a length, for example by 6371 for kilometers on the Earth.",
            {"Float64"}
        };
        FunctionDocumentation::Examples examples;

        FunctionDocumentation::IntroducedIn introduced_in = {25, 12};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::Geo;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};


        factory.registerFunction<FunctionPerimeter<Geo::Spherical>>(documentation);
    }
}

}
