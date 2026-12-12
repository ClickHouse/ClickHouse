#include <Functions/FunctionFactory.h>
#include <Functions/geometryConverters.h>
#include <Functions/geometry.h>

#include <Common/Geometry/Measures.h>
#include <Common/Geometry/TopologyScaling.h>

#include <cmath>
#include <type_traits>

namespace DB
{

/// The area of the polygons of a geometry, like `ST_Area`: the area of the exterior ring of every polygon without
/// the areas of its holes. It does not depend on the direction of the rings. Points and lines have no area.
template <typename CoordinateSystem>
struct AreaCalculator
{
    /// A ring that does not end with its first point is closed.
    static constexpr RingCorrection ring_correction = RingCorrection::Close;

    Float64 operator()(const Geo::GeometryView & geometry, GeometryKind)
    {
        if (geometry.dimension != Geo::Dimension::Areal)
            return 0;

        Float64 res = areaOf(geometry);

        /// The products of coordinates above about 1e154 are not numbers, and the sum of them is not one either:
        /// then the area is calculated in another unit, and it is infinite if it does not fit into a number.
        if constexpr (std::is_same_v<CoordinateSystem, Geo::Cartesian>)
        {
            if (!std::isfinite(res)) [[unlikely]]
                res = Geo::TopologyDetail::measureAtUsualMagnitude(geometry, 2, res, &areaOf);
        }
        return res;
    }

    static Float64 areaOf(const Geo::GeometryView & geometry)
    {
        Float64 res = 0;
        for (const Geo::Part & ring : geometry.parts)
        {
            const Float64 ring_area = std::abs(Geo::ringArea<CoordinateSystem>(ring.points()));
            if (ring.starts_polygon)
                res += ring_area;
            else
                res -= ring_area;
        }
        return res;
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
Returns the area of a geometry on a plane, in the units of the coordinates squared.

The area of a polygon is the area of its exterior ring without the areas of its holes, and the area of a `MultiPolygon` is the sum of the areas of its polygons.
The area does not depend on the direction of the rings.
Points and lines have no area, so the function returns `0` for them, like `ST_Area`.
)";
        FunctionDocumentation::Syntax syntax = "areaCartesian(geometry)";
        FunctionDocumentation::Arguments arguments = {
            {"geometry", "A geometry: a value of a geometry data type, of `Geometry`, or a string with WKT or WKB.", {"Geometry", "Ring", "Polygon", "MultiPolygon", "Point", "MultiPoint", "LineString", "MultiLineString", "String"}}
        };
        FunctionDocumentation::ReturnedValue returned_value = {
            "The area, in the units of the coordinates squared.",
            {"Float64"}
        };
        FunctionDocumentation::Examples examples = {
            {
                "Area of a polygon with a hole",
                "SELECT areaCartesian(readWKT('POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (1 1, 2 1, 2 2, 1 2, 1 1))')) AS area",
                R"(
┌─area─┐
│   99 │
└──────┘
                )"
            }
        };

        FunctionDocumentation::IntroducedIn introduced_in = {25, 12};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::Geo;
        FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

        factory.registerFunction<FunctionArea<Geo::Cartesian>>(documentation);
        registerPostGISAliases(factory, FunctionArea<Geo::Cartesian>::name, {"ST_Area", "ST_Area2D"});
    }
    {
        FunctionDocumentation::Description description = R"(
Returns the area of a geometry on a sphere of radius 1, in steradians. The coordinates are longitude and latitude in degrees.

The area of a polygon is the area of its exterior ring without the areas of its holes, and the area of a `MultiPolygon` is the sum of the areas of its polygons.
The area does not depend on the direction of the rings.
Points and lines have no area, so the function returns `0` for them.
)";
        FunctionDocumentation::Syntax syntax = "areaSpherical(geometry)";
        FunctionDocumentation::Arguments arguments = {
            {"geometry", "A geometry: a value of a geometry data type, of `Geometry`, or a string with WKT or WKB.", {"Geometry", "Ring", "Polygon", "MultiPolygon", "Point", "MultiPoint", "LineString", "MultiLineString", "String"}}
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
