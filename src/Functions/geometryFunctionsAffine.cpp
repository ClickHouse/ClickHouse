#include <Functions/geometryFunctions.h>

#include <Common/Geometry/Affine.h>

/// The affine transformations of geometries, with the names and the behaviour of PostGIS:
/// `ST_Affine`, `ST_Rotate`, `ST_Scale`, `ST_Translate`, `ST_TransScale`.

namespace DB
{

namespace
{

/// There is no Z coordinate, so the factor and the offset for it are not used.
void scaleXYZ(const Geo::GeometryView & geometry, Float64 xfactor, Float64 yfactor, Float64 /*zfactor*/, Geo::Geometry & result)
{
    Geo::scale(geometry, xfactor, yfactor, result);
}

void translateXYZ(const Geo::GeometryView & geometry, Float64 dx, Float64 dy, Float64 /*dz*/, Geo::Geometry & result)
{
    Geo::translate(geometry, dx, dy, result);
}

}

REGISTER_FUNCTION(GeometryFunctionsAffine)
{
    /// Every point is replaced, and the structure and the type of the geometry are kept. A transformation does not
    /// depend on whether a ring is closed, so the rings are taken as they are stored.
    GeometryFunctionOptions same_type;
    same_type.correction = RingCorrection::None;
    same_type.result_kind_of_argument = 0;

    registerGeometryFunction<&Geo::affine, &Geo::affine3D>(
        factory,
        "geometryAffine",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with an affine transformation applied to every point, the same as `ST_Affine` of PostGIS:

- `x' = a * x + b * y + xoff`
- `y' = d * x + e * y + yoff`

The form with twelve numbers is the one for three dimensions. There is no Z coordinate, so only `a`, `b`, `d`, `e`, `xoff` and `yoff` of it are used.

The structure of the geometry is not changed, and an empty geometry is returned as it is. The orientation of the rings is not corrected: a transformation with a negative determinant, such as a reflection, turns a clockwise ring into a counterclockwise one.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "geometryAffine(geometry, a, b, d, e, xoff, yoff)\ngeometryAffine(geometry, a, b, c, d, e, f, g, h, i, xoff, yoff, zoff)",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"a", "The coefficient of `x` in `x'`.", {"Float64"}},
             {"b", "The coefficient of `y` in `x'`.", {"Float64"}},
             {"d", "The coefficient of `x` in `y'`.", {"Float64"}},
             {"e", "The coefficient of `y` in `y'`.", {"Float64"}},
             {"xoff", "The offset along X.", {"Float64"}},
             {"yoff", "The offset along Y.", {"Float64"}},
             {"c", "A coefficient for the Z coordinate. Not used.", {"Float64"}},
             {"f", "A coefficient for the Z coordinate. Not used.", {"Float64"}},
             {"g", "A coefficient for the Z coordinate. Not used.", {"Float64"}},
             {"h", "A coefficient for the Z coordinate. Not used.", {"Float64"}},
             {"i", "A coefficient for the Z coordinate. Not used.", {"Float64"}},
             {"zoff", "The offset along Z. Not used.", {"Float64"}}},
            {"The transformed geometry.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A scaling and a translation", "SELECT asText(geometryAffine('LINESTRING(1 2,3 4)', 2, 0, 0, 3, 10, 20))", "LINESTRING(12 26,16 32)"},
             {"A rotation by 90 degrees", "SELECT asText(geometryAffine('LINESTRING(1 2,3 4)', 0, -1, 1, 0, 0, 0))", "LINESTRING(-2 1,-4 3)"}}),
        withCollections(same_type, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "geometryAffine", {"ST_Affine"});

    registerGeometryFunction<&Geo::rotate, &Geo::rotateAroundPoint, &Geo::rotateAround>(
        factory,
        "geometryRotate",
        geometryFunctionDocumentation(
            R"(
Returns a geometry rotated by an angle counterclockwise, the same as `ST_Rotate` and `ST_RotateZ` of PostGIS. The angle is in radians. The rotation is around the origin of the coordinates, or around the point `(x0, y0)`, or around a point that is given as a geometry.

The structure of the geometry is not changed, and an empty geometry is returned as it is. The sine and the cosine of the angle are not exact, so the coordinates of the result are not exact either: a point that should get to a coordinate axis has a coordinate like `6e-17` instead of 0.

In the form with `origin`, the result is `NULL` if the origin is an empty point, and an exception is thrown if it is not a `Point`.

If `geometry` is of a geometry data type, such as `LineString`, `origin` is not a `Geometry` or a `String`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "geometryRotate(geometry, radians)\ngeometryRotate(geometry, radians, x0, y0)\ngeometryRotate(geometry, radians, origin)",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"radians", "The angle of the rotation, counterclockwise, in radians.", {"Float64"}},
             {"x0", "The X coordinate of the centre of the rotation.", {"Float64"}},
             {"y0", "The Y coordinate of the centre of the rotation.", {"Float64"}},
             {"origin", "The centre of the rotation as a point.", {"Point", "Geometry", "String"}}},
            {"The rotated geometry.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"Around the origin of the coordinates",
              "SELECT asText(geometryRotate('LINESTRING(1 1,2 3)', pi() / 2), 9)",
              "LINESTRING(-1 1,-3 2)"},
             {"Around a point", "SELECT asText(geometryRotate('LINESTRING(1 1,2 3)', pi() / 2, 1, 1), 9)", "LINESTRING(1 1,-1 2)"},
             {"Around a point that is a geometry",
              "SELECT asText(geometryRotate('LINESTRING(1 1,2 3)', pi() / 2, 'POINT(1 1)'), 9)",
              "LINESTRING(1 1,-1 2)"}}),
        withCollectionsOf(withCollections(same_type, GeometryCollectionPolicy::Each), 1, GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "geometryRotate", {"ST_Rotate", "ST_RotateZ"});

    registerGeometryFunction<&Geo::scale, &scaleXYZ, &Geo::scaleByPoint, &Geo::scaleByPointWithOrigin>(
        factory,
        "geometryScale",
        geometryFunctionDocumentation(
            R"(
Returns a geometry with the coordinates multiplied by factors, the same as `ST_Scale` of PostGIS: `x' = x * xfactor`, `y' = y * yfactor`.

The factors are two numbers, or the coordinates of the point `factor`. With `origin`, the geometry is scaled relative to this point, which stays where it is: `x' = (x - x0) * xfactor + x0`, and the same for Y. There is no Z coordinate, so `zfactor` is not used.

The structure of the geometry is not changed, and an empty geometry is returned as it is. A negative factor reflects the geometry, and the orientation of the rings is not corrected after that.

An exception is thrown if `factor` is not a `Point` or is empty. An `origin` that is not a `Point` or is empty is not used: the geometry is scaled relative to the origin of the coordinates.

If all geometry arguments are of geometry data types, such as `LineString` and `Point`, and no argument is `Nullable`, the result is of the data type of `geometry`. Otherwise the result is of the type `Geometry`.
)",
            "geometryScale(geometry, xfactor, yfactor[, zfactor])\ngeometryScale(geometry, factor[, origin])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"xfactor", "The factor for X.", {"Float64"}},
             {"yfactor", "The factor for Y.", {"Float64"}},
             {"zfactor", "Optional. Not used.", {"Float64"}},
             {"factor", "A point whose coordinates are the factors for X and Y.", {"Point", "Geometry", "String"}},
             {"origin", "Optional. The point relative to which the geometry is scaled.", {"Point", "Geometry", "String"}}},
            {"The scaled geometry.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"Two factors", "SELECT asText(geometryScale('LINESTRING(1 2,3 4)', 2, 0.5))", "LINESTRING(2 1,6 2)"},
             {"The factors as a point", "SELECT asText(geometryScale('LINESTRING(1 2,3 4)', 'POINT(2 0.5)'))", "LINESTRING(2 1,6 2)"},
             {"Relative to the first point of the line",
              "SELECT asText(geometryScale('LINESTRING(1 2,3 4)', 'POINT(2 2)', 'POINT(1 2)'))",
              "LINESTRING(1 2,5 6)"}}),
        withCollectionsOf(
            withCollectionsOf(withCollections(same_type, GeometryCollectionPolicy::Each), 1, GeometryCollectionPolicy::Points),
            2,
            GeometryCollectionPolicy::Points));
    registerPostGISAliases(factory, "geometryScale", {"ST_Scale"});

    registerGeometryFunction<&Geo::translate, &translateXYZ>(
        factory,
        "geometryTranslate",
        geometryFunctionDocumentation(
            R"(
Returns a geometry moved by offsets, the same as `ST_Translate` of PostGIS: `x' = x + dx`, `y' = y + dy`. There is no Z coordinate, so `dz` is not used.

The structure of the geometry is not changed, and an empty geometry is returned as it is.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "geometryTranslate(geometry, dx, dy[, dz])",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"dx", "The offset along X.", {"Float64"}},
             {"dy", "The offset along Y.", {"Float64"}},
             {"dz", "Optional. Not used.", {"Float64"}}},
            {"The moved geometry.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A line", "SELECT asText(geometryTranslate('LINESTRING(1 2,3 4)', 10, -1))", "LINESTRING(11 1,13 3)"},
             {"A polygon",
              "SELECT asText(geometryTranslate('POLYGON((0 0,1 0,1 1,0 0))', 0.5, 0.25))",
              "POLYGON((0.5 0.25,1.5 0.25,1.5 1.25,0.5 0.25))"}}),
        withCollections(same_type, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "geometryTranslate", {"ST_Translate"});

    registerGeometryFunction<&Geo::transScale>(
        factory,
        "geometryTransScale",
        geometryFunctionDocumentation(
            R"(
Returns a geometry moved by offsets and then scaled by factors, the same as `ST_TransScale` of PostGIS: `x' = (x + dx) * xfactor`, `y' = (y + dy) * yfactor`.

It is calculated as `x * xfactor + dx * xfactor`, so the last digit of a coordinate can differ from the one of `geometryScale(geometryTranslate(geometry, dx, dy), xfactor, yfactor)`.

The structure of the geometry is not changed, and an empty geometry is returned as it is.

If `geometry` is of a geometry data type, such as `LineString`, and no argument is `Nullable`, the result is of the same data type. Otherwise the result is of the type `Geometry`.
)",
            "geometryTransScale(geometry, dx, dy, xfactor, yfactor)",
            {{"geometry", "A geometry.", {"Geometry", "String"}},
             {"dx", "The offset along X.", {"Float64"}},
             {"dy", "The offset along Y.", {"Float64"}},
             {"xfactor", "The factor for X.", {"Float64"}},
             {"yfactor", "The factor for Y.", {"Float64"}}},
            {"The moved and scaled geometry.",
             {"Geometry", "Point", "MultiPoint", "LineString", "MultiLineString", "Ring", "Polygon", "MultiPolygon"}},
            {{"A line", "SELECT asText(geometryTransScale('LINESTRING(1 2,3 4)', 1, 1, 2, 3))", "LINESTRING(4 9,8 15)"}}),
        withCollections(same_type, GeometryCollectionPolicy::Each));
    registerPostGISAliases(factory, "geometryTransScale", {"ST_TransScale"});
}

}
