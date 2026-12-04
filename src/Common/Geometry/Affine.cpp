#include <Common/Geometry/Affine.h>

#include <Common/Exception.h>
#include <Common/Geometry/Accessors.h>
#include <Common/Geometry/Interrupt.h>

#include <cmath>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace Geo
{

namespace
{

/// The coordinates of an argument that must be a point; false if the point is empty.
bool pointArgument(const GeometryView & geometry, std::string_view what, Point & point)
{
    if (geometry.type != GeometryType::Point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The {} must be a Point, got {}", what, geometryTypeName(geometry.type));
    return startPoint(geometry, point);
}

}

void affine(const GeometryView & geometry, Float64 a, Float64 b, Float64 d, Float64 e, Float64 xoff, Float64 yoff, Geometry & result)
{
    result.assign(geometry);
    forEachWithInterrupt(result.points, [&](Point & point)
    {
        const Float64 x = point.x;
        const Float64 y = point.y;
        point.x = a * x + b * y + xoff;
        point.y = d * x + e * y + yoff;
    });
}

void affine3D(
    const GeometryView & geometry,
    Float64 a, Float64 b, Float64,
    Float64 d, Float64 e, Float64,
    Float64, Float64, Float64,
    Float64 xoff, Float64 yoff, Float64,
    Geometry & result)
{
    affine(geometry, a, b, d, e, xoff, yoff, result);
}

void rotate(const GeometryView & geometry, Float64 radians, Geometry & result)
{
    const Float64 cosine = std::cos(radians);
    const Float64 sine = std::sin(radians);
    affine(geometry, cosine, -sine, sine, cosine, 0, 0, result);
}

void rotateAround(const GeometryView & geometry, Float64 radians, Float64 x0, Float64 y0, Geometry & result)
{
    const Float64 cosine = std::cos(radians);
    const Float64 sine = std::sin(radians);
    affine(geometry, cosine, -sine, sine, cosine, x0 - cosine * x0 + sine * y0, y0 - sine * x0 - cosine * y0, result);
}

bool rotateAroundPoint(const GeometryView & geometry, Float64 radians, const GeometryView & origin, Geometry & result)
{
    Point center;
    if (!pointArgument(origin, "origin of the rotation", center))
        return false;
    rotateAround(geometry, radians, center.x, center.y, result);
    return true;
}

void scale(const GeometryView & geometry, Float64 xfactor, Float64 yfactor, Geometry & result)
{
    result.assign(geometry);
    forEachWithInterrupt(result.points, [&](Point & point)
    {
        point.x *= xfactor;
        point.y *= yfactor;
    });
}

void scaleByPoint(const GeometryView & geometry, const GeometryView & factor, Geometry & result)
{
    Point factors;
    if (!pointArgument(factor, "scale factor", factors))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The scale factor must not be an empty point");
    scale(geometry, factors.x, factors.y, result);
}

void scaleByPointWithOrigin(const GeometryView & geometry, const GeometryView & factor, const GeometryView & origin, Geometry & result)
{
    Point factors;
    if (!pointArgument(factor, "scale factor", factors))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The scale factor must not be an empty point");

    Point center;
    if (origin.type != GeometryType::Point || !startPoint(origin, center))
    {
        scale(geometry, factors.x, factors.y, result);
        return;
    }

    result.assign(geometry);
    forEachWithInterrupt(result.points, [&](Point & point)
    {
        point.x = (point.x - center.x) * factors.x + center.x;
        point.y = (point.y - center.y) * factors.y + center.y;
    });
}

void translate(const GeometryView & geometry, Float64 dx, Float64 dy, Geometry & result)
{
    result.assign(geometry);
    forEachWithInterrupt(result.points, [&](Point & point)
    {
        point.x += dx;
        point.y += dy;
    });
}

void transScale(const GeometryView & geometry, Float64 dx, Float64 dy, Float64 xfactor, Float64 yfactor, Geometry & result)
{
    /// PostGIS does it as an affine transformation, which matters for the signs of zeros
    /// and for coordinates that are not finite.
    affine(geometry, xfactor, 0, 0, yfactor, dx * xfactor, dy * yfactor, result);
}

}

}
