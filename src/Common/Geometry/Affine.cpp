#include <Common/Geometry/Affine.h>

#include <Common/Exception.h>
#include <Common/Geometry/Accessors.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/WideExponent.h>

#include <cmath>
#include <utility>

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

/** Changes every point of a copy of the geometry by `transform`.
  *
  * A transformation is a formula of a few operations, and at the ends of the range of `Float64` a step of it can be
  * not a number while its result is one: the point (-1e308, 1e308) with the matrix (1, 2, 3, 4) is the point
  * (1e308, 1e308), but 2e308 is on the way to it. So if a coordinate of a result is not finite, the geometry is
  * transformed again, and the coordinates that are not finite are taken from `transform_wide`, which is the same
  * formula in the numbers with a wide exponent. A coordinate that is beyond the range of `Float64` is infinite
  * after it too, as a product of two numbers is.
  *
  * The usual data pays for it with the check of the result only, which is a part of the loop over the points.
  */
template <typename Transform, typename TransformWide>
void transformPoints(const GeometryView & geometry, Geometry & result, Transform && transform, TransformWide && transform_wide)
{
    result.assign(geometry);
    UInt64 not_finite = 0;
    forEachWithInterrupt(result.points, [&](Point & point)
    {
        point = transform(point);
        not_finite |= notFiniteBits(point.x) | notFiniteBits(point.y);
    });
    if (!not_finite) [[likely]]
        return;

    result.assign(geometry);
    forEachWithInterrupt(result.points, [&](Point & point)
    {
        const Point transformed = transform(point);
        if (std::isfinite(transformed.x) && std::isfinite(transformed.y))
        {
            point = transformed;
            return;
        }
        const Point wide = transform_wide(point);
        point = Point(std::isfinite(transformed.x) ? transformed.x : wide.x, std::isfinite(transformed.y) ? transformed.y : wide.y);
    });
}

/// The affine transformation. `wide_offsets` gives the two offsets as numbers with a wide exponent: if the offsets
/// are calculated from the arguments, the steps of that calculation are not numbers of `Float64` at the ends
/// of its range either.
template <typename WideOffsets>
void affineWithOffsets(
    const GeometryView & geometry,
    Float64 a, Float64 b, Float64 d, Float64 e, Float64 xoff, Float64 yoff, WideOffsets && wide_offsets,
    Geometry & result)
{
    transformPoints(geometry, result,
        [&](const Point & point)
        {
            return Point(a * point.x + b * point.y + xoff, d * point.x + e * point.y + yoff);
        },
        [&](const Point & point)
        {
            const auto [wide_xoff, wide_yoff] = wide_offsets();
            const WideExponent x(point.x);
            const WideExponent y(point.y);
            return Point(
                (WideExponent(a) * x + WideExponent(b) * y + wide_xoff).value(),
                (WideExponent(d) * x + WideExponent(e) * y + wide_yoff).value());
        });
}

}

void affine(const GeometryView & geometry, Float64 a, Float64 b, Float64 d, Float64 e, Float64 xoff, Float64 yoff, Geometry & result)
{
    affineWithOffsets(geometry, a, b, d, e, xoff, yoff,
        [&] { return std::pair(WideExponent(xoff), WideExponent(yoff)); },
        result);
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
    affineWithOffsets(geometry, cosine, -sine, sine, cosine, x0 - cosine * x0 + sine * y0, y0 - sine * x0 - cosine * y0,
        [&]
        {
            const WideExponent wide_cosine(cosine);
            const WideExponent wide_sine(sine);
            const WideExponent wide_x0(x0);
            const WideExponent wide_y0(y0);
            return std::pair(
                wide_x0 - wide_cosine * wide_x0 + wide_sine * wide_y0,
                wide_y0 - wide_sine * wide_x0 - wide_cosine * wide_y0);
        },
        result);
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

    transformPoints(geometry, result,
        [&](const Point & point)
        {
            return Point((point.x - center.x) * factors.x + center.x, (point.y - center.y) * factors.y + center.y);
        },
        [&](const Point & point)
        {
            return Point(
                ((WideExponent(point.x) - WideExponent(center.x)) * WideExponent(factors.x) + WideExponent(center.x)).value(),
                ((WideExponent(point.y) - WideExponent(center.y)) * WideExponent(factors.y) + WideExponent(center.y)).value());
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
    affineWithOffsets(geometry, xfactor, 0, 0, yfactor, dx * xfactor, dy * yfactor,
        [&] { return std::pair(WideExponent(dx) * WideExponent(xfactor), WideExponent(dy) * WideExponent(yfactor)); },
        result);
}

}

}
