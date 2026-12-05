#pragma once

#include <Common/Geometry/Geometry.h>

/** Affine transformations of geometries: `ST_Affine`, `ST_Rotate`, `ST_Scale`, `ST_Translate`, `ST_TransScale` of PostGIS.
  *
  * Every point `(x, y)` of the geometry is replaced; the structure and the type of the geometry are kept
  * (a `Ring` stays a `Ring`, an empty geometry stays empty). Coordinates are not checked: NaN and infinities
  * go through the arithmetic.
  *
  * The formulas are the ones of PostGIS, with the same order of the operations:
  *
  *     x' = a * x + b * y + xoff
  *     y' = d * x + e * y + yoff
  *
  * calculated as `(a * x + b * y) + xoff`, every operation rounded separately. This is what PostGIS gives when
  * it is compiled without the contraction of floating-point expressions. A build of PostGIS for AArch64 by GCC
  * fuses the first multiplication with the addition (`fma(a, x, b * y) + xoff`), so its results can differ
  * in the last bit; the results here are the same on all platforms.
  *
  * `rotate` calculates the sine and the cosine of the angle once; their last bit depends on the mathematical library.
  */

namespace DB::Geo
{

/// `ST_Affine(geometry, a, b, d, e, xoff, yoff)`.
void affine(const GeometryView & geometry, Float64 a, Float64 b, Float64 d, Float64 e, Float64 xoff, Float64 yoff, Geometry & result);

/// `ST_Affine(geometry, a, b, c, d, e, f, g, h, i, xoff, yoff, zoff)`: the form for three dimensions.
/// There is no third coordinate, so only `a`, `b`, `d`, `e`, `xoff` and `yoff` are used, as PostGIS does for a geometry
/// without Z (the other arguments can be anything, NaN included).
void affine3D(
    const GeometryView & geometry,
    Float64 a, Float64 b, Float64 c,
    Float64 d, Float64 e, Float64 f,
    Float64 g, Float64 h, Float64 i,
    Float64 xoff, Float64 yoff, Float64 zoff,
    Geometry & result);

/// `ST_Rotate(geometry, radians)`, `ST_RotateZ(geometry, radians)`: the rotation by the angle counterclockwise
/// around the origin of the coordinates: `affine` with `cos`, `-sin`, `sin`, `cos`, 0, 0.
void rotate(const GeometryView & geometry, Float64 radians, Geometry & result);

/// `ST_Rotate(geometry, radians, x0, y0)`: the rotation around the point `(x0, y0)`: `affine` with the same matrix,
/// `xoff = x0 - cos * x0 + sin * y0` and `yoff = y0 - sin * x0 - cos * y0`.
void rotateAround(const GeometryView & geometry, Float64 radians, Float64 x0, Float64 y0, Geometry & result);

/// `ST_Rotate(geometry, radians, origin)`: the rotation around a point given as a geometry.
/// NULL if the origin is an empty point; throws an exception if it is not a `Point`.
bool rotateAroundPoint(const GeometryView & geometry, Float64 radians, const GeometryView & origin, Geometry & result);

/// `ST_Scale(geometry, xfactor, yfactor)`: `x' = x * xfactor`, `y' = y * yfactor`.
void scale(const GeometryView & geometry, Float64 xfactor, Float64 yfactor, Geometry & result);

/// `ST_Scale(geometry, factor)`: the factors are the coordinates of a point.
/// Throws an exception if `factor` is not a `Point` or is empty (PostGIS reads garbage for an empty point).
void scaleByPoint(const GeometryView & geometry, const GeometryView & factor, Geometry & result);

/// `ST_Scale(geometry, factor, origin)`: the scaling relative to the point `origin`:
/// `x' = (x - x0) * xfactor + x0`. As in PostGIS, an origin that is not a `Point` or is an empty point is ignored:
/// the result is then the one of `scaleByPoint`.
void scaleByPointWithOrigin(const GeometryView & geometry, const GeometryView & factor, const GeometryView & origin, Geometry & result);

/// `ST_Translate(geometry, dx, dy)`: `x' = x + dx`, `y' = y + dy`.
void translate(const GeometryView & geometry, Float64 dx, Float64 dy, Geometry & result);

/// `ST_TransScale(geometry, dx, dy, xfactor, yfactor)`: the translation and then the scaling,
/// calculated as PostGIS does: `affine` with `xfactor`, 0, 0, `yfactor`, `dx * xfactor`, `dy * yfactor`.
void transScale(const GeometryView & geometry, Float64 dx, Float64 dy, Float64 xfactor, Float64 yfactor, Geometry & result);

}
