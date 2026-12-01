#pragma once

#include <Common/Geometry/Types.h>

/// Spatial predicates of two geometries, with the answers of Boost.Geometry.
///
/// The rings of areal geometries must be closed and oriented: exterior rings clockwise, interior rings counterclockwise
/// (see `correct`). The predicates take the types of the geometries (`GeometryView::type`) into account
/// where Boost.Geometry does.

namespace DB::Geo
{

/// The geometries have a common point (a touch counts). Geometries of any types.
template <typename CS>
bool intersects(const GeometryView & a, const GeometryView & b);

/// `a` is inside `b`: no point of `a` is outside `b`, and their interiors have a common point. Areal geometries.
template <typename CS>
bool within(const GeometryView & a, const GeometryView & b);

/// No point of `a` is outside `b`. Areal geometries.
template <typename CS>
bool coveredBy(const GeometryView & a, const GeometryView & b);

/// The geometries are the same set of points. Geometries of different dimensions are never equal.
template <typename CS>
bool equals(const GeometryView & a, const GeometryView & b);

/// The distance between the geometries: zero if they intersect.
/// Geometries of any types but `Point`. Throws if one of them has no points.
template <typename CS>
Float64 distance(const GeometryView & a, const GeometryView & b);

}
