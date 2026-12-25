#pragma once

#include <Common/Geometry/Types.h>

/// Set operations on areal geometries (rings, polygons, multi-polygons in any combination).
///
/// The rings of the arguments must be closed and oriented: exterior rings clockwise, interior rings counterclockwise
/// (see `correct`). The result is written in the same form, replacing the previous content of `result`.
/// The results are the same as the results of Boost.Geometry, including the order of the polygons and of their rings
/// and the first point of every ring.

namespace DB
{
struct CancellationBudget;
}

namespace DB::Geo
{

/// The union of two geometries.
template <typename CS>
void unionOf(const GeometryView & a, const GeometryView & b, FlatMultiPolygon & result);

/// The intersection of two geometries.
/// `cancellation`, if not null, is charged with the work after the search for turns: the search itself is not interrupted.
template <typename CS>
void intersectionOf(const GeometryView & a, const GeometryView & b, FlatMultiPolygon & result, CancellationBudget * cancellation = nullptr);

/// The part of `a` that is not in `b`.
template <typename CS>
void differenceOf(const GeometryView & a, const GeometryView & b, FlatMultiPolygon & result);

/// The parts of `a` and `b` that are not in both.
template <typename CS>
void symDifferenceOf(const GeometryView & a, const GeometryView & b, FlatMultiPolygon & result);

}
