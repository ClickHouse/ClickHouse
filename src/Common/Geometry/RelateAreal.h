#pragma once

#include <Common/Geometry/RelateMask.h>
#include <Common/Geometry/Types.h>

namespace DB::Geo
{

/// The relation of two areal geometries matches `mask`: the answer of `boost::geometry::relate(a, b, mask)`
/// for rings, polygons and multi-polygons in any combination (the arguments are taken in the given order),
/// which is also the answer of `within` and `covered_by` with their masks.
///
/// The rings must be closed and oriented: exterior rings clockwise, interior rings counterclockwise (see `correct`).
/// With `reverse_a` (`reverse_b`) the rings of the geometry are oriented the other way round (exterior rings
/// counterclockwise): the answer is the one of Boost.Geometry for its counterclockwise polygon types.
/// For geometries that are not valid the answer is what the algorithm of Boost.Geometry gives.
template <typename CS>
bool relateAreal(const GeometryView & a, const GeometryView & b, const RelateMask & mask, bool reverse_a = false, bool reverse_b = false);

namespace Detail
{

/// The same, with the diagnostics for the tests.
template <typename CS>
bool relateAreal(
    const GeometryView & a, const GeometryView & b, const RelateMask & mask, bool reverse_a, bool reverse_b, RelateDiagnostics * diagnostics);

/// `equals` in the plane, for geometries of every kind, with the diagnostics for the tests (see `Relate.cpp`).
bool equalsInPlane(const GeometryView & a, const GeometryView & b, RelateDiagnostics * diagnostics);

}

}
