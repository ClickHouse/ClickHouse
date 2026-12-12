#pragma once

#include <Common/Geometry/RelateMask.h>
#include <Common/Geometry/Types.h>

namespace DB::Geo
{

/// The relation of two linear geometries (each is a `LineString` or a `MultiLineString`) matches `mask`:
/// the answer of `boost::geometry::relate(a, b, mask)`, with the arguments in the given order.
/// The types of the geometries matter: the ends of a `LineString` are its boundary unless they coincide,
/// while a point is on the boundary of a `MultiLineString` if an odd number of its lines end there.
template <typename CS>
bool relateLinear(const GeometryView & a, const GeometryView & b, const RelateMask & mask);

namespace Detail
{

/// The same, with the diagnostics for the tests.
template <typename CS>
bool relateLinear(const GeometryView & a, const GeometryView & b, const RelateMask & mask, RelateDiagnostics * diagnostics);

}

}
