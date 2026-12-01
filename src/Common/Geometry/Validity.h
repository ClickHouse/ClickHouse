#pragma once

#include <Common/Geometry/Types.h>

namespace DB::Geo
{

/// Whether an areal geometry in Cartesian coordinates (a ring, a polygon or a multi-polygon, by `geometry.type`)
/// is valid in the sense of the OGC Simple Features, with the verdicts of Boost.Geometry:
/// every ring has at least four points, is closed, has no spikes and does not intersect itself, has the right direction,
/// the interior rings are inside the exterior ring and outside each other, the interior of a polygon is connected,
/// and the polygons of a multi-polygon do not overlap.
///
/// `order` is the direction the exterior rings must have (the interior rings must have the opposite one).
/// If the geometry is not valid and `message` is not null, the reason is written to it.
bool isValid(const GeometryView & geometry, RingOrder order, String * message = nullptr);

}
