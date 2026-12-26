#pragma once

#include <Common/Geometry/Types.h>
#include <Functions/geometryConverters.h>

namespace DB
{

class WriteBuffer;

/// Writes a geometry as WKT (Well-Known Text): `POINT(1 2)`, `LINESTRING(1 2,3 4)`, `POLYGON((...),(...))`,
/// `MULTIPOINT((1 2),(3 4))`, `MULTILINESTRING((...),(...))`, `MULTIPOLYGON(((...)),((...)))`.
/// Coordinates are written with the shortest representation that round-trips, as the text output of `Float64` does.
///
/// The form is the one of Boost.Geometry:
/// - a ring is written as a polygon without holes, as it is;
/// - the rings of polygons and multi-polygons are written closed: if the last point of a ring differs from the first one,
///   the first point is written once more at the end;
/// - a geometry without points is written without them: `LINESTRING()`, `POLYGON()`.
void writeWKT(WriteBuffer & out, const Geo::GeometryView & geometry, GeometryKind kind);

/// Writes the geometry collection of a row: `GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(1 2,3 4))`,
/// the members in the form above, in their order. A collection without members is `GEOMETRYCOLLECTION EMPTY`.
void writeWKT(WriteBuffer & out, ColumnGeometryCollections & collections, size_t row);

}
