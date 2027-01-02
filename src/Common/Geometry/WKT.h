#pragma once

#include <Common/Geometry/Types.h>

#include <string_view>

/** Reading of geometries in the Well-Known Text format (WKT).
  *
  * The accepted syntax is the one of the reader of Boost.Geometry (`boost::geometry::read_wkt`) for the same kind
  * of geometry, with its liberties, and the result is the same geometry. In short:
  *
  * - The text is split into tokens by spaces, tabs, line feeds and carriage returns (no other whitespace);
  *   a comma and a parenthesis is a token by itself.
  * - The first token is the name of the geometry type in any letter case: `POINT`, `MULTIPOINT`, `LINESTRING`,
  *   `MULTILINESTRING`, `POLYGON`, `MULTIPOLYGON`, `GEOMETRYCOLLECTION`.
  *   A ring is written as a polygon of exactly one ring: `POLYGON((...))`.
  * - Any number of the tokens `M` and `EMPTY` may follow the name. `M` is ignored (there is no syntax for a third
  *   coordinate: `POINT M (1 2 3)` is an error). After `EMPTY` the text must end, and the geometry is empty.
  *   `Z`, `ZM` and `MZ` are rejected.
  * - Missing coordinates are zeros: `POINT()` is `(0, 0)` and `LINESTRING(1, 2 3)` is `(1, 0), (2, 3)`.
  * - The comma between the points of a line, between the rings of a polygon and between the members of a multi-geometry
  *   is optional, and a comma is allowed after the last one: `LINESTRING(1 2 3 4,)` has two points.
  * - The points of a `MULTIPOINT` are either all in parentheses or all without them.
  * - Rings are stored as they are written: they are neither closed nor reversed.
  * - The members of a `GEOMETRYCOLLECTION` are geometries with their names, each with its own tags:
  *   `GEOMETRYCOLLECTION(POINT(1 2), LINESTRING EMPTY, POLYGON((0 0, 1 0, 1 1, 0 0)))`. The comma between them is optional as well.
  *   A member that is a collection is not stored as such: its members are put in its place, in the order of the text.
  *   The nesting is limited by `MAX_GEOMETRY_COLLECTION_NESTING_DEPTH`. An empty point cannot be a member.
  * - A coordinate is a decimal number with an optional sign, fraction and exponent (`-1`, `+.5`, `1.`, `1e-3`),
  *   a hexadecimal floating-point number (`0x1.8p1`), or `inf`, `infinity`, `nan` with an optional sign in any letter case.
  *   A decimal number is converted to the nearest `Float64`. A decimal number is rejected if it is too large for `Float64`,
  *   or if the nearest `Float64` is subnormal or zero and is not equal to the number exactly (so `1e-310` is rejected).
  *
  * A text that is not accepted is reported by the exception `CANNOT_PARSE_TEXT`
  * with the same description of the error as the one of Boost.Geometry.
  *
  * The geometry is cleared before reading. The memory of its rings and lines is reused, so it is better to read
  * many values into one object than to create an object for every value.
  * If an exception is thrown, the content of the geometry is unspecified.
  */

namespace DB::Geo
{

/// Returns false if the text is an empty point (`POINT EMPTY`); the point is not changed in this case.
[[nodiscard]] bool readWKT(std::string_view wkt, Point & point);

void readWKT(std::string_view wkt, MultiPoint & multi_point);
void readWKT(std::string_view wkt, LineString & line_string);
void readWKT(std::string_view wkt, MultiLineString & multi_line_string);

/// The text is a polygon of exactly one ring.
void readWKT(std::string_view wkt, Ring & ring);

/// A polygon always has the exterior ring: for `POLYGON EMPTY` and `POLYGON()` it has no points.
void readWKT(std::string_view wkt, Polygon & polygon);
void readWKT(std::string_view wkt, MultiPolygon & multi_polygon);

/// Parses one coordinate token with the same syntax as the readers above (see the description of a coordinate).
/// Returns false if the whole token is not a coordinate.
[[nodiscard]] bool parseWKTCoordinate(std::string_view token, Float64 & value);

/// The result has no nested collections. The memory of the members is not reused.
void readWKT(std::string_view wkt, GeometryCollection & collection);

}
