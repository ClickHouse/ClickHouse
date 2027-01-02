#pragma once

#include <Common/Geometry/Types.h>

#include <memory>
#include <string_view>

/** The validity of a geometry as the OGC Simple Features define it and as PostGIS reports it
  * (`ST_IsValid`, `ST_IsValidReason`, `ST_IsValidDetail`).
  *
  * It is not `isValid` of `Validity.h`: that one gives the verdicts of Boost.Geometry, which differ from the ones
  * of PostGIS (it requires the direction of the rings, forbids spikes and repeated points differently, and so on).
  *
  * The rules:
  * - every coordinate is a finite number;
  * - a line has at least two different points;
  * - a ring of a polygon has at least four points, counting its closing point and not counting the points that
  *   repeat the previous one;
  * - the rings of a polygon, and of all polygons of a multi-polygon, do not cross and do not run along each other,
  *   and no ring crosses, touches or runs along itself. The rings may touch in separate points;
  * - every hole is inside the exterior ring of its polygon, and no hole is inside another hole;
  * - no polygon of a multi-polygon is inside another one, unless it is in a hole of it;
  * - the interior of every polygon is connected: its rings do not form a chain, by touching each other,
  *   that cuts a part of the interior off.
  *
  * With `allow_self_touching_ring_forming_hole` (the flag 1 of PostGIS, the "ESRI" flag) a ring may touch itself
  * in a point, if what it cuts off is outside of the polygon: an exterior ring that touches itself to form
  * a hole (an "inverted shell"), or a hole that touches itself so that it is two holes with a common point
  * (an "exverted hole"). This check follows JTS (`PolygonRing.findInteriorSelfNode`) to the letter, and PostGIS
  * answers the same, including the cases where the verdict depends on the direction of the ring: two triangles
  * with a common point, `POLYGON((4 0,4 3,2 3,1 0,3 3,4 0))`, are valid with the flag, and the same ring
  * in the other direction is not ("Interior is disconnected").
  *
  * The direction of the rings does not matter. A ring whose last point is not the first one is closed implicitly,
  * as everywhere in ClickHouse (PostGIS cannot read such a ring from text; if it gets one in the binary form, it
  * answers "IllegalArgumentException: Points of LinearRing do not form a closed linestring" instead of a verdict).
  * An empty geometry is valid. A polygon with holes and without the exterior ring is not: its holes are outside.
  *
  * The checks are made in the order of JTS (`IsValidOp`), whose port to C++ PostGIS runs, and stop at the first
  * error, so the error and its location are the ones PostGIS reports. If the rings have several wrong
  * intersections, the one that is reported depends on the order in which the pairs of segments are compared.
  * This order is reproduced, see `findIntersections` in `ValidityOGC.cpp`: the monotone chains of the rings are
  * the leaves of a packed R-tree, every chain is compared with the chains after it that the tree finds, and after
  * the first error every next chain is still compared with the first chain found for it.
  *
  * The one thing that is not reproduced is the order of the chains whose bounding boxes have equal middles,
  * if there are more than 16 chains: PostGIS leaves it to `std::sort` of its C++ library, which is not stable for
  * more than 16 elements (and differs between the libraries), and here such chains stay in the order of the rings.
  * So for a geometry with several errors, more than 16 monotone chains and equal middles of the boxes of chains
  * (which is usual for coordinates on a grid and unusual otherwise), another one of its errors can be reported.
  * The verdict, valid or not, never depends on it.
  *
  * All decisions are made with an exact orientation predicate: the true sign of the determinant, the one that
  * `sideExact` gives, for the coordinates whose products neither overflow nor underflow (`isInExactRange`).
  * PostGIS calculates it in double-double arithmetic, which gives the same sign except for points that are
  * on one line to about 2^-100 of their size and have coordinates of very different magnitudes. For the coordinates
  * outside of the range, where no method gives the true sign, the arithmetic of PostGIS is repeated, so that
  * the verdict is the same. The only calculated coordinates are the ones of the location of a crossing of two segments.
  * The time is O(n log n) for the rings of n points in total that have O(n) pairs of monotone chains with
  * intersecting bounding boxes, which is the case unless the rings are mostly wrong.
  */

namespace DB::Geo
{

/// What is wrong with a geometry: the kinds that PostGIS reports.
enum class ValidityError : UInt8
{
    None,
    HoleOutsideShell,
    NestedHoles,
    DisconnectedInterior,
    SelfIntersection,
    RingSelfIntersection,
    NestedShells,
    /// Not reported: identical rings are found as a self-intersection, as in PostGIS since GEOS 3.10.
    DuplicateRings,
    TooFewPoints,
    InvalidCoordinate,
    /// Not reported: rings are closed implicitly.
    RingNotClosed,
};

struct ValidityResult
{
    bool valid = true;
    ValidityError error = ValidityError::None;
    /// Where the error is. Not set for a valid geometry.
    Point location;
};

/// The text of an error as PostGIS writes it: "Self-intersection", "Hole lies outside shell", and so on;
/// "Valid Geometry" for `ValidityError::None`.
std::string_view validityErrorText(ValidityError error);

/// Checks a geometry of any type.
ValidityResult checkValidity(const GeometryView & geometry, bool allow_self_touching_ring_forming_hole = false);

/// The work memory of the check of polygons (the copy of the rings, their monotone chains and the tree of them,
/// the records of the touches). With it a column of small polygons is checked without an allocation for every row:
/// the memory of a check is kept for the next one, unless the geometry was large.
/// One workspace is for one thread at a time.
class ValidityWorkspace
{
public:
    ValidityWorkspace();
    ~ValidityWorkspace();
    ValidityWorkspace(const ValidityWorkspace &) = delete;
    ValidityWorkspace & operator=(const ValidityWorkspace &) = delete;

    struct Impl;
    [[nodiscard]] Impl & get() { return *impl; }

private:
    std::unique_ptr<Impl> impl;
};

/// The same check with the work memory of the caller; the result does not depend on what was checked before.
ValidityResult checkValidity(const GeometryView & geometry, bool allow_self_touching_ring_forming_hole, ValidityWorkspace & workspace);

/// Writes "Valid Geometry", or the text of the error with its location, like "Self-intersection[0.5 0.5]":
/// what `ST_IsValidReason(geometry)` returns. The coordinates are written with 15 significant digits (`%.15g`).
void writeValidityReason(const ValidityResult & validity, String & result);

/// `ST_IsValid(geometry)`.
bool isValidOGC(const GeometryView & geometry);

/// `ST_IsValid(geometry, flags)`: the lowest bit of `flags` is `allow_self_touching_ring_forming_hole`,
/// the other bits are ignored, as in PostGIS.
bool isValidOGC(const GeometryView & geometry, Int64 flags);

/// `ST_IsValidReason(geometry)`: "Valid Geometry", or the text of the error with its location,
/// like "Self-intersection[0.5 0.5]". The coordinates are written with 15 significant digits (`%.15g`).
void isValidReason(const GeometryView & geometry, String & result);

/// `ST_IsValidReason(geometry, flags)`: "Valid Geometry", or the text of the error without the location
/// (this is what PostGIS returns from the variant with flags).
void isValidReason(const GeometryView & geometry, Int64 flags, String & result);

/// The parts of `ST_IsValidDetail(geometry, flags)`, which returns the row `(valid, reason, location)`:
/// `valid` is `isValidOGC(geometry, flags)`; `reason` and `location` are NULL for a valid geometry (false is returned).
bool isValidDetailReason(const GeometryView & geometry, Int64 flags, String & result);
bool isValidDetailLocation(const GeometryView & geometry, Int64 flags, Point & result);

}
