#pragma once

#include <Common/Geometry/Geometry.h>

#include <memory>
#include <optional>

/** Distances between geometries in the plane with the behaviour of PostGIS 3.7: `ST_Distance`, `ST_ClosestPoint`,
  * `ST_ShortestLine`, `ST_MaxDistance`, `ST_LongestLine`, `ST_DWithin`, `ST_DFullyWithin`, `ST_PointInsideCircle`,
  * `ST_HausdorffDistance`, `ST_FrechetDistance`, `ST_MinimumClearance`, `ST_MinimumClearanceLine`.
  *
  * The geometries are of any types. Rings are closed (the last point repeats the first one) in any orientation;
  * coordinates are finite. An element of a multi-geometry without points is skipped, as in PostGIS.
  * NULL of PostGIS is `std::nullopt` or `false`; an error of PostGIS is an exception with the code `BAD_ARGUMENTS`.
  *
  * The shortest distance.
  *
  * `distanceBetween`, `closestPoint`, `shortestLine` and `isWithinDistance` are one search, the one of PostGIS,
  * so they agree with each other, and where several pairs of points are at the same distance, or the geometries
  * intersect, the pair is the one that PostGIS returns:
  *
  * - The elements of the first geometry (the points of a multi-point, the lines, the polygons) are taken in their order,
  *   and for each of them the elements of the second geometry in their order; the points of a line (a ring) are compared
  *   segment by segment in their order. The first pair with the smallest distance stays.
  * - Two segments that cross give their intersection point (calculated on the segment of the first geometry; in a pair
  *   of a line and a polygon, on the segment of the line). Two segments that do not cross give the nearest of: the two
  *   ends of the first segment against the second one, then the two ends of the second segment against the first one.
  * - A point inside a polygon is at the distance 0 and is the answer itself. A line and a polygon: if the first point
  *   of the line is outside the exterior ring, the line is compared with the exterior ring; otherwise with the holes,
  *   and if it crosses none and does not start in one, the answer is the first point of the line. Two polygons: if the
  *   first point of each exterior ring is outside the other exterior ring, the exterior rings are compared; if one
  *   starts in a hole of the other, it is compared with the hole; otherwise the answer is the first point of the
  *   polygon that starts inside the other one (the first argument first).
  *
  * So the distance of geometries that intersect is 0 whenever the test above finds it: it is the test of PostGIS,
  * which looks at the first point only and is right for valid geometries.
  *
  * Differences from PostGIS:
  * - PostGIS compares two elements (lines, rings) whose bounding boxes do not intersect with another algorithm (it sorts
  *   the points along the line between the centres of the boxes), which finds the same distance but can stop at another
  *   pair of points when several pairs are at the same distance (two parallel segments, for example). Here the order
  *   above is the rule for all inputs. This is the only difference found in the choice among equal pairs.
  * - For a line against a polygon with two or more holes, PostGIS returns the two points in the opposite order
  *   (the point of the second geometry first) if the nearest hole is the second, the fourth and so on. Here the first
  *   point is always the one of the first geometry.
  *
  * Large inputs are searched with a packed tree of the boxes of the segments (it is built for a line once enough
  * segments have been compared with it one by one), with the same result as the plain loops.
  */

namespace DB::Geo
{

/// `ST_Distance`: the smallest distance between a point of `a` and a point of `b`. NULL if one of them is empty.
std::optional<Float64> distanceBetween(const GeometryView & a, const GeometryView & b);

/// `ST_ClosestPoint`: the point of `a` that is the nearest to `b`. Returns false (NULL) if one of them is empty.
bool closestPoint(const GeometryView & a, const GeometryView & b, Point & result);

/// `ST_ShortestLine`: the line of two points from the nearest point of `a` to the nearest point of `b`
/// (the same point twice if the geometries intersect). Returns false (NULL) if one of them is empty.
bool shortestLine(const GeometryView & a, const GeometryView & b, Geometry & result);

/// `ST_DWithin`: the distance between the geometries is not greater than `distance`. False if one of them is empty
/// or `distance` is NaN. Stops as soon as a pair of points that are near enough is found.
/// Throws an exception if `distance` is negative.
bool isWithinDistance(const GeometryView & a, const GeometryView & b, Float64 distance);

/// `ST_DFullyWithin` (the meaning of PostGIS 3.5 and later): every point of `b` is not farther than `distance` from `a`,
/// that is, `b` is inside the buffer of `a`. False if one of them is empty or `distance` is NaN; true for non-empty
/// geometries if `distance` is infinite (PostGIS reports an error of the buffer for a distance that is not finite).
/// Throws an exception if `distance` is negative.
///
/// PostGIS tests `b` against a polygon that approximates the buffer from inside (16 segments per quarter of a circle),
/// so it answers false for some `b` that is nearer than 0.12 % of `distance` to the edge of the exact buffer
/// (two points at the distance 5 are not within 5 unless the direction is a multiple of 5.625 degrees).
/// Here the buffer is exact: the test is the distance itself, and a point at exactly `distance` is within.
/// (The buffer of GEOS is also wrong for some lines that go back along themselves: PostGIS answers false there
/// for geometries that are within the distance.)
/// With `distance` = 0 only the points of `b` inside or on the boundary of an areal `a`, or on a line or a point of `a`,
/// are within (PostGIS answers false for `a` that is not areal).
///
/// Of an areal `b`, the boundary is tested exactly. Its inside is within the distance too unless the buffer of `a`
/// goes around a place that it does not cover (a hole of a polygon of `a`, the middle of a closed line, the place
/// between several points) and the place is inside a polygon of `b`. These places are found in the buffer as a polygon
/// (the one of PostGIS), and a point of every place is tested with the distance itself, so the answer "not within"
/// is always right, and only a place that is narrower than about 1 % of the distance (or than 1e-12 of the largest
/// coordinate of `a`) can be missed. The buffer is not made if `a` is one or two points, segments or triangles,
/// or if all of `b` is within the distance of one point of `a`.
bool isFullyWithinDistance(const GeometryView & a, const GeometryView & b, Float64 distance);

/// `ST_PointInsideCircle`: the point is nearer to `(center_x, center_y)` than `radius` (a point at exactly `radius`
/// is not inside). NULL if the geometry is not a point or is an empty point.
std::optional<bool> pointInsideCircle(const GeometryView & point, Float64 center_x, Float64 center_y, Float64 radius);

/// `ST_MaxDistance`: the largest distance between a point of `a` and a point of `b`: it is between two vertices
/// of their convex hulls. Of a polygon only the exterior ring is taken, as PostGIS does.
/// NULL if one of them is empty or has a NaN coordinate.
/// The form with one argument is the largest distance between two vertices of one geometry.
std::optional<Float64> maxDistance(const GeometryView & a, const GeometryView & b);
std::optional<Float64> maxDistance(const GeometryView & geometry);

/// `ST_LongestLine`: the line of two points from the vertex of `a` to the vertex of `b` that are the farthest apart.
/// Of several such pairs it is the one that PostGIS returns. PostGIS searches the convex hulls as GEOS makes them:
/// a polygon whose ring goes clockwise from the lowest vertex (the leftmost of the lowest ones); for points on one line,
/// the line of its two ends from the lower one (two different points stay in their order); or one point.
/// The vertices of the hull of `a` are taken in their order, each against the vertices of the hull of `b` in their
/// order, and the first pair at the largest distance stays; but if the hull of `a` is a polygon and the hull of `b`
/// is a line, the vertices of `b` are taken first. Large hulls are searched with a tree, with the same result.
/// Returns false (NULL) if one of them is empty or has a NaN coordinate.
bool longestLine(const GeometryView & a, const GeometryView & b, Geometry & result);
bool longestLine(const GeometryView & geometry, Geometry & result);

/// `ST_HausdorffDistance`: the discrete Hausdorff distance, the largest of the distances from a vertex of one geometry
/// to the other geometry (to its points, lines and boundaries of polygons, not to the inside of a polygon).
/// NULL if one of the geometries is empty.
///
/// With `densify_fraction`, every segment is also measured at the points that divide it into
/// `round(1 / densify_fraction)` equal parts. Throws an exception unless the fraction is in (0, 1],
/// or if there are more than 10 million points to measure (PostGIS has no such limit).
/// If a geometry is empty, the fraction is not checked.
std::optional<Float64> hausdorffDistance(const GeometryView & a, const GeometryView & b);
std::optional<Float64> hausdorffDistance(const GeometryView & a, const GeometryView & b, Float64 densify_fraction);

/// `ST_FrechetDistance`: the discrete Fréchet distance between the sequences of all vertices of the two geometries
/// (the rings and the lines of a geometry one after another). NULL if one of the geometries is empty.
///
/// It is calculated as GEOS does it, by the method of Devogele, Esnault and Etienne (`DiscreteFrechetDistance` of JTS),
/// which looks only at the pairs of vertices near the diagonal of the matrix of all pairs. So the result is the same
/// as in PostGIS, but for some inputs (a few of a hundred random ones) it is greater than the discrete Fréchet distance
/// by its definition, the least possible length of the leash. The memory is proportional to the number of the vertices,
/// the time to the number of the pairs that are looked at: from the sum of the numbers of the vertices to their product.
///
/// With `densify_fraction` greater than 0, every segment of the lines and rings is divided into
/// `round(1 / densify_fraction)` equal parts first; a fraction that is 0 or negative means no densification, as in PostGIS.
/// Throws an exception if the fraction is NaN, greater than 1 or not greater than 0.001 (the limit of PostGIS),
/// or if there are too many vertices or pairs to look at. If a geometry is empty, the fraction is not checked.
std::optional<Float64> frechetDistance(const GeometryView & a, const GeometryView & b);
std::optional<Float64> frechetDistance(const GeometryView & a, const GeometryView & b, Float64 densify_fraction);

/// `ST_MinimumClearance`: the smallest distance by which a vertex can be moved to make the geometry invalid:
/// the smallest of the distances between two different vertices and between a vertex and a segment that it is not
/// an end of. Infinity if there is no such pair (one point, an empty geometry).
Float64 minimumClearance(const GeometryView & geometry);

/// `ST_MinimumClearanceLine`: the line of two points that gives `minimumClearance`: from the vertex to the other vertex
/// or to the nearest point of the segment. An empty line if there is none.
/// The order of two vertices is the order of the geometry (PostGIS returns them in the order of its search tree).
void minimumClearanceLine(const GeometryView & geometry, Geometry & result);

/** The functions above for many pairs of geometries, as a function of a query calls them for one row after another.
  * The results are the same bit for bit, with the same choice among equal pairs and the same order of the points.
  *
  * The object keeps the memory of a call for the next one. And it can keep a geometry that is the same argument
  * in all the calls that follow (a constant of a query): then that geometry is not prepared for every call again,
  * and once it has been searched a few times, the trees of its lines and rings (and the tree of its convex hull) are built
  * and stay, so that a call takes the time of the other argument and of a few lookups, not of the size of the kept one.
  * A kept geometry that is small, or is used a few times only, costs nothing but its copy: no tree is built for it.
  *
  * An object is used by one thread at a time.
  */
class PreparedDistance
{
public:
    PreparedDistance();
    ~PreparedDistance();

    PreparedDistance(const PreparedDistance &) = delete;
    PreparedDistance & operator=(const PreparedDistance &) = delete;

    /// The geometry is the first (`position` = 0) or the second (`position` = 1) argument of the calls that follow.
    /// It is copied; if it is equal to the one that is kept already, what has been built stays.
    void keep(const GeometryView & geometry, size_t position);

    /// No argument is the same in the calls that follow.
    void keepNothing();

    /// The functions of the same names. The argument at the kept position is not read: it is the kept geometry.
    std::optional<Float64> distanceBetween(const GeometryView & a, const GeometryView & b);
    bool closestPoint(const GeometryView & a, const GeometryView & b, Point & result);
    bool shortestLine(const GeometryView & a, const GeometryView & b, Geometry & result);
    bool isWithinDistance(const GeometryView & a, const GeometryView & b, Float64 distance);
    /// Only a kept first argument saves time here.
    bool isFullyWithinDistance(const GeometryView & a, const GeometryView & b, Float64 distance);
    std::optional<Float64> maxDistance(const GeometryView & a, const GeometryView & b);
    bool longestLine(const GeometryView & a, const GeometryView & b, Geometry & result);

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
