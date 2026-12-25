#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Types.h>

#include <memory>
#include <string_view>

/** The buffer of a geometry (all points within a distance of it, as a polygon) and the offset curve of a line,
  * as PostGIS computes them (`ST_Buffer`, `ST_OffsetCurve`).
  *
  * The algorithm is the buffer of JTS (which GEOS, and so PostGIS, has a port of). For every line and ring
  * of the geometry a raw offset curve is generated at the distance from it: the segments are moved aside,
  * the corners are joined by arcs, mitres or bevels, the ends of lines are closed by caps (`OffsetCurveBuilder`,
  * `OffsetSegmentGenerator`, `BufferInputLineSimplifier`, `BufferCurveSetBuilder`). The raw curves cross
  * themselves and each other; they are noded and the buffer is the union of the faces around which the curves
  * wind a positive number of times, which is what the depths of `BufferBuilder` and `BufferSubgraph` of JTS mean
  * (a curve has the buffer on its right, a face where the curves pass each other is counted by the difference).
  * The polygons are assembled from the edges in the order of `PolygonBuilder` of JTS, so that the polygons,
  * the rings and the first points of the rings come in the order of PostGIS.
  *
  * The coordinates of the result are computed by the same formulas in the same order as in JTS, so they are equal
  * to the ones of PostGIS as far as `sin`, `cos`, `atan2` and `sqrt` of the C library return the same numbers
  * (the points of the arcs depend on `sin` and `cos` of angles that are multiples of the angle of a segment,
  * the direction of a cap and of a round join depends on `atan2`).
  *
  * Arguments. A geometry of any type. Rings need not be closed (the closing segment is implied). The coordinates
  * and the distance must be finite (`BAD_ARGUMENTS` otherwise). Invalid polygons are accepted: the buffer with
  * the distance zero is the usual way to repair them, and gives what PostGIS gives.
  *
  * Result of the buffer: a `Polygon`, a `MultiPolygon` (several polygons) or an empty `Polygon`. The polygons are
  * valid, the rings are closed, exterior rings are clockwise and holes are counterclockwise.
  */

namespace DB::Geo
{

/// The shape of the ends of the buffer of a line.
enum class BufferEndCap : UInt8
{
    /// A half of a circle around the end.
    Round,
    /// The buffer ends at the end of the line.
    Flat,
    /// The buffer ends at the distance behind the end of the line.
    Square,
};

/// The shape of the convex corners of the buffer.
enum class BufferJoin : UInt8
{
    /// An arc of a circle around the vertex.
    Round,
    /// The sides are continued until they meet, unless it is farther from the vertex than `mitre_limit` distances.
    Mitre,
    /// The corner is cut by a straight line.
    Bevel,
};

struct BufferParameters
{
    /// The number of segments in a quarter of a circle. Less than one is one.
    Int64 quad_segs = 8;
    BufferEndCap end_cap = BufferEndCap::Round;
    BufferJoin join = BufferJoin::Round;
    Float64 mitre_limit = 5.0;
    /// The buffer of a line is on one side of it only: on the left for a positive distance and on the right
    /// for a negative one. The ends are flat.
    bool is_single_sided = false;
    /// The distance is taken with the opposite sign (what `side=right` of PostGIS means, together with one side).
    bool negate_distance = false;

    bool operator==(const BufferParameters & other) const = default;
};

/** The parameters of `ST_Buffer` from the text form of PostGIS: words `key=value` separated by spaces, with the keys
  * `quad_segs` (an integer), `endcap` (`round`, `flat`, `butt`, `square`), `join` (`round`, `mitre`, `miter`, `bevel`),
  * `mitre_limit` or `miter_limit` (a number), `side` (`both`, `left`, `right`). The numbers are read as `atoi` and
  * `atof` read them (the longest prefix that is a number; zero if there is none), as PostGIS does; a key that is
  * repeated replaces the value, except that every `side=right` changes the sign of the distance once more.
  * Throws `BAD_ARGUMENTS` for an unknown key or value.
  *
  * `parameters` is changed, not reset: the caller starts with the defaults.
  */
void parseBufferParameters(std::string_view text, BufferParameters & parameters);

/// The same for `ST_OffsetCurve`: only `quad_segs`, `join` and `mitre_limit` (`miter_limit`) are allowed.
void parseOffsetCurveParameters(std::string_view text, BufferParameters & parameters);

/** The operations as an object that keeps the memory of the intermediate data between calls: a caller that processes
  * many geometries should use one object for all of them. An object is used by one thread at a time.
  */
class BufferEngine
{
public:
    BufferEngine();
    ~BufferEngine();

    BufferEngine(const BufferEngine &) = delete;
    BufferEngine & operator=(const BufferEngine &) = delete;

    /** `ST_Buffer`.
      *
      * A positive distance grows the geometry; a negative one shrinks polygons (points and lines give an empty
      * polygon then, and so does a distance of zero for them); zero for polygons returns the area they cover as
      * valid polygons. Every empty geometry gives an empty `Polygon`, whatever the distance is.
      *
      * The time is O(n log n) for a geometry of n points whose buffer curves cross each other O(n) times (a curve
      * of a line that is much shorter than the distance all lies near one place and can cross itself more).
      * The buffer of points that are farther from each other than two distances, of one segment and of a convex
      * polygon is written without any noding: the curve is the result.
      *
      * With a single side (`is_single_sided`) the result is what PostGIS returns, which is not the buffer of JTS.
      * Every line, and every polygon, is buffered on its own: the area between the line and its offset curve on that
      * side (for a polygon, the usual buffer). If the line together with the rings of that area bounds several
      * pieces (the line cuts the area, or the area has holes), the largest piece is taken, so the buffer of a line
      * that goes around is the band along it or what the band encloses, whichever is larger. The results
      * of the elements are united (the union of several elements that is one polygon can be a `MultiPolygon` of that
      * one polygon in rare cases, as the union of PostGIS returns it). Points are buffered as usual.
      */
    void buffer(const GeometryView & geometry, Float64 distance, const BufferParameters & parameters, Geometry & result);

    /** `ST_OffsetCurve`: the line at the distance from a line, on its left for a positive distance and on its right
      * for a negative one, in the direction of the line (`OffsetCurve` of JTS).
      *
      * The result is the parts of the boundary of the buffer of the line that lie on that side: a `LineString`,
      * or a `MultiLineString` if the offset line falls apart (the line crosses itself or is narrower than
      * the distance somewhere). For a `MultiLineString` the lines of all its lines are collected. If there is
      * nothing (the distance is larger than what the line goes around), it is an empty geometry of the type
      * of the argument. `quad_segs` less than 8 is 8, as in PostGIS; the end cap and the side are not used.
      *
      * An empty geometry of any type is returned as it is, and so is every geometry if the distance is zero
      * (as in PostGIS). Throws `BAD_ARGUMENTS` for other point-like and areal geometries, and for a distance
      * that is not finite.
      */
    void offsetCurve(const GeometryView & geometry, Float64 distance, const BufferParameters & parameters, Geometry & result);

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

/// The same as functions, for a single call. The text of the parameters is the one of PostGIS.

void buffer(const GeometryView & geometry, Float64 distance, Geometry & result);
void buffer(const GeometryView & geometry, Float64 distance, Int64 quad_segs, Geometry & result);
void buffer(const GeometryView & geometry, Float64 distance, std::string_view parameters, Geometry & result);

void offsetCurve(const GeometryView & geometry, Float64 distance, Geometry & result);
void offsetCurve(const GeometryView & geometry, Float64 distance, std::string_view parameters, Geometry & result);

}
