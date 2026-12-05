#pragma once

#include <Common/Geometry/Buffer.h>
#include <Common/Geometry/Types.h>

#include <cmath>

/** The raw offset curves of the buffer: the internals of `Buffer.h`.
  *
  * It is `OffsetCurveBuilder`, `OffsetSegmentGenerator`, `OffsetSegmentString` and `BufferInputLineSimplifier` of JTS
  * with the same formulas in the same order of operations, so that the points are bit for bit the ones of PostGIS
  * (which has a port of JTS) as far as the functions of the C library agree.
  */

namespace DB::Geo::BufferDetail
{

/// The side of a line, in its direction.
inline constexpr int side_left = 1;
inline constexpr int side_right = -1;

/// The nearest integer; a half goes up (`Math.round` of Java, which the grids of JTS are made with).
inline Float64 roundHalfUp(Float64 value)
{
    const Float64 floor = std::floor(value);
    return (value - floor >= 0.5 ? floor + 1 : floor) + 0.0;
}

class CurveBuilder
{
public:
    /// Before the curves of a geometry.
    void start(const BufferParameters & parameters_);

    [[nodiscard]] const BufferParameters & getParameters() const { return parameters; }

    /// The points of the curves are put on a grid with this number of cells in a unit of length
    /// (the buffer with a reduced precision); zero is for no grid.
    void setPrecisionScale(Float64 scale) { precision_scale = scale; }

    /// A line has no buffer for this distance.
    [[nodiscard]] bool isLineOffsetEmpty(Float64 distance) const
    {
        return distance == 0.0 || (distance < 0.0 && !parameters.is_single_sided);
    }

    /// The curves are appended to `out`; nothing is appended if there is no curve. The input has no repeated points.

    /// The closed curve around a line (around a point, if the line is one point); with a single side it is the line
    /// and its offset on the left for a positive distance and on the right for a negative one.
    void lineCurve(PointsView input, Float64 distance, Vector<Point> & out);

    /// The closed curve on one side of a ring. The distance is not negative; for zero it is the ring.
    void ringCurve(PointsView input, int side, Float64 distance, Vector<Point> & out);

    /// The offset of a line on its left for a positive distance and on its right for a negative one, not closed.
    /// For the right side it goes against the line.
    void offsetCurve(PointsView input, Float64 distance, Vector<Point> & out);

    /// The line without the vertices of the shallow concavities on the side given by the sign of the tolerance:
    /// they cannot be seen in the curve at the distance.
    void simplify(PointsView input, Float64 tolerance, Vector<Point> & simplified);

private:
    BufferParameters parameters;
    Float64 precision_scale = 0;
    Vector<Point> simplified_points;
    Vector<UInt32> next_alive;

    /// The points of a circle of the radius one, for the current number of segments.
    Vector<Float64> circle_cos;
    Vector<Float64> circle_sin;
    Int64 circle_quad_segs = -1;

    /// How many points of arcs were calculated and not used because they were too near to the previous point.
    UInt64 dropped_arc_points = 0;
    UInt64 kept_arc_points = 0;

    friend class SegmentGenerator;

    void pointCurve(const Point & point, Float64 distance, Vector<Point> & out);
};

}
