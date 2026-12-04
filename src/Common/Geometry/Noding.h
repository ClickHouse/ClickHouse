#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/NodingIndex.h>
#include <Common/Geometry/Types.h>

#include <memory>

/** Noding of linework: splitting a set of lines at all the points where they meet each other and themselves,
  * so that no two of the resulting lines have a common point other than their ends. It is the first stage
  * of every operation that builds a planar graph of the lines: the overlay, the union, the polygonization.
  *
  * The algorithms are the ones of JTS (`noding`): `MCIndexNoder` with `IntersectionAdder` (the lines are cut into
  * monotone chains whose envelopes are indexed), `SnappingNoder`, `SnapRoundingNoder` and `FastNodingValidator`;
  * GEOS, and so PostGIS, compute overlays with ports of them, so the results agree.
  */

namespace DB::Geo
{

/// A set of lines ("segment strings") in flat arrays. Every line has a tag: a number of the caller that the noding
/// copies to every piece of the line.
struct SegmentStrings
{
    Vector<Point> points;
    /// The cumulative numbers of points at the ends of the lines.
    Vector<UInt64> ends;
    Vector<UInt32> tags;

    void clear()
    {
        points.clear();
        ends.clear();
        tags.clear();
    }

    [[nodiscard]] bool empty() const { return ends.empty(); }
    [[nodiscard]] size_t size() const { return ends.size(); }
    [[nodiscard]] size_t begin(size_t index) const { return index == 0 ? 0 : ends[index - 1]; }
    [[nodiscard]] size_t end(size_t index) const { return ends[index]; }
    [[nodiscard]] PointsView string(size_t index) const { return PointsView(points.data() + begin(index), end(index) - begin(index)); }

    /// Adds a line. Repeated points are removed; a line of less than two different points is not added.
    /// A negative zero becomes a positive one, so that equal points are the same bytes in the result.
    /// Returns whether the line was added.
    bool add(PointsView line, UInt32 tag)
    {
        const size_t start = points.size();
        for (size_t i = 0; i < line.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Point & point = line[i];
            /// The lines of an overlay are in one array: gigabytes for geometries of tens of millions of points.
            if (points.size() == start || !(points.back() == point))
                pushBackWithInterrupt(points, Point(point.x + 0.0, point.y + 0.0));
        }
        return finish(start, tag);
    }

    /// The same for points that were appended to `points` directly, from the position `start`.
    bool finish(size_t start, UInt32 tag)
    {
        if (points.size() < start + 2)
        {
            points.resize(start);
            return false;
        }
        pushBackWithInterrupt(ends, points.size());
        pushBackWithInterrupt(tags, tag);
        return true;
    }
};

enum class NodingMethod : UInt8
{
    /// The intersection points are calculated in floating point and inserted as they are. It is the fastest and does not
    /// move the input, but the result is not always correctly noded: a calculated intersection point is not exactly on
    /// both lines, so a piece that ends in it can cross another piece nearby. `Noder::isNoded` finds it out.
    Floating,
    /// Vertices and intersection points that are nearer to each other than `tolerance` become one point, and a vertex
    /// nearer than that to a segment splits it. More robust than `Floating`; the result has to be checked as well.
    Snapping,
    /// Snap-rounding: all vertices and intersection points are moved to the nodes of a grid, and every segment that
    /// passes through the cell ("hot pixel") of a node is routed through the node. The result is always correctly noded
    /// and all its coordinates are on the grid. Long lines that lie in one row of cells get nodes at all the vertices
    /// in the row: if it makes more than 2^24 nodes and more than 64 nodes for every point and common point of the lines,
    /// the noder throws `TOO_LARGE_ARRAY_SIZE` instead of taking all the memory.
    SnapRounding,
};

struct NodingOptions
{
    NodingMethod method = NodingMethod::Floating;
    /// For `Snapping`.
    Float64 tolerance = 0;
    /// For `SnapRounding`, the grid, as `PrecisionModel` of JTS takes it: a positive number is the count of cells
    /// per unit of length (the reciprocal of the size of a cell; a coordinate is multiplied by it, rounded and divided),
    /// a negative number is minus the size of a cell (a coordinate is divided by the size, rounded and multiplied).
    /// `NodingDetail::gridOfScale` (`NodingIntersection.h`) gives the grid that PostGIS uses for a scale.
    Float64 scale = 1;
};

/** The noder. It keeps the memory of its intermediate data between calls.
  *
  * Input: lines without repeated points, of at least two points each (as `SegmentStrings::add` makes them);
  * the coordinates are finite, and products of three of them neither overflow nor lose their digits: the operations
  * give the noder coordinates of magnitudes between about 1e-77 and 1e77 (`TopologyScaling.h`); outside of this range
  * the intersection points can be wrong. Output: every line cut at all its common points with the other lines and with itself,
  * each piece with the tag of its line. The pieces of a line follow in the order and in the direction of the line,
  * and the lines in their order. Pieces that coincide are all kept (the caller decides what a repeated piece means).
  * A piece has no repeated points, except that with `Snapping` and `SnapRounding` a piece can degenerate.
  *
  * The work is O((n + k) log n) for n segments with k intersections, if the envelopes of the monotone chains
  * of the lines do not overlap much more than the lines intersect, and the memory is O(n + k). The positions of
  * the points are 32-bit numbers: lines of 2^31 points or more, in the input or in the output, are refused
  * (`TOO_LARGE_ARRAY_SIZE`).
  */
class Noder
{
public:
    void node(const SegmentStrings & input, const NodingOptions & options, SegmentStrings & output);

    /// The lines are correctly noded: no interior of a segment has a common point with another segment, and no vertex
    /// in the interior of a line coincides with a vertex of another line or with a non-adjacent vertex of the same line
    /// (`FastNodingValidator` of JTS).
    bool isNoded(const SegmentStrings & strings);

private:
    /// A point where a line has to be cut.
    struct Node
    {
        /// The position in `points` of the start of the segment the node is on (of the vertex, if the node is a vertex).
        UInt32 segment = 0;
        Point point;
    };

    struct Chain
    {
        UInt32 begin = 0;
        UInt32 end = 0;
        UInt32 string = 0;
    };

    Vector<Chain> chains;
    Vector<Box> chain_boxes;
    PackedBoxTree chain_tree;
    Vector<Node> nodes;
    Vector<Node> collapse_nodes;

    /// For the snapping.
    SegmentStrings snapped;
    Vector<UInt32> snap_heads;
    Vector<UInt32> snap_next;
    Vector<Point> snap_points;

    /// For the snap-rounding.
    SegmentStrings rounded;
    Vector<Point> pixel_points;
    Vector<UInt8> pixel_is_node;
    Vector<Box> pixel_boxes;
    PackedBoxTree pixel_tree;
    Vector<Point> noded_line;

    void buildChains(const SegmentStrings & strings, Float64 tolerance);

    template <typename OnSegments>
    void forEachCandidatePair(const SegmentStrings & strings, Float64 tolerance, bool in_order, OnSegments && on_segments);

    void addNode(const SegmentStrings & strings, UInt32 segment, const Point & point);
    void addEndpointsAndCollapses(const SegmentStrings & strings);
    void sortNodes(const SegmentStrings & strings);
    void writeSplitStrings(const SegmentStrings & strings, SegmentStrings & output);

    void nodeFloating(const SegmentStrings & input, SegmentStrings & output);
    void nodeSnapping(const SegmentStrings & input, Float64 tolerance, SegmentStrings & output);
    void nodeSnapRounding(const SegmentStrings & input, Float64 grid, SegmentStrings & output);

    Point snap(const Point & point, Float64 tolerance);
};

/// The grid for `SnapRounding` (see `NodingOptions::scale`) on which coordinates of this magnitude keep 14 significant
/// decimal digits (`PrecisionUtil.safeScale` of JTS): the snap-rounding on it is the last resort of the operations
/// when the noding in floating point fails.
Float64 safeGridScale(Float64 magnitude);

/** `ST_Node`: the lines of a linear geometry cut at all the points where they meet each other and themselves,
  * without repeated pieces (a piece that several lines pass along is in the result once).
  *
  * The result is a `MultiLineString`, or a `LineString` if it is one line; an empty geometry gives an empty geometry
  * of its type. The result is the one of PostGIS, including the order and the directions of the lines: the pieces are
  * joined back into one line through the points where exactly two of them meet, unless the point is an end of a line
  * of the argument (so a line that crosses nothing is returned whole, and the result has a node at every end of
  * the lines of the argument and at every point where more than two pieces meet). Repeated points are removed.
  *
  * Throws `BAD_ARGUMENTS` for point-like and areal geometries and for coordinates that are not finite.
  * The noding is in floating point, as in PostGIS; if it cannot be made correct in five passes or the number of
  * points keeps growing (PostGIS fails then), the lines are noded by snap-rounding on a grid of 14 significant digits.
  * Coordinates of extreme magnitudes are moved to the usual ones and back (`TopologyScaling.h`).
  */
void node(const GeometryView & geometry, Geometry & result);

/// The same as an object that keeps the memory of the intermediate data between calls: a caller that processes
/// many geometries should use one object for all of them. An object is used by one thread at a time.
class LineNodingWorkspace
{
public:
    LineNodingWorkspace();
    ~LineNodingWorkspace();

    LineNodingWorkspace(const LineNodingWorkspace &) = delete;
    LineNodingWorkspace & operator=(const LineNodingWorkspace &) = delete;

    void node(const GeometryView & geometry, Geometry & result);

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
