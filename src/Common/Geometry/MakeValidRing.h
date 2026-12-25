#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Noding.h>
#include <Common/Geometry/TopologyOverlay.h>
#include <Common/Geometry/Types.h>
#include <Common/Geometry/ValidityOGC.h>

/** Making one ring valid, for the method `Structure` of `makeValid` (`MakeValid.h`).
  *
  * It is what `GeometryFixer.fixRing` of JTS does with the buffer of zero width (`BufferOp.bufferByZero`):
  * the result is the area that the ring goes around a number of times that is not zero. The buffer is computed
  * twice there, for the two directions of the ring, and the polygons are listed one after another: first the ones
  * that the ring goes around in the direction that it has as a whole (the one that the sign of its area says),
  * then the ones it goes around in the other direction.
  *
  * The area is computed by `OverlayEngine::polygonsByWinding`. The order of the polygons, the order of their holes
  * and the first points of the rings are the ones of the buffer of JTS, which builds the polygons in another way than
  * the overlay does (`BufferBuilder`, `BufferSubgraph` and `PolygonBuilder` of the buffer): the pieces of the noded
  * ring are the edges of a graph; the nodes are visited in depth from the leftmost one, and the edges that leave
  * a node are taken counterclockwise; a ring of the result starts with the first edge of it that is met this way,
  * and a ring that touches itself is cut at the touching points afterwards. This traversal is repeated here over
  * the same noded ring, only to put the rings that the engine has found into this order. If the rings of the engine
  * are not made of the pieces of the ring noded in floating point (the engine had to snap, or the coordinates are
  * of extreme magnitudes), its own order is kept: the area is the same.
  *
  * Where JTS is wrong: if the ring passes along a piece twice in the same direction, the areas on the two sides
  * of this piece can be of different directions, and JTS (and PostGIS) returns them as two polygons with
  * a common edge, which is not a valid geometry. Here they are one polygon.
  */

namespace DB::Geo::MakeValidDetail
{

/// Directed segments with a number for each: an open-addressing hash table that keeps its memory.
class SegmentTable
{
public:
    static constexpr UInt32 none = 0xFFFFFFFF;

    void reset(size_t expected_size);
    [[nodiscard]] UInt32 find(const Point & from, const Point & to) const;
    /// Returns false if the segment is there already.
    bool insert(const Point & from, const Point & to, UInt32 value);

private:
    struct Entry
    {
        Point from;
        Point to;
        UInt32 value = 0;
    };

    Vector<Entry> entries;
    Vector<UInt32> slots;
    size_t mask = 0;
};

class RingFixer
{
public:
    /// `ring` is closed and its points are finite. `fixed` is a `Polygon`, a `MultiPolygon`,
    /// or an empty `Polygon` if the ring bounds nothing.
    void fix(PointsView ring, OverlayEngine & engine, ValidityWorkspace & validity, Geometry & fixed);

    /// Whether the last result has the order of JTS (it has not if the rings of the engine could not be traced);
    /// for the tests.
    [[nodiscard]] bool isArranged() const { return is_arranged; }

private:
    static constexpr UInt32 none = 0xFFFFFFFF;

    /// What a ring of the result goes around: the area that the argument goes around counterclockwise or clockwise.
    static constexpr UInt8 no_side = 0;
    static constexpr UInt8 counterclockwise_side = 1;
    static constexpr UInt8 clockwise_side = 2;

    struct StarEntry
    {
        Point origin;
        Point direction;
        UInt32 directed = 0;
        UInt8 quadrant = 0;
    };

    /// A ring of the result: a ring of the area of the engine, from the point of it at `position`.
    struct ResultRing
    {
        UInt32 area_ring = 0;
        UInt32 position = 0;
    };

    struct HoleRecord
    {
        UInt32 polygon = 0;
        UInt32 ring = 0;
    };

    bool is_arranged = false;

    /// The ring without repeated points.
    Vector<Point> coordinates;
    SegmentStrings curves;
    /// The area that the ring goes around, as the engine returns it.
    Geometry area;

    /// The noded ring; its pieces without repetitions are the edges of the graph: the points of an edge are
    /// `noded.points[edge_begin, edge_end)`. A directed edge is `edge * 2 + is_reversed`.
    Noder noder;
    SegmentStrings noded;
    Vector<UInt32> edge_begin;
    Vector<UInt32> edge_end;
    /// How many times the ring passes along the edge forward, minus how many times backward.
    Vector<Int32> edge_net;
    /// The first segment of every directed edge.
    SegmentTable first_segments;

    /// The nodes in the order of their coordinates. The directed edges that leave the node are
    /// `star_edges[star_begin[node], star_begin[node + 1])`, counterclockwise from the direction of the axis x.
    Vector<StarEntry> star_entries;
    Vector<UInt32> origin;
    Vector<UInt32> star_begin;
    Vector<UInt32> star_edges;
    Vector<UInt8> node_visited;
    Vector<UInt32> node_stack;
    /// The directed edges in the order of the traversal.
    Vector<UInt32> traversal;

    /// Of the directed edges that are in the rings of the area: the side, the ring and the position in it.
    Vector<UInt8> side;
    Vector<UInt32> area_ring_of;
    Vector<UInt32> area_position;
    size_t side_edges[3] = {0, 0, 0};
    /// Of the rings and of the polygons of the area.
    Vector<UInt32> area_ring_polygon;
    Vector<UInt8> area_ring_is_shell;
    Vector<UInt8> area_ring_used;
    Vector<UInt8> polygon_side;

    /// The building of the rings of one side.
    Vector<UInt32> next;
    Vector<UInt32> next_minimal;
    Vector<UInt32> maximal_ring;
    Vector<UInt8> is_in_minimal_ring;
    Vector<UInt32> node_count;
    Vector<UInt32> maximal_edges;
    Vector<UInt32> maximal_ends;
    Vector<ResultRing> rings;
    Vector<UInt32> shells;
    Vector<UInt32> free_holes;
    Vector<UInt32> simple_rings;
    Vector<HoleRecord> hole_records;
    Vector<UInt32> hole_begin;
    Vector<UInt32> hole_cursor;
    Vector<UInt32> holes_sorted;

    [[nodiscard]] const Point & edgeOrigin(UInt32 directed) const
    {
        return noded.points[directed % 2 ? edge_end[directed / 2] - 1 : edge_begin[directed / 2]];
    }

    [[nodiscard]] const Point & edgeDirection(UInt32 directed) const
    {
        return noded.points[directed % 2 ? edge_end[directed / 2] - 2 : edge_begin[directed / 2] + 1];
    }

    [[nodiscard]] size_t edgeSegments(UInt32 directed) const { return edge_end[directed / 2] - edge_begin[directed / 2] - 1; }

    bool buildGraph();
    bool markResultEdges();
    bool linkMinimalEdges(UInt32 node, UInt32 ring);
    bool addResultRing(UInt32 start, size_t segments, UInt32 & ring);
    void writeRing(const ResultRing & ring, Geometry & fixed) const;
    bool buildSide(UInt8 the_side, Geometry & fixed);
    bool arrange(bool counterclockwise_first, Geometry & fixed);
};

}
