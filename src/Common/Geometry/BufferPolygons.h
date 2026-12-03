#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Noding.h>
#include <Common/Geometry/NodingIndex.h>
#include <Common/Geometry/TopologyGraph.h>
#include <Common/Geometry/Types.h>

/** The polygons of a buffer from its noded curves: the internals of `Buffer.h`.
  *
  * It is the buffer of JTS, and so of PostGIS, after the noding (`BufferBuilder`, `BufferSubgraph`,
  * `SubgraphDepthLocater`, `RightmostEdgeFinder`, `PolygonBuilder`, `MaximalEdgeRing`, `MinimalEdgeRing`,
  * `DirectedEdgeStar`, `EdgeList`), on flat arrays:
  * - pieces of the curves that are the same line become one edge, which remembers how many more curves pass along it
  *   with the buffer on their left than on their right;
  * - the connected parts of the graph are taken in the descending order of their rightmost points;
  * - every side of every edge gets its depth: the number of the buffers that cover it. The depth of the outside of
  *   a part is the depth of the place where the part lies in the parts before it; from there the depths spread
  *   around every node and along every edge. If two ways give different depths to a side, the noding was not exact,
  *   and nothing is built (PostGIS repeats the buffer with a lower precision then, and so does `Buffer.cpp`);
  * - the edges with a depth of one or more on the right and of zero or less on the left bound the result;
  * - the edges of a part are visited by a walk in depth from its least node, around every node counterclockwise
  *   from the direction of the axis `x`; a ring starts with the first of its edges in this walk; at a node an edge
  *   that comes in is linked to the next edge that goes out counterclockwise, and a ring that touches itself
  *   is then cut at the nodes into the exterior ring and the holes;
  * - a hole that does not touch its polygon is given to the smallest of the polygons built so far that contain it.
  *
  * The polygons that the edges bound are the same whatever way they are assembled, but their order, the order
  * of their holes and the first points of their rings are not: this way gives the ones of PostGIS.
  *
  * The time is O(n log n) for n points of the pieces, if the rays to the right from the rightmost points of
  * the parts of the graph that lie in the boxes of other parts meet O(n) segments in total.
  */

namespace DB::Geo::BufferDetail
{

/// The tags of the curves of a buffer.
inline constexpr UInt32 tag_buffer_on_left = 0;
inline constexpr UInt32 tag_buffer_on_right = 1;

class PolygonAssembler
{
public:
    /// Appends the polygons to `result`, a `MultiPolygon`. `noded` is the noded curves, every piece with the tag
    /// of its curve. Returns false if the depths are not consistent, the edges of the result do not make rings
    /// or a hole has no polygon: the noding was not exact, and `result` is not valid then.
    bool build(const SegmentStrings & noded, Geometry & result);

private:
    struct Subgraph
    {
        UInt32 begin = 0;
        UInt32 end = 0;
        Float64 rightmost = 0;
        /// The rightmost point: the forward half-edge it is on and its position in the edge.
        UInt32 rightmost_half_edge = 0;
        UInt32 rightmost_index = 0;
        Box box;
    };

    /// A segment that the ray from a point to the right meets, directed upwards, with the depth on its left.
    struct DepthSegment
    {
        Point low;
        Point high;
        Int32 left_depth = 0;
        UInt32 rank = 0;
        UInt32 walk_position = 0;
        UInt32 segment = 0;
    };

    TopologyDetail::TopologyGraph graph;

    /// The edges: the different pieces of the curves.
    SegmentStrings edges;
    /// By edge: the depth on its left minus the depth on its right.
    Vector<Int32> depth_delta;
    Vector<UInt32> merge_table;

    /// By half-edge.
    Vector<Int32> depth_right;
    Vector<UInt8> is_result;
    Vector<UInt32> next_max;
    Vector<UInt32> next_min;
    Vector<UInt32> max_ring_of;
    Vector<UInt32> min_ring_of;

    /// By edge: the place of its part of the graph in the order of the parts, and of its forward half-edge in the walk.
    Vector<UInt32> edge_rank;
    Vector<UInt32> edge_walk_position;

    /// By node.
    Vector<UInt8> visited;
    Vector<UInt8> depth_visited;
    Vector<UInt32> node_ring;
    Vector<UInt32> node_out_count;
    Vector<UInt32> node_linked_ring;

    Vector<UInt32> stack;
    Vector<UInt32> walk_edges;
    Vector<Subgraph> subgraphs;
    Vector<UInt32> subgraph_order;

    /// For the depth of the outside of a part.
    Vector<Box> subgraph_boxes;
    PackedBoxTree subgraph_tree;
    Vector<UInt32> subgraph_rank;
    Vector<Box> chunk_boxes;
    Vector<UInt32> chunk_edge;
    Vector<UInt32> chunk_segment;
    PackedBoxTree chunk_tree;
    bool has_chunk_tree = false;
    Float64 max_x = 0;
    Vector<DepthSegment> stabbed;

    /// The edges of the maximal ring that is being built.
    Vector<UInt32> max_ring_edges;
    Vector<UInt32> star;
    UInt32 max_ring_count = 0;
    UInt32 min_ring_count = 0;

    /// The rings.
    Vector<Point> ring_points;
    Vector<UInt32> ring_ends;
    Vector<UInt8> ring_is_hole;
    Vector<Box> ring_boxes;
    Vector<UInt32> hole_first;
    Vector<UInt32> hole_last;
    Vector<UInt32> hole_next;

    Vector<UInt32> shells;
    Vector<UInt32> simple_rings;
    Vector<UInt32> min_rings;
    /// A hole to place, and how many shells there were when its part of the graph was built.
    Vector<UInt32> free_holes;
    Vector<UInt32> free_hole_shell_limits;

    Vector<Box> shell_boxes;
    PackedBoxTree shell_tree;
    Vector<UInt32> candidates;
    Vector<TopologyDetail::SegmentLocator> locators;
    Vector<UInt32> locator_of_shell;
    size_t locators_used = 0;

    [[nodiscard]] PointsView ringPoints(size_t ring) const
    {
        const size_t begin = ring == 0 ? 0 : ring_ends[ring - 1];
        return PointsView(ring_points.data() + begin, ring_ends[ring] - begin);
    }

    void mergeEdges(const SegmentStrings & noded);
    void findSubgraphs();
    Int32 outsideDepth(UInt32 rank, const Point & point);
    void buildChunkTree();
    bool setDepths(UInt32 half_edge, Int32 right);
    bool computeDepths(const Subgraph & subgraph, Int32 outside_depth);
    void linkResultEdges();
    bool buildSubgraph(const Subgraph & subgraph);
    bool linkMinimalEdges(UInt32 node, UInt32 ring);
    template <typename Next>
    bool addRing(UInt32 start, Next && next, UInt32 & ring);
    void addHole(UInt32 shell, UInt32 hole);
    bool placeFreeHoles();
};

}
