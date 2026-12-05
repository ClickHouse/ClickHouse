#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Noding.h>
#include <Common/Geometry/NodingIndex.h>
#include <Common/Geometry/Types.h>

#include <limits>
#include <span>

/** The planar graph of noded linework and what is built from it: the internals of `TopologyOverlay.h` and `Polygonize.h`.
  *
  * The graph is the one of OverlayNG of JTS (`OverlayGraph`, `OverlayEdge`, `OverlayLabel`, `OverlayLabeller`,
  * `PolygonBuilder`, `MaximalEdgeRing`, `OverlayEdgeRing`, `LineBuilder`, `IntersectionPointBuilder`), in flat arrays:
  * an edge is a range of points, its two directions ("half-edges") are the numbers `2 * edge` and `2 * edge + 1`,
  * and everything else is an array indexed by an edge, a half-edge or a node.
  *
  * Nothing here throws on bad topology: a function returns false and `failure` says what is wrong, so that the caller
  * can try again with a more robust noding.
  */

namespace DB::Geo::TopologyDetail
{

inline constexpr UInt32 none = std::numeric_limits<UInt32>::max();

/// Where something is relative to a geometry.
inline constexpr Int8 LocationNone = -1;
inline constexpr Int8 LocationInterior = 0;
inline constexpr Int8 LocationBoundary = 1;
inline constexpr Int8 LocationExterior = 2;

/// What an edge is for one of the two geometries of an overlay.
/// Not an edge of the geometry.
inline constexpr Int8 LabelNotPart = -1;
/// A piece of a line.
inline constexpr Int8 LabelLine = 1;
/// A piece of the boundary of an area: the area is on one side.
inline constexpr Int8 LabelBoundary = 2;
/// A piece of the boundary of an area that has the area on both sides or on no side
/// (two rings, or two parts of a ring, lie on each other).
inline constexpr Int8 LabelCollapse = 3;

/// The four operations; the values are the ones of `OverlayOperation` of `TopologyOverlay.h`.
enum OperationCode : UInt8
{
    OperationIntersection = 0,
    OperationUnion = 1,
    OperationDifference = 2,
    OperationSymDifference = 3,
};

inline bool isResultOfOperation(OperationCode operation, Int8 location0, Int8 location1)
{
    const bool in0 = location0 == LocationInterior || location0 == LocationBoundary;
    const bool in1 = location1 == LocationInterior || location1 == LocationBoundary;
    switch (operation)
    {
        case OperationIntersection: return in0 && in1;
        case OperationUnion: return in0 || in1;
        case OperationDifference: return in0 && !in1;
        case OperationSymDifference: return in0 != in1;
    }
    return false;
}

/// The label of an edge (`OverlayLabel` of JTS): for each of the two geometries, what the edge is for it and where
/// the edge and its two sides are relative to it. The sides are the ones of the forward direction of the edge.
struct EdgeLabel
{
    Int8 dimension[2] = {LabelNotPart, LabelNotPart};
    bool is_hole[2] = {false, false};
    Int8 left[2] = {LocationNone, LocationNone};
    Int8 right[2] = {LocationNone, LocationNone};
    Int8 line[2] = {LocationNone, LocationNone};

    [[nodiscard]] bool isBoundary(int index) const { return dimension[index] == LabelBoundary; }
    [[nodiscard]] bool isCollapse(int index) const { return dimension[index] == LabelCollapse; }
    [[nodiscard]] bool isLine(int index) const { return dimension[index] == LabelLine; }
    [[nodiscard]] bool isLinear(int index) const { return isLine(index) || isCollapse(index); }
    [[nodiscard]] bool isNotPart(int index) const { return dimension[index] == LabelNotPart; }
    [[nodiscard]] bool isLineAny() const { return isLine(0) || isLine(1); }
    [[nodiscard]] bool isBoundaryEither() const { return isBoundary(0) || isBoundary(1); }
    [[nodiscard]] bool isBoundaryBoth() const { return isBoundary(0) && isBoundary(1); }
    [[nodiscard]] bool isBoundaryCollapse() const { return !isLineAny() && !isBoundaryBoth(); }
    [[nodiscard]] bool isBoundarySingleton() const { return (isBoundary(0) && isNotPart(1)) || (isBoundary(1) && isNotPart(0)); }
    [[nodiscard]] bool isLineLocationUnknown(int index) const { return line[index] == LocationNone; }

    [[nodiscard]] bool isInteriorCollapse() const
    {
        return (isCollapse(0) && line[0] == LocationInterior) || (isCollapse(1) && line[1] == LocationInterior);
    }

    [[nodiscard]] bool isCollapseAndNotPartInterior() const
    {
        return (isCollapse(0) && isNotPart(1) && line[1] == LocationInterior)
            || (isCollapse(1) && isNotPart(0) && line[0] == LocationInterior);
    }

    [[nodiscard]] Int8 leftOf(int index, bool is_forward) const { return is_forward ? left[index] : right[index]; }
    [[nodiscard]] Int8 rightOf(int index, bool is_forward) const { return is_forward ? right[index] : left[index]; }

    /// The location of the right side for a boundary, of the edge itself otherwise.
    [[nodiscard]] Int8 rightOrLine(int index, bool is_forward) const
    {
        return isBoundary(index) ? rightOf(index, is_forward) : line[index];
    }

    void setAll(int index, Int8 location)
    {
        line[index] = location;
        left[index] = location;
        right[index] = location;
    }
};

/// What a line given to the noding is (`EdgeSourceInfo` of JTS), packed into its tag.
struct EdgeSource
{
    static constexpr UInt32 second_geometry = 1;
    static constexpr UInt32 area = 2;
    static constexpr UInt32 hole = 4;
    static constexpr UInt32 negative_depth = 8;

    static UInt32 line(int index) { return index == 0 ? 0 : second_geometry; }

    /// A ring of the geometry `index`. `is_oriented`: the area is on the right of the direction of the ring.
    static UInt32 ring(int index, bool is_hole, bool is_oriented)
    {
        return (index == 0 ? 0 : second_geometry) | area | (is_hole ? hole : 0) | (is_oriented ? 0 : negative_depth);
    }
};

/// The position of a point relative to the area inside rings, counted by the parity of the crossings of a ray
/// (`IndexedPointInAreaLocator` and `RayCrossingCounter` of JTS), or relative to lines.
/// The first queries scan the segments; if there are many queries, the segments are indexed.
class SegmentLocator
{
public:
    void clear();

    /// The points must outlive the locator. A ring must be closed.
    void add(PointsView line);
    void add(const GeometryView & geometry);

    [[nodiscard]] bool empty() const { return segment_count == 0; }

    /// For rings: `LocationInterior`, `LocationBoundary` or `LocationExterior`.
    Int8 locateInArea(const Point & point);

    /// For lines: the point is on a line.
    bool isOnLine(const Point & point);

private:
    Vector<PointsView> lines;
    size_t segment_count = 0;
    size_t query_count = 0;
    bool is_indexed = false;

    Vector<Box> boxes;
    /// A box is of a few consecutive segments of a line: the line and the position of the first one.
    Vector<UInt32> box_line;
    Vector<UInt32> box_segment;
    PackedBoxTree tree;

    static constexpr size_t segments_per_box = 8;

    bool useIndex();

    template <typename OnSegment>
    void forSegmentsNear(const Box & box, OnSegment && on_segment);
};

/// The order of the boxes in a tree packed by the sort-tile-recursive algorithm with ten boxes in a node, as PostGIS
/// has it (`STRtree` of JTS): the boxes are sorted by their centres along `x` and cut into vertical slices, every slice
/// is sorted along `y` and cut into nodes; the nodes are packed the same way into the nodes of the next level.
/// Boxes that are near to each other are near in the order. `order` gets the numbers of the boxes: in the order
/// of the leaves as they are packed, or, with `as_searched`, in the order in which a search of the tree visits them
/// (it differs if the tree has more than one level, because the nodes of a level are sorted again).
void sortTileRecursiveOrder(std::span<const Box> boxes, Vector<UInt32> & order, bool as_searched = false);

/// The orientation of a ring as JTS decides it (`Orientation.isCCW`): by the direction at its highest point.
/// The ring is closed. False for less than three different points.
bool isCounterClockwise(PointsView ring);

/// What the labelling of the edges of an overlay has to know about the two geometries.
struct OverlayInput
{
    /// 0, 1 or 2; -1 if there is no second geometry.
    int dimension[2] = {-1, -1};
    /// No edge of the geometry is left after the noding.
    bool is_collapsed[2] = {false, false};
    /// The rings of an areal geometry.
    SegmentLocator * locator[2] = {nullptr, nullptr};

    [[nodiscard]] bool hasEdges(int index) const { return dimension[index] > 0; }
    [[nodiscard]] bool isArea(int index) const { return dimension[index] == 2; }
    [[nodiscard]] bool isLine(int index) const { return dimension[index] == 1; }
    [[nodiscard]] int areaIndex() const { return dimension[0] == 2 ? 0 : (dimension[1] == 2 ? 1 : -1); }
};

enum class WindingRuleCode : UInt8
{
    NonZero,
    Positive,
    Negative,
    EvenOdd,
};

class TopologyGraph
{
public:
    /// The reason of the last failure.
    const char * failure = nullptr;

    /// The edges: the edge `i` is `points[edgeBegin(i) .. edge_ends[i])`.
    Vector<Point> points;
    Vector<UInt32> edge_ends;
    Vector<EdgeLabel> labels;

    /// By half-edge: the next half-edge with the same origin, counterclockwise.
    Vector<UInt32> origin_next;
    /// By half-edge: the node at its origin. The nodes are numbered in the order of their coordinates.
    Vector<UInt32> node_of;
    /// By node: its half-edge with the least number.
    Vector<UInt32> node_edge;
    /// By node: its first half-edge in the order of the directions (`lessAngle`), from which `origin_next` goes around.
    Vector<UInt32> node_first;

    static constexpr UInt8 flag_result_area = 1;
    static constexpr UInt8 flag_result_line = 2;
    static constexpr UInt8 flag_visited = 4;
    Vector<UInt8> flags;

    [[nodiscard]] size_t edgeCount() const { return edge_ends.size(); }
    [[nodiscard]] size_t halfEdgeCount() const { return 2 * edge_ends.size(); }
    [[nodiscard]] size_t edgeBegin(size_t edge) const { return edge == 0 ? 0 : edge_ends[edge - 1]; }
    [[nodiscard]] PointsView edgePoints(size_t edge) const
    {
        return PointsView(points.data() + edgeBegin(edge), edge_ends[edge] - edgeBegin(edge));
    }

    [[nodiscard]] static UInt32 sym(UInt32 half_edge) { return half_edge ^ 1; }
    [[nodiscard]] static bool isForward(UInt32 half_edge) { return (half_edge & 1) == 0; }
    [[nodiscard]] const Point & origin(UInt32 half_edge) const
    {
        const size_t edge = half_edge >> 1;
        return isForward(half_edge) ? points[edgeBegin(edge)] : points[edge_ends[edge] - 1];
    }
    [[nodiscard]] const Point & directionPoint(UInt32 half_edge) const
    {
        const size_t edge = half_edge >> 1;
        return isForward(half_edge) ? points[edgeBegin(edge) + 1] : points[edge_ends[edge] - 2];
    }
    [[nodiscard]] const Point & destination(UInt32 half_edge) const { return origin(sym(half_edge)); }
    [[nodiscard]] const EdgeLabel & label(UInt32 half_edge) const { return labels[half_edge >> 1]; }

    /// The edges of an overlay from the noded lines whose tags are made by `EdgeSource`: lines that coincide become
    /// one edge (`EdgeMerger` of JTS), and the labels are initialized. `has_edges[i]` tells whether the geometry `i`
    /// has an edge.
    bool buildOverlayEdges(const SegmentStrings & noded, bool has_edges[2]);

    /// The edges for the winding numbers from noded closed curves whose tags are the groups of the curves.
    bool buildWindingEdges(const SegmentStrings & noded);

    /// The edges from noded lines without any labels; lines that coincide become one edge.
    bool buildPlainEdges(const SegmentStrings & noded);

    /// Every line is an edge as it is: the lines are not checked, and lines that coincide stay different edges
    /// (around a node they follow in the order of their numbers).
    void buildSeparateEdges(const SegmentStrings & lines);

    /// The labels of all edges for both geometries (`OverlayLabeller.computeLabelling` of JTS).
    bool labelOverlay(const OverlayInput & input);

    /// Marks the half-edges that have the area of the result on their right.
    void markResultArea(OperationCode operation);

    /// The faces of the graph and the winding number of every face for every group of curves; marks the half-edges
    /// that have on their right a face selected by the rule (for at least one group) and on their left one that is not.
    bool markResultAreaByWinding(WindingRuleCode rule);

    /// The polygons bounded by the marked half-edges, as a `MultiPolygon`: `result` is appended to.
    /// Returns false on bad topology.
    bool buildPolygons(Geometry & result);

    /// Set by `buildLines`: there are boundaries of areas that have collapsed into lines and would be lines
    /// of the result, but `allow_collapse` is not set.
    bool has_dropped_collapse_lines = false;

    /// The lines of the result of an overlay (`LineBuilder` of JTS): appended to `result`, a `MultiLineString`.
    /// The edges are joined into one line through the nodes where exactly two of them meet, as PostGIS does
    /// (it is `addResultLinesMerged` of JTS). `allow_collapse`: a boundary of an area that has collapsed into a line
    /// can be a line of the result (it is so unless the mode of OverlayNG is "strict").
    void buildLines(const OverlayInput & input, OperationCode operation, bool has_result_area, bool allow_collapse, Geometry & result);

    /// The points of the intersection of two geometries that touch in points only (`IntersectionPointBuilder`
    /// of JTS): appended to `result`, a `MultiPoint`.
    void buildIntersectionPoints(Geometry & result);

    /// Faces (for the winding numbers and the polygonization). A cycle is a closed walk of half-edges that keeps
    /// one face on the right; a face is bounded by one clockwise cycle (none for the unbounded face) and by
    /// the counterclockwise outer cycles of the connected parts of the graph that lie inside it.
    Vector<UInt32> cycle_of;
    /// By cycle: the face. The face 0 is the unbounded one.
    Vector<UInt32> face_of_cycle;
    Vector<UInt32> cycle_start;
    /// The cycles of the face `i` are `face_cycles[face_cycles_begin[i] .. face_cycles_begin[i + 1])`.
    Vector<UInt32> face_cycles_begin;
    Vector<UInt32> face_cycles;
    size_t face_count = 0;

    /// Fills the arrays above.
    bool computeFaces();

    /// The next half-edge of the cycle (the next one counterclockwise around the destination, from the reverse).
    [[nodiscard]] UInt32 cycleNext(UInt32 half_edge) const { return origin_next[sym(half_edge)]; }

    [[nodiscard]] size_t degree(UInt32 half_edge) const;

private:
    /// For the merging of the edges: a hash table of the edges by their first two points.
    Vector<UInt32> merge_table;
    Vector<Int32> depth_delta[2];
    Vector<Int8> source_dimension[2];
    Vector<UInt8> source_hole[2];

    /// For the winding numbers: the curves that pass along an edge, as (group, how many times more forward than backward).
    struct Passage
    {
        UInt32 edge;
        UInt32 group;
        Int32 count;
    };
    Vector<Passage> passages;
    Vector<Passage> sorted_passages;
    Vector<UInt32> passage_begin;
    size_t group_count = 0;
    Vector<Int32> winding;
    Vector<UInt8> face_selected;
    Vector<UInt8> face_visited;

    struct WalkFrame
    {
        UInt32 face;
        /// The position in `face_cycles` of the cycle that is being read, and the next half-edge of it to read.
        UInt32 cycle_position;
        UInt32 half_edge;
        /// The half-edge through which the walk came to the face.
        UInt32 entered;
    };
    Vector<WalkFrame> walk;

    struct OriginKey
    {
        Float64 x;
        Float64 y;
        UInt32 half_edge;
    };
    Vector<OriginKey> origin_keys;
    Vector<UInt32> sort_buffer;
    Vector<UInt32> star_buffer;

    /// For the faces.
    Vector<UInt32> component_of;
    Vector<UInt32> extreme_edge;
    Vector<UInt32> extreme_position;
    Vector<UInt32> cycle_parent;
    Vector<UInt32> face_number;
    Vector<Box> ray_boxes;
    Vector<UInt32> ray_box_edge;
    Vector<UInt32> ray_box_segment;
    PackedBoxTree ray_tree;

    /// For the building of the polygons.
    Vector<UInt32> next_result_max;
    Vector<UInt32> max_ring_of;
    Vector<UInt32> max_ring_starts;
    Vector<UInt32> next_result;
    Vector<UInt32> ring_of;
    Vector<Point> ring_points;
    Vector<UInt32> ring_ends;
    Vector<UInt8> ring_is_hole;
    Vector<UInt32> ring_shell;
    Vector<Box> ring_boxes;
    /// The holes of a shell as a list, in the order they were found.
    Vector<UInt32> hole_first;
    Vector<UInt32> hole_last;
    Vector<UInt32> hole_next;
    Vector<UInt32> shells;
    Vector<UInt32> free_holes;
    Vector<Box> shell_boxes;
    PackedBoxTree shell_tree;
    Vector<SegmentLocator> shell_locators;
    Vector<UInt32> shell_locator_of;
    Vector<UInt32> candidates;
    Vector<UInt32> stack;
    /// By node: the number of the edges of the result lines.
    Vector<UInt32> line_degree;

    template <typename OnNew, typename OnMerge>
    bool mergeEdges(const SegmentStrings & noded, OnNew && on_new, OnMerge && on_merge);

    void buildStars();
    [[nodiscard]] bool lessAngle(UInt32 a, UInt32 b) const;

    bool propagateAreaLocations(UInt32 node_half_edge, int index);
    void propagateLinearLocations(int index, bool is_input_line);
    [[nodiscard]] bool isResultLine(
        const EdgeLabel & label, OperationCode operation, bool has_result_area, bool allow_collapse, int area_index) const;
    void addMergedLine(UInt32 start, Geometry & result);

    bool linkResultAreaMaxRingAtNode(UInt32 node_half_edge);
    bool linkMinRingEdgesAtNode(UInt32 node_half_edge, UInt32 max_ring);
    bool buildMinimalRing(UInt32 start);
    void addHole(UInt32 shell, UInt32 hole);
    bool placeFreeHoles();

    [[nodiscard]] PointsView ringPoints(size_t ring) const
    {
        const size_t begin = ring == 0 ? 0 : ring_ends[ring - 1];
        return PointsView(ring_points.data() + begin, ring_ends[ring] - begin);
    }

    bool fail(const char * reason)
    {
        failure = reason;
        return false;
    }
};

}
