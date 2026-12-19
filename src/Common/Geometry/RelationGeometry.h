#pragma once

#include <Common/Geometry/Relation.h>
#include <Common/Geometry/RelationExact.h>
#include <Common/Geometry/RelationIndex.h>
#include <Common/Geometry/RelationPredicate.h>

#include <atomic>
#include <mutex>

/** One of the two geometries of a topological relation (`Relation.h`), with what the algorithm asks about it:
  * its dimension and bounding box, the location of a point relative to it, its boundary points, and its segments
  * in a normalized form with an index. It corresponds to `RelateGeometry`, `RelatePointLocator`, `LinearBoundary`
  * and `RelateSegmentString` of RelateNG (JTS).
  *
  * The points of the caller are read in place, and what is derived from them (the normalized segments, their index,
  * the sorted points) is built when an evaluation first needs it. A geometry that is used for one evaluation
  * is not worth an index of all its segments unless many points are located in it. A prepared geometry
  * (`PreparedRelation`) is used for many evaluations, so it builds the index as soon as it has been asked
  * for a few times: the first evaluations work as if the geometry were not prepared (preparing costs nothing
  * if the geometry is used once), the following ones find everything through the index.
  *
  * A prepared area that has located many points also builds a grid over its bounding box (`buildGrid`): a cell that
  * no segment passes through has one location for all its points, so a point in such a cell is located by reading
  * the cell. It is what a predicate of a column of points and a constant polygon does for most rows.
  */

namespace DB::Geo::Relation::Detail
{

/// A line or a ring in the normalized form: points `[begin, end)` of the array of points of the geometry,
/// without repeated points; a ring is closed (its last point repeats the first one), the exterior rings are clockwise
/// and the holes are counterclockwise. A line or a ring whose points all coincide is kept as two equal points.
struct SegmentString
{
    UInt32 begin = 0;
    UInt32 end = 0;
    /// The number of the line or of the polygon in the geometry, from 1.
    UInt32 element = 0;
    /// The number of the ring in its polygon: 0 for the exterior ring; -1 for a line.
    Int32 ring = -1;
    /// The first and the last points coincide.
    bool closed = false;
};

/// The two edges of a line or of a ring that leave a point where it meets the other geometry (a node):
/// the one towards the previous vertex and the one towards the next vertex. A line that ends in the node has only one.
struct NodeSection
{
    Direction in;
    Direction out;
    UInt32 element = 0;
    Int32 ring = -1;
    bool has_in = false;
    bool has_out = false;
    bool is_a = false;
    bool is_area = false;
};

class RelationGeometry
{
public:
    RelationGeometry() = default;
    RelationGeometry(const RelationGeometry &) = delete;
    RelationGeometry & operator=(const RelationGeometry &) = delete;

    /// Describes the geometry. The points of the view are read until the object is destroyed or initialized again
    /// (for another geometry: the memory is reused).
    /// With `prepared` the object is going to be used for many evaluations, possibly from several threads at once.
    void init(const GeometryView & view, BoundaryNodeRule rule_, bool prepared_);

    /// The dimension by the type of the geometry: 0, 1, 2.
    int dim = 0;
    /// The dimension of the points the geometry really has: -1 if it is empty, 0 for lines of zero length.
    int dim_real = -1;
    bool is_empty = true;
    bool prepared = false;
    /// The bounding box of the points; for polygons, of the points of the exterior rings.
    Extent extent;
    /// The points, the lines or the rings, as they were given.
    std::span<const Part> parts;

    [[nodiscard]] bool hasEdges() const { return !is_empty && dim >= 1; }

    /// A linear geometry has boundary points.
    [[nodiscard]] bool hasBoundary() const { return has_boundary; }

    /// The location of a point: `location_interior`, `location_boundary` or `location_exterior`.
    [[nodiscard]] int locate(const Point & point) const
    {
        if (is_empty || !extent.contains(point))
            return location_exterior;
        /// The most frequent question: a point and a prepared area that has its grid.
        if (grid_ready.load(std::memory_order_acquire))
        {
            const int cell = gridCell(point);
            if (cell != grid_mixed)
                return cell;
            return locateInMixedCell(point);
        }
        return locateWithoutGrid(point);
    }

    /// The point is an end of a line that is in the boundary by the boundary node rule. For linear geometries.
    [[nodiscard]] bool isBoundaryPoint(const Point & point) const;

    /// The location of a point that is known to be on a segment of the geometry.
    [[nodiscard]] int locateNode(const Point & point) const
    {
        if (dim == 2)
            return location_boundary;
        return isBoundaryPoint(point) ? location_boundary : location_interior;
    }

    /// The location of the point where the segment `s` of this geometry crosses the segment `t` of the other one
    /// in the interiors of both. It is the boundary only if an end of a line of this geometry is exactly there.
    [[nodiscard]] int locateCrossing(const Point & s0, const Point & s1, const Point & t0, const Point & t1) const;

    /// The distinct points of a geometry of dimension 0 (the points; one point of every line of zero length), sorted.
    [[nodiscard]] const Vector<Point> & uniquePoints() const;

    /// The normalized lines or rings.
    void ensureStrings() const;
    [[nodiscard]] const Point * points() const { return normalized_points.data(); }
    [[nodiscard]] const Vector<SegmentString> & getStrings() const { return strings; }

    /// The index of the segments for the search of intersections inside `interaction`: the index of all segments
    /// if the geometry has it (or is prepared and it is time to build it), otherwise an index of the segments
    /// that reach into `interaction`, built in `storage`.
    [[nodiscard]] const SegmentTree & edgeTree(const Box & interaction, SegmentTree & storage) const;

    [[nodiscard]] const SegmentString & stringOf(UInt32 segment) const;

    /// Every vertex belongs to one segment of its line or ring: to the one that starts in it (and the last point
    /// of a line that is not closed, to the last segment). A point inside a segment belongs to it.
    /// So an intersection in a vertex is taken once, though two segments meet there.
    [[nodiscard]] bool isContainingSegment(UInt32 segment, const Point & node) const;

    /// The edges that leave the node `node`, which lies on the segment (in a vertex or inside).
    [[nodiscard]] NodeSection sectionAt(UInt32 segment, const Point & node, bool is_a) const;

    /// The edges that leave a point inside the segment whose coordinates are not known.
    [[nodiscard]] NodeSection sectionThrough(UInt32 segment, bool is_a) const;

    [[nodiscard]] size_t allocatedBytes() const;

    /// The number of rows and of columns of the grid of a prepared area, 0 while it has none (see `buildGrid`).
    [[nodiscard]] size_t gridSize() const { return grid_ready.load(std::memory_order_acquire) ? grid_size : 0; }

private:
    BoundaryNodeRule rule = BoundaryNodeRule::Mod2;
    GeometryType type = GeometryType::Point;
    size_t point_count = 0;
    bool has_boundary = false;

    /// The ends of the lines, sorted, and the number of the lines that end in each of them.
    Vector<Point> endpoints;
    Vector<UInt32> endpoint_degrees;

    /// What is built when it is first needed. A prepared geometry is used from several threads, so it is built
    /// under the mutex, and a flag tells that it is ready.
    mutable std::mutex build_mutex;

    mutable Vector<Point> unique_points;
    mutable std::atomic<bool> unique_points_ready{false};
    mutable Vector<Point> sort_buffer;

    mutable Vector<Point> normalized_points;
    mutable Vector<SegmentString> strings;
    mutable std::atomic<bool> strings_ready{false};

    /// The index of all segments.
    mutable SegmentTree tree;
    mutable std::atomic<bool> tree_ready{false};

    /// How much work the index of all segments would have saved so far, in scans of all segments: a point located
    /// by a scan counts as one, a search of intersections that had to select the segments of the interaction area
    /// as two. The index is built when it would have paid for itself, see `isIndexWorthwhile`.
    mutable std::atomic<UInt32> index_requests{0};

    template <typename Build>
    void buildOnce(std::atomic<bool> & ready, Build && build) const;

    [[nodiscard]] bool inBoundary(UInt32 degree) const;
    void buildEndpoints();
    void buildUniquePoints() const;
    void buildStrings() const;
    [[nodiscard]] const SegmentTree & fullTree() const;
    [[nodiscard]] bool isIndexWorthwhile(UInt32 weight) const;
    [[nodiscard]] bool useTree() const;

    [[nodiscard]] int locateWithoutGrid(const Point & point) const;
    [[nodiscard]] int locateInAreaByScan(const Point & point) const;
    [[nodiscard]] int locateInPolygonByScan(size_t begin, size_t end, const Point & point) const;
    [[nodiscard]] int locateInAreaByTree(const Point & point) const;

    /// The grid of a prepared area. The cells are the squares of `grid_size` rows and columns over the extent;
    /// the value of a cell is the location of all its points (`location_interior` or `location_exterior`) if no segment
    /// of the area has a point in the cell, and `grid_mixed` otherwise. Two bits for a cell.
    static constexpr int grid_mixed = location_boundary;
    static constexpr UInt8 grid_unknown = 3;
    /// The grid is built when so many points have been located without it: building it takes about as long.
    static constexpr UInt32 locations_worth_the_grid = 4096;

    mutable Vector<UInt8> grid_cells;
    mutable size_t grid_size = 0;
    mutable Float64 grid_scale_x = 0;
    mutable Float64 grid_scale_y = 0;
    mutable std::atomic<bool> grid_ready{false};
    /// The grid was tried: it is ready, or the area cannot have one (see `buildGrid`).
    mutable std::atomic<bool> grid_decided{false};
    mutable std::atomic<UInt32> grid_requests{0};

    /// The polygons of the area whose exterior rings are not empty: the range of their parts, the number of their
    /// points, and the bounding boxes of their exterior rings (two corners for a polygon, with an index of the boxes
    /// if the polygons are many). A point in a mixed cell asks only the polygons whose boxes have it.
    struct AreaPolygon
    {
        size_t part_begin = 0;
        size_t part_end = 0;
        size_t point_count = 0;
    };
    mutable Vector<AreaPolygon> grid_polygons;
    mutable Vector<Point> grid_polygon_corners;
    mutable SegmentTree grid_polygon_tree;

    [[nodiscard]] size_t gridColumn(Float64 x) const
    {
        return std::min(grid_size - 1, static_cast<size_t>((x - extent.box.min_corner.x) * grid_scale_x));
    }

    [[nodiscard]] size_t gridRow(Float64 y) const
    {
        return std::min(grid_size - 1, static_cast<size_t>((y - extent.box.min_corner.y) * grid_scale_y));
    }

    /// The value of the cell of a point that is inside the extent.
    [[nodiscard]] int gridCell(const Point & point) const
    {
        const size_t index = gridRow(point.y) * grid_size + gridColumn(point.x);
        return (grid_cells[index >> 2] >> ((index & 3) * 2)) & 3;
    }

    [[nodiscard]] bool useGrid() const;
    void buildGrid() const;
    void markSegment(
        Vector<UInt8> & cells, const Point & from, const Point & to, Float64 margin, Float64 margin_of_halves, size_t depth) const;
    [[nodiscard]] int locateInMixedCell(const Point & point) const;
    [[nodiscard]] bool isOnLinesByScan(const Point & point) const;
    [[nodiscard]] bool isOnLinesByTree(const Point & point) const;
    [[nodiscard]] bool isOneOfPoints(const Point & point) const;
};

}
