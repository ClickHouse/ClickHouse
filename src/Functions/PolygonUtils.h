#pragma once

#include <base/demangle.h>
#include <base/types.h>
#include <Common/Exception.h>
#include <Core/Defines.h>
#include <base/TypeLists.h>
#include <Columns/IColumn.h>
#include <Columns/ColumnVector.h>
#include <Common/typeid_cast.h>
#include <Common/NaNUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/range.h>

#include <Common/Geometry/BoxIndex.h>
#include <Common/Geometry/Envelope.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/Types.h>

#include <array>
#include <bit>
#include <vector>
#include <iterator>
#include <cmath>
#include <limits>
#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

/// Point-in-polygon tests overflow Float64 for larger coordinates and return wrong results.
inline constexpr Float64 max_abs_polygon_coordinate = 1e150;

[[noreturn]] inline void throwPolygonCoordinateIsTooLarge()
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Polygon is not valid: a coordinate exceeds {} in absolute value", max_abs_polygon_coordinate);
}

/// Exact sign of the orientation for the rare inputs the fast path cannot decide, 0 for non-finite coordinates.
[[gnu::cold]] NO_INLINE inline int orientationSignExact(Float64 ax, Float64 ay, Float64 bx, Float64 by, Float64 cx, Float64 cy)
{
    if (!(isFinite(ax) && isFinite(ay) && isFinite(bx) && isFinite(by) && isFinite(cx) && isFinite(cy)))
        return 0;

    /// The orientation is ax * by - ay * bx + bx * cy - by * cx + cx * ay - cy * ax. Each product of two Float64 values
    /// is an integer below 2^106 times a power of two, so the products are added exactly, from the largest power down.
    struct Term
    {
        __int128 value;
        int exponent;
    };
    std::array<Term, 6> terms{};
    size_t num_terms = 0;
    auto add_product = [&](Float64 u, Float64 v, int sign)
    {
        if (u == 0 || v == 0)
            return;
        int u_exponent = 0;
        int v_exponent = 0;
        auto u_mantissa = static_cast<Int64>(std::frexp(u, &u_exponent) * 0x1p53);
        auto v_mantissa = static_cast<Int64>(std::frexp(v, &v_exponent) * 0x1p53);
        terms[num_terms] = {static_cast<__int128>(u_mantissa) * v_mantissa * sign, u_exponent + v_exponent};
        ++num_terms;
    };
    add_product(ax, by, 1);
    add_product(ay, bx, -1);
    add_product(bx, cy, 1);
    add_product(by, cx, -1);
    add_product(cx, ay, 1);
    add_product(cy, ax, -1);
    std::sort(terms.begin(), terms.begin() + num_terms, [](const Term & l, const Term & r) { return l.exponent > r.exponent; });

    __int128 sum = 0;
    int sum_exponent = 0;
    for (size_t i = 0; i < num_terms; ++i)
    {
        if (sum != 0)
        {
            /// In units of 2^terms[i].exponent, the terms from i on add up to less than 2^109 and cannot change the sign of a larger sum.
            int shift = sum_exponent - terms[i].exponent;
            if (shift >= 110 || (sum < 0 ? -sum : sum) >> (109 - shift) != 0)
                break;
            sum *= static_cast<__int128>(1) << shift;
        }
        sum += terms[i].value;
        sum_exponent = terms[i].exponent;
    }
    return (sum > 0) - (sum < 0);
}

/// Exact sign of the area of a closed ring for the rare inputs the fast path cannot decide. Each product is split into two
/// Float64 values with `fma` and added to a nonoverlapping expansion (Shewchuk's Grow-Expansion), whose largest component
/// has the sign of the sum.
[[gnu::cold]] NO_INLINE inline int ringAreaSignExact(const Geo::Ring & ring)
{
    VectorWithMemoryTracking<Float64> expansion;
    VectorWithMemoryTracking<Float64> grown;
    auto add = [&](Float64 value)
    {
        grown.clear();
        Float64 sum = value;
        for (Float64 component : expansion)
        {
            Float64 new_sum = sum + component;
            Float64 component_virtual = new_sum - sum;
            Float64 sum_virtual = new_sum - component_virtual;
            Float64 error = (sum - sum_virtual) + (component - component_virtual);
            sum = new_sum;
            if (error != 0)
                grown.push_back(error);
        }
        if (sum != 0 || grown.empty())
            grown.push_back(sum);
        expansion.swap(grown);
    };
    for (size_t i = 0; i + 1 < ring.size(); ++i)
    {
        Float64 left = ring[i].x * ring[i + 1].y;
        add(left);
        add(std::fma(ring[i].x, ring[i + 1].y, -left));
        Float64 right = ring[i + 1].x * ring[i].y;
        add(-right);
        add(-std::fma(ring[i + 1].x, ring[i].y, -right));
    }
    Float64 largest = expansion.empty() ? 0 : expansion.back();
    return (largest > 0) - (largest < 0);
}

/// Sign of the area of a closed ring: positive if it is counterclockwise. Exact unless products of coordinates overflow or underflow.
inline int ringAreaSign(const Geo::Ring & ring)
{
    Float64 area = 0;
    Float64 magnitude = 0;
    for (size_t i = 0; i + 1 < ring.size(); ++i)
    {
        Float64 left = ring[i].x * ring[i + 1].y;
        Float64 right = ring[i + 1].x * ring[i].y;
        area += left - right;
        magnitude += std::abs(left) + std::abs(right);
    }
    /// Twice the error bound of the recursive sum.
    constexpr Float64 epsilon = std::numeric_limits<Float64>::epsilon();
    if (std::abs(area) > 2 * static_cast<Float64>(ring.size() + 2) * epsilon * magnitude)
        return area > 0 ? 1 : -1;
    return ringAreaSignExact(ring);
}

/// Sign of the orientation of (cx, cy) relative to the line (ax, ay) -> (bx, by): positive on the left, 0 on the line.
/// Exact unless products of coordinate differences overflow.
inline int orientationSign(Float64 ax, Float64 ay, Float64 bx, Float64 by, Float64 cx, Float64 cy)
{
    Float64 left = (ax - cx) * (by - cy);
    Float64 right = (ay - cy) * (bx - cx);
    Float64 det = left - right;
    /// Shewchuk's error bound of the rounded determinant plus the error of products that underflow: above it, its sign is exact.
    constexpr Float64 epsilon = std::numeric_limits<Float64>::epsilon();
    if (std::abs(det) >= (1.5 + 4 * epsilon) * epsilon * (std::abs(left) + std::abs(right)) + 2 * std::numeric_limits<Float64>::min())
        return det > 0 ? 1 : (det < 0 ? -1 : 0);
    return orientationSignExact(ax, ay, bx, by, cx, cy);
}

/// Whether (x, y) is strictly left of the edge a - b directed upwards. Exactly one endpoint of the edge must be above y.
inline bool isLeftOfUpwardEdge(Float64 ax, Float64 ay, Float64 bx, Float64 by, Float64 x, Float64 y)
{
    /// The edge crosses the row y between the x coordinates of its endpoints; a NaN x is left of no edge.
    if (x < ax && x < bx)
        return true;
    if (!(x < ax || x < bx))
        return false;
    int point_side = orientationSign(ax, ay, bx, by, x, y);
    return by > ay ? point_side > 0 : point_side < 0;
}

template <typename Polygon>
UInt64 getPolygonAllocatedBytes(const Polygon & polygon)
{
    UInt64 size = 0;

    auto size_of_ring = [](const Geo::Ring & ring) { return sizeof(ring) + ring.capacity() * sizeof(Geo::Point); };

    size += size_of_ring(polygon.outer);

    const auto & inners = polygon.inners;
    size += sizeof(inners) + inners.capacity() * sizeof(Geo::Ring);
    for (auto & inner : inners)
        size += size_of_ring(inner);

    return size;
}

template <typename MultiPolygon>
UInt64 getMultiPolygonAllocatedBytes(const MultiPolygon & multi_polygon)
{
    using ValueType = typename MultiPolygon::value_type;
    UInt64 size = multi_polygon.capacity() * sizeof(ValueType);

    for (const auto & polygon : multi_polygon)
        size += getPolygonAllocatedBytes(polygon);

    return size;
}


/// Optimized algorithm with an index of the bounding boxes of polygons.
template <typename PointInPolygonImpl>
class PointInMultiPolygonRTree
{
public:
    using Point = typename PointInPolygonImpl::Point;
    using Polygon = typename PointInPolygonImpl::Polygon;
    using Box = typename PointInPolygonImpl::Box;
    using MultiPolygon = Geo::MultiPolygon;
    using CoordinateType = decltype(std::declval<Point>().x);

    explicit PointInMultiPolygonRTree(const MultiPolygon & multi_polygon, UInt16 grid_size_ = 8)
    {
        build(multi_polygon, grid_size_);
    }

    /// O(log N + K) where K = polygons whose bounding box has the point strictly inside.
    [[nodiscard]] bool contains(CoordinateType x, CoordinateType y) const
    {
        if (has_empty_bound || !isFinite(x) || !isFinite(y))
            return false;

        return index.anyOfBoxesContaining(x, y, [&](size_t box) { return polygon_impls[box_polygons[box]].contains(x, y); });
    }

    [[nodiscard]] bool hasEmptyBound() const { return has_empty_bound; }

    [[nodiscard]] UInt64 getAllocatedBytes() const
    {
        UInt64 size = sizeof(*this) + polygon_impls.capacity() * sizeof(PointInPolygonImpl)
            + index.allocatedBytes() + box_polygons.capacity() * sizeof(size_t);

        for (const auto & impl : polygon_impls)
            size += impl.getAllocatedBytes();

        return size;
    }

private:
    VectorWithMemoryTracking<PointInPolygonImpl> polygon_impls;

    /// The bounding boxes of the polygons that have a non-empty one, and the polygon of every box.
    Geo::BoxIndex index;
    VectorWithMemoryTracking<size_t> box_polygons;

    /// Only becomes true if all polygons have empty bounding box.
    bool has_empty_bound = false;

    /// The input multipolygon is consumed only to build the per-polygon impls and the index; it is
    /// intentionally not retained (contains() needs only the impls and the index), which avoids keeping
    /// a second full copy of every vertex alongside the per-polygon copies in polygon_impls.
    void build(const MultiPolygon & multi_polygon, UInt16 grid_size)
    {
        polygon_impls.reserve(multi_polygon.size());

        VectorWithMemoryTracking<Box> boxes;
        boxes.reserve(multi_polygon.size());
        box_polygons.reserve(multi_polygon.size());

        std::size_t idx = 0;
        for (const auto & poly : multi_polygon)
        {
            polygon_impls.emplace_back(poly, grid_size);

            if (!polygon_impls.back().hasEmptyBound())
            {
                boxes.push_back(Geo::envelope(poly));
                box_polygons.push_back(idx);
            }

            ++idx;
        }

        /// All polygons have empty bounding boxes; skip building the index
        /// and mark the multipolygon as having an empty bound.
        if (boxes.empty())
        {
            has_empty_bound = true;
            return;
        }

        index = Geo::BoxIndex(std::span<const Box>(boxes.data(), boxes.size()));
    }
};

/// Optimized algorithm with bounding box and grid.
template <typename TCoordinateType>
class PointInPolygonWithGrid
{
public:
    using CoordinateType = TCoordinateType;
    using Point = Geo::Point;
    /// Counter-Clockwise ordering.
    using Polygon = Geo::Polygon;
    using MultiPolygon = Geo::MultiPolygon;
    using Box = Geo::Box;
    using Ring = Geo::Ring;

    explicit PointInPolygonWithGrid(const Polygon & polygon_, UInt16 grid_size_ = 8)
        : grid_size(std::max<UInt16>(1, grid_size_)), polygon(polygon_)
    {
        buildGrid();
    }

    /// True if bound box is empty.
    [[nodiscard]] bool hasEmptyBound() const { return has_empty_bound; }

    [[nodiscard]] UInt64 getAllocatedBytes() const;

    bool contains(CoordinateType x, CoordinateType y) const;

private:
    enum class CellType : uint8_t
    {
        inner,                                  /// The cell is completely inside polygon.
        outer,                                  /// The cell is completely outside of polygon.
        singleLine,                             /// The cell is split to inner/outer part by a single line.
        pairOfLinesSingleConvexPolygon,         /// The cell is split to inner/outer part by a polyline of two sections and inner part is convex.
        pairOfLinesSingleNonConvexPolygons,     /// The cell is split to inner/outer part by a polyline of two sections and inner part is non convex.
        pairOfLinesDifferentPolygons,           /// The cell is spliited by two lines to three different parts.
        complexPolygon                          /// Generic case.
    };

    struct HalfPlane
    {
        /// Closed left half-plane of the line from -> to.
        CoordinateType from_x;
        CoordinateType from_y;
        CoordinateType to_x;
        CoordinateType to_y;

        HalfPlane() = default;

        HalfPlane(const Point & from, const Point & to)
        {
            from_x = from.x;
            from_y = from.y;
            to_x = to.x;
            to_y = to.y;
        }

        [[nodiscard]] bool contains(CoordinateType x, CoordinateType y) const { return orientationSign(from_x, from_y, to_x, to_y, x, y) >= 0; }
    };

    struct Cell
    {
        static const int max_stored_half_planes = 2;

        HalfPlane half_planes[max_stored_half_planes];
        size_t index_of_inner_polygon{};
        CellType type;
    };

    /// Edge ring[edge] -> ring[edge + 1] of the polygon that enters a cell.
    struct Crossing
    {
        const Ring * ring = nullptr;
        size_t edge = 0;
    };

    /// A ring clipped to a box. Its cuts are rounded, so a point is compared with the polygon edge of an edge with a cut end,
    /// and a cut on a side x = const gets the least y not below its polygon edge there: it is above a row exactly when the
    /// edge is. The x of a cut on a side y = const is not used.
    struct ClippedRing
    {
        static constexpr size_t on_side = std::numeric_limits<size_t>::max();
        /// A whole polygon edge between two points that are not cut.
        static constexpr size_t whole = on_side - 1;

        /// The polygon ring: 0 for the outer one, i + 1 for the hole i.
        size_t ring = 0;
        /// The last point is not repeated.
        Ring points;
        /// The polygon edge ring[edge] -> ring[edge + 1] of the edge from each point to the next one, `whole` or `on_side`.
        VectorWithMemoryTracking<size_t> edges;
    };

    struct ClippedPolygon
    {
        ClippedRing outer;
        VectorWithMemoryTracking<ClippedRing> inners;
    };

    const UInt16 grid_size;

    Polygon polygon;
    VectorWithMemoryTracking<Cell> cells;
    VectorWithMemoryTracking<ClippedPolygon> polygons;

    CoordinateType cell_width;
    CoordinateType cell_height;

    CoordinateType x_shift;
    CoordinateType y_shift;
    CoordinateType x_scale;
    CoordinateType y_scale;

    /// Cell (row, col) is [x_bounds[col], x_bounds[col + 1]] x [y_bounds[row], y_bounds[row + 1]].
    VectorWithMemoryTracking<CoordinateType> x_bounds;
    VectorWithMemoryTracking<CoordinateType> y_bounds;

    Box bounding_box;

    bool has_empty_bound = false;

    void buildGrid();

    /// Calculate bounding box, shift/scale and bounds of cells.
    void calcGridAttributes(Box & box);

    template <typename T>
    [[nodiscard]] T getCellIndex(T row, T col) const { return row * grid_size + col; }

    ALWAYS_INLINE bool cellContains(const Cell & cell, CoordinateType x, CoordinateType y) const;

    /// `contains` for a point outside the bounds of the cell (row, col). Out of line, so that `contains` has no loops.
    NO_INLINE bool containsNearCell(CoordinateType x, CoordinateType y, size_t row, size_t col) const;

    /// Complex case. Will check intersection directly.
    inline void addComplexPolygonCell(size_t index, const Box & box);

    /// No polygon edge enters the cell: the cell is inside or outside as its centre.
    inline void addCell(size_t index, const Box & empty_box);

    /// True if the segment has a point strictly inside the box. Without `exact_sides`, true if their bounding boxes overlap.
    static bool crossesBox(const Point & from, const Point & to, const Box & box, bool exact_sides);

    /// Exact sign of the orientation of (a, b, c): positive if c is on the left of a -> b.
    static int side(const Point & a, const Point & b, const Point & c);

    /// Crossing number test, as for non-constant polygons: inside the outer ring and not inside any hole.
    static bool isInside(const Polygon & polygon, CoordinateType x, CoordinateType y);
    bool isInside(const ClippedPolygon & clipped, CoordinateType x, CoordinateType y) const;

    /// Sutherland-Hodgman clip of a closed ring by a box (empty if less than 3 vertices remain). The winding number
    /// of every point inside the box is unchanged.
    static ClippedRing clipRing(const Ring & ring, size_t ring_index, const Box & box);

    /// The least value not below the height of the edge from -> to at x.
    static CoordinateType heightOfEdge(const Point & from, const Point & to, CoordinateType x);
};


template <typename CoordinateType>
UInt64 PointInPolygonWithGrid<CoordinateType>::getAllocatedBytes() const
{
    UInt64 size = sizeof(*this);

    size += cells.capacity() * sizeof(Cell);
    size += polygons.capacity() * sizeof(ClippedPolygon);
    size += (x_bounds.capacity() + y_bounds.capacity()) * sizeof(CoordinateType);
    size += getPolygonAllocatedBytes(polygon);

    for (const auto & elem : polygons)
    {
        auto size_of_ring = [](const ClippedRing & ring)
        {
            return ring.points.capacity() * sizeof(Point) + ring.edges.capacity() * sizeof(size_t);
        };
        size += size_of_ring(elem.outer) + elem.inners.capacity() * sizeof(ClippedRing);
        for (const auto & inner : elem.inners)
            size += size_of_ring(inner);
    }

    return size;
}

template <typename CoordinateType>
void PointInPolygonWithGrid<CoordinateType>::calcGridAttributes(
        PointInPolygonWithGrid<CoordinateType>::Box & box)
{
    auto is_too_large = [](const Point & point)
    {
        return std::abs(point.x) > max_abs_polygon_coordinate || std::abs(point.y) > max_abs_polygon_coordinate;
    };
    if (std::ranges::any_of(polygon.outer, is_too_large)
        || std::ranges::any_of(polygon.inners, [&](const auto & ring) { return std::ranges::any_of(ring, is_too_large); }))
        throwPolygonCoordinateIsTooLarge();

    box = Geo::envelope(polygon);

    const Point & min_corner = box.min_corner;
    const Point & max_corner = box.max_corner;

    cell_width = (max_corner.x - min_corner.x) / grid_size;
    cell_height = (max_corner.y - min_corner.y) / grid_size;

    /// Negative spans come from the inverse box that `Geo::envelope` gives for an empty
    /// geometry. NaN is not <= 0, so it reaches the finiteness check below.
    if (cell_width <= 0 || cell_height <= 0)
    {
        has_empty_bound = true;
        return;
    }

    /// 1 / +-inf is +-0.0, which is finite: the scales below would pass their own check.
    if (!isFinite(cell_width) || !isFinite(cell_height))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Polygon is not valid: bounding box is unbounded");

    x_scale = 1 / cell_width;
    y_scale = 1 / cell_height;
    x_shift = -min_corner.x;
    y_shift = -min_corner.y;

    if (!(isFinite(x_scale)
        && isFinite(y_scale)
        && isFinite(x_shift)
        && isFinite(y_shift)
        && isFinite(grid_size)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Polygon is not valid: bounding box is unbounded");

    /// The last bound is the box side: min + grid_size * cell_width can round to either side of it.
    x_bounds.resize(grid_size + 1);
    y_bounds.resize(grid_size + 1);
    for (size_t i = 0; i < grid_size; ++i)
    {
        x_bounds[i] = min_corner.x + static_cast<CoordinateType>(i) * cell_width;
        y_bounds[i] = min_corner.y + static_cast<CoordinateType>(i) * cell_height;
    }
    x_bounds[grid_size] = max_corner.x;
    y_bounds[grid_size] = max_corner.y;
    bounding_box = box;
}

template <typename CoordinateType>
void PointInPolygonWithGrid<CoordinateType>::buildGrid()
{
    /// The edges of a ring are ring[i] -> ring[i + 1], but `Geo::correct` leaves a ring open if its last point is near the first.
    auto close_ring = [](Ring & ring)
    {
        if (!ring.empty() && !(ring.back() == ring.front()))
        {
            Point first = ring.front();
            ring.push_back(first);
        }
    };
    close_ring(polygon.outer);
    for (auto & inner : polygon.inners)
        close_ring(inner);

    Box box;
    calcGridAttributes(box);

    if (has_empty_bound)
        return;

    cells.assign(size_t(grid_size) * grid_size, {});

    /// side() is exact unless products of coordinate differences overflow or underflow.
    bool exact_sides = true;
    auto check_ring = [&](const Ring & ring)
    {
        for (const Point & point : ring)
            for (CoordinateType coordinate : {point.x, point.y})
                if (coordinate != 0 && !(std::abs(coordinate) >= 0x1p-300 && std::abs(coordinate) <= 0x1p300))
                    exact_sides = false;
    };
    check_ring(polygon.outer);
    for (const auto & inner : polygon.inners)
        check_ring(inner);

    /// Cells with lines take the interior on the left of every edge, but `Geo::correct` orients a ring by a rounded area
    /// (without the closing edge of a ring it leaves open).
    if (exact_sides)
    {
        auto orient_ring = [](Ring & ring, bool counterclockwise)
        {
            int sign = ringAreaSign(ring);
            if (sign != 0 && (sign > 0) != counterclockwise)
                std::reverse(ring.begin(), ring.end());
        };
        orient_ring(polygon.outer, true);
        for (auto & inner : polygon.inners)
            orient_ring(inner, false);
    }

    for (size_t row = 0; row < grid_size; ++row)
    {
        for (size_t col = 0; col < grid_size; ++col)
        {
            Box cell_box(Point(x_bounds[col], y_bounds[row]), Point(x_bounds[col + 1], y_bounds[row + 1]));

            size_t cell_index = getCellIndex(row, col);
            auto & cell = cells[cell_index];

            Crossing crossings[3];
            size_t num_crossings = 0;
            auto add_crossings = [&](const Ring & ring)
            {
                for (size_t i = 0; i + 1 < ring.size() && num_crossings < std::size(crossings); ++i)
                {
                    if (crossesBox(ring[i], ring[i + 1], cell_box, exact_sides))
                    {
                        crossings[num_crossings] = {&ring, i};
                        ++num_crossings;
                    }
                }
            };
            add_crossings(polygon.outer);
            for (const auto & inner : polygon.inners)
                add_crossings(inner);

            /// Rings are corrected, so the interior is on the left of every edge.
            auto half_plane = [](const Crossing & crossing)
            {
                return HalfPlane((*crossing.ring)[crossing.edge], (*crossing.ring)[crossing.edge + 1]);
            };

            if (num_crossings == 0)
            {
                addCell(cell_index, cell_box);
            }
            else if (num_crossings == 1 && exact_sides)
            {
                cell.type = CellType::singleLine;
                cell.half_planes[0] = half_plane(crossings[0]);
            }
            else if (num_crossings == 2 && exact_sides)
            {
                const Crossing & first = crossings[0];
                const Crossing & second = crossings[1];
                cell.half_planes[0] = half_plane(first);
                cell.half_planes[1] = half_plane(second);
                const Point & first_from = (*first.ring)[first.edge];
                const Point & first_to = (*first.ring)[first.edge + 1];
                const Point & second_from = (*second.ring)[second.edge];
                const Point & second_to = (*second.ring)[second.edge + 1];

                size_t edges_in_ring = first.ring->size() - 1;
                bool first_then_second = first.ring == second.ring && (first.edge + 1) % edges_in_ring == second.edge;
                bool second_then_first = first.ring == second.ring && (second.edge + 1) % edges_in_ring == first.edge;

                if (first_then_second || second_then_first)
                {
                    const Crossing & in = first_then_second ? first : second;
                    const Crossing & out = first_then_second ? second : first;
                    const Ring & ring = *in.ring;
                    bool left_turn = side(ring[in.edge], ring[out.edge], ring[out.edge + 1]) >= 0;
                    cell.type = left_turn ? CellType::pairOfLinesSingleConvexPolygon : CellType::pairOfLinesSingleNonConvexPolygons;
                }
                else
                {
                    /// The strip between the edges is inner if it is on the left of them. Unless the edges intersect, one
                    /// of them is strictly on one side of the line of the other.
                    int second_side = side(first_from, first_to, second_from) + side(first_from, first_to, second_to);
                    int first_side = side(second_from, second_to, first_from) + side(second_from, second_to, first_to);
                    if (std::abs(second_side) == 2 || std::abs(first_side) == 2)
                    {
                        bool strip_is_inner = std::abs(second_side) == 2 ? second_side > 0 : first_side > 0;
                        cell.type = strip_is_inner ? CellType::pairOfLinesSingleConvexPolygon : CellType::pairOfLinesDifferentPolygons;
                    }
                    else
                        addComplexPolygonCell(cell_index, cell_box);
                }
            }
            else
            {
                addComplexPolygonCell(cell_index, cell_box);
            }
        }
    }
}

template <typename CoordinateType>
bool PointInPolygonWithGrid<CoordinateType>::contains(CoordinateType x, CoordinateType y) const
{
    if (has_empty_bound)
        return false;

    /// Also false for NaN and infinities.
    if (!(x >= bounding_box.min_corner.x && x <= bounding_box.max_corner.x
        && y >= bounding_box.min_corner.y && y <= bounding_box.max_corner.y))
        return false;

    /// It is in [0, grid_size] here; converting through int is one instruction, unlike a conversion to size_t.
    const size_t last = grid_size - 1;
    size_t row = std::min<size_t>(static_cast<size_t>(static_cast<int>((y + y_shift) * y_scale)), last);
    size_t col = std::min<size_t>(static_cast<size_t>(static_cast<int>((x + x_shift) * x_scale)), last);

    /// Raw pointers: the hardened operator[] would add a bounds check to every access on this hot path.
    const CoordinateType * xb = x_bounds.data();
    const CoordinateType * yb = y_bounds.data();

    /// The scaled coordinate can round across a cell boundary, and the half-open bounds miss the top and right sides of the box.
    if (unlikely(!((y >= yb[row]) & (y < yb[row + 1]) & (x >= xb[col]) & (x < xb[col + 1]))))
        return containsNearCell(x, y, row, col);

    return cellContains(cells[getCellIndex(row, col)], x, y);
}

template <typename CoordinateType>
bool PointInPolygonWithGrid<CoordinateType>::containsNearCell(CoordinateType x, CoordinateType y, size_t row, size_t col) const
{
    const size_t last = grid_size - 1;
    while (y < y_bounds[row])
        --row;
    while (y >= y_bounds[row + 1] && row < last)
        ++row;
    while (x < x_bounds[col])
        --col;
    while (x >= x_bounds[col + 1] && col < last)
        ++col;

    return cellContains(cells[getCellIndex(row, col)], x, y);
}

template <typename CoordinateType>
bool PointInPolygonWithGrid<CoordinateType>::cellContains(const Cell & cell, CoordinateType x, CoordinateType y) const
{
    switch (cell.type)
    {
        case CellType::inner:
            return true;
        case CellType::outer:
            return false;
        case CellType::singleLine:
            return cell.half_planes[0].contains(x, y);
        case CellType::pairOfLinesSingleConvexPolygon:
            return cell.half_planes[0].contains(x, y) && cell.half_planes[1].contains(x, y);
        case CellType::pairOfLinesDifferentPolygons: [[fallthrough]];
        case CellType::pairOfLinesSingleNonConvexPolygons:
            return cell.half_planes[0].contains(x, y) || cell.half_planes[1].contains(x, y);
        case CellType::complexPolygon:
            return isInside(polygons[cell.index_of_inner_polygon], x, y);
    }
}


template <typename CoordinateType>
bool PointInPolygonWithGrid<CoordinateType>::crossesBox(
        const Point & from, const Point & to, const Box & box, bool exact_sides)
{
    const Point & low = box.min_corner;
    const Point & high = box.max_corner;

    if (std::max(from.x, to.x) <= low.x || std::min(from.x, to.x) >= high.x
        || std::max(from.y, to.y) <= low.y || std::min(from.y, to.y) >= high.y)
        return false;

    /// A zero-length segment is strictly inside here.
    if (!exact_sides || (from.x == to.x && from.y == to.y))
        return true;

    /// Otherwise the segment enters the open box if and only if its line strictly separates two corners.
    bool left = false;
    bool right = false;
    for (const Point & corner : {low, Point(high.x, low.y), high, Point(low.x, high.y)})
    {
        int corner_side = side(from, to, corner);
        left |= corner_side > 0;
        right |= corner_side < 0;
    }

    return left && right;
}

template <typename CoordinateType>
int PointInPolygonWithGrid<CoordinateType>::side(const Point & a, const Point & b, const Point & c)
{
    return Geo::sideExact(a, b, c);
}

template <typename CoordinateType>
bool PointInPolygonWithGrid<CoordinateType>::isInside(const Polygon & poly, CoordinateType x, CoordinateType y)
{
    auto inside_ring = [x, y](const Ring & ring)
    {
        bool inside = false;
        if (ring.empty())
            return inside;
        for (size_t i = 0, j = ring.size() - 1; i < ring.size(); j = i, ++i)
        {
            const Point & a = ring[i];
            const Point & b = ring[j];
            if ((a.y > y) != (b.y > y) && isLeftOfUpwardEdge(a.x, a.y, b.x, b.y, x, y))
                inside = !inside;
        }
        return inside;
    };

    if (!inside_ring(poly.outer))
        return false;

    for (const auto & inner : poly.inners)
        if (inside_ring(inner))
            return false;

    return true;
}

template <typename CoordinateType>
bool PointInPolygonWithGrid<CoordinateType>::isInside(const ClippedPolygon & clipped, CoordinateType x, CoordinateType y) const
{
    auto inside_ring = [this, x, y](const ClippedRing & clipped_ring)
    {
        const Point * ring_points = (clipped_ring.ring == 0 ? polygon.outer : polygon.inners[clipped_ring.ring - 1]).data();
        const Point * points = clipped_ring.points.data();
        const size_t * edges = clipped_ring.edges.data();
        size_t size = clipped_ring.points.size();

        /// Whether the edge from the previous point to the point i crosses the row y to the right of x.
        auto is_left_of_edge = [ring_points, points, edges, size, x, y](size_t i)
        {
            size_t previous = i == 0 ? size - 1 : i - 1;
            size_t edge = edges[previous];
            if (edge == ClippedRing::on_side)
                return x < points[i].x;
            const Point & from = edge == ClippedRing::whole ? points[previous] : ring_points[edge];
            const Point & to = edge == ClippedRing::whole ? points[i] : ring_points[edge + 1];
            return isLeftOfUpwardEdge(from.x, from.y, to.x, to.y, x, y);
        };

        bool inside = false;
        bool previous_is_above = size != 0 && points[size - 1].y > y;
        for (size_t i = 0; i < size; ++i)
        {
            bool is_above = points[i].y > y;
            if (is_above != previous_is_above && is_left_of_edge(i))
                inside = !inside;
            previous_is_above = is_above;
        }
        return inside;
    };

    if (!inside_ring(clipped.outer))
        return false;

    for (const auto & inner : clipped.inners)
        if (inside_ring(inner))
            return false;

    return true;
}

template <typename CoordinateType>
CoordinateType PointInPolygonWithGrid<CoordinateType>::heightOfEdge(const Point & from, const Point & to, CoordinateType x)
{
    auto is_below = [&](CoordinateType y)
    {
        int side = orientationSign(from.x, from.y, to.x, to.y, x, y);
        return to.x > from.x ? side < 0 : side > 0;
    };

    /// Binary search over the values between the heights of the ends, ordered as unsigned integers.
    auto to_key = [](CoordinateType value)
    {
        auto bits = std::bit_cast<UInt64>(value);
        return bits >> 63 ? ~bits : bits | (1ULL << 63);
    };
    auto from_key = [](UInt64 key) { return std::bit_cast<CoordinateType>(key >> 63 ? key & ~(1ULL << 63) : ~key); };

    UInt64 low = to_key(std::min(from.y, to.y));
    UInt64 high = to_key(std::max(from.y, to.y));
    while (low < high)
    {
        UInt64 middle = low + (high - low) / 2;
        if (is_below(from_key(middle)))
            low = middle + 1;
        else
            high = middle;
    }
    return from_key(low);
}

template <typename CoordinateType>
typename PointInPolygonWithGrid<CoordinateType>::ClippedRing
PointInPolygonWithGrid<CoordinateType>::clipRing(const Ring & ring, size_t ring_index, const Box & box)
{
    if (ring.empty())
        return {};

    /// The polygon edge that the edge to the next point lies on, or `on_side`.
    struct Vertex
    {
        Point point;
        size_t next_edge = ClippedRing::on_side;
        bool is_cut = false;
    };
    VectorWithMemoryTracking<Vertex> vertices;
    for (size_t i = 0; i + 1 < ring.size(); ++i)
        vertices.push_back({.point = ring[i], .next_edge = i});
    VectorWithMemoryTracking<Vertex> clipped;

    auto clip = [&](size_t axis, CoordinateType bound, bool keep_greater)
    {
        auto coordinate = [axis](const Point & point) { return axis == 0 ? point.x : point.y; };
        auto inside = [&](const Vertex & vertex)
        {
            return keep_greater ? coordinate(vertex.point) >= bound : coordinate(vertex.point) <= bound;
        };

        clipped.clear();
        for (size_t i = 0; i < vertices.size(); ++i)
        {
            const Vertex & from = vertices[i];
            const Vertex & to = vertices[(i + 1) % vertices.size()];

            if (inside(from))
                clipped.push_back(from);

            if (inside(from) != inside(to))
            {
                Point crossing;
                if (axis == 0)
                {
                    chassert(from.next_edge != ClippedRing::on_side);
                    crossing = Point(bound, heightOfEdge(ring[from.next_edge], ring[from.next_edge + 1], bound));
                }
                else
                {
                    CoordinateType t = (bound - from.point.y) / (to.point.y - from.point.y);
                    crossing = Point(from.point.x + t * (to.point.x - from.point.x), bound);
                }

                /// The edge from -> to continues after the cut if it enters the box, else the ring goes along the side.
                clipped.push_back({.point = crossing, .next_edge = inside(from) ? ClippedRing::on_side : from.next_edge, .is_cut = true});
            }
        }

        vertices.swap(clipped);
    };

    clip(0, box.min_corner.x, true);
    clip(0, box.max_corner.x, false);
    clip(1, box.min_corner.y, true);
    clip(1, box.max_corner.y, false);

    if (vertices.size() < 3)
        return {};

    ClippedRing result;
    result.ring = ring_index;
    result.points.reserve(vertices.size());
    result.edges.reserve(vertices.size());
    for (size_t i = 0; i < vertices.size(); ++i)
    {
        bool is_whole = !vertices[i].is_cut && !vertices[(i + 1) % vertices.size()].is_cut;
        result.points.push_back(vertices[i].point);
        result.edges.push_back(is_whole && vertices[i].next_edge != ClippedRing::on_side ? ClippedRing::whole : vertices[i].next_edge);
    }
    return result;
}

template <typename CoordinateType>
void PointInPolygonWithGrid<CoordinateType>::addComplexPolygonCell(
        size_t index, const PointInPolygonWithGrid<CoordinateType>::Box & box)
{
    cells[index].type = CellType::complexPolygon;
    cells[index].index_of_inner_polygon = polygons.size();

    /// Expand box in (1 + eps_factor) times to eliminate errors for points on box bound.
    static constexpr CoordinateType eps_factor = 0.01;
    auto x_eps = eps_factor * (box.max_corner.x - box.min_corner.x);
    auto y_eps = eps_factor * (box.max_corner.y - box.min_corner.y);

    Point min_corner(box.min_corner.x - x_eps, box.min_corner.y - y_eps);
    Point max_corner(box.max_corner.x + x_eps, box.max_corner.y + y_eps);
    Box box_with_eps_bound(min_corner, max_corner);

    ClippedPolygon clipped;
    clipped.outer = clipRing(polygon.outer, 0, box_with_eps_bound);
    for (size_t i = 0; i < polygon.inners.size(); ++i)
    {
        ClippedRing clipped_inner = clipRing(polygon.inners[i], i + 1, box_with_eps_bound);
        if (!clipped_inner.points.empty())
            clipped.inners.push_back(std::move(clipped_inner));
    }

    polygons.push_back(std::move(clipped));
}

template <typename CoordinateType>
void PointInPolygonWithGrid<CoordinateType>::addCell(
        size_t index, const PointInPolygonWithGrid<CoordinateType>::Box & empty_box)
{
    const auto & min_corner = empty_box.min_corner;
    const auto & max_corner = empty_box.max_corner;

    Point center((min_corner.x + max_corner.x) / 2, (min_corner.y + max_corner.y) / 2);

    if (isInside(polygon, center.x, center.y))
        cells[index].type = CellType::inner;
    else
        cells[index].type = CellType::outer;

}


/// Algorithms.

template <typename T, typename U, typename PointInPolygonImpl>
ColumnPtr pointInPolygon(const ColumnVector<T> & x, const ColumnVector<U> & y, PointInPolygonImpl && impl)
{
    auto size = x.size();

    if (impl.hasEmptyBound())
        return ColumnVector<UInt8>::create(size, static_cast<UInt8>(0));

    auto result = ColumnVector<UInt8>::create(size);
    auto & data = result->getData();

    const auto & x_data = x.getData();
    const auto & y_data = y.getData();

    using CoordinateType = typename std::decay_t<PointInPolygonImpl>::CoordinateType;
    for (auto i : collections::range(0, size))
        data[i] = static_cast<UInt8>(impl.contains(static_cast<CoordinateType>(x_data[i]), static_cast<CoordinateType>(y_data[i])));

    return result;
}

template <typename ... Types>
struct CallPointInPolygon;

template <typename Type, typename ... Types>
struct CallPointInPolygon<Type, Types ...>
{
    template <typename T, typename PointInPolygonImpl>
    static ColumnPtr call(const ColumnVector<T> & x, const IColumn & y, PointInPolygonImpl && impl)
    {
        if (auto column = typeid_cast<const ColumnVector<Type> *>(&y))
            return pointInPolygon(x, *column, std::forward<PointInPolygonImpl>(impl));
        return CallPointInPolygon<Types ...>::call(x, y, std::forward<PointInPolygonImpl>(impl));
    }

    template <typename PointInPolygonImpl>
    static ColumnPtr call(const IColumn & x, const IColumn & y, PointInPolygonImpl && impl)
    {
        using Impl = TypeListChangeRoot<CallPointInPolygon, TypeListNativeNumber>;
        if (auto column = typeid_cast<const ColumnVector<Type> *>(&x))
            return Impl::call(*column, y, std::forward<PointInPolygonImpl>(impl));
        return CallPointInPolygon<Types ...>::call(x, y, std::forward<PointInPolygonImpl>(impl));
    }
};

template <>
struct CallPointInPolygon<>
{
    template <typename T, typename PointInPolygonImpl>
    static ColumnPtr call(const ColumnVector<T> &, const IColumn & y, PointInPolygonImpl &&)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown numeric column type: {}", demangle(typeid(y).name()));
    }

    template <typename PointInPolygonImpl>
    static ColumnPtr call(const IColumn & x, const IColumn &, PointInPolygonImpl &&)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown numeric column type: {}", demangle(typeid(x).name()));
    }
};

template <typename PointInPolygonImpl>
NO_INLINE ColumnPtr pointInPolygon(const IColumn & x, const IColumn & y, PointInPolygonImpl && impl)
{
    using Impl = TypeListChangeRoot<CallPointInPolygon, TypeListNativeNumber>;
    return Impl::call(x, y, impl);
}
}
