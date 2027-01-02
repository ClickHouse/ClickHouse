#include <Common/Geometry/ValidityOGC.h>

#include <Common/Exception.h>
#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/TopologyScaling.h>

#include <base/defines.h>

#include <fmt/format.h>

#include <algorithm>
#include <cmath>
#include <iterator>
#include <limits>

/** The checks, their order and the topology of the nodes follow JTS (`operation.valid.IsValidOp`,
  * `PolygonTopologyAnalyzer`, `PolygonIntersectionAnalyzer`, `PolygonRing`, `IndexedNestedHoleTester`,
  * `IndexedNestedPolygonTester`, `algorithm.PolygonNodeTopology`, `noding.MCIndexNoder`, `index.chain.MonotoneChain`,
  * `index.strtree.STRtree`, `algorithm.RobustLineIntersector`, `algorithm.CGAlgorithmsDD`, `math.DD`, `algorithm.Distance`,
  * `algorithm.Orientation.isCCW`, `algorithm.RayCrossingCounter`).
  *
  * The data is in flat arrays: the points of all rings without repeated points, the rings, the monotone chains,
  * the nodes of the trees; nothing is allocated per ring or per segment.
  */

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Geo
{


namespace
{

using Index = UInt32;
constexpr Index none = std::numeric_limits<Index>::max();

/// The most points of all rings of a geometry: the indexes are 32-bit.
constexpr size_t max_points = (1ULL << 31) - 1;

/// The most pairs of rings that touch each other: every pair is in two lists, whose positions are 32-bit.
constexpr size_t max_touches = (1ULL << 31) - 1;

bool isFinite(const Point & point)
{
    return std::isfinite(point.x) && std::isfinite(point.y);
}

/// The arrays of the check have an element for every point, segment or chain of a geometry, and there can be
/// tens of millions of them: a pass over such an array is tenths of a second, so it looks at the query.

/// `std::copy` of a long range in blocks, with a look at the query between them.
template <typename T>
void copyInBlocks(const T * from, size_t count, T * to)
{
    for (size_t begin = 0; begin < count; begin += interrupt_period)
    {
        const size_t size = std::min<size_t>(count - begin, interrupt_period);
        std::copy(from + begin, from + begin + size, to + begin);
        checkInterruptAfterPass(size);
    }
}

bool boxesIntersect(const Box & a, const Box & b)
{
    return !(a.min_corner.x > b.max_corner.x || a.max_corner.x < b.min_corner.x
        || a.min_corner.y > b.max_corner.y || a.max_corner.y < b.min_corner.y);
}

bool boxCovers(const Box & outer, const Box & inner)
{
    return inner.min_corner.x >= outer.min_corner.x && inner.max_corner.x <= outer.max_corner.x
        && inner.min_corner.y >= outer.min_corner.y && inner.max_corner.y <= outer.max_corner.y;
}

Box segmentBox(const Point & a, const Point & b)
{
    return Box(Point(std::min(a.x, b.x), std::min(a.y, b.y)), Point(std::max(a.x, b.x), std::max(a.y, b.y)));
}

/// The point is in the bounding box of the segment.
bool inSegmentBox(const Point & a, const Point & b, const Point & point)
{
    return point.x >= std::min(a.x, b.x) && point.x <= std::max(a.x, b.x) && point.y >= std::min(a.y, b.y) && point.y <= std::max(a.y, b.y);
}

bool segmentBoxesIntersect(const Point & p1, const Point & p2, const Point & q1, const Point & q2)
{
    return !(std::min(p1.x, p2.x) > std::max(q1.x, q2.x) || std::max(p1.x, p2.x) < std::min(q1.x, q2.x)
        || std::min(p1.y, p2.y) > std::max(q1.y, q2.y) || std::max(p1.y, p2.y) < std::min(q1.y, q2.y));
}

/// The quadrant of the direction from one point to another, counterclockwise from the positive axis of x:
/// 0 - north-east, 1 - north-west, 2 - south-west, 3 - south-east. The points are different.
int quadrant(const Point & from, const Point & to)
{
    if (to.x >= from.x)
        return to.y >= from.y ? 0 : 3;
    return to.y >= from.y ? 1 : 2;
}


/// A number as a sum of two `Float64`, with the operations that the calculation of an intersection point and
/// of an orientation need (`DD` of JTS; the operations are done in the same order, so the result is the same bit by bit).
struct DoubleDouble
{
    Float64 hi = 0;
    Float64 lo = 0;

    explicit DoubleDouble(Float64 value) : hi(value) {}

    void add(Float64 y_hi, Float64 y_lo)
    {
        Float64 s = hi + y_hi;
        const Float64 t = lo + y_lo;
        Float64 e = s - hi;
        Float64 f = t - lo;
        Float64 s_tail = s - e;
        Float64 t_tail = t - f;
        s_tail = (y_hi - e) + (hi - s_tail);
        t_tail = (y_lo - f) + (lo - t_tail);
        e = s_tail + t;
        const Float64 h = s + e;
        const Float64 h_tail = e + (s - h);
        e = t_tail + h_tail;
        const Float64 z_hi = h + e;
        const Float64 z_lo = e + (h - z_hi);
        hi = z_hi;
        lo = z_lo;
    }

    void subtract(Float64 y)
    {
        if (!std::isnan(hi))
            add(-y, 0.0);
    }

    void subtract(const DoubleDouble & y)
    {
        if (!std::isnan(hi))
            add(-y.hi, -y.lo);
    }

    void multiply(Float64 y_hi, Float64 y_lo)
    {
        constexpr Float64 split = 134217729.0;
        Float64 c_big = split * hi;
        Float64 hx = c_big - hi;
        Float64 c = split * y_hi;
        hx = c_big - hx;
        const Float64 tx = hi - hx;
        Float64 hy = c - y_hi;
        c_big = hi * y_hi;
        hy = c - hy;
        const Float64 ty = y_hi - hy;
        c = ((((hx * hy - c_big) + hx * ty) + tx * hy) + tx * ty) + (hi * y_lo + lo * y_hi);
        const Float64 z_hi = c_big + c;
        hx = c_big - z_hi;
        const Float64 z_lo = c + hx;
        hi = z_hi;
        lo = z_lo;
    }

    void multiply(const DoubleDouble & y) { multiply(y.hi, y.lo); }

    void divide(const DoubleDouble & y)
    {
        constexpr Float64 split = 134217729.0;
        const Float64 c_big = hi / y.hi;
        Float64 c = split * c_big;
        Float64 hc = c - c_big;
        Float64 u = split * y.hi;
        hc = c - hc;
        const Float64 tc = c_big - hc;
        Float64 hy = u - y.hi;
        const Float64 u_big = c_big * y.hi;
        hy = u - hy;
        const Float64 ty = y.hi - hy;
        u = (((hc * hy - u_big) + hc * ty) + tc * hy) + tc * ty;
        c = ((((hi - u_big) - u) + lo) - c_big * y.lo) / y.hi;
        u = c_big + c;
        hi = u;
        lo = (c_big - u) + c;
    }

    [[nodiscard]] Float64 value() const { return hi + lo; }
};

DoubleDouble product(const DoubleDouble & a, const DoubleDouble & b)
{
    if (std::isnan(b.hi))
        return DoubleDouble(std::numeric_limits<Float64>::quiet_NaN());
    DoubleDouble res = a;
    res.multiply(b);
    return res;
}

/// 0 for NaN, as in JTS.
inline int signOf(Float64 value)
{
    return (value > 0) - (value < 0);
}

/// The second stage of `orientation`, see below: exact for the coordinates in the exact range,
/// the double-double arithmetic of JTS otherwise.
NO_INLINE int orientationUncertain(const Point & p1, const Point & p2, const Point & q)
{
    if (isInExactRange(p1.x) && isInExactRange(p1.y) && isInExactRange(p2.x) && isInExactRange(p2.y)
        && isInExactRange(q.x) && isInExactRange(q.y)) [[likely]]
        return signOf(sideExactAdaptive(p1, p2, q));

    DoubleDouble dx1(p2.x);
    dx1.add(-p1.x, 0.0);
    DoubleDouble dy1(p2.y);
    dy1.add(-p1.y, 0.0);
    DoubleDouble dx2(q.x);
    dx2.add(-p2.x, 0.0);
    DoubleDouble dy2(q.y);
    dy2.add(-p2.y, 0.0);

    DoubleDouble res = product(dx1, dy2);
    res.subtract(product(dy1, dx2));
    if (res.hi > 0)
        return 1;
    if (res.hi < 0)
        return -1;
    return signOf(res.lo);
}

/// The side of the directed line through `p1` and `p2` on which `q` is: 1 on the left, -1 on the right, 0 on the line.
/// Every decision about the topology is made with it.
///
/// If the coordinates are in the range where the arithmetic of `sideExact` is exact (`isInExactRange`), it is the true sign
/// of the determinant, the same as `sideExact` returns. JTS, and PostGIS after it, calculate the determinant in floating
/// point with a bound of the error, and if the sign is not certain, in double-double arithmetic
/// (`CGAlgorithmsDD.orientationIndex`). The first stage is the same here: its bound is wider than the one of `sideExact`,
/// so in the range the sign is the true one when the stage is certain. The second stage is exact here, while
/// double-double arithmetic is only almost exact.
///
/// Outside of the range, where the products of the coordinates overflow or underflow, no method gives the true sign.
/// So that the verdict for such a geometry is the same as in PostGIS, the calculation of JTS is repeated operation
/// by operation, with one difference found by experiments with PostGIS: JTS answers at once if the two products
/// have different signs, and PostGIS behaves as if the bound were calculated from the sum of the products in all cases.
/// It matters if both products overflow: the bound is NaN then, and the second stage is called, which answers 0
/// if its products overflow as well.
ALWAYS_INLINE inline int orientation(const Point & p1, const Point & p2, const Point & q)
{
    const Float64 det_left = (p1.x - q.x) * (p2.y - q.y);
    const Float64 det_right = (p1.y - q.y) * (p2.x - q.x);
    const Float64 det = det_left - det_right;

    /// Nothing is lost by cancellation if the signs of the products are different: the sum is then not greater
    /// in magnitude than the difference, and the sign is certain. Otherwise the sum is the sum of the magnitudes.
    constexpr Float64 safe_epsilon = 1e-15;
    const Float64 error_bound = safe_epsilon * std::abs(det_left + det_right);
    if (det >= error_bound || -det >= error_bound) [[likely]]
        return signOf(det);

    return orientationUncertain(p1, p2, q);
}


/// The topology of the edges that meet in a node (`PolygonNodeTopology` of JTS). The angle of an edge is the one
/// of its direction from the node, counted counterclockwise from the positive axis of x.

/// The angle of the edge to `p` is greater than the angle of the edge to `q`.
bool isAngleGreater(const Point & origin, const Point & p, const Point & q)
{
    const int quadrant_p = quadrant(origin, p);
    const int quadrant_q = quadrant(origin, q);
    if (quadrant_p != quadrant_q)
        return quadrant_p > quadrant_q;
    return orientation(origin, q, p) > 0;
}

int compareAngle(const Point & origin, const Point & p, const Point & q)
{
    const int quadrant_p = quadrant(origin, p);
    const int quadrant_q = quadrant(origin, q);
    if (quadrant_p != quadrant_q)
        return quadrant_p > quadrant_q ? 1 : -1;
    return orientation(origin, q, p);
}

/// 1 if the edge to `p` is between the edges to `e0` and `e1` (in the arc from `e0` to `e1` that does not contain
/// the positive axis of x), -1 if it is outside, 0 if it goes along one of them.
int compareBetween(const Point & origin, const Point & p, const Point & e0, const Point & e1)
{
    const int compare0 = compareAngle(origin, p, e0);
    if (compare0 == 0)
        return 0;
    const int compare1 = compareAngle(origin, p, e1);
    if (compare1 == 0)
        return 0;
    return (compare0 > 0 && compare1 < 0) ? 1 : -1;
}

/// Two rings (or two parts of one ring) pass through the node: one from `a0` to `a1`, another from `b0` to `b1`.
/// They cross if `b0` and `b1` are on different sides of the corner of `a`. Edges that go along each other do not cross.
bool isCrossing(const Point & node, const Point & a0, const Point & a1, const Point & b0, const Point & b1)
{
    const Point * a_low = &a0;
    const Point * a_high = &a1;
    if (isAngleGreater(node, *a_low, *a_high))
        std::swap(a_low, a_high);

    const int between0 = compareBetween(node, b0, *a_low, *a_high);
    if (between0 == 0)
        return false;
    const int between1 = compareBetween(node, b1, *a_low, *a_high);
    if (between1 == 0)
        return false;
    return between0 != between1;
}

/// The edge from the node to `b` goes into the interior of the ring that passes through the node from `a0` to `a1`
/// and has its interior on the right.
bool isInteriorSegment(const Point & node, const Point & a0, const Point & a1, const Point & b)
{
    const Point * a_low = &a0;
    const Point * a_high = &a1;
    bool is_interior_between = true;
    if (isAngleGreater(node, *a_low, *a_high))
    {
        std::swap(a_low, a_high);
        is_interior_between = false;
    }
    const bool is_between = isAngleGreater(node, b, *a_low) && !isAngleGreater(node, b, *a_high);
    return is_between == is_interior_between;
}


/// The distance from a point to a segment, as JTS calculates it (`Distance.pointToSegment`).
Float64 distanceToSegment(const Point & p, const Point & a, const Point & b)
{
    auto distance = [](const Point & from, const Point & to)
    {
        const Float64 dx = from.x - to.x;
        const Float64 dy = from.y - to.y;
        return std::sqrt(dx * dx + dy * dy);
    };

    if (a.x == b.x && a.y == b.y)
        return distance(p, a);

    const Float64 length_squared = (b.x - a.x) * (b.x - a.x) + (b.y - a.y) * (b.y - a.y);
    const Float64 r = ((p.x - a.x) * (b.x - a.x) + (p.y - a.y) * (b.y - a.y)) / length_squared;
    if (r <= 0.0)
        return distance(p, a);
    if (r >= 1.0)
        return distance(p, b);

    const Float64 s = ((a.y - p.y) * (b.x - a.x) - (a.x - p.x) * (b.y - a.y)) / length_squared;
    return std::abs(s) * std::sqrt(length_squared);
}

/// The end of one of the segments that is the nearest to the other segment.
Point nearestEndpoint(const Point & p1, const Point & p2, const Point & q1, const Point & q2)
{
    Point nearest = p1;
    Float64 min_distance = distanceToSegment(p1, q1, q2);

    Float64 distance = distanceToSegment(p2, q1, q2);
    if (distance < min_distance)
    {
        min_distance = distance;
        nearest = p2;
    }
    distance = distanceToSegment(q1, p1, p2);
    if (distance < min_distance)
    {
        min_distance = distance;
        nearest = q1;
    }
    distance = distanceToSegment(q2, p1, p2);
    if (distance < min_distance)
        nearest = q2;
    return nearest;
}

/// The point where two segments cross, with the coordinates that JTS reports (`RobustLineIntersector.intersection`):
/// the intersection of the lines in homogeneous coordinates, calculated in double-double arithmetic;
/// if it cannot be calculated or is outside of the bounding box of a segment, the nearest end of a segment.
Point crossingPoint(const Point & p1, const Point & p2, const Point & q1, const Point & q2)
{

    DoubleDouble px(p1.y);
    px.subtract(p2.y);
    DoubleDouble py(p2.x);
    py.subtract(p1.x);
    DoubleDouble pw(p1.x);
    pw.multiply(p2.y, 0.0);
    {
        DoubleDouble term(p2.x);
        term.multiply(p1.y, 0.0);
        pw.subtract(term);
    }

    DoubleDouble qx(q1.y);
    qx.subtract(q2.y);
    DoubleDouble qy(q2.x);
    qy.subtract(q1.x);
    DoubleDouble qw(q1.x);
    qw.multiply(q2.y, 0.0);
    {
        DoubleDouble term(q2.x);
        term.multiply(q1.y, 0.0);
        qw.subtract(term);
    }

    DoubleDouble x = product(py, qw);
    x.subtract(product(qy, pw));
    DoubleDouble y = product(qx, pw);
    y.subtract(product(px, qw));
    DoubleDouble w = product(px, qy);
    w.subtract(product(qx, py));

    x.divide(w);
    y.divide(w);
    const Point res(x.value(), y.value());

    if (!isFinite(res) || !inSegmentBox(p1, p2, res) || !inSegmentBox(q1, q2, res))
        return nearestEndpoint(p1, p2, q1, q2);
    return res;
}


/// Whether a ring (closed, without repeated points) is counterclockwise, as JTS finds it (`Orientation.isCCW`):
/// by the corner at the highest point. False for a ring without area.
bool isCounterclockwise(PointsView ring)
{
    const size_t count = ring.size() - 1;
    if (count < 3)
        return false;

    /// The highest end of a rising segment.
    Point up_high = ring[0];
    Point up_low;
    Float64 previous_y = up_high.y;
    size_t up_high_index = 0;
    for (size_t i = 1; i <= count; ++i)
    {
        checkInterruptAtStep(i);
        const Float64 y = ring[i].y;
        if (y > previous_y && y >= up_high.y)
        {
            up_high = ring[i];
            up_high_index = i;
            up_low = ring[i - 1];
        }
        previous_y = y;
    }

    /// The ring is flat.
    if (up_high_index == 0)
        return false;

    /// The next point that is lower: it exists, because the ring is not flat. The top can be millions of points long.
    size_t down_low_index = up_high_index;
    size_t step = 0;
    do
    {
        checkInterruptAtStep(step);
        ++step;
        down_low_index = (down_low_index + 1) % count;
    } while (down_low_index != up_high_index && ring[down_low_index].y == up_high.y);

    const Point & down_low = ring[down_low_index];
    const Point & down_high = ring[down_low_index > 0 ? down_low_index - 1 : count - 1];

    if (up_high == down_high)
    {
        /// A pointed cap; if its sides coincide, there is no direction.
        if (up_low == up_high || down_low == up_high || up_low == down_low)
            return false;
        return orientation(up_low, up_high, down_low) > 0;
    }

    /// A flat cap: the direction of its top.
    return down_high.x - up_high.x < 0;
}


/// Counts the crossings of the ray from a point to the right with segments (`RayCrossingCounter` of JTS).
struct RayCrossingCounter
{
    Point point;
    size_t crossings = 0;
    bool is_on_segment = false;

    explicit RayCrossingCounter(const Point & point_) : point(point_) {}

    void countSegment(const Point & p1, const Point & p2)
    {
        /// The segment is strictly on the left of the point.
        if (p1.x < point.x && p2.x < point.x)
            return;

        if (point == p2 || point == p1)
        {
            is_on_segment = true;
            return;
        }

        /// A horizontal segment at the level of the point: it does not cross the ray, but can contain the point.
        if (p1.y == point.y && p2.y == point.y)
        {
            if (point.x >= std::min(p1.x, p2.x) && point.x <= std::max(p1.x, p2.x))
                is_on_segment = true;
            return;
        }

        /// The segment crosses the line of the ray: upwards from below or from the line, or downwards to below or to the line.
        if ((p1.y > point.y && p2.y <= point.y) || (p2.y > point.y && p1.y <= point.y))
        {
            int side = orientation(p1, p2, point);
            if (side == 0)
            {
                is_on_segment = true;
                return;
            }
            if (p2.y < p1.y)
                side = -side;
            /// The point is on the left of the segment directed upwards.
            if (side > 0)
                ++crossings;
        }
    }

    /// 1: inside, 0: on the boundary, -1: outside.
    [[nodiscard]] int location() const
    {
        if (is_on_segment)
            return 0;
        return (crossings % 2) == 1 ? 1 : -1;
    }
};


/// A packed R-tree of boxes (sort-tile-recursive, as `STRtree` of JTS with its default node of 10 children):
/// the boxes are sorted by the middle of x and cut into vertical slices, every slice is sorted by the middle of y
/// and cut into nodes; the nodes of every next level are packed the same way.
///
/// The order of the leaves and of the children of every node is a part of the result of the validity check
/// (it determines which of several errors is found). Boxes with equal keys stay in the order of their numbers,
/// so the result does not depend on the implementation of `std::sort`. This is the only place where the order
/// differs from the one of PostGIS, which sorts with `std::sort` by the key alone: with the sort of the GNU C++
/// library the equal keys of a range of more than 16 elements end up in an order that only that sort can tell.
class PackedTree
{
public:
    /// The tree of the boxes `box_of(0) ... box_of(count - 1)`.
    template <typename BoxOf>
    void build(size_t count, BoxOf && box_of)
    {
        boxes.clear();
        first_child.clear();
        end_child.clear();
        last_leaf.clear();
        leaf_count = static_cast<Index>(count);

        /// The memory for the nodes of all levels is taken before they are added: the arrays of a tree of tens
        /// of millions of boxes are gigabytes, and an array that is full copies itself in one pass.
        size_t node_count = count;
        for (size_t level_count = count; level_count > 1;)
        {
            level_count = parentCount(level_count);
            node_count += level_count;
        }
        boxes.reserve(node_count);
        first_child.reserve(node_count);
        end_child.reserve(node_count);
        last_leaf.reserve(node_count - count);

        forEachIndexWithInterrupt(0, count, [&](size_t i)
        {
            boxes.push_back(box_of(i));
            first_child.push_back(static_cast<Index>(i));
            end_child.push_back(none);
        });

        size_t level_begin = 0;
        size_t level_end = count;
        while (level_end - level_begin > 1)
        {
            createParents(level_begin, level_end);
            level_begin = level_end;
            level_end = boxes.size();
        }
        chassert(boxes.size() == node_count);
    }

    /// The item of a leaf: the leaves are the first nodes, in the order of the tree.
    [[nodiscard]] Index item(size_t leaf) const { return first_child[leaf]; }

    /// Calls `f(item)` for every item whose box intersects the box, in the order of the tree, until a call returns true.
    template <typename F>
    bool query(const Box & box, F && f) const
    {
        if (leaf_count == 0)
            return false;
        if (leaf_count == 1)
            return boxesIntersect(boxes[0], box) && f(first_child[0]);
        return queryNode(boxes.size() - 1, box, f);
    }

    /// Calls `f(leaf, other_leaf)` for every pair of leaves whose boxes intersect, where `leaf < other_leaf`:
    /// for every leaf in the order of the leaves, the leaves after it in the order of the traversal of the tree.
    /// When a call returns true, the rest of the pairs of this `leaf` are skipped (and only of this one).
    template <typename F>
    void forEachPair(F && f) const
    {
        if (leaf_count < 2)
            return;
        const size_t root = boxes.size() - 1;
        for (Index leaf = 0; leaf + 1 < leaf_count; ++leaf)
        {
            const Box box = boxes[leaf];
            pairsOfLeaf(leaf, box, root, f);
        }
    }

private:
    Vector<Box> boxes;
    /// For a leaf: the item. For another node: its children are the nodes `first_child .. end_child - 1`.
    Vector<Index> first_child;
    Vector<Index> end_child;
    /// For a node that is not a leaf (the node `leaf_count + i`): the last of the leaves under it.
    Vector<Index> last_leaf;
    Index leaf_count = 0;

    /// The most children of a node, as in JTS.
    static constexpr size_t node_capacity = 10;

    struct SortKey
    {
        Float64 key;
        Index position;
    };
    Vector<SortKey> keys;
    Vector<Box> sorted_boxes;
    Vector<Index> sorted_first;
    Vector<Index> sorted_end;
    Vector<Index> sorted_last;

    template <typename F>
    bool queryNode(size_t node, const Box & box, F && f) const /// NOLINT(misc-no-recursion)
    {
        checkInterrupt();
        for (Index child = first_child[node]; child < end_child[node]; ++child)
        {
            if (!boxesIntersect(boxes[child], box))
                continue;
            if (child < leaf_count)
            {
                if (f(first_child[child]))
                    return true;
            }
            else if (queryNode(child, box, f))
                return true;
        }
        return false;
    }

    /// The pairs of a leaf, whose box is `box`, with the leaves after it under the node. The parts of the tree
    /// that have no leaves after it are skipped; it does not change the order of the others.
    template <typename F>
    bool pairsOfLeaf(Index leaf, const Box & box, size_t node, F && f) const /// NOLINT(misc-no-recursion)
    {
        /// The boxes of the teeth of a comb or of a star intersect the boxes of thousands of other teeth.
        checkInterrupt();
        const Index end = end_child[node];
        Index child = first_child[node];
        if (child < leaf_count)
        {
            for (child = std::max(child, leaf + 1); child < end; ++child)
                if (boxesIntersect(boxes[child], box) && f(leaf, child))
                    return true;
            return false;
        }

        for (; child < end; ++child)
            if (last_leaf[child - leaf_count] > leaf && boxesIntersect(boxes[child], box) && pairsOfLeaf(leaf, box, child, f))
                return true;
        return false;
    }

    /// The slices of a level: as many as the square root of the number of its parents, if they all were full.
    struct Slices
    {
        size_t slice_count;
        size_t slice_capacity;
    };

    static Slices slicesOf(size_t count)
    {
        const size_t min_leaf_count = (count + node_capacity - 1) / node_capacity;
        const size_t slice_count = static_cast<size_t>(std::ceil(std::sqrt(static_cast<Float64>(min_leaf_count))));
        return Slices{slice_count, (count + slice_count - 1) / slice_count};
    }

    /// The number of the parents that `createParents` makes for a level of `count` nodes, which is more than one:
    /// a parent for every `node_capacity` nodes of a slice and one for the rest of them.
    static size_t parentCount(size_t count)
    {
        const size_t slice_capacity = slicesOf(count).slice_capacity;
        const size_t rest = count % slice_capacity;
        return (count / slice_capacity) * ((slice_capacity + node_capacity - 1) / node_capacity)
            + (rest + node_capacity - 1) / node_capacity;
    }

    /// Sorts the nodes `[begin, end)` by `key`, keeping the order of the nodes with equal keys.
    /// The passes go in blocks, with a look at the query between them, and through pointers: nothing moves in them.
    template <typename Key>
    void sortNodes(size_t begin, size_t end, Key && key)
    {
        const size_t count = end - begin;
        resizeWithInterrupt(keys, count);
        SortKey * const key_data = keys.data();
        Box * const box_data = boxes.data() + begin;
        forEachIndexWithInterrupt(0, count, [&](size_t i) { key_data[i] = SortKey{key(box_data[i]), static_cast<Index>(i)}; });

        const size_t out_of_order = findIndexWithInterrupt(1, count, [&](size_t i) { return key_data[i].key < key_data[i - 1].key; });
        if (out_of_order >= count)
            return;

        interruptibleSort(keys.begin(), keys.end(), [](const SortKey & a, const SortKey & b)
        {
            return a.key < b.key || (a.key == b.key && a.position < b.position);
        });

        /// If a look at the query throws while the nodes are moved, the tree is left with a part of its nodes
        /// in the new order: it is not used then, and `build` starts from nothing.
        resizeWithInterrupt(sorted_boxes, count);
        resizeWithInterrupt(sorted_first, count);
        resizeWithInterrupt(sorted_end, count);
        Box * const to_boxes = sorted_boxes.data();
        Index * const to_first = sorted_first.data();
        Index * const to_end = sorted_end.data();
        Index * const first_data = first_child.data() + begin;
        Index * const end_data = end_child.data() + begin;
        forEachIndexWithInterrupt(0, count, [&](size_t i)
        {
            const size_t from = key_data[i].position;
            to_boxes[i] = box_data[from];
            to_first[i] = first_data[from];
            to_end[i] = end_data[from];
        });
        copyInBlocks(to_boxes, count, box_data);
        copyInBlocks(to_first, count, first_data);
        copyInBlocks(to_end, count, end_data);

        if (begin >= leaf_count)
        {
            resizeWithInterrupt(sorted_last, count);
            Index * const to_last = sorted_last.data();
            Index * const last_data = last_leaf.data() + (begin - leaf_count);
            forEachIndexWithInterrupt(0, count, [&](size_t i) { to_last[i] = last_data[key_data[i].position]; });
            copyInBlocks(to_last, count, last_data);
        }
    }

    void createParents(size_t begin, size_t end)
    {
        const size_t slice_capacity = slicesOf(end - begin).slice_capacity;

        sortNodes(begin, end, [](const Box & box) { return box.min_corner.x + box.max_corner.x; });

        /// The parents of all slices are the steps of one count.
        size_t parent = 0;
        for (size_t slice_begin = begin; slice_begin < end; slice_begin += slice_capacity)
        {
            const size_t slice_end = std::min(end, slice_begin + slice_capacity);
            sortNodes(slice_begin, slice_end, [](const Box & box) { return box.min_corner.y + box.max_corner.y; });

            for (size_t node_begin = slice_begin; node_begin < slice_end; node_begin += node_capacity)
            {
                checkInterruptAtStep(parent);
                ++parent;
                const size_t node_end = std::min(slice_end, node_begin + node_capacity);
                Box bound = boxes[node_begin];
                for (size_t child = node_begin + 1; child < node_end; ++child)
                {
                    bound.min_corner.x = std::min(bound.min_corner.x, boxes[child].min_corner.x);
                    bound.min_corner.y = std::min(bound.min_corner.y, boxes[child].min_corner.y);
                    bound.max_corner.x = std::max(bound.max_corner.x, boxes[child].max_corner.x);
                    bound.max_corner.y = std::max(bound.max_corner.y, boxes[child].max_corner.y);
                }
                /// The memory for the parents is taken in `build`: the arrays do not move here.
                boxes.push_back(bound);
                first_child.push_back(static_cast<Index>(node_begin));
                end_child.push_back(static_cast<Index>(node_end));

                Index last = static_cast<Index>(node_end - 1);
                if (node_begin >= leaf_count)
                {
                    last = 0;
                    for (size_t child = node_begin; child < node_end; ++child)
                        last = std::max(last, last_leaf[child - leaf_count]);
                }
                last_leaf.push_back(last);
            }
        }
    }
};


struct RingInfo
{
    /// The points of the ring in `points`: closed, without repeated points.
    Index begin = 0;
    Index end = 0;
    /// The ring in the geometry.
    Index part = 0;
    Index polygon = 0;
    /// The exterior ring of the polygon of the ring, if the touches of the rings of this polygon are recorded.
    Index shell = none;
    /// -1 for an exterior ring, the number of the hole in its polygon for a hole.
    Int32 id = -1;
    Box box;
    /// The index for the location of points, see `StabIndex`.
    Index stab_begin = none;
    UInt32 query_count = 0;
    /// -1: not known yet.
    Int8 is_counterclockwise = -1;
};

struct PolygonInfo
{
    /// The rings of the polygon in the geometry: the first one is the exterior ring.
    Index first_part = 0;
    Index end_part = 0;
    /// Its rings in `rings`: the rings that are not empty, if the exterior ring is not empty.
    Index first_ring = 0;
    Index end_ring = 0;
    Index stab_begin = none;
    UInt32 query_count = 0;
};

/// A part of a ring in which every segment goes in the same quadrant: its segments do not intersect each other,
/// and the bounding box of any part of it is the one of the ends of the part.
struct Chain
{
    Index start = 0;
    Index end = 0;
    Index ring = 0;
};

/// The rings `ring` and `other` touch in the point `points[point]`; `ring <= other`.
struct Touch
{
    Index ring = 0;
    Index other = 0;
    Index point = 0;
};

/// A ring touches itself in the node: it passes from `e00` through the node to `e01`, and then from `e10`.
struct SelfNode
{
    Index ring = 0;
    Point node;
    Point e00;
    Point e01;
    Point e10;
};

/// The check of polygons. The object can be used again: it keeps the memory of a check for the next one,
/// so that many small polygons are checked without allocations. Nothing else is kept between the checks.
class PolygonalChecker
{
public:
    ValidityResult check(const GeometryView & geometry_, bool allow_inverted_)
    {
        /// If the previous check has thrown an exception, its memory is still here.
        releaseLargeBuffers();

        geometry = geometry_;
        allow_inverted = allow_inverted_;
        polygons.clear();
        rings.clear();
        points.clear();
        chains.clear();
        invalid_code = ValidityError::None;
        has_double_touch = false;
        touches.clear();
        touch_table.clear();
        self_nodes.clear();
        stab_segments.clear();
        stab_max.clear();

        const ValidityResult res = run();
        releaseLargeBuffers();
        return res;
    }

private:
    /// The geometry of the current check.
    GeometryView geometry;
    bool allow_inverted = false;

    Vector<PolygonInfo> polygons;
    Vector<RingInfo> rings;
    Vector<Point> points;
    Vector<Chain> chains;
    PackedTree tree;

    ValidityError invalid_code = ValidityError::None;
    Point invalid_location;
    bool has_double_touch = false;
    Point double_touch_location;

    Vector<Touch> touches;
    /// A hash table of the touches by the pair of rings: positions in `touches` plus one, 0 for an empty cell.
    Vector<Index> touch_table;
    Vector<SelfNode> self_nodes;

    /// See `StabIndex`.
    Vector<Index> stab_segments;
    Vector<Float64> stab_max;

    /// The memory of `checkShellsNotNested`, `checkInteriorConnected` and `findHoleCycle`.
    struct Link
    {
        Index other;
        Index touch;
    };
    Vector<Index> candidates;
    Vector<Index> node_order;
    Vector<Index> first_link;
    Vector<Index> next_link;
    Vector<Link> links;
    Vector<Index> root;
    Vector<Index> stack;

    /// The memory of a large geometry is not kept: allocations do not matter for it, and the object lives long.
    /// All other arrays are not longer than a few times the longest of these three.
    void releaseLargeBuffers()
    {
        constexpr size_t max_kept_elements = 4096;
        if (points.capacity() > max_kept_elements || touches.capacity() > max_kept_elements
            || self_nodes.capacity() > max_kept_elements)
            *this = PolygonalChecker();
    }

    ValidityResult run()
    {
        splitIntoPolygons();

        for (const PolygonInfo & polygon : polygons)
        {
            for (Index part = polygon.first_part; part < polygon.end_part; ++part)
            {
                /// A geometry can have millions of rings: a ring is a step. A ring of millions of points looks
                /// at the query by the numbers of its points, and the points of a shorter ring are counted after it:
                /// there can be thousands of rings of thousands of points.
                checkInterrupt();
                const PointsView ring = geometry.parts[part].points();
                const size_t not_finite = findIndexWithInterrupt(0, ring.size(), [&](size_t i) { return !isFinite(ring[i]); });
                if (not_finite != ring.size())
                    return error(ValidityError::InvalidCoordinate, ring[not_finite]);
            }

            for (Index part = polygon.first_part; part < polygon.end_part; ++part)
            {
                /// The rings are counted above; the numbers of the parts go through the whole geometry.
                checkInterruptAtStep(part);
                const PointsView ring = geometry.parts[part].points();
                if (!ring.empty() && !hasEnoughPoints(ring))
                    return error(ValidityError::TooFewPoints, ring[0]);
            }
        }

        collectRings();
        if (rings.empty() && !hasHolesWithoutShell())
            return {};

        findIntersections();
        if (invalid_code != ValidityError::None)
            return error(invalid_code, invalid_location);

        for (size_t i = 0; i < polygons.size(); ++i)
        {
            checkInterruptAtStep(i);
            ValidityResult res;
            if (!checkHolesInShell(polygons[i], res))
                return res;
        }

        for (size_t i = 0; i < polygons.size(); ++i)
        {
            checkInterruptAtStep(i);
            ValidityResult res;
            if (!checkHolesNotNested(polygons[i], res))
                return res;
        }

        {
            ValidityResult res;
            if (!checkShellsNotNested(res))
                return res;
        }

        return checkInteriorConnected();
    }

    static ValidityResult error(ValidityError code, const Point & location)
    {
        return ValidityResult{false, code, location};
    }

    void splitIntoPolygons()
    {
        const size_t part_count = geometry.parts.size();
        for (size_t i = 0; i < part_count; ++i)
        {
            checkInterruptAtStep(i);
            if (i == 0 || geometry.parts[i].starts_polygon)
            {
                PolygonInfo polygon;
                polygon.first_part = static_cast<Index>(i);
                polygon.end_part = static_cast<Index>(i + 1);
                polygons.push_back(polygon);
            }
            else
                polygons.back().end_part = static_cast<Index>(i + 1);
        }
    }

    /// The ring, with its closing point, has at least four points that differ from the previous one.
    static bool hasEnoughPoints(PointsView ring)
    {
        size_t count = 1;
        for (size_t i = 1; i < ring.size() && count < 4; ++i)
        {
            /// A ring can be millions of equal points.
            checkInterruptAtStep(i);
            count += !(ring[i] == ring[i - 1]);
        }
        if (count < 4 && !(ring.back() == ring.front()))
            ++count;
        return count >= 4;
    }

    [[nodiscard]] bool hasHolesWithoutShell() const
    {
        for (const PolygonInfo & polygon : polygons)
        {
            checkInterrupt();
            if (geometry.parts[polygon.first_part].size != 0)
                continue;
            for (Index part = polygon.first_part + 1; part < polygon.end_part; ++part)
            {
                checkInterruptAtStep(part);
                if (geometry.parts[part].size != 0)
                    return true;
            }
        }
        return false;
    }

    /// Copies the rings of the polygons that have an exterior ring, without repeated points and closed.
    void collectRings()
    {
        size_t total = 0;
        for (const Part & part : geometry.parts)
            total += part.size + 1;
        checkInterruptAfterPass(geometry.parts.size());
        if (total > max_points)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many points in a geometry for the validity check: {}", total);
        points.reserve(total);

        for (size_t polygon_index = 0; polygon_index < polygons.size(); ++polygon_index)
        {
            /// A polygon without rings that are copied is a step by its number; a ring is a step below.
            checkInterruptAtStep(polygon_index);
            PolygonInfo & polygon = polygons[polygon_index];
            polygon.first_ring = static_cast<Index>(rings.size());
            polygon.end_ring = polygon.first_ring;
            if (geometry.parts[polygon.first_part].size == 0)
                continue;

            /// The touches of the rings are needed to check that the interior is connected:
            /// it is always so in a polygon without holes, unless a ring may touch itself.
            const bool is_tracked = allow_inverted || polygon.end_part - polygon.first_part > 1;

            for (Index part = polygon.first_part; part < polygon.end_part; ++part)
            {
                checkInterrupt();
                const PointsView source = geometry.parts[part].points();
                if (source.empty())
                    continue;

                RingInfo ring;
                ring.begin = static_cast<Index>(points.size());
                ring.part = part;
                ring.polygon = static_cast<Index>(polygon_index);
                ring.id = static_cast<Int32>(part - polygon.first_part) - 1;
                ring.shell = is_tracked ? polygon.first_ring : none;

                points.push_back(source[0]);
                Box box(source[0], source[0]);
                for (size_t i = 1; i < source.size(); ++i)
                {
                    checkInterruptAtStep(i);
                    const Point & point = source[i];
                    if (point == points.back())
                        continue;
                    points.push_back(point);
                    box.min_corner.x = std::min(box.min_corner.x, point.x);
                    box.min_corner.y = std::min(box.min_corner.y, point.y);
                    box.max_corner.x = std::max(box.max_corner.x, point.x);
                    box.max_corner.y = std::max(box.max_corner.y, point.y);
                }
                if (!(points.back() == source[0]))
                    points.push_back(source[0]);
                /// The points of a ring that is shorter than the period of the looks.
                checkInterruptAfterPass(source.size());

                ring.end = static_cast<Index>(points.size());
                ring.box = box;
                rings.push_back(ring);
            }
            polygon.end_ring = static_cast<Index>(rings.size());
        }
    }

    [[nodiscard]] PointsView ringPoints(const RingInfo & ring) const
    {
        return PointsView(points.data() + ring.begin, ring.end - ring.begin);
    }

    bool isRingCounterclockwise(RingInfo & ring)
    {
        if (ring.is_counterclockwise < 0)
            ring.is_counterclockwise = isCounterclockwise(ringPoints(ring));
        return ring.is_counterclockwise != 0;
    }


    /// Intersections of the rings.

    void buildChains()
    {
        for (size_t ring_index = 0; ring_index < rings.size(); ++ring_index)
        {
            /// A ring is a step: there can be millions of rings. A ring of millions of points looks at the query
            /// by the numbers of its points, both where a chain starts and where it goes on (it can be one long
            /// chain or millions of short ones), and the points of a shorter ring are counted after it.
            checkInterrupt();
            const RingInfo & ring = rings[ring_index];
            Index start = ring.begin;
            while (start + 1 < ring.end)
            {
                checkInterruptAtStep(start);
                const int chain_quadrant = quadrant(points[start], points[start + 1]);
                Index last = start + 1;
                while (last + 1 < ring.end && quadrant(points[last], points[last + 1]) == chain_quadrant)
                {
                    checkInterruptAtStep(last);
                    ++last;
                }
                chains.push_back(Chain{start, last, static_cast<Index>(ring_index)});
                start = last;
            }
            checkInterruptAfterPass(ring.end - ring.begin);
        }
    }

    /// Compares the monotone chains of the rings whose bounding boxes intersect (`MCIndexNoder` of JTS).
    ///
    /// The order of the comparisons determines which error is reported when there are several, so it is the order
    /// of PostGIS, as experiments show it. The chains are the leaves of a packed tree. For every leaf, in the order
    /// of the leaves, the tree is searched from the root for the leaves with intersecting boxes, and the leaf is
    /// compared with the found leaves that are after it in the order of the leaves. An error does not stop
    /// everything: it is noticed when a pair of chains is finished (so a later error of the pair replaces an earlier
    /// one), and it ends the search of the current leaf only. Every next leaf is still compared with the first leaf
    /// found for it, and an error found there replaces the previous one. Two rings that touch in two points end
    /// the searches the same way.
    void findIntersections()
    {
        buildChains();
        const size_t chain_count = chains.size();
        if (chain_count < 2)
            return;

        /// The bounding box of a monotone chain is the one of its ends.
        tree.build(chain_count, [&](size_t i) { return segmentBox(points[chains[i].start], points[chains[i].end]); });

        tree.forEachPair([&](Index leaf, Index other_leaf)
        {
            const Chain & chain = chains[tree.item(leaf)];
            const Chain & other = chains[tree.item(other_leaf)];
            computeOverlaps(chain.start, chain.end, other.start, other.end, chain.ring, other.ring);
            return invalid_code != ValidityError::None || has_double_touch;
        });
    }

    /// The pairs of segments of two chains that can intersect: the chains are halved while the bounding boxes
    /// of the halves intersect (`MonotoneChain.computeOverlaps` of JTS). The depth of the recursion is at most 64.
    void computeOverlaps(Index start0, Index end0, Index start1, Index end1, Index ring0, Index ring1) /// NOLINT(misc-no-recursion)
    {
        if (end0 - start0 == 1 && end1 - start1 == 1)
        {
            processIntersection(ring0, start0, ring1, start1);
            return;
        }

        if (!segmentBoxesIntersect(points[start0], points[end0], points[start1], points[end1]))
            return;

        /// Two chains that go along each other are halved down to all pairs of their segments. The four calls
        /// below are counted here, and not in each of them: most of them return at once.
        checkInterrupt(4);

        const Index mid0 = start0 + (end0 - start0) / 2;
        const Index mid1 = start1 + (end1 - start1) / 2;

        if (start0 < mid0)
        {
            if (start1 < mid1)
                computeOverlaps(start0, mid0, start1, mid1, ring0, ring1);
            if (mid1 < end1)
                computeOverlaps(start0, mid0, mid1, end1, ring0, ring1);
        }
        if (mid0 < end0)
        {
            if (start1 < mid1)
                computeOverlaps(mid0, end0, start1, mid1, ring0, ring1);
            if (mid1 < end1)
                computeOverlaps(mid0, end0, mid1, end1, ring0, ring1);
        }
    }

    void setInvalid(ValidityError code, const Point & location)
    {
        invalid_code = code;
        invalid_location = location;
    }

    /// The point before the start of a segment of a ring.
    [[nodiscard]] const Point & previousPoint(const RingInfo & ring, Index segment) const
    {
        return segment == ring.begin ? points[ring.end - 2] : points[segment - 1];
    }

    /// Two segments of rings, given by the positions of their first points
    /// (`PolygonIntersectionAnalyzer.processIntersections` of JTS).
    void processIntersection(Index ring_index0, Index segment0, Index ring_index1, Index segment1)
    {
        if (segment0 == segment1)
            return;

        const Point & p00 = points[segment0];
        const Point & p01 = points[segment0 + 1];
        const Point & p10 = points[segment1];
        const Point & p11 = points[segment1 + 1];

        if (!segmentBoxesIntersect(p00, p01, p10, p11))
            return;

        /// On which side of a segment the ends of the other one are.
        const int side_p_q1 = orientation(p00, p01, p10);
        const int side_p_q2 = orientation(p00, p01, p11);
        if ((side_p_q1 > 0 && side_p_q2 > 0) || (side_p_q1 < 0 && side_p_q2 < 0))
            return;

        const int side_q_p1 = orientation(p10, p11, p00);
        const int side_q_p2 = orientation(p10, p11, p01);
        if ((side_q_p1 > 0 && side_q_p2 > 0) || (side_q_p1 < 0 && side_q_p2 < 0))
            return;

        Point intersection;
        if (side_p_q1 == 0 && side_p_q2 == 0 && side_q_p1 == 0 && side_q_p2 == 0)
        {
            /// The segments are on one line.
            const bool q1_in_p = inSegmentBox(p00, p01, p10);
            const bool q2_in_p = inSegmentBox(p00, p01, p11);
            const bool p1_in_q = inSegmentBox(p10, p11, p00);
            const bool p2_in_q = inSegmentBox(p10, p11, p01);

            bool is_overlap = true;
            if (q1_in_p && q2_in_p)
                intersection = p10;
            else if (p1_in_q && p2_in_q)
                intersection = p00;
            else if (q1_in_p && p1_in_q)
            {
                intersection = p10;
                is_overlap = !(p10 == p00 && !q2_in_p && !p2_in_q);
            }
            else if (q1_in_p && p2_in_q)
            {
                intersection = p10;
                is_overlap = !(p10 == p01 && !q2_in_p && !p1_in_q);
            }
            else if (q2_in_p && p1_in_q)
            {
                intersection = p11;
                is_overlap = !(p11 == p00 && !q1_in_p && !p2_in_q);
            }
            else if (q2_in_p && p2_in_q)
            {
                intersection = p11;
                is_overlap = !(p11 == p01 && !q1_in_p && !p1_in_q);
            }
            else
                return;

            if (is_overlap)
            {
                setInvalid(ValidityError::SelfIntersection, intersection);
                return;
            }
        }
        else if (side_p_q1 != 0 && side_p_q2 != 0 && side_q_p1 != 0 && side_q_p2 != 0)
        {
            /// The segments cross in their interiors.
            setInvalid(ValidityError::SelfIntersection, crossingPoint(p00, p01, p10, p11));
            return;
        }
        else if (p00 == p10 || p00 == p11)
            intersection = p00;
        else if (p01 == p10 || p01 == p11)
            intersection = p01;
        else if (side_p_q1 == 0)
            intersection = p10;
        else if (side_p_q2 == 0)
            intersection = p11;
        else if (side_q_p1 == 0)
            intersection = p00;
        else
            intersection = p01;

        /// The only common point of the segments is an end of at least one of them.

        const bool is_same_ring = ring_index0 == ring_index1;
        const RingInfo & ring0 = rings[ring_index0];
        const RingInfo & ring1 = rings[ring_index1];

        if (is_same_ring)
        {
            /// Adjacent segments of a ring meet in their common end.
            const Index delta = segment0 > segment1 ? segment0 - segment1 : segment1 - segment0;
            if (delta <= 1 || delta >= ring0.end - ring0.begin - 2)
                return;

            if (!allow_inverted)
            {
                setInvalid(ValidityError::RingSelfIntersection, intersection);
                return;
            }
        }

        /// A node is examined once: for the two segments that start in it, or for the segment that starts in it
        /// and the one that passes through it.
        if (intersection == p01 || intersection == p11)
            return;

        const Point & e00 = intersection == p00 ? previousPoint(ring0, segment0) : p00;
        const Point & e10 = intersection == p10 ? previousPoint(ring1, segment1) : p10;

        if (isCrossing(intersection, e00, p01, e10, p11))
        {
            setInvalid(ValidityError::SelfIntersection, intersection);
            return;
        }

        if (is_same_ring && allow_inverted)
            self_nodes.push_back(SelfNode{ring_index0, intersection, e00, p01, e10});

        /// The node is the start of one of the segments.
        if (addTouch(ring_index0, ring_index1, intersection == p00 ? segment0 : segment1) && !is_same_ring)
        {
            has_double_touch = true;
            double_touch_location = intersection;
        }
    }


    /// The touches of rings.

    NO_SANITIZE_UNSIGNED_OVERFLOW static size_t touchHash(Index ring, Index other)
    {
        UInt64 key = (static_cast<UInt64>(ring) << 32) | other;
        key ^= key >> 33;
        key *= 0xff51afd7ed558ccdULL;
        key ^= key >> 33;
        return static_cast<size_t>(key);
    }

    /// The cell of the table for the pair of rings: the one that has the pair, or an empty one.
    [[nodiscard]] size_t touchCell(Index ring, Index other) const
    {
        const size_t mask = touch_table.size() - 1;
        size_t cell = touchHash(ring, other) & mask;
        while (touch_table[cell] != 0)
        {
            const Touch & touch = touches[touch_table[cell] - 1];
            if (touch.ring == ring && touch.other == other)
                break;
            cell = (cell + 1) & mask;
        }
        return cell;
    }

    /// Records that two rings of one polygon touch in the point `points[point]`. Returns true if they already touch
    /// in another point (then nothing is recorded). A ring can touch itself: it is recorded the same way.
    ///
    /// The touches are kept by the pair of rings, as in JTS: n rings with a common point have n * (n - 1) / 2 of them.
    bool addTouch(Index ring, Index other, Index point)
    {
        if (rings[ring].shell == none || rings[ring].shell != rings[other].shell)
            return false;

        if (ring > other)
            std::swap(ring, other);

        if (touch_table.empty())
            touch_table.resize(16, 0);
        else if ((touches.size() + 1) * 2 > touch_table.size())
        {
            assignWithInterrupt(touch_table, touch_table.size() * 2, 0);
            for (size_t i = 0; i < touches.size(); ++i)
            {
                checkInterruptAtStep(i);
                touch_table[touchCell(touches[i].ring, touches[i].other)] = static_cast<Index>(i + 1);
            }
        }

        const size_t cell = touchCell(ring, other);
        if (touch_table[cell] != 0)
            return !(points[touches[touch_table[cell] - 1].point] == points[point]);

        if (touches.size() >= max_touches)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many pairs of touching rings in a geometry for the validity check");

        touches.push_back(Touch{ring, other, point});
        touch_table[cell] = static_cast<Index>(touches.size());
        return false;
    }


    /// The location of points relative to rings.

    /** An index of the segments of consecutive rings for the query "which segments have this y in their range of y":
      * the segments are sorted by the lowest y, and `stab_max` is a balanced tree over them in the same array:
      * the element in the middle of a range holds the highest y of the segments of the range.
      * It is built for the rings that are asked about many points.
      */
    struct StabIndex
    {
        Index begin = none;
        Index end = none;
    };

    [[nodiscard]] Float64 lowY(Index segment) const { return std::min(points[segment].y, points[segment + 1].y); }
    [[nodiscard]] Float64 highY(Index segment) const { return std::max(points[segment].y, points[segment + 1].y); }

    Float64 fillStabMax(size_t begin, size_t end) /// NOLINT(misc-no-recursion)
    {
        if (begin >= end)
            return -std::numeric_limits<Float64>::infinity();
        const size_t mid = begin + (end - begin) / 2;
        /// Every element is the middle of one call.
        checkInterruptAtStep(mid);
        const Float64 res = std::max({highY(stab_segments[mid]), fillStabMax(begin, mid), fillStabMax(mid + 1, end)});
        stab_max[mid] = res;
        return res;
    }

    StabIndex buildStabIndex(Index first_ring, Index end_ring)
    {
        StabIndex index;
        index.begin = static_cast<Index>(stab_segments.size());
        for (Index ring = first_ring; ring < end_ring; ++ring)
        {
            checkInterrupt();
            for (Index segment = rings[ring].begin; segment + 1 < rings[ring].end; ++segment)
            {
                checkInterruptAtStep(segment);
                stab_segments.push_back(segment);
            }
            /// The points of a ring that is shorter than the period of the looks.
            checkInterruptAfterPass(rings[ring].end - rings[ring].begin);
        }
        index.end = static_cast<Index>(stab_segments.size());

        interruptibleSort(stab_segments.begin() + index.begin, stab_segments.end(), [&](Index a, Index b)
        {
            const Float64 low_a = lowY(a);
            const Float64 low_b = lowY(b);
            return low_a < low_b || (low_a == low_b && a < b);
        });

        resizeWithInterrupt(stab_max, stab_segments.size());
        fillStabMax(index.begin, index.end);
        return index;
    }

    /// Calls `f(segment)` for every segment of the index whose range of y contains `y`.
    template <typename F>
    void stab(size_t begin, size_t end, Float64 y, F && f) const /// NOLINT(misc-no-recursion)
    {
        while (begin < end)
        {
            /// The line of a point can go through the ranges of most of the segments.
            checkInterrupt();
            const size_t mid = begin + (end - begin) / 2;
            if (stab_max[mid] < y)
                return;
            stab(begin, mid, y, f);
            const Index segment = stab_segments[mid];
            if (lowY(segment) > y)
                return;
            if (highY(segment) >= y)
                f(segment);
            begin = mid + 1;
        }
    }

    /// The index of the rings, if they are worth it: they have many segments and were already asked several times.
    template <typename Owner>
    StabIndex stabIndexOf(Owner & owner, Index first_ring, Index end_ring)
    {
        constexpr size_t min_segments = 32;
        constexpr UInt32 queries_without_index = 4;

        if (owner.stab_begin == none)
        {
            const size_t segment_count = rings[end_ring - 1].end - rings[first_ring].begin;
            if (segment_count < min_segments)
                return {};
            ++owner.query_count;
            if (owner.query_count <= queries_without_index)
                return {};
            owner.stab_begin = buildStabIndex(first_ring, end_ring).begin;
        }

        /// The index has as many elements as the rings have segments.
        size_t segment_count = 0;
        for (Index ring = first_ring; ring < end_ring; ++ring)
            segment_count += rings[ring].end - rings[ring].begin - 1;
        /// It is done for every point that is located, and a polygon can have millions of holes.
        checkInterruptAfterPass(end_ring - first_ring);
        return StabIndex{owner.stab_begin, static_cast<Index>(owner.stab_begin + segment_count)};
    }

    /// The location of a point relative to the rings by the rule of odd and even: 1 - inside, 0 - on a ring, -1 - outside.
    [[nodiscard]] int locate(const Point & point, Index first_ring, Index end_ring, const StabIndex & index) const
    {
        RayCrossingCounter counter(point);
        if (index.begin != none)
        {
            stab(index.begin, index.end, point.y, [&](Index segment) { counter.countSegment(points[segment + 1], points[segment]); });
            return counter.location();
        }

        for (Index ring = first_ring; ring < end_ring; ++ring)
        {
            checkInterruptAtStep(ring);
            if (!coveredBy(point, rings[ring].box))
                continue;
            checkInterrupt(rings[ring].end - rings[ring].begin);
            for (Index segment = rings[ring].begin; segment + 1 < rings[ring].end; ++segment)
            {
                /// The segments are counted above, but a ring of millions of points is a long loop by itself.
                checkInterruptAtStep(segment);
                counter.countSegment(points[segment + 1], points[segment]);
                if (counter.is_on_segment)
                    return 0;
            }
        }
        return counter.location();
    }

    int locateInRing(const Point & point, Index ring)
    {
        return locate(point, ring, ring + 1, stabIndexOf(rings[ring], ring, ring + 1));
    }

    int locateInPolygon(const Point & point, Index polygon_index)
    {
        PolygonInfo & polygon = polygons[polygon_index];
        /// A polygon of one ring uses the index of the ring.
        if (polygon.end_ring - polygon.first_ring == 1)
            return locateInRing(point, polygon.first_ring);
        return locate(point, polygon.first_ring, polygon.end_ring, stabIndexOf(polygon, polygon.first_ring, polygon.end_ring));
    }

    static bool isOnSegment(const Point & point, const Point & a, const Point & b)
    {
        return inSegmentBox(a, b, point) && (point == a || orientation(a, b, point) == 0);
    }

    /// The first segment of the ring that contains the point, which is on the ring.
    Index firstSegmentWith(const Point & point, Index ring_index)
    {
        const RingInfo & ring = rings[ring_index];
        const StabIndex index = stabIndexOf(rings[ring_index], ring_index, ring_index + 1);
        if (index.begin != none)
        {
            Index res = none;
            stab(index.begin, index.end, point.y, [&](Index segment)
            {
                if (segment < res && isOnSegment(point, points[segment], points[segment + 1]))
                    res = segment;
            });
            return res;
        }

        checkInterrupt(ring.end - ring.begin);
        for (Index segment = ring.begin; segment + 1 < ring.end; ++segment)
        {
            checkInterruptAtStep(segment);
            if (isOnSegment(point, points[segment], points[segment + 1]))
                return segment;
        }
        return none;
    }

    /// Whether the ring `test` is inside the ring `target`, if they do not cross (`PolygonTopologyAnalyzer.isRingNested`
    /// of JTS): by the first point of the ring; if it is on the target ring, by the direction of its first segment
    /// relative to the corner of the target ring in that point.
    bool isRingNested(Index test, Index target)
    {
        const Point & start = points[rings[test].begin];
        const int location = locateInRing(start, target);
        if (location != 0)
            return location > 0;

        const Point & next = points[rings[test].begin + 1];
        RingInfo & ring = rings[target];

        Index segment = firstSegmentWith(start, target);
        if (segment == none)
            return false;
        /// The node is the start of the next segment, or it is inside the segment.
        if (start == points[segment + 1])
            ++segment;

        const Point * ring_previous = &points[segment];
        if (start == *ring_previous)
            ring_previous = &previousPoint(ring, segment);
        const Point * ring_next = &points[segment + 1];

        /// The corner must have the interior of the ring on its right.
        if (isRingCounterclockwise(ring))
            std::swap(ring_previous, ring_next);
        return isInteriorSegment(start, *ring_previous, *ring_next, next);
    }


    /// The other checks.

    bool checkHolesInShell(const PolygonInfo & polygon, ValidityResult & res)
    {
        if (polygon.end_part - polygon.first_part <= 1)
            return true;

        if (geometry.parts[polygon.first_part].size == 0)
        {
            /// There is no exterior ring: every hole is outside of it.
            for (Index part = polygon.first_part + 1; part < polygon.end_part; ++part)
            {
                checkInterruptAtStep(part);
                if (geometry.parts[part].size != 0)
                {
                    res = error(ValidityError::HoleOutsideShell, geometry.parts[part].data[0]);
                    return false;
                }
            }
            return true;
        }

        const Index shell = polygon.first_ring;
        for (Index hole = shell + 1; hole < polygon.end_ring; ++hole)
        {
            checkInterrupt();
            /// The rings do not cross, so the hole is inside or outside as a whole.
            if (!boxCovers(rings[shell].box, rings[hole].box) || !isRingNested(hole, shell))
            {
                res = error(ValidityError::HoleOutsideShell, points[rings[hole].begin]);
                return false;
            }
        }
        return true;
    }

    bool checkHolesNotNested(const PolygonInfo & polygon, ValidityResult & res)
    {
        if (polygon.end_ring - polygon.first_ring <= 2)
            return true;

        const Index first_hole = polygon.first_ring + 1;
        tree.build(polygon.end_ring - first_hole, [&](size_t i) { return rings[first_hole + i].box; });

        for (Index hole = first_hole; hole < polygon.end_ring; ++hole)
        {
            const bool is_nested = tree.query(rings[hole].box, [&](Index item)
            {
                const Index other = first_hole + item;
                return other != hole && boxCovers(rings[other].box, rings[hole].box) && isRingNested(hole, other);
            });

            if (is_nested)
            {
                res = error(ValidityError::NestedHoles, points[rings[hole].begin]);
                return false;
            }
        }
        return true;
    }

    /// No polygon is inside another one, unless it is in its hole (`IndexedNestedPolygonTester` of JTS).
    bool checkShellsNotNested(ValidityResult & res)
    {
        if (polygons.size() <= 1)
            return true;

        /// The polygons that have points.
        candidates.clear();
        for (size_t i = 0; i < polygons.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (polygons[i].end_ring != polygons[i].first_ring)
                candidates.push_back(static_cast<Index>(i));
        }
        if (candidates.size() <= 1)
            return true;

        tree.build(candidates.size(), [&](size_t i) { return rings[polygons[candidates[i]].first_ring].box; });

        for (const Index polygon_index : candidates)
        {
            const Index shell = polygons[polygon_index].first_ring;
            Point nested_point;
            const bool is_nested = tree.query(rings[shell].box, [&](Index item)
            {
                const Index outer_index = candidates[item];
                if (outer_index == polygon_index)
                    return false;
                const PolygonInfo & outer = polygons[outer_index];
                if (!boxCovers(rings[outer.first_ring].box, rings[shell].box))
                    return false;
                return findNestedPoint(shell, outer_index, nested_point);
            });

            if (is_nested)
            {
                res = error(ValidityError::NestedShells, nested_point);
                return false;
            }
        }
        return true;
    }

    /// Whether the exterior ring `shell` of a polygon is inside the polygon `outer_index` and not in its hole;
    /// `nested_point` is a point of the ring that shows it.
    bool findNestedPoint(Index shell, Index outer_index, Point & nested_point)
    {
        const PolygonInfo & outer = polygons[outer_index];

        /// The first two points of the ring as it is in the geometry: the second one can repeat the first one.
        const Part & part = geometry.parts[rings[shell].part];
        const Point & point0 = part.data[0];
        const int location0 = locateInPolygon(point0, outer_index);
        if (location0 < 0)
            return false;
        if (location0 > 0)
        {
            nested_point = point0;
            return true;
        }

        const Point & point1 = part.data[1];
        const int location1 = locateInPolygon(point1, outer_index);
        if (location1 < 0)
            return false;
        if (location1 > 0)
        {
            nested_point = point1;
            return true;
        }

        /// Both points are on the boundary of the polygon: look at the direction of the first segment.
        if (!isRingNested(shell, outer.first_ring))
            return false;

        for (Index hole = outer.first_ring + 1; hole < outer.end_ring; ++hole)
        {
            /// A hole is a step: it is done for every polygon inside the box of this one.
            checkInterrupt();
            if (boxCovers(rings[hole].box, rings[shell].box) && isRingNested(shell, hole))
                return false;
        }

        nested_point = point0;
        return true;
    }

    ValidityResult checkInteriorConnected()
    {
        /// Two rings that touch in two points cut off what is between them.
        if (has_double_touch)
            return error(ValidityError::DisconnectedInterior, double_touch_location);

        if (allow_inverted)
        {
            /// A ring that touches itself must have the cut-off part outside of the polygon.
            /// The rings are examined in their order, and the nodes of a ring in the order they were found.
            resizeWithInterrupt(node_order, self_nodes.size());
            forEachIndexWithInterrupt(0, node_order.size(), [&](size_t i) { node_order[i] = static_cast<Index>(i); });
            interruptibleSort(node_order.begin(), node_order.end(), [&](Index a, Index b)
            {
                return self_nodes[a].ring < self_nodes[b].ring || (self_nodes[a].ring == self_nodes[b].ring && a < b);
            });

            for (const Index i : node_order)
            {
                checkInterrupt();
                const SelfNode & node = self_nodes[i];
                RingInfo & ring = rings[node.ring];
                const bool is_interior_on_right = (ring.id < 0) != isRingCounterclockwise(ring);
                const bool is_interior_segment = isInteriorSegment(node.node, node.e00, node.e01, node.e10);
                const bool is_exterior = is_interior_on_right ? !is_interior_segment : is_interior_segment;
                if (!is_exterior)
                    return error(ValidityError::DisconnectedInterior, node.node);
            }
        }

        Point cycle_location;
        if (findHoleCycle(cycle_location))
            return error(ValidityError::DisconnectedInterior, cycle_location);
        return {};
    }

    /// The rings that touch each other must not form a cycle (`PolygonRing.findHoleCycleLocation` of JTS):
    /// the graph of the rings with the touches as its edges is a forest, if the touches in one point are counted once.
    bool findHoleCycle(Point & location)
    {
        if (touches.empty())
            return false;

        /// The touches of every ring, `links[first_link[ring]] ... links[first_link[ring + 1] - 1]`,
        /// in the order of the other ring (as the map of the touches of a ring is in JTS).
        assignWithInterrupt(first_link, rings.size() + 1, 0);
        for (size_t i = 0; i < touches.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Touch & touch = touches[i];
            ++first_link[touch.ring + 1];
            if (touch.ring != touch.other)
                ++first_link[touch.other + 1];
        }
        for (size_t i = 1; i < first_link.size(); ++i)
        {
            checkInterruptAtStep(i);
            first_link[i] += first_link[i - 1];
        }

        resizeWithInterrupt(links, first_link.back());
        next_link.assign(first_link.begin(), first_link.end() - 1);
        checkInterruptAfterPass(next_link.size());
        for (size_t i = 0; i < touches.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Touch & touch = touches[i];
            links[next_link[touch.ring]] = Link{touch.other, static_cast<Index>(i)};
            ++next_link[touch.ring];
            if (touch.ring != touch.other)
            {
                links[next_link[touch.other]] = Link{touch.ring, static_cast<Index>(i)};
                ++next_link[touch.other];
            }
        }
        /// A ring has one touch with another ring, so the order is total: no two links of a ring are equivalent,
        /// and the order does not depend on how the sort is done. One ring can touch millions of other rings.
        for (size_t ring = 0; ring < rings.size(); ++ring)
        {
            checkInterruptAtStep(ring);
            interruptibleSort(links.begin() + first_link[ring], links.begin() + first_link[ring + 1],
                [](const Link & a, const Link & b) { return a.other < b.other; });
        }

        auto point_of = [&](Index link) -> const Point & { return points[touches[links[link].touch].point]; };

        assignWithInterrupt(root, rings.size(), none);

        for (size_t ring = 0; ring < rings.size(); ++ring)
        {
            checkInterruptAtStep(ring);
            if (rings[ring].shell == none || root[ring] != none)
                continue;
            root[ring] = static_cast<Index>(ring);

            stack.clear();
            for (Index link = first_link[ring]; link < first_link[ring + 1]; ++link)
            {
                root[links[link].other] = static_cast<Index>(ring);
                stack.push_back(link);
            }

            while (!stack.empty())
            {
                const Index entry = stack.back();
                stack.pop_back();
                const Index current = links[entry].other;
                const Point & entry_point = point_of(entry);
                /// The links of the ring are the steps.
                checkInterrupt(1 + first_link[current + 1] - first_link[current]);

                for (Index link = first_link[current]; link < first_link[current + 1]; ++link)
                {
                    /// The rings that touch in the point of the entry are already seen from the previous ring.
                    if (point_of(link) == entry_point)
                        continue;

                    const Index other = links[link].other;
                    if (root[other] == ring)
                    {
                        location = point_of(link);
                        return true;
                    }
                    root[other] = static_cast<Index>(ring);
                    stack.push_back(link);
                }
            }
        }
        return false;
    }
};


ValidityResult checkPoints(PointsView points)
{
    for (size_t i = 0; i < points.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (!isFinite(points[i]))
            return ValidityResult{false, ValidityError::InvalidCoordinate, points[i]};
    }
    return {};
}

ValidityResult checkLine(PointsView line)
{
    if (line.empty())
        return {};

    ValidityResult res = checkPoints(line);
    if (!res.valid)
        return res;

    /// At least two different points.
    for (size_t i = 1; i < line.size(); ++i)
    {
        /// A line can be millions of equal points.
        checkInterruptAtStep(i);
        if (!(line[i] == line[i - 1]))
            return {};
    }
    return ValidityResult{false, ValidityError::TooFewPoints, line[0]};
}

void appendCoordinate(String & out, Float64 value)
{
    fmt::format_to(std::back_inserter(out), "{:.15g}", value);
}

/// `checker` is the one of a workspace, or nullptr.
ValidityResult checkAsItIs(PolygonalChecker * checker, const GeometryView & geometry, bool allow_self_touching_ring_forming_hole)
{
    switch (geometry.dimension)
    {
        case Dimension::Pointlike:
        {
            for (const Part & part : geometry.parts)
            {
                /// A part is a step, and the points of a part that is shorter than the period of the looks
                /// are counted after it: there can be thousands of parts of thousands of points.
                checkInterrupt();
                ValidityResult res = checkPoints(part.points());
                if (!res.valid)
                    return res;
                checkInterruptAfterPass(part.size);
            }
            return {};
        }
        case Dimension::Linear:
        {
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                ValidityResult res = checkLine(part.points());
                if (!res.valid)
                    return res;
                checkInterruptAfterPass(part.size);
            }
            return {};
        }
        case Dimension::Areal:
        {
            if (isEmpty(geometry))
                return {};
            if (checker)
                return checker->check(geometry, allow_self_touching_ring_forming_hole);
            PolygonalChecker own_checker;
            return own_checker.check(geometry, allow_self_touching_ring_forming_hole);
        }
    }
    return {};
}

ValidityResult checkWith(PolygonalChecker * checker, const GeometryView & geometry, bool allow_self_touching_ring_forming_hole)
{
    /// Only an area is checked with products of coordinates. The side of a segment that a point is on is the sign
    /// of a difference of products of two coordinates, and the location of an error can be a crossing of two segments,
    /// which is made of products of three. With coordinates of extreme magnitudes the products are not numbers,
    /// or are zeros, and a crossing is not seen at all: such a geometry is checked with the coordinates moved to
    /// the usual ones, and the location is moved back (`TopologyScaling.h`). A geometry that looks valid as it is
    /// is checked this way too, so the magnitude is looked at before the check, not after an error.
    if (geometry.dimension == Dimension::Areal)
    {
        if (const int shift = TopologyDetail::extremeShift(TopologyDetail::magnitudeOf(geometry)); shift != 0) [[unlikely]]
        {
            const TopologyDetail::ShiftedGeometry shifted(geometry, shift);
            ValidityResult res = checkAsItIs(checker, shifted.view, allow_self_touching_ring_forming_hole);
            if (!res.valid)
                res.location
                    = Point(TopologyDetail::shiftCoordinate(res.location.x, -shift), TopologyDetail::shiftCoordinate(res.location.y, -shift));
            return res;
        }
    }

    return checkAsItIs(checker, geometry, allow_self_touching_ring_forming_hole);
}

}


std::string_view validityErrorText(ValidityError error)
{
    switch (error)
    {
        case ValidityError::None: return "Valid Geometry";
        case ValidityError::HoleOutsideShell: return "Hole lies outside shell";
        case ValidityError::NestedHoles: return "Holes are nested";
        case ValidityError::DisconnectedInterior: return "Interior is disconnected";
        case ValidityError::SelfIntersection: return "Self-intersection";
        case ValidityError::RingSelfIntersection: return "Ring Self-intersection";
        case ValidityError::NestedShells: return "Nested shells";
        case ValidityError::DuplicateRings: return "Duplicate Rings";
        case ValidityError::TooFewPoints: return "Too few points in geometry component";
        case ValidityError::InvalidCoordinate: return "Invalid Coordinate";
        case ValidityError::RingNotClosed: return "Ring is not closed";
    }
    return "";
}

struct ValidityWorkspace::Impl
{
    PolygonalChecker checker;
};

ValidityWorkspace::ValidityWorkspace() : impl(std::make_unique<Impl>()) {}
ValidityWorkspace::~ValidityWorkspace() = default;

ValidityResult checkValidity(const GeometryView & geometry, bool allow_self_touching_ring_forming_hole)
{
    return checkWith(nullptr, geometry, allow_self_touching_ring_forming_hole);
}

ValidityResult checkValidity(const GeometryView & geometry, bool allow_self_touching_ring_forming_hole, ValidityWorkspace & workspace)
{
    return checkWith(&workspace.get().checker, geometry, allow_self_touching_ring_forming_hole);
}

void writeValidityReason(const ValidityResult & validity, String & result)
{
    result.clear();
    result += validityErrorText(validity.error);
    if (!validity.valid)
    {
        result += '[';
        appendCoordinate(result, validity.location.x);
        result += ' ';
        appendCoordinate(result, validity.location.y);
        result += ']';
    }
}

bool isValidOGC(const GeometryView & geometry)
{
    return checkValidity(geometry, false).valid;
}

bool isValidOGC(const GeometryView & geometry, Int64 flags)
{
    return checkValidity(geometry, (flags & 1) != 0).valid;
}

void isValidReason(const GeometryView & geometry, String & result)
{
    writeValidityReason(checkValidity(geometry, false), result);
}

void isValidReason(const GeometryView & geometry, Int64 flags, String & result)
{
    result.clear();
    result += validityErrorText(checkValidity(geometry, (flags & 1) != 0).error);
}

bool isValidDetailReason(const GeometryView & geometry, Int64 flags, String & result)
{
    result.clear();
    const ValidityResult res = checkValidity(geometry, (flags & 1) != 0);
    if (res.valid)
        return false;
    result += validityErrorText(res.error);
    return true;
}

bool isValidDetailLocation(const GeometryView & geometry, Int64 flags, Point & result)
{
    const ValidityResult res = checkValidity(geometry, (flags & 1) != 0);
    if (res.valid)
        return false;
    result = res.location;
    return true;
}

}

}
