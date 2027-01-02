#include <Common/Geometry/Clustering.h>

#include <Common/Exception.h>
#include <Common/Geometry/Centroid.h>
#include <Common/Geometry/DistanceOps.h>
#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/Relation.h>
#include <Common/Geometry/TopologyScaling.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <memory>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace Geo
{

namespace
{

constexpr UInt32 none = std::numeric_limits<UInt32>::max();

/// What makes two geometries neighbours.
enum class Proximity : UInt8
{
    /// The distance between them is not greater than `eps`.
    WithinDistance,
    /// They have a common point.
    Intersects,
};

inline Float64 pointDistance(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return std::sqrt(dx * dx + dy * dy);
}

/// The least distance between a point of one box and a point of the other one.
/// For two boxes that are points it is `pointDistance` bit for bit.
inline Float64 minBoxDistance(const Box & a, const Box & b)
{
    const Float64 dx = std::max({0.0, a.min_corner.x - b.max_corner.x, b.min_corner.x - a.max_corner.x});
    const Float64 dy = std::max({0.0, a.min_corner.y - b.max_corner.y, b.min_corner.y - a.max_corner.y});
    return std::sqrt(dx * dx + dy * dy);
}

/// The greatest distance between a point of one box and a point of the other one.
/// Every operation of `pointDistance` is monotonic, so no pair of points of the boxes has a greater `pointDistance`.
inline Float64 maxBoxDistance(const Box & a, const Box & b)
{
    const Float64 dx = std::max(a.max_corner.x - b.min_corner.x, b.max_corner.x - a.min_corner.x);
    const Float64 dy = std::max(a.max_corner.y - b.min_corner.y, b.max_corner.y - a.min_corner.y);
    return std::sqrt(dx * dx + dy * dy);
}

/// The largest absolute value of a coordinate of a box.
inline Float64 magnitudeOfBox(const Box & box)
{
    return std::max({std::abs(box.min_corner.x), std::abs(box.max_corner.x), std::abs(box.min_corner.y), std::abs(box.max_corner.y)});
}

/// A geometry with points.
struct Element
{
    /// The bounding box of all its points.
    Box box;
    /// The geometry in the form the predicates of geometries take: the parts that have points, the rings closed.
    GeometryView view;
    /// The number of its points.
    size_t point_count = 0;
    /// Its place in the array of the geometries.
    UInt32 position = 0;
    /// All its points are one point, `box.min_corner`: it is compared as a point, whatever its type is.
    bool is_point = false;
};

/// The geometries that have points, in the order of the array, with what the search of the neighbours needs.
class Elements
{
public:
    explicit Elements(std::span<const GeometryView> geometries)
    {
        /// The first pass finds how much memory the lists of parts and the rings that must be closed take:
        /// the views point to this memory, so it must not move.
        size_t part_count = 0;
        size_t closed_point_count = 0;
        size_t element_count = 0;
        for (const GeometryView & geometry : geometries)
        {
            checkInterrupt();
            if (isEmpty(geometry))
                continue;
            ++element_count;
            forEachRing(geometry, [&](const Part & part, bool)
            {
                ++part_count;
                if (isOpenRing(geometry, part))
                    closed_point_count += part.size + 1;
            });
        }

        elements.reserve(element_count);
        parts.reserve(part_count);
        closed_points.reserve(closed_point_count);

        for (size_t position = 0; position < geometries.size(); ++position)
        {
            checkInterruptAtStep(position);
            const GeometryView & geometry = geometries[position];
            if (isEmpty(geometry))
                continue;

            Element element;
            element.position = static_cast<UInt32>(position);
            checkInterrupt(geometry.parts.size() + 1);

            const size_t parts_begin = parts.size();
            bool has_box = false;
            forEachRing(geometry, [&](const Part & part, bool is_exterior)
            {
                forEachWithInterrupt(part.points(), [&](const Point & point)
                {
                    if (has_box)
                        expandBox(element.box, point);
                    else
                        element.box = Box(point, point);
                    has_box = true;
                });

                /// The rings stay in their orientation and start from their first points, as the geometry is given:
                /// the distance of PostGIS between polygons that are not valid depends on the first points of their rings.
                Part prepared = part;
                if (geometry.dimension == Dimension::Areal)
                    prepared.starts_polygon = is_exterior;
                if (isOpenRing(geometry, part))
                {
                    /// The memory is reserved: the points do not move.
                    const size_t begin = closed_points.size();
                    appendWithInterrupt(closed_points, part.data, part.data + part.size);
                    closed_points.push_back(part.data[0]);
                    prepared.data = closed_points.data() + begin;
                    prepared.size = closed_points.size() - begin;
                }
                element.point_count += prepared.size;
                parts.push_back(prepared);
            });

            /// Nothing but holes of polygons without exterior rings: it is an empty geometry.
            if (parts.size() == parts_begin)
                continue;

            element.is_point = element.box.min_corner == element.box.max_corner;
            element.view.dimension = geometry.dimension;
            element.view.type = geometry.type;
            element.view.parts = std::span<const Part>(parts.data() + parts_begin, parts.size() - parts_begin);
            elements.push_back(element);
        }
    }

    [[nodiscard]] size_t size() const { return elements.size(); }
    [[nodiscard]] const Element & operator[](size_t index) const { return elements[index]; }

    /// Whether the largest coordinate of a geometry is outside of the usual magnitudes (`TopologyScaling.h`).
    [[nodiscard]] bool hasUnusualMagnitudes() const
    {
        Float64 largest = 0;
        Float64 least = std::numeric_limits<Float64>::infinity();
        forEachWithInterrupt(elements, [&](const Element & element)
        {
            const Float64 magnitude = magnitudeOfBox(element.box);
            largest = std::max(largest, magnitude);
            /// A geometry in the point (0, 0) is of every magnitude.
            if (magnitude > 0)
                least = std::min(least, magnitude);
        });
        return TopologyDetail::extremeShiftOfTwo(largest) != 0 || TopologyDetail::extremeShiftOfTwo(least) != 0;
    }

private:
    Vector<Element> elements;
    Vector<Part> parts;
    Vector<Point> closed_points;

    /// A ring whose last point is not its first one.
    static bool isOpenRing(const GeometryView & geometry, const Part & part)
    {
        return geometry.dimension == Dimension::Areal && !(part.data[0] == part.data[part.size - 1]);
    }

    static void expandBox(Box & box, const Point & point)
    {
        box.min_corner.x = std::min(box.min_corner.x, point.x);
        box.min_corner.y = std::min(box.min_corner.y, point.y);
        box.max_corner.x = std::max(box.max_corner.x, point.x);
        box.max_corner.y = std::max(box.max_corner.y, point.y);
    }

    /// Calls `f(part, is_exterior)` for every part that has points. A polygon whose exterior ring has no points is skipped
    /// with its holes.
    template <typename F>
    static void forEachRing(const GeometryView & geometry, F && f)
    {
        bool skip_holes = false;
        for (const Part & part : geometry.parts)
        {
            checkInterrupt();
            const bool is_exterior = geometry.dimension != Dimension::Areal || part.starts_polygon;
            if (is_exterior)
                skip_holes = part.size == 0;
            if (part.size == 0 || skip_holes)
                continue;
            f(part, is_exterior);
        }
    }
};

/// `std::nth_element` with looks at the query: the median of millions of geometries is found in passes over all of them,
/// and a look in the comparison is not the way (see `interruptibleSort`). The range is divided around pivots, as
/// `interruptibleSort` does it, until what is left is small enough for `std::nth_element` without a look.
/// No two elements must be equivalent: then the elements before the place and after it are the same sets of elements
/// as after `std::nth_element`, in another order.
template <typename Iterator, typename Less>
void selectWithInterrupt(Iterator begin, Iterator nth, Iterator end, Less less)
{
    constexpr std::ptrdiff_t max_part_size = 1 << 15;

    /// The median of three elements divides badly again and again only for special orders of the elements.
    /// Then the rest is left to `std::nth_element`.
    int passes_left = 2 * std::bit_width(static_cast<size_t>(end - begin));

    while (end - begin > max_part_size && passes_left > 0)
    {
        --passes_left;

        const std::ptrdiff_t size = end - begin;
        const auto & a = *(begin + size / 4);
        const auto & b = *(begin + size / 2);
        const auto & c = *(begin + size / 4 * 3);
        /// A copy: the elements are moved.
        const auto pivot = less(a, b) ? (less(b, c) ? b : (less(a, c) ? c : a)) : (less(a, c) ? a : (less(b, c) ? c : b));

        /// One of the three elements is less than the pivot and the pivot is not, so both parts have elements.
        const Iterator less_end = interruptiblePartition(begin, end, [&](const auto & element) { return less(element, pivot); });
        if (less_end == begin || less_end == end)
            break;
        if (nth < less_end)
            end = less_end;
        else
            begin = less_end;
    }

    std::nth_element(begin, nth, end, less);
    checkInterruptAfterPass(static_cast<size_t>(end - begin));
}

/// The search of the neighbours of the geometries and the clusters of the neighbours.
///
/// The bounding boxes of the geometries are in a binary tree: a node is split in two halves by the median of the centres
/// of the boxes along the longer side of the node. A search goes down only into the nodes whose box is near enough to
/// the box of the geometry. If the geometry and everything in a node are single points and the box of the node is within
/// the distance in all its points, the node is taken as a whole: nothing in it is compared. So a set of points that
/// are close to each other (or the same point repeated many times) does not take quadratic time, and the result is
/// still what the comparison of every pair gives.
class NeighbourClustering
{
public:
    /// `pairs_in_own_units_`: see `clusterIntersecting`.
    NeighbourClustering(const Elements & elements_, Float64 eps_, Proximity proximity_, bool pairs_in_own_units_ = false)
        : elements(elements_), eps(eps_), proximity(proximity_), pairs_in_own_units(pairs_in_own_units_)
    {
        const size_t count = elements.size();
        order.resize(count);
        forEachIndexWithInterrupt(0, count, [&](size_t i) { order[i] = static_cast<UInt32>(i); });

        parent.resize(count);
        forEachIndexWithInterrupt(0, count, [&](size_t i) { parent[i] = static_cast<UInt32>(i); });

        if (count != 0)
        {
            nodes.reserve(2 * (count / leaf_size + 1));
            build(0, static_cast<UInt32>(count));
        }
    }

    /// Writes the numbers of the clusters of the geometries: `clusters` has -1 for every geometry of the array.
    void run(size_t min_points, Vector<Int64> & clusters)
    {
        const size_t count = elements.size();
        if (count == 0)
            return;

        /// Nothing is within a distance that is not a number.
        const bool has_neighbours = !std::isnan(eps);

        /// The core geometries.
        assignWithInterrupt(is_core, count, min_points <= 1);
        if (min_points > 1 && has_neighbours)
        {
            for (size_t i = 0; i < count; ++i)
            {
                size_t neighbours = 0;
                countNear(0, static_cast<UInt32>(i), min_points, neighbours);
                is_core[i] = neighbours >= min_points;
            }
        }

        /// The clusters of the core geometries.
        prepareNodes();
        if (has_neighbours)
        {
            for (size_t i = 0; i < count; ++i)
            {
                checkInterruptAtStep(i);
                if (is_core[i])
                    uniteNear(0, static_cast<UInt32>(i));
            }
        }

        /// A geometry that is not a core one is in the cluster of the first core geometry near it.
        /// The clusters are numbered in the order of their first geometries.
        Vector<Int64> numbers(count, -1);
        checkInterruptAfterPass(count);
        Int64 next_number = 0;
        for (size_t i = 0; i < count; ++i)
        {
            checkInterruptAtStep(i);
            UInt32 core = static_cast<UInt32>(i);
            if (!is_core[i])
            {
                core = none;
                if (has_neighbours)
                    findFirstCore(0, static_cast<UInt32>(i), core);
                if (core == none)
                    continue;
            }

            const UInt32 root = find(core);
            if (numbers[root] < 0)
            {
                numbers[root] = next_number;
                ++next_number;
            }
            clusters[elements[i].position] = numbers[root];
        }
    }

private:
    static constexpr UInt32 leaf_size = 8;

    struct Node
    {
        Box box;
        /// The geometries of the node are `order[begin .. end)`.
        UInt32 begin = 0;
        UInt32 end = 0;
        /// The halves of the node, or `none` if it is a leaf.
        UInt32 left = none;
        UInt32 right = none;
        /// A core geometry of the node, or `none` if it has no core geometries.
        UInt32 representative = none;
        /// The first core geometry of the node.
        UInt32 first_core = none;
        /// Every geometry of the node is a single point.
        bool all_points = false;
        /// All core geometries of the node are known to be in one cluster.
        bool united = false;
    };

    const Elements & elements;
    const Float64 eps;
    const Proximity proximity;
    const bool pairs_in_own_units;
    mutable TopologyDetail::ShiftedGeometries shifted_pair;

    Vector<UInt32> order;
    Vector<Node> nodes;
    Vector<UInt8> is_core;
    /// The clusters as a forest: the cluster of a geometry is the root of its tree.
    Vector<UInt32> parent;

    /// The two predicates of geometries that the clustering is built on (for geometries that are not single points)
    /// are the ones of `ST_Intersects` and `ST_DWithin`: `Relation::test` and `isWithinDistance`. `areNear` is the only
    /// place that calls them. The objects below are their memory, kept from one comparison to the next one.
    mutable RelationWorkspace relation_workspace;
    mutable PreparedDistance distance_search;

    /// A geometry of that many points is prepared when it is compared for the first time: it is copied, and when it has
    /// been compared a few times, the predicates build its indexes. So a large polygon and thousands of small geometries
    /// around it do not take the time of the product of their sizes. By the place of the geometry; empty until needed.
    static constexpr size_t min_points_to_prepare = 64;
    mutable Vector<std::unique_ptr<PreparedRelation>> prepared_relations;
    mutable Vector<std::unique_ptr<PreparedDistance>> prepared_distances;

    UInt32 build(UInt32 begin, UInt32 end)
    {
        const UInt32 id = static_cast<UInt32>(nodes.size());
        growIfFullWithInterrupt(nodes);
        nodes.emplace_back();
        checkInterrupt(end - begin);

        Box box = elements[order[begin]].box;
        bool all_points = true;
        /// The box of the doubled centres of the boxes.
        Float64 min_x = std::numeric_limits<Float64>::infinity();
        Float64 max_x = -min_x;
        Float64 min_y = min_x;
        Float64 max_y = -min_x;
        for (UInt32 i = begin; i < end; ++i)
        {
            checkInterruptAtStep(i - begin);
            const Element & element = elements[order[i]];
            box.min_corner.x = std::min(box.min_corner.x, element.box.min_corner.x);
            box.min_corner.y = std::min(box.min_corner.y, element.box.min_corner.y);
            box.max_corner.x = std::max(box.max_corner.x, element.box.max_corner.x);
            box.max_corner.y = std::max(box.max_corner.y, element.box.max_corner.y);
            all_points &= element.is_point;

            const Float64 x = element.box.min_corner.x + element.box.max_corner.x;
            const Float64 y = element.box.min_corner.y + element.box.max_corner.y;
            min_x = std::min(min_x, x);
            max_x = std::max(max_x, x);
            min_y = std::min(min_y, y);
            max_y = std::max(max_y, y);
        }

        UInt32 left = none;
        UInt32 right = none;
        if (end - begin > leaf_size)
        {
            const UInt32 middle = begin + (end - begin) / 2;
            const bool by_x = max_x - min_x >= max_y - min_y;
            selectWithInterrupt(order.begin() + begin, order.begin() + middle, order.begin() + end, [&](UInt32 a, UInt32 b)
            {
                const Box & box_a = elements[a].box;
                const Box & box_b = elements[b].box;
                const Float64 key_a = by_x ? box_a.min_corner.x + box_a.max_corner.x : box_a.min_corner.y + box_a.max_corner.y;
                const Float64 key_b = by_x ? box_b.min_corner.x + box_b.max_corner.x : box_b.min_corner.y + box_b.max_corner.y;
                /// The same geometries in another order must give the same tree.
                return key_a < key_b || (key_a == key_b && a < b);
            });
            left = build(begin, middle);
            right = build(middle, end);
        }

        Node & node = nodes[id];
        node.box = box;
        node.begin = begin;
        node.end = end;
        node.left = left;
        node.right = right;
        node.all_points = all_points;
        return id;
    }

    UInt32 find(UInt32 element)
    {
        while (parent[element] != element)
        {
            parent[element] = parent[parent[element]];
            element = parent[element];
        }
        return element;
    }

    void unite(UInt32 a, UInt32 b)
    {
        a = find(a);
        b = find(b);
        if (a != b)
            parent[std::max(a, b)] = std::min(a, b);
    }

    /// The comparison of two geometries.
    [[nodiscard]] bool areNear(UInt32 a, UInt32 b) const
    {
        const Element & first = elements[a];
        const Element & second = elements[b];
        if (first.is_point && second.is_point)
        {
            /// Two points intersect if they are equal. A distance of zero is not the test of it: the square of
            /// a difference of coordinates that is not zero can be zero.
            if (proximity == Proximity::Intersects)
                return first.box.min_corner == second.box.min_corner;
            return pointDistance(first.box.min_corner, second.box.min_corner) <= eps;
        }

        if (minBoxDistance(first.box, second.box) > eps)
            return false;

        /// The geometry with more points is the first argument of the predicates (of two geometries with as many points,
        /// the one that is the first in the array), whatever the order of the search is: the result of the comparison
        /// of two geometries must not depend on which of them the search has started from.
        const bool is_a_larger = first.point_count != second.point_count ? first.point_count > second.point_count : a < b;
        const UInt32 larger_id = is_a_larger ? a : b;
        const Element & larger = is_a_larger ? first : second;
        const Element & smaller = is_a_larger ? second : first;

        if (proximity == Proximity::Intersects)
        {
            if (pairs_in_own_units) [[unlikely]]
            {
                if (const int shift = shiftOfPair(larger, smaller); shift != 0)
                    return intersectInOtherUnit(larger, smaller, shift);
            }

            if (larger.point_count < min_points_to_prepare)
                return Relation::test(RelationPredicate::Intersects, larger.view, smaller.view, relation_workspace);

            if (prepared_relations.empty())
                prepared_relations.resize(elements.size());
            std::unique_ptr<PreparedRelation> & prepared = prepared_relations[larger_id];
            if (!prepared)
                prepared = std::make_unique<PreparedRelation>(larger.view);
            return prepared->test(RelationPredicate::Intersects, smaller.view, relation_workspace);
        }

        /// No point of one geometry is farther than `eps` from any point of the other one.
        if (maxBoxDistance(first.box, second.box) <= eps)
            return true;

        if (larger.point_count < min_points_to_prepare)
            return distance_search.isWithinDistance(larger.view, smaller.view, eps);

        if (prepared_distances.empty())
            prepared_distances.resize(elements.size());
        std::unique_ptr<PreparedDistance> & prepared = prepared_distances[larger_id];
        if (!prepared)
        {
            prepared = std::make_unique<PreparedDistance>();
            prepared->keep(larger.view, 0);
        }
        return prepared->isWithinDistance(larger.view, smaller.view, eps);
    }

    /// The unit of two geometries (`TopologyScaling.h`), by the largest coordinate of the two of them: what the other
    /// geometries of the array are does not matter for it. Two sets of points are compared as they are, whatever
    /// their coordinates are: only the coordinates of the points are compared with each other.
    [[nodiscard]] static int shiftOfPair(const Element & larger, const Element & smaller)
    {
        if (larger.view.dimension == Dimension::Pointlike && smaller.view.dimension == Dimension::Pointlike)
            return 0;
        return TopologyDetail::extremeShiftOfTwo(std::max(magnitudeOfBox(larger.box), magnitudeOfBox(smaller.box)));
    }

    /// Whether two geometries intersect, in the unit of the two of them.
    [[nodiscard]] bool intersectInOtherUnit(const Element & larger, const Element & smaller, int shift) const
    {
        const GeometryView pair[2] = {larger.view, smaller.view};
        shifted_pair.assign(pair, shift);
        return Relation::test(RelationPredicate::Intersects, shifted_pair.views[0], shifted_pair.views[1], relation_workspace);
    }

    /// Everything in the node is near the geometry, as the boxes tell.
    [[nodiscard]] bool isWholeNodeNear(const Node & node, const Element & element) const
    {
        if (!element.is_point || !node.all_points)
            return false;

        /// Points intersect if they are equal, see `areNear`: every point of the node is the point of the geometry.
        if (proximity == Proximity::Intersects)
            return node.box.min_corner == element.box.min_corner && node.box.max_corner == element.box.min_corner;
        return maxBoxDistance(node.box, element.box) <= eps;
    }

    /// Adds the number of the geometries of the node that are near the geometry (itself included) to `count`.
    /// Stops when `count` reaches `limit`.
    void countNear(UInt32 node_id, UInt32 element_id, size_t limit, size_t & count) const
    {
        /// A search visits many nodes when many geometries are near each other, and a leaf compares its geometries.
        checkInterrupt(leaf_size);
        const Node & node = nodes[node_id];
        const Element & element = elements[element_id];
        if (minBoxDistance(node.box, element.box) > eps)
            return;

        if (isWholeNodeNear(node, element))
        {
            count += node.end - node.begin;
            return;
        }

        if (node.left == none)
        {
            for (UInt32 i = node.begin; i < node.end && count < limit; ++i)
                if (order[i] == element_id || areNear(element_id, order[i]))
                    ++count;
            return;
        }

        countNear(node.left, element_id, limit, count);
        if (count < limit)
            countNear(node.right, element_id, limit, count);
    }

    /// Fills what the nodes know about their core geometries, when no clusters are joined yet.
    void prepareNodes()
    {
        /// A node is created before its halves, so the halves have greater numbers.
        for (size_t id = nodes.size(); id > 0; --id)
        {
            checkInterruptAtStep(id);
            Node & node = nodes[id - 1];
            if (node.left == none)
            {
                size_t core_count = 0;
                for (UInt32 i = node.begin; i < node.end; ++i)
                {
                    const UInt32 element = order[i];
                    if (!is_core[element])
                        continue;
                    ++core_count;
                    if (node.representative == none)
                        node.representative = element;
                    node.first_core = std::min(node.first_core, element);
                }
                node.united = core_count <= 1;
            }
            else
            {
                const Node & left = nodes[node.left];
                const Node & right = nodes[node.right];
                node.representative = left.representative != none ? left.representative : right.representative;
                node.first_core = std::min(left.first_core, right.first_core);
                if (left.representative == none)
                    node.united = right.united;
                else if (right.representative == none)
                    node.united = left.united;
                else
                    node.united = false;
            }
        }
    }

    /// Joins the cluster of the core geometry with the clusters of the core geometries of the node that are near it.
    void uniteNear(UInt32 node_id, UInt32 element_id)
    {
        checkInterrupt(leaf_size);
        Node & node = nodes[node_id];
        if (node.representative == none)
            return;
        /// Nothing to join: the node is in the cluster of the geometry already.
        if (node.united && find(node.representative) == find(element_id))
            return;

        const Element & element = elements[element_id];
        if (minBoxDistance(node.box, element.box) > eps)
            return;

        if (isWholeNodeNear(node, element))
        {
            uniteWholeNode(node_id, element_id);
            return;
        }

        if (node.left == none)
        {
            UInt32 root = none;
            bool united = true;
            for (UInt32 i = node.begin; i < node.end; ++i)
            {
                const UInt32 other = order[i];
                if (!is_core[other])
                    continue;
                if (find(other) != find(element_id) && areNear(element_id, other))
                    unite(element_id, other);

                const UInt32 other_root = find(other);
                if (root == none)
                    root = other_root;
                else if (root != other_root)
                    united = false;
            }
            /// The roots found before a join can be stale, so "not united" can be wrong, but "united" cannot:
            /// then the last root is the one of every core geometry of the node.
            node.united = united;
            return;
        }

        uniteNear(node.left, element_id);
        uniteNear(node.right, element_id);

        const Node & left = nodes[node.left];
        const Node & right = nodes[node.right];
        if (left.representative == none)
            node.united = right.united;
        else if (right.representative == none)
            node.united = left.united;
        else
            node.united = left.united && right.united && find(left.representative) == find(right.representative);
    }

    /// Joins the cluster of the core geometry with the clusters of all core geometries of the node.
    void uniteWholeNode(UInt32 node_id, UInt32 element_id)
    {
        checkInterrupt(leaf_size);
        Node & node = nodes[node_id];
        if (node.representative == none)
            return;

        if (node.united)
        {
            unite(element_id, node.representative);
            return;
        }

        if (node.left == none)
        {
            for (UInt32 i = node.begin; i < node.end; ++i)
                if (is_core[order[i]])
                    unite(element_id, order[i]);
        }
        else
        {
            uniteWholeNode(node.left, element_id);
            uniteWholeNode(node.right, element_id);
        }
        node.united = true;
    }

    /// Finds the first core geometry that is near the geometry and is before `best`.
    void findFirstCore(UInt32 node_id, UInt32 element_id, UInt32 & best) const
    {
        checkInterrupt(leaf_size);
        const Node & node = nodes[node_id];
        if (node.first_core >= best)
            return;

        const Element & element = elements[element_id];
        if (minBoxDistance(node.box, element.box) > eps)
            return;

        if (isWholeNodeNear(node, element))
        {
            best = node.first_core;
            return;
        }

        if (node.left == none)
        {
            for (UInt32 i = node.begin; i < node.end; ++i)
            {
                const UInt32 other = order[i];
                if (is_core[other] && other < best && areNear(element_id, other))
                    best = other;
            }
            return;
        }

        /// The half that can give the better answer is searched first.
        const bool left_first = nodes[node.left].first_core <= nodes[node.right].first_core;
        findFirstCore(left_first ? node.left : node.right, element_id, best);
        findFirstCore(left_first ? node.right : node.left, element_id, best);
    }
};

/// The places of the geometries and the numbers of the clusters are kept in 32 bits.
void checkGeometryCount(size_t count)
{
    if (count > static_cast<size_t>(std::numeric_limits<Int32>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many geometries to find clusters of: {}", count);
}

void clusterNeighbours(
    std::span<const GeometryView> geometries, Float64 eps, size_t min_points, Proximity proximity, Vector<Int64> & clusters)
{
    checkGeometryCount(geometries.size());
    assignWithInterrupt(clusters, geometries.size(), -1);
    const Elements elements(geometries);
    NeighbourClustering(elements, eps, proximity).run(min_points, clusters);
}


/// The k-means clustering of points, as PostGIS does it.

inline Float64 squaredDistance(const Point & a, const Point & b)
{
    const Float64 dx = a.x - b.x;
    const Float64 dy = a.y - b.y;
    return dx * dx + dy * dy;
}

/// The initial centres: two points far from each other (found in one pass: a point replaces one of the two
/// if it is farther from the other one than they are from each other), and then, one by one, the point that is
/// the farthest from the nearest of the centres taken before.
void initialCentres(const Vector<Point> & points, size_t k, Vector<Point> & centres, Vector<Float64> & distances)
{
    centres.clear();
    const size_t count = points.size();

    if (k >= 2)
    {
        size_t first = 0;
        size_t second = 0;
        Float64 farthest = -1;
        for (size_t i = 1; i < count; ++i)
        {
            checkInterruptAtStep(i);
            const Float64 from_first = squaredDistance(points[i], points[first]);
            const Float64 from_second = squaredDistance(points[i], points[second]);
            if (from_first > farthest || from_second > farthest)
            {
                if (from_first > from_second)
                {
                    second = i;
                    farthest = from_first;
                }
                else
                {
                    first = i;
                    farthest = from_second;
                }
            }
        }
        centres.push_back(points[first]);
        centres.push_back(points[second]);

        if (k > 2)
        {
            /// The distance from every point to the nearest centre; -1 for the points that are centres.
            distances.resize(count);
            forEachIndexWithInterrupt(0, count, [&](size_t i)
            {
                distances[i] = std::min(squaredDistance(points[i], points[first]), squaredDistance(points[i], points[second]));
            });
            distances[first] = -1;
            distances[second] = -1;

            while (centres.size() < k)
            {
                checkInterrupt(count);
                size_t candidate = count;
                Float64 candidate_distance = -1;
                forEachIndexWithInterrupt(0, count, [&](size_t i)
                {
                    if (distances[i] > candidate_distance)
                    {
                        candidate_distance = distances[i];
                        candidate = i;
                    }
                });
                if (candidate == count)
                    break;

                centres.push_back(points[candidate]);
                distances[candidate] = -1;
                forEachIndexWithInterrupt(0, count, [&](size_t i)
                {
                    if (distances[i] >= 0)
                        distances[i] = std::min(distances[i], squaredDistance(points[i], points[candidate]));
                });
            }
        }
    }

    /// Less points than centres: the rest of the centres get no points, because a point goes to the first
    /// of the centres at the same distance. The only centre of one cluster is replaced by the mean at once.
    while (centres.size() < k)
    {
        checkInterrupt();
        centres.push_back(points[0]);
    }
}

/// The algorithm of Lloyd: every point goes to the nearest centre (the first of the nearest ones),
/// then every centre moves to the mean of its points, until no point changes its centre.
/// A centre without points stays where it is.
void adjustClusters(const Vector<Point> & points, Vector<Point> & centres, Vector<UInt32> & assignment, Vector<Point> & sums, Vector<UInt32> & sizes)
{
    /// The algorithm stops by itself, because every step makes the sum of the squared distances less, unless rounding
    /// interferes; the limit is for that case.
    constexpr size_t max_iterations = 100000;

    const size_t count = points.size();
    const size_t k = centres.size();
    assignWithInterrupt(assignment, count, none);

    for (size_t iteration = 0; iteration < max_iterations; ++iteration)
    {
        bool changed = false;
        for (size_t i = 0; i < count; ++i)
        {
            /// Every point looks at every centre in every iteration.
            checkInterrupt(k);
            UInt32 nearest = 0;
            Float64 nearest_distance = squaredDistance(points[i], centres[0]);
            for (size_t centre = 1; centre < k; ++centre)
            {
                const Float64 centre_distance = squaredDistance(points[i], centres[centre]);
                if (centre_distance < nearest_distance)
                {
                    nearest_distance = centre_distance;
                    nearest = static_cast<UInt32>(centre);
                }
            }
            if (assignment[i] != nearest)
            {
                assignment[i] = nearest;
                changed = true;
            }
        }
        if (!changed)
            break;

        sums.assign(k, Point(0, 0));
        assignWithInterrupt(sizes, k, 0);
        /// The coordinates are added in the order of the points.
        forEachIndexWithInterrupt(0, count, [&](size_t i)
        {
            sums[assignment[i]].x += points[i].x;
            sums[assignment[i]].y += points[i].y;
            ++sizes[assignment[i]];
        });
        forEachIndexWithInterrupt(0, k, [&](size_t centre)
        {
            if (sizes[centre] != 0)
                centres[centre] = Point(sums[centre].x / static_cast<Float64>(sizes[centre]), sums[centre].y / static_cast<Float64>(sizes[centre]));
        });
    }
}

void clusterCentroids(std::span<const GeometryView> geometries, Int64 k, Float64 max_radius, Vector<Int64> & clusters)
{
    const size_t geometry_count = geometries.size();
    checkGeometryCount(geometry_count);
    assignWithInterrupt(clusters, geometry_count, -1);
    if (geometry_count == 0)
        return;

    if (k > 0 && static_cast<UInt64>(k) > geometry_count)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The number of clusters ({}) must not be greater than the number of geometries ({})",
            k,
            geometry_count);
    if (k <= 0)
        return;

    /// The centroids of the geometries that have points.
    Vector<Point> points;
    Vector<UInt32> positions;
    points.reserve(geometry_count);
    positions.reserve(geometry_count);
    for (size_t i = 0; i < geometry_count; ++i)
    {
        checkInterrupt();
        Point centroid;
        if (centroidOf(geometries[i], centroid))
        {
            points.push_back(centroid);
            positions.push_back(static_cast<UInt32>(i));
        }
    }
    const size_t count = points.size();
    if (count == 0)
        return;

    Vector<Point> centres;
    Vector<UInt32> assignment;
    Vector<Float64> distances;
    Vector<Point> sums;
    Vector<UInt32> sizes;
    initialCentres(points, static_cast<size_t>(k), centres, distances);
    adjustClusters(points, centres, assignment, sums, sizes);

    if (max_radius > 0)
    {
        const Float64 max_squared_radius = max_radius * max_radius;

        /// The points of the clusters, cluster after cluster.
        Vector<UInt32> members;
        Vector<UInt32> member_ends;
        Vector<Point> cluster_points;
        Vector<Point> halves;
        Vector<UInt32> half_assignment;

        /// Every division adds a cluster, and more clusters than points make no sense.
        while (centres.size() < static_cast<size_t>(k) + count)
        {
            const size_t cluster_count = centres.size();

            assignWithInterrupt(member_ends, cluster_count + 1, 0);
            forEachIndexWithInterrupt(0, count, [&](size_t i) { ++member_ends[assignment[i] + 1]; });
            forEachIndexWithInterrupt(0, cluster_count, [&](size_t cluster) { member_ends[cluster + 1] += member_ends[cluster]; });
            resizeWithInterrupt(members, count);
            assignWithInterrupt(sizes, cluster_count, 0);
            forEachIndexWithInterrupt(0, count, [&](size_t i)
            {
                const UInt32 cluster = assignment[i];
                members[member_ends[cluster] + sizes[cluster]] = static_cast<UInt32>(i);
                ++sizes[cluster];
            });

            bool divided = false;
            for (size_t cluster = 0; cluster < cluster_count; ++cluster)
            {
                checkInterrupt();
                const size_t begin = member_ends[cluster];
                const size_t end = member_ends[cluster + 1];
                if (end - begin < 2)
                    continue;

                Float64 squared_radius = 0;
                forEachIndexWithInterrupt(begin, end, [&](size_t i)
                {
                    squared_radius = std::max(squared_radius, squaredDistance(points[members[i]], centres[cluster]));
                });
                if (!(squared_radius > max_squared_radius))
                    continue;

                /// The cluster is divided in two: the first half keeps the number, the second one gets a new number.
                cluster_points.clear();
                forEachIndexWithInterrupt(begin, end, [&](size_t i) { cluster_points.push_back(points[members[i]]); });
                initialCentres(cluster_points, 2, halves, distances);
                adjustClusters(cluster_points, halves, half_assignment, sums, sizes);

                bool has_second_half = false;
                forEachWithInterrupt(half_assignment, [&](UInt32 half) { has_second_half |= half == 1; });
                if (!has_second_half)
                    continue;

                const UInt32 new_cluster = static_cast<UInt32>(centres.size());
                centres[cluster] = halves[0];
                centres.push_back(halves[1]);
                forEachIndexWithInterrupt(begin, end, [&](size_t i)
                {
                    if (half_assignment[i - begin] == 1)
                        assignment[members[i]] = new_cluster;
                });
                divided = true;
            }

            if (!divided)
                break;
            adjustClusters(points, centres, assignment, sums, sizes);
        }
    }

    forEachIndexWithInterrupt(0, count, [&](size_t i) { clusters[positions[i]] = assignment[i]; });
}

}

void clusterDBSCAN(std::span<const GeometryView> geometries, Float64 eps, Int64 min_points, Vector<Int64> & clusters)
{
    if (eps < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The distance of the clustering must not be negative, got {}", eps);
    if (min_points < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The least number of the geometries of a cluster must not be negative, got {}", min_points);
    clusterNeighbours(geometries, eps, static_cast<size_t>(min_points), Proximity::WithinDistance, clusters);
}

void clusterWithin(std::span<const GeometryView> geometries, Float64 distance, Vector<Int64> & clusters)
{
    if (distance < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The distance of the clustering must not be negative, got {}", distance);
    clusterNeighbours(geometries, distance, 1, Proximity::WithinDistance, clusters);
}

void clusterIntersecting(std::span<const GeometryView> geometries, Vector<Int64> & clusters)
{
    checkGeometryCount(geometries.size());
    assignWithInterrupt(clusters, geometries.size(), -1);
    const Elements elements(geometries);

    /// The test of the intersection of lines and areas multiplies two coordinates, so geometries of extreme
    /// magnitudes are compared in another unit (`TopologyScaling.h`). The SQL function does not do it for the array
    /// as a whole, as it does for the other functions: whether two geometries intersect must not depend on the other
    /// geometries of the array. In the unit of a coordinate of 1e308 the points (0, 0) and (1e-170, 0) would be one
    /// point, and in the unit of a coordinate of 1 two lines of the size 1e-180 would have no products.
    /// So if a geometry of the array is of an unusual magnitude, every two geometries are compared in the unit
    /// of the two of them, as `intersectsCartesian` compares them.
    const bool pairs_in_own_units = elements.hasUnusualMagnitudes();
    NeighbourClustering(elements, 0, Proximity::Intersects, pairs_in_own_units).run(1, clusters);
}

void clusterKMeans(std::span<const GeometryView> geometries, Int64 k, Vector<Int64> & clusters)
{
    clusterCentroids(geometries, k, 0, clusters);
}

void clusterKMeansWithMaxRadius(std::span<const GeometryView> geometries, Int64 k, Float64 max_radius, Vector<Int64> & clusters)
{
    clusterCentroids(geometries, k, max_radius, clusters);
}

}

}
