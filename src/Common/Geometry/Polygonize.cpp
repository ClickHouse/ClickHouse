#include <Common/Geometry/Polygonize.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/Noding.h>
#include <Common/Geometry/NodingIndex.h>
#include <Common/Geometry/TopologyGraph.h>
#include <Common/Geometry/TopologyOverlay.h>
#include <Common/Geometry/TopologyScaling.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Geo
{

using namespace TopologyDetail;

namespace
{

bool covers(const Box & outer, const Box & inner)
{
    return inner.min_corner.x >= outer.min_corner.x && inner.max_corner.x <= outer.max_corner.x
        && inner.min_corner.y >= outer.min_corner.y && inner.max_corner.y <= outer.max_corner.y;
}

bool intersects(const Box & a, const Box & b)
{
    return a.min_corner.x <= b.max_corner.x && a.max_corner.x >= b.min_corner.x
        && a.min_corner.y <= b.max_corner.y && a.max_corner.y >= b.min_corner.y;
}

/// Replaces the points of an array: a ring of millions of points is copied in blocks, with a look at the query
/// between them. The memory is taken for `more` points after them as well.
void assignPoints(Vector<Point> & to, PointsView points, size_t more = 0)
{
    to.clear();
    /// It grows geometrically, as it does in `assign`.
    if (to.capacity() < points.size() + more)
        to.reserve(std::max(points.size() + more, 2 * to.capacity()));
    appendWithInterrupt(to, points.data(), points.data() + points.size());
}

/** `Polygonizer`, `PolygonizeGraph`, `EdgeRing` and `HoleAssigner` of JTS in flat arrays.
  *
  * The graph is `TopologyGraph` with every line as an edge: the half-edges `2 * i` and `2 * i + 1` are the line `i`
  * forward and backward, and the half-edges of a node are ordered counterclockwise. A ring is a closed walk along
  * `next`, which leads from a half-edge to the half-edge that leaves its end next counterclockwise after its reverse:
  * the walk keeps its face on the right, so the ring of a bounded face is clockwise, and the outer side of every
  * connected part of the graph is a counterclockwise ring, a hole.
  */
class Polygonizer
{
public:
    /// Starts another linework. The memory is kept.
    void clear() { lines.clear(); }

    void add(const GeometryView & geometry);

    /// Finds the rings, the exterior rings ("shells") among them, and the holes of the shells.
    void run();

    [[nodiscard]] size_t shellCount() const { return shells.size(); }

    /// The polygon of the shell number `position`.
    void writePolygon(size_t position, Geometry & polygon) const;

    /// The same as rings for a view; the first one is the shell.
    void addPolygonParts(size_t position, Vector<Part> & parts) const;

    /// For `ST_BuildArea`: by the number of a shell, whether its face is a part of the area.
    void selectByAncestors(Vector<UInt8> & is_selected);

    /// The area of the envelope of the shell number `position`.
    [[nodiscard]] Float64 envelopeArea(size_t position) const
    {
        const Box & box = ring_boxes[shells[position]];
        return (box.max_corner.x - box.min_corner.x) * (box.max_corner.y - box.min_corner.y);
    }

private:
    SegmentStrings lines;
    Vector<Point> closed_ring;
    TopologyGraph graph;
    Noder noder;

    /// By edge: the edge is deleted.
    Vector<UInt8> is_marked;
    /// By half-edge.
    Vector<UInt32> next;
    Vector<UInt32> label;
    Vector<UInt32> ring_of;
    Vector<UInt32> star_position;

    Vector<UInt32> node_degree;
    Vector<UInt32> stack;
    Vector<UInt32> ring_starts;

    /// For the conversion of the rings to minimal ones: the passes of a ring through the nodes.
    Vector<UInt32> visit_label;
    Vector<UInt32> visit_count;
    struct Link
    {
        UInt32 node;
        UInt32 position;
        UInt32 half_edge;
        /// The half-edge comes into the node (otherwise it leaves it).
        bool is_in;
    };
    Vector<Link> links;

    /// The rings: the ring `i` is `ring_points[ringBegin(i) .. ring_ends[i])`.
    Vector<Point> ring_points;
    Vector<UInt32> ring_ends;
    Vector<UInt32> ring_first;
    Vector<UInt8> ring_is_valid;
    Vector<UInt8> ring_is_hole;
    Vector<Box> ring_boxes;
    SegmentStrings ring_string;

    Vector<UInt32> shells;
    Vector<UInt32> holes;
    /// By ring: for a hole, its shell; the holes of a shell as a list in the order they were assigned.
    Vector<UInt32> ring_shell;
    Vector<UInt32> hole_first;
    Vector<UInt32> hole_last;
    Vector<UInt32> hole_next;

    Vector<Box> shell_boxes;
    PackedBoxTree shell_tree;
    Vector<UInt32> shell_order;
    Vector<UInt32> shell_rank;
    Vector<UInt32> candidates;
    /// The first `locator_count` of them are in use: the other ones are kept for their memory.
    Vector<SegmentLocator> locators;
    size_t locator_count = 0;
    Vector<UInt32> locator_of_shell;

    /// For `selectByAncestors`. By ring: the number of the shell. By the number of a shell: the shell whose hole it fills,
    /// and the number of such shells around it.
    struct ShellKey
    {
        Point from;
        Point to;
        UInt32 position;
        /// Where the lowest point of the shell is in it.
        UInt32 lowest;
    };
    Vector<ShellKey> shell_keys;
    Vector<UInt32> position_of_ring;
    Vector<UInt32> shell_parent;
    Vector<UInt32> ancestors;

    [[nodiscard]] size_t ringBegin(size_t ring) const { return ring == 0 ? 0 : ring_ends[ring - 1]; }
    [[nodiscard]] PointsView ringPoints(size_t ring) const
    {
        return PointsView(ring_points.data() + ringBegin(ring), ring_ends[ring] - ringBegin(ring));
    }

    void deleteDangles();
    void computeNext();
    void labelRings();
    void convertMaximalToMinimalRings();
    void buildRings();
    void assignHoles();
    bool isInside(size_t shell_position, UInt32 hole);
};

void Polygonizer::add(const GeometryView & geometry)
{
    if (geometry.dimension == Dimension::Pointlike)
        return;

    const bool is_areal = geometry.dimension == Dimension::Areal;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        if (part.size == 0)
            continue;
        checkInterrupt(part.size);
        const PointsView points = part.points();
        forEachWithInterrupt(points, [](const Point & point)
        {
            if (!std::isfinite(point.x) || !std::isfinite(point.y))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The coordinates of a geometry must be finite numbers");
        });

        if (is_areal && !(points.front() == points.back()))
        {
            assignPoints(closed_ring, points, 1);
            closed_ring.push_back(points.front());
            lines.add(PointsView(closed_ring.data(), closed_ring.size()), 0);
        }
        else
            lines.add(points, 0);
    }
}

void Polygonizer::run()
{
    if (lines.points.size() >= std::numeric_limits<UInt32>::max() / 2)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many points in the lines to polygonize: {}", lines.points.size());

    graph.buildSeparateEdges(lines);
    assignWithInterrupt(is_marked, graph.edgeCount(), 0);
    assignWithInterrupt(next, graph.halfEdgeCount(), none);

    deleteDangles();

    /// A cut edge has the same ring on both sides.
    computeNext();
    labelRings();
    for (size_t edge = 0; edge < graph.edgeCount(); ++edge)
    {
        checkInterruptAtStep(edge);
        if (!is_marked[edge] && label[2 * edge] == label[2 * edge + 1])
            is_marked[edge] = 1;
    }

    computeNext();
    labelRings();
    convertMaximalToMinimalRings();
    buildRings();
    assignHoles();
}

void Polygonizer::deleteDangles()
{
    /// The edges that have an end where no other edge is left are deleted, one after another.
    const size_t node_count = graph.node_first.size();
    assignWithInterrupt(node_degree, node_count, 0);
    forEachIndexWithInterrupt(0, graph.halfEdgeCount(), [&](size_t i) { ++node_degree[graph.node_of[i]]; });

    stack.clear();
    for (size_t node = 0; node < node_count; ++node)
    {
        checkInterruptAtStep(node);
        if (node_degree[node] == 1)
            stack.push_back(static_cast<UInt32>(node));
    }

    while (!stack.empty())
    {
        checkInterrupt();
        const UInt32 node = stack.back();
        stack.pop_back();
        if (node_degree[node] != 1)
            continue;

        const UInt32 first = graph.node_first[node];
        UInt32 half_edge = first;
        while (is_marked[half_edge >> 1])
        {
            checkInterrupt();
            half_edge = graph.origin_next[half_edge];
            if (half_edge == first)
                break;
        }
        if (is_marked[half_edge >> 1])
            continue;

        is_marked[half_edge >> 1] = 1;
        node_degree[node] = 0;
        const UInt32 other = graph.node_of[TopologyGraph::sym(half_edge)];
        if (node_degree[other] > 0)
            --node_degree[other];
        if (node_degree[other] == 1)
            stack.push_back(other);
    }
}

void Polygonizer::computeNext()
{
    /// `computeNextCWEdges` of JTS. For the edges that are not deleted, `next` is a permutation of the half-edges.
    for (const UInt32 first : graph.node_first)
    {
        checkInterrupt();
        UInt32 start = none;
        UInt32 previous = none;
        UInt32 half_edge = first;
        do
        {
            checkInterrupt();
            if (!is_marked[half_edge >> 1])
            {
                if (start == none)
                    start = half_edge;
                if (previous != none)
                    next[TopologyGraph::sym(previous)] = half_edge;
                previous = half_edge;
            }
            half_edge = graph.origin_next[half_edge];
        } while (half_edge != first);
        if (previous != none)
            next[TopologyGraph::sym(previous)] = start;
    }
}

void Polygonizer::labelRings()
{
    assignWithInterrupt(label, graph.halfEdgeCount(), none);
    ring_starts.clear();
    for (size_t i = 0; i < graph.halfEdgeCount(); ++i)
    {
        checkInterruptAtStep(i);
        if (is_marked[i >> 1] || label[i] != none)
            continue;
        const UInt32 start = static_cast<UInt32>(i);
        const UInt32 ring_label = static_cast<UInt32>(ring_starts.size());
        ring_starts.push_back(start);
        UInt32 half_edge = start;
        do
        {
            checkInterrupt();
            label[half_edge] = ring_label;
            half_edge = next[half_edge];
        } while (half_edge != start);
    }
}

void Polygonizer::convertMaximalToMinimalRings()
{
    /// A ring that passes through a node more than once is cut there into rings that do not, by connecting every
    /// half-edge of the ring that comes into the node to the next half-edge of the ring that leaves it, clockwise
    /// (`computeNextCCWEdges` of JTS, which looks at all half-edges of the node; here only the ones of the ring
    /// are looked at, so a node of many edges costs nothing to the rings that pass through it once).
    const size_t node_count = graph.node_first.size();
    resizeWithInterrupt(star_position, graph.halfEdgeCount());
    for (const UInt32 first : graph.node_first)
    {
        UInt32 position = 0;
        UInt32 half_edge = first;
        do
        {
            checkInterrupt();
            star_position[half_edge] = position;
            ++position;
            half_edge = graph.origin_next[half_edge];
        } while (half_edge != first);
    }

    assignWithInterrupt(visit_label, node_count, none);
    assignWithInterrupt(visit_count, node_count, 0);
    for (size_t ring_label = 0; ring_label < ring_starts.size(); ++ring_label)
    {
        const UInt32 start = ring_starts[ring_label];
        bool has_repeated_node = false;
        UInt32 half_edge = start;
        do
        {
            checkInterrupt();
            const UInt32 node = graph.node_of[half_edge];
            if (visit_label[node] != ring_label)
            {
                visit_label[node] = static_cast<UInt32>(ring_label);
                visit_count[node] = 1;
            }
            else
            {
                ++visit_count[node];
                has_repeated_node = true;
            }
            half_edge = next[half_edge];
        } while (half_edge != start);
        if (!has_repeated_node)
            continue;

        links.clear();
        half_edge = start;
        do
        {
            checkInterrupt();
            const UInt32 reverse = TopologyGraph::sym(half_edge);
            const UInt32 from = graph.node_of[half_edge];
            const UInt32 to = graph.node_of[reverse];
            if (visit_count[from] > 1)
                links.push_back(Link{from, star_position[half_edge], half_edge, false});
            if (visit_count[to] > 1)
                links.push_back(Link{to, star_position[reverse], half_edge, true});
            half_edge = next[half_edge];
        } while (half_edge != start);

        /// Around a node clockwise; at the same place the half-edge that comes in is before the one that leaves.
        /// A ring of millions of edges can pass through its nodes as many times. No two links are equivalent.
        interruptibleSort(links.begin(), links.end(), [](const Link & a, const Link & b)
        {
            if (a.node != b.node)
                return a.node < b.node;
            if (a.position != b.position)
                return a.position > b.position;
            if (a.is_in != b.is_in)
                return a.is_in;
            return a.half_edge < b.half_edge;
        });

        for (size_t begin = 0; begin < links.size();)
        {
            checkInterrupt();
            size_t end = begin + 1;
            while (end < links.size() && links[end].node == links[begin].node)
                ++end;
            checkInterruptAfterPass(end - begin);

            UInt32 previous_in = none;
            UInt32 first_out = none;
            for (size_t i = begin; i < end; ++i)
            {
                checkInterruptAtStep(i);
                if (links[i].is_in)
                {
                    previous_in = links[i].half_edge;
                    continue;
                }
                if (previous_in != none)
                {
                    next[previous_in] = links[i].half_edge;
                    previous_in = none;
                }
                if (first_out == none)
                    first_out = links[i].half_edge;
            }
            if (previous_in != none && first_out != none)
                next[previous_in] = first_out;
            begin = end;
        }
    }
}

void Polygonizer::buildRings()
{
    assignWithInterrupt(ring_of, graph.halfEdgeCount(), none);
    ring_points.clear();
    ring_ends.clear();
    ring_first.clear();
    ring_is_valid.clear();
    ring_is_hole.clear();
    ring_boxes.clear();

    for (size_t i = 0; i < graph.halfEdgeCount(); ++i)
    {
        checkInterruptAtStep(i);
        if (is_marked[i >> 1] || ring_of[i] != none)
            continue;

        const UInt32 start = static_cast<UInt32>(i);
        const UInt32 ring = static_cast<UInt32>(ring_ends.size());
        const size_t begin = ring_points.size();

        /// The walk comes back to its start unless the linework is degenerate (lines that lie on each other):
        /// then it runs into a ring that is there already, and what it has collected is not a ring.
        bool is_closed = true;
        UInt32 half_edge = start;
        do
        {
            ring_of[half_edge] = ring;
            const PointsView edge_points = graph.edgePoints(half_edge >> 1);
            const bool is_forward = TopologyGraph::isForward(half_edge);
            /// The points of all rings are gigabytes for a linework of tens of millions of points: the array
            /// grows here, with looks at the query, and not inside the loop over the points.
            reserveMoreWithInterrupt(ring_points, edge_points.size());
            /// An edge of millions of points is gone through in blocks, with a look at the query between them.
            forEachIndexWithInterrupt(0, edge_points.size(), [&](size_t j)
            {
                const Point & point = edge_points[is_forward ? j : edge_points.size() - 1 - j];
                if (ring_points.size() == begin || !(ring_points.back() == point))
                    ring_points.push_back(point);
            });
            half_edge = next[half_edge];
            if (half_edge != start && ring_of[half_edge] != none)
            {
                is_closed = false;
                break;
            }
        } while (half_edge != start);

        /// The steps of the walk are counted after it and not in its loop: with a call in the loop over the points,
        /// the size of `ring_points` is read from the memory for every point instead of being kept in a register.
        checkInterrupt(ring_points.size() - begin + 1);

        ring_ends.push_back(static_cast<UInt32>(ring_points.size()));
        ring_first.push_back(start);

        /// A ring is valid if it is closed, has at least three different points, and does not cross or touch itself.
        const PointsView points = ringPoints(ring);
        bool is_valid = is_closed && points.size() > 3 && points.front() == points.back();
        if (is_valid)
        {
            ring_string.clear();
            assignPoints(ring_string.points, points);
            ring_string.finish(0, 0);
            is_valid = noder.isNoded(ring_string);
        }
        ring_is_valid.push_back(is_valid);
        ring_is_hole.push_back(is_valid && isCounterClockwise(points));

        Box box(points[0], points[0]);
        forEachWithInterrupt(points, [&](const Point & point)
        {
            box.min_corner.x = std::min(box.min_corner.x, point.x);
            box.min_corner.y = std::min(box.min_corner.y, point.y);
            box.max_corner.x = std::max(box.max_corner.x, point.x);
            box.max_corner.y = std::max(box.max_corner.y, point.y);
        });
        ring_boxes.push_back(box);
    }

    shells.clear();
    holes.clear();
    for (size_t ring = 0; ring < ring_ends.size(); ++ring)
    {
        checkInterruptAtStep(ring);
        if (!ring_is_valid[ring])
            continue;
        if (ring_is_hole[ring])
            holes.push_back(static_cast<UInt32>(ring));
        else
            shells.push_back(static_cast<UInt32>(ring));
    }
}

bool Polygonizer::isInside(size_t shell_position, UInt32 hole)
{
    /// `EdgeRing.contains` of JTS: the envelope, then the first point of the hole that is not on the shell.
    const UInt32 shell = shells[shell_position];
    const Box & shell_box = ring_boxes[shell];
    const Box & hole_box = ring_boxes[hole];
    if (!covers(shell_box, hole_box) || covers(hole_box, shell_box))
        return false;

    if (locator_of_shell[shell_position] == none)
    {
        if (locator_count == locators.size())
        {
            growIfFullWithInterrupt(locators);
            locators.emplace_back();
        }
        locators[locator_count].clear();
        locators[locator_count].add(ringPoints(shell));
        locator_of_shell[shell_position] = static_cast<UInt32>(locator_count);
        ++locator_count;
    }
    SegmentLocator & locator = locators[locator_of_shell[shell_position]];
    for (const Point & point : ringPoints(hole))
    {
        checkInterrupt();
        const Int8 location = locator.locateInArea(point);
        if (location == LocationInterior)
            return true;
        if (location == LocationExterior)
            return false;
    }
    return false;
}

void Polygonizer::assignHoles()
{
    const size_t ring_count = ring_ends.size();
    assignWithInterrupt(ring_shell, ring_count, none);
    assignWithInterrupt(hole_first, ring_count, none);
    assignWithInterrupt(hole_last, ring_count, none);
    assignWithInterrupt(hole_next, ring_count, none);
    locator_count = 0;
    assignWithInterrupt(locator_of_shell, shells.size(), none);
    if (holes.empty() || shells.empty())
        return;

    shell_boxes.clear();
    for (const UInt32 shell : shells)
        shell_boxes.push_back(ring_boxes[shell]);
    checkInterruptAfterPass(shells.size());
    constexpr size_t min_shells_for_tree = 16;
    const bool use_tree = shells.size() >= min_shells_for_tree;
    if (use_tree)
        shell_tree.build(shell_boxes);

    /// If the lines are not noded, a hole can be inside of several shells that overlap. PostGIS takes the first one
    /// that the search of its tree of the shells finds (unless a later one has its envelope inside the envelope
    /// of that one), so the shells are tried in the order of that search.
    sortTileRecursiveOrder(shell_boxes, shell_order, true);
    resizeWithInterrupt(shell_rank, shells.size());
    forEachIndexWithInterrupt(0, shell_order.size(), [&](size_t i) { shell_rank[shell_order[i]] = static_cast<UInt32>(i); });

    for (const UInt32 hole : holes)
    {
        const Box & hole_box = ring_boxes[hole];
        candidates.clear();
        if (use_tree)
            shell_tree.query(hole_box, [&](UInt32 position) { candidates.push_back(position); });
        else
        {
            for (size_t position = 0; position < shells.size(); ++position)
                if (intersects(shell_boxes[position], hole_box))
                    candidates.push_back(static_cast<UInt32>(position));
        }
        checkInterrupt(candidates.size() + 1);
        /// The ranks are different, so the order does not depend on the algorithm.
        interruptibleSort(candidates.begin(), candidates.end(), [&](UInt32 a, UInt32 b) { return shell_rank[a] < shell_rank[b]; });

        /// The shell with the smallest envelope of the ones the hole is inside of (`findEdgeRingContaining` of JTS).
        UInt32 best = none;
        for (const UInt32 position : candidates)
        {
            checkInterrupt();
            if (isInside(position, hole) && (best == none || covers(shell_boxes[best], shell_boxes[position])))
                best = position;
        }
        if (best == none)
            continue;

        const UInt32 shell = shells[best];
        ring_shell[hole] = shell;
        if (hole_first[shell] == none)
            hole_first[shell] = hole;
        else
            hole_next[hole_last[shell]] = hole;
        hole_last[shell] = hole;
    }
}

void Polygonizer::writePolygon(size_t position, Geometry & polygon) const
{
    const UInt32 shell = shells[position];
    polygon.clear(GeometryType::Polygon);
    polygon.addPart(ringPoints(shell));
    for (UInt32 hole = hole_first[shell]; hole != none; hole = hole_next[hole])
    {
        checkInterrupt();
        polygon.addPart(ringPoints(hole));
    }
}

void Polygonizer::addPolygonParts(size_t position, Vector<Part> & parts) const
{
    const UInt32 shell = shells[position];
    const PointsView shell_points = ringPoints(shell);
    parts.push_back(Part{shell_points.data(), shell_points.size(), true});
    for (UInt32 hole = hole_first[shell]; hole != none; hole = hole_next[hole])
    {
        checkInterrupt();
        const PointsView hole_points = ringPoints(hole);
        parts.push_back(Part{hole_points.data(), hole_points.size(), false});
    }
}

void Polygonizer::selectByAncestors(Vector<UInt8> & is_selected)
{
    /// What `ST_BuildArea` of PostGIS does, found by experiments with it. A face is around another one if it has a hole
    /// that is the exterior ring of that one, and a face is a part of the area if the number of the faces around it,
    /// the faces around those and so on, is even. So a face inside a hole that it does not fill alone has nothing
    /// around it: the faces that a hole is divided into are all in the area, and the hole disappears.
    const size_t shell_count = shells.size();

    /// The lowest point of a ring (the leftmost one of the lowest ones): a valid ring passes it once.
    auto lowest_point = [](PointsView ring)
    {
        size_t lowest = 0;
        for (size_t i = 1; i + 1 < ring.size(); ++i)
        {
            checkInterruptAtStep(i);
            if (ring[i].y < ring[lowest].y || (ring[i].y == ring[lowest].y && ring[i].x < ring[lowest].x))
                lowest = i;
        }
        return lowest;
    };
    auto less_segment = [](const ShellKey & a, const ShellKey & b)
    {
        if (a.from.x != b.from.x)
            return a.from.x < b.from.x;
        if (a.from.y != b.from.y)
            return a.from.y < b.from.y;
        if (a.to.x != b.to.x)
            return a.to.x < b.to.x;
        return a.to.y < b.to.y;
    };

    /// A shell is found by its segment that leaves its lowest point, and a hole by the segment that comes into its
    /// lowest point, taken backwards: the directions of the two rings are opposite.
    assignWithInterrupt(position_of_ring, ring_ends.size(), none);
    shell_keys.clear();
    for (size_t position = 0; position < shell_count; ++position)
    {
        const PointsView shell = ringPoints(shells[position]);
        checkInterrupt(shell.size());
        const size_t lowest = lowest_point(shell);
        position_of_ring[shells[position]] = static_cast<UInt32>(position);
        shell_keys.push_back(ShellKey{shell[lowest], shell[lowest + 1], static_cast<UInt32>(position), static_cast<UInt32>(lowest)});
    }
    /// The positions are different, so the order does not depend on the algorithm.
    interruptibleSort(shell_keys.begin(), shell_keys.end(), [&](const ShellKey & a, const ShellKey & b)
    {
        if (less_segment(a, b))
            return true;
        if (less_segment(b, a))
            return false;
        return a.position < b.position;
    });

    assignWithInterrupt(shell_parent, shell_count, none);
    for (const UInt32 hole : holes)
    {
        checkInterrupt();
        if (ring_shell[hole] == none)
            continue;
        const UInt32 outer = position_of_ring[ring_shell[hole]];
        const PointsView hole_points = ringPoints(hole);
        checkInterrupt(hole_points.size());
        const size_t count = hole_points.size() - 1;
        const size_t lowest = lowest_point(hole_points);
        const ShellKey key{hole_points[lowest], hole_points[lowest == 0 ? count - 1 : lowest - 1], 0, 0};

        for (auto it = std::lower_bound(shell_keys.begin(), shell_keys.end(), key, less_segment);
             it != shell_keys.end() && !less_segment(key, *it); ++it)
        {
            checkInterrupt();
            /// If the lines have a ring twice, several faces have this exterior ring: all of them are inside.
            if (it->position == outer || shell_parent[it->position] != none)
                continue;
            const PointsView shell = ringPoints(shells[it->position]);
            bool is_same = shell.size() == hole_points.size();
            for (size_t k = 0; is_same && k < count; ++k)
            {
                checkInterruptAtStep(k);
                is_same = shell[(it->lowest + k) % count] == hole_points[(lowest + count - k) % count];
            }
            if (is_same)
                shell_parent[it->position] = outer;
        }
    }

    /// The numbers of the faces around the faces. The faces around a face, one around another, make a chain; it is
    /// walked up to a face whose number is known, and `stack` is the part of the chain below it. A face cannot be
    /// around itself, however the lines are, but a chain that came back to itself would end at the mark.
    constexpr UInt32 in_progress = none - 1;
    assignWithInterrupt(ancestors, shell_count, none);
    for (size_t position = 0; position < shell_count; ++position)
    {
        checkInterruptAtStep(position);
        stack.clear();
        UInt32 current = static_cast<UInt32>(position);
        while (current != none && ancestors[current] == none)
        {
            checkInterrupt();
            ancestors[current] = in_progress;
            stack.push_back(current);
            current = shell_parent[current];
        }
        UInt32 count = current == none || ancestors[current] == in_progress ? 0 : ancestors[current] + 1;
        while (!stack.empty())
        {
            checkInterrupt();
            ancestors[stack.back()] = count;
            ++count;
            stack.pop_back();
        }
    }

    resizeWithInterrupt(is_selected, shell_count);
    forEachIndexWithInterrupt(0, shell_count, [&](size_t position) { is_selected[position] = ancestors[position] % 2 == 0; });
}

}

struct PolygonizeWorkspace::Impl
{
    Polygonizer polygonizer;
    ShiftedGeometries shifted;

    /// For `buildArea`: the faces of the area as views of the rings of `polygonizer`.
    Vector<UInt8> is_selected;
    Vector<UInt32> selected;
    Vector<Part> parts;
    Vector<size_t> part_ends;
    Vector<GeometryView> faces;
};

PolygonizeWorkspace::PolygonizeWorkspace() : impl(std::make_unique<Impl>())
{
}

PolygonizeWorkspace::~PolygonizeWorkspace() = default;

void PolygonizeWorkspace::polygonize(std::span<const GeometryView> geometries, Vector<Geometry> & result)
{
    /// Points are not a part of the linework.
    Float64 magnitude = 0;
    for (const GeometryView & geometry : geometries)
    {
        checkInterrupt();
        if (geometry.dimension != Dimension::Pointlike)
            magnitude = std::max(magnitude, magnitudeOf(geometry));
    }
    if (const int shift = extremeShift(magnitude); shift != 0)
    {
        /// The coordinates of extreme magnitudes are moved to the usual ones and back (`TopologyScaling.h`).
        impl->shifted.assign(geometries, shift);
        polygonize(impl->shifted.all(), result);
        for (Geometry & polygon : result)
        {
            checkInterrupt();
            shiftPoints(polygon.points, -shift);
        }
        return;
    }

    Polygonizer & polygonizer = impl->polygonizer;
    polygonizer.clear();
    for (const GeometryView & geometry : geometries)
    {
        checkInterrupt();
        polygonizer.add(geometry);
    }
    polygonizer.run();

    resizeWithInterrupt(result, polygonizer.shellCount());
    for (size_t i = 0; i < result.size(); ++i)
    {
        polygonizer.writePolygon(i, result[i]);
        /// A polygon of the result is a geometry with its own memory.
        checkInterrupt(result[i].points.size() + 64);
    }
}

void PolygonizeWorkspace::buildArea(OverlayEngine & engine, const GeometryView & geometry, Geometry & result)
{
    if (const int shift = extremeShift(magnitudeOf(geometry)); shift != 0)
    {
        /// The coordinates of extreme magnitudes are moved to the usual ones and back (`TopologyScaling.h`).
        impl->shifted.assign(std::span<const GeometryView>(&geometry, 1), shift);
        buildArea(engine, impl->shifted.views[0], result);
        shiftPoints(result.points, -shift);
        return;
    }

    Polygonizer & polygonizer = impl->polygonizer;
    polygonizer.clear();
    polygonizer.add(geometry);
    polygonizer.run();
    polygonizer.selectByAncestors(impl->is_selected);

    /// PostGIS unites the faces in the order of the areas of their envelopes, from the largest one, and the faces
    /// with equal ones in the order of the polygonization (found by experiments): the order of the polygons of the union
    /// and of their holes depends on it.
    Vector<UInt32> & selected = impl->selected;
    selected.clear();
    checkInterrupt(polygonizer.shellCount());
    for (size_t i = 0; i < polygonizer.shellCount(); ++i)
    {
        checkInterruptAtStep(i);
        if (impl->is_selected[i])
            selected.push_back(static_cast<UInt32>(i));
    }
    /// Linework that crosses itself has millions of faces.
    interruptibleSort(selected.begin(), selected.end(), [&](UInt32 a, UInt32 b)
    {
        const Float64 area_a = polygonizer.envelopeArea(a);
        const Float64 area_b = polygonizer.envelopeArea(b);
        if (area_a != area_b)
            return area_a > area_b;
        return a < b;
    });

    /// The union of the faces. The list of the rings is made first: the views refer to it.
    Vector<Part> & parts = impl->parts;
    Vector<size_t> & part_ends = impl->part_ends;
    parts.clear();
    part_ends.clear();
    for (const UInt32 position : selected)
    {
        checkInterrupt();
        polygonizer.addPolygonParts(position, parts);
        part_ends.push_back(parts.size());
    }

    result.clear(GeometryType::Polygon);
    if (part_ends.empty())
        return;

    Vector<GeometryView> & faces = impl->faces;
    faces.clear();
    faces.reserve(part_ends.size());
    checkInterrupt(part_ends.size());
    for (size_t i = 0; i < part_ends.size(); ++i)
    {
        checkInterruptAtStep(i);
        const size_t begin = i == 0 ? 0 : part_ends[i - 1];
        faces.push_back(
            GeometryView{Dimension::Areal, std::span<const Part>(parts.data() + begin, part_ends[i] - begin), GeometryType::Polygon});
    }
    engine.unionAll(std::span<const GeometryView>(faces.data(), faces.size()), 0, result);
}

void polygonize(std::span<const GeometryView> geometries, Vector<Geometry> & result)
{
    result.clear();
    PolygonizeWorkspace().polygonize(geometries, result);
}

void buildArea(const GeometryView & geometry, Geometry & result)
{
    OverlayEngine engine;
    PolygonizeWorkspace().buildArea(engine, geometry, result);
}

}

}
