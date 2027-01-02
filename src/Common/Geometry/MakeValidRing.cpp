#include <Common/Geometry/MakeValidRing.h>

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/Predicates.h>
#include <base/defines.h>

#include <algorithm>
#include <bit>

namespace DB::Geo::MakeValidDetail
{

namespace
{

NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 mixBits(UInt64 value)
{
    value ^= value >> 30;
    value *= 0xBF58476D1CE4E5B9ULL;
    value ^= value >> 27;
    value *= 0x94D049BB133111EBULL;
    value ^= value >> 31;
    return value;
}

/// Zero is added so that a negative zero has the hash of a positive one: they are equal.
UInt64 hashOfSegment(const Point & from, const Point & to)
{
    UInt64 hash = mixBits(std::bit_cast<UInt64>(from.x + 0.0));
    hash = mixBits(hash ^ std::bit_cast<UInt64>(from.y + 0.0));
    hash = mixBits(hash ^ std::bit_cast<UInt64>(to.x + 0.0));
    hash = mixBits(hash ^ std::bit_cast<UInt64>(to.y + 0.0));
    return hash;
}

/// The quarter of the plane that a direction is in, as `Quadrant.quadrant` of JTS numbers them:
/// counterclockwise from the direction of the axis x, which is in the first one.
UInt8 quadrantOf(const Point & origin, const Point & direction)
{
    const Float64 dx = direction.x - origin.x;
    const Float64 dy = direction.y - origin.y;
    if (dx >= 0)
        return dy >= 0 ? 0 : 3;
    return dy >= 0 ? 1 : 2;
}

/// The signed area of a closed ring as JTS calculates it (`Area.ofRingSigned`), with the opposite sign:
/// it is positive for a counterclockwise ring. The buffer of zero width decides by the sign of this very sum
/// what the inside of a ring that crosses itself is.
Float64 signedAreaOfRing(PointsView ring)
{
    if (ring.size() < 3)
        return 0;
    /// The products are added in the order of the points.
    Float64 sum = 0;
    const Float64 x0 = ring[0].x;
    forEachIndexWithInterrupt(1, ring.size() - 1, [&](size_t i)
    {
        sum += (ring[i].x - x0) * (ring[i - 1].y - ring[i + 1].y);
    });
    return -sum / 2;
}

/// The direction of a closed ring that is valid and has no repeated points: the turn at its lowest point
/// (the leftmost one of the lowest ones), where such a ring is strictly convex.
bool isCounterClockwise(PointsView ring)
{
    const size_t count = ring.size() - 1;
    size_t lowest = 0;
    for (size_t i = 1; i < count; ++i)
    {
        checkInterruptAtStep(i);
        if (ring[i].y < ring[lowest].y || (ring[i].y == ring[lowest].y && ring[i].x < ring[lowest].x))
            lowest = i;
    }
    return sideExact(ring[lowest == 0 ? count - 1 : lowest - 1], ring[lowest], ring[lowest + 1]) > 0;
}

}

void SegmentTable::reset(size_t expected_size)
{
    entries.clear();
    size_t size = 16;
    while (size < expected_size * 2)
        size *= 2;
    assignWithInterrupt(slots, size, none);
    mask = size - 1;
}

UInt32 SegmentTable::find(const Point & from, const Point & to) const
{
    for (size_t slot = hashOfSegment(from, to) & mask;; slot = (slot + 1) & mask)
    {
        const UInt32 index = slots[slot];
        if (index == none)
            return none;
        const Entry & entry = entries[index];
        if (entry.from == from && entry.to == to)
            return entry.value;
    }
}

bool SegmentTable::insert(const Point & from, const Point & to, UInt32 value)
{
    for (size_t slot = hashOfSegment(from, to) & mask;; slot = (slot + 1) & mask)
    {
        const UInt32 index = slots[slot];
        if (index == none)
        {
            slots[slot] = static_cast<UInt32>(entries.size());
            entries.push_back(Entry{from, to, value});
            return true;
        }
        const Entry & entry = entries[index];
        if (entry.from == from && entry.to == to)
            return false;
    }
}

/// The graph of JTS (`BufferBuilder.computeNodedEdges`, `PlanarGraph.addEdges`, `BufferSubgraph.create`).
/// Returns false if the noded ring is not what the buffer of JTS works with.
bool RingFixer::buildGraph()
{
    noder.node(curves, NodingOptions{}, noded);

    const size_t piece_count = noded.size();
    const Point * points = noded.points.data();
    edge_begin.clear();
    edge_end.clear();
    edge_net.clear();
    first_segments.reset(piece_count * 2);
    for (size_t piece = 0; piece < piece_count; ++piece)
    {
        checkInterrupt();
        const size_t begin = noded.begin(piece);
        const size_t end = noded.end(piece);
        if (end < begin + 2 || points[begin] == points[begin + 1])
            return false;

        const UInt32 found = first_segments.find(points[begin], points[begin + 1]);
        if (found != none)
        {
            /// The ring passes along an edge once more: there is one edge, and the passes are counted (`insertUniqueEdge`).
            const UInt32 edge = found / 2;
            const bool is_reversed = found % 2;
            if (edge_end[edge] - edge_begin[edge] != end - begin)
                return false;
            for (size_t i = 0; i < end - begin; ++i)
            {
                checkInterruptAtStep(i);
                if (!(points[begin + i] == points[is_reversed ? edge_end[edge] - 1 - i : edge_begin[edge] + i]))
                    return false;
            }
            edge_net[edge] += is_reversed ? -1 : 1;
            continue;
        }

        const UInt32 edge = static_cast<UInt32>(edge_begin.size());
        edge_begin.push_back(static_cast<UInt32>(begin));
        edge_end.push_back(static_cast<UInt32>(end));
        edge_net.push_back(1);
        if (!first_segments.insert(points[begin], points[begin + 1], edge * 2)
            || !first_segments.insert(points[end - 1], points[end - 2], edge * 2 + 1))
            return false;
    }

    /// The nodes are the ends of the edges, in the order of their coordinates; the edges that leave a node
    /// are in the order of `EdgeEnd.compareDirection`. Two edges do not leave a node in one direction
    /// if the noding is correct; the number of the edge makes the order total in any case.
    const size_t directed_count = edge_begin.size() * 2;
    star_entries.resize(directed_count);
    for (size_t i = 0; i < directed_count; ++i)
    {
        checkInterruptAtStep(i);
        StarEntry & entry = star_entries[i];
        entry.directed = static_cast<UInt32>(i);
        entry.origin = edgeOrigin(entry.directed);
        entry.direction = edgeDirection(entry.directed);
        entry.quadrant = quadrantOf(entry.origin, entry.direction);
    }
    interruptibleSort(
        star_entries.begin(),
        star_entries.end(),
        [](const StarEntry & a, const StarEntry & b)
        {
            if (a.origin.x != b.origin.x)
                return a.origin.x < b.origin.x;
            if (a.origin.y != b.origin.y)
                return a.origin.y < b.origin.y;
            if (a.quadrant != b.quadrant)
                return a.quadrant < b.quadrant;
            const int turn = sideExact(a.origin, a.direction, b.direction);
            if (turn != 0)
                return turn > 0;
            return a.directed < b.directed;
        });

    origin.resize(directed_count);
    star_edges.resize(directed_count);
    star_begin.clear();
    for (size_t i = 0; i < directed_count; ++i)
    {
        checkInterruptAtStep(i);
        if (i == 0 || !(star_entries[i].origin == star_entries[i - 1].origin))
            star_begin.push_back(static_cast<UInt32>(i));
        origin[star_entries[i].directed] = static_cast<UInt32>(star_begin.size() - 1);
        star_edges[i] = star_entries[i].directed;
    }
    const size_t node_total = star_begin.size();
    star_begin.push_back(static_cast<UInt32>(directed_count));
    if (node_total == 0)
        return false;

    /// The traversal in depth from the first node. JTS takes a node from the stack as many times as it was put there
    /// and lists its edges again; a repetition changes nothing, because all neighbours of the node are visited by then.
    assignWithInterrupt(node_visited, node_total, 0);
    traversal.clear();
    node_stack.clear();
    node_stack.push_back(0);
    while (!node_stack.empty())
    {
        checkInterrupt();
        const UInt32 node = node_stack.back();
        node_stack.pop_back();
        if (node_visited[node])
            continue;
        node_visited[node] = 1;
        for (size_t i = star_begin[node]; i < star_begin[node + 1]; ++i)
        {
            const UInt32 directed = star_edges[i];
            traversal.push_back(directed);
            const UInt32 far_node = origin[directed ^ 1];
            if (!node_visited[far_node])
                node_stack.push_back(far_node);
        }
    }
    return traversal.size() == directed_count;
}

/// Finds the edges of the graph that the rings of the area are made of.
/// Returns false if the rings are not made of them.
bool RingFixer::markResultEdges()
{
    const size_t directed_count = edge_begin.size() * 2;
    assignWithInterrupt(side, directed_count, no_side);
    assignWithInterrupt(area_ring_of, directed_count, none);
    area_position.resize(directed_count);

    const size_t ring_count = area.partCount();
    const size_t polygon_count = area.polygonCount();
    area_ring_polygon.resize(ring_count);
    area_ring_is_shell.resize(ring_count);
    assignWithInterrupt(area_ring_used, ring_count, 0);
    assignWithInterrupt(polygon_side, polygon_count, no_side);

    bool is_mixed = false;
    for (size_t polygon = 0; polygon < polygon_count; ++polygon)
    {
        const size_t first_ring = area.polygonBegin(polygon);
        for (size_t ring = first_ring; ring < area.polygonEnd(polygon); ++ring)
        {
            area_ring_polygon[ring] = static_cast<UInt32>(polygon);
            area_ring_is_shell[ring] = ring == first_ring;
            const PointsView points = area.part(ring);
            size_t matched = 0;
            for (size_t i = 0; i + 1 < points.size(); ++i)
            {
                checkInterrupt();
                const UInt32 directed = first_segments.find(points[i], points[i + 1]);
                if (directed == none)
                    continue;
                /// The area is on the right of its rings, and the ring goes around the points on the left of them
                /// zero times. From the right of an edge to the left of it this number grows by `edge_net`.
                const Int32 net = edge_net[directed / 2];
                const Int32 winding = directed % 2 ? net : -net;
                if (area_ring_of[directed] != none || winding == 0)
                    return false;
                const UInt8 the_side = winding > 0 ? counterclockwise_side : clockwise_side;
                side[directed] = the_side;
                area_ring_of[directed] = static_cast<UInt32>(ring);
                area_position[directed] = static_cast<UInt32>(i);
                matched += edgeSegments(directed);
                if (polygon_side[polygon] == no_side)
                    polygon_side[polygon] = the_side;
                else if (polygon_side[polygon] != the_side)
                    is_mixed = true;
            }
            if (matched + 1 != points.size())
                return false;
        }
    }

    /// A polygon with both sides is the case when JTS returns two polygons with a common edge: there is nothing
    /// to repeat, so all polygons are ordered as if they were of one side.
    side_edges[counterclockwise_side] = 0;
    side_edges[clockwise_side] = 0;
    for (size_t i = 0; i < side.size(); ++i)
    {
        checkInterruptAtStep(i);
        UInt8 & the_side = side[i];
        if (the_side == no_side)
            continue;
        if (is_mixed)
            the_side = counterclockwise_side;
        ++side_edges[the_side];
    }
    return true;
}

/// `DirectedEdgeStar.linkMinimalDirectedEdges`: at a node that the ring passes through more than once,
/// every edge of the ring that enters the node is continued by the next edge of the ring that leaves it clockwise.
bool RingFixer::linkMinimalEdges(UInt32 node, UInt32 ring)
{
    UInt32 first_out = none;
    UInt32 incoming = none;
    bool is_linking = false;
    for (size_t i = star_begin[node + 1]; i > star_begin[node]; --i)
    {
        const UInt32 out = star_edges[i - 1];
        const UInt32 in = out ^ 1;
        const bool out_is_in_ring = maximal_ring[out] == ring;
        if (first_out == none && out_is_in_ring)
            first_out = out;
        if (!is_linking)
        {
            if (maximal_ring[in] != ring)
                continue;
            incoming = in;
            is_linking = true;
        }
        else
        {
            if (!out_is_in_ring)
                continue;
            next_minimal[incoming] = out;
            is_linking = false;
        }
    }
    if (is_linking)
    {
        if (first_out == none)
            return false;
        next_minimal[incoming] = first_out;
    }
    return true;
}

/// A traced ring is a ring of the area, from the origin of the edge `start`.
bool RingFixer::addResultRing(UInt32 start, size_t segments, UInt32 & ring)
{
    const UInt32 area_ring = area_ring_of[start];
    if (area_ring_used[area_ring] || segments + 1 != area.partEnd(area_ring) - area.partBegin(area_ring))
        return false;
    area_ring_used[area_ring] = 1;
    ring = static_cast<UInt32>(rings.size());
    rings.push_back(ResultRing{area_ring, area_position[start]});
    return true;
}

void RingFixer::writeRing(const ResultRing & ring, Geometry & fixed) const
{
    const PointsView points = area.part(ring.area_ring);
    fixed.add(points.subspan(ring.position));
    fixed.add(points.subspan(1, ring.position));
    fixed.endPart();
}

/// The polygons of one side in the order of `PolygonBuilder` of the buffer of JTS.
/// Returns false if the rings cannot be traced.
bool RingFixer::buildSide(UInt8 the_side, Geometry & fixed)
{
    if (side_edges[the_side] == 0)
        return true;

    const size_t directed_count = side.size();
    const size_t node_total = star_begin.size() - 1;
    assignWithInterrupt(next, directed_count, none);
    next_minimal.resize(directed_count);
    assignWithInterrupt(maximal_ring, directed_count, none);
    assignWithInterrupt(is_in_minimal_ring, directed_count, 0);
    assignWithInterrupt(node_count, node_total, 0);

    /// `DirectedEdgeStar.linkResultDirectedEdges`: every edge of the result that enters a node is continued by
    /// the next edge of the result that leaves it counterclockwise.
    for (size_t node = 0; node < node_total; ++node)
    {
        checkInterrupt();
        UInt32 first_out = none;
        UInt32 incoming = none;
        bool is_linking = false;
        for (size_t i = star_begin[node]; i < star_begin[node + 1]; ++i)
        {
            const UInt32 out = star_edges[i];
            const UInt32 in = out ^ 1;
            const bool out_is_in_result = side[out] == the_side;
            if (first_out == none && out_is_in_result)
                first_out = out;
            if (!is_linking)
            {
                if (side[in] != the_side)
                    continue;
                incoming = in;
                is_linking = true;
            }
            else
            {
                if (!out_is_in_result)
                    continue;
                next[incoming] = out;
                is_linking = false;
            }
        }
        if (is_linking)
        {
            if (first_out == none)
                return false;
            next[incoming] = first_out;
        }
    }

    /// `buildMaximalEdgeRings`: a ring starts with its first edge in the order of the traversal.
    maximal_edges.clear();
    maximal_ends.clear();
    for (const UInt32 start : traversal)
    {
        checkInterrupt();
        if (side[start] != the_side || maximal_ring[start] != none)
            continue;
        const UInt32 ring = static_cast<UInt32>(maximal_ends.size());
        UInt32 directed = start;
        do
        {
            checkInterrupt();
            if (directed == none || maximal_ring[directed] != none)
                return false;
            maximal_ring[directed] = ring;
            maximal_edges.push_back(directed);
            directed = next[directed];
        } while (directed != start);
        maximal_ends.push_back(static_cast<UInt32>(maximal_edges.size()));
    }

    /// `buildMinimalEdgeRings`.
    rings.clear();
    shells.clear();
    free_holes.clear();
    simple_rings.clear();
    hole_records.clear();
    for (size_t maximal = 0; maximal < maximal_ends.size(); ++maximal)
    {
        const size_t begin = maximal == 0 ? 0 : maximal_ends[maximal - 1];
        const size_t end = maximal_ends[maximal];
        const UInt32 first_edge = maximal_edges[begin];

        bool passes_node_twice = false;
        for (size_t i = begin; i < end; ++i)
        {
            checkInterruptAtStep(i);
            auto & count_of_node = node_count[origin[maximal_edges[i]]];
            ++count_of_node;
            passes_node_twice |= count_of_node > 1;
        }

        if (!passes_node_twice)
        {
            size_t segments = 0;
            for (size_t i = begin; i < end; ++i)
            {
                checkInterruptAtStep(i);
                const UInt32 directed = maximal_edges[i];
                node_count[origin[directed]] = 0;
                if (area_ring_of[directed] != area_ring_of[first_edge])
                    return false;
                segments += edgeSegments(directed);
            }
            UInt32 ring = 0;
            if (!addResultRing(first_edge, segments, ring))
                return false;
            simple_rings.push_back(ring);
            continue;
        }

        /// The ring is cut at the nodes that it passes through more than once (`linkDirectedEdgesForMinimalEdgeRings`),
        /// and the rings it is cut into start with their first edges along it (`buildMinimalRings`).
        for (size_t i = begin; i < end; ++i)
        {
            checkInterruptAtStep(i);
            next_minimal[maximal_edges[i]] = next[maximal_edges[i]];
        }
        for (size_t i = begin; i < end; ++i)
        {
            checkInterruptAtStep(i);
            const UInt32 node = origin[maximal_edges[i]];
            if (node_count[node] > 1 && !linkMinimalEdges(node, static_cast<UInt32>(maximal)))
                return false;
            node_count[node] = 0;
        }

        const size_t first_ring = rings.size();
        for (size_t i = begin; i < end; ++i)
        {
            const UInt32 start = maximal_edges[i];
            if (is_in_minimal_ring[start])
                continue;
            size_t segments = 0;
            UInt32 directed = start;
            do
            {
                checkInterrupt();
                if (directed == none || is_in_minimal_ring[directed] || maximal_ring[directed] != maximal
                    || area_ring_of[directed] != area_ring_of[start])
                    return false;
                is_in_minimal_ring[directed] = 1;
                segments += edgeSegments(directed);
                directed = next_minimal[directed];
            } while (directed != start);
            UInt32 ring = 0;
            if (!addResultRing(start, segments, ring))
                return false;
        }

        /// One of them can be an exterior ring: the other ones are its holes then. Otherwise they are holes
        /// whose polygon is found later (`findShell`, `placePolygonHoles`).
        UInt32 shell = none;
        for (size_t ring = first_ring; ring < rings.size(); ++ring)
        {
            if (!area_ring_is_shell[rings[ring].area_ring])
                continue;
            if (shell != none)
                return false;
            shell = static_cast<UInt32>(ring);
        }
        for (size_t ring = first_ring; ring < rings.size(); ++ring)
        {
            if (shell == none)
                free_holes.push_back(static_cast<UInt32>(ring));
            else if (ring != shell)
            {
                const UInt32 polygon = area_ring_polygon[rings[shell].area_ring];
                if (area_ring_polygon[rings[ring].area_ring] != polygon)
                    return false;
                hole_records.push_back(HoleRecord{polygon, static_cast<UInt32>(ring)});
            }
        }
        if (shell != none)
            shells.push_back(shell);
    }

    /// `sortShellsAndHoles` and `placeFreeHoles`: the exterior rings that were not cut follow the ones that were,
    /// and the holes that have no polygon yet are added to their polygons after the holes that have.
    for (const UInt32 ring : simple_rings)
    {
        if (area_ring_is_shell[rings[ring].area_ring])
            shells.push_back(ring);
        else
            free_holes.push_back(ring);
    }
    for (const UInt32 ring : free_holes)
        hole_records.push_back(HoleRecord{area_ring_polygon[rings[ring].area_ring], ring});

    /// The holes by their polygons, in the order they were added.
    const size_t polygon_count = polygon_side.size();
    assignWithInterrupt(hole_begin, polygon_count + 1, 0);
    for (const HoleRecord & record : hole_records)
        ++hole_begin[record.polygon + 1];
    for (size_t polygon = 0; polygon < polygon_count; ++polygon)
        hole_begin[polygon + 1] += hole_begin[polygon];
    hole_cursor.assign(hole_begin.begin(), hole_begin.end() - 1);
    holes_sorted.resize(hole_records.size());
    for (const HoleRecord & record : hole_records)
    {
        holes_sorted[hole_cursor[record.polygon]] = record.ring;
        ++hole_cursor[record.polygon];
    }

    for (const UInt32 shell : shells)
    {
        checkInterrupt();
        const UInt32 polygon = area_ring_polygon[rings[shell].area_ring];
        writeRing(rings[shell], fixed);
        for (size_t i = hole_begin[polygon]; i < hole_begin[polygon + 1]; ++i)
        {
            checkInterrupt();
            writeRing(rings[holes_sorted[i]], fixed);
        }
        fixed.endPolygon();
    }
    return true;
}

/// Writes the polygons of the area in the order of JTS. Returns false if it cannot be found.
bool RingFixer::arrange(bool counterclockwise_first, Geometry & fixed)
{
    if (!buildGraph() || !markResultEdges())
        return false;

    fixed.clear(GeometryType::MultiPolygon);
    const UInt8 first_side = counterclockwise_first ? counterclockwise_side : clockwise_side;
    const UInt8 second_side = counterclockwise_first ? clockwise_side : counterclockwise_side;
    if (!buildSide(first_side, fixed) || !buildSide(second_side, fixed))
        return false;

    /// Every ring of the area is written at most once, so if the numbers are the same, all of them are written.
    if (fixed.polygon_ends.size() != area.polygonCount() || fixed.part_ends.size() != area.partCount())
        return false;
    fixed.unwrapSingle();
    return true;
}

void RingFixer::fix(PointsView ring, OverlayEngine & engine, ValidityWorkspace & validity, Geometry & fixed)
{
    fixed.clear(GeometryType::Polygon);
    is_arranged = true;
    coordinates.clear();
    for (size_t i = 0; i < ring.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (coordinates.empty() || !(coordinates.back() == ring[i]))
            coordinates.push_back(ring[i]);
    }
    /// `LinearRing.MINIMUM_VALID_SIZE` of JTS without the closing point: such a ring has no area.
    if (coordinates.size() < 3)
        return;
    const PointsView points(coordinates.data(), coordinates.size());

    /// A ring that is valid is the result itself, clockwise, from the same point.
    const Part part{coordinates.data(), coordinates.size(), true};
    const GeometryView as_polygon{Dimension::Areal, std::span<const Part>(&part, 1), GeometryType::Polygon};
    if (checkValidity(as_polygon, false, validity).valid)
    {
        const size_t start = fixed.points.size();
        fixed.add(points);
        if (isCounterClockwise(points))
            reverseWithInterrupt(fixed.points.data() + start, fixed.points.data() + fixed.points.size());
        fixed.endPart();
        return;
    }

    curves.clear();
    if (!curves.add(points, 0))
        return;
    engine.polygonsByWinding(curves, WindingRule::NonZero, area);
    if (area.empty())
        return;

    is_arranged = arrange(signedAreaOfRing(points) > 0, fixed);
    if (!is_arranged)
        std::swap(fixed, area);
}

}
