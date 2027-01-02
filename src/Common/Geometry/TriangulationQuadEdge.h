#pragma once

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Predicates.h>
#include <Common/Geometry/TriangulationPredicates.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <span>

/** The quad-edge subdivision of the incremental Delaunay triangulation (L. Guibas, J. Stolfi, "Primitives for the
  * Manipulation of General Subdivisions and the Computation of Voronoi Diagrams"), with the insertion of sites as in
  * `IncrementalDelaunayTriangulator` and `QuadEdgeSubdivision` of JTS, which GEOS (and so PostGIS) follows: the same
  * frame triangle around the sites, the same order of the new edges and of the flips. So the list of the edges in the
  * order of their creation, which the order of the Voronoi cells depends on, and the choice between the triangulations
  * of points on one circle are the same.
  *
  * An edge is not an object: the four directed edges of an undirected edge and of its dual (a "quartet") are four
  * consecutive records of one array, and a directed edge is the index of its record. Records 0 and 2 of a quartet are
  * the edge in its two directions, records 1 and 3 are the dual edge (from the face on one side to the face on the
  * other).
  *
  * The walk to the triangle of a new site. The sites are inserted in the order of their coordinates, so a new site is
  * outside of the convex hull of the previous ones. GEOS starts every walk from the first edge of the frame (found
  * by experiments with PostGIS: its results and its times), and the walk is long: about n^(1/3) steps for n uniformly
  * distributed sites, n^(1/2) for a grid, n for sites on a circle. JTS starts the walk from the edge found for the
  * previous site, which has about the same x but any y: about n^(1/2) steps for uniformly distributed sites.
  * Whatever the start, the triangle found is the same, but the walk ends at another of its three edges, and that edge
  * decides the order of creation of the new edges (so the order of the Voronoi cells and their first vertices) and
  * which two vertices the site is compared with under a tolerance (so which sites are skipped). The triangulation
  * itself does not depend on it if there is no tolerance.
  *
  * So there are two kinds of walks here. The walk from the frame gives the results of PostGIS; the caller gives the
  * number of steps that such walks may take in total (see `frame_walk_steps`), so that the time is bounded on any
  * input. The short walk starts from an edge of a site that was inserted lately and has about the same y: the sites
  * are divided by y into about n^(1/2) groups of about the same size, and the last edge of every group is
  * remembered; that site is the nearest one to the right border of the triangulation in its group, so the walk takes
  * a few steps.
  */

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Geo::Detail
{

class QuadEdgeSubdivision
{
public:
    using Edge = UInt32;

    struct Record
    {
        /// The next edge counterclockwise around the origin.
        Edge next;
        /// The vertex where the edge starts; for a dual edge: a number given to the face (see `setFace`).
        UInt32 origin;
    };

    /// The sites are distinct and sorted by x, then y. The frame triangle is built around `envelope`,
    /// which contains the sites. A site nearer than `tolerance` to a vertex is skipped, and a site nearer than a
    /// thousandth of it to an edge is inserted into the edge. `force_convex`: keep the triangles along the boundary
    /// of the convex hull of the sites that the frame vertices (they are not at infinity) would otherwise take away.
    /// `frame_walk_steps_`: the walks to the triangles of the sites start from the frame, as in GEOS, until they
    /// have taken that many steps in total, and from the edge found for the previous site after that.
    QuadEdgeSubdivision(
        std::span<const Point> sites_, const Box & envelope, Float64 tolerance_, bool force_convex_, size_t frame_walk_steps_)
        : site_count(sites_.size())
        , tolerance(tolerance_)
        , edge_coincidence_tolerance(tolerance_ / 1000)
        , force_convex(force_convex_)
        , frame_walk_steps(frame_walk_steps_)
    {
        /// Three edges per site and the frame; one more per site that is inserted into an edge.
        if (site_count > max_sites)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many points for a triangulation: {}", site_count);

        /// Tens of millions of sites are copied in blocks, with a look at the query between them.
        vertices.reserve(site_count + 3);
        appendWithInterrupt(vertices, sites_);

        const Float64 delta_x = envelope.max_corner.x - envelope.min_corner.x;
        const Float64 delta_y = envelope.max_corner.y - envelope.min_corner.y;
        const Float64 frame_size = std::max(delta_x, delta_y) * 10.0;
        vertices.emplace_back((envelope.max_corner.x + envelope.min_corner.x) / 2.0, envelope.max_corner.y + frame_size);
        vertices.emplace_back(envelope.min_corner.x - frame_size, envelope.min_corner.y - frame_size);
        vertices.emplace_back(envelope.max_corner.x + frame_size, envelope.min_corner.y - frame_size);

        /// The frame is not a triangle if the extent of the sites is nothing next to the magnitude of their coordinates
        /// (the sites are then on a vertical or a horizontal line) or if it overflows.
        const Point & top = vertices[site_count];
        const Point & left = vertices[site_count + 1];
        const Point & right = vertices[site_count + 2];
        const bool is_finite = std::isfinite(top.x) && std::isfinite(top.y) && std::isfinite(left.x) && std::isfinite(left.y)
            && std::isfinite(right.x) && std::isfinite(right.y);
        if (!is_finite || sideExact(top, left, right) <= 0)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot triangulate points whose extent is too small or too large relative to their coordinates");

        records.reserve(4 * (3 * site_count + 3));

        const Edge ea = makeEdge(frameVertex(0), frameVertex(1));
        const Edge eb = makeEdge(frameVertex(1), frameVertex(2));
        splice(sym(ea), eb);
        const Edge ec = makeEdge(frameVertex(2), frameVertex(0));
        splice(sym(eb), ec);
        splice(sym(ec), ea);
        starting_edge = ea;
        last_inserted = ea;
        divideSitesIntoGroups();

        for (UInt32 site = 0; site < site_count; ++site)
        {
            checkInterrupt();
            insertSite(site);
        }
    }

    /// Navigation: the names of the operations are the ones of the paper.

    static Edge rot(Edge e) { return (e & ~3U) | ((e + 1) & 3U); }
    static Edge invRot(Edge e) { return (e & ~3U) | ((e + 3) & 3U); }
    static Edge sym(Edge e) { return e ^ 2U; }
    [[nodiscard]] Edge oNext(Edge e) const { return records[e].next; }
    [[nodiscard]] Edge oPrev(Edge e) const { return rot(records[rot(e)].next); }
    [[nodiscard]] Edge dPrev(Edge e) const { return invRot(records[invRot(e)].next); }
    [[nodiscard]] Edge lNext(Edge e) const { return rot(records[invRot(e)].next); }
    [[nodiscard]] Edge lPrev(Edge e) const { return sym(records[e].next); }

    [[nodiscard]] UInt32 orig(Edge e) const { return records[e].origin; }
    [[nodiscard]] UInt32 dest(Edge e) const { return records[e ^ 2U].origin; }

    [[nodiscard]] const Point & point(UInt32 vertex) const { return vertices[vertex]; }
    [[nodiscard]] size_t siteCount() const { return site_count; }
    [[nodiscard]] bool isFrameVertex(UInt32 vertex) const { return vertex >= site_count; }
    [[nodiscard]] bool isFrameEdge(Edge e) const { return isFrameVertex(orig(e)) || isFrameVertex(dest(e)); }

    /// The undirected edges (with their duals) in the order of their creation: the quartet `i` is the edges
    /// `4 * i .. 4 * i + 3`. A quartet that was removed by an insertion into an edge is not alive.
    [[nodiscard]] size_t quartetCount() const { return records.size() / 4; }
    [[nodiscard]] bool isAlive(size_t quartet) const { return removed.empty() || !removed[quartet]; }

    [[nodiscard]] Edge startingEdge() const { return starting_edge; }

    /// The number given to the face on the left of the edge `e` by the caller (the number of its Voronoi vertex).
    void setFace(Edge e, UInt32 face) { records[rot(e)].origin = face; }
    [[nodiscard]] UInt32 face(Edge e) const { return records[rot(e)].origin; }

    /// The site was not inserted: it is within the tolerance of another one.
    [[nodiscard]] size_t skippedSiteCount() const { return skipped_sites; }

    /// The number of steps of all the walks to the triangles of the sites.
    [[nodiscard]] size_t locateStepCount() const { return locate_steps; }
    /// The walks have used up `frame_walk_steps`: the order of the edges can differ from the one of GEOS.
    [[nodiscard]] bool isFrameWalkExhausted() const { return frame_walk_exhausted; }

private:
    /// The edges are numbered by `UInt32`, four per quartet, and there are up to four quartets per site.
    static constexpr size_t max_sites = (1ULL << 28) - 16;

    size_t site_count;
    Float64 tolerance;
    Float64 edge_coincidence_tolerance;
    bool force_convex;

    /// The sites, then the three vertices of the frame.
    Vector<Point> vertices;
    Vector<Record> records;
    /// By quartet; empty while no quartet is removed.
    Vector<UInt8> removed;
    Edge starting_edge = 0;
    size_t skipped_sites = 0;

    /// For the short walks: the bounds of the groups of sites by y (in ascending order, one less than the groups),
    /// and by group: an edge that started in the last inserted site of the group when it was created
    /// (it can be turned to other sites by flips, but only to the ones inserted later, which are as good).
    static constexpr Edge no_edge = static_cast<Edge>(-1);
    Vector<Float64> group_bounds;
    Vector<Edge> group_edges;
    Edge last_inserted = 0;
    /// The steps that the walks from the frame may still take.
    size_t frame_walk_steps;
    bool frame_walk_exhausted = false;
    size_t locate_steps = 0;

    [[nodiscard]] UInt32 frameVertex(size_t i) const { return static_cast<UInt32>(site_count + i); }

    Edge makeEdge(UInt32 origin, UInt32 destination)
    {
        const Edge base = static_cast<Edge>(records.size());
        records.resize(records.size() + 4);
        records[base] = Record{base, origin};
        records[base + 1] = Record{base + 3, 0};
        records[base + 2] = Record{base + 2, destination};
        records[base + 3] = Record{base + 1, 0};
        if (!removed.empty())
            removed.push_back(0);
        return base;
    }

    void splice(Edge a, Edge b)
    {
        const Edge alpha = rot(records[a].next);
        const Edge beta = rot(records[b].next);
        const Edge t1 = records[b].next;
        const Edge t2 = records[a].next;
        const Edge t3 = records[beta].next;
        const Edge t4 = records[alpha].next;
        records[a].next = t1;
        records[b].next = t2;
        records[alpha].next = t3;
        records[beta].next = t4;
    }

    /// A new edge from the destination of `a` to the origin of `b`, so that the three have the same left face.
    Edge connect(Edge a, Edge b)
    {
        const UInt32 origin = dest(a);
        const UInt32 destination = orig(b);
        /// `makeEdge` can move the records, but `a` and `b` are indexes.
        const Edge e = makeEdge(origin, destination);
        splice(e, lNext(a));
        splice(sym(e), b);
        return e;
    }

    /// Turns the edge inside the quadrilateral of its two triangles.
    void swap(Edge e)
    {
        const Edge a = oPrev(e);
        const Edge b = oPrev(sym(e));
        splice(e, a);
        splice(sym(e), b);
        splice(e, lNext(a));
        splice(sym(e), lNext(b));
        records[e].origin = dest(a);
        records[sym(e)].origin = dest(b);
    }

    void removeEdge(Edge e)
    {
        splice(e, oPrev(e));
        splice(sym(e), oPrev(sym(e)));
        if (removed.empty())
            removed.resize(records.size() / 4, 0);
        removed[e / 4] = 1;
    }

    /// The point is strictly on the right of the edge.
    [[nodiscard]] bool rightOf(const Point & p, Edge e) const { return sideExact(vertices[orig(e)], vertices[dest(e)], p) < 0; }

    static Float64 distance(const Point & a, const Point & b)
    {
        const Float64 dx = a.x - b.x;
        const Float64 dy = a.y - b.y;
        return std::sqrt(dx * dx + dy * dy);
    }

    static Float64 distanceToSegment(const Point & p, const Point & a, const Point & b)
    {
        if (a.x == b.x && a.y == b.y)
            return distance(p, a);
        const Float64 squared_length = (b.x - a.x) * (b.x - a.x) + (b.y - a.y) * (b.y - a.y);
        const Float64 r = ((p.x - a.x) * (b.x - a.x) + (p.y - a.y) * (b.y - a.y)) / squared_length;
        if (r <= 0.0)
            return distance(p, a);
        if (r >= 1.0)
            return distance(p, b);
        const Float64 s = ((a.y - p.y) * (b.x - a.x) - (a.x - p.x) * (b.y - a.y)) / squared_length;
        return std::abs(s) * std::sqrt(squared_length);
    }

    void divideSitesIntoGroups()
    {
        /// The bounds are taken from a sample of the sites, so that the groups are about equal for any distribution.
        const size_t group_count = std::max<size_t>(1, static_cast<size_t>(std::sqrt(static_cast<Float64>(site_count))));
        const size_t sample_size = std::min(site_count, 16 * group_count);
        Vector<Float64> sample;
        sample.reserve(sample_size);
        for (size_t i = 0; i < sample_size; ++i)
            sample.push_back(vertices[i * site_count / sample_size].y);
        std::sort(sample.begin(), sample.end());

        group_bounds.reserve(group_count - 1);
        for (size_t group = 1; group < group_count; ++group)
            group_bounds.push_back(sample[group * sample_size / group_count]);
        assignWithInterrupt(group_edges, group_count, no_edge);
    }

    [[nodiscard]] size_t groupOf(const Point & p) const
    {
        return static_cast<size_t>(std::upper_bound(group_bounds.begin(), group_bounds.end(), p.y) - group_bounds.begin());
    }

    /// The start of a short walk: of the edges remembered for the group of the point, for the two groups next to it,
    /// and for the last inserted site, the one that starts nearest to the point.
    [[nodiscard]] Edge startOfShortWalk(const Point & p, size_t group) const
    {
        Edge best = starting_edge;
        Float64 best_distance = std::numeric_limits<Float64>::infinity();
        auto consider = [&](Edge e)
        {
            if (e == no_edge || (!removed.empty() && removed[e / 4]))
                return;
            const Point & origin = vertices[orig(e)];
            const Float64 dx = origin.x - p.x;
            const Float64 dy = origin.y - p.y;
            const Float64 distance = dx * dx + dy * dy;
            if (distance < best_distance)
            {
                best = e;
                best_distance = distance;
            }
        };
        consider(last_inserted);
        consider(group_edges[group]);
        if (group > 0)
            consider(group_edges[group - 1]);
        if (group + 1 < group_edges.size())
            consider(group_edges[group + 1]);
        return best;
    }

    /// An edge of the triangle that has the point inside or on its border, or an edge that ends in the point.
    /// Which of the edges of the triangle it is depends on where the walk starts.
    Edge locate(const Point & p, size_t group)
    {
        const bool from_frame = frame_walk_steps > 0;
        Edge e = from_frame ? starting_edge : startOfShortWalk(p, group);

        /// The walk does not come to the same edge twice in a Delaunay triangulation. But the triangles along the
        /// boundary are not Delaunay with `force_convex`, nor is anything certain if the coordinates overflow.
        /// The walk from the frame fails where the one of GEOS does (it gives up after as many steps as there are edges).
        const size_t max_steps = from_frame ? records.size() / 4 : records.size();
        size_t steps = 0;
        while (true)
        {
            ++steps;
            if (steps > max_steps)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate: cannot locate the point ({}, {})", p.x, p.y);
            /// A walk from the frame is as long as the triangulation is wide.
            if ((steps & 255) == 0)
                checkInterrupt(256);

            if (p == vertices[orig(e)] || p == vertices[dest(e)])
                break;
            if (rightOf(p, e))
                e = sym(e);
            else if (!rightOf(p, oNext(e)))
                e = oNext(e);
            else if (!rightOf(p, dPrev(e)))
                e = dPrev(e);
            else
                break;
        }

        locate_steps += steps;
        if (from_frame)
        {
            frame_walk_steps -= std::min(frame_walk_steps, steps);
            frame_walk_exhausted = frame_walk_steps == 0;
        }
        return e;
    }

    /// The edge is on the boundary of the triangulation of the sites (one of its ends is a frame vertex, as the frame
    /// stands for the infinity) and the boundary is concave at its other end.
    [[nodiscard]] bool isConcaveBoundary(Edge e) const
    {
        if (isFrameVertex(dest(e)))
            return isConcaveAtOrigin(e);
        if (isFrameVertex(orig(e)))
            return isConcaveAtOrigin(sym(e));
        return false;
    }

    [[nodiscard]] bool isConcaveAtOrigin(Edge e) const
    {
        const Point & p = vertices[orig(e)];
        const Point & previous = vertices[dest(oPrev(e))];
        const Point & next = vertices[dest(oNext(e))];
        return sideExact(previous, next, p) > 0;
    }

    [[nodiscard]] bool isBetweenFrameAndInserted(Edge e, UInt32 inserted) const
    {
        const UInt32 v1 = dest(oNext(e));
        const UInt32 v2 = dest(oPrev(e));
        return (v1 == inserted && isFrameVertex(v2)) || (v2 == inserted && isFrameVertex(v1));
    }

    void insertSite(UInt32 site)
    {
        const Point p = vertices[site];
        const size_t group = groupOf(p);
        Edge e = locate(p, group);

        if (tolerance > 0)
        {
            if (distance(p, vertices[orig(e)]) < tolerance || distance(p, vertices[dest(e)]) < tolerance)
            {
                ++skipped_sites;
                return;
            }
            if (distanceToSegment(p, vertices[orig(e)], vertices[dest(e)]) < edge_coincidence_tolerance)
            {
                /// The point is on the edge: the edge is removed, and the point is connected to the four corners
                /// of the quadrilateral that is left.
                e = oPrev(e);
                removeEdge(oNext(e));
            }
        }

        /// The faces around are triangles (or the quadrilateral), but if the predicates are not exact
        /// (the coordinates overflow or underflow in them), nothing is certain: the loops are bounded.
        const size_t max_steps = records.size() + 64;
        size_t steps = 0;
        auto check_steps = [&]
        {
            ++steps;
            if (steps > max_steps)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot triangulate: cannot insert the point ({}, {})", p.x, p.y);
            /// A point that is on one circle with many sites is connected to all of them, and all these edges are examined.
            if ((steps & 63) == 0)
                checkInterrupt(64);
        };

        /// Connect the new point to the vertices of the face it is in.
        Edge base = makeEdge(orig(e), site);
        splice(base, e);
        const Edge start_edge = base;
        do
        {
            check_steps();
            base = connect(e, sym(base));
            e = oPrev(base);
        } while (lNext(e) != start_edge);

        last_inserted = sym(start_edge);
        group_edges[group] = last_inserted;

        /// Examine the edges opposite to the new point, and flip the ones that are not Delaunay.
        while (true)
        {
            check_steps();
            const Edge t = oPrev(e);
            bool flip = rightOf(vertices[dest(t)], e) && inCircleSign(vertices[orig(e)], vertices[dest(t)], vertices[dest(e)], p) > 0;

            if (force_convex)
            {
                if (isConcaveBoundary(e))
                    flip = true;
                else if (isBetweenFrameAndInserted(e, site))
                    flip = false;
            }

            if (flip)
            {
                swap(e);
                e = oPrev(e);
                continue;
            }
            if (oNext(e) == start_edge)
                return;
            e = lPrev(oNext(e));
        }
    }
};

}

}
