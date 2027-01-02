#include <Common/Geometry/Geography.h>

#include <Common/Exception.h>
#include <Common/Geometry/GeographyGeodesic.h>
#include <Common/Geometry/GeographySphere.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/PackedTreeSize.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <memory>
#include <numbers>
#include <optional>

/** The nearest points of two geometries on the sphere, and what follows from them: the distance, `ST_DWithin`,
  * `ST_ClosestPoint`, `ST_ShortestLine`, `ST_Intersects`.
  *
  * The points are unit vectors, so the calculations need no trigonometric functions except the conversions
  * of the coordinates. An edge is the shorter arc of the great circle through its ends.
  *
  * The distance between two geometries is zero if a point of one of them is inside a polygon of the other one,
  * or if their edges cross; otherwise it is the smallest distance from an end of an edge to an edge.
  * For large geometries the pairs of edges are not all compared: the edges of every geometry are in a tree of caps
  * (a cap is a center and an angular radius that covers a run of consecutive edges), and a pair of caps that are
  * farther from each other than the best distance found so far is skipped with everything inside.
  * For the predicates (`ST_DWithin`, `ST_Intersects`) the search starts as if a pair of points at the distance
  * in question was found already, so the geometries that are far from each other are told by their caps alone.
  *
  * The interior of a ring is the smaller of the two parts of the sphere. Whether a point is inside is found
  * by the parity of the number of the edges that the arc from the point to a reference point crosses.
  * The reference point is known to be inside or outside by the sum of the signed areas of the triangles that
  * the edges make with the point opposite to it: the sum is the area of the part of the sphere that does not
  * contain the reference point (it follows from the count of how many times the triangles cover every point).
  */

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

using namespace GeographyDetail;

constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();

/// A cap of this radius or larger is not used to reject anything: the bounds are for caps smaller than a hemisphere.
constexpr Float64 max_cap_radius = 1.5;

inline Float64 sq(Float64 x)
{
    return x * x;
}

/// The nearest points of two geometries found so far.
struct NearestPoints
{
    /// The square of the chord between the points.
    Float64 squared_chord = infinity;
    Vec3 point_a;
    Vec3 point_b;
    /// The index of the vertex of the geometry if the point is its vertex.
    size_t vertex_a = npos;
    size_t vertex_b = npos;
    /// The coordinates of the points, when the search is finished.
    Point coordinates_a;
    Point coordinates_b;

    void consider(const Vec3 & pa, size_t va, const Vec3 & pb, size_t vb)
    {
        const Float64 c2 = squaredChord(pa, pb);
        /// The first pair is the nearest so far, and a pair is compared with the best one by the angles:
        /// the chords of the pairs of nearly opposite points are equal.
        if (squared_chord == infinity ? c2 < infinity : isNearerPair(pa, pb, c2, point_a, point_b, squared_chord))
        {
            squared_chord = c2;
            point_a = pa;
            point_b = pb;
            vertex_a = va;
            vertex_b = vb;
        }
    }

    /// The angle between the points.
    [[nodiscard]] Float64 angle() const { return squared_chord == 0 ? 0 : angleBetween(point_a, point_b); }
};

/// Two points are surely on the different sides of a plane: `x` and `y` are their scalar products with a normal
/// to the plane, and `squared_normal` is the squared length of the normal. A product that is not larger than its rounding
/// error is the one of a point of the plane. Without it, two arcs of one great circle (two parts of a meridian,
/// for example) would cross each other by the signs of the rounding errors, wherever they are.
inline bool areOnOppositeSides(Float64 x, Float64 y, Float64 squared_normal)
{
    if (!((x > 0 && y < 0) || (x < 0 && y > 0)))
        return false;
    constexpr Float64 squared_relative_error = 1e-30;
    const Float64 bound = squared_relative_error * squared_normal;
    return x * x > bound && y * y > bound;
}

/// The nearest points of two edges: the point where they cross, or an end of one of them and the nearest point of the other.
inline void nearestOfEdges(const Edge & ea, const Edge & eb, NearestPoints & best)
{
    const bool a_is_arc = ea.squared_normal > 0;
    const bool b_is_arc = eb.squared_normal > 0;

    if (a_is_arc && b_is_arc)
    {
        /// The arcs cross if the ends of each one are on the different sides of the plane of the other one,
        /// and the points where the arcs meet the line of the intersection of the planes are on the same side of the sphere.
        /// An arc that only touches the other one with its end is found below, as the end and its nearest point.
        const Float64 a1 = dot(ea.a, eb.normal);
        const Float64 a2 = dot(ea.b, eb.normal);
        if (areOnOppositeSides(a1, a2, eb.squared_normal))
        {
            const Float64 b1 = dot(eb.a, ea.normal);
            const Float64 b2 = dot(eb.b, ea.normal);
            if (areOnOppositeSides(b1, b2, ea.squared_normal))
            {
                const Vec3 xa = ea.a * std::fabs(a2) + ea.b * std::fabs(a1);
                const Vec3 xb = eb.a * std::fabs(b2) + eb.b * std::fabs(b1);
                if (dot(xa, xb) > 0)
                {
                    best.squared_chord = 0;
                    best.point_a = normalized(xa);
                    best.point_b = best.point_a;
                    best.vertex_a = npos;
                    best.vertex_b = npos;
                    return;
                }
            }
        }
    }

    Vec3 point;
    size_t vertex = npos;
    if (a_is_arc || !b_is_arc)
    {
        nearestOnEdge(eb.a, ea, point, vertex);
        best.consider(point, vertex, eb.a, eb.index_a);
        if (b_is_arc)
        {
            nearestOnEdge(eb.b, ea, point, vertex);
            best.consider(point, vertex, eb.b, eb.index_b);
        }
    }
    if (b_is_arc)
    {
        nearestOnEdge(ea.a, eb, point, vertex);
        best.consider(ea.a, ea.index_a, point, vertex);
        if (a_is_arc)
        {
            nearestOnEdge(ea.b, eb, point, vertex);
            best.consider(ea.b, ea.index_b, point, vertex);
        }
    }
}

/// The signed area of the triangle of three points of the sphere, in (-2 * pi, 2 * pi): positive if the points
/// are counterclockwise when seen from outside. A. Eriksson, "On the measure of solid angles",
/// Mathematics Magazine 63 (1990), 184-187.
inline Float64 triangleArea(const Vec3 & a, const Vec3 & b, const Vec3 & c)
{
    return 2 * std::atan2(dot(a, cross(b, c)), 1 + dot(a, b) + dot(b, c) + dot(c, a));
}

/// A cap can have a common point with the arc from `p` to `q`; `unit_normal` is the unit normal to the plane of the arc.
inline bool capCanTouchArc(const Vec3 & center, Float64 radius, const Vec3 & p, const Vec3 & q, const Vec3 & unit_normal)
{
    if (radius >= max_cap_radius)
        return true;
    /// The sine of the distance from the center to the great circle. If it is larger than the radius,
    /// the distance is larger too.
    const Float64 s = dot(center, unit_normal);
    if (std::fabs(s) > radius)
        return false;
    /// The nearest point of the great circle is inside the arc.
    if (dot(cross(p, center), unit_normal) >= 0 && dot(cross(center, q), unit_normal) >= 0)
        return true;
    /// Otherwise the nearest point of the arc is its end. A chord is shorter than its angle.
    const Float64 squared_radius = sq(radius);
    return squaredChord(center, p) <= squared_radius || squaredChord(center, q) <= squared_radius;
}

/// A geometry prepared for the search: its points as vectors, the tree of caps over its edges,
/// and what is needed to tell if a point is inside its rings.
class SphereGeometry
{
public:
    SphereGeometry() = default;

    /// Takes another geometry. The memory of the previous one is used again.
    void assign(const GeometryView & geometry)
    {
        dimension = geometry.dimension;
        is_finite = true;
        vertices.clear();
        coordinates.clear();
        ends_edge_run.clear();
        rings.clear();
        nodes.clear();
        level_offsets.clear();

        size_t count = 0;
        for (const Part & part : geometry.parts)
            count += part.size + 1;
        checkInterrupt(count);
        vertices.reserve(count);
        coordinates.reserve(count);
        ends_edge_run.reserve(count);
        rings.reserve(geometry.parts.size());

        const bool is_pointlike = dimension == Dimension::Pointlike;
        const bool is_areal = dimension == Dimension::Areal;
        for (const Part & part : geometry.parts)
        {
            /// A part of a few points is a step: a geometry can have millions of them, and the vector of a point
            /// is a sine and a cosine of each of its coordinates.
            checkInterrupt();
            Ring ring;
            ring.begin = vertices.size();
            ring.starts_polygon = part.starts_polygon;
            /// The steps are counted above, but a line of millions of points is seconds of work: it is gone through
            /// in blocks, with a look at the query between them.
            const Point * const part_points = part.data;
            const size_t part_size = part.size;
            forEachIndexWithInterrupt(0, part_size, [&](size_t i)
            {
                const Point & point = part_points[i];
                /// The last point of a ring repeats the first one.
                const bool is_closing = i != 0 && i + 1 == part_size && point == part_points[0];
                const Vec3 vertex = is_closing ? vertices[ring.begin] : toVector(point);
                vertices.push_back(vertex);
                is_finite = is_finite && std::isfinite(vertex.x + vertex.y + vertex.z);
                coordinates.push_back(point);
                ends_edge_run.push_back(is_pointlike);
            });
            /// A ring that is not closed gets its closing edge.
            if (is_areal && part.size > 1 && !(part.data[0] == part.data[part.size - 1]))
            {
                vertices.push_back(vertices[ring.begin]);
                coordinates.push_back(part.data[0]);
                ends_edge_run.push_back(false);
            }
            if (part.size != 0)
                ends_edge_run.back() = true;
            ring.end = vertices.size();
            rings.push_back(ring);
        }
    }

    SphereGeometry(const SphereGeometry &) = delete;
    SphereGeometry & operator=(const SphereGeometry &) = delete;

    [[nodiscard]] bool empty() const { return vertices.empty(); }
    /// No coordinate is NaN or infinite.
    [[nodiscard]] bool isFinite() const { return is_finite; }
    [[nodiscard]] size_t size() const { return vertices.size(); }
    [[nodiscard]] bool isAreal() const { return dimension == Dimension::Areal; }
    [[nodiscard]] const Vec3 & vertex(size_t index) const { return vertices[index]; }
    [[nodiscard]] const Point & coordinatesOf(size_t index) const { return coordinates[index]; }

    /// The edge that starts in the vertex: the arc to the next vertex, or the vertex alone if it is the last one
    /// of a line or of a ring, or a point of a multi-point.
    [[nodiscard]] Edge edge(size_t index) const
    {
        if (ends_edge_run[index])
            return Edge(vertices[index], index);
        return Edge(vertices[index], index, vertices[index + 1], index + 1);
    }

    /// Calls `f(index)` with one vertex of every connected part of the geometry: if the edges of the geometry do not
    /// touch the boundary of a polygon, the part is inside the polygon if and only if this vertex is.
    /// Stops and returns true if a call returns true.
    template <typename F>
    bool anyOfRepresentatives(F && f) const
    {
        if (dimension == Dimension::Pointlike)
        {
            for (size_t i = 0; i < vertices.size(); ++i)
                if (f(i))
                    return true;
            return false;
        }
        for (const Ring & ring : rings)
            if (ring.begin != ring.end && f(ring.begin))
                return true;
        return false;
    }

    /// The point is inside a polygon of the geometry (not in its holes). For a point of the boundary
    /// the result is not defined: the distance to the boundary tells about it. The tree is used if `use_tree` is set
    /// (it must be built then), not whenever there is one: a geometry that is kept between the calls has its tree
    /// from the calls before, and the result of a call must not depend on them.
    bool contains(const Vec3 & p, bool use_tree)
    {
        if (dimension != Dimension::Areal)
            return false;
        /// It is called for a point of every part of the other geometry, and it looks at every ring.
        checkInterrupt(rings.size());
        bool inside = false;
        bool is_first = true;
        for (Ring & ring : rings)
        {
            if (ring.starts_polygon || is_first)
            {
                if (inside)
                    return true;
                inside = ringContains(ring, p, use_tree);
            }
            else if (inside && ringContains(ring, p, use_tree))
            {
                inside = false;
            }
            is_first = false;
        }
        return inside;
    }

    /// The tree of caps. The level 0 is the edges; a node of the next level covers `fanout` consecutive nodes.
    void buildTree()
    {
        if (!level_offsets.empty() || vertices.empty())
            return;

        const size_t count = vertices.size();
        checkInterrupt(count);
        nodes.reserve(packedTreeNodeCount(count, fanout));
        level_offsets.push_back(0);
        forEachIndexWithInterrupt(0, count, [&](size_t i) { nodes.push_back(capOfEdge(i)); });

        size_t level_begin = 0;
        size_t level_count = count;
        while (level_count > 1)
        {
            level_offsets.push_back(nodes.size());
            const size_t next_count = (level_count + fanout - 1) / fanout;
            forEachIndexWithInterrupt(0, next_count, [&](size_t i)
            {
                const size_t child_begin = level_begin + i * fanout;
                const size_t child_end = std::min(level_begin + level_count, child_begin + fanout);
                Vec3 sum;
                for (size_t child = child_begin; child < child_end; ++child)
                    sum = sum + nodes[child].center;
                const Float64 length = norm(sum);
                Cap cap;
                cap.center = length > 1e-9 ? sum * (1 / length) : nodes[child_begin].center;
                for (size_t child = child_begin; child < child_end; ++child)
                    cap.radius = std::max(
                        cap.radius, angleBoundOfChord(std::sqrt(squaredChord(cap.center, nodes[child].center))) + nodes[child].radius);
                cap.radius = std::min(pi, cap.radius * (1 + 1e-14) + 1e-15);
                nodes.push_back(cap);
            });
            level_begin = level_offsets.back();
            level_count = next_count;
        }
        level_offsets.push_back(nodes.size());
    }

    struct Cap
    {
        Vec3 center;
        /// The angle; every point of what the cap covers is not farther from the center.
        Float64 radius = 0;
    };

    static constexpr size_t fanout = 8;

    [[nodiscard]] size_t topLevel() const { return level_offsets.size() - 2; }
    [[nodiscard]] size_t levelSize(size_t level) const { return level_offsets[level + 1] - level_offsets[level]; }
    [[nodiscard]] const Cap & node(size_t level, size_t index) const { return nodes[level_offsets[level] + index]; }

private:
    struct Ring
    {
        /// The vertices of the ring (of the line, of the points): the last one of a ring repeats the first one.
        size_t begin = 0;
        size_t end = 0;
        bool starts_polygon = false;

        /// The end of the vertices where the edges of the ring start: every vertex but the last one.
        [[nodiscard]] size_t edgeEnd() const { return end > begin ? end - 1 : begin; }

        /// What `ringContains` needs is calculated when it is called for the first time.
        bool is_prepared = false;
        /// The cap that covers the ring.
        Cap cap;
        /// A point that is not on the ring, and whether it is inside.
        Vec3 reference;
        bool reference_is_inside = false;
    };

    Dimension dimension = Dimension::Pointlike;
    bool is_finite = true;
    Vector<Vec3> vertices;
    Vector<Point> coordinates;
    /// The vertex has no edge to the next one.
    Vector<UInt8> ends_edge_run;
    Vector<Ring> rings;
    Vector<Cap> nodes;
    Vector<size_t> level_offsets;

    [[nodiscard]] Cap capOfEdge(size_t index) const
    {
        Cap cap;
        const Vec3 & a = vertices[index];
        cap.center = a;
        if (ends_edge_run[index])
            return cap;
        const Vec3 & b = vertices[index + 1];
        if (sameVector(a, b))
            return cap;
        const Vec3 sum = a + b;
        const Float64 squared_length = squaredNorm(sum);
        /// The middle of an edge between nearly antipodal points is not known well: the cap is the whole sphere.
        if (squared_length < 1e-6)
        {
            cap.radius = pi;
            return cap;
        }
        cap.center = sum * (1 / std::sqrt(squared_length));
        const Float64 chord = std::sqrt(std::max(squaredChord(cap.center, a), squaredChord(cap.center, b)));
        cap.radius = angleBoundOfChord(chord) * (1 + 1e-14) + 1e-15;
        return cap;
    }

    /// The smallest squared chord from the point to the edges of the ring.
    [[nodiscard]] Float64 squaredChordToRing(const Ring & ring, const Vec3 & p) const
    {
        Float64 res = infinity;
        Vec3 point;
        size_t vertex = npos;
        forEachIndexWithInterrupt(ring.begin, ring.edgeEnd(), [&](size_t i)
        {
            nearestOnEdge(p, edge(i), point, vertex);
            res = std::min(res, squaredChord(p, point));
        });
        return res;
    }

    void prepareRing(Ring & ring) const
    {
        ring.is_prepared = true;
        if (ring.end - ring.begin < 2)
            return;
        checkInterrupt(ring.end - ring.begin);

        /// The middle of the ring: the direction of the sum of its points.
        const Vec3 * const vertex_data = vertices.data();
        Vec3 sum;
        forEachIndexWithInterrupt(ring.begin, ring.edgeEnd(), [&](size_t i) { sum = sum + vertex_data[i]; });
        const Float64 length = norm(sum);
        const Vec3 center = length > 1e-6 * static_cast<Float64>(ring.end - ring.begin) ? sum * (1 / length) : Vec3{0, 0, 1};

        Float64 max_squared_chord = 0;
        forEachIndexWithInterrupt(ring.begin, ring.edgeEnd(), [&](size_t i)
        {
            max_squared_chord = std::max(max_squared_chord, squaredChord(center, vertex_data[i]));
        });
        ring.cap.center = center;
        ring.cap.radius = std::min(pi, angleBoundOfChord(std::sqrt(max_squared_chord)) * (1 + 1e-14) + 1e-15);

        /// The reference point is the point opposite to the middle: it is far from the ring, unless the ring
        /// goes around the sphere. Then it is the one of several points that is the farthest from the ring.
        Vec3 reference = -center;
        if (ring.cap.radius > 2.5)
        {
            constexpr Float64 d = std::numbers::inv_sqrt3;
            const Vec3 candidates[] = {
                -center, center,
                Vec3{1, 0, 0}, Vec3{-1, 0, 0}, Vec3{0, 1, 0}, Vec3{0, -1, 0}, Vec3{0, 0, 1}, Vec3{0, 0, -1},
                Vec3{d, d, d}, Vec3{d, d, -d}, Vec3{d, -d, d}, Vec3{d, -d, -d},
                Vec3{-d, d, d}, Vec3{-d, d, -d}, Vec3{-d, -d, d}, Vec3{-d, -d, -d},
            };
            Float64 best = -1;
            for (const Vec3 & candidate : candidates)
            {
                const Float64 squared_chord = squaredChordToRing(ring, candidate);
                if (squared_chord > best)
                {
                    best = squared_chord;
                    reference = candidate;
                }
            }
        }

        /// The sum of the areas of the triangles of the edges and the point opposite to the reference point is the area
        /// of the part of the sphere that does not contain the reference point (with a sign that tells on which side
        /// of the ring this part is). The interior is the smaller part.
        const Vec3 apex = -reference;
        Float64 area = 0;
        forEachIndexWithInterrupt(ring.begin, ring.edgeEnd(), [&](size_t i)
        {
            area += triangleArea(apex, vertex_data[i], vertex_data[i + 1]);
        });
        ring.reference = reference;
        ring.reference_is_inside = std::fabs(area) > 2 * pi;
    }

    /// The edge that starts in the vertex crosses the arc from `p` to `q`; `normal` is a normal to the plane of the arc.
    /// A vertex that is exactly on the plane is taken as being on its positive side, so an arc through a vertex
    /// is counted once if the ring crosses the arc there and twice or never if it only touches it.
    [[nodiscard]] bool edgeCrossesArc(size_t index, const Vec3 & p, const Vec3 & q, const Vec3 & normal) const
    {
        const Vec3 & a = vertices[index];
        const Vec3 & b = vertices[index + 1];
        const Float64 da = dot(normal, a);
        const Float64 db = dot(normal, b);
        if ((da >= 0) == (db >= 0))
            return false;
        /// The point where the edge meets the plane of the arc.
        const Vec3 x = a * std::fabs(db) + b * std::fabs(da);
        return dot(cross(p, x), normal) >= 0 && dot(cross(x, q), normal) > 0;
    }

    /// How many edges of the ring cross the arc from `p` to `q`, by the tree: the nodes of `level` from `index` on
    /// that cover the edges of the ring.
    [[nodiscard]] size_t countCrossingsInTree(
        const Ring & ring, size_t level, size_t index, const Vec3 & p, const Vec3 & q, const Vec3 & unit_normal) const
    {
        /// The edges that a node of the level covers.
        size_t span = 1;
        for (size_t i = 0; i < level; ++i)
            span *= fanout;

        size_t count = 0;
        const size_t level_size = levelSize(level);
        const size_t end = level == topLevel() ? level_size : std::min(level_size, index + fanout);
        checkInterrupt(end - index);
        for (size_t i = index; i < end; ++i)
        {
            const size_t first_edge = i * span;
            if (first_edge + span <= ring.begin || first_edge + 1 >= ring.end)
                continue;
            const Cap & cap = node(level, i);
            if (!capCanTouchArc(cap.center, cap.radius, p, q, unit_normal))
                continue;
            if (level == 0)
                count += !ends_edge_run[i] && edgeCrossesArc(i, p, q, unit_normal);
            else
                count += countCrossingsInTree(ring, level - 1, i * fanout, p, q, unit_normal);
        }
        return count;
    }

    [[nodiscard]] size_t countCrossings(const Ring & ring, const Vec3 & p, const Vec3 & q, bool use_tree) const
    {
        const Vec3 normal = cross(p, q);
        if (use_tree && ring.end - ring.begin > 2 * fanout)
            return countCrossingsInTree(ring, topLevel(), 0, p, q, normalized(normal));

        checkInterrupt(ring.end - ring.begin);
        size_t count = 0;
        forEachIndexWithInterrupt(ring.begin, ring.edgeEnd(), [&](size_t i) { count += edgeCrossesArc(i, p, q, normal); });
        return count;
    }

    bool ringContains(Ring & ring, const Vec3 & p, bool use_tree) const
    {
        if (ring.end - ring.begin < 4)
            return false;
        if (!ring.is_prepared)
            prepareRing(ring);

        /// The part of the sphere outside of a cap that covers the ring is larger than a hemisphere,
        /// so it is not the interior.
        if (ring.cap.radius < max_cap_radius && squaredChord(p, ring.cap.center) > sq(ring.cap.radius))
            return false;

        size_t crossings = 0;
        if (dot(p, ring.reference) > -0.75)
        {
            crossings = countCrossings(ring, p, ring.reference, use_tree);
        }
        else
        {
            /// The point is nearly opposite to the reference point, and the arc between them is not defined well:
            /// go through a point at the right angle to the point.
            const Float64 ax = std::fabs(p.x);
            const Float64 ay = std::fabs(p.y);
            const Float64 az = std::fabs(p.z);
            const Vec3 axis = ax <= ay && ax <= az ? Vec3{1, 0, 0} : (ay <= az ? Vec3{0, 1, 0} : Vec3{0, 0, 1});
            const Vec3 middle = normalized(cross(p, axis));
            crossings = countCrossings(ring, p, middle, use_tree) + countCrossings(ring, middle, ring.reference, use_tree);
        }
        return ring.reference_is_inside != ((crossings & 1) != 0);
    }
};

/// The search of the nearest points of two geometries by their trees.
struct TreeSearch
{
    const SphereGeometry & a;
    const SphereGeometry & b;
    NearestPoints & best;
    /// The search stops when the angle between the best points is not more than this.
    Float64 stop_angle = 0;
    /// A number that is not less than the angle between the best points; before they are found, the angle
    /// beyond which the points are not needed.
    Float64 best_angle = infinity;
    bool is_finished = false;

    void onEdgePair(size_t index_a, size_t index_b)
    {
        const Float64 previous = best.squared_chord;
        nearestOfEdges(a.edge(index_a), b.edge(index_b), best);
        if (best.squared_chord < previous)
        {
            best_angle = std::min(best_angle, angleOfChord(std::sqrt(best.squared_chord)) * (1 + 1e-15));
            is_finished = best.squared_chord == 0 || best_angle <= stop_angle;
        }
    }

    /// The nodes of two trees: the depth of the recursion is not more than the sum of the heights of the trees.
    void visit(size_t level_a, size_t index_a, size_t level_b, size_t index_b)
    {
        /// The search looks at all pairs of the edges that are not farther from each other than the nearest ones:
        /// at every pair of the points of two sets of equal points, for example.
        checkInterrupt();

        const SphereGeometry::Cap & cap_a = a.node(level_a, index_a);
        const SphereGeometry::Cap & cap_b = b.node(level_b, index_b);

        /// The angle between two points of the caps is not less than the angle between the centers minus the radii.
        /// The angles are compared by their chords.
        const Float64 bound = chordBoundOfAngle(best_angle + cap_a.radius + cap_b.radius);
        if (squaredChord(cap_a.center, cap_b.center) >= sq(bound))
            return;

        if (level_a == 0 && level_b == 0)
        {
            onEdgePair(index_a, index_b);
            return;
        }

        /// Divide the larger one of the caps, and go to its parts that are nearer to the other cap first.
        const bool divide_a = level_a != 0 && (level_b == 0 || cap_a.radius >= cap_b.radius);
        const SphereGeometry & divided = divide_a ? a : b;
        const size_t level = (divide_a ? level_a : level_b) - 1;
        const size_t child_begin = (divide_a ? index_a : index_b) * SphereGeometry::fanout;
        const size_t child_end = std::min(divided.levelSize(level), child_begin + SphereGeometry::fanout);
        const Vec3 & other_center = divide_a ? cap_b.center : cap_a.center;

        size_t order[SphereGeometry::fanout];
        Float64 keys[SphereGeometry::fanout];
        size_t count = 0;
        for (size_t child = child_begin; child < child_end; ++child)
        {
            const SphereGeometry::Cap & cap = divided.node(level, child);
            const Float64 key = std::sqrt(squaredChord(cap.center, other_center)) - cap.radius;
            size_t position = count;
            while (position != 0 && keys[position - 1] > key)
            {
                keys[position] = keys[position - 1];
                order[position] = order[position - 1];
                --position;
            }
            keys[position] = key;
            order[position] = child;
            ++count;
        }

        for (size_t i = 0; i < count && !is_finished; ++i)
        {
            if (divide_a)
                visit(level, order[i], level_b, index_b);
            else
                visit(level_a, index_a, level, order[i]);
        }
    }
};

/// The nearest points of two geometries on the sphere. The search stops as soon as the angle between the points
/// found is not more than `stop_angle`, and it does not look at what is surely farther than `max_angle`, so if
/// the geometries are farther from each other than that, it can find nothing. Returns false if a geometry is empty.
/// Nothing is found (`squared_chord` is left infinite) also if a coordinate is not finite.
bool findNearestPoints(SphereGeometry & a, SphereGeometry & b, Float64 stop_angle, Float64 max_angle, NearestPoints & best)
{
    if (a.empty() || b.empty())
        return false;
    if (!a.isFinite() || !b.isFinite())
        return true;

    /// With a few pairs of edges the trees would only cost. The choice depends on the two geometries only,
    /// not on what was built before for a geometry that is kept between the calls.
    const bool use_trees = a.size() * b.size() > 64;
    if (use_trees)
    {
        a.buildTree();
        b.buildTree();
    }

    /// A point of one geometry inside a polygon of the other one. PostGIS looks at the second geometry first.
    if (a.isAreal()
        && b.anyOfRepresentatives([&](size_t index)
        {
            if (!a.contains(b.vertex(index), use_trees))
                return false;
            best.squared_chord = 0;
            best.point_a = b.vertex(index);
            best.point_b = best.point_a;
            best.coordinates_a = b.coordinatesOf(index);
            best.coordinates_b = best.coordinates_a;
            return true;
        }))
        return true;

    if (b.isAreal()
        && a.anyOfRepresentatives([&](size_t index)
        {
            if (!b.contains(a.vertex(index), use_trees))
                return false;
            best.squared_chord = 0;
            best.point_a = a.vertex(index);
            best.point_b = best.point_a;
            best.coordinates_a = a.coordinatesOf(index);
            best.coordinates_b = best.coordinates_a;
            return true;
        }))
        return true;

    if (use_trees)
    {
        TreeSearch search{a, b, best, stop_angle, max_angle};
        search.visit(a.topLevel(), 0, b.topLevel(), 0);
    }
    else
    {
        /// The chord of the angle at which the search stops.
        const Float64 stop_squared_chord = stop_angle > 0 ? sq(2 * std::sin(std::min(pi, stop_angle) / 2)) * (1 - 1e-12) : 0;
        for (size_t j = 0; j < b.size(); ++j)
        {
            const Edge edge_b = b.edge(j);
            for (size_t i = 0; i < a.size(); ++i)
                nearestOfEdges(a.edge(i), edge_b, best);
            if (best.squared_chord <= stop_squared_chord)
                break;
        }
    }

    if (!(best.squared_chord < infinity))
        return true;
    best.coordinates_a = best.vertex_a != npos ? a.coordinatesOf(best.vertex_a) : toPoint(best.point_a);
    best.coordinates_b = best.vertex_b != npos ? b.coordinatesOf(best.vertex_b) : toPoint(best.point_b);
    return true;
}

/// The geometries have a common point: also if their nearest points are one point for PostGIS. A point that was found
/// inside an edge is known up to the rounding errors of the vectors (about 1e-8 m), which near a pole is more
/// than the difference of the longitudes that PostGIS allows: such a point is the same point within these errors.
inline bool isTouching(const NearestPoints & nearest)
{
    /// `ST_Intersects` of PostGIS is true up to the distance of 5e-14 m (it was found by its results). The vectors
    /// tell such distances from zero only near the poles, for the points with different longitudes.
    constexpr Float64 squared_zero_chord = 6.1e-41;
    if (nearest.squared_chord <= squared_zero_chord || isSamePoint(nearest.coordinates_a, nearest.coordinates_b))
        return true;
    constexpr Float64 squared_rounding_error = 4e-30;
    return (nearest.vertex_a == npos || nearest.vertex_b == npos) && nearest.squared_chord <= squared_rounding_error;
}

/// The geometry is one point.
inline bool isSinglePoint(const GeometryView & geometry)
{
    return geometry.parts.size() == 1 && geometry.parts[0].size == 1;
}

enum class Surface : UInt8
{
    Sphere,
    Spheroid,
};

/// The two geometries of a call as they are prepared for the search. One of them can be kept from the calls before:
/// then it is not prepared again, and what was built for it (its tree, what is known about its rings) stays.
struct SearchWorkspace
{
    SphereGeometry sides[2];
    /// The side whose geometry is the same in all the calls, or `npos`.
    size_t kept_position = npos;

    SphereGeometry & prepare(size_t position, const GeometryView & raw)
    {
        if (position != kept_position)
        {
            const GeographyInput input(raw);
            sides[position].assign(input.view());
        }
        return sides[position];
    }
};

/// The distance between two geometries: on the unit sphere in radians, or on the spheroid in meters.
/// The search stops early if the distance is surely not more than `stop_distance` (in the same units): the result
/// is then a number that is not more than `stop_distance`, not the distance.
/// If the distance is surely more than `max_distance`, the result can be NaN instead of it: the geometries that are
/// far from each other are then told by their caps, without a look at their edges.
/// `kept` is the workspace of the caller, if it has one; the result does not depend on it.
std::optional<Float64> distanceOn(
    SearchWorkspace * kept,
    Surface surface,
    const GeometryView & raw_a,
    const GeometryView & raw_b,
    Float64 stop_distance,
    Float64 max_distance)
{
    /// A geodesic on the spheroid is from 0.9944 to 1.0045 of the arc of the great circle on the sphere
    /// of the mean radius between the points with the same coordinates: these are the ratios of the radii of curvature
    /// of the meridian at the equator and at a pole to the mean radius (the length of every small step on the spheroid
    /// is between these two radii times its length on the sphere, so the lengths of all the paths are).
    constexpr Float64 longest_geodesic_of_angle = wgs84_mean_radius * 1.0046;
    constexpr Float64 shortest_geodesic_of_angle = wgs84_mean_radius * 0.9943;
    const Float64 stop_angle
        = std::max(0.0, surface == Surface::Sphere ? stop_distance : stop_distance / longest_geodesic_of_angle) * (1 - 1e-12);
    const Float64 max_angle
        = (surface == Surface::Sphere ? max_distance : max_distance / shortest_geodesic_of_angle) * (1 + 1e-12) + 1e-15;
    /// A geodesic takes ten times longer to find than an angle on the sphere, and if the question is whether the distance
    /// is within a limit, the angle answers it for all the pairs of points but the ones within half a percent of the limit:
    /// then the result is not the distance, but a number on the same side of the limit.
    const bool is_limited = surface == Surface::Spheroid && max_angle < infinity;

    /// Two points, the most frequent case, need nothing of what is prepared for the search.
    if (isSinglePoint(raw_a) && isSinglePoint(raw_b))
    {
        const Point p = coercePoint(raw_a.parts[0].data[0]);
        const Point q = coercePoint(raw_b.parts[0].data[0]);
        if (isSamePoint(p, q))
            return 0.0;
        if (surface == Surface::Sphere)
            return angleBetweenPoints(p, q);
        if (is_limited)
        {
            /// The angle is known up to the rounding errors of its calculation, which are less than 1e-15: what is
            /// nearer to the limit than that is left to the geodesic, and so is every limit below 2.5e-8 m.
            constexpr Float64 angle_error = 4e-15;
            const Float64 angle = angleBetweenPoints(p, q);
            if (angle - angle_error > max_angle)
                return std::numeric_limits<Float64>::quiet_NaN();
            if (angle + angle_error <= stop_angle)
                return (angle + angle_error) * longest_geodesic_of_angle;
        }
        return geodesicInverseDistance(p.x, p.y, q.x, q.y);
    }

    std::optional<SearchWorkspace> own;
    SearchWorkspace & workspace = kept ? *kept : own.emplace();
    SphereGeometry & sphere_a = workspace.prepare(0, raw_a);
    SphereGeometry & sphere_b = workspace.prepare(1, raw_b);
    NearestPoints nearest;
    if (!findNearestPoints(sphere_a, sphere_b, stop_angle, max_angle, nearest))
        return std::nullopt;

    if (!(nearest.squared_chord < infinity))
        return std::numeric_limits<Float64>::quiet_NaN();
    if (isTouching(nearest))
        return 0.0;
    if (surface == Surface::Sphere)
        return nearest.angle();
    if (is_limited)
    {
        /// A point inside an edge is known up to the rounding errors of the vectors, about 1e-15: they are a hundred
        /// times less than what is added here.
        const Float64 angle = nearest.angle();
        if (angle + 1e-13 <= stop_angle)
            return (angle + 1e-13) * longest_geodesic_of_angle;
    }
    return geodesicInverseDistance(
        nearest.coordinates_a.x, nearest.coordinates_a.y, nearest.coordinates_b.x, nearest.coordinates_b.y);
}

/// `ST_Distance` rounds its result to 1e-8 m.
inline Float64 roundDistance(Float64 distance)
{
    return std::round(distance * 1e8) / 1e8;
}

/// The nearest points of two geometries, if there are any and they are not farther from each other than `max_angle`.
bool nearestPointsOf(
    SearchWorkspace * kept, const GeometryView & raw_a, const GeometryView & raw_b, Float64 max_angle, NearestPoints & nearest)
{
    if (isSinglePoint(raw_a) && isSinglePoint(raw_b))
    {
        nearest.coordinates_a = coercePoint(raw_a.parts[0].data[0]);
        nearest.coordinates_b = coercePoint(raw_b.parts[0].data[0]);
        nearest.point_a = toVector(nearest.coordinates_a);
        nearest.point_b = toVector(nearest.coordinates_b);
        nearest.vertex_a = 0;
        nearest.vertex_b = 0;
        nearest.squared_chord = squaredChord(nearest.point_a, nearest.point_b);
        return nearest.squared_chord < infinity;
    }

    std::optional<SearchWorkspace> own;
    SearchWorkspace & workspace = kept ? *kept : own.emplace();
    SphereGeometry & sphere_a = workspace.prepare(0, raw_a);
    SphereGeometry & sphere_b = workspace.prepare(1, raw_b);
    return findNearestPoints(sphere_a, sphere_b, 0, max_angle, nearest) && nearest.squared_chord < infinity;
}

std::optional<Float64> distanceSpheroidOf(SearchWorkspace * kept, const GeometryView & a, const GeometryView & b)
{
    const std::optional<Float64> distance = distanceOn(kept, Surface::Spheroid, a, b, 0, infinity);
    if (!distance)
        return std::nullopt;
    return roundDistance(*distance);
}

std::optional<Float64> distanceSphereOf(SearchWorkspace * kept, const GeometryView & a, const GeometryView & b)
{
    const std::optional<Float64> angle = distanceOn(kept, Surface::Sphere, a, b, 0, infinity);
    if (!angle)
        return std::nullopt;
    return roundDistance(*angle * wgs84_mean_radius);
}

std::optional<Float64> distanceSphereWithRadiusOf(SearchWorkspace * kept, const GeometryView & a, const GeometryView & b, Float64 radius)
{
    if (!(radius >= 0 && radius < infinity))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The radius of the sphere must be finite and not negative, got {}", radius);
    const std::optional<Float64> angle = distanceOn(kept, Surface::Sphere, a, b, 0, infinity);
    if (!angle)
        return std::nullopt;
    return *angle * radius;
}

bool isWithinDistanceSpheroidOf(SearchWorkspace * kept, const GeometryView & a, const GeometryView & b, Float64 distance)
{
    if (!(distance >= 0))
        return false;
    const std::optional<Float64> found = distanceOn(kept, Surface::Spheroid, a, b, distance, distance);
    return found && *found <= distance;
}

bool isWithinDistanceSphereOf(SearchWorkspace * kept, const GeometryView & a, const GeometryView & b, Float64 distance)
{
    if (!(distance >= 0))
        return false;
    const Float64 angle_of_distance = distance / wgs84_mean_radius;
    const std::optional<Float64> angle = distanceOn(kept, Surface::Sphere, a, b, angle_of_distance, angle_of_distance);
    return angle && *angle * wgs84_mean_radius <= distance;
}

bool closestPointOf(SearchWorkspace * kept, const GeometryView & a, const GeometryView & b, Point & result)
{
    NearestPoints nearest;
    if (!nearestPointsOf(kept, a, b, infinity, nearest))
        return false;
    result = nearest.coordinates_a;
    return true;
}

bool shortestLineOf(SearchWorkspace * kept, const GeometryView & a, const GeometryView & b, Geometry & result)
{
    result.clear(GeometryType::LineString);
    NearestPoints nearest;
    if (!nearestPointsOf(kept, a, b, infinity, nearest))
        return false;
    result.add(nearest.coordinates_a);
    result.add(nearest.coordinates_b);
    return true;
}

bool intersectsOf(SearchWorkspace * kept, const GeometryView & a, const GeometryView & b)
{
    /// The points that are one point for `isTouching` are much nearer to each other than this angle, and the geometries
    /// that are far from each other are told by their caps.
    constexpr Float64 max_angle = 1e-12;
    NearestPoints nearest;
    return nearestPointsOf(kept, a, b, max_angle, nearest) && isTouching(nearest);
}

}

std::optional<Float64> distanceSpheroid(const GeometryView & a, const GeometryView & b)
{
    return distanceSpheroidOf(nullptr, a, b);
}

std::optional<Float64> distanceSphere(const GeometryView & a, const GeometryView & b)
{
    return distanceSphereOf(nullptr, a, b);
}

std::optional<Float64> distanceSphereWithRadius(const GeometryView & a, const GeometryView & b, Float64 radius)
{
    return distanceSphereWithRadiusOf(nullptr, a, b, radius);
}

bool isWithinDistanceSpheroid(const GeometryView & a, const GeometryView & b, Float64 distance)
{
    return isWithinDistanceSpheroidOf(nullptr, a, b, distance);
}

bool isWithinDistanceSphere(const GeometryView & a, const GeometryView & b, Float64 distance)
{
    return isWithinDistanceSphereOf(nullptr, a, b, distance);
}

bool closestPointSphere(const GeometryView & a, const GeometryView & b, Point & result)
{
    return closestPointOf(nullptr, a, b, result);
}

bool closestPointSpheroid(const GeometryView & a, const GeometryView & b, Point & result)
{
    return closestPointOf(nullptr, a, b, result);
}

bool shortestLineSphere(const GeometryView & a, const GeometryView & b, Geometry & result)
{
    return shortestLineOf(nullptr, a, b, result);
}

bool shortestLineSpheroid(const GeometryView & a, const GeometryView & b, Geometry & result)
{
    return shortestLineOf(nullptr, a, b, result);
}

bool intersectsSphere(const GeometryView & a, const GeometryView & b)
{
    return intersectsOf(nullptr, a, b);
}


struct PreparedGeographyDistance::Impl
{
    SearchWorkspace workspace;

    /// The geometry that is kept, as it was given: to tell if the next one is the same.
    Dimension dimension = Dimension::Pointlike;
    GeometryType type = GeometryType::Point;
    Vector<Point> points;
    Vector<size_t> sizes;
    Vector<UInt8> starts;

    /// The same bits: -0 is not 0 here, because the points of the geometry can be returned as they are.
    [[nodiscard]] bool isKept(const GeometryView & geometry) const
    {
        if (geometry.dimension != dimension || geometry.type != type || geometry.parts.size() != sizes.size())
            return false;
        size_t offset = 0;
        for (size_t i = 0; i < sizes.size(); ++i)
        {
            checkInterrupt();
            const Part & part = geometry.parts[i];
            if (part.size != sizes[i] || part.starts_polygon != (starts[i] != 0))
                return false;
            for (size_t j = 0; j < part.size; ++j)
            {
                checkInterruptAtStep(j);
                const Point & p = part.data[j];
                const Point & q = points[offset + j];
                if (std::bit_cast<UInt64>(p.x) != std::bit_cast<UInt64>(q.x) || std::bit_cast<UInt64>(p.y) != std::bit_cast<UInt64>(q.y))
                    return false;
            }
            offset += part.size;
        }
        return true;
    }

    void remember(const GeometryView & geometry)
    {
        dimension = geometry.dimension;
        type = geometry.type;
        points.clear();
        sizes.clear();
        starts.clear();
        for (const Part & part : geometry.parts)
        {
            checkInterrupt();
            appendWithInterrupt(points, part.data, part.data + part.size);
            sizes.push_back(part.size);
            starts.push_back(part.starts_polygon);
        }
    }
};

PreparedGeographyDistance::PreparedGeographyDistance() : impl(std::make_unique<Impl>())
{
}

PreparedGeographyDistance::~PreparedGeographyDistance() = default;

void PreparedGeographyDistance::keep(const GeometryView & geometry, size_t position)
{
    Impl & state = *impl;
    if (position > 1)
    {
        state.workspace.kept_position = npos;
        return;
    }
    if (state.workspace.kept_position == position && state.isKept(geometry))
        return;

    /// Nothing is kept until all of it is ready: an exception leaves the object as it is after `keepNothing`.
    state.workspace.kept_position = npos;
    state.remember(geometry);
    const GeographyInput input(geometry);
    state.workspace.sides[position].assign(input.view());
    state.workspace.kept_position = position;
}

void PreparedGeographyDistance::keepNothing()
{
    impl->workspace.kept_position = npos;
}

std::optional<Float64> PreparedGeographyDistance::distanceSpheroid(const GeometryView & a, const GeometryView & b)
{
    return distanceSpheroidOf(&impl->workspace, a, b);
}

std::optional<Float64> PreparedGeographyDistance::distanceSphere(const GeometryView & a, const GeometryView & b)
{
    return distanceSphereOf(&impl->workspace, a, b);
}

std::optional<Float64> PreparedGeographyDistance::distanceSphereWithRadius(const GeometryView & a, const GeometryView & b, Float64 radius)
{
    return distanceSphereWithRadiusOf(&impl->workspace, a, b, radius);
}

bool PreparedGeographyDistance::isWithinDistanceSpheroid(const GeometryView & a, const GeometryView & b, Float64 distance)
{
    return isWithinDistanceSpheroidOf(&impl->workspace, a, b, distance);
}

bool PreparedGeographyDistance::isWithinDistanceSphere(const GeometryView & a, const GeometryView & b, Float64 distance)
{
    return isWithinDistanceSphereOf(&impl->workspace, a, b, distance);
}

bool PreparedGeographyDistance::closestPoint(const GeometryView & a, const GeometryView & b, Point & result)
{
    return closestPointOf(&impl->workspace, a, b, result);
}

bool PreparedGeographyDistance::shortestLine(const GeometryView & a, const GeometryView & b, Geometry & result)
{
    return shortestLineOf(&impl->workspace, a, b, result);
}

bool PreparedGeographyDistance::intersects(const GeometryView & a, const GeometryView & b)
{
    return intersectsOf(&impl->workspace, a, b);
}

}

}
