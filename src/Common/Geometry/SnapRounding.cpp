#include <Common/Geometry/SnapRounding.h>

#include <Common/Exception.h>
#include <Common/Geometry/BoxIndex.h>
#include <Common/SetWithMemoryTracking.h>
#include <Interpreters/CancellationBudget.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>
#include <tuple>

namespace DB
{
namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}
}

/** Snap rounding of the segments of the rings, then the even-odd region of the rounded segments.
  *
  * 0. Overlapping segments of one line cancel in pairs: only the parts that an odd number of them cover are kept.
  * 1. Hot pixels: the vertices and the rounded proper intersections of the segments.
  * 2. Every segment becomes the path through the centers of the hot pixels it crosses, in their order along it. Two
  *    paths never cross (a property of snap rounding), but a path can go through a center that its segment does not
  *    cross: the path is split there too. So the pieces of the paths form a planar graph.
  * 3. The pieces that appear an odd number of times are the edges of the region. Every vertex has an even degree, and
  *    the faces around a vertex alternate between inside and outside: the side of every edge follows from one edge of
  *    its connected component, and the side of the outer face of a component from the edge just below its leftmost
  *    vertex (a sweep over the components in the order of their leftmost vertices).
  * 4. The boundary of every face of the region is walked with the region on the left; a walk that comes to a vertex
  *    a second time is split there, so the rings are simple. A walk around a face has at most one exterior ring;
  *    the others are its holes. The holes of a walk without an exterior ring (around a component that lies inside
  *    the region) belong to the exterior ring around the edge below the component.
  *
  * All predicates are exact: coordinates are integers, the coordinates of the pixel borders are doubled.
  */

namespace DB::Geo
{

namespace
{

constexpr UInt32 none = std::numeric_limits<UInt32>::max();

/// Products of differences of coordinates of absolute value at most 2^31, times a coordinate, fit easily.
using Wide = __int128;

/// Ordered by `x`, then by `y`.
struct IntPoint
{
    Int64 x = 0;
    Int64 y = 0;

    auto operator<=>(const IntPoint &) const = default;
};

Wide cross(Int64 ax, Int64 ay, Int64 bx, Int64 by)
{
    return static_cast<Wide>(ax) * by - static_cast<Wide>(ay) * bx;
}

/// Twice the signed area of the triangle: positive if `o`, `a`, `b` turn counterclockwise.
Wide orientation(const IntPoint & o, const IntPoint & a, const IntPoint & b)
{
    return cross(a.x - o.x, a.y - o.y, b.x - o.x, b.y - o.y);
}

/// `denominator` is positive.
Int64 floorDivide(Wide numerator, Wide denominator)
{
    Wide quotient = numerator / denominator;
    if (numerator % denominator != 0 && numerator < 0)
        --quotient;
    return static_cast<Int64>(quotient);
}

[[noreturn]] void throwInconsistency(const char * message)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Snap rounding of polygons is inconsistent: {}", message);
}

void charge(CancellationBudget * cancellation, size_t units)
{
    if (cancellation)
        cancellation->chargeUnits(units);
}

IntPoint toIntPoint(const Point & point)
{
    constexpr Float64 max_coordinate = 2147483648.0; /// 2^31
    for (Float64 value : {point.x, point.y})
    {
        if (!std::isfinite(value) || value != std::trunc(value) || std::fabs(value) > max_coordinate)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Cannot snap round polygons: the coordinate {} is not an integer of absolute value at most 2^31", value);
    }
    return IntPoint{static_cast<Int64>(point.x), static_cast<Int64>(point.y)};
}

struct Segment
{
    IntPoint a;
    IntPoint b;
};

bool boxesIntersect(const Segment & s, const Segment & t)
{
    return std::min(s.a.x, s.b.x) <= std::max(t.a.x, t.b.x) && std::min(t.a.x, t.b.x) <= std::max(s.a.x, s.b.x)
        && std::min(s.a.y, s.b.y) <= std::max(t.a.y, t.b.y) && std::min(t.a.y, t.b.y) <= std::max(s.a.y, s.b.y);
}

bool inBox(const Segment & s, const IntPoint & c)
{
    return c.x >= std::min(s.a.x, s.b.x) && c.x <= std::max(s.a.x, s.b.x) && c.y >= std::min(s.a.y, s.b.y) && c.y <= std::max(s.a.y, s.b.y);
}

/// The center of the pixel of the intersection of `s` and `t`, if they cross at a point inside both.
bool roundedCrossing(const Segment & s, const Segment & t, IntPoint & result)
{
    const Wide o1 = orientation(s.a, s.b, t.a);
    const Wide o2 = orientation(s.a, s.b, t.b);
    if (o1 == 0 || o2 == 0 || (o1 > 0) == (o2 > 0))
        return false;
    const Wide o3 = orientation(t.a, t.b, s.a);
    const Wide o4 = orientation(t.a, t.b, s.b);
    if (o3 == 0 || o4 == 0 || (o3 > 0) == (o4 > 0))
        return false;

    /// The intersection is at `s.a + (s.b - s.a) * numerator / denominator`; its pixel is `floor(coordinate + 1/2)`.
    Wide numerator = o3;
    Wide denominator = o3 - o4;
    if (denominator < 0)
    {
        numerator = -numerator;
        denominator = -denominator;
    }
    result.x = s.a.x + floorDivide(2 * numerator * (s.b.x - s.a.x) + denominator, 2 * denominator);
    result.y = s.a.y + floorDivide(2 * numerator * (s.b.y - s.a.y) + denominator, 2 * denominator);
    return true;
}

enum class Contact : UInt8
{
    /// The segment does not touch the closed pixel.
    None,
    /// The segment touches only the top or the right border of the closed pixel: it does not cross the pixel, but a path
    /// through centers of pixels it crosses can go through this center.
    Border,
    /// The segment has a point in the pixel `[c - 1/2, c + 1/2) x [c - 1/2, c + 1/2)`.
    Crosses,
};

/// Precondition: `c` is in the box of `s` (`inBox`). Then the segment meets the closed pixel where its line does:
/// the line separates the corners, or goes through one corner. Of the corners, only the bottom left one is in the pixel.
Contact contact(const Segment & s, const IntPoint & c)
{
    const Int64 dx = s.b.x - s.a.x;
    const Int64 dy = s.b.y - s.a.y;
    /// The corners `2 * c + (sx, sy)` against the line through `2 * a` and `2 * b`, halved.
    const Wide center = 2 * cross(dx, dy, c.x - s.a.x, c.y - s.a.y);
    const Wide top_right = center + dx - dy;
    const Wide top_left = center + dx + dy;
    const Wide bottom_right = center - dx - dy;
    const Wide bottom_left = center - dx + dy;
    const bool any_positive = top_right > 0 || top_left > 0 || bottom_right > 0 || bottom_left > 0;
    const bool any_negative = top_right < 0 || top_left < 0 || bottom_right < 0 || bottom_left < 0;
    if (any_positive && any_negative)
        return Contact::Crosses;
    if (top_right != 0 && top_left != 0 && bottom_right != 0 && bottom_left != 0)
        return Contact::None;
    return bottom_left == 0 ? Contact::Crosses : Contact::Border;
}

/// The position of `c` along `s` (the projection, scaled).
Wide positionAlong(const Segment & s, const IntPoint & c)
{
    return static_cast<Wide>(s.b.x - s.a.x) * (c.x - s.a.x) + static_cast<Wide>(s.b.y - s.a.y) * (c.y - s.a.y);
}

/// Directions in the order of their angle in `(-pi, pi]`.
bool angleLess(Int64 ax, Int64 ay, Int64 bx, Int64 by)
{
    const bool a_upper = ay > 0 || (ay == 0 && ax < 0);
    const bool b_upper = by > 0 || (by == 0 && bx < 0);
    if (a_upper != b_upper)
        return b_upper;
    return cross(ax, ay, bx, by) > 0;
}

/// The planar graph of the edges of the region. Half-edge `2 * e` goes from `edge_from[e]` to `edge_to[e]` (the smaller
/// point to the larger one), `2 * e + 1` back. `outgoing[offsets[v] .. offsets[v + 1])` are the half-edges from `v`
/// counterclockwise, starting from the direction just after `-pi`.
struct Graph
{
    Vector<IntPoint> points;
    Vector<UInt32> edge_from;
    Vector<UInt32> edge_to;
    Vector<UInt32> offsets;
    Vector<UInt32> outgoing;
    /// The place of a half-edge in `outgoing`.
    Vector<UInt32> place;

    [[nodiscard]] UInt32 tail(UInt32 half_edge) const { return (half_edge & 1) ? edge_to[half_edge >> 1] : edge_from[half_edge >> 1]; }
    [[nodiscard]] UInt32 head(UInt32 half_edge) const { return (half_edge & 1) ? edge_from[half_edge >> 1] : edge_to[half_edge >> 1]; }

    /// The next half-edge of the boundary of the face on the left of `half_edge`.
    [[nodiscard]] UInt32 next(UInt32 half_edge) const
    {
        const UInt32 twin = half_edge ^ 1;
        const UInt32 vertex = tail(twin);
        const UInt32 begin = offsets[vertex];
        const UInt32 degree = offsets[vertex + 1] - begin;
        const UInt32 index = place[twin] - begin;
        return outgoing[begin + (index + degree - 1) % degree];
    }
};

/// The order of the non-vertical edges that the vertical line `x` crosses, by the height at `x`, for any `x` in the common part
/// of their ranges. Edges never cross, so it does not depend on `x`: they are compared at the larger of their left ends.
struct EdgeBelow
{
    using is_transparent = void;

    const Graph * graph;

    /// A point at `x - epsilon`, `y`, where no edge goes through `x`, `y`.
    struct Probe
    {
        Int64 x;
        Int64 y;
    };

    bool operator()(UInt32 e, UInt32 f) const
    {
        if (e == f)
            return false;
        const IntPoint & a = graph->points[graph->edge_from[e]];
        const IntPoint & b = graph->points[graph->edge_to[e]];
        const IntPoint & c = graph->points[graph->edge_from[f]];
        const IntPoint & d = graph->points[graph->edge_to[f]];
        const Int64 x = std::max(a.x, c.x);
        const Int64 e_dx = b.x - a.x;
        const Int64 e_dy = b.y - a.y;
        const Int64 f_dx = d.x - c.x;
        const Int64 f_dy = d.y - c.y;
        const Wide e_height = (static_cast<Wide>(a.y) * e_dx + static_cast<Wide>(x - a.x) * e_dy) * f_dx;
        const Wide f_height = (static_cast<Wide>(c.y) * f_dx + static_cast<Wide>(x - c.x) * f_dy) * e_dx;
        if (e_height != f_height)
            return e_height < f_height;
        const Wide slopes = static_cast<Wide>(e_dy) * f_dx - static_cast<Wide>(f_dy) * e_dx;
        if (slopes != 0)
            return slopes < 0;
        return e < f;
    }

    /// Whether the edge passes below the probe.
    [[nodiscard]] bool below(UInt32 e, const Probe & probe) const
    {
        const IntPoint & a = graph->points[graph->edge_from[e]];
        const IntPoint & b = graph->points[graph->edge_to[e]];
        const Int64 dx = b.x - a.x;
        const Int64 dy = b.y - a.y;
        const Wide height = static_cast<Wide>(a.y) * dx + static_cast<Wide>(probe.x - a.x) * dy;
        const Wide probe_height = static_cast<Wide>(probe.y) * dx;
        if (height != probe_height)
            return height < probe_height;
        return dy > 0;
    }

    bool operator()(UInt32 e, const Probe & probe) const { return below(e, probe); }
};

/// The parity of the number of segments that cover a point is all that matters, so overlapping segments of one line
/// cancel in pairs: the segments of every line with more than one segment are replaced by the parts that an odd number
/// of them cover. Then no two segments overlap, so a segment does not go through the many vertices of segments that
/// overlap it. The other segments keep their order.
void reduceCollinearSegments(Vector<Segment> & segments, CancellationBudget * cancellation)
{
    struct Line
    {
        Int64 dx;
        Int64 dy;
        Wide offset;

        bool operator==(const Line &) const = default;
        bool operator<(const Line & other) const
        {
            return std::tie(dx, dy, offset) < std::tie(other.dx, other.dy, other.offset);
        }
    };
    /// The direction from the smaller end to the larger one, reduced, and the position of the line across it.
    auto line_of = [](const Segment & s)
    {
        const IntPoint & from = std::min(s.a, s.b);
        Int64 dx = std::max(s.a, s.b).x - from.x;
        Int64 dy = std::max(s.a, s.b).y - from.y;
        const Int64 divisor = std::gcd(dx, dy);
        dx /= divisor;
        dy /= divisor;
        return Line{dx, dy, cross(dx, dy, from.x, from.y)};
    };
    auto hash_of = [](const Line & line)
    {
        auto mix = [](UInt64 h, UInt64 v)
        {
            h ^= v + 0x9E3779B97F4A7C15ULL + (h << 6) + (h >> 2);
            return h * 0xBF58476D1CE4E5B9ULL;
        };
        UInt64 h = mix(0, static_cast<UInt64>(line.dx));
        h = mix(h, static_cast<UInt64>(line.dy));
        h = mix(h, static_cast<UInt64>(line.offset));
        return mix(h, static_cast<UInt64>(line.offset >> 64));
    };

    charge(cancellation, segments.size());
    Vector<std::pair<UInt64, UInt32>> keys(segments.size());
    for (UInt32 i = 0; i < segments.size(); ++i)
        keys[i] = {hash_of(line_of(segments[i])), i};
    std::sort(keys.begin(), keys.end());

    Vector<UInt8> replaced;
    Vector<Segment> parts;
    Vector<std::pair<Line, UInt32>> group;
    Vector<IntPoint> ends;
    for (size_t begin = 0; begin < keys.size();)
    {
        size_t end = begin + 1;
        while (end < keys.size() && keys[end].first == keys[begin].first)
            ++end;
        if (end - begin > 1)
        {
            charge(cancellation, (end - begin) * 4);
            group.clear();
            for (size_t k = begin; k < end; ++k)
                group.emplace_back(line_of(segments[keys[k].second]), keys[k].second);
            std::sort(group.begin(), group.end());
            for (size_t line_begin = 0; line_begin < group.size();)
            {
                size_t line_end = line_begin + 1;
                while (line_end < group.size() && group[line_end].first == group[line_begin].first)
                    ++line_end;
                if (line_end - line_begin > 1)
                {
                    if (replaced.empty())
                        replaced.assign(segments.size(), 0);
                    ends.clear();
                    for (size_t k = line_begin; k < line_end; ++k)
                    {
                        const Segment & s = segments[group[k].second];
                        ends.push_back(s.a);
                        ends.push_back(s.b);
                        replaced[group[k].second] = 1;
                    }
                    /// On one line, the order of points is their order along it. The coverage changes parity at
                    /// every point that is the end of an odd number of segments.
                    std::sort(ends.begin(), ends.end());
                    bool covered = false;
                    IntPoint part_begin;
                    for (size_t k = 0; k < ends.size();)
                    {
                        size_t next = k + 1;
                        while (next < ends.size() && ends[next] == ends[k])
                            ++next;
                        if ((next - k) % 2 == 1)
                        {
                            if (covered)
                                parts.push_back(Segment{part_begin, ends[k]});
                            else
                                part_begin = ends[k];
                            covered = !covered;
                        }
                        k = next;
                    }
                }
                line_begin = line_end;
            }
        }
        begin = end;
    }
    if (replaced.empty())
        return;
    size_t kept = 0;
    for (size_t i = 0; i < segments.size(); ++i)
    {
        if (!replaced[i])
            segments[kept++] = segments[i];
    }
    segments.resize(kept);
    segments.insert(segments.end(), parts.begin(), parts.end());
}

/// Writes the vertices of a closed path without the collinear ones, from the smallest one, and closes it.
void appendRing(const Vector<IntPoint> & path, Ring & ring)
{
    const size_t size = path.size();
    auto at = [&](size_t i) -> const IntPoint & { return path[i % size]; };
    /// The smallest point is a corner.
    const size_t start = std::min_element(path.begin(), path.end()) - path.begin();

    ring.clear();
    IntPoint last = at(start);
    ring.emplace_back(static_cast<Float64>(last.x), static_cast<Float64>(last.y));
    for (size_t i = start + 1; i < start + size; ++i)
    {
        if (orientation(last, at(i), at(i + 1)) == 0)
            continue;
        last = at(i);
        ring.emplace_back(static_cast<Float64>(last.x), static_cast<Float64>(last.y));
    }
    if (ring.size() < 3)
        throwInconsistency("a ring has less than three corners");
    ring.push_back(ring.front());
}

}

void snapRoundRings(const Vector<Ring> & rings, MultiPolygon & result, CancellationBudget * cancellation)
{
    result.clear();

    /// The segments, in the order of the rings.
    Vector<Segment> segments;
    for (const Ring & ring : rings)
    {
        charge(cancellation, ring.size() + 1);
        size_t size = ring.size();
        if (size >= 2 && ring.front() == ring.back())
            --size;
        if (size < 2)
            continue;
        IntPoint previous = toIntPoint(ring[size - 1]);
        for (size_t i = 0; i < size; ++i)
        {
            const IntPoint current = toIntPoint(ring[i]);
            if (current == previous)
                continue;
            segments.push_back(Segment{previous, current});
            previous = current;
        }
    }
    if (segments.size() >= none / 4)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot snap round polygons: too many segments ({})", segments.size());
    reduceCollinearSegments(segments, cancellation);
    if (segments.empty())
        return;

    /// The chains of consecutive segments and their boxes: the pairs of segments are looked at inside a chain and between
    /// chains with intersecting boxes.
    constexpr UInt32 max_chain_segments = 16;
    Vector<UInt32> chain_begin;
    for (UInt32 i = 0; i < segments.size(); ++i)
    {
        if (i == 0 || segments[i - 1].b != segments[i].a || chain_begin.back() + max_chain_segments == i)
            chain_begin.push_back(i);
    }
    chain_begin.push_back(static_cast<UInt32>(segments.size()));
    const size_t chain_count = chain_begin.size() - 1;

    /// The boxes of the chains with half a pixel around: a center is strictly inside such a box if its closed pixel
    /// touches the box of the chain.
    Vector<Box> chain_boxes(chain_count);
    for (size_t chain = 0; chain < chain_count; ++chain)
    {
        constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
        Box box{Point{infinity, infinity}, Point{-infinity, -infinity}};
        for (UInt32 i = chain_begin[chain]; i < chain_begin[chain + 1]; ++i)
        {
            for (const IntPoint & p : {segments[i].a, segments[i].b})
            {
                box.min_corner.x = std::min(box.min_corner.x, static_cast<Float64>(p.x) - 0.5);
                box.min_corner.y = std::min(box.min_corner.y, static_cast<Float64>(p.y) - 0.5);
                box.max_corner.x = std::max(box.max_corner.x, static_cast<Float64>(p.x) + 0.5);
                box.max_corner.y = std::max(box.max_corner.y, static_cast<Float64>(p.y) + 0.5);
            }
        }
        chain_boxes[chain] = box;
    }
    const BoxIndex index(std::span<const Box>(chain_boxes.data(), chain_boxes.size()));

    /// 1. The hot pixels: the vertices and the rounded crossings.
    Vector<IntPoint> hot_pixels;
    hot_pixels.reserve(segments.size() * 2);
    for (const Segment & s : segments)
    {
        hot_pixels.push_back(s.a);
        hot_pixels.push_back(s.b);
    }
    for (UInt32 chain = 0; chain < chain_count; ++chain)
    {
        charge(cancellation, 1);
        /// Consecutive segments only touch.
        for (UInt32 i = chain_begin[chain]; i < chain_begin[chain + 1]; ++i)
        {
            for (UInt32 j = i + 2; j < chain_begin[chain + 1]; ++j)
            {
                IntPoint crossing;
                if (boxesIntersect(segments[i], segments[j]) && roundedCrossing(segments[i], segments[j], crossing))
                    hot_pixels.push_back(crossing);
            }
        }
        (void)index.anyOfBoxesIntersecting(chain_boxes[chain], [&](size_t other)
        {
            if (other <= chain)
                return false;
            charge(cancellation, (chain_begin[chain + 1] - chain_begin[chain]) * (chain_begin[other + 1] - chain_begin[other]));
            for (UInt32 i = chain_begin[chain]; i < chain_begin[chain + 1]; ++i)
            {
                for (UInt32 j = chain_begin[other]; j < chain_begin[other + 1]; ++j)
                {
                    IntPoint crossing;
                    if (boxesIntersect(segments[i], segments[j]) && roundedCrossing(segments[i], segments[j], crossing))
                        hot_pixels.push_back(crossing);
                }
            }
            return false;
        });
    }
    charge(cancellation, hot_pixels.size());
    std::sort(hot_pixels.begin(), hot_pixels.end());
    hot_pixels.erase(std::unique(hot_pixels.begin(), hot_pixels.end()), hot_pixels.end());
    if (hot_pixels.size() >= none / 4)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot snap round polygons: too many vertices ({})", hot_pixels.size());

    /// 2. The pixels that every segment crosses or touches, grouped by segment.
    Vector<UInt32> contact_count(segments.size() + 1, 0);
    Vector<std::pair<UInt32, UInt32>> contacts; /// (segment, pixel * 2 + whether the segment only touches the border)
    contacts.reserve(segments.size() * 2);
    for (UInt32 pixel = 0; pixel < hot_pixels.size(); ++pixel)
    {
        charge(cancellation, 1);
        const IntPoint & center = hot_pixels[pixel];
        (void)index.anyOfBoxesContaining(static_cast<Float64>(center.x), static_cast<Float64>(center.y), [&](size_t chain)
        {
            charge(cancellation, chain_begin[chain + 1] - chain_begin[chain]);
            for (UInt32 i = chain_begin[chain]; i < chain_begin[chain + 1]; ++i)
            {
                if (!inBox(segments[i], center))
                    continue;
                const Contact c = contact(segments[i], center);
                if (c == Contact::None)
                    continue;
                contacts.emplace_back(i, pixel * 2 + (c == Contact::Border ? 1 : 0));
                ++contact_count[i + 1];
            }
            return false;
        });
    }
    for (size_t i = 1; i < contact_count.size(); ++i)
        contact_count[i] += contact_count[i - 1];
    Vector<UInt32> grouped(contacts.size());
    {
        Vector<UInt32> fill(contact_count.begin(), contact_count.end() - 1);
        for (const auto & [segment, pixel] : contacts)
            grouped[fill[segment]++] = pixel;
    }
    contacts = {};

    /// The pieces of the paths, as `smaller pixel * 2^32 + larger pixel`.
    Vector<UInt64> pieces;
    pieces.reserve(segments.size() * 2);
    {
        Vector<std::pair<Wide, UInt32>> path;
        Vector<UInt32> border;
        for (UInt32 s = 0; s < segments.size(); ++s)
        {
            const Segment & segment = segments[s];
            path.clear();
            border.clear();
            charge(cancellation, contact_count[s + 1] - contact_count[s] + 1);
            for (UInt32 k = contact_count[s]; k < contact_count[s + 1]; ++k)
            {
                const UInt32 pixel = grouped[k] >> 1;
                if (grouped[k] & 1)
                    border.push_back(pixel);
                else
                    path.emplace_back(positionAlong(segment, hot_pixels[pixel]), pixel);
            }
            std::sort(path.begin(), path.end());
            if (path.size() < 2 || path.front().second == path.back().second)
                throwInconsistency("a segment does not cross the pixels of its ends");

            /// The centers that the path goes through.
            bool inserted = !border.empty();
            while (inserted)
            {
                inserted = false;
                charge(cancellation, border.size());
                for (UInt32 pixel : border)
                {
                    const IntPoint & center = hot_pixels[pixel];
                    const Wide position = positionAlong(segment, center);
                    auto it = std::lower_bound(path.begin(), path.end(), std::pair<Wide, UInt32>{position, 0});
                    if (it == path.begin() || it == path.end() || it->first == position)
                        continue;
                    const IntPoint & from = hot_pixels[std::prev(it)->second];
                    const IntPoint & to = hot_pixels[it->second];
                    if (orientation(from, to, center) != 0)
                        continue;
                    path.insert(it, {position, pixel});
                    inserted = true;
                }
            }

            for (size_t k = 0; k + 1 < path.size(); ++k)
            {
                const UInt64 u = path[k].second;
                const UInt64 v = path[k + 1].second;
                pieces.push_back(u < v ? (u << 32 | v) : (v << 32 | u));
            }
        }
    }
    grouped = {};

    /// 3. The edges: the pieces that are in an odd number of paths.
    charge(cancellation, pieces.size());
    std::sort(pieces.begin(), pieces.end());
    Graph graph;
    for (size_t begin = 0; begin < pieces.size();)
    {
        size_t end = begin + 1;
        while (end < pieces.size() && pieces[end] == pieces[begin])
            ++end;
        if ((end - begin) % 2 == 1)
        {
            graph.edge_from.push_back(static_cast<UInt32>(pieces[begin] >> 32));
            graph.edge_to.push_back(static_cast<UInt32>(pieces[begin] & 0xFFFFFFFF));
        }
        begin = end;
    }
    pieces = {};
    const size_t edge_count = graph.edge_from.size();
    if (edge_count == 0)
        return;
    graph.points = std::move(hot_pixels);
    const size_t vertex_count = graph.points.size();

    graph.offsets.assign(vertex_count + 1, 0);
    for (size_t e = 0; e < edge_count; ++e)
    {
        ++graph.offsets[graph.edge_from[e] + 1];
        ++graph.offsets[graph.edge_to[e] + 1];
    }
    for (size_t v = 0; v < vertex_count; ++v)
        graph.offsets[v + 1] += graph.offsets[v];
    graph.outgoing.resize(edge_count * 2);
    {
        Vector<UInt32> fill(graph.offsets.begin(), graph.offsets.end() - 1);
        for (UInt32 e = 0; e < edge_count; ++e)
        {
            graph.outgoing[fill[graph.edge_from[e]]++] = 2 * e;
            graph.outgoing[fill[graph.edge_to[e]]++] = 2 * e + 1;
        }
    }
    graph.place.resize(edge_count * 2);
    for (UInt32 v = 0; v < vertex_count; ++v)
    {
        const auto begin = graph.outgoing.begin() + graph.offsets[v];
        const auto end = graph.outgoing.begin() + graph.offsets[v + 1];
        if ((end - begin) % 2 != 0)
            throwInconsistency("a vertex has an odd degree");
        charge(cancellation, end - begin);
        const IntPoint & center = graph.points[v];
        std::sort(begin, end, [&](UInt32 h1, UInt32 h2)
        {
            const IntPoint & p1 = graph.points[graph.head(h1)];
            const IntPoint & p2 = graph.points[graph.head(h2)];
            return angleLess(p1.x - center.x, p1.y - center.y, p2.x - center.x, p2.y - center.y);
        });
        for (auto it = begin; it != end; ++it)
            graph.place[*it] = static_cast<UInt32>(it - graph.outgoing.begin());
    }

    /// The sides of the edges, as if the outer face of every component were outside the region: `left[h]` is whether
    /// the face on the left of half-edge `h` is inside. The faces around a vertex alternate.
    Vector<UInt8> left(edge_count * 2, 2);
    Vector<UInt32> component(vertex_count, none);
    Vector<UInt32> roots;
    {
        Vector<UInt32> stack;
        auto assign = [&](UInt32 v, UInt32 known)
        {
            const UInt32 begin = graph.offsets[v];
            const UInt32 known_index = graph.place[known] - begin;
            for (UInt32 i = begin; i < graph.offsets[v + 1]; ++i)
            {
                const UInt32 h = graph.outgoing[i];
                const UInt8 side = left[known] ^ (((i - begin) ^ known_index) & 1);
                if (left[h] != 2 && left[h] != side)
                    throwInconsistency("the faces around a vertex do not alternate");
                left[h] = side;
                if (left[h ^ 1] != 2 && left[h ^ 1] == side)
                    throwInconsistency("an edge has the same face on both sides");
                left[h ^ 1] = side ^ 1;
            }
        };
        for (UInt32 root = 0; root < vertex_count; ++root)
        {
            if (component[root] != none || graph.offsets[root] == graph.offsets[root + 1])
                continue;
            const UInt32 id = static_cast<UInt32>(roots.size());
            roots.push_back(root);
            component[root] = id;
            /// The root is the leftmost (then the lowest) vertex of the component: the face on the left of its last
            /// half-edge contains the directions around `pi`, so it is the outer face.
            const UInt32 last = graph.outgoing[graph.offsets[root + 1] - 1];
            left[last] = 0;
            assign(root, last);
            stack.push_back(root);
            while (!stack.empty())
            {
                const UInt32 v = stack.back();
                stack.pop_back();
                charge(cancellation, graph.offsets[v + 1] - graph.offsets[v]);
                for (UInt32 i = graph.offsets[v]; i < graph.offsets[v + 1]; ++i)
                {
                    const UInt32 twin = graph.outgoing[i] ^ 1;
                    const UInt32 w = graph.tail(twin);
                    if (component[w] != none)
                    {
                        if (left[twin] == 2)
                            throwInconsistency("a vertex was reached twice");
                        continue;
                    }
                    component[w] = id;
                    assign(w, twin);
                    stack.push_back(w);
                }
            }
        }
    }

    /// Whether the outer face of every component is inside, from the edge just below its root, which belongs to a
    /// component with a root more to the left.
    const size_t component_count = roots.size();
    Vector<UInt8> outer_inside(component_count, 0);
    Vector<UInt32> edge_below(component_count, none);
    {
        using Status = SetWithMemoryTracking<UInt32, EdgeBelow>;
        Status status(EdgeBelow{&graph});
        Vector<Status::iterator> positions(edge_count);
        size_t next_root = 0;
        for (UInt32 begin = 0; begin < vertex_count;)
        {
            const Int64 x = graph.points[begin].x;
            UInt32 end = begin;
            while (end < vertex_count && graph.points[end].x == x)
                ++end;

            for (; next_root < component_count && roots[next_root] < end; ++next_root)
            {
                charge(cancellation, 1);
                const IntPoint & root = graph.points[roots[next_root]];
                auto above = status.lower_bound(EdgeBelow::Probe{root.x, root.y});
                if (above == status.begin())
                    continue;
                const UInt32 e = *std::prev(above);
                edge_below[next_root] = e;
                /// The face above `e` is on the left of its half-edge from left to right.
                outer_inside[next_root] = left[2 * e] ^ outer_inside[component[graph.edge_from[e]]];
            }

            for (UInt32 v = begin; v < end; ++v)
            {
                for (UInt32 i = graph.offsets[v]; i < graph.offsets[v + 1]; ++i)
                {
                    const UInt32 h = graph.outgoing[i];
                    if ((h & 1) && graph.points[graph.head(h)].x < x)
                        status.erase(positions[h >> 1]);
                }
            }
            for (UInt32 v = begin; v < end; ++v)
            {
                charge(cancellation, graph.offsets[v + 1] - graph.offsets[v] + 1);
                for (UInt32 i = graph.offsets[v]; i < graph.offsets[v + 1]; ++i)
                {
                    const UInt32 h = graph.outgoing[i];
                    if (!(h & 1) && graph.points[graph.head(h)].x > x)
                        positions[h >> 1] = status.insert(h >> 1).first;
                }
            }
            begin = end;
        }
    }
    for (UInt32 h = 0; h < edge_count * 2; ++h)
        left[h] ^= outer_inside[component[graph.tail(h)]];

    /// 4. The walks around the faces of the region, split into simple rings.
    Vector<UInt32> ring_edges; /// The half-edges of all rings, one ring after another.
    Vector<UInt32> ring_begin;
    Vector<UInt32> ring_walk;
    Vector<UInt8> ring_exterior;
    Vector<UInt32> walk_begin; /// The first ring of every walk.
    Vector<UInt32> ring_of(edge_count * 2, none);
    {
        Vector<UInt32> path;
        Vector<UInt32> place_in_path(vertex_count, none);
        auto finish_ring = [&](size_t from)
        {
            const UInt32 ring = static_cast<UInt32>(ring_begin.size());
            ring_begin.push_back(static_cast<UInt32>(ring_edges.size()));
            ring_walk.push_back(static_cast<UInt32>(walk_begin.size() - 1));
            Wide area = 0;
            for (size_t k = from; k < path.size(); ++k)
            {
                const UInt32 h = path[k];
                const IntPoint & p = graph.points[graph.tail(h)];
                const IntPoint & q = graph.points[graph.head(h)];
                area += cross(p.x, p.y, q.x, q.y);
                ring_edges.push_back(h);
                ring_of[h] = ring;
                place_in_path[graph.tail(h)] = none;
            }
            if (area == 0)
                throwInconsistency("a ring has zero area");
            ring_exterior.push_back(area > 0);
            path.resize(from);
        };
        for (UInt32 start = 0; start < edge_count * 2; ++start)
        {
            if (!left[start] || ring_of[start] != none)
                continue;
            walk_begin.push_back(static_cast<UInt32>(ring_begin.size()));
            UInt32 h = start;
            do
            {
                charge(cancellation, 1);
                const UInt32 v = graph.tail(h);
                if (place_in_path[v] != none)
                    finish_ring(place_in_path[v]);
                place_in_path[v] = static_cast<UInt32>(path.size());
                path.push_back(h);
                h = graph.next(h);
                if (!left[h])
                    throwInconsistency("a walk leaves the region");
            } while (h != start);
            finish_ring(0);
        }
        ring_begin.push_back(static_cast<UInt32>(ring_edges.size()));
        walk_begin.push_back(static_cast<UInt32>(ring_begin.size() - 1));
    }
    const size_t ring_count = ring_begin.size() - 1;
    const size_t walk_count = walk_begin.size() - 1;

    /// The exterior ring of every hole.
    Vector<UInt32> parent(ring_count, none);
    for (size_t walk = 0; walk < walk_count; ++walk)
    {
        UInt32 exterior = none;
        for (UInt32 ring = walk_begin[walk]; ring < walk_begin[walk + 1]; ++ring)
        {
            if (!ring_exterior[ring])
                continue;
            if (exterior != none)
                throwInconsistency("a face has two exterior rings");
            exterior = ring;
        }
        if (exterior == none)
            continue;
        for (UInt32 ring = walk_begin[walk]; ring < walk_begin[walk + 1]; ++ring)
        {
            if (ring != exterior)
                parent[ring] = exterior;
        }
    }
    for (size_t c = 0; c < component_count; ++c)
    {
        if (!outer_inside[c])
            continue;
        /// The walk around the component, inside the face above `edge_below`.
        const UInt32 root = roots[c];
        const UInt32 around = ring_of[graph.outgoing[graph.offsets[root + 1] - 1]];
        if (around == none || edge_below[c] == none || ring_of[2 * edge_below[c]] == none)
            throwInconsistency("a component inside the region has no face around it");
        const UInt32 below = ring_of[2 * edge_below[c]];
        const UInt32 exterior = ring_exterior[below] ? below : parent[below];
        if (exterior == none)
            throwInconsistency("a hole below a component has no exterior ring");
        const UInt32 walk = ring_walk[around];
        for (UInt32 ring = walk_begin[walk]; ring < walk_begin[walk + 1]; ++ring)
        {
            if (ring_exterior[ring])
                throwInconsistency("a component inside the region has an exterior ring around it");
            parent[ring] = exterior;
        }
    }

    /// The polygons, in the order of their exterior rings.
    Vector<UInt32> polygon_of(ring_count, none);
    Vector<IntPoint> points;
    auto ring_points = [&](UInt32 ring, Ring & out)
    {
        points.clear();
        for (UInt32 k = ring_begin[ring]; k < ring_begin[ring + 1]; ++k)
            points.push_back(graph.points[graph.tail(ring_edges[k])]);
        charge(cancellation, points.size());
        appendRing(points, out);
    };
    for (UInt32 ring = 0; ring < ring_count; ++ring)
    {
        if (!ring_exterior[ring])
            continue;
        polygon_of[ring] = static_cast<UInt32>(result.size());
        result.emplace_back();
        ring_points(ring, result.back().outer);
    }
    for (UInt32 ring = 0; ring < ring_count; ++ring)
    {
        if (ring_exterior[ring])
            continue;
        if (parent[ring] == none)
            throwInconsistency("a hole has no exterior ring");
        Polygon & polygon = result[polygon_of[parent[ring]]];
        polygon.inners.emplace_back();
        ring_points(ring, polygon.inners.back());
    }
}

}
