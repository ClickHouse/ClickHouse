#include <Common/Geometry/SnapRounding.h>

#include <Common/Exception.h>
#include <Common/Geometry/BoxIndex.h>
#include <Common/Geometry/Envelope.h>
#include <Common/HashTable/Hash.h>
#include <Common/RadixSort.h>
#include <Common/SetWithMemoryTracking.h>
#include <Interpreters/CancellationBudget.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <numeric>
#include <optional>
#include <ranges>
#include <tuple>
#include <type_traits>

namespace DB
{
namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int TOO_LARGE_ARRAY_SIZE;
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

/// The identifiers are `UInt32`, with room for flags in the low bits.
void checkSize(size_t size, const char * what)
{
    if (size >= none / 4)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Cannot snap round polygons: too many {} ({})", what, size);
}

/// Unlike assigning `{}`, frees the memory.
template <typename T>
void release(T & container)
{
    T().swap(container);
}

void charge(CancellationBudget * cancellation, size_t units)
{
    if (cancellation)
        cancellation->chargeUnits(units);
}

/// Sorts in parts, then merges them, with cancellation checks in between.
template <typename T>
void sortCancellable(Vector<T> & values, CancellationBudget * cancellation)
{
    constexpr size_t part = CancellationBudget::units_per_check;
    for (size_t begin = 0; begin < values.size(); begin += part)
    {
        const size_t size = std::min(part, values.size() - begin);
        charge(cancellation, size);
        /// Radix sort clears its histograms on each call, which costs more than sorting a few values.
        if constexpr (std::is_same_v<T, UInt64>)
        {
            if (size >= 512)
            {
                radixSortLSD(values.data() + begin, size);
                continue;
            }
        }
        std::sort(values.begin() + begin, values.begin() + begin + size);
    }
    if (values.size() <= part)
        return;
    Vector<T> merged(values.size());
    for (size_t width = part; width < values.size(); width *= 2)
    {
        for (size_t begin = 0; begin < values.size(); begin += 2 * width)
        {
            auto left = values.begin() + begin;
            const auto middle = values.begin() + std::min(begin + width, values.size());
            auto right = middle;
            const auto last = values.begin() + std::min(begin + 2 * width, values.size());
            auto out = merged.begin() + begin;
            while (left != middle && right != last)
            {
                charge(cancellation, 1);
                if (*right < *left)
                {
                    *out = *right;
                    ++right;
                }
                else
                {
                    *out = *left;
                    ++left;
                }
                ++out;
            }
            out = std::copy(left, middle, out);
            std::copy(right, last, out);
        }
        values.swap(merged);
    }
}

/// Removes the repetitions of sorted values.
template <typename T>
void uniqueCancellable(Vector<T> & values, CancellationBudget * cancellation)
{
    size_t kept = 0;
    for (size_t i = 0; i < values.size(); ++i)
    {
        charge(cancellation, 1);
        if (kept == 0 || values[i] != values[kept - 1])
        {
            values[kept] = values[i];
            ++kept;
        }
    }
    values.resize(kept);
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

        auto operator<=>(const Line &) const = default;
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
    auto same_key = [](const auto & left, const auto & right) { return left.first == right.first; };

    Vector<std::pair<UInt64, UInt32>> keys(segments.size());
    for (UInt32 i = 0; i < segments.size(); ++i)
    {
        charge(cancellation, 1);
        keys[i] = {intHashCRC32(line_of(segments[i]), ~0ULL), i};
    }
    sortCancellable(keys, cancellation);

    Vector<UInt8> replaced;
    Vector<Segment> parts;
    Vector<std::pair<Line, UInt32>> group;
    Vector<IntPoint> ends;
    for (auto same_hash : keys | std::views::chunk_by(same_key))
    {
        if (same_hash.size() == 1)
            continue;
        group.clear();
        for (const auto & [hash, i] : same_hash)
        {
            charge(cancellation, 1);
            group.emplace_back(line_of(segments[i]), i);
        }
        sortCancellable(group, cancellation);
        for (auto same_line : group | std::views::chunk_by(same_key))
        {
            if (same_line.size() == 1)
                continue;
            if (replaced.empty())
                replaced.assign(segments.size(), 0);
            ends.clear();
            for (const auto & [line, i] : same_line)
            {
                charge(cancellation, 1);
                ends.push_back(segments[i].a);
                ends.push_back(segments[i].b);
                replaced[i] = 1;
            }
            /// On one line, the order of points is their order along it. The coverage changes parity at every point that
            /// is the end of an odd number of segments.
            sortCancellable(ends, cancellation);
            bool covered = false;
            IntPoint part_begin;
            for (auto same_point : ends | std::views::chunk_by(std::equal_to<>()))
            {
                charge(cancellation, same_point.size());
                if (same_point.size() % 2 == 0)
                    continue;
                if (covered)
                    parts.push_back(Segment{part_begin, same_point.front()});
                else
                    part_begin = same_point.front();
                covered = !covered;
            }
        }
    }
    if (replaced.empty())
        return;
    size_t kept = 0;
    for (size_t i = 0; i < segments.size(); ++i)
    {
        if (!replaced[i])
        {
            segments[kept] = segments[i];
            ++kept;
        }
    }
    segments.resize(kept);
    segments.insert(segments.end(), parts.begin(), parts.end());
}

/// 0. The segments, in the order of the rings, without the ones of zero length.
Vector<Segment> collectSegments(const Vector<Ring> & rings, CancellationBudget * cancellation)
{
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
    checkSize(segments.size(), "segments");
    return segments;
}

/// The main direction of the segments: the mean of the doubled angles, weighted by the squared lengths, halved.
std::pair<Float64, Float64> mainDirection(const Vector<Segment> & segments)
{
    Float64 x = 0;
    Float64 y = 0;
    for (const Segment & s : segments)
    {
        const Float64 dx = static_cast<Float64>(s.b.x - s.a.x);
        const Float64 dy = static_cast<Float64>(s.b.y - s.a.y);
        x += dx * dx - dy * dy;
        y += 2 * dx * dy;
    }
    const Float64 angle = std::atan2(y, x) / 2;
    return {std::cos(angle), std::sin(angle)};
}

/// The chains of consecutive segments and their boxes: the pairs of segments are looked at inside a chain and between
/// chains with intersecting boxes.
struct Chains
{
    /// The first segment of every chain, then the number of segments.
    Vector<UInt32> begin;
    /// The boxes of the chains in a frame rotated by `-angle`, with a margin around: the center of a pixel is strictly
    /// inside such a box if its closed pixel touches the chain.
    Vector<Box> boxes;
    BoxIndex index;
    Float64 cos = 1;
    Float64 sin = 0;
    bool rotated = false;

    /// Without `direction`, the frame is not rotated: then a margin of half a pixel is exact. In a rotated frame the
    /// pixel is a rotated square, less than `sqrt(2) / 2` from its center, and the rounding errors are far below the rest.
    explicit Chains(const Vector<Segment> & segments, std::optional<std::pair<Float64, Float64>> direction = {})
    {
        if (direction)
        {
            std::tie(cos, sin) = *direction;
            rotated = true;
        }
        const Float64 margin = rotated ? 1.0 : 0.5;
        constexpr UInt32 max_chain_segments = 16;
        for (UInt32 i = 0; i < segments.size(); ++i)
        {
            if (i == 0 || segments[i - 1].b != segments[i].a || begin.back() + max_chain_segments == i)
            {
                begin.push_back(i);
                boxes.push_back(inverseBox());
            }
            for (const IntPoint & p : {segments[i].a, segments[i].b})
            {
                const Point q = toFrame(p);
                expand(boxes.back(), Point(q.x - margin, q.y - margin));
                expand(boxes.back(), Point(q.x + margin, q.y + margin));
            }
        }
        begin.push_back(static_cast<UInt32>(segments.size()));
        index = BoxIndex(boxes);
    }

    [[nodiscard]] UInt32 size() const { return static_cast<UInt32>(boxes.size()); }

    [[nodiscard]] Point toFrame(const IntPoint & p) const
    {
        const Float64 x = static_cast<Float64>(p.x);
        const Float64 y = static_cast<Float64>(p.y);
        if (!rotated)
            return Point(x, y);
        return Point(cos * x + sin * y, cos * y - sin * x);
    }
};

/// Whether at most `max_pairs` pairs of chains have intersecting boxes.
bool fewPairs(const Chains & chains, size_t max_pairs, CancellationBudget * cancellation)
{
    size_t pairs = 0;
    for (UInt32 chain = 0; chain < chains.size(); ++chain)
    {
        charge(cancellation, 1);
        if (chains.index.anyOfBoxesIntersecting(chains.boxes[chain], [&](size_t other)
            {
                charge(cancellation, 1);
                if (other <= chain)
                    return false;
                ++pairs;
                return pairs > max_pairs;
            }))
            return false;
    }
    return true;
}

/// 1. The hot pixels: the vertices and the rounded crossings, sorted, without repetitions. Returns false without them if
/// more than `max_pairs` pairs of chains have intersecting boxes.
bool findHotPixels(
    const Vector<Segment> & segments, const Chains & chains, size_t max_pairs, CancellationBudget * cancellation, Vector<IntPoint> & hot_pixels)
{
    hot_pixels.clear();
    hot_pixels.reserve(segments.size() * 2);
    for (const Segment & s : segments)
    {
        hot_pixels.push_back(s.a);
        hot_pixels.push_back(s.b);
    }
    auto add_crossings = [&](UInt32 i, UInt32 others_begin, UInt32 others_end)
    {
        for (UInt32 j = others_begin; j < others_end; ++j)
        {
            IntPoint crossing;
            if (boxesIntersect(segments[i], segments[j]) && roundedCrossing(segments[i], segments[j], crossing))
                hot_pixels.push_back(crossing);
        }
    };
    size_t pairs = 0;
    for (UInt32 chain = 0; chain < chains.size(); ++chain)
    {
        charge(cancellation, 1);
        const UInt32 begin = chains.begin[chain];
        const UInt32 end = chains.begin[chain + 1];
        /// Consecutive segments only touch.
        for (UInt32 i = begin; i < end; ++i)
            add_crossings(i, i + 2, end);
        if (chains.index.anyOfBoxesIntersecting(chains.boxes[chain], [&](size_t other)
            {
                if (other <= chain)
                    return false;
                ++pairs;
                if (pairs > max_pairs)
                    return true;
                charge(cancellation, (end - begin) * (chains.begin[other + 1] - chains.begin[other]));
                for (UInt32 i = begin; i < end; ++i)
                    add_crossings(i, chains.begin[other], chains.begin[other + 1]);
                return false;
            }))
            return false;
    }
    sortCancellable(hot_pixels, cancellation);
    uniqueCancellable(hot_pixels, cancellation);
    checkSize(hot_pixels.size(), "vertices");
    return true;
}

/// 2. The pieces of the paths, as `smaller pixel * 2^32 + larger pixel`.
Vector<UInt64> findPathPieces(
    const Vector<Segment> & segments, const Chains & chains, const Vector<IntPoint> & hot_pixels, CancellationBudget * cancellation)
{
    /// The pixels that every segment crosses or touches, grouped by segment.
    Vector<UInt32> contact_count(segments.size() + 1, 0);
    Vector<std::pair<UInt32, UInt32>> contacts; /// (segment, pixel * 2 + whether the segment only touches the border)
    contacts.reserve(segments.size() * 2);
    for (UInt32 pixel = 0; pixel < hot_pixels.size(); ++pixel)
    {
        charge(cancellation, 1);
        const IntPoint & center = hot_pixels[pixel];
        const Point in_frame = chains.toFrame(center);
        (void)chains.index.anyOfBoxesContaining(in_frame.x, in_frame.y, [&](size_t chain)
        {
            charge(cancellation, chains.begin[chain + 1] - chains.begin[chain]);
            for (UInt32 i = chains.begin[chain]; i < chains.begin[chain + 1]; ++i)
            {
                if (!inBox(segments[i], center))
                    continue;
                const Contact c = contact(segments[i], center);
                if (c == Contact::None)
                    continue;
                contacts.emplace_back(i, pixel * 2 + (c == Contact::Border ? 1 : 0));
                ++contact_count[i + 1];
                checkSize(contacts.size(), "contacts of segments and vertices");
            }
            return false;
        });
    }
    std::partial_sum(contact_count.begin(), contact_count.end(), contact_count.begin());
    Vector<UInt32> grouped(contacts.size());
    {
        Vector<UInt32> fill(contact_count.begin(), contact_count.end() - 1);
        for (const auto & [segment, pixel] : contacts)
        {
            grouped[fill[segment]] = pixel;
            ++fill[segment];
        }
    }
    release(contacts);

    Vector<UInt64> pieces;
    pieces.reserve(segments.size() * 2);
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
    return pieces;
}

/// 3. The planar graph of the edges of the region: the pieces that are in an odd number of paths. Half-edge `2 * e`
/// goes from `edge_from[e]` to `edge_to[e]` (the smaller point to the larger one), `2 * e + 1` back.
/// `outgoing[offsets[v] .. offsets[v + 1])` are the half-edges from `v` counterclockwise, starting from the direction
/// just after `-pi`.
struct Graph
{
    Vector<IntPoint> points;
    Vector<UInt32> edge_from;
    Vector<UInt32> edge_to;
    Vector<UInt32> offsets;
    Vector<UInt32> outgoing;
    /// The place of a half-edge in `outgoing`.
    Vector<UInt32> place;

    /// There can be no edges.
    Graph(Vector<IntPoint> points_, Vector<UInt64> pieces, CancellationBudget * cancellation);

    [[nodiscard]] std::span<const UInt32> outgoingFrom(UInt32 vertex) const
    {
        return {outgoing.data() + offsets[vertex], outgoing.data() + offsets[vertex + 1]};
    }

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

Graph::Graph(Vector<IntPoint> points_, Vector<UInt64> pieces, CancellationBudget * cancellation)
    : points(std::move(points_))
{
    sortCancellable(pieces, cancellation);
    for (auto same_piece : pieces | std::views::chunk_by(std::equal_to<>()))
    {
        charge(cancellation, same_piece.size());
        if (same_piece.size() % 2 == 1)
        {
            edge_from.push_back(static_cast<UInt32>(same_piece.front() >> 32));
            edge_to.push_back(static_cast<UInt32>(same_piece.front() & 0xFFFFFFFF));
        }
    }
    release(pieces);
    const size_t edge_count = edge_from.size();
    if (edge_count == 0)
        return;
    const size_t vertex_count = points.size();

    offsets.assign(vertex_count + 1, 0);
    for (size_t e = 0; e < edge_count; ++e)
    {
        ++offsets[edge_from[e] + 1];
        ++offsets[edge_to[e] + 1];
    }
    std::partial_sum(offsets.begin(), offsets.end(), offsets.begin());
    outgoing.resize(edge_count * 2);
    {
        Vector<UInt32> fill(offsets.begin(), offsets.end() - 1);
        for (UInt32 e = 0; e < edge_count; ++e)
        {
            outgoing[fill[edge_from[e]]] = 2 * e;
            ++fill[edge_from[e]];
            outgoing[fill[edge_to[e]]] = 2 * e + 1;
            ++fill[edge_to[e]];
        }
    }
    place.resize(edge_count * 2);
    for (UInt32 v = 0; v < vertex_count; ++v)
    {
        const auto begin = outgoing.begin() + offsets[v];
        const auto end = outgoing.begin() + offsets[v + 1];
        if ((end - begin) % 2 != 0)
            throwInconsistency("a vertex has an odd degree");
        charge(cancellation, end - begin);
        const IntPoint & center = points[v];
        std::sort(begin, end, [&](UInt32 h1, UInt32 h2)
        {
            const IntPoint & p1 = points[head(h1)];
            const IntPoint & p2 = points[head(h2)];
            return angleLess(p1.x - center.x, p1.y - center.y, p2.x - center.x, p2.y - center.y);
        });
        for (auto it = begin; it != end; ++it)
            place[*it] = static_cast<UInt32>(it - outgoing.begin());
    }
}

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

/// The sides of the edges of the graph.
struct Sides
{
    /// Whether the face on the left of a half-edge is inside.
    Vector<UInt8> left;
    /// The connected component of every vertex.
    Vector<UInt32> component;
    /// The leftmost (then the lowest) vertex of every component.
    Vector<UInt32> roots;
    /// Whether the outer face of a component is inside, and the edge just below its root.
    Vector<UInt8> outer_inside;
    Vector<UInt32> edge_below;

    Sides(const Graph & graph, CancellationBudget * cancellation)
    {
        findSidesInComponents(graph, cancellation);
        findOuterFaces(graph, cancellation);
        for (UInt32 h = 0; h < left.size(); ++h)
            left[h] ^= outer_inside[component[graph.tail(h)]];
    }

private:
    /// The sides as if the outer face of every component were outside the region. The faces around a vertex alternate.
    void findSidesInComponents(const Graph & graph, CancellationBudget * cancellation)
    {
        const size_t vertex_count = graph.points.size();
        left.assign(graph.outgoing.size(), 2);
        component.assign(vertex_count, none);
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
            if (component[root] != none || graph.outgoingFrom(root).empty())
                continue;
            const UInt32 id = static_cast<UInt32>(roots.size());
            roots.push_back(root);
            component[root] = id;
            /// The root is the leftmost (then the lowest) vertex of the component: the face on the left of its last
            /// half-edge contains the directions around `pi`, so it is the outer face.
            const UInt32 last = graph.outgoingFrom(root).back();
            left[last] = 0;
            assign(root, last);
            stack.push_back(root);
            while (!stack.empty())
            {
                const UInt32 v = stack.back();
                stack.pop_back();
                charge(cancellation, graph.outgoingFrom(v).size());
                for (UInt32 h : graph.outgoingFrom(v))
                {
                    const UInt32 twin = h ^ 1;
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

    /// From the edge just below the root of every component, which belongs to a component with a root more to the left.
    void findOuterFaces(const Graph & graph, CancellationBudget * cancellation)
    {
        const size_t vertex_count = graph.points.size();
        const size_t component_count = roots.size();
        outer_inside.assign(component_count, 0);
        edge_below.assign(component_count, none);
        using Status = SetWithMemoryTracking<UInt32, EdgeBelow>;
        Status status(EdgeBelow{&graph});
        Vector<Status::iterator> positions(graph.edge_from.size());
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
                for (UInt32 h : graph.outgoingFrom(v))
                {
                    if ((h & 1) && graph.points[graph.head(h)].x < x)
                        status.erase(positions[h >> 1]);
                }
            }
            for (UInt32 v = begin; v < end; ++v)
            {
                charge(cancellation, graph.outgoingFrom(v).size() + 1);
                for (UInt32 h : graph.outgoingFrom(v))
                {
                    if (!(h & 1) && graph.points[graph.head(h)].x > x)
                        positions[h >> 1] = status.insert(h >> 1).first;
                }
            }
            begin = end;
        }
    }
};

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

/// Whether the segments are one closed path that snap rounding keeps as it is: no segment meets a vertex other than
/// its ends, and no two segments cross. Then the region is the polygon of this ring. Overlapping segments meet the
/// vertices of each other, so the segments need not be reduced first.
bool isKeptRing(const Vector<Segment> & segments, CancellationBudget * cancellation)
{
    const size_t n = segments.size();
    if (n < 3)
        return false;
    for (size_t i = 0; i < n; ++i)
    {
        if (segments[i].b != segments[(i + 1) % n].a)
            return false;
    }
    /// Vertex `i` is `segments[i].a`, the end of the segments `i - 1` and `i`.
    auto meet = [&](size_t i, size_t j)
    {
        const Segment & s = segments[i];
        const Segment & t = segments[j];
        if (!boxesIntersect(s, t))
            return false;
        const bool t_follows = j == (i + 1) % n;
        const bool s_follows = i == (j + 1) % n;
        if (!t_follows && inBox(s, t.a) && contact(s, t.a) != Contact::None)
            return true;
        if (!s_follows && inBox(t, s.a) && contact(t, s.a) != Contact::None)
            return true;
        IntPoint crossing;
        return !t_follows && !s_follows && roundedCrossing(s, t, crossing);
    };
    auto meet_any = [&](size_t begin, size_t end, size_t others_begin, size_t others_end)
    {
        charge(cancellation, (end - begin) * (others_end - others_begin));
        for (size_t i = begin; i < end; ++i)
        {
            for (size_t j = std::max(others_begin, i + 1); j < others_end; ++j)
            {
                if (meet(i, j))
                    return true;
            }
        }
        return false;
    };
    if (n <= 32)
        return !meet_any(0, n, 0, n);
    /// The boxes of the chains have a margin of half a pixel: if a pixel of a vertex touches a segment, or two segments
    /// cross, their chains have intersecting boxes.
    const Chains chains(segments);
    for (UInt32 chain = 0; chain < chains.size(); ++chain)
    {
        const UInt32 begin = chains.begin[chain];
        const UInt32 end = chains.begin[chain + 1];
        if (meet_any(begin, end, begin, end))
            return false;
        if (chains.index.anyOfBoxesIntersecting(chains.boxes[chain], [&](size_t other)
            {
                return other > chain && meet_any(begin, end, chains.begin[other], chains.begin[other + 1]);
            }))
            return false;
    }
    return true;
}

/// 4. The walks around the faces of the region, split into simple rings.
struct Walks
{
    /// The half-edges of all rings, one ring after another.
    Vector<UInt32> ring_edges;
    Vector<UInt32> ring_begin;
    Vector<UInt32> ring_walk;
    Vector<UInt8> ring_exterior;
    /// The first ring of every walk.
    Vector<UInt32> walk_begin;
    Vector<UInt32> ring_of;

    Walks(const Graph & graph, const Vector<UInt8> & left, CancellationBudget * cancellation)
    {
        ring_of.assign(left.size(), none);
        Vector<UInt32> path;
        Vector<UInt32> place_in_path(graph.points.size(), none);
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
        for (UInt32 start = 0; start < left.size(); ++start)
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

    [[nodiscard]] size_t ringCount() const { return ring_begin.size() - 1; }

    /// The exterior ring of every hole.
    [[nodiscard]] Vector<UInt32> parents(const Graph & graph, const Sides & sides) const
    {
        Vector<UInt32> parent(ringCount(), none);
        for (size_t walk = 0; walk + 1 < walk_begin.size(); ++walk)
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
        for (size_t c = 0; c < sides.roots.size(); ++c)
        {
            if (!sides.outer_inside[c])
                continue;
            /// The walk around the component, inside the face above `edge_below`.
            const UInt32 around = ring_of[graph.outgoingFrom(sides.roots[c]).back()];
            const UInt32 edge_below = sides.edge_below[c];
            if (around == none || edge_below == none || ring_of[2 * edge_below] == none)
                throwInconsistency("a component inside the region has no face around it");
            const UInt32 below = ring_of[2 * edge_below];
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
        return parent;
    }

    /// The polygons, in the order of their exterior rings.
    void writePolygons(const Graph & graph, const Vector<UInt32> & parent, MultiPolygon & result, CancellationBudget * cancellation) const
    {
        Vector<UInt32> polygon_of(ringCount(), none);
        Vector<IntPoint> points;
        auto ring_points = [&](UInt32 ring, Ring & out)
        {
            points.clear();
            for (UInt32 k = ring_begin[ring]; k < ring_begin[ring + 1]; ++k)
                points.push_back(graph.points[graph.tail(ring_edges[k])]);
            charge(cancellation, points.size());
            appendRing(points, out);
        };
        for (UInt32 ring = 0; ring < ringCount(); ++ring)
        {
            if (!ring_exterior[ring])
                continue;
            polygon_of[ring] = static_cast<UInt32>(result.size());
            result.emplace_back();
            ring_points(ring, result.back().outer);
        }
        for (UInt32 ring = 0; ring < ringCount(); ++ring)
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
};

}

void snapRoundRings(const Vector<Ring> & rings, MultiPolygon & result, CancellationBudget * cancellation)
{
    result.clear();
    Vector<Segment> segments = collectSegments(rings, cancellation);
    /// Most polygons in a tile are one ring that keeps away from itself.
    if (isKeptRing(segments, cancellation))
    {
        Vector<IntPoint> path;
        path.reserve(segments.size());
        Wide area = 0;
        for (const Segment & segment : segments)
        {
            path.push_back(segment.a);
            area += cross(segment.a.x, segment.a.y, segment.b.x, segment.b.y);
        }
        if (area < 0)
            std::reverse(path.begin(), path.end());
        result.emplace_back();
        appendRing(path, result.back().outer);
        return;
    }
    reduceCollinearSegments(segments, cancellation);
    if (segments.empty())
        return;
    Chains chains(segments);
    Vector<IntPoint> hot_pixels;
    /// Long parallel segments have boxes that overlap even if the segments are far apart. In a frame along their
    /// direction the boxes are thin, but the boxes of other segments can get wider. If there are many pairs, they are
    /// counted in both frames with a growing limit, so the search costs about as much as in the better one.
    const size_t max_pairs = 32 * static_cast<size_t>(chains.size()) + 1024;
    if (!findHotPixels(segments, chains, max_pairs, cancellation, hot_pixels))
    {
        Chains rotated(segments, mainDirection(segments));
        for (size_t limit = max_pairs * 4; !fewPairs(chains, limit, cancellation); limit *= 4)
        {
            if (fewPairs(rotated, limit, cancellation))
            {
                chains = std::move(rotated);
                break;
            }
        }
        (void)findHotPixels(segments, chains, std::numeric_limits<size_t>::max(), cancellation, hot_pixels);
    }
    Vector<UInt64> pieces = findPathPieces(segments, chains, hot_pixels, cancellation);
    const Graph graph(std::move(hot_pixels), std::move(pieces), cancellation);
    if (graph.edge_from.empty())
        return;
    const Sides sides(graph, cancellation);
    const Walks walks(graph, sides.left, cancellation);
    walks.writePolygons(graph, walks.parents(graph, sides), result, cancellation);
}

}
