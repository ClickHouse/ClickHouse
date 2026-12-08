#pragma once

#include <Common/Geometry/Math.h>
#include <Common/Geometry/Types.h>

#include <compare> // IWYU pragma: keep
#include <new> // IWYU pragma: keep

/** The data that the stages of the overlay of two areal geometries (union, intersection, difference) pass to each other.
  *
  * The overlay follows the method of Boost.Geometry (a variant of Weiler-Atherton), stage by stage, and reproduces
  * its results exactly, including the order of the output rings and their first points:
  * 1. Turns: the points where the boundaries of the two geometries meet, each with two operations, one per boundary,
  *    that say which way to go from the turn to stay on the boundary of the union or of the intersection.
  * 2. Enrichment: turns at the same location are joined in clusters, and every operation learns the turn that
  *    its boundary reaches next.
  * 3. Traversal: rings of the result are walked from turn to turn.
  * 4. Assembly: rings of the inputs that have no turns are added, and holes are assigned to their exterior rings.
  */

namespace DB::Geo
{

enum class OverlayType : UInt8
{
    Union,
    Intersection,
    Difference,
};

/// How two segments meet at a turn.
enum class TurnMethod : UInt8
{
    None,
    Disjoint,
    Crosses,
    Touch,
    TouchInterior,
    Collinear,
    Equal,
    Start,
    Error,
};

/// Which result the boundary bounds after a turn if it is followed.
enum class TurnOperationType : UInt8
{
    None,
    Union,
    Intersection,
    Blocked,
    Continue,
    Opposite,
};

/// The position of a point on a segment as a fraction `numerator / denominator` of its length.
/// The fraction is not reduced: comparisons need both parts.
struct SegmentRatio
{
    Float64 numerator = 0;
    Float64 denominator = 1;
    /// The value of the fraction multiplied by `scale`, for fast comparison of ratios that are far apart.
    Float64 approximation = 0;

    static constexpr Float64 scale = 1000000.0;

    SegmentRatio() = default;
    SegmentRatio(Float64 numerator_, Float64 denominator_) { assign(numerator_, denominator_); }

    void assign(Float64 numerator_, Float64 denominator_)
    {
        numerator = numerator_;
        denominator = denominator_;
        if (denominator < 0)
        {
            numerator = -numerator;
            denominator = -denominator;
        }
        approximation = denominator == 0 ? 0.0 : numerator * scale / denominator;
    }

    [[nodiscard]] bool isZero() const { return Math::equals(numerator, 0.0); }
    [[nodiscard]] bool isOne() const { return Math::equals(numerator, denominator); }
    [[nodiscard]] bool onSegment() const { return numerator >= 0 && numerator <= denominator; }
    [[nodiscard]] bool inSegment() const { return numerator > 0 && numerator < denominator; }
    [[nodiscard]] bool onEnd() const { return isZero() || isOne(); }
    [[nodiscard]] bool left() const { return numerator < 0; }
    [[nodiscard]] bool right() const { return numerator > denominator; }

    /// How close the point is to an end of the segment: 0 in the middle, 1 at the ends.
    [[nodiscard]] Float64 edgeValue() const
    {
        const Float64 result = 2.0 * std::fabs(0.5 - approximation / scale);
        return result > 1.0 ? 1.0 : result;
    }

    [[nodiscard]] bool possiblyCollinear(Float64 threshold) const { return std::fabs(denominator) < threshold; }

    bool operator<(const SegmentRatio & other) const
    {
        if (closeTo(other))
        {
            const Float64 a = numerator / denominator;
            const Float64 b = other.numerator / other.denominator;
            return !Math::equals(a, b) && a < b;
        }
        return approximation < other.approximation;
    }

    bool operator==(const SegmentRatio & other) const
    {
        if (!closeTo(other))
            return false;
        const Float64 a = numerator / denominator;
        const Float64 b = other.numerator / other.denominator;
        return Math::equals(a, b);
    }

    static SegmentRatio zero() { return SegmentRatio(0, 1); }
    static SegmentRatio one() { return SegmentRatio(1, 1); }

private:
    [[nodiscard]] bool closeTo(const SegmentRatio & other) const { return std::fabs(approximation - other.approximation) < 50.0; }
};

/// A ring of one of the two geometries.
struct RingId
{
    /// 0 or 1: the first or the second geometry; 2: a ring made by the traversal.
    Int32 source_index = -1;
    /// The polygon.
    Int32 multi_index = -1;
    /// -1: the exterior ring; otherwise the number of the interior ring.
    Int32 ring_index = -1;

    auto operator<=>(const RingId &) const = default;
};

/// A segment of a ring: from the point `segment_index` to the next one.
struct SegmentId
{
    Int32 source_index = -1;
    Int32 multi_index = -1;
    Int32 ring_index = -1;
    Int32 segment_index = -1;

    auto operator<=>(const SegmentId &) const = default;

    [[nodiscard]] RingId ringId() const { return RingId{source_index, multi_index, ring_index}; }
};

/// What the enrichment stage adds to an operation.
struct TurnEnrichment
{
    /// The last vertex of the ring before the next turn (-1: there are none in between).
    Int64 travels_to_vertex_index = -1;
    /// The next turn on the ring.
    Int64 travels_to_ip_index = -1;
    /// A traversal can start with this operation.
    bool startable = true;
    Int64 count_left = -1;
    Int64 count_right = -1;
    Int64 count_left_incoming = -1;
    Int64 count_right_incoming = -1;
    bool is_traversed = false;
    Int64 component_id = -1;
    size_t rank = 0;
    Float64 ahead_distance_of_side_change = -1;
    int ahead_side = -99;
};

struct TurnOperation
{
    TurnOperationType operation = TurnOperationType::None;
    SegmentId seg_id;
    /// Where the turn is on the segment.
    SegmentRatio fraction;
    TurnEnrichment enriched;
};

struct Turn
{
    Point point;
    TurnMethod method = TurnMethod::None;
    /// The method is `Touch` or `TouchInterior` and the boundaries do not cross.
    bool touch_only = false;
    /// Turns at the same location have the same positive `cluster_id`; -1 otherwise.
    Int64 cluster_id = -1;
    bool discarded = false;
    bool is_traversable = true;
    /// The first operation is on the first of the two segments, the second one on the second.
    TurnOperation operations[2];

    [[nodiscard]] bool both(TurnOperationType type) const { return operations[0].operation == type && operations[1].operation == type; }
    [[nodiscard]] bool has(TurnOperationType type) const { return operations[0].operation == type || operations[1].operation == type; }
    [[nodiscard]] bool combination(TurnOperationType type1, TurnOperationType type2) const
    {
        return (operations[0].operation == type1 && operations[1].operation == type2)
            || (operations[0].operation == type2 && operations[1].operation == type1);
    }
    [[nodiscard]] bool blocked() const { return both(TurnOperationType::Blocked); }
    [[nodiscard]] bool opposite() const { return both(TurnOperationType::Opposite); }
    [[nodiscard]] bool anyBlocked() const { return has(TurnOperationType::Blocked); }
    [[nodiscard]] bool isClustered() const { return cluster_id > 0; }
    [[nodiscard]] bool isSelf() const { return operations[0].seg_id.source_index == operations[1].seg_id.source_index; }
};

using Turns = Vector<Turn>;

/// Turns at the same location.
struct TurnCluster
{
    Int64 id = 0;
    /// In ascending order.
    Vector<Int64> turn_indices;
    size_t open_count = 0;
};

/// In ascending order of `id`.
using TurnClusters = Vector<TurnCluster>;


/// A ring as the overlay stages read it: closed, and oriented by `correct`.
struct ArealRing
{
    PointsView points;
    /// The polygon it belongs to.
    Int32 multi_index = 0;
    /// -1: the exterior ring of the polygon; otherwise the number of the interior ring.
    Int32 ring_index = -1;
};

/// An areal geometry for the overlay stages: its rings in the order of the polygons, the exterior ring of a polygon
/// before its interior rings. It refers to the points of the `GeometryView` it was made from, and owns copies
/// only of the rings that had to be changed.
class ArealGeometry
{
public:
    /// The rings are taken as they are: they must be closed and oriented already (as after `correct`).
    explicit ArealGeometry(const GeometryView & geometry);

    ArealGeometry(const ArealGeometry &) = delete;
    ArealGeometry & operator=(const ArealGeometry &) = delete;

    [[nodiscard]] size_t ringCount() const { return ring_count; }
    [[nodiscard]] size_t polygonCount() const { return polygon_count; }

    [[nodiscard]] const ArealRing & ring(size_t position) const { return rings[position]; }

    /// The position of a ring in the list of rings, or -1 if there is no such ring.
    [[nodiscard]] Int64 ringPosition(Int32 multi_index, Int32 ring_index) const
    {
        if (multi_index < 0 || static_cast<size_t>(multi_index) >= polygon_count || ring_index < -1)
            return -1;
        size_t begin = polygon_first_ring[multi_index];
        size_t end = static_cast<size_t>(multi_index) + 1 < polygon_count ? polygon_first_ring[multi_index + 1] : ring_count;
        size_t position = begin + static_cast<size_t>(static_cast<Int64>(ring_index) + 1);
        return position < end ? static_cast<Int64>(position) : -1;
    }

    /// The number of interior rings of a polygon.
    [[nodiscard]] size_t interiorRingCount(Int32 multi_index) const
    {
        size_t begin = polygon_first_ring[multi_index];
        size_t end = static_cast<size_t>(multi_index) + 1 < polygon_count ? polygon_first_ring[multi_index + 1] : ring_count;
        return end - begin - 1;
    }

    /// The points of a ring; with `reversed`, in the opposite order (the copy is made on the first request).
    /// An empty view if there is no such ring.
    [[nodiscard]] PointsView ringPoints(Int32 multi_index, Int32 ring_index, bool reversed = false) const;

    /// There are no points at all.
    [[nodiscard]] bool empty() const { return total_points == 0; }
    [[nodiscard]] size_t pointCount() const { return total_points; }

    /// The rings of the geometry can touch each other, so turns of the geometry with itself have to be looked for:
    /// it has several polygons or a polygon with interior rings.
    [[nodiscard]] bool needsSelfTurns() const { return polygon_count > 1 || ring_count > polygon_count; }

private:
    /// A geometry of a few rings, the most frequent case by far, needs no memory besides the object itself.
    static constexpr size_t inline_ring_count = 4;
    ArealRing inline_rings[inline_ring_count];
    size_t inline_polygon_first_ring[inline_ring_count];
    Vector<ArealRing> heap_rings;
    Vector<size_t> heap_polygon_first_ring;

    const ArealRing * rings = inline_rings;
    size_t ring_count = 0;
    /// The position of the exterior ring of every polygon.
    const size_t * polygon_first_ring = inline_polygon_first_ring;
    size_t polygon_count = 0;
    size_t total_points = 0;

    /// Reversed copies of the rings, made lazily: the offsets of the copies in `reversed_points`.
    /// The difference of two geometries reads the second one backwards, so a small geometry has room for them in place too.
    static constexpr size_t inline_reversed_point_count = 32;
    /// Plain memory: the points are written when the copy is made (a `Point` array would be filled with zeros first).
    alignas(Point) mutable unsigned char inline_reversed_points[inline_reversed_point_count * sizeof(Point)];
    mutable size_t inline_reversed_offsets[inline_ring_count];
    mutable Vector<Point> heap_reversed_points;
    mutable Vector<size_t> heap_reversed_offsets;
    mutable const Point * reversed_points = nullptr;
    mutable const size_t * reversed_offsets = nullptr;
    void makeReversed() const;
};

}
