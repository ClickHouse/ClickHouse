#include <Common/Geometry/Relate.h>

#include <Common/Exception.h>
#include <Common/Geometry/Math.h>
#include <Common/Geometry/Measures.h>
#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/RelateAreal.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/SphericalTrig.h>
#include <Common/Geometry/Turns.h>

#include <algorithm>
#include <cmath>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace Geo
{

namespace
{

/// The order of geometry types by which Boost.Geometry arranges the arguments of symmetric predicates.
int typeOrder(GeometryType type)
{
    switch (type)
    {
        case GeometryType::Point: return 1;
        case GeometryType::LineString: return 2;
        case GeometryType::Polygon: return 3;
        case GeometryType::MultiPoint: return 4;
        case GeometryType::MultiLineString: return 5;
        case GeometryType::MultiPolygon: return 6;
        case GeometryType::Ring: return 93;
        case GeometryType::Box: return 94;
    }
    return 0;
}


/// ---- The geometries have no common point ----

/// The first point of an exterior ring of `inner` is in `outer` or on its boundary: when the boundaries
/// do not meet, this is the only way for the geometries to have a common point.
template <typename CS>
bool ringsContaining(const GeometryView & outer, const GeometryView & inner)
{
    for (const Part & part : inner.parts)
        if (part.starts_polygon && part.size != 0 && pointInGeometry<CS>(part.data[0], outer) >= 0)
            return true;
    return false;
}

template <typename CS>
bool disjointArealAreal(const GeometryView & a, const GeometryView & b)
{
    const ArealGeometry geometry1(a);
    const ArealGeometry geometry2(b);

    /// Any common point of the boundaries makes a turn, and the first turn tells.
    Turns turns;
    auto stop = [](const Turns &, size_t) { return true; };
    getTurns<CS>(geometry1, 0, false, geometry2, 1, false, turn_policy_disjoint, TurnInterrupt::of(stop), turns);
    if (!turns.empty())
        return false;

    return !ringsContaining<CS>(a, b) && !ringsContaining<CS>(b, a);
}

/// The arguments are in the order of their types.
template <typename CS>
bool disjointOrdered(const GeometryView & a, const GeometryView & b)
{
    if (a.dimension == Dimension::Areal && b.dimension == Dimension::Areal)
        return disjointArealAreal<CS>(a, b);

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not implemented");
}


/// ---- The geometries are the same set of points ----

/// A segment of a ring as its first point and its direction (a unit vector).
/// Two areal geometries are equal if they have the same segments after the consecutive segments
/// of the same direction are joined: this does not depend on the first points of the rings, on the points
/// in the middle of straight edges, and on the order of the rings.
struct CollectedVector
{
    Float64 x;
    Float64 y;
    Float64 dx;
    Float64 dy;

    /// Returns false for a segment of zero length.
    bool normalize()
    {
        const Float64 magnitude = std::sqrt(dx * dx + dy * dy);
        if (magnitude > 0)
        {
            dx /= magnitude;
            dy /= magnitude;
            return true;
        }
        return false;
    }

    [[nodiscard]] bool sameDirection(const CollectedVector & other) const { return Math::equals(dx, other.dx) && Math::equals(dy, other.dy); }

    bool operator<(const CollectedVector & other) const
    {
        if (Math::equals(x, other.x))
        {
            if (Math::equals(y, other.y))
            {
                if (Math::equals(dx, other.dx))
                    return dy < other.dy;
                return dx < other.dx;
            }
            return y < other.y;
        }
        return x < other.x;
    }

    bool operator==(const CollectedVector & other) const { return Math::equals(x, other.x) && Math::equals(y, other.y) && sameDirection(other); }
};

void collectVectors(PointsView ring, Vector<CollectedVector> & collection)
{
    if (ring.size() < 2)
        return;

    const size_t old_size = collection.size();
    bool is_first = true;
    for (size_t i = 1; i < ring.size(); ++i)
    {
        CollectedVector vector{ring[i - 1].x, ring[i - 1].y, ring[i].x - ring[i - 1].x, ring[i].y - ring[i - 1].y};
        if (vector.normalize())
        {
            /// A segment that continues the previous one is not a new one.
            if (is_first || !collection.back().sameDirection(vector))
                collection.push_back(vector);
            is_first = false;
        }
    }

    /// The same for the first segment, which continues the last one if the ring starts in the middle of an edge.
    if (collection.size() > old_size + 1 && collection.back().sameDirection(collection[old_size]))
    {
        collection[old_size] = collection.back();
        collection.pop_back();
    }
}

bool equalsArealCartesian(const GeometryView & a, const GeometryView & b)
{
    if (!Math::equals(area<Cartesian>(a), area<Cartesian>(b)))
        return false;

    Vector<CollectedVector> vectors1;
    Vector<CollectedVector> vectors2;
    vectors1.reserve(pointCount(a));
    vectors2.reserve(pointCount(b));
    for (const Part & part : a.parts)
        collectVectors(part.points(), vectors1);
    for (const Part & part : b.parts)
        collectVectors(part.points(), vectors2);

    if (vectors1.size() != vectors2.size())
        return false;

    std::sort(vectors1.begin(), vectors1.end());
    std::sort(vectors2.begin(), vectors2.end());
    return std::equal(vectors1.begin(), vectors1.end(), vectors2.begin());
}

}

template <typename CS>
bool intersects(const GeometryView & a, const GeometryView & b)
{
    const TrigCacheFor<CS> trig_cache(pointCount(a) + pointCount(b));

    if (typeOrder(a.type) > typeOrder(b.type))
        return !disjointOrdered<CS>(b, a);
    return !disjointOrdered<CS>(a, b);
}

template <typename CS>
bool within(const GeometryView & a, const GeometryView & b)
{
    if (a.dimension != Dimension::Areal || b.dimension != Dimension::Areal)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The predicate `within` is implemented only for areal geometries");
    return relateAreal<CS>(a, b, relate_mask_within);
}

template <typename CS>
bool coveredBy(const GeometryView & a, const GeometryView & b)
{
    if (a.dimension != Dimension::Areal || b.dimension != Dimension::Areal)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The predicate `coveredBy` is implemented only for areal geometries");
    return relateAreal<CS>(a, b, relate_mask_covered_by);
}

template <>
bool equals<Cartesian>(const GeometryView & a, const GeometryView & b)
{
    if (a.dimension != b.dimension)
        return false;

    if (a.dimension == Dimension::Areal)
        return equalsArealCartesian(a, b);

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not implemented");
}

template bool intersects<Cartesian>(const GeometryView &, const GeometryView &);
template bool within<Cartesian>(const GeometryView &, const GeometryView &);
template bool coveredBy<Cartesian>(const GeometryView &, const GeometryView &);

}

}
