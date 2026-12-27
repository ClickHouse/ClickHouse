#include <Common/Geometry/Overlay.h>

#include <Common/Geometry/Enrich.h>
#include <Common/Geometry/OverlayTypes.h>
#include <Common/Geometry/SphericalTrig.h>
#include <Common/Geometry/Traverse.h>
#include <Common/Geometry/Turns.h>

namespace DB::Geo
{

namespace
{

/// The order of geometry types by which Boost.Geometry arranges the arguments of commutative operations.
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

bool isSingle(GeometryType type)
{
    return type != GeometryType::MultiPolygon;
}

/// One overlay of two geometries, appending to `result`.
/// With `reverse2`, the rings of the second geometry are read backwards: this is how the difference is calculated.
template <typename CS>
void overlay(OverlayType type, const GeometryView & a, const GeometryView & b, bool reverse2, FlatMultiPolygon & result,
    CancellationBudget * cancellation)
{
    const bool reverse1 = false;

    /// Every stage needs the sines and cosines of the same points, on the sphere.
    const TrigCacheFor<CS> trig_cache(pointCount(a) + pointCount(b));

    const ArealGeometry geometry1(a);
    const ArealGeometry geometry2(b);

    if (overlayWithEmptyInput<CS>(type, geometry1, geometry2, reverse1, reverse2, result, cancellation))
        return;

    /// The turns are looked for with the geometries in the order of their types, whatever the order of the arguments is:
    /// then the two operations of a turn are in that order too, and so are the turns themselves.
    /// The union and the intersection have their arguments ordered already; the difference does not.
    const bool swap = typeOrder(a.type) > typeOrder(b.type);

    /// Room for the turns of two small polygons at once: the array does not grow step by step.
    Turns turns;
    turns.reserve(16);
    if (!geometry1.needsSelfTurns() && !geometry2.needsSelfTurns())
    {
        if (swap)
            getTurns<CS>(geometry2, 1, reverse2, geometry1, 0, reverse1, turns, cancellation);
        else
            getTurns<CS>(geometry1, 0, reverse1, geometry2, 1, reverse2, turns, cancellation);
    }
    else
    {
        /// The sections of a geometry serve the search of its turns with the other geometry and with itself.
        const TurnSections<CS> sections1(geometry1, reverse1);
        const TurnSections<CS> sections2(geometry2, reverse2);

        if (swap)
            getTurns<CS>(sections2, 1, sections1, 0, turn_policy_overlay, TurnInterrupt{}, turns, cancellation);
        else
            getTurns<CS>(sections1, 0, sections2, 1, turn_policy_overlay, TurnInterrupt{}, turns, cancellation);

        /// The rings of one geometry can only touch each other, and that matters only where the other geometry passes by:
        /// without turns between the geometries the turns of a geometry with itself are not needed.
        if (!turns.empty())
        {
            if (geometry1.needsSelfTurns())
                getSelfTurns<CS>(sections1, 0, false, turn_policy_overlay, TurnInterrupt{}, turns, cancellation);
            if (geometry2.needsSelfTurns())
                getSelfTurns<CS>(sections2, 1, false, turn_policy_overlay, TurnInterrupt{}, turns, cancellation);
        }
    }

    TurnClusters clusters;
    enrichTurns<CS>(type, geometry1, geometry2, reverse1, reverse2, turns, clusters, cancellation);
    traverseAndAssemble<CS>(type, geometry1, geometry2, reverse1, reverse2, turns, clusters, result,
        OverlayInputKinds{isSingle(a.type), isSingle(b.type)}, cancellation);
}

}

template <typename CS>
void unionOf(const GeometryView & a, const GeometryView & b, FlatMultiPolygon & result, CancellationBudget * cancellation)
{
    result.clear();
    if (typeOrder(a.type) > typeOrder(b.type))
        overlay<CS>(OverlayType::Union, b, a, false, result, cancellation);
    else
        overlay<CS>(OverlayType::Union, a, b, false, result, cancellation);
}

template <typename CS>
void intersectionOf(const GeometryView & a, const GeometryView & b, FlatMultiPolygon & result, CancellationBudget * cancellation)
{
    result.clear();
    if (typeOrder(a.type) > typeOrder(b.type))
        overlay<CS>(OverlayType::Intersection, b, a, false, result, cancellation);
    else
        overlay<CS>(OverlayType::Intersection, a, b, false, result, cancellation);
}

template <typename CS>
void differenceOf(const GeometryView & a, const GeometryView & b, FlatMultiPolygon & result, CancellationBudget * cancellation)
{
    result.clear();
    overlay<CS>(OverlayType::Difference, a, b, true, result, cancellation);
}

template <typename CS>
void symDifferenceOf(const GeometryView & a, const GeometryView & b, FlatMultiPolygon & result, CancellationBudget * cancellation)
{
    /// The union of the two differences. They touch each other where the boundaries of `a` and `b` cross.
    /// The three overlays look at the same points (and at the points where the boundaries cross).
    const TrigCacheFor<CS> trig_cache(2 * (pointCount(a) + pointCount(b)));

    FlatMultiPolygon a_without_b;
    FlatMultiPolygon b_without_a;
    overlay<CS>(OverlayType::Difference, a, b, true, a_without_b, cancellation);
    overlay<CS>(OverlayType::Difference, b, a, true, b_without_a, cancellation);

    result.clear();
    const GeometryParts parts1(a_without_b);
    const GeometryParts parts2(b_without_a);
    overlay<CS>(OverlayType::Union, parts1.view(), parts2.view(), false, result, cancellation);
}

template void unionOf<Cartesian>(const GeometryView &, const GeometryView &, FlatMultiPolygon &, CancellationBudget *);
template void intersectionOf<Cartesian>(const GeometryView &, const GeometryView &, FlatMultiPolygon &, CancellationBudget *);
template void differenceOf<Cartesian>(const GeometryView &, const GeometryView &, FlatMultiPolygon &, CancellationBudget *);
template void symDifferenceOf<Cartesian>(const GeometryView &, const GeometryView &, FlatMultiPolygon &, CancellationBudget *);

template void unionOf<Spherical>(const GeometryView &, const GeometryView &, FlatMultiPolygon &, CancellationBudget *);
template void intersectionOf<Spherical>(const GeometryView &, const GeometryView &, FlatMultiPolygon &, CancellationBudget *);
template void differenceOf<Spherical>(const GeometryView &, const GeometryView &, FlatMultiPolygon &, CancellationBudget *);
template void symDifferenceOf<Spherical>(const GeometryView &, const GeometryView &, FlatMultiPolygon &, CancellationBudget *);

}
