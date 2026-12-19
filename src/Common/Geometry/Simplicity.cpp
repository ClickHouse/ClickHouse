#include <Common/Geometry/Simplicity.h>

#include <Common/Exception.h>
#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/RelationExact.h>
#include <Common/Geometry/RelationGeometry.h>
#include <Common/Geometry/RelationIndex.h>
#include <Common/Geometry/RelationWorkspace.h>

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

using Relation::Detail::RelationGeometry;
using Relation::Detail::SegmentCross;
using Relation::Detail::SegmentCrossKind;
using Relation::Detail::SegmentString;
using Relation::Detail::SegmentTree;
using Relation::Detail::crossSegments;
using Relation::Detail::joinTrees;

/// No point is repeated.
bool isSimpleMultiPoint(const GeometryView & geometry, RelationWorkspace::Impl & workspace)
{
    RelationGeometry & points = workspace.geometry_a;
    points.init(geometry, BoundaryNodeRule::Mod2, false);
    return points.uniquePoints().size() == pointCount(geometry);
}

/// The lines, or the rings each on its own (`rings_apart`), do not meet themselves or each other
/// in a way that is not allowed (`NonSimpleIntersectionFinder` of JTS).
bool isSimpleLinework(const GeometryView & geometry, bool rings_apart, RelationWorkspace::Impl & workspace)
{
    /// The normalized lines: without repeated points.
    RelationGeometry & lines = workspace.geometry_a;
    lines.init(geometry, BoundaryNodeRule::Mod2, false);
    if (lines.is_empty)
        return true;

    /// All segments (the extent of a polygon does not have the holes that stick out of it).
    const Float64 infinity = std::numeric_limits<Float64>::infinity();
    const SegmentTree & tree = lines.edgeTree(Box(Point(-infinity, -infinity), Point(infinity, infinity)), workspace.clip_a);
    const Point * points = lines.points();

    SegmentCross cross;
    const bool found = joinTrees(tree, tree, [&](UInt32 first, UInt32 second)
    {
        /// Every pair is visited in both orders.
        if (first >= second)
            return false;

        const Point & p0 = points[first];
        const Point & p1 = points[first + 1];
        const Point & q0 = points[second];
        const Point & q1 = points[second + 1];

        /// A line whose points all coincide.
        if (p0 == p1 || q0 == q1)
            return false;

        const SegmentString & first_string = lines.stringOf(first);
        const SegmentString & second_string = lines.stringOf(second);
        const bool same_string = &first_string == &second_string;
        if (rings_apart && !same_string)
            return false;

        crossSegments(p0, p1, q0, q1, cross);
        if (cross.kind == SegmentCrossKind::None)
            return false;
        if (cross.kind == SegmentCrossKind::Proper || cross.kind == SegmentCrossKind::Overlap)
            return true;

        /// One common point: inside one of the segments?
        const Point & node = cross.points[0];
        if (!(node == p0 || node == p1) || !(node == q0 || node == q1))
            return true;

        /// Consecutive segments of a line meet in their common vertex.
        if (same_string && second - first <= 1)
            return false;

        /// A vertex of both lines: it must be an end of both.
        const bool first_is_end = node == p0 ? first == first_string.begin : first + 2 == first_string.end;
        const bool second_is_end = node == q0 ? second == second_string.begin : second + 2 == second_string.end;
        if (!first_is_end || !second_is_end)
            return true;

        /// An end of a closed line is its interior point: another line must not touch it.
        /// (The two ends of one closed line meet there, which is fine.)
        return !same_string && (first_string.closed || second_string.closed);
    });

    return !found;
}

}

bool isSimple(const GeometryView & geometry, RelationWorkspace & workspace)
{
    if (isEmpty(geometry))
        return true;

    switch (geometry.dimension)
    {
        case Dimension::Pointlike:
            return geometry.type == GeometryType::Point || isSimpleMultiPoint(geometry, workspace.get());
        case Dimension::Linear:
            return isSimpleLinework(geometry, false, workspace.get());
        case Dimension::Areal:
            return isSimpleLinework(geometry, true, workspace.get());
    }
    return true;
}

bool isSimple(const GeometryView & geometry)
{
    RelationWorkspace workspace;
    return isSimple(geometry, workspace);
}

bool isRing(const GeometryView & geometry, RelationWorkspace & workspace)
{
    if (isEmpty(geometry))
        return false;

    if (geometry.type != GeometryType::LineString || geometry.dimension != Dimension::Linear)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The function `isRing` takes only a `LineString`");

    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        if (part.size == 0)
            continue;
        if (!(part.data[0] == part.data[part.size - 1]))
            return false;
    }
    return isSimpleLinework(geometry, false, workspace.get());
}

bool isRing(const GeometryView & geometry)
{
    RelationWorkspace workspace;
    return isRing(geometry, workspace);
}

}

}
