#include <Common/Geometry/Relation.h>

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/RelationGeometry.h>
#include <Common/Geometry/RelationNode.h>
#include <Common/Geometry/RelationPredicate.h>
#include <Common/Geometry/RelationWorkspace.h>

#include <base/defines.h>

#include <algorithm>
#include <cstring>

namespace DB::Geo
{

namespace Relation::Detail
{

namespace
{

using VertexRecord = RelationWorkspace::Impl::VertexRecord;
using PairRecord = RelationWorkspace::Impl::PairRecord;
using Incidence = RelationWorkspace::Impl::Incidence;
using Partner = RelationWorkspace::Impl::Partner;

bool isZeroLengthPart(const Part & part)
{
    for (size_t i = 1; i < part.size; ++i)
    {
        checkInterruptAtStep(i);
        if (!(part.data[i] == part.data[0]))
            return false;
    }
    return true;
}

/// Calls `callback(other)` for the partners of the segment that have a point of their line strictly inside:
/// `position` tells for a point of the line whether it is before the point (-1), at it (0) or after it (1).
template <typename Position, typename Callback>
void forEachPartnerAround(const Vector<Partner> & partners, UInt32 segment, Position && position, Callback && callback)
{
    const auto range_begin = std::lower_bound(
        partners.begin(), partners.end(), segment, [](const Partner & partner, UInt32 value) { return partner.segment < value; });
    const auto range_end = std::upper_bound(
        range_begin, partners.end(), segment, [](UInt32 value, const Partner & partner) { return value < partner.segment; });
    const size_t first = static_cast<size_t>(range_begin - partners.begin());
    const size_t last = static_cast<size_t>(range_end - partners.begin());

    /// The partners that begin before the point are a prefix.
    size_t low = first;
    size_t high = last;
    while (low < high)
    {
        const size_t middle = low + (high - low) / 2;
        if (position(partners[middle].low) < 0)
            low = middle + 1;
        else
            high = middle;
    }

    for (size_t i = low; i > first; --i)
    {
        const Partner & partner = partners[i - 1];
        /// None of the partners up to this one ends after the point.
        if (position(partner.prefix_high) <= 0)
            break;
        if (position(partner.high) > 0)
            callback(partner.other);
    }
}

/// One evaluation of a predicate (or of the whole matrix) for a pair of geometries: `RelateNG.evaluate` of JTS.
class Evaluation
{
public:
    Evaluation(const RelationGeometry & a_, const RelationGeometry & b_, Predicate & predicate_, RelationWorkspace::Impl & workspace_)
        : a(a_), b(b_), predicate(predicate_), workspace(workspace_)
    {
    }

    /// Returns the value of the predicate. The matrix is in the predicate.
    bool run()
    {
        if (!hasRequiredExtentInteraction())
            return false;

        predicate.initDimensions(a.dim_real, b.dim_real);
        if (predicate.isKnown())
            return predicate.getValue();

        predicate.initExtents(a.extent, b.extent);
        if (predicate.isKnown())
            return predicate.getValue();

        if (!(a.is_empty && b.is_empty))
            evaluateTopology();

        if (!predicate.isKnown())
            predicate.finish();
        return predicate.getValue();
    }

private:
    const RelationGeometry & a;
    const RelationGeometry & b;
    Predicate & predicate;
    RelationWorkspace::Impl & workspace;

    /// The locations are given for the source geometry and for the target one; `source_is_a` tells which is which.
    void update(bool source_is_a, int location_source, int location_target, int dimension)
    {
        if (source_is_a)
            predicate.update(location_source, location_target, dimension);
        else
            predicate.update(location_target, location_source, dimension);
    }

    [[nodiscard]] bool hasRequiredExtentInteraction() const
    {
        if (predicate.requireCovers(true))
            return a.extent.covers(b.extent);
        if (predicate.requireCovers(false))
            return b.extent.covers(a.extent);
        if (predicate.requireInteraction())
            return a.extent.intersects(b.extent);
        return true;
    }

    void evaluateTopology()
    {
        initExteriorDimensions();
        if (predicate.isKnown())
            return;

        if (a.dim_real == 0 && b.dim_real == 0)
        {
            computePointPoint();
            return;
        }

        computeAtPoints(b, false, a);
        if (predicate.isKnown())
            return;
        computeAtPoints(a, true, b);
        if (predicate.isKnown())
            return;

        if (a.hasEdges() && b.hasEdges())
            computeAtEdges();
    }

    /// What follows from the dimensions alone: a geometry of a higher dimension has points outside the other one.
    void initExteriorDimensions()
    {
        const int dim_a = a.dim_real;
        const int dim_b = b.dim_real;

        if (dim_a == 0 && dim_b == 1)
            predicate.update(location_exterior, location_interior, 1);
        else if (dim_a == 1 && dim_b == 0)
            predicate.update(location_interior, location_exterior, 1);
        else if (dim_a == 0 && dim_b == 2)
        {
            predicate.update(location_exterior, location_interior, 2);
            predicate.update(location_exterior, location_boundary, 1);
        }
        else if (dim_a == 2 && dim_b == 0)
        {
            predicate.update(location_interior, location_exterior, 2);
            predicate.update(location_boundary, location_exterior, 1);
        }
        else if (dim_a == 1 && dim_b == 2)
            predicate.update(location_exterior, location_interior, 2);
        else if (dim_a == 2 && dim_b == 1)
            predicate.update(location_interior, location_exterior, 2);
        else if (dim_a < 0 || dim_b < 0)
        {
            if (dim_a >= 0)
                initExteriorOfEmpty(a, true);
            if (dim_b >= 0)
                initExteriorOfEmpty(b, false);
        }
    }

    /// The other geometry is empty: all of this one is in its exterior.
    void initExteriorOfEmpty(const RelationGeometry & geometry, bool is_a)
    {
        switch (geometry.dim)
        {
            case 0:
                update(is_a, location_interior, location_exterior, 0);
                break;
            case 1:
                if (geometry.hasBoundary())
                    update(is_a, location_boundary, location_exterior, 0);
                update(is_a, location_interior, location_exterior, 1);
                break;
            default:
                update(is_a, location_boundary, location_exterior, 1);
                update(is_a, location_interior, location_exterior, 2);
                break;
        }
    }

    /// Two sets of points (lines of zero length are points too).
    void computePointPoint()
    {
        const Vector<Point> & unique_a = a.uniquePoints();
        const Vector<Point> & unique_b = b.uniquePoints();

        size_t matched = 0;
        for (const Point & point : unique_b)
        {
            checkInterrupt();
            if (std::binary_search(unique_a.begin(), unique_a.end(), point, lessXY))
            {
                ++matched;
                predicate.update(location_interior, location_interior, 0);
            }
            else
                predicate.update(location_exterior, location_interior, 0);

            if (predicate.isKnown())
                return;
        }

        /// Some point of `a` is not a point of `b`.
        if (matched < unique_a.size())
            predicate.update(location_interior, location_exterior, 0);
    }

    /// The points of the source geometry whose location in the target one tells something that the intersections
    /// of segments do not tell: the points of a point-like geometry, the ends of lines, a vertex of every ring
    /// (a line or a ring without intersections is as a whole inside or outside an area).
    void computeAtPoints(const RelationGeometry & source, bool source_is_a, const RelationGeometry & target)
    {
        if (source.is_empty)
            return;

        if (source.dim == 0)
        {
            computePoints(source, source_is_a, target);
            return;
        }

        /// The ends of lines and the vertices of rings need not be located if the target has no areas and
        /// the predicate does not ask what is outside the target: the intersections of segments find the rest.
        const bool check_disjoint_points = (!target.is_empty && target.dim == 2) || predicate.requireExteriorCheck(source_is_a);

        if (source.dim == 1)
            computeLineEnds(source, source_is_a, target, !check_disjoint_points);
        else if (check_disjoint_points)
            computeAreaVertices(source, source_is_a, target);
    }

    void computePoints(const RelationGeometry & source, bool source_is_a, const RelationGeometry & target)
    {
        const bool target_is_area = !target.is_empty && target.dim == 2;
        UInt32 locations_seen = 0;
        for (const Part & part : source.parts)
        {
            for (size_t i = 0; i < part.size; ++i)
            {
                checkInterrupt();
                const int location = target.locate(part.data[i]);
                update(source_is_a, location_interior, location, 0);

                /// The interior and the boundary of an area extend beyond a point.
                if (target_is_area)
                {
                    update(source_is_a, location_exterior, location_interior, 2);
                    update(source_is_a, location_exterior, location_boundary, 1);
                }

                if (predicate.isKnown())
                    return;

                /// More points tell nothing new once all locations have been seen.
                locations_seen |= 1u << location;
                if (locations_seen == 7)
                    return;
            }
        }
    }

    /// `only_zero_length`: only the lines whose points all coincide are taken. They have no segments, so nothing
    /// else finds what they intersect. (RelateNG skips them here too, and then `ST_Intersects` of PostGIS is false
    /// for such a line that lies on another line, though `ST_Relate` shows a common point. Here the predicates
    /// always agree with the matrix.)
    ///
    /// Every line is taken. (RelateNG skips the lines that are outside the bounding box of the target once an end
    /// of a line was found outside the target; if such a line is the only one with an end in the boundary, RelateNG,
    /// and PostGIS with it, do not report that the boundary has a point outside the target, and the entry
    /// "boundary / exterior" of the matrix is `F` instead of `0`. Here the matrix is the true one. An end that is
    /// outside the bounding box of the target is located at once, so nothing is saved by skipping.)
    void computeLineEnds(const RelationGeometry & source, bool source_is_a, const RelationGeometry & target, bool only_zero_length)
    {
        for (const Part & part : source.parts)
        {
            if (part.size == 0)
                continue;
            checkInterrupt();

            if (only_zero_length && !isZeroLengthPart(part))
                continue;

            const Point & first = part.data[0];
            const Point & last = part.data[part.size - 1];

            computeLineEnd(source, source_is_a, first, target);
            if (predicate.isKnown())
                return;

            if (!(first == last))
            {
                computeLineEnd(source, source_is_a, last, target);
                if (predicate.isKnown())
                    return;
            }
        }
    }

    void computeLineEnd(const RelationGeometry & source, bool source_is_a, const Point & point, const RelationGeometry & target)
    {
        const int location_end = source.isBoundaryPoint(point) ? location_boundary : location_interior;
        const int location = target.locate(point);
        update(source_is_a, location_end, location, 0);

        if (target.dim == 1)
        {
            /// Near its end, the line is outside the target line too.
            if (location == location_exterior)
                update(source_is_a, location_interior, location_exterior, 1);
        }
        else if (target.dim == 2)
        {
            /// The line near its end, and what is around it, are in the same part of the area as the end.
            if (location != location_boundary)
            {
                update(source_is_a, location_interior, location, 1);
                update(source_is_a, location_exterior, location, 2);
            }
        }
    }

    /// One vertex of every ring: the neighbourhood of a point of the boundary of an area has points of its interior,
    /// of its boundary and of its exterior.
    void computeAreaVertices(const RelationGeometry & source, bool source_is_a, const RelationGeometry & target)
    {
        /// The points of a point-like target are located in the area instead.
        if (target.dim < 1)
            return;

        for (const Part & part : source.parts)
        {
            if (part.size == 0)
                continue;
            checkInterrupt();

            const int location = target.locate(part.data[0]);
            if (location == location_exterior)
            {
                update(source_is_a, location_interior, location_exterior, 2);
                update(source_is_a, location_boundary, location_exterior, 1);
                update(source_is_a, location_exterior, location_exterior, 2);
            }
            else if (target.dim == 1)
            {
                /// Only the point itself: the line can go along the boundary or into the area.
                update(source_is_a, location_boundary, location, 0);
            }
            else if (location == location_boundary)
            {
                /// The rest is found from the edges in this node.
                update(source_is_a, location_boundary, location_boundary, 0);
            }
            else
            {
                update(source_is_a, location_interior, location, 2);
                update(source_is_a, location_boundary, location, 1);
                update(source_is_a, location_exterior, location, 2);
            }

            if (predicate.isKnown())
                return;
        }
    }

    /// The intersections of the segments of `a` with the segments of `b`, and the topology around every point
    /// where they meet.
    void computeAtEdges()
    {
        if (!a.extent.intersects(b.extent))
            return;

        const Box interaction(
            Point(std::max(a.extent.box.min_corner.x, b.extent.box.min_corner.x),
                std::max(a.extent.box.min_corner.y, b.extent.box.min_corner.y)),
            Point(std::min(a.extent.box.max_corner.x, b.extent.box.max_corner.x),
                std::min(a.extent.box.max_corner.y, b.extent.box.max_corner.y)));

        const SegmentTree & tree_a = a.edgeTree(interaction, workspace.clip_a);
        const SegmentTree & tree_b = b.edgeTree(interaction, workspace.clip_b);

        /// An index of all segments (of a prepared geometry) has also the segments that do not reach into
        /// the common part of the extents. They can meet the other geometry only if a hole sticks out of its polygon
        /// (the extent is the one of the exterior rings). They are skipped: the answer for a geometry that is not
        /// valid must not depend on whether it is prepared.
        interaction_box = interaction;
        const bool has_area = a.dim == 2 || b.dim == 2;
        check_interaction_a = has_area && &tree_a != &workspace.clip_a;
        check_interaction_b = has_area && &tree_b != &workspace.clip_b;

        workspace.vertex_records.clear();
        workspace.proper_records.clear();
        workspace.overlap_records.clear();

        points_a = a.points();
        points_b = b.points();
        both_areal = a.dim == 2 && b.dim == 2;

        joinTrees(tree_a, tree_b, [&](UInt32 segment_a, UInt32 segment_b)
        {
            processPair(segment_a, segment_b);
            return predicate.isKnown();
        });

        if (predicate.isKnown())
            return;

        evaluateNodes();
    }

    const Point * points_a = nullptr;
    const Point * points_b = nullptr;
    bool both_areal = false;
    bool check_interaction_a = false;
    bool check_interaction_b = false;
    Box interaction_box;
    SegmentCross cross;

    /// The boxes of the segments intersect.
    void processPair(UInt32 segment_a, UInt32 segment_b)
    {
        /// The number of the pairs is not bounded by the size of the geometries: the query is looked at here.
        checkInterrupt();

        const Point & a0 = points_a[segment_a];
        const Point & a1 = points_a[segment_a + 1];
        const Point & b0 = points_b[segment_b];
        const Point & b1 = points_b[segment_b + 1];

        /// A line whose points all coincide: its point was located as an end of a line.
        if (a0 == a1 || b0 == b1)
            return;

        if ((check_interaction_a && !boxesIntersect(segmentBox(a0, a1), interaction_box))
            || (check_interaction_b && !boxesIntersect(segmentBox(b0, b1), interaction_box)))
            return;

        crossSegments(a0, a1, b0, b1, cross);
        if (cross.kind == SegmentCrossKind::None)
            return;

        if (cross.kind == SegmentCrossKind::Proper)
        {
            /// The boundaries of two areas cross: their interiors have a common part.
            if (both_areal)
                predicate.update(location_interior, location_interior, 2);
            predicate.update(a.locateCrossing(a0, a1, b0, b1), b.locateCrossing(b0, b1, a0, a1), 0);
            if (!predicate.isKnown())
                pushBackWithInterrupt(workspace.proper_records, PairRecord{segment_a, segment_b});
            return;
        }

        if (cross.kind == SegmentCrossKind::Overlap && !predicate.isBasic())
            pushBackWithInterrupt(workspace.overlap_records, PairRecord{segment_a, segment_b});

        for (size_t i = 0; i < cross.count; ++i)
        {
            const Point & node = cross.points[i];
            /// A vertex is a point of two segments of its line or ring: it is taken with one of them.
            if (!a.isContainingSegment(segment_a, node) || !b.isContainingSegment(segment_b, node))
                continue;

            if (both_areal && !predicate.isBasic()
                && isCrossingCorner(a.sectionAt(segment_a, node, true), b.sectionAt(segment_b, node, false)))
                predicate.update(location_interior, location_interior, 2);

            predicate.update(a.locateNode(node), b.locateNode(node), 0);
            if (predicate.isKnown())
                return;
            pushBackWithInterrupt(workspace.vertex_records, VertexRecord{node, segment_a, segment_b});
        }
    }

    void addIncidences(const VertexRecord & record)
    {
        if (!(record.node == points_a[record.segment_a]) && !(record.node == points_a[record.segment_a + 1]))
            pushBackWithInterrupt(workspace.through_a, Incidence{record.segment_a, record.node});
        if (!(record.node == points_b[record.segment_b]) && !(record.node == points_b[record.segment_b + 1]))
            pushBackWithInterrupt(workspace.through_b, Incidence{record.segment_b, record.node});
    }

    /// By the segment, then along the segment.
    void sortIncidences(Vector<Incidence> & incidences)
    {
        mergeSort(incidences.data(), incidences.data() + incidences.size(), workspace.incidence_buffer,
            [](const Incidence & left, const Incidence & right)
            {
                if (left.segment != right.segment)
                    return left.segment < right.segment;
                return lessXY(left.node, right.node);
            });
    }

    /// Looks among the first `count` nodes of the list, which are sorted, for a node inside `segment` that is
    /// on the line `line0 line1`. The line crosses the segment in one point strictly inside it; `low_end` is
    /// the lesser end of the segment. The nodes of the segment are in the order along it, so the side of the line
    /// they are on changes once.
    static bool findNodeOnLine(const Vector<Incidence> & incidences, size_t count, UInt32 segment, const Point & low_end,
        const Point & line0, const Point & line1, Point & node)
    {
        const auto list_end = incidences.begin() + static_cast<std::ptrdiff_t>(count);
        const auto range_begin = std::lower_bound(
            incidences.begin(), list_end, segment, [](const Incidence & incidence, UInt32 value) { return incidence.segment < value; });
        const auto range_end = std::upper_bound(
            range_begin, list_end, segment, [](UInt32 value, const Incidence & incidence) { return value < incidence.segment; });
        if (range_begin == range_end)
            return false;

        const int side_of_low_end = sideExact(line0, line1, low_end);
        size_t low = static_cast<size_t>(range_begin - incidences.begin());
        size_t high = static_cast<size_t>(range_end - incidences.begin());
        while (low < high)
        {
            const size_t middle = low + (high - low) / 2;
            const int side = sideExact(line0, line1, incidences[middle].node);
            if (side == 0)
            {
                node = incidences[middle].node;
                return true;
            }
            if (side == side_of_low_end)
                low = middle + 1;
            else
                high = middle;
        }
        return false;
    }

    /// The point where two segments cross inside both of them is not calculated. It is a node that is known
    /// by its coordinates if a vertex of one of the geometries is exactly there: then the vertex is strictly inside
    /// one of the two segments (and was found as an intersection with it) and on the line of the other one.
    bool findVertexOfCrossing(const PairRecord & pair, size_t count_a, size_t count_b, Point & node) const
    {
        const Point & a0 = points_a[pair.segment_a];
        const Point & a1 = points_a[pair.segment_a + 1];
        const Point & b0 = points_b[pair.segment_b];
        const Point & b1 = points_b[pair.segment_b + 1];

        if (findNodeOnLine(workspace.through_b, count_b, pair.segment_b, lessXY(b0, b1) ? b0 : b1, a0, a1, node))
            return true;
        return findNodeOnLine(workspace.through_a, count_a, pair.segment_a, lessXY(a0, a1) ? a0 : a1, b0, b1, node);
    }

    void sortPartners(Vector<Partner> & partners)
    {
        mergeSort(partners.data(), partners.data() + partners.size(), workspace.partner_buffer,
            [](const Partner & left, const Partner & right)
            {
                if (left.segment != right.segment)
                    return left.segment < right.segment;
                return lessXY(left.low, right.low);
            });

        for (size_t i = 0; i < partners.size(); ++i)
        {
            checkInterruptAtStep(i);
            Partner & partner = partners[i];
            partner.prefix_high = partner.high;
            if (i > 0 && partners[i - 1].segment == partner.segment && lessXY(partner.high, partners[i - 1].prefix_high))
                partner.prefix_high = partners[i - 1].prefix_high;
        }
    }

    void buildPartners()
    {
        workspace.partners_a.clear();
        workspace.partners_b.clear();
        for (const PairRecord & pair : workspace.overlap_records)
        {
            checkInterrupt();
            const Point & a0 = points_a[pair.segment_a];
            const Point & a1 = points_a[pair.segment_a + 1];
            const Point & b0 = points_b[pair.segment_b];
            const Point & b1 = points_b[pair.segment_b + 1];
            const bool a_ascends = lessXY(a0, a1);
            const bool b_ascends = lessXY(b0, b1);
            pushBackWithInterrupt(
                workspace.partners_a,
                Partner{pair.segment_a, pair.segment_b, b_ascends ? b0 : b1, b_ascends ? b1 : b0, Point()});
            pushBackWithInterrupt(
                workspace.partners_b,
                Partner{pair.segment_b, pair.segment_a, a_ascends ? a0 : a1, a_ascends ? a1 : a0, Point()});
        }
        sortPartners(workspace.partners_a);
        sortPartners(workspace.partners_b);
    }

    /// A node strictly inside a segment can also be strictly inside a segment of the other geometry that goes
    /// along the same line. These two segments have no intersection in the node (their common part is reported
    /// by its ends), so the other segment is added to the node here.
    void addPartnersOfNodes(const Vector<Incidence> & incidences, const Vector<Partner> & partners, bool segments_of_a)
    {
        for (size_t i = 0; i < incidences.size(); ++i)
        {
            checkInterruptAtStep(i);
            const Incidence & incidence = incidences[i];
            if (i > 0 && incidences[i - 1].segment == incidence.segment && incidences[i - 1].node == incidence.node)
                continue;

            const Point node = incidence.node;
            const UInt32 segment = incidence.segment;
            forEachPartnerAround(partners, segment,
                [&](const Point & point) { return compareXY(point, node); },
                [&](UInt32 other)
                {
                    if (segments_of_a)
                        pushBackWithInterrupt(workspace.vertex_records, VertexRecord{node, segment, other});
                    else
                        pushBackWithInterrupt(workspace.vertex_records, VertexRecord{node, other, segment});
                });
        }
    }

    /** The topology around the points where segments of the two geometries meet.
      *
      * A node must have all the edges of both geometries that leave it. An intersection of a segment of `a` with
      * a segment of `b` gives the edges of these two segments. The segments that pass through one point all
      * intersect each other there, so the intersections of `a` with `b` give all the edges of a node, with two
      * exceptions that are handled here:
      * - two segments that cross inside both do not tell where: the node is found if a vertex is there,
      *   see `findVertexOfCrossing`;
      * - two segments on one line with the node inside both, see `addPartnersOfNodes`.
      * (RelateNG gets the edges from the intersections of each geometry with itself, and finds the nodes
      * by the coordinates of the intersection points, which are rounded.)
      *
      * Three segments of different directions that cross in one point that is not a vertex are not recognized
      * as one node. It changes nothing for lines (an edge of a line tells the same in any node) and cannot happen
      * to the rings of valid polygons.
      */
    void evaluateNodes()
    {
        auto & records = workspace.vertex_records;
        auto & proper = workspace.proper_records;
        auto & through_a = workspace.through_a;
        auto & through_b = workspace.through_b;

        through_a.clear();
        through_b.clear();
        for (const VertexRecord & record : records)
        {
            checkInterrupt();
            addIncidences(record);
        }
        sortIncidences(through_a);
        sortIncidences(through_b);

        if (!proper.empty() && (!through_a.empty() || !through_b.empty()))
        {
            const size_t count_a = through_a.size();
            const size_t count_b = through_b.size();
            size_t remaining = 0;
            for (size_t i = 0; i < proper.size(); ++i)
            {
                const PairRecord pair = proper[i];
                checkInterrupt();
                Point node;
                if (findVertexOfCrossing(pair, count_a, count_b, node))
                {
                    pushBackWithInterrupt(records, VertexRecord{node, pair.segment_a, pair.segment_b});
                    pushBackWithInterrupt(through_a, Incidence{pair.segment_a, node});
                    pushBackWithInterrupt(through_b, Incidence{pair.segment_b, node});
                }
                else
                {
                    proper[remaining] = pair;
                    ++remaining;
                }
            }
            proper.resize(remaining);

            if (through_a.size() != count_a)
            {
                sortIncidences(through_a);
                sortIncidences(through_b);
            }
        }

        const bool has_overlaps = !workspace.overlap_records.empty();
        if (has_overlaps)
        {
            buildPartners();
            addPartnersOfNodes(through_a, workspace.partners_a, true);
            addPartnersOfNodes(through_b, workspace.partners_b, false);
        }

        mergeSort(records.data(), records.data() + records.size(), workspace.vertex_buffer,
            [](const VertexRecord & left, const VertexRecord & right)
            {
                if (const int by_node = compareXY(left.node, right.node))
                    return by_node < 0;
                if (left.segment_a != right.segment_a)
                    return left.segment_a < right.segment_a;
                return left.segment_b < right.segment_b;
            });

        NodeBuffers & node = workspace.node;
        for (size_t begin = 0; begin < records.size();)
        {
            const Point point = records[begin].node;
            size_t end = begin + 1;
            while (end < records.size() && records[end].node == point)
                ++end;
            checkInterrupt(end - begin);

            node.sections.clear();
            for (size_t i = begin; i < end; ++i)
            {
                if (i == begin || records[i].segment_a != records[i - 1].segment_a)
                    node.sections.push_back(a.sectionAt(records[i].segment_a, point, true));
                node.sections.push_back(b.sectionAt(records[i].segment_b, point, false));
            }

            evaluateNode(node, both_areal, predicate);
            if (predicate.isKnown())
                return;
            begin = end;
        }

        /// The crossings where no vertex is. Such a node has the four edges of the two segments, and they tell
        /// the same in every such node, unless a segment on the line of one of them passes through the node too.
        bool plain_crossing_done = false;
        for (const PairRecord & pair : proper)
        {
            checkInterrupt();
            node.sections.clear();
            if (has_overlaps)
            {
                const Point & a0 = points_a[pair.segment_a];
                const Point & a1 = points_a[pair.segment_a + 1];
                const Point & b0 = points_b[pair.segment_b];
                const Point & b1 = points_b[pair.segment_b + 1];

                /// A point of the line of one segment is before or after the crossing by the side of the other
                /// segment it is on.
                const int side_of_low_a = sideExact(b0, b1, lessXY(a0, a1) ? a0 : a1);
                forEachPartnerAround(workspace.partners_a, pair.segment_a,
                    [&](const Point & point)
                    {
                        const int side = sideExact(b0, b1, point);
                        return side == 0 ? 0 : (side == side_of_low_a ? -1 : 1);
                    },
                    [&](UInt32 other) { node.sections.push_back(b.sectionThrough(other, false)); });

                const int side_of_low_b = sideExact(a0, a1, lessXY(b0, b1) ? b0 : b1);
                forEachPartnerAround(workspace.partners_b, pair.segment_b,
                    [&](const Point & point)
                    {
                        const int side = sideExact(a0, a1, point);
                        return side == 0 ? 0 : (side == side_of_low_b ? -1 : 1);
                    },
                    [&](UInt32 other) { node.sections.push_back(a.sectionThrough(other, true)); });
            }

            if (node.sections.empty())
            {
                if (plain_crossing_done)
                    continue;
                plain_crossing_done = true;
            }

            node.sections.push_back(a.sectionThrough(pair.segment_a, true));
            node.sections.push_back(b.sectionThrough(pair.segment_b, false));
            evaluateNode(node, both_areal, predicate);
            if (predicate.isKnown())
                return;
        }
    }
};

}

bool evaluate(const RelationGeometry & a, const RelationGeometry & b, Predicate & predicate, RelationWorkspace::Impl & workspace)
{
    return Evaluation(a, b, predicate, workspace).run();
}

namespace
{

/** The relation of an area and a point-like geometry depends only on which locations (the interior, the boundary,
  * the exterior of the area) the points have: `Evaluation` finds nothing else about such a pair. So the answers
  * for every set of locations are calculated in advance, by the same `Predicate` from the same facts, and a predicate
  * of a point and an area costs the location of the point and a look into the table. It is what makes
  * `WHERE ST_Contains(<constant polygon>, point)` cheap: the location in a prepared area is read from its grid.
  *
  * The area must have points, and its exterior rings must have points (otherwise no point is located in it,
  * and `Evaluation` decides by the empty bounding box).
  */
class AreaAndPoints
{
public:
    /// The named predicates and the matrix: all kinds but the pattern, which is the last one.
    static constexpr size_t kind_count = static_cast<size_t>(PredicateKind::Pattern);

    static const AreaAndPoints & instance()
    {
        static const AreaAndPoints table;
        return table;
    }

    static bool isArea(const RelationGeometry & geometry) { return geometry.dim == 2 && !geometry.is_empty && !geometry.extent.empty; }

    /// The locations that the points have in the area: a mask of the bits `1 << location`, 0 if there are no points.
    /// It is inlined into the functions of `PreparedRelation`: they are called for every row of a query.
    ALWAYS_INLINE static UInt32 locate(const RelationGeometry & area, const GeometryView & points)
    {
        UInt32 locations = 0;
        for (const Part & part : points.parts)
        {
            for (size_t i = 0; i < part.size; ++i)
            {
                checkInterrupt();
                locations |= 1u << area.locate(part.data[i]);
                /// More points tell nothing new.
                if (locations == 7)
                    return locations;
            }
        }
        return locations;
    }

    /// `area_is_first`: the area is the first geometry of the relation, the points are the second one.
    [[nodiscard]] bool value(PredicateKind kind, bool area_is_first, UInt32 locations) const
    {
        return values[static_cast<size_t>(kind)][area_is_first ? 1 : 0][locations];
    }

    [[nodiscard]] const IntersectionMatrix & matrix(bool area_is_first, UInt32 locations) const
    {
        return matrices[area_is_first ? 1 : 0][locations];
    }

    [[nodiscard]] bool matches(const Int8 * pattern, bool area_is_first, UInt32 locations) const
    {
        const IntersectionMatrix & found = matrix(area_is_first, locations);
        for (size_t i = 0; i < 9; ++i)
            if (!entryMatches(found.entries[i], pattern[i]))
                return false;
        return true;
    }

private:
    bool values[kind_count][2][8] = {};
    IntersectionMatrix matrices[2][8];

    AreaAndPoints()
    {
        for (size_t kind = 0; kind < kind_count; ++kind)
        {
            for (size_t area_is_first = 0; area_is_first < 2; ++area_is_first)
            {
                for (UInt32 locations = 0; locations < 8; ++locations)
                {
                    Predicate predicate(static_cast<PredicateKind>(kind));
                    values[kind][area_is_first][locations] = evaluatePredicate(predicate, area_is_first != 0, locations);
                    if (static_cast<PredicateKind>(kind) == PredicateKind::Matrix)
                        matrices[area_is_first][locations] = predicate.getMatrix();
                }
            }
        }
    }

    /// What `Evaluation` does for an area and points with these locations: the dimensions, then the facts
    /// of `initExteriorDimensions` and of `computePoints`.
    static bool evaluatePredicate(Predicate & predicate, bool area_is_first, UInt32 locations)
    {
        const int dim_points = locations == 0 ? -1 : 0;
        predicate.initDimensions(area_is_first ? 2 : dim_points, area_is_first ? dim_points : 2);
        if (predicate.isKnown())
            return predicate.getValue();

        auto update = [&](int location_in_area, int location_in_points, int dimension)
        {
            if (area_is_first)
                predicate.update(location_in_area, location_in_points, dimension);
            else
                predicate.update(location_in_points, location_in_area, dimension);
        };

        /// The interior and the boundary of an area extend beyond any points.
        update(location_interior, location_exterior, 2);
        update(location_boundary, location_exterior, 1);
        for (int location : {location_interior, location_boundary, location_exterior})
            if (locations & (1u << location))
                update(location, location_interior, 0);

        if (!predicate.isKnown())
            predicate.finish();
        return predicate.getValue();
    }
};

/// A pair of an area and a point-like geometry that are not prepared, in any order: finds the locations of the points
/// and returns true. The area is described in the workspace, as it is for the general evaluation.
bool locatePointsInArea(
    const GeometryView & a,
    const GeometryView & b,
    BoundaryNodeRule rule,
    RelationWorkspace::Impl & scratch,
    bool & area_is_first,
    UInt32 & locations)
{
    if (a.dimension == Dimension::Areal && b.dimension == Dimension::Pointlike)
    {
        scratch.geometry_a.init(a, rule, false);
        if (!AreaAndPoints::isArea(scratch.geometry_a))
            return false;
        area_is_first = true;
        locations = AreaAndPoints::locate(scratch.geometry_a, b);
        return true;
    }
    if (a.dimension == Dimension::Pointlike && b.dimension == Dimension::Areal)
    {
        scratch.geometry_b.init(b, rule, false);
        if (!AreaAndPoints::isArea(scratch.geometry_b))
            return false;
        area_is_first = false;
        locations = AreaAndPoints::locate(scratch.geometry_b, a);
        return true;
    }
    return false;
}

}

}

RelationWorkspace::RelationWorkspace()
    : impl(std::make_unique<Impl>())
{
}

RelationWorkspace::~RelationWorkspace() = default;


struct PreparedRelation::Impl
{
    /// The copy of the geometry as it was given: `geometry` reads these points, and `isSameGeometry` compares with them.
    Vector<Point> points;
    Vector<Part> parts;
    Dimension dimension = Dimension::Pointlike;
    GeometryType type = GeometryType::Point;

    Relation::Detail::RelationGeometry geometry;
    BoundaryNodeRule rule = BoundaryNodeRule::Mod2;

    /// The copy as a view.
    GeometryView view;

    /// The geometry is an area that points can be located in, see `AreaAndPoints`.
    bool is_area_for_points = false;

    /// The relation of an area and a point-like geometry is found from the locations of the points (`AreaAndPoints`).
    /// If this geometry and `other` are such a pair, finds the locations and returns true. A prepared area locates
    /// the points in its grid; if the prepared geometry is the points, the area of the row is read once.
    [[nodiscard]] ALWAYS_INLINE bool locatePoints(
        const GeometryView & other, RelationWorkspace & workspace, bool & prepared_is_area, UInt32 & locations) const
    {
        using Relation::Detail::AreaAndPoints;
        if (other.dimension == Dimension::Pointlike)
        {
            if (!is_area_for_points)
                return false;
            prepared_is_area = true;
            locations = AreaAndPoints::locate(geometry, other);
            return true;
        }
        if (other.dimension == Dimension::Areal && dimension == Dimension::Pointlike)
        {
            Relation::Detail::RelationGeometry & area = workspace.get().geometry_b;
            area.init(other, rule, false);
            if (!AreaAndPoints::isArea(area))
                return false;
            prepared_is_area = false;
            locations = AreaAndPoints::locate(area, view);
            return true;
        }
        return false;
    }

    /// The general evaluation of a named predicate; `reversed`: the prepared geometry is the second one.
    /// It is not inlined, so that `test` has nothing but the locations and the table to do for a point and an area.
    [[nodiscard]] NO_INLINE bool evaluatePredicate(
        RelationPredicate predicate, const GeometryView & other, RelationWorkspace & workspace, bool reversed) const
    {
        auto & scratch = workspace.get();
        Relation::Detail::Predicate state(Relation::Detail::predicateKind(predicate));
        if (reversed)
        {
            scratch.geometry_a.init(other, rule, false);
            return Relation::Detail::evaluate(scratch.geometry_a, geometry, state, scratch);
        }
        scratch.geometry_b.init(other, rule, false);
        return Relation::Detail::evaluate(geometry, scratch.geometry_b, state, scratch);
    }
};

PreparedRelation::PreparedRelation(const GeometryView & geometry, BoundaryNodeRule rule)
    : impl(std::make_unique<Impl>())
{
    impl->rule = rule;
    impl->dimension = geometry.dimension;
    impl->type = geometry.type;

    /// The memory for all points is reserved first, so the pointers to the points of the parts stay valid.
    impl->points.reserve(pointCount(geometry));
    impl->parts.reserve(geometry.parts.size());
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        const Point * data = impl->points.data() + impl->points.size();
        appendWithInterrupt(impl->points, part.data, part.data + part.size);
        impl->parts.push_back(Part{data, part.size, part.starts_polygon});
    }

    impl->view = GeometryView{impl->dimension, std::span<const Part>(impl->parts.data(), impl->parts.size()), impl->type};
    impl->geometry.init(impl->view, rule, true);
    impl->is_area_for_points = Relation::Detail::AreaAndPoints::isArea(impl->geometry);
}

PreparedRelation::~PreparedRelation() = default;

bool PreparedRelation::isSameGeometry(const GeometryView & geometry) const
{
    if (geometry.type != impl->type || geometry.dimension != impl->dimension || geometry.parts.size() != impl->parts.size())
        return false;

    for (size_t i = 0; i < geometry.parts.size(); ++i)
    {
        const Part & part = geometry.parts[i];
        const Part & own = impl->parts[i];
        if (part.size != own.size || part.starts_polygon != own.starts_polygon)
            return false;
        /// The bytes are compared: it is the fastest way, and it is enough that equal bytes are the same geometry
        /// (`0.0` and `-0.0` are not told to be the same, which only means that the geometry is prepared again).
        static_assert(sizeof(Point) == 2 * sizeof(Float64));
        if (part.size != 0 && std::memcmp(part.data, own.data, part.size * sizeof(Point)) != 0)
            return false;
        checkInterrupt();
        checkInterruptAfterPass(part.size);
    }
    return true;
}

bool PreparedRelation::test(RelationPredicate predicate, const GeometryView & other, RelationWorkspace & workspace) const
{
    bool prepared_is_area = false;
    UInt32 locations = 0;
    if (impl->locatePoints(other, workspace, prepared_is_area, locations))
        return Relation::Detail::AreaAndPoints::instance().value(
            Relation::Detail::predicateKind(predicate), prepared_is_area, locations);
    return impl->evaluatePredicate(predicate, other, workspace, false);
}

bool PreparedRelation::test(RelationPredicate predicate, const GeometryView & other) const
{
    RelationWorkspace workspace;
    return test(predicate, other, workspace);
}

bool PreparedRelation::testReversed(RelationPredicate predicate, const GeometryView & other, RelationWorkspace & workspace) const
{
    bool prepared_is_area = false;
    UInt32 locations = 0;
    if (impl->locatePoints(other, workspace, prepared_is_area, locations))
        return Relation::Detail::AreaAndPoints::instance().value(
            Relation::Detail::predicateKind(predicate), !prepared_is_area, locations);
    return impl->evaluatePredicate(predicate, other, workspace, true);
}

bool PreparedRelation::testReversed(RelationPredicate predicate, const GeometryView & other) const
{
    RelationWorkspace workspace;
    return testReversed(predicate, other, workspace);
}

IntersectionMatrix PreparedRelation::relate(const GeometryView & other, RelationWorkspace & workspace) const
{
    bool prepared_is_area = false;
    UInt32 locations = 0;
    if (impl->locatePoints(other, workspace, prepared_is_area, locations))
        return Relation::Detail::AreaAndPoints::instance().matrix(prepared_is_area, locations);

    auto & scratch = workspace.get();
    scratch.geometry_b.init(other, impl->rule, false);
    Relation::Detail::Predicate state(Relation::Detail::PredicateKind::Matrix);
    Relation::Detail::evaluate(impl->geometry, scratch.geometry_b, state, scratch);
    return state.getMatrix();
}

IntersectionMatrix PreparedRelation::relate(const GeometryView & other) const
{
    RelationWorkspace workspace;
    return relate(other, workspace);
}

IntersectionMatrix PreparedRelation::relateReversed(const GeometryView & other, RelationWorkspace & workspace) const
{
    bool prepared_is_area = false;
    UInt32 locations = 0;
    if (impl->locatePoints(other, workspace, prepared_is_area, locations))
        return Relation::Detail::AreaAndPoints::instance().matrix(!prepared_is_area, locations);

    auto & scratch = workspace.get();
    scratch.geometry_a.init(other, impl->rule, false);
    Relation::Detail::Predicate state(Relation::Detail::PredicateKind::Matrix);
    Relation::Detail::evaluate(scratch.geometry_a, impl->geometry, state, scratch);
    return state.getMatrix();
}

IntersectionMatrix PreparedRelation::relateReversed(const GeometryView & other) const
{
    RelationWorkspace workspace;
    return relateReversed(other, workspace);
}

bool PreparedRelation::relatePattern(const GeometryView & other, std::string_view pattern, RelationWorkspace & workspace) const
{
    Int8 entries[9];
    Relation::Detail::parsePattern(pattern, entries);

    bool prepared_is_area = false;
    UInt32 locations = 0;
    if (impl->locatePoints(other, workspace, prepared_is_area, locations))
        return Relation::Detail::AreaAndPoints::instance().matches(entries, prepared_is_area, locations);

    auto & scratch = workspace.get();
    scratch.geometry_b.init(other, impl->rule, false);
    Relation::Detail::Predicate state(Relation::Detail::PredicateKind::Pattern);
    state.setPattern(entries);
    return Relation::Detail::evaluate(impl->geometry, scratch.geometry_b, state, scratch);
}

bool PreparedRelation::relatePattern(const GeometryView & other, std::string_view pattern) const
{
    RelationWorkspace workspace;
    return relatePattern(other, pattern, workspace);
}

bool PreparedRelation::relatePatternReversed(const GeometryView & other, std::string_view pattern, RelationWorkspace & workspace) const
{
    Int8 entries[9];
    Relation::Detail::parsePattern(pattern, entries);

    bool prepared_is_area = false;
    UInt32 locations = 0;
    if (impl->locatePoints(other, workspace, prepared_is_area, locations))
        return Relation::Detail::AreaAndPoints::instance().matches(entries, !prepared_is_area, locations);

    auto & scratch = workspace.get();
    scratch.geometry_a.init(other, impl->rule, false);
    Relation::Detail::Predicate state(Relation::Detail::PredicateKind::Pattern);
    state.setPattern(entries);
    return Relation::Detail::evaluate(scratch.geometry_a, impl->geometry, state, scratch);
}

bool PreparedRelation::relatePatternReversed(const GeometryView & other, std::string_view pattern) const
{
    RelationWorkspace workspace;
    return relatePatternReversed(other, pattern, workspace);
}

size_t PreparedRelation::allocatedBytes() const
{
    return sizeof(Impl) + impl->points.capacity() * sizeof(Point) + impl->parts.capacity() * sizeof(Part)
        + impl->geometry.allocatedBytes();
}


namespace Relation
{

IntersectionMatrix relate(const GeometryView & a, const GeometryView & b, BoundaryNodeRule rule, RelationWorkspace & workspace)
{
    auto & scratch = workspace.get();
    bool area_is_first = false;
    UInt32 locations = 0;
    if (Detail::locatePointsInArea(a, b, rule, scratch, area_is_first, locations))
        return Detail::AreaAndPoints::instance().matrix(area_is_first, locations);

    scratch.geometry_a.init(a, rule, false);
    scratch.geometry_b.init(b, rule, false);
    Detail::Predicate state(Detail::PredicateKind::Matrix);
    Detail::evaluate(scratch.geometry_a, scratch.geometry_b, state, scratch);
    return state.getMatrix();
}

IntersectionMatrix relate(const GeometryView & a, const GeometryView & b, BoundaryNodeRule rule)
{
    RelationWorkspace workspace;
    return relate(a, b, rule, workspace);
}

void relateMatrix(const GeometryView & a, const GeometryView & b, String & result)
{
    relate(a, b).toString(result);
}

void relateMatrix(const GeometryView & a, const GeometryView & b, Int64 boundary_node_rule, String & result)
{
    relate(a, b, boundaryNodeRuleFromNumber(boundary_node_rule)).toString(result);
}

bool relatePattern(const GeometryView & a, const GeometryView & b, std::string_view pattern, RelationWorkspace & workspace)
{
    Int8 entries[9];
    Detail::parsePattern(pattern, entries);

    auto & scratch = workspace.get();
    bool area_is_first = false;
    UInt32 locations = 0;
    if (Detail::locatePointsInArea(a, b, BoundaryNodeRule::Mod2, scratch, area_is_first, locations))
        return Detail::AreaAndPoints::instance().matches(entries, area_is_first, locations);

    scratch.geometry_a.init(a, BoundaryNodeRule::Mod2, false);
    scratch.geometry_b.init(b, BoundaryNodeRule::Mod2, false);
    Detail::Predicate state(Detail::PredicateKind::Pattern);
    state.setPattern(entries);
    return Detail::evaluate(scratch.geometry_a, scratch.geometry_b, state, scratch);
}

bool relatePattern(const GeometryView & a, const GeometryView & b, std::string_view pattern)
{
    RelationWorkspace workspace;
    return relatePattern(a, b, pattern, workspace);
}

bool relateMatch(std::string_view matrix, std::string_view pattern)
{
    return IntersectionMatrix::fromString(matrix).matches(pattern);
}

bool test(RelationPredicate predicate, const GeometryView & a, const GeometryView & b, RelationWorkspace & workspace)
{
    auto & scratch = workspace.get();
    bool area_is_first = false;
    UInt32 locations = 0;
    if (Detail::locatePointsInArea(a, b, BoundaryNodeRule::Mod2, scratch, area_is_first, locations))
        return Detail::AreaAndPoints::instance().value(Detail::predicateKind(predicate), area_is_first, locations);

    scratch.geometry_a.init(a, BoundaryNodeRule::Mod2, false);
    scratch.geometry_b.init(b, BoundaryNodeRule::Mod2, false);
    Detail::Predicate state(Detail::predicateKind(predicate));
    return Detail::evaluate(scratch.geometry_a, scratch.geometry_b, state, scratch);
}

bool test(RelationPredicate predicate, const GeometryView & a, const GeometryView & b)
{
    RelationWorkspace workspace;
    return test(predicate, a, b, workspace);
}

bool intersects(const GeometryView & a, const GeometryView & b)
{
    return test(RelationPredicate::Intersects, a, b);
}

bool disjoint(const GeometryView & a, const GeometryView & b)
{
    return test(RelationPredicate::Disjoint, a, b);
}

bool contains(const GeometryView & a, const GeometryView & b)
{
    return test(RelationPredicate::Contains, a, b);
}

bool within(const GeometryView & a, const GeometryView & b)
{
    return test(RelationPredicate::Within, a, b);
}

bool covers(const GeometryView & a, const GeometryView & b)
{
    return test(RelationPredicate::Covers, a, b);
}

bool coveredBy(const GeometryView & a, const GeometryView & b)
{
    return test(RelationPredicate::CoveredBy, a, b);
}

bool touches(const GeometryView & a, const GeometryView & b)
{
    return test(RelationPredicate::Touches, a, b);
}

bool crosses(const GeometryView & a, const GeometryView & b)
{
    return test(RelationPredicate::Crosses, a, b);
}

bool overlaps(const GeometryView & a, const GeometryView & b)
{
    return test(RelationPredicate::Overlaps, a, b);
}

bool equalsTopologically(const GeometryView & a, const GeometryView & b)
{
    return test(RelationPredicate::Equals, a, b);
}

bool containsProperly(const GeometryView & a, const GeometryView & b)
{
    return test(RelationPredicate::ContainsProperly, a, b);
}

}

}
