#pragma once

#include <Common/Geometry/Relation.h>
#include <Common/Geometry/RelationGeometry.h>
#include <Common/Geometry/RelationNode.h>

/** The memory of an evaluation of a topological relation (`Relation.h`): what `RelationWorkspace` holds.
  * It is kept between the evaluations so that they do not allocate.
  */

namespace DB::Geo
{

struct RelationWorkspace::Impl
{
    /// The geometries of an evaluation that are not prepared.
    Relation::Detail::RelationGeometry geometry_a;
    Relation::Detail::RelationGeometry geometry_b;

    /// The indexes of the segments that reach into the common part of the bounding boxes of the geometries.
    Relation::Detail::SegmentTree clip_a;
    Relation::Detail::SegmentTree clip_b;

    /// A common point of a segment of `a` and a segment of `b` that is an end of at least one of them.
    struct VertexRecord
    {
        Point node;
        UInt32 segment_a = 0;
        UInt32 segment_b = 0;
    };

    /// A segment of `a` and a segment of `b` that cross in a point inside both of them, or that are on one line and
    /// have a common part.
    struct PairRecord
    {
        UInt32 segment_a = 0;
        UInt32 segment_b = 0;
    };

    /// A node that is strictly inside a segment.
    struct Incidence
    {
        UInt32 segment = 0;
        Point node;
    };

    /// A segment `other` of the other geometry that is on one line with `segment` and overlaps it.
    struct Partner
    {
        UInt32 segment = 0;
        UInt32 other = 0;
        /// The ends of `other`, the lesser one first (by `x`, then by `y`: it is the order along the line).
        Point low;
        Point high;
        /// The greatest `high` among the partners of `segment` up to this one, in the order of `low`.
        Point prefix_high;
    };

    Vector<VertexRecord> vertex_records;
    Vector<VertexRecord> vertex_buffer;
    Vector<PairRecord> proper_records;
    Vector<PairRecord> overlap_records;
    Vector<Incidence> through_a;
    Vector<Incidence> through_b;
    Vector<Incidence> incidence_buffer;
    Vector<Partner> partners_a;
    Vector<Partner> partners_b;
    Vector<Partner> partner_buffer;

    Relation::Detail::NodeBuffers node;
};

namespace Relation::Detail
{

/// The general evaluation of a predicate for two geometries: returns its value; the matrix, as far as the predicate
/// needed it, is left in the predicate. The functions of `Relation` and `PreparedRelation` call it, unless they
/// have a shorter way to the same answer (a point-like geometry and an area), which the tests compare with it.
bool evaluate(const RelationGeometry & a, const RelationGeometry & b, Predicate & predicate, RelationWorkspace::Impl & workspace);

}

}
