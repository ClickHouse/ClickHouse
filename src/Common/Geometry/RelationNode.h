#pragma once

#include <Common/Geometry/RelationGeometry.h>
#include <Common/Geometry/RelationPredicate.h>

/** The topology around a node of a topological relation (`Relation.h`): a point where lines or boundaries of the two
  * geometries meet.
  *
  * The edges of both geometries that leave the node are sorted by angle. Every edge gets, for each geometry,
  * the location of the edge itself and of the areas to its left and to its right: an edge of a line is in the interior
  * of the line with the exterior on both sides; an edge of a ring is on the boundary with the interior of the polygon
  * on one side; the edges between the two edges of a corner of a ring are in the interior of the polygon;
  * what is still not known is taken from the previous edge around the node. Then every edge tells the dimension
  * of the common part of a location of `a` and a location of `b`.
  *
  * This is `RelateNode`, `RelateEdge`, `NodeSections` and `PolygonNodeConverter` of RelateNG (JTS), on flat arrays,
  * with the angles compared exactly. The edges are added in the same order and by the same rules, so that
  * the answer for geometries that are not valid is the same wherever the nodes are the same.
  */

namespace DB::Geo::Relation::Detail
{

/// An edge that leaves the node. The index 0 is for the geometry `a`, 1 for `b`; -1 is "not known".
struct NodeEdge
{
    Direction direction;
    /// 1 if the geometry has a line along the edge, 2 if a ring.
    Int8 dim[2] = {-1, -1};
    Int8 left[2] = {-1, -1};
    Int8 right[2] = {-1, -1};
    Int8 on[2] = {-1, -1};
    /// Some section that was added so far has this edge.
    bool exists = false;
};

struct NodeBuffers
{
    /// The sections of both geometries at the node: the input of `evaluateNode`.
    Vector<NodeSection> sections;
    Vector<NodeSection> sections_buffer;

    struct Slot
    {
        Direction direction;
        UInt32 section = 0;
        UInt8 out = 0;
    };

    Vector<Slot> slots;
    Vector<Slot> slots_buffer;
    Vector<NodeEdge> edges;
    /// The edges of the section `i`: `edge_of[2 * i]` towards its previous vertex and `edge_of[2 * i + 1]` towards
    /// the next one; -1 if the section has no such edge.
    Vector<Int32> edge_of;
    Vector<UInt32> polygon_sections;
    Vector<UInt32> polygon_sections_buffer;
    Vector<Int32> corners;
};

/// Reports to the predicate what the neighbourhood of the node tells. `both_areal`: both geometries are areal.
void evaluateNode(NodeBuffers & node, bool both_areal, Predicate & predicate);

/// The boundaries of two areas cross in the node: the edges `b_in`, `b_out` of the second one are on different sides
/// of the corner `a_in`, `a_out` of the first one (none of them along an edge of the corner).
bool isCrossingCorner(const NodeSection & a, const NodeSection & b);

}
