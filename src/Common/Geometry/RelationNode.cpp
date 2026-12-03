#include <Common/Geometry/RelationNode.h>

#include <algorithm>

namespace DB::Geo::Relation::Detail
{

namespace
{

/// The order in which the sections are added to the node: the ones of `a` first; then by the polygon and the ring;
/// then by the coordinates of the previous and of the next vertices (a missing vertex is the least).
int compareSections(const NodeSection & left, const NodeSection & right)
{
    if (left.is_a != right.is_a)
        return left.is_a ? -1 : 1;
    if (left.is_area != right.is_area)
        return left.is_area ? 1 : -1;
    if (left.element != right.element)
        return left.element < right.element ? -1 : 1;
    if (left.ring != right.ring)
        return left.ring < right.ring ? -1 : 1;

    if (left.has_in != right.has_in)
        return left.has_in ? 1 : -1;
    if (left.has_in)
        if (const int by_in = compareXY(left.in.to, right.in.to))
            return by_in;

    if (left.has_out != right.has_out)
        return left.has_out ? 1 : -1;
    if (left.has_out)
        if (const int by_out = compareXY(left.out.to, right.out.to))
            return by_out;

    return 0;
}

/// 1 if the direction `p` is inside the angle from `low` to `high` (counted counterclockwise, not through the
/// positive `x` axis), -1 if it is outside, 0 if it goes along one of them.
int compareBetween(const Direction & p, const Direction & low, const Direction & high)
{
    const int with_low = compareAngle(p, low);
    if (with_low == 0)
        return 0;
    const int with_high = compareAngle(p, high);
    if (with_high == 0)
        return 0;
    return (with_low > 0 && with_high < 0) ? 1 : -1;
}

class Node
{
public:
    Node(NodeBuffers & buffers_, bool both_areal_, Predicate & predicate_)
        : buffers(buffers_), sections(buffers_.sections), edges(buffers_.edges), both_areal(both_areal_), predicate(predicate_)
    {
    }

    void evaluate()
    {
        sortSections();
        makeEdges();
        addSections();
        if (!propagate(0) || !propagate(1))
            return;
        report();
    }

private:
    NodeBuffers & buffers;
    Vector<NodeSection> & sections;
    Vector<NodeEdge> & edges;
    bool both_areal;
    Predicate & predicate;

    void sortSections()
    {
        mergeSort(sections.data(), sections.data() + sections.size(), buffers.sections_buffer,
            [](const NodeSection & left, const NodeSection & right) { return compareSections(left, right) < 0; });
        /// The distinct sections are moved to the beginning.
        size_t count = 0;
        for (const NodeSection & section : sections)
        {
            if (count == 0 || compareSections(sections[count - 1], section) != 0)
            {
                const NodeSection kept = section;
                sections[count] = kept;
                ++count;
            }
        }
        sections.resize(count);
    }

    /// The distinct directions of the edges of all sections, in the order of the angle, and which of them
    /// every section has.
    void makeEdges()
    {
        auto & slots = buffers.slots;
        slots.clear();
        for (size_t i = 0; i < sections.size(); ++i)
        {
            const NodeSection & section = sections[i];
            if (section.has_in && !(section.in.to == section.in.from))
                slots.push_back(NodeBuffers::Slot{section.in, static_cast<UInt32>(i), 0});
            if (section.has_out && !(section.out.to == section.out.from))
                slots.push_back(NodeBuffers::Slot{section.out, static_cast<UInt32>(i), 1});
        }

        mergeSort(slots.data(), slots.data() + slots.size(), buffers.slots_buffer,
            [](const NodeBuffers::Slot & left, const NodeBuffers::Slot & right)
            {
                return compareAngle(left.direction, right.direction) < 0;
            });

        edges.clear();
        buffers.edge_of.assign(2 * sections.size(), -1);
        for (size_t i = 0; i < slots.size(); ++i)
        {
            if (i == 0 || compareAngle(slots[i - 1].direction, slots[i].direction) != 0)
            {
                edges.emplace_back();
                edges.back().direction = slots[i].direction;
            }
            buffers.edge_of[2 * slots[i].section + slots[i].out] = static_cast<Int32>(edges.size() - 1);
        }
    }

    [[nodiscard]] size_t nextExisting(size_t index) const
    {
        const size_t count = edges.size();
        for (size_t step = 0; step < count; ++step)
        {
            index = index + 1 == count ? 0 : index + 1;
            if (edges[index].exists)
                break;
        }
        return index;
    }

    [[nodiscard]] size_t previousExisting(size_t index) const
    {
        const size_t count = edges.size();
        for (size_t step = 0; step < count; ++step)
        {
            index = index == 0 ? count - 1 : index - 1;
            if (edges[index].exists)
                break;
        }
        return index;
    }

    void setAreaInterior(size_t index, size_t geometry)
    {
        NodeEdge & edge = edges[index];
        edge.left[geometry] = location_interior;
        edge.right[geometry] = location_interior;
        edge.on[geometry] = location_interior;
    }

    void addLineEdge(Int32 index, size_t geometry)
    {
        if (index < 0)
            return;
        NodeEdge & edge = edges[static_cast<size_t>(index)];
        if (!edge.exists || edge.dim[geometry] < 0)
        {
            edge.exists = true;
            edge.dim[geometry] = 1;
            edge.on[geometry] = location_interior;
            edge.left[geometry] = location_exterior;
            edge.right[geometry] = location_exterior;
            return;
        }
        /// The interior of an area that was found on a side stays.
        if (edge.left[geometry] != location_interior)
            edge.left[geometry] = location_exterior;
        if (edge.right[geometry] != location_interior)
            edge.right[geometry] = location_exterior;
    }

    /// An edge of a ring. The rings are oriented so that the interior is on the right of the direction of the ring:
    /// for the edge towards the next vertex (`forward`) it is on the right, for the edge towards the previous one
    /// it is on the left.
    void addAreaEdge(Int32 index, size_t geometry, bool forward)
    {
        if (index < 0)
            return;
        NodeEdge & edge = edges[static_cast<size_t>(index)];
        const Int8 left = forward ? location_exterior : location_interior;
        const Int8 right = forward ? location_interior : location_exterior;
        if (!edge.exists || edge.dim[geometry] < 0)
        {
            edge.exists = true;
            edge.dim[geometry] = 2;
            edge.on[geometry] = location_boundary;
            edge.left[geometry] = left;
            edge.right[geometry] = right;
            return;
        }
        if (edge.dim[geometry] == 1)
        {
            edge.dim[geometry] = 2;
            edge.on[geometry] = location_boundary;
        }
        if (edge.left[geometry] != location_interior)
            edge.left[geometry] = left;
        if (edge.right[geometry] != location_interior)
            edge.right[geometry] = right;
    }

    /// A corner of a ring: the edge `in` towards the previous vertex and the edge `out` towards the next one.
    /// The edges between them (counterclockwise from `in` to `out`) are inside the polygon.
    void addCorner(Int32 in, Int32 out, size_t geometry)
    {
        addAreaEdge(in, geometry, false);
        addAreaEdge(out, geometry, true);
        if (in < 0 || out < 0)
            return;

        const size_t index_in = static_cast<size_t>(in);
        const size_t index_out = static_cast<size_t>(out);

        for (size_t index = nextExisting(index_in); index != index_out; index = nextExisting(index))
        {
            setAreaInterior(index, geometry);
            /// It cannot happen, because the edge `out` exists: the walk around the node meets it first.
            if (index == index_in)
                break;
        }

        /// The corner is inside a corner that was added before.
        if (edges[previousExisting(index_in)].left[geometry] == location_interior)
            setAreaInterior(index_in, geometry);
        if (edges[nextExisting(index_out)].right[geometry] == location_interior)
            setAreaInterior(index_out, geometry);
    }

    void addSections()
    {
        const size_t count = sections.size();
        size_t i = 0;
        while (i < count)
        {
            const NodeSection & section = sections[i];
            const size_t geometry = section.is_a ? 0 : 1;
            auto same_polygon = [&](size_t other)
            {
                return sections[other].is_a == section.is_a && sections[other].element == section.element;
            };

            if (section.is_area && i + 1 < count && same_polygon(i + 1))
            {
                size_t end = i + 1;
                while (end < count && same_polygon(end))
                    ++end;
                addPolygonSections(i, end, geometry);
                i = end;
                continue;
            }

            if (section.is_area)
                addCorner(buffers.edge_of[2 * i], buffers.edge_of[2 * i + 1], geometry);
            else
            {
                addLineEdge(buffers.edge_of[2 * i], geometry);
                addLineEdge(buffers.edge_of[2 * i + 1], geometry);
            }
            ++i;
        }
    }

    /// Several corners of the rings of one polygon in the node: an exterior ring and holes that touch it there,
    /// or holes that touch each other. They are replaced by the corners between them that enclose the inside
    /// of the polygon: from the incoming edge of one ring to the outgoing edge of the next ring around the node
    /// (`PolygonNodeConverter` of JTS).
    void addPolygonSections(size_t begin, size_t end, size_t geometry)
    {
        auto & order = buffers.polygon_sections;
        order.clear();
        for (size_t i = begin; i < end; ++i)
            order.push_back(static_cast<UInt32>(i));

        /// By the angle of the incoming edge; the sort is stable.
        const auto & edge_of = buffers.edge_of;
        mergeSort(order.data(), order.data() + order.size(), buffers.polygon_sections_buffer,
            [&](UInt32 left, UInt32 right) { return edge_of[2 * left] < edge_of[2 * right]; });

        const size_t count = order.size();
        auto in_edge = [&](size_t i) { return edge_of[2 * order[i]]; };
        auto out_edge = [&](size_t i) { return edge_of[2 * order[i] + 1]; };
        auto is_shell = [&](size_t i) { return sections[order[i]].ring == 0; };
        auto next = [&](size_t i) { return i + 1 == count ? 0 : i + 1; };

        auto & corners = buffers.corners;
        corners.clear();

        size_t shell = count;
        for (size_t i = 0; i < count; ++i)
        {
            if (is_shell(i))
            {
                shell = i;
                break;
            }
        }

        if (shell == count)
        {
            /// Only holes.
            for (size_t i = 0; i < count; ++i)
            {
                corners.push_back(in_edge(i));
                corners.push_back(out_edge(next(i)));
            }
        }
        else
        {
            /// From every exterior ring through the holes after it to the next exterior ring.
            size_t current_shell = shell;
            for (size_t guard = 0; guard <= count; ++guard)
            {
                Int32 in = in_edge(current_shell);
                size_t i = next(current_shell);
                while (!is_shell(i))
                {
                    corners.push_back(in);
                    corners.push_back(out_edge(i));
                    in = in_edge(i);
                    i = next(i);
                }
                corners.push_back(in);
                corners.push_back(out_edge(current_shell));
                current_shell = i;
                if (current_shell == shell)
                    break;
            }
        }

        for (size_t i = 0; i + 1 < corners.size(); i += 2)
            addCorner(corners[i], corners[i + 1], geometry);
    }

    /// Gives the locations that are not known yet: the location of what is on the left of the previous edge.
    /// Returns false if the geometry has no edge in the node.
    bool propagate(size_t geometry)
    {
        const size_t count = edges.size();
        size_t start = count;
        for (size_t i = 0; i < count; ++i)
        {
            if (edges[i].exists && edges[i].dim[geometry] >= 0)
            {
                start = i;
                break;
            }
        }
        if (start == count)
            return false;

        Int8 current = edges[start].left[geometry];
        for (size_t index = nextExisting(start); index != start; index = nextExisting(index))
        {
            NodeEdge & edge = edges[index];
            if (edge.left[geometry] < 0)
                edge.left[geometry] = current;
            if (edge.right[geometry] < 0)
                edge.right[geometry] = current;
            if (edge.on[geometry] < 0)
                edge.on[geometry] = current;
            current = edge.left[geometry];
        }
        return true;
    }

    void report()
    {
        for (const NodeEdge & edge : edges)
        {
            if (!edge.exists)
                continue;
            if (both_areal)
            {
                if (edge.left[0] >= 0 && edge.left[1] >= 0)
                    predicate.update(edge.left[0], edge.left[1], 2);
                if (edge.right[0] >= 0 && edge.right[1] >= 0)
                    predicate.update(edge.right[0], edge.right[1], 2);
            }
            if (edge.on[0] >= 0 && edge.on[1] >= 0)
                predicate.update(edge.on[0], edge.on[1], 1);
        }
    }
};

}

void evaluateNode(NodeBuffers & node, bool both_areal, Predicate & predicate)
{
    Node(node, both_areal, predicate).evaluate();
}

bool isCrossingCorner(const NodeSection & a, const NodeSection & b)
{
    if (!a.has_in || !a.has_out || !b.has_in || !b.has_out)
        return false;

    const Direction * low = &a.in;
    const Direction * high = &a.out;
    if (compareAngle(*low, *high) > 0)
        std::swap(low, high);

    const int between_in = compareBetween(b.in, *low, *high);
    if (between_in == 0)
        return false;
    const int between_out = compareBetween(b.out, *low, *high);
    if (between_out == 0)
        return false;
    return between_in != between_out;
}

}
