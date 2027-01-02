#pragma once

#include <Common/Geometry/Geometry.h>

/** A collection of geometries of different types (`GEOMETRYCOLLECTION`), for the functions that take or return one.
  *
  * The members are geometries of any type but a collection: a collection inside a collection does not exist here,
  * the members of an inner collection take its place in the outer one, in their order (the readers do it, as the readers
  * of the `GeometryCollection` data type do). A `Ring` as a member is the polygon of this one ring.
  *
  * A function that works with collections takes `CollectionView` in place of `GeometryView`: a geometry
  * that is not a collection is one member there, so the function has one code for both. A function whose result
  * can be a collection writes it to `GeometryOrCollection`.
  */

namespace DB::Geo
{

/// A geometry or a collection as an argument: the members in their order.
struct CollectionView
{
    std::span<const GeometryView> members;
    /// False for a geometry that is not a collection: it is the only member then.
    bool is_collection = false;

    [[nodiscard]] bool empty() const
    {
        for (const GeometryView & member : members)
            for (const Part & part : member.parts)
                if (part.size != 0)
                    return false;
        return true;
    }
};

/// A geometry or a collection as a result. The memory of the members is kept between the rows.
struct GeometryOrCollection
{
    /// The result that is not a collection.
    Geometry geometry;
    /// The members of a collection: the first `size` of them.
    Vector<Geometry> members;
    size_t size = 0;
    bool is_collection = false;

    /// Starts a result that is not a collection: the caller fills `geometry`.
    Geometry & startGeometry()
    {
        is_collection = false;
        size = 0;
        return geometry;
    }

    /// Starts a collection without members.
    void startCollection()
    {
        is_collection = true;
        size = 0;
    }

    /// The next member of the collection, empty and of the type, to be filled.
    Geometry & addMember(GeometryType type)
    {
        if (size == members.size())
        {
            growIfFullWithInterrupt(members);
            members.emplace_back();
        }
        Geometry & member = members[size];
        ++size;
        member.clear(type);
        return member;
    }

    /// Removes the last member: for a member that turned out to be nothing.
    void removeLastMember() { --size; }

    [[nodiscard]] std::span<const Geometry> collection() const { return std::span<const Geometry>(members.data(), size); }
    [[nodiscard]] std::span<Geometry> collection() { return std::span<Geometry>(members.data(), size); }
};

}
