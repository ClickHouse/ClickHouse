#include <Formats/CapnProtoStructLayout.h>

#include <Common/Exception.h>

#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_CAPN_PROTO_SCHEMA;
    extern const int LOGICAL_ERROR;
}

namespace CapnProto
{

namespace
{

/// Old versions of the reference implementation placed the fields of some schemas with a union inside of a union
/// in a wrong way, so that fields overlapped. The reference implementation refuses such schemas instead of
/// silently changing their layout, see https://github.com/capnproto/capnproto/issues/344
[[noreturn]] void throwAmbiguousLayout()
{
    throw Exception(
        ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA,
        "The layout of this CapnProto struct is ambiguous: old versions of Cap'n Proto compiled such schemas incorrectly, "
        "see https://github.com/capnproto/capnproto/issues/344");
}

}

std::optional<UInt32> StructLayout::HoleSet::tryAllocate(UInt32 lg_size)
{
    if (lg_size >= sizes)
        return {};

    if (holes[lg_size] != 0)
    {
        UInt32 result = holes[lg_size];
        holes[lg_size] = 0;
        return result;
    }

    /// Take the first half of a larger hole, the second half is a new hole.
    if (auto next = tryAllocate(lg_size + 1))
    {
        UInt32 result = *next * 2;
        holes[lg_size] = result + 1;
        return result;
    }

    return {};
}

void StructLayout::HoleSet::addHolesAtEnd(UInt32 lg_size, UInt32 offset, UInt32 limit_lg_size)
{
    chassert(limit_lg_size <= sizes);
    while (lg_size < limit_lg_size)
    {
        holes[lg_size] = offset;
        ++lg_size;
        offset = (offset + 1) / 2;
    }
}

bool StructLayout::HoleSet::tryExpand(UInt32 old_lg_size, UInt32 old_offset, UInt32 expansion_factor)
{
    if (expansion_factor == 0)
        return true;

    /// It is already a whole word.
    if (old_lg_size >= sizes)
        return false;

    /// The space right after the value is not a hole.
    if (holes[old_lg_size] != old_offset + 1)
        return false;

    /// The value can take the hole, and then it can be expanded further.
    if (tryExpand(old_lg_size + 1, old_offset >> 1, expansion_factor - 1))
    {
        holes[old_lg_size] = 0;
        return true;
    }

    return false;
}

std::optional<UInt32> StructLayout::HoleSet::smallestAtLeast(UInt32 lg_size) const
{
    for (UInt32 i = lg_size; i < sizes; ++i)
        if (holes[i] != 0)
            return i;
    return {};
}

UInt32 StructLayout::Top::addData(UInt32 lg_size)
{
    if (auto hole = holes.tryAllocate(lg_size))
        return *hole;

    UInt32 offset = data_word_count << (6 - lg_size);
    ++data_word_count;
    holes.addHolesAtEnd(lg_size, offset + 1);
    return offset;
}

bool StructLayout::Top::tryExpandData(UInt32 old_lg_size, UInt32 old_offset, UInt32 expansion_factor)
{
    return holes.tryExpand(old_lg_size, old_offset, expansion_factor);
}

bool StructLayout::Union::DataLocation::tryExpandTo(Union & union_, UInt32 new_lg_size)
{
    if (new_lg_size <= lg_size)
        return true;

    if (union_.parent.tryExpandData(lg_size, offset, new_lg_size - lg_size))
    {
        offset >>= (new_lg_size - lg_size);
        lg_size = new_lg_size;
        return true;
    }

    return false;
}

UInt32 StructLayout::Union::addNewDataLocation(UInt32 lg_size)
{
    UInt32 offset = parent.addData(lg_size);
    data_locations.push_back(DataLocation{lg_size, offset});
    return offset;
}

UInt32 StructLayout::Union::addNewPointerLocation()
{
    return pointer_locations.emplace_back(parent.addPointer());
}

void StructLayout::Union::newGroupAddingFirstMember()
{
    ++group_count;
    if (group_count == 2)
        addDiscriminant();
}

bool StructLayout::Union::addDiscriminant()
{
    if (discriminant_offset)
        return false;

    discriminant_offset = parent.addData(4);
    return true;
}

std::optional<UInt32> StructLayout::Group::DataLocationUsage::smallestHoleAtLeast(const Union::DataLocation & location, UInt32 lg_size) const
{
    if (!is_used)
    {
        /// The whole location is free.
        if (lg_size <= location.lg_size)
            return location.lg_size;
        return {};
    }

    if (lg_size >= lg_size_used)
    {
        /// The field does not fit into the holes of the used space, but the used space can be doubled.
        if (lg_size < location.lg_size)
            return lg_size;
        return {};
    }

    if (auto result = holes.smallestAtLeast(lg_size))
        return result;

    /// There are no holes, but the used space can be doubled, which gives a hole of the size of the used space.
    if (lg_size_used < location.lg_size)
        return lg_size_used;
    return {};
}

UInt32 StructLayout::Group::DataLocationUsage::allocateFromHole(const Union::DataLocation & location, UInt32 lg_size)
{
    UInt32 result = 0;

    if (!is_used)
    {
        /// The location is not used, take its beginning.
        is_used = true;
        lg_size_used = lg_size;
    }
    else if (lg_size >= lg_size_used)
    {
        /// The used space becomes twice the size of the field, and the field is its second half.
        holes.addHolesAtEnd(lg_size_used, 1, lg_size);
        lg_size_used = lg_size + 1;
        result = 1;
    }
    else if (auto hole = holes.tryAllocate(lg_size))
    {
        result = *hole;
    }
    else
    {
        /// The used space is doubled, and the field is at the beginning of its second half.
        result = 1U << (lg_size_used - lg_size);
        holes.addHolesAtEnd(lg_size, result + 1, lg_size_used);
        lg_size_used += 1;
    }

    UInt32 location_offset = location.offset << (location.lg_size - lg_size);
    return location_offset + result;
}

std::optional<UInt32> StructLayout::Group::DataLocationUsage::tryAllocateByExpanding(Group & group, Union::DataLocation & location, UInt32 lg_size)
{
    if (!is_used)
    {
        if (location.tryExpandTo(group.parent, lg_size))
        {
            is_used = true;
            lg_size_used = lg_size;
            return location.offset << (location.lg_size - lg_size);
        }
        return {};
    }

    UInt32 new_size = std::max(lg_size_used, lg_size) + 1;
    if (tryExpandUsage(group, location, new_size, true))
    {
        auto result = holes.tryAllocate(lg_size);
        if (!result)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "No space for a field of CapnProto struct in an expanded union");
        UInt32 location_offset = location.offset << (location.lg_size - lg_size);
        return location_offset + *result;
    }

    return {};
}

bool StructLayout::Group::DataLocationUsage::tryExpand(
    Group & group, Union::DataLocation & location, UInt32 old_lg_size, UInt32 old_offset, UInt32 expansion_factor)
{
    /// If the value is the only one in the location, the whole usage of the location is expanded.
    if (old_offset == 0 && lg_size_used == old_lg_size)
        return tryExpandUsage(group, location, old_lg_size + expansion_factor, false);

    /// Otherwise the value can only be combined with the holes of the used space.
    return holes.tryExpand(old_lg_size, old_offset, expansion_factor);
}

bool StructLayout::Group::DataLocationUsage::tryExpandUsage(Group & group, Union::DataLocation & location, UInt32 desired_usage, bool new_holes)
{
    if (desired_usage > location.lg_size)
    {
        /// The location itself has to be expanded.
        if (!location.tryExpandTo(group.parent, desired_usage))
            return false;
    }

    if (!new_holes)
        throwAmbiguousLayout();

    holes.addHolesAtEnd(lg_size_used, 1, desired_usage);
    lg_size_used = desired_usage;
    return true;
}

void StructLayout::Group::addMember()
{
    if (!has_members)
    {
        has_members = true;
        parent.newGroupAddingFirstMember();
    }
}

void StructLayout::Group::addVoid()
{
    addMember();

    /// If this union is a member of another union, that union has to know that it gets a member.
    parent.parent.addVoid();
}

UInt32 StructLayout::Group::addData(UInt32 lg_size)
{
    addMember();

    UInt32 best_size = std::numeric_limits<UInt32>::max();
    std::optional<size_t> best_location;

    for (size_t i = 0; i < parent.data_locations.size(); ++i)
    {
        if (parent_data_location_usage.size() == i)
            parent_data_location_usage.emplace_back();

        auto hole = parent_data_location_usage[i].smallestHoleAtLeast(parent.data_locations[i], lg_size);
        if (hole && *hole < best_size)
        {
            best_size = *hole;
            best_location = i;
        }
    }

    if (best_location)
        return parent_data_location_usage[*best_location].allocateFromHole(parent.data_locations[*best_location], lg_size);

    /// There is no free space for the field in the locations of the union. Try to expand them.
    for (size_t i = 0; i < parent.data_locations.size(); ++i)
        if (auto result = parent_data_location_usage[i].tryAllocateByExpanding(*this, parent.data_locations[i], lg_size))
            return *result;

    UInt32 result = parent.addNewDataLocation(lg_size);
    parent_data_location_usage.emplace_back(lg_size);
    return result;
}

UInt32 StructLayout::Group::addPointer()
{
    addMember();

    if (parent_pointer_location_usage < parent.pointer_locations.size())
    {
        const UInt32 res = parent.pointer_locations[parent_pointer_location_usage];
        ++parent_pointer_location_usage;
        return res;
    }

    ++parent_pointer_location_usage;
    return parent.addNewPointerLocation();
}

bool StructLayout::Group::tryExpandData(UInt32 old_lg_size, UInt32 old_offset, UInt32 expansion_factor)
{
    /// The expansion is not possible if the new size is too large or the offset is not aligned to it.
    /// Old versions of the reference implementation went on in this case, and if the expansion succeeded,
    /// the layout was wrong.
    bool must_fail = old_lg_size + expansion_factor > 6 || (old_offset & ((1U << expansion_factor) - 1)) != 0;

    for (size_t i = 0; i < parent_data_location_usage.size(); ++i)
    {
        auto & location = parent.data_locations[i];
        if (location.lg_size >= old_lg_size && old_offset >> (location.lg_size - old_lg_size) == location.offset)
        {
            /// The value is inside of this location.
            UInt32 local_old_offset = old_offset - (location.offset << (location.lg_size - old_lg_size));
            bool result = parent_data_location_usage[i].tryExpand(*this, location, old_lg_size, local_old_offset, expansion_factor);
            if (must_fail && result)
                throwAmbiguousLayout();
            return result;
        }
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Tried to expand a field of CapnProto struct that was never allocated");
}

}

}
