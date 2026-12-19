#pragma once

#include <Common/DequeWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <optional>

namespace DB
{

namespace CapnProto
{

/// Decides where every field of a struct is placed.
///
/// The fields are placed in the order of their numbers, so that a field that has been added to a schema
/// does not move the existing ones. A field of N bits is aligned to N bits and is placed into the smallest
/// free space that fits it, or into a new word at the end of the data section. The members of a union share
/// the space: a member is placed into the space that the previous members have taken, if there is enough of it.
///
/// The layout is a part of the encoding: it must be exactly the same as in the reference implementation
/// (the class `StructLayout` in `node-translator.c++`), including the order of the decisions.
/// The sizes below are binary logarithms of sizes in bits, and the offsets are in units of the size of the value.
class StructLayout
{
public:
    /// Where fields can be added: the struct itself or a set of fields in a union.
    class Scope
    {
    public:
        virtual ~Scope() = default;

        /// A field of zero size. It takes no space, but a union has to know that it has one more member.
        virtual void addVoid() = 0;
        virtual UInt32 addData(UInt32 lg_size) = 0;
        virtual UInt32 addPointer() = 0;

        /// Makes the space that was given to a field larger by `2^expansion_factor` times,
        /// if the space next to it is free.
        virtual bool tryExpandData(UInt32 old_lg_size, UInt32 old_offset, UInt32 expansion_factor) = 0;
    };

    class Union;

    Scope & getTop() { return top; }
    /// A union in a struct or in a group.
    Union & addUnion(Scope & parent) { return unions.emplace_back(parent); }
    /// A member of a union: a set of fields that are present together. A single field is a group of one field.
    Scope & addGroup(Union & parent) { return groups.emplace_back(parent); }

    [[nodiscard]] UInt32 getDataWordCount() const { return top.data_word_count; }
    [[nodiscard]] UInt32 getPointerCount() const { return top.pointer_count; }

    /// The free space that is left between fields: at most one hole of every size from 1 to 32 bits.
    struct HoleSet
    {
        static constexpr UInt32 sizes = 6;

        /// The offset of the hole of every size, or zero if there is no hole.
        /// A hole cannot be at zero offset, because the first field is always there.
        UInt32 holes[sizes] = {};

        std::optional<UInt32> tryAllocate(UInt32 lg_size);
        /// Adds the holes that are left after a field of `lg_size` is placed
        /// at the beginning of a free space of `limit_lg_size`.
        void addHolesAtEnd(UInt32 lg_size, UInt32 offset, UInt32 limit_lg_size = sizes);
        bool tryExpand(UInt32 old_lg_size, UInt32 old_offset, UInt32 expansion_factor);
        [[nodiscard]] std::optional<UInt32> smallestAtLeast(UInt32 lg_size) const;
    };

    class Union
    {
    public:
        explicit Union(Scope & parent_) : parent(parent_) {}

        /// Reserves 16 bits for the tag that tells which member is set. Returns false if they are already reserved.
        /// It is done when the second member of the union gets its first field, or by the number of the union.
        bool addDiscriminant();
        [[nodiscard]] std::optional<UInt32> getDiscriminantOffset() const { return discriminant_offset; }

    private:
        friend class StructLayout;

        /// A space in the data section of the parent that is shared by the members of the union.
        struct DataLocation
        {
            UInt32 lg_size;
            UInt32 offset;

            bool tryExpandTo(Union & union_, UInt32 new_lg_size);
        };

        UInt32 addNewDataLocation(UInt32 lg_size);
        UInt32 addNewPointerLocation();
        void newGroupAddingFirstMember();

        Scope & parent;
        UInt32 group_count = 0;
        std::optional<UInt32> discriminant_offset;
        VectorWithMemoryTracking<DataLocation> data_locations;
        VectorWithMemoryTracking<UInt32> pointer_locations;
    };

private:
    class Top final : public Scope
    {
    public:
        void addVoid() override {}
        UInt32 addData(UInt32 lg_size) override;
        UInt32 addPointer() override
        {
            const UInt32 res = pointer_count;
            ++pointer_count;
            return res;
        }
        bool tryExpandData(UInt32 old_lg_size, UInt32 old_offset, UInt32 expansion_factor) override;

        UInt32 data_word_count = 0;
        UInt32 pointer_count = 0;
        HoleSet holes;
    };

    class Group final : public Scope
    {
    public:
        explicit Group(Union & parent_) : parent(parent_) {}

        void addVoid() override;
        UInt32 addData(UInt32 lg_size) override;
        UInt32 addPointer() override;
        bool tryExpandData(UInt32 old_lg_size, UInt32 old_offset, UInt32 expansion_factor) override;

    private:
        /// How much of a data location of the union is taken by this group.
        class DataLocationUsage
        {
        public:
            DataLocationUsage() = default;
            explicit DataLocationUsage(UInt32 lg_size) : is_used(true), lg_size_used(lg_size) {}

            /// The size of the smallest free space that fits the field, to place it there.
            [[nodiscard]] std::optional<UInt32> smallestHoleAtLeast(const Union::DataLocation & location, UInt32 lg_size) const;
            UInt32 allocateFromHole(const Union::DataLocation & location, UInt32 lg_size);
            std::optional<UInt32> tryAllocateByExpanding(Group & group, Union::DataLocation & location, UInt32 lg_size);
            bool tryExpand(Group & group, Union::DataLocation & location, UInt32 old_lg_size, UInt32 old_offset, UInt32 expansion_factor);

        private:
            bool tryExpandUsage(Group & group, Union::DataLocation & location, UInt32 desired_usage, bool new_holes);

            bool is_used = false;
            /// The size of the beginning of the location that covers all the fields of the group in it.
            UInt32 lg_size_used = 0;
            /// The holes in the used space. The offsets are from the beginning of the location.
            HoleSet holes;
        };

        void addMember();

        Union & parent;
        /// For every data location of the union.
        VectorWithMemoryTracking<DataLocationUsage> parent_data_location_usage;
        /// The number of pointer locations of the union that are taken by this group.
        UInt32 parent_pointer_location_usage = 0;
        bool has_members = false;
    };

    Top top;
    DequeWithMemoryTracking<Union> unions;
    DequeWithMemoryTracking<Group> groups;
};

}

}
