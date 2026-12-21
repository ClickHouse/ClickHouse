#pragma once

#include <base/types.h>
#include <list>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>

namespace DB
{

/// Tracks equivalence classes of values with transitive merging.
/// When two values are added as equivalent, they are placed in the same class.
/// Merging is transitive: if A==B and B==C, then A, B, C are all in the same class.
///
/// Implementation uses shared pointers to lists: all members of the same class
/// point to the same list object, enabling O(1) class lookup and efficient merging.
/// The members are kept in the order they were first added, and every walk over them
/// (`getMembersInOrder`, `merge`) uses this order, not the order of the hash table.
/// So the result does not change from run to run even when `Hash` hashes a pointer.
///
/// T must be equality-comparable; Hash must be a hash function for T.
template <typename T, typename Hash = std::hash<T>>
struct EquivalenceClasses
{
    using Class = std::list<T>;
    using ClassPtr = std::shared_ptr<Class>;
    using ConstClassPtr = std::shared_ptr<const Class>;

    EquivalenceClasses() = default;

    /// The default copy would share the class lists between the copy and the source.
    /// Single-member classes (from `add(a, a)`) are not copied; they carry no information.
    EquivalenceClasses(const EquivalenceClasses & other) { merge(other); }

    EquivalenceClasses & operator=(EquivalenceClasses other)
    {
        members = std::move(other.members);
        member_index = std::move(other.member_index);
        return *this;
    }

    EquivalenceClasses(EquivalenceClasses &&) = default;

    void add(const T & a, const T & b)
    {
        /// Both indexes first: adding `b` can reallocate `members`.
        const size_t index_a = findOrAddMember(a);
        const size_t index_b = findOrAddMember(b);
        auto & class_a = members[index_a].second;
        auto & class_b = members[index_b].second;

        if (!class_a && class_b)
        {
            /// Add A to existing class B
            class_a = class_b;
            class_b->push_back(a);
        }
        else if (class_a && !class_b)
        {
            /// Add B to existing class A
            class_b = class_a;
            class_a->push_back(b);
        }
        else if (!class_a && !class_b)
        {
            /// Both A and B are new, create a class for them
            auto new_class = std::make_shared<Class>();
            new_class->push_back(a);
            class_a = new_class;
            if (a != b)
            {
                new_class->push_back(b);
                class_b = new_class;
            }
        }
        else
        {
            /// A and B already belong to the same class?
            if (class_a == class_b)
                return;

            /// Merge class of smaller size into bigger one
            if (class_a->size() < class_b->size())
                mergeFromTo(class_a, class_b);
            else
                mergeFromTo(class_b, class_a);
        }
    }

    [[nodiscard]] ConstClassPtr getClass(const T & name) const
    {
        auto it = member_index.find(name);
        if (it == member_index.end())
            return {};
        return members[it->second].second;
    }

    /// Merge all equivalence classes from another instance into this one.
    void merge(const EquivalenceClasses & other)
    {
        for (const auto & [member, class_ptr] : other.members)
        {
            if (class_ptr && class_ptr->size() >= 2)
            {
                auto first = class_ptr->front();
                for (auto it = std::next(class_ptr->begin()); it != class_ptr->end(); ++it)
                    add(first, *it);
            }
        }
    }

    /// Every member with its class, in the order the members were first added.
    [[nodiscard]] const std::vector<std::pair<T, ClassPtr>> & getMembersInOrder() const
    {
        return members;
    }

private:
    size_t findOrAddMember(const T & member)
    {
        if (auto it = member_index.find(member); it != member_index.end())
            return it->second;

        /// Without the rollback a failed insert into the index would leave a member that `getClass` cannot find.
        members.emplace_back(member, nullptr);
        try
        {
            member_index.emplace(member, members.size() - 1);
        }
        catch (...)
        {
            members.pop_back();
            throw;
        }
        return members.size() - 1;
    }

    void mergeFromTo(ClassPtr class_from, ClassPtr class_to)
    {
        /// For all existing members of class From set their class to To
        for (const auto & member_from : *class_from)
            members[member_index.at(member_from)].second = class_to;
        /// Add all elements from class From to class To
        class_to->splice(class_to->end(), *class_from);
    }

    /// Elements that belong to the same class point to the same list of all elements of this class.
    std::vector<std::pair<T, ClassPtr>> members;
    /// Position of each member in `members`.
    std::unordered_map<T, size_t, Hash> member_index;
};

}
