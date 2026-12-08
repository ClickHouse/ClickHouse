#pragma once

#include <base/TypeList.h>

#include <cstddef>
#include <tuple>
#include <type_traits>

/* Generic utils which are intended for visitor pattern implementation.
 * The original purpose is to provide possibility to get concrete template specialisation for type in list.
 *
 * Usage:
 *  1. Declare visitor interface base class for types T_1, ..., T_N:
 *      class MyVisitor : public Visitor<T_1, ..., T_N> {};
 *  2. Declare visitor implementation base class using VisitorImpl:
 *      template <typename Derived>
 *      using MyVisitorImpl = VisitorImpl<Derived, MyVisitor>;
 *  3. Add virtual function 'accept' to common base of T_1, ..., T_N:
 *      class T_Base
 *      {
 *          ...
 *      public:
 *          virtual void accept(MyVisitor &) { throw Exception("Accept not implemented"); }
 *      };
 *  4. Declare base class for T_1, ..., T_N implementation:
 *      template <typename Derived>
 *      class T_Impl : public Visitable<Derived, T_Base, MyVisitor> {};
 *  5. Implement 'accept' for each T_i:
 *     a) inherit from T_Impl:
 *      class T_i : public T_Impl<T_i> { ... };
 *     b) or in order to avoid ambiguity:
 *      class T_i
 *      {
 *          ...
 *      public:
 *          void accept(MyVisitor & visitor) override { visitor.visit(*this); }
 *      };
 *  6. Implement concrete visitor with visitImpl template function:
 *      class MyConcreteVisitor : public MyVisitorImpl<MyConcreteVisitor>
 *      {
 *          ...
 *      public:
 *          template <typename T>
 *          void visitImpl(T & t) { ... }
 *      };
 *  7. Now you can call concrete implementation for MyConcreteVisitor:
 *      MyConcreteVisitor visitor;
 *      T_Base * base;
 *      base->accept(visitor); /// call MyConcreteVisitor::visitImpl(T & t)
 *
 * The visitor has a single virtual method, which gets the number of the type in the list, and the implementation
 * calls `visitImpl` through a table of functions. A virtual method per type would need a base class per type
 * for every implementation (a class can not declare a method for every type of a list), and every such class
 * has type information with the name that contains the whole list of the types.
 *
 *  TODO: Add ConstVisitor with 'visit(const Type &)' function in order to implement 'accept(...) const'.
 */

namespace DB
{

template <typename ... Types>
class Visitor
{
public:
    using List = TypeList<Types ...>;

    /// The number of the type in the list as which a value of the type `Type` is visited:
    /// `Type` itself or, if it is not in the list, the only base class of it that is in the list.
    /// The number of the types in the list, if there is no such type.
    template <typename Type>
    static consteval size_t indexOfVisited()
    {
        const bool is_same[]{std::is_same_v<Types, Type> ..., false};
        const bool is_base[]{std::is_base_of_v<Types, Type> ..., false};

        size_t index = sizeof...(Types);
        size_t bases = 0;
        for (size_t i = 0; i < sizeof...(Types); ++i)
        {
            if (is_same[i])
                return i;

            if (is_base[i])
            {
                index = i;
                ++bases;
            }
        }

        return bases == 1 ? index : sizeof...(Types);
    }

    template <typename Type>
    void visit(Type & value)
    {
        static constexpr size_t index = indexOfVisited<Type>();
        static_assert(index < sizeof...(Types),
            "The type is not in the list of the types of the visitor, and it does not have exactly one base class in the list");

        using Visited = std::tuple_element_t<index, std::tuple<Types ...>>;
        Visited & visited = value;
        visitByIndex(index, &visited);
    }

protected:
    ~Visitor() = default;

    /// `value` points to an object of the type number `index` of the list.
    virtual void visitByIndex(size_t index, void * value) = 0;
};


/// The base class of the implementation `Derived` of the visitor `VisitorBase`.
template <typename Derived, typename VisitorBase>
class VisitorImpl : public VisitorBase
{
protected:
    ~VisitorImpl() = default;

    void visitByIndex(size_t index, void * value) final
    {
        visitByIndexImpl(index, value, static_cast<typename VisitorBase::List *>(nullptr));
    }

private:
    template <typename ... Types>
    void visitByIndexImpl(size_t index, void * value, TypeList<Types ...> *)
    {
        using Function = void (*)(Derived &, void *);
        static constexpr Function functions[]
        {
            [](Derived & derived, void * visited) { derived.visitImpl(*static_cast<Types *>(visited)); } ...
        };

        functions[index](static_cast<Derived &>(*this), value);
    }
};

template <typename Derived, typename Base, typename Visitor>
class Visitable : public Base  /// NOLINT(bugprone-crtp-constructor-accessibility)
{
public:
    void accept(Visitor & visitor) override { visitor.visit(*static_cast<Derived *>(this)); }
};

}
