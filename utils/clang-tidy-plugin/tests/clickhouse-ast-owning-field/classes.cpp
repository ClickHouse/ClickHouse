// Classes at namespace scope: templates, static members, namespaces. Markers as in fields.cpp.

#include "ast.h"

#include <array>
#include <memory>

// ---- a class template is judged where it is written and in its instantiations; a finding is printed once

struct One
{
};

struct Two
{
};

template <typename Names>
struct ASTWithNames : DB::IAST
{
    DB::ASTPtr child; // EXPECT: field 1
    Names names;
    Names * current = nullptr;
};

ASTWithNames<One> with_one;
ASTWithNames<Two> with_two;

// The type of the field is known in an instantiation only.
template <typename T>
struct ASTOf : DB::IAST
{
    boost::intrusive_ptr<T> typed; // EXPECT: field 1
    T * plain = nullptr;
};

ASTOf<DB::ASTLeaf> of_leaf;
ASTOf<int> of_number;

template <typename T>
struct ASTNeverInstantiated : DB::IAST
{
    boost::intrusive_ptr<T> typed;
    DB::ASTs list; // EXPECT: field 1
};

template <typename T>
struct ASTOfNumbersOnly : DB::IAST
{
    boost::intrusive_ptr<T> typed;
};

ASTOfNumbersOnly<int> of_numbers_only;

// The base is known in an instantiation only.
template <typename Base>
struct WithChild : Base
{
    DB::ASTPtr child; // EXPECT: field 1
};

struct NotANode
{
};

WithChild<DB::ASTLeaf> leaf_with_child;
WithChild<NotANode> other_with_child;

template <typename Base>
struct WithResult : Base
{
    DB::ASTPtr result;
};

WithResult<NotANode> other_with_result;

// The base depends on the parameter, and its template is derived as written.
template <typename T>
struct ASTTyped : DB::IAST
{
    T value;
};

template <typename T>
struct ASTTypedPair : ASTTyped<T>
{
    DB::ASTPtr other; // EXPECT: field 1
};

// A limit: nothing here needs `ASTTyped<long>` complete, so it is not instantiated, and a specialization that is
// not instantiated has no bases that say that it is a node. With an instantiation in the file the field is a finding.
struct ASTWithPointersToSpecializations : DB::IAST
{
    std::shared_ptr<ASTTyped<long>> not_instantiated;
    std::shared_ptr<ASTTyped<int>> instantiated; // EXPECT: field 1
};

ASTTyped<int> typed_number;

template <>
struct ASTWithNames<int> : DB::IAST
{
    DB::ASTs specialized; // EXPECT: field 1
};

// ---- a static member is not a field

struct ASTWithStatic : DB::IAST
{
    DB::ASTPtr child; // EXPECT: field 1
    static DB::ASTPtr shared;
    static inline DB::ASTs cache;
    static constexpr std::array<DB::ASTPtr ASTWithStatic::*, 1> members{&ASTWithStatic::child};
};

// ---- namespaces and access

namespace
{

struct ASTLocal : DB::IAST
{
    DB::ASTPtr child; // EXPECT: field 1
};

}

namespace DB
{

class ASTInside : public IAST
{
    ASTPtr hidden; // EXPECT: field 1

protected:
    ASTs list; // EXPECT: field 1
};

// A class that is derived, with a field of the name of the owner.
class ASTWithChildren : public IAST
{
public:
    ASTs children; // EXPECT: field 1
};

}
