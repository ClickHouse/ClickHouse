// Fields of classes derived from DB::IAST, for the check clickhouse-ast-unnamed-child-pointer.
// A marker is on the first line of a declaration that is expected to be reported, one marker per reported field:
//   EXPECT: field <lines>                  the field is not named; with and without the option FollowRecords
//   EXPECT(FollowRecords): field <lines>   the same, with the option FollowRecords only
//   EXPECT: undecided <lines>              the translation unit cannot tell: it has not the body of the method,
//                                          or not the definition of a class the field points to
// <lines> is the span the check states in its note: from the first line of the declaration to the line of the name.

#include "ast.h"

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace DB
{

using Callback = std::function<void(IAST **, boost::intrusive_ptr<IAST> *)>;

// ---- every way a method names a field

struct Target
{
    ASTPtr table;
    ASTPtr engine;
    int kind = 0;
};

struct Watermark
{
    ASTPtr expression;
};

class ASTNamesEverything : public IAST
{
public:
    IAST * plain = nullptr;
    ASTLeaf * typed = nullptr;
    const ASTLeaf * to_const = nullptr;
    ASTPtr owning;
    ASTPtr through_this;
    ASTPtr in_a_lambda;
    ASTPtr in_a_condition;
    ASTs list;
    std::map<std::string, ASTPtr> by_name;
    std::optional<ASTs> optional_list;
    IAST * array[2] = {};
    std::vector<Target> targets;
    std::unique_ptr<Watermark> watermark;

    // Not pointers to nodes.
    int number = 0;
    std::string name;
    int * to_number = nullptr;
    Target * to_record = nullptr;
    IAST ** to_pointer = nullptr;
    std::weak_ptr<IAST> weak;
    std::vector<int> numbers;
    Callback callback;

protected:
    void forEachPointerToChild(Callback f) override
    {
        f(&plain, nullptr);
        f(reinterpret_cast<IAST **>(&typed), nullptr);
        f(reinterpret_cast<IAST **>(const_cast<ASTLeaf **>(&to_const)), nullptr);
        f(nullptr, &owning);
        f(nullptr, &this->through_this);
        auto call = [&] { f(nullptr, &in_a_lambda); };
        call();
        if (in_a_condition.get())
            f(nullptr, &children[0]);
        for (auto & element : list)
            f(nullptr, &element);
        for (auto & [_, element] : by_name)
            f(nullptr, &element);
        if (optional_list)
            for (auto & element : *optional_list)
                f(nullptr, &element);
        for (auto & element : array)
            f(&element, nullptr);
        for (auto & target : targets)
        {
            f(nullptr, &target.table);
            f(nullptr, &target.engine);
        }
        if (watermark)
            f(nullptr, &watermark->expression);
    }
};

// ---- a method that names some fields

class ASTNamesSome : public IAST
{
public:
    IAST * named = nullptr;
    IAST * plain = nullptr; // EXPECT: field 1
    ASTLeaf * typed = nullptr; // EXPECT: field 1
    const IAST * to_const = nullptr; // EXPECT: field 1
    ASTPtr owning; // EXPECT: field 1
    boost::intrusive_ptr<ASTLeaf> owning_typed; // EXPECT: field 1
    std::shared_ptr<IAST> shared; // EXPECT: field 1
    ASTs list; // EXPECT: field 1
    std::vector<IAST *> plain_list; // EXPECT: field 1
    std::map<std::string, ASTPtr> by_name; // EXPECT: field 1
    IAST * array[2] = {}; // EXPECT: field 1
    std::vector<Target> targets; // EXPECT(FollowRecords): field 1
    std::unique_ptr<Watermark> watermark; // EXPECT(FollowRecords): field 1
    std::map<std::string, // EXPECT: field 3
        ASTPtr>
        on_three_lines;
    ASTPtr first, second; // EXPECT: field 1 // EXPECT: field 1
    ASTPtr silenced; // NOLINT(clickhouse-ast-unnamed-child-pointer)

    int number = 0;
    std::string name;

protected:
    void forEachPointerToChild(Callback f) override
    {
        f(&named, nullptr);
    }
};

// A member of another object is not a member of this one, whatever its name.
class ASTNamesMembersOfOthers : public IAST
{
public:
    std::unique_ptr<Watermark> watermark;
    ASTPtr expression; // EXPECT: field 1
    ASTPtr child; // EXPECT: field 1

protected:
    void forEachPointerToChild(Callback f) override
    {
        if (watermark)
            f(nullptr, &watermark->expression);
        auto & other = static_cast<ASTNamesMembersOfOthers &>(*children[0].get());
        f(nullptr, &other.child);
    }
};

// The children are named by their places in `children`: there is no field to name.
class ASTNamesByIndex : public IAST
{
public:
    unsigned char type_index = 0;

protected:
    void forEachPointerToChild(Callback f) override
    {
        f(nullptr, &children[type_index]);
    }
};

// ---- a class without the method

class ASTWithoutMethod : public IAST
{
public:
    IAST * plain = nullptr; // EXPECT: field 1
    ASTPtr owning; // EXPECT: field 1
    Target target; // EXPECT(FollowRecords): field 1
    int number = 0;
};

// ---- the method of another class does not count

class ASTBase : public IAST
{
public:
    IAST * of_base = nullptr; // EXPECT: field 1
    IAST * named_by_base = nullptr;

protected:
    void forEachPointerToChild(Callback f) override
    {
        f(&named_by_base, nullptr);
    }
};

class ASTDerivedNamesBase : public ASTBase
{
public:
    IAST * of_derived = nullptr;

protected:
    void forEachPointerToChild(Callback f) override
    {
        ASTBase::forEachPointerToChild(f);
        f(&of_base, nullptr);
        f(&of_derived, nullptr);
    }
};

class ASTDerivedWithoutMethod : public ASTBase
{
public:
    IAST * of_derived = nullptr; // EXPECT: field 1
};

// ---- a method defined outside the class

class ASTDefinedBelow : public IAST
{
public:
    IAST * named = nullptr;
    ASTPtr named_owning;
    IAST * unnamed = nullptr; // EXPECT: field 1
    ASTPtr unnamed_owning; // EXPECT: field 1

protected:
    void forEachPointerToChild(Callback f) override;
};

void ASTDefinedBelow::forEachPointerToChild(Callback f)
{
    f(&named, nullptr);
    f(nullptr, &named_owning);
}

// The definition is in another translation unit: nothing can be told here.
class ASTDefinedElsewhere : public IAST
{
public:
    IAST * plain = nullptr; // EXPECT: undecided 1
    ASTPtr owning; // EXPECT: undecided 1
    std::vector<Target> targets; // EXPECT(FollowRecords): undecided 1
    int number = 0;

protected:
    void forEachPointerToChild(Callback f) override;
};

// ---- a pointer to a class that is not defined in this translation unit: the class can be a node

class ASTNeverDefined;
struct NeverDefined;

template <typename T>
class ASTNeverInstantiated : public IAST
{
};

class ASTPointsToUndefined : public IAST
{
public:
    ASTNeverDefined * named = nullptr;
    ASTNeverDefined * plain = nullptr; // EXPECT: undecided 1
    const NeverDefined * to_record = nullptr; // EXPECT: undecided 1
    boost::intrusive_ptr<ASTNeverDefined> owning; // EXPECT: undecided 1
    std::vector<ASTNeverDefined *> list; // EXPECT: undecided 1
    ASTNeverInstantiated<int> * of_a_template = nullptr; // EXPECT: undecided 1
    std::map<std::string, std::pair<ASTNeverDefined *, ASTPtr>> with_a_node; // EXPECT: field 1

    // A limit: a class that is not defined and is not behind a pointer is an argument that names no pointer.
    std::vector<NeverDefined> by_value;

protected:
    void forEachPointerToChild(Callback f) override
    {
        f(reinterpret_cast<IAST **>(&named), nullptr);
    }
};

class ASTPointsToUndefinedWithoutMethod : public IAST
{
public:
    ASTNeverDefined * plain = nullptr; // EXPECT: undecided 1
};

class ASTPointsToUndefinedDefinedElsewhere : public IAST
{
public:
    ASTNeverDefined * plain = nullptr; // EXPECT: undecided 1

protected:
    void forEachPointerToChild(Callback f) override;
};

// ---- a class template is judged where it is written and in its instantiations; a finding is printed once

template <typename Names>
class ASTWithNames : public IAST
{
public:
    ASTPtr named;
    ASTPtr unnamed; // EXPECT: field 1
    Names names;

protected:
    void forEachPointerToChild(Callback f) override
    {
        f(nullptr, &named);
    }
};

struct One
{
};

struct Two
{
};

ASTWithNames<One> with_one;
ASTWithNames<Two> with_two;

// The type of the field is known in an instantiation only, and the method is not defined there: nothing uses it.
template <typename T>
class ASTOf : public IAST
{
public:
    T * named = nullptr;
    T * unnamed = nullptr; // EXPECT: field 1
    boost::intrusive_ptr<T> unnamed_owning; // EXPECT: field 1

protected:
    void forEachPointerToChild(Callback f) override;
};

template <typename T>
void ASTOf<T>::forEachPointerToChild(Callback f)
{
    f(reinterpret_cast<IAST **>(&named), nullptr);
}

unsigned long size_of_leaf = sizeof(ASTOf<ASTLeaf>);
unsigned long size_of_number = sizeof(ASTOf<int>);

// The base is known in an instantiation only.
template <typename Base>
class WithChild : public Base
{
public:
    ASTPtr named;
    ASTPtr unnamed; // EXPECT: field 1

protected:
    void forEachPointerToChild(Callback f) override
    {
        f(nullptr, &named);
        f(nullptr, &this->children[0]);
    }
};

WithChild<IAST> with_child;

}
