// Fields whose type is a class that holds an owning pointer in its own fields or bases. Reported with the option
// FollowRecords only. Markers as in fields.cpp.

#include "ast.h"

#include <functional>
#include <memory>
#include <optional>
#include <string>

using DB::ASTLeaf;
using DB::ASTPtr;
using DB::ASTs;
using DB::IAST;

void struct_with_a_pointer()
{
    struct Node : IAST
    {
        struct Element
        {
            std::string name;
            ASTPtr expression;
        };
        Element first; // EXPECT(FollowRecords): field 1
        std::vector<Element> elements; // EXPECT(FollowRecords): field 1
        std::shared_ptr<Element> shared; // EXPECT(FollowRecords): field 1
        Element both[2]; // EXPECT(FollowRecords): field 1
    };
}

void struct_with_a_list_two_templates_deep()
{
    struct Node : IAST
    {
        struct Element
        {
            std::string name;
            std::optional<ASTs> partitions;
        };
        std::vector<Element> elements; // EXPECT(FollowRecords): field 1
    };
}

void struct_inside_a_struct()
{
    struct Table
    {
        ASTPtr database;
        ASTPtr table;
    };
    struct Element
    {
        Table from;
        Table to;
    };
    struct Node : IAST
    {
        std::vector<Element> elements; // EXPECT(FollowRecords): field 1
    };
}

void struct_whose_base_has_a_pointer()
{
    struct WithExpression
    {
        ASTPtr expression;
    };
    struct Element : WithExpression
    {
        int position = 0;
    };
    struct Node : IAST
    {
        Element element; // EXPECT(FollowRecords): field 1
    };
}

// A node is not judged by its fields: it has the `children` of its base, and a pointer to it need not own it.
void node_by_value_or_behind_a_pointer_that_does_not_own()
{
    struct Deleter : IAST
    {
        void operator()(int *) const { }
    };
    struct Node : IAST
    {
        ASTLeaf leaf;
        std::weak_ptr<ASTLeaf> observed;
        std::vector<ASTLeaf> leaves;
        std::unique_ptr<int, Deleter> number;
    };
}

void unnamed_struct()
{
    struct Node : IAST
    {
        struct // EXPECT(FollowRecords): field 5
        {
            ASTPtr left;
            ASTPtr right;
        } sides;
    };
}

// A limit: the members of an anonymous struct are fields of that struct, which is not a node. With the option
// the struct itself is a field that holds a pointer, reported at its first token with the lines up to there.
void anonymous_struct()
{
    struct Node : IAST
    {
        struct // EXPECT(FollowRecords): field 1
        {
            ASTPtr left;
            ASTPtr right;
        };
    };
}

template <typename T>
struct Slot
{
    ASTPtr node;
    T extra;
};

template <typename T>
struct Plain
{
    T value;
};

// A template is judged by its arguments alone: `std::function<ASTPtr()>` has a base that names the pointer.
void template_with_a_pointer_among_its_fields_or_bases()
{
    struct Element
    {
        Slot<int> slot;
    };
    struct Node : IAST
    {
        Slot<int> slot;
        Plain<int> plain;
        Element element;
        std::function<ASTPtr()> make;
        Plain<Slot<int>> wrapped;
        Slot<ASTPtr> named; // EXPECT: field 1
    };
}

// A class can name itself in the type of its field.
void struct_that_names_itself()
{
    struct Tree
    {
        std::vector<Tree> branches;
        int weight = 0;
    };
    struct Chain
    {
        std::vector<Chain> next;
        ASTPtr node;
    };
    struct Node : IAST
    {
        Tree tree;
        Chain chain; // EXPECT(FollowRecords): field 1
    };
}

// The option follows a class at any distance and behind any template: a pointer that shares the class, and one
// that does not own it. A plain pointer is not followed.
void struct_far_behind_smart_pointers()
{
    struct Far
    {
        ASTPtr deep;
    };
    struct Middle
    {
        std::shared_ptr<Far> far;
    };
    struct Near
    {
        std::vector<std::unique_ptr<Middle>> middles;
    };
    struct Node : IAST
    {
        std::shared_ptr<const Near> shared; // EXPECT(FollowRecords): field 1
        std::weak_ptr<Near> observed; // EXPECT(FollowRecords): field 1
        Near * plain = nullptr;
    };
}

void struct_that_holds_nothing_owning()
{
    struct Position
    {
        IAST * node = nullptr;
        ASTPtr * slot = nullptr;
        std::string name;
    };
    struct Node : IAST
    {
        Position position;
        std::vector<Position> positions;
    };
}

void struct_behind_a_plain_pointer_or_without_a_definition()
{
    struct Element
    {
        ASTPtr expression;
    };
    struct Opaque;
    struct Node : IAST
    {
        Element * current = nullptr;
        std::vector<Element *> order;
        std::unique_ptr<Opaque> implementation;
    };
}
