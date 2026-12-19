// Fields of classes derived from DB::IAST, for the check clickhouse-ast-owning-field.
// One function per case, with the class of the case inside it.
// A marker is on the first line of a declaration that is expected to be reported, one marker per reported field:
//   EXPECT: field <lines>                  with and without the option FollowRecords
//   EXPECT(FollowRecords): field <lines>   with the option FollowRecords only
// <lines> is the span the check states in its note: from the first line of the declaration to the line of the name.

#include "ast.h"

#include <array>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <variant>

using DB::ASTLeaf;
using DB::ASTPtr;
using DB::ASTs;
using DB::IAST;

// ---- the three owning pointers

void pointer_to_the_base()
{
    struct Node : IAST
    {
        ASTPtr child; // EXPECT: field 1
    };
}

void intrusive_pointer_to_a_derived_class()
{
    struct Node : IAST
    {
        boost::intrusive_ptr<ASTLeaf> leaf; // EXPECT: field 1
    };
}

// The class that the pointer is to is a node at any distance from the base.
void pointer_to_a_class_derived_through_another_class()
{
    struct Middle : ASTLeaf
    {
    };
    struct Deep : Middle
    {
    };
    struct Node : IAST
    {
        boost::intrusive_ptr<Deep> deep; // EXPECT: field 1
    };
}

void shared_pointer()
{
    struct Node : IAST
    {
        std::shared_ptr<ASTLeaf> leaf; // EXPECT: field 1
    };
}

void unique_pointer()
{
    struct Node : IAST
    {
        std::unique_ptr<IAST> child; // EXPECT: field 1
    };
}

void pointer_to_a_constant_node()
{
    struct Node : IAST
    {
        boost::intrusive_ptr<const ASTLeaf> leaf; // EXPECT: field 1
    };
}

void qualified_field()
{
    struct Node : IAST
    {
        const ASTPtr fixed; // EXPECT: field 1
        mutable ASTPtr cache; // EXPECT: field 1
    };
}

void pointer_behind_an_alias()
{
    using LeafPtr = boost::intrusive_ptr<ASTLeaf>;
    typedef LeafPtr Alias;
    struct Node : IAST
    {
        Alias leaf; // EXPECT: field 1
    };
}

// The node is named through an alias in the argument of the pointer.
void pointer_to_a_node_behind_an_alias()
{
    using Leaf = ASTLeaf;
    struct Node : IAST
    {
        boost::intrusive_ptr<Leaf> leaf; // EXPECT: field 1
    };
}

void field_with_an_initializer()
{
    struct Node : IAST
    {
        ASTPtr child = {}; // EXPECT: field 1
        ASTPtr other{}; // EXPECT: field 1
    };
}

// ---- which classes

void class_derived_through_another_class()
{
    struct Middle : IAST
    {
    };
    struct Node : Middle
    {
        ASTPtr child; // EXPECT: field 1
    };
}

void class_with_another_base_first()
{
    struct Mixin
    {
        int flags = 0;
    };
    struct Node : Mixin, protected ASTLeaf
    {
        ASTPtr child; // EXPECT: field 1
    };
}

// A limit: the field is declared in a class that is not a node, and the node inherits it. Not reported,
// with FollowRecords either: the option follows the type of a field, not the bases of the node.
void field_of_a_base_that_is_not_a_node()
{
    struct WithRewritten
    {
        ASTPtr rewritten;
        ASTs parts;
    };
    struct Node : IAST, WithRewritten
    {
        int position = 0;
    };
}

void class_that_is_not_a_node()
{
    struct Parser
    {
        ASTPtr result;
        ASTs list;
        std::shared_ptr<ASTLeaf> leaf;
    };
}

namespace Other
{

class IAST
{
public:
    std::vector<int> children;
};

// Templates with the names of the owning pointers.
template <typename T>
class intrusive_ptr
{
};

template <typename T>
class shared_ptr
{
};

template <typename T>
class unique_ptr
{
};

}

void class_derived_from_a_namesake_of_the_base()
{
    struct Node : Other::IAST
    {
        ASTPtr child;
    };
}

void class_inside_a_node()
{
    struct Node : IAST
    {
        struct Part
        {
            ASTPtr expression;
        };
        struct Inner : IAST
        {
            ASTPtr child; // EXPECT: field 1
        };
        int count = 0;
    };
}

// ---- what is not an owning pointer to a node

void plain_pointers()
{
    struct Node : IAST
    {
        ASTLeaf * leaf = nullptr;
        IAST * child = nullptr;
        const IAST * parent = nullptr;
        IAST & root;
        ASTPtr * slot = nullptr;
        ASTs * list = nullptr;
        ASTs & all;
        ASTPtr Node::* member = nullptr;
    };
}

void owning_pointer_to_something_else()
{
    struct Storage
    {
    };
    struct Node : IAST
    {
        std::shared_ptr<Storage> storage;
        std::unique_ptr<int> number;
        boost::intrusive_ptr<Storage> counted;
        std::shared_ptr<Other::IAST> namesake;
    };
}

// A limit: the class is only declared here, and it can be a node where it is defined. Not reported.
class ASTNeverDefined;

void owning_pointer_to_a_class_that_is_not_defined()
{
    struct Node : IAST
    {
        boost::intrusive_ptr<ASTNeverDefined> counted;
        std::shared_ptr<ASTNeverDefined> shared;
    };
}

void pointer_that_does_not_own()
{
    struct Node : IAST
    {
        std::weak_ptr<ASTLeaf> observed;
        Other::intrusive_ptr<ASTLeaf> namesake;
        Other::shared_ptr<ASTLeaf> second_namesake;
        Other::unique_ptr<IAST> third_namesake;
    };
}

// The node is the first argument of the pointer: its deleter is not what it points to.
void node_as_the_deleter()
{
    struct Deleter : IAST
    {
        void operator()(int *) const { }
    };
    struct Node : IAST
    {
        std::unique_ptr<int, Deleter> number;
    };
}

void containers_of_what_does_not_own()
{
    struct Node : IAST
    {
        std::vector<IAST *> children_in_order;
        std::vector<std::string> names;
        std::map<std::string, const ASTLeaf *> by_name;
        std::optional<ASTLeaf *> maybe;
        std::function<ASTPtr()> make;
        std::function<void(const ASTPtr &)> visit;
    };
}

void pointer_to_a_class_without_a_definition()
{
    struct Declared;
    struct Node : IAST
    {
        boost::intrusive_ptr<Declared> later;
    };
}

void what_is_not_a_field()
{
    struct Node : IAST
    {
        ASTPtr clone() const;
        void add(ASTPtr child, ASTs & list);
        using Children = ASTs;
        int count = 0;

        void method()
        {
            ASTPtr local;
            auto closure = [local] { return local.get(); };
            (void)closure;
        }
    };
}

// ---- templates that name an owning pointer in their arguments

void list_of_nodes()
{
    struct Node : IAST
    {
        ASTs list; // EXPECT: field 1
        std::vector<boost::intrusive_ptr<ASTLeaf>> leaves; // EXPECT: field 1
    };
}

void pointer_in_an_argument_that_is_not_the_first()
{
    struct Node : IAST
    {
        std::map<std::string, ASTPtr> by_name; // EXPECT: field 1
        std::pair<int, ASTPtr> numbered; // EXPECT: field 1
    };
}

void optional_pointer()
{
    struct Node : IAST
    {
        std::optional<ASTPtr> maybe; // EXPECT: field 1
    };
}

void array_template()
{
    struct Node : IAST
    {
        std::array<ASTPtr, 2> both; // EXPECT: field 1
    };
}

// The arguments are a pack.
void pointer_in_a_pack_of_arguments()
{
    struct Node : IAST
    {
        std::variant<int, ASTPtr> either; // EXPECT: field 1
        std::tuple<int, std::string, ASTPtr> three; // EXPECT: field 1
    };
}

void pointer_two_templates_deep()
{
    struct Node : IAST
    {
        std::optional<ASTs> lists; // EXPECT: field 1
        std::vector<std::pair<std::string, ASTPtr>> named; // EXPECT: field 1
        std::map<std::string, ASTs> lists_by_name; // EXPECT: field 1
        // No allocator among the arguments: `std::vector<T>` names `T` twice, in itself and in its allocator,
        // so a pointer under it is at two depths at once.
        std::optional<std::pair<int, ASTPtr>> keyed; // EXPECT: field 1
    };
}

void pointer_three_templates_deep()
{
    struct Node : IAST
    {
        std::map<int, std::vector<std::pair<std::string, ASTPtr>>> grouped; // EXPECT: field 1
    };
}

// The pointer is an argument at the fourth level.
void pointer_four_templates_deep()
{
    struct Node : IAST
    {
        std::optional<std::map<int, std::vector<std::pair<std::string, ASTPtr>>>> grouped; // EXPECT: field 1
    };
}

void owning_pointer_to_a_list_of_nodes()
{
    struct Node : IAST
    {
        std::shared_ptr<ASTs> shared_list; // EXPECT: field 1
    };
}

template <typename T>
struct Holder
{
    T * address = nullptr;
};

// Any template counts, also one that does not own what its arguments name.
void template_of_the_user()
{
    struct Node : IAST
    {
        Holder<ASTPtr> holder; // EXPECT: field 1
        std::reference_wrapper<ASTPtr> reference; // EXPECT: field 1
    };
}

// ---- arrays

void array_of_pointers()
{
    struct Node : IAST
    {
        ASTPtr both[2]; // EXPECT: field 1
        ASTs lists[2]; // EXPECT: field 1
    };
}

// Every dimension of the array is unwrapped.
void array_of_arrays()
{
    struct Node : IAST
    {
        ASTPtr grid[2][3]; // EXPECT: field 1
    };
}

void array_behind_an_alias()
{
    using Sides = ASTPtr[2];
    struct Node : IAST
    {
        Sides sides; // EXPECT: field 1
    };
}

// The array is an argument of a template, not the type of the field.
void array_of_pointers_as_an_argument_of_a_template()
{
    struct Node : IAST
    {
        std::unique_ptr<ASTPtr[]> pointers; // EXPECT: field 1
    };
}

// A limit: the pointer is to an array, and what the array is of is not looked at.
void owning_pointer_to_an_array_of_nodes()
{
    struct Node : IAST
    {
        std::unique_ptr<ASTLeaf[]> leaves;
    };
}

void array_of_what_does_not_own()
{
    struct Node : IAST
    {
        IAST * both[2] = {};
        int numbers[4] = {};
    };
}

// ---- the lines of the declaration

void several_fields_in_one_declaration()
{
    struct Node : IAST
    {
        // Both fields begin at the same token, so both findings are at one place.
        ASTPtr left, right; // EXPECT: field 1 // EXPECT: field 1
        ASTPtr first, // EXPECT: field 1 // EXPECT: field 2
            second;
        IAST * plain, * other;
    };
}

void type_and_name_on_several_lines()
{
    struct Node : IAST
    {
        std::map<std::string, // EXPECT: field 3
            ASTPtr>
            by_name;
        ASTPtr // EXPECT: field 2
            child;
    };
}

// The span ends at the name: the type is written before it.
void initializer_on_the_next_lines()
{
    struct Node : IAST
    {
        ASTPtr child = // EXPECT: field 1
            ASTPtr();
        ASTs // EXPECT: field 2
            list = {
                ASTPtr(),
                ASTPtr(),
            };
    };
}

void comment_and_attribute_before_the_declaration()
{
    struct Node : IAST
    {
        /// The comment is not a line of the declaration.
        ASTPtr child; // EXPECT: field 1
        [[maybe_unused]] ASTPtr unused; // EXPECT: field 1
    };
}

// The comment silences a finding from the first line of the declaration only.
void silenced_field()
{
    struct Node : IAST
    {
        ASTPtr silenced; // NOLINT(clickhouse-ast-owning-field)
        // NOLINTNEXTLINE(clickhouse-ast-owning-field)
        ASTPtr silenced_from_the_line_above;
        ASTPtr // NOLINT(clickhouse-ast-owning-field)
            silenced_on_its_first_line;
        ASTPtr // EXPECT: field 2
            not_silenced_on_its_second_line; // NOLINT(clickhouse-ast-owning-field)
    };
}

// ---- macros: the finding is at the call, on the lines of the call

#define CHILD(name) ASTPtr name
#define FIELD(type, name) type name
#define NODE_POINTER ASTPtr
#define JOINED(prefix, suffix) prefix##suffix

void field_from_the_body_of_a_macro()
{
    struct Node : IAST
    {
        CHILD(child); // EXPECT: field 1
        FIELD(ASTs, list); // EXPECT: field 1
        FIELD(int, count);
    };
}

void macro_call_on_several_lines()
{
    struct Node : IAST
    {
        FIELD( // EXPECT: field 4
            ASTs,
            list
        );
        ASTPtr child; // EXPECT: field 1
    };
}

void type_or_name_from_a_macro()
{
    struct Node : IAST
    {
        NODE_POINTER child; // EXPECT: field 1
        ASTPtr JOINED(first_, child); // EXPECT: field 1
        NODE_POINTER // EXPECT: field 4
            JOINED(
                second_,
                child);
    };
}

// The declaration begins here and names its field in another file: lines of two files count nothing.
void name_in_another_file()
{
    struct Node : IAST
    {
        ASTPtr
#include "pieces/name.inc"
        ASTPtr after; // EXPECT: field 1
    };
}
