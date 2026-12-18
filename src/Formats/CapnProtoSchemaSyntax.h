#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <memory>
#include <optional>
#include <string_view>

namespace DB
{

/// The syntax of the Cap'n Proto schema language, see https://capnproto.org/language.html
///
/// Only the parts of a schema that define the layout of messages are kept in the syntax tree:
/// structs with their fields, unions and groups, enums, type aliases and generic parameters.
/// Values (constants, default values of fields, annotations) and the methods of interfaces
/// are checked to be well-formed and are dropped.
namespace CapnProto
{

/// The limit for the nesting of brackets, blocks and nested expressions in a schema, as the parser is recursive.
constexpr size_t max_schema_nesting_depth = 1000;

[[noreturn]] void throwSchemaIsNestedTooDeeply();

/// To be called instead of `checkStackSize` in the functions that recurse over a schema. If the stack of the thread
/// is nearly exhausted, it is the schema that is nested too deeply for it, so it is reported in the same way
/// as when the limit above is exceeded. The allowed part of the stack depends on the build (it is small under TSan)
/// and on the thread, so it can be exhausted before the limit is reached.
void checkSchemaStackSize();

/// A type, or what a name stands for. For example, `List(Outer.Inner)` or `import "other.capnp".Message`.
struct Expression
{
    enum class Kind : UInt8
    {
        /// A number, a text, a list and so on.
        Value,
        /// `Name` is looked up in the declaration where it is written, then in the enclosing ones.
        RelativeName,
        /// `.Name` is looked up in the file.
        AbsoluteName,
        /// `import "path"` is another schema file.
        Import,
        /// `base.Name` is a declaration nested into another one.
        Member,
        /// `base(arguments)` is a generic type with its parameters.
        Application,
    };

    Kind kind = Kind::Value;
    /// The name or the path of the imported file.
    String name;
    std::unique_ptr<Expression> base;
    VectorWithMemoryTracking<Expression> arguments;
    /// `base(name = value)`, which is valid only for values.
    bool has_named_arguments = false;
    /// The height of the tree of this expression.
    UInt32 depth = 1;
    UInt32 line = 0;
};

struct Declaration
{
    enum class Kind : UInt8
    {
        File,
        /// `using Name = Target;` is an alias.
        Using,
        Const,
        Annotation,
        Enum,
        Enumerant,
        Struct,
        Field,
        /// The fields of a union share the space, and only one of them is set.
        /// A union without a name is a part of its struct: its fields are fields of the struct.
        Union,
        /// A group is a set of fields with a name. It is a part of its struct and not a separate object.
        Group,
        Interface,
        Method,
    };

    Kind kind = Kind::File;
    String name;
    /// `@N`: the number of an enumerant or of a field. A union may have a number too, a group has none.
    std::optional<UInt32> ordinal;
    /// The parameters of a generic struct or interface.
    VectorWithMemoryTracking<String> parameters;
    /// The type of a field or the target of an alias.
    Expression type;
    VectorWithMemoryTracking<Declaration> nested;
    UInt32 line = 0;
};

/// Parses the text of a schema file. The name of the file is used in error messages.
Declaration parseSchema(std::string_view text, const String & file_name);

}

}
