#include <Formats/CapnProtoSchemaCompiler.h>

#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/StringUtils.h>
#include <Formats/CapnProtoSchemaSyntax.h>
#include <Formats/CapnProtoStructLayout.h>
#include <Formats/FormatSchemaFile.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <filesystem>
#include <memory>
#include <utility>

#include <fmt/format.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_CAPN_PROTO_SCHEMA;
    extern const int FILE_DOESNT_EXIST;
    extern const int LOGICAL_ERROR;
}

namespace CapnProto
{

namespace
{

/// A generic struct can refer to itself with other parameters, such as `struct Tree(T) { children @0 :Tree(List(T)); }`,
/// which gives an infinite number of different structs. They are created only when they are used,
/// and this is the limit on how many of them one schema can use.
constexpr size_t max_generic_instances = 10000;

/// The types that are defined by the language.
enum class Builtin : UInt8
{
    Void,
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    Text,
    Data,
    List,
    /// The old name of `AnyPointer`.
    Object,
    AnyPointer,
    AnyStruct,
    AnyList,
    Capability,
};

constexpr std::pair<std::string_view, Builtin> builtin_names[] =
{
    {"Void", Builtin::Void},
    {"Bool", Builtin::Bool},
    {"Int8", Builtin::Int8},
    {"Int16", Builtin::Int16},
    {"Int32", Builtin::Int32},
    {"Int64", Builtin::Int64},
    {"UInt8", Builtin::UInt8},
    {"UInt16", Builtin::UInt16},
    {"UInt32", Builtin::UInt32},
    {"UInt64", Builtin::UInt64},
    {"Float32", Builtin::Float32},
    {"Float64", Builtin::Float64},
    {"Text", Builtin::Text},
    {"Data", Builtin::Data},
    {"List", Builtin::List},
    {"Object", Builtin::Object},
    {"AnyPointer", Builtin::AnyPointer},
    {"AnyStruct", Builtin::AnyStruct},
    {"AnyList", Builtin::AnyList},
    {"Capability", Builtin::Capability},
};

TypeKind getTypeKind(Builtin builtin)
{
    switch (builtin)
    {
        case Builtin::Void: return TypeKind::Void;
        case Builtin::Bool: return TypeKind::Bool;
        case Builtin::Int8: return TypeKind::Int8;
        case Builtin::Int16: return TypeKind::Int16;
        case Builtin::Int32: return TypeKind::Int32;
        case Builtin::Int64: return TypeKind::Int64;
        case Builtin::UInt8: return TypeKind::UInt8;
        case Builtin::UInt16: return TypeKind::UInt16;
        case Builtin::UInt32: return TypeKind::UInt32;
        case Builtin::UInt64: return TypeKind::UInt64;
        case Builtin::Float32: return TypeKind::Float32;
        case Builtin::Float64: return TypeKind::Float64;
        case Builtin::Text: return TypeKind::Text;
        case Builtin::Data: return TypeKind::Data;
        case Builtin::List: return TypeKind::List;
        case Builtin::Object:
        case Builtin::AnyPointer:
        case Builtin::AnyStruct:
        case Builtin::AnyList:
        case Builtin::Capability:
            return TypeKind::AnyPointer;
    }
}

struct Node;
struct Meaning;
using MeaningPtr = std::shared_ptr<const Meaning>;

/// The values of the parameters of generic declarations. A declaration that is absent has its parameters not set,
/// and a parameter that is not set is `AnyPointer`.
using Bindings = MapWithMemoryTracking<const Node *, VectorWithMemoryTracking<MeaningPtr>>;

/// What a name or an expression in a schema stands for.
struct Meaning
{
    enum class Kind : UInt8
    {
        Builtin,
        /// A declaration: a file, a struct, an enum and so on.
        Node,
        /// A parameter of a generic declaration.
        Parameter,
    };

    Kind kind = Kind::Builtin;
    Builtin builtin = Builtin::Void;
    /// The declaration, or the declaration that has the parameter.
    Node * node = nullptr;
    UInt32 parameter_index = 0;
    /// For a declaration: the parameters of the declaration itself, if they are set,
    /// and of the declarations it is nested into.
    Bindings bindings;
    /// The parameter of `List`, if it is set.
    MeaningPtr element;
    /// Whether it refers to parameters of generic declarations.
    bool has_parameters = false;
    /// The nesting of parameters.
    UInt32 depth = 1;
    /// The types that are the same for a message have the same number, see `Compiler::setTypeId`.
    UInt32 type_id = 0;
};

/// `using Name = Target;`
struct Alias
{
    const Declaration * declaration = nullptr;
    bool is_being_resolved = false;
    MeaningPtr target;
};

/// A field, a group or a union with a name.
struct CompiledMember
{
    String name;
    UInt32 offset = 0;
    std::optional<UInt16> discriminant;
    /// The type of a field. It can refer to the parameters of the struct and of the declarations the struct is nested into.
    MeaningPtr type;
    /// For a group and for a union with a name: its position in `CompiledStruct::groups`.
    std::optional<size_t> group;
};

struct CompiledGroup
{
    String name;
    UInt32 discriminant_offset = 0;
    VectorWithMemoryTracking<CompiledMember> members;
};

/// A struct with the layout of its fields. If the struct is generic, the types of the fields
/// depend on its parameters, and the layout does not: a parameter is always a pointer.
struct CompiledStruct
{
    StructSize size;
    /// The first one is the struct itself.
    VectorWithMemoryTracking<CompiledGroup> groups;
};

struct SourceFile;

/// A declaration that can be referred to by its name and can have other declarations inside.
struct Node
{
    const Declaration * declaration = nullptr;
    Node * parent = nullptr;
    SourceFile * file = nullptr;
    size_t id = 0;
    MapWithMemoryTracking<String, Node *> nested;
    MapWithMemoryTracking<String, Alias> aliases;
    VectorWithMemoryTracking<Node *> children;

    bool is_compiled = false;
    /// Whether the declarations it refers to are compiled as well.
    bool has_compiled_dependencies = false;
    CompiledStruct compiled_struct;
    const EnumSchema * enum_schema = nullptr;
};

struct SourceFile
{
    /// Relative to the directory of schemas.
    String path;
    Declaration syntax;
    Node * root = nullptr;
};

[[noreturn]] void throwError(const SourceFile & file, UInt32 line, const String & message)
{
    throw Exception(ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA, "Cannot parse CapnProto schema {}:{}: {}", file.path, line, message);
}

String toString(const Expression & expression)
{
    checkSchemaStackSize();

    switch (expression.kind)
    {
        case Expression::Kind::Value:
            return "<value>";
        case Expression::Kind::RelativeName:
            return expression.name;
        case Expression::Kind::AbsoluteName:
            return "." + expression.name;
        case Expression::Kind::Import:
            return "import \"" + expression.name + "\"";
        case Expression::Kind::Member:
            return toString(*expression.base) + "." + expression.name;
        case Expression::Kind::Application:
        {
            String result = toString(*expression.base) + "(";
            for (size_t i = 0; i < expression.arguments.size(); ++i)
            {
                if (i)
                    result += ", ";
                result += toString(expression.arguments[i]);
            }
            return result + ")";
        }
    }
}

/// The name of what an alias refers to, to tell an alias of a type from an alias of a constant.
std::string_view getTargetName(const Expression & expression)
{
    const Expression * current = &expression;
    while (current->kind == Expression::Kind::Application)
        current = current->base.get();

    switch (current->kind)
    {
        case Expression::Kind::RelativeName:
        case Expression::Kind::AbsoluteName:
        case Expression::Kind::Member:
            return current->name;
        default:
            return {};
    }
}

/// Applies a path to a directory. Both are relative to the directory of schemas, and so is the result.
/// Returns nothing if the path leads outside of the directory of schemas.
std::optional<String> resolvePath(std::string_view directory, std::string_view path)
{
    VectorWithMemoryTracking<std::string_view> parts;

    auto apply = [&](std::string_view components)
    {
        size_t pos = 0;
        while (pos < components.size())
        {
            size_t end = components.find('/', pos);
            if (end == std::string_view::npos)
                end = components.size();

            std::string_view component = components.substr(pos, end - pos);
            pos = end + 1;

            if (component.empty() || component == ".")
                continue;

            if (component == "..")
            {
                if (parts.empty())
                    return false;
                parts.pop_back();
            }
            else
                parts.push_back(component);
        }
        return true;
    };

    if (!apply(directory) || !apply(path) || parts.empty())
        return {};

    String result;
    for (const auto & part : parts)
    {
        if (!result.empty())
            result += '/';
        result += part;
    }
    return result;
}

using Names = SetWithMemoryTracking<String>;

/// Checks the names and the places of declarations.
void checkNames(const VectorWithMemoryTracking<Declaration> & declarations, Declaration::Kind parent_kind, Names & names, const SourceFile & file)
{
    checkSchemaStackSize();

    for (const auto & declaration : declarations)
    {
        const String & name = declaration.name;
        UInt32 line = declaration.line;

        if (!names.insert(name).second)
        {
            if (name.empty() && declaration.kind == Declaration::Kind::Union)
                throwError(file, line, "An unnamed union is already defined in this scope.");
            throwError(file, line, fmt::format("'{}' is already defined in this scope.", name));
        }

        bool is_type_name = false;
        switch (declaration.kind)
        {
            case Declaration::Kind::Using:
            {
                /// An alias of a constant or of an annotation is named as they are, and all the other aliases are named as types.
                std::string_view target_name = getTargetName(declaration.type);
                is_type_name = target_name.empty() || !isLowerAlphaASCII(target_name[0]);
                break;
            }
            case Declaration::Kind::Enum:
            case Declaration::Kind::Struct:
            case Declaration::Kind::Interface:
                is_type_name = true;
                break;
            default:
                break;
        }

        if (!name.empty())
        {
            if (is_type_name && !isUpperAlphaASCII(name[0]))
                throwError(file, line, "Type names must begin with a capital letter.");
            if (!is_type_name && !isLowerAlphaASCII(name[0]))
                throwError(file, line, "Non-type names must begin with a lower-case letter.");
            if (name.contains('_'))
                throwError(file, line, "Cap'n Proto declaration names should use camelCase and must not contain underscores.");
        }

        switch (declaration.kind)
        {
            case Declaration::Kind::Using:
            case Declaration::Kind::Const:
            case Declaration::Kind::Annotation:
            case Declaration::Kind::Enum:
            case Declaration::Kind::Struct:
            case Declaration::Kind::Interface:
                if (parent_kind != Declaration::Kind::File && parent_kind != Declaration::Kind::Struct && parent_kind != Declaration::Kind::Interface)
                    throwError(file, line, "This kind of declaration doesn't belong here.");
                break;
            case Declaration::Kind::Enumerant:
                if (parent_kind != Declaration::Kind::Enum)
                    throwError(file, line, "Enumerants can only appear in enums.");
                break;
            case Declaration::Kind::Method:
                if (parent_kind != Declaration::Kind::Interface)
                    throwError(file, line, "Methods can only appear in interfaces.");
                break;
            case Declaration::Kind::Field:
            case Declaration::Kind::Union:
            case Declaration::Kind::Group:
                if (parent_kind != Declaration::Kind::Struct && parent_kind != Declaration::Kind::Union && parent_kind != Declaration::Kind::Group)
                    throwError(file, line, "This declaration can only appear in structs.");

                if (name.empty())
                {
                    /// The members of a union without a name are in the scope of its struct.
                    checkNames(declaration.nested, declaration.kind, names, file);
                }
                else
                {
                    Names nested_names;
                    checkNames(declaration.nested, declaration.kind, nested_names, file);
                }
                break;
            case Declaration::Kind::File:
                throwError(file, line, "This kind of declaration doesn't belong here.");
        }
    }
}

/// The numbers of fields and of enumerants go from zero without gaps.
void checkOrdinal(UInt32 ordinal, UInt32 & expected_ordinal, const SourceFile & file, UInt32 line)
{
    if (ordinal < expected_ordinal)
        throwError(file, line, "Duplicate ordinal number.");
    if (ordinal > expected_ordinal)
        throwError(file, line, fmt::format("Skipped ordinal @{}. Ordinals must be sequential with no holes.", expected_ordinal));
    ++expected_ordinal;
}

/// The numbers of the types and the functions that create the types. Both the compilation of the declarations
/// and the creation of the structs create types, so it is a base of `Compiler` and of `Instantiation`.
class TypeBuilder
{
protected:
    /// A type can be referred to many times inside of another type, and the number of the references can double
    /// with every step: `using B = Pair(A, A); using C = Pair(B, B);` and so on. The types are a graph for this reason,
    /// and not a tree: a type that is referred to many times is one object, and the functions below keep it this way.
    /// Whatever goes over a type has to visit an object once, or it takes exponential time.

    UInt32 getTypeId(String key)
    {
        return type_ids.emplace(std::move(key), static_cast<UInt32>(type_ids.size() + 1)).first->second;
    }

    /// Gives the number to a type which is being created. The types that are represented in the same way in a message
    /// (see `materialize`) have the same number. The number is found by the numbers of the parameters
    /// and not by their descriptions, as a description of a type is as long as the tree of it.
    void setTypeId(Meaning & meaning)
    {
        String key;
        switch (meaning.kind)
        {
            case Meaning::Kind::Parameter:
                key = any_pointer_type_key;
                break;
            case Meaning::Kind::Builtin:
            {
                if (meaning.builtin == Builtin::List && meaning.element)
                    key = "[" + DB::toString(meaning.element->type_id) + "]";
                else if (getTypeKind(meaning.builtin) == TypeKind::AnyPointer)
                    key = any_pointer_type_key;
                else
                    key = "b" + DB::toString(static_cast<UInt32>(meaning.builtin));
                break;
            }
            case Meaning::Kind::Node:
            {
                switch (meaning.node->declaration->kind)
                {
                    case Declaration::Kind::Struct:
                        key = getStructKey(*meaning.node, meaning.bindings);
                        break;
                    case Declaration::Kind::Enum:
                        key = "e" + DB::toString(meaning.node->id);
                        break;
                    default:
                        key = "i";
                        break;
                }
                break;
            }
        }
        meaning.type_id = getTypeId(std::move(key));
    }

    MeaningPtr makeBuiltin(Builtin builtin)
    {
        auto result = std::make_shared<Meaning>();
        result->builtin = builtin;
        setTypeId(*result);
        return result;
    }

    MeaningPtr makeParameter(Node & node, size_t index)
    {
        auto result = std::make_shared<Meaning>();
        result->kind = Meaning::Kind::Parameter;
        result->node = &node;
        result->parameter_index = static_cast<UInt32>(index);
        result->has_parameters = true;
        setTypeId(*result);
        return result;
    }

    MeaningPtr makeList(MeaningPtr element)
    {
        auto result = std::make_shared<Meaning>();
        result->builtin = Builtin::List;
        result->has_parameters = element->has_parameters;
        result->depth = element->depth + 1;
        result->element = std::move(element);
        if (result->depth > max_schema_nesting_depth)
            throwSchemaIsNestedTooDeeply();
        setTypeId(*result);
        return result;
    }

    MeaningPtr makeNode(Node & node, Bindings bindings)
    {
        auto result = std::make_shared<Meaning>();
        result->kind = Meaning::Kind::Node;
        result->node = &node;
        for (const auto & [_, arguments] : bindings)
        {
            for (const auto & argument : arguments)
            {
                result->has_parameters |= argument->has_parameters;
                result->depth = std::max(result->depth, argument->depth + 1);
            }
        }
        result->bindings = std::move(bindings);
        if (result->depth > max_schema_nesting_depth)
            throwSchemaIsNestedTooDeeply();
        setTypeId(*result);
        return result;
    }

    /// The parameters of a declaration and of the declarations it is nested into, as they are seen from inside of it.
    Bindings getOwnBindings(Node & scope)
    {
        Bindings bindings;
        for (Node * node = &scope; node; node = node->parent)
        {
            const auto & parameters = node->declaration->parameters;
            if (parameters.empty())
                continue;

            auto & arguments = bindings[node];
            arguments.reserve(parameters.size());
            for (size_t i = 0; i < parameters.size(); ++i)
                arguments.push_back(makeParameter(*node, i));
        }
        return bindings;
    }

    /// Replaces the parameters of generic declarations with their values.
    MeaningPtr substitute(const MeaningPtr & meaning, const Bindings & bindings)
    {
        if (!meaning->has_parameters)
            return meaning;

        /// A type that is referred to many times is replaced once, so it is one object in the result as well.
        MapWithMemoryTracking<const Meaning *, MeaningPtr> replaced;
        return substitute(meaning, bindings, replaced);
    }

    MeaningPtr substitute(const MeaningPtr & meaning, const Bindings & bindings, MapWithMemoryTracking<const Meaning *, MeaningPtr> & replaced)
    {
        if (!meaning->has_parameters)
            return meaning;

        if (auto it = replaced.find(meaning.get()); it != replaced.end())
            return it->second;

        checkSchemaStackSize();

        MeaningPtr result;
        switch (meaning->kind)
        {
            case Meaning::Kind::Parameter:
            {
                auto it = bindings.find(meaning->node);
                if (it == bindings.end() || meaning->parameter_index >= it->second.size())
                    result = makeBuiltin(Builtin::AnyPointer);
                else
                    result = it->second[meaning->parameter_index];
                break;
            }
            case Meaning::Kind::Builtin:
            {
                result = makeList(substitute(meaning->element, bindings, replaced));
                break;
            }
            case Meaning::Kind::Node:
            {
                Bindings result_bindings;
                for (const auto & [node, arguments] : meaning->bindings)
                {
                    auto & result_arguments = result_bindings[node];
                    result_arguments.reserve(arguments.size());
                    for (const auto & argument : arguments)
                        result_arguments.push_back(substitute(argument, bindings, replaced));
                }
                result = makeNode(*meaning->node, std::move(result_bindings));
                break;
            }
        }

        replaced.emplace(meaning.get(), result);
        return result;
    }

    /// A key for a struct with the values of its parameters. A parameter that is not set is `AnyPointer`.
    String getStructKey(const Node & node, const Bindings & bindings)
    {
        String key = DB::toString(node.id);
        for (const Node * scope = &node; scope; scope = scope->parent)
        {
            size_t parameter_count = scope->declaration->parameters.size();
            if (!parameter_count)
                continue;

            key += '(';
            auto it = bindings.find(scope);
            for (size_t i = 0; i < parameter_count; ++i)
            {
                if (i)
                    key += ',';
                bool is_set = it != bindings.end() && i < it->second.size();
                key += DB::toString(is_set ? it->second[i]->type_id : getTypeId(any_pointer_type_key));
            }
            key += ')';
        }
        return key;
    }

    /// The numbers of the types by their keys.
    static constexpr auto any_pointer_type_key = "*";
    MapWithMemoryTracking<String, UInt32> type_ids;
};

/// It reads the files and compiles the declarations, with the layout of the structs, at once in `compile`.
/// Nothing changes them afterwards: the structs with the values of the parameters of generic declarations
/// are created by `Instantiation`.
class Compiler final : public TypeBuilder
{
public:
    explicit Compiler(const String & schema_directory_) : schema_directory(schema_directory_) { }

    /// Returns the message.
    MeaningPtr compile(
        const String & schema_path, const std::optional<String> & schema_content, const String & message_name, FormatSchemaFiles & read_files_)
    {
        read_files = &read_files_;
        SCOPE_EXIT({ read_files = nullptr; });

        SourceFile * file = nullptr;
        if (auto path = resolvePath({}, schema_path))
            file = schema_content ? &addFile(*path, *schema_content) : tryLoadFile(*path);

        if (!file)
            throw Exception(
                ErrorCodes::FILE_DOESNT_EXIST,
                "Cannot open CapnProto schema, file {} doesn't exists",
                (std::filesystem::path(schema_directory) / schema_path).string());

        /// Check the whole file, and not only the types the message refers to.
        compileTree(*file->root);

        MeaningPtr message;
        if (auto it = file->root->nested.find(message_name); it != file->root->nested.end())
        {
            message = makeNode(*it->second, {});
        }
        else if (auto alias = file->root->aliases.find(message_name); alias != file->root->aliases.end())
        {
            auto target = resolveAlias(*file->root, alias->second);
            if (target->kind == Meaning::Kind::Node)
                message = target;
        }

        if (!message)
            throw Exception(ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA, "CapnProto schema doesn't contain message with name {}", message_name);

        if (message->node->declaration->kind != Declaration::Kind::Struct)
            throw Exception(
                ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA,
                "The declaration with name {} in CapnProto schema is not a struct, so it cannot be used as a message",
                message_name);

        compileDependencies(*message);
        return message;
    }

    /// Finds what a type expression stands for in a declaration.
    MeaningPtr resolve(const Expression & expression, Node & scope)
    {
        checkSchemaStackSize();
        ++resolution_depth;
        if (resolution_depth > max_schema_nesting_depth)
            throwSchemaIsNestedTooDeeply();
        SCOPE_EXIT({ --resolution_depth; });

        const SourceFile & file = *scope.file;
        switch (expression.kind)
        {
            case Expression::Kind::Value:
                throwError(file, expression.line, "Expected name.");
            case Expression::Kind::RelativeName:
                return lookup(expression, scope);
            case Expression::Kind::AbsoluteName:
            {
                if (auto result = findMember(*file.root, expression.name, {}))
                    return result;
                throwError(file, expression.line, fmt::format("Not defined: {}", expression.name));
            }
            case Expression::Kind::Import:
            {
                SourceFile * imported = nullptr;
                bool is_absolute = expression.name.starts_with('/');
                std::string_view directory;
                if (auto pos = file.path.rfind('/'); !is_absolute && pos != String::npos)
                    directory = std::string_view(file.path).substr(0, pos);

                if (auto path = resolvePath(directory, expression.name))
                    imported = tryLoadFile(*path);

                if (!imported)
                    throwError(file, expression.line, fmt::format("Import failed: {}", expression.name));
                return makeNode(*imported->root, {});
            }
            case Expression::Kind::Member:
            {
                auto base = resolve(*expression.base, scope);
                if (base->kind == Meaning::Kind::Node)
                    if (auto result = findMember(*base->node, expression.name, base->bindings))
                        return result;
                throwError(file, expression.line, fmt::format("'{}' has no member named '{}'", toString(*expression.base), expression.name));
            }
            case Expression::Kind::Application:
                return apply(expression, scope);
        }
    }

    /// Checks that it can be the type of a field.
    void validateType(const Meaning & meaning, const Expression & source, const SourceFile & file)
    {
        checkSchemaStackSize();

        switch (meaning.kind)
        {
            case Meaning::Kind::Parameter:
                return;
            case Meaning::Kind::Builtin:
            {
                if (meaning.builtin == Builtin::Object)
                    throwError(file, source.line, "As of Cap'n Proto 0.4, 'Object' has been renamed to 'AnyPointer'.");

                if (meaning.builtin == Builtin::List)
                {
                    if (!meaning.element)
                        throwError(file, source.line, "'List' requires exactly one parameter.");

                    validateType(*meaning.element, source, file);

                    if (meaning.element->kind == Meaning::Kind::Builtin && meaning.element->builtin == Builtin::AnyPointer)
                        throwError(file, source.line, "'List(AnyPointer)' is not supported.");
                    if (meaning.element->kind == Meaning::Kind::Builtin && meaning.element->builtin == Builtin::AnyStruct)
                        throwError(file, source.line, "'List(AnyStruct)' is not supported.");
                }
                return;
            }
            case Meaning::Kind::Node:
            {
                switch (meaning.node->declaration->kind)
                {
                    case Declaration::Kind::Enum:
                    case Declaration::Kind::Struct:
                    case Declaration::Kind::Interface:
                        return;
                    default:
                        throwError(file, source.line, fmt::format("'{}' is not a type.", toString(source)));
                }
            }
        }
    }

private:
    /// Compiles the declarations which the type refers to, and the declarations which they refer to, and so on.
    /// There is a finite number of them, unlike the structs with the values of the parameters:
    /// the declaration of a generic struct is compiled once, whatever its parameters are.
    void compileDependencies(const Meaning & type)
    {
        /// The types are owned by the caller and by the declarations, which are compiled only once.
        VectorWithMemoryTracking<const Meaning *> queue;
        SetWithMemoryTracking<const Meaning *> visited;
        queue.push_back(&type);
        while (!queue.empty())
        {
            const Meaning & meaning = *queue.back();
            queue.pop_back();

            if (!visited.insert(&meaning).second)
                continue;

            if (meaning.element)
                queue.push_back(meaning.element.get());

            if (meaning.kind != Meaning::Kind::Node)
                continue;

            for (const auto & [_, arguments] : meaning.bindings)
                for (const auto & argument : arguments)
                    queue.push_back(argument.get());

            Node & node = *meaning.node;
            Declaration::Kind kind = node.declaration->kind;
            if (kind != Declaration::Kind::Struct && kind != Declaration::Kind::Enum)
                continue;

            if (std::exchange(node.has_compiled_dependencies, true))
                continue;

            compileNode(node);
            for (const auto & group : node.compiled_struct.groups)
                for (const auto & member : group.members)
                    if (member.type)
                        queue.push_back(member.type.get());
        }
    }

    SourceFile * tryLoadFile(const String & path)
    {
        if (auto it = files.find(path); it != files.end())
            return &it->second;

        auto full_path = std::filesystem::path(schema_directory) / path;
        auto file = FormatSchemaFile::stat(full_path.string());
        if (!file)
            return nullptr;
        read_files->push_back(std::move(*file));

        String text;
        {
            ReadBufferFromFile in(full_path.string());
            readStringUntilEOF(text, in);
        }

        return &addFile(path, text);
    }

    /// A file added with its text is not read from the directory afterwards, also when another file imports it.
    SourceFile & addFile(const String & path, std::string_view text)
    {
        SourceFile & file = files[path];
        file.path = path;
        file.syntax = parseSchema(text, path);
        file.root = &addNode(file.syntax, nullptr, file);
        return file;
    }

    Node & addNode(const Declaration & declaration, Node * parent, SourceFile & file)
    {
        checkSchemaStackSize();

        Node & node = nodes.emplace_back();
        node.declaration = &declaration;
        node.parent = parent;
        node.file = &file;
        node.id = nodes.size();

        for (const auto & nested : declaration.nested)
        {
            switch (nested.kind)
            {
                case Declaration::Kind::Const:
                case Declaration::Kind::Annotation:
                case Declaration::Kind::Enum:
                case Declaration::Kind::Struct:
                case Declaration::Kind::Interface:
                {
                    Node & child = addNode(nested, &node, file);
                    node.children.push_back(&child);
                    node.nested.emplace(nested.name, &child);
                    break;
                }
                case Declaration::Kind::Using:
                    node.aliases.emplace(nested.name, Alias{.declaration = &nested, .is_being_resolved = false, .target = nullptr});
                    break;
                default:
                    break;
            }
        }

        return node;
    }

    MeaningPtr resolveAlias(Node & owner, Alias & alias)
    {
        if (alias.target)
            return alias.target;

        /// The alias refers to itself.
        if (alias.is_being_resolved)
            throwError(*owner.file, alias.declaration->line, fmt::format("Not defined: {}", alias.declaration->name));

        alias.is_being_resolved = true;
        SCOPE_EXIT({ alias.is_being_resolved = false; });

        alias.target = resolve(alias.declaration->type, owner);
        return alias.target;
    }

    /// Finds a declaration or an alias inside of a declaration.
    /// `bindings` are the parameters of the declaration and of the declarations it is nested into.
    MeaningPtr findMember(Node & node, const String & name, const Bindings & bindings)
    {
        if (auto it = node.nested.find(name); it != node.nested.end())
            return makeNode(*it->second, bindings);

        if (auto it = node.aliases.find(name); it != node.aliases.end())
            return substitute(resolveAlias(node, it->second), bindings);

        return nullptr;
    }

    /// Finds a name in a declaration, then in the declarations it is nested into, then in the types of the language.
    MeaningPtr lookup(const Expression & expression, Node & scope)
    {
        const String & name = expression.name;
        for (Node * node = &scope; node; node = node->parent)
        {
            if (auto it = node->nested.find(name); it != node->nested.end())
                return makeNode(*it->second, getOwnBindings(*node));

            /// The alias is seen from inside of the declaration where it is defined, so its parameters stay as they are.
            /// The same object is returned every time, so that a type which refers to the alias twice refers to one object.
            if (auto it = node->aliases.find(name); it != node->aliases.end())
                return resolveAlias(*node, it->second);

            const auto & parameters = node->declaration->parameters;
            for (size_t i = 0; i < parameters.size(); ++i)
                if (parameters[i] == name)
                    return makeParameter(*node, i);
        }

        for (const auto & [builtin_name, builtin] : builtin_names)
            if (builtin_name == name)
                return makeBuiltin(builtin);

        throwError(*scope.file, expression.line, fmt::format("Not defined: {}", name));
    }

    /// Only objects can be the values of parameters, because a parameter is stored as a pointer.
    static bool isPointerType(const Meaning & meaning)
    {
        switch (meaning.kind)
        {
            case Meaning::Kind::Parameter:
                return true;
            case Meaning::Kind::Builtin:
                return meaning.builtin == Builtin::List || meaning.builtin == Builtin::Text || meaning.builtin == Builtin::Data
                    || meaning.builtin == Builtin::AnyPointer;
            case Meaning::Kind::Node:
                return meaning.node->declaration->kind == Declaration::Kind::Struct
                    || meaning.node->declaration->kind == Declaration::Kind::Interface;
        }
    }

    /// `List(Element)` or `Generic(Parameter, ...)`
    MeaningPtr apply(const Expression & expression, Node & scope)
    {
        const SourceFile & file = *scope.file;
        auto base = resolve(*expression.base, scope);

        if (expression.has_named_arguments)
            throwError(file, expression.line, "Named parameter not allowed here.");

        VectorWithMemoryTracking<MeaningPtr> arguments;
        arguments.reserve(expression.arguments.size());
        for (const auto & argument : expression.arguments)
            arguments.push_back(resolve(argument, scope));

        /// The reference implementation ignores the parameters of a parameter.
        if (base->kind == Meaning::Kind::Parameter)
            return base;

        bool is_list = base->kind == Meaning::Kind::Builtin && base->builtin == Builtin::List;
        size_t parameter_count = 0;
        bool is_applied = false;
        if (base->kind == Meaning::Kind::Builtin)
        {
            parameter_count = is_list ? 1 : 0;
            is_applied = base->element != nullptr;
        }
        else
        {
            parameter_count = base->node->declaration->parameters.size();
            is_applied = base->bindings.contains(base->node);
        }

        if (is_applied)
            throwError(file, expression.line, "Double-application of generic parameters.");
        if (arguments.size() > parameter_count)
            throwError(file, expression.line, parameter_count ? "Too many generic parameters." : "Declaration does not accept generic parameters.");
        if (arguments.size() < parameter_count)
            throwError(file, expression.line, "Not enough generic parameters.");

        if (arguments.empty())
            return base;

        if (is_list)
            return makeList(arguments[0]);

        for (size_t i = 0; i < arguments.size(); ++i)
        {
            if (!isPointerType(*arguments[i]))
                throwError(file, expression.arguments[i].line, "Sorry, only pointer types can be used as generic parameters.");
            validateType(*arguments[i], expression.arguments[i], file);
        }

        Bindings bindings = base->bindings;
        bindings[base->node] = std::move(arguments);
        return makeNode(*base->node, std::move(bindings));
    }

    void compileNode(Node & node)
    {
        if (node.is_compiled)
            return;
        node.is_compiled = true;

        const Declaration & declaration = *node.declaration;
        switch (declaration.kind)
        {
            case Declaration::Kind::File:
            case Declaration::Kind::Interface:
            {
                Names names;
                checkNames(declaration.nested, declaration.kind, names, *node.file);
                break;
            }
            case Declaration::Kind::Enum:
                compileEnum(node);
                break;
            case Declaration::Kind::Struct:
                compileStruct(node);
                break;
            default:
                break;
        }
    }

    void compileTree(Node & node)
    {
        checkSchemaStackSize();
        compileNode(node);
        for (Node * child : node.children)
            compileTree(*child);
    }

    void compileEnum(Node & node)
    {
        const Declaration & declaration = *node.declaration;
        const SourceFile & file = *node.file;

        Names names;
        checkNames(declaration.nested, Declaration::Kind::Enum, names, file);

        VectorWithMemoryTracking<const Declaration *> enumerants;
        for (const auto & nested : declaration.nested)
            if (nested.kind == Declaration::Kind::Enumerant)
                enumerants.push_back(&nested);

        std::stable_sort(enumerants.begin(), enumerants.end(), [](const Declaration * lhs, const Declaration * rhs)
        {
            return *lhs->ordinal < *rhs->ordinal;
        });

        EnumSchema & schema = enums.emplace_back();
        schema.name = declaration.name;
        schema.enumerants.reserve(enumerants.size());

        UInt32 expected_ordinal = 0;
        for (const auto * enumerant : enumerants)
        {
            checkOrdinal(*enumerant->ordinal, expected_ordinal, file, enumerant->line);
            schema.enumerants.push_back(enumerant->name);
        }

        node.enum_schema = &schema;
    }

    void compileStruct(Node & node);

    /// The compiler outlives the call which has created it, so it has its own copy.
    const String schema_directory;
    /// The files that `compile` reads from the directory, with their state before they are read.
    FormatSchemaFiles * read_files = nullptr;

    MapWithMemoryTracking<String, SourceFile> files;
    DequeWithMemoryTracking<Node> nodes;
    DequeWithMemoryTracking<EnumSchema> enums;
    size_t resolution_depth = 0;
};
/// Places the members of a struct. The order of the steps is as in the reference implementation
/// (the class `StructTranslator` in `node-translator.c++`), because the layout depends on it.
class StructTranslator
{
public:
    StructTranslator(Compiler & compiler_, Node & node_) : compiler(compiler_), node(node_), file(*node_.file) { }

    void translate(CompiledStruct & result)
    {
        Member & root = members.emplace_back();
        traverseStructOrGroup(node.declaration->nested, root, layout.getTop());

        /// The members get their places in the order of their numbers.
        std::stable_sort(members_by_ordinal.begin(), members_by_ordinal.end(), [](const auto & lhs, const auto & rhs)
        {
            return lhs.first < rhs.first;
        });

        UInt32 expected_ordinal = 0;
        for (const auto & [ordinal, member] : members_by_ordinal)
        {
            checkOrdinal(ordinal, expected_ordinal, file, member->declaration->line);
            initialize(*member);

            if (member->declaration->kind == Declaration::Kind::Field)
            {
                member->type = compiler.resolve(member->declaration->type, node);
                compiler.validateType(*member->type, member->declaration->type, file);
                placeField(*member);
            }
            else if (!member->union_scope->addDiscriminant())
            {
                throwError(
                    file,
                    member->declaration->line,
                    "Union ordinal, if specified, must be greater than no more than one of its member ordinals "
                    "(i.e. there can only be one field retroactively unionized).");
            }
        }

        finishGroup(root);
        for (Member & member : members)
            if (member.declaration && member.declaration->kind != Declaration::Kind::Field)
                finishGroup(member);

        if (layout.getDataWordCount() > std::numeric_limits<UInt16>::max() || layout.getPointerCount() > std::numeric_limits<UInt16>::max())
            throwError(file, node.declaration->line, fmt::format("The struct '{}' is too large.", node.declaration->name));

        result.size.data_words = static_cast<UInt16>(layout.getDataWordCount());
        result.size.pointers = static_cast<UInt16>(layout.getPointerCount());

        result.groups.resize(group_count);
        for (const Member & member : members)
        {
            CompiledGroup * group = nullptr;
            if (!member.declaration)
            {
                group = &result.groups.front();
                group->name = node.declaration->name;
            }
            else
            {
                CompiledGroup & parent_group = result.groups[member.parent->group];
                CompiledMember & compiled_member = parent_group.members[member.index];
                compiled_member.name = member.declaration->name;
                compiled_member.offset = member.offset;
                compiled_member.discriminant = member.discriminant;
                compiled_member.type = member.type;
                if (member.declaration->kind != Declaration::Kind::Field)
                {
                    compiled_member.group = member.group;
                    group = &result.groups[member.group];
                    group->name = member.declaration->name;
                }
            }

            if (group)
            {
                group->discriminant_offset = member.discriminant_offset;
                group->members.resize(member.child_count);
            }
        }
    }

private:
    /// The struct itself (it has no declaration here), a field, a group or a union with a name.
    /// The fields of a union without a name are members of what contains the union.
    struct Member
    {
        Member * parent = nullptr;
        const Declaration * declaration = nullptr;
        bool is_in_union = false;
        bool is_initialized = false;
        /// The position among the members of the parent. It is known when the member, or the first field in it,
        /// gets its place.
        UInt32 index = 0;
        UInt32 child_count = 0;
        UInt32 child_initialized_count = 0;
        /// The number of the members of the union that have their tags.
        UInt32 union_discriminant_count = 0;
        std::optional<UInt16> discriminant;
        /// Where a field is placed.
        StructLayout::Scope * field_scope = nullptr;
        /// The union of the struct or of the group, or the union itself.
        StructLayout::Union * union_scope = nullptr;
        UInt32 discriminant_offset = 0;
        /// The position in `CompiledStruct::groups`, if it is not a field.
        size_t group = 0;
        UInt32 offset = 0;
        MeaningPtr type;
    };

    Member & addMember(Member & parent, const Declaration & declaration, bool is_in_union)
    {
        ++parent.child_count;
        Member & member = members.emplace_back();
        member.parent = &parent;
        member.declaration = &declaration;
        member.is_in_union = is_in_union;
        if (declaration.kind != Declaration::Kind::Field)
        {
            member.group = group_count;
            ++group_count;
        }
        return member;
    }

    void addOrdinal(Member & member)
    {
        if (member.declaration->ordinal)
            members_by_ordinal.emplace_back(*member.declaration->ordinal, &member);
    }

    void traverseStructOrGroup(const VectorWithMemoryTracking<Declaration> & declarations, Member & parent, StructLayout::Scope & scope)
    {
        checkSchemaStackSize();

        for (const auto & declaration : declarations)
        {
            switch (declaration.kind)
            {
                case Declaration::Kind::Field:
                {
                    Member & member = addMember(parent, declaration, false);
                    member.field_scope = &scope;
                    addOrdinal(member);
                    break;
                }
                case Declaration::Kind::Union:
                {
                    StructLayout::Union & union_scope = layout.addUnion(scope);
                    Member & member = declaration.name.empty() ? parent : addMember(parent, declaration, false);
                    member.union_scope = &union_scope;
                    traverseUnion(declaration, member, union_scope);
                    if (!declaration.name.empty())
                        addOrdinal(member);
                    break;
                }
                case Declaration::Kind::Group:
                {
                    /// The fields of a group are placed as if they were fields of what contains the group.
                    Member & member = addMember(parent, declaration, false);
                    traverseGroup(declaration, member, scope);
                    break;
                }
                default:
                    break;
            }
        }
    }

    void traverseGroup(const Declaration & declaration, Member & member, StructLayout::Scope & scope)
    {
        if (declaration.nested.empty())
            throwError(file, declaration.line, "Group must have at least one member.");
        traverseStructOrGroup(declaration.nested, member, scope);
    }

    void traverseUnion(const Declaration & union_declaration, Member & parent, StructLayout::Union & union_scope)
    {
        checkSchemaStackSize();

        if (union_declaration.nested.size() < 2)
            throwError(file, union_declaration.line, "Union must have at least two members.");

        for (const auto & declaration : union_declaration.nested)
        {
            switch (declaration.kind)
            {
                case Declaration::Kind::Field:
                {
                    /// A field of a union is placed as a group of one field.
                    Member & member = addMember(parent, declaration, true);
                    member.field_scope = &layout.addGroup(union_scope);
                    addOrdinal(member);
                    break;
                }
                case Declaration::Kind::Union:
                {
                    if (declaration.name.empty())
                        throwError(file, declaration.line, "Unions cannot contain unnamed unions.");

                    /// A union in a union is placed as a group of one union.
                    StructLayout::Union & nested_union_scope = layout.addUnion(layout.addGroup(union_scope));
                    Member & member = addMember(parent, declaration, true);
                    member.union_scope = &nested_union_scope;
                    traverseUnion(declaration, member, nested_union_scope);
                    addOrdinal(member);
                    break;
                }
                case Declaration::Kind::Group:
                {
                    StructLayout::Scope & group_scope = layout.addGroup(union_scope);
                    Member & member = addMember(parent, declaration, true);
                    traverseGroup(declaration, member, group_scope);
                    break;
                }
                default:
                    break;
            }
        }
    }

    /// Gives the member its position among the members of its parent and its tag, if it is in a union.
    /// A group gets its position when its first field does.
    void initialize(Member & member)
    {
        if (member.is_initialized)
            return;
        member.is_initialized = true;

        Member & parent = *member.parent;
        member.index = parent.child_initialized_count;
        if (parent.child_initialized_count == 0 && parent.parent)
            initialize(parent);
        ++parent.child_initialized_count;

        if (member.is_in_union)
        {
            if (parent.union_discriminant_count > std::numeric_limits<UInt16>::max())
                throwError(file, member.declaration->line, "Too many members in a union.");
            member.discriminant = static_cast<UInt16>(parent.union_discriminant_count);
            ++parent.union_discriminant_count;
        }
    }

    void placeField(Member & member)
    {
        enum class Size : int8_t
        {
            Pointer = -2,
            Void = -1,
            Bit = 0,
            Byte = 3,
            TwoBytes = 4,
            FourBytes = 5,
            EightBytes = 6,
        };

        Size size = Size::Pointer;
        const Meaning & type = *member.type;
        if (type.kind == Meaning::Kind::Node)
        {
            if (type.node->declaration->kind == Declaration::Kind::Enum)
                size = Size::TwoBytes;
        }
        else if (type.kind == Meaning::Kind::Builtin)
        {
            switch (type.builtin)
            {
                case Builtin::Void:
                    size = Size::Void;
                    break;
                case Builtin::Bool:
                    size = Size::Bit;
                    break;
                case Builtin::Int8:
                case Builtin::UInt8:
                    size = Size::Byte;
                    break;
                case Builtin::Int16:
                case Builtin::UInt16:
                    size = Size::TwoBytes;
                    break;
                case Builtin::Int32:
                case Builtin::UInt32:
                case Builtin::Float32:
                    size = Size::FourBytes;
                    break;
                case Builtin::Int64:
                case Builtin::UInt64:
                case Builtin::Float64:
                    size = Size::EightBytes;
                    break;
                default:
                    break;
            }
        }

        try
        {
            if (size == Size::Pointer)
                member.offset = member.field_scope->addPointer();
            else if (size == Size::Void)
                member.field_scope->addVoid();
            else
                member.offset = member.field_scope->addData(static_cast<UInt32>(size));
        }
        catch (Exception & e)
        {
            e.addMessage("While placing the field '{}' at {}:{}", member.declaration->name, file.path, member.declaration->line);
            throw;
        }
    }

    void finishGroup(Member & member)
    {
        if (member.union_scope)
        {
            /// The tag of the union, if it has not got its place yet.
            member.union_scope->addDiscriminant();
            member.discriminant_offset = *member.union_scope->getDiscriminantOffset();
        }

        if (member.parent)
            initialize(member);
    }

    Compiler & compiler;
    Node & node;
    const SourceFile & file;

    StructLayout layout;
    DequeWithMemoryTracking<Member> members;
    VectorWithMemoryTracking<std::pair<UInt32, Member *>> members_by_ordinal;
    size_t group_count = 1;
};

void Compiler::compileStruct(Node & node)
{
    Names names;
    checkNames(node.declaration->nested, Declaration::Kind::Struct, names, *node.file);

    StructTranslator(*this, node).translate(node.compiled_struct);
}


}

class CompiledSchema
{
public:
    explicit CompiledSchema(const String & schema_directory) : compiler(schema_directory) { }

    Compiler compiler;
    MeaningPtr message;
};

namespace
{

/// Creates the structs with the values of the parameters of generic declarations when they are asked for,
/// see `IStructFieldsSource`. Nothing is read or checked at that time. The compiled schema is only read:
/// the new types are numbered in a copy of its numbers, so several instantiations can use it at once.
class Instantiation final : public TypeBuilder, public IStructFieldsSource
{
public:
    Instantiation(std::shared_ptr<const CompiledSchema> compiled_, SchemaStorage & storage_)
        : TypeBuilder(compiled_->compiler), compiled(std::move(compiled_)), storage(storage_)
    {
    }

    const StructSchema & instantiate() { return *getStruct(*compiled->message->node, compiled->message->bindings); }

    void fillFields(const StructSchema & schema) override
    {
        auto it = unfilled_structs.find(&schema);
        if (it == unfilled_structs.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Struct {} of CapnProto schema is not known to the compiler of its schema", schema.name);

        const StructInstance & instance = *it->second.instance;
        const CompiledGroup & group = instance.node->compiled_struct.groups[it->second.group];

        VectorWithMemoryTracking<Field> fields;
        fields.reserve(group.members.size());
        for (const auto & member : group.members)
        {
            Field & field = fields.emplace_back();
            field.name = member.name;
            field.index = static_cast<UInt32>(fields.size() - 1);
            field.offset = member.offset;
            field.discriminant = member.discriminant;
            if (member.group)
                field.type = Type{.kind = TypeKind::Struct, .struct_schema = instance.schemas[*member.group]};
            else
                field.type = materialize(*substitute(member.type, instance.bindings));
        }

        instance.schemas[it->second.group]->setFields(std::move(fields));
        unfilled_structs.erase(it);
    }

private:
    /// A struct with the values of the parameters of generic declarations.
    struct StructInstance
    {
        Node * node = nullptr;
        Bindings bindings;
        /// The struct itself and its groups, in the order of `CompiledStruct::groups`.
        VectorWithMemoryTracking<StructSchema *> schemas;
    };

    /// A struct or a group of a struct which has no fields yet.
    struct UnfilledStruct
    {
        const StructInstance * instance = nullptr;
        /// The position in `CompiledStruct::groups`.
        size_t group = 0;
    };

    static void checkIsCompiled(const Node & node)
    {
        if (!node.is_compiled)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Declaration {} of CapnProto schema is used before it is compiled", node.declaration->name);
    }

    /// Returns the struct with the values of the parameters. The struct and its groups have no fields yet:
    /// they are filled when they are asked for, see `fillFields`.
    const StructSchema * getStruct(Node & node, const Bindings & bindings)
    {
        String key = getStructKey(node, bindings);
        if (auto it = structs.find(key); it != structs.end())
            return it->second;

        if (key.contains('(') && generic_instances >= max_generic_instances)
            throw Exception(
                ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA,
                "Too many different parameters of generic structs in CapnProto schema: the limit is {}",
                max_generic_instances);

        checkIsCompiled(node);

        StructInstance & instance = struct_instances.emplace_back();
        instance.node = &node;
        instance.bindings = bindings;

        const auto & groups = node.compiled_struct.groups;
        instance.schemas.reserve(groups.size());
        for (size_t i = 0; i < groups.size(); ++i)
        {
            StructSchema & schema = storage.structs.emplace_back();
            schema.name = groups[i].name;
            schema.size = node.compiled_struct.size;
            schema.is_group = i != 0;
            schema.discriminant_offset = groups[i].discriminant_offset;
            schema.setFieldsSource(*this);
            instance.schemas.push_back(&schema);
            unfilled_structs.emplace(&schema, UnfilledStruct{.instance = &instance, .group = i});
        }

        /// The struct is registered at the end: if something above throws, nothing refers to what was created.
        const StructSchema * result = instance.schemas.front();
        bool is_generic = key.contains('(');
        structs.emplace(std::move(key), result);
        if (is_generic)
            ++generic_instances;
        return result;
    }

    Type materialize(const Meaning & meaning)
    {
        checkSchemaStackSize();

        switch (meaning.kind)
        {
            case Meaning::Kind::Parameter:
                return Type{.kind = TypeKind::AnyPointer};
            case Meaning::Kind::Builtin:
            {
                if (meaning.builtin != Builtin::List)
                    return Type{.kind = getTypeKind(meaning.builtin)};

                if (!meaning.element)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "List without a parameter in CapnProto schema");
                Type element = materialize(*meaning.element);
                return Type{.kind = TypeKind::List, .element_type = &storage.types.emplace_back(element)};
            }
            case Meaning::Kind::Node:
            {
                Node & node = *meaning.node;
                switch (node.declaration->kind)
                {
                    case Declaration::Kind::Enum:
                        checkIsCompiled(node);
                        return Type{.kind = TypeKind::Enum, .enum_schema = node.enum_schema};
                    case Declaration::Kind::Struct:
                        return Type{.kind = TypeKind::Struct, .struct_schema = getStruct(node, meaning.bindings)};
                    case Declaration::Kind::Interface:
                        return Type{.kind = TypeKind::Interface};
                    default:
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Declaration {} in CapnProto schema is not a type", node.declaration->name);
                }
            }
        }
    }

    /// It keeps the declarations alive.
    const std::shared_ptr<const CompiledSchema> compiled;
    SchemaStorage & storage;

    /// The structs by their keys.
    MapWithMemoryTracking<String, const StructSchema *> structs;
    DequeWithMemoryTracking<StructInstance> struct_instances;
    MapWithMemoryTracking<const StructSchema *, UnfilledStruct> unfilled_structs;
    size_t generic_instances = 0;
};

}

std::shared_ptr<const CompiledSchema> compileSchema(
    const String & schema_directory,
    const String & schema_path,
    const std::optional<String> & schema_content,
    const String & message_name,
    FormatSchemaFiles & read_files)
{
    auto schema = std::make_shared<CompiledSchema>(schema_directory);
    schema->message = schema->compiler.compile(schema_path, schema_content, message_name, read_files);
    return schema;
}

const StructSchema & instantiateSchema(std::shared_ptr<const CompiledSchema> schema, SchemaStorage & storage)
{
    if (storage.fields_source)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The storage of CapnProto schema is already used by another schema");

    /// The storage owns the instantiation before anything is created in it, so the structs never outlive it.
    auto instantiation = std::make_unique<Instantiation>(std::move(schema), storage);
    Instantiation & instantiation_ref = *instantiation;
    storage.fields_source = std::move(instantiation);
    return instantiation_ref.instantiate();
}

}

}
