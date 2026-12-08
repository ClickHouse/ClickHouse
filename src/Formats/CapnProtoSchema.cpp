#include <Formats/CapnProtoSchema.h>

#if USE_CAPNP

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/IDataType.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <Core/Defines.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <boost/algorithm/string/join.hpp>
#include <capnp/compiler/compiler.h>
#include <capnp/schema.h>
#include <capnp/schema-parser.h>
#include <kj/parse/char.h>
#include <fcntl.h>

#include <filesystem>
#include <optional>
#include <unordered_set>
#include <utility>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_CAPN_PROTO_SCHEMA;
    extern const int BAD_TYPE_OF_FIELD;
    extern const int FILE_DOESNT_EXIST;
    extern const int UNKNOWN_EXCEPTION;
    extern const int CAPN_PROTO_BAD_TYPE;
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// The Cap'n Proto schema parser is a recursive-descent parser without a depth limit of its own,
/// so a schema with deeply nested type expressions, such as `List(List(List(...)))`, exhausts the
/// thread stack while it is being lexed - before ClickHouse gets a chance to look at the result.
/// Bound the nesting of the schema text before handing it over to the parser.
///
/// A schema may `import` other schema files, and the parser reads them with the same recursive
/// parser, so the whole import graph has to be checked, not just the entry file. Imports with an
/// absolute path are resolved against the schema directory (the only import root we pass to the
/// parser), and relative ones against the directory of the importing file, exactly as Cap'n Proto
/// does it. When `schema_content` is set, the entry file is checked from it, as the parser gets it.
void checkCapnProtoSchemaNestingDepth(
    const String & schema_directory, const String & schema_path, const std::optional<String> & schema_content)
{
    const std::filesystem::path root = schema_directory;

    VectorWithMemoryTracking<std::filesystem::path> to_visit;
    to_visit.push_back(root / schema_path);

    UnorderedSetWithMemoryTracking<String> visited;

    bool is_entry = true;
    while (!to_visit.empty())
    {
        const std::filesystem::path path = to_visit.back();
        to_visit.pop_back();
        const bool from_memory = std::exchange(is_entry, false) && schema_content;

        std::error_code error;
        std::filesystem::path canonical_path = std::filesystem::weakly_canonical(path, error);
        if (error)
        {
            if (!from_memory)
                continue; /// A malformed path is reported with a proper message by the parser below.
            canonical_path = path;
        }

        if (!visited.emplace(canonical_path.string()).second)
            continue;

        String content;
        if (from_memory)
        {
            content = *schema_content;
        }
        else
        {
            if (!std::filesystem::is_regular_file(canonical_path, error))
                continue; /// A missing file is reported with a proper message by the parser below.

            ReadBufferFromFile in(canonical_path);
            readStringUntilEOF(content, in);
        }

        size_t depth = 0;
        /// The last identifier seen before the current position, to recognize `import "..."`.
        String last_word;
        /// Whether `last_word` has already been terminated by whitespace, a comment or a byte order mark,
        /// any of which Cap'n Proto allows between `import` and its path.
        bool last_word_finished = false;
        static constexpr std::string_view utf8_bom = "\xEF\xBB\xBF";

        for (size_t i = 0; i < content.size(); ++i)
        {
            const char c = content[i];

            /// Cap'n Proto has line comments and text literals; brackets inside them are not nesting.
            if (c == '#')
            {
                last_word_finished = !last_word.empty();
                i = content.find('\n', i);
                if (i == String::npos)
                    break;
            }
            else if (c == '"' || c == '`')
            {
                String literal;
                if (c == '`')
                {
                    /// A backtick starts a text literal that runs to the end of the line, the line break included.
                    for (++i; i < content.size() && content[i] != '\r' && content[i] != '\n'; ++i)
                        literal += content[i];
                    literal += '\n';
                }
                else
                {
                    kj::parse::IteratorInput<char, const char *> input(content.data() + i, content.data() + content.size());
                    auto parsed = kj::parse::doubleQuotedString(input);
                    if (const auto * text = kj::_::readMaybe(parsed))
                    {
                        /// Lexed as Cap'n Proto does, so the escape sequences are decoded in the same way.
                        literal.assign(text->begin(), text->size());
                        i = input.getPosition() - content.data() - 1;
                    }
                    else
                    {
                        /// Not a text literal, e.g. a `0x"..."` data literal with a line break.
                        for (++i; i < content.size() && content[i] != '"'; ++i)
                        {
                            if (content[i] == '\\' && i + 1 < content.size())
                                ++i;
                            literal += content[i];
                        }
                    }
                }

                if (last_word == "import" && !literal.empty())
                {
                    if (literal[0] == '/')
                        to_visit.push_back(root / literal.substr(1));
                    else
                        to_visit.push_back(canonical_path.parent_path() / literal);
                }

                last_word.clear();
                last_word_finished = false;
            }
            else if (isWordCharASCII(c))
            {
                if (last_word_finished)
                {
                    last_word.clear();
                    last_word_finished = false;
                }
                last_word += c;
            }
            else if (isWhitespaceASCII(c) || content.compare(i, utf8_bom.size(), utf8_bom) == 0)
            {
                last_word_finished = !last_word.empty();
                if (!isWhitespaceASCII(c))
                    i += utf8_bom.size() - 1;
            }
            else
            {
                last_word.clear();
                last_word_finished = false;

                if (c == '(' || c == '[' || c == '{')
                {
                    ++depth;
                    if (depth > DBMS_DEFAULT_MAX_PARSER_DEPTH)
                        throw Exception(ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA,
                            "The CapnProto schema is nested too deeply: the limit is {}", DBMS_DEFAULT_MAX_PARSER_DEPTH);
                }
                else if (c == ')' || c == ']' || c == '}')
                {
                    if (depth > 0)
                        --depth;
                }
            }
        }
    }
}

/// The entry file of a schema given as content. Imports are resolved on disk, as `capnp::SchemaFile::newFromDirectory` does.
class InMemorySchemaFile final : public capnp::SchemaFile
{
public:
    InMemorySchemaFile(
        const kj::ReadableDirectory & base_dir_,
        kj::Path path_,
        kj::ArrayPtr<const kj::ReadableDirectory * const> import_path_,
        const String & content_)
        : base_dir(base_dir_), path(kj::mv(path_)), import_path(import_path_), display_name(path.toString()), content(content_)
    {
    }

    [[nodiscard]] kj::StringPtr getDisplayName() const override { return display_name; }

    [[nodiscard]] kj::Array<const char> readContent() const override { return kj::heapArray<char>(content.data(), content.size()); }

    [[nodiscard]] kj::Maybe<kj::Own<capnp::SchemaFile>> import(kj::StringPtr target) const override
    {
        if (target.startsWith("/"))
        {
            auto parsed = kj::Path::parse(target.slice(1));
            for (const auto * candidate : import_path)
                if (candidate->tryOpenFile(parsed) != nullptr)
                    return capnp::SchemaFile::newFromDirectory(*candidate, kj::mv(parsed), import_path);
            return nullptr;
        }

        auto parsed = path.parent().eval(target);
        if (base_dir.tryOpenFile(parsed) == nullptr)
            return nullptr;
        return capnp::SchemaFile::newFromDirectory(base_dir, kj::mv(parsed), import_path);
    }

    bool operator==(const capnp::SchemaFile & other) const override { return this == &other; }
    bool operator!=(const capnp::SchemaFile & other) const override { return !operator==(other); }
    [[nodiscard]] size_t hashCode() const override { return reinterpret_cast<uintptr_t>(this); }

    void reportError(SourcePos start, SourcePos /*end*/, kj::StringPtr message) const override
    {
        kj::getExceptionCallback().onRecoverableException(
            kj::Exception(kj::Exception::Type::FAILED, path.toString(), start.line, kj::heapString(message)));
    }

private:
    const kj::ReadableDirectory & base_dir;
    const kj::Path path;
    const kj::ArrayPtr<const kj::ReadableDirectory * const> import_path;
    const kj::String display_name;
    const String content;
};

}

capnp::StructSchema CapnProtoSchemaParser::getMessageSchema(const FormatSchemaInfo & schema_info)
{
    /// Bounds the compiler's recursion over chains of declarations, which the text check cannot see.
    [[maybe_unused]] static const bool stack_check_installed = (capnp::compiler::setStackCheck(&checkStackSize), true);

    checkCapnProtoSchemaNestingDepth(schema_info.schemaDirectory(), schema_info.schemaPath(), schema_info.schemaContent());

    capnp::ParsedSchema schema;
    try
    {
        int fd = 0;
        KJ_SYSCALL(fd = open(schema_info.schemaDirectory().data(), O_RDONLY)); // NOLINT(bugprone-suspicious-semicolon)
        auto schema_dir = kj::newDiskDirectory(kj::OsFileHandle(fd));
        if (const auto & content = schema_info.schemaContent())
            schema = impl.parseFile(kj::heap<InMemorySchemaFile>(*schema_dir, kj::Path::parse(schema_info.schemaPath()), nullptr, *content));
        else
            schema = impl.parseFromDirectory(*schema_dir, kj::Path::parse(schema_info.schemaPath()), {});
    }
    catch (const kj::Exception & e)
    {
        /// That's not good to determine the type of error by its description, but
        /// this is the only way to do it here, because kj doesn't specify the type of error.
        auto description = std::string_view(e.getDescription().cStr());
        if (e.getType() == kj::Exception::Type::OVERLOADED && description.contains("nested too deeply"))
            throw Exception(ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA, "The CapnProto schema is nested too deeply");

        if (description.contains("No such file or directory") || description.contains("no such directory") || description.contains("no such file"))
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Cannot open CapnProto schema, file {} doesn't exists", schema_info.absoluteSchemaPath());

        if (description.contains("Parse error"))
            throw Exception(ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA, "Cannot parse CapnProto schema {}:{}", schema_info.schemaPath(), e.getLine());

        throw Exception(ErrorCodes::UNKNOWN_EXCEPTION,
                        "Unknown exception while parsing CapnProto schema: {}, schema dir and file: {}, {}",
                        description, schema_info.schemaDirectory(), schema_info.schemaPath());
    }

    auto message_maybe = schema.findNested(schema_info.messageName());
    auto * message_schema = kj::_::readMaybe(message_maybe);
    if (!message_schema)
        throw Exception(ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA,
                        "CapnProto schema doesn't contain message with name {}", schema_info.messageName());
    return message_schema->asStruct();
}

bool checkIfStructContainsUnnamedUnion(const capnp::StructSchema & struct_schema)
{
    return struct_schema.getFields().size() != struct_schema.getNonUnionFields().size();
}

bool checkIfStructIsNamedUnion(const capnp::StructSchema & struct_schema)
{
    return struct_schema.getFields().size() == struct_schema.getUnionFields().size();
}

/// Get full name of type for better exception messages.
String getCapnProtoFullTypeName(const capnp::Type & type)
{
    checkStackSize();

    static const MapWithMemoryTracking<capnp::schema::Type::Which, String> capnp_simple_type_names =
    {
        {capnp::schema::Type::Which::BOOL, "Bool"},
        {capnp::schema::Type::Which::VOID, "Void"},
        {capnp::schema::Type::Which::INT8, "Int8"},
        {capnp::schema::Type::Which::INT16, "Int16"},
        {capnp::schema::Type::Which::INT32, "Int32"},
        {capnp::schema::Type::Which::INT64, "Int64"},
        {capnp::schema::Type::Which::UINT8, "UInt8"},
        {capnp::schema::Type::Which::UINT16, "UInt16"},
        {capnp::schema::Type::Which::UINT32, "UInt32"},
        {capnp::schema::Type::Which::UINT64, "UInt64"},
        {capnp::schema::Type::Which::FLOAT32, "Float32"},
        {capnp::schema::Type::Which::FLOAT64, "Float64"},
        {capnp::schema::Type::Which::TEXT, "Text"},
        {capnp::schema::Type::Which::DATA, "Data"},
        {capnp::schema::Type::Which::INTERFACE, "Interface"},
        {capnp::schema::Type::Which::ANY_POINTER, "AnyPointer"},
    };

    switch (type.which())
    {
        case capnp::schema::Type::Which::STRUCT:
        {
            auto struct_schema = type.asStruct();

            auto non_union_fields = struct_schema.getNonUnionFields();
            VectorWithMemoryTracking<String> non_union_field_names;
            for (auto nested_field : non_union_fields)
                non_union_field_names.push_back(String(nested_field.getProto().getName()) + " " + getCapnProtoFullTypeName(nested_field.getType()));

            auto union_fields = struct_schema.getUnionFields();
            VectorWithMemoryTracking<String> union_field_names;
            for (auto nested_field : union_fields)
                union_field_names.push_back(String(nested_field.getProto().getName()) + " " + getCapnProtoFullTypeName(nested_field.getType()));

            String union_name = "Union(" + boost::algorithm::join(union_field_names, ", ") + ")";
            /// Check if the struct is a named union.
            if (non_union_field_names.empty())
                return union_name;

            String type_name = "Struct(" + boost::algorithm::join(non_union_field_names, ", ");
            /// Check if the struct contains unnamed union.
            if (!union_field_names.empty())
                type_name += ", " + union_name;
            type_name += ")";
            return type_name;
        }
        case capnp::schema::Type::Which::LIST:
            return "List(" + getCapnProtoFullTypeName(type.asList().getElementType()) + ")";
        case capnp::schema::Type::Which::ENUM:
        {
            auto enum_schema = type.asEnum();
            String enum_name = "Enum(";
            auto enumerants = enum_schema.getEnumerants();
            for (unsigned i = 0; i != enumerants.size(); ++i)
            {
                enum_name += String(enumerants[i].getProto().getName()) + " = " + std::to_string(enumerants[i].getOrdinal());
                if (i + 1 != enumerants.size())
                    enum_name += ", ";
            }
            enum_name += ")";
            return enum_name;
        }
        default:
            auto it = capnp_simple_type_names.find(type.which());
            if (it == capnp_simple_type_names.end())
                throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "Unknown CapnProto type");
            return it->second;
    }
}

namespace
{

    template <typename ValueType>
    DataTypePtr getEnumDataTypeFromEnumerants(const capnp::EnumSchema::EnumerantList & enumerants)
    {
        typename EnumValues<ValueType>::Values values;
        for (auto enumerant : enumerants)
            values.emplace_back(enumerant.getProto().getName(), ValueType(enumerant.getOrdinal()));
        return std::make_shared<DataTypeEnum<ValueType>>(std::move(values));
    }

    DataTypePtr getEnumDataTypeFromEnumSchema(const capnp::EnumSchema & enum_schema)
    {
        auto enumerants = enum_schema.getEnumerants();
        if (enumerants.size() < 128)
            return getEnumDataTypeFromEnumerants<Int8>(enumerants);
        if (enumerants.size() < 32768)
            return getEnumDataTypeFromEnumerants<Int16>(enumerants);

        throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "ClickHouse supports only 8 and 16-bit Enums");
    }

    DataTypePtr getDataTypeFromCapnProtoType(const capnp::Type & capnp_type, bool skip_unsupported_fields)
    {
        checkStackSize();

        switch (capnp_type.which())
        {
            case capnp::schema::Type::INT8:
                return std::make_shared<DataTypeInt8>();
            case capnp::schema::Type::INT16:
                return std::make_shared<DataTypeInt16>();
            case capnp::schema::Type::INT32:
                return std::make_shared<DataTypeInt32>();
            case capnp::schema::Type::INT64:
                return std::make_shared<DataTypeInt64>();
            case capnp::schema::Type::BOOL: [[fallthrough]];
            case capnp::schema::Type::UINT8:
                return std::make_shared<DataTypeUInt8>();
            case capnp::schema::Type::UINT16:
                return std::make_shared<DataTypeUInt16>();
            case capnp::schema::Type::UINT32:
                return std::make_shared<DataTypeUInt32>();
            case capnp::schema::Type::UINT64:
                return std::make_shared<DataTypeUInt64>();
            case capnp::schema::Type::FLOAT32:
                return std::make_shared<DataTypeFloat32>();
            case capnp::schema::Type::FLOAT64:
                return std::make_shared<DataTypeFloat64>();
            case capnp::schema::Type::DATA: [[fallthrough]];
            case capnp::schema::Type::TEXT:
                return std::make_shared<DataTypeString>();
            case capnp::schema::Type::ENUM:
                return getEnumDataTypeFromEnumSchema(capnp_type.asEnum());
            case capnp::schema::Type::LIST:
            {
                auto list_schema = capnp_type.asList();
                auto nested_type = getDataTypeFromCapnProtoType(list_schema.getElementType(), skip_unsupported_fields);
                if (!nested_type)
                    return nullptr;
                return std::make_shared<DataTypeArray>(nested_type);
            }
            case capnp::schema::Type::STRUCT:
            {
                auto struct_schema = capnp_type.asStruct();


                if (struct_schema.getFields().size() == 0)
                {
                    if (skip_unsupported_fields)
                        return nullptr;
                    throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Empty messages are not supported");
                }

                /// Check if it can be Nullable.
                if (checkIfStructIsNamedUnion(struct_schema))
                {
                    auto fields = struct_schema.getUnionFields();
                    if (fields.size() != 2 || (!fields[0].getType().isVoid() && !fields[1].getType().isVoid()))
                    {
                        if (skip_unsupported_fields)
                            return nullptr;
                        throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unions are not supported");
                    }
                    auto value_type = fields[0].getType().isVoid() ? fields[1].getType() : fields[0].getType();
                    if (value_type.isStruct() || value_type.isList())
                    {
                        if (skip_unsupported_fields)
                            return nullptr;
                        throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Tuples and Lists cannot be inside Nullable");
                    }

                    auto nested_type = getDataTypeFromCapnProtoType(value_type, skip_unsupported_fields);
                    if (!nested_type)
                        return nullptr;
                    return std::make_shared<DataTypeNullable>(nested_type);
                }

                if (checkIfStructContainsUnnamedUnion(struct_schema))
                    throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unnamed union is not supported");

                /// Treat Struct as Tuple.
                DataTypes nested_types;
                Names nested_names;
                for (auto field : struct_schema.getNonUnionFields())
                {
                    auto nested_type = getDataTypeFromCapnProtoType(field.getType(), skip_unsupported_fields);
                    if (!nested_type)
                        continue;
                    nested_names.push_back(field.getProto().getName());
                    nested_types.push_back(nested_type);
                }
                if (nested_types.empty())
                    return nullptr;
                return std::make_shared<DataTypeTuple>(std::move(nested_types), std::move(nested_names));
            }
            default:
            {
                if (skip_unsupported_fields)
                    return nullptr;
                throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unsupported CapnProtoType: {}", getCapnProtoFullTypeName(capnp_type));
            }
        }
}

}

NamesAndTypesList capnProtoSchemaToCHSchema(const capnp::StructSchema & schema, bool skip_unsupported_fields)
{
    if (checkIfStructContainsUnnamedUnion(schema))
        throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unnamed union is not supported");

    NamesAndTypesList names_and_types;
    for (auto field : schema.getNonUnionFields())
    {
        auto name = field.getProto().getName();
        auto type = getDataTypeFromCapnProtoType(field.getType(), skip_unsupported_fields);
        if (type)
            names_and_types.emplace_back(name, type);
    }
    if (names_and_types.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot convert CapnProto schema to ClickHouse table schema, all fields have unsupported types");

    return names_and_types;
}

}

#endif
