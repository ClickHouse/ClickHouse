#include <Formats/CapnProtoSchema.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/IDataType.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Formats/CapnProtoSchemaCompiler.h>
#include <Formats/FormatSchemaCache.h>
#include <Formats/FormatSchemaInfo.h>
#include <base/scope_guard.h>
#include <boost/algorithm/string/join.hpp>

namespace DB
{

namespace ErrorCodes
{
    extern const int CAPN_PROTO_BAD_TYPE;
    extern const int BAD_ARGUMENTS;
}

void CapnProto::StructSchema::setFields(VectorWithMemoryTracking<Field> fields_)
{
    VectorWithMemoryTracking<const Field *> new_union_fields;
    VectorWithMemoryTracking<const Field *> new_non_union_fields;
    for (const auto & field : fields_)
    {
        if (field.isInUnion())
            new_union_fields.push_back(&field);
        else
            new_non_union_fields.push_back(&field);
    }

    /// Nothing throws below, so the struct has either all of it or nothing.
    /// The fields stay at their addresses when the vector is moved.
    fields = std::move(fields_);
    union_fields = std::move(new_union_fields);
    non_union_fields = std::move(new_non_union_fields);
    fields_source = nullptr;
}

CapnProto::ElementSize CapnProto::Type::getElementSize() const
{
    switch (kind)
    {
        case TypeKind::Void:
            return ElementSize::Void;
        case TypeKind::Bool:
            return ElementSize::Bit;
        case TypeKind::Int8:
        case TypeKind::UInt8:
            return ElementSize::Byte;
        case TypeKind::Int16:
        case TypeKind::UInt16:
        case TypeKind::Enum:
            return ElementSize::TwoBytes;
        case TypeKind::Int32:
        case TypeKind::UInt32:
        case TypeKind::Float32:
            return ElementSize::FourBytes;
        case TypeKind::Int64:
        case TypeKind::UInt64:
        case TypeKind::Float64:
            return ElementSize::EightBytes;
        case TypeKind::Text:
        case TypeKind::Data:
        case TypeKind::List:
        case TypeKind::Interface:
        case TypeKind::AnyPointer:
            return ElementSize::Pointer;
        case TypeKind::Struct:
            return ElementSize::InlineComposite;
    }
}

namespace
{

class ParsedCapnProtoSchema final : public IParsedFormatSchema
{
public:
    explicit ParsedCapnProtoSchema(std::shared_ptr<const CapnProto::CompiledSchema> compiled_) : compiled(std::move(compiled_)) { }

    const std::shared_ptr<const CapnProto::CompiledSchema> compiled;
};

class CapnProtoFormatSchemaParser final : public IFormatSchemaParser
{
public:
    [[nodiscard]] String getFormatName() const override { return "CapnProto"; }
    [[nodiscard]] bool parsesOneMessage() const override { return true; }

    ParsedFormatSchemaPtr parse(const FormatSchemaInfo & info, FormatSchemaFiles & files) const override
    {
        return std::make_shared<ParsedCapnProtoSchema>(
            CapnProto::compileSchema(info.schemaDirectory(), info.schemaPath(), info.schemaContent(), info.messageName(), files));
    }
};

}

const CapnProto::StructSchema & CapnProtoSchemaParser::getMessageSchema(const FormatSchemaInfo & schema_info)
{
    auto schema = getParsedFormatSchema(schema_info, CapnProtoFormatSchemaParser());
    return CapnProto::instantiateSchema(assert_cast<const ParsedCapnProtoSchema &>(*schema).compiled, schemas.emplace_back());
}

bool checkIfStructContainsUnnamedUnion(const CapnProto::StructSchema & struct_schema)
{
    return !struct_schema.getUnionFields().empty();
}

bool checkIfStructIsNamedUnion(const CapnProto::StructSchema & struct_schema)
{
    return struct_schema.getNonUnionFields().empty();
}

namespace
{

/// The name of a type is for exception messages. The name of a struct lists its fields with their types,
/// so a struct that is the type of several fields is repeated in each of them: the full name can be
/// much longer than the schema, and it has no end for a generic struct that refers to itself with other parameters.
constexpr size_t max_type_name_size = 1000;

void appendCapnProtoTypeName(String & name, const CapnProto::Type & type);

void appendCapnProtoFieldNames(String & name, const VectorWithMemoryTracking<const CapnProto::Field *> & fields)
{
    bool first = true;
    for (const auto * field : fields)
    {
        if (name.size() > max_type_name_size)
            return;

        if (!first)
            name += ", ";
        first = false;

        name += field->name;
        name += ' ';
        appendCapnProtoTypeName(name, field->type);
    }
}

/// Stops when the name is longer than `max_type_name_size`.
void appendCapnProtoTypeName(String & name, const CapnProto::Type & type)
{
    checkStackSize();

    using CapnProto::TypeKind;
    switch (type.kind)
    {
        case TypeKind::Bool:
            name += "Bool";
            return;
        case TypeKind::Void:
            name += "Void";
            return;
        case TypeKind::Int8:
            name += "Int8";
            return;
        case TypeKind::Int16:
            name += "Int16";
            return;
        case TypeKind::Int32:
            name += "Int32";
            return;
        case TypeKind::Int64:
            name += "Int64";
            return;
        case TypeKind::UInt8:
            name += "UInt8";
            return;
        case TypeKind::UInt16:
            name += "UInt16";
            return;
        case TypeKind::UInt32:
            name += "UInt32";
            return;
        case TypeKind::UInt64:
            name += "UInt64";
            return;
        case TypeKind::Float32:
            name += "Float32";
            return;
        case TypeKind::Float64:
            name += "Float64";
            return;
        case TypeKind::Text:
            name += "Text";
            return;
        case TypeKind::Data:
            name += "Data";
            return;
        case TypeKind::Interface:
            name += "Interface";
            return;
        case TypeKind::AnyPointer:
            name += "AnyPointer";
            return;
        case TypeKind::Struct:
        {
            const auto & struct_schema = *type.struct_schema;
            const auto & non_union_fields = struct_schema.getNonUnionFields();
            const auto & union_fields = struct_schema.getUnionFields();

            /// A struct without other fields than the ones of its union is a named union.
            bool is_named_union = non_union_fields.empty();
            if (!is_named_union)
            {
                name += "Struct(";
                appendCapnProtoFieldNames(name, non_union_fields);
            }

            if (is_named_union || !union_fields.empty())
            {
                if (!is_named_union)
                    name += ", ";
                name += "Union(";
                appendCapnProtoFieldNames(name, union_fields);
                name += ')';
            }

            if (!is_named_union)
                name += ')';
            return;
        }
        case TypeKind::List:
            name += "List(";
            appendCapnProtoTypeName(name, *type.element_type);
            name += ')';
            return;
        case TypeKind::Enum:
        {
            const auto & enumerants = type.enum_schema->enumerants;
            name += "Enum(";
            for (size_t i = 0; i != enumerants.size() && name.size() <= max_type_name_size; ++i)
            {
                if (i != 0)
                    name += ", ";
                name += enumerants[i];
                name += " = ";
                name += std::to_string(i);
            }
            name += ')';
            return;
        }
    }
}

}

String getCapnProtoFullTypeName(const CapnProto::Type & type)
{
    String name;
    appendCapnProtoTypeName(name, type);
    if (name.size() > max_type_name_size)
    {
        name.resize(max_type_name_size);
        name += "...";
    }
    return name;
}

namespace
{

    template <typename ValueType>
    DataTypePtr getEnumDataTypeFromEnumerants(const VectorWithMemoryTracking<String> & enumerants)
    {
        typename EnumValues<ValueType>::Values values;
        for (size_t i = 0; i != enumerants.size(); ++i)
            values.emplace_back(enumerants[i], static_cast<ValueType>(i));
        return make_intrusive<DataTypeEnum<ValueType>>(std::move(values));
    }

    DataTypePtr getEnumDataTypeFromEnumSchema(const CapnProto::EnumSchema & enum_schema)
    {
        const auto & enumerants = enum_schema.enumerants;
        if (enumerants.size() <= 128)
            return getEnumDataTypeFromEnumerants<Int8>(enumerants);
        if (enumerants.size() <= 32768)
            return getEnumDataTypeFromEnumerants<Int16>(enumerants);

        throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "ClickHouse supports only 8 and 16-bit Enums");
    }

    /// The structure of a table repeats the fields of a struct in every field that has the type of the struct,
    /// so it can be much larger than the schema: with `struct S1 { a @0 :S0; b @1 :S0; }`,
    /// `struct S2 { a @0 :S1; b @1 :S1; }` and so on, every struct doubles it.
    constexpr size_t max_elements_in_table_structure = 1'000'000;

    void addElementsOfTableStructure(size_t & elements, size_t added)
    {
        /// Both numbers are within the limit, so the sum does not overflow.
        elements += added;
        if (elements > max_elements_in_table_structure)
            throw Exception(
                ErrorCodes::CAPN_PROTO_BAD_TYPE,
                "The table structure for the CapnProto schema has more than {} elements: "
                "the fields of a struct are repeated in every field that has the type of the struct",
                max_elements_in_table_structure);
    }

    struct DataTypeWithSize
    {
        /// It is nullptr for a type that is not supported, when the fields of such types are skipped.
        DataTypePtr type;
        /// The number of data types in the tree of the type. A data type that is used in several places is counted in each of them.
        size_t elements = 0;
    };

    /// Creates the data types for the types of a schema.
    /// The data type of a struct is created once, however many times the struct is used, and all the places share it.
    /// So it takes time and memory in proportion to the schema, and the size of the structure is known without creating it.
    class DataTypesOfSchema
    {
    public:
        /// The fields of `message` are the columns, so the message is not a data type, but it can be contained in itself as well.
        DataTypesOfSchema(const CapnProto::StructSchema & message, bool skip_unsupported_fields_)
            : skip_unsupported_fields(skip_unsupported_fields_)
        {
            structs_in_progress.insert(&message);
        }

        DataTypeWithSize get(const CapnProto::Type & capnp_type)
        {
            checkStackSize();

            using CapnProto::TypeKind;
            switch (capnp_type.kind)
            {
                case TypeKind::Int8:
                    return {make_intrusive<DataTypeInt8>(), 1};
                case TypeKind::Int16:
                    return {make_intrusive<DataTypeInt16>(), 1};
                case TypeKind::Int32:
                    return {make_intrusive<DataTypeInt32>(), 1};
                case TypeKind::Int64:
                    return {make_intrusive<DataTypeInt64>(), 1};
                case TypeKind::Bool: [[fallthrough]];
                case TypeKind::UInt8:
                    return {make_intrusive<DataTypeUInt8>(), 1};
                case TypeKind::UInt16:
                    return {make_intrusive<DataTypeUInt16>(), 1};
                case TypeKind::UInt32:
                    return {make_intrusive<DataTypeUInt32>(), 1};
                case TypeKind::UInt64:
                    return {make_intrusive<DataTypeUInt64>(), 1};
                case TypeKind::Float32:
                    return {make_intrusive<DataTypeFloat32>(), 1};
                case TypeKind::Float64:
                    return {make_intrusive<DataTypeFloat64>(), 1};
                case TypeKind::Data: [[fallthrough]];
                case TypeKind::Text:
                    return {make_intrusive<DataTypeString>(), 1};
                case TypeKind::Enum:
                    return {getEnumDataTypeFromEnumSchema(*capnp_type.enum_schema), 1};
                case TypeKind::List:
                {
                    auto nested = get(*capnp_type.element_type);
                    if (!nested.type)
                        return {};
                    addElementsOfTableStructure(nested.elements, 1);
                    return {make_intrusive<DataTypeArray>(nested.type), nested.elements};
                }
                case TypeKind::Struct:
                {
                    const auto & struct_schema = *capnp_type.struct_schema;
                    if (auto it = data_types_of_structs.find(&struct_schema); it != data_types_of_structs.end())
                        return it->second;

                    /// A struct that contains itself would be an infinite Tuple.
                    if (structs_in_progress.contains(&struct_schema))
                    {
                        if (skip_unsupported_fields)
                            return {};
                        throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Recursive structs are not supported: {}", struct_schema.name);
                    }

                    structs_in_progress.insert(&struct_schema);
                    SCOPE_EXIT(structs_in_progress.erase(&struct_schema));

                    auto data_type = getForStruct(struct_schema);
                    data_types_of_structs.emplace(&struct_schema, data_type);
                    return data_type;
                }
                case TypeKind::Void:
                case TypeKind::Interface:
                case TypeKind::AnyPointer:
                {
                    if (skip_unsupported_fields)
                        return {};
                    throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unsupported CapnProtoType: {}", getCapnProtoFullTypeName(capnp_type));
                }
            }
        }

    private:
        DataTypeWithSize getForStruct(const CapnProto::StructSchema & struct_schema)
        {
            if (struct_schema.getFields().empty())
            {
                if (skip_unsupported_fields)
                    return {};
                throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Empty messages are not supported");
            }

            /// Check if it can be Nullable.
            if (checkIfStructIsNamedUnion(struct_schema))
            {
                const auto & fields = struct_schema.getUnionFields();
                if (fields.size() != 2 || (!fields[0]->type.isVoid() && !fields[1]->type.isVoid()))
                {
                    if (skip_unsupported_fields)
                        return {};
                    throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unions are not supported");
                }
                const auto & value_type = fields[0]->type.isVoid() ? fields[1]->type : fields[0]->type;
                if (value_type.isStruct() || value_type.isList())
                {
                    if (skip_unsupported_fields)
                        return {};
                    throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Tuples and Lists cannot be inside Nullable");
                }

                auto nested = get(value_type);
                if (!nested.type)
                    return {};
                addElementsOfTableStructure(nested.elements, 1);
                return {make_intrusive<DataTypeNullable>(nested.type), nested.elements};
            }

            if (checkIfStructContainsUnnamedUnion(struct_schema))
                throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unnamed union is not supported");

            /// Treat Struct as Tuple.
            DataTypes nested_types;
            Names nested_names;
            size_t elements = 1;
            for (const auto * field : struct_schema.getNonUnionFields())
            {
                auto nested = get(field->type);
                if (!nested.type)
                    continue;
                addElementsOfTableStructure(elements, nested.elements);
                nested_names.push_back(field->name);
                nested_types.push_back(nested.type);
            }
            if (nested_types.empty())
                return {};
            return {make_intrusive<DataTypeTuple>(std::move(nested_types), std::move(nested_names)), elements};
        }

        const bool skip_unsupported_fields;
        UnorderedMapWithMemoryTracking<const CapnProto::StructSchema *, DataTypeWithSize> data_types_of_structs;
        /// The structs whose data types are being created, they contain the struct being created now.
        UnorderedSetWithMemoryTracking<const CapnProto::StructSchema *> structs_in_progress;
    };

}

NamesAndTypesList capnProtoSchemaToCHSchema(const CapnProto::StructSchema & schema, bool skip_unsupported_fields)
{
    if (checkIfStructContainsUnnamedUnion(schema))
        throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unnamed union is not supported");

    DataTypesOfSchema data_types(schema, skip_unsupported_fields);
    NamesAndTypesList names_and_types;
    size_t elements = 0;
    for (const auto * field : schema.getNonUnionFields())
    {
        auto data_type = data_types.get(field->type);
        if (!data_type.type)
            continue;
        addElementsOfTableStructure(elements, data_type.elements);
        names_and_types.emplace_back(field->name, data_type.type);
    }
    if (names_and_types.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot convert CapnProto schema to ClickHouse table schema, all fields have unsupported types");

    return names_and_types;
}

}
