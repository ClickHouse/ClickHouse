#include <Formats/CapnProtoSchema.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/IDataType.h>
#include <Common/checkStackSize.h>
#include <Formats/CapnProtoSchemaCompiler.h>
#include <Formats/FormatSchemaInfo.h>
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

const CapnProto::StructSchema & CapnProtoSchemaParser::getMessageSchema(const FormatSchemaInfo & schema_info)
{
    return CapnProto::compileSchema(
        schema_info.schemaDirectory(), schema_info.schemaPath(), schema_info.messageName(), schemas.emplace_back());
}

bool checkIfStructContainsUnnamedUnion(const CapnProto::StructSchema & struct_schema)
{
    return !struct_schema.getUnionFields().empty();
}

bool checkIfStructIsNamedUnion(const CapnProto::StructSchema & struct_schema)
{
    return struct_schema.getNonUnionFields().empty();
}

/// Get full name of type for better exception messages.
String getCapnProtoFullTypeName(const CapnProto::Type & type)
{
    checkStackSize();

    using CapnProto::TypeKind;
    switch (type.kind)
    {
        case TypeKind::Bool:
            return "Bool";
        case TypeKind::Void:
            return "Void";
        case TypeKind::Int8:
            return "Int8";
        case TypeKind::Int16:
            return "Int16";
        case TypeKind::Int32:
            return "Int32";
        case TypeKind::Int64:
            return "Int64";
        case TypeKind::UInt8:
            return "UInt8";
        case TypeKind::UInt16:
            return "UInt16";
        case TypeKind::UInt32:
            return "UInt32";
        case TypeKind::UInt64:
            return "UInt64";
        case TypeKind::Float32:
            return "Float32";
        case TypeKind::Float64:
            return "Float64";
        case TypeKind::Text:
            return "Text";
        case TypeKind::Data:
            return "Data";
        case TypeKind::Interface:
            return "Interface";
        case TypeKind::AnyPointer:
            return "AnyPointer";
        case TypeKind::Struct:
        {
            const auto & struct_schema = *type.struct_schema;

            VectorWithMemoryTracking<String> non_union_field_names;
            for (const auto * nested_field : struct_schema.getNonUnionFields())
                non_union_field_names.push_back(nested_field->name + " " + getCapnProtoFullTypeName(nested_field->type));

            VectorWithMemoryTracking<String> union_field_names;
            for (const auto * nested_field : struct_schema.getUnionFields())
                union_field_names.push_back(nested_field->name + " " + getCapnProtoFullTypeName(nested_field->type));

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
        case TypeKind::List:
            return "List(" + getCapnProtoFullTypeName(*type.element_type) + ")";
        case TypeKind::Enum:
        {
            const auto & enumerants = type.enum_schema->enumerants;
            String enum_name = "Enum(";
            for (size_t i = 0; i != enumerants.size(); ++i)
            {
                enum_name += enumerants[i] + " = " + std::to_string(i);
                if (i + 1 != enumerants.size())
                    enum_name += ", ";
            }
            enum_name += ")";
            return enum_name;
        }
    }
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
        if (enumerants.size() < 128)
            return getEnumDataTypeFromEnumerants<Int8>(enumerants);
        if (enumerants.size() < 32768)
            return getEnumDataTypeFromEnumerants<Int16>(enumerants);

        throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "ClickHouse supports only 8 and 16-bit Enums");
    }

    DataTypePtr getDataTypeFromCapnProtoType(const CapnProto::Type & capnp_type, bool skip_unsupported_fields)
    {
        checkStackSize();

        using CapnProto::TypeKind;
        switch (capnp_type.kind)
        {
            case TypeKind::Int8:
                return make_intrusive<DataTypeInt8>();
            case TypeKind::Int16:
                return make_intrusive<DataTypeInt16>();
            case TypeKind::Int32:
                return make_intrusive<DataTypeInt32>();
            case TypeKind::Int64:
                return make_intrusive<DataTypeInt64>();
            case TypeKind::Bool: [[fallthrough]];
            case TypeKind::UInt8:
                return make_intrusive<DataTypeUInt8>();
            case TypeKind::UInt16:
                return make_intrusive<DataTypeUInt16>();
            case TypeKind::UInt32:
                return make_intrusive<DataTypeUInt32>();
            case TypeKind::UInt64:
                return make_intrusive<DataTypeUInt64>();
            case TypeKind::Float32:
                return make_intrusive<DataTypeFloat32>();
            case TypeKind::Float64:
                return make_intrusive<DataTypeFloat64>();
            case TypeKind::Data: [[fallthrough]];
            case TypeKind::Text:
                return make_intrusive<DataTypeString>();
            case TypeKind::Enum:
                return getEnumDataTypeFromEnumSchema(*capnp_type.enum_schema);
            case TypeKind::List:
            {
                auto nested_type = getDataTypeFromCapnProtoType(*capnp_type.element_type, skip_unsupported_fields);
                if (!nested_type)
                    return nullptr;
                return make_intrusive<DataTypeArray>(nested_type);
            }
            case TypeKind::Struct:
            {
                const auto & struct_schema = *capnp_type.struct_schema;

                if (struct_schema.getFields().empty())
                {
                    if (skip_unsupported_fields)
                        return nullptr;
                    throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Empty messages are not supported");
                }

                /// Check if it can be Nullable.
                if (checkIfStructIsNamedUnion(struct_schema))
                {
                    const auto & fields = struct_schema.getUnionFields();
                    if (fields.size() != 2 || (!fields[0]->type.isVoid() && !fields[1]->type.isVoid()))
                    {
                        if (skip_unsupported_fields)
                            return nullptr;
                        throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unions are not supported");
                    }
                    const auto & value_type = fields[0]->type.isVoid() ? fields[1]->type : fields[0]->type;
                    if (value_type.isStruct() || value_type.isList())
                    {
                        if (skip_unsupported_fields)
                            return nullptr;
                        throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Tuples and Lists cannot be inside Nullable");
                    }

                    auto nested_type = getDataTypeFromCapnProtoType(value_type, skip_unsupported_fields);
                    if (!nested_type)
                        return nullptr;
                    return make_intrusive<DataTypeNullable>(nested_type);
                }

                if (checkIfStructContainsUnnamedUnion(struct_schema))
                    throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unnamed union is not supported");

                /// Treat Struct as Tuple.
                DataTypes nested_types;
                Names nested_names;
                for (const auto * field : struct_schema.getNonUnionFields())
                {
                    auto nested_type = getDataTypeFromCapnProtoType(field->type, skip_unsupported_fields);
                    if (!nested_type)
                        continue;
                    nested_names.push_back(field->name);
                    nested_types.push_back(nested_type);
                }
                if (nested_types.empty())
                    return nullptr;
                return make_intrusive<DataTypeTuple>(std::move(nested_types), std::move(nested_names));
            }
            case TypeKind::Void:
            case TypeKind::Interface:
            case TypeKind::AnyPointer:
            {
                if (skip_unsupported_fields)
                    return nullptr;
                throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unsupported CapnProtoType: {}", getCapnProtoFullTypeName(capnp_type));
            }
        }
}

}

NamesAndTypesList capnProtoSchemaToCHSchema(const CapnProto::StructSchema & schema, bool skip_unsupported_fields)
{
    if (checkIfStructContainsUnnamedUnion(schema))
        throw Exception(ErrorCodes::CAPN_PROTO_BAD_TYPE, "Unnamed union is not supported");

    NamesAndTypesList names_and_types;
    for (const auto * field : schema.getNonUnionFields())
    {
        auto type = getDataTypeFromCapnProtoType(field->type, skip_unsupported_fields);
        if (type)
            names_and_types.emplace_back(field->name, type);
    }
    if (names_and_types.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot convert CapnProto schema to ClickHouse table schema, all fields have unsupported types");

    return names_and_types;
}

}
