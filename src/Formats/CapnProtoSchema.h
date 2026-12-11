#pragma once

#include <Common/DequeWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/NamesAndTypes.h>
#include <Formats/CapnProtoMessage.h>

#include <optional>

namespace DB
{

class FormatSchemaInfo;

namespace CapnProto
{

enum class TypeKind : UInt8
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
    Enum,
    Struct,
    Interface,
    /// `AnyPointer`, `AnyStruct`, `AnyList`, `Capability`, and a parameter of a generic type that is not set.
    AnyPointer,
};

struct EnumSchema
{
    String name;
    /// The position of a name is its value.
    VectorWithMemoryTracking<String> enumerants;
};

struct StructSchema;

struct Type
{
    TypeKind kind = TypeKind::Void;
    /// For `List`.
    const Type * element_type = nullptr;
    /// For `Enum`.
    const EnumSchema * enum_schema = nullptr;
    /// For `Struct`.
    const StructSchema * struct_schema = nullptr;

    [[nodiscard]] bool isVoid() const { return kind == TypeKind::Void; }
    [[nodiscard]] bool isList() const { return kind == TypeKind::List; }
    [[nodiscard]] bool isStruct() const { return kind == TypeKind::Struct; }

    /// The size of a value of this type as an element of a list.
    [[nodiscard]] ElementSize getElementSize() const;
};

struct Field
{
    String name;
    Type type;
    /// The position of the field in the list of fields of its struct.
    UInt32 index = 0;
    /// Where the value is in the struct: the offset in the data section in units of the size of the value
    /// (in bits for `Bool`), or the index in the pointer section. Zero for `Void` and for groups.
    UInt32 offset = 0;
    /// If the field is a member of the union of its struct: the value of the tag of the union that means this field.
    std::optional<UInt16> discriminant;

    [[nodiscard]] bool isInUnion() const { return discriminant.has_value(); }
};

/// A struct, or a group of fields of a struct. A group is not a separate object in a message:
/// its fields are stored in the struct, so it has the size of the struct.
/// A union with a name is a group which has all its fields in its union.
struct StructSchema
{
    String name;
    StructSize size;
    bool is_group = false;
    /// The offset of the tag of the union in the data section, in units of 16 bits. It has a meaning if there is a union.
    UInt32 discriminant_offset = 0;
    /// The fields of the struct in the order of their numbers.
    VectorWithMemoryTracking<Field> fields;
    /// The fields that are members of the union and all the others. They refer to `fields`.
    VectorWithMemoryTracking<const Field *> union_fields;
    VectorWithMemoryTracking<const Field *> non_union_fields;
};

/// Owns the types of a message. The types refer to each other, and a struct can contain itself.
struct SchemaStorage
{
    DequeWithMemoryTracking<StructSchema> structs;
    DequeWithMemoryTracking<EnumSchema> enums;
    DequeWithMemoryTracking<Type> types;
};

}

/// Reads schema files in the Cap'n Proto schema language. The schemas are owned by the parser.
class CapnProtoSchemaParser
{
public:
    const CapnProto::StructSchema & getMessageSchema(const FormatSchemaInfo & schema_info);

private:
    DequeWithMemoryTracking<CapnProto::SchemaStorage> schemas;
};

bool checkIfStructContainsUnnamedUnion(const CapnProto::StructSchema & struct_schema);
bool checkIfStructIsNamedUnion(const CapnProto::StructSchema & struct_schema);

/// Get full name of type for better exception messages.
String getCapnProtoFullTypeName(const CapnProto::Type & type);

NamesAndTypesList capnProtoSchemaToCHSchema(const CapnProto::StructSchema & schema, bool skip_unsupported_fields);

}
