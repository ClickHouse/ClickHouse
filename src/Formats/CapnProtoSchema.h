#pragma once

#include <Common/DequeWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/NamesAndTypes.h>
#include <Formats/CapnProtoMessage.h>

#include <memory>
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

/// Creates the fields of a struct when they are asked for the first time.
///
/// The structs of a schema are not created all at once, because their number is not bounded: a generic struct
/// can refer to itself with other parameters each time, such as `struct Tree(T) { children @0 :Tree(List(T)); }`.
/// So a struct has its fields only if it is used, for example if it is the type of a column which is read.
class IStructFieldsSource
{
public:
    virtual ~IStructFieldsSource() = default;

    /// Calls `StructSchema::setFields` of the struct.
    virtual void fillFields(const StructSchema & schema) = 0;
};

/// A struct, or a group of fields of a struct. A group is not a separate object in a message:
/// its fields are stored in the struct, so it has the size of the struct.
/// A union with a name is a group which has all its fields in its union.
///
/// The fields are created on the first access, so a schema must not be used from several threads at once.
struct StructSchema
{
    String name;
    StructSize size;
    bool is_group = false;
    /// The offset of the tag of the union in the data section, in units of 16 bits. It has a meaning if there is a union.
    UInt32 discriminant_offset = 0;

    /// The fields of the struct in the order of their numbers.
    [[nodiscard]] const VectorWithMemoryTracking<Field> & getFields() const
    {
        fillFields();
        return fields;
    }

    /// The fields that are members of the union and all the others. They refer to the fields above.
    [[nodiscard]] const VectorWithMemoryTracking<const Field *> & getUnionFields() const
    {
        fillFields();
        return union_fields;
    }

    [[nodiscard]] const VectorWithMemoryTracking<const Field *> & getNonUnionFields() const
    {
        fillFields();
        return non_union_fields;
    }

    /// The fields will be asked from the source. It must outlive the struct.
    void setFieldsSource(IStructFieldsSource & source) { fields_source = &source; }
    void setFields(VectorWithMemoryTracking<Field> fields_);

private:
    void fillFields() const
    {
        if (fields_source)
            fields_source->fillFields(*this);
    }

    /// It is set while the struct has no fields yet.
    IStructFieldsSource * fields_source = nullptr;
    VectorWithMemoryTracking<Field> fields;
    VectorWithMemoryTracking<const Field *> union_fields;
    VectorWithMemoryTracking<const Field *> non_union_fields;
};

/// Owns the types of a message. The types refer to each other, and a struct can contain itself.
/// The enums are in the compiled schema, which `fields_source` keeps.
struct SchemaStorage
{
    DequeWithMemoryTracking<StructSchema> structs;
    DequeWithMemoryTracking<Type> types;
    /// It is the last one, so it is destroyed before the structs it refers to.
    std::unique_ptr<IStructFieldsSource> fields_source;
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
