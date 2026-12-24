#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include "config.h"

#if USE_PROTOBUF

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Core/Names.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatSettings.h>
#include <Formats/ProtobufReader.h>
#include <Formats/ProtobufSchemas.h>
#include <Formats/ProtobufSerializer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <limits>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/dynamic_message.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/message.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int TOO_DEEP_RECURSION;
}

namespace
{

using ProtobufField = google::protobuf::FieldDescriptor;
using ProtobufMessage = google::protobuf::Message;

constexpr size_t max_depth_of_prototypes = 1000;

/// The library takes a size as an `int`.
int getSizeForProtobuf(size_t size)
{
    if (size > static_cast<size_t>(std::numeric_limits<int>::max()))
        throw Exception(ErrorCodes::INCORRECT_DATA, "{} bytes are too many for the Protobuf library", size);
    return static_cast<int>(size);
}

/// The message types of a schema, which is a binary `FileDescriptorSet`.
class ProtobufSchema
{
public:
    explicit ProtobufSchema(const MCAPSchema & schema)
    {
        google::protobuf::FileDescriptorSet files;
        if (!files.ParseFromArray(schema.data.data(), getSizeForProtobuf(schema.data.size())))
            throw Exception(ErrorCodes::INCORRECT_DATA, "The schema '{}' is not a Protobuf FileDescriptorSet", schema.name);

        buildFiles(files, schema.name);

        message_type = pool.FindMessageTypeByName(std::string(schema.name));
        if (!message_type)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The Protobuf schema of a channel has no message type '{}'", schema.name);
    }

    [[nodiscard]] const google::protobuf::DescriptorPool & getPool() const { return pool; }
    /// Of the messages of the channel.
    [[nodiscard]] const google::protobuf::Descriptor & getMessageType() const { return *message_type; }

private:
    google::protobuf::DescriptorPool pool;
    const google::protobuf::Descriptor * message_type = nullptr;

    /// A file is built after the files that it imports, so that the library does not look for them with recursive calls.
    void buildFiles(const google::protobuf::FileDescriptorSet & files, std::string_view schema_name)
    {
        UnorderedMapWithMemoryTracking<std::string_view, int> index_by_name;
        for (int i = 0; i < files.file_size(); ++i)
            if (!index_by_name.emplace(files.file(i).name(), i).second)
                throw Exception(ErrorCodes::INCORRECT_DATA, "The schema '{}' has the file '{}' more than once", schema_name, files.file(i).name());

        VectorWithMemoryTracking<int> num_imports_to_build(files.file_size());
        VectorWithMemoryTracking<VectorWithMemoryTracking<int>> importers(files.file_size());
        VectorWithMemoryTracking<int> ready;
        for (int i = 0; i < files.file_size(); ++i)
        {
            for (const auto & import : files.file(i).dependency())
            {
                const auto imported = index_by_name.find(import);
                if (imported == index_by_name.end())
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "The schema '{}' has the file '{}', which imports the file '{}' that the schema does not have",
                        schema_name, files.file(i).name(), import);
                importers[imported->second].push_back(i);
                ++num_imports_to_build[i];
            }
            if (num_imports_to_build[i] == 0)
                ready.push_back(i);
        }

        int num_built = 0;
        while (!ready.empty())
        {
            const int file = ready.back();
            ready.pop_back();
            if (!pool.BuildFile(files.file(file)))
                throw Exception(ErrorCodes::INCORRECT_DATA, "The schema '{}' has the file '{}', which is not valid", schema_name, files.file(file).name());

            ++num_built;
            for (const int importer : importers[file])
                if (--num_imports_to_build[importer] == 0)
                    ready.push_back(importer);
        }

        if (num_built != files.file_size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "The schema '{}' has files that import each other", schema_name);
    }
};

class MCAPProtobufMessageDecoder final : public IMCAPMessageDecoder
{
public:
    MCAPProtobufMessageDecoder(const MCAPSchema & schema_, UInt64 max_array_size_)
        : max_array_size(max_array_size_)
        , schema(schema_)
    {
        checkDepthOfPrototypes(schema.getMessageType(), schema_.name);
        message.reset(factory.GetPrototype(&schema.getMessageType())->New());
    }

    bool decode(std::string_view data, WriteBuffer & out, MCAPOmittedPaths * omitted_) override
    {
        omitted = omitted_;
        google::protobuf::io::CodedInputStream input(reinterpret_cast<const uint8_t *>(data.data()), getSizeForProtobuf(data.size()));
        /// The parser finds the extensions of the schema in its pool.
        input.SetExtensionRegistry(&schema.getPool(), &factory);
        /// A message without a required field of proto2 is decoded with the fields that it has, as other readers of MCAP do.
        if (!message->ParsePartialFromCodedStream(&input) || !input.ConsumedEntireMessage())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged Protobuf message of the type '{}'", message->GetDescriptor()->full_name());
        writeMessage(*message, out);
        return true;
    }

private:
    const UInt64 max_array_size;
    /// The one of the message that `decode` works on.
    MCAPOmittedPaths * omitted = nullptr;
    const ProtobufSchema schema;
    google::protobuf::DynamicMessageFactory factory{&schema.getPool()};
    std::unique_ptr<ProtobufMessage> message;

    /// The library makes the prototype of a message type together with the prototypes of the types of its fields, with recursive
    /// calls. The schema is input data, so the chain of such types is limited to keep the stack safe.
    void checkDepthOfPrototypes(const google::protobuf::Descriptor & root, std::string_view schema_name) const
    {
        struct Frame
        {
            const google::protobuf::Descriptor * type;
            int next_field = 0;
            size_t depth = 1;
        };

        /// The length of the longest chain from each type. Zero while the type is in `stack`.
        UnorderedMapWithMemoryTracking<const google::protobuf::Descriptor *, size_t> depths;
        VectorWithMemoryTracking<const google::protobuf::Descriptor *> starts{&root};
        VectorWithMemoryTracking<Frame> stack;
        size_t max_depth = 0;
        bool has_cycle = false;

        /// The prototype of the type of an extension is made when a message has the extension, and it starts its own chain.
        auto add_types_of_extensions = [&](const google::protobuf::Descriptor * type)
        {
            if (type->extension_range_count() == 0)
                return;

            std::vector<const ProtobufField *> extensions; /// STYLE_CHECK_ALLOW_STD_CONTAINERS: the type of the library
            schema.getPool().FindAllExtensions(type, &extensions);
            for (const auto * extension : extensions)
                if (extension->cpp_type() == ProtobufField::CPPTYPE_MESSAGE)
                    starts.push_back(extension->message_type());
        };

        while (!starts.empty())
        {
            const auto * start = starts.back();
            starts.pop_back();
            if (!depths.emplace(start, 0).second)
                continue;

            add_types_of_extensions(start);
            stack.push_back({start});
            while (!stack.empty())
            {
                Frame & frame = stack.back();
                if (frame.next_field == frame.type->field_count())
                {
                    const size_t depth = frame.depth;
                    depths[frame.type] = depth;
                    max_depth = std::max(max_depth, depth);
                    stack.pop_back();
                    if (!stack.empty())
                        stack.back().depth = std::max(stack.back().depth, depth + 1);
                    continue;
                }

                const auto * field = frame.type->field(frame.next_field);
                ++frame.next_field;
                if (field->cpp_type() != ProtobufField::CPPTYPE_MESSAGE)
                    continue;

                /// The prototype of the type of a repeated field or of a field of a `oneof` is made later, and it starts its own chain.
                /// A map is not such a field. The library makes the prototypes of its entry and of its value at once.
                const auto * type = field->message_type();
                if ((field->is_repeated() && !field->is_map()) || field->real_containing_oneof())
                {
                    starts.push_back(type);
                    continue;
                }

                const auto [found, is_new] = depths.emplace(type, 0);
                if (is_new)
                {
                    add_types_of_extensions(type);
                    stack.push_back({type});
                }
                else if (found->second == 0)
                    has_cycle = true;
                else
                    frame.depth = std::max(frame.depth, found->second + 1);
            }
        }

        /// With types that are fields of each other, the chain is not longer than the number of all the types.
        const size_t depth = has_cycle ? depths.size() : max_depth;
        if (depth > max_depth_of_prototypes)
            throw Exception(ErrorCodes::TOO_DEEP_RECURSION,
                "The Protobuf schema '{}' has a chain of {} message types that are fields of each other, and the maximum is {}",
                schema_name, depth, max_depth_of_prototypes);
    }

    void writeMessage(const ProtobufMessage & value, WriteBuffer & out) const
    {
        checkStackSize();

        const auto * descriptor = value.GetDescriptor();
        const auto * reflection = value.GetReflection();

        char delimiter = '{';
        for (int i = 0; i < descriptor->field_count(); ++i)
        {
            const auto * field = descriptor->field(i);
            /// A field that is not set has no value, and a field without presence has its default value.
            if (!field->is_repeated() && field->has_presence() && !reflection->HasField(value, field))
                continue;

            writeChar(delimiter, out);
            delimiter = ',';
            writeMCAPJSONString(field->name(), out);
            writeChar(':', out);
            writeField(value, *reflection, *field, out);
        }

        /// Only a message type with extension ranges can have extensions. They are not in the list of its fields.
        if (descriptor->extension_range_count() != 0)
        {
            std::vector<const ProtobufField *> fields; /// STYLE_CHECK_ALLOW_STD_CONTAINERS: the type of the library
            reflection->ListFields(value, &fields);
            for (const auto * field : fields)
            {
                if (!field->is_extension())
                    continue;

                /// As in the JSON of Protobuf, the name is the full name of the extension in brackets.
                String name = "[";
                name += field->full_name();
                name += ']';

                writeChar(delimiter, out);
                delimiter = ',';
                writeMCAPJSONString(name, out);
                writeChar(':', out);
                writeField(value, *reflection, *field, out);
            }
        }

        if (delimiter == '{')
            writeChar('{', out);
        writeChar('}', out);
    }

    void writeField(const ProtobufMessage & value, const google::protobuf::Reflection & reflection, const ProtobufField & field, WriteBuffer & out) const
    {
        if (!field.is_repeated())
        {
            writeValue(value, reflection, field, -1, out);
            return;
        }

        const int size = reflection.FieldSize(value, &field);
        if (static_cast<UInt64>(size) > max_array_size)
        {
            writeCString("null", out);
            if (omitted)
                omitted->add(getPathName(field));
            return;
        }

        if (field.is_map())
        {
            if (omitted)
                omitted->enter(getPathName(field));
            writeMap(value, reflection, field, size, out);
            if (omitted)
                omitted->leave();
            return;
        }

        writeChar('[', out);
        for (int index = 0; index < size; ++index)
        {
            if (index != 0)
                writeChar(',', out);
            writeValue(value, reflection, field, index, out);
        }
        writeChar(']', out);
    }

    /// A map is a repeated message with the fields `key` and `value`. A key of JSON is a string.
    void writeMap(const ProtobufMessage & value, const google::protobuf::Reflection & reflection, const ProtobufField & field, int size, WriteBuffer & out) const
    {
        const auto * key = field.message_type()->map_key();
        const auto * mapped = field.message_type()->map_value();

        /// A message can have several entries with one key, and the value of the key is in the last of them.
        VectorWithMemoryTracking<UInt8> is_replaced;
        if (size > 1)
        {
            is_replaced.resize(size);
            UnorderedSetWithMemoryTracking<String> keys;
            for (int index = size - 1; index >= 0; --index)
            {
                WriteBufferFromOwnString key_out;
                writeMapKey(reflection.GetRepeatedMessage(value, &field, index), *key, key_out);
                is_replaced[index] = !keys.insert(key_out.str()).second;
            }
        }

        char delimiter = '{';
        for (int index = 0; index < size; ++index)
        {
            if (!is_replaced.empty() && is_replaced[index])
                continue;

            writeChar(delimiter, out);
            delimiter = ',';

            const auto & entry = reflection.GetRepeatedMessage(value, &field, index);
            writeMapKey(entry, *key, out);
            writeChar(':', out);
            writeValue(entry, *entry.GetReflection(), *mapped, -1, out);
        }

        if (delimiter == '{')
            writeChar('{', out);
        writeChar('}', out);
    }

    void writeMapKey(const ProtobufMessage & entry, const ProtobufField & key, WriteBuffer & out) const
    {
        const auto & reflection = *entry.GetReflection();
        if (key.cpp_type() == ProtobufField::CPPTYPE_STRING)
        {
            writeValue(entry, reflection, key, -1, out);
        }
        else
        {
            writeChar('"', out);
            writeValue(entry, reflection, key, -1, out);
            writeChar('"', out);
        }
    }

    /// `index` is the position of the value in a repeated field, and -1 for another field.
    void writeValue(const ProtobufMessage & value, const google::protobuf::Reflection & reflection, const ProtobufField & field, int index, WriteBuffer & out) const
    {
        const bool is_repeated = index >= 0;
        switch (field.cpp_type())
        {
            case ProtobufField::CPPTYPE_INT32:
                writeIntText(is_repeated ? reflection.GetRepeatedInt32(value, &field, index) : reflection.GetInt32(value, &field), out);
                break;
            case ProtobufField::CPPTYPE_INT64:
                writeIntText(is_repeated ? reflection.GetRepeatedInt64(value, &field, index) : reflection.GetInt64(value, &field), out);
                break;
            case ProtobufField::CPPTYPE_UINT32:
                writeIntText(is_repeated ? reflection.GetRepeatedUInt32(value, &field, index) : reflection.GetUInt32(value, &field), out);
                break;
            case ProtobufField::CPPTYPE_UINT64:
                writeIntText(is_repeated ? reflection.GetRepeatedUInt64(value, &field, index) : reflection.GetUInt64(value, &field), out);
                break;
            case ProtobufField::CPPTYPE_DOUBLE:
                writeMCAPJSONFloat(is_repeated ? reflection.GetRepeatedDouble(value, &field, index) : reflection.GetDouble(value, &field), out);
                break;
            case ProtobufField::CPPTYPE_FLOAT:
                writeMCAPJSONFloat(is_repeated ? reflection.GetRepeatedFloat(value, &field, index) : reflection.GetFloat(value, &field), out);
                break;
            case ProtobufField::CPPTYPE_BOOL:
            {
                const bool boolean = is_repeated ? reflection.GetRepeatedBool(value, &field, index) : reflection.GetBool(value, &field);
                writeCString(boolean ? "true" : "false", out);
                break;
            }
            case ProtobufField::CPPTYPE_ENUM:
            {
                /// A number that the schema does not name stays a number.
                const int number = is_repeated ? reflection.GetRepeatedEnumValue(value, &field, index) : reflection.GetEnumValue(value, &field);
                if (const auto * name = field.enum_type()->FindValueByNumber(number))
                    writeMCAPJSONString(name->name(), out);
                else
                    writeIntText(number, out);
                break;
            }
            case ProtobufField::CPPTYPE_STRING:
            {
                std::string scratch;
                const std::string & string = is_repeated
                    ? reflection.GetRepeatedStringReference(value, &field, index, &scratch)
                    : reflection.GetStringReference(value, &field, &scratch);

                if (field.type() != ProtobufField::TYPE_BYTES)
                    writeMCAPJSONString(string, out);
                else if (string.size() > max_array_size)
                {
                    writeCString("null", out);
                    if (omitted)
                        omitted->add(isMapEntryField(field) ? std::string_view() : getPathName(field));
                }
                else
                    writeMCAPJSONString(base64Encode(string), out);
                break;
            }
            case ProtobufField::CPPTYPE_MESSAGE:
            {
                const bool is_path_part = omitted && !isMapEntryField(field);
                if (is_path_part)
                    omitted->enter(getPathName(field));
                writeMessage(is_repeated ? reflection.GetRepeatedMessage(value, &field, index) : reflection.GetMessage(value, &field), out);
                if (is_path_part)
                    omitted->leave();
                break;
            }
        }
    }

    /// The key and the value of a map have the path of the map, which `writeMap` enters.
    static bool isMapEntryField(const ProtobufField & field)
    {
        return field.containing_type()->options().map_entry();
    }

    static std::string_view getPathName(const ProtobufField & field)
    {
        return field.is_extension() ? std::string_view(field.full_name()) : std::string_view(field.name());
    }
};

/// A field of a message type for the decoder into columns, or a part of its type.
struct ProtobufTypedField
{
    enum class Kind : UInt8
    {
        Value,
        /// The numbers become the names.
        Enum,
        /// The tuples of seconds and nanoseconds become times.
        Timestamp,
        Message,
        /// The arrays and the maps have one child for their values.
        Array,
        Map,
    };

    Kind kind = Kind::Value;
    const google::protobuf::EnumDescriptor * enum_type = nullptr;
    /// The type of the column that `ProtobufSerializer` fills. A message that can be absent is a Nullable tuple in it.
    DataTypePtr read_type;
    /// The type that the query gets. The fields of an absent message are NULL in it.
    DataTypePtr type;
    VectorWithMemoryTracking<ProtobufTypedField> children;
};

class ProtobufTypeBuilder
{
public:
    explicit ProtobufTypeBuilder(const FormatSettings & format_settings)
        : make_columns_nullable(format_settings.schema_inference_make_columns_nullable)
    {
    }

    /// Makes a tuple of the needed fields of the message type. The types of the result are null if there are none.
    ProtobufTypedField buildMessage(const google::protobuf::Descriptor & message_type, const MCAPFieldPaths & paths, bool can_be_absent)
    {
        checkStackSize();

        ProtobufTypedField res;
        res.kind = ProtobufTypedField::Kind::Message;

        /// A type cannot have itself inside, so such a field is left out unless the query names it.
        if (paths.isWhole() && std::ranges::contains(open_types, &message_type))
            return res;
        open_types.push_back(&message_type);

        Names names;
        DataTypes read_types;
        DataTypes types;
        for (int i = 0; i < message_type.field_count(); ++i)
        {
            const auto & field = *message_type.field(i);
            const MCAPFieldPaths field_paths = paths.get(field.name());
            if (field_paths.empty())
                continue;

            ProtobufTypedField child = buildField(field, field_paths, can_be_absent);
            if (!child.type)
                continue;

            names.emplace_back(field.name());
            read_types.push_back(child.read_type);
            types.push_back(child.type);
            res.children.push_back(std::move(child));
        }
        open_types.pop_back();

        if (types.empty())
            return res;

        res.read_type = make_intrusive<DataTypeTuple>(std::move(read_types), names);
        res.type = make_intrusive<DataTypeTuple>(std::move(types), names);
        return res;
    }

private:
    static constexpr size_t max_num_fields = 10000;

    const UInt64 make_columns_nullable;
    VectorWithMemoryTracking<const google::protobuf::Descriptor *> open_types;
    size_t num_fields = 0;

    [[nodiscard]] DataTypePtr makeNullable(const DataTypePtr & type, bool can_be_absent) const
    {
        return make_columns_nullable == 1 || (make_columns_nullable != 0 && can_be_absent) ? makeNullableOrLowCardinalityNullableSafe(type) : type;
    }

    ProtobufTypedField buildField(const ProtobufField & field, const MCAPFieldPaths & paths, bool is_parent_absent)
    {
        if (!field.is_repeated())
            return buildValue(field, paths, is_parent_absent);

        ProtobufTypedField res;
        if (field.is_map())
        {
            const ProtobufTypedField key = buildValue(*field.message_type()->map_key(), MCAPFieldPaths::all(), false);
            ProtobufTypedField value = buildValue(*field.message_type()->map_value(), MCAPFieldPaths::all(), false);
            if (!value.type)
                return res;

            res.kind = ProtobufTypedField::Kind::Map;
            res.read_type = make_intrusive<DataTypeMap>(removeNullable(key.read_type), value.read_type);
            res.type = make_intrusive<DataTypeMap>(removeNullable(key.read_type), value.type);
            res.children.push_back(std::move(value));
            return res;
        }

        ProtobufTypedField value = buildValue(field, paths, false);
        if (!value.type)
            return res;
        res.kind = ProtobufTypedField::Kind::Array;
        res.read_type = make_intrusive<DataTypeArray>(value.read_type);
        res.type = make_intrusive<DataTypeArray>(value.type);
        res.children.push_back(std::move(value));
        return res;
    }

    /// Of a field that is not repeated, or of one value of another field.
    ProtobufTypedField buildValue(const ProtobufField & field, const MCAPFieldPaths & paths, bool is_parent_absent)
    {
        if (++num_fields > max_num_fields)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The type of the Protobuf messages of a topic has more than {} fields", max_num_fields);

        /// The entry of a map always has its key and value.
        const bool has_presence = !field.is_repeated() && field.has_presence() && !field.containing_type()->options().map_entry();

        if (field.cpp_type() == ProtobufField::CPPTYPE_MESSAGE)
        {
            const auto & message_type = *field.message_type();
            ProtobufTypedField res;
            if (message_type.full_name() == "google.protobuf.Timestamp" && paths.isWhole())
            {
                res.kind = ProtobufTypedField::Kind::Timestamp;
                res.read_type = make_intrusive<DataTypeTuple>(
                    DataTypes{make_intrusive<DataTypeInt64>(), make_intrusive<DataTypeInt32>()}, Names{"seconds", "nanos"});
                res.type = makeNullable(make_intrusive<DataTypeDateTime64>(9), has_presence || is_parent_absent);
            }
            else if (field.type() != ProtobufField::TYPE_GROUP)
                res = buildMessage(message_type, paths, has_presence || is_parent_absent);

            if (res.type && has_presence && make_columns_nullable != 0)
                res.read_type = make_intrusive<DataTypeNullable>(res.read_type);
            return res;
        }

        ProtobufTypedField res;
        DataTypePtr type;
        switch (field.cpp_type())
        {
            case ProtobufField::CPPTYPE_INT32:
                type = make_intrusive<DataTypeInt32>();
                break;
            case ProtobufField::CPPTYPE_INT64:
                type = make_intrusive<DataTypeInt64>();
                break;
            case ProtobufField::CPPTYPE_UINT32:
                type = make_intrusive<DataTypeUInt32>();
                break;
            case ProtobufField::CPPTYPE_UINT64:
                type = make_intrusive<DataTypeUInt64>();
                break;
            case ProtobufField::CPPTYPE_DOUBLE:
                type = make_intrusive<DataTypeFloat64>();
                break;
            case ProtobufField::CPPTYPE_FLOAT:
                type = make_intrusive<DataTypeFloat32>();
                break;
            case ProtobufField::CPPTYPE_BOOL:
                type = DataTypeFactory::instance().get("Bool");
                break;
            case ProtobufField::CPPTYPE_ENUM:
                res.kind = ProtobufTypedField::Kind::Enum;
                res.enum_type = field.enum_type();
                type = make_intrusive<DataTypeInt32>();
                break;
            case ProtobufField::CPPTYPE_STRING:
            case ProtobufField::CPPTYPE_MESSAGE:
                type = make_intrusive<DataTypeString>();
                break;
        }

        res.read_type = makeNullable(type, has_presence);
        if (res.kind == ProtobufTypedField::Kind::Enum)
            type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
        res.type = makeNullable(type, has_presence || is_parent_absent);
        return res;
    }
};

/// Appends messages to columns with `ProtobufSerializer`, and then makes the columns of the types that the query gets.
class MCAPProtobufTypedMessageDecoder final : public MCAPSchemaMessageDecoder
{
public:
    MCAPProtobufTypedMessageDecoder(const MCAPSchema & schema_, const MCAPMessageColumns & columns, const FormatSettings & format_settings)
        : MCAPSchemaMessageDecoder(columns, format_settings)
        , schema(schema_)
        , root(ProtobufTypeBuilder(format_settings).buildMessage(schema.getMessageType(), MCAPFieldPaths(columns), false))
    {
        type = root.type;
        if (!type)
            return;

        const auto & tuple = assert_cast<const DataTypeTuple &>(*root.read_type);
        VectorWithMemoryTracking<size_t> missing_columns;
        serializer = ProtobufSerializer::create(
            tuple.getElementNames(),
            tuple.getElements(),
            missing_columns,
            ProtobufSchemas::DescriptorHolder(nullptr, &schema.getMessageType()),
            /*with_length_delimiter=*/ false,
            /*with_envelope=*/ false,
            /*flatten_google_wrappers=*/ false,
            /*oneof_presence=*/ false,
            reader);
    }

private:
    const ProtobufSchema schema;
    const ProtobufTypedField root;
    ReadBufferFromMemory no_message{std::string_view()};
    ProtobufReader reader{no_message};
    std::unique_ptr<ProtobufSerializer> serializer;

    MutableColumnPtr createMessages() override
    {
        MutableColumnPtr res = root.read_type->createColumn();
        const auto & tuple = assert_cast<const ColumnTuple &>(*res);
        Columns elements;
        for (size_t i = 0; i < tuple.tupleSize(); ++i)
            elements.push_back(tuple.getColumnPtr(i));
        serializer->setColumns(elements.data(), elements.size());
        return res;
    }

    void readMessage(std::string_view data, IColumn & to) override
    {
        ReadBufferFromMemory in(data.data(), data.size());
        reader.setReadBuffer(in);
        serializer->readRow(to.size());
        reader.setReadBuffer(no_message);
    }

    ColumnPtr finishMessages(MutableColumnPtr read_messages) const override
    {
        return convert(root, std::move(read_messages), nullptr);
    }

    /// `parent_nulls` has the rows where the message of the field is absent. It can be null.
    static ColumnPtr convert(const ProtobufTypedField & field, ColumnPtr column, ColumnPtr parent_nulls)
    {
        ColumnPtr nulls = parent_nulls;
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(column.get()))
        {
            nulls = mergeNulls(nullable->tryGetNullMapColumnPtr(), parent_nulls);
            column = nullable->getNestedColumnPtr();
        }

        switch (field.kind)
        {
            case ProtobufTypedField::Kind::Value:
                return makeNullable(field, std::move(column), nulls);
            case ProtobufTypedField::Kind::Enum:
                return convertEnum(field, assert_cast<const ColumnInt32 &>(*column), nulls);
            case ProtobufTypedField::Kind::Timestamp:
                return makeNullable(field, convertTimestamp(assert_cast<const ColumnTuple &>(*column)), nulls);
            case ProtobufTypedField::Kind::Message:
            {
                const auto & tuple = assert_cast<const ColumnTuple &>(*column);
                Columns elements;
                elements.reserve(field.children.size());
                for (size_t i = 0; i < field.children.size(); ++i)
                    elements.push_back(convert(field.children[i], tuple.getColumnPtr(i), nulls));
                return ColumnTuple::create(elements);
            }
            case ProtobufTypedField::Kind::Array:
            {
                const auto & array = assert_cast<const ColumnArray &>(*column);
                return ColumnArray::create(convert(field.children.front(), array.getDataPtr(), nullptr), array.getOffsetsPtr());
            }
            case ProtobufTypedField::Kind::Map:
            {
                const auto & array = assert_cast<const ColumnMap &>(*column).getNestedColumn();
                const auto & entries = assert_cast<const ColumnTuple &>(array.getData());
                const ColumnPtr values = convert(field.children.front(), entries.getColumnPtr(1), nullptr);
                return ColumnMap::create(ColumnArray::create(ColumnTuple::create(Columns{entries.getColumnPtr(0), values}), array.getOffsetsPtr()));
            }
        }
    }

    /// Each of them is null if there are no such rows.
    static ColumnPtr mergeNulls(const ColumnPtr & nulls, const ColumnPtr & parent_nulls)
    {
        if (!nulls || !parent_nulls)
            return nulls ? nulls : parent_nulls;

        const auto & left = assert_cast<const ColumnUInt8 &>(*nulls).getData();
        const auto & right = assert_cast<const ColumnUInt8 &>(*parent_nulls).getData();
        auto res = ColumnUInt8::create(left.size());
        for (size_t i = 0; i < left.size(); ++i)
            res->getData()[i] = left[i] | right[i];
        return res;
    }

    static ColumnPtr makeNullable(const ProtobufTypedField & field, ColumnPtr column, const ColumnPtr & nulls)
    {
        if (!field.type->isNullable())
            return column;
        return ColumnNullable::create(column, nulls);
    }

    static ColumnPtr convertEnum(const ProtobufTypedField & field, const ColumnInt32 & column, const ColumnPtr & nulls)
    {
        const auto * null_map = nulls ? assert_cast<const ColumnUInt8 &>(*nulls).getData().data() : nullptr;
        MutableColumnPtr res = field.type->createColumn();
        res->reserve(column.size());
        for (size_t i = 0; i < column.size(); ++i)
        {
            if (null_map && null_map[i])
            {
                res->insertDefault();
                continue;
            }

            /// A number that the schema does not name stays a number.
            const Int32 number = column.getData()[i];
            if (const auto * value = field.enum_type->FindValueByNumber(number))
                res->insertData(value->name().data(), value->name().size());
            else
            {
                const String text = toString(number);
                res->insertData(text.data(), text.size());
            }
        }
        return res;
    }

    static ColumnPtr convertTimestamp(const ColumnTuple & column)
    {
        const auto & seconds = assert_cast<const ColumnInt64 &>(column.getColumn(0)).getData();
        const auto & nanoseconds = assert_cast<const ColumnInt32 &>(column.getColumn(1)).getData();
        auto res = ColumnDateTime64::create(seconds.size(), 9);
        for (size_t i = 0; i < seconds.size(); ++i)
        {
            /// A time that does not fit is saturated.
            Int64 time = 0;
            if (common::mulOverflow(seconds[i], Int64(1'000'000'000), time) || common::addOverflow(time, Int64(nanoseconds[i]), time))
                time = seconds[i] < 0 ? std::numeric_limits<Int64>::min() : std::numeric_limits<Int64>::max();
            res->getData()[i] = time;
        }
        return res;
    }
};

}

MCAPMessageDecoderPtr createMCAPProtobufMessageDecoder(const MCAPSchema & schema, UInt64 max_array_size)
{
    return std::make_unique<MCAPProtobufMessageDecoder>(schema, max_array_size);
}

MCAPTypedMessageDecoderPtr
createMCAPProtobufTypedMessageDecoder(const MCAPSchema & schema, const MCAPMessageColumns & columns, const FormatSettings & format_settings)
{
    return std::make_unique<MCAPProtobufTypedMessageDecoder>(schema, columns, format_settings);
}

DataTypePtr getMCAPProtobufMessageType(const MCAPSchema & schema, const FormatSettings & format_settings)
{
    const ProtobufSchema protobuf_schema(schema);
    return ProtobufTypeBuilder(format_settings).buildMessage(protobuf_schema.getMessageType(), MCAPFieldPaths::all(), false).type;
}

}

#else

namespace DB
{

MCAPMessageDecoderPtr createMCAPProtobufMessageDecoder(const MCAPSchema &, UInt64)
{
    return nullptr;
}

MCAPTypedMessageDecoderPtr createMCAPProtobufTypedMessageDecoder(const MCAPSchema &, const MCAPMessageColumns &, const FormatSettings &)
{
    return nullptr;
}

DataTypePtr getMCAPProtobufMessageType(const MCAPSchema &, const FormatSettings &)
{
    return nullptr;
}

}

#endif
