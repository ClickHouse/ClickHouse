#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include "config.h"

#if USE_PROTOBUF

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <IO/WriteHelpers.h>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/descriptor_database.h>
#include <google/protobuf/dynamic_message.h>
#include <google/protobuf/message.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{

using ProtobufField = google::protobuf::FieldDescriptor;
using ProtobufMessage = google::protobuf::Message;

class MCAPProtobufMessageDecoder final : public IMCAPMessageDecoder
{
public:
    MCAPProtobufMessageDecoder(const MCAPSchema & schema, UInt64 max_array_size_)
        : max_array_size(max_array_size_)
    {
        google::protobuf::FileDescriptorSet files;
        if (!files.ParseFromArray(schema.data.data(), static_cast<int>(schema.data.size())))
            throw Exception(ErrorCodes::INCORRECT_DATA, "The schema '{}' is not a Protobuf FileDescriptorSet", schema.name);

        for (const auto & file : files.file())
            if (!database.Add(file))
                throw Exception(ErrorCodes::INCORRECT_DATA, "The schema '{}' has the file '{}' more than once", schema.name, file.name());

        const auto * descriptor = pool.FindMessageTypeByName(std::string(schema.name));
        if (!descriptor)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The Protobuf schema of a channel has no valid message type '{}'", schema.name);

        message.reset(factory.GetPrototype(descriptor)->New());
    }

    void decode(std::string_view data, WriteBuffer & out) override
    {
        if (!message->ParseFromArray(data.data(), static_cast<int>(data.size())))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged Protobuf message of the type '{}'", message->GetDescriptor()->full_name());
        writeMessage(*message, out);
    }

private:
    const UInt64 max_array_size;
    google::protobuf::SimpleDescriptorDatabase database;
    google::protobuf::DescriptorPool pool{&database};
    google::protobuf::DynamicMessageFactory factory{&pool};
    std::unique_ptr<ProtobufMessage> message;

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

            if (!field->is_repeated())
            {
                writeValue(value, *reflection, *field, -1, out);
                continue;
            }

            const int size = reflection->FieldSize(value, field);
            if (static_cast<UInt64>(size) > max_array_size)
            {
                writeCString("null", out);
                continue;
            }

            if (field->is_map())
            {
                writeMap(value, *reflection, *field, size, out);
                continue;
            }

            writeChar('[', out);
            for (int index = 0; index < size; ++index)
            {
                if (index != 0)
                    writeChar(',', out);
                writeValue(value, *reflection, *field, index, out);
            }
            writeChar(']', out);
        }

        if (delimiter == '{')
            writeChar('{', out);
        writeChar('}', out);
    }

    /// A map is a repeated message with the fields `key` and `value`. A key of JSON is a string.
    void writeMap(const ProtobufMessage & value, const google::protobuf::Reflection & reflection, const ProtobufField & field, int size, WriteBuffer & out) const
    {
        const auto * key = field.message_type()->map_key();
        const auto * mapped = field.message_type()->map_value();

        writeChar('{', out);
        for (int index = 0; index < size; ++index)
        {
            if (index != 0)
                writeChar(',', out);

            const auto & entry = reflection.GetRepeatedMessage(value, &field, index);
            const auto & entry_reflection = *entry.GetReflection();
            if (key->cpp_type() == ProtobufField::CPPTYPE_STRING)
            {
                writeValue(entry, entry_reflection, *key, -1, out);
            }
            else
            {
                writeChar('"', out);
                writeValue(entry, entry_reflection, *key, -1, out);
                writeChar('"', out);
            }
            writeChar(':', out);
            writeValue(entry, entry_reflection, *mapped, -1, out);
        }
        writeChar('}', out);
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
                    writeCString("null", out);
                else
                    writeMCAPJSONString(base64Encode(string), out);
                break;
            }
            case ProtobufField::CPPTYPE_MESSAGE:
                writeMessage(is_repeated ? reflection.GetRepeatedMessage(value, &field, index) : reflection.GetMessage(value, &field), out);
                break;
        }
    }
};

}

MCAPMessageDecoderPtr createMCAPProtobufMessageDecoder(const MCAPSchema & schema, UInt64 max_array_size)
{
    return std::make_unique<MCAPProtobufMessageDecoder>(schema, max_array_size);
}

}

#else

namespace DB
{

MCAPMessageDecoderPtr createMCAPProtobufMessageDecoder(const MCAPSchema &, UInt64)
{
    return nullptr;
}

}

#endif
