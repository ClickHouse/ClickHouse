#pragma once

#include "config.h"
#if USE_PROTOBUF

#include <memory>
#include <base/types.h>


namespace google
{
namespace protobuf
{
    class Descriptor;
    class FileDescriptor;
}
}

namespace DB
{
class FormatSchemaInfo;
class IParsedFormatSchema;

/** Parses google protobuf schemas. The parsed schemas are kept in the format schema cache.
  * This class is used to handle the "Protobuf" input/output formats.
  */
class ProtobufSchemas
{
public:
    enum class WithEnvelope : uint8_t
    {
        // Return descriptor for a top-level message with a user-provided name.
        // Example: In protobuf schema
        //   message MessageType {
        //     string colA = 1;
        //     int32 colB = 2;
        //   }
        // message_name = "MessageType" returns a descriptor. Used by IO
        // formats Protobuf and ProtobufSingle.
        No,
        // Return descriptor for a message with a user-provided name one level
        // below a top-level message with the hardcoded name "Envelope".
        // If no "Envelope" message exists, the top-level message type
        // specified in format_schema is used directly.
        // Example: In protobuf schema
        //   message Envelope {
        //     message MessageType {
        //       string colA = 1;
        //       int32 colB = 2;
        //     }
        //   }
        // message_name = "MessageType" returns a descriptor. Used by IO format
        // ProtobufList.
        Yes
    };

    class ImporterWithSourceTree;
    struct DescriptorHolder
    {
        DescriptorHolder(std::shared_ptr<const IParsedFormatSchema> schema_, const google::protobuf::Descriptor * message_descriptor_)
            : schema(std::move(schema_))
            , message_descriptor(message_descriptor_)
        {}
    private:
        std::shared_ptr<const IParsedFormatSchema> schema;
    public:
        const google::protobuf::Descriptor * message_descriptor;
    };

    /// Returns the descriptor of the message type with the parsed schema it belongs to, since the descriptor is valid
    /// only while the schema is. The function always returns a valid message descriptor, it throws an exception
    /// if it cannot load or parse the file.
    static DescriptorHolder
    getMessageTypeForFormatSchema(const FormatSchemaInfo & info, WithEnvelope with_envelope, const String & google_protos_path);
};

}

#endif
