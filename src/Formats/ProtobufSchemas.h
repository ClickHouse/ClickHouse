#pragma once

#include "config.h"
#if USE_PROTOBUF

#include <memory>
#include <mutex>
#include <span>
#include <unordered_map>
#include <base/types.h>
#include <boost/noncopyable.hpp>
#include <Common/ListWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>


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

/** Keeps google protobuf schemas parsed from files.
  * This class is used to handle the "Protobuf" input/output formats.
  *
  * Every distinct schema file gets its own importer, and a schema given in the `format_schema` setting
  * is a distinct file for every distinct text, so the number of importers is bounded: the least recently
  * used one is evicted when there are more than `max_entries`. A schema that fails to compile is not kept.
  */
class ProtobufSchemas : private boost::noncopyable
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

    static ProtobufSchemas & instance();
    // Clear cached protobuf schemas
    void clear();

    /// The maximum number of cached importers, 0 means no limit.
    void setMaxEntries(size_t max_entries_);

    class ImporterWithSourceTree;
    struct DescriptorHolder
    {
        DescriptorHolder(std::shared_ptr<const void> owner_, const google::protobuf::Descriptor * message_descriptor_)
            : owner(std::move(owner_))
            , message_descriptor(message_descriptor_)
        {}
    private:
        std::shared_ptr<const void> owner;
    public:
        const google::protobuf::Descriptor * message_descriptor;
    };

    struct FileDescriptorHolder
    {
        std::shared_ptr<const void> owner;
        const google::protobuf::FileDescriptor * file_descriptor;

        [[nodiscard]] DescriptorHolder messageByName(const String & name) const;
        [[nodiscard]] DescriptorHolder messageByIndexes(std::span<const size_t> indexes) const;
    };

    /// Parses the format schema, then parses the corresponding proto file, and
    /// returns holder (since the descriptor only valid if
    /// ImporterWithSourceTree is valid):
    ///
    ///     {ImporterWithSourceTree, protobuf::Descriptor - descriptor of the message type}.
    ///
    /// The function always return valid message descriptor, it throws an exception if it cannot load or parse the file.
    DescriptorHolder
    getMessageTypeForFormatSchema(const FormatSchemaInfo & info, WithEnvelope with_envelope, const String & google_protos_path);

private:
    ProtobufSchemas();

    struct ImporterKey
    {
        String schema_directory;
        String schema_path;
        WithEnvelope with_envelope;

        bool operator==(const ImporterKey & other) const = default;
    };

    struct ImporterKeyHash
    {
        size_t operator()(const ImporterKey & key) const
        {
            SipHash hash;
            hash.update(key.schema_directory);
            hash.update(key.schema_path);
            hash.update(key.with_envelope);
            return hash.get64();
        }
    };

    struct Entry
    {
        std::shared_ptr<ImporterWithSourceTree> importer;
        const google::protobuf::FileDescriptor * file_descriptor;
        /// The position of the key in `lru`.
        ListWithMemoryTracking<ImporterKey>::iterator lru_position;
    };

    void evictIfNeeded(std::lock_guard<std::mutex> & lock);

    /// Keys from the most to the least recently used.
    ListWithMemoryTracking<ImporterKey> lru;
    UnorderedMapWithMemoryTracking<ImporterKey, Entry, ImporterKeyHash> importers;
    size_t max_entries;
    std::mutex mutex;
};

}

#endif
