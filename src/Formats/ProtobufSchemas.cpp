#include "config.h"

#if USE_PROTOBUF
#    include <Formats/FormatSchemaInfo.h>
#    include <Formats/ProtobufSchemas.h>
#    include <Formats/ProtobufSchemaRegistry.h>
#    include <google/protobuf/descriptor.pb.h>
#    include <google/protobuf/compiler/importer.h>
#    include <Common/Exception.h>
#    include <Common/checkStackSize.h>

#    include <exception>
#    include <utility>


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_PROTOBUF_SCHEMA;
    extern const int UNKNOWN_PROTOBUF_FORMAT;
}

ProtobufSchemas::ProtobufSchemas()
    : max_entries(FormatSchemaInfo::DEFAULT_CACHE_MAX_ENTRIES)
{
}

ProtobufSchemas & ProtobufSchemas::instance()
{
    static ProtobufSchemas instance;
    return instance;
}

void ProtobufSchemas::clear()
{
    std::lock_guard lock(mutex);
    importers.clear();
    lru.clear();
    clearProtobufSchemaRegistryCache();
}

void ProtobufSchemas::setMaxEntries(size_t max_entries_)
{
    std::lock_guard lock(mutex);
    max_entries = max_entries_;
    evictIfNeeded(lock);
}

void ProtobufSchemas::evictIfNeeded(std::lock_guard<std::mutex> &)
{
    /// An evicted importer stays alive while a `DescriptorHolder` of a running query refers to it.
    while (max_entries && importers.size() > max_entries)
    {
        importers.erase(lru.back());
        lru.pop_back();
    }
}

class ProtobufSchemas::ImporterWithSourceTree : public google::protobuf::compiler::MultiFileErrorCollector,
                                                public google::protobuf::compiler::SourceTree
{
public:
    explicit ImporterWithSourceTree(const String & schema_directory, const String & google_protos_path, WithEnvelope with_envelope_)
        : importer(this, this), with_envelope(with_envelope_)
    {
        disk_source_tree.MapPath("", schema_directory);
        disk_source_tree.MapPath("", google_protos_path);
    }

    ~ImporterWithSourceTree() override = default;

    /// Compiles the file, throws if it cannot be compiled.
    const google::protobuf::FileDescriptor * importFile(const String & schema_path)
    {
        open_exception = nullptr;
        const auto * file_descriptor = importer.Import(schema_path);
        if (open_exception)
        {
            error.reset();
            std::rethrow_exception(std::exchange(open_exception, nullptr));
        }

        if (error)
        {
            auto info = error.value();
            error.reset();
            throw Exception(
                ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA,
                "Cannot parse '{}' file, found an error at line {}, column {}, {}",
                info.filename,
                std::to_string(info.line),
                std::to_string(info.column),
                info.message);
        }

        if (!file_descriptor)
            throw Exception(
                ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA,
                "Cannot parse '{}' file",
                schema_path);

        return file_descriptor;
    }

    const google::protobuf::Descriptor * findMessage(
        const google::protobuf::FileDescriptor * file_descriptor, const String & schema_path, const String & message_name) const
    {
        if (with_envelope == WithEnvelope::Yes)
        {
            const auto * envelope_descriptor = file_descriptor->FindMessageTypeByName("Envelope");
            if (envelope_descriptor)
            {
                const auto * message_descriptor = envelope_descriptor->FindNestedTypeByName(message_name);
                if (message_descriptor)
                    return message_descriptor;
            }
        }

        const auto * message_descriptor = file_descriptor->FindMessageTypeByName(message_name);
        if (!message_descriptor)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Could not find a message named '{}' in the schema file '{}'",
                message_name, schema_path);

        return message_descriptor;
    }

private:
    // Overrides google::protobuf::compiler::MultiFileErrorCollector:
    void RecordError(absl::string_view filename, int line, int column, absl::string_view message) override
    {
        /// Protobuf library code is not exception safe, we should
        /// remember the error and throw it later from our side.
        error = ErrorInfo{
            std::string(filename),
            line,
            column,
            std::string(message),
        };
    }

    // Overrides google::protobuf::compiler::SourceTree:
    /// The importer recurses once per file of a chain of imports and opens each of them here.
    google::protobuf::io::ZeroCopyInputStream * Open(absl::string_view filename) override
    {
        try
        {
            checkStackSize();
        }
        catch (...)
        {
            /// Rethrown by `import`, protobuf library code is not exception safe.
            open_exception = std::current_exception();
            return nullptr;
        }
        return disk_source_tree.Open(filename);
    }

    std::string GetLastErrorMessage() override { return disk_source_tree.GetLastErrorMessage(); }

    google::protobuf::compiler::DiskSourceTree disk_source_tree;
    google::protobuf::compiler::Importer importer;
    const WithEnvelope with_envelope;

    struct ErrorInfo
    {
        String filename;
        int line;
        int column;
        String message;
    };

    std::optional<ErrorInfo> error;
    std::exception_ptr open_exception;
};


ProtobufSchemas::DescriptorHolder ProtobufSchemas::FileDescriptorHolder::messageByName(const String & name) const
{
    const auto * message = file_descriptor->FindMessageTypeByName(name);
    if (!message)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Could not find a top-level message named '{}' in the registry schema", name);
    return {owner, message};
}

ProtobufSchemas::DescriptorHolder ProtobufSchemas::FileDescriptorHolder::messageByIndexes(std::span<const size_t> indexes) const
{
    if (indexes.empty() || indexes[0] >= static_cast<size_t>(file_descriptor->message_type_count()))
        throw Exception(ErrorCodes::UNKNOWN_PROTOBUF_FORMAT, "Invalid top-level message index in Confluent Protobuf record");

    const auto * message = file_descriptor->message_type(static_cast<int>(indexes[0]));
    for (size_t i = 1; i < indexes.size(); ++i)
    {
        if (indexes[i] >= static_cast<size_t>(message->nested_type_count()))
            throw Exception(ErrorCodes::UNKNOWN_PROTOBUF_FORMAT, "Invalid nested message index in Confluent Protobuf record");
        message = message->nested_type(static_cast<int>(indexes[i]));
    }
    /// The registry preserves explicitly declared entry indexes and appends any
    /// compiler-generated entries after the declared nested messages.
    if (message->options().map_entry())
        throw Exception(ErrorCodes::UNKNOWN_PROTOBUF_FORMAT, "Map entries are not standalone Confluent Protobuf messages");
    return {owner, message};
}

ProtobufSchemas::DescriptorHolder
ProtobufSchemas::getMessageTypeForFormatSchema(const FormatSchemaInfo & info, WithEnvelope with_envelope, const String & google_protos_path)
{
    /// Auto-generated schema should not be stored in the import cache. Generated schemas are typically temporary and
    /// may throw exceptions during type inference (e.g., protobufSchemaToCHSchema). Caching them could pollute the
    /// global cache with invalid importers, leading to failures in subsequent schema inference. Instead, we create and
    /// return a local importer without caching.
    if (info.isGenerated())
    {
        auto import = std::make_shared<ImporterWithSourceTree>(info.schemaDirectory(), google_protos_path, with_envelope);
        const auto * file_descriptor = import->importFile(info.schemaPath());
        return DescriptorHolder(import, import->findMessage(file_descriptor, info.schemaPath(), info.messageName()));
    }

    std::lock_guard lock(mutex);
    auto key = ImporterKey{info.schemaDirectory(), info.schemaPath(), with_envelope};
    auto it = importers.find(key);
    if (it == importers.end())
    {
        /// Compile first, so that a schema which fails to compile leaves nothing in the cache.
        auto import = std::make_shared<ImporterWithSourceTree>(info.schemaDirectory(), google_protos_path, with_envelope);
        const auto * file_descriptor = import->importFile(info.schemaPath());

        lru.push_front(key);
        try
        {
            it = importers.emplace(key, Entry{std::move(import), file_descriptor, lru.begin()}).first;
        }
        catch (...)
        {
            lru.pop_front();
            throw;
        }
        evictIfNeeded(lock);
    }
    else
    {
        lru.splice(lru.begin(), lru, it->second.lru_position);
    }

    const auto & entry = it->second;
    return DescriptorHolder(entry.importer, entry.importer->findMessage(entry.file_descriptor, info.schemaPath(), info.messageName()));
}

}

#endif
