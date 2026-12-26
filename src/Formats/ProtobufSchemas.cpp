#include "config.h"

#if USE_PROTOBUF
#    include <Formats/FormatSchemaCache.h>
#    include <Formats/FormatSchemaInfo.h>
#    include <Formats/ProtobufSchemas.h>
#    include <base/scope_guard.h>
#    include <google/protobuf/compiler/importer.h>
#    include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#    include <Common/Exception.h>
#    include <Common/assert_cast.h>
#    include <Common/checkStackSize.h>

#    include <exception>
#    include <limits>
#    include <utility>


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_PROTOBUF_SCHEMA;
}

/// Serves the main schema file from `schema_content` when it is set, and everything else from disk.
class ProtobufSchemas::ImporterWithSourceTree : public google::protobuf::compiler::MultiFileErrorCollector,
                                                public google::protobuf::compiler::SourceTree
{
public:
    ImporterWithSourceTree(
        const String & schema_directory,
        const String & google_protos_path,
        WithEnvelope with_envelope_,
        const String & main_schema_path_,
        std::optional<String> schema_content_)
        : main_schema_path(main_schema_path_), schema_content(std::move(schema_content_)), importer(this, this), with_envelope(with_envelope_)
    {
        if (schema_content && schema_content->size() > static_cast<size_t>(std::numeric_limits<int>::max()))
            throw Exception(ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA, "The schema '{}' is too large", main_schema_path);
        disk_source_tree.MapPath("", schema_directory);
        disk_source_tree.MapPath("", google_protos_path);
    }

    ~ImporterWithSourceTree() override = default;

    /// Compiles the file, throws if it cannot be compiled. Adds every file read from disk to `files_`.
    const google::protobuf::FileDescriptor * importFile(const String & schema_path, FormatSchemaFiles & files_)
    {
        files = &files_;
        SCOPE_EXIT({ files = nullptr; });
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
            if (schema_content && filename == main_schema_path)
                return new google::protobuf::io::ArrayInputStream(schema_content->data(), static_cast<int>(schema_content->size()));

            /// The file is stat'ed before it is read, so that a change after that is seen by the next lookup in the cache.
            String disk_file;
            if (!disk_source_tree.VirtualFileToDiskFile(filename, &disk_file))
                return nullptr;
            if (auto file = FormatSchemaFile::stat(disk_file))
                files->push_back(std::move(*file));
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

    const String main_schema_path;
    const std::optional<String> schema_content;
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
    FormatSchemaFiles * files = nullptr;
};

namespace
{

/// The descriptors of a compiled file are not changed afterwards, so it can be used by several formats at once.
class ParsedProtobufSchema final : public IParsedFormatSchema
{
public:
    std::unique_ptr<ProtobufSchemas::ImporterWithSourceTree> importer;
    const google::protobuf::FileDescriptor * file_descriptor = nullptr;
};

class ProtobufFormatSchemaParser final : public IFormatSchemaParser
{
public:
    ProtobufFormatSchemaParser(ProtobufSchemas::WithEnvelope with_envelope_, const String & google_protos_path_)
        : with_envelope(with_envelope_), google_protos_path(google_protos_path_)
    {
    }

    [[nodiscard]] String getFormatName() const override { return "Protobuf"; }
    [[nodiscard]] bool withEnvelope() const override { return with_envelope == ProtobufSchemas::WithEnvelope::Yes; }

    ParsedFormatSchemaPtr parse(const FormatSchemaInfo & info, FormatSchemaFiles & files) const override
    {
        auto schema = std::make_shared<ParsedProtobufSchema>();
        schema->importer = std::make_unique<ProtobufSchemas::ImporterWithSourceTree>(
            info.schemaDirectory(), google_protos_path, with_envelope, info.schemaPath(), info.schemaContent());
        schema->file_descriptor = schema->importer->importFile(info.schemaPath(), files);
        return schema;
    }

private:
    const ProtobufSchemas::WithEnvelope with_envelope;
    const String & google_protos_path;
};

}

ProtobufSchemas::DescriptorHolder
ProtobufSchemas::getMessageTypeForFormatSchema(const FormatSchemaInfo & info, WithEnvelope with_envelope, const String & google_protos_path)
{
    auto schema = getParsedFormatSchema(info, ProtobufFormatSchemaParser(with_envelope, google_protos_path));
    const auto & parsed = assert_cast<const ParsedProtobufSchema &>(*schema);
    const auto * message_descriptor = parsed.importer->findMessage(parsed.file_descriptor, info.schemaPath(), info.messageName());
    return DescriptorHolder(std::move(schema), message_descriptor);
}

}

#endif
