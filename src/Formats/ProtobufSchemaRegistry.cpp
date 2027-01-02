#include <Formats/ProtobufSchemaRegistry.h>

#if USE_PROTOBUF

#include <Common/Base64.h>
#include <Common/CacheBase.h>
#include <Common/CurrentMetrics.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/HashTable/Hash.h>
#include <Common/RemoteHostFilter.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Formats/SchemaRegistryRequest.h>
#include <IO/HTTPCommon.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/HTTPCredentials.h>
#include <Poco/URI.h>

#include <chrono>
#include <functional>
#include <mutex>
#include <optional>

#include <google/protobuf/any.pb.h>
#include <google/protobuf/api.pb.h>
#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/descriptor_database.h>
#include <google/protobuf/duration.pb.h>
#include <google/protobuf/empty.pb.h>
#include <google/protobuf/field_mask.pb.h>
#include <google/protobuf/source_context.pb.h>
#include <google/protobuf/struct.pb.h>
#include <google/protobuf/timestamp.pb.h>
#include <google/protobuf/type.pb.h>
#include <google/protobuf/wrappers.pb.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_PROTOBUF_SCHEMA;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

namespace
{
constexpr size_t max_schema_bytes = 4 * 1024 * 1024;
constexpr size_t max_files = 128;

/// Publish a per-key lock before doing network I/O so a waiting query can observe its own deadline.
struct RegistryEntry
{
    std::timed_mutex mutex;
    std::optional<ProtobufSchemas::FileDescriptorHolder> schema;
};

/// Registry URLs include the authentication identity. Keep credentials out of the cache keys and diagnostics.
using RegistryCache = CacheBase<UInt128, RegistryEntry, UInt128TrivialHash>;

RegistryCache & registryCache()
{
    static RegistryCache cache("LRU", CurrentMetrics::end(), CurrentMetrics::end(), 64, 0, 0.5);
    return cache;
}

namespace protobuf = google::protobuf;

struct RegistrySchema
{
    /// The pool retains the database for lazy dependency lookups.
    protobuf::SimpleDescriptorDatabase database;
    protobuf::DescriptorPool pool{&database};
};

using SchemaFiles = UnorderedMapWithMemoryTracking<String, protobuf::FileDescriptorProto>;

ProtobufSchemas::FileDescriptorHolder buildSchema(protobuf::FileDescriptorProto root, SchemaFiles files)
{
    /// The registered root has no stable file name. Imported files use their reference names.
    String root_name = "schema.proto";
    while (files.contains(root_name))
        root_name = '_' + root_name;
    root.set_name(root_name);
    files.emplace(root_name, std::move(root));

    auto schema = std::make_shared<RegistrySchema>();
    for (const auto & [name, file] : files)
        if (!schema->database.Add(file))
            throw Exception(ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA, "Duplicate definitions in Protobuf schema registry file '{}'", name);

    /// Confluent producers can omit references to well-known types. Use the copies in libprotobuf.
    const protobuf::FileDescriptor * well_known_types[] = {
        protobuf::Any::descriptor()->file(),
        protobuf::Api::descriptor()->file(),
        protobuf::FileDescriptorProto::descriptor()->file(),
        protobuf::Duration::descriptor()->file(),
        protobuf::Empty::descriptor()->file(),
        protobuf::FieldMask::descriptor()->file(),
        protobuf::SourceContext::descriptor()->file(),
        protobuf::Struct::descriptor()->file(),
        protobuf::Timestamp::descriptor()->file(),
        protobuf::Type::descriptor()->file(),
        protobuf::UInt64Value::descriptor()->file(),
    };
    for (const auto * file : well_known_types)
    {
        const String name(file->name());
        if (files.contains(name))
            continue;
        protobuf::FileDescriptorProto descriptor;
        file->CopyTo(&descriptor);
        if (!schema->database.Add(descriptor))
            throw Exception(ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA, "Duplicate definitions for well-known Protobuf type '{}'", name);
    }

    const auto * descriptor = schema->pool.FindFileByName(root_name);
    if (!descriptor)
        throw Exception(ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA, "Cannot build the Protobuf schema from the registry and its references");
    return {std::move(schema), descriptor};
}

/// Confluent can serialize `map<string, uint32> counts` with a synthetic `countsEntry`.
/// The C++ descriptor pool requires protoc's `CountsEntry`. Rename only the synthetic
/// type and its field reference, keeping the message indexes in their original order.
void normalizeMapEntries(protobuf::DescriptorProto & message, const String & parent)
{
    const String scope = parent + "." + String(message.name());
    UnorderedMapWithMemoryTracking<String, protobuf::DescriptorProto *> entries;
    for (auto & nested : *message.mutable_nested_type())
    {
        if (nested.options().map_entry())
            entries.emplace(nested.name(), &nested);
        else
            normalizeMapEntries(nested, scope);
    }

    if (entries.empty())
        return;

    for (auto & field : *message.mutable_field())
    {
        /// Confluent can leave the type unset for a generated entry and supply just its relative name.
        if (field.label() != protobuf::FieldDescriptorProto::LABEL_REPEATED || !field.has_type_name()
            || (field.has_type() && field.type() != protobuf::FieldDescriptorProto::TYPE_MESSAGE))
            continue;
        const String type_name(field.type_name());
        const auto dot = type_name.find_last_of('.');
        if (dot != String::npos && type_name.substr(0, dot) != scope)
            continue;
        const size_t prefix_size = dot == String::npos ? 0 : dot + 1;
        auto it = entries.find(type_name.substr(prefix_size));
        if (it == entries.end())
            continue;

        String name;
        bool capitalize = true;
        for (char c : field.name())
        {
            if (c == '_')
                capitalize = true;
            else
            {
                name += capitalize ? toUpperASCII(c) : c;
                capitalize = false;
            }
        }
        name += "Entry";
        it->second->set_name(name);
        field.set_type_name(type_name.substr(0, prefix_size) + name);
    }
}

class RegistryClient
{
public:
    RegistryClient(const String & url, const FormatSettings::SchemaRegistryTimeouts & timeouts_)
        : base_uri(url), timeouts(getSchemaRegistryTimeouts(timeouts_))
    {
        if ((base_uri.getScheme() != "http" && base_uri.getScheme() != "https") || base_uri.getHost().empty()
            || !base_uri.getRawQuery().empty() || !base_uri.getFragment().empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected an HTTP(S) URL in `format_protobuf_schema_registry_url`");

        const auto context = Context::getGlobalContextInstance();
        context->getRemoteHostFilter().checkURL(base_uri);
        if (!base_uri.getUserInfo().empty())
        {
            Poco::Net::HTTPCredentials uri_credentials;
            String username;
            String password;
            try
            {
                uri_credentials.fromUserInfo(base_uri.getUserInfo());
                Poco::URI::decode(uri_credentials.getUsername(), username);
                Poco::URI::decode(uri_credentials.getPassword(), password);
            }
            catch (const Poco::Exception &)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid credentials in `format_protobuf_schema_registry_url`");
            }
            credentials.setUsername(username);
            credentials.setPassword(password);
            context->getHTTPHeaderFilter().checkBasicCredentials(credentials);
            base_uri.setUserInfo("");
        }
        base_path = base_uri.getPathAndQuery();
        while (!base_path.empty() && base_path.back() == '/')
            base_path.pop_back();
    }

    void checkTimeLimit() const
    {
        if (check_time_limit)
            check_time_limit();
    }

    [[nodiscard]] ProtobufSchemas::FileDescriptorHolder getSchema(UInt32 id) const
    {
        SchemaFiles files;
        UnorderedMapWithMemoryTracking<String, String> reference_paths;
        DequeWithMemoryTracking<std::pair<String, String>> pending_references;
        size_t remaining_bytes = max_schema_bytes;

        auto add_schema = [&](const String & name, const String & path)
        {
            auto response = fetch(path, remaining_bytes);
            if (response->optValue<String>("schemaType", "AVRO") != "PROTOBUF")
                throw Exception(ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA, "Schema registry returned a schema of a type other than PROTOBUF");

            auto references = response->getArray("references");
            size_t num_references = references ? references->size() : 0;
            for (size_t i = 0; i < num_references; ++i)
            {
                auto reference = references->getObject(static_cast<unsigned>(i));
                if (!reference)
                    throw Exception(ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA, "Invalid Protobuf schema registry reference");

                const auto reference_name = reference->getValue<String>("name");
                const auto subject = reference->getValue<String>("subject");
                const auto version = reference->getValue<Int32>("version");
                if (reference_name.empty() || subject.empty() || version <= 0)
                    throw Exception(ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA, "Invalid Protobuf schema registry reference");

                String encoded_subject;
                Poco::URI::encode(subject, "/?#:;+@&=%", encoded_subject);
                const auto reference_path = fmt::format("/subjects/{}/versions/{}", encoded_subject, version);
                auto [it, inserted] = reference_paths.emplace(reference_name, reference_path);
                if (!inserted && it->second != reference_path)
                    throw Exception(ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA, "Conflicting Protobuf schema registry reference for '{}'", reference_name);
                if (inserted)
                {
                    if (reference_paths.size() >= max_files)
                        throw Exception(ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA, "Too many files in Protobuf schema registry references");
                    pending_references.emplace_back(reference_name, reference_path);
                }
            }

            /// A serialized descriptor preserves map and group declarations without reparsing
            /// the registry's canonical text, which can contain compiler-generated declarations.
            protobuf::FileDescriptorProto descriptor;
            if (!descriptor.ParseFromString(base64Decode(response->getValue<String>("schema"))))
                throw Exception(ErrorCodes::CANNOT_PARSE_PROTOBUF_SCHEMA, "Schema registry did not return a serialized Protobuf file descriptor");
            for (auto & message : *descriptor.mutable_message_type())
                normalizeMapEntries(message, descriptor.package().empty() ? String{} : "." + String(descriptor.package()));
            descriptor.set_name(name);
            return descriptor;
        };

        auto root = add_schema("", fmt::format("/schemas/ids/{}", id));
        while (!pending_references.empty())
        {
            /// Fetching a dependency can append to the queue.
            const auto [name, path] = std::move(pending_references.front());
            pending_references.pop_front();
            files.emplace(name, add_schema(name, path));
        }
        return buildSchema(std::move(root), std::move(files));
    }

private:
    Poco::JSON::Object::Ptr fetch(const String & path, size_t & remaining_bytes) const
    {
        /// Build the request target directly so escaped slashes in a subject stay escaped.
        Poco::Net::HTTPRequest request(
            Poco::Net::HTTPRequest::HTTP_GET, base_path + path + "?format=serialized", Poco::Net::HTTPRequest::HTTP_1_1);
        request.set("Accept", "application/vnd.schemaregistry.v1+json");
        request.setHost(base_uri.getHost(), base_uri.getPort());
        if (!credentials.getUsername().empty())
            credentials.authenticate(request);

        checkTimeLimit();
        auto session = makeHTTPSession(HTTPConnectionGroupType::HTTP, base_uri, timeouts);
        sendHTTPRequest(*session, request)->finalize();
        Poco::Net::HTTPResponse response;
        auto body = receiveHTTPResponse(*session, response);
        body->setBeforeReadCallback(check_time_limit);
        /// Registry errors can reflect authentication headers or arbitrarily large response bodies.
        if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
            throw Exception(
                ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
                "Protobuf schema registry returned HTTP status {}",
                static_cast<int>(response.getStatus()));

        LimitReadBuffer limited_body(
            *body,
            {.read_no_more = remaining_bytes, .expect_eof = true, .excetion_hint = "Protobuf schema registry response"});
        String json;
        readStringUntilEOF(json, limited_body);
        checkTimeLimit();
        remaining_bytes -= json.size();
        Poco::JSON::Parser parser;
        return parser.parse(json).extract<Poco::JSON::Object::Ptr>();
    }

    Poco::URI base_uri;
    const ConnectionTimeouts timeouts;
    const std::function<void()> check_time_limit = makeSchemaRegistryTimeLimitCheck();
    String base_path;
    Poco::Net::HTTPBasicCredentials credentials;
};
}

ProtobufSchemas::FileDescriptorHolder getProtobufSchemaFromRegistry(
    const String & registry_url, UInt32 id, const FormatSettings::SchemaRegistryTimeouts & timeouts)
{
    /// Apply the host and credential checks even when the descriptor is already cached.
    RegistryClient client(registry_url, timeouts);
    SipHash hash;
    hash.update(registry_url.size());
    hash.update(registry_url);
    hash.update(id);
    auto entry = registryCache().getOrSet(hash.get128(), [] { return std::make_shared<RegistryEntry>(); }).first;
    std::unique_lock lock(entry->mutex, std::defer_lock);
    while (!lock.try_lock_for(std::chrono::milliseconds(100)))
        client.checkTimeLimit();
    client.checkTimeLimit();
    if (!entry->schema)
        entry->schema = client.getSchema(id);
    return *entry->schema;
}

void clearProtobufSchemaRegistryCache()
{
    registryCache().clear();
}

}

#endif
