#include "config.h"

#include <base/pathToString.h>
#include <base/scope_guard.h>
#include <base/sort.h>
#include <filesystem>
#include <functional>
#include <Formats/FormatSchemaInfo.h>
#include <Formats/CapnProtoSchema.h>
#include <Formats/ProtobufSchemas.h>

#include <fcntl.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <Disks/IO/WriteBufferFromTemporaryFile.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/QueryFlags.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ParserSelectQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Common/Hex.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/createHardLink.h>
#include <Common/filesystemHelpers.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <mutex>

namespace DB
{
namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_LINK;
    extern const int FILE_ALREADY_EXISTS;
}


namespace
{
    String getFormatSchemaDefaultFileExtension(const String & format)
    {
        if (format == "Protobuf")
            return "proto";
        if (format == "CapnProto")
            return "capnp";
        return "";
    }

    bool isTemporarySchemaFile(const fs::path & path)
    {
        return path.extension() == ".tmp";
    }

    /// The CapnProto generator starts every schema with a random file ID line, which does not take part in the encoding.
    bool isSameGeneratedSchema(const fs::path & path, const String & schema, bool skip_file_id_line)
    {
        if (!fs::is_regular_file(path) || fs::file_size(path) != schema.size())
            return false;

        String existing;
        ReadBufferFromFile in(pathToGenericString(path));
        readStringUntilEOF(existing, in);

        if (!skip_file_id_line)
            return existing == schema;

        size_t first_line_end = schema.find('\n');
        return first_line_end != String::npos && existing.starts_with("@0x") && existing.find('\n') == first_line_end
            && std::string_view(existing).substr(first_line_end) == std::string_view(schema).substr(first_line_end);
    }

    /// Returns false if the file exists and holds another schema.
    /// `check` receives the temporary file with the schema before it is published under `path`, so a schema
    /// that `check` refuses does not leave a file which blocks the name for the next queries.
    bool storeGeneratedSchemaWithoutReplacing(
        const fs::path & path, const String & schema, bool skip_file_id_line, const std::function<void(const fs::path &)> & check)
    {
        if (fs::exists(path))
            return isSameGeneratedSchema(path, schema, skip_file_id_line);

        auto temp_path = path.parent_path() / (getRandomASCIIString(16) + ".tmp");
        SCOPE_EXIT({
            std::error_code ec;
            fs::remove(temp_path, ec);
        });

        {
            WriteBufferFromFile out(pathToGenericString(temp_path), schema.size(), O_WRONLY | O_CREAT | O_EXCL);
            writeString(schema, out);
            out.next();
            out.sync();
            out.close();
        }

        check(temp_path);

        try
        {
            createHardLink(pathToGenericString(temp_path), pathToGenericString(path));
            return true;
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::CANNOT_LINK || !fs::exists(path))
                throw;
        }
        return isSameGeneratedSchema(path, schema, skip_file_id_line);
    }

    /// The files of the schema cache directories. Every distinct schema given in `format_schema` with
    /// `format_schema_source` = 'string' or 'query' is stored in its own file, so the number of files is
    /// bounded: the least recently used files are deleted when there are more than `max_entries` of them.
    class CachedSchemaFiles
    {
    public:
        static CachedSchemaFiles & instance()
        {
            static CachedSchemaFiles files;
            return files;
        }

        void setMaxEntries(size_t max_entries_)
        {
            std::lock_guard lock(mutex);
            max_entries = max_entries_;
            evictIfNeeded();
        }

        /// Marks the file as the most recently used one, and deletes the least recently used files beyond the limit.
        /// Has to be called before the file is stored or read: a file is deleted only after `max_entries` other
        /// files were used after it.
        void use(const fs::path & file_path)
        {
            std::lock_guard lock(mutex);

            /// The files left by a previous run of the server count as well, the oldest first.
            auto directory = pathToGenericString(file_path.parent_path());
            if (!loaded_directories.contains(directory))
            {
                loadDirectory(directory);
                loaded_directories.insert(directory);
            }

            auto path = pathToGenericString(file_path);
            if (auto it = positions.find(path); it != positions.end())
            {
                lru.splice(lru.begin(), lru, it->second);
                return;
            }

            lru.push_front(path);
            try
            {
                positions.emplace(path, lru.begin());
            }
            catch (...)
            {
                lru.pop_front();
                throw;
            }
            evictIfNeeded();
        }

        /// Deletes all files of the cache directory, returns their number.
        size_t clear(const fs::path & directory)
        {
            std::lock_guard lock(mutex);
            lru.clear();
            positions.clear();

            size_t count = 0;
            if (fs::exists(directory))
            {
                for (const auto & entry : fs::directory_iterator(directory))
                {
                    if (entry.is_regular_file())
                    {
                        fs::remove(entry.path());
                        ++count;
                    }
                }
            }
            return count;
        }

    private:
        void loadDirectory(const String & directory)
        {
            if (!fs::exists(pathFromString(directory)))
                return;

            VectorWithMemoryTracking<std::pair<fs::file_time_type, String>> files;
            for (const auto & entry : fs::directory_iterator(pathFromString(directory)))
            {
                if (entry.is_regular_file() && !isTemporarySchemaFile(entry.path()))
                    files.emplace_back(entry.last_write_time(), pathToGenericString(entry.path()));
            }
            ::sort(files.begin(), files.end());

            for (auto & [_, path] : files)
            {
                lru.push_front(path);
                try
                {
                    positions.emplace(std::move(path), lru.begin());
                }
                catch (...)
                {
                    lru.pop_front();
                    throw;
                }
            }
            evictIfNeeded();
        }

        void evictIfNeeded()
        {
            /// The file is deleted under the lock, so that it cannot be stored again by a query that has just used it.
            while (max_entries && lru.size() > max_entries)
            {
                const auto & path = lru.back();
                fs::remove(pathFromString(path));
                positions.erase(path);
                lru.pop_back();
            }
        }

        /// Paths from the most to the least recently used.
        ListWithMemoryTracking<String> lru;
        UnorderedMapWithMemoryTracking<String, ListWithMemoryTracking<String>::iterator> positions;
        UnorderedSetWithMemoryTracking<String> loaded_directories;
        size_t max_entries = FormatSchemaInfo::DEFAULT_CACHE_MAX_ENTRIES;
        std::mutex mutex;
    };
}


void FormatSchemaInfo::setCacheMaxEntries(size_t max_entries)
{
    CachedSchemaFiles::instance().setMaxEntries(max_entries);
#if USE_PROTOBUF
    ProtobufSchemas::instance().setMaxEntries(max_entries);
#endif
}

size_t FormatSchemaInfo::clearCachedFiles(const String & format_schema_path)
{
    return CachedSchemaFiles::instance().clear(pathFromString(format_schema_path) / CACHE_DIR_NAME);
}


FormatSchemaInfo::FormatSchemaInfo(
    const String & format_schema_source,
    const String & format_schema,
    const String & format_schema_message_name,
    const String & format,
    bool require_message,
    bool is_server,
    const String & format_schema_path,
    bool generated_,
    ContextPtr definer_context_)
    : message_name(format_schema_message_name)
    , generated(generated_)
    , log(getLogger("FormatSchemaInfo"))
{
    if (format_schema_source.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The format_schema_source setting should be set");

    if (format_schema.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The format {} requires a schema. The corresponding setting should be set", format);

    if (!require_message && !message_name.empty())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "format_schema_message_name is specified {} when not required", message_name);
    }

    /// Not cached in a static variable: it would keep the path of the first call for the lifetime of the process,
    /// while `format_schema_path` is an argument and can differ between calls (e.g. between contexts).
    auto default_schema_directory = [&format_schema_path]()
    {
        return pathToGenericString(fs::canonical(pathFromString(format_schema_path)) / "");
    };

    if (format_schema_source == FormatSettings::FORMAT_SCHEMA_SOURCE_FILE)
    {
        handleSchemaFile(format_schema, format, require_message, is_server, default_schema_directory());
        return;
    }

    if (format_schema_source == FormatSettings::FORMAT_SCHEMA_SOURCE_STRING)
    {
        handleSchemaContent(format_schema, format, is_server, default_schema_directory());
        return;
    }

    if (format_schema_source == FormatSettings::FORMAT_SCHEMA_SOURCE_QUERY)
    {
        handleSchemaSourceQuery(format_schema, format, is_server, default_schema_directory(), definer_context_);
        return;
    }

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Invalid format_schema_source setting. Possible value: '{}', '{}', '{}', actual '{}'",
        FormatSettings::FORMAT_SCHEMA_SOURCE_FILE,
        FormatSettings::FORMAT_SCHEMA_SOURCE_STRING,
        FormatSettings::FORMAT_SCHEMA_SOURCE_QUERY,
        format_schema_source);
}

FormatSchemaInfo::FormatSchemaInfo(const FormatSettings & settings, const String & format, bool require_message)
    : FormatSchemaInfo(
          settings.schema.format_schema_source,
          settings.schema.format_schema,
          settings.schema.format_schema_message_name,
          format,
          require_message,
          settings.schema.is_server,
          settings.schema.format_schema_path,
          /*generated_=*/false,
          settings.schema.definer_context)
{
}

void FormatSchemaInfo::handleSchemaFile(
    const String & format_schema, const String & format, bool require_message, bool is_server, const String & format_schema_path)
{
    String default_file_extension = getFormatSchemaDefaultFileExtension(format);

    fs::path path;
    verifySchemaFileName(format_schema, require_message, path);
    processSchemaFile(path, default_file_extension, is_server, format_schema_path);
}

void FormatSchemaInfo::verifySchemaFileName(const String & format_schema, bool require_message, fs::path & path)
{
    size_t message_separator_search_from = 0;
#if defined(OS_WINDOWS)
    /// The colon of a drive designator (`C:/schemas/row.tpl`) belongs to the file name, it does not
    /// separate a message name.
    if (format_schema.size() >= 3 && isAlphaASCII(format_schema[0]) && format_schema[1] == ':'
        && (format_schema[2] == '/' || format_schema[2] == '\\'))
        message_separator_search_from = 2;
#endif
    size_t colon_pos = format_schema.find(':', message_separator_search_from);
    String format_schema_file_name;
    String format_schema_message_name;
    if (colon_pos != String::npos)
    {
        if (!message_name.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Require message is already defined in `format_schema_message_name` and should not be defined in 'format_schema'");

        format_schema_file_name = format_schema.substr(0, colon_pos);
        format_schema_message_name = format_schema.substr(colon_pos + 1);
    }
    else
    {
        format_schema_file_name = format_schema;
    }

    if (require_message)
    {
        if (message_name.empty() && format_schema_message_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected 'format_schema_message_name' setting");

        if (message_name.empty())
            message_name = format_schema_message_name;

        path = pathFromString(format_schema_file_name);
        String filename = pathToGenericString(path.has_filename() ? path.filename() : path.parent_path().filename());
        if (filename.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid file name in 'format_schema' setting");
    }
    else
    {
        path = pathFromString(format_schema_file_name);
        if (!path.has_filename())
            path = path.parent_path() / "";
    }
}

void FormatSchemaInfo::handleSchemaContent(const String & content, const String & format, bool is_server, const String & format_schema_path)
{
    String default_file_extension = getFormatSchemaDefaultFileExtension(format);
    auto file_name = generateSchemaFileName(content, default_file_extension);
    auto cached_file_path = pathFromString(CACHE_DIR_NAME) / pathFromString(file_name);
    auto file_path = pathFromString(format_schema_path) / cached_file_path;
    CachedSchemaFiles::instance().use(file_path);
    if (fs::exists(file_path))
    {
        LOG_DEBUG(log, "Cached file exists '{}', skip storing schema file", file_path.string());
    }
    else
    {
        storeSchemaOnDisk(/*file_path=*/file_path, /*content=*/content);
    }
    processSchemaFile(cached_file_path, default_file_extension, is_server, format_schema_path);
}

void FormatSchemaInfo::handleSchemaSourceQuery(
    const String & format_schema,
    const String & format,
    bool is_server,
    const String & format_schema_path,
    const ContextPtr & definer_context)
{
    ContextPtr query_context = CurrentThread::get().tryGetQueryContext();
    auto user_id = query_context ? query_context->getUserID() : std::nullopt;

    /// A user running the query always runs the schema query as itself, never as a definer.
    if (!user_id && definer_context)
    {
        query_context = definer_context;
        user_id = definer_context->getUserID();
    }

    /// The query comes from the user-controlled `format_schema` setting, and a context without a user
    /// has full access, so an unattributed execution would run an arbitrary SELECT with all privileges.
    /// The check is on the user, not on the presence of a query context: streaming engines do build a
    /// query context of their own, just without a user.
    if (!user_id)
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "The schema query of format_schema_source='query' can only be executed on behalf of a user, "
            "and the current context has none. This is the case in background tasks, such as streaming "
            "engine consumers, and when INSERT data is parsed on the client side. A table of a streaming engine, "
            "such as `Kafka` or `S3Queue`, can name the user for its consumer with `DEFINER = ... SQL SECURITY DEFINER`");

    String default_file_extension = getFormatSchemaDefaultFileExtension(format);
    /// The query is access-checked only when it is actually executed, so an entry cached for one user
    /// must not be served to another one.
    auto file_name = generateSchemaFileName(format_schema, default_file_extension, toString(*user_id));
    auto cached_file_path = pathFromString(CACHE_DIR_NAME) / pathFromString(file_name);
    auto file_path = pathFromString(format_schema_path) / cached_file_path;
    CachedSchemaFiles::instance().use(file_path);
    if (fs::exists(file_path))
    {
        LOG_DEBUG(log, "Cached file exists '{}' for query '{}', skip querying schema", file_path.string(), format_schema);
    }
    else
    {
        auto content = querySchema(format_schema, query_context);
        storeSchemaOnDisk(/*file_path=*/file_path, /*content=*/content);
    }
    processSchemaFile(cached_file_path, default_file_extension, is_server, format_schema_path);
}

String FormatSchemaInfo::querySchema(const String & query, const ContextPtr & current_query_context)
{
    ParserSelectQuery parser;
    ASTPtr select_ast = parseQuery(parser, query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    auto query_context = Context::createCopy(current_query_context);
    InterpreterSelectQueryAnalyzer interpreter(select_ast, query_context, SelectQueryOptions().setInternal());
    BlockIO io = interpreter.execute();

    PullingPipelineExecutor executor(io.pipeline);

    Block block;
    std::optional<String> result;
    while (executor.pull(block))
    {
        if (result.has_value())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected the schema query result to have one row");
        if (block.columns() != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected the schema query result to have one column");

        auto & column = block.getByPosition(0).column;
        if (column->size() != 1)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Expected the schema query result to have one row, got {}",
                column->size());

        if (const auto * col_str = typeid_cast<const ColumnString *>(column.get()))
        {
            result = col_str->getDataAt(0);
            continue;
        }

        if (const auto * col_const = typeid_cast<const ColumnConst *>(column.get()))
        {
            if (const auto * col_str_const = typeid_cast<const ColumnString *>(col_const->getDataColumnPtr().get()))
            {
                result = col_str_const->getDataAt(0);
                continue;
            }
        }

        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected the schema query result to have one String column");
    }
    if (!result.has_value())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Schema query result is empty");

    return *result;
}

void FormatSchemaInfo::storeSchemaOnDisk(const fs::path & file_path, const String & content)
{
    if (!file_path.has_filename() || file_path.filename().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid file path {}", file_path.string());

    if (fs::exists(file_path))
    {
        LOG_DEBUG(log, "Cache file {} existed, skip storing", file_path.string());
        return;
    }

    LOG_INFO(log, "Storing schema to {}", file_path.string());
    auto dir_path = file_path.parent_path();
    if (!fs::exists(dir_path))
    {
        fs::create_directory(dir_path);
    }

    /// The final file name is a hash of the schema source, so every writer of one schema targets
    /// the same path; a shared temporary name would let them overwrite and delete each other's files.
    auto temp_path = file_path;
    temp_path += "." + getRandomASCIIString(8) + ".tmp";

    try
    {
        WriteBufferFromFile out(pathToGenericString(temp_path), content.size(), O_WRONLY | O_CREAT | O_EXCL);
        writeString(content, out);
        out.next();
        out.sync();
        out.close();

        /// `rename` replaces the target atomically, so a concurrent writer of the same schema cannot make it fail.
        fs::rename(temp_path, file_path);
    }
    catch (...)
    {
        fs::remove(temp_path);
        tryLogCurrentException("FormatSchemaInfo", "Unable to store schema file " + file_path.string() + " on disk");
        if (!fs::exists(file_path))
            throw;
    }
}

void FormatSchemaInfo::processSchemaFile(
    fs::path path, const String & default_file_extension, bool is_server, const String & format_schema_path)
{
    if (!path.has_extension() && !default_file_extension.empty())
    {
        path = path.parent_path() / path.stem();
        path += '.';
        path += default_file_extension;
    }

    auto default_schema_directory_path = pathFromString(format_schema_path);
    if (path.is_absolute())
    {
        if (is_server)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Absolute path in the 'format_schema' setting is prohibited: {}", path.string());
        schema_path = pathToGenericString(path.filename());
        schema_directory = pathToGenericString(path.parent_path() / "");
    }
    else if (
        path.has_parent_path()
        && !pathStartsWith(default_schema_directory_path / path, default_schema_directory_path))
    {
        if (is_server)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Path in the 'format_schema' setting shouldn't go outside the 'format_schema_path' directory: {} ({} not in {})",
                format_schema_path,
                path.string(),
                format_schema_path);
        path = default_schema_directory_path / path;
        schema_path = pathToGenericString(path.filename());
        schema_directory = pathToGenericString(path.parent_path() / "");
    }
    else
    {
        schema_path = pathToGenericString(path);
        schema_directory = format_schema_path;
    }
}

String FormatSchemaInfo::generateSchemaFileName(const String & hashing_content, const String & file_extention, const String & key_salt)
{
    const String salted_content = key_salt + hashing_content;
#if USE_SSL
    String content_hash_hex;
    auto hash = encodeSHA256(salted_content);
    content_hash_hex.resize(hash.size() * 2);
    hexString<false>(reinterpret_cast<UInt8 *>(content_hash_hex.data()), hash.data(), hash.size());
#else
    String content_hash_hex = getHexUIntLowercase(sipHash64(salted_content));
#endif

    static constexpr size_t CONTENT_SAMPLE_MAX_LEN = 32;
    size_t content_sample_len = std::min(CONTENT_SAMPLE_MAX_LEN, hashing_content.size());

    String content_sample;
    content_sample.resize(content_sample_len * 2);
    hexString<false>(reinterpret_cast<UInt8 *>(content_sample.data()), hashing_content.data(), content_sample_len);

    if (file_extention.empty())
        return fmt::format("{}-{}", content_sample, content_hash_hex);
    else
        return fmt::format("{}-{}.{}", content_sample, content_hash_hex, file_extention);
}

namespace
{
    /// Compiles a generated schema the same way as the format will, to refuse it before it is published.
    template <typename SchemaGenerator>
    void checkGeneratedSchema(const FormatSchemaInfo & info, const FormatSettings & settings, bool with_envelope);

    template <>
    void checkGeneratedSchema<StructureToCapnProtoSchema>(const FormatSchemaInfo & info, const FormatSettings &, bool)
    {
        CapnProtoSchemaParser parser;
        parser.getMessageSchema(info);
    }

    template <>
    void checkGeneratedSchema<StructureToProtobufSchema>(
        [[maybe_unused]] const FormatSchemaInfo & info, [[maybe_unused]] const FormatSettings & settings, [[maybe_unused]] bool with_envelope)
    {
#if USE_PROTOBUF
        ProtobufSchemas::instance().getMessageTypeForFormatSchema(
            info, with_envelope ? ProtobufSchemas::WithEnvelope::Yes : ProtobufSchemas::WithEnvelope::No, settings.protobuf.google_protos_path);
#endif
    }
}

template <typename SchemaGenerator>
MaybeAutogeneratedFormatSchemaInfo<SchemaGenerator>::MaybeAutogeneratedFormatSchemaInfo(
    const FormatSettings & settings, const String & format, const Block & header, bool use_autogenerated_schema, bool with_envelope)
{
    if (!use_autogenerated_schema || !settings.schema.format_schema.empty())
    {
        schema_info = std::make_unique<FormatSchemaInfo>(settings, format, true);
        return;
    }

    String schema_path;
    auto default_schema_directory_path = fs::canonical(pathFromString(settings.schema.format_schema_path)) / "";
    fs::path path;
    /// A query that fails creates its output format with an empty header to write the exception. Its empty schema
    /// is of no use, and on the server it would take the name in `format_schema_path` for the next queries.
    bool write_to_output_format_schema
        = !settings.schema.output_format_schema.empty() && !(settings.schema.is_server && header.columns() == 0);
    if (write_to_output_format_schema)
    {
        schema_path = settings.schema.output_format_schema;
        path = pathFromString(schema_path);
        if (path.is_absolute())
        {
            if (settings.schema.is_server)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Absolute path in the 'output_format_schema' setting is prohibited: {}", path.string());
        }
        else if (path.has_parent_path() && !pathStartsWith(default_schema_directory_path / path, default_schema_directory_path))
        {
            if (settings.schema.is_server)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Path in the 'format_schema' setting shouldn't go outside the 'format_schema_path' directory: {} ({} not in {})",
                    default_schema_directory_path.string(),
                    path.string(),
                    default_schema_directory_path.string());
            path = default_schema_directory_path / path;
        }
        else
        {
            path = default_schema_directory_path / path;
        }

        if (settings.schema.is_server)
        {
            auto relative_path = fs::relative(path, default_schema_directory_path);
            if (!relative_path.empty()
                && equalsCaseInsensitive(pathToGenericString(*relative_path.begin()), FormatSchemaInfo::CACHE_DIR_NAME))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The 'output_format_schema' setting cannot name a file in the '{}' directory of 'format_schema_path': {}",
                    FormatSchemaInfo::CACHE_DIR_NAME,
                    schema_path);
        }
    }
    else
    {
        if (settings.schema.is_server)
        {
            tmp_file_path = Poco::TemporaryFile::tempName(pathToGenericString(default_schema_directory_path)) + '.' + getFormatSchemaDefaultFileExtension(format);
            schema_path = pathToGenericString(pathFromString(tmp_file_path).filename());
        }
        else
        {
            tmp_file_path = Poco::TemporaryFile::tempName() + '.' + getFormatSchemaDefaultFileExtension(format);
            schema_path = tmp_file_path;
        }

        path = pathFromString(tmp_file_path);
    }

    WriteBufferFromOwnString schema_buf;
    SchemaGenerator::writeSchema(schema_buf, "Message", header.getNamesAndTypesList(), with_envelope);
    const String & schema = schema_buf.str();

    /// On the server the file is shared with the queries of other users, which read it through `format_schema`.
    if (settings.schema.is_server && write_to_output_format_schema)
    {
        auto check = [&](const fs::path & temp_path)
        {
            FormatSchemaInfo temp_info(
                /*format_schema_source=*/FormatSettings::FORMAT_SCHEMA_SOURCE_FILE,
                /*format_schema=*/pathToGenericString(temp_path.lexically_relative(default_schema_directory_path)),
                /*format_schema_message_name=*/"Message",
                /*format=*/format,
                /*require_message=*/true,
                /*is_server*/ true,
                /*format_schema_path=*/settings.schema.format_schema_path,
                /*generated*/ true);
            try
            {
                checkGeneratedSchema<SchemaGenerator>(temp_info, settings, with_envelope);
            }
            catch (Exception & e)
            {
                e.addMessage("while checking the schema generated for '{}'", schema_path);
                throw;
            }
        };

        if (!storeGeneratedSchemaWithoutReplacing(path, schema, /*skip_file_id_line=*/format == "CapnProto", check))
            throw Exception(
                ErrorCodes::FILE_ALREADY_EXISTS,
                "The file '{}' in 'format_schema_path' already exists and holds a different schema. "
                "The 'output_format_schema' setting does not replace an existing file on the server, choose another name",
                schema_path);
    }
    else
    {
        WriteBufferFromFile buf(pathToGenericString(path));
        writeString(schema, buf);
        buf.finalize();
    }

    schema_info = std::make_unique<FormatSchemaInfo>(
        /*format_schema_source=*/FormatSettings::FORMAT_SCHEMA_SOURCE_FILE,
        /*format_schema=*/schema_path,
        /*format_schema_message_name=*/"Message",
        /*format=*/format,
        /*require_message=*/true,
        /*is_server*/ settings.schema.is_server,
        /*format_schema_path=*/settings.schema.format_schema_path,
        /*generated*/ true);
}

template <typename SchemaGenerator>
MaybeAutogeneratedFormatSchemaInfo<SchemaGenerator>::~MaybeAutogeneratedFormatSchemaInfo()
{
    if (!tmp_file_path.empty())
    {
        try
        {
            fs::remove(tmp_file_path);
        }
        catch (...)
        {
            tryLogCurrentException("MaybeAutogeneratedFormatSchemaInfo", "Cannot delete temporary schema file");
        }
    }
}

template class MaybeAutogeneratedFormatSchemaInfo<StructureToCapnProtoSchema>;
template class MaybeAutogeneratedFormatSchemaInfo<StructureToProtobufSchema>;

}
