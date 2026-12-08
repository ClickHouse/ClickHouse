#include <base/pathToString.h>
#include <atomic>
#include <filesystem>
#include <mutex>
#include <Formats/FormatSchemaInfo.h>

#include <fcntl.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <Disks/IO/WriteBufferFromTemporaryFile.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/QueryFlags.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ParserSelectQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <boost/algorithm/hex.hpp>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/ThreadStatus.h>
#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/filesystemHelpers.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
namespace DB
{
namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int FILE_DOESNT_EXIST;
}

namespace FailPoints
{
    extern const char format_schema_cache_pause_before_publish[];
    extern const char format_schema_cache_pause_after_lookup[];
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

    std::optional<String> tryReadSchemaFile(const fs::path & file_path)
    {
        try
        {
            ReadBufferFromFile in(pathToGenericString(file_path));
            String content;
            readStringUntilEOF(content, in);
            return content;
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::FILE_DOESNT_EXIST)
                return std::nullopt;
            throw;
        }
    }

    /// Bumped by every clear of the cache files; a publish whose lookup started under an older value is dropped.
    std::mutex cache_publish_mutex;
    std::atomic<UInt64> cache_generation = 0;
}

void FormatSchemaInfo::invalidatePendingCachePublishes()
{
    std::lock_guard lock(cache_publish_mutex);
    ++cache_generation;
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
    const UInt64 generation = cache_generation.load();
    String default_file_extension = getFormatSchemaDefaultFileExtension(format);
    auto file_name = generateSchemaFileName(content, default_file_extension);
    auto cached_file_path = pathFromString(CACHE_DIR_NAME) / pathFromString(file_name);
    auto file_path = pathFromString(format_schema_path) / cached_file_path;
    if (fs::exists(file_path))
    {
        LOG_DEBUG(log, "Cached file exists '{}', skip storing schema file", file_path.string());
    }
    else
    {
        storeSchemaOnDisk(/*file_path=*/file_path, /*content=*/content, /*cache_generation=*/generation);
    }
    schema_content = content;
    FailPointInjection::pauseFailPoint(FailPoints::format_schema_cache_pause_after_lookup);
    processCachedSchemaFile(file_name, is_server, format_schema_path);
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
            "engine consumers, and when INSERT data is parsed on the client side. A `Kafka` table can name "
            "the user for its consumer with `DEFINER = ... SQL SECURITY DEFINER`");

    String default_file_extension = getFormatSchemaDefaultFileExtension(format);
    /// The query is access-checked only when it is actually executed, so an entry cached for one user
    /// must not be served to another one.
    auto file_name = generateSchemaFileName(format_schema, default_file_extension, toString(*user_id));
    auto cached_file_path = pathFromString(CACHE_DIR_NAME) / pathFromString(file_name);
    auto file_path = pathFromString(format_schema_path) / cached_file_path;
    const UInt64 generation = cache_generation.load();
    schema_content = tryReadSchemaFile(file_path);
    if (schema_content)
    {
        LOG_DEBUG(log, "Cached file exists '{}' for query '{}', skip querying schema", file_path.string(), format_schema);
    }
    else
    {
        schema_content = querySchema(format_schema, query_context);
        storeSchemaOnDisk(/*file_path=*/file_path, /*content=*/*schema_content, /*cache_generation=*/generation);
    }
    FailPointInjection::pauseFailPoint(FailPoints::format_schema_cache_pause_after_lookup);
    processCachedSchemaFile(file_name, is_server, format_schema_path);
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

void FormatSchemaInfo::storeSchemaOnDisk(const fs::path & file_path, const String & content, UInt64 generation)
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
    temp_path += "." + getRandomASCIIString(8) + CACHE_STAGING_FILE_EXTENSION;

    try
    {
        WriteBufferFromFile out(pathToGenericString(temp_path), content.size(), O_WRONLY | O_CREAT | O_EXCL);
        writeString(content, out);
        out.next();
        out.sync();
        out.close();

        FailPointInjection::pauseFailPoint(FailPoints::format_schema_cache_pause_before_publish);

        std::lock_guard lock(cache_publish_mutex);
        if (cache_generation.load() != generation)
        {
            /// The cache was cleared after the lookup, so this content may be older than what a new lookup gets.
            LOG_DEBUG(log, "Format schema cache was cleared while storing {}, not publishing it", file_path.string());
            fs::remove(temp_path);
            return;
        }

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

void FormatSchemaInfo::processCachedSchemaFile(const String & file_name, bool is_server, const String & format_schema_path)
{
    /// `file_name` is generated and has no directory part, so only the cache directory is checked to stay inside
    /// `format_schema_path`: resolving the file itself fails if a concurrent clear deletes it.
    processSchemaFile(pathFromString(CACHE_DIR_NAME) / "", /*default_file_extension=*/"", is_server, format_schema_path);
    schema_path += file_name;
}

String FormatSchemaInfo::generateSchemaFileName(const String & hashing_content, const String & file_extention, const String & key_salt)
{
    const String salted_content = key_salt + hashing_content;
#if USE_SSL
    String content_hash_hex;
    auto hash = encodeSHA256(salted_content);
    content_hash_hex.resize(hash.size() * 2);
    boost::algorithm::hex(hash.begin(), hash.end(), content_hash_hex.data());
#else
    String content_hash_hex = getHexUIntLowercase(sipHash64(salted_content));
#endif

    static constexpr size_t CONTENT_SAMPLE_MAX_LEN = 32;
    size_t content_sample_len = std::min(CONTENT_SAMPLE_MAX_LEN, hashing_content.size());

    String content_sample;
    content_sample.resize(content_sample_len * 2);
    boost::algorithm::hex(hashing_content.begin(), hashing_content.begin() + content_sample_len, content_sample.data());

    if (file_extention.empty())
        return fmt::format("{}-{}", content_sample, content_hash_hex);
    else
        return fmt::format("{}-{}.{}", content_sample, content_hash_hex, file_extention);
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
    if (!settings.schema.output_format_schema.empty())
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

    WriteBufferFromFile buf(pathToGenericString(path));
    SchemaGenerator::writeSchema(buf, "Message", header.getNamesAndTypesList(), with_envelope);
    buf.finalize();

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
