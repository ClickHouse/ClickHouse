#include "config.h"

#include <base/pathToString.h>
#include <filesystem>
#include <Formats/FormatSchemaInfo.h>
#include <Formats/ProtobufSchemas.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <Disks/IO/WriteBufferFromTemporaryFile.h>
#include <Formats/FormatSchemaCache.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/QueryFlags.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ParserSelectQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/ThreadStatus.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/filesystemHelpers.h>
namespace DB
{
namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
}

namespace FailPoints
{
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
}


void FormatSchemaInfo::setCacheMaxEntries([[maybe_unused]] size_t max_entries)
{
#if USE_PROTOBUF
    ProtobufSchemas::instance().setMaxEntries(max_entries);
#endif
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
        handleSchemaContent(format_schema, format, default_schema_directory());
        return;
    }

    if (format_schema_source == FormatSettings::FORMAT_SCHEMA_SOURCE_QUERY)
    {
        handleSchemaSourceQuery(format_schema, format, default_schema_directory(), definer_context_);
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

void FormatSchemaInfo::handleSchemaContent(String content, const String & format, const String & format_schema_path)
{
    /// The file is read from memory, never from disk. It is in the cache directory, so that relative CapnProto imports
    /// resolve from there, and it is named by the content, which keys the Protobuf importer cache.
    schema_path = pathToGenericString(
        pathFromString(FormatSchemaCache::DIRECTORY_NAME)
        / FormatSchemaCache::getFileName(content, getFormatSchemaDefaultFileExtension(format)));
    schema_directory = format_schema_path;
    schema_content = std::move(content);
}

void FormatSchemaInfo::handleSchemaSourceQuery(
    const String & format_schema,
    const String & format,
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

    auto content = query_context->getFormatSchemaCache()->getOrSet(
        format_schema, *user_id, [&] { return querySchema(format_schema, query_context); });
    FailPointInjection::pauseFailPoint(FailPoints::format_schema_cache_pause_after_lookup);
    handleSchemaContent(std::move(content), format, format_schema_path);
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
