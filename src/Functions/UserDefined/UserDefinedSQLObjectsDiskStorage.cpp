#include <base/pathToString.h>
#include <Functions/UserDefined/UserDefinedSQLObjectsDiskStorage.h>

#include <Functions/UserDefined/UserDefinedSQLObjectType.h>
#include <Functions/UserDefined/UserDefinedSQLObjectsStorageBase.h>

#include <Common/StringUtils.h>
#include <Common/atomicRename.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>

#include <Core/Settings.h>

#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>

#include <Interpreters/Context.h>

#include <Parsers/IAST.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ParserCreateFunctionQuery.h>
#include <Parsers/ParserCreateTypeQuery.h>

#include <Poco/DirectoryIterator.h>

#include <filesystem>

namespace fs = std::filesystem;


namespace DB
{
namespace Setting
{
    extern const SettingsBool fsync_metadata;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
}

namespace ErrorCodes
{
    extern const int DIRECTORY_DOESNT_EXIST;
}


namespace
{
    /// Converts a path to an absolute path and append it with a separator.
    String makeDirectoryPathCanonical(const String & directory_path)
    {
        auto canonical_directory_path = std::filesystem::weakly_canonical(pathFromString(directory_path));
        if (canonical_directory_path.has_filename())
            canonical_directory_path += std::filesystem::path::preferred_separator;
        return pathToGenericString(canonical_directory_path);
    }

    /// Objects of all kinds share one directory and are told apart by the file name prefix.
    std::string_view getFilePrefix(UserDefinedSQLObjectType object_type)
    {
        switch (object_type)
        {
            case UserDefinedSQLObjectType::Function:
                return "function_";
            case UserDefinedSQLObjectType::Type:
                return "type_";
        }
    }

    constexpr std::string_view sql_extension = ".sql";
}

UserDefinedSQLObjectsDiskStorage::UserDefinedSQLObjectsDiskStorage(const ContextPtr & global_context_, UserDefinedSQLObjectType object_type_, const String & dir_path_)
    : UserDefinedSQLObjectsStorageBase(global_context_, object_type_)
    , dir_path{makeDirectoryPathCanonical(dir_path_)}
    , log{getLogger("UserDefinedSQLObjectsLoaderFromDisk")}
{
}


ASTPtr UserDefinedSQLObjectsDiskStorage::tryLoadObject(UserDefinedSQLObjectType object_type, const String & object_name)
{
    return tryLoadObject(object_type, object_name, getFilePath(object_type, object_name), /* check_file_exists= */ true);
}


ASTPtr UserDefinedSQLObjectsDiskStorage::tryLoadObject(UserDefinedSQLObjectType object_type, const String & object_name, const String & path, bool check_file_exists)
{
    LOG_DEBUG(log, "Loading user defined object {} from file {}", backQuote(object_name), path);

    try
    {
        if (check_file_exists && !fs::exists(pathFromString(path)))
            return nullptr;

        /// There is .sql file with user defined object creation statement.
        ReadBufferFromFile in(path);

        String object_create_query;
        readStringUntilEOF(object_create_query, in);

        auto context = getContext();
        auto parse = [&](IParser & parser)
        {
            return parseQuery(
                parser,
                object_create_query.data(),
                object_create_query.data() + object_create_query.size(),
                "",
                0,
                context->getSettingsRef()[Setting::max_parser_depth],
                context->getSettingsRef()[Setting::max_parser_backtracks]);
        };

        switch (object_type)
        {
            case UserDefinedSQLObjectType::Function:
            {
                ParserCreateFunctionQuery parser;
                return parse(parser);
            }
            case UserDefinedSQLObjectType::Type:
            {
                ParserCreateTypeQuery parser;
                return parse(parser);
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("while loading user defined SQL object {} from path {}", backQuote(object_name), path));
        return nullptr; /// Failed to load this sql object, will ignore it
    }
}


void UserDefinedSQLObjectsDiskStorage::loadObjects()
{
    if (!objects_loaded)
        loadObjectsImpl();
}


void UserDefinedSQLObjectsDiskStorage::reloadObjects()
{
    loadObjectsImpl();
}


void UserDefinedSQLObjectsDiskStorage::loadObjectsImpl()
{
    LOG_INFO(log, "Loading user defined objects from {}", dir_path);

    if (!std::filesystem::exists(pathFromString(dir_path)))
    {
        LOG_DEBUG(log, "The directory for user defined objects ({}) does not exist: nothing to load", dir_path);
        return;
    }

    VectorWithMemoryTracking<std::pair<String, ASTPtr>> object_names_and_queries;
    const auto prefix = getFilePrefix(storage_object_type);

    Poco::DirectoryIterator dir_end;
    for (Poco::DirectoryIterator it(dir_path); it != dir_end; ++it)
    {
        if (it->isDirectory())
            continue;

        const String & file_name = it.name();
        if (!file_name.starts_with(prefix) || !file_name.ends_with(sql_extension))
            continue;

        String object_name = unescapeForFileName(file_name.substr(prefix.length(), file_name.length() - prefix.length() - sql_extension.length()));

        if (object_name.empty())
            continue;

        ASTPtr ast = tryLoadObject(storage_object_type, object_name, dir_path + it.name(), /* check_file_exists= */ false);
        if (ast)
            object_names_and_queries.emplace_back(object_name, ast);
    }

    setAllObjects(object_names_and_queries);
    objects_loaded = true;

    LOG_DEBUG(log, "User defined objects loaded");
}


void UserDefinedSQLObjectsDiskStorage::reloadObject(UserDefinedSQLObjectType object_type, const String & object_name)
{
    auto ast = tryLoadObject(object_type, object_name);
    if (ast)
        setObject(object_name, *ast);
    else
        removeObject(object_name);
}


void UserDefinedSQLObjectsDiskStorage::createDirectory()
{
    std::error_code create_dir_error_code;
    auto dir = pathFromString(dir_path);
    fs::create_directories(dir, create_dir_error_code);
    if (!fs::exists(dir) || !fs::is_directory(dir) || create_dir_error_code)
        throw Exception(ErrorCodes::DIRECTORY_DOESNT_EXIST, "Couldn't create directory {} reason: '{}'",
                        dir_path, create_dir_error_code.message());
}


bool UserDefinedSQLObjectsDiskStorage::storeObjectImpl(
    const ContextPtr & /*current_context*/,
    UserDefinedSQLObjectType object_type,
    const String & object_name,
    ASTPtr create_object_query,
    bool throw_if_exists,
    bool replace_if_exists,
    const Settings & settings)
{
    createDirectory();
    String file_path = getFilePath(object_type, object_name);
    LOG_DEBUG(log, "Storing user-defined object {} to file {}", backQuote(object_name), file_path);

    if (fs::exists(pathFromString(file_path)))
    {
        if (throw_if_exists)
            throw Exception(getUserDefinedSQLObjectAlreadyExistsErrorCode(object_type),
                "File {} for user-defined {} '{}' already exists", file_path, getUserDefinedSQLObjectTypeName(object_type), object_name);

        if (!replace_if_exists)
            return false;
    }

    WriteBufferFromOwnString create_statement_buf;
    IAST::FormatSettings format_settings(/*one_line=*/false);
    create_object_query->format(create_statement_buf, format_settings);
    writeChar('\n', create_statement_buf);
    String create_statement = create_statement_buf.str();

    String temp_file_path = file_path + ".tmp";

    try
    {
        WriteBufferFromFile out(temp_file_path, create_statement.size());
        writeString(create_statement, out);
        out.next();
        if (settings[Setting::fsync_metadata])
            out.sync();
        out.close();

        if (replace_if_exists)
            fs::rename(pathFromString(temp_file_path), pathFromString(file_path));
        else
            renameNoReplace(temp_file_path, file_path);
    }
    catch (...)
    {
        fs::remove(pathFromString(temp_file_path));
        throw;
    }

    LOG_TRACE(log, "Object {} stored", backQuote(object_name));
    return true;
}


bool UserDefinedSQLObjectsDiskStorage::removeObjectImpl(
    const ContextPtr & /*current_context*/,
    UserDefinedSQLObjectType object_type,
    const String & object_name,
    bool throw_if_not_exists)
{
    String file_path = getFilePath(object_type, object_name);
    LOG_DEBUG(log, "Removing user defined object {} stored in file {}", backQuote(object_name), file_path);

    bool existed = fs::remove(pathFromString(file_path));

    if (!existed)
    {
        if (throw_if_not_exists)
            throw Exception(getUnknownUserDefinedSQLObjectErrorCode(object_type),
                "User-defined {} '{}' doesn't exist", getUserDefinedSQLObjectTypeName(object_type), object_name);
        return false;
    }

    LOG_TRACE(log, "Object {} removed", backQuote(object_name));
    return true;
}


String UserDefinedSQLObjectsDiskStorage::getFilePath(UserDefinedSQLObjectType object_type, const String & object_name) const
{
    return dir_path + String{getFilePrefix(object_type)} + escapeForFileName(object_name) + String{sql_extension};
}

}
