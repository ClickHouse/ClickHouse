#include <Interpreters/UserDefinedTypeCatalog.h>

#include <algorithm>
#include <array>
#include <mutex>
#include <optional>
#include <string_view>
#include <utility>

#include <Common/Exception.h>
#include <Common/SharedLockGuard.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/atomicRename.h>
#include <Common/escapeForFileName.h>
#include <Common/filesystemHelpers.h>
#include <Common/quoteString.h>
#include <DataTypes/DataTypeFactory.h>
#include <Disks/LocalDirectorySyncGuard.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/validateUserDefinedTypeChecks.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateTypeQuery.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserCreateTypeQuery.h>
#include <Parsers/parseQuery.h>


namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_TYPE;
}

namespace
{

void validateBaseType(const ASTCreateTypeQuery & query)
{
    const auto & base_type = query.base_type;
    if (base_type != "Int64" && base_type != "UInt64" && base_type != "String")
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "User-defined type {} must have base type Int64, UInt64, or String", backQuote(query.name));
}

bool canUseAsColumnType(const String & name)
{
    /// `ASTDataType` prints the name unquoted. A leading dollar tag can consume later tokens as a heredoc.
    if (!std::ranges::all_of(name, [](char c) { return isWordCharASCII(c) || c == '$'; })
        || (name.starts_with('$') && name.find('$', 1) != String::npos))
        return false;

    const String declaration = "x " + name;
    const char * begin = declaration.data();
    String parse_error;
    ParserColumnDeclaration parser{true, true};
    auto ast = tryParseQuery(parser, begin, declaration.data() + declaration.size(), parse_error, false, "column declaration", false, 0, 0, 0, true);
    auto type = ast ? ast->as<ASTColumnDeclaration &>().getType() : nullptr;
    const auto * data_type = type ? type->as<ASTDataType>() : nullptr;
    return data_type && data_type->name == name;
}

void validateName(const String & name)
{
    if (!canUseAsColumnType(name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid user-defined type name {}", backQuote(name));

    const auto builtin_names = DataTypeFactory::instance().getAllRegisteredNames();
    if (std::ranges::any_of(builtin_names, [&](const auto & builtin) { return equalsCaseInsensitive(builtin, name); }))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "User-defined type {} conflicts with a built-in type or alias", backQuote(name));
}

struct DefinitionFile
{
    fs::path path;
    ASTPtr query;
};

/// The lowercase hash distinguishes SQL names on a case-insensitive filesystem.
/// The hyphen cannot occur in a legacy stem.
constexpr std::string_view hashed_prefix = "type-";

String hashedDefinitionFileName(const String & name)
{
    return String(hashed_prefix) + sipHash128String(name) + ".sql";
}

fs::path legacyDefinitionPath(const fs::path & directory, const String & name)
{
    return directory / (escapeForFileName(name) + ".sql");
}

bool isHashedDefinitionStem(std::string_view stem)
{
    if (!stem.starts_with(hashed_prefix))
        return false;
    stem.remove_prefix(hashed_prefix.size());
    return stem.size() == 32 && std::ranges::all_of(stem, [](char c) { return isNumericASCII(c) || (c >= 'a' && c <= 'f'); });
}

[[noreturn]] void throwDefinitionNameMismatch(const fs::path & path, const String & stored_name)
{
    throw Exception(ErrorCodes::CORRUPTED_DATA, "Type name {} does not match its metadata file {}", backQuote(stored_name), path.string());
}

StringWithMemoryTracking readStatement(const fs::path & path)
{
    /// Most definitions fit in one page. Grow the snapshot only for bytes actually read.
    std::array<char, 4096> buffer;
    ReadBufferFromFile in(path.string(), buffer.size(), -1, buffer.data());
    StringWithMemoryTracking statement;
    while (in.next())
    {
        statement.append(in.position(), in.available());
        in.position() = in.buffer().end();
    }
    return statement;
}

ASTPtr parseDefinition(const fs::path & path, std::string_view statement)
{
    ParserCreateTypeQuery parser;
    return parseQuery(parser, statement.data(), statement.data() + statement.size(), "in file " + path.string(), 0, 0, 0);
}

bool isLegacyAlias(const fs::path & path, const String & name, const String & stored_name)
{
    if (!equalsCaseInsensitive(name, stored_name))
        return false;
    const auto stored_path = legacyDefinitionPath(path.parent_path(), stored_name);
    return fs::exists(stored_path) && fs::equivalent(stored_path, path);
}

DefinitionFile findLegacyDefinition(const fs::path & directory, const String & name, const fs::path & hashed_path)
{
    const auto path = legacyDefinitionPath(directory, name);
    if (!existsOrFileNameTooLong([&] { return fs::exists(path); }))
        return {hashed_path, {}};

    auto ast = parseDefinition(path, readStatement(path));
    const auto & stored_name = ast->as<const ASTCreateTypeQuery &>().name;
    if (stored_name == name)
        return {path, std::move(ast)};

    /// A legacy file can be reached by another spelling. Only its stored name owns it.
    if (isLegacyAlias(path, name, stored_name))
        return {hashed_path, {}};
    throwDefinitionNameMismatch(path, stored_name);
}

DefinitionFile findDefinition(const fs::path & directory, const String & name)
{
    const auto path = directory / hashedDefinitionFileName(name);
    if (!fs::exists(path))
        return findLegacyDefinition(directory, name, path);

    auto ast = parseDefinition(path, readStatement(path));
    const auto & stored_name = ast->as<const ASTCreateTypeQuery &>().name;
    if (stored_name != name)
        throwDefinitionNameMismatch(path, stored_name);
    return {path, std::move(ast)};
}

void syncCatalogAfterChange(LocalDirectorySyncGuard & directory_sync, const String & name, const char * current_state)
{
    try
    {
        directory_sync.sync();
    }
    catch (Exception & e)
    {
        e.addMessage("User-defined type {} {} on this server. Its state after a restart is uncertain", backQuote(name), current_state);
        throw;
    }
}

}

UserDefinedTypeCatalog::UserDefinedTypeCatalog(const String & data_path)
    : directory(fs::path(data_path) / "user_defined_types")
{
}

void UserDefinedTypeCatalog::create(const ASTCreateTypeQuery & query, const ContextPtr & context, bool fsync_metadata)
{
    validateName(query.name);
    validateBaseType(query);
    validateUserDefinedTypeChecks(query, context);

    auto normalized = query;
    normalized.or_replace = false;
    const auto create_statement = normalized.formatWithSecretsOneLine();
    std::lock_guard lock(mutex);
    const auto [file_path, existing_query] = findDefinition(directory, query.name);
    if (!query.or_replace && existing_query)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "User-defined type {} already exists", backQuote(query.name));

    /// The first create may have had `fsync_metadata` disabled. Sync the directory entry on the first durable write.
    std::optional<LocalDirectorySyncGuard> parent_sync;
    if (fsync_metadata && !directory_entry_synced)
        parent_sync.emplace(directory.parent_path().string());
    fs::create_directory(directory);
    if (parent_sync)
    {
        parent_sync->sync();
        directory_entry_synced = true;
    }

    const auto temporary_path = file_path.string() + ".tmp";
    try
    {
        WriteBufferFromFile out(temporary_path, create_statement.size() + 1);
        writeString(create_statement, out);
        writeChar('\n', out);
        if (fsync_metadata)
            out.sync();
        out.close();

        std::optional<LocalDirectorySyncGuard> directory_sync;
        if (fsync_metadata)
            directory_sync.emplace(directory.string());
        if (query.or_replace)
            fs::rename(temporary_path, file_path);
        else
            renameNoReplace(temporary_path, file_path.string());
        if (directory_sync)
            syncCatalogAfterChange(*directory_sync, query.name, "has the new definition");
    }
    catch (...)
    {
        std::error_code ignored;
        fs::remove(temporary_path, ignored);
        throw;
    }
}

void UserDefinedTypeCatalog::drop(const String & name, bool if_exists, bool fsync_metadata)
{
    std::lock_guard lock(mutex);
    const auto [path, query] = findDefinition(directory, name);
    if (!query)
    {
        if (!if_exists)
            throw Exception(ErrorCodes::UNKNOWN_TYPE, "User-defined type {} doesn't exist", backQuote(name));
        /// A previous drop may have unlinked the file and then failed to sync the directory.
        if (!fsync_metadata || !fs::exists(directory))
            return;
    }
    std::optional<LocalDirectorySyncGuard> directory_sync;
    if (fsync_metadata)
        directory_sync.emplace(directory.string());
    if (query && !fs::remove(path) && !if_exists)
        throw Exception(ErrorCodes::UNKNOWN_TYPE, "User-defined type {} doesn't exist", backQuote(name));
    if (directory_sync)
        syncCatalogAfterChange(*directory_sync, name, "is absent");
}

ASTPtr UserDefinedTypeCatalog::tryGetDefinition(const String & name) const
{
    SharedLockGuard lock(mutex);
    auto file = findDefinition(directory, name);
    if (file.query)
        validateBaseType(file.query->as<const ASTCreateTypeQuery &>());
    return std::move(file.query);
}

void UserDefinedTypeCatalog::forEachDefinition(
    const NameSet * names, const ContextPtr & context, const std::function<void(const ASTCreateTypeQuery &)> & visit) const
{
    if (names && names->empty())
        return;
    if (names && names->size() == 1)
    {
        if (auto ast = tryGetDefinition(*names->begin()))
            visit(ast->as<const ASTCreateTypeQuery &>());
        return;
    }

    const auto status = context->getProcessListElement();
    size_t visited = 0;
    /// Amortize the clock and cancellation mutex over a small batch of files.
    const auto need_stop = [&] { return status && visited++ % 32 == 0 && !status->checkTimeLimit(); };

    /// Keep file contents because a writer can replace or drop a file once we release the lock.
    struct Statement
    {
        String file_name;
        StringWithMemoryTracking sql;
        const String * requested_name = nullptr;
    };
    VectorWithMemoryTracking<Statement> snapshot;

    {
        SharedLockGuard lock(mutex);
        if (!fs::exists(directory))
            return;

        if (names)
        {
            for (const auto & name : *names)
            {
                if (need_stop())
                    return;
                auto file_name = hashedDefinitionFileName(name);
                const auto path = directory / file_name;
                if (fs::exists(path))
                    snapshot.push_back({std::move(file_name), readStatement(path), &name});
                else if (auto file = findLegacyDefinition(directory, name, path); file.query)
                {
                    const auto & query = file.query->as<const ASTCreateTypeQuery &>();
                    validateBaseType(query);
                    visit(query);
                }
            }
        }
        else
        {
            UnorderedSetWithMemoryTracking<String> listed_legacy_names;
            for (const auto & entry : fs::directory_iterator(directory))
            {
                if (need_stop())
                    return;
                const auto & path = entry.path();
                if (path.extension() != ".sql" || !entry.is_regular_file())
                    continue;

                const auto stem = path.stem().string();
                if (isHashedDefinitionStem(stem))
                {
                    snapshot.push_back({path.filename().string(), readStatement(path)});
                    continue;
                }

                /// Resolving a legacy alias requires the live directory, including hashed precedence.
                const auto legacy_name = unescapeForFileName(stem);
                if (escapeForFileName(legacy_name) != stem)
                    continue;
                auto ast = parseDefinition(path, readStatement(path));
                const auto & query = ast->as<const ASTCreateTypeQuery &>();
                if (legacy_name != query.name && !isLegacyAlias(path, legacy_name, query.name))
                    throwDefinitionNameMismatch(path, query.name);
                if (fs::exists(directory / hashedDefinitionFileName(query.name)) || !listed_legacy_names.insert(query.name).second)
                    continue;
                validateBaseType(query);
                visit(query);
            }
        }
    }

    visited = 0;
    for (auto & file : snapshot)
    {
        if (need_stop())
            return;
        const auto path = directory / file.file_name;
        /// Release the SQL before the visitor formats the result.
        const auto ast = parseDefinition(path, std::exchange(file.sql, {}));
        const auto & query = ast->as<const ASTCreateTypeQuery &>();
        if (file.requested_name ? query.name != *file.requested_name : file.file_name != hashedDefinitionFileName(query.name))
            throwDefinitionNameMismatch(path, query.name);
        validateBaseType(query);
        visit(query);
    }
}

}
