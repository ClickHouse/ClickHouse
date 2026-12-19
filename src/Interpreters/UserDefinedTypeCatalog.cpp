#include <Interpreters/UserDefinedTypeCatalog.h>

#include <algorithm>
#include <array>
#include <map>
#include <mutex>
#include <optional>
#include <string_view>
#include <utility>

#include <lz4.h>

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
#include <Core/Defines.h>
#include <DataTypes/DataTypeFactory.h>
#include <Disks/LocalDirectorySyncGuard.h>
#include <IO/BufferWithOwnMemory.h>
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
    auto ast = tryParseQuery(
        parser, begin, declaration.data() + declaration.size(), parse_error, false, "column declaration", false, 0, 0, 0, true);
    auto type = ast ? ast->as<ASTColumnDeclaration &>().getType() : nullptr;
    const auto * data_type = type ? type->as<ASTDataType>() : nullptr;
    return data_type && data_type->name == name;
}

void validateName(const String & name, const auto & builtin_names)
{
    if (!canUseAsColumnType(name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid user-defined type name {}", backQuote(name));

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
    /// Most definitions fit in one page. Only ask for a size hint after reading a full page.
    std::array<char, 4096> buffer;
    ReadBufferFromFile in(path.string(), buffer.size(), -1, buffer.data());
    StringWithMemoryTracking statement;
    std::optional<size_t> file_size;
    while (in.next())
    {
        if (statement.empty() && in.available() == buffer.size())
            file_size = in.tryGetFileSize();

        /// Avoid doubling the allocation for the last few bytes. Limit speculative allocation
        /// for a large or sparse file and always read to EOF, even if the size changes.
        constexpr size_t max_extra_reserve = 32 * DBMS_DEFAULT_BUFFER_SIZE;
        if (file_size && *file_size > statement.capacity() && statement.size() + in.available() > statement.capacity()
            && (*file_size <= DBMS_DEFAULT_BUFFER_SIZE
                || (statement.size() >= DBMS_DEFAULT_BUFFER_SIZE && *file_size - statement.size() <= max_extra_reserve)))
            statement.reserve(*file_size);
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

struct Statement
{
    String file_name;
    StringWithMemoryTracking sql;
    const String * requested_name = nullptr;
    size_t uncompressed_size = 0;

    StringWithMemoryTracking consume()
    {
        if (!uncompressed_size)
            return std::move(sql);
        StringWithMemoryTracking result;
        result.resize_and_overwrite(uncompressed_size, [&](char * dest, size_t size) noexcept
        {
            const int bytes = LZ4_decompress_safe(sql.data(), dest, static_cast<int>(sql.size()), static_cast<int>(size));
            return bytes > 0 ? static_cast<size_t>(bytes) : 0;
        });
        if (result.size() != uncompressed_size)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Cannot decompress a type definition in the catalog snapshot");
        sql = StringWithMemoryTracking{};
        return result;
    }
};

struct Snapshot
{
    VectorWithMemoryTracking<Statement> files;
    size_t sql_bytes = 0;

    void add(const fs::path & path, const String * requested_name = nullptr)
    {
        auto sql = readStatement(path);
        auto & file = files.emplace_back(path.filename().string(), StringWithMemoryTracking{}, requested_name);
        /// A single large definition is consumed directly. When several must
        /// coexist, retain a compressed copy only if it saves at least 75%.
        constexpr size_t min_size_to_compress = 64 << 10;
        const bool compact = sql_bytes >= DBMS_DEFAULT_BUFFER_SIZE && sql.size() >= min_size_to_compress && sql.size() <= LZ4_MAX_INPUT_SIZE;
        sql_bytes += sql.size();
        if (compact)
        {
            Memory<> buffer(std::min<size_t>(sql.size() / 4, DBMS_DEFAULT_BUFFER_SIZE));
            const int size = LZ4_compress_default(sql.data(), buffer.data(), static_cast<int>(sql.size()), static_cast<int>(buffer.size()));
            if (size > 0)
            {
                file.uncompressed_size = sql.size();
                file.sql.assign(buffer.data(), static_cast<size_t>(size));
                return;
            }
        }
        file.sql = std::move(sql);
    }
};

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

void UserDefinedTypeCatalog::validateLocalTypes(const ASTs & definitions, const ContextPtr & context)
{
    const auto builtin_names = DataTypeFactory::instance().getAllRegisteredNames();
    std::map<String, ASTs> checks_by_type;
    for (const auto & ast : definitions)
    {
        const auto & definition = ast->as<const ASTCreateTypeQuery &>();
        validateName(definition.name, builtin_names);
        validateBaseType(definition);
        const auto & checks = definition.checks();
        auto & batch = checks_by_type[definition.base_type];
        batch.insert(batch.end(), checks.begin(), checks.end());
    }

    for (const auto & [base_type, checks] : checks_by_type)
        validateUserDefinedTypeChecks(base_type, checks, context);
}

void UserDefinedTypeCatalog::create(const ASTCreateTypeQuery & query, const ContextPtr & context, bool fsync_metadata)
{
    if (query.local)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "LOCAL TYPE is only valid inside a table definition");
    validateName(query.name, DataTypeFactory::instance().getAllRegisteredNames());
    validateBaseType(query);
    validateUserDefinedTypeChecks(query.base_type, query.checks(), context);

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
    const NameSet * names,
    const ContextPtr & context,
    const std::function<void(const ASTCreateTypeQuery &, size_t)> & visit) const
{
    if (names && names->empty())
        return;
    if (names && names->size() == 1)
    {
        if (auto ast = tryGetDefinition(*names->begin()))
            visit(ast->as<const ASTCreateTypeQuery &>(), 0);
        return;
    }

    const auto status = context->getProcessListElement();
    size_t visited = 0;
    /// Amortize the clock and cancellation mutex over a small batch of files.
    const auto need_stop = [&] { return status && visited++ % 32 == 0 && !status->checkTimeLimit(); };

    /// Keep file contents because a writer can replace or drop a file once we release the lock.
    Snapshot snapshot;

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
                const auto path = directory / hashedDefinitionFileName(name);
                if (fs::exists(path))
                    snapshot.add(path, &name);
                else if (auto file = findLegacyDefinition(directory, name, path); file.query)
                {
                    const auto & query = file.query->as<const ASTCreateTypeQuery &>();
                    validateBaseType(query);
                    visit(query, 0);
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
                    snapshot.add(path);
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
                visit(query, 0);
            }
        }
    }

    visited = 0;
    for (auto & file : snapshot.files)
    {
        if (need_stop())
            return;
        const auto path = directory / file.file_name;
        /// Release the SQL before the visitor formats the result.
        const auto ast = parseDefinition(path, file.consume());
        const auto & query = ast->as<const ASTCreateTypeQuery &>();
        if (file.requested_name ? query.name != *file.requested_name : file.file_name != hashedDefinitionFileName(query.name))
            throwDefinitionNameMismatch(path, query.name);
        validateBaseType(query);
        visit(query, snapshot.sql_bytes);
    }
}

}
