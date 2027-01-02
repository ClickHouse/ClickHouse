#include <Backups/BackupPathUtils.h>

#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <base/pathToString.h>

#include <filesystem>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int BACKUP_DAMAGED;
    extern const int INSECURE_PATH;
}

String joinBackupPath(std::string_view parent, std::string_view child)
{
    if (parent.empty())
        return String(child);
    if (child.empty())
        return String(parent);
    if (parent.ends_with('/'))
    {
        if (child.starts_with('/'))
            child.remove_prefix(1);
        return String(parent) + String(child);
    }
    if (child.starts_with('/'))
        return String(parent) + String(child);
    return String(parent) + "/" + String(child);
}

String backupPathBaseName(std::string_view path)
{
    const auto pos = path.rfind('/');
    if (pos == std::string_view::npos)
        return String(path);
    return String(path.substr(pos + 1));
}

String backupPathParent(std::string_view path)
{
    const auto pos = path.rfind('/');
    if (pos == std::string_view::npos)
        return {};
    return String(path.substr(0, pos));
}

void validateFileNameFromBackup(std::string_view file_name, const String & field_name, const String & backup_name_for_logging)
{
    /// `pathFromString`, not the `fs::path` constructor: the name is UTF-8, which on Windows the
    /// constructor would decode through the active code page.
    fs::path path = pathFromString(file_name);

    /// Reject absolute or rooted paths.
    if (path.is_absolute() || path.has_root_name() || path.has_root_directory())
        throw Exception(
            ErrorCodes::INSECURE_PATH,
            "Backup {}: <{}> {} is an absolute path, which is not allowed",
            backup_name_for_logging,
            field_name,
            quoteString(file_name));

    /// Normalize the path and check that it does not escape the backup root.
    auto normalized = path.lexically_normal();

    /// Reject empty or degenerate paths.
    if (normalized.empty() || normalized == fs::path("."))
        throw Exception(
            ErrorCodes::BACKUP_DAMAGED,
            "Backup {}: <{}> {} is empty or invalid",
            backup_name_for_logging,
            field_name,
            quoteString(file_name));

    /// After normalization, a path that escapes the root starts with "..".
    if (*normalized.begin() == "..")
        throw Exception(
            ErrorCodes::INSECURE_PATH,
            "Backup {}: <{}> {} resolves to a path outside the backup, which is not allowed",
            backup_name_for_logging,
            field_name,
            quoteString(file_name));

    /// The name is kept verbatim, and `listFiles` cuts a directory prefix off it by byte offset, so a
    /// name that is not already normalized yields a remainder that is rooted or escapes its directory.
    /// Compare the strings: two `fs::path` objects compare element-wise, so "a//b" equals "a/b".
    /// `pathToGenericString`: a path inside a backup is always `/`-separated and UTF-8, while
    /// `string` renders the preferred separator of the host and, on Windows, the active code page,
    /// which would make every name with a directory or a non-ASCII character in it compare unequal
    /// to itself.
    if (pathToGenericString(normalized) != file_name)
        throw Exception(
            ErrorCodes::INSECURE_PATH,
            "Backup {}: <{}> {} is not a normalized path, which is not allowed",
            backup_name_for_logging,
            field_name,
            quoteString(file_name));
}

}
