#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/PlainRewritableLayout.h>
#include <Disks/DiskObjectStorage/MetadataStorages/NormalizedPath.h>
#include <base/pathToString.h>

#include <IO/ReadHelpers.h>
#include <Common/Exception.h>
#include <Common/ObjectStorageKey.h>
#include <Common/SipHash.h>
#include <Common/getRandomASCIIString.h>

#include <base/find_symbols.h>

#include <fmt/format.h>

#include <algorithm>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

PlainRewritableLayout::PlainRewritableLayout(const std::string & object_storage_common_key_prefix_)
    : object_storage_common_key_prefix(object_storage_common_key_prefix_)
{
}

std::string PlainRewritableLayout::constructMetadataDirectoryKey() const
{
    return appendObjectStorageKeySegment(object_storage_common_key_prefix, METADATA_DIRECTORY_TOKEN);
}

std::string PlainRewritableLayout::constructSnapshotObjectKey() const
{
    return appendObjectStorageKeySegment(
        appendObjectStorageKeySegment(object_storage_common_key_prefix, METADATA_DIRECTORY_TOKEN), SNAPSHOT_FILE_NAME);
}

std::string PlainRewritableLayout::constructSharedWithOtherServersMarkerKey() const
{
    return appendObjectStorageKeySegment(
        appendObjectStorageKeySegment(object_storage_common_key_prefix, METADATA_DIRECTORY_TOKEN), SHARED_WITH_OTHER_SERVERS_MARKER_FILE_NAME);
}

std::string PlainRewritableLayout::constructRootFilesDirectoryKey() const
{
    return appendObjectStorageKeySegment(object_storage_common_key_prefix, ROOT_DIRECTORY_TOKEN);
}

std::string PlainRewritableLayout::constructFilesDirectoryKey(const std::string & directory_remote_path) const
{
    return appendObjectStorageKeySegment(object_storage_common_key_prefix, directory_remote_path);
}

std::string PlainRewritableLayout::constructFileObjectKey(const std::string & directory_remote_path, const std::string & file_name) const
{
    return appendObjectStorageKeySegment(appendObjectStorageKeySegment(object_storage_common_key_prefix, directory_remote_path), file_name);
}

std::string PlainRewritableLayout::constructBlobObjectKey(const std::string & blob_key) const
{
    return appendObjectStorageKeySegment(object_storage_common_key_prefix, blob_key);
}

std::string PlainRewritableLayout::constructDirectoryObjectKey(const std::string & directory_remote_path) const
{
    return appendObjectStorageKeySegment(
        appendObjectStorageKeySegment(appendObjectStorageKeySegment(object_storage_common_key_prefix, METADATA_DIRECTORY_TOKEN), directory_remote_path),
        PREFIX_PATH_FILE_NAME);
}

std::string PlainRewritableLayout::generateRemovedName()
{
    return REMOVED_NAME_PREFIX + getRandomASCIIString(REMOVED_NAME_RANDOM_PART_SIZE);
}

bool PlainRewritableLayout::isRemovedName(std::string_view name)
{
    if (name.size() != REMOVED_NAME_PREFIX.size() + REMOVED_NAME_RANDOM_PART_SIZE)
        return false;

    if (!name.starts_with(REMOVED_NAME_PREFIX))
        return false;

    /// The alphabet of `getRandomASCIIString`.
    return std::all_of(name.begin() + REMOVED_NAME_PREFIX.size(), name.end(), [](char c) { return 'a' <= c && c <= 'z'; });
}

bool PlainRewritableLayout::isRemovedLocalPath(const std::string & local_path)
{
    return getRemovedNameOfLocalPath(local_path).has_value();
}

std::optional<std::string> PlainRewritableLayout::getRemovedNameOfLocalPath(const std::string & local_path)
{
    const auto normalized_path = normalizePath(local_path);
    if (normalized_path.empty())
        return std::nullopt;

    /// Not `string()`: on Windows that converts through the active code page and throws for a name outside it.
    auto name = pathToGenericString(*normalized_path.begin());
    if (!isRemovedName(name))
        return std::nullopt;

    return name;
}

std::string PlainRewritableLayout::restoreLocalPathOfPendingRemoval(const std::string & local_path, const std::string & original_local_path)
{
    const auto normalized_path = normalizePath(local_path);
    std::filesystem::path relative_path;
    for (auto it = std::next(normalized_path.begin()); it != normalized_path.end(); ++it)
        relative_path /= *it;

    /// The same shape as the paths `MoveDirectoryOperation` writes: `path_from / subdir / ""`.
    /// Read back as generic UTF-8: the result is a logical `/`-separated path, not a path of the local filesystem.
    return pathToGenericString(pathFromString(original_local_path) / relative_path / "");
}

std::string PlainRewritableLayout::makeCommittedTombstoneContent(const std::string & removed_name)
{
    return removed_name;
}

std::string PlainRewritableLayout::makePendingTombstoneContent(const std::string & original_local_path)
{
    /// The line feed terminates the content, so it cannot be a part of the path.
    if (original_local_path.contains('\n'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot remove '{}' on a plain_rewritable disk: the path contains a line feed", original_local_path);

    return fmt::format("{}{}\n", PENDING_TOMBSTONE_PREFIX, original_local_path);
}

std::string PlainRewritableLayout::makePendingReplaceTombstoneContent(const PendingReplace & pending_replace)
{
    if (pending_replace.directory_remote_path.contains('\n') || pending_replace.file_name.contains('\n'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot replace '{}' on a plain_rewritable disk: the name contains a line feed", pending_replace.file_name);

    return fmt::format("{}{}\n{}\n{}\n", PENDING_REPLACE_TOMBSTONE_PREFIX, pending_replace.directory_remote_path, pending_replace.file_name, pending_replace.size);
}

PlainRewritableLayout::TombstoneMarker PlainRewritableLayout::parseTombstoneMarkerContent(std::string_view content, std::string_view removed_name)
{
    using Kind = TombstoneMarker::Kind;

    if (content == removed_name)
        return {.kind = Kind::Committed, .pending_original_path = {}, .pending_replace = {}};

    if (content.starts_with(PENDING_TOMBSTONE_PREFIX))
    {
        auto path = content.substr(PENDING_TOMBSTONE_PREFIX.size());
        if (!path.ends_with('\n'))
            return {};
        path.remove_suffix(1);

        /// `RemoveRecursiveOperation` writes the path of a directory, which ends with a slash.
        if (path.empty() || path.contains('\n') || !path.ends_with('/'))
            return {};

        return {.kind = Kind::PendingRemoval, .pending_original_path = std::string(path), .pending_replace = {}};
    }

    if (content.starts_with(PENDING_REPLACE_TOMBSTONE_PREFIX))
    {
        auto rest = content.substr(PENDING_REPLACE_TOMBSTONE_PREFIX.size());
        if (!rest.ends_with('\n'))
            return {};
        rest.remove_suffix(1);

        std::vector<std::string> lines;
        splitInto<'\n'>(lines, rest);

        PendingReplace pending_replace;
        if (lines.size() != 3 || lines[0].empty() || lines[1].empty() || !tryParse(pending_replace.size, lines[2]))
            return {};

        pending_replace.directory_remote_path = std::move(lines[0]);
        pending_replace.file_name = std::move(lines[1]);
        return {.kind = Kind::PendingReplace, .pending_original_path = {}, .pending_replace = std::move(pending_replace)};
    }

    return {};
}

std::string PlainRewritableLayout::constructTombstoneDirectoryKey() const
{
    return appendObjectStorageKeySegment(appendObjectStorageKeySegment(object_storage_common_key_prefix, METADATA_DIRECTORY_TOKEN), TOMBSTONE_DIRECTORY_TOKEN);
}

std::string PlainRewritableLayout::makeTombstoneOwner(std::string_view path_shared_with_other_servers)
{
    /// A hash, and not the path: the key has to be short and of a fixed alphabet whatever the path is.
    return TOMBSTONE_OWNER_PREFIX + sipHash128String(path_shared_with_other_servers.data(), path_shared_with_other_servers.size());
}

bool PlainRewritableLayout::isTombstoneOwner(std::string_view name)
{
    /// The hash is written as hexadecimal digits.
    if (name.size() != TOMBSTONE_OWNER_PREFIX.size() + 2 * sizeof(UInt128))
        return false;

    if (!name.starts_with(TOMBSTONE_OWNER_PREFIX))
        return false;

    return std::all_of(name.begin() + TOMBSTONE_OWNER_PREFIX.size(), name.end(), [](char c) { return ('0' <= c && c <= '9') || ('a' <= c && c <= 'f'); });
}

std::string PlainRewritableLayout::constructTombstoneMarkerKey(const std::string & removed_name, const std::string & owner) const
{
    if (owner.empty())
        return appendObjectStorageKeySegment(constructTombstoneDirectoryKey(), removed_name);

    return appendObjectStorageKeySegment(appendObjectStorageKeySegment(constructTombstoneDirectoryKey(), owner), removed_name);
}

std::optional<PlainRewritableLayout::TombstoneMarkerKey> PlainRewritableLayout::parseTombstoneMarkerKey(const std::string & key) const
{
    std::vector<std::string> key_parts;
    splitInto<'/'>(key_parts, key);

    if (key_parts.size() < 3)
        return std::nullopt;

    const size_t size = key_parts.size();
    if (!isRemovedName(key_parts[size - 1]))
        return std::nullopt;

    if (key_parts[size - 3] == METADATA_DIRECTORY_TOKEN && key_parts[size - 2] == TOMBSTONE_DIRECTORY_TOKEN)
        return TombstoneMarkerKey{.removed_name = std::move(key_parts[size - 1]), .owner = {}};

    if (size >= 4
        && key_parts[size - 4] == METADATA_DIRECTORY_TOKEN
        && key_parts[size - 3] == TOMBSTONE_DIRECTORY_TOKEN
        && isTombstoneOwner(key_parts[size - 2]))
        return TombstoneMarkerKey{.removed_name = std::move(key_parts[size - 1]), .owner = std::move(key_parts[size - 2])};

    return std::nullopt;
}

std::optional<std::pair<std::string, std::string>> PlainRewritableLayout::parseFileObjectKey(const std::string & key) const
{
    std::vector<std::string> key_parts;
    splitInto<'/'>(key_parts, key);

    if (key_parts.size() < 2)
        return std::nullopt;

    const size_t size = key_parts.size();
    return std::make_pair(std::move(key_parts[size - 2]), std::move(key_parts[size - 1]));
}

std::optional<std::string> PlainRewritableLayout::parseDirectoryObjectKey(const std::string & key) const
{
    std::vector<std::string> key_parts;
    splitInto<'/'>(key_parts, key);

    if (key_parts.size() < 3)
        return std::nullopt;

    const size_t size = key_parts.size();
    if (key_parts[size - 3] != METADATA_DIRECTORY_TOKEN)
        return std::nullopt;
    else if (key_parts[size - 1] != PREFIX_PATH_FILE_NAME)
        return std::nullopt;

    return std::move(key_parts[size - 2]);
}

}
