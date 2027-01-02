#pragma once

#include <Disks/IDisk.h>

#include <filesystem>
#include <optional>

namespace DB
{

/// The place where a disk lists its files.
struct DiskRoot
{
    /// Where disk contains it's files: "local" for the local filesystem, or the endpoint and the bucket of an object storage.
    String filesystem;

    /// The directory or the key prefix in `filesystem`.
    String path;

public:
    bool operator==(const DiskRoot &) const = default;
};

std::optional<DiskRoot> getDiskRoot(const DiskPtr & disk);

/// The root of a disk with `plain` or `plain_rewritable` metadata over `object_storage`,
/// whose `encrypted` layers append `path_added_by_layers` to the key prefix of the object storage.
DiskRoot getPlainObjectStorageRoot(const ObjectStoragePtr & object_storage, const std::filesystem::path & path_added_by_layers = {});

/// The root of a disk that lists its files in the local directory `path`: a `local` disk, or a disk with `local` metadata.
DiskRoot getLocalDirectoryRoot(const std::filesystem::path & path);

}
