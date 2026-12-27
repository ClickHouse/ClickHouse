#include <Disks/DiskObjectStorage/MetadataStorages/NormalizedPath.h>

#include <base/pathToString.h>
#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

[[maybe_unused]] static bool isPathRelative(const std::filesystem::path & path)
{
    for (const auto & step : path)
        if (pathToGenericString(step) == "..")
            return true;

    return false;
}

NormalizedPath NormalizedPath::parent_path() const
{
    return NormalizedPath{std::filesystem::path::parent_path()};
}

NormalizedPath normalizePath(const std::string & path)
{
    auto lexically_normal = pathFromString(path).lexically_normal();

#ifndef NDEBUG
    if (isPathRelative(lexically_normal))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Path '{}' should not be used in disks", pathToGenericString(lexically_normal));
#endif

    /// Remove leftovers from the ends
    auto filtered_path = pathToGenericString(lexically_normal);
    std::string_view normalized_path = filtered_path;
    while (normalized_path.ends_with('/') || normalized_path.ends_with('.'))
        normalized_path.remove_suffix(1);

    while (normalized_path.starts_with('/') || normalized_path.starts_with('.'))
        normalized_path.remove_prefix(1);

    return NormalizedPath{pathFromString(normalized_path)};
}

}
