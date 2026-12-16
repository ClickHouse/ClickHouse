#include <Common/isPathPatternInsideDirectory.h>

#include <Common/StringUtils.h>
#include <Common/filesystemHelpers.h>
#include <Common/parseGlobs.h>

#include <filesystem>


namespace DB
{

namespace
{

bool hasDotDotComponent(const String & path)
{
    for (const auto & component : std::filesystem::path(path))
        if (component == "..")
            return true;
    return false;
}

bool isRelativeWithoutDotDot(const String & path)
{
    return !path.starts_with('/') && !hasDotDotComponent(path);
}

}

bool isPathPatternInsideDirectory(const String & path, const String & directory)
{
    if (!containsGlobs(path))
        return fileOrSymlinkPathStartsWith(path, directory);

    for (const auto & expanded_path : expandSelectionGlob(path))
    {
        if (hasDotDotComponent(expanded_path) || !fileOrSymlinkPathStartsWith(expanded_path, directory))
            return false;
    }
    return true;
}

bool isObjectKeyPatternRelative(const String & key)
{
    if (!isRelativeWithoutDotDot(key))
        return false;

    /// A group that is not a selector glob is refused by the reader before it requests anything.
    if (hasExactlyOneBracketsExpansion(key) && canExpandSelectionGlobFirst(key))
    {
        for (const auto & expanded_key : expandSelectionGlob(key))
            if (!isRelativeWithoutDotDot(expanded_key))
                return false;
    }
    return true;
}

}
