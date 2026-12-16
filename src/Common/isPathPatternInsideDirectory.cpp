#include <Common/isPathPatternInsideDirectory.h>

#include <Common/StringUtils.h>
#include <Common/filesystemHelpers.h>
#include <Common/parseGlobs.h>

#include <filesystem>


namespace DB
{

bool isPathPatternInsideDirectory(const String & path, const String & directory)
{
    if (!containsGlobs(path))
        return fileOrSymlinkPathStartsWith(path, directory);

    for (const auto & expanded_path : expandSelectionGlob(path))
    {
        for (const auto & component : std::filesystem::path(expanded_path))
            if (component == "..")
                return false;

        if (!fileOrSymlinkPathStartsWith(expanded_path, directory))
            return false;
    }
    return true;
}

}
