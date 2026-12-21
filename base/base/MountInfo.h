#pragma once

#include <base/find_symbols.h>

#include <cstdint>
#include <fstream>
#include <iterator>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace DB
{

namespace detail
{

inline bool isOctalDigit(char c)
{
    return c >= '0' && c <= '7';
}

}

/// Decodes a path from `/proc/self/mountinfo`, where the kernel writes space, tab, newline and backslash as `\ooo`.
inline std::string decodeMountInfoPath(std::string_view encoded)
{
    std::string decoded;
    decoded.reserve(encoded.size());
    for (size_t i = 0; i < encoded.size(); ++i)
    {
        if (encoded[i] == '\\' && i + 3 < encoded.size() && detail::isOctalDigit(encoded[i + 1])
            && detail::isOctalDigit(encoded[i + 2]) && detail::isOctalDigit(encoded[i + 3]))
        {
            decoded += static_cast<char>((encoded[i + 1] - '0') * 64 + (encoded[i + 2] - '0') * 8 + (encoded[i + 3] - '0'));
            i += 3;
        }
        else
        {
            decoded += encoded[i];
        }
    }
    return decoded;
}

struct MountInfo
{
    uint64_t id = 0;
    uint64_t parent_id = 0;
    /// `major:minor` of the filesystem.
    std::string device;
    /// The directory of the filesystem that is mounted, which differs from `/` for a bind mount.
    std::string root;
    std::string mount_point;
    std::string filesystem_type;
    /// The options of the filesystem, such as `upperdir=` of an overlay, without the unescaping of each option.
    std::string super_options;
};

/// Parses the contents of `/proc/self/mountinfo`.
inline std::vector<MountInfo> parseMountInfo(std::string_view mount_info)
{
    std::vector<MountInfo> mounts;
    std::vector<std::string_view> lines;
    splitInto<'\n'>(lines, mount_info);

    for (std::string_view line : lines)
    {
        if (!line.empty() && line.back() == '\r')
            line.remove_suffix(1);
        if (line.empty())
            continue;

        /// Format: mount_id parent_id major:minor root mount_point mount_options [optional...] - fstype source super_options
        std::istringstream in{std::string(line)};
        MountInfo mount;
        std::string root;
        std::string mount_point;
        std::string mount_options;
        if (!(in >> mount.id >> mount.parent_id >> mount.device >> root >> mount_point >> mount_options))
            continue;

        mount.root = decodeMountInfoPath(root);
        mount.mount_point = decodeMountInfoPath(mount_point);

        /// Skip optional fields until the `-` separator.
        std::string token;
        while (in >> token && token != "-")
        {
        }

        if (token == "-" && (in >> mount.filesystem_type))
        {
            std::string source;
            if (in >> source)
            {
                in >> std::ws;
                std::getline(in, mount.super_options);
            }
        }

        mounts.push_back(std::move(mount));
    }

    return mounts;
}

/// Every mount in `/proc/self/mountinfo`, or `std::nullopt` if the file cannot be opened.
inline std::optional<std::vector<MountInfo>> tryReadMountInfo()
{
#if defined(OS_LINUX)
    std::ifstream in("/proc/self/mountinfo");
    if (!in.is_open())
        return std::nullopt;

    std::string content((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    return parseMountInfo(content);
#else
    return std::nullopt;
#endif
}

/// Every mount in `/proc/self/mountinfo`. Throws if the file cannot be opened.
inline std::vector<MountInfo> readMountInfo()
{
    if (auto mounts = tryReadMountInfo())
        return std::move(*mounts);
    throw std::runtime_error("Cannot open /proc/self/mountinfo");
}

}
