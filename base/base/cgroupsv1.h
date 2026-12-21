#pragma once

#include <base/MountInfo.h>
#include <base/find_symbols.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace detail
{

inline std::vector<std::string> parseMemoryCgroupV1Paths(std::string_view proc_self_cgroup)
{
    /// Format: hierarchy-ID:controller-list:cgroup-path.
    /// The v2 entry has an empty controller list (`0::/`) and is skipped here.
    std::vector<std::string> memory_cgroup_paths;
    std::vector<std::string_view> lines;
    splitInto<'\n'>(lines, proc_self_cgroup);

    for (std::string_view line : lines)
    {
        if (!line.empty() && line.back() == '\r')
            line.remove_suffix(1);

        std::istringstream line_stream{std::string(line)};
        std::string hierarchy_id;
        std::string controllers_str;
        std::string cgroup_path;
        if (!std::getline(line_stream, hierarchy_id, ':')
            || !std::getline(line_stream, controllers_str, ':')
            || !std::getline(line_stream, cgroup_path))
            continue;

        std::vector<std::string_view> controllers;
        splitInto<','>(controllers, controllers_str);
        if (std::ranges::contains(controllers, std::string_view{"memory"}))
            memory_cgroup_paths.push_back(std::move(cgroup_path));
    }

    return memory_cgroup_paths;
}

inline std::filesystem::path normalizeAbsoluteCgroupPath(std::string_view raw)
{
    std::filesystem::path path = std::filesystem::path(raw).lexically_normal();
    if (!path.has_filename() && path != path.root_path())
        path = path.parent_path();
    return path;
}

}

/// Resolve the process's cgroup v1 memory directory, accounting for bind mounts.
/// An ancestor's `memory.stat` cannot be used because `rss` excludes descendants.
inline std::optional<std::string> resolveCgroupsV1MemoryPath(
    std::string_view proc_self_cgroup,
    const std::vector<DB::MountInfo> & mounts,
    std::string_view required_file = "memory.stat")
{
    const auto memory_cgroup_paths = detail::parseMemoryCgroupV1Paths(proc_self_cgroup);
    if (memory_cgroup_paths.empty())
        return std::nullopt;

    for (const auto & mount : mounts)
    {
        if (mount.filesystem_type != "cgroup")
            continue;

        std::vector<std::string_view> super_options;
        splitInto<','>(super_options, mount.super_options);
        if (!std::ranges::contains(super_options, std::string_view{"memory"}))
            continue;

        const std::filesystem::path mount_root = detail::normalizeAbsoluteCgroupPath(mount.root);
        const std::filesystem::path mount_point = detail::normalizeAbsoluteCgroupPath(mount.mount_point);
        if (!mount_root.is_absolute() || !mount_point.is_absolute())
            continue;

        for (const auto & raw_cgroup_path : memory_cgroup_paths)
        {
            const std::filesystem::path cgroup_path = detail::normalizeAbsoluteCgroupPath(raw_cgroup_path);
            if (!cgroup_path.is_absolute())
                continue;

            /// The process's cgroup must be equal to or inside this mount's root;
            /// otherwise this mount cannot address it.
            const std::filesystem::path relative = cgroup_path.lexically_relative(mount_root);
            if (relative.empty() || *relative.begin() == "..")
                continue;

            const std::filesystem::path candidate
                = (relative == ".") ? mount_point : (mount_point / relative).lexically_normal();

            std::error_code ec;
            if (std::filesystem::exists(candidate / required_file, ec))
                return candidate.string();
        }
    }

    return std::nullopt;
}

inline std::optional<std::string> resolveCgroupsV1MemoryPath(
    std::string_view proc_self_cgroup,
    std::string_view proc_self_mountinfo,
    std::string_view required_file = "memory.stat")
{
    return resolveCgroupsV1MemoryPath(proc_self_cgroup, DB::parseMountInfo(proc_self_mountinfo), required_file);
}

/// Returns the process's cgroup v1 memory directory if it contains `file_name`.
/// Returns `std::nullopt` if cgroup v1 memory controller is not in use or the file does not exist.
inline std::optional<std::string> getCgroupsV1MemoryPathContainingFile([[maybe_unused]] std::string_view file_name)
{
#if defined(OS_LINUX)
    std::ifstream cgroup_file("/proc/self/cgroup");
    if (!cgroup_file.is_open())
        return std::nullopt;

    std::string proc_self_cgroup((std::istreambuf_iterator<char>(cgroup_file)), std::istreambuf_iterator<char>());
    if (detail::parseMemoryCgroupV1Paths(proc_self_cgroup).empty())
        return std::nullopt;

    auto mounts = DB::tryReadMountInfo();
    if (!mounts)
        return std::nullopt;

    return resolveCgroupsV1MemoryPath(proc_self_cgroup, *mounts, file_name);
#else
    return std::nullopt;
#endif
}
