#pragma once

#include <base/MountInfo.h>
#include <base/find_symbols.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

struct CgroupsV1MemoryPath
{
    std::string path;
    std::string mount_point;
};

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

inline bool hasParentPathComponent(const std::filesystem::path & path)
{
    return std::ranges::contains(path, std::filesystem::path(".."));
}

/// Returns true when `raw` is a pure ancestor-relative cgroup namespace mount root
/// (`/..`, `/../..`, etc.). Unlike `/../other` (a sibling subtree), a pure `/..` mount
/// root is a strict ancestor of the process's cgroup namespace root, so its
/// `memory.limit_in_bytes` is a valid inherited upper bound on the process even though
/// its non-hierarchical `rss` must never be used.
inline bool isAncestorNamespaceRoot(std::string_view raw)
{
    const std::filesystem::path path(raw);
    if (!path.is_absolute())
        return false;

    bool has_parent_ref = false;
    for (const auto & component : path.relative_path())
    {
        if (component.empty() || component == ".")
            continue;
        if (component != "..")
            return false;
        has_parent_ref = true;
    }
    return has_parent_ref;
}

inline std::optional<std::filesystem::path> normalizeAbsoluteCgroupPath(std::string_view raw)
{
    const std::filesystem::path raw_path(raw);
    /// Reject `..` components before `lexically_normal`: in a cgroup namespace with an
    /// inherited mount, the kernel reports the outer mount root as `/..` (or `/../..`),
    /// which `lexically_normal` would otherwise clamp to `/` and mistake for the process's
    /// own cgroup directory.
    if (!raw_path.is_absolute() || hasParentPathComponent(raw_path))
        return std::nullopt;

    std::filesystem::path path = raw_path.lexically_normal();
    if (!path.has_filename() && path != path.root_path())
        path = path.parent_path();
    return path;
}

}

/// Resolve the process's cgroup v1 memory directory, accounting for bind mounts.
/// An ancestor's `memory.stat` cannot be used because `rss` excludes descendants.
inline std::optional<CgroupsV1MemoryPath> resolveCgroupsV1MemoryPath(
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

        const auto mount_root = detail::normalizeAbsoluteCgroupPath(mount.root);
        const auto mount_point = detail::normalizeAbsoluteCgroupPath(mount.mount_point);
        if (!mount_root || !mount_point)
            continue;

        for (const auto & raw_cgroup_path : memory_cgroup_paths)
        {
            const auto cgroup_path = detail::normalizeAbsoluteCgroupPath(raw_cgroup_path);
            if (!cgroup_path)
                continue;

            /// The process's cgroup must be equal to or inside this mount's root;
            /// otherwise this mount cannot address it.
            const std::filesystem::path relative = cgroup_path->lexically_relative(*mount_root);
            if (relative.empty() || *relative.begin() == "..")
                continue;

            const std::filesystem::path candidate
                = (relative == ".") ? *mount_point : (*mount_point / relative).lexically_normal();

            std::error_code ec;
            if (std::filesystem::exists(candidate / required_file, ec))
                return CgroupsV1MemoryPath{candidate.string(), mount_point->string()};
        }
    }

    return std::nullopt;
}

inline std::optional<CgroupsV1MemoryPath> resolveCgroupsV1MemoryPath(
    std::string_view proc_self_cgroup,
    std::string_view proc_self_mountinfo,
    std::string_view required_file = "memory.stat")
{
    return resolveCgroupsV1MemoryPath(proc_self_cgroup, DB::parseMountInfo(proc_self_mountinfo), required_file);
}

/// Returns the process's cgroup v1 memory directory and its mount point if it contains `file_name`.
/// Returns `std::nullopt` if cgroup v1 memory controller is not in use or the file does not exist.
inline std::optional<CgroupsV1MemoryPath> getCgroupsV1MemoryPathContainingFile([[maybe_unused]] std::string_view file_name)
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

/// Read the effective cgroup v1 memory limit for `resolved`, taking the minimum across
/// `memory.limit_in_bytes` from `resolved.path` up to `resolved.mount_point` as well as
/// `hierarchical_memory_limit` in `memory.stat` (which also reflects limits on ancestors
/// above a bind-mount root).
inline std::optional<uint64_t> readCgroupsV1EffectiveMemoryLimit(const CgroupsV1MemoryPath & resolved)
{
    std::optional<uint64_t> min_limit;
    auto update_min = [&](uint64_t value)
    {
        if (!min_limit || value < *min_limit)
            min_limit = value;
    };

    const std::filesystem::path mount_point = std::filesystem::path(resolved.mount_point).lexically_normal();
    std::filesystem::path current = std::filesystem::path(resolved.path).lexically_normal();

    while (true)
    {
        std::ifstream limit_file(current / "memory.limit_in_bytes");
        uint64_t limit = 0;
        if (limit_file >> limit)
            update_min(limit);

        if (current == mount_point)
            break;
        const std::filesystem::path parent = current.parent_path();
        if (parent == current)
            break;
        current = parent;
    }

    std::ifstream stat_file(std::filesystem::path(resolved.path) / "memory.stat");
    std::string key;
    uint64_t value = 0;
    while (stat_file >> key >> value)
    {
        if (key == "hierarchical_memory_limit")
        {
            update_min(value);
            break;
        }
    }

    return min_limit;
}

/// Resolve the effective cgroup v1 memory limit from `/proc/self/cgroup` and parsed
/// `/proc/self/mountinfo` entries.
///
/// Uses the resolved process cgroup directory (walking up to the mount point and checking
/// `hierarchical_memory_limit`) when addressable, and also checks pure ancestor-relative
/// cgroup-namespace mounts (`/..`, `/../..`) whose mount point is a strict ancestor of the
/// process's namespace root so inherited container caps are preserved.
inline std::optional<uint64_t> resolveCgroupsV1EffectiveMemoryLimit(
    std::string_view proc_self_cgroup,
    const std::vector<DB::MountInfo> & mounts)
{
    const auto memory_cgroup_paths = detail::parseMemoryCgroupV1Paths(proc_self_cgroup);
    if (memory_cgroup_paths.empty())
        return std::nullopt;

    std::optional<uint64_t> min_limit;
    auto update_min = [&](std::optional<uint64_t> candidate)
    {
        if (candidate && (!min_limit || *candidate < *min_limit))
            min_limit = *candidate;
    };

    if (auto resolved = resolveCgroupsV1MemoryPath(proc_self_cgroup, mounts, "memory.limit_in_bytes"))
        update_min(readCgroupsV1EffectiveMemoryLimit(*resolved));

    const bool any_in_namespace_cgroup = std::ranges::any_of(
        memory_cgroup_paths,
        [](const std::string & raw_path) { return detail::normalizeAbsoluteCgroupPath(raw_path).has_value(); });

    if (any_in_namespace_cgroup)
    {
        for (const auto & mount : mounts)
        {
            if (mount.filesystem_type != "cgroup")
                continue;

            std::vector<std::string_view> super_options;
            splitInto<','>(super_options, mount.super_options);
            if (!std::ranges::contains(super_options, std::string_view{"memory"}))
                continue;

            if (!detail::isAncestorNamespaceRoot(mount.root))
                continue;

            const auto mount_point = detail::normalizeAbsoluteCgroupPath(mount.mount_point);
            if (!mount_point)
                continue;

            update_min(readCgroupsV1EffectiveMemoryLimit(CgroupsV1MemoryPath{mount_point->string(), mount_point->string()}));
        }
    }

    return min_limit;
}

inline std::optional<uint64_t> resolveCgroupsV1EffectiveMemoryLimit(
    std::string_view proc_self_cgroup,
    std::string_view proc_self_mountinfo)
{
    return resolveCgroupsV1EffectiveMemoryLimit(proc_self_cgroup, DB::parseMountInfo(proc_self_mountinfo));
}

/// Returns the effective cgroup v1 memory limit for the current process, or `std::nullopt`
/// if cgroup v1 memory controller is not in use or no limit file can be read.
inline std::optional<uint64_t> getCgroupsV1EffectiveMemoryLimit()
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

    return resolveCgroupsV1EffectiveMemoryLimit(proc_self_cgroup, *mounts);
#else
    return std::nullopt;
#endif
}
