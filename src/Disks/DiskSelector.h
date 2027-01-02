#pragma once

#include <Disks/DiskFactory.h>
#include <Disks/IDisk.h>

#include <map>
#include <vector>

namespace Poco::Util
{
    class AbstractConfiguration;
};

namespace DB
{

class DiskSelector;
enum class RemoteHostFilterCheck : uint8_t;
using DiskSelectorPtr = std::shared_ptr<const DiskSelector>;

/// Parse .xml configuration and store information about disks
/// Mostly used for introspection.
class DiskSelector
{
public:
    static constexpr auto TMP_INTERNAL_DISK_PREFIX = "__tmp_internal_";

    explicit DiskSelector(std::unordered_set<String> skip_types_ = {}) : skip_types(std::move(skip_types_)) { }
    DiskSelector(const DiskSelector & from) = default;

    using DiskValidator = std::function<bool(const Poco::Util::AbstractConfiguration & config, const String & disk_config_prefix, const String & disk_name)>;
    void initialize(const Poco::Util::AbstractConfiguration & config, const String & config_prefix, ContextPtr context, DiskValidator disk_validator = {});

    /// `retiring_disks` are the custom disks that are not in the selector anymore but are not shut down yet, see
    /// `findDisksOverlappingNewDisk`. A new disk overlapping one of them is not created.
    [[nodiscard]] DiskSelectorPtr updateFromConfig(
        const Poco::Util::AbstractConfiguration & config,
        const String & config_prefix,
        ContextPtr context,
        const std::vector<std::pair<String, DiskPtr>> & retiring_disks = {}) const;

    /// Get disk by name
    [[nodiscard]] DiskPtr get(const String & name) const;

    [[nodiscard]] DiskPtr tryGet(const String & name) const;

    /// Get all disks with names
    [[nodiscard]] const DisksMap & getDisksMap() const;

    void addToDiskMap(const String & name, DiskPtr disk);

    /// Only for disks defined inline with `disk(...)`: they are removed as soon as the last table
    /// or database using them is gone. Disks from the configuration stay until the server stops.
    void removeFromDiskMap(const String & name);

    void shutdown();

    inline static const String DEFAULT_DISK_NAME = "default";
    inline static const String LOCAL_DISK_NAME = "local";

    /// Whether `disk` and `other_disk` are different writable disks with the same root (see `getDiskRoot`), as checked for
    /// the disks of the selector in `recordDisk`. Two such disks would overwrite the files of each other: the metadata of a
    /// `plain_rewritable` disk, or the local metadata directory of a disk with `local` metadata (with its queue of blobs to remove).
    static bool areDisksOverlapping(const DiskPtr & disk, const DiskPtr & other_disk);

    /// The names of the disks in `disks` that a disk not created yet, described by the configuration at `config_prefix`,
    /// would overlap with, as in `areDisksOverlapping`. The check has to be done before the disk is created: its constructor
    /// may already write to its storage (a `plain_rewritable` metadata storage loads its metadata there, a `local` metadata
    /// storage loads and may rewrite its queue of blobs to remove). The root of a `local` disk and of a disk with `local`
    /// metadata is known from the configuration. For a disk that may get `plain_rewritable` metadata, only its object
    /// storages are created here (they do not write anything), and only if some disk in `disks` is writable. A read-only
    /// new disk (the `read_only` setting) or object storage overlaps nothing, because it cannot overwrite the files of
    /// another disk. `run_local_paths_check` and `remote_host_filter_check` are as for the creation of the disk itself.
    static std::vector<String> findDisksOverlappingNewDisk(
        const String & disk_name,
        const Poco::Util::AbstractConfiguration & config,
        const String & config_prefix,
        ContextPtr context,
        bool run_local_paths_check,
        RemoteHostFilterCheck remote_host_filter_check,
        const std::vector<std::pair<String, DiskPtr>> & disks);

private:
    DisksMap disks;
    bool is_initialized = false;

    void assertInitialized() const;
    void recordDisk(const std::string & disk_name, DiskPtr disk);

    const std::unordered_set<String> skip_types;

    bool throw_away_local_on_update = false;
};

}
