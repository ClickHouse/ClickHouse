#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageFactory.h>
#include <Disks/DiskLocal.h>
#include <Disks/DiskRoot.h>
#include <Disks/DiskSelector.h>
#include <Disks/getUnderlyingDisk.h>

#include <IO/WriteHelpers.h>
#include <Common/StringUtils.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <Common/quoteString.h>
#include <Common/logger_useful.h>
#include <Interpreters/Context.h>

#include <algorithm>
#include <filesystem>


namespace DB
{

bool isDiskObjectStorageType(std::string_view type);

namespace ErrorCodes
{
    extern const int EXCESSIVE_ELEMENT_IN_CONFIG;
    extern const int UNKNOWN_DISK;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}

void DiskSelector::assertInitialized() const
{
    if (!is_initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "DiskSelector not initialized");
}

namespace
{

/// A disk that may write to its storage, so another disk must not work with the same storage, as in `recordDisk`.
bool isWritableDisk(const DiskPtr & disk)
{
    return !disk->isReadOnly() && !disk->isWriteOnce();
}

/// Whether a disk described by the configuration at `config_prefix`, of a type registered in `registerDiskObjectStorage`,
/// gets `local` metadata: the rule of `registerDiskObjectStorage` and `MetadataStorageFactory::getCompatibilityMetadataTypeHint`.
bool hasLocalMetadata(const Poco::Util::AbstractConfiguration & config, const String & config_prefix, const String & disk_type)
{
    if (config.has(config_prefix + ".metadata_type"))
        return config.getString(config_prefix + ".metadata_type") == "local";

    if (disk_type.contains("with_keeper") || disk_type.contains("plain"))
        return false;

    const auto object_storage_type = disk_type == "object_storage"
        ? config.getString(config_prefix + ".object_storage_type", "")
        : disk_type;
    return object_storage_type != "web";
}

}

bool DiskSelector::areDisksOverlapping(const DiskPtr & disk, const DiskPtr & other_disk)
{
    if (!isWritableDisk(disk) || !isWritableDisk(other_disk))
        return false;

    /// The same rule as in `recordDisk`: layers over one disk are the same disk.
    const auto root = getDiskRoot(disk);
    return root && getDiskRoot(other_disk) == root && getUnderlyingDisk(other_disk) != getUnderlyingDisk(disk);
}

std::vector<String> DiskSelector::findDisksOverlappingNewDisk(
    const String & disk_name,
    const Poco::Util::AbstractConfiguration & config,
    const String & config_prefix,
    ContextPtr context,
    bool run_local_paths_check,
    RemoteHostFilterCheck remote_host_filter_check,
    const std::vector<std::pair<String, DiskPtr>> & disks)
{
    std::vector<String> result;

    if (!std::ranges::any_of(disks, [](const auto & name_and_disk) { return isWritableDisk(name_and_disk.second); }))
        return result;

    /// A read-only disk cannot overwrite the files of another disk, as in `areDisksOverlapping`.
    if (config.getBool(config_prefix + ".read_only", false) || config.getBool(config_prefix + ".readonly", false))
        return result;

    auto add_disks_with_root = [&](const DiskRoot & root)
    {
        for (const auto & [other_disk_name, other_disk] : disks)
        {
            if (isWritableDisk(other_disk)
                && getDiskRoot(other_disk) == root
                && std::ranges::find(result, other_disk_name) == result.end())
                result.push_back(other_disk_name);
        }
    };

    const auto disk_type = config.getString(config_prefix + ".type", "local");

    /// The roots of a `local` disk and of a disk with `local` metadata are local directories, known from the configuration.
    if (disk_type == "local")
    {
        if (const auto path = config.getString(config_prefix + ".path", ""); !path.empty())
            add_disks_with_root(getLocalDirectoryRoot(path));
        return result;
    }

    /// The disk types registered in `registerDiskObjectStorage`, and the rule it uses to choose `plain_rewritable` metadata.
    if (!isDiskObjectStorageType(disk_type))
        return result;

    if (hasLocalMetadata(config, config_prefix, disk_type))
    {
        /// The same default as in `registerMetadataStorageFromDisk`.
        const auto metadata_path = config.getString(config_prefix + ".metadata_path",
            (std::filesystem::path(context->getPath()) / "disks" / disk_name / "").string());
        add_disks_with_root(getLocalDirectoryRoot(metadata_path));
        return result;
    }

    if (config.has(config_prefix + ".metadata_type"))
    {
        if (config.getString(config_prefix + ".metadata_type") != "plain_rewritable")
            return result;
    }
    else if (!disk_type.contains("plain") || !disk_type.contains("rewritable"))
    {
        return result;
    }

    Strings object_storage_config_prefixes;
    if (config.has(config_prefix + ".locations"))
    {
        Poco::Util::AbstractConfiguration::Keys locations;
        config.keys(config_prefix + ".locations", locations);
        for (const auto & location : locations)
            object_storage_config_prefixes.push_back(config_prefix + ".locations." + location);
    }
    else
    {
        object_storage_config_prefixes.push_back(config_prefix);
    }

    for (const auto & object_storage_config_prefix : object_storage_config_prefixes)
    {
        const auto object_storage = ObjectStorageFactory::instance().create(
            disk_name, config, object_storage_config_prefix, context, /* run_access_check = */ false, run_local_paths_check,
            remote_host_filter_check);

        if (object_storage->isReadOnly())
            continue;

        /// The new disk has no layers yet, so its root is the root of its object storage.
        add_disks_with_root(getPlainObjectStorageRoot(object_storage));
    }

    return result;
}

void DiskSelector::recordDisk(const std::string & disk_name, DiskPtr disk)
{
    const auto root = getDiskRoot(disk);
    if (root && !disk->isReadOnly() && !disk->isWriteOnce())
    {
        const auto underlying_disk = getUnderlyingDisk(disk);
        for (const auto & [saved_disk_name, saved_disk] : disks)
        {
            if (saved_disk->isReadOnly() || saved_disk->isWriteOnce())
                continue;

            if (getDiskRoot(saved_disk) == root && getUnderlyingDisk(saved_disk) != underlying_disk)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Disks {} and {} store data in the same place ({})",
                    backQuote(saved_disk_name), backQuote(disk_name), root->path);
        }
    }

    const auto [_, inserted] = disks.emplace(disk_name, std::move(disk));
    if (!inserted)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Disk with name `{}` is already in disks map", disk_name);
}

void DiskSelector::initialize(
    const Poco::Util::AbstractConfiguration & config, const String & config_prefix, ContextPtr context, DiskValidator disk_validator)
try
{
    auto component_guard = Coordination::setCurrentComponent("DiskSelector::initialize");
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(config_prefix, keys);

    auto & factory = DiskFactory::instance();

    bool has_default_disk = false;
    bool has_local_disk = false;
    for (const auto & disk_name : keys)
    {
        if (!std::all_of(disk_name.begin(), disk_name.end(), isWordCharASCII))
            throw Exception(ErrorCodes::EXCESSIVE_ELEMENT_IN_CONFIG, "Disk name can contain only alphanumeric and '_' ({})", disk_name);

        if (disk_name == DEFAULT_DISK_NAME)
            has_default_disk = true;

        if (disk_name == LOCAL_DISK_NAME)
            has_local_disk = true;

        const auto disk_config_prefix = config_prefix + "." + disk_name;

        if (disk_validator && !disk_validator(config, disk_config_prefix, disk_name))
            continue;
        auto created_disk
            = factory.create(disk_name, config, disk_config_prefix, context, disks, /*attach*/ false, /*custom_disk*/ false, skip_types);
        if (created_disk.get())
        {
            recordDisk(disk_name, std::move(created_disk));
        }
    }
    if (!has_default_disk)
    {
        auto tracked_config = DiskFactory::trackImplicitLocalDisk(DEFAULT_DISK_NAME, config, config_prefix + "." + DEFAULT_DISK_NAME, context);
        auto default_disk = std::make_shared<DiskLocal>(DEFAULT_DISK_NAME, context->getPath(), 0, context, config, config_prefix);
        default_disk->keepConfigurationAlive(tracked_config);
        default_disk->startup(/* skip_access_check */ true);
        recordDisk(DEFAULT_DISK_NAME, std::move(default_disk));
    }

    if (!has_local_disk && (context->getApplicationType() == Context::ApplicationType::DISKS))
    {
        throw_away_local_on_update = true;
        recordDisk(LOCAL_DISK_NAME, std::make_shared<DiskLocal>(LOCAL_DISK_NAME, "/", 0, context, config, config_prefix));
    }
    is_initialized = true;
}
catch (...)
{
    for (const auto & [name, disk] : disks)
        disk->shutdown();
    throw;
}

DiskSelectorPtr DiskSelector::updateFromConfig(
    const Poco::Util::AbstractConfiguration & config,
    const String & config_prefix,
    ContextPtr context,
    const std::vector<std::pair<String, DiskPtr>> & retiring_disks) const
{
    assertInitialized();

    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(config_prefix, keys);

    auto & factory = DiskFactory::instance();

    std::shared_ptr<DiskSelector> result = std::make_shared<DiskSelector>(*this);

    constexpr auto default_disk_name = "default";
    constexpr auto local_disk_name = "local";
    DisksMap old_disks_minus_new_disks(result->getDisksMap());

    for (const auto & disk_name : keys)
    {
        if (!std::all_of(disk_name.begin(), disk_name.end(), isWordCharASCII))
            throw Exception(ErrorCodes::EXCESSIVE_ELEMENT_IN_CONFIG, "Disk name can contain only alphanumeric and '_' ({})", disk_name);

        auto disk_config_prefix = config_prefix + "." + disk_name;
        if (!result->getDisksMap().contains(disk_name))
        {
            /// A custom disk of the same name that is not used anymore but is not shut down yet may still work with
            /// the state that a disk claims by its name alone, e.g. the local metadata directory `disks/<name>/`.
            for (const auto & [retiring_disk_name, retiring_disk] : retiring_disks)
            {
                if (retiring_disk_name == disk_name)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot create the disk '{}' from the configuration yet: a custom disk with the same name "
                        "is not used by any table or database anymore, but it is not shut down yet. "
                        "Reload the configuration again later",
                        disk_name);
            }

            /// `addToDiskMap` checks the new disk only against the disks of the selector, after it is created.
            if (!skip_types.contains(config.getString(disk_config_prefix + ".type", "local")))
            {
                const auto overlapping_disk_names = findDisksOverlappingNewDisk(
                    disk_name, config, disk_config_prefix, context, /* run_local_paths_check = */ false, RemoteHostFilterCheck::None,
                    retiring_disks);
                if (!overlapping_disk_names.empty())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Cannot create the disk '{}' from the configuration yet: the disk '{}' stores data in the same place, "
                        "it is not used by any table or database anymore, but it is not shut down yet. "
                        "Reload the configuration again later",
                        disk_name, overlapping_disk_names.front());
            }

            auto created_disk = factory.create(
                disk_name, config, disk_config_prefix, context, result->getDisksMap(), /*attach*/ false, /*custom_disk*/ false, skip_types);
            if (created_disk)
            {
                result->addToDiskMap(disk_name, created_disk);
            }
        }
        else
        {
            auto disk = old_disks_minus_new_disks[disk_name];

            factory.applyNewSettings(disk, disk_name, config, disk_config_prefix, context, result->getDisksMap());

            old_disks_minus_new_disks.erase(disk_name);
        }
    }

    old_disks_minus_new_disks.erase(default_disk_name);
    if (throw_away_local_on_update)
    {
        old_disks_minus_new_disks.erase(local_disk_name);
    }

    if (!old_disks_minus_new_disks.empty())
    {
        WriteBufferFromOwnString warning;
        if (old_disks_minus_new_disks.size() == 1)
            writeString("Disk ", warning);
        else
            writeString("Disks ", warning);

        int num_disks_removed_from_config = 0;
        for (const auto & [name, disk] : old_disks_minus_new_disks)
        {
            /// Custom disks are not present in config.
            if (disk->isCustomDisk())
                continue;

            if (num_disks_removed_from_config > 0)
                writeString(", ", warning);
            ++num_disks_removed_from_config;

            writeBackQuotedString(name, warning);
        }

        if (num_disks_removed_from_config > 0)
        {
            LOG_WARNING(
                getLogger("DiskSelector"),
                "{} disappeared from configuration, this change will be applied after restart of ClickHouse",
                warning.str());
        }
    }

    return result;
}

DiskPtr DiskSelector::tryGet(const String & name) const
{
    assertInitialized();
    auto it = disks.find(name);
    if (it == disks.end())
        return nullptr;
    return it->second;
}

DiskPtr DiskSelector::get(const String & name) const
{
    auto disk = tryGet(name);
    if (!disk)
        throw Exception(ErrorCodes::UNKNOWN_DISK, "Unknown disk {}", name);
    return disk;
}

const DisksMap & DiskSelector::getDisksMap() const
{
    assertInitialized();
    return disks;
}

void DiskSelector::addToDiskMap(const String & name, DiskPtr disk)
{
    assertInitialized();
    recordDisk(name, disk);
}

void DiskSelector::removeFromDiskMap(const String & name)
{
    assertInitialized();
    disks.erase(name);
}

void DiskSelector::shutdown()
{
    assertInitialized();
    for (auto & e : disks)
        e.second->shutdown();
}

}
