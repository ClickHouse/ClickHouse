#include <Disks/DiskObjectStorage/Replication/ClusterConfiguration.h>
#include <Disks/DiskObjectStorage/Replication/Location.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>

#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/UniqueLock.h>
#include <Common/logger_useful.h>

#include <fmt/ranges.h>

#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INVALID_CONFIG_PARAMETER;
}

namespace
{

void checkHasLocalLocation(const std::unordered_map<Location, LocationInfo> & locations, const std::string & disk_name)
{
    if (std::ranges::none_of(locations, [](const auto & location) { return location.second.local; }))
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "Disk `{}` has no local location: its section `locations` must contain a location with `local` set to true", disk_name);
}

}

ClusterConfiguration::ClusterConfiguration(const std::string & disk_name_, std::unordered_map<Location, LocationInfo> locations_)
    : disk_name(disk_name_)
    , log(getLogger(fmt::format("{}::ClusterConfiguration", disk_name)))
    , locations(std::move(locations_))
{
    checkHasLocalLocation(locations, disk_name);
    LOG_DEBUG(log, "Cluster Configuration: {}", locations | std::views::keys | std::ranges::to<std::vector<std::string>>());
}

void ClusterConfiguration::applyNewSettings(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix)
{
    UniqueLock guard(mutex);

    Locations updated_locations;
    config.keys(config_prefix + ".locations", updated_locations);

    LOG_INFO(log, "Applying new settings");
    auto new_locations = locations;
    for (const auto & location : updated_locations)
    {
        auto & info = new_locations.at(location);
        info.local = config.getBool(config_prefix + ".locations." + location + ".local");
        info.enabled = config.getBool(config_prefix + ".locations." + location + ".enabled");
        LOG_INFO(log, "Location '{}' - Local: {}, Enabled: {}", location, info.local, info.enabled);
    }

    checkHasLocalLocation(new_locations, disk_name);
    locations = std::move(new_locations);
}

std::unordered_map<Location, LocationInfo> ClusterConfiguration::getConfiguration() const
{
    SharedLockGuard guard(mutex);
    return locations;
}

bool ClusterConfiguration::areAllLocationsEnabled(const LocationSet & to_check) const
{
    SharedLockGuard guard(mutex);

    for (const auto & location : to_check)
        if (!locations.at(location).enabled)
            return false;

    return true;
}

bool ClusterConfiguration::isLocalLocationIn(const Locations & to_check) const
{
    SharedLockGuard guard(mutex);

    for (const auto & location : to_check)
        if (locations.at(location).local)
            return true;

    return false;
}

bool ClusterConfiguration::isLocationEnabled(const Location & to_check) const
{
    SharedLockGuard guard(mutex);
    return locations.at(to_check).enabled;
}

Locations ClusterConfiguration::findComplement(Locations redacted, bool use_only_enabled) const
{
    return findComplement(redacted | std::ranges::to<LocationSet>(), use_only_enabled);
}

Locations ClusterConfiguration::findComplement(const LocationSet & redacted, bool use_only_enabled) const
{
    SharedLockGuard guard(mutex);

    Locations result;
    for (const auto & [location, info] : locations)
        if (!redacted.contains(location))
            if (!use_only_enabled || info.enabled)
                result.push_back(location);

    return result;
}

Locations ClusterConfiguration::getEnabledLocations() const
{
    SharedLockGuard guard(mutex);

    Locations result;
    for (const auto & [location, info] : locations)
        if (info.enabled)
            result.push_back(location);

    return result;
}

Location ClusterConfiguration::getLocalLocation() const
{
    SharedLockGuard guard(mutex);

    for (const auto & [location, info] : locations)
        if (info.local)
            return location;

    throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no local location in cluster configuration");
}

}
