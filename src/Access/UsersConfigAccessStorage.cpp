#include <base/pathToString.h>
#include <Access/UsersConfigAccessStorage.h>
#include <Access/UsersConfigParser.h>
#include <Access/AccessControl.h>
#include <Access/AccessChangesNotifier.h>
#include <Common/Config/ConfigReloader.h>
#include <Common/ZooKeeper/ZooKeeperNodeCache.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <cstring>
#include <filesystem>


namespace DB
{
namespace ErrorCodes
{
    extern const int ACCESS_ENTITY_ALREADY_EXISTS;
}

UsersConfigAccessStorage::UsersConfigAccessStorage(const String & storage_name_, AccessControl & access_control_, bool allow_backup_)
    : IAccessStorage(storage_name_)
    , access_control(access_control_)
    , memory_storage(storage_name_, access_control.getChangesNotifier(), false)
    , backup_allowed(allow_backup_)
{
}

UsersConfigAccessStorage::~UsersConfigAccessStorage() = default;


String UsersConfigAccessStorage::getStorageParamsJSON() const
{
    std::lock_guard lock{load_mutex};
    Poco::JSON::Object json;
    if (!path.empty())
        json.set("path", path);
    std::ostringstream oss;     // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    oss.exceptions(std::ios::failbit);
    Poco::JSON::Stringifier::stringify(json, oss);
    return oss.str();
}

String UsersConfigAccessStorage::getPath() const
{
    std::lock_guard lock{load_mutex};
    return path;
}

bool UsersConfigAccessStorage::isPathEqual(const String & path_) const
{
    return getPath() == path_;
}

void UsersConfigAccessStorage::setConfig(const Poco::Util::AbstractConfiguration & config)
{
    std::lock_guard lock{load_mutex};
    path.clear();
    config_reloader.reset();
    parseFromConfig(config);
}

void UsersConfigAccessStorage::parseFromConfig(const Poco::Util::AbstractConfiguration & config)
{
    try
    {
        UsersConfigParser parser{access_control};
        auto allowed_profile_ids = UsersConfigParser::getAllowedIDs(config, "profiles", AccessEntityType::SETTINGS_PROFILE);
        auto role_ids_from_users_config = UsersConfigParser::getAllowedIDs(config, "roles", AccessEntityType::ROLE);

        std::vector<std::pair<UUID, AccessEntityPtr>> all_entities;

        for (const auto & entity : parser.parseUsers(config, allowed_profile_ids, role_ids_from_users_config))
            all_entities.emplace_back(UsersConfigParser::generateID(*entity), entity);

        for (const auto & entity : parser.parseQuotas(config))
            all_entities.emplace_back(UsersConfigParser::generateID(*entity), entity);

        for (const auto & entity : parser.parseRowPolicies(config))
            all_entities.emplace_back(UsersConfigParser::generateID(*entity), entity);

        for (const auto & entity : parser.parseSettingsProfiles(config, allowed_profile_ids))
            all_entities.emplace_back(UsersConfigParser::generateID(*entity), entity);

        for (const auto & entity : parser.parseRoles(config, role_ids_from_users_config))
            all_entities.emplace_back(UsersConfigParser::generateID(*entity), entity);

        checkNoDottedNameCollisionsWithOtherStorages(all_entities);

        memory_storage.setAll(all_entities);
    }
    catch (Exception & e)
    {
        e.addMessage(fmt::format("while loading {}", path.empty() ? "configuration" : ("configuration file " + quoteString(path))));
        throw;
    }
}

void UsersConfigAccessStorage::checkNoDottedNameCollisionsWithOtherStorages(
    const std::vector<std::pair<UUID, AccessEntityPtr>> & entities) const
{
    auto storages = access_control.getStorages();
    for (const auto & [id, entity] : entities)
    {
        auto type = entity->getType();
        if (type != AccessEntityType::ROLE && type != AccessEntityType::QUOTA && type != AccessEntityType::SETTINGS_PROFILE)
            continue;

        const String & name = entity->getName();
        if (!name.contains('.'))
            continue;

        for (const auto & storage : storages)
        {
            if (storage.get() == this)
                continue;

            if (storage->find(type, name))
                throw Exception(
                    ErrorCodes::ACCESS_ENTITY_ALREADY_EXISTS,
                    "{} from {} has the same name as {} in {}. "
                    "Rename one of them: they cannot be distinguished by name",
                    entity->formatTypeWithName(),
                    getStorageName(),
                    AccessEntityTypeInfo::get(type).formatEntityNameWithType(name),
                    storage->getStorageName());
        }
    }
}

void UsersConfigAccessStorage::checkNoDottedNameCollisionsWithOtherStorages() const
{
    std::vector<std::pair<UUID, AccessEntityPtr>> entities;
    for (auto type : {AccessEntityType::ROLE, AccessEntityType::QUOTA, AccessEntityType::SETTINGS_PROFILE})
    {
        for (const auto & id : memory_storage.findAll(type))
        {
            if (auto entity = memory_storage.tryRead(id))
                entities.emplace_back(id, entity);
        }
    }

    try
    {
        checkNoDottedNameCollisionsWithOtherStorages(entities);
    }
    catch (Exception & e)
    {
        e.addMessage(fmt::format("while loading {}", path.empty() ? "configuration" : ("configuration file " + quoteString(path))));
        throw;
    }
}

void UsersConfigAccessStorage::load(
    const String & users_config_path,
    const String & include_from_path,
    const String & preprocessed_dir,
    const zkutil::GetZooKeeper & get_zookeeper_function)
{
    std::lock_guard lock{load_mutex};
    path = pathToGenericString(pathFromString(users_config_path).lexically_normal());
    config_reloader.reset();
    auto zk_node_cache = std::make_unique<zkutil::ZooKeeperNodeCache>(get_zookeeper_function);
    config_reloader = std::make_unique<ConfigReloader>(
        users_config_path,
        VectorWithMemoryTracking<std::string>{include_from_path},
        preprocessed_dir,
        std::move(zk_node_cache),
        std::make_shared<Poco::Event>(),
        [&](Poco::AutoPtr<Poco::Util::AbstractConfiguration> new_config, bool /*initial_loading*/)
        {
            Settings::checkNoSettingNamesAtTopLevel(*new_config, users_config_path);
            parseFromConfig(*new_config);
            access_control.getChangesNotifier().sendNotifications();
        });
}

void UsersConfigAccessStorage::startPeriodicReloading()
{
    std::lock_guard lock{load_mutex};
    if (config_reloader)
        config_reloader->start();
}

void UsersConfigAccessStorage::stopPeriodicReloading()
{
    std::lock_guard lock{load_mutex};
    if (config_reloader)
        config_reloader->stop();
}

void UsersConfigAccessStorage::reload(ReloadMode /* reload_mode */)
{
    std::lock_guard lock{load_mutex};
    if (config_reloader)
        config_reloader->reload();
}

std::optional<UUID> UsersConfigAccessStorage::findImpl(AccessEntityType type, const String & name) const
{
    if (auto id = memory_storage.find(type, name))
        return id;

    /// Roles, quotas, and settings profiles from `users.xml` used to be stored under their old names
    /// (e.g. `my\.role`, see `UsersConfigParser::getLegacyName`), and now they are stored under the names themselves
    /// (`my.role`). The old name can still come from many places: server settings (`default_profile`, `system_profile`, etc.),
    /// queued `ON CLUSTER` tasks, role names sent by a server of an older version in a distributed query,
    /// `SET profile = ...`, and so on. To keep these references working, resolve the old name to the entity.
    if (type == AccessEntityType::ROLE || type == AccessEntityType::QUOTA || type == AccessEntityType::SETTINGS_PROFILE)
    {
        if (auto actual_name = UsersConfigParser::tryGetNameFromLegacyName(name))
            return memory_storage.find(type, *actual_name);
    }

    return {};
}


std::vector<UUID> UsersConfigAccessStorage::findAllImpl(AccessEntityType type) const
{
    return memory_storage.findAll(type);
}


bool UsersConfigAccessStorage::exists(const UUID & id) const
{
    return memory_storage.exists(id);
}


AccessEntityPtr UsersConfigAccessStorage::readImpl(const UUID & id, bool throw_if_not_exists) const
{
    return memory_storage.read(id, throw_if_not_exists);
}


std::optional<std::pair<String, AccessEntityType>> UsersConfigAccessStorage::readNameWithTypeImpl(const UUID & id, bool throw_if_not_exists) const
{
    return memory_storage.readNameWithType(id, throw_if_not_exists);
}

}
