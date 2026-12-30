#pragma once

#include <Access/MemoryAccessStorage.h>
#include <Access/UsersConfigParser.h>
#include <Common/ZooKeeper/Common.h>


namespace Poco::Util
{
    class AbstractConfiguration;
}


namespace DB
{
class AccessControl;
class ConfigReloader;

/// Implementation of IAccessStorage which loads all from users.xml periodically.
/// Should be initialized after disk storage was added to AccessControl so that roles can be
/// referenced in users.xml grants.
class UsersConfigAccessStorage : public IAccessStorage
{
public:
    static constexpr char STORAGE_TYPE[] = "users_xml";

    UsersConfigAccessStorage(const String & storage_name_, AccessControl & access_control_, bool allow_backup_);
    ~UsersConfigAccessStorage() override;

    const char * getStorageType() const override { return STORAGE_TYPE; }
    String getStorageParamsJSON() const override;
    bool isReadOnly() const override { return true; }

    String getPath() const;
    bool isPathEqual(const String & path_) const;

    void setConfig(const Poco::Util::AbstractConfiguration & config);
    void load(const String & users_config_path,
              const String & include_from_path = {},
              const String & preprocessed_dir = {},
              const zkutil::GetZooKeeper & get_zookeeper_function = {});

    void startPeriodicReloading() override;
    void stopPeriodicReloading() override;
    void reload(ReloadMode reload_mode) override;

    [[nodiscard]] size_t getGranteeCountHint() const override { return memory_storage.getGranteeCountHint(); }

    bool exists(const UUID & id) const override;

    bool isBackupAllowed() const override { return backup_allowed; }

    /// Throws `ACCESS_ENTITY_ALREADY_EXISTS` if a role, quota, or settings profile with a dot in its name
    /// from this storage has the same name as an entity of the same type in another storage of `access_control`.
    /// Such entities used to be stored under the escaped names (e.g. `my\.role`), so they did not collide with
    /// the entities with the natural dotted names in other storages. Now the same name would silently resolve
    /// to the entity in the first storage, which can change the granted privileges, settings, or quotas.
    void checkNoDottedNameCollisionsWithOtherStorages() const;

private:
    void parseFromConfig(const Poco::Util::AbstractConfiguration & config);
    void checkNoDottedNameCollisionsWithOtherStorages(const std::vector<std::pair<UUID, AccessEntityPtr>> & entities) const;
    std::optional<UUID> findImpl(AccessEntityType type, const String & name) const override;
    std::vector<UUID> findAllImpl(AccessEntityType type) const override;
    AccessEntityPtr readImpl(const UUID & id, bool throw_if_not_exists) const override;
    std::optional<std::pair<String, AccessEntityType>> readNameWithTypeImpl(const UUID & id, bool throw_if_not_exists) const override;

    AccessControl & access_control;
    MemoryAccessStorage memory_storage;
    String path;
    std::unique_ptr<ConfigReloader> config_reloader;
    bool backup_allowed = false;
    mutable std::mutex load_mutex;
};
}
