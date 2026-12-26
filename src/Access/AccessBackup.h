#pragma once

#include <Common/Logger.h>
#include <Core/UUID.h>
#include <unordered_map>


namespace DB
{
class AccessControl;
enum class AccessEntityType : uint8_t;
struct IAccessEntity;
using AccessEntityPtr = std::shared_ptr<const IAccessEntity>;
class AccessRights;
class IAccessStorage;
class IBackup;
using BackupPtr = std::shared_ptr<const IBackup>;
class IBackupEntry;
using BackupEntryPtr = std::shared_ptr<const IBackupEntry>;
struct RestoreSettings;
enum class RestoreAccessCreationMode : uint8_t;


/// Makes a backup entry for of a set of access entities.
std::pair<String, BackupEntryPtr> makeBackupEntryForAccessEntities(
    const std::vector<UUID> & entities_ids,
    const std::unordered_map<UUID, AccessEntityPtr> & all_entities,
    bool write_dependents,
    const String & data_path_in_backup);

struct AccessEntitiesToRestore
{
    /// Access entities loaded from backup with new randomly generated UUIDs.
    std::vector<std::pair<UUID /* new_id */, AccessEntityPtr /* new_entity */>> new_entities;

    /// Dependents are access entities which exist already and they should be updated after restoring.
    /// For example, if there were a role granted to a user: `CREATE USER user1; CREATE ROLE role1; GRANT role1 TO user1`,
    /// and we're restoring only role `role1` because user `user1` already exists,
    /// then user `user1` should be modified after restoring role `role1` to add this grant `GRANT role1 TO user1`.
    struct Dependent
    {
        /// UUID of an existing access entities.
        UUID existing_id;

        /// Source access entity from backup to copy dependencies from.
        AccessEntityPtr source;
    };
    using Dependents = std::vector<Dependent>;
    Dependents dependents;
};

/// Restores access entities from a backup.
void restoreAccessEntitiesFromBackup(
    IAccessStorage & access_storage,
    const AccessEntitiesToRestore & entities_to_restore,
    const RestoreSettings & restore_settings);

/// Returns the access required to update the dependents of `entities_to_restore`,
/// and adds the entities which are granted roles that way to `role_grantees`.
[[nodiscard]] AccessRights getRequiredAccessToUpdateDependents(
    const AccessEntitiesToRestore & entities_to_restore,
    const AccessControl & access_control,
    std::vector<std::pair<UUID, AccessEntityPtr>> & role_grantees);


/// Loads access entities from a backup and prepares them for insertion into an access storage.
class AccessRestorerFromBackup
{
public:
    AccessRestorerFromBackup(const BackupPtr & backup_, const RestoreSettings & restore_settings_);
    ~AccessRestorerFromBackup();

    /// Adds a data path to loads access entities from.
    void addDataPath(const String & data_path_in_backup);

    /// Loads access entities from the backup.
    void loadFromBackup();

    /// Returns the access required to restore the loaded entities.
    /// `loadFromBackup` must be called first.
    [[nodiscard]] AccessRights getRequiredAccess() const;

    /// Like getRequiredAccessToUpdateDependents(), for any entity of the backup which may exist on a host of `RESTORE ON CLUSTER`.
    /// `loadFromBackup` must be called first.
    [[nodiscard]] AccessRights getRequiredAccessToUpdateAnyDependent(
        const AccessControl & access_control, std::vector<std::pair<UUID, AccessEntityPtr>> & role_grantees) const;

    /// Generates random IDs for access entities we're restoring to insert them into an access storage;
    /// and finds IDs of existing access entities which are used as dependencies.
    void generateRandomIDsAndResolveDependencies(const AccessControl & access_control);

    /// Returns access entities loaded from backup and prepared for insertion into an access storage.
    /// Both functions loadFromBackup() and generateRandomIDsAndResolveDependencies() must be called before that.
    [[nodiscard]] AccessEntitiesToRestore getEntitiesToRestore(const String & data_path_in_backup) const;

    /// Returns every access entity selected from the backup, including the ones not restored because they exist,
    /// with dependencies resolved. generateRandomIDsAndResolveDependencies() must be called before that.
    [[nodiscard]] std::vector<std::pair<UUID, AccessEntityPtr>> getEntitiesFromBackup() const;

    /// Returns a copy which resolves without throwing on existing or missing entities. Call after loadFromBackup(), before resolving.
    [[nodiscard]] AccessRestorerFromBackup makeCopyForChecking() const;

private:
    AccessRestorerFromBackup(
        const AccessRestorerFromBackup & src, RestoreAccessCreationMode creation_mode_, bool skip_unresolved_dependencies_);

    const BackupPtr backup;
    const RestoreAccessCreationMode creation_mode;
    const bool skip_unresolved_dependencies;
    const bool update_dependents;
    const bool restore_with_current_grants;
    const LoggerPtr log;

    /// Whether loadFromBackup() finished.
    bool loaded = false;

    /// Whether generateRandomIDsAndResolveDependencies() finished.
    bool ids_assigned = false;

    Strings data_paths_in_backup;
    String data_path_with_entities_to_restore;

    /// Information about an access entity loaded from the backup.
    struct EntityInfo
    {
        UUID id;
        String name;
        AccessEntityType type;

        AccessEntityPtr entity = nullptr; /// Can be nullptr if `restore=false`.

        /// Index in `data_paths_in_backup`.
        size_t data_path_index = 0;

        /// Whether we're going to restore this entity.
        /// For example,
        /// in case of `RESTORE TABLE system.roles` this flag is true for all the roles loaded from the backup, and
        /// in case of `RESTORE ALL` this flag is always true.
        bool restore = false;

        /// Whether this entity info was added as a dependency of another entity which we're going to restore.
        /// For example, if we're going to restore the following user: `CREATE USER user1 DEFAULT ROLE role1, role2 SETTINGS PROFILE profile1, profile2`
        /// then `restore=true` for `user1` and `is_dependency=true` for `role1`, `role2`, `profile1`, `profile2`.
        /// Flags `restore` and `is_dependency` both can be set at the same time.
        bool is_dependency = false;

        /// Whether this entity info is a dependent of another entity which we're going to restore.
        /// For example, if we're going to restore role `role1` and there is also the following user stored in the backup:
        /// `CREATE USER user1 DEFAULT ROLE role1`, then `is_dependent=true` for `user1`.
        /// This flags is set by generateRandomIDsAndResolveDependencies().
        bool is_dependent = false;

        /// Whether this entity was loaded to be restored but is not restored because it exists already.
        /// This flag is set by generateRandomIDsAndResolveDependencies().
        bool exists = false;

        /// New UUID for this entity - either randomly generated or copied from an existing entity.
        /// This UUID is assigned by generateRandomIDsAndResolveDependencies().
        std::optional<UUID> new_id = std::nullopt;
    };

    std::unordered_map<UUID, EntityInfo> entity_infos;
};

}
