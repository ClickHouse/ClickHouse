#include <base/pathToString.h>
#include <Access/AccessBackup.h>
#include <Access/AccessControl.h>
#include <Access/AccessEntityIO.h>
#include <Access/AccessRights.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/User.h>
#include <Access/Role.h>
#include <Access/SettingsProfile.h>
#include <Access/RowPolicy.h>
#include <Access/Quota.h>
#include <Access/MaskingPolicy.h>
#include <Backups/BackupPathUtils.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupEntryFromMemory.h>
#include <Backups/IBackup.h>
#include <Backups/RestoreSettings.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <Poco/UUIDGenerator.h>
#include <base/insertAtEnd.h>

#include <boost/range/adaptor/map.hpp>
#include <boost/range/algorithm/copy.hpp>
#include <Core/UUID.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_RESTORE_TABLE;
    extern const int ACCESS_ENTITY_ALREADY_EXISTS;
    extern const int ACCESS_ENTITY_NOT_FOUND;
    extern const int LOGICAL_ERROR;
}


namespace
{
    /// Represents a list of access entities as they're stored in a backup.
    struct AccessEntitiesInBackup
    {
        std::unordered_map<UUID, AccessEntityPtr> entities;
        std::unordered_map<UUID, std::pair<String, AccessEntityType>> dependencies;
        std::unordered_map<UUID, AccessEntityPtr> dependents;

        [[nodiscard]] BackupEntryPtr toBackupEntry() const
        {
            WriteBufferFromOwnString buf;

            for (const auto & [id, entity] : entities)
            {
                writeText(id, buf);
                writeChar('\t', buf);
                writeText(entity->getTypeInfo().name, buf);
                writeChar('\t', buf);
                writeText(entity->getName(), buf);
                writeChar('\n', buf);
                writeText(serializeAccessEntity(*entity), buf);
                writeChar('\n', buf);
            }

            if (!dependencies.empty())
            {
                writeText("DEPENDENCIES\n", buf);
                for (const auto & [id, name_and_type] : dependencies)
                {
                    writeText(id, buf);
                    writeChar('\t', buf);
                    writeText(AccessEntityTypeInfo::get(name_and_type.second).name, buf);
                    writeChar('\t', buf);
                    writeText(name_and_type.first, buf);
                    writeChar('\n', buf);
                }
            }

            if (!dependents.empty())
            {
                if (!dependencies.empty())
                    writeText("\n", buf);
                writeText("DEPENDENTS\n", buf);
                for (const auto & [id, entity] : dependents)
                {
                    writeText(id, buf);
                    writeChar('\t', buf);
                    writeText(entity->getTypeInfo().name, buf);
                    writeChar('\t', buf);
                    writeText(entity->getName(), buf);
                    writeChar('\n', buf);
                    writeText(serializeAccessEntity(*entity), buf);
                    writeChar('\n', buf);
                }
            }

            return std::make_shared<BackupEntryFromMemory>(buf.str());
        }

        static AccessEntitiesInBackup fromBackupEntry(std::unique_ptr<ReadBuffer> buf, const String & file_path)
        {
            try
            {
                AccessEntitiesInBackup res;

                bool reading_dependencies = false;
                bool reading_dependents = false;

                while (!buf->eof())
                {
                    String line;
                    readStringUntilNewlineInto(line, *buf);
                    buf->ignore();

                    if (line == "DEPENDENCIES")
                    {
                        reading_dependencies = true;
                        reading_dependents = false;
                        continue;
                    }
                    if (line == "DEPENDENTS")
                    {
                        reading_dependents = true;
                        reading_dependencies = false;
                        continue;
                    }
                    if (line.empty())
                        continue;

                    size_t separator1 = line.find('\t');
                    size_t separator2 = line.find('\t', separator1 + 1);
                    if ((separator1 == String::npos) || (separator2 == String::npos))
                        throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "Separators not found in line {}", line);

                    UUID id = parse<UUID>(line.substr(0, separator1));
                    AccessEntityType type = AccessEntityTypeInfo::parseType(line.substr(separator1 + 1, separator2 - separator1 - 1));
                    String name = line.substr(separator2 + 1);

                    if (reading_dependencies)
                    {
                       res.dependencies.emplace(id, std::pair{name, type});
                    }
                    else
                    {
                        String queries;
                        while (!buf->eof())
                        {
                            String query;
                            readStringUntilNewlineInto(query, *buf);
                            buf->ignore();
                            if (query.empty())
                                break;
                            if (!queries.empty())
                                queries.append("\n");
                            queries.append(query);
                        }

                        AccessEntityPtr entity = deserializeAccessEntity(queries);

                        if (name != entity->getName())
                            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "Unexpected name {} is specified for {}", name, entity->formatTypeWithName());
                        if (type != entity->getType())
                            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "Unexpected type {} is specified for {}", AccessEntityTypeInfo::get(type).name, entity->formatTypeWithName());

                        if (reading_dependents)
                            res.dependents.emplace(id, entity);
                        else
                            res.entities.emplace(id, entity);
                    }
                }

                return res;
            }
            catch (Exception & e)
            {
                e.addMessage("While parsing " + file_path + " from backup");
                throw;
            }
        }
    };

    AccessRights getRequiredAccessToRestoreGrants(const AccessRights & access)
    {
        AccessRights required_access;
        for (const auto & element : access.getElements())
        {
            /// Restoring a grant requires `GRANT OPTION` even if the backed-up entity does not have it.
            if (element.is_partial_revoke && element.grant_option)
                continue;

            if (element.is_partial_revoke)
                required_access.revoke(element);
            else
                required_access.grantWithGrantOption(element);
        }
        return required_access;
    }

    /// Adds the access required to copy the dependencies on `restored_ids` into the existing `dependent`
    /// (see copyDependenciesFrom()): as `GRANT` for the granted roles, as `ALTER` for the rest.
    void addRequiredAccessToUpdateDependent(
        const AccessEntityPtr & dependent,
        const UUID & dependent_id,
        const std::unordered_set<UUID> & restored_ids,
        AccessRights & required_access,
        std::vector<std::pair<UUID, AccessEntityPtr>> & role_grantees)
    {
        if (!dependent->hasDependencies(restored_ids))
            return;

        switch (dependent->getType())
        {
            case User::TYPE:
            {
                const auto & user = typeid_cast<const User &>(*dependent);
                if (user.granted_roles.hasDependencies(restored_ids))
                {
                    required_access.grant(AccessType::ROLE_ADMIN);
                    role_grantees.emplace_back(dependent_id, dependent);
                }
                if (user.default_roles.hasDependencies(restored_ids) || user.grantees.hasDependencies(restored_ids)
                    || user.settings.hasDependencies(restored_ids))
                    required_access.grant(AccessType::ALTER_USER, user.getName());
                break;
            }
            case Role::TYPE:
            {
                const auto & role = typeid_cast<const Role &>(*dependent);
                if (role.granted_roles.hasDependencies(restored_ids))
                {
                    required_access.grant(AccessType::ROLE_ADMIN);
                    role_grantees.emplace_back(dependent_id, dependent);
                }
                if (role.settings.hasDependencies(restored_ids))
                    required_access.grant(AccessType::ALTER_ROLE, role.getName());
                break;
            }
            case SettingsProfile::TYPE:
                required_access.grant(AccessType::ALTER_SETTINGS_PROFILE);
                break;
            case RowPolicy::TYPE:
            {
                const auto & policy = typeid_cast<const RowPolicy &>(*dependent);
                required_access.grant(AccessType::ALTER_ROW_POLICY, policy.getDatabase(), policy.getTableName());
                break;
            }
            case Quota::TYPE:
                required_access.grant(AccessType::ALTER_QUOTA);
                break;
#if CLICKHOUSE_CLOUD
            case MaskingPolicy::TYPE:
                required_access.grant(AccessType::ALTER_MASKING_POLICY);
                break;
#endif
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown type: {}", toString(dependent->getType()));
        }
    }
}


std::pair<String, BackupEntryPtr> makeBackupEntryForAccessEntities(
    const std::vector<UUID> & entities_ids,
    const std::unordered_map<UUID, AccessEntityPtr> & all_entities,
    bool write_dependents,
    const String & data_path_in_backup)
{
    AccessEntitiesInBackup ab;

    std::unordered_set<UUID> entities_ids_set;
    for (const auto & id : entities_ids)
        entities_ids_set.emplace(id);

    for (const auto & id : entities_ids)
    {
        auto it = all_entities.find(id);
        if (it != all_entities.end())
        {
            AccessEntityPtr entity = it->second;
            ab.entities.emplace(id, entity);

            auto dependencies = entity->findDependencies();
            for (const auto & dependency_id : dependencies)
            {
                if (!entities_ids_set.contains(dependency_id))
                {
                    auto it_dependency = all_entities.find(dependency_id);
                    if (it_dependency != all_entities.end())
                    {
                        auto dependency_entity = it_dependency->second;
                        ab.dependencies.emplace(dependency_id, std::make_pair(dependency_entity->getName(), dependency_entity->getType()));
                    }
                }
            }
        }
    }

    if (write_dependents)
    {
        for (const auto & [id, possible_dependent] : all_entities)
        {
            if (!entities_ids_set.contains(id) && possible_dependent->hasDependencies(entities_ids_set))
            {
                auto dependent = possible_dependent->clone();
                dependent->clearAllExceptDependencies();
                ab.dependents.emplace(id, dependent);
            }
        }
    }

    String filename = fmt::format("access-{}.txt", UUIDHelpers::generateV4());
    String file_path_in_backup = joinBackupPath(data_path_in_backup, filename);
    return {file_path_in_backup, ab.toBackupEntry()};
}


AccessRestorerFromBackup::AccessRestorerFromBackup(
    const BackupPtr & backup_, const RestoreSettings & restore_settings_)
    : backup(backup_)
    , creation_mode(restore_settings_.create_access)
    , skip_unresolved_dependencies(restore_settings_.skip_unresolved_access_dependencies)
    , update_dependents(restore_settings_.update_access_entities_dependents)
    , restore_with_current_grants(restore_settings_.restore_access_entities_with_current_grants)
    , log(getLogger("AccessRestorerFromBackup"))
{
}

AccessRestorerFromBackup::AccessRestorerFromBackup(
    const AccessRestorerFromBackup & src, RestoreAccessCreationMode creation_mode_, bool skip_unresolved_dependencies_)
    : backup(src.backup)
    , creation_mode(creation_mode_)
    , skip_unresolved_dependencies(skip_unresolved_dependencies_)
    , update_dependents(src.update_dependents)
    , restore_with_current_grants(src.restore_with_current_grants)
    , log(src.log)
    , loaded(src.loaded)
    , ids_assigned(src.ids_assigned)
    , data_paths_in_backup(src.data_paths_in_backup)
    , data_path_with_entities_to_restore(src.data_path_with_entities_to_restore)
    , entity_infos(src.entity_infos)
{
}

AccessRestorerFromBackup::~AccessRestorerFromBackup() = default;


void AccessRestorerFromBackup::addDataPath(const String & data_path_in_backup)
{
    if (loaded)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Access entities already loaded");

    if (std::find(data_paths_in_backup.begin(), data_paths_in_backup.end(), data_path_in_backup) == data_paths_in_backup.end())
        data_paths_in_backup.emplace_back(data_path_in_backup);
}


void AccessRestorerFromBackup::loadFromBackup()
{
    if (loaded)
        return;

    /// The access to update an existing entity is computed from the entity read here, and the update is applied to the entity
    /// found by `name` and `type`: a UUID must have the same name and type in every record of the backup.
    auto get_entity_info = [&](const UUID & id, const String & name, AccessEntityType type, const String & file_path) -> EntityInfo &
    {
        auto it = entity_infos.find(id);
        if (it == entity_infos.end())
            return entity_infos.emplace(id, EntityInfo{.id = id, .name = name, .type = type}).first->second;
        if ((it->second.name != name) || (it->second.type != type))
            throw Exception(
                ErrorCodes::CANNOT_RESTORE_TABLE,
                "{} and {} have the same UUID {} in {} in backup",
                AccessEntityTypeInfo::get(it->second.type).formatEntityNameWithType(it->second.name),
                AccessEntityTypeInfo::get(type).formatEntityNameWithType(name),
                id,
                file_path);
        return it->second;
    };

    /// Parse files "access*.txt" found in the added data paths in the backup.
    for (size_t data_path_index = 0; data_path_index != data_paths_in_backup.size(); ++data_path_index)
    {
        const String & data_path_in_backup = data_paths_in_backup[data_path_index];

        Strings filenames = backup->listFiles(data_path_in_backup, /*recursive*/ false);
        if (filenames.empty())
            continue;

        for (const String & filename : filenames)
        {
            if (!filename.starts_with("access") || !filename.ends_with(".txt"))
                throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE, "File name {} doesn't match the wildcard \"access*.txt\"",
                                String{joinBackupPath(data_path_in_backup, filename)});
        }

        for (const String & filename : filenames)
        {
            String filepath_in_backup = joinBackupPath(data_path_in_backup, filename);
            AccessEntitiesInBackup ab;

            try
            {
                auto read_buffer_from_backup = backup->readFile(filepath_in_backup);
                ab = AccessEntitiesInBackup::fromBackupEntry(std::move(read_buffer_from_backup), filepath_in_backup);
            }
            catch (Exception & e)
            {
                e.addMessage("While reading access entities from {} in backup", filepath_in_backup);
                throw;
            }

            for (const auto & [id, entity] : ab.entities)
            {
                EntityInfo & entity_info = get_entity_info(id, entity->getName(), entity->getType(), filepath_in_backup);
                entity_info.entity = entity;
                entity_info.restore = true;
                entity_info.data_path_index = data_path_index;
            }

            for (const auto & [id, name_and_type] : ab.dependencies)
            {
                EntityInfo & entity_info = get_entity_info(id, name_and_type.first, name_and_type.second, filepath_in_backup);
                entity_info.is_dependency = true;
            }

            for (const auto & [id, entity] : ab.dependents)
            {
                EntityInfo & entity_info = get_entity_info(id, entity->getName(), entity->getType(), filepath_in_backup);
                if (!entity_info.restore)
                    entity_info.entity = entity;
            }
        }
    }

    loaded = true;
}


AccessRights AccessRestorerFromBackup::getRequiredAccess() const
{
    if (!loaded)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Access entities not loaded");

    AccessRights res;
    /// Like `CREATE ... OR REPLACE`, replacement requires `DROP` even if the entity does not exist.
    const bool replace = (creation_mode == RestoreAccessCreationMode::kReplace);
    for (const auto & [id, entity_info] : entity_infos)
    {
        if (!entity_info.restore)
            continue;
        const auto & entity = entity_info.entity;
        auto entity_type = entity->getType();
        switch (entity_type)
        {
            case User::TYPE:
            {
                const auto & user = typeid_cast<const User &>(*entity);
                AccessFlags flags = AccessType::CREATE_USER;
                if (replace)
                    flags |= AccessType::DROP_USER;
                res.grant(flags, user.getName());
                if (!restore_with_current_grants)
                    res.makeUnion(getRequiredAccessToRestoreGrants(user.access));
                if (!user.granted_roles.isEmpty())
                    res.grant(AccessType::ROLE_ADMIN);
                break;
            }

            case Role::TYPE:
            {
                const auto & role = typeid_cast<const Role &>(*entity);
                AccessFlags flags = AccessType::CREATE_ROLE;
                if (replace)
                    flags |= AccessType::DROP_ROLE;
                res.grant(flags, role.getName());
                if (!restore_with_current_grants)
                    res.makeUnion(getRequiredAccessToRestoreGrants(role.access));
                if (!role.granted_roles.isEmpty())
                    res.grant(AccessType::ROLE_ADMIN);
                break;
            }

            case SettingsProfile::TYPE:
            {
                AccessFlags flags = AccessType::CREATE_SETTINGS_PROFILE;
                if (replace)
                    flags |= AccessType::DROP_SETTINGS_PROFILE;
                res.grant(flags);
                break;
            }

            case RowPolicy::TYPE:
            {
                const auto & policy = typeid_cast<const RowPolicy &>(*entity);
                AccessFlags flags = AccessType::CREATE_ROW_POLICY;
                if (replace)
                    flags |= AccessType::DROP_ROW_POLICY;
                res.grant(AccessRightsElement{flags, policy.getDatabase(), policy.getTableName()});
                break;
            }

            case Quota::TYPE:
            {
                AccessFlags flags = AccessType::CREATE_QUOTA;
                if (replace)
                    flags |= AccessType::DROP_QUOTA;
                res.grant(flags);
                break;
            }

#if CLICKHOUSE_CLOUD
            case MaskingPolicy::TYPE:
            {
                /// `CREATE MASKING POLICY` is a GLOBAL-scope privilege, so the element carries no database or
                /// table argument even though the policy itself names a table.
                AccessFlags flags = AccessType::CREATE_MASKING_POLICY;
                if (replace)
                    flags |= AccessType::DROP_MASKING_POLICY;
                res.grant(flags);
                break;
            }
#endif

            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown type: {}", toString(entity_type));
        }
    }
    return res;
}


AccessRights AccessRestorerFromBackup::getRequiredAccessToUpdateAnyDependent(
    const AccessControl & access_control, std::vector<std::pair<UUID, AccessEntityPtr>> & role_grantees) const
{
    if (!loaded)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Access entities not loaded");

    AccessRights res;
    if (!update_dependents)
        return res;

    std::unordered_set<UUID> ids_to_restore;
    for (const auto & [id, entity_info] : entity_infos)
    {
        if (entity_info.restore)
            ids_to_restore.emplace(id);
    }

    for (const auto & [id, entity_info] : entity_infos)
    {
        /// Any entity of the backup may exist on a host, but an existing entity of `ids_to_restore` is updated only in the mode `create-if-not-exists`.
        if (!entity_info.entity || (entity_info.restore && creation_mode != RestoreAccessCreationMode::kCreateIfNotExists))
            continue;
        /// An entity not found here is not an allowed grantee unless `GRANTEES ANY`: its ID in the backup may be anyone's.
        auto existing_id = access_control.find(entity_info.type, entity_info.name).value_or(UUIDHelpers::Nil);
        addRequiredAccessToUpdateDependent(entity_info.entity, existing_id, ids_to_restore, res, role_grantees);
    }
    return res;
}


void AccessRestorerFromBackup::generateRandomIDsAndResolveDependencies(const AccessControl & access_control)
{
    if (ids_assigned)
        return;

    if (!loaded)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Access entities not loaded");

    /// Calculate `new_id` for each entity info.
    /// Check which ones of the loaded access entities already exist.
    /// Generate random UUIDs for access entities which we're going to restore if they don't exist.
    for (auto & [id, entity_info] : entity_infos)
    {
        const String & name = entity_info.name;
        auto type = entity_info.type;

        if (entity_info.restore && (creation_mode == RestoreAccessCreationMode::kReplace))
        {
            entity_info.new_id = UUIDHelpers::generateV4();
            LOG_TRACE(log, "{}: Generated new UUID {}", AccessEntityTypeInfo::get(type).formatEntityNameWithType(name), *entity_info.new_id);
            continue;
        }

        if (auto existing_id = access_control.find(type, name))
        {
            if (entity_info.restore && (creation_mode == RestoreAccessCreationMode::kCreate))
            {
                throw Exception(ErrorCodes::ACCESS_ENTITY_ALREADY_EXISTS, "Cannot restore {} because it already exists",
                                AccessEntityTypeInfo::get(type).formatEntityNameWithType(name));
            }
            bool was_going_to_restore = entity_info.restore;
            entity_info.new_id = *existing_id;
            entity_info.restore = false;
            entity_info.exists = was_going_to_restore;
            LOG_TRACE(log, "{}: Found with UUID {}{}", AccessEntityTypeInfo::get(type).formatEntityNameWithType(name), *existing_id,
                      (was_going_to_restore ? ", will not restore" : ""));
        }
        else
        {
            if (entity_info.restore)
            {
                entity_info.new_id = UUIDHelpers::generateV4();
                LOG_TRACE(log, "{}: Generated new UUID {}", AccessEntityTypeInfo::get(type).formatEntityNameWithType(name), *entity_info.new_id);
            }
            else if (skip_unresolved_dependencies)
            {
                LOG_TRACE(log, "{}: Not found, ignoring", AccessEntityTypeInfo::get(type).formatEntityNameWithType(name));
            }
            else
            {
                throw Exception(ErrorCodes::ACCESS_ENTITY_NOT_FOUND, "Cannot resolve {} while restoring from backup",
                                AccessEntityTypeInfo::get(type).formatEntityNameWithType(name));
            }
        }
    }

    /// Prepare map from old UUIDs to new UUIDs.
    std::unordered_set<UUID> ids_to_restore;
    std::unordered_map<UUID, UUID> old_to_new_ids;
    std::unordered_set<UUID> unresolved_ids;

    for (const auto & [id, entity_info] : entity_infos)
    {
        if (entity_info.restore)
            ids_to_restore.insert(id);

        if (entity_info.new_id)
            old_to_new_ids[id] = *entity_info.new_id;
        else
            unresolved_ids.insert(id);
    }

    /// Calculate `is_dependent` for each entity info.
    if (update_dependents)
    {
        for (auto & [id, entity_info] : entity_infos)
        {
            if (!entity_info.restore && entity_info.new_id && entity_info.entity && entity_info.entity->hasDependencies(ids_to_restore))
                entity_info.is_dependent = true;
        }
    }

    /// Remap the UUIDs of dependencies in the access entities we're going to restore.
    for (auto & [id, entity_info] : entity_infos)
    {
        if (entity_info.restore || entity_info.is_dependent || entity_info.exists)
        {
            auto new_entity = entity_info.entity->clone();
            new_entity->replaceDependencies(old_to_new_ids);
            new_entity->removeDependencies(unresolved_ids);
            entity_info.entity = new_entity;
        }

        if (entity_info.restore && data_path_with_entities_to_restore.empty())
            data_path_with_entities_to_restore = data_paths_in_backup[entity_info.data_path_index];
    }

    ids_assigned = true;
}


AccessEntitiesToRestore AccessRestorerFromBackup::getEntitiesToRestore(const String & data_path_in_backup) const
{
    if (!ids_assigned)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "IDs not assigned");

    if (data_path_in_backup != data_path_with_entities_to_restore)
        return {};

    AccessEntitiesToRestore res;
    res.new_entities.reserve(entity_infos.size());
    res.dependents.reserve(entity_infos.size());

    for (const auto & [id, entity_info] : entity_infos)
    {
        if (entity_info.restore)
            res.new_entities.emplace_back(*entity_info.new_id, entity_info.entity);

        if (entity_info.is_dependent)
            res.dependents.emplace_back(AccessEntitiesToRestore::Dependent{*entity_info.new_id, entity_info.entity});
    }

    return res;
}


std::vector<std::pair<UUID, AccessEntityPtr>> AccessRestorerFromBackup::getEntitiesFromBackup() const
{
    if (!ids_assigned)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "IDs not assigned");

    std::vector<std::pair<UUID, AccessEntityPtr>> res;
    for (const auto & [id, entity_info] : entity_infos)
    {
        if (entity_info.restore || entity_info.exists)
            res.emplace_back(*entity_info.new_id, entity_info.entity);
    }
    return res;
}


AccessRestorerFromBackup AccessRestorerFromBackup::makeCopyForChecking() const
{
    if (!loaded || ids_assigned)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Access entities must be loaded and not resolved to make a copy for checking");

    auto mode = (creation_mode == RestoreAccessCreationMode::kCreate) ? RestoreAccessCreationMode::kCreateIfNotExists : creation_mode;
    return AccessRestorerFromBackup(*this, mode, /* skip_unresolved_dependencies_= */ true);
}


void restoreAccessEntitiesFromBackup(
    IAccessStorage & destination_access_storage,
    const AccessEntitiesToRestore & entities_to_restore,
    const RestoreSettings & restore_settings)
{
    if (entities_to_restore.new_entities.empty())
        return; /// Nothing to restore.

    auto log = getLogger("AccessRestorerFromBackup");

    bool replace_if_exists = (restore_settings.create_access == RestoreAccessCreationMode::kReplace);
    bool throw_if_exists = (restore_settings.create_access == RestoreAccessCreationMode::kCreate);

    std::unordered_set<UUID> restored_ids;
    std::unordered_map<UUID, UUID> new_to_existing_ids;

    for (const auto & [id, entity] : entities_to_restore.new_entities)
    {
        const String & name = entity->getName();
        auto type = entity->getType();
        LOG_TRACE(log, "{}: Adding with UUID {}", AccessEntityTypeInfo::get(type).formatEntityNameWithType(name), id);

        UUID existing_id;
        if (destination_access_storage.insert(id, entity, replace_if_exists, throw_if_exists, &existing_id))
        {
            LOG_TRACE(log, "{}: Added successfully", AccessEntityTypeInfo::get(type).formatEntityNameWithType(name));
            restored_ids.emplace(id);
        }
        else
        {
            /// Couldn't insert `entity` because there is an existing entity with the same name.
            LOG_TRACE(log, "{}: Not added because already exists with UUID {}", AccessEntityTypeInfo::get(type).formatEntityNameWithType(name), existing_id);
            new_to_existing_ids[id] = existing_id;
            /// The existing entity is not updated: the access to update it was checked only for the dependents.
        }
    }

    if (!new_to_existing_ids.empty())
    {
        std::vector<UUID> ids_to_update;
        ids_to_update.reserve(restored_ids.size());
        boost::copy(restored_ids, std::inserter(ids_to_update, ids_to_update.end()));

        std::unordered_set<UUID> new_ids;
        boost::copy(new_to_existing_ids | boost::adaptors::map_keys, std::inserter(new_ids, new_ids.end()));

        /// If new entities restored from backup have dependencies on other entities from backup which were not restored because they existed,
        /// then we should correct those dependencies.
        auto update_func = [&](const AccessEntityPtr & entity, const UUID &) -> AccessEntityPtr
        {
            if (!entity->hasDependencies(new_ids))
                return entity;
            LOG_TRACE(log, "{}: Updating dependencies", entity->formatTypeWithName());
            auto res = entity->clone();
            res->replaceDependencies(new_to_existing_ids);
            return res;
        };

        /// It's totally ok if some UUIDs from `ids_to_update` don't exist anymore, that's why we use tryUpdate() here.
        destination_access_storage.tryUpdate(ids_to_update, update_func);
    }

    auto do_update_dependents = [&](const AccessEntitiesToRestore::Dependents & dependents)
    {
        if (dependents.empty())
            return;

        std::vector<UUID> ids_to_update;
        ids_to_update.reserve(dependents.size());
        std::unordered_map<UUID, AccessEntityPtr> id_to_source;

        for (const auto & dependent : dependents)
        {
            const UUID & id = dependent.existing_id;
            if (!destination_access_storage.isReadOnly(id))
            {
                ids_to_update.emplace_back(id);
                auto modified_source = dependent.source->clone();
                modified_source->replaceDependencies(new_to_existing_ids);
                id_to_source[id] = modified_source;
            }
        }

        /// If new entities restored from backup have dependencies on other entities from backup which were not restored because they existed,
        /// then we should correct those dependencies.
        auto update_func = [&](const AccessEntityPtr & entity, const UUID & existing_id) -> AccessEntityPtr
        {
            const auto & source = *id_to_source.at(existing_id);
            if (!source.hasDependencies(restored_ids))
                return entity;
            LOG_TRACE(log, "{}: Updating dependent", entity->formatTypeWithName());
            auto res = entity->clone();
            res->copyDependenciesFrom(source, restored_ids);
            return res;
        };

        /// It's totally ok if some UUIDs from `ids_to_update` don't exist anymore, that's why we use tryUpdate() here.
        destination_access_storage.tryUpdate(ids_to_update, update_func);
    };

    do_update_dependents(entities_to_restore.dependents);
}


AccessRights getRequiredAccessToUpdateDependents(
    const AccessEntitiesToRestore & entities_to_restore,
    const AccessControl & access_control,
    std::vector<std::pair<UUID, AccessEntityPtr>> & role_grantees)
{
    std::unordered_set<UUID> restored_ids;
    for (const auto & [id, entity] : entities_to_restore.new_entities)
        restored_ids.emplace(id);

    AccessRights res;
    for (const auto & dependent : entities_to_restore.dependents)
    {
        /// Read-only entities are not updated, see restoreAccessEntitiesFromBackup().
        if (!access_control.isReadOnly(dependent.existing_id))
            addRequiredAccessToUpdateDependent(dependent.source, dependent.existing_id, restored_ids, res, role_grantees);
    }
    return res;
}

}
