#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/Access/InterpreterCreateSettingsProfileQuery.h>

#include <Access/AccessControl.h>
#include <Access/Common/AccessFlags.h>
#include <Access/SettingsProfile.h>
#include <Interpreters/Context.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/removeOnClusterClauseIfNeeded.h>
#include <Parsers/Access/ASTCreateSettingsProfileQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>


namespace DB
{

namespace
{
    void updateSettingsProfileFromQueryImpl(
        SettingsProfile & profile,
        const ASTCreateSettingsProfileQuery & query,
        const String & override_name,
        const std::optional<AlterSettingsProfileElements> & override_settings,
        const std::optional<RolesOrUsersSet> & override_to_roles)
    {
        if (!override_name.empty())
            profile.setName(override_name);
        else if (!query.new_name.empty())
            profile.setName(query.new_name);
        else if (query.names.size() == 1)
            profile.setName(query.names.front());

        if (override_settings)
            profile.elements.applyChanges(*override_settings);
        else if (query.alter_settings)
            profile.elements.applyChanges(AlterSettingsProfileElements{*query.alter_settings});
        else if (query.settings)
            profile.elements.applyChanges(AlterSettingsProfileElements{*query.settings});

        if (override_to_roles)
            profile.to_roles = *override_to_roles;
        else if (query.to_roles)
            profile.to_roles = *query.to_roles;
    }
}


BlockIO InterpreterCreateSettingsProfileQuery::execute()
{
    const auto updated_query_ptr = removeOnClusterClauseIfNeeded(query_ptr, getContext());
    auto & query = updated_query_ptr->as<ASTCreateSettingsProfileQuery &>();

    auto & access_control = getContext()->getAccessControl();

    /// `CREATE SETTINGS PROFILE OR REPLACE` throws away an existing profile of the same name - including
    /// which roles it applies to - so it is a drop followed by a create and requires the privileges of
    /// both. `DROP SETTINGS PROFILE` is required whether or not the profile currently exists, mirroring
    /// `REPLACE TABLE`, so that the check does not reveal which profiles exist either.
    AccessFlags required_access = query.alter ? AccessType::ALTER_SETTINGS_PROFILE : AccessType::CREATE_SETTINGS_PROFILE;
    if (query.or_replace)
        required_access |= AccessType::DROP_SETTINGS_PROFILE;

    getContext()->checkAccess(required_access);

    std::optional<AlterSettingsProfileElements> settings_from_query;
    if (query.alter_settings)
        settings_from_query = AlterSettingsProfileElements{*query.alter_settings, access_control};
    else if (query.settings)
        settings_from_query = AlterSettingsProfileElements{SettingsProfileElements(*query.settings, access_control)};

    if (settings_from_query && !query.attach)
        getContext()->checkSettingsConstraints(*settings_from_query, SettingSource::PROFILE);

    /// Replacing drops the same-name profile, so it is checked as that drop.
    if (query.or_replace)
        getContext()->checkSettingsConstraintsForRemoval(AccessEntityType::SETTINGS_PROFILE, query.names, query.storage_name);

    if (!query.cluster.empty())
    {
        query.replaceCurrentUserTag(getContext()->getUserName());
        return executeDDLQueryOnCluster(updated_query_ptr, getContext());
    }

    std::optional<RolesOrUsersSet> roles_from_query;
    if (query.to_roles)
    {
        roles_from_query = RolesOrUsersSet{*query.to_roles, access_control, getContext()->getUserID()};
        if (access_control.doesForbidSQLAccessEntitiesTargetingUsersConfig())
            roles_from_query->throwIfTargetingUsersFromUsersConfig(access_control);
    }


    IAccessStorage * storage = &access_control;
    MultipleAccessStorage::StoragePtr storage_ptr;

    if (!query.storage_name.empty())
    {
        storage_ptr = access_control.getStorageByName(query.storage_name);
        storage = storage_ptr.get();
    }

    if (query.alter)
    {
        auto update_func = [&](const AccessEntityPtr & entity, const UUID &) -> AccessEntityPtr
        {
            auto updated_profile = typeid_cast<std::shared_ptr<SettingsProfile>>(entity->clone());
            updateSettingsProfileFromQueryImpl(*updated_profile, query, {}, settings_from_query, roles_from_query);
            return updated_profile;
        };
        auto ids = query.if_exists ? storage->find<SettingsProfile>(query.names) : storage->getIDs<SettingsProfile>(query.names);
        getContext()->checkSettingsConstraintsForOverwrite(ids, update_func);
        if (query.if_exists)
            access_control.tryUpdate(ids, update_func);
        else
            access_control.update(ids, update_func);
    }
    else
    {
        std::vector<AccessEntityPtr> new_profiles;
        for (const auto & name : query.names)
        {
            auto new_profile = std::make_shared<SettingsProfile>();
            updateSettingsProfileFromQueryImpl(*new_profile, query, name, settings_from_query, roles_from_query);
            new_profiles.emplace_back(std::move(new_profile));
        }

        if (query.or_replace)
            getContext()->checkSettingsConstraintsForOverwrite(new_profiles, query.storage_name);

        if (!query.storage_name.empty())
            access_control.insertInto(query.storage_name, new_profiles, query.or_replace, !query.if_not_exists);
        else if (query.if_not_exists)
            access_control.tryInsert(new_profiles);
        else if (query.or_replace)
            access_control.insertOrReplace(new_profiles);
        else
            access_control.insert(new_profiles);
    }

    return {};
}


void InterpreterCreateSettingsProfileQuery::updateSettingsProfileFromQuery(SettingsProfile & SettingsProfile, const ASTCreateSettingsProfileQuery & query)
{
    updateSettingsProfileFromQueryImpl(SettingsProfile, query, {}, {}, {});
}

void registerInterpreterCreateSettingsProfileQuery(InterpreterFactory & factory);
void registerInterpreterCreateSettingsProfileQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterCreateSettingsProfileQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterCreateSettingsProfileQuery", create_fn);
}

}
