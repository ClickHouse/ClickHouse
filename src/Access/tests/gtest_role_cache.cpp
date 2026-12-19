#include <gtest/gtest.h>
#include <Access/AccessControl.h>
#include <Access/EnabledRolesInfo.h>
#include <Access/Role.h>
#include <Common/typeid_cast.h>

using namespace DB;

TEST(RoleCache, KeepsRecentlyUsedEnabledRoles)
{
    AccessControl access_control;
    access_control.addMemoryStorage("memory", /* allow_backup_= */ false);

    auto role = std::make_shared<Role>();
    role->setName("reader");
    role->access.grant(AccessType::SELECT, "db", "table");
    UUID role_id = access_control.insert(role);

    /// Like `AccessControl::getAuthenticationQuota` and `Context::setUser`, `getEnabledRolesInfo` drops the `EnabledRoles`
    /// right away. The second call must reuse the enabled roles computed by the first one instead of computing them again.
    auto info = access_control.getEnabledRolesInfo({role_id}, {});
    ASSERT_TRUE(info->access.isGranted(AccessType::SELECT, "db", "table"));
    ASSERT_EQ(access_control.getEnabledRolesInfo({role_id}, {}).get(), info.get());

    /// The enabled roles that are kept are still recalculated when a role changes.
    access_control.update(role_id, [](const AccessEntityPtr & entity, const UUID &)
    {
        auto changed_role = typeid_cast<std::shared_ptr<Role>>(entity->clone());
        changed_role->access.grant(AccessType::INSERT, "db", "table");
        return changed_role;
    });
    auto new_info = access_control.getEnabledRolesInfo({role_id}, {});
    ASSERT_NE(new_info.get(), info.get());
    ASSERT_TRUE(new_info->access.isGranted(AccessType::INSERT, "db", "table"));

    /// Other sets of roles are computed separately.
    auto empty_info = access_control.getEnabledRolesInfo({}, {});
    ASSERT_TRUE(empty_info->enabled_roles.empty());
    ASSERT_FALSE(empty_info->access.isGranted(AccessType::SELECT, "db", "table"));
}
