#include <gtest/gtest.h>

#include <Access/AccessControl.h>
#include <Access/Role.h>
#include <Access/SettingsProfileElement.h>
#include <Access/User.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>

#include <algorithm>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int SET_NON_GRANTED_ROLE;
}

namespace
{

bool contains(const std::vector<UUID> & ids, const UUID & id)
{
    return std::find(ids.begin(), ids.end(), id) != ids.end();
}

}

/// Regression for the deferred executors (asynchronous insert flush and the `QueryRunner` invoker) that
/// re-create a context for the originating session. `getCurrentRoles` returns the session's *effective*
/// current roles, which already include the external (pushed) roles received over the interserver
/// protocol. Rebuilding the identity from `user_id` plus those effective roles and re-applying them with
/// the grant check throws `SET_NON_GRANTED_ROLE` for a role that exists only as an external role (it is
/// not locally granted to the user). The fix carries the external roles separately and replays them via
/// `setUser`, applying the effective current roles without the grant check.
TEST(ContextExternalRoles, DeferredReplayPreservesExternalRoles)
{
    auto context = getMutableContext().context;
    auto & access_control = context->getAccessControl();
    access_control.addMemoryStorage("gtest_external_roles_memory", /*allow_backup_=*/ false);

    /// A user with no locally granted roles.
    auto user = std::make_shared<User>();
    user->setName("gtest_external_roles_user");
    UUID user_id = access_control.insert(user);

    /// A role that is *not* granted to the user, standing in for a role pushed from another node.
    auto role = std::make_shared<Role>();
    role->setName("gtest_external_only_role");
    UUID role_id = access_control.insert(role);

    /// A session that received the role as an external (pushed) role.
    auto session_context = Context::createCopy(context);
    session_context->makeQueryContext();
    session_context->setUser(user_id, /*external_roles=*/ {role_id});

    /// The effective current roles include the external role even though it is not locally granted, and
    /// the external role is reported separately by the new getter used to carry it across the boundary.
    auto effective_roles = session_context->getCurrentRoles();
    EXPECT_TRUE(contains(effective_roles, role_id));
    EXPECT_EQ(session_context->getExternalRoles(), std::vector<UUID>{role_id});

    /// The old (buggy) deferred replay: rebuild from the user and the effective current roles only, with
    /// the grant check. The external-only role is not locally granted, so this throws.
    {
        auto job_context = Context::createCopy(context);
        job_context->makeQueryContext();
        job_context->setUser(user_id);
        bool threw_non_granted = false;
        try
        {
            job_context->setCurrentRoles(effective_roles);
        }
        catch (const Exception & e)
        {
            threw_non_granted = (e.code() == ErrorCodes::SET_NON_GRANTED_ROLE);
        }
        EXPECT_TRUE(threw_non_granted);
    }

    /// The new deferred replay: carry the external roles through `setUser` and re-apply the effective
    /// current roles without the grant check. It must not throw and must keep the external role.
    {
        auto job_context = Context::createCopy(context);
        job_context->makeQueryContext();
        job_context->setUser(user_id, session_context->getExternalRoles());
        EXPECT_NO_THROW(job_context->setCurrentRoles(effective_roles, /*check_grants=*/ false));
        EXPECT_TRUE(contains(job_context->getCurrentRoles(), role_id));
    }
}

/// Regression for switching principals on a context that already carries pushed (external) roles.
/// `ContextData`'s copy constructor now preserves `external_roles`, so `setUser` must clear them when the
/// new principal does not bring its own; otherwise the stale external role would remain enabled for the
/// target user (e.g. `EXECUTE AS target_user` reuses the session context via `impersonateSessionContext`,
/// calling `setUser(target_id)` with no external roles), silently widening the target's privileges.
TEST(ContextExternalRoles, SetUserClearsStaleExternalRolesOnUserSwitch)
{
    auto context = getMutableContext().context;
    auto & access_control = context->getAccessControl();
    access_control.addMemoryStorage("gtest_external_roles_switch_memory", /*allow_backup_=*/ false);

    /// The principal that authenticated with a pushed (external) role, and the one we switch to.
    auto source_user = std::make_shared<User>();
    source_user->setName("gtest_external_roles_source_user");
    UUID source_user_id = access_control.insert(source_user);

    auto target_user = std::make_shared<User>();
    target_user->setName("gtest_external_roles_target_user");
    UUID target_user_id = access_control.insert(target_user);

    /// A role that is not granted to either user, standing in for a role pushed from another node.
    auto role = std::make_shared<Role>();
    role->setName("gtest_external_roles_switch_role");
    UUID role_id = access_control.insert(role);

    /// A session authenticated as the source user with the role received as an external (pushed) role.
    auto session_context = Context::createCopy(context);
    session_context->makeQueryContext();
    session_context->setUser(source_user_id, /*external_roles=*/ {role_id});
    EXPECT_EQ(session_context->getExternalRoles(), std::vector<UUID>{role_id});
    EXPECT_TRUE(contains(session_context->getCurrentRoles(), role_id));

    /// Switch the same context to another principal without bringing any external roles.
    session_context->setUser(target_user_id);

    /// The stale external role must be gone; otherwise the target user would silently keep it enabled.
    EXPECT_TRUE(session_context->getExternalRoles().empty());
    EXPECT_FALSE(contains(session_context->getCurrentRoles(), role_id));
}

/// Regression for the deferred executors (e.g. the `Buffer` flush) which re-create a context for the originating
/// authentication. An authentication which did not contact LDAP excludes the mapped roles remembered from the last
/// password login (`AuthResult::excluded_roles`): they are not enabled, and their settings profiles are not applied.
/// A re-created context must carry the exclusions over via `setUser`, otherwise the excluded roles are enabled
/// by default again and their settings (e.g. `readonly = 1`) are applied to the deferred execution.
TEST(ContextExternalRoles, DeferredReplayPreservesExcludedRoles)
{
    auto context = getMutableContext().context;
    auto & access_control = context->getAccessControl();
    access_control.addMemoryStorage("gtest_excluded_roles_memory", /*allow_backup_=*/ false);

    /// A role with a setting, granted to the user and enabled by default.
    auto role = std::make_shared<Role>();
    role->setName("gtest_excluded_role");
    SettingsProfileElement setting;
    setting.setting_name = "max_result_rows";
    setting.value = Field(UInt64(1));
    role->settings.push_back(setting);
    UUID role_id = access_control.insert(role);

    auto user = std::make_shared<User>();
    user->setName("gtest_excluded_roles_user");
    user->granted_roles.grant(role_id);
    UUID user_id = access_control.insert(user);

    /// A session which excludes the role.
    auto session_context = Context::createCopy(context);
    session_context->makeQueryContext();
    session_context->setUser(user_id, /*external_roles_=*/ {}, /*authentication_grants_=*/ nullptr, /*authentication_valid_until_=*/ 0, {role_id});
    EXPECT_EQ(session_context->getExcludedRoles(), std::vector<UUID>{role_id});
    EXPECT_FALSE(contains(session_context->getCurrentRoles(), role_id));
    EXPECT_EQ(session_context->getSettingsRef().get("max_result_rows"), Field(UInt64(0)));

    /// Without the exclusions, the replay would enable the role and apply its setting.
    {
        auto job_context = Context::createCopy(context);
        job_context->makeQueryContext();
        job_context->setUser(user_id, session_context->getExternalRoles());
        EXPECT_TRUE(contains(job_context->getCurrentRoles(), role_id));
        EXPECT_EQ(job_context->getSettingsRef().get("max_result_rows"), Field(UInt64(1)));
    }

    /// The replay which carries the exclusions over keeps the role disabled and its setting not applied,
    /// also when the current roles of the session are re-applied without the grant check.
    {
        auto job_context = Context::createCopy(context);
        job_context->makeQueryContext();
        job_context->setUser(
            user_id,
            session_context->getExternalRoles(),
            session_context->getAuthenticationGrants(),
            session_context->getAuthenticationValidUntil(),
            session_context->getExcludedRoles());
        job_context->setCurrentRoles(session_context->getCurrentRoles(), /*check_grants=*/ false);
        EXPECT_EQ(job_context->getExcludedRoles(), std::vector<UUID>{role_id});
        EXPECT_FALSE(contains(job_context->getCurrentRoles(), role_id));
        EXPECT_EQ(job_context->getSettingsRef().get("max_result_rows"), Field(UInt64(0)));
    }
}
