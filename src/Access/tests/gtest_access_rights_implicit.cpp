#include <gtest/gtest.h>
#include <Access/AccessRights.h>
#include <Access/ContextAccess.h>
#include <Access/ImplicitExpansionSettings.h>
#include <IO/WriteBufferFromString.h>

using namespace DB;

namespace
{

std::string dumpAccessRights(const AccessRights & root, const std::string & prefix)
{
    WriteBufferFromOwnString out;
    root.dumpTree(out);
    return prefix + ":\n" + out.str();
}

}

TEST(AccessRightsExplicitPrivileges, RevokeExplicitPrivilegeModify)
{
    AccessRights root;
    root.grant(AccessType::SELECT);
    root.grant(AccessType::SHOW_TABLES);
    root.grant(AccessType::SHOW_COLUMNS);
    SCOPED_TRACE(dumpAccessRights(root, "granted"));
    root.revoke(AccessType::SHOW_TABLES, "default", "foo");
    SCOPED_TRACE(dumpAccessRights(root, "revoke SHOW_TABLES"));

    ASSERT_FALSE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo"));
    ASSERT_TRUE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo_2"));
}

TEST(AccessRightsImplicitPrivileges, RevokeExplicitPrivilegeModify)
{
    AccessRights root;
    root.grant(AccessType::SELECT);
    SCOPED_TRACE(dumpAccessRights(root, "grant SELECT"));
    root.revoke(AccessType::SELECT, "default", "foo");
    SCOPED_TRACE(dumpAccessRights(root, "revoke SHOW_TABLES"));
    root = ContextAccess::addImplicitAccessRights(root, {});
    SCOPED_TRACE(dumpAccessRights(root, "modify"));

    ASSERT_FALSE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo"));
    ASSERT_TRUE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo_2"));
}

TEST(AccessRightsImplicitPrivileges, Table)
{
    AccessRights root;
    root.grant(AccessType::SELECT, "default", "foo");
    SCOPED_TRACE(dumpAccessRights(root, "grant"));
    root = ContextAccess::addImplicitAccessRights(root, {});
    SCOPED_TRACE(dumpAccessRights(root, "modify"));

    ASSERT_TRUE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo"));
    ASSERT_FALSE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo_2"));
}

TEST(AccessRightsExplicitPrivileges, Table)
{
    AccessRights root;
    root.grant(AccessType::SELECT, "default", "foo");
    root.grant(AccessType::SHOW_TABLES, "default", "foo");
    root.grant(AccessType::SHOW_COLUMNS, "default", "foo");
    SCOPED_TRACE(dumpAccessRights(root, "grants"));

    ASSERT_TRUE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo"));
    ASSERT_FALSE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo_2"));
}

TEST(AccessRightsImplicitPrivileges, Column)
{
    AccessRights root;
    root.grant(AccessType::SELECT, "default", "foo", "x");
    SCOPED_TRACE(dumpAccessRights(root, "grants"));
    root = ContextAccess::addImplicitAccessRights(root, {});
    SCOPED_TRACE(dumpAccessRights(root, "modify"));

    ASSERT_TRUE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo"));
    ASSERT_TRUE(root.isGranted(AccessType::SHOW_COLUMNS, "default", "foo", "x"));
    ASSERT_FALSE(root.isGranted(AccessType::SHOW_COLUMNS, "default", "foo", "x_2"));
}

TEST(AccessRightsImplicitPrivileges, TableWildcard)
{
    AccessRights root;
    root.grantWildcard(AccessType::SELECT, "default", "foo");
    root = ContextAccess::addImplicitAccessRights(root, {});
    SCOPED_TRACE(dumpAccessRights(root, "grants"));

    ASSERT_TRUE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo"));
    ASSERT_TRUE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo_2"));

    root.revokeWildcard(AccessType::SHOW_TABLES, "default", "foo_2");
    ASSERT_TRUE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo"));
    ASSERT_FALSE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo_2"));
    ASSERT_TRUE(root.isGranted(AccessType::SHOW_TABLES, "default", "foo_3"));
}

TEST(AccessRightsImplicitPrivileges, UserQueryLog)
{
    ImplicitExpansionSettings settings{.select_from_system_db_requires_grant = true};
    const AccessRights empty;
    EXPECT_FALSE(ContextAccess::addImplicitAccessRights(empty, settings).isGranted(AccessType::SELECT, "system", "user_query_log"));

    settings.user_query_log_enabled = true;
    EXPECT_TRUE(ContextAccess::addImplicitAccessRights(empty, settings).isGranted(AccessType::SELECT, "system", "user_query_log"));
    const auto limited = ContextAccess::addImplicitAccessRights(empty, settings, /* limited_by_authentication_grants= */ true);
    EXPECT_FALSE(limited.isGranted(AccessType::SELECT, "system", "user_query_log"));
}
