#include <Access/AccessControl.h>
#include <Access/Common/AccessFlags.h>
#include <Access/UsersConfigAccessStorage.h>
#include <Access/Role.h>
#include <Access/User.h>
#include <Common/Config/ConfigHelper.h>
#include <Common/Exception.h>
#include <Poco/Util/XMLConfiguration.h>
#include <gtest/gtest.h>

using namespace DB;

namespace
{
template <typename EntityT>
std::shared_ptr<const EntityT> load(const String & body)
{
    const String section = std::is_same_v<EntityT, User> ? "users" : "roles";
    const String auth = std::is_same_v<EntityT, User> ? "<no_password/>" : "";
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = ConfigHelper::createFromXMLString(
        "<clickhouse><" + section + "><e>" + auth + body + "</e></" + section + "></clickhouse>");
    AccessControl access_control;
    UsersConfigAccessStorage storage("users_config_test", access_control, false);
    storage.setConfig(*config);
    return storage.tryRead<EntityT>("e");
}

template <typename EntityT>
std::shared_ptr<const EntityT> loadWithGrants(const String & grants)
{
    return load<EntityT>("<grants>" + grants + "</grants>");
}

const String all_access_settings_on = "<access_management>1</access_management>"
                                      "<named_collection_control>1</named_collection_control>"
                                      "<show_named_collections_secrets>1</show_named_collections_secrets>";
}

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

TEST(UsersConfigGrants, RejectsExplicitFunctionGrantWhenDisabled)
{
    try
    {
        loadWithGrants<User>("<query>GRANT FUNCTION ON hex</query>");
        FAIL() << "Expected SUPPORT_IS_DISABLED";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::SUPPORT_IS_DISABLED);
    }
}

TEST(UsersConfigGrants, RejectsFunctionGrantFilter)
{
    try
    {
        loadWithGrants<User>("<query>GRANT USE FUNCTION ON hex('.*')</query>");
        FAIL() << "Expected BAD_ARGUMENTS";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS);
    }
}

TEST(UsersConfigGrants, RevokeFilterOfSourceGrantedWithoutFilter)
{
    auto user = loadWithGrants<User>("<query>GRANT ALL ON *.* WITH GRANT OPTION</query>"
                                     "<query>REVOKE READ ON URL('https://foo/.*')</query>");
    ASSERT_TRUE(user);
    AccessRights expected;
    expected.grantWithGrantOption(AccessType::ALL);
    expected.revoke(AccessType::READ, "URL");
    ASSERT_EQ(user->access, expected);
}

TEST(UsersConfigGrants, RevokeGrantOptionOfFilterOfSourceGrantedWithoutFilter)
{
    auto user = loadWithGrants<User>("<query>GRANT ALL ON *.* WITH GRANT OPTION</query>"
                                     "<query>REVOKE GRANT OPTION FOR READ ON URL('https://foo/.*')</query>");
    ASSERT_TRUE(user);
    ASSERT_TRUE(user->access.isGranted(AccessType::READ, "URL"));
    ASSERT_FALSE(user->access.hasGrantOption(AccessType::READ, "URL"));
}

TEST(UsersConfigGrants, RevokeFilterOfRoleSourceGrantedWithoutFilter)
{
    auto role = loadWithGrants<Role>("<query>GRANT READ ON URL</query>"
                                     "<query>REVOKE READ ON URL('https://foo/.*')</query>");
    ASSERT_TRUE(role);
    ASSERT_TRUE(role->access.isEmpty());
}

TEST(UsersConfigGrants, RevokeFilterNotGrantedWhileOtherFilterIs)
{
    auto user = loadWithGrants<User>("<query>GRANT READ ON URL('https://.*')</query>"
                                     "<query>REVOKE READ ON URL('https://internal/.*')</query>");
    ASSERT_TRUE(user);
    ASSERT_TRUE(user->access.isEmpty());
}

TEST(UsersConfigGrants, RevokeFlagsGrantedOnlyWithOtherFilter)
{
    auto user = loadWithGrants<User>("<query>GRANT READ ON URL('a')</query>"
                                     "<query>GRANT WRITE ON URL('b')</query>"
                                     "<query>REVOKE READ, WRITE ON URL('a')</query>");
    ASSERT_TRUE(user);
    ASSERT_TRUE(user->access.isEmpty());
}

TEST(UsersConfigGrants, RevokeOneOfFilters)
{
    auto user = loadWithGrants<User>("<query>GRANT WRITE ON S3</query>"
                                     "<query>GRANT READ ON S3('foo')</query>"
                                     "<query>GRANT READ ON S3('bar')</query>"
                                     "<query>REVOKE READ ON S3('foo')</query>");
    ASSERT_TRUE(user);
    auto filters = user->access.getFilters("S3");
    ASSERT_EQ(filters.size(), 1);
    ASSERT_EQ(filters[0].path, "bar");
    ASSERT_TRUE(user->access.isGranted(AccessType::WRITE, "S3"));
}

TEST(UsersConfigGrants, AllowDatabasesKeepsAccessSettings)
{
    auto user = load<User>("<allow_databases><database>db</database></allow_databases>" + all_access_settings_on);
    ASSERT_TRUE(user);
    const auto & access = user->access;
    EXPECT_TRUE(access.isGranted(AccessType::CREATE_USER, "u"));
    EXPECT_TRUE(access.isGranted(AccessType::DROP_ROLE, "r"));
    EXPECT_TRUE(access.isGranted(AccessType::CREATE_NAMED_COLLECTION, "nc"));
    EXPECT_TRUE(access.isGranted(AccessType::SHOW_NAMED_COLLECTIONS_SECRETS, "nc"));
    EXPECT_TRUE(access.isGranted(AccessType::SELECT, "db", "t"));
    EXPECT_TRUE(access.hasGrantOption(AccessType::CREATE_USER, "u"));
    EXPECT_TRUE(access.hasGrantOption(AccessType::CREATE_NAMED_COLLECTION, "nc"));
    EXPECT_TRUE(access.hasGrantOption(AccessType::SHOW_NAMED_COLLECTIONS_SECRETS, "nc"));
    EXPECT_TRUE(access.hasGrantOption(AccessType::SELECT, "db", "t"));
    EXPECT_FALSE(access.isGranted(AccessType::SELECT, "other", "t"));
    EXPECT_FALSE(access.isGranted(AccessType::CREATE_ROW_POLICY, "other", "t"));
}

TEST(UsersConfigGrants, AllowDatabasesNamedCollectionControlWithoutSecrets)
{
    auto user = load<User>("<allow_databases><database>db</database></allow_databases>"
                           "<named_collection_control>1</named_collection_control>");
    ASSERT_TRUE(user);
    const auto & access = user->access;
    EXPECT_TRUE(access.isGranted(AccessType::CREATE_NAMED_COLLECTION, "nc"));
    EXPECT_FALSE(access.isGranted(AccessType::SHOW_NAMED_COLLECTIONS_SECRETS, "nc"));
    EXPECT_FALSE(access.hasGrantOption(AccessType::CREATE_NAMED_COLLECTION, "nc"));
}

TEST(UsersConfigGrants, AllowDatabasesSettingsOff)
{
    auto user = load<User>("<allow_databases><database>db</database></allow_databases>");
    ASSERT_TRUE(user);
    const auto & access = user->access;
    EXPECT_FALSE(access.isGranted(AccessType::CREATE_USER, "u"));
    EXPECT_FALSE(access.isGranted(AccessType::NAMED_COLLECTION, "nc"));
    EXPECT_FALSE(access.isGranted(AccessType::SET_DEFINER, "u"));
    EXPECT_FALSE(access.isGranted(AccessType::READ, "S3"));
    EXPECT_TRUE(access.isGranted(AccessType::SELECT, "db", "t"));
}

TEST(UsersConfigGrants, AllowDatabasesNoGrantsOnSameNamedObjects)
{
    const String allow_default = "<allow_databases><database>default</database></allow_databases>";
    for (const String & body : {allow_default, allow_default + all_access_settings_on})
    {
        auto user = load<User>(body);
        ASSERT_TRUE(user);
        const auto & access = user->access;
        for (auto type : AccessFlags::allGlobalWithParameterFlags().toAccessTypes())
        {
            EXPECT_EQ(access.isGranted(type, "default"), access.isGranted(type, "not_a_database")) << toString(type) << " " << body;
            EXPECT_EQ(access.hasGrantOption(type, "default"), access.hasGrantOption(type, "not_a_database")) << toString(type) << " " << body;
        }
        EXPECT_FALSE(access.isGranted(AccessType::SET_DEFINER, "default")) << body;
        EXPECT_TRUE(access.isGranted(AccessType::SELECT, "default", "t")) << body;
    }
}
