#include <gtest/gtest.h>

#include <Interpreters/InterserverCredentials.h>
#include <Common/Config/ConfigHelper.h>
#include <Common/Exception.h>
#include <Poco/Util/XMLConfiguration.h>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int NO_ELEMENTS_IN_CONFIG;
}

namespace
{
void expectConfigError(std::string_view xml)
{
    auto config = ConfigHelper::createFromXMLString(xml);
    try
    {
        InterserverCredentials::make(*config, "interserver_http_credentials");
        FAIL() << "Expected NO_ELEMENTS_IN_CONFIG";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::NO_ELEMENTS_IN_CONFIG);
    }
}
}

/// A section with only a user or only a password must be rejected, not turned into a credential with an empty password.
TEST(InterserverCredentials, UserWithoutPassword)
{
    expectConfigError(R"(
        <clickhouse>
            <interserver_http_credentials>
                <user>replication</user>
            </interserver_http_credentials>
        </clickhouse>
    )");
}

TEST(InterserverCredentials, PasswordWithoutUser)
{
    expectConfigError(R"(
        <clickhouse>
            <interserver_http_credentials>
                <password>secret</password>
            </interserver_http_credentials>
        </clickhouse>
    )");
}

TEST(InterserverCredentials, UserAndPassword)
{
    auto config = ConfigHelper::createFromXMLString(R"(
        <clickhouse>
            <interserver_http_credentials>
                <user>replication</user>
                <password>secret</password>
            </interserver_http_credentials>
        </clickhouse>
    )");
    auto credentials = InterserverCredentials::make(*config, "interserver_http_credentials");
    EXPECT_TRUE(credentials->isValidUser("replication", "secret").second);
    EXPECT_FALSE(credentials->isValidUser("replication", "").second);
}
