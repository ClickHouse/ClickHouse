#include "config.h"

#if USE_NURAFT

#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Coordination/KeeperStateManager.h>

#include <Poco/AutoPtr.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/Util/XMLConfiguration.h>


namespace DB::ErrorCodes
{
    extern const int INVALID_CONFIG_PARAMETER;
}

TEST(KeeperStateManager, ValidateHostsChecksEveryServer)
{
    auto validate = [](const std::string & raft_configuration)
    {
        Poco::XML::DOMParser dom_parser;
        Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(
            "<clickhouse><keeper_server><raft_configuration>" + raft_configuration + "</raft_configuration></keeper_server></clickhouse>");
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
        DB::KeeperStateManager::validateHosts(*config);
    };
    const std::string valid = "<server><id>1</id><hostname>127.0.0.1</hostname><port>9234</port></server>"
                              "<server><id>2</id><hostname>keeper_2</hostname><port>9234</port></server>"
                              "<secure>false</secure>";
    EXPECT_NO_THROW(validate(valid));

    for (const auto & [bad, key] : std::initializer_list<std::pair<std::string, std::string>>{
             {"<server><id>3</id><hostname> 127.0.0.1</hostname><port>9234</port></server>",
              "keeper_server.raft_configuration.server[2].hostname"},
             {"<server><id>3</id><hostname>127.0.0.256</hostname><port>9234</port></server>",
              "keeper_server.raft_configuration.server[2].hostname"}})
    {
        try
        {
            validate(valid + bad);
            ADD_FAILURE() << "accepted " << bad;
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::INVALID_CONFIG_PARAMETER) << e.message();
            EXPECT_NE(e.message().find(key), std::string::npos) << e.message();
        }
    }
}

#endif
