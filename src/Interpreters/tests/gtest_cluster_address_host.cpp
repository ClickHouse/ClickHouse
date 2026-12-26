#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Interpreters/Cluster.h>

#include <Poco/AutoPtr.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/Util/XMLConfiguration.h>

#include <fmt/format.h>


namespace DB::ErrorCodes
{
    extern const int INVALID_CONFIG_PARAMETER;
}

namespace
{
    DB::Cluster::Address addressWithHost(const std::string & host)
    {
        Poco::XML::DOMParser dom_parser;
        Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(fmt::format(
            "<clickhouse><remote_servers><c><shard><replica><host>{}</host><port>9000</port></replica></shard></c></remote_servers></clickhouse>",
            host));
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
        return DB::Cluster::Address(*config, "remote_servers.c.shard.replica", "c", "", 1, 1, /* treat_local_port_as_remote = */ true);
    }
}

/// A replica host that cannot be a host fails when the cluster is loaded, so a server does not start with it (issue #46918).
TEST(ClusterAddress, RejectsInvalidHost)
{
    for (const std::string host : {" 127.0.0.1", "127.0.0.1 ", " localhost", "", "127.0.0.256"})
    {
        try
        {
            addressWithHost(host);
            ADD_FAILURE() << "host [" << host << "] was accepted";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::INVALID_CONFIG_PARAMETER) << e.message();
            EXPECT_NE(e.message().find("remote_servers.c.shard.replica.host"), std::string::npos) << e.message();
        }
    }
}

/// Unlike a ZooKeeper host, a replica host has its port apart, so a bare IPv6 address works.
TEST(ClusterAddress, AcceptsValidHosts)
{
    for (const std::string host : {"127.0.0.1", "localhost", "keeper_1", "::1", "[::1]"})
        EXPECT_EQ(addressWithHost(host).host_name, host);
}

/// A config reload checks the hosts of every cluster before it replaces the live config, in both shard forms;
/// a discovery cluster has no fixed hosts to check.
TEST(ClusterAddress, ValidateHostsChecksEveryCluster)
{
    auto validate = [](const std::string & remote_servers)
    {
        Poco::XML::DOMParser dom_parser;
        Poco::AutoPtr<Poco::XML::Document> document
            = dom_parser.parseString("<clickhouse><remote_servers>" + remote_servers + "</remote_servers></clickhouse>");
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
        DB::Clusters::validateHosts(*config);
    };
    const std::string valid = "<a><shard><replica><host>127.0.0.1</host><port>9000</port></replica>"
                              "<replica><host>localhost</host><port>9000</port></replica></shard></a>"
                              "<d><discovery><path>/clickhouse/discovery/d</path></discovery></d>";
    EXPECT_NO_THROW(validate(valid));

    for (const auto & [bad, key] : std::initializer_list<std::pair<std::string, std::string>>{
             {"<b><shard><replica><host>127.0.0.1</host></replica><replica><host> 127.0.0.1</host></replica></shard></b>",
              "remote_servers.b.shard.replica[1].host"},
             {"<b><node><host>127.0.0.256</host></node></b>", "remote_servers.b.node.host"}})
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
