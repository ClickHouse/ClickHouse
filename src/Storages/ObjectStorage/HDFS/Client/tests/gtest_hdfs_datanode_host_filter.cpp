#include "config.h"

#if USE_HDFS

#include <gtest/gtest.h>

#include <Storages/ObjectStorage/HDFS/Client/ClientConfig.h>

#include <Common/Exception.h>
#include <Common/RemoteHostFilter.h>

#include <Poco/AutoPtr.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/DOM/Document.h>
#include <Poco/Util/XMLConfiguration.h>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int UNACCEPTABLE_URL;
}

namespace
{

bool isDatanodeAllowed(const HDFS::ClientSettings & settings, const String & host, UInt32 port)
{
    try
    {
        settings.checkDatanodeAddress(host, port);
        return true;
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::UNACCEPTABLE_URL) << host;
        return false;
    }
}

}

/// The namenode names the datanodes, so a client that is held to `remote_url_allow_hosts` checks every one of them.
/// Only a disk is not held to the list: a disk of the server configuration never, and a disk that was created with SQL
/// while the list does not allow its endpoint (it was created before the list excluded the endpoint, and it is kept).
TEST(HDFSDatanodeHostFilter, TheDatanodesAreCheckedForATableAndForADiskWhoseEndpointIsAllowed)
{
    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(R"CONFIG(<clickhouse>
    <remote_url_allow_hosts>
        <host>default</host>
        <host>namenode.example:9000</host>
        <host>datanode.example</host>
    </remote_url_allow_hosts>
</clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);

    RemoteHostFilter filter;
    filter.setValuesFromConfig(*config);

    const HDFS::Configuration configuration;

    /// A table, a table function, a database: whatever the namenode of the client is. With the namenode `default`
    /// the client connects to the one of `dfs.default.uri`, which the list is not asked about.
    const HDFS::ClientSettings table(configuration, HDFS::DatanodeHostFilter{.filter = &filter, .disk_endpoint = {}});
    EXPECT_TRUE(isDatanodeAllowed(table, "datanode.example", 9866));
    EXPECT_FALSE(isDatanodeAllowed(table, "other.example", 9866));
    EXPECT_FALSE(isDatanodeAllowed(table, "namenode.example", 9866));

    /// A disk that was created with SQL, and the list allows its endpoint.
    const HDFS::ClientSettings disk(
        configuration, HDFS::DatanodeHostFilter{.filter = &filter, .disk_endpoint = std::pair<String, UInt16>("namenode.example", 9000)});
    EXPECT_TRUE(isDatanodeAllowed(disk, "datanode.example", 9866));
    EXPECT_FALSE(isDatanodeAllowed(disk, "other.example", 9866));

    /// A disk that was created with SQL before the list excluded its endpoint.
    const HDFS::ClientSettings kept_disk(
        configuration, HDFS::DatanodeHostFilter{.filter = &filter, .disk_endpoint = std::pair<String, UInt16>("old.example", 9000)});
    EXPECT_TRUE(isDatanodeAllowed(kept_disk, "other.example", 9866));

    /// A disk of the server configuration, or a tool without the configuration of the server.
    const HDFS::ClientSettings not_checked(configuration);
    EXPECT_TRUE(isDatanodeAllowed(not_checked, "other.example", 9866));
}

#endif
