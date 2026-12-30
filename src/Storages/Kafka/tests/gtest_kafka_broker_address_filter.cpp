#include <gtest/gtest.h>
#include <config.h>

#if USE_KAFKA

#include <Storages/Kafka/Clients/Cluster.h>
#include <Storages/Kafka/StorageKafkaUtils.h>

#include <Common/Exception.h>
#include <Common/RemoteHostFilter.h>

#include <Poco/AutoPtr.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/DOM/Document.h>
#include <Poco/Util/XMLConfiguration.h>

#include <utility>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int UNACCEPTABLE_URL;
}

/// The list of brokers of a table is checked against the filter when the table is created, and the address of every
/// connection is checked again before the connection is made. A broker that is allowed in the list has to be allowed
/// for its connection as well: the client has an IPv6 address without the brackets, and the filter is asked about it
/// with them, as it is for the list.
TEST(KafkaBrokerAddressFilter, ABrokerOfTheListIsAllowedForItsConnection)
{
    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(R"CONFIG(<clickhouse>
    <remote_url_allow_hosts>
        <host>[::1]</host>
        <host>[2001:db8::1]:9093</host>
        <host>broker.example</host>
        <host>127.0.0.1:9092</host>
    </remote_url_allow_hosts>
</clickhouse>)CONFIG");
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);

    RemoteHostFilter filter;
    filter.setValuesFromConfig(*config);

    for (const String entry : {"[::1]:9092", "[::1]", "[2001:db8::1]:9093", "broker.example:19092", "127.0.0.1"})
    {
        /// This is how `StorageKafkaUtils::validateBrokerList` checks an entry of the list, and what it gives to the client.
        const String checked_entry = filter.checkAndGetCanonicalHostAndPort(entry, 9092, "Kafka broker");
        const auto address = Kafka::parseBrokerAddress(checked_entry);
        EXPECT_NO_THROW(StorageKafkaUtils::checkBrokerAddress(filter, address.host, address.port)) << entry;
    }

    /// The brokers name these addresses in the metadata, and the list does not allow them.
    const std::vector<std::pair<String, UInt16>> refused
        = {{"::2", 9092}, {"2001:db8::1", 9092}, {"other.example", 9092}, {"127.0.0.1", 9093}};
    for (const auto & [host, port] : refused)
    {
        try
        {
            StorageKafkaUtils::checkBrokerAddress(filter, host, port);
            FAIL() << "The address " << host << " with the port " << port << " is allowed";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::UNACCEPTABLE_URL) << host;
        }
    }
}

#endif
