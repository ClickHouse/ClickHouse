#include <gtest/gtest.h>

#include <Common/NamedCollections/NamedCollections.h>
#include <Common/tests/gtest_global_context.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <base/scope_guard.h>

#include <Poco/AutoPtr.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/Util/XMLConfiguration.h>

#include <map>

using namespace DB;

namespace
{

/// Whether a dictionary created with a DDL query presents the certificate through a named collection of the server
/// configuration with these keys.
bool presentsCertificateThroughConfigCollection(const std::map<String, String> & values)
{
    String xml = "<clickhouse><named_collections><c>";
    NamedCollection::Keys keys;
    for (const auto & [key, value] : values)
    {
        xml += "<" + key + ">" + value + "</" + key + ">";
        keys.insert(key);
    }
    xml += "</c></named_collections></clickhouse>";

    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
    auto collection = NamedCollectionFromConfig::create(*config, "c", "named_collections.c", keys);

    /// The restriction applies to the server only.
    const auto previous_application_type = getContext().context->getApplicationType();
    getContext().context->setApplicationType(Context::ApplicationType::SERVER);
    SCOPE_EXIT(getContext().context->setApplicationType(previous_application_type));

    return Cluster::canSendClientCertificateToHostsFromQuery(getContext().context, collection.get(), /* consult_setting= */ false);
}

}

TEST(Cluster, ClientCertificateOnlyThroughConfigCollectionWithHostAndPort)
{
    EXPECT_TRUE(presentsCertificateThroughConfigCollection({{"host", "h"}, {"port", "9440"}}));
    EXPECT_TRUE(presentsCertificateThroughConfigCollection({{"hostname", "h"}, {"port", "9440"}}));
    EXPECT_FALSE(presentsCertificateThroughConfigCollection({{"port", "9440"}}));
    EXPECT_FALSE(presentsCertificateThroughConfigCollection({{"host", "h"}}));
    EXPECT_FALSE(presentsCertificateThroughConfigCollection({{"addresses_expr", "h:9440"}, {"port", "9440"}}));
    EXPECT_FALSE(presentsCertificateThroughConfigCollection({{"addresses_expr", "h:9440"}, {"host", "h"}, {"port", "9440"}}));
}
