#include <Access/SettingsProfilesInfo.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Common/tests/gtest_global_context.h>
#include <Poco/Util/XMLConfiguration.h>
#include <gtest/gtest.h>

#include <barrier>
#include <cstdlib>
#include <sstream>
#include <thread>

namespace
{
void rebuildClustersWithConcurrentProfile()
{
    using namespace DB;
    auto context = getMutableContext().context;
    auto make_config = [](unsigned port)
    {
        std::ostringstream xml;
        xml << "<clickhouse><tcp_port>9000</tcp_port><remote_servers><snapshot>"
            << "<shard><replica><host>127.0.0.1</host><port>" << port
            << "</port></replica></shard></snapshot></remote_servers></clickhouse>";
        std::istringstream input(xml.str());
        return Context::ConfigurationPtr(new Poco::Util::XMLConfiguration(input));
    };
    auto first = make_config(9001);
    auto second = make_config(9002);
    context->setConfig(first);

    SettingsProfilesInfo profile(context->getAccessControl());
    profile.settings.emplace_back("log_comment", String("cluster snapshot regression"));
    std::barrier<> start(2);
    std::jthread writer([&](std::stop_token stop)
    {
        start.arrive_and_wait();
        do
        {
            /// The system-profile path replaces the implementation even when cluster settings are unchanged.
            context->setCurrentProfiles(profile, /*check_constraints=*/false);
        }
        while (!stop.stop_requested());
    });
    start.arrive_and_wait();

    /// Exercise lazy initialization before the first configuration-reloader update.
    EXPECT_EQ(context->getClusters().size(), 1);
    for (size_t iteration = 0; iteration < 1000; ++iteration)
    {
        /// The DNS updater invokes this same entry point when an address changes.
        context->reloadClusterConfig();
        EXPECT_EQ(context->getCluster("snapshot", /*treat_local_port_as_remote=*/true)->getShardsInfo().size(), 1);
        context->setClustersConfig(iteration % 2 ? first : second, /*enable_discovery=*/false);
        EXPECT_EQ(context->getCluster("snapshot")->getShardsInfo().size(), 1);
    }
    writer.request_stop();
    writer.join();
    std::_Exit(::testing::Test::HasFailure() ? EXIT_FAILURE : EXIT_SUCCESS);
}
}

TEST(SettingsClusterSnapshotDeathTest, RebuildsWithConcurrentProfile)
{
    /// A subprocess keeps the process-wide global context and cluster configuration isolated from other tests.
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    ASSERT_EXIT(rebuildClustersWithConcurrentProfile(), ::testing::ExitedWithCode(EXIT_SUCCESS), "");
}
