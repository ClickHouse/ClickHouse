#include <Interpreters/DDLWorker.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperArgs.h>
#include <Common/tests/gtest_global_context.h>

#include <gtest/gtest.h>

#include <ctime>

using namespace DB;

namespace
{

class TestDDLWorker : public DDLWorker
{
public:
    explicit TestDDLWorker(ContextPtr context_)
        : DDLWorker(1, "/ddl/queue", "/ddl/replicas", context_, nullptr, "", "default")
    {
    }

    using DDLWorker::cleanupStaleReplicas;
};

constexpr Int64 day = 86400;

}

TEST(DDLWorker, StaleReplicaIsRemovedOnlyAfterObservedInactivity)
{
    zkutil::ZooKeeperArgs args;
    args.implementation = "testkeeper";
    auto zookeeper = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(args);
    TestDDLWorker worker(getContext().context);

    zookeeper->createAncestors("/ddl/replicas/");
    for (const auto * host : {"dead:9000", "flapping:9000", "active:9000"})
        zookeeper->create(fmt::format("/ddl/replicas/{}", host), "", zkutil::CreateMode::Persistent);
    zookeeper->create("/ddl/replicas/active:9000/active", "", zkutil::CreateMode::Ephemeral);

    /// Two days later the nodes' mtime is old, as for any server that has been up for more than a day.
    const Int64 now = time(nullptr) + 2 * day;

    /// A replica that has just lost its `active` node is not stale yet.
    worker.cleanupStaleReplicas(now, zookeeper);
    ASSERT_TRUE(zookeeper->exists("/ddl/replicas/dead:9000"));
    ASSERT_TRUE(zookeeper->exists("/ddl/replicas/flapping:9000"));

    /// The flapping replica claims itself (the claim multi creates `active` and sets the node) and loses its session.
    zookeeper->create("/ddl/replicas/flapping:9000/active", "", zkutil::CreateMode::Ephemeral);
    zookeeper->set("/ddl/replicas/flapping:9000", "");
    zookeeper->remove("/ddl/replicas/flapping:9000/active");

    worker.cleanupStaleReplicas(now + day + 1, zookeeper);
    EXPECT_FALSE(zookeeper->exists("/ddl/replicas/dead:9000"));
    EXPECT_TRUE(zookeeper->exists("/ddl/replicas/flapping:9000"));
    EXPECT_TRUE(zookeeper->exists("/ddl/replicas/active:9000"));

    worker.cleanupStaleReplicas(now + 2 * day + 2, zookeeper);
    EXPECT_FALSE(zookeeper->exists("/ddl/replicas/flapping:9000"));
    EXPECT_TRUE(zookeeper->exists("/ddl/replicas/active:9000"));
}
