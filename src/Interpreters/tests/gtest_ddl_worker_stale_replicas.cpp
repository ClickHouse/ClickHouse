#include <Core/ServerUUID.h>
#include <Interpreters/DDLWorker.h>
#include <Common/ZooKeeper/TestKeeper.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperArgs.h>
#include <Common/tests/gtest_global_context.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <ctime>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <utility>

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
    using DDLWorker::max_id;

    void setZooKeeper(zkutil::ZooKeeperPtr zookeeper)
    {
        std::lock_guard lock(zookeeper_mutex);
        current_zookeeper = std::move(zookeeper);
    }

    void startCleanupThread() { cleanup_thread = std::make_unique<ThreadFromGlobalPool>([this] { runCleanupThread(); }); }
    void requestCleanup() { cleanup_event->set(); }
};

constexpr Int64 day = 86400;

zkutil::ZooKeeperArgs testKeeperArgs()
{
    zkutil::ZooKeeperArgs args;
    args.implementation = "testkeeper";
    return args;
}

/// Forwards to `TestKeeper`; reports `CHECK_STAT` as `check_stat`. `before_remove` runs once, before the first `multi`
/// with a remove, to change a node between the cleanup's read and its removal.
class InterleavingKeeper final : public Coordination::IKeeper
{
public:
    explicit InterleavingKeeper(bool check_stat_)
        : impl(std::make_unique<Coordination::TestKeeper>(testKeeperArgs()))
        , check_stat(check_stat_)
    {
    }

    std::function<void(Coordination::IKeeper &)> before_remove;

    bool isExpired() const override { return impl->isExpired(); }
    silk::FiberEvent & getExpiredEvent() override { return impl->getExpiredEvent(); }
    std::optional<int8_t> getConnectedNodeIdx() const override { return impl->getConnectedNodeIdx(); }
    String getConnectedHostPort() const override { return impl->getConnectedHostPort(); }
    int64_t getConnectionXid() const override { return impl->getConnectionXid(); }
    int64_t getSessionID() const override { return impl->getSessionID(); }
    int64_t getLastZXIDSeen() const override { return impl->getLastZXIDSeen(); }
    bool isFeatureEnabled(KeeperFeatureFlag flag) const override
    {
        return flag == KeeperFeatureFlag::CHECK_STAT ? check_stat : impl->isFeatureEnabled(flag);
    }
    void finalize(const String & reason) override { impl->finalize(reason); }

    void create(
        const String & path,
        const String & data,
        bool is_ephemeral,
        bool is_sequential,
        const Coordination::ACLs & acls,
        Coordination::CreateCallback callback) override
    {
        impl->create(path, data, is_ephemeral, is_sequential, acls, std::move(callback));
    }
    void remove(const String & path, int32_t version, Coordination::RemoveCallback callback) override
    {
        impl->remove(path, version, std::move(callback));
    }
    void removeRecursive(const String & path, uint32_t remove_nodes_limit, Coordination::RemoveRecursiveCallback callback) override
    {
        impl->removeRecursive(path, remove_nodes_limit, std::move(callback));
    }
    void listRecursive(const String & path, uint32_t nodes_limit, Coordination::ListRecursiveCallback callback) override
    {
        impl->listRecursive(path, nodes_limit, std::move(callback));
    }
    void listWithOptions(
        const String & path,
        const Coordination::ListOptions & options,
        Coordination::ListWithOptionsCallback callback,
        Coordination::WatchCallbackPtrOrEventPtr watch) override
    {
        impl->listWithOptions(path, options, std::move(callback), std::move(watch));
    }
    void exists(const String & path, Coordination::ExistsCallback callback, Coordination::WatchCallbackPtrOrEventPtr watch) override
    {
        impl->exists(path, std::move(callback), std::move(watch));
    }
    void get(const String & path, Coordination::GetCallback callback, Coordination::WatchCallbackPtrOrEventPtr watch) override
    {
        impl->get(path, std::move(callback), std::move(watch));
    }
    void set(const String & path, const String & data, int32_t version, Coordination::SetCallback callback) override
    {
        impl->set(path, data, version, std::move(callback));
    }
    void list(
        const String & path,
        Coordination::ListRequestType list_request_type,
        Coordination::ListCallback callback,
        Coordination::WatchCallbackPtrOrEventPtr watch,
        bool with_stat,
        bool with_data) override
    {
        impl->list(path, list_request_type, std::move(callback), std::move(watch), with_stat, with_data);
    }
    void check(const String & path, int32_t version, Coordination::CheckCallback callback) override
    {
        impl->check(path, version, std::move(callback));
    }
    void sync(const String & path, Coordination::SyncCallback callback) override { impl->sync(path, std::move(callback)); }
    void reconfig(
        std::string_view joining,
        std::string_view leaving,
        std::string_view new_members,
        int32_t version,
        Coordination::ReconfigCallback callback) override
    {
        impl->reconfig(joining, leaving, new_members, version, std::move(callback));
    }
    void multi(std::span<const Coordination::RequestPtr> requests, Coordination::MultiCallback callback) override
    {
        runBeforeRemove(requests);
        impl->multi(requests, std::move(callback));
    }
    void multi(const Coordination::Requests & requests, Coordination::MultiCallback callback) override
    {
        runBeforeRemove(requests);
        impl->multi(requests, std::move(callback));
    }
    void getACL(const String & path, Coordination::GetACLCallback callback) override { impl->getACL(path, std::move(callback)); }

private:
    void runBeforeRemove(std::span<const Coordination::RequestPtr> requests)
    {
        auto is_remove = [](const Coordination::RequestPtr & request)
        { return dynamic_cast<const Coordination::RemoveRequest *>(request.get()) != nullptr; };
        if (before_remove && std::ranges::any_of(requests, is_remove))
            std::exchange(before_remove, {})(*impl);
    }

    std::unique_ptr<Coordination::IKeeper> impl;
    bool check_stat;
};

/// The client and the decorator it talks to (owned by the client).
std::pair<zkutil::ZooKeeperPtr, InterleavingKeeper *> makeInterleavingClient(bool check_stat)
{
    ServerUUID::setRandomForUnitTests();
    auto keeper = std::make_shared<InterleavingKeeper *>(nullptr);
    auto zookeeper = zkutil::ZooKeeper::createFromImpl([keeper, check_stat]
    {
        auto impl = std::make_unique<InterleavingKeeper>(check_stat);
        *keeper = impl.get();
        return impl;
    });
    return {zookeeper, *keeper};
}

/// Removes `path` and creates it again, as another server's cleanup and `createReplicaDirs` would.
void recreate(Coordination::IKeeper & keeper, const String & path)
{
    auto removed = std::make_shared<std::promise<Coordination::Error>>();
    keeper.remove(path, -1, [removed](const Coordination::RemoveResponse & response) { removed->set_value(response.error); });
    ASSERT_EQ(removed->get_future().get(), Coordination::Error::ZOK);

    auto created = std::make_shared<std::promise<Coordination::Error>>();
    keeper.create(
        path, "", /*is_ephemeral=*/ false, /*is_sequential=*/ false, {},
        [created](const Coordination::CreateResponse & response) { created->set_value(response.error); });
    ASSERT_EQ(created->get_future().get(), Coordination::Error::ZOK);
}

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

    /// Exactly 24 hours after the first sighting the replicas are not stale yet.
    worker.cleanupStaleReplicas(now + day, zookeeper);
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

TEST(DDLWorker, StaleReplicaRemovalDeletesOnlyTheNodeThatWasRead)
{
    const Int64 now = time(nullptr) + 2 * day;

    /// With `CHECK_STAT`: the re-created node has the version of the node that was read, only another `czxid`.
    {
        auto [zookeeper, keeper] = makeInterleavingClient(/*check_stat=*/ true);
        TestDDLWorker worker(getContext().context);
        zookeeper->createAncestors("/ddl/replicas/");
        zookeeper->create("/ddl/replicas/a:9000", "", zkutil::CreateMode::Persistent);
        Coordination::Stat stat;
        ASSERT_TRUE(zookeeper->exists("/ddl/replicas/a:9000", &stat));
        const auto czxid = stat.czxid;

        worker.cleanupStaleReplicas(now, zookeeper);
        keeper->before_remove = [](Coordination::IKeeper & impl) { recreate(impl, "/ddl/replicas/a:9000"); };
        worker.cleanupStaleReplicas(now + day + 1, zookeeper);
        ASSERT_TRUE(zookeeper->exists("/ddl/replicas/a:9000", &stat));
        EXPECT_NE(stat.czxid, czxid);
    }

    /// Without `CHECK_STAT` no node is removed.
    {
        auto zookeeper = makeInterleavingClient(/*check_stat=*/ false).first;
        TestDDLWorker worker(getContext().context);
        zookeeper->createAncestors("/ddl/replicas/");
        for (const auto * host : {"claimed:9000", "never_claimed:9000"})
            zookeeper->create(fmt::format("/ddl/replicas/{}", host), "", zkutil::CreateMode::Persistent);
        /// A claim sets the node.
        zookeeper->set("/ddl/replicas/claimed:9000", "");

        worker.cleanupStaleReplicas(now, zookeeper);
        worker.cleanupStaleReplicas(now + day + 1, zookeeper);
        EXPECT_TRUE(zookeeper->exists("/ddl/replicas/claimed:9000"));
        EXPECT_TRUE(zookeeper->exists("/ddl/replicas/never_claimed:9000"));
    }
}

TEST(DDLWorker, CleanupThatLostItsSessionIsRepeated)
{
    const String entry_path = "/ddl/queue/query-0000000000";
    auto make_client_with_entry = [&](std::function<void(Coordination::IKeeper &)> before_remove)
    {
        auto [zookeeper, keeper] = makeInterleavingClient(/*check_stat=*/ false);
        zookeeper->createAncestors(entry_path + "/finished/");
        zookeeper->create(entry_path + "/active", "", zkutil::CreateMode::Persistent);
        zookeeper->create(entry_path + "/finished/host:9000", "0", zkutil::CreateMode::Persistent);
        keeper->before_remove = std::move(before_remove);
        return zookeeper;
    };

    std::promise<void> session_lost;
    std::promise<void> cleanup_repeated;
    TestDDLWorker worker(getContext().context);
    /// The entry is outdated: `max_tasks_in_queue` is 1000.
    worker.max_id = 2000;

    /// The session is lost after the cleanup removed `active` and before it removes `finished`.
    worker.setZooKeeper(make_client_with_entry([&](Coordination::IKeeper & impl)
    {
        impl.finalize("the session is lost during the cleanup");
        session_lost.set_value();
    }));
    worker.startCleanupThread();
    worker.requestCleanup();
    session_lost.get_future().wait();

    /// What the main thread does after a reconnect, long before `cleanup_delay_period` (60 seconds) has passed.
    auto zookeeper = make_client_with_entry([&](Coordination::IKeeper &) { cleanup_repeated.set_value(); });
    worker.setZooKeeper(zookeeper);
    worker.requestCleanup();
    ASSERT_EQ(cleanup_repeated.get_future().wait_for(std::chrono::seconds(10)), std::future_status::ready);

    worker.shutdown();
    EXPECT_FALSE(zookeeper->exists(entry_path));
}
