#include <gtest/gtest.h>
#include <Access/ReplicatedAccessStorage.h>
#include <Access/AccessChangesNotifier.h>
#include <Access/MemoryAccessStorage.h>
#include <Access/MultipleAccessStorage.h>
#include <Access/RowPolicy.h>
#include <Access/User.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperArgs.h>

using namespace DB;

namespace DB
{
namespace ErrorCodes
{
    extern const int NO_ZOOKEEPER;
}
}


TEST(ReplicatedAccessStorage, ShutdownWithFailedStartup)
{
    auto get_zk = []()
    {
        return std::shared_ptr<zkutil::ZooKeeper>();
    };

    AccessChangesNotifier changes_notifier;

    try
    {
        auto storage = ReplicatedAccessStorage("replicated", "/clickhouse/access", get_zk, changes_notifier, false, false);
    }
    catch (Exception & e)
    {
        if (e.code() != ErrorCodes::NO_ZOOKEEPER)
            throw;
    }
}

TEST(ReplicatedAccessStorage, MoveKeepsReferencesToMovedEntity)
{
    zkutil::ZooKeeperArgs args;
    args.implementation = "testkeeper";
    auto zookeeper = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(args);

    AccessChangesNotifier changes_notifier;
    /// No startPeriodicReloading(): the watching thread would also remove the moved user from the cache, racing with the move.
    auto replicated = std::make_shared<ReplicatedAccessStorage>(
        "replicated", "/clickhouse/access", [zookeeper] { return zookeeper; }, changes_notifier, false, false);
    auto memory = std::make_shared<MemoryAccessStorage>("memory", changes_notifier, false);
    MultipleAccessStorage storage;
    storage.setStorages({replicated, memory});

    auto user = std::make_shared<User>();
    user->setName("moved_user");
    UUID user_id = replicated->insert(user);

    auto policy = std::make_shared<RowPolicy>();
    policy->setFullName("policy", "db", "table");
    policy->to_roles.add(user_id);
    UUID policy_id = replicated->insert(policy);

    storage.moveAccessEntities({user_id}, "replicated", "memory");

    ASSERT_TRUE(memory->exists(user_id));
    EXPECT_FALSE(replicated->exists(user_id));
    EXPECT_TRUE(replicated->read<RowPolicy>(policy_id)->to_roles.match(user_id));
}
