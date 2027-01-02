#include <Access/AccessControl.h>
#include <Access/AccessRights.h>
#include <Access/ContextAccess.h>
#include <Access/EffectiveAccessRightsCache.h>
#include <Access/EnabledRolesInfo.h>
#include <Access/User.h>
#include <Core/Settings.h>
#include <gtest/gtest.h>
#include <atomic>
#include <barrier>
#include <thread>
#include <vector>

using namespace DB;

namespace
{
struct Snapshot
{
    UserPtr user = std::make_shared<User>();
    std::shared_ptr<const EnabledRolesInfo> roles = std::make_shared<EnabledRolesInfo>();
    std::shared_ptr<const AccessRights> access = std::make_shared<AccessRights>();
    std::shared_ptr<const AccessRights> implicit = std::make_shared<AccessRights>();

    void store(const EffectiveAccessRightsCache::Handle & handle, const ImplicitExpansionSettings & settings = {}) const
    {
        handle.store(user, roles, settings, access, implicit);
    }
};

struct Registry
{
    std::mutex mutex;
    EffectiveAccessRightsCache cache{mutex};

    EffectiveAccessRightsCache::Handle subscribe(const UUID & id = UUID{UInt128{1}})
    {
        std::lock_guard lock{cache.getMutex()};
        return cache.registerContext(id);
    }
};
}

TEST(EffectiveAccessRightsCache, ReusesUpdatedRightsAcrossDistinctContexts)
{
    AccessControl control;
    control.addMemoryStorage("test", /*allow_backup_=*/ false);
    auto user = std::make_shared<User>();
    user->setName("cache_user");
    const auto id = control.insert(user);
    auto get_context = [&](const String & database, const std::shared_ptr<const AccessRightsElements> & grants = nullptr)
    {
        return control.getContextAccess(
            {id, /*full_access_=*/ false, /*use_default_roles_=*/ true, {}, {}, grants, Settings{}, database, ClientInfo{}, {}});
    };

    const auto first = get_context("db1");
    const auto second = get_context("db2");
    const auto restricted = get_context("db1", std::make_shared<AccessRightsElements>());
    ASSERT_NE(first, second);
    const auto original = first->getAccessRights();

    auto updated = std::make_shared<User>(*user);
    updated->access.grant(AccessType::SELECT, "db1", "t");
    ASSERT_TRUE(control.update(id, [&](const auto &, const auto &) { return updated; }));

    EXPECT_NE(first->getAccessRights(), original);
    EXPECT_EQ(first->getAccessRights(), second->getAccessRights());
    EXPECT_EQ(first->getAccessRightsWithImplicit(), second->getAccessRightsWithImplicit());
    EXPECT_TRUE(first->getAccessRights()->isGranted(AccessType::SELECT, "db1", "t"));
    EXPECT_TRUE(second->getAccessRightsWithImplicit()->isGranted(AccessType::SHOW_TABLES, "db1", "t"));
    EXPECT_FALSE(restricted->getAccessRights()->isGranted(AccessType::SELECT, "db1", "t"));
    EXPECT_FALSE(restricted->getAccessRightsWithImplicit()->isGranted(AccessType::SHOW_TABLES, "db1", "t"));
}

TEST(EffectiveAccessRightsCache, OnlyCompatibleContextsActivateSharing)
{
    Registry roles_a;
    Registry roles_b;
    Snapshot snapshot;
    auto first = roles_a.subscribe();
    auto other_user = roles_a.subscribe(UUID{UInt128{2}});
    auto other_roles = roles_b.subscribe();
    EXPECT_FALSE(first.isShared());
    snapshot.store(first);

    {
        auto peer = roles_a.subscribe();
        EXPECT_TRUE(first.isShared());
        EXPECT_FALSE(other_user.isShared());
        EXPECT_FALSE(other_roles.isShared());
        EXPECT_FALSE(peer.find(snapshot.user, snapshot.roles, {}));
        snapshot.store(first);
        auto found = peer.find(snapshot.user, snapshot.roles, {});
        ASSERT_TRUE(found);
        EXPECT_EQ(found->access, snapshot.access);
        EXPECT_EQ(found->access_with_implicit, snapshot.implicit);
    }
    EXPECT_FALSE(first.isShared());
    EXPECT_FALSE(first.find(snapshot.user, snapshot.roles, {}));
}

TEST(EffectiveAccessRightsCache, ValidatesUserRoleAndSettingsSnapshots)
{
    Registry registry;
    Snapshot snapshot;
    auto first = registry.subscribe();
    auto second = registry.subscribe();
    snapshot.store(first);
    EXPECT_FALSE(second.find(std::make_shared<User>(), snapshot.roles, {}));
    EXPECT_FALSE(second.find(snapshot.user, std::make_shared<EnabledRolesInfo>(), {}));

    for (unsigned bits = 0; bits < 16; ++bits)
    {
        ImplicitExpansionSettings settings{bool(bits & 1), bool(bits & 2), bool(bits & 4), bool(bits & 8)};
        snapshot.store(first, settings);
        EXPECT_TRUE(second.find(snapshot.user, snapshot.roles, settings));
        for (auto flag : {&ImplicitExpansionSettings::select_from_system_db_requires_grant,
                          &ImplicitExpansionSettings::select_from_information_schema_requires_grant,
                          &ImplicitExpansionSettings::user_query_log_enabled,
                          &ImplicitExpansionSettings::table_engines_require_grant})
        {
            auto changed_settings = settings;
            changed_settings.*flag = !(changed_settings.*flag);
            EXPECT_FALSE(second.find(snapshot.user, snapshot.roles, changed_settings));
        }
    }
}

TEST(EffectiveAccessRightsCache, MovingHandlesPreservesRegistrationCounts)
{
    Registry registry;
    auto first = registry.subscribe();
    auto second = registry.subscribe();
    auto moved = std::move(second);
    EXPECT_TRUE(first.isShared());
    EXPECT_TRUE(moved.isShared());
    moved = std::move(first);
    EXPECT_FALSE(moved.isShared());
    first = registry.subscribe();
    EXPECT_TRUE(moved.isShared());
    first = {};
    EXPECT_FALSE(moved.isShared());
}

TEST(EffectiveAccessRightsCache, ResultsDoNotOutliveTheirOwners)
{
    Registry registry;
    auto first = registry.subscribe();
    auto second = registry.subscribe();
    Snapshot snapshot;
    snapshot.store(first);
    std::weak_ptr<const AccessRights> weak_access = snapshot.access;
    snapshot.access.reset();
    EXPECT_TRUE(weak_access.expired());
    EXPECT_FALSE(second.find(snapshot.user, snapshot.roles, {}));
}

TEST(EffectiveAccessRightsCache, RegistrationsCanOutliveRegistry)
{
    EffectiveAccessRightsCache::Handle first;
    EffectiveAccessRightsCache::Handle second;
    Snapshot snapshot;
    {
        Registry registry;
        first = registry.subscribe();
        second = registry.subscribe();
        snapshot.store(first);
    }
    EXPECT_TRUE(second.find(snapshot.user, snapshot.roles, {}));
    first = {};
    EXPECT_FALSE(second.isShared());
}

TEST(EffectiveAccessRightsCache, ConcurrentVersionsCannotMixResults)
{
    Registry registry;
    auto keeper = registry.subscribe();
    constexpr size_t threads_count = 4;
    constexpr size_t iterations = 10000;
    std::barrier<> start(threads_count);
    std::atomic<bool> valid = true;
    std::vector<std::thread> threads;
    for (size_t i = 0; i < threads_count; ++i)
    {
        threads.emplace_back([&]
        {
            Snapshot snapshot;
            start.arrive_and_wait();
            for (size_t j = 0; j < iterations; ++j)
            {
                auto handle = registry.subscribe();
                snapshot.store(handle);
                auto found = handle.find(snapshot.user, snapshot.roles, {});
                if (found && (found->access != snapshot.access || found->access_with_implicit != snapshot.implicit))
                    valid = false;
            }
        });
    }
    for (auto & thread : threads)
        thread.join();
    EXPECT_TRUE(valid);
    EXPECT_FALSE(keeper.isShared());
}
