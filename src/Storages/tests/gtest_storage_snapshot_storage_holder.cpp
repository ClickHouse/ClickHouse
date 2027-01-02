#include <gtest/gtest.h>

#include <functional>

#include <Databases/DatabaseMemory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageSnapshot.h>
#include <Common/tests/gtest_global_context.h>
#include <base/scope_guard.h>

/// StorageSnapshot refers to its storage without owning it, which is sound only while the caller that
/// took the snapshot keeps a StoragePtr. StorageAlias breaks that: it hands out a snapshot of the table
/// it points at, which its own caller neither owns nor locks, so the target could be dropped and
/// destroyed under a running query (heap-use-after-free in IStorage::getStorageID, STID 2350-8243).
/// So its snapshot and its metadata own the target. These tests assert that through weak_ptr expiry,
/// which is deterministic and needs no sanitizer.

namespace
{

using namespace DB;

/// The cheapest storage that can serve the base getStorageSnapshot is enough: a real engine would only add a
/// Context and a disk to the fixture.
class StorageForSnapshotHolderTest final : public IStorage
{
public:
    explicit StorageForSnapshotHolderTest(const StorageID & id) : IStorage(id) { }
    std::string getName() const override { return "StorageForSnapshotHolderTest"; }
};

StoragePtr makeStorage(const String & database, const String & table)
{
    return std::make_shared<StorageForSnapshotHolderTest>(StorageID{database, table});
}

}

namespace
{

/// Both StorageAlias accessors have to pin, so the two arms below differ only in which one they call.
/// `take_snapshot` receives the alias rather than capturing it, because the alias must be constructed
/// after the target is attached.
void assertStorageAliasPinsItsTarget(
    const String & database_name,
    const std::function<StorageSnapshotPtr(const StorageAlias &, ContextPtr)> & take_snapshot)
{
    auto context = getContext().context;

    auto database = std::make_shared<DatabaseMemory>(database_name, context);
    DatabaseCatalog::instance().attachDatabase(database_name, database);
    SCOPE_EXIT({ DatabaseCatalog::instance().detachDatabase(context, database_name, false, false); });

    auto target = makeStorage(database_name, "target");
    std::weak_ptr<const IStorage> weak_target = target;
    database->attachTable(context, "target", target, {});
    target.reset();

    /// An alias owns nothing and resolves its target through DatabaseCatalog on every access, so this
    /// is the whole ownership state a query has when it reads through one.
    auto alias = std::make_shared<StorageAlias>(StorageID{database_name, "alias"}, context, database_name, "target");
    auto snapshot = take_snapshot(*alias, context);

    /// Detaching releases the catalog's own StoragePtr, which is what DROP does before the background
    /// worker destroys the table: DatabaseCatalog::getTablesToDrop frees it as soon as no one else
    /// owns it. So from here the snapshot's token is the only thing that can keep the target alive.
    database->detachTable(context, "target");

    ASSERT_FALSE(weak_target.expired());
    EXPECT_EQ(snapshot->storage.getStorageID().getFullTableName(), database_name + ".target");

    snapshot.reset();
    EXPECT_TRUE(weak_target.expired());
}

}

TEST(StorageSnapshotStorageHolder, StorageAliasPinsTheTargetItHandsOut)
{
    assertStorageAliasPinsItsTarget(
        "test_storage_alias_holder_db",
        [](const StorageAlias & alias, ContextPtr context)
        { return alias.getStorageSnapshot(std::make_shared<StorageInMemoryMetadata>(), context); });
}

TEST(StorageSnapshotStorageHolder, StorageAliasPinsTheTargetForASnapshotWithoutData)
{
    assertStorageAliasPinsItsTarget(
        "test_storage_alias_holder_without_data_db",
        [](const StorageAlias & alias, ContextPtr context)
        { return alias.getStorageSnapshotWithoutData(std::make_shared<StorageInMemoryMetadata>(), context); });
}

TEST(StorageSnapshotStorageHolder, StorageAliasMetadataPinsTheTarget)
{
    const String database_name = "test_storage_alias_holder_metadata_db";
    auto context = getContext().context;

    auto database = std::make_shared<DatabaseMemory>(database_name, context);
    DatabaseCatalog::instance().attachDatabase(database_name, database);
    SCOPE_EXIT({ DatabaseCatalog::instance().detachDatabase(context, database_name, false, false); });

    auto target = makeStorage(database_name, "target");
    std::weak_ptr<const IStorage> weak_target = target;
    database->attachTable(context, "target", target, {});
    target.reset();

    auto alias = std::make_shared<StorageAlias>(StorageID{database_name, "alias"}, context, database_name, "target");
    StorageMetadataHandle metadata = alias->getInMemoryMetadataPtr(context, false);

    /// From here only the metadata can keep the target alive.
    database->detachTable(context, "target");
    EXPECT_FALSE(weak_target.expired());

    metadata = nullptr;
    EXPECT_TRUE(weak_target.expired());
}
