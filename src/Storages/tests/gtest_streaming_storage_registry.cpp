#include <gtest/gtest.h>

#include <filesystem>
#include <unistd.h>

#include <Common/ThreadStatus.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/DatabaseMemory.h>
#include <IO/SharedThreadPools.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTFunction.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageMergeTree.h>
#include <Storages/StreamingStorageRegistry.h>
#include <base/sanitizer_defs.h>

using namespace DB;


/// Each test generates fresh UUIDs, so concurrent or sequential tests
/// do not collide in the singleton registry.
class StreamingStorageRegistryTest : public ::testing::Test
{
protected:
    StreamingStorageRegistry & registry = StreamingStorageRegistry::instance();

    UUID uuid1 = UUIDHelpers::generateV4();
    UUID uuid2 = UUIDHelpers::generateV4();
};

TEST_F(StreamingStorageRegistryTest, RegisterAndUnregister)
{
    StorageID table("test_db", "table_reg", uuid1);

    ASSERT_NO_THROW(registry.registerTable(table));
    ASSERT_NO_THROW(registry.unregisterTable(table));
}

TEST_F(StreamingStorageRegistryTest, DuplicateRegisterThrows)
{
    StorageID table("test_db", "table_dup", uuid1);

    registry.registerTable(table);
    EXPECT_THROW(registry.registerTable(table), Exception);

    registry.unregisterTable(table);
}

/// LOGICAL_ERROR aborts in debug/sanitizer builds, so skip this test there.
#ifndef DEBUG_OR_SANITIZER_BUILD
TEST_F(StreamingStorageRegistryTest, UnregisterNonExistentThrows)
{
    StorageID table("test_db", "table_missing", uuid1);
    EXPECT_THROW(registry.unregisterTable(table), Exception);
}
#endif

TEST_F(StreamingStorageRegistryTest, SimpleRename)
{
    StorageID from("test_db", "old_name", uuid1);
    StorageID to("test_db", "new_name", uuid1);

    registry.registerTable(from);
    ASSERT_NO_THROW(registry.renameTable(from, to));
    ASSERT_NO_THROW(registry.unregisterTable(to));
}

/// LOGICAL_ERROR aborts in debug/sanitizer builds, so skip this test there.
#ifndef DEBUG_OR_SANITIZER_BUILD
TEST_F(StreamingStorageRegistryTest, RenameNonExistentThrows)
{
    StorageID from("test_db", "no_such_table", uuid1);
    StorageID to("test_db", "dest", uuid1);

    EXPECT_THROW(registry.renameTable(from, to), Exception);
}
#endif

/// Regression test for the A↔B batch-rename scenario.
///
/// SharedDatabaseCatalog::applyState renames streaming tables in sequence.
/// When two S3Queue tables swap names (e.g., during a dbt RENAME+EXCHANGE
/// workflow), the rename sequence is:
///   1. rename A → B   (table uuid1 gets name B)
///   2. rename B → A   (table uuid2 gets name A)
///
/// Before the UUID-based identity fix, the registry matched entries by name
/// only, so step 1 would silently collide with the existing entry for B.
/// After step 2 completed, only one of the two tables remained registered,
/// causing LOGICAL_ERROR on subsequent applyState retries.
///
/// With UUID-based tracking, each table is identified by its UUID, so both
/// survive the swap regardless of intermediate name collisions.
TEST_F(StreamingStorageRegistryTest, BatchRenameSwapPreservesBothTables)
{
    StorageID table_a("test_db", "queue_a", uuid1);
    StorageID table_b("test_db", "queue_b", uuid2);

    registry.registerTable(table_a);
    registry.registerTable(table_b);

    /// Step 1: rename A → B (table uuid1 now has name "queue_b")
    StorageID a_with_new_name("test_db", "queue_b", uuid1);
    ASSERT_NO_THROW(registry.renameTable(table_a, a_with_new_name));

    /// Step 2: rename B → A (table uuid2 now has name "queue_a")
    StorageID b_with_new_name("test_db", "queue_a", uuid2);
    ASSERT_NO_THROW(registry.renameTable(table_b, b_with_new_name));

    /// Both tables must still be registered — unregister must not throw.
    EXPECT_NO_THROW(registry.unregisterTable(a_with_new_name));
    EXPECT_NO_THROW(registry.unregisterTable(b_with_new_name));
}

/// Same swap but across different databases, which is what dbt does when it
/// renames __new → production and production → __backup in different schemas.
TEST_F(StreamingStorageRegistryTest, BatchRenameCrossDatabaseSwap)
{
    StorageID table_a("db_prod", "queue", uuid1);
    StorageID table_b("db_staging", "queue", uuid2);

    registry.registerTable(table_a);
    registry.registerTable(table_b);

    StorageID a_moved("db_staging", "queue", uuid1);
    ASSERT_NO_THROW(registry.renameTable(table_a, a_moved));

    StorageID b_moved("db_prod", "queue", uuid2);
    ASSERT_NO_THROW(registry.renameTable(table_b, b_moved));

    EXPECT_NO_THROW(registry.unregisterTable(a_moved));
    EXPECT_NO_THROW(registry.unregisterTable(b_moved));
}


namespace
{

/// The unit-test binary does not run the server's one-time registrations and pool initialization.
void initializeEnvironment()
{
    MainThreadStatus::getInstance();
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();
    getActivePartsLoadingThreadPool().initializeWithDefaultSettingsIfNotInitialized();
    getOutdatedPartsLoadingThreadPool().initializeWithDefaultSettingsIfNotInitialized();
    getUnexpectedPartsLoadingThreadPool().initializeWithDefaultSettingsIfNotInitialized();
    getPartsCleaningThreadPool().initializeWithDefaultSettingsIfNotInitialized();
}

/// A minimal MergeTree table; the data goes to a scratch directory relative to the default disk.
std::shared_ptr<StorageMergeTree> createStorage(const ContextMutablePtr & context, const StorageID & storage_id)
{
    StorageInMemoryMetadata metadata;

    ColumnsDescription columns;
    columns.add(ColumnDescription("x", std::make_shared<DataTypeUInt64>()));
    metadata.setColumns(columns);

    auto tuple_ast = makeASTFunction("tuple");
    metadata.sorting_key = KeyDescription::getKeyFromAST(tuple_ast, metadata.columns, {}, context);
    metadata.primary_key = KeyDescription::getKeyFromAST(tuple_ast, metadata.columns, {}, context);
    metadata.primary_key.definition_ast = nullptr;
    metadata.partition_key = KeyDescription::getKeyFromAST(nullptr, metadata.columns, {}, context);

    return std::make_shared<StorageMergeTree>(
        storage_id,
        "store/" + storage_id.getFullTableName() + "/",
        metadata,
        LoadingStrictnessLevel::ATTACH,
        context,
        /*date_column_name=*/"",
        MergeTreeData::MergingParams{},
        std::make_unique<MergeTreeSettings>(context->getMergeTreeSettings()));
}

/// How many tables to register. Many, so that any callback operating on a wrong or a destroyed
/// `StorageID` would visibly skip the tables it was supposed to shut down.
constexpr size_t tables_num = 64;

}

/// `StreamingStorageRegistry::shutdown` enqueues one callback per registered table, and the callbacks
/// run on the pool threads while the enqueue loop is running (and its loop variable is destroyed after
/// it). Each callback must own its own `StorageID` copy — the lambda must not capture the loop variable
/// by reference — otherwise it can operate on a wrong or a dangling id: some tables would be skipped
/// and the same table could be shut down several times.
TEST(StreamingStorageRegistry, ShutdownShutsDownEveryRegisteredTable)
{
    initializeEnvironment();

    const ContextMutablePtr context = getContext().context;
    DatabaseCatalog & catalog = DatabaseCatalog::instance();

    const String database_name = "gtest_streaming_registry_" + toString(::getpid());
    auto database = std::make_shared<DatabaseMemory>(database_name, context);
    catalog.attachDatabase(database_name, database);

    // Remove leftover scratch data directories of a previously crashed run of this test.
    if (auto disk = context->getDisk("default"))
    {
        const std::filesystem::path scratch_dir = disk->getPath() + "/store";
        if (std::filesystem::exists(scratch_dir))
            for (const auto & entry : std::filesystem::directory_iterator(scratch_dir))
                if (entry.is_directory() && entry.path().filename().string().starts_with("gtest_streaming_registry_"))
                    std::filesystem::remove_all(entry.path());
    }

    std::vector<std::shared_ptr<StorageMergeTree>> storages;
    for (size_t i = 0; i < tables_num; ++i)
    {
        const String table_name = "t" + toString(i);
        const StorageID storage_id(database_name, table_name);
        auto storage = createStorage(context, storage_id);
        database->createTable(context, table_name, storage, nullptr);
        StreamingStorageRegistry::instance().registerTable(storage_id);
        storages.push_back(std::move(storage));
    }

    StreamingStorageRegistry::instance().shutdown();

    size_t shut_down = 0;
    for (const auto & storage : storages)
        shut_down += storage->isShutdownCalled();
    EXPECT_EQ(shut_down, tables_num) << "not every registered table was shut down";

    catalog.detachDatabase(context, database_name, /* drop */ true, /* check_empty */ false);
}
