#include <gtest/gtest.h>

#include <config.h>

#if USE_AVRO

#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/RemoveOrphanFilesExecute.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>

#include <unistd.h>

#include <filesystem>
#include <optional>
#include <string>

namespace fs = std::filesystem;
using namespace DB;
using Iceberg::OrphanCleanupLease;

namespace
{

class OrphanCleanupLeaseTest : public ::testing::Test
{
protected:
    void SetUp() override
    {
        root = fs::temp_directory_path() / ("ch_gtest_iceberg_orphan_cleanup_lease_" + std::to_string(::getpid()));
        fs::remove_all(root);
        fs::create_directories(root / "table");
        object_storage = std::make_shared<LocalObjectStorage>(
            LocalObjectStorageSettings("test_iceberg_orphan_cleanup_lease", root.string(), /*read_only_=*/false));
    }

    void TearDown() override { fs::remove_all(root); }

    [[nodiscard]] size_t markersCount() const
    {
        const auto directory = root / "table" / "_orphan_cleanup_leases";
        return fs::exists(directory) ? std::distance(fs::directory_iterator(directory), fs::directory_iterator()) : 0;
    }

    fs::path root;
    ObjectStoragePtr object_storage;
};

}

TEST_F(OrphanCleanupLeaseTest, CleanupExcludesAddFiles)
{
    const String table_path = (root / "table").string();
    const auto context = getContext().context;

    std::optional<OrphanCleanupLease> cleanup;
    cleanup.emplace(object_storage, table_path, OrphanCleanupLease::Kind::CLEANUP, context);
    EXPECT_EQ(markersCount(), 1);

    EXPECT_THROW(OrphanCleanupLease(object_storage, table_path, OrphanCleanupLease::Kind::ADD_FILES, context), Exception);
    /// The failed command leaves no marker.
    EXPECT_EQ(markersCount(), 1);

    cleanup.reset();
    EXPECT_EQ(markersCount(), 0);
    EXPECT_NO_THROW(OrphanCleanupLease(object_storage, table_path, OrphanCleanupLease::Kind::ADD_FILES, context));
}

TEST_F(OrphanCleanupLeaseTest, AddFilesExcludesCleanupButNotAddFiles)
{
    const String table_path = (root / "table").string();
    const auto context = getContext().context;

    OrphanCleanupLease first(object_storage, table_path, OrphanCleanupLease::Kind::ADD_FILES, context);
    EXPECT_NO_THROW(OrphanCleanupLease(object_storage, table_path, OrphanCleanupLease::Kind::ADD_FILES, context));
    EXPECT_THROW(OrphanCleanupLease(object_storage, table_path, OrphanCleanupLease::Kind::CLEANUP, context), Exception);
    EXPECT_EQ(markersCount(), 1);
}

#endif
