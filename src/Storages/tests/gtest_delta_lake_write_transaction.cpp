#include "config.h"

#if USE_DELTA_KERNEL_RS

#include <gtest/gtest.h>

#include <DataTypes/DataTypesNumber.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelHelper.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/WriteTransaction.h>
#include <base/scope_guard.h>

#include <filesystem>
#include <unistd.h>

#include "delta_kernel_ffi.hpp"

namespace
{

/// A local table whose credentials fingerprint the test changes, like the S3 client does when it refreshes the credentials.
class FingerprintKernelHelper final : public DeltaLake::IKernelHelper
{
public:
    explicit FingerprintKernelHelper(const std::string & path_) : path(path_), table_location("file://" + path_ + "/") { }

    [[nodiscard]] const std::string & getTableLocation() const override { return table_location; }

    [[nodiscard]] const std::string & getDataPath() const override { return path; }

    [[nodiscard]] ::ExclusiveEngineBuilder * createBuilder() const override
    {
        ++builders;
        return DeltaLake::KernelUtils::unwrapResult(
            ::get_engine_builder(DeltaLake::KernelUtils::toDeltaString(table_location), &DeltaLake::KernelUtils::allocateError),
            "get_engine_builder");
    }

    void prepareForTableCreation() const override { std::filesystem::create_directories(path); }

    [[nodiscard]] DB::UInt128 getCredentialsFingerprint() const override { return fingerprint; }

    DB::UInt128 fingerprint = 0;
    mutable size_t builders = 0;

private:
    const std::string path;
    const std::string table_location;
};

}

/// The data files are written before the commit, and the credentials can change meanwhile. Then the commit of the log
/// needs a new engine, because the engine of `create` has the old credentials.
TEST(DeltaLakeWriteTransaction, CommitBuildsNewEngineAfterCredentialsChange)
{
    for (const bool credentials_changed : {false, true})
    {
        SCOPED_TRACE(credentials_changed);
        const auto path = (std::filesystem::temp_directory_path()
            / ("gtest_delta_lake_write_transaction_" + std::to_string(::getpid()) + "_" + std::to_string(credentials_changed)))
            .string();
        std::filesystem::remove_all(path);
        SCOPE_EXIT({ std::filesystem::remove_all(path); });

        auto helper = std::make_shared<FingerprintKernelHelper>(path);
        const DB::NamesAndTypesList schema{{"id", DB::make_intrusive<DB::DataTypeInt32>()}};
        DeltaLake::WriteTransaction(helper, schema, {}).createTable();

        DeltaLake::WriteTransaction transaction(helper, schema, {});
        transaction.create(/* partition_columns */ {});
        const size_t builders_after_create = helper->builders;

        if (credentials_changed)
            helper->fingerprint = 1;
        transaction.commit(/* files */ {}, DB::LocalObjectStorage({"test", path, /* read_only */ false}));

        EXPECT_EQ(helper->builders, builders_after_create + (credentials_changed ? 1 : 0));
        EXPECT_TRUE(std::filesystem::exists(path + "/_delta_log/00000000000000000001.json"));
    }
}

#endif
