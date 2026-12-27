#include <gtest/gtest.h>

#include <DataTypes/DataTypesNumber.h>
#include <Storages/StorageTableProxy.h>

using namespace DB;

TEST(StorageTableProxy, LazyLoadBlocksCancellationOnlyDuringLoad)
{
    bool called = false;
    auto load = [&]() -> StoragePtr
    {
        called = true;
        EXPECT_TRUE(ThreadStatus::QueryCancellationBlocker::isActive());
        throw std::runtime_error("stop after checking cancellation");
    };

    ColumnsDescription columns(NamesAndTypesList{{"x", make_intrusive<DataTypeUInt64>()}});
    auto proxy = std::make_shared<StorageTableProxy>(StorageID("db", "t"), load, std::move(columns));
    ASSERT_FALSE(ThreadStatus::QueryCancellationBlocker::isActive());
    EXPECT_THROW(proxy->getNested(), std::runtime_error);
    EXPECT_TRUE(called);
    EXPECT_FALSE(ThreadStatus::QueryCancellationBlocker::isActive());
}
