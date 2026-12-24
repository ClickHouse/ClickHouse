#include <gtest/gtest.h>

#include <Storages/MergeTree/UniqueKey/UniqueKeyTxn.h>

#include <chrono>
#include <future>

using namespace DB;

TEST(PartitionLockTest, OneWaiterIsPending)
{
    PartitionLock lock;
    std::promise<void> first_is_pending;
    std::promise<void> second_is_pending;
    auto owner = lock.lock();

    auto first = std::async(std::launch::async, [&] { (void)lock.lock([&] { first_is_pending.set_value(); }); });
    first_is_pending.get_future().wait();
    auto second = std::async(std::launch::async, [&] { (void)lock.lock([&] { second_is_pending.set_value(); }); });
    EXPECT_EQ(second_is_pending.get_future().wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);

    owner.unlock();
    first.get();
    second.get();
}
