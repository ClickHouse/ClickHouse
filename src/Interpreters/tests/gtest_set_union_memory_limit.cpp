#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/tests/gtest_disk.h>
#include <Interpreters/Set.h>
#include <Interpreters/TemporaryDataOnDisk.h>

#include <array>
#include <exception>
#include <memory>
#include <span>
#include <thread>

using namespace DB;

namespace
{

constexpr size_t rows_per_source = 1024;

template <typename F>
void runWithFreshThreadStatus(F && body)
{
    std::exception_ptr error;
    std::thread worker([&]
    {
        try
        {
            ThreadStatus thread_status;
            body();
        }
        catch (...)
        {
            error = std::current_exception();
        }
    });
    worker.join();
    if (error)
        std::rethrow_exception(error);
}

ColumnsWithTypeAndName makeKeyHeader(const DataTypePtr & type)
{
    return {ColumnWithTypeAndName(type->createColumn(), type, "x")};
}

template <typename ColumnType, typename ValueType>
std::shared_ptr<Set> makeScalarSet(const DataTypePtr & type, size_t count, ValueType first)
{
    auto set = std::make_shared<Set>(SizeLimits{}, 0, false);
    set->setHeader(makeKeyHeader(type));
    auto col = ColumnType::create();
    for (size_t i = 0; i < count; ++i)
        col->insertValue(static_cast<ValueType>(first + static_cast<ValueType>(i)));
    if (count > 0 && !set->insertFromColumns({std::move(col)}))
        throw std::runtime_error("insertFromColumns failed");
    set->finishInsert();
    return set;
}

}

TEST(SetMemoryLimit, AvailableMemoryAndTightHardLimitSkips)
{
    runWithFreshThreadStatus([&]
    {
        auto & ts = CurrentThread::get();
        auto & tracker = ts.memory_tracker;
        const Int64 saved_untracked = ts.untracked_memory_limit;
        const Int64 saved_limit = tracker.getHardLimit();
        const UInt64 saved_min_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
        CurrentThread::flushUntrackedMemory();
        constexpr Int64 pending = 1024 * 1024;
        constexpr Int64 remaining = 16 * 1024;
        tracker.setHardLimit(tracker.get() + pending + remaining);
        ts.untracked_memory.add(pending);
        SCOPE_EXIT_SAFE({
            tracker.setHardLimit(saved_limit);
            ts.untracked_memory_limit = saved_untracked;
            CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_throw);
            CurrentThread::flushUntrackedMemory();
        });

        const auto available = getCurrentQueryAvailableMemoryForAllocation();
        ASSERT_TRUE(available.has_value());
        EXPECT_LE(*available, static_cast<UInt64>(remaining));
        EXPECT_EQ(ts.untracked_memory.load(), 0);
        ts.untracked_memory.add(-pending);
        CurrentThread::flushUntrackedMemory();

        const auto u16 = make_intrusive<DataTypeUInt16>();
        const std::array u16_sets{makeScalarSet<ColumnUInt16, UInt16>(u16, 1, 11), makeScalarSet<ColumnUInt16, UInt16>(u16, 1, 22)};
        ts.untracked_memory_limit = 0;
        CurrentThread::flushUntrackedMemory();
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        tracker.setHardLimit(tracker.get() + 32 * 1024);
        EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(u16_sets, makeKeyHeader(u16), 2, 0, 0), nullptr);
        tracker.setHardLimit(saved_limit);
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_throw);
        ASSERT_NE(Set::tryUniteReadyFixedWidthSets(u16_sets, makeKeyHeader(u16), 2, 0, 0), nullptr);

        const auto u256 = make_intrusive<DataTypeUInt256>();
        const std::array u256_sets{makeScalarSet<ColumnUInt256, UInt256>(u256, 1025, 0), makeScalarSet<ColumnUInt256, UInt256>(u256, 1025, 2000)};
        CurrentThread::flushUntrackedMemory();
        tracker.setHardLimit(tracker.get() + 600 * 1024);
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(8192);
        EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(u256_sets, makeKeyHeader(u256), 2050, 0, 0), nullptr);

        tracker.setHardLimit(saved_limit);
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_throw);
        const auto u64 = make_intrusive<DataTypeUInt64>();
        const std::array u64_sets{makeScalarSet<ColumnUInt64, UInt64>(u64, rows_per_source, 0), makeScalarSet<ColumnUInt64, UInt64>(u64, rows_per_source, rows_per_source)};
        EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(u64_sets, makeKeyHeader(u64), 2 * rows_per_source, rows_per_source, 0), nullptr);
        EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(u64_sets, makeKeyHeader(u64), 2 * rows_per_source, 0, u64_sets[0]->getTotalByteCount()), nullptr);
        auto united = Set::tryUniteReadyFixedWidthSets(u64_sets, makeKeyHeader(u64), 2 * rows_per_source, 0, 0);
        ASSERT_NE(united, nullptr);
        EXPECT_EQ(united->getTotalRowCount(), 2 * rows_per_source);

        auto empty_u64 = std::make_shared<Set>(SizeLimits{}, 0, false);
        empty_u64->setHeader(makeKeyHeader(u64));
        EXPECT_TRUE(empty_u64->canGrowWithinLimits(64, 0, 0));
        EXPECT_FALSE(empty_u64->canGrowWithinLimits(64, 1, 0));
        auto empty_str = std::make_shared<Set>(SizeLimits{}, 0, false);
        empty_str->setHeader(makeKeyHeader(make_intrusive<DataTypeString>()));
        EXPECT_FALSE(empty_str->canGrowWithinLimits(16, 0, 0));
        CurrentThread::flushUntrackedMemory();
        tracker.setHardLimit(tracker.get() + 64 * 1024);
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        EXPECT_TRUE(empty_u64->canGrowWithinLimits(16, 0, 0));
        EXPECT_FALSE(empty_u64->canGrowWithinLimits(16, 0, 64 * 1024));
    });
}

TEST(SetMemoryLimit, SpillCapableAndTypeSafetyChecks)
{
    MainThreadStatus::getInstance();
    const auto u64 = make_intrusive<DataTypeUInt64>();
    auto disk = createDisk("ready_union_spill");
    SCOPE_EXIT_SAFE({ destroyDisk(disk); });
    auto tmp_scope = std::make_shared<TemporaryDataOnDiskScope>(
        TemporaryDataOnDiskSettings{}, std::make_shared<SingleDiskVolume>("temporary", disk));

    auto make_spill_set = [&](size_t rows, UInt64 start, size_t max_bytes_before_spill)
    {
        auto s = std::make_shared<Set>(SizeLimits{}, 0, false);
        s->setHeader(makeKeyHeader(u64));
        SetSpillSettings cfg;
        cfg.tmp_data = tmp_scope;
        cfg.max_bytes_before_external_set = max_bytes_before_spill;
        cfg.max_block_size = 64;
        s->setSpillSettings(std::move(cfg));
        auto col = ColumnUInt64::create();
        for (size_t i = 0; i < rows; ++i)
            col->insertValue(start + i);
        EXPECT_TRUE(s->insertFromColumns({std::move(col)}));
        s->finishInsert();
        return s;
    };

    auto spillable = make_spill_set(rows_per_source, 0, 1000000);
    EXPECT_GT(spillable->spill(1), 0);
    EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(std::array{spillable}, makeKeyHeader(u64), rows_per_source, 0, 0), nullptr);

    const std::array sub_run{make_spill_set(rows_per_source, 0, 12000), make_spill_set(rows_per_source, rows_per_source, 12000)};
    EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(sub_run, makeKeyHeader(u64), 2 * rows_per_source, 0, 0), nullptr);

    /// Each source fits below one spill run, but a private copy of both would need a
    /// full run. It cannot spill if the query crosses the threshold during a later lookup.
    constexpr size_t half_run_rows = 1 << 19;
    for (const size_t threshold : {size_t{0}, size_t{128} << 20})
    {
        const std::array sources{
            make_spill_set(half_run_rows, 0, threshold),
            make_spill_set(half_run_rows, half_run_rows, threshold)};
        ASSERT_NE(Set::tryUniteReadyFixedWidthSets(std::span(sources).first(1), makeKeyHeader(u64), half_run_rows, 0, 0), nullptr);
        EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(sources, makeKeyHeader(u64), 2 * half_run_rows, 0, 0), nullptr);
    }

    const DataTypePtr bool_type = DataTypeFactory::instance().get("Bool");
    const DataTypePtr u8 = make_intrusive<DataTypeUInt8>();
    EXPECT_TRUE(Set::isDiscreteFixedWidthKeyType(make_intrusive<DataTypeUUID>()));
    EXPECT_TRUE(Set::isDiscreteFixedWidthKeyType(make_intrusive<DataTypeFixedString>(16)));
    EXPECT_TRUE(Set::isDiscreteFixedWidthKeyType(make_intrusive<DataTypeDecimal<Decimal64>>(18, 2)));
    EXPECT_TRUE(Set::isDiscreteFixedWidthKeyType(bool_type));
    EXPECT_FALSE(Set::isDiscreteFixedWidthKeyType(make_intrusive<DataTypeFloat64>()));
    EXPECT_FALSE(Set::isDiscreteFixedWidthKeyType(make_intrusive<DataTypeUInt512>()));
    EXPECT_FALSE(Set::isDiscreteFixedWidthKeyType(make_intrusive<DataTypeFixedString>(33)));
    EXPECT_FALSE(Set::isDiscreteFixedWidthKeyType(make_intrusive<DataTypeNullable>(u64)));
    EXPECT_FALSE(Set::sameExactKeyType(bool_type, u8));
    EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(std::array{makeScalarSet<ColumnUInt8, UInt8>(bool_type, 1, 1), makeScalarSet<ColumnUInt8, UInt8>(u8, 1, 1)}, makeKeyHeader(bool_type), 2, 0, 0), nullptr);
    auto united_with_empty = Set::tryUniteReadyFixedWidthSets(std::array{makeScalarSet<ColumnUInt64, UInt64>(u64, 0, 0), makeScalarSet<ColumnUInt64, UInt64>(u64, 2, 10)}, makeKeyHeader(u64), 4, 0, 0);
    ASSERT_NE(united_with_empty, nullptr);
    EXPECT_EQ(united_with_empty->getTotalRowCount(), 2);
}
