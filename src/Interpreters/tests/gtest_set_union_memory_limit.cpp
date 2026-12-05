#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>
#include <DataTypes/DataTypesNumber.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/tests/gtest_disk.h>
#include <Interpreters/Set.h>
#include <Interpreters/TemporaryDataOnDisk.h>

#include <array>
#include <exception>
#include <memory>
#include <thread>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

using namespace DB;

namespace
{

constexpr size_t rows_per_source = 1024;
constexpr std::array<UInt64, 5> probe_keys{
    0, rows_per_source - 1, rows_per_source, 2 * rows_per_source - 1, 2 * rows_per_source};

template <typename F>
void runWithFreshThreadStatus(F && body)
{
    /// Other tests may free allocations made on the main thread and leave its tracker negative.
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

std::shared_ptr<Set> makeReadySet(const DataTypePtr & type, UInt64 first_key)
{
    auto set = std::make_shared<Set>(SizeLimits{}, 0, false);
    set->setHeader({ColumnWithTypeAndName(type->createColumn(), type, "x")});

    auto column = ColumnUInt64::create();
    for (size_t i = 0; i < rows_per_source; ++i)
        column->insertValue(first_key + i);
    if (!set->insertFromColumns({std::move(column)}))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to prepare the source set for the memory-limit test");
    set->finishInsert();
    return set;
}

void expectMembership(const Set & set, const DataTypePtr & type, const std::array<UInt8, 5> & expected)
{
    auto column = ColumnUInt64::create();
    for (const UInt64 key : probe_keys)
        column->insertValue(key);
    auto result = set.execute({ColumnWithTypeAndName(std::move(column), type, "x")}, false);
    ASSERT_EQ(result->size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i)
        EXPECT_EQ(result->getUInt(i), expected[i]) << "key " << probe_keys[i];
}

void expectUInt16Membership(const Set & set, const DataTypePtr & type, const std::array<UInt8, 2> & expected)
{
    auto column = ColumnUInt16::create();
    column->insertValue(11);
    column->insertValue(22);
    auto result = set.execute({ColumnWithTypeAndName(std::move(column), type, "x")}, false);
    ASSERT_EQ(result->size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i)
        EXPECT_EQ(result->getUInt(i), expected[i]);
}

}

TEST(SetMemoryLimit, AvailableMemoryIncludesPendingThreadAllocations)
{
    runWithFreshThreadStatus([&]
    {
        auto & thread_status = CurrentThread::get();
        auto & tracker = thread_status.memory_tracker;
        const Int64 saved_hard_limit = tracker.getHardLimit();
        CurrentThread::flushUntrackedMemory();
        const Int64 memory_before = tracker.get();
        ASSERT_GE(memory_before, 0);
        constexpr Int64 pending_bytes = 1024 * 1024;
        constexpr Int64 remaining_bytes = 16 * 1024;

        /// Seed the deferred counter directly: a real allocation may flush early under the shared per-CPU budget.
        tracker.setHardLimit(memory_before + pending_bytes + remaining_bytes);
        thread_status.untracked_memory.add(pending_bytes);
        SCOPE_EXIT_SAFE({
            tracker.setHardLimit(saved_hard_limit);
            thread_status.untracked_memory.add(-pending_bytes);
            CurrentThread::flushUntrackedMemory();
        });

        const auto available = getCurrentQueryAvailableMemoryForAllocation();
        const Int64 tracked_after = tracker.get();
        const Int64 pending_after = thread_status.untracked_memory.load();

        ASSERT_TRUE(available.has_value());
        EXPECT_LE(*available, remaining_bytes);
        EXPECT_GE(tracked_after, memory_before + pending_bytes);
        EXPECT_EQ(pending_after, 0);
    });
}

TEST(SetMemoryLimit, WideLiteralUnionRejectsHashTableGrowthUnderHardLimit)
{
    runWithFreshThreadStatus([&]
    {
        constexpr size_t rows = 2050;
        constexpr Int64 headroom = 600 * 1024;
        constexpr size_t raw_key_bytes = rows * sizeof(UInt256);
        /// The old raw-key admission check would accept this union under this limit.
        ASSERT_LE(raw_key_bytes, size_t{headroom / 8});

        const auto type = std::make_shared<DataTypeUInt256>();
        auto destination = std::make_shared<Set>(SizeLimits{}, 0, false);
        destination->setHeader({ColumnWithTypeAndName(type->createColumn(), type, "x")});

        auto & tracker = CurrentThread::get().memory_tracker;
        const Int64 saved_hard_limit = tracker.getHardLimit();
        CurrentThread::flushUntrackedMemory();
        const Int64 memory_before = tracker.get();
        ASSERT_GE(memory_before, 0);
        tracker.setHardLimit(memory_before + headroom);
        SCOPE_EXIT_SAFE({ tracker.setHardLimit(saved_hard_limit); });

        /// The 2049th distinct `UInt256` key needs both the 4096-cell and 16384-cell
        /// buffers at once: 655360 bytes before prepared keys or explicit elements.
        EXPECT_FALSE(destination->hasRoomForFixedWidthInsert(rows, raw_key_bytes, false));
        EXPECT_FALSE(destination->hasRoomForFixedWidthInsert(rows, raw_key_bytes, true));

        const auto small_type = std::make_shared<DataTypeUInt64>();
        auto small_destination = std::make_shared<Set>(SizeLimits{}, 0, false);
        small_destination->setHeader({ColumnWithTypeAndName(small_type->createColumn(), small_type, "x")});
        EXPECT_TRUE(small_destination->hasRoomForFixedWidthInsert(2, 2 * sizeof(UInt64), true));
    });
}

TEST(SetMemoryLimit, ReadyUInt16UnionSkipsBeforeDestinationAllocation)
{
    runWithFreshThreadStatus([&]
    {
        const auto type = std::make_shared<DataTypeUInt16>();
        const ColumnsWithTypeAndName header{ColumnWithTypeAndName(type->createColumn(), type, "x")};
        const auto make_singleton = [&](UInt16 key)
        {
            auto set = std::make_shared<Set>(SizeLimits{}, 0, false);
            set->setHeader(header);
            auto column = ColumnUInt16::create();
            column->insertValue(key);
            if (!set->insertFromColumns({std::move(column)}))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to prepare the UInt16 source set for the memory-limit test");
            set->finishInsert();
            return set;
        };
        const std::array sources{make_singleton(11), make_singleton(22)};
        ASSERT_EQ(sources[0]->getTotalRowCount(), 1);
        ASSERT_EQ(sources[1]->getTotalRowCount(), 1);

        auto & thread_status = CurrentThread::get();
        auto & tracker = thread_status.memory_tracker;
        const Int64 saved_untracked_limit = thread_status.untracked_memory_limit;
        const Int64 saved_hard_limit = tracker.getHardLimit();
        const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
        SCOPE_EXIT_SAFE({
            tracker.setHardLimit(saved_hard_limit);
            thread_status.untracked_memory_limit = saved_untracked_limit;
            CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
        });

        thread_status.untracked_memory_limit = 0;
        CurrentThread::flushUntrackedMemory();
        const Int64 memory_before = tracker.get();
        ASSERT_GE(memory_before, 0);
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        tracker.setHardLimit(memory_before + 32 * 1024);

        /// This budget cannot hold the destination's 64 KiB fixed table. The union is optional.
        auto united = Set::tryUniteReadyFixedWidthSets(sources, header, 2, 0, 0);

        tracker.setHardLimit(saved_hard_limit);
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
        CurrentThread::flushUntrackedMemory();
        const Int64 memory_after = tracker.get();
        thread_status.untracked_memory_limit = saved_untracked_limit;

        EXPECT_EQ(united, nullptr);
        EXPECT_LE(memory_after, memory_before + 1024);
        EXPECT_EQ(sources[0]->getTotalRowCount(), 1);
        EXPECT_EQ(sources[1]->getTotalRowCount(), 1);
        expectUInt16Membership(*sources[0], type, {1, 0});
        expectUInt16Membership(*sources[1], type, {0, 1});

        auto unrestricted = Set::tryUniteReadyFixedWidthSets(sources, header, 2, 0, 0);
        ASSERT_NE(unrestricted, nullptr);
        expectUInt16Membership(*unrestricted, type, {1, 1});
    });
}

/// An optional union must leave the original sets usable when the copy cannot fit.
TEST(SetMemoryLimit, ReadyUnionSkipsWhenHardLimitCannotFitCopy)
{
    runWithFreshThreadStatus([&]
    {
        const auto type = std::make_shared<DataTypeUInt64>();
        const ColumnsWithTypeAndName header{ColumnWithTypeAndName(type->createColumn(), type, "x")};
        const std::array<std::shared_ptr<Set>, 2> sources{
            makeReadySet(type, 0), makeReadySet(type, rows_per_source)};
        ASSERT_EQ(sources[0]->getTotalRowCount(), rows_per_source);
        ASSERT_EQ(sources[1]->getTotalRowCount(), rows_per_source);

        auto & thread_status = CurrentThread::get();
        auto & tracker = thread_status.memory_tracker;
        const Int64 saved_untracked_limit = thread_status.untracked_memory_limit;
        const Int64 saved_hard_limit = tracker.getHardLimit();
        const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
        SCOPE_EXIT_SAFE({
            tracker.setHardLimit(saved_hard_limit);
            thread_status.untracked_memory_limit = saved_untracked_limit;
            CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
        });

        /// Disable deferred accounting, then measure the cost of creating an empty destination.
        /// Leave enough room for that setup and the small preflight allocations, but not for
        /// growing the destination hash table while copying keys.
        thread_status.untracked_memory_limit = 0;
        CurrentThread::flushUntrackedMemory();
        const Int64 memory_before_calibration = tracker.get();
        Int64 setup_bytes = 0;
        {
            auto empty_destination = std::make_shared<Set>(SizeLimits(2 * rows_per_source, 0, OverflowMode::THROW), 0, false);
            empty_destination->setHeader(header);
            CurrentThread::flushUntrackedMemory();
            setup_bytes = tracker.get() - memory_before_calibration;
        }
        CurrentThread::flushUntrackedMemory();
        const Int64 memory_before = tracker.get();
        ASSERT_GE(memory_before, 0);
        ASSERT_GT(setup_bytes, 1024);

        /// Regular hash-table allocations are always checked. Suppress limit checks only for
        /// small generic allocations made before the copy, including the new `Set` object.
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(8192);
        tracker.setHardLimit(memory_before + setup_bytes + 1024);

        EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(sources, header, 2 * rows_per_source, 0, 0), nullptr);

        /// Each source fits these limits, but copying their disjoint union would exceed them.
        /// The same tight memory cap must not turn either bounded rejection into an exception.
        EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(
            sources, header, 2 * rows_per_source, rows_per_source, 0), nullptr);
        EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(
            sources, header, 2 * rows_per_source, 0, sources[0]->getTotalByteCount()), nullptr);

        tracker.setHardLimit(saved_hard_limit);
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
        CurrentThread::flushUntrackedMemory();
        const Int64 memory_after = tracker.get();
        thread_status.untracked_memory_limit = saved_untracked_limit;

        /// Allow small one-time library allocations, but not a retained hash-table buffer.
        EXPECT_LE(memory_after, memory_before + 1024);
        EXPECT_EQ(sources[0]->getTotalRowCount(), rows_per_source);
        EXPECT_EQ(sources[1]->getTotalRowCount(), rows_per_source);
        expectMembership(*sources[0], type, {1, 1, 0, 0, 0});
        expectMembership(*sources[1], type, {0, 0, 1, 1, 0});

        auto united = Set::tryUniteReadyFixedWidthSets(sources, header, 2 * rows_per_source, 0, 0);
        ASSERT_NE(united, nullptr);
        EXPECT_EQ(united->getTotalRowCount(), 2 * rows_per_source);
        expectMembership(*united, type, {1, 1, 1, 1, 0});
    });
}

TEST(SetMemoryLimit, ReadyUnionRejectsSpillCapableSetBeforeItSpills)
{
    MainThreadStatus::getInstance();

    const auto type = std::make_shared<DataTypeUInt64>();
    const ColumnsWithTypeAndName header{ColumnWithTypeAndName(type->createColumn(), type, "x")};
    auto disk = createDisk("ready_union_spill");
    SCOPE_EXIT_SAFE({ destroyDisk(disk); });

    auto source = std::make_shared<Set>(SizeLimits{}, 0, false);
    source->setHeader(header);
    const size_t spill_threshold = source->getTotalByteCount() + 1;
    SetSpillSettings spill_settings;
    spill_settings.tmp_data = std::make_shared<TemporaryDataOnDiskScope>(
        TemporaryDataOnDiskSettings{}, std::make_shared<SingleDiskVolume>("temporary", disk));
    spill_settings.max_bytes_before_external_set = spill_threshold;
    spill_settings.max_block_size = 64;
    source->setSpillSettings(std::move(spill_settings));

    auto column = ColumnUInt64::create();
    for (size_t i = 0; i < rows_per_source; ++i)
        column->insertValue(i);
    ASSERT_TRUE(source->insertFromColumns({std::move(column)}));
    source->finishInsert();
    ASSERT_EQ(source->getTotalRowCount(), rows_per_source);
    ASSERT_GE(source->getTotalByteCount(), spill_threshold);

    const std::array sources{source};
    EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(sources, header, rows_per_source, 0, 0), nullptr);

    EXPECT_GT(source->spill(1), 0);
    EXPECT_EQ(Set::tryUniteReadyFixedWidthSets(sources, header, rows_per_source, 0, 0), nullptr);
    expectMembership(*source, type, {1, 1, 0, 0, 0});
}
