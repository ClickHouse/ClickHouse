#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashJoin/JoinSpillBudget.h>
#include <Interpreters/TableJoin.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>

using namespace DB;

/// Destroying a `HashJoin` with a two-phase build releases its maps, which allocates. With
/// `min_allocation_size_to_throw_on_memory_limit` set, such an allocation can throw `MEMORY_LIMIT_EXCEEDED`,
/// and an exception leaving the destructor calls `std::terminate`, which aborts this test.
TEST(HashJoin, TwoPhaseDestructorDoesNotThrowOnMemoryLimit)
{
    MainThreadStatus::getInstance();

    const auto key_header = [](const String & name)
    { return std::make_shared<const Block>(Block{ColumnWithTypeAndName(std::make_shared<DataTypeUInt64>(), name)}); };
    const SharedHeader left_header = key_header("lk");
    const SharedHeader right_header = key_header("rk");

    Settings settings;
    auto table_join = std::make_shared<TableJoin>(settings, JoinAnalyzeMode::None, nullptr, nullptr);
    table_join->getTableJoin().kind = JoinKind::Inner;
    table_join->getTableJoin().strictness = JoinStrictness::All;
    table_join->addDisjunct();
    table_join->getClauses().back().addKey("lk", "rk", /*null_safe_comparison=*/false);
    table_join->setColumnsFromJoinedTable(right_header->getNamesAndTypesList(), {"lk"}, "", left_header->getNamesAndTypesList());
    table_join->setColumnsAddedByJoin(right_header->getNamesAndTypesList());

    auto join = HashJoin::create(table_join, right_header, HashJoinBuildLayout::oneBucket(1));
    join->enableTwoPhaseBuild(std::make_shared<JoinSpillBudget>(1ULL << 30), /*limit_stops_each_stream=*/false);
    ASSERT_EQ(join.use_count(), 1);

    auto & thread_tracker = CurrentThread::get().memory_tracker;
    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_thread_hard_limit = thread_tracker.getHardLimit();
    const Int64 saved_total_hard_limit = total_memory_tracker.getHardLimit();
    const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();

    auto disarm = [&]
    {
        total_memory_tracker.setHardLimit(saved_total_hard_limit);
        thread_tracker.setHardLimit(saved_thread_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    };
    SCOPE_EXIT_SAFE({ disarm(); });

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();
    total_memory_tracker.resetCounters();
    thread_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1);
    thread_tracker.setHardLimit(1);

    join.reset();

    disarm();
    EXPECT_EQ(join, nullptr);
}
