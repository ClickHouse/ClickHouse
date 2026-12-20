#include <gtest/gtest.h>

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryWorker.h>
#include <Common/QueryScope.h>
#include <Common/ThreadStatus.h>
#include <Common/tests/gtest_global_context.h>
#include <Interpreters/Context.h>
#include <Interpreters/MemoryPressureKiller.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/StorageID.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTKillQueryQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSystemQuery.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergeList.h>
#include <base/scope_guard.h>
#include <base/unit.h>

#include <limits>
#include <memory>
#include <thread>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

TEST(MemoryPressureKiller, ValidateThresholdRatio)
{
    EXPECT_NO_THROW(validateMemoryWorkerCancelQueriesThresholdRatio(0.0));
    EXPECT_NO_THROW(validateMemoryWorkerCancelQueriesThresholdRatio(0.8));
    EXPECT_NO_THROW(validateMemoryWorkerCancelQueriesThresholdRatio(1.0));

    for (double bad : {-0.01, 1.01, std::numeric_limits<double>::quiet_NaN(), std::numeric_limits<double>::infinity()})
    {
        try
        {
            validateMemoryWorkerCancelQueriesThresholdRatio(bad);
            FAIL() << "Expected BAD_ARGUMENTS for ratio=" << bad;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS);
        }
    }
}

TEST(MemoryPressureKiller, DisabledOrBelowThresholdDoesNothing)
{
    /// Ratio 0.0 -> disabled
    auto d0 = computeMemoryPressureDecision(7 * GiB, 8 * GiB, 8 * GiB, 0.0, 50, false, 0);
    EXPECT_FALSE(d0.should_act);

    /// Below 80% of 8 GiB (= 6.4 GiB) -> no action
    auto d1 = computeMemoryPressureDecision(6 * GiB, 8 * GiB, 8 * GiB, 0.80, 50, false, 0);
    EXPECT_FALSE(d1.should_act);

    /// No limit available -> no action
    auto d2 = computeMemoryPressureDecision(6 * GiB, 0, 0, 0.80, 50, false, 0);
    EXPECT_FALSE(d2.should_act);
}

TEST(MemoryPressureKiller, EffectiveLimitUsesMinOfHardAndPhysicalOrPhysicalFallback)
{
    /// Hard limit (7.2 GiB) < physical (8 GiB) -> effective = 7.2 GiB
    const Int64 hard = static_cast<Int64>(7.2 * static_cast<double>(GiB));
    auto d1 = computeMemoryPressureDecision(6 * GiB, hard, 8 * GiB, 0.80, 50, false, 0);
    EXPECT_TRUE(d1.should_act);
    EXPECT_EQ(d1.effective_limit_bytes, hard);

    /// Hard limit == 0 (disabled) -> falls back to physical (8 GiB)
    auto d2 = computeMemoryPressureDecision(7 * GiB, 0, 8 * GiB, 0.80, 50, false, 0);
    EXPECT_TRUE(d2.should_act);
    EXPECT_EQ(d2.effective_limit_bytes, 8 * GiB);

    /// Hard limit > physical -> clamped to physical (8 GiB)
    auto d3 = computeMemoryPressureDecision(7 * GiB, 16 * GiB, 8 * GiB, 0.80, 50, false, 0);
    EXPECT_TRUE(d3.should_act);
    EXPECT_EQ(d3.effective_limit_bytes, 8 * GiB);
}

TEST(MemoryPressureKiller, HysteresisSheddingAndSelfScalingFloors)
{
    /// 8 GiB limit, threshold 0.80 -> target 0.65 (5.2 GiB), resident 6.6 GiB -> shed = 1.4 GiB (> 10% = 0.8 GiB)
    /// primary_min = clamp(8 GiB / 128 = 64 MiB, 16 MiB, 512 MiB) = 64 MiB
    auto d8 = computeMemoryPressureDecision(
        static_cast<Int64>(6.6 * static_cast<double>(GiB)), 8 * GiB, 8 * GiB, 0.80, 50, false, 0);
    EXPECT_TRUE(d8.should_act);
    EXPECT_FALSE(d8.emergency);
    EXPECT_FALSE(d8.allow_merge_fallback);
    EXPECT_EQ(d8.primary_min_query_memory_bytes, 64 * MiB);
    EXPECT_EQ(d8.fallback_min_query_memory_bytes, 16 * MiB);
    EXPECT_GT(d8.bytes_to_shed, 1 * GiB);

    /// 128 GiB limit -> primary_min clamped to 512 MiB (128 GiB / 128 = 1 GiB -> 512 MiB)
    auto d128 = computeMemoryPressureDecision(110 * GiB, 128 * GiB, 128 * GiB, 0.80, 50, false, 0);
    EXPECT_TRUE(d128.should_act);
    EXPECT_EQ(d128.primary_min_query_memory_bytes, 512 * MiB);
    EXPECT_EQ(d128.fallback_min_query_memory_bytes, 16 * MiB);

    /// 1 GiB limit -> primary_min clamped up to 16 MiB floor
    auto d1 = computeMemoryPressureDecision(900 * MiB, 1 * GiB, 1 * GiB, 0.80, 50, false, 0);
    EXPECT_TRUE(d1.should_act);
    EXPECT_EQ(d1.primary_min_query_memory_bytes, 16 * MiB);
    EXPECT_EQ(d1.fallback_min_query_memory_bytes, 16 * MiB);
}

TEST(MemoryPressureKiller, AdaptiveCooldownAndEmergencyFloor)
{
    /// worker period = 100ms -> normal cooldown = max(200, 4*100) = 400ms, emergency cooldown = max(100, 100) = 100ms
    /// Non-emergency (85% < 90%) within 300ms -> suppressed by cooldown
    auto suppressed = computeMemoryPressureDecision(
        static_cast<Int64>(6.8 * static_cast<double>(GiB)), 8 * GiB, 8 * GiB, 0.80, 100, true, 300);
    EXPECT_FALSE(suppressed.should_act);

    /// Non-emergency after 400ms -> allowed
    auto after_cooldown = computeMemoryPressureDecision(
        static_cast<Int64>(6.8 * static_cast<double>(GiB)), 8 * GiB, 8 * GiB, 0.80, 100, true, 400);
    EXPECT_TRUE(after_cooldown.should_act);
    EXPECT_FALSE(after_cooldown.emergency);

    /// Emergency (>= 90% = 7.2 GiB) still enforces its short floor (100ms) so unwinding queries aren't cascaded
    auto emergency_too_soon = computeMemoryPressureDecision(
        static_cast<Int64>(7.3 * static_cast<double>(GiB)), 8 * GiB, 8 * GiB, 0.80, 100, true, 50);
    EXPECT_FALSE(emergency_too_soon.should_act);

    /// Emergency after 100ms -> allowed (4x faster than normal cooldown) and enables merge fallback
    auto emergency = computeMemoryPressureDecision(
        static_cast<Int64>(7.3 * static_cast<double>(GiB)), 8 * GiB, 8 * GiB, 0.80, 100, true, 100);
    EXPECT_TRUE(emergency.should_act);
    EXPECT_TRUE(emergency.emergency);
    EXPECT_TRUE(emergency.allow_merge_fallback);
}

TEST(MemoryPressureKiller, LifecycleHotReloadAndIdempotentStop)
{
    MemoryWorkerConfig cfg;
    cfg.rss_update_period_ms = 50;
    MemoryWorker worker(cfg, nullptr);
    ProcessList process_list;
    MergeList merge_list;

    MemoryPressureKiller killer(worker, process_list, merge_list, 0.0);
    EXPECT_DOUBLE_EQ(killer.getThresholdRatio(), 0.0);
    EXPECT_DOUBLE_EQ(MemoryPressureKiller::getActiveThresholdRatio(), 0.0);

    if (worker.getSource() != MemoryWorker::MemoryUsageSource::None)
    {
        killer.setThresholdRatio(0.80);
        EXPECT_DOUBLE_EQ(killer.getThresholdRatio(), 0.80);
        EXPECT_DOUBLE_EQ(MemoryPressureKiller::getActiveThresholdRatio(), 0.80);

        killer.setThresholdRatio(0.85);
        EXPECT_DOUBLE_EQ(killer.getThresholdRatio(), 0.85);

        killer.setThresholdRatio(0.0);
        EXPECT_DOUBLE_EQ(killer.getThresholdRatio(), 0.0);
        EXPECT_DOUBLE_EQ(MemoryPressureKiller::getActiveThresholdRatio(), 0.0);
    }
    else
    {
        /// When `MemoryWorker` has no source, `setThresholdRatio` must leave the active ratio at 0.
        killer.setThresholdRatio(0.80);
        EXPECT_DOUBLE_EQ(killer.getThresholdRatio(), 0.0);
        EXPECT_DOUBLE_EQ(MemoryPressureKiller::getActiveThresholdRatio(), 0.0);
    }

    killer.stop();
    killer.stop();
    EXPECT_DOUBLE_EQ(killer.getThresholdRatio(), 0.0);
}

TEST(MemoryPressureKiller, ProcessListCancelTopMemoryQueriesOrderingAndSparing)
{
    auto global_context = getContext().context;
    /// Run in a dedicated worker thread so constructing `ThreadStatus` never collides with
    /// `MainThreadStatus` initialized on the main thread by earlier test suites.
    std::thread([&]
    {
        ThreadStatus thread_status;
        ProcessList process_list;

        auto make_entry = [&](const String & query_id, const IAST * ast, UInt64 priority, Int64 charged_bytes)
        {
            auto query_context = Context::createCopy(global_context);
            query_context->setCurrentQueryId(query_id);
            query_context->setSetting("priority", priority);
            auto query_scope = QueryScope::create(query_context);
            auto entry = process_list.insert(query_id, 0, ast, query_context, 0, /*is_internal=*/ false);
            auto * tracker = entry->getQueryStatus()->getMemoryTracker();
            EXPECT_NE(tracker, nullptr);
            if (tracker)
                tracker->adjustWithUntrackedMemory(charged_bytes);
            return entry;
        };

        ASTSelectQuery select_ast;
        ASTInsertQuery insert_ast;
        ASTKillQueryQuery kill_ast;
        ASTSystemQuery system_ast;

        auto q_small_select = make_entry("q_small_select", &select_ast, 0, 8 * MiB);
        auto q_kill = make_entry("q_kill", &kill_ast, 0, 500 * MiB);
        auto q_system = make_entry("q_system", &system_ast, 0, 500 * MiB);
        auto q_low_prio_insert = make_entry("q_low_prio_insert", &insert_ast, 10, 100 * MiB);
        auto q_select_large = make_entry("q_select_large", &select_ast, 0, 300 * MiB);
        auto q_select_medium = make_entry("q_select_medium", &select_ast, 0, 150 * MiB);
        auto q_insert_huge = make_entry("q_insert_huge", &insert_ast, 0, 400 * MiB);

        SCOPE_EXIT({
            q_small_select->getQueryStatus()->getMemoryTracker()->adjustWithUntrackedMemory(-static_cast<Int64>(8 * MiB));
            q_kill->getQueryStatus()->getMemoryTracker()->adjustWithUntrackedMemory(-static_cast<Int64>(500 * MiB));
            q_system->getQueryStatus()->getMemoryTracker()->adjustWithUntrackedMemory(-static_cast<Int64>(500 * MiB));
            q_low_prio_insert->getQueryStatus()->getMemoryTracker()->adjustWithUntrackedMemory(-static_cast<Int64>(100 * MiB));
            q_select_large->getQueryStatus()->getMemoryTracker()->adjustWithUntrackedMemory(-static_cast<Int64>(300 * MiB));
            q_select_medium->getQueryStatus()->getMemoryTracker()->adjustWithUntrackedMemory(-static_cast<Int64>(150 * MiB));
            q_insert_huge->getQueryStatus()->getMemoryTracker()->adjustWithUntrackedMemory(-static_cast<Int64>(400 * MiB));
        });

        /// Round 1: shed 350 MiB -> must cancel `q_low_prio_insert` (priority 10, 100 MiB) first,
        /// then `q_select_large` (priority 0 SELECT, 300 MiB), reaching 400 MiB >= 350 MiB and stopping.
        auto r1 = process_list.cancelTopMemoryQueries(350 * MiB, 16 * MiB, 7 * GiB, 8 * GiB);
        EXPECT_EQ(r1.cancelled_queries, 2u);
        EXPECT_GE(r1.estimated_freed_bytes, 400 * MiB);
        EXPECT_LT(r1.estimated_freed_bytes, 401 * MiB);
        EXPECT_EQ(r1.already_cancelling_bytes, 0);

        EXPECT_TRUE(q_low_prio_insert->getQueryStatus()->isKilled());
        EXPECT_EQ(q_low_prio_insert->getQueryStatus()->getMemoryTracker()->getCancelErrorCode(), ErrorCodes::MEMORY_LIMIT_EXCEEDED);
        EXPECT_TRUE(q_select_large->getQueryStatus()->isKilled());
        EXPECT_EQ(q_select_large->getQueryStatus()->getMemoryTracker()->getCancelErrorCode(), ErrorCodes::MEMORY_LIMIT_EXCEEDED);

        EXPECT_FALSE(q_select_medium->getQueryStatus()->isKilled());
        EXPECT_FALSE(q_insert_huge->getQueryStatus()->isKilled());
        EXPECT_FALSE(q_small_select->getQueryStatus()->isKilled());
        EXPECT_FALSE(q_kill->getQueryStatus()->isKilled());
        EXPECT_FALSE(q_system->getQueryStatus()->isKilled());

        /// Round 2: another tick while the 400 MiB of killed queries are still unwinding ->
        /// `already_cancelling_bytes` satisfies 350 MiB, so 0 additional queries are cancelled.
        auto r2 = process_list.cancelTopMemoryQueries(350 * MiB, 16 * MiB, 7 * GiB, 8 * GiB);
        EXPECT_EQ(r2.cancelled_queries, 0u);
        EXPECT_GE(r2.already_cancelling_bytes, 400 * MiB);
        EXPECT_LT(r2.already_cancelling_bytes, 401 * MiB);
        EXPECT_FALSE(q_select_medium->getQueryStatus()->isKilled());
        EXPECT_FALSE(q_insert_huge->getQueryStatus()->isKilled());

        /// Round 3: request 600 MiB total (remaining 200 MiB) -> cancels `q_select_medium` (150 MiB)
        /// before `q_insert_huge` (400 MiB), sparing `< 16 MiB`, `KILL`, and `SYSTEM` queries.
        auto r3 = process_list.cancelTopMemoryQueries(600 * MiB, 16 * MiB, 7 * GiB, 8 * GiB);
        EXPECT_EQ(r3.cancelled_queries, 2u);
        EXPECT_GE(r3.already_cancelling_bytes, 400 * MiB);
        EXPECT_LT(r3.already_cancelling_bytes, 401 * MiB);
        EXPECT_TRUE(q_select_medium->getQueryStatus()->isKilled());
        EXPECT_TRUE(q_insert_huge->getQueryStatus()->isKilled());

        EXPECT_FALSE(q_small_select->getQueryStatus()->isKilled());
        EXPECT_FALSE(q_kill->getQueryStatus()->isKilled());
        EXPECT_FALSE(q_system->getQueryStatus()->isKilled());
    }).join();
}

TEST(MemoryPressureKiller, MergeListCancelLargestPicksSingleLargestAboveThreshold)
{
    auto global_context = getContext().context;
    std::thread([&]
    {
        ThreadStatus thread_status;
        MergeList merge_list;
        EXPECT_FALSE(merge_list.cancelLargest(16 * MiB).has_value());

        auto make_merge = [&](const String & part_name, Int64 min_block, Int64 max_block, Int64 charged_bytes)
        {
            auto future_part = std::make_shared<FutureMergedMutatedPart>();
            future_part->name = part_name;
            future_part->part_info = MergeTreePartInfo{"all", min_block, max_block, 1};
            auto tg = ThreadGroup::createForMergeMutate(global_context);
            tg->memory_tracker.adjustWithUntrackedMemory(charged_bytes);
            auto entry = merge_list.insert(StorageID{"default", "test_tbl"}, future_part, global_context, tg);
            return std::pair{std::move(entry), std::move(tg)};
        };

        auto [m_small, tg_small] = make_merge("all_1_2_1", 1, 2, 10 * MiB);
        auto [m_medium, tg_medium] = make_merge("all_3_4_1", 3, 4, 80 * MiB);
        auto [m_large, tg_large] = make_merge("all_5_6_1", 5, 6, 250 * MiB);

        SCOPE_EXIT({
            tg_small->memory_tracker.adjustWithUntrackedMemory(-static_cast<Int64>(10 * MiB));
            tg_medium->memory_tracker.adjustWithUntrackedMemory(-static_cast<Int64>(80 * MiB));
            tg_large->memory_tracker.adjustWithUntrackedMemory(-static_cast<Int64>(250 * MiB));
        });

        /// First call cancels ONLY the single largest merge (`250 MiB`).
        auto c1 = merge_list.cancelLargest(16 * MiB);
        ASSERT_TRUE(c1.has_value());
        EXPECT_EQ(c1->result_part_name, "all_5_6_1");
        EXPECT_EQ(c1->memory_usage, 250 * MiB);
        EXPECT_TRUE((*m_large)->is_cancelled);
        EXPECT_FALSE((*m_medium)->is_cancelled);
        EXPECT_FALSE((*m_small)->is_cancelled);

        /// Second call skips the already-cancelled largest merge and cancels `80 MiB`.
        auto c2 = merge_list.cancelLargest(16 * MiB);
        ASSERT_TRUE(c2.has_value());
        EXPECT_EQ(c2->result_part_name, "all_3_4_1");
        EXPECT_EQ(c2->memory_usage, 80 * MiB);
        EXPECT_TRUE((*m_medium)->is_cancelled);
        EXPECT_FALSE((*m_small)->is_cancelled);

        /// Third call spares the remaining `10 MiB` merge below the `16 MiB` floor.
        auto c3 = merge_list.cancelLargest(16 * MiB);
        EXPECT_FALSE(c3.has_value());
        EXPECT_FALSE((*m_small)->is_cancelled);
    }).join();
}
