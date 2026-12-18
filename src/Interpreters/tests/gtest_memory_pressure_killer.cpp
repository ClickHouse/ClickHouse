#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/MemoryWorker.h>
#include <Interpreters/MemoryPressureKiller.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/MergeList.h>
#include <base/unit.h>

#include <limits>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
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

TEST(MemoryPressureKiller, MergeListCancelLargestOnEmptyList)
{
    MergeList merge_list;
    EXPECT_FALSE(merge_list.cancelLargest(16 * MiB).has_value());
}
