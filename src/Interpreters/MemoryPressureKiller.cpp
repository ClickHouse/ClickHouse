#include <Interpreters/MemoryPressureKiller.h>

#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <base/getMemoryAmount.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/MergeList.h>

#include <algorithm>
#include <cmath>

namespace ProfileEvents
{
    extern const Event MemoryPressureCancelledQueries;
    extern const Event MemoryPressureCancelledMerges;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{
std::atomic<double> active_threshold_ratio{0.0};
}

double MemoryPressureKiller::getActiveThresholdRatio() noexcept
{
    return active_threshold_ratio.load(std::memory_order_relaxed);
}

void validateMemoryWorkerCancelQueriesThresholdRatio(double ratio)
{
    if (std::isnan(ratio) || ratio < 0.0 || ratio > 1.0)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "`memory_worker_cancel_queries_threshold_ratio` must be in [0.0, 1.0], got {}",
            ratio);
}

MemoryPressureDecision computeMemoryPressureDecision(
    Int64 resident_bytes,
    Int64 hard_limit_bytes,
    Int64 physical_limit_bytes,
    double threshold_ratio,
    UInt64 memory_worker_period_ms,
    bool has_previous_action,
    UInt64 elapsed_since_last_action_ms)
{
    if (std::isnan(threshold_ratio) || threshold_ratio <= 0.0 || threshold_ratio > 1.0 || resident_bytes <= 0)
        return {};

    Int64 effective_limit = hard_limit_bytes;
    if (physical_limit_bytes > 0 && (effective_limit <= 0 || effective_limit > physical_limit_bytes))
        effective_limit = physical_limit_bytes;

    if (effective_limit <= 0)
        return {};

    const Int64 threshold_bytes = static_cast<Int64>(static_cast<double>(effective_limit) * threshold_ratio);
    if (resident_bytes < threshold_bytes)
        return {};

    const double emergency_ratio = std::min(0.95, threshold_ratio + 0.10);
    const double merge_emergency_ratio = std::min(0.92, threshold_ratio + 0.10);
    const Int64 emergency_bytes = static_cast<Int64>(static_cast<double>(effective_limit) * emergency_ratio);
    const Int64 merge_emergency_bytes = static_cast<Int64>(static_cast<double>(effective_limit) * merge_emergency_ratio);

    const bool emergency = resident_bytes >= emergency_bytes;
    const bool allow_merge_fallback = resident_bytes >= merge_emergency_bytes;

    const UInt64 normal_cooldown_ms = std::max<UInt64>(200, 4 * memory_worker_period_ms);
    const UInt64 emergency_cooldown_ms = std::max<UInt64>(100, memory_worker_period_ms);
    const UInt64 effective_cooldown_ms = emergency ? emergency_cooldown_ms : normal_cooldown_ms;
    if (has_previous_action && elapsed_since_last_action_ms < effective_cooldown_ms)
        return {};

    const double target_ratio = std::max(0.0, threshold_ratio - 0.15);
    const Int64 target_bytes = static_cast<Int64>(static_cast<double>(effective_limit) * target_ratio);
    const Int64 min_shed_bytes = std::max<Int64>(1, effective_limit / 10);
    const Int64 bytes_to_shed = std::max(resident_bytes - target_bytes, min_shed_bytes);

    static constexpr Int64 min_query_floor_bytes = 16ll * 1024 * 1024;
    static constexpr Int64 max_primary_query_floor_bytes = 512ll * 1024 * 1024;
    const Int64 primary_min = std::clamp(effective_limit / 128, min_query_floor_bytes, max_primary_query_floor_bytes);

    return MemoryPressureDecision{
        .should_act = true,
        .emergency = emergency,
        .allow_merge_fallback = allow_merge_fallback,
        .effective_limit_bytes = effective_limit,
        .bytes_to_shed = bytes_to_shed,
        .primary_min_query_memory_bytes = primary_min,
        .fallback_min_query_memory_bytes = min_query_floor_bytes,
    };
}

MemoryPressureKiller::MemoryPressureKiller(
    MemoryWorker & memory_worker_,
    ProcessList & process_list_,
    MergeList & merge_list_,
    double initial_threshold_ratio)
    : memory_worker(memory_worker_)
    , process_list(process_list_)
    , merge_list(merge_list_)
    , log(getLogger("MemoryPressureKiller"))
{
    setThresholdRatio(initial_threshold_ratio);
}

MemoryPressureKiller::~MemoryPressureKiller()
{
    stop();
}

void MemoryPressureKiller::setThresholdRatio(double ratio)
{
    validateMemoryWorkerCancelQueriesThresholdRatio(ratio);

    std::lock_guard lock(lifecycle_mutex);
    if (stopped)
        return;

    if (ratio == 0.0)
    {
        const double previous = threshold_ratio.exchange(0.0, std::memory_order_relaxed);
        active_threshold_ratio.store(0.0, std::memory_order_relaxed);
        deactivateLocked();
        if (previous > 0.0)
            LOG_INFO(log, "Disabled proactive memory pressure query cancellation");
        return;
    }

    if (memory_worker.getSource() == MemoryWorker::MemoryUsageSource::None)
    {
        threshold_ratio.store(0.0, std::memory_order_relaxed);
        active_threshold_ratio.store(0.0, std::memory_order_relaxed);
        LOG_WARNING(
            log,
            "Cannot enable memory pressure killer (threshold ratio: {:.2f}) because `MemoryWorker` has no memory usage source",
            ratio);
        return;
    }

    const double previous = threshold_ratio.exchange(ratio, std::memory_order_relaxed);
    active_threshold_ratio.store(ratio, std::memory_order_relaxed);

    if (!worker_thread.joinable())
    {
        activateLocked();
        LOG_INFO(
            log,
            "Enabled proactive memory pressure query cancellation (threshold ratio: {:.2f}, worker period: {} ms)",
            ratio,
            memory_worker.getPeriodMs());
    }
    else if (previous != ratio)
    {
        LOG_INFO(
            log,
            "Updated memory pressure query cancellation threshold ratio from {:.2f} to {:.2f}",
            previous,
            ratio);
    }
}

void MemoryPressureKiller::stop()
{
    std::lock_guard lock(lifecycle_mutex);
    if (stopped)
        return;
    stopped = true;
    threshold_ratio.store(0.0, std::memory_order_relaxed);
    active_threshold_ratio.store(0.0, std::memory_order_relaxed);
    deactivateLocked();
}

void MemoryPressureKiller::activateLocked()
{
    {
        std::lock_guard state_lock(state_mutex);
        worker_shutdown = false;
        has_pending_snapshot = false;
    }

    worker_thread = ThreadFromGlobalPool([this] { workerLoop(); });
    memory_worker.setPressureObserver([this](const MemoryWorker::PressureSnapshot & snapshot)
    {
        onMemoryWorkerTick(snapshot);
    });
}

void MemoryPressureKiller::deactivateLocked()
{
    /// Clear the observer first: `clearPressureObserver` waits for any in-flight callback to finish,
    /// so `onMemoryWorkerTick` can never touch `this` again after this call returns.
    memory_worker.clearPressureObserver();

    if (!worker_thread.joinable())
        return;

    {
        std::lock_guard state_lock(state_mutex);
        worker_shutdown = true;
    }
    state_cv.notify_one();
    worker_thread.join();
}

void MemoryPressureKiller::onMemoryWorkerTick(const MemoryWorker::PressureSnapshot & snapshot)
{
    {
        std::lock_guard state_lock(state_mutex);
        pending_snapshot = snapshot;
        has_pending_snapshot = true;
    }
    state_cv.notify_one();
}

void MemoryPressureKiller::workerLoop()
{
    DB::setThreadName(ThreadName::MEMORY_PRESSURE_KILLER);

    /// Never let the server-wide memory hard limit abort the killer thread itself while it is
    /// cancelling queries or formatting log messages under memory pressure.
    LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

    using Clock = std::chrono::steady_clock;
    bool has_previous_action = false;
    Clock::time_point last_action_time{};

    Int64 cached_physical_limit = static_cast<Int64>(getMemoryAmount());
    Clock::time_point last_physical_limit_refresh = Clock::now();
    static constexpr auto physical_limit_refresh_period = std::chrono::seconds(1);

    const UInt64 worker_period_ms = memory_worker.getPeriodMs();

    while (true)
    {
        MemoryWorker::PressureSnapshot snapshot;
        {
            std::unique_lock state_lock(state_mutex);
            state_cv.wait(state_lock, [this] { return worker_shutdown || has_pending_snapshot; });
            if (worker_shutdown)
                return;
            snapshot = pending_snapshot;
            has_pending_snapshot = false;
        }

        try
        {
            const double ratio = threshold_ratio.load(std::memory_order_relaxed);
            if (ratio <= 0.0)
                continue;

            const auto now = Clock::now();
            if (now - last_physical_limit_refresh >= physical_limit_refresh_period)
            {
                cached_physical_limit = static_cast<Int64>(getMemoryAmount());
                last_physical_limit_refresh = now;
            }

            const UInt64 elapsed_since_last_action_ms = has_previous_action
                ? static_cast<UInt64>(std::chrono::duration_cast<std::chrono::milliseconds>(now - last_action_time).count())
                : 0;

            const auto decision = computeMemoryPressureDecision(
                snapshot.resident_bytes,
                snapshot.hard_limit_bytes,
                cached_physical_limit,
                ratio,
                worker_period_ms,
                has_previous_action,
                elapsed_since_last_action_ms);

            if (!decision.should_act)
                continue;

            auto res = process_list.cancelTopMemoryQueries(
                decision.bytes_to_shed,
                decision.primary_min_query_memory_bytes,
                snapshot.resident_bytes,
                decision.effective_limit_bytes);

            if (res.cancelled_queries == 0
                && res.already_cancelling_bytes < decision.bytes_to_shed
                && decision.primary_min_query_memory_bytes > decision.fallback_min_query_memory_bytes)
            {
                res = process_list.cancelTopMemoryQueries(
                    decision.bytes_to_shed,
                    decision.fallback_min_query_memory_bytes,
                    snapshot.resident_bytes,
                    decision.effective_limit_bytes);
            }

            const double resident_pct = 100.0 * static_cast<double>(snapshot.resident_bytes)
                / static_cast<double>(decision.effective_limit_bytes);

            if (res.cancelled_queries > 0)
            {
                ProfileEvents::increment(ProfileEvents::MemoryPressureCancelledQueries, res.cancelled_queries);
                last_action_time = now;
                has_previous_action = true;

                LOG_WARNING(
                    log,
                    "Memory pressure detected (resident: {}, effective limit: {}, usage: {:.1f}%, threshold: {:.1f}%, emergency: {}): "
                    "cancelled {} query(ies) holding ~{} (target shed: {})",
                    formatReadableSizeWithBinarySuffix(snapshot.resident_bytes),
                    formatReadableSizeWithBinarySuffix(decision.effective_limit_bytes),
                    resident_pct,
                    ratio * 100.0,
                    decision.emergency,
                    res.cancelled_queries,
                    formatReadableSizeWithBinarySuffix(res.estimated_freed_bytes),
                    formatReadableSizeWithBinarySuffix(decision.bytes_to_shed));

                memory_worker.triggerPurge();
            }
            else if (decision.allow_merge_fallback && res.already_cancelling_bytes == 0)
            {
                if (auto cancelled_merge = merge_list.cancelLargest(decision.fallback_min_query_memory_bytes))
                {
                    ProfileEvents::increment(ProfileEvents::MemoryPressureCancelledMerges);
                    last_action_time = now;
                    has_previous_action = true;

                    LOG_WARNING(
                        log,
                        "Emergency memory pressure detected (resident: {}, effective limit: {}, usage: {:.1f}%) with no cancellable queries: "
                        "cancelled largest merge on {} -> {} holding {}",
                        formatReadableSizeWithBinarySuffix(snapshot.resident_bytes),
                        formatReadableSizeWithBinarySuffix(decision.effective_limit_bytes),
                        resident_pct,
                        cancelled_merge->table_name,
                        cancelled_merge->result_part_name,
                        formatReadableSizeWithBinarySuffix(cancelled_merge->memory_usage));

                    memory_worker.triggerPurge();
                }
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to handle memory pressure tick");
        }
    }
}

}
