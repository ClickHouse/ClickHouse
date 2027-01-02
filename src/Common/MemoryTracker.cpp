#include <Common/Jemalloc.h>
#include <Common/MemoryTracker.h>
#include <Common/StackTrace.h>

#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/HashTable/Hash.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/MemoryTrackerUntrackedAllocationsBlockerInThread.h>
#include <Common/OvercommitTracker.h>
#include <Common/PageCache.h>
#include <Common/IMemoryReleasableCache.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#if !defined(OS_WINDOWS)
/// The memory profiler's samples travel to `trace_log` through `TraceSender`, which rides on the
/// signal-handler pipe and is not built on Windows. There is nothing to send them to there, so
/// the sends below are left out rather than routed somewhere that discards them.
#include <Common/TraceSender.h>
#endif
#include <Common/UntrackedMemoryRegistry.h>
#include <Common/VariableContext.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/thread_local_rng.h>
#include <base/arithmeticOverflow.h>
#include <base/defines.h>
#include <base/scope_guard.h>

#include "config.h"

#if USE_JEMALLOC
#    include <jemalloc/jemalloc.h>

#endif

#include <algorithm>
#include <atomic>
#include <limits>
#include <random>
#include <cstdlib>
#include <mutex>
#include <string>


namespace
{

/// MemoryTracker cannot throw MEMORY_LIMIT_EXCEEDED (either configured memory
/// limit reached or fault injected), in the following cases:
///
/// - when it is explicitly blocked with LockExceptionInThread
///
/// - when there are uncaught exceptions objects in the current thread
///   (to avoid std::terminate())
///
///   NOTE: that since C++11 destructor marked with noexcept by default, and
///   this means that any throw from destructor (that is not marked with
///   noexcept(false)) will cause std::terminate()
bool inline memoryTrackerCanThrow(VariableContext level, bool fault_injection)
{
    return !LockMemoryExceptionInThread::isBlocked(level, fault_injection) && !std::uncaught_exceptions();
}

}

namespace CurrentMetrics
{
    extern const Metric MemoryTrackingUncorrected;
}

namespace DB
{
    namespace ErrorCodes
    {
        extern const int MEMORY_LIMIT_EXCEEDED;
        extern const int LOGICAL_ERROR;
    }
}

namespace
{

inline std::string_view toDescription(OvercommitResult result)
{
    switch (result)
    {
    case OvercommitResult::NONE:
        return "";
    case OvercommitResult::DISABLED:
        return "Memory overcommit isn't used. Waiting time or overcommit denominator are set to zero";
    case OvercommitResult::MEMORY_FREED:
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "OvercommitResult::MEMORY_FREED shouldn't be asked for description");
    case OvercommitResult::SELECTED:
        return "Query was selected to stop by OvercommitTracker";
    case OvercommitResult::TIMEOUTED:
        return "Waiting timeout for memory to be freed is reached";
    case OvercommitResult::NOT_ENOUGH_FREED:
        return "Memory overcommit has not freed enough memory";
    }
}

thread_local bool memory_samples_blocked = false;

bool shouldTrackAllocation(Float64 probability, void * ptr)
{
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wimplicit-const-int-float-conversion"
    return static_cast<double>(intHash64(uintptr_t(ptr))) < static_cast<double>(std::numeric_limits<uint64_t>::max()) * probability;
#pragma clang diagnostic pop
}

}

MemorySamplingBlockerInThread::MemorySamplingBlockerInThread(bool block)
    : was_blocked(memory_samples_blocked)
{
    if (block)
        memory_samples_blocked = true;
}

MemorySamplingBlockerInThread::~MemorySamplingBlockerInThread()
{
    memory_samples_blocked = was_blocked;
}

void AllocationTrace::onAllocImpl(void * ptr, [[maybe_unused]] size_t size) const
{
    if (memory_samples_blocked || (sample_probability < 1 && !shouldTrackAllocation(sample_probability, ptr)))
        return;

    [[maybe_unused]] auto memory_blocked_context = MemoryTrackerBlockerInThread::getLevel();
    MemoryTrackerBlockerInThread untrack_lock(VariableContext::Global);
#if !defined(OS_WINDOWS)
    DB::TraceSender::send(DB::TraceType::MemorySample, StackTrace(), {
        .size = Int64(size),
        .ptr = ptr,
        .memory_blocked_context = memory_blocked_context,
    });
#endif
}

void AllocationTrace::onFreeImpl(void * ptr, [[maybe_unused]] size_t size) const
{
    if (memory_samples_blocked || (sample_probability < 1 && !shouldTrackAllocation(sample_probability, ptr)))
        return;

    [[maybe_unused]] auto memory_blocked_context = MemoryTrackerBlockerInThread::getLevel();
    MemoryTrackerBlockerInThread untrack_lock(VariableContext::Global);
#if !defined(OS_WINDOWS)
    DB::TraceSender::send(DB::TraceType::MemorySample, StackTrace(), {
        .size = -Int64(size),
        .ptr = ptr,
        .memory_blocked_context = memory_blocked_context,
    });
#endif
}

namespace ProfileEvents
{
    extern const Event QueryMemoryLimitExceeded;
    extern const Event GlobalMemoryLimitExceeded;
    extern const Event PageCacheOvercommitResize;
    extern const Event MemoryAllocatedWithoutCheck;
    extern const Event MemoryAllocatedWithoutCheckBytes;
    extern const Event MemoryCredits;
    extern const Event QueryMemoryDriftSettled;
    extern const Event QueryMemoryDriftSettledBytes;
    extern const Event MemoryLargeAllocationTraced;
}

using namespace std::chrono_literals;

static constexpr size_t log_peak_memory_usage_every = 1ULL << 30;
static std::atomic_bool total_memory_tracker_initialized{false};
static std::atomic<UInt64> min_allocation_size_to_log_stack_trace{0};
/// Symbolizing in TraceCollector is expensive and the trigger repeats, so traces are budgeted.
static constexpr UInt64 max_large_allocations_traced = 10;
static std::atomic<UInt64> large_allocations_traced{0};

MemoryTracker total_memory_tracker(nullptr, VariableContext::Global);
MemoryTracker background_memory_tracker(&total_memory_tracker, VariableContext::User, false);

bool isTotalMemoryTrackerInitialized()
{
    return total_memory_tracker_initialized.load(std::memory_order_acquire);
}

MemoryTracker::MemoryTracker(VariableContext level_) : MemoryTracker(&total_memory_tracker, level_)
{
}

MemoryTracker::MemoryTracker(MemoryTracker * parent_, VariableContext level_) : MemoryTracker(parent_, level_, true)
{
}

MemoryTracker::MemoryTracker(MemoryTracker * parent_, VariableContext level_, bool log_peak_memory_usage_in_destructor_)
    : parent(parent_), log_peak_memory_usage_in_destructor(log_peak_memory_usage_in_destructor_), level(level_)
{
    if (parent_ && level == VariableContext::Process)
        parent_->attachChild();
    if (this == &total_memory_tracker)
        total_memory_tracker_initialized.store(true, std::memory_order_release);
}

MemoryTracker::~MemoryTracker()
{
    /// We need to explicitly reset MainThreadStatus earlier, to avoid using total_memory_tracker after it has been destroyd
    if (this == &total_memory_tracker)
    {
        total_memory_tracker_initialized.store(false, std::memory_order_release);
        DB::MainThreadStatus::reset();
    }

    if (level == VariableContext::Process)
    {
        try
        {
            settleDriftOnQueryEnd();
            if (auto * loaded_parent = parent.load(std::memory_order_relaxed))
                loaded_parent->detachChild();
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Exception in Logger, intentionally swallow, as for the peak usage log below.
        }
    }

    if ((level == VariableContext::Process || level == VariableContext::User) && peak && log_peak_memory_usage_in_destructor)
    {
        try
        {
            logPeakMemoryUsage();
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Exception in Logger, intentionally swallow.
        }
    }
}

void MemoryTracker::logPeakMemoryUsage()
{
    log_peak_memory_usage_in_destructor = false;
    const auto * description = description_ptr.load(std::memory_order_relaxed);
    auto peak_bytes = peak.load(std::memory_order::relaxed);
    if (peak_bytes < 128 * 1024)
        return;
    LOG_DEBUG(
        getLogger("MemoryTracker"),
        "{}{} memory usage: {}.",
        description ? std::string(description) : "",
        description ? " peak" : "Peak",
        ReadableSize(peak_bytes));
}

void MemoryTracker::logMemoryUsage(Int64 current) const
{
    const auto * description = description_ptr.load(std::memory_order_relaxed);
    LOG_DEBUG(
        getLogger("MemoryTracker"),
        "{}{} memory usage: {}.",
        description ? std::string(description) : "",
        description ? " current" : "Current",
        ReadableSize(current));
}

void MemoryTracker::injectFault() const
{
    if (!memoryTrackerCanThrow(level, true))
    {
        LOG_WARNING(getLogger("MemoryTracker"),
                    "Cannot inject fault at specific point. Uncaught exceptions: {}, stack trace:\n{}",
                    std::uncaught_exceptions(), StackTrace().toString());
        return;
    }

    /// Prevent recursion. Exception::ctor -> std::string -> new[] -> MemoryTracker::alloc
    MemoryTrackerBlockerInThread untrack_lock(VariableContext::Global);

    ProfileEvents::increment(ProfileEvents::QueryMemoryLimitExceeded);
    if (level == VariableContext::Global)
        ProfileEvents::increment(ProfileEvents::GlobalMemoryLimitExceeded);
    const auto * description = description_ptr.load(std::memory_order_relaxed);
    throw DB::Exception(
        DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED,
        "{}{}: fault injected (at specific point)",
        description ? description : "",
        description ? " memory tracker" : "Memory tracker");
}

static void incrementAllocationWithoutCheck(Int64 size) noexcept
{
    ProfileEvents::increment(ProfileEvents::MemoryAllocatedWithoutCheck);
    if (size < 0)
        return;

    ProfileEvents::increment(ProfileEvents::MemoryAllocatedWithoutCheckBytes, size);

    if (MemoryTrackerUntrackedAllocationsBlockerInThread::isBlocked())
        return;

    /// The choice is arbitrary (maybe we should decrease it)
    constexpr Int64 threshold = 16 * 1024 * 1024;

    if (size > threshold)
    {
#if !defined(OS_WINDOWS)
        DB::TraceSender::send(DB::TraceType::MemoryAllocatedWithoutCheck, StackTrace(), DB::TraceSender::Extras{
            .size = size,
            .memory_blocked_context = MemoryTrackerBlockerInThread::getLevel(),
        });
#endif
    }
}

void MemoryTracker::setMinAllocationSizeToLogStackTrace(UInt64 value)
{
    /// Capturing a stack costs an unwind and the trace is delivered through the TraceCollector
    /// pipe, so without a collector the setting could only throw work away.
#if defined(OS_WINDOWS)
    /// There is no `TraceSender` on Windows, hence never a collector to deliver the trace to.
    const bool collecting = false;
#else
    const bool collecting = DB::TraceSender::isCollecting();
#endif
    if (value && !collecting)
    {
        static std::once_flag warned;
        std::call_once(warned, []
        {
            LOG_WARNING(
                getLogger("MemoryTracker"),
                "min_allocation_size_to_log_stack_trace is ignored because the trace collector is not "
                "running (it requires `trace_log` to be configured).");
        });
        value = 0;
    }

    /// Release pairs with the acquire at the detect sites, so a thread that sees the threshold also sees the collector's budget reset.
    min_allocation_size_to_log_stack_trace.store(value, std::memory_order_release);
}

void MemoryTracker::resetLargeAllocationTraceBudget()
{
    large_allocations_traced.store(0, std::memory_order_relaxed);
}

UInt64 MemoryTracker::getMinAllocationSizeToLogStackTrace()
{
    return min_allocation_size_to_log_stack_trace.load(std::memory_order_relaxed);
}

void MemoryTracker::traceLargeAllocation([[maybe_unused]] Int64 size) noexcept
{
    /// Tracing the collector's own allocations would feed the diagnostic with itself. Deliberately
    /// narrower than MemoryTrackerUntrackedAllocationsBlockerInThread, which also covers system-log
    /// enqueues and whole ZooKeeper thread loops - the background paths this exists to catch.
    if (DB::getThreadName() == DB::ThreadName::TRACE_COLLECTOR)
        return;

    if (large_allocations_traced.fetch_add(1, std::memory_order_relaxed) >= max_large_allocations_traced)
        return;

    ProfileEvents::increment(ProfileEvents::MemoryLargeAllocationTraced);

    /// Unsymbolized: StackTrace::toString takes the symbolizer cache mutex and allocates, neither of
    /// which may happen inside an allocation. TraceCollector symbolizes instead.
#if !defined(OS_WINDOWS)
    DB::TraceSender::send(DB::TraceType::MemoryLargeAllocation, StackTrace(), DB::TraceSender::Extras{
        .size = size,
        .memory_context = level,
        .memory_blocked_context = MemoryTrackerBlockerInThread::getLevel(),
    });
#endif
}

AllocationTrace MemoryTracker::allocImpl(Int64 size, bool enforce_memory_limit, MemoryTracker * query_tracker, double _sample_probability)
{
    if (size < 0)
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Negative size ({}) is passed to MemoryTracker. It is a bug.", size);

    if (_sample_probability < 0)
        _sample_probability = sample_probability.load(std::memory_order_relaxed);

    if (!isSizeOkForSampling(size))
        _sample_probability = 0;

    if (MemoryTrackerBlockerInThread::isBlocked(level))
    {
        if (level == VariableContext::Global)
        {
            /// For global memory tracker always update memory usage.
            Int64 will_be = amount.fetch_add(size, std::memory_order_relaxed) + size;
            rss.fetch_add(size, std::memory_order_relaxed);
            updatePeak(will_be, /*log_memory_usage=*/ false);

            auto metric_loaded = metric.load(std::memory_order_relaxed);
            if (metric_loaded != CurrentMetrics::end())
                CurrentMetrics::add(metric_loaded, size);

            /// This branch returns below without reaching commitAllocation, so an allocation charged here would otherwise go unreported.
            const UInt64 trace_threshold = min_allocation_size_to_log_stack_trace.load(std::memory_order_acquire);
            if (unlikely(trace_threshold && static_cast<UInt64>(size) >= trace_threshold))
                traceLargeAllocation(size);
        }

        /// Since the MemoryTrackerBlockerInThread should respect the level, we should go to the next parent.
        if (auto * loaded_next = parent.load(std::memory_order_acquire))
        {
            MemoryTracker * tracker = level == VariableContext::Process ? this : query_tracker;
            return loaded_next->allocImpl(size, enforce_memory_limit, tracker, _sample_probability);
        }

        return AllocationTrace(_sample_probability);
    }

    /** Using memory_order_relaxed means that if allocations are done simultaneously,
      *  we allow exception about memory limit exceeded to be thrown only on next allocation.
      * So, we allow over-allocations.
      */
    Int64 will_be = size ? size + amount.fetch_add(size, std::memory_order_relaxed) : amount.load(std::memory_order_relaxed);
    Int64 will_be_rss = 0;
    if (level == VariableContext::Global)
        will_be_rss = size ? size + rss.fetch_add(size, std::memory_order_relaxed) : rss.load(std::memory_order_relaxed);

    Int64 current_hard_limit = hard_limit.load(std::memory_order_relaxed);
    bool memory_limit_exceeded_ignored = false;

    double current_fault_probability = fault_probability.load(std::memory_order_relaxed);
    std::bernoulli_distribution fault(current_fault_probability);
    if (unlikely(current_fault_probability > 0.0 && fault(thread_local_rng)))
    {
        if (memoryTrackerCanThrow(level, true) && enforce_memory_limit)
        {
            decrementLocalUsage(size, LocalUsageDecrement::RollbackOfFailedAllocation);

            /// Prevent recursion. Exception::ctor -> std::string -> new[] -> MemoryTracker::alloc
            MemoryTrackerBlockerInThread untrack_lock(VariableContext::Global);

            ProfileEvents::increment(ProfileEvents::QueryMemoryLimitExceeded);
            if (level == VariableContext::Global)
                ProfileEvents::increment(ProfileEvents::GlobalMemoryLimitExceeded);
            const auto * description = description_ptr.load(std::memory_order_relaxed);
            throw DB::Exception(
                DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED,
                "{}{}: fault injected. Would use {} (attempt to allocate chunk of {}), maximum: {}",
                description ? description : "",
                description ? " memory tracker" : "Memory tracker",
                formatReadableSizeWithBinarySuffix(will_be),
                formatReadableSizeWithBinarySuffix(size),
                formatReadableSizeWithBinarySuffix(current_hard_limit));
        }

        memory_limit_exceeded_ignored = true;
    }

    if (unlikely(
            current_hard_limit && (will_be > current_hard_limit || (level == VariableContext::Global && will_be_rss > current_hard_limit))))
    {
#if USE_JEMALLOC
        /// Skip jemalloc profile flushing if allocations are denied in the current scope
        /// (e.g. in signal handlers or MergeTreeBackgroundExecutor), because flushProfile allocates.
        /// Mirrors the same guard in updatePeak; this path is reached via the member
        /// MemoryTracker::allocImpl (adjustWithUntrackedMemory), which bypasses
        /// CurrentMemoryTracker's own deny check, so the deny flag is still set here.
        if (level == VariableContext::Global && (jemalloc_flush_profile_on_memory_exceeded_interval_s || jemalloc_flush_profile_on_memory_exceeded)
#ifdef MEMORY_TRACKER_DEBUG_CHECKS
            && !memory_tracker_always_throw_logical_error_on_allocation
#endif
            )
        {
            MemoryTrackerBlockerInThread untrack_lock(VariableContext::Global);
            bool prof_active = false;
            if (DB::Jemalloc::tryGetValue("prof.active", prof_active) && prof_active)
            {
                char * flush_prefix = nullptr;
                if (!DB::Jemalloc::tryGetValue("opt.prof_prefix", flush_prefix))
                    flush_prefix = nullptr;
                if (!flush_prefix)
                {
                    if (enforce_memory_limit)
                        LOG_WARNING(getLogger("MemoryTracker"), "Cannot flush memory profile, empty prefix");
                }
                else if (jemalloc_flush_profile_on_memory_exceeded_interval_s)
                {
                    static std::atomic<UInt64> last_flush_time{0};
                    UInt64 now = static_cast<UInt64>(time(nullptr));
                    UInt64 last = last_flush_time.load(std::memory_order_relaxed);
                    if (now - last >= jemalloc_flush_profile_on_memory_exceeded_interval_s
                        && last_flush_time.compare_exchange_strong(last, now, std::memory_order_relaxed))
                    {
                        auto flushed_profile = DB::Jemalloc::flushProfile(flush_prefix);
                        if (enforce_memory_limit)
                            LOG_INFO(getLogger("MemoryTracker"), "Flushed memory profile to {} after total memory exceeded", flushed_profile);
                    }
                }
                else
                {
                    static std::atomic<uint64_t> flush_count = 0;
                    if (flush_count.fetch_add(1, std::memory_order_relaxed) < 100)
                    {
                        auto flushed_profile = DB::Jemalloc::flushProfile(flush_prefix);
                        if (enforce_memory_limit)
                            LOG_INFO(getLogger("MemoryTracker"), "Flushed memory profile to {} after total memory exceeded", flushed_profile);
                    }
                }
            }
        }
#endif

        /// Try to evict from userspace page cache or kill a lower-priority query to free up memory.
        /// These operations are relatively slow, so we do them only if memoryTrackerCanThrow;
        /// otherwise all allocations may get slow when above memory limit.
        if (memoryTrackerCanThrow(level, false) && enforce_memory_limit)
        {
            refusing_amount.fetch_add(size, std::memory_order_relaxed);
            SCOPE_EXIT(refusing_amount.fetch_sub(size, std::memory_order_relaxed));

            OvercommitResult overcommit_result = OvercommitResult::NONE;

            /// Try to shrink the userspace page cache.
            DB::PageCache * page_cache_ptr = nullptr;
            if (level == VariableContext::Global)
                page_cache_ptr = page_cache.load(std::memory_order_relaxed);
            if (page_cache_ptr)
            {
                ProfileEvents::increment(ProfileEvents::PageCacheOvercommitResize);
                if (page_cache_ptr->autoResize(std::max(will_be, will_be_rss), current_hard_limit))
                    overcommit_result = OvercommitResult::MEMORY_FREED;
            }

            /// Then the columns cache, which also gives its memory back on demand.
            if (overcommit_result == OvercommitResult::NONE && level == VariableContext::Global)
            {
                DB::IMemoryReleasableCache * releasable_cache_ptr = DB::getMemoryReleasableCache();
                if (releasable_cache_ptr && releasable_cache_ptr->autoResize(std::max(will_be, will_be_rss), current_hard_limit))
                    overcommit_result = OvercommitResult::MEMORY_FREED;
            }

            /// If that wasn't enough, try to stop some query.
            if (overcommit_result == OvercommitResult::NONE)
            {
                if (auto * overcommit_tracker_ptr = overcommit_tracker.load(std::memory_order_relaxed); overcommit_tracker_ptr && query_tracker != nullptr)
                    overcommit_result = overcommit_tracker_ptr->needToStopQuery(query_tracker, size);
            }

            if (overcommit_result != OvercommitResult::MEMORY_FREED)
            {
                decrementLocalUsage(size, LocalUsageDecrement::RollbackOfFailedAllocation);

                bool overcommit_result_ignore
                    = overcommit_result == OvercommitResult::NONE || overcommit_result == OvercommitResult::DISABLED;

                /// Prevent recursion. Exception::ctor -> std::string -> new[] -> MemoryTracker::alloc
                MemoryTrackerBlockerInThread untrack_lock(VariableContext::Global);
                ProfileEvents::increment(ProfileEvents::QueryMemoryLimitExceeded);
                if (level == VariableContext::Global)
                    ProfileEvents::increment(ProfileEvents::GlobalMemoryLimitExceeded);
                const auto * description = description_ptr.load(std::memory_order_relaxed);

                if (level == VariableContext::Global)
                {
                    const Int64 untracked = DB::UntrackedMemoryRegistry::instance().sum();
                    throw DB::Exception(
                        DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED,
                        "{}{} exceeded: "
                        "would use {} (attempt to allocate chunk of {}), "
                        "current RSS: {}"
                        "{}, " /// page cache
                        "maximum: {}."
                        "{} Untracked memory across all threads: {}.",
                        description ? description : "",
                        description ? " memory limit" : "Memory limit",
                        formatReadableSizeWithBinarySuffix(will_be),
                        formatReadableSizeWithBinarySuffix(size),
                        formatReadableSizeWithBinarySuffix(rss.load(std::memory_order_relaxed)),
                        page_cache_ptr ? ", userspace page cache " + formatReadableSizeWithBinarySuffix(page_cache_ptr->sizeInBytes()) : "",
                        formatReadableSizeWithBinarySuffix(current_hard_limit),
                        overcommit_result_ignore ? "" : fmt::format(" OvercommitTracker decision: {}.", toDescription(overcommit_result)),
                        formatReadableSizeWithBinarySuffix(untracked));
                }
                else
                {
                    throw DB::Exception(DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED,
                        "{}{} exceeded: would use {} (attempt to allocate chunk of {}), maximum: {}.{}",
                        description ? description : "",
                        description ? " memory limit" : "Memory limit",
                        formatReadableSizeWithBinarySuffix(will_be),
                        formatReadableSizeWithBinarySuffix(size),
                        formatReadableSizeWithBinarySuffix(current_hard_limit),
                        overcommit_result_ignore ? "" : fmt::format(" OvercommitTracker decision: {}.", toDescription(overcommit_result)));
                }
            }

            // If OvercommitTracker::needToStopQuery returned false, it guarantees that enough memory is freed.
            // This memory is already counted in variable `amount` in the moment of `will_be` initialization.
            // Now we just need to update value stored in `will_be`, because it should have changed.
            will_be = amount.load(std::memory_order_relaxed);
        }
        else
        {
            memory_limit_exceeded_ignored = true;
        }
    }

    AllocationTrace allocation_trace(_sample_probability);
    if (auto * loaded_next = parent.load(std::memory_order_acquire))
    {
        MemoryTracker * tracker = level == VariableContext::Process ? this : query_tracker;
        try
        {
            allocation_trace = loaded_next->allocImpl(size, enforce_memory_limit, tracker, _sample_probability);
        }
        catch (...)
        {
            decrementLocalUsage(size, LocalUsageDecrement::RollbackOfFailedAllocation);
            throw;
        }
    }

    /// Accumulate the time integral of memory usage (the MemoryCredits profile event) only now, when the allocation has
    /// passed every check: until then the bytes are in flight and may be rolled back, so they are not held.
    if (size && tracksMemoryCredits())
        updateMemoryCredits(memory_credits_held_amount.fetch_add(size, std::memory_order_relaxed));

    commitAllocation(size, will_be, memory_limit_exceeded_ignored, enforce_memory_limit);
    return allocation_trace;
}

Int64 MemoryTracker::decrementLocalUsage(Int64 size, LocalUsageDecrement kind) noexcept
{
    Int64 accounted_size = size;
    if (level == VariableContext::Global)
    {
        amount.fetch_sub(accounted_size, std::memory_order_relaxed);
        rss.fetch_sub(accounted_size, std::memory_order_relaxed);
    }
    else if (level == VariableContext::Thread)
    {
        /// Could become negative if memory allocated in this thread is freed in another one
        amount.fetch_sub(accounted_size, std::memory_order_relaxed);
    }
    else
    {
        /// A query may free memory it never held (e.g. a cache eviction): take only what is there, in one
        /// compare-exchange so that concurrent frees cannot together remove more than is there.
        Int64 current = amount.load(std::memory_order_relaxed);
        do
        {
            accounted_size = std::min(size, std::max<Int64>(current, 0));
        }
        while (!amount.compare_exchange_weak(current, current - accounted_size, std::memory_order_relaxed));

        /// Keep `memory_credits_held_amount` equal to `amount` without the in-flight bytes. A free takes off what was
        /// taken off `amount`. A rolled back allocation was never added there, so normally nothing changes; only when
        /// `amount` could not give back all of it (a concurrent free of memory never held took it already) does the
        /// difference have to be added back, as that free has already taken it off.
        if (tracksMemoryCredits())
        {
            const Int64 held_change = kind == LocalUsageDecrement::RollbackOfFailedAllocation ? size - accounted_size : -accounted_size;
            if (held_change)
            {
                const Int64 previous_held = memory_credits_held_amount.fetch_add(held_change, std::memory_order_relaxed);
                /// An adjustment (drift settlement in the destructor, `reparent`, `handOverToServer`) may run on a thread that
                /// does not belong to this tracker: e.g. `ProcessList::getUserInfo` keeps a copy of the thread group of another
                /// query, and releasing it may destroy that query's tracker on the thread of the inspecting query. Charging through
                /// `CurrentThread` would credit the elapsed interval to the wrong query, so it is kept in this tracker and published
                /// by its next update or flush instead (and dropped if the tracker is being destroyed: the query has finished).
                if (kind == LocalUsageDecrement::Adjustment)
                    addPendingMemoryCredits(takeMemoryCreditsDelta(previous_held));
                else
                    updateMemoryCredits(previous_held);
            }
        }
    }

    return accounted_size;
}

void MemoryTracker::commitAllocation(Int64 size, Int64 will_be, bool memory_limit_exceeded_ignored, bool enforce_memory_limit) noexcept
{
    /// Only reached once the allocation survived every limit check, so a refused or reverted add is
    /// never reported here.
    if (level == VariableContext::Global)
    {
        const UInt64 trace_threshold = min_allocation_size_to_log_stack_trace.load(std::memory_order_acquire);
        if (unlikely(trace_threshold && static_cast<UInt64>(size) >= trace_threshold))
            traceLargeAllocation(size);
    }

    const auto current_profiler_limit = profiler_limit.load(std::memory_order_relaxed);
    bool allocation_traced = false;
    if (unlikely(current_profiler_limit && will_be > current_profiler_limit))
    {
        [[maybe_unused]] auto memory_blocked_context = MemoryTrackerBlockerInThread::getLevel();
#if !defined(OS_WINDOWS)
        DB::TraceSender::send(DB::TraceType::Memory, StackTrace(), {
            .size = size,
            .memory_context = level,
            .memory_blocked_context = memory_blocked_context,
        });
#endif
        const auto step = profiler_step.load(std::memory_order_relaxed);
        setOrRaiseProfilerLimit((will_be + step - 1) / step * step);
        allocation_traced = true;
    }

    /// An allocation over the limit without a check is real memory, but `will_be` may include the allocations that are
    /// being refused, and `refusing_amount` read later may not match them. Both are read now, so that the peak excludes the
    /// allocations being refused at this moment. A refusal that ends between the two loads makes the peak slightly off,
    /// which is close enough for a peak, and much closer than ignoring these allocations.
    const Int64 peak_candidate = memory_limit_exceeded_ignored
        ? amount.load(std::memory_order_relaxed) - refusing_amount.load(std::memory_order_relaxed)
        : will_be;
    const bool peak_updated = updatePeak(peak_candidate, enforce_memory_limit);

    if (memory_limit_exceeded_ignored || !enforce_memory_limit)
        incrementAllocationWithoutCheck(size);

    auto metric_loaded = metric.load(std::memory_order_relaxed);
    if (metric_loaded != CurrentMetrics::end() && size)
        CurrentMetrics::add(metric_loaded, size);

    if (peak_updated && allocation_traced)
    {
        [[maybe_unused]] auto memory_blocked_context = MemoryTrackerBlockerInThread::getLevel();
#if !defined(OS_WINDOWS)
        DB::TraceSender::send(DB::TraceType::MemoryPeak, StackTrace(), {
            .size = will_be,
            .memory_context = level,
            .memory_blocked_context = memory_blocked_context,
        });
#endif
    }
}

void MemoryTracker::adjustWithUntrackedMemory(Int64 untracked_memory)
{
    if (untracked_memory > 0)
        std::ignore = allocImpl(untracked_memory, /*enforce_memory_limit*/ false);
    else
        std::ignore = free(-untracked_memory);
}


Int64 MemoryTracker::adjustLocally(Int64 size, LocalUsageDecrement kind)
{
    Int64 removed = decrementLocalUsage(size, kind);
    if (removed < 0)
        updatePeak(amount.load(std::memory_order_relaxed), /*log_memory_usage*/ false);
    else if (removed > 0)
    {
        if (auto * overcommit_tracker_ptr = overcommit_tracker.load(std::memory_order_relaxed))
            overcommit_tracker_ptr->tryContinueQueryExecutionAfterFree(removed);
    }

    auto metric_loaded = metric.load(std::memory_order_relaxed);
    if (metric_loaded != CurrentMetrics::end())
        CurrentMetrics::sub(metric_loaded, removed);

    return removed;
}


void MemoryTracker::settleDriftOnQueryEnd()
{
    Int64 drift = amount.load(std::memory_order_relaxed);
    if (drift == 0)
        return;

    /// Nested groups (a view, a merge inside `OPTIMIZE`) leave their drift to the query above them.
    auto * user_tracker = parent.load(std::memory_order_relaxed);
    if (!user_tracker || user_tracker->level != VariableContext::User)
        return;

    /// Another query of the same user may be releasing the same bytes right now, so count what was actually removed.
    Int64 settled = user_tracker->adjustLocally(drift);
    adjustLocally(drift);
    if (settled == 0)
        return;

    ProfileEvents::increment(ProfileEvents::QueryMemoryDriftSettled);
    ProfileEvents::increment(ProfileEvents::QueryMemoryDriftSettledBytes, std::abs(settled));
}


void MemoryTracker::handOverToServer(Int64 size)
{
    for (auto * tracker = this; size > 0 && tracker && tracker->level != VariableContext::Global;
         tracker = tracker->parent.load(std::memory_order_relaxed))
    {
        /// A thread's tracker counts what the thread allocated, not what the query holds.
        if (tracker->level != VariableContext::Thread)
            size = tracker->adjustLocally(size);
    }
}


Int64 MemoryTracker::unexpectedDrift() const
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    auto * loaded_parent = parent.load(std::memory_order_relaxed);
    if (!loaded_parent || loaded_parent->level != VariableContext::User || drift_expected.load(std::memory_order_relaxed))
        return 0;
    Int64 drift = amount.load(std::memory_order_relaxed);
    /// Threads batch what they allocate and free (`max_untracked_memory`), so a free can arrive before the allocation
    /// it matches. It goes to the server total, and the allocation, arriving later, stays here without being drift.
    if (drift > 0)
        drift = std::max<Int64>(drift - freed_beyond_held.load(std::memory_order_relaxed), 0);
    return std::abs(drift) > drift_warn_threshold ? drift : 0;
#else
    return 0;
#endif
}


void MemoryTracker::attachChild()
{
    if (level == VariableContext::User)
        children_count.fetch_add(1);
}


void MemoryTracker::detachChild()
{
    if (level != VariableContext::User || children_count.fetch_sub(1) != 1)
        return;

    /// Read before checking again: a child attached meanwhile is either seen below or charges after the read.
    Int64 residual = amount.load();
    if (residual == 0 || children_count.load() != 0)
        return;

#ifdef DEBUG_OR_SANITIZER_BUILD
    if (std::abs(residual) > drift_warn_threshold)
    {
        const auto * description = description_ptr.load(std::memory_order_relaxed);
        /// Debug, not warning: some sites still drift and must be fixed before raising it.
        LOG_DEBUG(
            getLogger("MemoryTracker"),
            "{} has no queries left but is {} {}: memory was charged to it or freed against it outside of any query",
            description ? description : "A user",
            residual > 0 ? "still holding" : "over-credited by",
            ReadableSize(std::abs(residual)));
    }
#endif

    adjustLocally(residual);
}


void MemoryTracker::reparent(MemoryTracker * new_parent)
{
    auto * old_parent = parent.load(std::memory_order_acquire);

    /// The closest ancestor both chains share: the bytes stay charged to it and above.
    const MemoryTracker * common = nullptr;
    for (const auto * candidate = new_parent; candidate && !common; candidate = candidate->parent.load(std::memory_order_relaxed))
    {
        for (const auto * tracker = old_parent; tracker; tracker = tracker->parent.load(std::memory_order_relaxed))
        {
            if (tracker == candidate)
            {
                common = candidate;
                break;
            }
        }
    }

    const Int64 size = amount.load(std::memory_order_relaxed);

    /// Moving is not an allocation, so check the limits here, before anything changes.
    for (const auto * tracker = new_parent; size > 0 && tracker && tracker != common; tracker = tracker->parent.load(std::memory_order_relaxed))
    {
        Int64 limit = tracker->hard_limit.load(std::memory_order_relaxed);
        Int64 will_be = tracker->amount.load(std::memory_order_relaxed) + size;
        if (limit && will_be > limit)
        {
            const auto * description = tracker->description_ptr.load(std::memory_order_relaxed);
            throw DB::Exception(
                DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED,
                "{}{}exceeded: would use {} (attempt to move {} already allocated), maximum: {}",
                description ? description : "",
                description ? " memory limit " : "Memory limit ",
                ReadableSize(will_be),
                ReadableSize(size),
                ReadableSize(limit));
        }
    }

    setParent(new_parent);

    for (auto * tracker = old_parent; size && tracker && tracker != common && tracker->level != VariableContext::Global;
         tracker = tracker->parent.load(std::memory_order_relaxed))
        tracker->adjustLocally(size);
    for (auto * tracker = new_parent; size && tracker && tracker != common && tracker->level != VariableContext::Global;
         tracker = tracker->parent.load(std::memory_order_relaxed))
        tracker->adjustLocally(-size);
}


bool MemoryTracker::updatePeak(Int64 will_be, bool log_memory_usage) noexcept
{
    auto peak_old = peak.load(std::memory_order_relaxed);
    if (will_be <= peak_old)
        return false;

    peak.store(will_be, std::memory_order_relaxed);

    try
    {
        /// Prevent recursion. Logging and jemalloc profile flushing may allocate.
        MemoryTrackerBlockerInThread untrack_lock(VariableContext::Global);

        if (log_memory_usage && (level == VariableContext::Process || level == VariableContext::Global)
            && will_be / log_peak_memory_usage_every > peak_old / log_peak_memory_usage_every)
            logMemoryUsage(will_be);

#if USE_JEMALLOC
        /// Skip jemalloc profile flushing if allocations are denied in the current scope
        /// (e.g., in signal handlers or MergeTreeBackgroundExecutor), because flushProfile allocates.
        if (level == VariableContext::Global && jemalloc_flush_profile_interval_bytes
#ifdef MEMORY_TRACKER_DEBUG_CHECKS
            && !memory_tracker_always_throw_logical_error_on_allocation
#endif
            )
        {
            bool prof_active = false;
            if (DB::Jemalloc::tryGetValue("prof.active", prof_active) && prof_active)
            {
                static std::atomic<uint64_t> previous_flushed_peak = 0;
                char * flush_prefix = nullptr;
                if (!DB::Jemalloc::tryGetValue("opt.prof_prefix", flush_prefix))
                    flush_prefix = nullptr;
                if (!flush_prefix)
                {
                    if (log_memory_usage)
                        LOG_WARNING(getLogger("MemoryTracker"), "Cannot flush memory profile, empty prefix");
                }
                else
                {
                    auto previous_peak = previous_flushed_peak.load(std::memory_order_relaxed);
                    if (static_cast<uint64_t>(will_be) > (previous_peak + jemalloc_flush_profile_interval_bytes)
                        && previous_flushed_peak.compare_exchange_strong(previous_peak, will_be, std::memory_order_relaxed))
                    {
                        previous_flushed_peak.store(will_be, std::memory_order_relaxed);
                        auto flushed_profile = DB::Jemalloc::flushProfile(flush_prefix);
                        if (log_memory_usage)
                        {
                            LOG_INFO(
                                getLogger("MemoryTracker"),
                                "Flushed memory profile to {} after updating peak to {}",
                                flushed_profile,
                                formatReadableSizeWithBinarySuffix(will_be));
                        }
                    }
                }
            }
        }
#endif
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        DB::tryLogCurrentException("MemoryTracker");
    }

    return true;
}

AllocationTrace MemoryTracker::free(Int64 size, double _sample_probability)
{
    if (_sample_probability < 0)
        _sample_probability = sample_probability.load(std::memory_order_relaxed);

    if (!isSizeOkForSampling(size))
        _sample_probability = 0;

    if (MemoryTrackerBlockerInThread::isBlocked(level))
    {
        if (level == VariableContext::Global)
        {
            /// For global memory tracker always update memory usage.
            amount.fetch_sub(size, std::memory_order_relaxed);
            rss.fetch_sub(size, std::memory_order_relaxed);
            auto metric_loaded = metric.load(std::memory_order_relaxed);
            if (metric_loaded != CurrentMetrics::end())
                CurrentMetrics::sub(metric_loaded, size);
        }

        /// Since the MemoryTrackerBlockerInThread should respect the level, we should go to the next parent.
        if (auto * loaded_next = parent.load(std::memory_order_acquire))
            return loaded_next->free(size, _sample_probability);

        return AllocationTrace(_sample_probability);
    }

    /// free should never throw, we can update metric early.
    Int64 accounted_size = adjustLocally(size, LocalUsageDecrement::Free);

    auto * loaded_next = parent.load(std::memory_order_acquire);
    if (!loaded_next)
        return AllocationTrace(_sample_probability);

    /// A query freeing what it never held does not free it for its user either; only the server total holds it.
    if (accounted_size < size && loaded_next->level == VariableContext::User)
    {
        std::ignore = total_memory_tracker.free(size - accounted_size, _sample_probability);
#ifdef DEBUG_OR_SANITIZER_BUILD
        freed_beyond_held.fetch_add(size - accounted_size, std::memory_order_relaxed);
#endif
        size = accounted_size;
    }

    return loaded_next->free(size, _sample_probability);
}


UInt64 MemoryTracker::takeMemoryCreditsDelta(Int64 current_amount)
{
    /// MemoryCredits is the integral of memory usage over time, measured in byte-seconds (see `convertMemoryCreditsToByteSeconds`).
    /// It is accumulated only for the outermost Process-level tracker of a query or merge: the one whose
    /// parent is not itself a Process tracker. Its `amount` already aggregates all nested allocations, so
    /// charging there integrates the whole memory of the query. Nested Process trackers (created for
    /// materialized views or async-insert flushes, whose parent is the enclosing query's Process tracker)
    /// must be skipped: a single allocation traverses every Process tracker in the chain, so charging more
    /// than once would double-count. This also keeps the value independent of the depth of the tracker
    /// hierarchy and leaves the much hotter Global/Thread allocation paths untouched (they only pay a branch).
    /// The consequence is deliberate and documented in the description of the event: `MemoryCredits` is a
    /// query-scoped quantity, so the rows of the nested scopes (a materialized view in `system.query_views_log`)
    /// do not report it separately - the memory they hold is integrated into the enclosing query. Nested Process
    /// trackers therefore skip the delta; the value is charged once, to the counters of the thread group that owns
    /// this tracker (see `setMemoryCreditsCounters`). The exception is a flush of asynchronous inserts run by another
    /// query (`SYSTEM FLUSH ASYNC INSERT QUEUE`): it runs for another user, whose quota is charged from the counters of
    /// the flush, so it integrates its memory too and publishes it to its own counters alone
    /// (`MemoryCreditsPublishing::OwnCountersOnly`), and the enclosing query still integrates it once for itself.
    if (!tracksMemoryCredits() || memory_credits_stopped.load(std::memory_order_relaxed))
        return 0;

    /// Advance the timestamp on every allocation and free so the next interval is always measured from
    /// this point. This is done before the check below so that the very first allocation (which finds
    /// nothing held during the interval that just elapsed) seeds the timestamp instead of being skipped;
    /// otherwise the first interval a query holds memory would be lost entirely.
    /// The coarse clock is several times cheaper than the precise one, which matters on the allocation path when
    /// `max_untracked_memory` is small. Its resolution (a few milliseconds) is enough for an integral over time: the
    /// allocations within a tick are charged by the first update in the next tick, with the amount held at that moment.
    const UInt64 elapsed = advanceMemoryCreditsTimestamp(memory_credits_last_update_us, clock_gettime_ns(CLOCK_MONOTONIC_COARSE) / 1000);

    /// Attribute the just-elapsed interval only when memory was actually held during it: `current_amount <= 0`
    /// means no memory was held (or a rare negative accounting artifact).
    if (elapsed && current_amount > 0)
        return convertMemoryCreditsToByteSeconds(static_cast<UInt64>(current_amount), elapsed, memory_credits_remainder);
    return 0;
}


bool MemoryTracker::tracksMemoryCredits() const
{
    if (level != VariableContext::Process)
        return false;
    if (memory_credits_publishing == MemoryCreditsPublishing::OwnCountersOnly)
        return true;
    const auto * loaded_parent = parent.load(std::memory_order_acquire);
    return !loaded_parent || loaded_parent->level != VariableContext::Process;
}


UInt64 MemoryTracker::advanceMemoryCreditsTimestamp(std::atomic<UInt64> & last_update_us, UInt64 now_us)
{
    /// The clock is read before the update, so a caller may be descheduled in between while other threads advance the
    /// timestamp further. Such a caller must neither move the timestamp backward (the interval from its stale reading
    /// to the newer timestamp would be charged again by the next update) nor charge anything: the interval up to its
    /// reading has already been charged by the thread that moved the timestamp past it. So every elapsed interval is
    /// counted exactly once, with no gaps or overlaps, even when several threads of the same query update it concurrently.
    UInt64 prev = last_update_us.load(std::memory_order_relaxed);
    do
    {
        if (now_us <= prev)
            return 0;
    }
    while (!last_update_us.compare_exchange_weak(prev, now_us, std::memory_order_relaxed));

    /// `prev == 0` is the first update for this tracker, so there is no interval to attribute yet.
    return prev ? now_us - prev : 0;
}


UInt64 MemoryTracker::convertMemoryCreditsToByteSeconds(UInt64 bytes, UInt64 microseconds, std::atomic<UInt64> & remainder)
{
    /// The product in byte-microseconds does not fit into 64 bits already for a few minutes of 64 GiB, and a published
    /// value in byte-microseconds would wrap as fast, so the product is computed in 128 bits and published in byte-seconds.
    /// The sub-second part of every interval is carried in `remainder`, so that the many short intervals between
    /// allocations are not lost: the total published for a tracker never differs from the exact integral by a whole
    /// byte-second. `remainder` only grows (by less than a byte-second at a time), so concurrent updates need no CAS loop:
    /// the carry is the number of byte-second boundaries crossed by this addition.
    static constexpr UInt64 microseconds_per_second = 1'000'000;

    UInt64 whole = 0;
    UInt64 fraction = 0;
    UInt64 product = 0;
    if (!common::mulOverflow(bytes, microseconds, product))
    {
        whole = product / microseconds_per_second;
        fraction = product % microseconds_per_second;
    }
    else
    {
        const unsigned __int128 wide_product = static_cast<unsigned __int128>(bytes) * microseconds;
        const unsigned __int128 wide_whole = wide_product / microseconds_per_second;
        whole = wide_whole > std::numeric_limits<UInt64>::max() ? std::numeric_limits<UInt64>::max() : static_cast<UInt64>(wide_whole);
        fraction = static_cast<UInt64>(wide_product % microseconds_per_second);
    }

    const UInt64 previous_remainder = remainder.fetch_add(fraction, std::memory_order_relaxed);
    const UInt64 carry = (previous_remainder + fraction) / microseconds_per_second - previous_remainder / microseconds_per_second;
    return whole > std::numeric_limits<UInt64>::max() - carry ? std::numeric_limits<UInt64>::max() : whole + carry;
}


void MemoryTracker::addPendingMemoryCredits(UInt64 delta)
{
    if (delta)
        memory_credits_pending.fetch_add(delta, std::memory_order_relaxed);
}


UInt64 MemoryTracker::takePendingMemoryCredits(UInt64 delta)
{
    /// Load first: adjustments are rare, so the hot path does not write to the cache line.
    if (!memory_credits_pending.load(std::memory_order_relaxed))
        return delta;
    const UInt64 pending = memory_credits_pending.exchange(0, std::memory_order_relaxed);
    return delta > std::numeric_limits<UInt64>::max() - pending ? std::numeric_limits<UInt64>::max() : delta + pending;
}


bool MemoryTracker::publishMemoryCredits(UInt64 delta, bool trace)
{
    auto * counters = memory_credits_counters;
    if (!counters)
        return false;

    const auto amount = static_cast<ProfileEvents::Count>(delta);
    if (memory_credits_publishing == MemoryCreditsPublishing::OwnCountersOnly)
    {
        /// The enclosing Process tracker integrates the same memory for the enclosing query, its user and the server.
        counters->incrementLocal(ProfileEvents::MemoryCredits, amount);
    }
    else if (memory_credits_publishing == MemoryCreditsPublishing::OwnAndServerCounters)
    {
        /// The memory of this group is not charged to the query and the user that its counters are nested in.
        counters->incrementLocal(ProfileEvents::MemoryCredits, amount);
        ProfileEvents::global_counters.incrementNoTrace(ProfileEvents::MemoryCredits, amount);
    }
    else if (trace)
        counters->increment(ProfileEvents::MemoryCredits, amount);
    else
        counters->incrementNoTrace(ProfileEvents::MemoryCredits, amount);
    return true;
}


void MemoryTracker::updateMemoryCredits(Int64 current_amount)
{
    /// Called from alloc/free on a thread attached to this tracker or to one nested in it (possibly under a
    /// `ProfileEventsScope` or a nested Process group). The value is charged to the counters of the thread group that
    /// owns this tracker and not to the counters of the current thread: these may be attached elsewhere (the counters of
    /// a nested group whose memory is charged to the server alone are nested in the counters of the query; the counters
    /// of a thread are detached from the query in `ThreadStatus::detachFromGroup` before the cleanup that frees
    /// `local_data`). So the value propagates only to User / Global and never lands in Thread, scope, or nested
    /// Process counters used by `query_thread_log` / `query_views_log` / nested async-insert rows.
    ///
    /// A tracker without an owner keeps the delta (the timestamp has been advanced already).
    if (memory_credits_stopped.load(std::memory_order_relaxed))
        return;
    if (const UInt64 delta = takePendingMemoryCredits(takeMemoryCreditsDelta(current_amount)))
    {
        if (!publishMemoryCredits(delta, /*trace=*/ true))
            addPendingMemoryCredits(delta);
    }
}


void MemoryTracker::flushMemoryCredits()
{
    /// Called right before a snapshot of the thread group's counters. Allocations and frees
    /// only advance the integral on transitions, so a query that still holds memory at finish would otherwise
    /// lose the final segment (from the last alloc/free until now). Charge it here using the currently held
    /// amount, without the allocations still in flight: a snapshot may be taken while an allocation waits in the
    /// overcommit tracker and then fails, and the bytes it never obtained must not be charged. The snapshot may be
    /// taken on a foreign thread (e.g. SHOW PROCESSLIST, query metric log), so it does not trace: a `ProfileEvent` row
    /// in `system.trace_log` would carry the identity of the current thread, which may belong to another query or to
    /// no query at all.
    if (memory_credits_stopped.load(std::memory_order_relaxed))
        return;
    if (const UInt64 delta = takePendingMemoryCredits(takeMemoryCreditsDelta(getMemoryCreditsHeldAmount())))
    {
        if (!publishMemoryCredits(delta, /*trace=*/ false))
            addPendingMemoryCredits(delta);
    }
}


OvercommitRatio MemoryTracker::getOvercommitRatio()
{
    return { amount.load(std::memory_order_relaxed), soft_limit.load(std::memory_order_relaxed) };
}


OvercommitRatio MemoryTracker::getOvercommitRatio(Int64 limit)
{
    return { amount.load(std::memory_order_relaxed), limit };
}


void MemoryTracker::setOvercommitWaitingTime(UInt64 wait_time)
{
    /// The parameter is unsigned but the stored count is signed, so a value above the signed range would
    /// arrive negative and read as an already-expired wait. Saturating upwards keeps zero exact, which the
    /// overcommit tracker reads as "overcommit waiting is off".
    static constexpr UInt64 max_representable = static_cast<UInt64>(std::chrono::microseconds::max().count());
    max_wait_time.store(
        std::chrono::microseconds(static_cast<Int64>(std::min(wait_time, max_representable))),
        std::memory_order_relaxed);
}


void MemoryTracker::resetCounters()
{
    amount.store(0, std::memory_order_relaxed);
    memory_credits_held_amount.store(0, std::memory_order_relaxed);
    memory_credits_pending.store(0, std::memory_order_relaxed);
    peak.store(0, std::memory_order_relaxed);
    soft_limit.store(0, std::memory_order_relaxed);
    hard_limit.store(0, std::memory_order_relaxed);
    profiler_limit.store(0, std::memory_order_relaxed);
}


void MemoryTracker::reset()
{
    auto metric_loaded = metric.load(std::memory_order_relaxed);
    if (metric_loaded != CurrentMetrics::end())
        CurrentMetrics::sub(metric_loaded, amount.load(std::memory_order_relaxed));

    resetCounters();
}


void MemoryTracker::updateRSS(Int64 rss_)
{
    total_memory_tracker.rss.store(rss_, std::memory_order_relaxed);
}

void MemoryTracker::updateAllocated(Int64 allocated_, bool log_change)
{
    Int64 new_amount = allocated_;
    if (log_change)
        LOG_INFO(
            getLogger("MemoryTracker"),
            "Correcting the value of global memory tracker from {} to {}",
            ReadableSize(total_memory_tracker.amount.load(std::memory_order_relaxed)),
            ReadableSize(allocated_));

    /// Everything allocated and freed since the last tick went into `amount` and not into the
    /// corrected value we replace it with, so carry that net change over to the plain counter.
    auto current_amount = total_memory_tracker.amount.exchange(new_amount, std::memory_order_relaxed);
    total_memory_tracker.uncorrected_amount += (current_amount - total_memory_tracker.last_corrected_amount);
    total_memory_tracker.last_corrected_amount = new_amount;
    CurrentMetrics::set(CurrentMetrics::MemoryTrackingUncorrected, total_memory_tracker.uncorrected_amount);

    auto metric_loaded = total_memory_tracker.metric.load(std::memory_order_relaxed);
    if (metric_loaded != CurrentMetrics::end())
        CurrentMetrics::set(metric_loaded, new_amount);

    bool log_memory_usage = true;
    total_memory_tracker.updatePeak(new_amount, log_memory_usage);
}

void MemoryTracker::updateUncorrected()
{
    /// Nothing replaced `amount` since the last tick, so the net change of the plain counter is
    /// the net change of `amount` itself.
    auto current_amount = total_memory_tracker.amount.load(std::memory_order_relaxed);
    total_memory_tracker.uncorrected_amount += (current_amount - total_memory_tracker.last_corrected_amount);
    total_memory_tracker.last_corrected_amount = current_amount;
    CurrentMetrics::set(CurrentMetrics::MemoryTrackingUncorrected, total_memory_tracker.uncorrected_amount);
}

void MemoryTracker::setSoftLimit(Int64 value)
{
    soft_limit.store(value, std::memory_order_relaxed);
}


void MemoryTracker::setHardLimit(Int64 value)
{
    hard_limit.store(value, std::memory_order_relaxed);
}


void MemoryTracker::setOrRaiseHardLimit(Int64 value)
{
    /// This is just atomic set to maximum.
    Int64 old_value = hard_limit.load(std::memory_order_relaxed);
    while ((value == 0 || old_value < value) && !hard_limit.compare_exchange_weak(old_value, value))
        ;
}


void MemoryTracker::setOrRaiseProfilerLimit(Int64 value)
{
    Int64 old_value = profiler_limit.load(std::memory_order_relaxed);
    while ((value == 0 || old_value < value) && !profiler_limit.compare_exchange_weak(old_value, value))
        ;
}

bool MemoryTracker::isSizeOkForSampling(UInt64 size) const
{
    /// We can avoid comparison min_allocation_size_bytes with zero, because we cannot have 0 bytes allocation/deallocation
    const auto max_size = max_allocation_size_bytes.load(std::memory_order_relaxed);
    const auto min_size = min_allocation_size_bytes.load(std::memory_order_relaxed);
    return ((max_size == 0 || size <= max_size) && size >= min_size);
}

void MemoryTracker::setParent(MemoryTracker * elem)
{
    /// Untracked memory shouldn't be accounted to a query or a user if it was allocated before the thread was attached
    /// to a query thread group or a user group, because this memory will be (🤞) freed outside of these scopes.
    if (level == VariableContext::Thread && DB::current_thread)
        DB::current_thread->flushUntrackedMemory();

    /// Attach before publishing, so the new parent counts this child before any of its bytes arrive.
    if (elem && level == VariableContext::Process)
        elem->attachChild();
    auto * old_parent = parent.exchange(elem, std::memory_order_acq_rel);
    if (old_parent && level == VariableContext::Process)
        old_parent->detachChild();

#ifdef DEBUG_OR_SANITIZER_BUILD
    bool found_total_memory_tracker = false;
    const auto * next = this;
    do
    {
        if (found_total_memory_tracker)
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Double total in the MemoryTracker chains. It is a bug.");
        if (next == &total_memory_tracker)
            found_total_memory_tracker = true;
    } while ((next = next->parent.load(std::memory_order_acquire)));
    if (!found_total_memory_tracker)
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Cannot found total MemoryTracker. Bug in nesting.");
#endif
}

bool canEnqueueBackgroundTask()
{
    auto limit = background_memory_tracker.getSoftLimit();
    auto amount = background_memory_tracker.get();
    return limit == 0 || amount < limit;
}
