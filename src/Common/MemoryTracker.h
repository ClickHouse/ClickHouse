#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <type_traits>
#include <base/types.h>
#include <Common/AllocationTrace.h>
#include <Common/CacheLine.h>
#include <Common/CurrentMetrics.h>
#include <Common/VariableContext.h>

/// Disabled on macOS: the malloc-zone hook observes system-library allocations (e.g. dyld mallocs
/// on a thread's first `absl::Mutex` lock) that can occur inside deny scopes and cannot be prevented.
#if !defined(NDEBUG) && !defined(OS_DARWIN)
#define MEMORY_TRACKER_DEBUG_CHECKS
#endif

/// DENY_ALLOCATIONS_IN_SCOPE macro makes MemoryTracker throw LOGICAL_ERROR on any allocation attempt
/// until the end of the scope. It's useful to ensure that no allocations happen in signal handlers and
/// outside of try/catch block of thread functions. ALLOW_ALLOCATIONS_IN_SCOPE cancels effect of
/// DENY_ALLOCATIONS_IN_SCOPE in the inner scope. In Release builds these macros do nothing.
#ifdef MEMORY_TRACKER_DEBUG_CHECKS
#include <base/scope_guard.h>
#include <Common/FiberLocal.h>
extern constinit FiberLocal<bool, FiberLocalSlot::MEMORY_TRACKER_ALWAYS_THROW_ON_ALLOCATION> memory_tracker_always_throw_logical_error_on_allocation;

/// NOLINTNEXTLINE
#define ALLOCATIONS_IN_SCOPE_IMPL_CONCAT(n, val) \
        bool _allocations_flag_prev_val##n = memory_tracker_always_throw_logical_error_on_allocation; \
        memory_tracker_always_throw_logical_error_on_allocation = val; \
        SCOPE_EXIT({ memory_tracker_always_throw_logical_error_on_allocation = _allocations_flag_prev_val##n; })

/// NOLINTNEXTLINE
#define ALLOCATIONS_IN_SCOPE_IMPL(n, val) ALLOCATIONS_IN_SCOPE_IMPL_CONCAT(n, val)

/// NOLINTNEXTLINE
#define DENY_ALLOCATIONS_IN_SCOPE ALLOCATIONS_IN_SCOPE_IMPL(__LINE__, true)

/// NOLINTNEXTLINE
#define ALLOW_ALLOCATIONS_IN_SCOPE ALLOCATIONS_IN_SCOPE_IMPL(__LINE__, false)
#else
#define DENY_ALLOCATIONS_IN_SCOPE static_assert(true)
#define ALLOW_ALLOCATIONS_IN_SCOPE static_assert(true)
#endif

struct OvercommitRatio;
struct OvercommitTracker;

namespace DB
{
    class PageCache;
}

namespace ProfileEvents
{
    class Counters;
}

/** Tracks memory consumption.
  * It throws an exception if amount of consumed memory become greater than certain limit.
  * The same memory tracker could be simultaneously used in different threads.
  *
  * @see LockMemoryExceptionInThread
  * @see MemoryTrackerBlockerInThread
  * @see MemoryTrackerUntrackedAllocationsBlockerInThread
  */
class MemoryTracker
{
public:
    /// Where the `MemoryCredits` of a tracker are published, see `setMemoryCreditsCounters`.
    enum class MemoryCreditsPublishing : uint8_t
    {
        /// To the counters of the owner and, through their parents, to the enclosing query, its user and the server.
        EnclosingCounters,
        /// To the counters of the owner alone and to the server-wide counters: the memory is not charged to the query
        /// and the user that the counters are nested in.
        OwnAndServerCounters,
        /// To the counters of the owner alone. Used for a nested Process tracker whose memory is also charged to the
        /// enclosing Process tracker, which integrates it for the enclosing query, its user and the server: the nested
        /// tracker integrates it as well, only so that the owner (a flush of asynchronous inserts run by another query)
        /// reports the memory it held to the user that it runs for.
        OwnCountersOnly,
    };

private:
    /// Group fields by access pattern onto separate cache lines to avoid false sharing.
    /// Anonymous nested structs are a GNU/Clang extension; suppress the pedantic warning.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wgnu-anonymous-struct"
#pragma clang diagnostic ignored "-Wnested-anon-types"

    /// Hot: every field touched on the alloc/free path. Packed into a single cache line
    /// (24B writes + 40B reads = 64B exactly) so each allocation needs at most one line
    /// in flight. The line bounces among writer cores either way; co-locating the
    /// read-mostly limits/parent/metric here means writers get them for free with the
    /// same fetch. The only cost is reader-only cores re-fetching when allocator writes
    /// invalidate, but allocations dominate over pure reads in practice.
    struct
    {
        /// Hot writes: updated on every alloc/free flush.
        alignas(DB::CH_CACHE_LINE_SIZE) std::atomic<Int64> amount {0};
        std::atomic<Int64> peak {0};
        std::atomic<Int64> rss {0};

        /// Hot reads: checked on every alloc but written only at construction or via
        /// rare configuration changes.
        std::atomic<Int64> soft_limit {0};
        std::atomic<Int64> hard_limit {0};
        std::atomic<Int64> profiler_limit {0};

        /// Singly-linked list. All information will be passed to subsequent memory trackers also (it allows to implement trackers hierarchy).
        /// In terms of tree nodes it is the list of parents. Lifetime of these trackers should "include" lifetime of current tracker.
        /// Requires acquire-release:
        /// 1. Thread A constructs MemoryTracker object and attaches MemoryTracker pointer
        ///    (e.g. ProcessList::insert where the user's MemoryTracker is constructed right before calling setParent).
        /// 2. Thread B traverses the chain and dereferences each pointer (e.g. another thread in thread group).
        /// 3. If Thread B sees a pointer, it should be guaranteed to see the object's memory without data races.
        ///    Hence, we need the Thread A's pointer store to synchronize-with the Thread B's pointer load.
        std::atomic<MemoryTracker *> parent {};

        /// You could specify custom metric to track memory usage.
        std::atomic<CurrentMetrics::Metric> metric = CurrentMetrics::end();
    };

    /// Cold: rarely-touched configuration, sampling, and log-only fields.
    struct
    {
        /// This description will be used as prefix into log messages (if isn't nullptr).
        /// Only read on logging paths, not per allocation.
        alignas(DB::CH_CACHE_LINE_SIZE) std::atomic<const char *> description_ptr = nullptr;

        std::atomic<Int64> profiler_step = 0;

        /// To test exception safety of calling code, memory tracker throws an exception on each memory allocation with specified probability.
        std::atomic<double> fault_probability = 0;

        /// To randomly sample allocations and deallocations in trace_log.
        std::atomic<double> sample_probability = -1;

        /// Randomly sample allocations only larger or equal to this size
        std::atomic<UInt64> min_allocation_size_bytes = 0;

        /// Randomly sample allocations only smaller or equal to this size
        std::atomic<UInt64> max_allocation_size_bytes = 0;

        UInt64 jemalloc_flush_profile_interval_bytes = 0;
        bool jemalloc_flush_profile_on_memory_exceeded = false;
        UInt64 jemalloc_flush_profile_on_memory_exceeded_interval_s = 0;

        std::atomic<std::chrono::microseconds> max_wait_time;

        std::atomic<OvercommitTracker *> overcommit_tracker = nullptr;

        std::atomic<DB::PageCache *> page_cache = nullptr;

        /// The sizes of the allocations over the hard limit that are being refused: they are in `amount` until they are
        /// reverted, so the peak of an allocation that exceeded the limit without a check does not count them.
        std::atomic<Int64> refusing_amount = 0;

        bool log_peak_memory_usage_in_destructor = true;
    };
#pragma clang diagnostic pop

    bool updatePeak(Int64 will_be, bool log_memory_usage) noexcept;
    void logMemoryUsage(Int64 current) const;
    enum class LocalUsageDecrement : uint8_t
    {
        /// Memory is freed by the thread that is attached to this tracker (or to one of its descendants).
        Free,
        /// Undoing the increment made by `allocImpl` for an allocation that has failed (memory limit, fault injection,
        /// overcommit, or a parent tracker throwing): those bytes were never obtained, so they must not be counted as held
        /// in `MemoryCredits`.
        RollbackOfFailedAllocation,
        /// Bytes moved off this tracker without a free (drift settlement, `reparent`, `handOverToServer`). This may run on a
        /// thread that belongs to another query, so `MemoryCredits` are not charged through `CurrentThread`.
        Adjustment,
    };

    Int64 decrementLocalUsage(Int64 size, LocalUsageDecrement kind) noexcept;

    /// Whether this tracker accumulates `MemoryCredits`: only the outermost Process-level tracker of a query or
    /// merge does (see `takeMemoryCreditsDelta`), and a nested one set up with `MemoryCreditsPublishing::OwnCountersOnly`.
    bool tracksMemoryCredits() const;
    void commitAllocation(Int64 size, Int64 will_be, bool memory_limit_exceeded_ignored, bool enforce_memory_limit) noexcept;
    void traceLargeAllocation(Int64 size) noexcept;

    /// Compute and return the `MemoryCredits` increment (byte-seconds) for the interval that just
    /// elapsed, advancing the last-update timestamp. `current_amount` is the amount held during that interval.
    /// Returns 0 when nothing should be charged (not the outermost Process tracker, first update, or no memory
    /// held). This does the accounting only; the caller decides which profile counters to charge.
    UInt64 takeMemoryCreditsDelta(Int64 current_amount);

    /// Accumulate the `MemoryCredits` profile event on allocation/free into the counters of the owner of this tracker
    /// (see `setMemoryCreditsCounters`), so Thread / nested Process scopes do not receive the query-scoped value.
    /// `current_amount` is the amount that was held during the interval that just elapsed.
    void updateMemoryCredits(Int64 current_amount);

    /// Add `delta` byte-seconds to the counters of the owner of this tracker. Returns false if there are none.
    bool publishMemoryCredits(UInt64 delta, bool trace);

    /// Keep `MemoryCredits` computed on a thread that may not belong to this tracker until the next update or flush.
    void addPendingMemoryCredits(UInt64 delta);
    /// Return `delta` plus the `MemoryCredits` kept by `addPendingMemoryCredits`, which are taken.
    UInt64 takePendingMemoryCredits(UInt64 delta);

    void setOrRaiseProfilerLimit(Int64 value);

    bool isSizeOkForSampling(UInt64 size) const;

    /// Takes `size` off this tracker alone (saturating at zero, negative gives back), as `free` does before
    /// moving on to the parent. Returns what was actually removed. The total does not change.
    Int64 adjustLocally(Int64 size, LocalUsageDecrement kind = LocalUsageDecrement::Adjustment);

#ifdef DEBUG_OR_SANITIZER_BUILD
    std::atomic_bool drift_expected = false;
    /// A starting point, lowered as flagged sites get fixed.
    static constexpr Int64 drift_warn_threshold = 1024 * 1024;
    /// What a query root freed beyond what it held, which went straight to the server total (see `free`). For example,
    /// thread A of a query allocates a 2 MiB block that stays in its untracked memory, below `max_untracked_memory`, and
    /// thread B frees the block and flushes: the query holds less than 2 MiB, so the rest goes here. When A flushes later,
    /// the query is charged for a block that is already freed, which shows as drift at the end of the query but is not.
    std::atomic<Int64> freed_beyond_held = 0;
#endif

    /// `Process` trackers whose parent is this one; only a `User` tracker counts them.
    std::atomic<Int64> children_count = 0;

    void attachChild();
    /// When the last child goes, nothing should be charged here any more, so whatever is left is settled.
    void detachChild();

    /// Whatever a query still holds when it ends is taken off its user, so the user ends at zero for that query.
    void settleDriftOnQueryEnd();

    /// Helper fields for analyzing the global memory tracker. Both are touched only by the
    /// background memory worker (see `updateAllocated` and `updateUncorrected`), so they need
    /// no synchronization.
    /// The value `amount` would have had with no corrections from a measurement applied:
    /// a plain counter of allocations, as of the last tick of the worker.
    int64_t uncorrected_amount = 0;
    /// The value of `amount` right after the last tick of the worker, either the corrected
    /// value it was set to or the value it had when the tick just took a snapshot of it.
    int64_t last_corrected_amount = 0;

    /// Timestamp (in microseconds) of the previous `MemoryCredits` accumulation, used to measure
    /// the elapsed interval. Atomic because several threads of the same query update it concurrently;
    /// only the outermost Process-level tracker ever touches it, so it is kept out of the hot cache line above.
    std::atomic<UInt64> memory_credits_last_update_us {0};
    /// The amount integrated into `MemoryCredits`: `amount` without the allocations that are in flight. `allocImpl` adds
    /// to `amount` before the limit checks and the parent trackers, which may still reject the allocation (possibly after
    /// waiting in the overcommit tracker), so the bytes are added here only once the allocation has passed all of them.
    /// It is always equal to `amount` minus the in-flight bytes. Maintained only when `tracksMemoryCredits`.
    std::atomic<Int64> memory_credits_held_amount {0};
    /// Sum of the sub-second parts (in byte-microseconds) of the `MemoryCredits` intervals, see `convertMemoryCreditsToByteSeconds`.
    std::atomic<UInt64> memory_credits_remainder {0};
    /// `MemoryCredits` (byte-seconds) of intervals that ended with an adjustment, see `addPendingMemoryCredits`.
    std::atomic<UInt64> memory_credits_pending {0};
    /// Where `MemoryCredits` of this tracker are published, see `setMemoryCreditsCounters`.
    ProfileEvents::Counters * memory_credits_counters = nullptr;
    MemoryCreditsPublishing memory_credits_publishing = MemoryCreditsPublishing::EnclosingCounters;
    /// Set by `stopMemoryCredits`: the owner has finished, nothing more is charged.
    std::atomic<bool> memory_credits_stopped {false};

    /// allocImpl(...) and free(...) should not be used directly
    friend struct CurrentMemoryTracker;
    [[nodiscard]] AllocationTrace allocImpl(Int64 size, bool enforce_memory_limit, MemoryTracker * query_tracker = nullptr, double _sample_probability = -1.0);
    [[nodiscard]] AllocationTrace free(Int64 size, double _sample_probability = -1.0);
public:

    static constexpr auto USAGE_EVENT_NAME = "MemoryTrackerUsage";
    static constexpr auto PEAK_USAGE_EVENT_NAME = "MemoryTrackerPeakUsage";

    explicit MemoryTracker(VariableContext level_ = VariableContext::Thread);
    explicit MemoryTracker(MemoryTracker * parent_, VariableContext level_ = VariableContext::Thread);
    MemoryTracker(MemoryTracker * parent_, VariableContext level_, bool log_peak_memory_usage_in_destructor_);

    ~MemoryTracker();

    VariableContext level;

    void adjustWithUntrackedMemory(Int64 untracked_memory);

    Int64 get() const
    {
        return amount.load(std::memory_order_relaxed);
    }

    Int64 getRSS() const
    {
        return rss.load(std::memory_order_relaxed);
    }

    /// Marks memory the query deliberately leaves to something that outlives it (e.g. an in-memory table), so
    /// that `unexpectedDrift` does not report it. Marks every task tracker up the chain.
    void setDriftExpected()
    {
#ifdef DEBUG_OR_SANITIZER_BUILD
        for (auto * tracker = this; tracker; tracker = tracker->parent.load(std::memory_order_relaxed))
        {
            if (tracker->level == VariableContext::Process)
                tracker->drift_expected.store(true, std::memory_order_relaxed);
        }
#endif
    }

    /// Debug builds only: what a query's tracker still holds (or is over-credited by) when that is large and
    /// not marked expected, else 0. Points at the query that allocated something outliving it.
    Int64 unexpectedDrift() const;

    /// `size` bytes charged to this tracker now belong to the server, which goes on holding them (e.g. an
    /// entry of a cache): take them off this tracker and its parents up to the global one, which keeps them.
    /// Each takes at most what its child gave up, so a tracker that holds less does not go below zero.
    /// The release has to be server-owned as well, under `MemoryTrackerBlockerInThread`.
    void handOverToServer(Int64 size);

    /// Moves this tracker under `new_parent` together with what it holds: the bytes leave the old ancestors that
    /// are not ancestors of `new_parent` and are charged to the new ones, whose hard limits are checked first.
    void reparent(MemoryTracker * new_parent);

    Int64 getPeak() const
    {
        return peak.load(std::memory_order_relaxed);
    }

    /// Set the profile counters that receive the `MemoryCredits` of this tracker: the counters of the thread group that
    /// owns it, so that the integral of the memory is always reported by the owner of the memory, whichever thread
    /// allocates or frees it and whatever the counters of that thread are attached to. Both must have the same
    /// lifetime (they are members of the same `ThreadGroup`). It must be called before the tracker is used.
    ///
    /// The counters and the memory trackers of nested thread groups do not always form the same hierarchy: the group
    /// of a dictionary load (`ThreadGroup::createWithoutQueryMemoryTracker`) and the group of a merge run by `OPTIMIZE`
    /// keep their counters under the counters of the query, while their memory is not charged to the query and its
    /// user. Such a group uses `MemoryCreditsPublishing::OwnAndServerCounters`: the value is added to `counters` alone and
    /// to the server-wide counters, so the query and the user do not receive byte-seconds of memory that their memory
    /// trackers do not account. The opposite case, the flush of asynchronous inserts run by `SYSTEM FLUSH ASYNC INSERT QUEUE`,
    /// uses `MemoryCreditsPublishing::OwnCountersOnly` (see there).
    void setMemoryCreditsCounters(ProfileEvents::Counters * counters, MemoryCreditsPublishing publishing = MemoryCreditsPublishing::EnclosingCounters)
    {
        memory_credits_counters = counters;
        memory_credits_publishing = publishing;
    }

    /// Stop accumulating `MemoryCredits`: the owner has finished (the query has left the process list after its final
    /// snapshot), so a later flush (e.g. by a concurrent scan of `system.user_processes` that still holds the thread
    /// group) or the frees of the teardown must not charge the residual balance any more.
    void stopMemoryCredits() { memory_credits_stopped.store(true, std::memory_order_relaxed); }

    /// Charge the final interval of the `MemoryCredits` integral (the time memory was held between the last
    /// allocation/free and now) into the counters of the owner of this tracker (see `setMemoryCreditsCounters`).
    /// Meant to be called on the outermost Process tracker of a query or merge right before its thread group's
    /// counters are snapshotted, so the event reflects the whole execution instead of stopping at the last
    /// allocation/free. A no-op on other trackers.
    void flushMemoryCredits();

    /// Convert an interval of `bytes` held for `microseconds` into the `MemoryCredits` increment in byte-seconds without
    /// overflowing, carrying the sub-second part across calls in `remainder` (which must start at zero).
    static UInt64 convertMemoryCreditsToByteSeconds(UInt64 bytes, UInt64 microseconds, std::atomic<UInt64> & remainder);

    /// Advance `last_update_us` to `now_us` if it is newer and return the elapsed interval in microseconds. Returns 0 when
    /// there is nothing to charge: on the first update (which only seeds the timestamp), or when another thread has
    /// already advanced the timestamp to `now_us` or past it (the timestamp never moves backward, so a caller that read
    /// the clock and was descheduled before the update cannot make an interval be charged twice).
    static UInt64 advanceMemoryCreditsTimestamp(std::atomic<UInt64> & last_update_us, UInt64 now_us);

    /// The amount integrated into `MemoryCredits`: `amount` without the allocations still in flight, which may fail.
    Int64 getMemoryCreditsHeldAmount() const { return memory_credits_held_amount.load(std::memory_order_relaxed); }

    void setSoftLimit(Int64 value);
    void setHardLimit(Int64 value);

    Int64 getHardLimit() const
    {
        return hard_limit.load(std::memory_order_relaxed);
    }
    Int64 getSoftLimit() const
    {
        return soft_limit.load(std::memory_order_relaxed);
    }

    /// `amount / hard_limit` for this tracker, or 0 without a hard limit. Lock-free.
    double getPressure() const
    {
        const Int64 limit = hard_limit.load(std::memory_order_relaxed);
        if (limit <= 0)
            return 0.0;
        const Int64 used = amount.load(std::memory_order_relaxed);
        return used <= 0 ? 0.0 : static_cast<double>(used) / static_cast<double>(limit);
    }

    /** Set limit if it was not set.
      * Otherwise, set limit to new value, if new value is greater than previous limit.
      */
    void setOrRaiseHardLimit(Int64 value);

    void setFaultProbability(double value)
    {
        /// Cap to 0.5 to avoid infinite loops where every allocation fails
        /// and operations that retry on memory errors can never make progress.
        fault_probability.store(std::min(value, 0.5), std::memory_order_relaxed);
    }

    void injectFault() const;

    void setSampleProbability(double value) { sample_probability.store(value, std::memory_order_relaxed); }

    struct SampleConfig
    {
        double probability = 0;
        UInt64 min_allocation_size = 0;
        UInt64 max_allocation_size = 0;
    };

    /// Resolve sample config by traversing the parent chain.
    /// `sample_probability == -1` means "inherit from parent"; any non-negative value (including 0)
    /// is an explicit override that stops the walk. Callers are expected to push the query-level
    /// value only when the user actually changed it from the default, so that the default path
    /// leaves the group tracker at -1 and falls through to `total_memory_tracker_sample_probability`.
    SampleConfig getResolvedSampleConfig() const
    {
        const auto probability = sample_probability.load(std::memory_order_relaxed);
        if (probability >= 0)
            return {
                probability,
                min_allocation_size_bytes.load(std::memory_order_relaxed),
                max_allocation_size_bytes.load(std::memory_order_relaxed)};
        if (auto * loaded_next = parent.load(std::memory_order_acquire))
            return loaded_next->getResolvedSampleConfig();
        return {};
    }

    void setSampleMinAllocationSize(UInt64 value) { min_allocation_size_bytes.store(value, std::memory_order_relaxed); }

    void setJemallocFlushProfileInterval(UInt64 interval)
    {
        jemalloc_flush_profile_interval_bytes = interval;
    }

    void setJemallocFlushProfileOnMemoryExceeded(bool flush)
    {
        jemalloc_flush_profile_on_memory_exceeded = flush;
    }

    void setJemallocFlushProfileOnMemoryExceededSeconds(UInt64 interval_s)
    {
        jemalloc_flush_profile_on_memory_exceeded_interval_s = interval_s;
    }

    void setSampleMaxAllocationSize(UInt64 value) { max_allocation_size_bytes.store(value, std::memory_order_relaxed); }

    void setProfilerStep(Int64 value)
    {
        profiler_step.store(value, std::memory_order_relaxed);
        setOrRaiseProfilerLimit(value);
    }

    /// next should be changed only once: from nullptr to some value.
    /// NOTE: It is not true in MergeListElement
    void setParent(MemoryTracker * elem);

    MemoryTracker * getParent()
    {
        return parent.load(std::memory_order_acquire);
    }

    /// The memory consumption could be shown in realtime via CurrentMetrics counter
    void setMetric(CurrentMetrics::Metric metric_)
    {
        metric.store(metric_, std::memory_order_relaxed);
    }

    CurrentMetrics::Metric getMetric()
    {
        return metric.load(std::memory_order_relaxed);
    }

    void setDescription(const char * description)
    {
        description_ptr.store(description, std::memory_order_relaxed);
    }

    const char * getDescription() const
    {
        return description_ptr.load(std::memory_order_relaxed);
    }

    OvercommitRatio getOvercommitRatio();
    OvercommitRatio getOvercommitRatio(Int64 limit);

    std::chrono::microseconds getOvercommitWaitingTime()
    {
        return max_wait_time.load(std::memory_order_relaxed);
    }

    void setOvercommitWaitingTime(UInt64 wait_time);

    void setOvercommitTracker(OvercommitTracker * tracker) noexcept
    {
        overcommit_tracker.store(tracker, std::memory_order_relaxed);
    }

    void resetOvercommitTracker() noexcept
    {
        overcommit_tracker.store(nullptr, std::memory_order_relaxed);
    }

    void setPageCache(DB::PageCache * cache) noexcept
    {
        page_cache.store(cache);
    }

    void resetPageCache() noexcept
    {
        page_cache.store(nullptr);
    }

    DB::PageCache * getPageCache() const noexcept
    {
        return page_cache.load(std::memory_order_relaxed);
    }

    /// Reset the accumulated data
    void resetCounters();

    /// Reset the accumulated data.
    void reset();

    /// Not below what is currently held, which belongs to whoever is still charged here.
    void resetPeak()
    {
        peak.store(std::max<Int64>(amount.load(std::memory_order_relaxed), 0), std::memory_order_relaxed);
    }

    /// update values based on external information (e.g. jemalloc's stat)
    static void updateRSS(Int64 rss_);
    static void updateAllocated(Int64 allocated_, bool log_change);
    /// Refresh `MemoryTrackingUncorrected` from the current value of the global tracker without
    /// correcting it. The background memory worker calls this on the ticks that do not call
    /// `updateAllocated`, so the metric is a snapshot of the plain counter that is at most one
    /// tick old no matter whether the correction is enabled.
    static void updateUncorrected();

    /// Report a stack trace for any single charge of at least `value` bytes to the global tracker.
    /// A charge is one tracker call and may batch a thread's deferred allocations, so it is not
    /// necessarily one allocation. 0 disables; coerced to 0 when no TraceCollector is running.
    static void setMinAllocationSizeToLogStackTrace(UInt64 value);
    static UInt64 getMinAllocationSizeToLogStackTrace();

    /// Resets the budget for the traces above. Called once per TraceCollector, see its constructor.
    static void resetLargeAllocationTraceBudget();

    /// Prints info about peak memory consumption into log.
    void logPeakMemoryUsage();
};
static_assert(std::alignment_of_v<MemoryTracker> == DB::CH_CACHE_LINE_SIZE);

extern MemoryTracker total_memory_tracker;
extern MemoryTracker background_memory_tracker;
bool isTotalMemoryTrackerInitialized();

bool canEnqueueBackgroundTask();
