#include <gtest/gtest.h>

#include "config.h"

#if USE_JEMALLOC || defined(OS_LINUX)

#include <chrono>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#include <fmt/format.h>

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/Jemalloc.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryWorker.h>
#include <Common/ProfileEvents.h>
#include <Common/SharedMemoryRegion.h>
#include <Common/ThreadStatus.h>
#include <base/getMemoryAmount.h>
#include <base/getPageSize.h>
#include <base/scope_guard.h>

#if USE_JEMALLOC

namespace
{

constexpr Int64 MEBIBYTE = 1024 * 1024;

struct JemallocStats
{
    Int64 allocated;
    Int64 resident;
};

JemallocStats readJemallocStats()
{
    DB::Jemalloc::MibCache<uint64_t> epoch_mib{"epoch"};
    DB::Jemalloc::MibCache<size_t> allocated_mib{"stats.allocated"};
    DB::Jemalloc::MibCache<size_t> resident_mib{"stats.resident"};
    epoch_mib.setValue(0);
    return {static_cast<Int64>(allocated_mib.getValue()), static_cast<Int64>(resident_mib.getValue())};
}

/// Adjusts only `total_memory_tracker`. On the gtest main thread `CurrentMemoryTracker` would also charge the
/// thread's own tracker, which nothing corrects afterwards, so its skew would leak into later tests in the binary.
/// A thread without `ThreadStatus` accounts to the global tracker directly. The adjustment is only test bookkeeping,
/// not a real allocation, so it must not throw `MEMORY_LIMIT_EXCEEDED` on a limit left by an earlier test.
void adjustTotalMemoryTrackerOnly(Int64 delta)
{
    std::thread([delta]
    {
        if (delta >= 0)
            std::ignore = CurrentMemoryTracker::allocNoThrow(delta);
        else
            std::ignore = CurrentMemoryTracker::free(-delta);
    }).join();
}

/// Keeps freed pages dirty (resident) for the whole test: jemalloc's background threads purge them gradually
/// over `dirty_decay_ms` (5 s by default), which is enough to erode the resident-vs-allocated gap the test relies
/// on within its runtime on a busy machine. Set per arena, like `MemoryWorker::setDirtyDecayForAllArenas`:
/// `arenas.dirty_decay_ms` only affects arenas created afterwards.
struct DirtyDecayDisabler
{
    ssize_t previous_decay_ms = DB::Jemalloc::getValue<ssize_t>("arenas.dirty_decay_ms");

    DirtyDecayDisabler()
    {
        setForAllArenas(-1);
    }

    ~DirtyDecayDisabler()
    {
        setForAllArenas(previous_decay_ms);
    }

    /// Best-effort, like `MemoryWorker::setDirtyDecayForAllArenas`: some arenas may be inaccessible, and
    /// `Jemalloc::setValue` ignores the failure for them. If the decay is not disabled for some arena,
    /// the test checks below that the freed pages are still resident fail with a clear message.
    static void setForAllArenas(ssize_t decay_ms)
    {
        unsigned narenas = 0;
        if (!DB::Jemalloc::tryGetValue("arenas.narenas", narenas))
            return;
        for (unsigned i = 0; i < narenas; ++i)
            DB::Jemalloc::setValue<ssize_t>(fmt::format("arena.{}.dirty_decay_ms", i).c_str(), decay_ms);
    }
};

/// Regression test for https://github.com/ClickHouse/ClickHouse/issues/117681.
///
/// When the global memory tracker goes negative (memory allocated before the tracker was initialized
/// is freed later), `MemoryWorker` re-baselines it once. The baseline must be the amount of live
/// allocations, not the resident memory: right after a lot of memory is freed, the resident memory
/// still includes the freed pages until jemalloc purges them, and nothing lowers the tracker afterwards,
/// so a tracker re-baselined to it stays pinned near the previous peak and rejects every allocation.
///
/// The body is shared by two tests, one per memory usage source. With the cgroup-backed source (the default
/// on Linux) the worker never refreshes the jemalloc statistics epoch for its own needs, so the correction
/// has to refresh it itself, otherwise it would read a `stats.allocated` snapshot that predates the frees.
void testNegativeTrackerIsCorrectedToAllocatedNotResident(DB::MemoryWorker::MemoryUsageSource expected_source)
{
    /// `MemoryWorker::start` also starts the dirty pages purging thread, which on hosts with less than 4 GiB
    /// of memory (including a cgroup limit) sets `dirty_decay_ms` to 0 for all arenas, overriding
    /// `DirtyDecayDisabler` and purging the freed pages the test relies on. Skip before allocating anything
    /// or shifting the global tracker, so that the skipped test leaves no state behind.
    const size_t memory_amount = getMemoryAmount();
    if (memory_amount > 0 && memory_amount < (4ul << 30))
        GTEST_SKIP() << "The test needs at least 4 GiB of memory, available: " << memory_amount;

    /// The started worker also publishes the resident memory, which includes the freed pages kept dirty below, via
    /// `MemoryTracker::updateRSS`. Nothing refreshes it after the worker is destroyed (there is no other memory worker
    /// in the gtest binary, and `MemoryTracker::resetCounters` does not reset it), and the RSS takes part in the hard
    /// limit check of `MemoryTracker::allocImpl`, so the stale value would leak into later tests. Declared before the
    /// worker and the allocations, so that it runs after they are destroyed, on every exit path including skips and
    /// failed assertions.
    const Int64 previous_rss = total_memory_tracker.getRSS();
    SCOPE_EXIT({ MemoryTracker::updateRSS(previous_rss); });

    const DirtyDecayDisabler dirty_decay_disabler;

    /// Allocate and free a lot of memory, like a large query does. jemalloc keeps the freed pages
    /// dirty for a while (`dirty_decay_ms`), so the resident memory stays far above the live allocations.
    constexpr size_t chunk_size = MEBIBYTE;
    constexpr size_t chunks = 512;
    Int64 allocated_at_peak = 0;
    {
        std::vector<std::unique_ptr<char[]>> memory;
        memory.reserve(chunks);
        for (size_t i = 0; i < chunks; ++i)
        {
            memory.emplace_back(new char[chunk_size]);
            memset(memory.back().get(), 1, chunk_size);
        }

        /// The last refresh of the jemalloc statistics epoch before the worker runs happens here, while the
        /// memory is still live. The worker must refresh the epoch itself before reading `stats.allocated`,
        /// otherwise it would re-baseline the tracker to this stale peak snapshot.
        allocated_at_peak = readJemallocStats().allocated;
    }
    ASSERT_GT(allocated_at_peak, static_cast<Int64>(chunks * chunk_size));

    /// Keep some memory live, so that a correction far below the live allocations (e.g. to zero) is detectable.
    constexpr size_t live_size = 128 * MEBIBYTE;
    const std::unique_ptr<char[]> live_memory(new char[live_size]);
    memset(live_memory.get(), 1, live_size);

    /// Drive the tracker negative in the same way as late frees of memory it never saw allocated.
    const Int64 negative_shift = std::max<Int64>(total_memory_tracker.get(), 0) + 64 * MEBIBYTE;
    adjustTotalMemoryTrackerOnly(-negative_shift);
    ASSERT_LT(total_memory_tracker.get(), 0);

    DB::MemoryWorkerConfig config;
    config.rss_update_period_ms = 10;
    config.use_cgroup = expected_source == DB::MemoryWorker::MemoryUsageSource::Cgroups;
    {
        DB::MemoryWorker worker(config, nullptr);
        if (worker.getSource() != expected_source)
        {
            /// Undo the shift so that the skipped test leaves the tracker as it found it for the other tests.
            adjustTotalMemoryTrackerOnly(negative_shift);
            GTEST_SKIP() << "The requested memory usage source is not available in this environment";
        }
        worker.start();

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (total_memory_tracker.get() < 0 && std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    const Int64 corrected = total_memory_tracker.get();
    /// Read after the correction: the worker has re-baselined the tracker by now, and the freed pages are still
    /// resident (decay is disabled and the worker does not purge them; `purge_dirty_pages_threshold_ratio` is 0).
    const JemallocStats stats = readJemallocStats();
    const Int64 gap = stats.resident - stats.allocated;
    ASSERT_GT(gap, 256 * MEBIBYTE) << "resident: " << stats.resident << ", allocated: " << stats.allocated;
    ASSERT_GT(allocated_at_peak - stats.allocated, 256 * MEBIBYTE)
        << "allocated at peak: " << allocated_at_peak << ", allocated: " << stats.allocated;

    ASSERT_GE(corrected, 0);
    ASSERT_GT(stats.allocated, static_cast<Int64>(live_size));
    /// Correcting to the resident memory would land at least `gap` above the live allocations, and correcting to
    /// a stale `stats.allocated` snapshot would land at least `allocated_at_peak - stats.allocated` above them.
    EXPECT_LT(corrected, stats.allocated + 64 * MEBIBYTE)
        << "resident: " << stats.resident << ", allocated: " << stats.allocated << ", allocated at peak: " << allocated_at_peak;
    /// And it must not land far below them either, e.g. clamped to zero like in builds without jemalloc.
    EXPECT_GT(corrected, stats.allocated - 64 * MEBIBYTE)
        << "resident: " << stats.resident << ", allocated: " << stats.allocated;
}

}

TEST(MemoryWorker, NegativeTrackerIsCorrectedToAllocatedNotResident)
{
    testNegativeTrackerIsCorrectedToAllocatedNotResident(DB::MemoryWorker::MemoryUsageSource::Jemalloc);
}

/// The shipped configuration: `MemoryWorkerConfig::use_cgroup` defaults to `true`, and on Linux the worker reads
/// the resident memory from the cgroup files. Skipped where no cgroup memory controller is available.
TEST(MemoryWorker, NegativeTrackerIsCorrectedToAllocatedNotResidentWithCgroupSource)
{
    testNegativeTrackerIsCorrectedToAllocatedNotResident(DB::MemoryWorker::MemoryUsageSource::Cgroups);
}

#endif

namespace CurrentMetrics
{
    extern const Metric MemoryTrackingUnmeasured;
}

namespace ProfileEvents
{
    extern const Event MemoryWorkerRun;
}

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{

bool waitForMemoryWorker()
{
    /// The first completed tick could have sampled the metric before it changed.
    const auto target = ProfileEvents::global_counters[ProfileEvents::MemoryWorkerRun] + 2;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (ProfileEvents::global_counters[ProfileEvents::MemoryWorkerRun] < target)
    {
        if (std::chrono::steady_clock::now() >= deadline)
            return false;
        std::this_thread::yield();
    }
    return true;
}

#if USE_JEMALLOC
TEST(MemoryWorker, UnmeasuredMemoryParticipatesInRSSWithoutTrackerCorrection)
{
    /// Other tests may have already initialized `MainThreadStatus` on this thread.
    auto & thread_status = DB::MainThreadStatus::getInstance();
    const auto original_untracked_memory_limit = thread_status.untracked_memory_limit;
    SCOPE_EXIT({ thread_status.untracked_memory_limit = original_untracked_memory_limit; });
    thread_status.untracked_memory_limit = 0;
    DB::CurrentThread::flushUntrackedMemory();

    const Int64 original_amount = total_memory_tracker.get();
    const Int64 original_rss = total_memory_tracker.getRSS();
    const Int64 original_limit = total_memory_tracker.getHardLimit();
    SCOPE_EXIT({
        total_memory_tracker.setHardLimit(original_limit);
        MemoryTracker::updateAllocated(original_amount, false);
        MemoryTracker::updateRSS(original_rss);
    });
    total_memory_tracker.setHardLimit(0);

    DB::MemoryWorkerConfig config;
    config.rss_update_period_ms = 1;
    config.use_cgroup = false;
    config.correct_tracker = false;
    config.rss_speculative_reserve_ratio = 0;
    auto worker = std::make_unique<DB::MemoryWorker>(config, nullptr);
    worker->start();
    ASSERT_TRUE(waitForMemoryWorker());
    const Int64 baseline_rss = total_memory_tracker.getRSS();

    /// Inject the same metric that holds shared-memory charges without allocating
    /// physical pages. Allow for ordinary allocations by the worker and test runner.
    constexpr Int64 charge = 1LL << 30;
    constexpr Int64 tolerance = 64LL << 20;
    CurrentMetrics::Increment unmeasured(CurrentMetrics::MemoryTrackingUnmeasured, charge);
    ASSERT_TRUE(waitForMemoryWorker());
    EXPECT_GE(total_memory_tracker.getRSS(), baseline_rss + charge - tolerance);
    EXPECT_LE(total_memory_tracker.getRSS(), baseline_rss + charge + tolerance);

    unmeasured.changeTo(0);
    ASSERT_TRUE(waitForMemoryWorker());
    EXPECT_GE(total_memory_tracker.getRSS(), baseline_rss - tolerance);
    EXPECT_LE(total_memory_tracker.getRSS(), baseline_rss + tolerance);

    unmeasured.changeTo(charge);
    ASSERT_TRUE(waitForMemoryWorker());
    /// Stop the worker before setting a limit below its published RSS, so incidental
    /// worker allocations cannot participate in the limit check below.
    worker.reset();

    constexpr Int64 allocation = 1LL << 20;
    const Int64 limit = baseline_rss + charge / 2;
    ASSERT_LT(total_memory_tracker.get() + allocation, limit);
    int exception_code = 0;
    bool allocated = false;
    total_memory_tracker.setHardLimit(limit);
    try
    {
        std::ignore = CurrentMemoryTracker::alloc(allocation);
        allocated = true;
    }
    catch (const DB::Exception & exception)
    {
        exception_code = exception.code();
    }
    total_memory_tracker.setHardLimit(0);
    if (allocated)
        std::ignore = CurrentMemoryTracker::free(allocation);
    EXPECT_EQ(exception_code, DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED);
}
#endif

#if defined(OS_LINUX) && !USE_JEMALLOC
/// Fault in the mapping without dirtying sanitizer shadow pages, whose RSS is unrelated to it.
[[clang::disable_sanitizer_instrumentation]]
void touchPages(void * data, size_t size)
{
    auto * pages = static_cast<volatile char *>(data);
    const size_t page_size = getPageSize();
    for (size_t offset = 0; offset < size; offset += page_size)
        pages[offset] = 1;
}

TEST(MemoryWorker, OSSourceCountsMappedRegionsOnce)
{
    /// Other tests may have already initialized `MainThreadStatus` on this thread.
    auto & thread_status = DB::MainThreadStatus::getInstance();
    const auto original_untracked_memory_limit = thread_status.untracked_memory_limit;
    SCOPE_EXIT({ thread_status.untracked_memory_limit = original_untracked_memory_limit; });
    thread_status.untracked_memory_limit = 0;
    DB::CurrentThread::flushUntrackedMemory();

    const Int64 original_amount = total_memory_tracker.get();
    const Int64 original_rss = total_memory_tracker.getRSS();
    const Int64 original_limit = total_memory_tracker.getHardLimit();
    SCOPE_EXIT({
        total_memory_tracker.setHardLimit(original_limit);
        MemoryTracker::updateAllocated(original_amount, false);
        MemoryTracker::updateRSS(original_rss);
    });
    total_memory_tracker.setHardLimit(0);

    constexpr Int64 charge = 128LL << 20;
    constexpr Int64 tolerance = 16LL << 20;
    DB::SharedMemoryRegion region(charge);

    DB::MemoryWorkerConfig config;
    config.rss_update_period_ms = 1;
    config.use_cgroup = false;
    config.correct_tracker = true;
    config.rss_speculative_reserve_ratio = 0;
    auto worker = std::make_unique<DB::MemoryWorker>(config, nullptr);
    ASSERT_EQ(worker->getSource(), DB::MemoryWorker::MemoryUsageSource::OS);
    worker->start();
    ASSERT_TRUE(waitForMemoryWorker());
    const Int64 baseline_rss = total_memory_tracker.getRSS();
    const Int64 baseline_amount = total_memory_tracker.get();

    CurrentMetrics::Increment unmeasured(CurrentMetrics::MemoryTrackingUnmeasured, charge);
    auto check_charge = [&]
    {
        ASSERT_TRUE(waitForMemoryWorker());
        EXPECT_GE(total_memory_tracker.getRSS(), baseline_rss + charge - tolerance);
        EXPECT_LE(total_memory_tracker.getRSS(), baseline_rss + charge + tolerance);
        EXPECT_GE(total_memory_tracker.get(), baseline_amount + charge - tolerance);
        EXPECT_LE(total_memory_tracker.get(), baseline_amount + charge + tolerance);
    };

    /// Committed but untouched pages still need their full charge. Touching the same pages
    /// must not charge them again through process RSS, including tracker correction.
    check_charge();
    touchPages(region.data(), region.size());
    check_charge();

    worker.reset();
    constexpr Int64 allocation = 4096;
    total_memory_tracker.setHardLimit(baseline_rss + charge + tolerance);
    EXPECT_NO_THROW({
        std::ignore = CurrentMemoryTracker::alloc(allocation);
        std::ignore = CurrentMemoryTracker::free(allocation);
    });
    total_memory_tracker.setHardLimit(baseline_rss + charge / 2);
    int exception_code = 0;
    try
    {
        std::ignore = CurrentMemoryTracker::alloc(allocation);
        std::ignore = CurrentMemoryTracker::free(allocation);
    }
    catch (const DB::Exception & exception)
    {
        exception_code = exception.code();
    }
    total_memory_tracker.setHardLimit(0);
    EXPECT_EQ(exception_code, DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED);
}
#endif

}

#endif
