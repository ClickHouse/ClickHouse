#include <algorithm>
#include <limits>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/PageCache.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

static std::optional<UInt64> getMostStrictAvailableMemory(MemoryTracker * memory_tracker, bool exclude_releasable_page_cache = false)
{
    std::optional<UInt64> available;
    for (; memory_tracker; memory_tracker = memory_tracker->getParent())
    {
        if (Int64 tracker_limit = memory_tracker->getHardLimit(); tracker_limit > 0)
        {
            Int64 used = memory_tracker->get();
            if (const auto * page_cache = exclude_releasable_page_cache ? memory_tracker->getPageCache() : nullptr)
                used = std::max<Int64>(used - static_cast<Int64>(page_cache->releasableSizeInBytes()), 0);
            UInt64 tracker_available = static_cast<UInt64>(std::max<Int64>(tracker_limit - used, 0));
            available = available ? std::min(*available, tracker_available) : tracker_available;
        }
    }
    return available;
}

static std::optional<UInt64> getAvailableMemoryForSpilling()
{
    auto * memory_tracker = DB::CurrentThread::getMemoryTracker();
    while (memory_tracker && memory_tracker->level == VariableContext::Thread)
        memory_tracker = memory_tracker->getParent();

    if (!memory_tracker || memory_tracker->level != VariableContext::Process)
        return {};

    return getMostStrictAvailableMemory(memory_tracker, /*exclude_releasable_page_cache=*/ true);
}

size_t getMaxBytesBeforeExternalProcessing(size_t max_bytes, double max_bytes_ratio, std::string_view ratio_setting_name)
{
    std::optional<size_t> threshold;
    if (max_bytes != 0)
        threshold = max_bytes;

    if (max_bytes_ratio != 0.)
    {
        if (max_bytes_ratio < 0 || max_bytes_ratio >= 1.)
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS, "Setting {} should be >= 0 and < 1 ({})", ratio_setting_name, max_bytes_ratio);

        auto available_memory = getAvailableMemoryForSpilling();
        if (available_memory.has_value())
        {
            /// Zero disables spilling, so an enabled ratio must produce at least a one-byte threshold.
            const size_t ratio_in_bytes
                = std::max<size_t>(1, static_cast<size_t>(static_cast<double>(*available_memory) * max_bytes_ratio));
            threshold = threshold ? std::min(*threshold, ratio_in_bytes) : ratio_in_bytes;

            LOG_TRACE(
                getLogger("MemoryTrackerUtils"),
                "Adjusting spill threshold with {} ({}: {}, available memory: {})",
                formatReadableSizeWithBinarySuffix(ratio_in_bytes),
                ratio_setting_name,
                max_bytes_ratio,
                formatReadableSizeWithBinarySuffix(*available_memory));
        }
        else
        {
            LOG_TRACE(getLogger("MemoryTrackerUtils"), "No system memory limits configured. Ignoring {}", ratio_setting_name);
        }
    }

    return threshold.value_or(0);
}

std::optional<UInt64> getCurrentQueryAvailableMemory()
{
    return getMostStrictAvailableMemory(DB::CurrentThread::getMemoryTracker());
}


Int64 getCurrentQueryMemoryUsage()
{
    /// Use query-level memory tracker
    auto * current_memory_tracker = DB::CurrentThread::getMemoryTracker();
    while (current_memory_tracker && current_memory_tracker->level == VariableContext::Thread)
        current_memory_tracker = current_memory_tracker->getParent();

    if (!current_memory_tracker || current_memory_tracker->level != VariableContext::Process)
        return 0;

    return current_memory_tracker->get();
}


void setCurrentQueryMemoryDriftExpected()
{
    if (auto * tracker = DB::CurrentThread::getMemoryTracker())
        tracker->setDriftExpected();
}


void handOverCurrentQueryMemoryToServer(Int64 size)
{
    /// The trackers have to hold what the thread allocated so far before it is taken off them.
    DB::CurrentThread::flushUntrackedMemory();
    if (auto * tracker = DB::CurrentThread::getMemoryTracker())
        tracker->handOverToServer(size);
}


MemoryTracker * getCurrentUserMemoryTracker()
{
    auto * tracker = DB::CurrentThread::getMemoryTracker();
    while (tracker && tracker->level != VariableContext::User)
        tracker = tracker->getParent();
    return tracker;
}


std::unique_ptr<MemoryTracker> tryCreateMemoryTrackerUnderCurrentQuery(VariableContext level)
{
    auto * thread_memory_tracker = DB::CurrentThread::getMemoryTracker();
    if (!thread_memory_tracker || thread_memory_tracker->level != VariableContext::Thread)
        return nullptr;

    auto * query_memory_tracker = thread_memory_tracker->getParent();
    if (!query_memory_tracker || query_memory_tracker->level != VariableContext::Process)
        return nullptr;

    return std::make_unique<MemoryTracker>(query_memory_tracker, level, /*log_peak_memory_usage_in_destructor*/ false);
}


extern MemoryTracker total_memory_tracker;

std::optional<UInt64> getCurrentQueryAvailableMemoryForAllocation()
{
    /// Include this thread's deferred allocations before deciding whether an optional allocation fits.
    DB::CurrentThread::flushUntrackedMemory();

    std::optional<UInt64> available;
    for (auto * tracker = DB::CurrentThread::getMemoryTracker(); tracker; tracker = tracker->getParent())
    {
        const Int64 limit = tracker->getHardLimit();
        if (limit <= 0)
            continue;

        const Int64 used = std::max<Int64>(tracker->get(), 0);
        const UInt64 free = used >= limit ? 0 : static_cast<UInt64>(limit - used);
        available = available ? std::min(*available, free) : free;
    }

    const Int64 server_limit = total_memory_tracker.getHardLimit();
    if (server_limit > 0)
    {
        /// The global tracker rejects allocations when either tracked memory or RSS reaches the limit.
        const Int64 used = std::max({total_memory_tracker.get(), total_memory_tracker.getRSS(), Int64{0}});
        const UInt64 free = used >= server_limit ? 0 : static_cast<UInt64>(server_limit - used);
        available = available ? std::min(*available, free) : free;
    }

    return available;
}

std::optional<Int64> getServerFreeMemory()
{
    Int64 hard_limit = total_memory_tracker.getHardLimit();
    if (hard_limit <= 0)
        return std::nullopt;
    return hard_limit - total_memory_tracker.get();
}

static size_t getMaxThreadsForFreeMemoryImpl(size_t max_threads, UInt64 min_free_per_thread, std::optional<Int64> free_memory)
{
    if (min_free_per_thread == 0 || max_threads <= 1 || !free_memory)
        return max_threads;

    if (*free_memory <= 0)
        return 1;

    auto allowed = static_cast<size_t>(static_cast<UInt64>(*free_memory) / min_free_per_thread);
    if (allowed < 1)
        return 1;
    if (allowed < max_threads)
        return allowed;
    return max_threads;
}

size_t getMaxThreadsForFreeMemory(size_t max_threads, UInt64 min_free_per_thread, std::optional<Int64> free_memory)
{
    size_t effective_threads = getMaxThreadsForFreeMemoryImpl(max_threads, min_free_per_thread, free_memory);
    if (effective_threads != max_threads)
        LOG_DEBUG(getLogger("MemoryTrackerUtils"), "Lower number of threads for query to {} ({} requested)", effective_threads, max_threads);
    return effective_threads;
}
