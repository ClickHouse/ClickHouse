#pragma once

#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <base/types.h>

#include <thread>
#include <utility>

namespace DB::Kafka::Tests
{

/// The peak of the memory that `function` allocates, in bytes.
///
/// For the tests of what a malformed answer of a broker makes the client allocate: such an allocation is
/// released before the exception gets to the test, so only the peak shows it. The function runs in a
/// thread of its own, with a memory tracker of its own, so the rest of the tests does not get into the peak.
template <typename F>
Int64 peakMemoryOf(F && function)
{
    MemoryTracker tracker(&total_memory_tracker, VariableContext::Process, false);
    std::thread([&]
    {
        ThreadStatus thread_status;
        thread_status.memory_tracker.setParent(&tracker);
        /// Every allocation is accounted at once.
        thread_status.untracked_memory_limit = 0;
        std::forward<F>(function)();
    }).join();
    return tracker.getPeak();
}

}
