#pragma once

#include <atomic>

#include <Common/ThreadPool.h>
#include <Common/threadPoolCallbackRunner.h>

namespace DB
{

/// Calls `f(i)` once for every `i` below `items`, on this thread and on up to `jobs - 1` threads of `pool`,
/// each of which takes one item after another. Returns when every call has returned, and rethrows the first
/// exception of a call.
template <typename F>
void forEachOnPool(ThreadPool & pool, size_t items, size_t jobs, const F & f)
{
    std::atomic<size_t> next_item = 0;
    const auto take_items = [&next_item, items, &f]
    {
        for (size_t i = next_item.fetch_add(1, std::memory_order_relaxed); i < items;
             i = next_item.fetch_add(1, std::memory_order_relaxed))
            f(i);
    };

    /// The runner is declared last, so it joins its jobs before anything they use goes.
    ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::AGGREGATOR_POOL);
    for (size_t job = 1; job < jobs; ++job)
        runner.enqueueAndKeepTrack(take_items);
    take_items();

    /// Every item is taken, so the jobs that have not started yet have nothing to do.
    runner.cancelScheduledAndWaitForStartedAndRethrowFirstError();
}

}
