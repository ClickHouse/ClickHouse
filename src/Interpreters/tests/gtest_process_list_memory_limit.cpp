#include <gtest/gtest.h>

#include <Core/Field.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/QueryScope.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadStatus.h>
#include <Common/scope_guard_safe.h>
#include <Common/tests/gtest_global_context.h>

#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{

ProcessList::EntryPtr insertQuery(ProcessList & process_list, ContextMutablePtr context)
{
    return process_list.insert("SELECT 1", 0, /*ast=*/nullptr, context, clock_gettime_ns(), /*is_internal=*/false);
}

}

/// Under a memory limit, `insert` either fails with `MEMORY_LIMIT_EXCEEDED` before registering the query or registers it completely.
TEST(ProcessList, InsertDoesNotAbortOnMemoryLimit)
{
    MainThreadStatus::getInstance();

    auto context = Context::createCopy(getContext().context);
    context->getClientInfo().is_from_introspection_port = true;
    context->setSetting("max_execution_time", Field(UInt64(3600)));
    auto query_scope = QueryScope::create(context);
    auto & process_list = context->getProcessList();
    const size_t baseline = process_list.size();

    auto & thread_tracker = CurrentThread::get().memory_tracker;
    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_hard_limit = thread_tracker.getHardLimit();
    const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
    SCOPE_EXIT_SAFE({
        thread_tracker.setHardLimit(saved_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    });

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();

    context->setCurrentQueryId("");
    thread_tracker.resetCounters();
    auto entry = insertQuery(process_list, context);
    const Int64 peak = thread_tracker.getPeak();
    thread_tracker.setHardLimit(saved_hard_limit);
    entry.reset();
    EXPECT_EQ(process_list.size(), baseline);

    size_t threw = 0;
    size_t over_limit_successes = 0;
    for (Int64 limit = 1; limit <= peak + 64; limit += 8)
    {
        context->setCurrentQueryId("");
        thread_tracker.resetCounters();
        thread_tracker.setHardLimit(limit);
        int code = 0;
        try
        {
            entry = insertQuery(process_list, context);
        }
        catch (const Exception & e)
        {
            code = e.code();
        }

        bool probed = false;
        int enforced_code = 0;
        if (code == 0 && thread_tracker.get() > limit)
        {
            probed = true;
            try
            {
                CurrentMemoryTracker::check();
            }
            catch (const Exception & e)
            {
                enforced_code = e.code();
            }
        }
        thread_tracker.setHardLimit(saved_hard_limit);
        entry.reset();

        if (code)
        {
            EXPECT_EQ(code, ErrorCodes::MEMORY_LIMIT_EXCEEDED) << limit;
            ++threw;
        }
        if (probed)
        {
            EXPECT_EQ(enforced_code, ErrorCodes::MEMORY_LIMIT_EXCEEDED) << limit;
            ++over_limit_successes;
        }
        EXPECT_EQ(process_list.size(), baseline) << limit;
    }
    EXPECT_GT(threw, 0u);
    EXPECT_GT(over_limit_successes, 0u);
}

/// Destroying an entry while the thread is over its memory limit removes the query without throwing.
TEST(ProcessList, EntryDestructorDoesNotThrowOnMemoryLimit)
{
    MainThreadStatus::getInstance();

    auto context = Context::createCopy(getContext().context);
    context->getClientInfo().is_from_introspection_port = true;
    context->setSetting("max_execution_time", Field(UInt64(3600)));
    auto query_scope = QueryScope::create(context);
    auto & process_list = context->getProcessList();
    const size_t baseline = process_list.size();

    auto & thread_tracker = CurrentThread::get().memory_tracker;
    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_hard_limit = thread_tracker.getHardLimit();
    const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();
    SCOPE_EXIT_SAFE({
        thread_tracker.setHardLimit(saved_hard_limit);
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    });

    CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
    CurrentThread::get().untracked_memory_limit = 0;
    CurrentThread::flushUntrackedMemory();

    context->setCurrentQueryId("");
    auto entry = insertQuery(process_list, context);

    thread_tracker.resetCounters();
    std::vector<char> ballast(4096);
    [[maybe_unused]] char * volatile ballast_data = ballast.data(); /// Keeps the allocation from being elided.
    thread_tracker.setHardLimit(1);
    const Int64 armed_amount = thread_tracker.get();

    entry.reset();

    thread_tracker.setHardLimit(saved_hard_limit);
    std::vector<char>().swap(ballast);
    EXPECT_GT(armed_amount, 1);
    EXPECT_EQ(process_list.size(), baseline);
}
