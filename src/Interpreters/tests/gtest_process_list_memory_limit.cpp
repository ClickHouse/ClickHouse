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
#include <Common/tests/gtest_global_context.h>
#include <base/defines.h>

#include <string>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace
{

/// ASan, MSan and TSan replace the tracking `operator new`, so the allocations of `ProcessList` do not reach `MemoryTracker`.
#if defined(ADDRESS_SANITIZER) || defined(MEMORY_SANITIZER) || defined(THREAD_SANITIZER)
constexpr bool sanitizer_operator_new = true;
#else
constexpr bool sanitizer_operator_new = false;
#endif

ProcessList::EntryPtr insertQuery(ProcessList & process_list, ContextMutablePtr context)
{
    return process_list.insert("SELECT 1", 0, /*ast=*/nullptr, context, clock_gettime_ns(), /*is_internal=*/false);
}

/// Checks every allocation of the current thread against its hard limit until destroyed.
struct ThreadMemoryLimitScope
{
    MemoryTracker & tracker = CurrentThread::get().memory_tracker;
    const Int64 saved_untracked_limit = CurrentThread::get().untracked_memory_limit;
    const Int64 saved_hard_limit = tracker.getHardLimit();
    const UInt64 saved_min_alloc_to_throw = CurrentMemoryTracker::getMinAllocationSizeBytesToThrow();

    ThreadMemoryLimitScope()
    {
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(1);
        CurrentThread::get().untracked_memory_limit = 0;
        CurrentThread::flushUntrackedMemory();
    }

    ~ThreadMemoryLimitScope()
    {
        removeLimit();
        CurrentThread::get().untracked_memory_limit = saved_untracked_limit;
        CurrentMemoryTracker::setMinAllocationSizeBytesToThrow(saved_min_alloc_to_throw);
    }

    void removeLimit() { tracker.setHardLimit(saved_hard_limit); }
};

}

/// Under a memory limit, `insert` either fails with `MEMORY_LIMIT_EXCEEDED` before registering the query or registers it completely.
TEST(ProcessList, InsertDoesNotAbortOnMemoryLimit)
{
    if (sanitizer_operator_new)
        GTEST_SKIP() << "Needs the tracking `operator new`, which ASan, MSan and TSan replace";

    MainThreadStatus::getInstance();

    auto context = Context::createCopy(getContext().context);
    context->getClientInfo().is_from_introspection_port = true;
    context->setSetting("max_execution_time", Field(UInt64(3600)));
    auto query_scope = QueryScope::create(context);
    auto & process_list = context->getProcessList();
    const size_t baseline = process_list.size();

    ThreadMemoryLimitScope limit_scope;
    auto & thread_tracker = limit_scope.tracker;

    context->setCurrentQueryId("");
    thread_tracker.resetCounters();
    auto entry = insertQuery(process_list, context);
    const Int64 peak = thread_tracker.getPeak();
    limit_scope.removeLimit();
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
        limit_scope.removeLimit();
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

/// The first query of a user with `max_network_bandwidth_for_user` creates the user's throttler after it is registered:
/// an `insert` that returns has not exceeded the memory limit, and one that throws removes the query.
TEST(ProcessList, InsertChecksMemoryLimitAfterRegistration)
{
    if (sanitizer_operator_new)
        GTEST_SKIP() << "Needs the tracking `operator new`, which ASan, MSan and TSan replace";

    MainThreadStatus::getInstance();

    auto context = Context::createCopy(getContext().context);
    context->getClientInfo().is_from_introspection_port = true;
    context->setSetting("max_execution_time", Field(UInt64(3600)));
    context->setSetting("max_network_bandwidth_for_user", Field(UInt64(1000000)));
    auto query_scope = QueryScope::create(context);
    auto & process_list = context->getProcessList();
    const size_t baseline = process_list.size();

    ThreadMemoryLimitScope limit_scope;
    auto & thread_tracker = limit_scope.tracker;

    /// `ProcessList` never forgets a user, so every run of the test needs new user names.
    static size_t run = 0;
    ++run;
    const std::string user_prefix = "process_list_memory_limit_" + std::to_string(run) + "_";

    context->getClientInfo().current_user = user_prefix + "peak";
    context->setCurrentQueryId("");
    thread_tracker.resetCounters();
    auto entry = insertQuery(process_list, context);
    const Int64 peak = thread_tracker.getPeak();
    ASSERT_TRUE(entry->getQueryStatus()->getUserNetworkThrottler());
    entry.reset();

    size_t threw = 0;
    size_t succeeded = 0;
    for (Int64 limit = 1; limit <= peak + 64; limit += 8)
    {
        /// A new user for every query, so that each one creates a throttler.
        context->getClientInfo().current_user = user_prefix + std::to_string(limit);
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
        const Int64 amount = thread_tracker.get();
        limit_scope.removeLimit();

        if (code)
        {
            EXPECT_EQ(code, ErrorCodes::MEMORY_LIMIT_EXCEEDED) << limit;
            ++threw;
        }
        else
        {
            EXPECT_TRUE(entry->getQueryStatus()->getUserNetworkThrottler()) << limit;
            EXPECT_LE(amount, limit) << limit;
            ++succeeded;
        }
        entry.reset();
        EXPECT_EQ(process_list.size(), baseline) << limit;
    }
    EXPECT_GT(threw, 0u);
    EXPECT_GT(succeeded, 0u);
}

/// Destroying an entry while the thread is over its memory limit removes the query without throwing.
TEST(ProcessList, EntryDestructorDoesNotThrowOnMemoryLimit)
{
    if (sanitizer_operator_new)
        GTEST_SKIP() << "Needs the tracking `operator new`, which ASan, MSan and TSan replace";

    MainThreadStatus::getInstance();

    auto context = Context::createCopy(getContext().context);
    context->getClientInfo().is_from_introspection_port = true;
    context->setSetting("max_execution_time", Field(UInt64(3600)));
    auto query_scope = QueryScope::create(context);
    auto & process_list = context->getProcessList();
    const size_t baseline = process_list.size();

    ThreadMemoryLimitScope limit_scope;
    auto & thread_tracker = limit_scope.tracker;

    context->setCurrentQueryId("");
    auto entry = insertQuery(process_list, context);

    thread_tracker.resetCounters();
    std::vector<char> ballast(4096);
    [[maybe_unused]] char * volatile ballast_data = ballast.data(); /// Keeps the allocation from being elided.
    thread_tracker.setHardLimit(1);
    const Int64 armed_amount = thread_tracker.get();

    entry.reset();

    limit_scope.removeLimit();
    std::vector<char>().swap(ballast);
    EXPECT_GT(armed_amount, 1);
    EXPECT_EQ(process_list.size(), baseline);
}
