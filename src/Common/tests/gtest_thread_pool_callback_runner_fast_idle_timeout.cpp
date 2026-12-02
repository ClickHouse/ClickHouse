#include <gtest/gtest.h>

#if defined(OS_LINUX)

/// glibc defines `sa_handler` (and musl `sigev_notify_thread_id`) as self-referential macros.
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"

#include <cerrno>
#include <chrono>
#include <csignal>
#include <ctime>
#include <future>
#include <system_error>

#include <base/getThreadId.h>
#include <base/scope_guard.h>
#include <Common/CurrentMetrics.h>
#include <Common/ThreadPool.h>
#include <Common/threadPoolCallbackRunner.h>

namespace CurrentMetrics
{
    extern const Metric LocalThread;
    extern const Metric LocalThreadActive;
    extern const Metric LocalThreadScheduled;
}

using namespace DB;

namespace
{

void onTick(int)
{
}

}

/// An idle runner thread must retire after its idle timeout even if it receives signals more often than that
/// (the real-time query profiler with a period below 3 ms); otherwise it keeps its slot in the shared pool.
TEST(ThreadPoolCallbackRunnerFast, IdleThreadRetiresUnderPeriodicSignals)
{
    struct sigaction sa = {};
    sa.sa_handler = onTick;
    sa.sa_flags = SA_RESTART; /// As the query profiler does; it does not restart a timed futex wait.
    struct sigaction old_sa = {};
    ASSERT_EQ(sigaction(SIGALRM, &sa, &old_sa), 0);
    SCOPE_EXIT({ sigaction(SIGALRM, &old_sa, nullptr); });

    std::promise<timer_t> timer_promise;

    ThreadPool pool(
        CurrentMetrics::LocalThread,
        CurrentMetrics::LocalThreadActive,
        CurrentMetrics::LocalThreadScheduled,
        /*max_threads=*/ 1);

    ThreadPoolCallbackRunnerFast runner;
    runner.initThreadPool(pool, /*max_threads=*/ 1, ThreadName::UNKNOWN, /*thread_group_=*/ nullptr);
    SCOPE_EXIT({ runner.shutdown(); });

    /// Armed on the runner thread before it goes idle, so the signals cover its whole idle period.
    runner([&]
    {
        struct sigevent sev {};
        sev.sigev_notify = SIGEV_THREAD_ID;
        sev.sigev_signo = SIGALRM;
#if defined(USE_MUSL)
        sev.sigev_notify_thread_id = static_cast<pid_t>(getThreadId());
#else
        sev._sigev_un._tid = static_cast<pid_t>(getThreadId());
#endif
        timer_t timer_id = nullptr;
        if (timer_create(CLOCK_MONOTONIC, &sev, &timer_id) != 0)
        {
            timer_promise.set_exception(std::make_exception_ptr(std::system_error(errno, std::generic_category(), "timer_create")));
            return;
        }

        itimerspec period = {{0, 1'000'000}, {0, 1'000'000}}; /// 1 ms, the query profiler's minimum period.
        if (timer_settime(timer_id, 0, &period, nullptr) != 0)
        {
            const int error = errno;
            timer_delete(timer_id);
            timer_promise.set_exception(std::make_exception_ptr(std::system_error(error, std::generic_category(), "timer_settime")));
            return;
        }

        timer_promise.set_value(timer_id);
    });

    timer_t timer_id = nullptr;
    ASSERT_NO_THROW(timer_id = timer_promise.get_future().get());
    SCOPE_EXIT({
        itimerspec stop = {};
        timer_settime(timer_id, 0, &stop, nullptr);
        timer_delete(timer_id);
    });

    /// The runner's only thread is a job of `pool`, so the pool has no jobs once that thread retires.
    EXPECT_TRUE(pool.waitUntil(std::chrono::steady_clock::now() + std::chrono::seconds(5)))
        << "the idle runner thread did not retire";
}

#endif
