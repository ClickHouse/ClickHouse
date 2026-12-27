#include <base/sleep.h>
#include <base/defines.h>

#include <ctime>
#include <cerrno>
#include <system_error>
#include <chrono>
#include <thread>

#if defined(OS_DARWIN)
#include <mach/mach.h>
#include <mach/mach_time.h>
#endif

#if defined(OS_WINDOWS)
#include <windows.h>
#endif

#if USE_SILK
#include <silk/fibers/fiber.h>
#endif

/**
  * Sleep with nanoseconds precision. Tolerant to signal interruptions
  *
  * In case query profiler is turned on, all threads spawned for
  * query execution are repeatedly interrupted by signals from timer.
  * Functions for relative sleep (sleep(3), nanosleep(2), etc.) have
  * problems in this setup and man page for nanosleep(2) suggests
  * using absolute deadlines, for instance clock_nanosleep(2).
  */
void sleepForNanoseconds(uint64_t nanoseconds)
{
#if USE_SILK
    if (silk::FiberScheduler::getCurrentFiberId().raw != 0)
    {
        std::this_thread::sleep_for(std::chrono::duration<uint64_t, std::nano>(nanoseconds));
        return;
    }
#endif
#if defined(OS_DARWIN)
    //https://developer.apple.com/library/archive/technotes/tn2169/_index.html
    //https://web.archive.org/web/20240208082627/https://dshil.github.io/blog/missed-os-x-clock-guide/
    static mach_timebase_info_data_t timebase_info{};
    if (timebase_info.denom == 0)
        mach_timebase_info(&timebase_info);

    uint64_t time_to_wait = nanoseconds * timebase_info.denom / timebase_info.numer;
    uint64_t now = mach_absolute_time();

    while (mach_wait_until(now + time_to_wait) != KERN_SUCCESS);
#elif defined(OS_WINDOWS)
    /// `clock_nanosleep` of winpthreads, which the generic branch below calls, is implemented for `CLOCK_REALTIME`
    /// only: for the monotonic clock it fails with `EINVAL`, so with that branch nothing slept on Windows.
    /// Windows has no signals to interrupt a wait, so a relative wait is as good there as one until a deadline.
    ///
    /// A waitable timer of high resolution is exact to less than a millisecond, where `Sleep` and an ordinary
    /// timer wait for a tick of the system timer, which comes every 15.6 ms by default.
    struct Timer
    {
        HANDLE handle = CreateWaitableTimerExW(nullptr, nullptr, CREATE_WAITABLE_TIMER_HIGH_RESOLUTION, TIMER_ALL_ACCESS);

        Timer()
        {
            /// Windows 10 knows the flag since the version 1803.
            if (!handle)
                handle = CreateWaitableTimerExW(nullptr, nullptr, 0, TIMER_ALL_ACCESS);
        }

        ~Timer()
        {
            if (handle)
                CloseHandle(handle);
        }
    };

    static thread_local Timer timer;
    if (!timer.handle)
        throw std::system_error(std::error_code(static_cast<int>(GetLastError()), std::system_category()));

    /// A negative time is relative, and its unit is 100 ns. Rounded up: a sleep that is shorter than the unit
    /// must not turn the loop of a caller into a busy one.
    LARGE_INTEGER due_time;
    due_time.QuadPart = -static_cast<LONGLONG>(nanoseconds / 100 + (nanoseconds % 100 != 0));
    if (!SetWaitableTimer(timer.handle, &due_time, 0, nullptr, nullptr, 0)
        || WaitForSingleObject(timer.handle, INFINITE) != WAIT_OBJECT_0)
        throw std::system_error(std::error_code(static_cast<int>(GetLastError()), std::system_category()));
#elif defined(THREAD_SANITIZER)
    /// TSan intercepts nanosleep but NOT clock_nanosleep. When a function is intercepted,
    /// TSan sets in_blocking_func which causes profiling signals (SI_TIMER) to be delivered
    /// immediately rather than deferred. Without this, TSan defers the signal and delivers
    /// it later when the ucontext_t's registers point to stale stack memory, producing
    /// unusable stack traces in the query profiler.
    /// The downside of nanosleep is that it uses relative timeouts, so repeated signal
    /// interruptions can cause drift, but this is acceptable under sanitizers.
    constexpr uint64_t resolution = 1'000'000'000;
    struct timespec req;
    req.tv_sec = static_cast<time_t>(nanoseconds / resolution);
    req.tv_nsec = static_cast<long>(nanoseconds % resolution);
    while (nanosleep(&req, &req) == -1 && errno == EINTR);
#else
    constexpr auto clock_type = CLOCK_MONOTONIC;

    struct timespec current_time{};
    if (0 != clock_gettime(clock_type, &current_time))
        throw std::system_error(std::error_code(errno, std::system_category()));

    constexpr uint64_t resolution = 1'000'000'000;
    struct timespec finish_time = current_time;

    finish_time.tv_nsec += nanoseconds % resolution;
    const uint64_t extra_second = finish_time.tv_nsec / resolution;
    finish_time.tv_nsec %= resolution;

    finish_time.tv_sec += (nanoseconds / resolution) + extra_second;

    while (clock_nanosleep(clock_type, TIMER_ABSTIME, &finish_time, nullptr) == EINTR);
#endif
}

void sleepForMicroseconds(uint64_t microseconds)
{
    sleepForNanoseconds(microseconds * 1000);
}

void sleepForMilliseconds(uint64_t milliseconds)
{
    sleepForMicroseconds(milliseconds * 1000);
}

void sleepForSeconds(uint64_t seconds)
{
    sleepForMilliseconds(seconds * 1000);
}
