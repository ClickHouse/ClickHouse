#include <StdConditionVariable.h>
#include <StdMutex.h>
#include <StdMutexHooks.h>

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <ctime>
#include <mutex>

namespace
{

using namespace ExternalThreading;

constinit const StdMutexHooks * std_mutex_hooks = nullptr;

}

void setStdMutexHooks(const StdMutexHooks * hooks)
{
    std::atomic_ref(std_mutex_hooks).store(hooks, std::memory_order_relaxed);
}

_LIBCPP_BEGIN_NAMESPACE_STD

int __libcpp_recursive_mutex_init(__libcpp_recursive_mutex_t * m)
{
    *m = {};
    return 0;
}

int __libcpp_recursive_mutex_lock(__libcpp_recursive_mutex_t * m)
{
    RecursiveMutex(*m).lock();
    return 0;
}

bool __libcpp_recursive_mutex_trylock(__libcpp_recursive_mutex_t * m)
{
    return RecursiveMutex(*m).tryLock();
}

int __libcpp_recursive_mutex_unlock(__libcpp_recursive_mutex_t * m)
{
    return RecursiveMutex(*m).unlock();
}

int __libcpp_recursive_mutex_destroy(__libcpp_recursive_mutex_t * m)
{
    TSAN_ANNOTATE(__tsan_mutex_destroy(&m->__mutex, /*flags=*/0));
    if constexpr (_LIBCPP_HARDENING_MODE & (_LIBCPP_HARDENING_MODE_EXTENSIVE | _LIBCPP_HARDENING_MODE_DEBUG))
        if (m->__count)
            return EBUSY;
    return 0;
}

int __libcpp_mutex_lock(__libcpp_mutex_t * m)
{
    const StdMutexHooks * hooks = std::atomic_ref(std_mutex_hooks).load(std::memory_order_relaxed);
    if (hooks)
        hooks->before_lock();
    Mutex(*m).lock();
    if (hooks)
        hooks->after_lock();
    return 0;
}

bool __libcpp_mutex_trylock(__libcpp_mutex_t * m)
{
    return Mutex(*m).tryLock();
}

int __libcpp_mutex_unlock(__libcpp_mutex_t * m)
{
    const StdMutexHooks * hooks = std::atomic_ref(std_mutex_hooks).load(std::memory_order_relaxed);
    if (hooks)
        hooks->before_unlock();
    Mutex(*m).unlock();
    if (hooks)
        hooks->after_unlock();
    return 0;
}

int __libcpp_mutex_destroy([[maybe_unused]] __libcpp_mutex_t * m)
{
    TSAN_ANNOTATE(__tsan_mutex_destroy(m, /*flags=*/0));
    return 0;
}

int __libcpp_condvar_signal(__libcpp_condvar_t * cv)
{
    ConditionVariable(*cv).notifyOne();
    return 0;
}

int __libcpp_condvar_broadcast(__libcpp_condvar_t * cv)
{
    ConditionVariable(*cv).notifyAll();
    return 0;
}

int __libcpp_condvar_wait(__libcpp_condvar_t * cv, __libcpp_mutex_t * m)
{
    ConditionVariable(*cv).wait(Mutex(*m), UINT64_MAX);
    return 0;
}

int __libcpp_condvar_timedwait(__libcpp_condvar_t * cv, __libcpp_mutex_t * m, __libcpp_timespec_t * ts)
{
    timespec now{};
    clock_gettime(CLOCK_REALTIME, &now);
    const int64_t seconds = static_cast<int64_t>(ts->tv_sec) - now.tv_sec;
    if (seconds < 0)
        return ETIMEDOUT;
    const int64_t nanoseconds = seconds * 1'000'000'000 + (ts->tv_nsec - now.tv_nsec);
    if (nanoseconds <= 0)
        return ETIMEDOUT;
    return ConditionVariable(*cv).wait(Mutex(*m), silk::getTimeNanoseconds() + static_cast<uint64_t>(nanoseconds));
}

int __libcpp_condvar_destroy(__libcpp_condvar_t * cv)
{
    WaiterList(*cv).waitUntilEmpty();
    return 0;
}

__libcpp_thread_id __libcpp_thread_get_current_id()
{
    const uint64_t fiber_id = silk::FiberScheduler::getCurrentFiberId().raw;
    return fiber_id ? fiber_id | (1ull << 63) : pthread_self();
}

void __libcpp_thread_yield()
{
    if (needSilkAwareWait())
        silk::FiberScheduler::yield();
    else
        sched_yield();
}

void __libcpp_thread_sleep_for(const chrono::nanoseconds & ns)
{
    if (needSilkAwareWait())
    {
        const uint64_t deadline = silk::getTimeNanoseconds() + static_cast<uint64_t>(ns.count());
        /// Wait until the deadline according to CLOCK_MONOTONIC: Silk sleep counts TSC cycles and may end slightly earlier.
        do
        {
            silk::FiberScheduler::sleep(std::min(nanosecondsUntil(deadline), MAX_FIBER_TIMEOUT));
        } while (silk::getTimeNanoseconds() < deadline);
        return;
    }
    timespec ts = std::__convert_to_timespec<timespec>(ns);
    while (nanosleep(&ts, &ts) == -1 && errno == EINTR)
        ;
}

_LIBCPP_END_NAMESPACE_STD
