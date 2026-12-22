#pragma once

#include <SilkExternalThreadingSuspensionBlocker.h>

#include <silk/fibers/fiber.h>
#include <silk/util/platform.h>
#include <silk/util/spinlock.h>

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <ctime>
#include <mutex>

#include <linux/futex.h>
#include <sys/syscall.h>
#include <unistd.h>

#if __has_feature(thread_sanitizer)
#    include <sanitizer/linux_syscall_hooks.h>
#    include <sanitizer/tsan_interface.h>
#    define TSAN_ANNOTATE(expr) expr
#else
#    define TSAN_ANNOTATE(expr)
#endif

namespace ExternalThreading
{

inline bool needSilkAwareWait()
{
    return silk::FiberScheduler::getCurrentFiberId().raw != 0 && !Silk::ExternalThreadingSuspensionBlocker::isActive();
}

inline int64_t futexImpl(uint32_t * word, int op, uint32_t val, const timespec * timeout, uint32_t val3)
{
    TSAN_ANNOTATE(__sanitizer_syscall_pre_futex(word, op, val, timeout, /*uaddr2=*/nullptr, val3));
    const int64_t res = ::syscall(SYS_futex, word, op, val, timeout, /*uaddr2=*/nullptr, val3);
    TSAN_ANNOTATE(__sanitizer_syscall_post_futex(res, word, op, val, timeout, /*uaddr2=*/nullptr, val3));
    return res;
}

inline int futexWait(uint32_t & word, uint32_t expected, uint64_t deadline)
{
    const timespec timeout{.tv_sec = static_cast<time_t>(deadline / 1'000'000'000), .tv_nsec = static_cast<int64_t>(deadline % 1'000'000'000)};
    if (futexImpl(&word, FUTEX_WAIT_BITSET_PRIVATE, expected, deadline == UINT64_MAX ? nullptr : &timeout, FUTEX_BITSET_MATCH_ANY)
        && errno == ETIMEDOUT)
        return ETIMEDOUT;
    return 0;
}

inline void futexWake(uint32_t * word, uint32_t count)
{
    futexImpl(word, FUTEX_WAKE_PRIVATE, count, /*timeout=*/nullptr, /*val3=*/0);
}

inline uint64_t nanosecondsUntil(uint64_t deadline)
{
    const uint64_t now = silk::getTimeNanoseconds();
    return deadline > now ? deadline - now : 0;
}

/// Silk sleep counts the timeout in 64-bit TSC cycles, which overflow for timeouts of about a century, so we wait at most this long at a time.
inline constexpr uint64_t MAX_FIBER_TIMEOUT = 1ULL << 60;

class Mutex
{
public:
    explicit Mutex(std::__libcpp_mutex_t & storage_)
        : storage(storage_)
        , state(storage_.__state)
    {
    }

    void lock()
    {
        TSAN_ANNOTATE(__tsan_mutex_pre_lock(&storage, /*flags=*/0));
        uint32_t current = 0;
        if (!state.compare_exchange_weak(current, LOCKED, std::memory_order_acquire, std::memory_order_relaxed))
            lockSlow();
        TSAN_ANNOTATE(__tsan_mutex_post_lock(&storage, /*flags=*/0, /*recursion=*/0));
    }

    bool tryLock()
    {
        TSAN_ANNOTATE(__tsan_mutex_pre_lock(&storage, __tsan_mutex_try_lock));
        uint32_t current = 0;
        const bool locked = state.compare_exchange_weak(current, LOCKED, std::memory_order_acquire, std::memory_order_relaxed);
        TSAN_ANNOTATE(__tsan_mutex_post_lock(&storage, __tsan_mutex_try_lock | (locked ? 0 : __tsan_mutex_try_lock_failed), /*recursion=*/0));
        return locked;
    }

    void unlock()
    {
        TSAN_ANNOTATE(__tsan_mutex_pre_unlock(&storage, /*flags=*/0));
        const uint32_t previous = state.exchange(0, std::memory_order_release);
        TSAN_ANNOTATE(__tsan_mutex_post_unlock(&storage, /*flags=*/0));
        if (previous & THREAD_WAITERS)
            futexWake(&storage.__state, 1);
        if (previous & FIBER_WAITERS)
            silk::FiberScheduler::releaseWaiters(getWaiterKey());
    }

private:
    static constexpr uint32_t LOCKED = 1 << 0;
    static constexpr uint32_t THREAD_WAITERS = 1 << 1;
    static constexpr uint32_t FIBER_WAITERS = 1 << 2;

    __attribute__((noinline)) void lockSlow()
    {
        bool acquired = false;
        silk::spinWait([&]
        {
            uint32_t current = state.load(std::memory_order_relaxed);
            if (current & (THREAD_WAITERS | FIBER_WAITERS))
                return true;
            acquired = !(current & LOCKED) && state.compare_exchange_weak(current, LOCKED, std::memory_order_acquire, std::memory_order_relaxed);
            return acquired;
        });
        if (acquired)
            return;

        const bool fiber = needSilkAwareWait();
        const uint32_t contended = LOCKED | (fiber ? FIBER_WAITERS : THREAD_WAITERS);
        uint32_t previous = state.fetch_or(contended, std::memory_order_acquire);
        while (previous & LOCKED)
        {
            if (fiber)
            {
                TSAN_ANNOTATE(__tsan_mutex_pre_divert(&storage, /*flags=*/0));
                silk::FiberScheduler::suspend(suspendCallback, this);
                TSAN_ANNOTATE(__tsan_mutex_post_divert(&storage, /*flags=*/0));
            }
            else
                futexWait(storage.__state, previous | contended, UINT64_MAX);
            previous = state.fetch_or(contended, std::memory_order_acquire);
        }
    }

    static void suspendCallback(silk::Fiber * fiber, void * context) noexcept
    {
        auto & mutex = *static_cast<Mutex *>(context);
        silk::FiberScheduler::enqueueWaiter(mutex.getWaiterKey(), fiber);
        /// If FIBER_WAITERS is no longer in the state, we try to contend again.
        if (!(mutex.state.load(std::memory_order_acquire) & FIBER_WAITERS))
            silk::FiberScheduler::releaseWaiters(mutex.getWaiterKey());
    }

    [[nodiscard]] uint64_t getWaiterKey() const { return reinterpret_cast<uint64_t>(&storage.__state); }

    std::__libcpp_mutex_t & storage;
    std::atomic_ref<uint32_t> state;
};

class RecursiveMutex
{
public:
    explicit RecursiveMutex(std::__libcpp_recursive_mutex_t & storage_)
        : storage(storage_)
        , owner(storage_.__owner)
    {
    }

    int lock()
    {
        const std::__libcpp_thread_id self = std::__libcpp_thread_get_current_id();
        if (owner.load(std::memory_order_relaxed) != self)
        {
            std::__libcpp_mutex_lock(&storage.__mutex);
            owner.store(self, std::memory_order_relaxed);
        }
        else if (storage.__count == UINT32_MAX)
            return EAGAIN;
        ++storage.__count;
        return 0;
    }

    bool tryLock()
    {
        const std::__libcpp_thread_id self = std::__libcpp_thread_get_current_id();
        if (owner.load(std::memory_order_relaxed) != self)
        {
            if (!std::__libcpp_mutex_trylock(&storage.__mutex))
                return false;
            owner.store(self, std::memory_order_relaxed);
        }
        else if (storage.__count == UINT32_MAX)
            return false;
        ++storage.__count;
        return true;
    }

    int unlock()
    {
        if constexpr (_LIBCPP_HARDENING_MODE & (_LIBCPP_HARDENING_MODE_EXTENSIVE | _LIBCPP_HARDENING_MODE_DEBUG))
            if (owner.load(std::memory_order_relaxed) != std::__libcpp_thread_get_current_id())
                return EPERM;
        --storage.__count;
        if (storage.__count == 0)
        {
            owner.store({}, std::memory_order_relaxed);
            std::__libcpp_mutex_unlock(&storage.__mutex);
        }
        return 0;
    }

private:
    std::__libcpp_recursive_mutex_t & storage;
    std::atomic_ref<std::__libcpp_thread_id> owner;
};

}
